"""Native source completed-minute producer/ENTRY ownership baseline.

All data comes from existing isolated strategy fixtures transformed through the
real native completed-row adapter (not WS ticks or a fabricated current bar).
No external broker I/O or live order.
"""
from datetime import timedelta
from time import sleep
from zoneinfo import ZoneInfo
import os
import unittest
import sqlalchemy as sa

import test_owned_kr_session_driver as kr
import test_owned_us_session_driver as us
from trader.compact_core_v4.completed_bars import IncrementalBarWindow
from trader.compact_core_v4.decision_events import ClockSource,Lane
from trader.compact_core_v4.native_bar_adapter import adapt_verified_bar
from trader.compact_core_v4.isolated_us_session_driver import IsolatedUSSessionDriver


BASELINE=os.getenv("CC_V4_NATIVE_MINUTE_BASELINE")=="1"


def native_rows(item,market):
    """Fixture representation of genuine canonical native minute fields.

    Retain each independent original observed clock and OHLCV. Source minute
    boundary is derived only by the existing native adapter.
    """
    bars={b.start:b for b in (*item.window.opening_bars,*item.window.recent_bars)}
    local=ZoneInfo("Asia/Seoul" if market=="KR" else "America/New_York")
    for start,b in sorted(bars.items()):
        s=start.astimezone(local)
        row=dict(open=str(b.open),high=str(b.high),low=str(b.low),close=str(b.close),volume=b.volume)
        if market=="KR":
            row.update(timestamp=s.isoformat(),date=s.date().isoformat(),time=s.strftime("%H%M%S"))
        else:
            row.update(time_et=s.isoformat())
            if b.turnover is not None:row["turnover"]=str(b.turnover)
        yield row,b.event.observed_at


def adapt_rows(item,market,session_close):
    scope=item.event.scope;symbol=item.event.symbol
    opening=item.window.opening_bars[0].start
    source="KIS_FHKST03010200" if market=="KR" else "KIS_OVERSEAS_1M"
    generation="fixture-native-minute-original"
    window=IncrementalBarWindow(scope,symbol,source,generation,session_open=opening,
        recent_limit=len(item.window.recent_bars))
    latest=None
    for i,(row,observed) in enumerate(native_rows(item,market)):
        b=adapt_verified_bar(row,scope=scope,symbol=symbol,source=source,generation=generation,
            local_sequence=i,observed_at=observed,session_open=opening,session_close=session_close,verified_native_scope=True)
        assert b is not None and b.event.clock_source is ClockSource.NATIVE_EXCHANGE
        assert window.add(b)=="ADDED"
        latest=b
    result=window.snapshot()
    assert latest is not None and result.opening_complete and not result.coverage_has_gap
    assert latest.start==item.bar.start and latest.close==item.bar.close
    return latest,result


class OwnedNativeMinuteBaseline(unittest.TestCase):
    def setUp(self):
        if os.getenv("CC_V4_ISOLATED_PG")!="1":self.skipTest("actual disposed PG driver")
        if not BASELINE:self.skipTest("predecessor only")

    def assert_untouched(self,rt,scope,driver,item):
        e=rt._inbox.events
        lane=rt._inbox.key(scope,Lane.ENTRY)
        def pending():
            with rt._gateway.engine.connect() as db:
                return db.execute(sa.select(e.c.identity,e.c.state,e.c.payload).where(
                    e.c.lane_key==lane,e.c.state=="PENDING")).all()
        before=pending();self.assertEqual(1,len(before))
        self.assertTrue(driver.start())
        # Actual receiver/other native workers progressing; absence of an
        # autonomous minute-source/ENTRY consumer, not an inactive runtime.
        deadline=kr.monotonic()+5
        while kr.monotonic()<deadline and driver.health()["lanes"]["receiver"]["calls"]<3:sleep(.02)
        self.assertGreaterEqual(driver.health()["lanes"]["receiver"]["calls"],3)
        self.assertEqual(before,pending())
        self.assertFalse(any("minute" in k or "entry" in k for k in driver.health()["lanes"]))
        outcome=rt.claim_next(Lane.ENTRY,term=1)
        self.assertIsNotNone(outcome.claim)
        self.assertEqual(item.event,outcome.claim.item.event)
        self.assertEqual("STOPPED",driver.stop(timeout=10).status)
        print("NATIVE_MINUTE_OWNERSHIP_PREDECESSOR",dict(market=scope.market,completed_native=True,source_clock_original=True,
            manual_queue=1,autonomous_entry=0,receiver_active=True,manual_claim_available=True),flush=True)

    def test_kr_genuine_native_minute_durably_queued_but_no_owned_entry_worker(self):
        h=kr.OwnedKRDriver("test_owned_kr_native_protection_parallel_buy_and_blocked_recovery")
        h.setUp();self.addCleanup(h.doCleanups);h.prepare(5)
        # Fixture already reserved only an advisory claim from its old
        # handcrafted entry setup. End that synthetic advisory, no economics.
        self.assertTrue(h.rt._inbox.finish(h.t.claim,retry=False))
        item=h.t.claim.item
        latest,window=adapt_rows(item,"KR",h.rt._entry.window.market_close)
        self.assertEqual(("QUEUED",),h.rt.offer_bars(((latest,window),)))
        driver=h.create_driver(h.evaluate,blocked=False)
        self.assert_untouched(h.rt,h.scope,driver,type("I",(),{"event":latest.event})())
        self.assertEqual([],h.fake.requests);self.assertEqual([],h.buy_fake.requests)

    def test_us_genuine_native_minute_durably_queued_but_no_owned_entry_worker(self):
        h=us.OwnedDriverTest("test_owned_native_workers_with_blocked_stage4")
        self.addCleanup(h.doCleanups);h.prepare(5,include_candidate=True,preserve_now=True);c=h.c
        latest,window=adapt_rows(c.item,"US",c.runtime._gate.window.market_close)
        self.assertEqual(("QUEUED",),c.runtime.offer_bars(((latest,window),)))
        driver=IsolatedUSSessionDriver(coordinator=h.coordinator,bridge=h.bridge,recovery=h.make_recovery(blocked=False),
            evaluate=h.evaluate,urgent_inputs=h.urgent_inputs,term=1,interval=.05)
        h.driver=driver;self.addCleanup(lambda:driver.stop(timeout=10))
        self.assert_untouched(c.runtime,c.us,driver,type("I",(),{"event":latest.event})())
        self.assertEqual([],h.fake.requests)
