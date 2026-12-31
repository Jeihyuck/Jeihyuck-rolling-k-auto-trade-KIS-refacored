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


class OwnedNativeMinuteCandidate(unittest.TestCase):
    def setUp(self):
        if os.getenv("CC_V4_ISOLATED_PG")!="1":self.skipTest("actual PG source/entry")
        if BASELINE:self.skipTest("candidate only")
        from threading import Event
        from trader.compact_core_v4.owned_native_minute_entry import NativeMinuteRecord,NativeMinuteBatch,IsolatedOwnedNativeMinuteEntry
        self.Record=NativeMinuteRecord;self.Batch=NativeMinuteBatch;self.Source=IsolatedOwnedNativeMinuteEntry
        self.entered=Event();self.release=Event();self.addCleanup(self.release.set)
        self.clock=[0.];self.calls=[];self.callback_calls=[];self.override=None;self.block=True
        self.load=int(os.getenv("CC_V4_MINUTE_LOAD","5"));self.callback_time=None

    def setup_market(self,market):
        from trader.compact_core_v4.isolated_kr_session_driver import IsolatedKRSessionDriver
        if market=="KR":
            h=kr.OwnedKRDriver("test_owned_kr_native_protection_parallel_buy_and_blocked_recovery")
            h.setUp();self.addCleanup(h.doCleanups);h.prepare(self.load)
            # Remove only the reused synthetic no-economics fixture advisory
            # (not a native source event) before starting this independent case.
            with h.engine.begin() as db:
                changed=db.execute(h.rt._inbox.events.delete().where(h.rt._inbox.events.c.identity==h.t.claim.identity,
                    h.rt._inbox.events.c.state=="CLAIMED")).rowcount
                self.assertEqual(1,changed)
            self.rt=h.rt;self.item=h.t.claim.item;self.scope=h.scope;self.symbol=h.candidate
            template=h.create_driver(h.evaluate,blocked=False)
            self.recovery=template._recovery;self.urgent=template._urgent_inputs;self.coordinator=h.w.coordinator;self.bridge=h.w.bridge
            self.driver_cls=IsolatedKRSessionDriver;self.clock_source=lambda:h.t.now
        else:
            h=us.OwnedDriverTest("test_owned_native_workers_with_blocked_stage4")
            self.addCleanup(h.doCleanups);h.prepare(self.load,include_candidate=True,preserve_now=True);c=h.c
            self.rt=c.runtime;self.item=c.item;self.scope=c.us;self.symbol=c.symbol
            self.recovery=h.make_recovery(blocked=False);self.urgent=h.urgent_inputs
            self.coordinator=h.coordinator;self.bridge=h.bridge;self.driver_cls=IsolatedUSSessionDriver
            self.clock_source=lambda:c.now
        self.market=market;self.h=h
        import json
        self.original=tuple(self.Record(json.dumps(row,sort_keys=True),i,observed,True)
            for i,(row,observed) in enumerate(native_rows(self.item,market)))
        self.source_id="KIS_FHKST03010200" if market=="KR" else "KIS_OVERSEAS_1M"
        self.assertGreaterEqual(len(self.original),30)
        self.opens=self.item.window.opening_bars[0].start
        self.source=self.Source(runtime=self.rt,read_minutes=self.read,evaluate_entry=self.evaluate_entry,clock=lambda:self.clock[0],interval=5)
        self.driver=self.driver_cls(coordinator=self.coordinator,bridge=self.bridge,recovery=self.recovery,
            evaluate=h.evaluate,urgent_inputs=self.urgent,term=1,interval=.05,minute_entry=self.source)
        self.addCleanup(lambda:self.driver.stop(timeout=10));h.driver=self.driver
        if market=="KR":h.w.driver=self.driver

    def batch(self,after,rows=None,**changes):
        return self.Batch(**(dict(scope=self.scope,symbol=self.symbol,source_id=self.source_id,
            generation="fixture-native-owned-minute",after_start=after,
            rows=self.original if rows is None else tuple(rows),original_pages_complete=True,verified_native_scope=True)|changes))

    def read(self,scope,symbol,after):
        self.assertEqual(self.scope,scope)
        if symbol!=self.symbol:
            # This focused single-entry fixture supplies no completed page
            # for other real frozen candidates; no exception-driven success.
            return self.Batch(scope,symbol,self.source_id,"fixture-empty-"+symbol,after,(),True,True)
        self.calls.append(after);self.entered.set()
        if self.block:self.assertTrue(self.release.wait(10))
        if self.override is not None:return self.override(after)
        return self.batch(after,self.original if after is None else ())

    def until(self,condition,seconds=15):self.h.until(condition,seconds=seconds)

    def evaluate_entry(self,claim):
        self.callback_calls.append(claim);self.callback_time=kr.monotonic()
        h=self.h
        self.assertEqual(self.source_id,claim.item.event.source_id)
        self.assertEqual(ClockSource.NATIVE_EXCHANGE,claim.item.event.clock_source)
        self.assertTrue(claim.item.window.opening_complete);self.assertFalse(claim.item.window.coverage_has_gap)
        self.assertEqual(self.original[-1].original_observed_at,claim.item.event.observed_at)
        if self.override is not None and not self.block:
            # Negative-source case records the callback but makes no order;
            # the exact CLAIMED row remains unhandled, never silently ACKed.
            return
        if self.market=="KR":
            result=self.rt.reserve_verified_entry(claim,**(h.buy_args|{"gate":h.w.gate}))
            self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",result.status)
            permit=self.rt.arm_buy(**h.buy_arm);self.assertIsNotNone(permit)
            self.assertEqual("FAKE_ACK_LOST",self.rt.dispatch_buy_fake(permit,h.buy_fake,
                verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True))
            self.transport=h.buy_fake
            return
        from trader.compact_core_v4.us_entry_policy import evaluate_us_frozen_entry_policy
        from trader.compact_core_v4.buy_risk_preio import BuyRiskPreIOProof
        from trader.compact_core_v4.buy_cash_gate import _micros
        c=h.c
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",c.reserve(self.rt,claim,c.policy))
        _,_,admission=evaluate_us_frozen_entry_policy(scope=c.us,symbol=c.symbol,style=c.inputs["style"],
            now=c.now,final_qty=2,**c.policy)
        with c.engine.connect() as db:
            rows=db.execute(sa.select(c.g.custody.c.symbol,c.g.custody.c.snapshot_id,c.g.custody.c.revision,
                c.g.custody.c.holding,c.g.custody.c.orderable).where(c.g.custody.c.market=="US",c.g.custody.c.account==c.account)).all()
            rev=db.execute(sa.select(c.buy.cash.c.revision).where(c.buy.cash.c.market=="US")).scalar_one()
        risk=BuyRiskPreIOProof(admission,rev,c.holdings(),tuple(sorted(tuple(r) for r in rows)),2,
            _micros(c.inputs["limit_price"],"USD"),True,"fixture-risk",timedelta(seconds=15))
        ident=c.inputs["identity"];checks=dict(verified_fresh_quote=True,verified_entry_authorized=True,
            verified_fresh_cash=True,risk_proof=risk)
        permit=self.rt.arm_buy(identity=ident,symbol=c.symbol,attempt_id="a",writer_term=1,
            custody_snapshot_id="snap",cash_snapshot_id="cash",prep_policy=c.policy,entry_style=c.inputs["style"],**checks)
        self.assertIsNotNone(permit)
        self.transport=us.FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",self.rt.dispatch_buy_fake(permit,self.transport,**checks))

    def health_state(self):
        return self.source.health()[self.symbol]

    def restart_driver(self):
        from trader.compact_core_v4.native_ws_ingress import NativeSubscription
        h=self.h
        if self.market=="KR":
            from trader.compact_core_v4.kr_session_runtime import IsolatedKRSessionRuntime
            old=self.rt
            self.rt=IsolatedKRSessionRuntime(gateway=h.g,cash_gate=h.buy,protection_window=old._protection.window,
                entry_window=old._entry.window,workset=old._workset,clock=lambda:h.t.now,writer_term=1)
            h.rt=self.rt
            h.w.wire_start(self.rt,[NativeSubscription(s) for s in h.symbols+(self.symbol,)],term=2)
            template=h.create_driver(h.evaluate,blocked=False)
            self.coordinator=h.w.coordinator;self.bridge=h.w.bridge;self.recovery=template._recovery;self.urgent=template._urgent_inputs
        else:
            c=h.c;c.restart(h.hp,c.expected);self.rt=c.runtime
            h.wire_start(self.rt,[NativeSubscription(s,"NASDAQ") for s in h.symbols+(self.symbol,)],term=2)
            self.coordinator=h.coordinator;self.bridge=h.bridge;self.recovery=h.make_recovery(blocked=False,owner="minute-restarted")
            self.urgent=h.urgent_inputs
        self.source=self.Source(runtime=self.rt,read_minutes=self.read,evaluate_entry=self.evaluate_entry,
            clock=lambda:self.clock[0],interval=5)
        self.driver=self.driver_cls(coordinator=self.coordinator,bridge=self.bridge,recovery=self.recovery,
            evaluate=h.evaluate,urgent_inputs=self.urgent,term=1,interval=.05,minute_entry=self.source)
        self.addCleanup(lambda:self.driver.stop(timeout=10));h.driver=self.driver
        if self.market=="KR":h.w.driver=self.driver
        self.assertTrue(self.driver.start())

    def actual_positive(self,market):
        self.setup_market(market);h=self.h
        self.assertTrue(self.driver.start());self.assertTrue(self.entered.wait(5))
        # The actual original native minute read is blocked, not the writer.
        # Healthy native protection continues independently.
        for s in h.symbols:h.push(s,100)
        expected="CANONICAL_KR_PB1_THRESHOLD_HOLD_RECORDED" if market=="KR" else "CANONICAL_HOLD_RECORDED"
        self.until(lambda:all(self.driver.health()["protection"].get(s,{}).get("last_status")==expected for s in h.symbols))
        self.assertEqual([],self.callback_calls)
        healthy_max=max((self.driver.health()["protection"][s]["last"]-h.starts[s])*1000 for s in h.symbols)
        if market=="KR":
            h.push(self.symbol,25,bid=24,ask=25,vwap=19)
            self.until(lambda:h.w.gate.read(self.scope,self.symbol,now=h.t.now,max_source_age=timedelta(seconds=3),
                max_observed_age=timedelta(seconds=3),require_two_sided=True) is not None)
        else:
            c=h.c;h.socket.incoming.append(c.native_packet(self.symbol,c.now-timedelta(seconds=1),c.quote.last,c.quote.bid,c.quote.ask))
            q=lambda:h.gate.read(c.us,self.symbol,now=c.now,max_source_age=timedelta(seconds=5),
                max_observed_age=timedelta(seconds=5),require_two_sided=True)
            self.until(lambda:q() is not None);c.inputs["quote"]=q()
        released=kr.monotonic();self.release.set()
        self.until(lambda:hasattr(self,"transport") and self.transport.requests==["a"])
        fake_ms=(kr.monotonic()-released)*1000
        callback_ms=(self.callback_time-released)*1000
        self.assertTrue(0<=callback_ms<=fake_ms and 0<healthy_max<15000)
        self.until(lambda:self.driver.health()["lanes"]["entry"]["last_status"]=="ENTRY_NO_PENDING")
        self.assertEqual(1,len(self.callback_calls));self.assertEqual(1,self.health_state()["offered"])
        self.assertEqual(len(self.original),self.health_state()["completed_count"])
        self.assertEqual(len(self.original)-1,self.health_state()["history_only"])
        self.override=lambda after:self.batch(after,(self.original[-1],))
        self.clock[0]+=5;self.until(lambda:len(self.calls)==2 and not self.health_state()["active"])
        self.assertEqual(1,len(self.callback_calls));self.assertEqual(["a"],self.transport.requests)
        self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        self.clock[0]+=10
        self.assertEqual("MINUTE_OWNER_FENCED",self.source.step(self.driver));self.assertEqual(2,len(self.calls))
        self.override=None
        self.restart_driver()
        self.until(lambda:len(self.calls)==3 and self.health_state()["status"]=="MINUTE_ALL_ADMITTED_OR_OBSERVATION"
            and not self.health_state()["active"])
        self.assertEqual(0,self.health_state()["offered"]);self.assertEqual(1,len(self.callback_calls))
        self.assertEqual(["a"],self.transport.requests)
        self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        print("OWNED_NATIVE_MINUTE_ENTRY",dict(market=market,load=self.load,completed=len(self.original),historical_orders=0,
            callback_count=len(self.callback_calls),fake_buys=1,duplicates=0,protection_while_source_blocked=len(h.symbols),
            after_stop_source_calls=0,restart_exact_replay=True,source_release_to_callback_ms=callback_ms,
            source_release_to_fake_ms=fake_ms,protected_callback_max_ms=healthy_max),flush=True)

    def test_kr_original_source_owned_entry_and_protection(self):self.actual_positive("KR")
    def test_us_original_source_owned_entry_and_protection(self):self.actual_positive("US")

    def actual_negative(self,market):
        from dataclasses import replace
        import json
        self.setup_market(market);self.block=False
        self.override=lambda after:self.batch(after,original_pages_complete=False)
        self.assertTrue(self.driver.start())
        def reached(count,status):
            self.until(lambda:len(self.calls)==count and self.health_state()["status"]==status and not self.health_state()["active"])
        reached(1,"MINUTE_SOURCE_UNVERIFIED")
        self.assertEqual(0,self.health_state()["completed_count"])
        self.override=lambda after:self.batch(after,self.original[:5]+self.original[6:])
        self.clock[0]+=5;reached(2,"MINUTE_GAP_UNVERIFIED")
        self.override=lambda after:self.batch(after,self.original[:-1]+(replace(self.original[-1],
            original_observed_at=self.clock_source()+timedelta(seconds=1)),))
        self.clock[0]+=5;reached(3,"MINUTE_SOURCE_UNVERIFIED")
        self.assertEqual([],self.callback_calls)
        # Duplicate native fields cannot be canonicalized last-wins.
        duplicated=replace(self.original[0],raw_json=self.original[0].raw_json[:-1]+',"volume":999}')
        self.override=lambda after:self.batch(after,(duplicated,)+self.original[1:])
        self.clock[0]+=5;reached(4,"MINUTE_SOURCE_UNVERIFIED")
        self.override=lambda after:self.batch(after)
        self.clock[0]+=5;reached(5,"MINUTE_ALL_ADMITTED_OR_OBSERVATION")
        self.until(lambda:len(self.callback_calls)==1)
        # Coherent changed native price with same minute/sequence is not
        # silently accepted, even if the source offers a full verified page.
        raw=json.loads(self.original[-1].raw_json);raw["volume"]=int(raw["volume"])+1
        changed=replace(self.original[-1],raw_json=json.dumps(raw,sort_keys=True))
        self.override=lambda after:self.batch(after,(changed,)) if market=="KR" else self.batch(after,(self.original[-1],),generation="new-unproven-generation")
        self.clock[0]+=5;reached(6,"MINUTE_REBUILD_REQUIRED")
        self.assertTrue(self.health_state()["rebuild_required"])
        self.assertEqual([],self.h.fake.requests)
        if market=="KR":self.assertEqual([],self.h.buy_fake.requests)
        self.assertEqual(1,len(self.callback_calls))
        self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        self.override=lambda after:self.batch(after,self.original[:-1]+(changed,)) if market=="KR" else self.batch(after,generation="new-unproven-generation")
        self.restart_driver()
        reached(7,"MINUTE_REBUILD_REQUIRED")
        self.assertTrue(self.health_state()["rebuild_required"]);self.assertEqual(1,len(self.callback_calls))
        self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        print("OWNED_NATIVE_MINUTE_NEGATIVE",dict(market=market,gap=True,partial=True,future=True,duplicate_field=True,
            correction=(market=="KR"),generation_change=(market=="US"),restart_conflict_rejected=True,orders=0),flush=True)

    def test_kr_missing_partial_future_correction_remain_unverified(self):self.actual_negative("KR")
    def test_us_missing_partial_future_correction_remain_unverified(self):self.actual_negative("US")

    def eight_source_driver(self,*,unverified_old=False):
        from dataclasses import replace
        from threading import Event
        self.setup_market("KR");h=self.h
        names=("000001","000002","000003","000004","000005","000006","000007",self.symbol)
        eligible=frozenset({self.symbol,"000002"} if unverified_old else {self.symbol})
        self.rt._workset=replace(self.rt._workset,observation_candidates=frozenset(names),entry_candidates=eligible)
        blocker=Event();quote_ready=Event();self.addCleanup(blocker.set);self.addCleanup(quote_ready.set)
        received=[];self.eight_received=received;self.eight_block=blocker;self.eight_quote=quote_ready
        if unverified_old:
            # Already durable original native minute from another source
            # generation; it has no confirmed replacement/retirement proof.
            b,w=adapt_rows(self.item,"KR",self.rt._entry.window.market_close)
            self.assertEqual(("QUEUED",),self.rt.offer_bars(((b,w),)))
        def original_source(scope,symbol,after):
            self.assertEqual(self.scope,scope);received.append(symbol)
            if symbol==names[0]:self.assertTrue(blocker.wait(15))
            if symbol==self.symbol:self.assertTrue(quote_ready.wait(15))
            return self.Batch(scope,symbol,self.source_id,"native-eight-"+symbol,after,
                self.original if after is None else (),True,True)
        self.source=self.Source(runtime=self.rt,read_minutes=original_source,evaluate_entry=self.evaluate_entry,
            clock=lambda:self.clock[0],interval=5,workers=2)
        self.driver=self.driver_cls(coordinator=self.coordinator,bridge=self.bridge,recovery=self.recovery,
            evaluate=h.evaluate,urgent_inputs=self.urgent,term=1,interval=.05,minute_entry=self.source)
        h.driver=self.driver;h.w.driver=self.driver;self.addCleanup(lambda:self.driver.stop(timeout=10))
        self.assertTrue(self.driver.start())
        self.until(lambda:names[0] in received and self.source.health()[names[0]]["active"])
        h.push(self.symbol,25,bid=24,ask=25,vwap=19)
        self.until(lambda:h.w.gate.read(self.scope,self.symbol,now=h.t.now,max_source_age=timedelta(seconds=3),
            max_observed_age=timedelta(seconds=3),require_two_sided=True) is not None)
        for s in h.symbols:h.push(s,100)
        self.until(lambda:all(self.driver.health()["protection"].get(s,{}).get("last_status")=="CANONICAL_KR_PB1_THRESHOLD_HOLD_RECORDED" for s in h.symbols))
        quote_ready.set()
        self.until(lambda:all(self.source.health()[s]["completed_count"]==len(self.original)
            for s in names[1:] if not (unverified_old and s==self.symbol)))
        if unverified_old:
            self.until(lambda:self.source.health()[self.symbol]["rebuild_required"])
            self.until(lambda:self.driver.health()["lanes"]["entry"]["last_status"]=="ENTRY_PENDING_SOURCE_UNPROVEN")
            self.assertEqual([],self.callback_calls)
            e=self.rt._inbox.events;k=self.rt._inbox.key(self.scope,Lane.ENTRY)
            with h.engine.connect() as db:
                rows=db.execute(sa.select(e.c.symbol,e.c.state).where(e.c.lane_key==k)).all()
            self.assertCountEqual([(self.symbol,"PENDING"),("000002","PENDING")],rows)
            self.assertEqual([],h.buy_fake.requests)
        else:
            self.until(lambda:hasattr(self,"transport") and self.transport.requests==["a"])
            self.assertEqual(1,len(self.callback_calls));self.assertEqual(1,self.source.health()[self.symbol]["offered"])
            self.assertTrue(all(self.source.health()[s]["offered"]==0 for s in names if s!=self.symbol))
        self.assertTrue(self.source.health()[names[0]]["active"])
        blocker.set();self.until(lambda:not self.source.health()[names[0]]["active"])
        self.assertEqual(8,len(received));self.assertEqual(8,len(set(received)))
        self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        print("OWNED_NATIVE_MINUTE_EIGHT_SCOPE",dict(candidates=8,source_blocked=1,other_sources_progress=7,
            protection=len(h.symbols),unverified_fifo_preserved=unverified_old,fake_buys=0 if unverified_old else 1,duplicates=0),flush=True)

    def test_eight_sources_one_blocked_native_protection_and_valid_buy(self):self.eight_source_driver()
    def test_eight_sources_unproved_older_head_remains_visible_and_fenced(self):self.eight_source_driver(unverified_old=True)


class ExactComposedExpiredEntry(unittest.TestCase):
    setup_market=OwnedNativeMinuteCandidate.setup_market
    batch=OwnedNativeMinuteCandidate.batch
    read=OwnedNativeMinuteCandidate.read
    until=OwnedNativeMinuteCandidate.until
    evaluate_entry=OwnedNativeMinuteCandidate.evaluate_entry
    health_state=OwnedNativeMinuteCandidate.health_state
    """Only the existing #834 implementation may retire a stale active head."""

    def setUp(self):
        import importlib.util
        if importlib.util.find_spec("trader.compact_core_v4.us_entry_expiry") is None:
            self.skipTest("exact #834 composed source required")
        OwnedNativeMinuteCandidate.setUp(self)

    def exact_expired(self,orphan):
        import json
        from tests.compact_core_v4.test_us_entry_advisory import build
        self.setup_market("US");h=self.h;c=h.c
        self.assertTrue(hasattr(self.rt._buy,"expiries"))
        self.assertEqual(("QUEUED",),self.rt.offer_bars(((c.item.bar,c.item.window),)))
        old=self.rt.claim_next(Lane.ENTRY,term=1).claim;self.assertIsNotNone(old)
        item,quote,now,rows=build(c.us,46,symbol=c.symbol)
        c.now=h.now=now;self.item=item
        from datetime import datetime
        self.original=tuple(self.Record(json.dumps(row,sort_keys=True),i,
            datetime.fromisoformat(row["time_et"])+timedelta(minutes=1),True) for i,row in enumerate(rows))
        # build() fixture attests exact original receipt=end and source g.
        self.override=lambda after:self.batch(after,self.original if after is None else (),generation="g")
        c.inputs=c.inputs|dict(quote=quote,limit_price=quote.ask)
        c.policy=c.policy|dict(snapshot_at=now,projected_risk=c.policy["projected_risk"]|dict(snapshot_at=now.isoformat()))
        c.quote=quote
        if orphan:
            with c.engine.begin() as db:
                db.execute(c.g.dispatch_journal.insert().values(attempt_id="unattributable",token_digest="f"*64,
                    action_key="e"*64,writer_term=1,snapshot_id="missing",status="POSSIBLE_SEND"))
        h.refresh();self.assertTrue(self.driver.start());self.assertTrue(self.entered.wait(5))
        for s in h.symbols:h.push(s,100)
        self.until(lambda:all(self.driver.health()["protection"].get(s,{}).get("last_status")=="CANONICAL_HOLD_RECORDED" for s in h.symbols))
        h.socket.incoming.append(c.native_packet(c.symbol,c.now-timedelta(seconds=1),quote.last,quote.bid,quote.ask))
        current=lambda:h.gate.read(c.us,c.symbol,now=c.now,max_source_age=timedelta(seconds=5),max_observed_age=timedelta(seconds=5),require_two_sided=True)
        self.until(lambda:current() is not None);c.inputs["quote"]=current()
        self.release.set()
        self.until(lambda:self.health_state()["completed_count"]==46)
        e=self.rt._inbox.events
        def old_row():
            with c.engine.connect() as db:return db.execute(sa.select(e).where(e.c.identity==old.identity)).mappings().one()
        if orphan:
            self.until(lambda:self.driver.health()["lanes"]["entry"]["last_status"]=="US_ENTRY_MINUTE_EXPIRY_UNPROVEN")
            self.assertEqual("CLAIMED",old_row()["state"]);self.assertEqual(old.token,old_row()["token"])
            self.assertEqual(0,c.count(self.rt._buy.expiries));self.assertEqual(1,c.count(c.g.dispatch_journal))
            self.assertEqual([],self.callback_calls)
        else:
            self.until(lambda:hasattr(self,"transport") and self.transport.requests==["a"])
            self.assertEqual(("NO_ORDER","US_NATIVE_ENTRY_MINUTE_EXPIRED"),(old_row()["state"],old_row()["no_order_reason"]))
            self.assertEqual(1,c.count(self.rt._buy.expiries));self.assertEqual(1,len(self.callback_calls))
            self.assertEqual(1,c.count(c.g.dispatch_journal));self.assertEqual(["a"],self.transport.requests)
        self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        print("OWNED_NATIVE_ENTRY_COMPOSED_EXPIRY",dict(orphan_possible_send=orphan,old_state=old_row()["state"],
            valid_current_callbacks=len(self.callback_calls),fake_buys=0 if orphan else 1,duplicates=0),flush=True)

    def test_composed_exact_expiry_advances_only_proven_old_head(self):self.exact_expired(False)
    def test_composed_orphan_possible_send_retains_old_active_head(self):self.exact_expired(True)

    # Do not silently rerun parent candidate methods within composed focused
    # selector. The workflow names only the two methods above.
