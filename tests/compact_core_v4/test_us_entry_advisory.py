import unittest
from datetime import date,datetime,timedelta
from decimal import Decimal
from zoneinfo import ZoneInfo
from trader.compact_core_v4.decision_events import Scope,DecisionWorkset
from trader.compact_core_v4.native_bar_adapter import adapt_verified_bar
from trader.compact_core_v4.native_quote_adapter import adapt_native_quote
from trader.compact_core_v4.completed_bars import IncrementalBarWindow
from trader.compact_core_v4.decision_inputs import bind_completed_bar
from trader.compact_core_v4.us_entry_advisory import evaluate_us_entry_advisory,native_us_rows
from trader.us.entry_timing.opportunity import evaluate_price_opportunity

THRESHOLDS=dict(min_opening_bars=30,min_rr=1.5,max_stop_distance=.025,max_spread=.003,max_chase=.008)
PREP=dict(breakout_pivot_price=100.2,timing_target_reference=110)
NY=ZoneInfo("America/New_York")


def build(scope,n,skip=(),symbol="A",recent=15):
    at=datetime.combine(scope.trading_date,datetime.min.time(),tzinfo=NY).replace(hour=9,minute=30)
    w=IncrementalBarWindow(scope,symbol,"KIS_OVERSEAS_1M","g",session_open=at,recent_limit=recent)
    rows=[]
    for i in range(n):
        if i in skip:continue
        start=at+timedelta(minutes=i);end=start+timedelta(minutes=1)
        px=Decimal(109) if i<30 else Decimal(100)+Decimal(i%8)/10
        row=dict(time_et=start.isoformat(),open=float(px),high=float(px+Decimal(".05")),low=float(px-Decimal(".1")),close=float(px),volume=100.0,turnover=float(px*100))
        rows.append(row)
        bar=adapt_verified_bar(row,scope=scope,symbol=symbol,source="KIS_OVERSEAS_1M",generation="g",local_sequence=i,observed_at=end,session_open=at,session_close=at+timedelta(minutes=390),verified_native_scope=True)
        assert w.add(bar)=="ADDED"
    now=at+timedelta(minutes=n)
    raw=dict(market="US",symbol=symbol,requested_symbol=symbol,source_identity="KIS_WS_PARSED_SYMBOL",source="KIS_WEBSOCKET_COLLECTOR",exchange="NASD",collector_generation="q",received_at=now.timestamp(),last=str(px),bid=str(px-Decimal(".01")),ask=str(px+Decimal(".01")))
    quote=adapt_native_quote(raw,scope=scope,symbol=symbol,expected_generation="q",local_sequence=1,expected_exchange="NASD")
    work=DecisionWorkset(scope,frozenset(),frozenset(),frozenset({symbol}),frozenset({symbol}))
    return bind_completed_bar(bar,w.snapshot(),work)[0],quote,now,rows


class NativeUSParity(unittest.TestCase):
    def test_bounded_same_native_verdict_and_evidence_hash_all_sessions(self):
        scope=Scope("US","fake",date(2026,12,24),"epoch")
        ready=set()
        for n in (30,38,120,240,365,390):
            for style in ("ENTRY_PULLBACK","ENTRY_MOMENTUM","ENTRY_BREAKOUT","VCP"):
                with self.subTest(n=n,style=style):
                    item,q,now,rows=build(scope,n)
                    expected=evaluate_price_opportunity(style=style,trade_date=scope.trading_date.isoformat(),now_et=now,verified_bars=rows,quote=dict(last=float(q.last),bid=float(q.bid),ask=float(q.ask),source="KIS_WEBSOCKET_COLLECTOR",age_sec=0.),prep=PREP,**THRESHOLDS)
                    got=evaluate_us_entry_advisory(item,quote=q,now=now,style=style,prep=PREP,thresholds=THRESHOLDS,verified_quote_owner=True,max_quote_age=timedelta(seconds=15))
                    self.assertEqual(expected,got);self.assertLessEqual(len(native_us_rows(item,now)),45)
                    if got["state"]=="READY":ready.add(style)
        self.assertEqual({"ENTRY_PULLBACK","ENTRY_MOMENTUM","ENTRY_BREAKOUT"},ready)
    def test_opening_and_recent_missing_preserve_native_wait(self):
        scope=Scope("US","fake",date(2026,12,24),"epoch")
        for skip in ((3,), (117,)):
            item,q,now,rows=build(scope,120,skip)
            got=evaluate_us_entry_advisory(item,quote=q,now=now,style="ENTRY_PULLBACK",prep=PREP,thresholds=THRESHOLDS,verified_quote_owner=True,max_quote_age=timedelta(seconds=15))
            self.assertEqual("WAIT",got["state"])
            expected=evaluate_price_opportunity(style="ENTRY_PULLBACK",trade_date=scope.trading_date.isoformat(),now_et=now,verified_bars=rows,quote=dict(last=float(q.last),bid=float(q.bid),ask=float(q.ask),source="KIS_WEBSOCKET_COLLECTOR",age_sec=0.),prep=PREP,**THRESHOLDS)
            self.assertEqual(expected,got)
    def test_too_small_window_rejected(self):
        item,q,now,_=build(Scope("US","fake",date(2026,12,24),"epoch"),120,recent=5)
        with self.assertRaises(ValueError):native_us_rows(item,now)
