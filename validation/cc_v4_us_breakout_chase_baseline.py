"""Exact shared original BREAKOUT chase boundary, read-only/isolated cash only.

Original checked-in synthetic 34 native rows. Quote price and synthetic scope
are explicitly declared, not authenticated KIS evidence. No arm/dispatch,
no strategy parameter change, no operating approval or authority.
"""
import os,sys,json,hashlib
from datetime import datetime,timedelta,date
from decimal import Decimal,ROUND_FLOOR
from dataclasses import replace
from zoneinfo import ZoneInfo
from unittest.mock import patch
import unittest
assert os.environ["GITHUB_ACTIONS"]=="true" and os.environ["DRY_RUN"]=="1" and os.environ["ALLOW_REAL_ORDER"]=="0"
def guard(e,a):
    if e in {"socket.connect","socket.connect_ex","socket.getaddrinfo","socket.sendto","subprocess.Popen","os.system","os.exec","os.spawn","os.posix_spawn"}:raise RuntimeError("no external network or process")
sys.addaudithook(guard)
from trader.us.entry_timing.opportunity import (evaluate_price_opportunity,select_us_executable_buy_price,attach_opportunity_proof,pre_submit_timing_check,normalize_bars,effective_mode)
import test_us_price_aware_opening_entry_20261029 as original
NY=ZoneInfo("America/New_York");KST=ZoneInfo("Asia/Seoul")
DAY=original.DAY;NOW=datetime(2026,10,28,10,5,tzinfo=NY)
T=dict(min_opening_bars=30,min_rr=1.5,max_stop_distance=.025,max_spread=.003,max_chase=.008)
RAW=original.sample_native_rows();ROWS=normalize_bars(RAW,trade_date=DAY,now_et=NOW)
assert ROWS==original.sample_bars() and len(ROWS)==34
def canonical(x):return json.dumps(x,sort_keys=True,separators=(",",":"),allow_nan=False,default=str)
def q(last,bid,ask):return original.sample_quote(float(Decimal(last)),float(Decimal(bid)),float(Decimal(ask)))
def prep(pivot):return dict(breakout_pivot_price=float(Decimal(pivot)),timing_target_reference=100)
def decision(style,quote,pr):return evaluate_price_opportunity(style=style,trade_date=DAY,now_et=NOW,verified_bars=ROWS,quote=quote,prep=pr,**T)
def raw_chase(pivot):return Decimal(pivot)*(1+Decimal(str(T["max_chase"])))
def select(d,quote,request=None):
    # Exact current DA original default 0.005 band at final sizing.
    requested=round(quote["last"]*1.005,4) if request is None else float(Decimal(request))
    return select_us_executable_buy_price(requested_limit=requested,raw_cap=d["max_entry_price"],fresh_ask=quote["ask"],
            stop_reference=d["structural_stop_reference"],target_reference=d["structural_target_reference"],min_rr=T["min_rr"],max_stop_distance=T["max_stop_distance"])
def signed(d,price,fresh,*,age=1):
    assert effective_mode({"US_ENTRY_OPPORTUNITY_MODE":"ENFORCE","KIS_ENV":"practice","US_ENTRY_OPPORTUNITY_APPROVED":"1"})=="ENFORCE"
    # Identical original PRE-SUBMIT synthetic contract shape; no original
    # route_order call, broker, persistence or operational approval.
    intent={"symbol":"AMGN","side":"BUY","strategy_owner":"US_STANDARD","position_action":"NEW_POSITION_BUY",
        "client_order_key":"fixture-breakout","position_lifecycle_id":"ENTRY:US_STANDARD:AMGN","limit_price":price,"meta":{}}
    attach_opportunity_proof(intent,d,mode="ENFORCE",decision_epoch=NOW.timestamp())
    native=dict(last=fresh["last"],bid=fresh["bid"],ask=fresh["ask"],received_at=NOW.timestamp()+2-age)
    return pre_submit_timing_check(intent,now_epoch=NOW.timestamp()+2,fresh_ws_quote=native),intent
def vectors():
    result=[]
    # Original positive breakout pivot 95.5. One-cent variation at final
    # executable boundary; second synthetic pivot 95.0 gives exactly one
    # native-cent value on the mathematical chase threshold.
    cases=(
        ("near_chase","95.5","96.26","96.21","96.26","96.35","96.30","96.35",None,True),
        ("exact_chase","95.0","95.76","95.71","95.76","95.85","95.80","95.85",None,True),
        ("safe_cent","95.5","96.20","96.15","96.20","96.25","96.20","96.25","96.26",False),
    )
    for tag,pivot,last,bid,ask,fl,fb,fa,request,cross in cases:
        quote=q(last,bid,ask);pr=prep(pivot);d=decision("ENTRY_BREAKOUT",quote,pr)
        assert d["state"]=="READY" and d["broker_authorized"] is False,(tag,d)
        bound=raw_chase(pivot);assert Decimal(ask)<=bound
        price,reason=select(d,quote,request)
        assert reason=="EXECUTABLE_PRICE_VALID" and price is not None,(tag,price,reason,d)
        limit=Decimal(str(price));fresh=q(fl,fb,fa)
        check,intent=signed(d,price,fresh)
        assert check==(True,"TIMING_FRESH_PRICE_CONFIRMED"),(tag,check,d)
        assert (limit>bound) is cross and (Decimal(fa)>bound) is cross,(tag,limit,bound,fresh,d)
        if cross:
            assert Decimal(str(d["max_entry_price"]))>bound
            # Signed threshold exists but the price cap does not incorporate
            # the breakout pivot's chase boundary.
            assert intent["meta"]["us_entry_opportunity_v1"]["facts"]["thresholds"]["max_chase"]==T["max_chase"]
        assert signed(d,price,fresh,age=30)[0]==(False,"TIMING_WS_QUOTE_STALE")
        assert signed(d,price,q(str(limit+Decimal(".02")),str(limit),str(limit+Decimal(".02"))))[0]==(False,"TIMING_BROKER_PRICE_MOVED")
        assert signed(d,float(Decimal(str(d["max_entry_price"]))+Decimal(".01")),fresh)[0]==(False,"TIMING_PRICE_CAP_VIOLATED")
        result.append(dict(tag=tag,pivot=pivot,chase=str(bound),quote=quote,fresh=fresh,prep=pr,d=d,limit=str(limit),cross=cross,pre_submit=list(check)))
    for tag,pivot,last,bid,ask in (("over_last_cent","95.5","96.27","96.22","96.27"),("over_exact_cent","95.0","95.77","95.72","95.77")):
        quote=q(last,bid,ask);pr=prep(pivot);d=decision("ENTRY_BREAKOUT",quote,pr)
        assert (d["state"],d["reason"])==("WAIT","breakout_chase_too_large"),(tag,d)
        result.append(dict(tag=tag,pivot=pivot,chase=str(raw_chase(pivot)),quote=quote,prep=pr,d=d,limit=None,cross=False))
    for style,expected in (("ENTRY_PULLBACK","READY"),("ENTRY_VCP","NOT_APPLICABLE"),("TQQQ_INFINITE","NOT_APPLICABLE")):
        quote=original.sample_quote();d=decision(style,quote,{})
        assert d["state"]==expected
        result.append(dict(tag=style,quote=quote,prep={},d=d,limit=None,cross=False))
    return result

ARM=os.environ["CHASE_ARM"]
if ARM=="v4":
    from trader.compact_core_v4.decision_events import Scope,DecisionWorkset,ClockSource
    from trader.compact_core_v4.completed_bars import IncrementalBarWindow
    from trader.compact_core_v4.native_bar_adapter import adapt_verified_bar
    from trader.compact_core_v4.native_quote_adapter import adapt_native_quote
    from trader.compact_core_v4.us_native_trade_clock import native_us_trade_clock
    from trader.compact_core_v4.decision_inputs import bind_completed_bar
    from trader.compact_core_v4.us_entry_advisory import evaluate_us_entry_advisory
    import sqlalchemy as sa
    import test_us_session_runtime as fixture
    import test_us_verified_entry_policy as policy_fixture
    from trader.settlement.schema import applications
    def native(scope,symbol,quote):
        assert scope.trading_date==date.fromisoformat(DAY)
        start=NOW.replace(hour=9,minute=30);end=NOW.replace(hour=16,minute=0)
        w=IncrementalBarWindow(scope,symbol,"KIS_OVERSEAS_1M","fixture-bars",session_open=start)
        for i,row in enumerate(ROWS):
            at=datetime.fromisoformat(row["time_et"])
            bar=adapt_verified_bar(row,scope=scope,symbol=symbol,source="KIS_OVERSEAS_1M",generation="fixture-bars",local_sequence=i,
                observed_at=at+timedelta(minutes=1),session_open=start,session_close=end,verified_native_scope=True)
            assert bar is not None and w.add(bar)=="ADDED"
        receipt=NOW-timedelta(seconds=1);kst=receipt.astimezone(KST)
        clock=native_us_trade_clock(exchange="NASDAQ",local_day=receipt.strftime("%Y%m%d"),local_time=receipt.strftime("%H%M%S"),
            kst_day=kst.strftime("%Y%m%d"),kst_time=kst.strftime("%H%M%S"))
        assert clock is not None
        raw=dict(market="US",symbol=symbol,requested_symbol=symbol,source_identity="KIS_WS_PARSED_SYMBOL",source="KIS_WEBSOCKET_COLLECTOR",
            exchange="NASDAQ",collector_generation="fixture-q",received_at=receipt.timestamp(),last=str(quote["last"]),bid=str(quote["bid"]),ask=str(quote["ask"]),us_native_clock=clock)
        nq=adapt_native_quote(raw,scope=scope,symbol=symbol,expected_generation="fixture-q",local_sequence=1,expected_exchange="NASDAQ")
        assert nq is not None and nq.event.clock_source is ClockSource.NATIVE_EXCHANGE
        assert nq.event.observed_at==receipt and nq.event.source_at==receipt
        work=DecisionWorkset(scope,frozenset(),frozenset(),frozenset({symbol}),frozenset({symbol}))
        item=bind_completed_bar(bar,w.snapshot(),work)[0]
        return item,nq,NOW,ROWS
    class CashOnly(fixture.MandatoryEntryRuntime):
        def exercise(self,case):
            # Exact original isolated fixture's synthetic policy/ATR/cash
            # witnesses, same date before any claim. Replace only its
            # test-only bar builder by actual native adapter on above rows.
            self.scope=replace(self.scope,trading_date=date.fromisoformat(DAY))
            def build(scope,n,symbol):
                self.assertEqual(38,n);self.assertEqual(date.fromisoformat(DAY),scope.trading_date)
                return native(scope,symbol,case["quote"])
            with patch.object(policy_fixture,"build",side_effect=build):self.setup_runtime()
            self.assertEqual("AMGN",self.symbol)
            self.assertEqual(NOW,self.now)
            self.assertEqual(self.us.trading_date,date.fromisoformat(DAY))
            self.policy["candidate"]["entry_style"]="ENTRY_BREAKOUT"
            inputs=self.inputs|dict(style="ENTRY_BREAKOUT",prep=case["prep"],
                limit_price=Decimal(case["limit"]) if case["limit"] else self.quote.ask)
            r=self.runtime.reserve_verified_entry(self.claim,policy=self.policy,**inputs)
            expected="LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED" if case["limit"] else "US_NATIVE_ENTRY_NOT_READY"
            self.assertEqual(expected,r.status)
            if case["limit"]:
                with self.engine.connect() as db:
                    row=db.execute(sa.select(self.buy.reserved.c.price_micros,self.buy.reserved.c.qty,self.buy.reserved.c.terminal)).one()
                    self.assertEqual((int(Decimal(case["limit"])*1_000_000),2,False),tuple(row))
                self.assertEqual((1,1),(self.count(self.buy.reserved),self.count(self.g.actions)))
            else:self.assertEqual((0,0),(self.count(self.buy.reserved),self.count(self.g.actions)))
            self.assertEqual((0,0,0,0),(self.count(self.g.dispatch_journal),self.count(self.g.receipts),self.count(self.g.ack_bindings),self.count(applications)))
            return r.status
    rs=vectors()
    for c in rs:
        style=c["tag"] if c["tag"] in ("ENTRY_PULLBACK","ENTRY_VCP","TQQQ_INFINITE") else "ENTRY_BREAKOUT"
        item,nq,now,_=native(Scope("US","fixture:readonly",date.fromisoformat(DAY),"epoch"),"AMGN",c["quote"])
        got=evaluate_us_entry_advisory(item,quote=nq,now=now,style=style,prep=c["prep"],thresholds=T,verified_quote_owner=True,max_quote_age=timedelta(seconds=15))
        assert got==c["d"],(c["tag"],got,c["d"])
    for c in rs[:5]:
        t=CashOnly();t.setUp()
        try:c["isolated_cash"]=t.exercise(c)
        finally:
            try:t.tearDown()
            finally:t.doCleanups()
else:
    assert ARM=="da"
    rs=vectors()
print("BREAKOUT_CHASE_BASELINE "+canonical(dict(arm=ARM,rows=34,raw_sha=hashlib.sha256(canonical(RAW).encode()).hexdigest(),cases=rs,
    native_policy_source_shared=True,broker_authority=False,actual_orders=0,synthetic=True)),flush=True)
