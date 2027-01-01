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
def decision(style,quote,pr,thresholds=T):return evaluate_price_opportunity(style=style,trade_date=DAY,now_et=NOW,verified_bars=ROWS,quote=quote,prep=pr,**thresholds)
def raw_chase(pivot):return Decimal(pivot)*(1+Decimal(str(T["max_chase"])))
def select(d,quote,request=None,thresholds=T):
    # Exact current DA original default 0.005 band at final sizing.
    requested=round(quote["last"]*1.005,4) if request is None else float(Decimal(request))
    return select_us_executable_buy_price(requested_limit=requested,raw_cap=d["max_entry_price"],fresh_ask=quote["ask"],
            stop_reference=d["structural_stop_reference"],target_reference=d["structural_target_reference"],min_rr=thresholds["min_rr"],max_stop_distance=thresholds["max_stop_distance"])
def signed(d,price,fresh,*,age=1):
    assert effective_mode({"US_ENTRY_OPPORTUNITY_MODE":"ENFORCE","KIS_ENV":"practice","US_ENTRY_OPPORTUNITY_APPROVED":"1"})=="ENFORCE"
    # Identical original PRE-SUBMIT synthetic contract shape; no original
    # route_order call, broker, persistence or operational approval.
    intent={"symbol":"AMGN","side":"BUY","strategy_owner":"US_STANDARD","position_action":"NEW_POSITION_BUY",
        "client_order_key":"fixture-breakout","position_lifecycle_id":"ENTRY:US_STANDARD:AMGN","limit_price":price,"meta":{}}
    attach_opportunity_proof(intent,d,mode="ENFORCE",decision_epoch=NOW.timestamp())
    native=dict(last=fresh["last"],bid=fresh["bid"],ask=fresh["ask"],received_at=NOW.timestamp()+2-age)
    return pre_submit_timing_check(intent,now_epoch=NOW.timestamp()+2,fresh_ws_quote=native),intent
from copy import deepcopy
from pathlib import Path
from trader.us.entry_timing.opportunity import _verify_timing_signal_and_binding
from trader.us.entry_exit_contract import verify_us_entry_exit_contract
ARCHIVE=Path(os.environ["CHASE_ARCHIVE"]);assert ARCHIVE.resolve().is_relative_to(Path(os.environ["RUNNER_TEMP"]).resolve())
archive_raw=ARCHIVE.read_bytes();arch=json.loads(archive_raw);assert arch["synthetic"] and not arch["order_authority"]
assert arch["source_blob"]=="c3ed8b699641274ab6d9c95cff1cadcd4ce4a0b2"
archive_hash=hashlib.sha256(archive_raw).hexdigest()
def check_legacy():
    for row in arch["legacy"]:
        intent=row["intent"];proof=intent["meta"]["us_entry_opportunity_v1"]
        assert proof["entry_family"]=="ENTRY_BREAKOUT" and "breakout_pivot_exact" not in proof["facts"]
        assert _verify_timing_signal_and_binding(intent,proof)
        assert verify_us_entry_exit_contract(row["contract"])
        assert pre_submit_timing_check(intent,now_epoch=NOW.timestamp()+2,fresh_ws_quote=row["fresh"])==(False,"TIMING_PROOF_INVALID")
        # Caller supplied unsigned pivot cannot repair old signed facts.
        changed=deepcopy(intent);changed["meta"]["breakout_pivot_price"]=row["pivot"]
        assert pre_submit_timing_check(changed,now_epoch=NOW.timestamp()+2,fresh_ws_quote=row["fresh"])==(False,"TIMING_PROOF_INVALID")
        assert _verify_timing_signal_and_binding(intent,proof) and verify_us_entry_exit_contract(row["contract"])
    assert hashlib.sha256(ARCHIVE.read_bytes()).hexdigest()==archive_hash
def signed_forgery(d,price,fresh,expected):
    # Newly created synthetic contradiction, not a rewrite of archived proof.
    altered=deepcopy(d);altered.pop("evidence_sha256",None)
    altered["evidence_sha256"]=hashlib.sha256(json.dumps(altered,sort_keys=True,separators=(",",":"),allow_nan=False).encode()).hexdigest()
    check,intent=signed(altered,price,fresh)
    assert _verify_timing_signal_and_binding(intent,intent["meta"]["us_entry_opportunity_v1"])
    assert check==(False,expected),(altered,check)
def fixed_vectors():
    result=[]
    cases=(
        ("near_chase","95.5","96.26","96.21","96.26","96.35",.008),
        ("exact_chase","95.0","95.76","95.71","95.76","95.85",.008),
        ("safe_cent","95.5","96.20","96.15","96.20","96.29",.008),
        ("existing_nondefault_wider","95.5","96.45","96.40","96.45","96.54",.01),
        ("existing_nondefault_narrower","95.5","95.97","95.92","95.97","96.06",.005),
        ("existing_tiny_positive","95.5","95.50","95.45","95.50","95.59",5e-324),
    )
    for tag,pivot,last,bid,ask,old_limit,max_chase in cases:
        thresholds=T|{"max_chase":max_chase};quote=q(last,bid,ask);pr=prep(pivot)
        d=decision("ENTRY_BREAKOUT",quote,pr,thresholds);assert d["state"]=="READY",(tag,d)
        from decimal import localcontext
        with localcontext() as ctx:
            ctx.prec=768
            bound=Decimal(str(float(Decimal(pivot))))*(Decimal(1)+Decimal(str(max_chase)))
        assert d["facts"]["breakout_pivot_exact"]==str(Decimal(str(float(Decimal(pivot)))))
        assert d["facts"]["breakout_chase_ceiling_exact"]==str(bound)
        assert Decimal(str(d["max_entry_price"]))==bound.quantize(Decimal(".0001"),rounding=ROUND_FLOOR),(tag,d,bound)
        price,reason=select(d,quote,thresholds=thresholds);assert reason=="EXECUTABLE_PRICE_VALID"
        limit=Decimal(str(price));assert limit==bound.quantize(Decimal(".01"),rounding=ROUND_FLOOR) and limit>=Decimal(ask),(tag,d,limit)
        fresh=q(str(limit),str(limit-Decimal(".05")),str(limit))
        check,intent=signed(d,price,fresh);assert check==(True,"TIMING_FRESH_PRICE_CONFIRMED")
        assert Decimal(old_limit)>bound
        above=q(old_limit,str(Decimal(old_limit)-Decimal(".05")),old_limit)
        assert signed(d,price,above)[0]==(False,"TIMING_BROKER_PRICE_MOVED")
        assert signed(d,float(Decimal(old_limit)),above)[0]==(False,"TIMING_PRICE_CAP_VIOLATED")
        assert signed(d,price,fresh,age=30)[0]==(False,"TIMING_WS_QUOTE_STALE")
        # Original exact signed cap cannot be tampered without original hash.
        tampered=deepcopy(intent);tampered["meta"]["us_entry_opportunity_v1"]["facts"]["breakout_pivot_exact"]="999"
        assert pre_submit_timing_check(tampered,now_epoch=NOW.timestamp()+2,fresh_ws_quote=dict(last=fresh["last"],bid=fresh["bid"],ask=fresh["ask"],received_at=NOW.timestamp()+1))==(False,"TIMING_PROOF_INVALID")
        result.append(dict(tag=tag,style="ENTRY_BREAKOUT",pivot=pivot,chase=str(bound),quote=quote,prep=pr,d=d,limit=str(limit),old_limit=old_limit,thresholds=thresholds))
        # Actual old over-chase reservation price and a safe fresh cent both
        # exercise the native V4 fixture separately with identical inputs.
    exact=result[1];d=exact["d"];fresh=q("95.76","95.71","95.76")
    tiny=dict(fresh,ask=95.760000001)
    assert signed(d,95.76,tiny)[0]==(False,"TIMING_BROKER_PRICE_MOVED")
    raw_tiny=dict(fresh,ask="95.76000000000000001")
    assert signed(d,95.76,raw_tiny)[0]==(False,"TIMING_BROKER_PRICE_MOVED")
    assert signed(d,"95.76000000000000001",fresh)[0]==(False,"TIMING_PRICE_CAP_VIOLATED")
    bad=deepcopy(d);bad["max_entry_price"]="95.76000000000000001"
    signed_forgery(bad,95.76,fresh,"TIMING_PRICE_CAP_VIOLATED")
    # Finite enormous signed price previously reached Decimal.quantize and
    # raised. Both beyond-bound and internally coherent huge-cap variants now
    # fail with typed existing cap denial, never a caller-stalling exception.
    bad=deepcopy(d);bad["max_entry_price"]=1e100
    signed_forgery(bad,1e100,fresh,"TIMING_PRICE_CAP_VIOLATED")
    bad=deepcopy(d);bad["max_entry_price"]=1e100
    bad["facts"]["breakout_pivot_exact"]="1E+100";bad["facts"]["breakout_chase_ceiling_exact"]="1.008E+100"
    signed_forgery(bad,1e100,fresh,"TIMING_PRICE_CAP_VIOLATED")
    for changes in (
        {"breakout_pivot_exact":None},{"breakout_pivot_exact":"NaN"},{"breakout_pivot_exact":"1e999"},
        {"breakout_pivot_exact":"095.0"},{"breakout_chase_ceiling_exact":"95.77"},
        {"thresholds":d["facts"]["thresholds"]|{"max_chase":.051}},
        {"thresholds":d["facts"]["thresholds"]|{"max_chase":"0.008"}},
    ):
        bad=deepcopy(d);bad["facts"].update(changes);signed_forgery(bad,95.76,fresh,"TIMING_PROOF_INVALID")
    bad=deepcopy(d);bad["facts"].pop("breakout_pivot_exact")
    signed_forgery(bad,95.76,fresh,"TIMING_PROOF_INVALID")
    bad=deepcopy(d);bad["max_entry_price"]=95.85
    signed_forgery(bad,95.85,q("95.85","95.80","95.85"),"TIMING_PRICE_CAP_VIOLATED")
    for tag,pivot,last,bid,ask,mc in (("above_near","95.5","96.27","96.22","96.27",.008),
        ("above_exact","95.0","95.77","95.72","95.77",.008),("above_wider","95.5","96.46","96.41","96.46",.01),
        ("above_narrow","95.5","95.98","95.93","95.98",.005)):
        thresholds=T|{"max_chase":mc};quote=q(last,bid,ask);pr=prep(pivot);d=decision("ENTRY_BREAKOUT",quote,pr,thresholds)
        assert (d["state"],d["reason"])==("WAIT","breakout_chase_too_large"),(tag,d)
        result.append(dict(tag=tag,style="ENTRY_BREAKOUT",pivot=pivot,quote=quote,prep=pr,d=d,limit=None,thresholds=thresholds))
    raw_quote=q("95.76","95.71","95.76")|{"ask":"95.76000000000000001"}
    pr=prep("95.0");d=decision("ENTRY_BREAKOUT",raw_quote,pr)
    assert (d["state"],d["reason"])==("WAIT","breakout_chase_too_large"),d
    result.append(dict(tag="raw_native_precision_above",style="ENTRY_BREAKOUT",pivot="95.0",quote=raw_quote,prep=pr,d=d,limit=None,thresholds=T))
    for style in ("ENTRY_PULLBACK","ENTRY_MOMENTUM","ENTRY_VCP","TQQQ_INFINITE"):
        quote=original.sample_quote();d=decision(style,quote,{})
        assert d==arch["non_breakout"][style],(style,d,arch["non_breakout"][style])
        result.append(dict(tag=style,style=style,quote=quote,prep={},d=d,limit=None,thresholds=T))
    # Missing pivot never reconstructed from unrelated style or source.
    missing=decision("ENTRY_BREAKOUT",original.sample_quote(),{})
    assert (missing["state"],missing["reason"])==("WAIT","prep_pivot_missing")
    check_legacy()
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
                limit_price=Decimal(case["attempted_limit"]) if "attempted_limit" in case else Decimal(case["limit"]) if case["limit"] else self.quote.ask,
                thresholds=case["thresholds"])
            r=self.runtime.reserve_verified_entry(self.claim,policy=self.policy,**inputs)
            expected=case.get("expected_cash","LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED" if case["limit"] else "US_NATIVE_ENTRY_NOT_READY")
            self.assertEqual(expected,r.status)
            if expected=="LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED":
                with self.engine.connect() as db:
                    row=db.execute(sa.select(self.buy.reserved.c.price_micros,self.buy.reserved.c.qty,self.buy.reserved.c.terminal)).one()
                    self.assertEqual((int(Decimal(case["limit"])*1_000_000),2,False),tuple(row))
                self.assertEqual((1,1),(self.count(self.buy.reserved),self.count(self.g.actions)))
            else:self.assertEqual((0,0),(self.count(self.buy.reserved),self.count(self.g.actions)))
            self.assertEqual((0,0,0,0),(self.count(self.g.dispatch_journal),self.count(self.g.receipts),self.count(self.g.ack_bindings),self.count(applications)))
            return r.status
rs=fixed_vectors()
if ARM=="v4":
    for c in rs:
        item,nq,now,_=native(Scope("US","fixture:readonly",date.fromisoformat(DAY),"epoch"),"AMGN",c["quote"])
        got=evaluate_us_entry_advisory(item,quote=nq,now=now,style=c["style"],prep=c["prep"],thresholds=c["thresholds"],verified_quote_owner=True,max_quote_age=timedelta(seconds=15))
        assert got==c["d"],(c["tag"],got,c["d"])
    for c in rs[:11]:
        t=CashOnly();t.setUp()
        try:c["isolated_cash"]=t.exercise(c)
        finally:
            try:t.tearDown()
            finally:t.doCleanups()
        if c.get("old_limit"):
            t=CashOnly();t.setUp()
            try:c["old_over_chase_cash"]=t.exercise(c|{"attempted_limit":c["old_limit"],"expected_cash":"US_NATIVE_ENTRY_PRICE_UNPROVEN"})
            finally:
                try:t.tearDown()
                finally:t.doCleanups()
else:assert ARM=="da"
print("BREAKOUT_CHASE_FIXED "+canonical(dict(arm=ARM,rows=34,cases=rs,legacy_signed_readable=True,legacy_new_submit_denied=True,archive_unchanged=True,
    archive_sha=archive_hash,broker_authority=False,actual_orders=0,synthetic=True)),flush=True)
