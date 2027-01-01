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
from pathlib import Path
from dataclasses import asdict
import sqlalchemy as sa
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
from trader.compact_core_v4.decision_payload import encode,decode,event_identity,_event,_dump,_scope,_load_event,_unique_object
from trader.compact_core_v4.buy_decision_handoff import IsolatedBuyDecisionHandoff
from trader.compact_core_v4.reservation_gateway import IsolatedReservationGateway
from trader.compact_core_v4.buy_cash_gate import IsolatedBuyCashGate
from trader.compact_core_v4.us_session_runtime import IsolatedUSSessionRuntime
from trader.compact_core_v4.holding_ownership import verify_holdings
from trader.execution_state import SemanticActionIdentity
from trader.settlement.schema import metadata as settlement_md,evidence
from test_us_session_gate import plan
from decimal import localcontext
from copy import deepcopy
import ipaddress
assert os.environ["CC_V4_ISOLATED_PG"]=="1"
PATH=Path(os.environ["CHASE_WITNESS"]);assert PATH.resolve().is_relative_to(Path(os.environ["RUNNER_TEMP"]).resolve())
CASE=os.environ["CHASE_WITNESS_CASE"];assert CASE in ("cross","safe","pullback")
EXPECTED_SCOPE=Scope("US","practice:fake:01",date.fromisoformat(DAY),"epoch")
ATTEMPT="a";SYMBOL="AMGN"
def hex64(x):return isinstance(x,str) and len(x)==64 and all(v in "0123456789abcdef" for v in x)
def digest(s):return hashlib.sha256(s.encode()).hexdigest()
class Capture(fixture.MandatoryEntryRuntime):
    def exercise(self):
        style="ENTRY_PULLBACK" if CASE=="pullback" else "ENTRY_BREAKOUT"
        pr={} if CASE=="pullback" else prep("95.5")
        quote=original.sample_quote() if CASE=="pullback" else q("96.26","96.21","96.26") if CASE=="cross" else q("96.20","96.15","96.20")
        d=decision(style,quote,pr);self.assertEqual("READY",d["state"])
        price,reason=select(d,quote,"96.26" if CASE=="safe" else None)
        self.assertEqual("EXECUTABLE_PRICE_VALID",reason)
        self.scope=replace(self.scope,trading_date=date.fromisoformat(DAY))
        with patch.object(policy_fixture,"build",side_effect=lambda scope,n,symbol:native(scope,symbol,quote)):self.setup_runtime()
        self.assertEqual(EXPECTED_SCOPE,self.us);self.policy["candidate"]["entry_style"]=style
        captures=[];original_fn=IsolatedBuyDecisionHandoff.reserve_us_native_advisory
        def observe(handoff,claim,*,quote,now,style,prep,thresholds,verified_quote_owner,max_quote_age,policy_witness,**reservation):
            # Capture before the original function's real cash transaction.
            # This synthetic observer never returns authority or modifies input.
            payload,bar_digest=encode(claim.item)
            observed=evaluate_us_entry_advisory(claim.item,quote=quote,now=now,style=style,prep=prep,thresholds=thresholds,
                verified_quote_owner=verified_quote_owner,max_quote_age=max_quote_age)
            timing=_dump(["US_NATIVE_TIMING_V1",bar_digest,_event(quote.event),str(quote.last),str(quote.bid),str(quote.ask),
                now.isoformat(),style,prep,thresholds,str(max_quote_age),policy_witness,observed])
            ident=reservation["identity"];i=asdict(ident);i["trade_date"]=ident.trade_date.isoformat()
            captures.append(_dump(dict(version="FIXTURE_ORIGINAL_NATIVE_TIMING_CAPTURE_V1",synthetic=True,broker_authenticated=False,
                order_authority=False,capture_phase="BEFORE_ORIGINAL_RESERVATION",scope=_scope(claim.scope),event_id=claim.identity,
                event_digest=bar_digest,event_payload=payload,timing=timing,native_evidence=digest(timing),
                semantic_identity=i,action_key=ident.action_key,attempt_id=reservation["attempt_id"],client_key=reservation["client_order_key"],
                qty=reservation["qty"],limit_price=str(reservation["limit_price"]),max_quote_age_seconds=max_quote_age.total_seconds())))
            return original_fn(handoff,claim,quote=quote,now=now,style=style,prep=prep,thresholds=thresholds,
                verified_quote_owner=verified_quote_owner,max_quote_age=max_quote_age,policy_witness=policy_witness,**reservation)
        with patch.object(IsolatedBuyDecisionHandoff,"reserve_us_native_advisory",new=observe):
            result=self.runtime.reserve_verified_entry(self.claim,policy=self.policy,**(self.inputs|dict(style=style,prep=pr,limit_price=Decimal(str(price)))))
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",result.status)
        self.assertEqual(1,len(captures));raw=captures[0];c=json.loads(raw)
        with self.engine.connect() as db:
            out=db.execute(sa.select(self.runtime._buy.outcomes)).mappings().one()
            self.assertEqual((c["event_id"],c["native_evidence"],c["action_key"],c["attempt_id"],c["client_key"],c["qty"]),
                (out["identity"],out["native_evidence"],out["action_key"],out["attempt_id"],out["client_key"],out["qty"]))
        self.assertEqual((0,0,0),(self.count(self.g.dispatch_journal),self.count(self.g.receipts),self.count(applications)))
        self.assertFalse(PATH.exists());PATH.write_text(raw);PATH.with_suffix(".sha256").write_text(digest(raw))
        print("BREAKOUT_CONTEMPORANEOUS_CAPTURE "+canonical(dict(case=CASE,price=str(price),original_native_evidence=c["native_evidence"],
            archive_sha=digest(raw),before_reservation=True,actual_outcome_match=True,broker_authenticated=False,order_authority=False)),flush=True)

def verify_readonly(db,runtime,raw):
    """Classify exact original captured synthetic evidence only; NEVER arm."""
    if raw is None:return "ORIGINAL_WITNESS_MISSING"
    if type(raw) is not str or len(raw)>200_000:return "ORIGINAL_WITNESS_INVALID"
    g=runtime._gateway;buy=runtime._cash_gate;account=hashlib.sha256(EXPECTED_SCOPE.account.encode()).hexdigest()
    try:
        c=json.loads(raw,object_pairs_hook=_unique_object)
        fields={"version","synthetic","broker_authenticated","order_authority","capture_phase","scope","event_id","event_digest","event_payload","timing","native_evidence","semantic_identity","action_key","attempt_id","client_key","qty","limit_price","max_quote_age_seconds"}
        if (type(c) is not dict or set(c)!=fields or _dump(c)!=raw or c["version"]!="FIXTURE_ORIGINAL_NATIVE_TIMING_CAPTURE_V1"
            or c["synthetic"] is not True or c["broker_authenticated"] is not False or c["order_authority"] is not False
            or c["capture_phase"]!="BEFORE_ORIGINAL_RESERVATION" or c["scope"]!=_scope(EXPECTED_SCOPE)
            or c["attempt_id"]!=ATTEMPT or type(c["qty"]) is not int or c["qty"]!=2
            or not all(hex64(c[k]) for k in ("event_id","event_digest","native_evidence","action_key"))
            or type(c["event_payload"]) is not str or type(c["timing"]) is not str
            or digest(c["timing"])!=c["native_evidence"]):return "ORIGINAL_WITNESS_INVALID"
        si=dict(c["semantic_identity"]);si["trade_date"]=date.fromisoformat(si["trade_date"]);ident=SemanticActionIdentity(**si)
        if (ident.action_key!=c["action_key"] or ident.env!="practice" or ident.market!="US" or ident.account_id!=account
            or ident.trading_epoch_id!=EXPECTED_SCOPE.epoch or ident.strategy_owner!="US_STANDARD" or ident.lifecycle_id!="newAMGN"
            or ident.action!="ENTRY" or ident.trade_date!=EXPECTED_SCOPE.trading_date):return "ORIGINAL_WITNESS_INVALID"
        o=runtime._buy.outcomes;e=runtime._inbox.events
        rows=db.execute(sa.select(o,e).select_from(o.outerjoin(e,e.c.identity==o.c.identity)).where(sa.or_(
            o.c.attempt_id==ATTEMPT,o.c.action_key==ident.action_key,o.c.identity==c["event_id"],o.c.client_key==c["client_key"])).limit(2)).mappings().all()
        if len(rows)!=1:return "ORIGINAL_DURABLE_LINK_UNPROVEN"
        r=rows[0]
        if (r[o.c.identity]!=c["event_id"] or r[o.c.digest]!=c["event_digest"] or r[o.c.native_evidence]!=c["native_evidence"]
            or r[o.c.action_key]!=ident.action_key or r[o.c.attempt_id]!=ATTEMPT or r[o.c.client_key]!=c["client_key"] or r[o.c.qty]!=c["qty"]
            or r[e.c.payload]!=c["event_payload"] or r[e.c.digest]!=c["event_digest"] or r[e.c.symbol]!=SYMBOL or r[e.c.state]!="DONE"
            or r[e.c.token] is not None or r[e.c.term] is not None):return "ORIGINAL_DURABLE_LINK_UNPROVEN"
        item=decode(c["event_payload"],c["event_digest"])
        if item.event.scope!=EXPECTED_SCOPE or item.event.symbol!=SYMBOL or event_identity(item)!=c["event_id"] or encode(item)!=(c["event_payload"],c["event_digest"]):return "ORIGINAL_DURABLE_LINK_UNPROVEN"
        price=Decimal(c["limit_price"])
        if not price.is_finite() or price<=0 or price.quantize(Decimal(".01"))!=price or price*1_000_000!=r[o.c.price_micros]:return "ORIGINAL_DURABLE_LINK_UNPROVEN"
        br=db.execute(sa.select(buy.reserved).where(buy.reserved.c.attempt_id==ATTEMPT)).mappings().one_or_none()
        a=db.execute(sa.select(g.actions).where(g.actions.c.action_key==ident.action_key)).mappings().one_or_none()
        t=db.execute(sa.select(g.attempts).where(g.attempts.c.action_key==ident.action_key).limit(2)).mappings().all()
        expected_action=dict(env=ident.env,market=ident.market,account_id=ident.account_id,trading_epoch_id=ident.trading_epoch_id,
            strategy_owner=ident.strategy_owner,lifecycle_id=ident.lifecycle_id,action=ident.action,action_instance=ident.action_instance,trade_date=ident.trade_date)
        if (br is None or a is None or any(a[k]!=v for k,v in expected_action.items()) or len(t)!=1 or br["market"]!="US" or br["account"]!=account or br["symbol"]!=SYMBOL or br["epoch"]!=EXPECTED_SCOPE.epoch
            or br["action_key"]!=ident.action_key or br["client_key"]!=c["client_key"] or br["qty"]!=c["qty"] or br["price_micros"]!=r[o.c.price_micros]
            or br["currency"]!="USD" or br["terminal"] is not False or br["filled_qty"]!=0 or br["filled_cost_micros"]!=0
            or br["writer_term"]!=1 or br["native_economics_mode"] is not None or br["native_kr_order_required"] is not False
            or br["native_infinite_buy_proof"] is not None or br["native_tqqq_buy_proof"] is not None or br["infinite_trade_date"] is not None
            or a["active_attempt_id"]!=ATTEMPT or a["action_state"]!="IN_FLIGHT" or a["claim_conflicts"]!=0
            or a["target_qty"]!=c["qty"] or a["cumulative_filled_qty"]!=0 or a["remaining_target_qty"]!=c["qty"] or a["filled_qty_before_attempt"]!=0
            or t[0]["action_key"]!=ident.action_key or t[0]["attempt_id"]!=ATTEMPT or t[0]["attempt_no"]!=1 or t[0]["attempt_state"]!="CREATED"
            or t[0]["client_order_key"]!=c["client_key"] or t[0]["requested_qty"]!=c["qty"]
            or t[0]["authoritative"] is not False or t[0]["cumulative_filled_qty"] is not None):return "ORIGINAL_DURABLE_LINK_UNPROVEN"
        def hit(table,predicate):return db.execute(sa.select(table.c.attempt_id).where(predicate).limit(1)).first() is not None
        def scoped_client(table):
            return sa.and_(table.c.market=="US",table.c.account==account,table.c.client_key==c["client_key"])
        # Exact current unarmed read-only negative anchors, not an order permit.
        # Any same-account client alias across strategy/epoch is contradictory.
        if db.execute(sa.select(g.attempts.c.attempt_id).select_from(g.attempts.join(g.actions,g.actions.c.action_key==g.attempts.c.action_key)).where(
            g.attempts.c.attempt_id!=ATTEMPT,g.attempts.c.client_order_key==c["client_key"],g.actions.c.env=="practice",g.actions.c.market=="US",g.actions.c.account_id==account).limit(1)).first():return "ORIGINAL_DURABLE_LINK_UNPROVEN"
        for tab in (g.reservations,g.local_no_send):
            if hit(tab,sa.or_(tab.c.attempt_id==ATTEMPT,tab.c.action_key==ident.action_key,scoped_client(tab))):return "ORIGINAL_ALREADY_STARTED_UNPROVEN"
        if hit(buy.reserved,sa.and_(buy.reserved.c.attempt_id!=ATTEMPT,sa.or_(buy.reserved.c.action_key==ident.action_key,scoped_client(buy.reserved)))):return "ORIGINAL_DURABLE_LINK_UNPROVEN"
        j=g.dispatch_journal
        if hit(j,sa.or_(j.c.attempt_id==ATTEMPT,j.c.action_key==ident.action_key)):return "ORIGINAL_ALREADY_STARTED_UNPROVEN"
        if hit(g.cancel_proofs,g.cancel_proofs.c.attempt_id==ATTEMPT) or hit(g.tqqq_cancel_proofs,g.tqqq_cancel_proofs.c.attempt_id==ATTEMPT):return "ORIGINAL_ALREADY_STARTED_UNPROVEN"
        ack=g.ack_bindings
        if hit(ack,sa.or_(ack.c.attempt_id==ATTEMPT,scoped_client(ack))):return "ORIGINAL_ALREADY_STARTED_UNPROVEN"
        rec=g.receipts
        if hit(rec,sa.or_(rec.c.attempt_id==ATTEMPT,rec.c.body["attempt_id"].as_string()==ATTEMPT,
            sa.and_(rec.c.market=="US",rec.c.account==account,rec.c.body["observation"]["client_order_key"].as_string()==c["client_key"]),
            sa.and_(rec.c.body["identity"]["market"].as_string()=="US",rec.c.body["identity"]["account_id"].as_string()==account,rec.c.body["observation"]["client_order_key"].as_string()==c["client_key"]))):return "ORIGINAL_ALREADY_STARTED_UNPROVEN"
        other=runtime._sell.outcomes
        if db.execute(sa.select(other.c.attempt_id).where(sa.or_(other.c.attempt_id==ATTEMPT,other.c.action_key==ident.action_key,other.c.identity==c["event_id"])).limit(1)).first():return "ORIGINAL_DURABLE_LINK_UNPROVEN"
        for tab in (applications,evidence):
            if db.execute(sa.select(tab.c.client_order_key).where(tab.c.account_scope==account,tab.c.client_order_key==c["client_key"]).limit(1)).first():return "ORIGINAL_ALREADY_STARTED_UNPROVEN"
        p=json.loads(c["timing"],object_pairs_hook=_unique_object)
        if (type(p) is not list or len(p)!=13 or _dump(p)!=c["timing"] or p[0]!="US_NATIVE_TIMING_V1" or p[1]!=c["event_digest"]
            or not hex64(p[11]) or type(p[8]) is not dict or type(p[9]) is not dict or type(p[12]) is not dict):return "ORIGINAL_WITNESS_INVALID"
        qe=_load_event(p[2]);observed=datetime.fromisoformat(p[6]);age=timedelta(seconds=c["max_quote_age_seconds"])
        if (_event(qe)!=p[2] or qe.scope!=EXPECTED_SCOPE or qe.symbol!=SYMBOL or qe.kind.value!="QUOTE" or qe.source_id!="US_WS_COLLECTOR"
            or type(c["max_quote_age_seconds"]) not in (int,float) or not 0<c["max_quote_age_seconds"]<=15 or str(age)!=p[10] or not timedelta(0)<=observed-qe.source_at<=age or not timedelta(0)<=observed-qe.observed_at<=age):return "ORIGINAL_WITNESS_INVALID"
        qlast,qbid,qask=map(Decimal,p[3:6]);d=p[12];unsigned={k:v for k,v in d.items() if k!="evidence_sha256"}
        if (not all(x.is_finite() and x>0 for x in (qlast,qbid,qask)) or qask<qbid
            or d.get("evidence_sha256")!=digest(_dump(unsigned)) or d.get("entry_family")!=p[7] or d.get("state")!="READY"
            or d.get("broker_authorized") is not False or d.get("facts",{}).get("thresholds")!=p[9]):return "ORIGINAL_WITNESS_INVALID"
        # Original historical input association ONLY. No present quote, BUY
        # authority or strategy evaluation is manufactured from this archive.
        if p[7] in ("ENTRY_PULLBACK","ENTRY_MOMENTUM"):return "ORIGINAL_NON_BREAKOUT_CLASSIFIED"
        if p[7]!="ENTRY_BREAKOUT":return "ORIGINAL_WITNESS_INVALID"
        pivot=Decimal(str(p[8].get("breakout_pivot_price") or p[8].get("pivot_price")));mc=Decimal(str(p[9]["max_chase"]))
        if not pivot.is_finite() or pivot<=0 or not mc.is_finite() or not 0<mc<=Decimal(".05"):return "ORIGINAL_WITNESS_INVALID"
        with localcontext() as ctx:
            ctx.prec=768
            bound=pivot*(1+mc)
        return "ORIGINAL_BREAKOUT_OVER_CHASE" if price>bound else "ORIGINAL_BREAKOUT_WITHIN_CHASE"
    except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,RecursionError,sa.exc.SQLAlchemyError):
        return "ORIGINAL_WITNESS_INVALID"

def consume():
    raw=PATH.read_text();assert digest(raw)==PATH.with_suffix(".sha256").read_text()
    engine=sa.create_engine("postgresql+psycopg2://postgres:postgres@127.0.0.1:5432/cc_v4_isolated");runtime=None;g=None
    try:
        with engine.connect() as db:
            who=db.execute(sa.text("SELECT current_database(),current_user,inet_server_addr()::text,inet_server_port()")).one()
            assert who[0]=="cc_v4_isolated" and who[1]=="postgres" and who[3]==5432 and ipaddress.ip_interface(who[2]).ip.is_private
        g=IsolatedReservationGateway(engine);buy=IsolatedBuyCashGate(g)
        work=DecisionWorkset(EXPECTED_SCOPE,frozenset(),frozenset(),frozenset({SYMBOL}),frozenset({SYMBOL}))
        runtime=IsolatedUSSessionRuntime(gateway=g,cash_gate=buy,window=plan(EXPECTED_SCOPE),workset=work,clock=lambda:NOW+timedelta(seconds=1),writer_term=1)
        tables=(g.actions,g.attempts,buy.reserved,g.dispatch_journal,g.receipts,g.ack_bindings,g.custody,buy.cash,
            runtime._inbox.events,runtime._buy.outcomes,runtime._sell.outcomes,applications,evidence,g.reservations,g.local_no_send,g.cancel_proofs,g.tqqq_cancel_proofs)
        def snapshot(db):return [list(map(dict,db.execute(sa.select(t).order_by(*list(t.primary_key.columns))).mappings())) for t in tables]
        with engine.connect() as db:
            tx=db.begin()
            try:
                db.execute(sa.text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"));assert db.execute(sa.text("SHOW transaction_read_only")).scalar_one()=="on" and db.execute(sa.text("SHOW transaction_isolation")).scalar_one()=="repeatable read"
                before=snapshot(db)
                assert verify_readonly(db,runtime,None)=="ORIGINAL_WITNESS_MISSING"
                assert verify_readonly(db,runtime,"{")=="ORIGINAL_WITNESS_INVALID"
                c=json.loads(raw)
                negatives=[]
                for key,value in (("scope",["US","foreign",DAY,"epoch"]),("event_id","a"*64),("client_key","foreign"),
                    ("qty",3),("limit_price","100.00"),("attempt_id","foreign"),("capture_phase","RECONSTRUCTED_AFTER_RESTART")):
                    negatives.append(_dump(c|{key:value}))
                for index,value in ((5,"100"),(7,"ENTRY_VCP"),(8,{"breakout_pivot_price":500,"timing_target_reference":600})):
                    p=json.loads(c["timing"]);p[index]=value;t=_dump(p);negatives.append(_dump(c|{"timing":t,"native_evidence":digest(t)}))
                for negative in negatives:
                    assert verify_readonly(db,runtime,negative) not in ("ORIGINAL_BREAKOUT_OVER_CHASE","ORIGINAL_BREAKOUT_WITHIN_CHASE","ORIGINAL_NON_BREAKOUT_CLASSIFIED")
                expected={"cross":"ORIGINAL_BREAKOUT_OVER_CHASE","safe":"ORIGINAL_BREAKOUT_WITHIN_CHASE","pullback":"ORIGINAL_NON_BREAKOUT_CLASSIFIED"}[CASE]
                actual=verify_readonly(db,runtime,raw);assert actual==expected,(actual,expected,json.loads(raw))
                assert before==snapshot(db)
                print("BREAKOUT_ORIGINAL_WITNESS_READONLY "+canonical(dict(case=CASE,classification=actual,missing_unavailable=True,
                    invalid_denied=1+len(negatives),original_archive_unchanged=digest(PATH.read_text())==PATH.with_suffix(".sha256").read_text(),
                    exact_durable_rows_unchanged=True,read_only_transaction=True,captured_synthetic_origin=True,broker_authenticated=False,new_order_authority=False,actual_orders=0)),flush=True)
            finally:tx.rollback()
        # Adversarial rows are injected only in the disposable test schema,
        # then restored byte-for-value. Every verifier invocation remains a
        # separate genuine repeatable-read/read-only transaction.
        c=json.loads(raw);account=hashlib.sha256(EXPECTED_SCOPE.account.encode()).hexdigest()
        with engine.connect() as db:
            pristine=snapshot(db)
            action=dict(db.execute(sa.select(g.actions).where(g.actions.c.action_key==c["action_key"])).mappings().one())
            attempt=dict(db.execute(sa.select(g.attempts).where(g.attempts.c.attempt_id==ATTEMPT)).mappings().one())
        denied=0
        def fault(put,restore):
            nonlocal denied
            with engine.begin() as db:put(db)
            try:
                with engine.connect() as db:
                    tx=db.begin()
                    try:
                        db.execute(sa.text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"))
                        modified=snapshot(db)
                        assert verify_readonly(db,runtime,raw) in ("ORIGINAL_DURABLE_LINK_UNPROVEN","ORIGINAL_ALREADY_STARTED_UNPROVEN")
                        assert verify_readonly(db,runtime,raw)==verify_readonly(db,runtime,raw)
                        assert modified==snapshot(db)
                        denied+=1
                    finally:tx.rollback()
            finally:
                with engine.begin() as db:restore(db)
            with engine.connect() as db:assert pristine==snapshot(db)
        def edit(tab,keycol,key,old,delta):
            fault(lambda db:db.execute(tab.update().where(keycol==key).values(**delta)),
                  lambda db:db.execute(tab.update().where(keycol==key).values(**{k:old[k] for k in delta})))
        edit(g.actions,g.actions.c.action_key,c["action_key"],action,dict(action_state="UNCERTAIN"))
        edit(g.actions,g.actions.c.action_key,c["action_key"],action,dict(claim_conflicts=1))
        edit(g.attempts,g.attempts.c.attempt_id,ATTEMPT,attempt,dict(authoritative=True,cumulative_filled_qty=1))
        def extra(tab,pk,values):
            key=values[pk.name];fault(lambda db:db.execute(tab.insert().values(**values)),lambda db:db.execute(tab.delete().where(pk==key)))
        extra(g.reservations,g.reservations.c.attempt_id,dict(attempt_id="wrong-sell",market="US",account=account,symbol=SYMBOL,
            action_key=c["action_key"],writer_term=1,client_key=c["client_key"],requested=2,filled=0,terminal=False))
        extra(g.local_no_send,g.local_no_send.c.attempt_id,dict(attempt_id="wrong-nosend",market="US",account=account,symbol=SYMBOL,
            epoch="foreign-epoch",lifecycle="foreign",action_key="b"*64,client_key=c["client_key"],trade_date=EXPECTED_SCOPE.trading_date,
            writer_term=1,requested=2,reason="FIXTURE_CONTRADICTION",broker_submit=False,order_http_attempted=False))
        extra(g.cancel_proofs,g.cancel_proofs.c.attempt_id,dict(attempt_id=ATTEMPT,market="US",account=account,
            trade_date=EXPECTED_SCOPE.trading_date,exchange="NASD",cancel_order_no="999",proof_digest="c"*64,filled=0,cancelled=2))
        extra(g.dispatch_journal,g.dispatch_journal.c.attempt_id,dict(attempt_id="wrong-dispatch",action_key=c["action_key"],
            writer_term=1,snapshot_id="contradiction",token_digest="d"*64,status="POSSIBLE_SEND"))
        extra(g.ack_bindings,g.ack_bindings.c.attempt_id,dict(attempt_id="wrong-ack",market="US",account=account,symbol=SYMBOL,
            side="SELL",trade_date=EXPECTED_SCOPE.trading_date,exchange="NASD",broker_order_no="77",client_key=c["client_key"],proof_digest="e"*64))
        extra(g.receipts,g.receipts.c.digest,dict(digest="f"*64,market="US",account=account,symbol="FOREIGN",attempt_id="wrong-receipt",
            body=dict(attempt_id="wrong-receipt",observation=dict(client_order_key=c["client_key"])),state="APPLIED"))
        # Same-account cross-epoch client alias, independent real schema row
        # (not a genuine native order or new authority).
        foreign_action=action|dict(action_key="1"*64,trading_epoch_id="foreign-epoch",lifecycle_id="foreign",active_attempt_id="wrong-alias")
        foreign_attempt=attempt|dict(action_key="1"*64,attempt_id="wrong-alias")
        fault(lambda db:(db.execute(g.actions.insert().values(**foreign_action)),db.execute(g.attempts.insert().values(**foreign_attempt))),
              lambda db:(db.execute(g.attempts.delete().where(g.attempts.c.attempt_id=="wrong-alias")),db.execute(g.actions.delete().where(g.actions.c.action_key=="1"*64))))
        assert denied==10
        with engine.connect() as db:
            tx=db.begin()
            try:
                db.execute(sa.text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"))
                assert verify_readonly(db,runtime,raw)==expected and snapshot(db)==pristine
            finally:tx.rollback()
        print("BREAKOUT_ORIGINAL_WITNESS_DB_ADVERSE "+canonical(dict(case=CASE,denied=denied,restored=True,all_read_only=True,authority=False)),flush=True)
    finally:
        # Only original disposable schema cleanup, never operating data or
        # a repair of pending evidence.
        if g is not None:
            settlement_md.drop_all(engine)
            if runtime is not None:runtime.metadata.drop_all(engine)
            g.metadata.drop_all(engine)
        engine.dispose()
if os.environ["CHASE_WITNESS_PHASE"]=="producer":
    t=Capture();t.setUp()
    try:t.exercise()
    finally:
        t.engine.dispose();t.doCleanups()
else:
    assert os.environ["CHASE_WITNESS_PHASE"]=="consumer";consume()
