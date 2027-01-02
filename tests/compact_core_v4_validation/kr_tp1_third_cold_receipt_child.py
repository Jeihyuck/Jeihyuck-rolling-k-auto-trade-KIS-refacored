"""True independent original scratch receipt-only recovery, no current
source/owner/admission/quote authority. Prospective full raw sources required.
Never create order/claim/cancel/dispatch, never retrofit missing old source.
"""
import os,sys,json
from pathlib import Path
from datetime import date,datetime,timedelta
from decimal import Decimal
from hashlib import sha256
PG=os.getenv("CC_V4_ISOLATED_PG")=="1"
def guard(event,args):
    if event in {"subprocess.Popen","os.system","socket.sendto"}:raise RuntimeError("No external process/transport")
    if event in {"socket.connect","socket.connect_ex"}:
        if not (PG and isinstance(args[1],tuple) and args[1][:2]==("127.0.0.1",5432)):
            raise RuntimeError("Only dedicated original scratch PG")
    if event=="socket.getaddrinfo" and args[0] not in {"127.0.0.1","localhost"}:raise RuntimeError("No external DNS")
sys.addaudithook(guard)

import sqlalchemy as sa
from dataclasses import fields
from contextlib import ExitStack
from types import SimpleNamespace
from unittest.mock import patch
from trader.execution_state import SemanticActionIdentity
from trader.compact_core_v4.kr_ack_evidence import RetainedKRAck
from trader.compact_core_v4.kr_sell_native_amount import NativeKRSellBook,raw_rows_digest
from trader.compact_core_v4.kr_pb1_native_proposal import kr_proof_digest
from trader.compact_core_v4.decision_events import Scope,DecisionWorkset
from trader.compact_core_v4.reservation_gateway import IsolatedReservationGateway
from trader.compact_core_v4.buy_cash_gate import IsolatedBuyCashGate
from trader.compact_core_v4.kr_session_runtime import IsolatedKRSessionRuntime
from trader.compact_core_v4.cancel_recovery import IsolatedCancelRecovery
from trader.compact_core_v4.settlement_inbox import _decode_sell_receipt
from trader.kr.us_standard_profit_parity import build_new_swing_parity_contract
from trader.settlement.core import SettlementConflict,canonical_settlement_key,_evidence_id
from trader.settlement.schema import applications,evidence
from tp1_common_orderless_continuation import dump,digest,NativeCancelSourceFixture
from tp1_common_typed_contract_bridge import read_typed_enrollment
from tp1_common_kr_prior_stop_registry import KRPriorPartialStopTargetRegistry
from kr_tp1_candidate_bridge import verify_kr_policy_review_envelope_from_history
from kr_tp1_selective_fake_execution_fixture import KRSelectiveFakeFixture,need
from kr_tp1_selected_cancel_fixture import ATTEMPT,FillCapture,capture_payload,one
from kr_tp1_selected_retry_fixture import SPEC,RetryCutoffSource
from kr_tp1_second_partial_cancel_fixture import KRSecondPartialCancelFixture
from kr_tp1_third_final_fixture import THIRD_SPEC,ThirdCutoffSource,KRThirdFinalFixture
from kr_tp1_third_prospective_source_fixture import ProspectiveThird,ProspectiveSettlement,PHASES,DOMAIN,prior_capture
from test_kr_tp1_third_final_fixture import KRActualThirdFinal
from test_kr_session_gate import window

ACCOUNT=sha256("practice:fake:01".encode()).hexdigest()
THIRD=THIRD_SPEC.attempt
HINT="BOOT"
BUY_READ_FAILURES=[]
BUY_READ_RESULTS={}

class HistoricalFixture:
    # Exact existing deterministic historical fixture policy, no live
    # owner or current strategy/balance reconstruction, no unittest setUp.
    fixture_native_lifecycle="fixture-native-life-newA"
    symbol="005930"
    position=KRActualThirdFinal.position
    _daily=KRActualThirdFinal._daily
    _pure=KRActualThirdFinal._pure
    _market_decision=KRActualThirdFinal._market_decision
    _book=KRActualThirdFinal._book
    _parse=KRActualThirdFinal._parse
    # Prior protection STOP flag values are the known original synthetic
    # fixture adapter convention, NOT newly captured/authenticated source.
    _history_from_saved=KRActualThirdFinal._history_from_saved
    _observed_from_saved=KRActualThirdFinal._observed_from_saved
    verify_historical_prior=KRActualThirdFinal.verify_historical_prior
    verify_historical_target=KRActualThirdFinal.verify_historical_target
    ws_gate=None
    ws_owner=None
    def verify_buy(self,binding,*,ctx):
        # Same actual historical original fixture verifier; original BUY
        # native preimage/raw proof comes from durable reader, not a guess.
        return verify_kr_policy_review_envelope_from_history(binding,ident=ctx.identity,symbol=ctx.symbol,item=ctx.item,
            bar_event_id=ctx.bar_event_id,bar_event_digest=ctx.bar_event_digest,quote=ctx.quote,style=ctx.style,
            decision_at=ctx.decision_at,max_quote_age=ctx.max_quote_age,native_evidence_preimage=ctx.native_evidence_preimage,
            native_kr_buy_proof=ctx.native_kr_buy_proof,base_contract=self.base)

def source_rows(c):
    tab=sa.Table("cc_v4_fixture_kr_tp1_ordinal3_raw_source",sa.MetaData(),autoload_with=c)
    rows=c.execute(sa.select(tab).limit(5)).mappings().all()
    need(len(rows) in (3,4) and all(r["attempt_id"]==THIRD for r in rows))
    by={r["phase"]:r for r in rows};need(set(by)==set(PHASES[:len(rows)]))
    out=[];prior=None
    for phase in PHASES[:len(rows)]:
        r=by[phase];b=json.loads(r["body"])
        need(r["body"]==dump(b) and r["digest"]==digest(b) and b["domain"]==DOMAIN and b["phase"]==phase
            and b["prior_digest"]==prior and b["account"]==ACCOUNT and b["fixture_only"] is True and b["order_authorized"] is False)
        out.append(b);prior=r["digest"]
    return tuple(out)

def raw_ack(b):
    a=RetainedKRAck(b["source"],b["authoritative"],b["intent"],b["dispatch_token_digest"],
        datetime.fromisoformat(b["received_at"]),b["response"])
    need(type(a) is RetainedKRAck and a.source=="ORIGINAL_SUBMIT_RECEIPT" and a.authoritative is True)
    return a

def raw_book(b):
    book=NativeKRSellBook(b["account"],b["epoch"],date.fromisoformat(b["day"]),b["source"],b["verified"],b["complete"],
        b["query_id"],b["pages"],tuple(b["rows"]),b["rows_sha256"])
    need(book.account_scope==ACCOUNT and book.source=="kis_authenticated_order_book" and book.verified is book.complete is True
        and book.rows_sha256==raw_rows_digest(book.rows))
    return book

def cap_cancel(saved):
    # Full actual raw prior objects retained at NEW admission, not inferred
    # source flags or timestamps from old digest-only data.
    need(saved["retention_semantics"]=="ACTUAL_AVAILABLE_PRIOR_RAW_AT_NEW_THIRD_ADMISSION"
        and saved["actual_source_authenticated"] is False)
    cap=FillCapture(saved["receipt"],raw_book(saved["book"]),raw_ack(saved["ack"]),
        datetime.fromisoformat(saved["observed"]),saved["snapshot"],saved["revision"])
    src=saved["cancel"];args={f.name:src[f.name] for f in fields(NativeCancelSourceFixture)}
    args["trade_date"]=date.fromisoformat(args["trade_date"]);args["observed_at"]=datetime.fromisoformat(args["observed_at"])
    args["applied_notional"]=Decimal(args["applied_notional"]);cancel=NativeCancelSourceFixture(**args)
    need(cancel.valid() and cancel.payload()==src and prior_capture(cap,cancel)==saved)
    return cap,cancel

def cutoff(cls,payload):
    args={f.name:payload[f.name] for f in fields(cls)}
    args["started_at"]=datetime.fromisoformat(args["started_at"]);args["observed_at"]=datetime.fromisoformat(args["observed_at"])
    out=cls(**args);need(out.payload()==payload);return out

def no_current(*a,**kw):return False
def no_prior_current(*a,**kw):return None,None

def diagnose_original_buy_read(c,**kwargs):
    # Instrument the actual original historical reader only; forward all
    # arguments and return its exact verdict, never suppress/alter checks.
    need(sys.gettrace() is None)
    def local(frame,event,arg):
        if event=="exception":
            typ,exc,_=arg
            detail=str(exc) if type(exc) is RuntimeError and str(exc).startswith("FIXTURE_ENROLLMENT:") else ""
            BUY_READ_FAILURES.append(dict(type=typ.__name__,line=frame.f_lineno,known_check=detail))
        return local
    def trace(frame,event,arg):
        return local if frame.f_code is read_typed_enrollment.__code__ else None
    sys.settrace(trace)
    try:return read_typed_enrollment(c,**kwargs)
    finally:sys.settrace(None)

def build(engine,mode):
    global HINT
    HINT="DURABLE_PROSPECTIVE_SOURCE"
    g=IsolatedReservationGateway(engine);cash=IsolatedBuyCashGate(g)
    with engine.connect() as c:
        phases=source_rows(c);admission=phases[0]["payload"];p=admission["native_proof"]
        # Explicit no retrofit, even when previous actual sidecar had all
        # older book rows but did not prospectively retain full raw ACK.
        cap1,cancel1=cap_cancel(admission["prior_first_capture"])
        cap2,cancel2=cap_cancel(admission["prior_second_capture"])
        rr=one(c,g.receipts,digest=phases[2]["payload"]["receipt_digest"]);need(rr is not None)
        body,i,obs,attempt,physical=_decode_sell_receipt(rr,rr["digest"])
        need(i.env=="practice" and i.market=="KR" and i.strategy_owner=="PB1" and i.account_id==ACCOUNT
            and i.action=="SELL:KR_TAKE_PROFIT_TP1:KR_US_TP1" and i.action_instance is None
            and physical==dict(market="KR",account=ACCOUNT,symbol="005930") and attempt==THIRD
            and obs.broker_order_no==THIRD_SPEC.odno and obs.client_order_key==THIRD_SPEC.client and obs.requested_qty==obs.cumulative_qty==2)
        need((rr["state"]=="APPLIED" and len(phases)==4) if mode=="replay" else (rr["state"]=="PENDING" and len(phases)==3))
        # Original actual enrollment row and original complete native
        # historical commitment still supplied, not a fresh BUY claim.
        enrollment=sa.Table("cc_v4_fixture_native_buy_enrollment",sa.MetaData(),autoload_with=c)
        en=c.execute(sa.select(enrollment).limit(2)).mappings().one()
        en_body=json.loads(en["body"]);saved_binding=json.loads(en_body["envelope"])
    HINT="EXACT_SYNTHETIC_BUY_CONTRACT"
    scope=Scope("KR","practice:fake:01",i.trade_date,i.trading_epoch_id)
    need(scope.trading_date==date(2026,12,24) and scope.epoch=="epoch" and i.lifecycle_id=="newA"
        and p["native_lifecycle"]==HistoricalFixture.fixture_native_lifecycle and p["portfolio_epoch"]=="portfolio-A")
    # Synthetic recovery-local clock for this new process, after actual
    # retained source observation. Never assign as old exchange/source clock.
    last=datetime.fromisoformat(phases[-1]["captured_at"])
    fx=HistoricalFixture();fx.engine=engine;fx.scope=scope;fx.g=g;fx.buy=cash;fx.account=ACCOUNT
    fx.now=last+timedelta(seconds=1)
    fx.ident=SemanticActionIdentity("practice",ACCOUNT,"KR",scope.epoch,"PB1",i.lifecycle_id,"BUY_ENTRY:ENTRY",scope.trading_date)
    with patch.dict(os.environ,{"KIS_ENV":"practice","KR_SWING_US_PROFIT_MODE":"ACTIVE_PRACTICE"}):
        fx.base=build_new_swing_parity_contract(strategy_owner="PB1",exit_policy_family="SWING_STAGED_EXIT",
            trade_horizon="SWING",position_action="NEW_POSITION_BUY",account_id=scope.account,
            trading_epoch_id=scope.epoch,position_cycle_id=fx.ident.lifecycle_id,runner_version="US_V3",code=fx.symbol)
    need(fx.base==saved_binding["base_payload"] and fx.base["sha256"]==p["contract_sha"]==saved_binding["legacy_sha"])
    work=DecisionWorkset(scope,frozenset(),frozenset(),frozenset(),frozenset())
    rt=IsolatedKRSessionRuntime(gateway=g,cash_gate=cash,protection_window=window(scope,"protection_day"),
        entry_window=window(scope),workset=work,clock=lambda:fx.now,writer_term=1)
    fx.rt=rt;fx.probe=SimpleNamespace(table=enrollment)
    HINT="ORIGINAL_TYPED_BUY_HISTORY"
    with engine.begin() as c:
        # Exact native historical commitment reader reconstructs actual
        # enrollment from original complete DB/quote/preimage, never digest.
        fx.original_buy=diagnose_original_buy_read(c,runtime=rt,enrollment_table=enrollment,identity=fx.ident,symbol=fx.symbol,
            receipt_digest=p["original_buy_receipt"],verify_historical_adapter=fx.verify_buy)
        # Native raw enrollment and the frozen target's virtual native
        # projection use DIFFERENT digest domains. Never compare raw to
        # virtual or allow an alias. Verify exact raw row first.
        buy=fx.original_buy
        BUY_READ_RESULTS.update(status=buy.status,raw_enrollment_matches_actual_row=buy.enrollment_digest==en["digest"],
            candidate_matches_original_proof=buy.candidate_sha==p["candidate_contract_sha"],
            receipt_matches_original_proof=buy.receipt_digest==p["original_buy_receipt"])
        need(buy.status=="TYPED_TERMINAL_BUY_COMMITMENT_AUDIT_ONLY" and not buy.order_authorized
            and buy.enrollment_digest==en["digest"] and buy.candidate_sha==p["candidate_contract_sha"]
            and buy.receipt_digest==p["original_buy_receipt"])
    fx.registry=KRPriorPartialStopTargetRegistry(rt,enrollment_table=enrollment,identity=fx.ident,symbol=fx.symbol,
        receipt_digest=p["original_buy_receipt"],verify_historical_buy=fx.verify_buy,
        verify_current_target=no_current,verify_historical_target=fx.verify_historical_target,
        verify_current_prior=no_prior_current,verify_historical_prior=fx.verify_historical_prior)
    HINT="ORIGINAL_TYPED_VIRTUAL_TARGET_ENROLLMENT_PROJECTION"
    with engine.begin() as c:
        target_key=dict(market=fx.ident.market,account=fx.ident.account_id,owner=fx.ident.strategy_owner,
            cycle=fx.ident.lifecycle_id,stage="TP1")
        projection,original=fx.registry._native_projection(c,target_key)
        need(projection is not None)
        projected_body=json.loads(projection["body"])
        BUY_READ_RESULTS.update(virtual_projection_matches_original_proof=projection["digest"]==p["original_buy_enrollment"],
            virtual_projection_embeds_exact_raw_enrollment=projected_body["typed_native_enrollment_digest"]==fx.original_buy.enrollment_digest,
            distinct_raw_and_projection_digests=projection["digest"]!=fx.original_buy.enrollment_digest)
        need(original==fx.original_buy and projection["digest"]==p["original_buy_enrollment"]
            and projected_body["typed_native_enrollment_digest"]==fx.original_buy.enrollment_digest
            and projected_body["terminal_buy_receipt_digest"]==p["original_buy_receipt"]
            and projection["digest"]!=fx.original_buy.enrollment_digest)
    HINT="ORIGINAL_HISTORICAL_TARGET_AND_PRIOR_RAW"
    e=KRSelectiveFakeFixture(fx);need(e.identity==i)
    # Existing metadata constructors checkfirst on the scratch schema;
    # a DDL guard is installed outside build, so missing table cannot be created.
    second=KRSecondPartialCancelFixture(e,cap1,cancel1,None)
    with engine.connect() as c:
        for cap,src,tab,attempt in ((cap1,cancel1,second.prior.cancel_source,ATTEMPT),
                                    (cap2,cancel2,second.cancel_sidecar,SPEC.attempt)):
            old=one(c,tab,attempt_id=attempt);need(old is not None)
            b=json.loads(old["body"])
            need(old["body"]==dump(b) and old["digest"]==digest(b) and b["fill"]==capture_payload(cap)
                and b["source"]==src.payload() and b["source_digest"]==src.sha256)
            j=one(c,g.dispatch_journal,attempt_id=attempt)
            need(j is not None and j["kr_native_intent"]==cap.ack.intent and j["token_digest"]==cap.ack.dispatch_token_digest)
        so=one(c,rt._sell.outcomes,attempt_id=SPEC.attempt);need(so is not None)
        oldproof=so["native_kr_proof"]
        second.cutoff=cutoff(RetryCutoffSource,oldproof["cutoff"]);need(second.cutoff.sha256==oldproof["cutoff_sha"])
    second.partial_cap=cap2;second.cancel2=cancel2;second.closed[SPEC.stage]=cap2
    second.acks[SPEC.stage]=cap2.ack;second.books[SPEC.stage]=cap2.book
    m=KRThirdFinalFixture(second)
    m.cutoff=cutoff(ThirdCutoffSource,p["cutoff"]);need(m.cutoff.sha256==p["cutoff_sha"])
    a=raw_ack(phases[1]["payload"]["raw_ack"]);b=raw_book(phases[2]["payload"]["raw_book"])
    m.acks[THIRD_SPEC.stage]=a;m.books[THIRD_SPEC.stage]=b
    # The durable native admission does not create a live in-memory anchor.
    need(m.admission is None and m.balance is None and second.balance is None and fx.ws_owner is None and fx.ws_gate is None)
    if mode=="replay":
        terminal=phases[3]["payload"]
        m.closed[THIRD_SPEC.stage]=FillCapture(rr["digest"],b,a,datetime.fromisoformat(phases[3]["captured_at"]),terminal["snapshot"],terminal["revision"])
    src=ProspectiveThird(m);m.receipts.sell=ProspectiveSettlement(m,src)
    src.active=True # only selected native receipt observer, never installed admission/current route
    HINT="EXACT_ORIGINAL_THIRD_HISTORICAL_RECEIPT"
    with engine.begin() as c:
        root,legs,live,h=m.chain(c,current=False)
        need(root.target_qty==5 and legs[0].filled_qty==2 and legs[1].filled_qty==1 and live["p"]==p and live["obs"]==obs)
        vals,_=src.admission(c);need(len(vals)==len(phases))
        if mode=="replay":src.verify_terminal_history(c,rr["digest"])
        else:src.before_apply(c,obs)
    return m,src,rr["digest"]

def deny(*a,**kw):raise SettlementConflict("COLD_RECEIPT_ONLY_NO_EXECUTION_AUTHORITY")

def verify_existing_scratch(engine):
    required={"cc_v4_iso_claim","cc_v4_iso_attempt","cc_v4_iso_reservation","cc_v4_iso_custody",
        "cc_v4_iso_writer","cc_v4_iso_ack","cc_v4_iso_dispatch","cc_v4_iso_fill_receipt",
        "cc_v4_iso_cancel_proof","cc_v4_fixture_native_buy_enrollment","cc_v4_fixture_tp1_target",
        "cc_v4_fixture_kr_selective_attempt_binding","cc_v4_fixture_kr_selective_cancel_source",
        "cc_v4_fixture_kr_tp1_ordinal2_binding","cc_v4_fixture_kr_tp1_ordinal2_cancel_source",
        "cc_v4_fixture_kr_tp1_ordinal3_binding","cc_v4_fixture_kr_tp1_ordinal3_raw_source"}
    if PG:
        # Verify existing dedicated local CI identity/catalog before any
        # original metadata constructor. This transaction is read-only.
        with engine.connect() as c:
            c.exec_driver_sql("SET TRANSACTION READ ONLY")
            need(c.exec_driver_sql("SHOW transaction_read_only").scalar_one()=="on")
            db,user,version=c.exec_driver_sql("SELECT current_database(), current_user, current_setting('server_version_num')").one()
            need(db=="cc_v4_isolated" and user=="postgres" and 160000<=int(version)<170000)
            need(required<=set(sa.inspect(c).get_table_names()))
    else:
        # Independently open already present SQLite file in URI read-only mode.
        path=Path(engine.url.database).resolve(strict=True)
        probe=sa.create_engine("sqlite:///file:"+str(path)+"?mode=ro&uri=true")
        try:
            with probe.connect() as c:
                c.exec_driver_sql("PRAGMA query_only=ON")
                need(c.exec_driver_sql("PRAGMA query_only").scalar_one()==1)
                need(required<=set(sa.inspect(c).get_table_names()))
        finally:probe.dispose()

def run():
    global HINT
    assert len(sys.argv)==3 and sys.argv[2] in ("fault","apply","replay")
    mode=sys.argv[2]
    if PG:
        assert sys.argv[1]=="--pg";engine=sa.create_engine("postgresql+psycopg2://postgres:postgres@127.0.0.1:5432/cc_v4_isolated")
    else:
        path=Path(sys.argv[1]).resolve(strict=True);assert path.is_file() and path.name=="gateway.sqlite"
        engine=sa.create_engine("sqlite:///"+str(path),connect_args={"timeout":10})
    def no_ddl(conn,cursor,statement,parameters,ctx,many):
        verb=statement.lstrip().split(None,1)[0].upper() if statement.strip() else ""
        if verb in ("CREATE","ALTER","DROP","TRUNCATE"):raise ValueError("COLD_RECEIPT_SCHEMA_MUTATION_DENIED")
    sa.event.listen(engine,"before_cursor_execute",no_ddl)
    status=None;detail="";fault_seen=[];terminal=None
    try:
        try:
            HINT="EXISTING_DEDICATED_READ_ONLY_DB_IDENTITY"
            verify_existing_scratch(engine)
            m,src,rr=build(engine,mode)
            HINT="ONLY_ORIGINAL_RECEIPT_DRAIN"
            rt=m.rt
            with ExitStack() as stack:
                # Original record_observation stays available ONLY for
                # native receipt economics. No new claim acquire or route.
                for obj,names in ((m.g,("reserve_sell",)),(m.g.claims,("acquire",)),
                    (rt._cash_gate,("reserve_initial_buy",)),(rt._sell,("reserve_then_complete",)),(rt._buy,("reserve_then_complete",)),
                    (rt,("offer_quote","offer_bars","reserve_pb1_protection","reserve_infinite_joint","reserve_infinite_protection",
                         "reserve_infinite_add","reserve_verified_entry","arm_sell","arm_buy","arm_infinite_sell","arm_infinite_add",
                         "dispatch_sell_fake","dispatch_buy_fake")),
                    (m,("reserve",)),(m.preio,("arm_selected","dispatch_selected")),(m.second,("reserve",)),
                    (m.second.preio,("arm_selected","dispatch_selected")),(m.receipts.sell,("bind_kr_original_ack","receive"))):
                    for name in names:stack.enter_context(patch.object(obj,name,side_effect=deny))
                for name in ("apply","_apply"):stack.enter_context(patch.object(IsolatedCancelRecovery,name,side_effect=deny))
                for blocked in (m.g.claims.acquire,rt.arm_sell,rt.dispatch_sell_fake,m.preio.arm_selected):
                    try:blocked()
                    except SettlementConflict as exc:need(str(exc)=="COLD_RECEIPT_ONLY_NO_EXECUTION_AUTHORITY")
                    else:raise ValueError("cold authority fence missing")
                if mode=="fault":
                    def fail(phase,c):
                        if phase=="TERMINAL":
                            fault_seen.append(True)
                            raise RuntimeError("COLD_NATIVE_FINALIZER_ROLLBACK")
                    try:
                        with src.inject(fail):m.receipts.drain_sell(rr)
                    except RuntimeError as exc:
                        need(str(exc)=="COLD_NATIVE_FINALIZER_ROLLBACK" and fault_seen==[True])
                        status="FAULT_ROLLBACK"
                    else:raise ValueError("expected original native settlement fault")
                else:
                    need(m.receipts.drain_sell(rr)=="APPLIED")
                    status="APPLIED_ONCE" if mode=="apply" else "APPLIED_READ_ONLY_REPLAY"
            with engine.connect() as c:
                row=one(c,m.g.receipts,digest=rr)
                h=one(c,m.g.custody,**m.physical);vals=src.prefix(c);terminal=len(vals)
                current=dict(receipt_state=row["state"],holding=h["holding"],orderable=h["orderable"],custody_uncertain=h["uncertain"])
            if mode=="fault":need(current["receipt_state"]=="PENDING" and current["holding"]==2 and terminal==3)
            else:need(current["receipt_state"]=="APPLIED" and current["holding"]==current["orderable"]==0 and current["custody_uncertain"] is True and terminal==4)
        except (ValueError,TypeError,AttributeError,KeyError,ArithmeticError,sa.exc.SQLAlchemyError,SettlementConflict) as exc:
            if status is not None:raise
            status="RECEIPT_ONLY_HOLD";detail=type(exc).__name__;current={}
        print(json.dumps(dict(pid=os.getpid(),ppid=os.getppid(),status=status,detail=detail,phase_hint=HINT,buy_read_failures=BUY_READ_FAILURES,buy_read_results=BUY_READ_RESULTS,mode=mode,source_phases=terminal,
            fault_after_original_finalizer=bool(fault_seen),current=current,original_native_drain_only=True,
            historical_stop_source_flags="KNOWN_SYNTHETIC_ORIGINAL_ADAPTER_CONVENTION_NOT_NEW_CAPTURE_OR_AUTH",
            first_second_raw_retention="AT_NEW_THIRD_ADMISSION_ONLY",live_roster_empty=True,
            independently_authenticated_source=False,current_live_authority=False,order_authorized=False,stage_authorized=False,
            fake_posts=0,real_orders=0,receipt_only_process=True),sort_keys=True))
    finally:
        sa.event.remove(engine,"before_cursor_execute",no_ddl);engine.dispose()

if __name__=="__main__":run()
