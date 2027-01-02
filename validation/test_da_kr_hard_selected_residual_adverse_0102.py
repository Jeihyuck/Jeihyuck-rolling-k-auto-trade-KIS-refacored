"""Validation-only exact current Dual-Agent PB1 hard-exit orderable/semantic baseline.
Original route, native-shaped local fake KIS book and original reconcile; no
operating credentials, broker request, claim synthesis or position restamp."""
from datetime import datetime,timezone,timedelta
from copy import deepcopy
from trader.trade_plan import build_entry_exit_plan,validate_entry_exit_plan
from decimal import Decimal
from pathlib import Path
from zoneinfo import ZoneInfo
import json,os,hashlib,time,ipaddress
from dataclasses import replace
from trader.kr.hard_exit_logical_initial_fixture import SelectedInitial,roots,arms
from trader.kr.hard_exit_residual_fixture import SelectedResidual,receipts,legs,leg_arms,ack_receipts
from trader.execution_state import SemanticActionIdentity
from uuid import uuid4
from trader.pb1_runner import get_balance_state,BALANCE_STATE_OK
from trader.time_utils import now_kst
from test_da_kr_hard_balance_source_0102 import api_new,pages,install,count
import pandas as pd
import pytest
import sqlalchemy as sa
from trader.account_state import get_account_key
from trader.db.repos import OrdersRepo,PositionsRepo,FillsRepo,LedgerEventsRepo,RunsRepo
from trader.db.schema import schema_for_engine
from trader.pb1_engine import PB1Engine
from trader.reconcile_kis import reconcile_today,_resolve_reconcile_run_id
from trader.run_context import RunContext
from trader.window_router import WindowDecision
from tests.kr.execution_claim_fixtures import create_schema_with_active_test_epoch
KST=ZoneInfo("Asia/Seoul")
TARGET="123450";SIBLING="123451"
class NativeFixtureBook:
    CANO="12345678";ACNT_PRDT_CD="01"
    def __init__(self,market_clock):
        self.clock=market_clock;self.orders=[];self.rows={};self.calls=[];self.run_id=None
    def sell_stock_market(self,code,qty):
        assert type(qty) is int and qty>0
        odno=f"{700+len(self.orders)+1:010d}"
        assert self.run_id is not None
        self.orders.append(dict(code=code,qty=qty,odno=odno,run_id=self.run_id,market_at=self.clock.isoformat(),host_at=datetime.now(timezone.utc).isoformat()))
        return {"rt_cd":"0","msg_cd":"0","msg1":"accepted","output":{"ODNO":odno}}
    def invalidate_balance_cache(self,**kwargs):pass
    def set_fill(self,order,cum):
        stamp=datetime.fromisoformat(order["market_at"]);qty=order["qty"]
        self.rows[order["odno"]]=dict(pdno=order["code"],sll_buy_dvsn_cd="01",ord_qty=str(qty),tot_ccld_qty=str(cum),
            tot_ccld_amt=str(cum*94),avg_prvs="94",odno=order["odno"],ord_dt=stamp.strftime("%Y%m%d"),
            ord_tmd=stamp.strftime("%H%M%S"),ord_stat_cd="FILLED" if cum==qty else "PARTIAL_FILLED",market="J",cncl_yn="N")
    def inquire_daily_ccld(self,**kwargs):
        assert kwargs["start_date"]==kwargs["end_date"]==self.clock.strftime("%Y%m%d")
        self.calls.append(dict(kwargs));return {"rt_cd":"0","output1":[dict(x) for x in self.rows.values()],"output2":[]}
def config(monkeypatch):
    monkeypatch.setenv("CANO","12345678");monkeypatch.setenv("ACNT_PRDT_CD","01");monkeypatch.setenv("TRADING_EPOCH_ENFORCE","1")
    monkeypatch.setattr("trader.pb1_engine.validate_tradeable",lambda *_:(True,"ok"))
    monkeypatch.setattr("trader.pb1_engine._position_policy_missing_contract",lambda *_:False)
    monkeypatch.setattr("trader.pb1_engine._resolve_position_horizon",lambda *a,**k:"SWING")
    monkeypatch.setattr("trader.pb1_engine._resolve_position_book",lambda *a,**k:"SWING_BOOK")
    monkeypatch.setattr("trader.pb1_engine._horizon_to_exit_family",lambda *a,**k:"SWING_STAGED_EXIT")
    monkeypatch.setattr("trader.pb1_engine._resolve_swing_staged_exit",lambda *a,**k:dict(exit_ok=False,reason="NO_SWING_EXIT",qty=0,sell_pct=None,update_meta={}))
    for k,v in dict(KR_MARKET_STATE_OVERLAY_ENABLE="0",PB1_EXIT_ROUTER_ENABLED="1",PB1_SWING_STAGED_EXIT_ENABLED="1",
        KR_PB1_PAPER_STOP36_ENABLED="1",KR_SWING_BLOCK_SAME_DAY_SOFT_EXIT="0").items():monkeypatch.setenv(k,v)
def engine(db,kis,clock,rows,window="day",*,snapshot=None,source=None):
    run=RunsRepo(db).start_run(env="practice",strategy="pb1_pullback_close",run_window=window,phase="manage",
        event_name="isolated-native-fixture",dry_run=False,git_sha="206e2604104f1d5dd9d1e824fb200cf9ad9238f2",
        workflow=None,workflow_run_id=None,workflow_attempt=None,config_json={"validation_only":True})
    assert _resolve_reconcile_run_id(db,run)==run
    kis.run_id=run
    e=PB1Engine(universe_repo=object(),orders_repo=OrdersRepo(db),fills_repo=FillsRepo(db),positions_repo=PositionsRepo(db),
        ledger_repo=LedgerEventsRepo(db),kis=kis,window=WindowDecision(name=window,phase="manage"),window_label=window,phase="manage",
        dry_run=False,intended_live=True,env="practice",run_id=run,order_allowed=True,trading_day=True,
        now_kst_value=clock,balance_snapshot=snapshot,balance_source=source)
    e._resolve_price_with_fallback=lambda *a,**k:(94.0,"test");return e
def pos_input(row,holding,orderable,plan):
    assert int(row["qty"])==holding
    p=dict(row);p.update(qty=holding,kis_qty=holding,orderable_qty=orderable,avg_buy_price=100.,last_price=94.,holding_source="kis_balance",
        strategy="pb1_pullback_close",trade_horizon="SWING",entry_style_selected="ENTRY_PULLBACK",exit_policy_family="SWING_STAGED_EXIT",
        stop_price_at_entry=92.,initial_stop=92.,entry_exit_plan_json=deepcopy(plan),entry_thesis=plan["entry_thesis"],
        eod_action=plan["eod_action"],force_eod_close=plan["force_eod_close"])
    return p
def tick(e,p,window="day"):
    return e._plan_exit_event(p,{"close":94.0,"ma20":78.0,"ma50":70.0},pd.DataFrame(),window)
def actual_position(db,code):
    s=schema_for_engine(db)
    with db.connect() as c:return dict(c.execute(sa.select(s.positions).where(s.positions.c.code==code)).mappings().one())
def actual_economics(db,code):
    s=schema_for_engine(db)
    with db.connect() as c:
        fs=c.execute(sa.select(s.fills).where(s.fills.c.code==code,s.fills.c.side=="SELL")).mappings().all()
        return (sum(int(f["qty"]) for f in fs),str(sum((Decimal(str(f["price"]))*int(f["qty"]) for f in fs),Decimal(0))),len(fs))
def claim(db,cycle):
    s=schema_for_engine(db)
    with db.connect() as c:
        a=c.execute(sa.select(s.execution_claims).where(s.execution_claims.c.lifecycle_id==cycle)).mappings().one()
        t=c.execute(sa.select(s.execution_attempts).where(s.execution_attempts.c.action_key==a["action_key"]).order_by(s.execution_attempts.c.attempt_no)).mappings().all()
        return dict(key=a["action_key"],target=a["target_qty"],cum=a["cumulative_filled_qty"],remaining=a["remaining_target_qty"],
            state=a["action_state"],active=a["active_attempt_id"],attempts=[(z["requested_qty"],z["cumulative_filled_qty"],z["attempt_state"],z["authoritative"]) for z in t])
def settle(db,kis,order,clock,expected_before):
    assert _resolve_reconcile_run_id(db,order["run_id"])==order["run_id"]
    ctx=RunContext(run_id=order["run_id"],env="practice",strategy="pb1_pullback_close",started_at=clock,dry_run=True)
    previous_qty=actual_economics(db,order["code"])[0]
    for q in (1,order["qty"]):
        kis.set_fill(order,q)
        with kis.selected_mode.native_invocation(kis):
            out=reconcile_today(engine=db,kis=kis,ctx=ctx,trade_date=clock.date())
        print("DA_NATIVE_RECONCILE "+json.dumps(dict(q=q,requested=order["qty"],result=out),sort_keys=True,default=str))
        assert out["execution_claim_observation_failures"]==0,out
        if q<order["qty"]:
            assert out["ok"] is False and out["degraded"]=="unresolved_execution_actions",out
            assert out["execution_claim_health"]["unresolved_execution_actions"]==1,out
        else:assert out["ok"] is True and not out["degraded"],out
        s=schema_for_engine(db)
        with db.connect() as c:
            key=c.execute(sa.select(s.orders.c.client_order_key).where(s.orders.c.kis_odno==order["odno"])).scalar_one()
            t=c.execute(sa.select(s.execution_attempts).where(s.execution_attempts.c.client_order_key==key)).mappings().one()
            act=c.execute(sa.select(s.execution_claims).where(s.execution_claims.c.action_key==t["action_key"])).mappings().one()
            assert t["cumulative_filled_qty"]==q and t["authoritative"] is True
            assert t["attempt_state"]==("PARTIALLY_FILLED" if q<order["qty"] else "FILLED")
            assert act["active_attempt_id"]==(t["attempt_id"] if q<order["qty"] else None)
        assert int(actual_position(db,order["code"])["qty"])==expected_before-q
        assert actual_economics(db,order["code"])[0]==previous_qty+q
        duplicate=actual_economics(db,order["code"])
        with kis.selected_mode.native_invocation(kis):
            replay=reconcile_today(engine=db,kis=kis,ctx=ctx,trade_date=clock.date())
        assert replay["ok"]==out["ok"] and replay["degraded"]==out["degraded"] and replay["execution_claim_observation_failures"]==0,replay
        assert duplicate==actual_economics(db,order["code"])
def test_actual_selected_second_adverse(monkeypatch,tmp_path):
    config(monkeypatch)
    n=int(os.environ["DA_HARD_RESIDUAL_LOAD"]);mode="selected_initial";dialect="pg";residual_window="day";fault=os.environ["DA_HARD_SECOND_FAULT"]
    assert n in (5,10,15) and mode in ("selected_initial","historic_satisfied")
    host_start=datetime.now(KST);clock=host_start.replace(hour=13,minute=0,second=0,microsecond=0)
    assert fault in {"before_reserve_source","after_reserve_source","after_arm_source","after_final_gap","ack_after_order","ack_after_claim","ack_after_receipt","ack_commit_unknown","ack_payload_conflict","ack_source_lost","ack_alias_conflict","lost_ack","late_prior_conflict"}
    url="sqlite:///"+str(tmp_path/"source-route.db") if dialect=="sqlite" else "postgresql+psycopg2://postgres:fixture-only@127.0.0.1:5432/da_hard_logical_isolated"
    db=sa.create_engine(url)
    if dialect=="pg":
        assert os.environ.get("DA_HARD_LOGICAL_PRIVATE_PG")=="1"
        with db.connect() as c:
            c.exec_driver_sql("SET TRANSACTION READ ONLY")
            r=c.exec_driver_sql("SELECT current_database(),current_user,inet_server_addr()::text,inet_server_port(),current_setting('server_version_num'),current_setting('transaction_read_only'),to_regclass('public.orders')").one()
            peer=ipaddress.ip_interface(r[2]).ip
            assert r[0]=="da_hard_logical_isolated" and r[1]=="postgres" and r[3]==5432 and peer.version==4 and (peer.is_private or peer.is_loopback)
            assert 160000<=int(r[4])<170000 and r[5]=="on" and r[6] is None
    create_schema_with_active_test_epoch(db)
    with db.begin() as c:
        c.exec_driver_sql("CREATE TABLE kr_infinite_state(strategy_id TEXT, symbol TEXT, cycle_id TEXT, trading_epoch_id TEXT, status TEXT)")
        c.exec_driver_sql("CREATE TABLE kr_infinite_order_intents(id INTEGER PRIMARY KEY, strategy_id TEXT, symbol TEXT, cycle_id TEXT, side TEXT, broker_order_id TEXT, trade_date DATE, trading_epoch_id TEXT, requested_qty INTEGER, filled_qty INTEGER, status TEXT)")
    symbols=(TARGET,SIBLING)+tuple(f"{123452+i:06d}" for i in range(n-2))
    candidates=tuple(f"{223450+i:06d}" for i in range(8))
    plans={code:build_entry_exit_plan(code=code,market="J",entry_style_selected="ENTRY_PULLBACK",entry_reason="ENTRY_PULLBACK",
        entry_price=100.,features={"stop_price":92.}).to_dict() for code in symbols}
    for code in symbols:
        assert validate_entry_exit_plan(plans[code])
        row,_=PositionsRepo(db).get_or_create_imported_cycle_for_kis_holding(env="practice",strategy="pb1_pullback_close",account_id=get_account_key(env="practice"),
            sid=1,mode=1,code=code,market="J",qty=10,avg_price=100.)
        assert row is not None and int(row["qty"])==10
    class HostClockNativeFixtureBook(NativeFixtureBook):
        def __init__(self,*a,**k):
            super().__init__(*a,**k);self.native_observations=[]
        def set_fill(self,order,cum):
            super().set_fill(order,cum);self.native_observations.append(deepcopy(self.rows[order["odno"]]))
        def inquire_daily_ccld(self,**kwargs):
            response=super().inquire_daily_ccld(**kwargs)
            self.selected_mode.capture_response(self,response)
            return response
        def sell_stock_market(self,code,qty):
            assert type(qty) is int and qty>0 and self.run_id is not None
            odno=f"{700+len(self.orders)+1:010d}"
            # NEW native-shaped local fake response uses actual callback host
            # clock. Policy's synthetic 13:00/15:20 clock is separate, never
            # used to fabricate a physical callback timestamp.
            at=datetime.now(KST)
            self.orders.append(dict(code=code,qty=qty,odno=odno,run_id=self.run_id,market_at=at.isoformat(),
                decision_at=self.clock.isoformat(),host_at=at.astimezone(timezone.utc).isoformat()))
            return {"rt_cd":"0","msg_cd":"0","msg1":"accepted","output":{"ODNO":odno}}
    book=HostClockNativeFixtureBook(clock)
    selected=None
    if mode=="selected_initial":
        selected=SelectedResidual(db,scratch_root=tmp_path,position=actual_position(db,TARGET),account=get_account_key(env="practice"),book=book)
    first_identity=None; first_claim=None; arm_token=None
    source_marks=[];boundaries=[];prior=[];total_gets=0
    def phase(now,rows,code,window="day",read_only=False):
        nonlocal total_gets,first_identity,first_claim,arm_token
        api=api_new(monkeypatch)
        raw=[dict(pdno=s,hldg_qty=str(h),ord_psbl_qty=str(o),pchs_avg_pric="100") for s,h,o in rows]
        install(api,pages(raw))
        start=time.perf_counter_ns();state,snap,source=get_balance_state(kis=api,now=now_kst())
        assert state==BALANCE_STATE_OK and source=="api"
        assert snap["output1"]==raw
        count(api,2,[("",""),("FK-A","NK-A")]);total_gets+=2
        assert api.session.request.call_count==2
        p=api._current_hard_exit_balance_proof(snap,source,code)
        h,o=next((h,o) for s,h,o in rows if s==code)
        assert p is not None and (p.holding,p.orderable)==(h,o)
        assert all(api._current_hard_exit_balance_proof(snap,source,s) is None for s in candidates)
        acct=get_account_key(env="practice",kis=api)
        assert p.account_sha==hashlib.sha256(acct.encode("ascii")).hexdigest()
        assert all(p.generation!=q.generation and not set(p.page_ids)&set(q.page_ids) for q in prior)
        prior.append(p)
        api.inquire_daily_ccld=book.inquire_daily_ccld
        book.clock=now
        e=engine(db,api,now,rows,window,snapshot=snap,source=source);book.run_id=api.run_id
        assert e._balance_snapshot is snap and e._balance_snapshot_source==source and e.kis is api
        if read_only:
            source_marks.append(dict(code=code,window=window,holding=h,orderable=o,page_count=len(p.page_ids),proof_at_input=True,result="READ_ONLY_NO_RESIDUAL_GRANT",submitted=0,wall_ms=(time.perf_counter_ns()-start)/1e6))
            return p,e
        # Explicit test-only selected initial attachment. Original ordinary
        # claim and reconciliation path, no selected second leg.
        old_claim=e._claim_pb1_submit_action
        def observe_claim(*a,**kw):
            observed=api._current_hard_exit_balance_proof(e._balance_snapshot,e._balance_snapshot_source,code)
            assert observed==p
            nonlocal first_identity,first_claim,arm_token
            if mode=="selected_initial" and code==TARGET:
                assert first_identity is None and selected is not None
                with selected.invocation(e,p,kw["client_order_key"],kw["requested_qty"]) as inv:
                    result=old_claim(*a,**kw)
                    first_identity,first_claim=result
                    assert first_claim.acquired
                    arm_token=selected.arm_positive_fixture(e.orders_repo._execution_claim_repo,first_identity,first_claim,inv)
            else:
                result=old_claim(*a,**kw)
                if code==TARGET and first_identity is None:first_identity,first_claim=result
            boundaries.append(dict(code=code,phase=window,at="claim",qty=kw["requested_qty"],proof=True,acquired=result[1].acquired))
            return result
        e._claim_pb1_submit_action=observe_claim
        def fake_send(symbol,qty):
            assert symbol==code
            observed=api._current_hard_exit_balance_proof(e._balance_snapshot,e._balance_snapshot_source,code)
            boundaries.append(dict(code=code,phase=window,at="fake",qty=qty,proof=observed is not None))
            assert observed==p
            if mode=="selected_initial" and code==TARGET:
                if qty==3:
                    assert selected.positive_boundary(e,p,first_identity,first_claim,arm_token)
                else:
                    assert qty==7 and len(book.orders)==1
                    s=schema_for_engine(db)
                    with db.connect() as c:
                        leg=c.execute(sa.select(legs).where(legs.c.action_key==first_identity.action_key)).mappings().one()
                        arm=c.execute(sa.select(leg_arms).where(leg_arms.c.action_key==first_identity.action_key)).mappings().one()
                        a=c.execute(sa.select(s.execution_claims).where(s.execution_claims.c.action_key==first_identity.action_key)).mappings().one()
                        t=c.execute(sa.select(s.execution_attempts).where(s.execution_attempts.c.attempt_id==leg["attempt_id"])).mappings().one()
                        o=c.execute(sa.select(s.orders).where(sa.cast(s.orders.c.order_id,sa.String)==leg["order_id"])).mappings().one()
                        assert arm["state"]=="POSSIBLE_SEND" and arm["attempt_id"]==leg["attempt_id"] and a["action_state"]=="UNCERTAIN"
                        assert a["active_attempt_id"]==leg["attempt_id"] and t["attempt_no"]==2 and t["attempt_state"]=="UNRESOLVED"
                        assert o["status"]=="CREATED" and o["submitted_at"] is None and o["qty"]==7
            result=book.sell_stock_market(symbol,qty)
            if symbol==TARGET and qty==7 and fault=="ack_source_lost":api.invalidate_balance_cache(reason="fixture-after-physical-fake-before-ACK")
            if symbol==TARGET and qty==7 and fault=="lost_ack":
                from trader.kis_wrapper import KisOrderOutcomeUnknown
                raise KisOrderOutcomeUnknown("isolated local fake callback lost ACK after actual local entry")
            return result
        api.sell_stock_market=fake_send
        r=tick(e,pos_input(actual_position(db,code),h,o,plans[code]),window)
        assert r["decision_reason"]=="EXIT_HARD_STOP",r
        source_marks.append(dict(code=code,window=window,holding=h,orderable=o,proof_at_input=True,page_count=len(p.page_ids),
            result=r.get("order_result"),submitted=r.get("submitted",0),wall_ms=(time.perf_counter_ns()-start)/1e6))
        # Every real source request stayed inside the original pager. Unexpected
        # additional HTTP through mock is a failing assertion, never network.
        count(api,2)
        return r,e
    rows1=[(s,10,3 if s==TARGET else 10) for s in symbols]
    r,e=phase(clock,rows1,TARGET)
    assert r.get("submitted")==1 and [(x["code"],x["qty"]) for x in book.orders]==[(TARGET,3)],r
    cycle=str(actual_position(db,TARGET)["position_cycle_id"])
    first_pre=claim(db,cycle)
    expected_target=10 if mode=="selected_initial" else 3
    assert first_pre["target"]==expected_target and first_pre["attempts"][0][0]==3
    assert first_identity is not None and first_claim.acquired
    def marker_read():
        with db.connect() as c:
            return [dict(r) for r in c.execute(sa.select(roots)).mappings()], [dict(r) for r in c.execute(sa.select(arms)).mappings()]
    if mode=="selected_initial":
        initial_markers=marker_read()
        assert len(initial_markers[0])==len(initial_markers[1])==1
        assert initial_markers[0][0]["target"]==10 and initial_markers[0][0]["physical"]==3
        assert initial_markers[1][0]["state"]=="POSSIBLE_SEND"
    settle(db,book,book.orders[0],clock,10);RunsRepo(db).finish_run(book.run_id,"FINISHED")
    first=claim(db,cycle)
    assert first["target"]==expected_target and first["cum"]==3 and first["remaining"]==expected_target-3
    assert first["state"]==("PARTIALLY_SATISFIED" if mode=="selected_initial" else "SATISFIED") and first["active"] is None
    original=actual_position(db,TARGET);assert int(original["qty"])==7
    db.dispose();db=sa.create_engine(url)
    selected=SelectedResidual(db,scratch_root=tmp_path,position=actual_position(db,TARGET),account=get_account_key(env="practice"),book=book)
    assert actual_position(db,TARGET)==original and claim(db,cycle)==first
    if mode=="selected_initial":assert marker_read()==initial_markers
    else:assert marker_read()==([],[])
    rows2=[(s,7,7) if s==TARGET else (s,10,10) for s in symbols]
    # No residual grant: current actual source 7/7, original immutable claim
    # target/first fill, direct generic lower path denies even normalized alias
    # and alternate-instance. Historical existing target3 not expanded.
    def receipt_projection():
        with db.connect() as c:
            rows=c.execute(sa.select(receipts).where(receipts.c.scope==selected.scope_sha).order_by(receipts.c.order_id,receipts.c.cumulative)).mappings().all()
            return [dict(z) for z in rows]
    first_receipts=receipt_projection()
    assert len(first_receipts)==2 and all(z["status"]=="APPLIED" for z in first_receipts)
    assert [(z["cumulative"],z["amount"]) for z in first_receipts]==[(1,"94"),(3,"282")]
    assert [json.loads(z["raw_body"]) for z in first_receipts]==book.native_observations[:2]
    now=clock+timedelta(seconds=15) if residual_window=="day" else clock.replace(hour=15,minute=20)
    # Each actual independent private PG case starts with exact first3
    # terminal/root/raw receipt. Faults target only the new selected leg.
    old_choose=selected.choose_second;old_reserve=selected.reserve_second;old_arm=selected.arm_second
    old_consume=selected.consume_second;old_commit=selected.commit_ack;old_capture=selected.capture_ack
    alias_id=None
    def choose(*a,**k):
        plan=old_choose(*a,**k)
        if plan is not None and fault=="before_reserve_source":plan.runtime.kis.invalidate_balance_cache(reason="fixture-before-reserve")
        return plan
    def reserve(runtime,plan,kwargs):
        result=old_reserve(runtime,plan,kwargs)
        if fault=="after_reserve_source":runtime.kis.invalidate_balance_cache(reason="fixture-after-reserve")
        return result
    def arm(runtime,plan,claim,order_id):
        result=old_arm(runtime,plan,claim,order_id)
        if fault=="after_arm_source":runtime.kis.invalidate_balance_cache(reason="fixture-after-arm")
        return result
    def consume(runtime,permit):
        result=old_consume(runtime,permit)
        if fault=="after_final_gap":runtime.kis.invalidate_balance_cache(reason="fixture-after-final-before-local-fake-entry")
        return result
    def commit(runtime,permit,digest,odno,response,submitted_qty):
        if fault=="ack_payload_conflict":
            response=deepcopy(response);response["fixture_conflict"]="different-callback-payload"
        return old_commit(runtime,permit,digest,odno,response,submitted_qty)
    def capture(runtime,permit,response):
        nonlocal alias_id
        digest=old_capture(runtime,permit,response)
        if fault=="ack_alias_conflict":
            s=schema_for_engine(db)
            with db.begin() as c:
                first=dict(c.execute(sa.select(s.orders).where(s.orders.c.code==TARGET,s.orders.c.side=="SELL",s.orders.c.status=="FILLED")).mappings().one())
                # Actual private contradictory cross-side/foreign-cycle order
                # with numeric-equivalent unpadded broker order ID; no submit.
                alias_id=str(uuid4())
                first.update(order_id=uuid4(),position_cycle_id=uuid4(),client_order_key="fixture-alias-"+alias_id,
                    code="223459",side="BUY",broker_order_id=str(int(response["output"]["ODNO"])),
                    kis_odno=None,submitted_at=None,acked_at=None,status="ERROR")
                c.execute(sa.insert(s.orders).values(**first))
        return digest
    selected.choose_second=choose;selected.reserve_second=reserve;selected.arm_second=arm
    selected.consume_second=consume;selected.commit_ack=commit;selected.capture_ack=capture
    if fault in ("ack_after_order","ack_after_claim","ack_after_receipt","ack_commit_unknown"):selected.validation_fault=fault
    r,e=phase(now,rows2,TARGET,residual_window)
    result=r.get("order_result")
    print("DA_SELECTED_SECOND_ADVERSE_ROUTE "+json.dumps(dict(fault=fault,result=result,skip=r.get("order_skip_reasons"),
        boundaries=boundaries,fakes=[(z["code"],z["qty"]) for z in book.orders],claim=claim(db,cycle)),sort_keys=True,default=str))
    selected.choose_second=old_choose;selected.reserve_second=old_reserve;selected.arm_second=old_arm
    selected.consume_second=old_consume;selected.commit_ack=old_commit;selected.capture_ack=old_capture;selected.validation_fault=None
    before_leg=fault=="before_reserve_source"
    before_fake=fault in ("before_reserve_source","after_reserve_source","after_arm_source","after_final_gap")
    positive=fault in ("ack_source_lost","late_prior_conflict")
    commit_known=fault in ("ack_source_lost","ack_commit_unknown","late_prior_conflict")
    expected_result={"before_reserve_source":"DA_SELECTED_SECOND_RESERVE_UNPROVEN","after_reserve_source":"DA_SELECTED_SECOND_ARM_UNPROVEN",
        "after_arm_source":"DA_SELECTED_SECOND_FINAL_DENIED","after_final_gap":"DA_SELECTED_SECOND_TRANSPORT_UNRESOLVED",
        "lost_ack":"DA_SELECTED_SECOND_TRANSPORT_UNRESOLVED","ack_after_order":"DA_SELECTED_SECOND_ACK_UNPROVEN",
        "ack_after_claim":"DA_SELECTED_SECOND_ACK_UNPROVEN","ack_after_receipt":"DA_SELECTED_SECOND_ACK_UNPROVEN",
        "ack_commit_unknown":"DA_SELECTED_SECOND_ACK_UNPROVEN","ack_payload_conflict":"DA_SELECTED_SECOND_ACK_UNPROVEN",
        "ack_alias_conflict":"DA_SELECTED_SECOND_ACK_UNPROVEN"}
    assert r.get("submitted",0)==int(positive),r
    if positive:assert r.get("broker_acknowledged") is True,r
    else:assert result==expected_result[fault],r
    assert [(z["code"],z["qty"]) for z in book.orders]==([(TARGET,3)] if before_fake else [(TARGET,3),(TARGET,7)])
    assert actual_economics(db,TARGET)[0]==3 and actual_position(db,TARGET)["qty"]==7
    current=claim(db,cycle)
    s=schema_for_engine(db)
    def state():
        with db.connect() as c:
            return dict(legs=[dict(z) for z in c.execute(sa.select(legs)).mappings()],
                arms=[dict(z) for z in c.execute(sa.select(leg_arms)).mappings()],
                acks=[dict(z) for z in c.execute(sa.select(ack_receipts)).mappings()],
                orders=[dict(z) for z in c.execute(sa.select(s.orders).where(s.orders.c.code==TARGET,s.orders.c.side=="SELL")).mappings()])
    observed=state()
    if before_leg:
        assert current==first and observed["legs"]==[] and observed["arms"]==[] and observed["acks"]==[] and len(observed["orders"])==1
    else:
        assert len(observed["legs"])==1 and len(observed["orders"])==2
        assert current["target"]==10 and len(current["attempts"])==2 and current["attempts"][0]==(3,3,"FILLED",True)
        own=next(z for z in observed["orders"] if str(z["order_id"])==observed["legs"][0]["order_id"])
        if fault=="after_reserve_source":
            assert observed["arms"]==[] and observed["acks"]==[] and own["status"]=="CREATED"
            assert current["state"]=="IN_FLIGHT" and current["attempts"][1]==(7,None,"CREATED",False)
        elif commit_known:
            assert own["status"]=="ACKED" and current["state"]=="IN_FLIGHT" and current["attempts"][1]==(7,None,"ACKED",False)
            assert len(observed["arms"])==1 and len(observed["acks"])==1 and observed["acks"][0]["status"]=="APPLIED"
        else:
            assert current["state"]=="UNCERTAIN" and current["attempts"][1]==(7,None,"UNRESOLVED",False)
            assert len(observed["arms"])==1
            if fault in ("after_arm_source","after_final_gap","lost_ack"):
                assert observed["acks"]==[]
                assert own["status"]==("UNRESOLVED_ACK" if fault in ("lost_ack","after_final_gap") else "CREATED")
            else:
                assert own["status"]=="CREATED" and own["kis_odno"] is None and own["submitted_at"] is None and own["acked_at"] is None
                assert len(observed["acks"])==1 and observed["acks"][0]["status"]=="PENDING"
        if fault=="after_final_gap":
            assert any(z["code"]==TARGET and z["at"]=="fake" and z["qty"]==7 and z["proof"] is False for z in boundaries)
        elif before_fake:
            assert len([z for z in boundaries if z["code"]==TARGET and z["at"]=="fake"])==1
    RunsRepo(db).finish_run(e.run_id,"FINISHED")
    # For actual existing debt, a new original hard tick may not retry the
    # same selected key nor create another intent. Before atomic reserve
    # failure has no new debt, so no new authorized decision is attempted.
    if not before_leg:
        old_fakes=len(book.orders);old_orders=state()["orders"]
        retry_now=now+timedelta(seconds=1)
        rr,ee=phase(retry_now,rows2,TARGET,residual_window)
        assert rr.get("submitted",0)==0 and len(book.orders)==old_fakes and claim(db,cycle)==current
        assert {str(z["order_id"]) for z in state()["orders"]}=={str(z["order_id"]) for z in old_orders}
        RunsRepo(db).finish_run(ee.run_id,"FINISHED")
        print("DA_SELECTED_SECOND_ADVERSE_REPLAY "+json.dumps(dict(fault=fault,result=rr.get("order_result"),skip=rr.get("order_skip_reasons")),sort_keys=True))
    later=None
    if fault in ("ack_commit_unknown","ack_source_lost"):
        # Actual known committed ACK despite injected lost local return/source;
        # original native historical receipt must not need fresh quote/balance.
        settle(db,book,book.orders[-1],now,7)
        assert claim(db,cycle)["state"]=="SATISFIED" and actual_position(db,TARGET)["qty"]==0 and actual_economics(db,TARGET)[0]==10
        later="HISTORICAL_FULL_APPLIED"
    elif fault in ("lost_ack","late_prior_conflict"):
        if fault=="late_prior_conflict":
            first_raw=deepcopy(book.rows[book.orders[0]["odno"]]);first_raw.update(tot_ccld_amt="283",avg_prvs="94.333333")
            book.rows[book.orders[0]["odno"]]=first_raw
        book.set_fill(book.orders[-1],7 if fault=="lost_ack" else 1)
        ctx=RunContext(run_id=book.orders[-1]["run_id"],env="practice",strategy="pb1_pullback_close",started_at=now,dry_run=True)
        try:
            with selected.native_invocation(book):out=reconcile_today(engine=db,kis=book,ctx=ctx,trade_date=now.date())
            later={"ok":out.get("ok"),"degraded":out.get("degraded")}
        except Exception as exc:later={"error":type(exc).__name__}
        assert actual_economics(db,TARGET)[0]==3 and actual_position(db,TARGET)["qty"]==7
        pending=[z for z in receipt_projection() if z["status"]=="PENDING"]
        assert len(pending)>=1
        if fault=="late_prior_conflict":assert len(pending)==2
    # Independent peer original hard protection on a real fresh local source.
    # Target receipt debt remains retained; use actual original positive-only
    # target_ack for peer (full raw fake source still returned).
    if fault in ("ack_commit_unknown","ack_source_lost"):target_source=0
    elif fault=="lost_ack":target_source=0
    elif fault=="late_prior_conflict":target_source=6
    else:target_source=7
    def exact_peer_invariant():
        # Capture original full *rows*, not inferred balances or a favorable
        # projection. The peer's positive-only target_ack can never mutate or
        # resolve any selected target or deliberate foreign-alias debt.
        with db.connect() as c:
            tables=(s.orders,s.fills,s.positions,s.execution_claims,s.execution_attempts,
                roots,arms,legs,leg_arms,receipts,ack_receipts)
            filters=(s.orders.c.code==TARGET,s.fills.c.code==TARGET,s.positions.c.code==TARGET,
                s.execution_claims.c.lifecycle_id==cycle,s.execution_attempts.c.action_key==first_identity.action_key,
                roots.c.action_key==first_identity.action_key,arms.c.action_key==first_identity.action_key,
                legs.c.action_key==first_identity.action_key,leg_arms.c.action_key==first_identity.action_key,
                receipts.c.scope==selected.scope_sha,ack_receipts.c.scope==selected.scope_sha)
            inv=[]
            for table,where in zip(tables,filters):
                data=c.execute(sa.select(table).where(where)).mappings().all()
                inv.append(sorted(json.dumps(dict(z),sort_keys=True,default=str) for z in data))
            if alias_id is not None:
                alias=c.execute(sa.select(s.orders).where(s.orders.c.client_order_key=="fixture-alias-"+alias_id)).mappings().one()
                inv.append(json.dumps(dict(alias),sort_keys=True,default=str))
            return inv
    # A target-only raw replay can create no novel target receipt here: the
    # same source rows have already been captured/applied or retained PENDING
    # before entering the independent sibling's exact current path.
    target_invariant=exact_peer_invariant()
    rows_peer=[(s,target_source,target_source) if s==TARGET else (s,10,10) for s in symbols]
    rr,ee=phase(now,rows_peer,SIBLING,residual_window)
    assert rr.get("submitted")==1 and book.orders[-1]["code"]==SIBLING and book.orders[-1]["qty"]==10,rr
    peer_order=book.orders[-1]
    with db.connect() as c:
        peer_key=c.execute(sa.select(s.orders.c.client_order_key).where(s.orders.c.kis_odno==peer_order["odno"])).scalar_one()
    ctx=RunContext(run_id=peer_order["run_id"],env="practice",strategy="pb1_pullback_close",started_at=now,dry_run=True)
    for qty in (1,10):
        book.set_fill(peer_order,qty)
        with selected.native_invocation(book):out=reconcile_today(engine=db,kis=book,ctx=ctx,trade_date=now.date(),target_ack=(SIBLING,"SELL",peer_order["odno"],peer_key))
        print("DA_SELECTED_PEER_TARGET_ACK "+json.dumps(dict(fault=fault,qty=qty,result=out),sort_keys=True,default=str))
        assert actual_economics(db,SIBLING)[0]==qty and exact_peer_invariant()==target_invariant
        assert out.get("target_only") is True,out
        with selected.native_invocation(book):replay=reconcile_today(engine=db,kis=book,ctx=ctx,trade_date=now.date(),target_ack=(SIBLING,"SELL",peer_order["odno"],peer_key))
        assert actual_economics(db,SIBLING)[0]==qty and exact_peer_invariant()==target_invariant
        assert replay.get("target_only") is True,replay
    RunsRepo(db).finish_run(peer_order["run_id"],"FINISHED")
    assert actual_position(db,SIBLING)["qty"]==0 and Decimal(actual_economics(db,SIBLING)[1])==940
    final=state();native=receipt_projection()
    print("DA_SELECTED_SECOND_ADVERSE "+json.dumps(dict(fault=fault,holds=n,result=result,later=later,initial_claim=current,final_claim=claim(db,cycle),
        target_holding=actual_position(db,TARGET)["qty"],target_econ=actual_economics(db,TARGET),sibling_econ=actual_economics(db,SIBLING),
        fakes=[(z["code"],z["qty"]) for z in book.orders],boundaries=boundaries,leg_count=len(final["legs"]),arm_count=len(final["arms"]),
        ack_statuses=[z["status"] for z in final["acks"]],native_statuses=[z["status"] for z in native],alias_injected=alias_id is not None,
        source_auth=False,production=False,after_final_gap_fixture_blocks_before_book=(fault=="after_final_gap"),target_peer_invariant=True),sort_keys=True,default=str))
    db.dispose()
