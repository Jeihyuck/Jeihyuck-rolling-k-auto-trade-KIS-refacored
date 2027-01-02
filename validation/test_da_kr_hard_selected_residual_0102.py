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
def test_actual_selected_second_native_leg(monkeypatch,tmp_path):
    config(monkeypatch)
    n=int(os.environ["DA_HARD_RESIDUAL_LOAD"]);mode="selected_initial";dialect="pg";residual_window=os.environ["DA_HARD_SECOND_WINDOW"]
    assert n in (5,10,15) and mode in ("selected_initial","historic_satisfied")
    host_start=datetime.now(KST);clock=host_start.replace(hour=13,minute=0,second=0,microsecond=0)
    assert residual_window in ("day","close") and os.environ.get("DA_HARD_RESIDUAL_FIXTURE")=="1"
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
            return book.sell_stock_market(symbol,qty)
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
    r,e=phase(now,rows2,TARGET,residual_window)
    print("DA_SELECTED_SECOND_ROUTE "+json.dumps(dict(window=residual_window,result=r.get("order_result"),skip=r.get("order_skip_reasons"),
        decision=r.get("decision_reason"),selected_type=r.get("selected_denial_type"),claim=claim(db,cycle),boundaries=boundaries),sort_keys=True,default=str))
    assert r["decision_reason"]=="EXIT_HARD_STOP" and r.get("submitted")==1,r
    assert [(z["code"],z["qty"]) for z in book.orders]==[(TARGET,3),(TARGET,7)]
    with db.connect() as c:
        ack_rows=[dict(z) for z in c.execute(sa.select(ack_receipts)).mappings()]
        assert len(ack_rows)==1 and ack_rows[0]["status"]=="APPLIED" and ack_rows[0]["broker_odno"]==book.orders[-1]["odno"]
    pre_second=claim(db,cycle)
    assert pre_second["target"]==10 and len(pre_second["attempts"])==2 and pre_second["attempts"][0]==(3,3,"FILLED",True)
    assert pre_second["attempts"][1]==(7,None,"ACKED",False) and pre_second["state"]=="IN_FLIGHT" and pre_second["cum"] is None and pre_second["remaining"] is None
    settle(db,book,book.orders[-1],now,7);RunsRepo(db).finish_run(book.run_id,"FINISHED")
    terminal=claim(db,cycle)
    assert terminal["target"]==10 and terminal["cum"]==10 and terminal["remaining"]==0 and terminal["active"] is None and terminal["state"]=="SATISFIED"
    assert terminal["attempts"]==[(3,3,"FILLED",True),(7,7,"FILLED",True)],terminal
    assert actual_position(db,TARGET)["qty"]==0 and actual_position(db,TARGET)["status"]=="CLOSED"
    assert actual_economics(db,TARGET)[0]==10 and Decimal(actual_economics(db,TARGET)[1])==940 and actual_economics(db,TARGET)[2]==2
    all_target_receipts=receipt_projection();assert len(all_target_receipts)==4 and all(z["status"]=="APPLIED" for z in all_target_receipts)
    assert all(z in all_target_receipts for z in first_receipts)
    with db.connect() as c:
        leg=dict(c.execute(sa.select(legs)).mappings().one());arm=dict(c.execute(sa.select(leg_arms)).mappings().one())
        assert arm["state"]=="POSSIBLE_SEND" and arm["leg_sha"]==leg["body_sha"]
        assert leg["client_key"].startswith("kr-hard-exit-leg-v1:") and leg["client_key"]!=initial_markers[0][0]["client_key"]
        second_receipts=[z for z in all_target_receipts if z["order_id"]==leg["order_id"]]
        assert [(z["cumulative"],z["amount"]) for z in second_receipts]==[(1,"94"),(7,"658")]
    rows3=[(s,0,0) if s==TARGET else (s,10,10) for s in symbols]
    assert {s:int(actual_position(db,s)["qty"]) for s in symbols}=={s:h for s,h,o in rows3}
    r,e=phase(now,rows3,SIBLING,residual_window)
    assert r.get("submitted")==1 and book.orders[-1]["qty"]==10 and book.orders[-1]["code"]==SIBLING
    settle(db,book,book.orders[-1],now,10);RunsRepo(db).finish_run(book.run_id,"FINISHED")
    assert actual_position(db,SIBLING)["qty"]==0 and actual_economics(db,SIBLING)[0]==10
    assert actual_economics(db,TARGET)[0]==10 and Decimal(actual_economics(db,TARGET)[1])==940 and claim(db,cycle)==terminal
    assert total_gets==6 and len(book.calls)==12 and marker_read()==initial_markers and receipt_projection()==all_target_receipts
    with db.connect() as c:
        assert [dict(z) for z in c.execute(sa.select(ack_receipts)).mappings()]==ack_rows
    print("DA_SELECTED_SECOND_ACTUAL "+json.dumps(dict(window=residual_window,holds=n,marks=source_marks,boundaries=boundaries,
        initial=first,second_pre=pre_second,terminal=terminal,target_econ=actual_economics(db,TARGET),target_holding=0,
        sibling_econ=actual_economics(db,SIBLING),fakes=[(x["code"],x["qty"]) for x in book.orders],
        first_native_amount="282",second_native_amount="658",applied_receipts=4,atomic_ack_applied=1,leg_key=leg["client_key"],
        get_count=total_gets,native_ccdl=len(book.calls),host_elapsed_ms=(datetime.now(KST)-host_start).total_seconds()*1000,
        source_auth=False,production=False),sort_keys=True,default=str))
    db.dispose()
