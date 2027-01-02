"""Validation-only exact current Dual-Agent PB1 hard-exit orderable/semantic baseline.
Original route, native-shaped local fake KIS book and original reconcile; no
operating credentials, broker request, claim synthesis or position restamp."""
from datetime import datetime,timezone,timedelta
from copy import deepcopy
from trader.trade_plan import build_entry_exit_plan,validate_entry_exit_plan
from decimal import Decimal
from pathlib import Path
from zoneinfo import ZoneInfo
import json,os,hashlib,time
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
        t=c.execute(sa.select(s.execution_attempts).where(s.execution_attempts.c.action_key==a["action_key"])).mappings().all()
        return dict(key=a["action_key"],target=a["target_qty"],cum=a["cumulative_filled_qty"],remaining=a["remaining_target_qty"],
            state=a["action_state"],active=a["active_attempt_id"],attempts=[(z["requested_qty"],z["cumulative_filled_qty"],z["attempt_state"],z["authoritative"]) for z in t])
def settle(db,kis,order,clock,expected_before):
    assert _resolve_reconcile_run_id(db,order["run_id"])==order["run_id"]
    ctx=RunContext(run_id=order["run_id"],env="practice",strategy="pb1_pullback_close",started_at=clock,dry_run=True)
    previous_qty=actual_economics(db,order["code"])[0]
    for q in (1,order["qty"]):
        kis.set_fill(order,q)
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
        replay=reconcile_today(engine=db,kis=kis,ctx=ctx,trade_date=clock.date())
        assert replay["ok"]==out["ok"] and replay["degraded"]==out["degraded"] and replay["execution_claim_observation_failures"]==0,replay
        assert duplicate==actual_economics(db,order["code"])
def test_exact_source_to_original_pb1(monkeypatch,tmp_path):
    config(monkeypatch)
    n=int(os.environ["DA_HARD_RESIDUAL_LOAD"]);mode=os.environ["DA_HARD_SOURCE_ROUTE_CASE"]
    assert n in (5,10,15) and mode in ("clean","invalidated_after_claim")
    host_start=datetime.now(KST);clock=host_start.replace(hour=13,minute=0,second=0,microsecond=0)
    url="sqlite:///"+str(tmp_path/"source-route.db");db=sa.create_engine(url)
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
    book=NativeFixtureBook(clock)
    source_marks=[];boundaries=[];prior=[];total_gets=0
    def phase(now,rows,code,window="day",invalidate=False):
        nonlocal total_gets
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
        # Read-only observations at original claim and physical callback. No
        # proof is injected, and original route receives no new permission/veto.
        old_claim=e._claim_pb1_submit_action
        def observe_claim(*a,**kw):
            observed=api._current_hard_exit_balance_proof(e._balance_snapshot,e._balance_snapshot_source,code)
            assert observed==p
            result=old_claim(*a,**kw)
            boundaries.append(dict(code=code,phase=window,at="claim",qty=kw["requested_qty"],proof=True,acquired=result[1].acquired))
            if invalidate:
                assert result[1].acquired
                api.invalidate_balance_cache(reason="fixture-after-original-claim")
                assert api._current_hard_exit_balance_proof(snap,source,code) is None
            return result
        e._claim_pb1_submit_action=observe_claim
        def fake_send(symbol,qty):
            assert symbol==code
            observed=api._current_hard_exit_balance_proof(e._balance_snapshot,e._balance_snapshot_source,code)
            boundaries.append(dict(code=code,phase=window,at="fake",qty=qty,proof=observed is not None))
            assert (observed is None if invalidate else observed==p)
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
    r,e=phase(clock,rows1,TARGET,invalidate=mode=="invalidated_after_claim")
    assert r.get("submitted")==1 and [(x["code"],x["qty"]) for x in book.orders]==[(TARGET,3)],r
    cycle=str(actual_position(db,TARGET)["position_cycle_id"])
    assert claim(db,cycle)["target"]==3
    if mode=="invalidated_after_claim":
        # This is a proof of the unmodified original route's missing source
        # consume boundary, not a new veto or permission. No adverse fill.
        assert boundaries[-1]==dict(code=TARGET,phase="day",at="fake",qty=3,proof=False)
        assert int(actual_position(db,TARGET)["qty"])==10 and actual_economics(db,TARGET)[0]==0
        assert claim(db,cycle)["state"]=="IN_FLIGHT"
        RunsRepo(db).finish_run(book.run_id,"FINISHED")
        print("DA_HARD_SOURCE_ROUTE "+json.dumps(dict(mode=mode,holds=n,marks=source_marks,boundaries=boundaries,
            target_econ=actual_economics(db,TARGET),target_holding=10,fakes=[(TARGET,3)],get_count=total_gets,source_auth=False,production=False),sort_keys=True,default=str))
        db.dispose();return
    assert boundaries[-1]["proof"] is True
    settle(db,book,book.orders[0],clock,10);RunsRepo(db).finish_run(book.run_id,"FINISHED")
    first=claim(db,cycle);assert first["state"]=="SATISFIED" and first["cum"]==3 and first["remaining"]==0
    original=actual_position(db,TARGET);assert int(original["qty"])==7
    db.dispose();db=sa.create_engine(url)
    assert actual_position(db,TARGET)==original and claim(db,cycle)==first
    rows2=[(s,7,7) if s==TARGET else (s,10,10) for s in symbols]
    for window,now in (("day",clock+timedelta(seconds=15)),("close",clock.replace(hour=15,minute=20))):
        r,e=phase(now,rows2,TARGET,window)
        assert r.get("submitted",0)==0 and r["order_result"]=="EXECUTION_ACTION_ALREADY_SATISFIED",r
        assert claim(db,cycle)==first and actual_position(db,TARGET)["qty"]==7 and len(book.orders)==1
        RunsRepo(db).finish_run(book.run_id,"FINISHED")
    assert {s:int(actual_position(db,s)["qty"]) for s in symbols}=={s:h for s,h,o in rows2}
    r,e=phase(now,rows2,SIBLING,window)
    assert r.get("submitted")==1 and book.orders[-1]["qty"]==10 and book.orders[-1]["code"]==SIBLING
    settle(db,book,book.orders[-1],now,10);RunsRepo(db).finish_run(book.run_id,"FINISHED")
    assert actual_position(db,SIBLING)["qty"]==0 and actual_economics(db,SIBLING)[0]==10
    assert actual_economics(db,TARGET)[0]==3 and Decimal(actual_economics(db,TARGET)[1])==282
    assert total_gets==8 and len(book.calls)==8
    print("DA_HARD_SOURCE_ROUTE "+json.dumps(dict(mode=mode,holds=n,marks=source_marks,boundaries=boundaries,claim=first,
        target_econ=actual_economics(db,TARGET),target_holding=7,sibling_econ=actual_economics(db,SIBLING),
        fakes=[(x["code"],x["qty"]) for x in book.orders],get_count=total_gets,native_ccdl=len(book.calls),source_auth=False,production=False),sort_keys=True,default=str))
    db.dispose()
