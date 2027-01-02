"""Validation-only exact current Dual-Agent PB1 hard-exit orderable/semantic baseline.
Original route, native-shaped local fake KIS book and original reconcile; no
operating credentials, broker request, claim synthesis or position restamp."""
from datetime import datetime,timezone,timedelta
from copy import deepcopy
from trader.trade_plan import build_entry_exit_plan,validate_entry_exit_plan
from decimal import Decimal
from pathlib import Path
from zoneinfo import ZoneInfo
import json,os,ipaddress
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
        at=datetime.now(KST)  # NEW local fake native order time, separate synthetic decision clock
        self.orders.append(dict(code=code,qty=qty,odno=odno,run_id=self.run_id,market_at=at.isoformat(),decision_at=self.clock.isoformat(),host_at=at.astimezone(timezone.utc).isoformat()))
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
def engine(db,kis,clock,rows,window="day"):
    run=RunsRepo(db).start_run(env="practice",strategy="pb1_pullback_close",run_window=window,phase="manage",
        event_name="isolated-native-fixture",dry_run=False,git_sha="206e2604104f1d5dd9d1e824fb200cf9ad9238f2",
        workflow=None,workflow_run_id=None,workflow_attempt=None,config_json={"validation_only":True})
    assert _resolve_reconcile_run_id(db,run)==run
    kis.run_id=run
    e=PB1Engine(universe_repo=object(),orders_repo=OrdersRepo(db),fills_repo=FillsRepo(db),positions_repo=PositionsRepo(db),
        ledger_repo=LedgerEventsRepo(db),kis=kis,window=WindowDecision(name=window,phase="manage"),window_label=window,phase="manage",
        dry_run=False,intended_live=True,env="practice",run_id=run,order_allowed=True,trading_day=True,
        now_kst_value=clock,balance_snapshot={"output1":[dict(pdno=s,hldg_qty=str(h),ord_psbl_qty=str(o),pchs_avg_pric="100") for s,h,o in rows],"output2":[{}]},balance_source="api")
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
def exact_state(db):
    schema=schema_for_engine(db)
    with db.connect() as conn:
        return {name:sorted((dict(r) for r in conn.execute(sa.select(getattr(schema,name))).mappings()),key=repr) for name in ("orders","fills","positions","execution_claims","execution_attempts")}

def settle(db,kis,order,clock,expected_before):
    assert _resolve_reconcile_run_id(db,order["run_id"])==order["run_id"]
    ctx=RunContext(run_id=order["run_id"],env="practice",strategy="pb1_pullback_close",started_at=clock,dry_run=True)
    previous_qty=actual_economics(db,order["code"])[0]
    executed=[]
    def track(conn,cursor,stmt,params,ctx,many):
        if "INSERT INTO fills" in stmt and "jsonb_extract_path_text" in stmt:
            executed.append(1)
    sa.event.listen(db,"after_cursor_execute",track)
    for q in (1,order["qty"]):
        kis.set_fill(order,q)
        sql_before=len(executed)
        out=reconcile_today(engine=db,kis=kis,ctx=ctx,trade_date=clock.date())
        assert len(executed)>sql_before,"exact candidate SQL upsert not executed"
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
        # Exact same quantity but independently contradictory native amount.
        # Original successful proof remains unchanged; no fabricated repair.
        before=exact_state(db);old_row=deepcopy(kis.rows[order["odno"]])
        wrong=deepcopy(old_row);wrong["tot_ccld_amt"]=str(int(old_row["tot_ccld_amt"])+1)
        wrong["avg_prvs"]=str(Decimal(wrong["tot_ccld_amt"])/q)
        kis.rows[order["odno"]]=wrong
        try:
            try:
                denied=reconcile_today(engine=db,kis=kis,ctx=ctx,trade_date=clock.date(),target_ack=(order["code"],"SELL",order["odno"],key))
            except RuntimeError as exc:
                reason=str(exc)
                assert reason in {"KR_CUMULATIVE_FILL_SAME_QTY_NOTIONAL_CONFLICT","KR_SELL_RECONCILE_CONFIRMED_PRICE_CONFLICT"},reason
            else:
                errors=[x["error"] for x in denied.get("execution_claim_observation_failure_details",[])]
                assert denied.get("ok") is False and any(x in {"KR_CUMULATIVE_FILL_SAME_QTY_NOTIONAL_CONFLICT","KR_SELL_RECONCILE_CONFIRMED_PRICE_CONFLICT"} for x in errors),denied
                reason=next(x for x in errors if x in {"KR_CUMULATIVE_FILL_SAME_QTY_NOTIONAL_CONFLICT","KR_SELL_RECONCILE_CONFIRMED_PRICE_CONFLICT"})
            assert exact_state(db)==before
        finally:kis.rows[order["odno"]]=old_row
        recovered=reconcile_today(engine=db,kis=kis,ctx=ctx,trade_date=clock.date())
        assert recovered["ok"]==out["ok"] and recovered["degraded"]==out["degraded"] and recovered["execution_claim_observation_failures"]==0,recovered
        assert duplicate==actual_economics(db,order["code"])
        print("DA_PG_COMPILER_CONFLICT "+json.dumps(dict(code=order["code"],qty=q,requested=order["qty"],original_gross=old_row["tot_ccld_amt"],same_qty_gross_plus_one_denied=True,reason=reason,rollback_exact=True,restored_replay=True,actual_compat_sql_executions=len(executed)),sort_keys=True))
    sa.event.remove(db,"after_cursor_execute",track)

def direct_conflict(db,code):
    schema=schema_for_engine(db)
    with db.connect() as conn:
        f=dict(conn.execute(sa.select(schema.fills).where(schema.fills.c.code==code,schema.fills.c.side=="SELL")).mappings().one())
    before=exact_state(db);raw=deepcopy(f["raw_json"])
    if isinstance(raw,str):raw=json.loads(raw)
    native=raw.get("kis_response",raw)
    assert int(native["tot_ccld_qty"])==int(f["qty"])
    native["tot_ccld_amt"]=str(int(native["tot_ccld_amt"])+1)
    native["avg_prvs"]=str(Decimal(native["tot_ccld_amt"])/int(f["qty"]))
    price=float(Decimal(native["avg_prvs"]))
    keys=("env","run_id","order_id","kis_odno","trade_id","code","market","side","qty","fee","tax","filled_at","fill_meta_json","position_cycle_id","portfolio_epoch_id","trading_epoch_id")
    args={k:f[k] for k in keys}
    for k in ("run_id","order_id"):
        if args[k] is not None:args[k]=str(args[k])
    assert args["trade_id"]==f["broker_fill_id"] and args["fill_meta_json"]["evidence_kind"]=="KIS_ORDER_CUMULATIVE_EXECUTION"
    with pytest.raises(RuntimeError,match="KR_CUMULATIVE_FILL_SAME_QTY_NOTIONAL_CONFLICT"):
        FillsRepo(db).upsert_fill(**args,price=price,raw_json=raw)
    assert exact_state(db)==before
    print("DA_PG_DIRECT_CONFLICT "+json.dumps(dict(code=code,qty=f["qty"],same_qty_gross_plus_one_denied=True,rollback_exact=True),sort_keys=True))

def test_candidate_pg_native_cumulative_compiler(monkeypatch,tmp_path):
    config(monkeypatch)
    n=int(os.environ["DA_HARD_RESIDUAL_LOAD"])
    # Same native fake broker market date as actual durable host DB day. Market
    # clock explicit synthetic regular decision; host submission observed separately.
    host_start=datetime.now(KST);clock=host_start.replace(hour=13,minute=0,second=0,microsecond=0)
    version=os.environ["DA_PG_SA_VERSION"];assert version in ("2.0.44","2.0.46") and sa.__version__==version
    url="postgresql+psycopg2://postgres:fixture-only@127.0.0.1:5432/da_hard_logical_isolated"
    assert os.environ.get("DA_HARD_LOGICAL_PRIVATE_PG")=="1"
    db=sa.create_engine(url)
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
    plans={code:build_entry_exit_plan(code=code,market="J",entry_style_selected="ENTRY_PULLBACK",entry_reason="ENTRY_PULLBACK",
        entry_price=100.,features={"stop_price":92.}).to_dict() for code in symbols}
    for plan in plans.values():
        assert validate_entry_exit_plan(plan) and plan["trade_horizon"]=="SWING" and plan["eod_action"]=="CARRY_IF_NO_EXIT_SIGNAL"
        assert plan["risk_plan"]["risk_R"]==8. and plan["risk_plan"]["initial_stop"]==92.
    for code in symbols:
        row,_=PositionsRepo(db).get_or_create_imported_cycle_for_kis_holding(env="practice",strategy="pb1_pullback_close",account_id=get_account_key(env="practice"),
            sid=1,mode=1,code=code,market="J",qty=10,avg_price=100.)
        assert row is not None and int(row["qty"])==10
    kis=NativeFixtureBook(clock);p0=actual_position(db,TARGET);cycle=str(p0["position_cycle_id"])
    source1=[(s,10,3 if s==TARGET else 10) for s in symbols]
    e=engine(db,kis,clock,source1);r=tick(e,pos_input(p0,10,3,plans[TARGET]))
    assert r["decision_reason"]=="EXIT_HARD_STOP" and r.get("submitted")==1,r
    assert [(x["code"],x["qty"]) for x in kis.orders]==[(TARGET,3)]
    initial=claim(db,cycle);assert initial["target"]==3 and initial["attempts"][0][0]==3
    settle(db,kis,kis.orders[0],clock,10)
    RunsRepo(db).finish_run(kis.orders[0]["run_id"],"FINISHED")
    first=claim(db,cycle);assert first["state"]=="SATISFIED" and first["cum"]==3 and first["remaining"]==0,first
    actual=actual_position(db,TARGET);assert int(actual["qty"])==7 and actual["status"]=="OPEN"
    assert actual_economics(db,TARGET)[0]==3 and Decimal(actual_economics(db,TARGET)[1])==282
    db.dispose();db=sa.create_engine(url)
    assert claim(db,cycle)==first and actual_position(db,TARGET)==actual
    statuses=[];new_target_settled=False
    for window,now in (("day",clock+timedelta(seconds=15)),("close",clock.replace(hour=15,minute=20))):
        kis.clock=now
        # New independently constructed synthetic complete rows for each actual
        # restarted runtime; same true residual, no prior receipt redating.
        source2=[(s,7,7) if s==TARGET else (s,10,10) for s in symbols]
        resumed=engine(db,kis,now,source2,window);r=tick(resumed,pos_input(actual_position(db,TARGET),7,7,plans[TARGET]),window)
        phase=dict(window=window,market_at=now.isoformat(),decision=r.get("decision_reason"),result=r.get("order_result"),
            skip=r.get("order_skip_reasons"),submitted=r.get("submitted",0),qty_before=7,prior=first)
        print("DA_RESIDUAL_PHASE "+json.dumps(phase,sort_keys=True,default=str))
        assert r["decision_reason"]=="EXIT_HARD_STOP",r
        statuses.append(phase)
        if r.get("submitted",0):
            assert len(kis.orders)==2 and kis.orders[-1]["qty"]==7
            settle(db,kis,kis.orders[-1],now,7)  # original positive is permitted if actual source allows
            assert int(actual_position(db,TARGET)["qty"])==0;new_target_settled=True
            RunsRepo(db).finish_run(kis.run_id,"FINISHED");break
        assert len(kis.orders)==1 and claim(db,cycle)==first and int(actual_position(db,TARGET)["qty"])==7
        RunsRepo(db).finish_run(kis.run_id,"FINISHED")
    expected_target=0 if new_target_settled else 7
    peer_source=[(s,expected_target,expected_target) if s==TARGET else (s,10,10) for s in symbols]
    assert {s:int(actual_position(db,s)["qty"]) for s in symbols}=={s:h for s,h,o in peer_source}
    peer=engine(db,kis,now,peer_source,window);r=tick(peer,pos_input(actual_position(db,SIBLING),10,10,plans[SIBLING]),window)
    assert r["decision_reason"]=="EXIT_HARD_STOP" and r.get("submitted")==1,r
    assert kis.orders[-1]["code"]==SIBLING and kis.orders[-1]["qty"]==10;settle(db,kis,kis.orders[-1],now,10)
    assert int(actual_position(db,SIBLING)["qty"])==0 and actual_economics(db,SIBLING)[0]==10
    RunsRepo(db).finish_run(kis.run_id,"FINISHED")
    assert expected_target==7 and len(kis.orders)==2 and actual_economics(db,TARGET)[0]==3 and Decimal(actual_economics(db,TARGET)[1])==282
    assert Decimal(actual_economics(db,SIBLING)[1])==940 and len(kis.calls)==16
    direct_conflict(db,TARGET);direct_conflict(db,SIBLING)
    print("DA_PG_COMPILER "+json.dumps(dict(version=version,result="CANDIDATE_NATIVE_LIFECYCLE",holds=n,first=first,remaining=int(actual_position(db,TARGET)["qty"]),
        outcomes=statuses,fakes=[(x["code"],x["qty"]) for x in kis.orders],target_economics=actual_economics(db,TARGET),
        sibling_economics=actual_economics(db,SIBLING),native_gets=len(kis.calls),market_clock=clock.isoformat(),host_started=host_start.isoformat(),
        actual_orders=0,source_auth=False,production=False),sort_keys=True,default=str))
    db.dispose()
