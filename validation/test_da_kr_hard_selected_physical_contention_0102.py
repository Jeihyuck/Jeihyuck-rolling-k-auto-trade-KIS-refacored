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
from trader.kr.hard_exit_residual_fixture import receipts,legs,leg_arms,ack_receipts,SelectedDenied,_raw_digest
from trader.kr.hard_exit_logical_initial_fixture import _scope
from contextlib import contextmanager
from concurrent.futures import ThreadPoolExecutor
from threading import Event,get_ident
from trader.kr.hard_exit_transport_fixture import SelectedTransport,physical_receipts
from trader.kr.hard_exit_transport_context import ACTIVE
from trader import kis_wrapper as kw,config as gate_config
from trader.rate_limit import get_kis_gate
from trader.kr import kis_shared_http_budget
from unittest.mock import MagicMock
import requests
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
def test_actual_selected_second_physical_contention(monkeypatch,tmp_path):
    config(monkeypatch)
    # The hard audit guard denies every actual external Python HTTP/socket;
    # only actual per-instance local fake session.request is allowed. Dummy
    # constructor token is explicitly unauthenticated. No real order flag.
    assert os.environ.get("DA_HARD_TRANSPORT_FIXTURE")=="1" and os.environ.get("ALLOW_REAL_ORDER")=="0"
    assert os.environ.get("KIS_ENV")=="practice"
    for key,val in dict(STRATEGY_MODE="LIVE",LIVE_TRADING_ENABLED="1",DRY_RUN="0",INTENDED_LIVE="1",
        FORCE_LIVE="0",FORCE_HTTP="0",KIS_HTTP_ENABLED="1",DIAG_KIS_CALLS_ENABLED="1",NO_TRADE="0",
        PB1_KIS_RATE_LIMIT_SAFE="1",KR_SHARED_HTTP_BUDGET_ENABLED="1",KR_SHARED_HTTP_RPS_PRACTICE="1.5").items():
        monkeypatch.setenv(key,val)
    monkeypatch.setattr(kw,"CANO","12345678");monkeypatch.setattr(kw,"ACNT_PRDT_CD","01")
    monkeypatch.setattr(kw,"APP_KEY","isolated-dummy-"+uuid4().hex);monkeypatch.setattr(kw,"APP_SECRET","isolated-dummy-secret")
    monkeypatch.setattr(kw.KisAPI,"get_valid_token",lambda *_a,**_k:"isolated-dummy-token")
    assert kw.API_BASE_URL=="https://openapivts.koreainvestment.com:29443"
    # Current actual host may be closed. Explicitly separate fixture policy
    # calendar from actual raw HTTP/receipt/DB host time. Original exact
    # gate/calendar functions compute real outcomes with the synthetic market
    # observation; no original source timestamp is altered or made exchange-authentic.
    orig_live=gate_config.get_live_gate_status_fresh
    orig_calendar=kw._practice_krx_year_end_order_block;orig_session=kw._order_block_reason
    host_gate=orig_live(reason="isolated-actual-host-clock")
    market_clock=[datetime(2027,1,4,13,0,tzinfo=KST)]
    gate_rows=[]
    def live(*,now_kst=None,reason="runtime"):
        status=orig_live(now_kst=market_clock[0],reason=reason)
        gate_rows.append((status.allow_live_gate,status.force_block_live,status.reason,status.now_kst.isoformat()))
        return status
    monkeypatch.setattr(gate_config,"get_live_gate_status_fresh",live)
    monkeypatch.setattr(kw,"_practice_krx_year_end_order_block",lambda _now,env:orig_calendar(market_clock[0],env))
    monkeypatch.setattr(kw,"_order_block_reason",lambda _now=None:orig_session(market_clock[0]))
    assert live().allow_live_gate and orig_session(market_clock[0]) is None and orig_calendar(market_clock[0],"practice") is None
    local=get_kis_gate();original_acquire=local.acquire;admissions=[]
    def acquire(**kwarg):
        wait=original_acquire(**kwarg)
        admissions.append((kwarg["endpoint_category"],kwarg["priority"],wait))
        return wait
    monkeypatch.setattr(local,"acquire",acquire)
    orig_shared=kis_shared_http_budget.acquire;shared=[]
    def shared_admit(**kwargs):
        result=orig_shared(**kwargs)
        shared.append((kwargs["priority"],kwargs["observer"],result[0],result[1],result[2]))
        return result
    monkeypatch.setattr(kis_shared_http_budget,"acquire",shared_admit)
    required=True
    monkeypatch.setenv("KR_PRACTICE_ORDER_HASHKEY_REQUIRED","1")
    fault=os.environ["DA_HARD_CONTENTION_FAULT"]
    assert fault in ("reserve_order","reserve_epoch","reserve_lifecycle","arm_position","final_action","ack_order","native_order_lock","peer_order_held")
    traces=[];blockers=[];writer_errors=[];writer_sql=[];selected_errors=[];edges=[];active_block=[None]
    main_thread=get_ident();worker_seen=Event();worker_pid=[]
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
        selected=SelectedTransport(db,scratch_root=tmp_path,position=actual_position(db,TARGET),account=get_account_key(env="practice"),book=book)
    first_identity=None; first_claim=None; arm_token=None
    source_marks=[];boundaries=[];prior=[];total_gets=0
    def phase(now,rows,code,window="day",read_only=False):
        nonlocal total_gets,first_identity,first_claim,arm_token
        market_clock[0]=market_clock[0].replace(hour=now.hour,minute=now.minute,second=now.second)
        api=kw.KisAPI(kis_env="practice")
        assert type(api) is kw.KisAPI and api.CANO=="12345678" and api.ACNT_PRDT_CD=="01"
        raw=[dict(pdno=s,hldg_qty=str(h),ord_psbl_qty=str(o),pchs_avg_pric="100") for s,h,o in rows]
        pending=list(pages(raw));this=[];hash_body=[]
        target_second=code==TARGET and any(z==(TARGET,7,7) for z in rows)
        live_holder=[]
        old_wait=api._wait_before_order_submit
        def order_wait():
            result=old_wait()
            if target_second and fault=="final_action":
                blocker=hold("action","physical_final")
                blocker.__enter__();live_holder.append(blocker)
            return result
        api._wait_before_order_submit=order_wait
        def local_response(body,url,status=200):
            r=requests.Response();r.status_code=status;r.encoding="utf-8";r.url=url
            r._content=json.dumps(body,separators=(",",":"),ensure_ascii=True).encode("ascii")
            return r
        def native_transport(method,url,**kwargs):
            assert url.startswith(kw.API_BASE_URL+"/")
            hdr=kwargs["headers"];assert hdr["custtype"]=="P" if "custtype" in hdr else url.endswith("/uapi/hashkey")
            if method=="GET" and url.endswith("/trading/inquire-balance"):
                assert pending and kwargs["params"]["CANO"]==api.CANO and kwargs["params"]["ACNT_PRDT_CD"]==api.ACNT_PRDT_CD
                this.append(("balance",kwargs["params"]["CTX_AREA_FK100"],kwargs["params"]["CTX_AREA_NK100"]))
                return pending.pop(0)
            assert method=="POST" and type(kwargs["data"]) is bytes
            body=json.loads(kwargs["data"])
            assert body==dict(CANO=api.CANO,ACNT_PRDT_CD=api.ACNT_PRDT_CD,PDNO=code,SLL_TYPE="01",
                ORD_QTY=str(o),ORD_DVSN="01",ORD_UNPR="0",EXCG_ID_DVSN_CD="KRX")
            if url.endswith("/uapi/hashkey"):
                assert required and not hash_body;hash_body.append(kwargs["data"])
                this.append(("hash",str(o)))
                return local_response({"HASH":"isolated-hash"},url)
            assert url.endswith("/trading/order-cash") and hdr["tr_id"]=="VTTC0011U"
            assert (hash_body==[kwargs["data"]] and hdr.get("hashkey")=="isolated-hash") if required else (not hash_body and "hashkey" not in hdr)
            assert not pending and api._current_hard_exit_balance_proof(e._balance_snapshot,e._balance_snapshot_source,code)==p
            if code==TARGET and o==7:
                inv=ACTIVE.get();assert inv is not None and inv.api is api and inv.entered and inv.attempted and inv.permit.physical_started
                assert active_block[0] is None,"no target independent lock retained over admitted actual callback"
            else:assert ACTIVE.get() is None
            this.append(("physical",code,o))
            result=book.sell_stock_market(code,o)
            return local_response(result,url)
        api.session.request=MagicMock(side_effect=native_transport)
        start=time.perf_counter_ns();state,snap,source=get_balance_state(kis=api,now=now_kst())
        assert state==BALANCE_STATE_OK and source=="api"
        assert snap["output1"]==raw
        assert this==[("balance","",""),("balance","FK-A","NK-A")] and not pending
        total_gets+=2;assert api.session.request.call_count==2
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
        native_send=api.sell_stock_market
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
            try:return native_send(symbol,qty)
            finally:
                if live_holder:
                    live_holder.pop().__exit__(None,None,None)
        api.sell_stock_market=fake_send
        r=tick(e,pos_input(actual_position(db,code),h,o,plans[code]),window)
        assert r["decision_reason"]=="EXIT_HARD_STOP",r
        source_marks.append(dict(code=code,window=window,holding=h,orderable=o,proof_at_input=True,page_count=len(p.page_ids),
            result=r.get("order_result"),submitted=r.get("submitted",0),wall_ms=(time.perf_counter_ns()-start)/1e6))
        # Every real source request stayed inside the original pager. Unexpected
        # additional HTTP through mock is a failing assertion, never network.
        expected=[("balance","",""),("balance","FK-A","NK-A")]
        if target_second:
            if fault=="final_action":expected+=[("hash","7")]
            elif fault in ("ack_order","native_order_lock"):expected+=[("hash","7"),("physical",code,o)]
            else:assert fault in ("reserve_order","reserve_epoch","reserve_lifecycle","arm_position")
        else:expected+=[("hash",str(o)),("physical",code,o)]
        print("DA_SELECTED_CONTENTION_ROUTE_TRACE "+json.dumps(dict(fault=fault,code=code,actual=this,expected=expected,result=r.get("order_result"),errors=writer_errors,selected_errors=selected_errors),sort_keys=True,default=str))
        assert this==expected and api.session.request.call_count==len(expected),(this,r)
        traces.append(this)
        assert ACTIVE.get() is None and getattr(api,"_validation_da_second_transport",None) is None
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
    selected=SelectedTransport(db,scratch_root=tmp_path,position=actual_position(db,TARGET),account=get_account_key(env="practice"),book=book)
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
    sc=schema_for_engine(db)
    with db.connect() as c:
        first_root=dict(c.execute(sa.select(roots).where(roots.c.action_key==first_identity.action_key)).mappings().one())
    first_body=json.loads(first_root["body"])
    first_order_id=first_body["order_id"];position_id=first_body["position_id"];action_key=first_identity.action_key
    def query_kind(statement):
        q=str(statement or "").upper()
        if "PG_TRY_ADVISORY_XACT_LOCK" in q:return "TRY_ADVISORY"
        if "FOR UPDATE" in q:return "NOWAIT" if "NOWAIT" in q else "FOR_UPDATE"
        return "OTHER"
    def before_sql(conn,cursor,statement,parameters,context,executemany):
        if active_block[0] is None:return
        pid=cursor.connection.get_backend_pid();kind=query_kind(statement)
        if pid!=active_block[0]["holder_pid"] and kind!="OTHER":
            writer_sql.append((active_block[0]["label"],pid,kind))
            if get_ident()!=main_thread and kind in ("FOR_UPDATE","NOWAIT"):
                worker_pid.append(pid);worker_seen.set()
    def error_sql(context):
        if active_block[0] is None:return
        ex=context.original_exception
        code=getattr(ex,"pgcode",None)
        if code:
            driver=context.connection.connection.driver_connection
            writer_errors.append((active_block[0]["label"],driver.get_backend_pid(),code,query_kind(context.statement)))
    sa.event.listen(db,"before_cursor_execute",before_sql)
    sa.event.listen(db,"handle_error",error_sql)
    @contextmanager
    def hold(kind,label,own_order=None):
        assert active_block[0] is None
        with db.connect() as holder:
            tx=holder.begin()
            try:
                holder.exec_driver_sql("SET LOCAL lock_timeout='1000ms'")
                holder.exec_driver_sql("SET LOCAL statement_timeout='3000ms'")
                pid=holder.exec_driver_sql("SELECT pg_backend_pid()").scalar_one()
                if kind=="epoch":
                    holder.execute(sa.text("SELECT pg_advisory_xact_lock(hashtext(:identity))"),{"identity":f"trading-epoch:practice:{selected.account}"}).scalar_one()
                elif kind=="lifecycle":
                    scope=json.dumps(_scope(first_identity),separators=(",",":"))
                    lock_id=int.from_bytes(hashlib.sha256(scope.encode("utf-8")).digest()[:8],"big",signed=True)
                    holder.execute(sa.select(sa.func.pg_advisory_xact_lock(lock_id))).scalar_one()
                elif kind=="order":
                    oid=own_order or first_order_id
                    row=holder.execute(sa.select(sc.orders).where(sa.cast(sc.orders.c.order_id,sa.String)==oid).with_for_update()).mappings().one()
                    assert str(row["order_id"])==oid and row["code"]==TARGET and row["env"]=="practice" and row["side"]=="SELL"
                elif kind=="position":
                    row=holder.execute(sa.select(sc.positions).where(sa.cast(sc.positions.c.position_id,sa.String)==position_id).with_for_update()).mappings().one()
                    assert str(row["position_id"])==position_id and row["code"]==TARGET and row["qty"]==7
                elif kind=="action":
                    row=holder.execute(sa.select(sc.execution_claims).where(sc.execution_claims.c.action_key==action_key).with_for_update()).mappings().one()
                    assert row["action_key"]==action_key and row["target_qty"]==10
                else:pytest.fail("unexpected holder kind")
                if kind in ("epoch","lifecycle"):
                    assert holder.exec_driver_sql("SELECT count(*) FROM pg_locks WHERE pid=%s AND granted AND locktype='advisory'",(pid,)).scalar_one()==1
                mark=dict(kind=kind,label=label,holder_pid=pid,started_ns=time.monotonic_ns())
                active_block[0]=mark;blockers.append(mark)
                yield
            finally:
                if active_block[0] is not None:
                    active_block[0]["released_ns"]=time.monotonic_ns()
                    active_block[0]=None
                tx.rollback()
    def inventory():
        with db.connect() as c:
            tables=(sc.orders,sc.fills,sc.positions,sc.execution_claims,sc.execution_attempts,roots,arms,legs,leg_arms,receipts,ack_receipts,physical_receipts)
            filters=(sc.orders.c.code==TARGET,sc.fills.c.code==TARGET,sc.positions.c.code==TARGET,
                sc.execution_claims.c.lifecycle_id==cycle,sc.execution_attempts.c.action_key==action_key,
                roots.c.action_key==action_key,arms.c.action_key==action_key,legs.c.action_key==action_key,
                leg_arms.c.action_key==action_key,receipts.c.scope==selected.scope_sha,ack_receipts.c.scope==selected.scope_sha,physical_receipts.c.scope==selected.scope_sha)
            return [sorted(json.dumps(dict(z),sort_keys=True,default=str) for z in c.execute(sa.select(t).where(f)).mappings()) for t,f in zip(tables,filters)]
    initial_inventory=inventory()
    initial_position=actual_position(db,TARGET)
    old_reserve=selected.reserve_second;old_arm=selected.arm_second;old_ack=selected.commit_ack
    def invoke_locked(fn,kind,label,*args,own_order=None,**kwargs):
        with hold(kind,label,own_order):
            try:return fn(*args,**kwargs)
            except Exception as ex:
                selected_errors.append((label,type(ex).__name__,str(ex) if isinstance(ex,SelectedDenied) else getattr(getattr(ex,"orig",None),"pgcode",None)))
                raise
    if fault.startswith("reserve_"):
        def reserve(*a,**k):return invoke_locked(old_reserve,fault.removeprefix("reserve_"),"reserve",*a,**k)
        selected.reserve_second=reserve
    elif fault=="arm_position":
        def arm(*a,**k):return invoke_locked(old_arm,"position","arm",*a,**k)
        selected.arm_second=arm
    elif fault=="ack_order":
        def ack(runtime,permit,*a,**k):return invoke_locked(old_ack,"order","ack",runtime,permit,*a,own_order=permit.order_id,**k)
        selected.commit_ack=ack
    if fault!="peer_order_held":
        r,e=phase(now,rows2,TARGET,residual_window)
        selected.reserve_second=old_reserve;selected.arm_second=old_arm;selected.commit_ack=old_ack
        assert active_block[0] is None
        expected={"reserve_order":"DA_SELECTED_SECOND_RESERVE_UNPROVEN","reserve_epoch":"DA_SELECTED_SECOND_RESERVE_UNPROVEN",
            "reserve_lifecycle":"DA_SELECTED_SECOND_RESERVE_UNPROVEN","arm_position":"DA_SELECTED_SECOND_ARM_UNPROVEN",
            "final_action":"DA_SELECTED_SECOND_TRANSPORT_UNRESOLVED","ack_order":"DA_SELECTED_SECOND_ACK_UNPROVEN","native_order_lock":"ORDER_OK"}[fault]
        print("DA_CONTENTION_SECOND "+json.dumps(dict(fault=fault,result=r.get("order_result"),expected=expected,claim=claim(db,cycle),
            blockers=blockers,sql=writer_sql,errors=writer_errors,selected=selected_errors),sort_keys=True,default=str))
        assert r.get("order_result")==expected,r
        assert r.get("submitted",0)==int(fault=="native_order_lock"),r
        pre=claim(db,cycle)
        with db.connect() as c:
            ack_rows=[dict(z) for z in c.execute(sa.select(ack_receipts)).mappings()]
            physical_rows=[dict(z) for z in c.execute(sa.select(physical_receipts)).mappings()]
            own_rows=[dict(z) for z in c.execute(sa.select(legs)).mappings()]
            arms2=[dict(z) for z in c.execute(sa.select(leg_arms)).mappings()]
        if fault.startswith("reserve_"):
            current_inventory=inventory();current_position=actual_position(db,TARGET)
            changed_position=[k for k in initial_position if initial_position[k]!=current_position[k]]
            print("DA_RESERVE_LOCK_POSITION_READBACK "+json.dumps(dict(changed_fields={k:dict(before=initial_position[k],after=current_position[k]) for k in changed_position}),sort_keys=True,default=str))
            # Original evaluator may record its current no-order diagnostic,
            # but nothing except its exact observation fields/updated_at may
            # change, and no economic/action/receipt/order row may differ.
            assert set(changed_position).issubset({"last_exit_eval_json","last_exit_plan_eval_json","updated_at"})
            assert pre==first and current_inventory[:2]+current_inventory[3:]==initial_inventory[:2]+initial_inventory[3:]
            assert own_rows==arms2==ack_rows==physical_rows==[] and len(book.orders)==1
            if fault=="reserve_epoch":assert selected_errors==[("reserve","SelectedDenied","EPOCH_BUSY")]
            elif fault=="reserve_lifecycle":assert selected_errors==[("reserve","SelectedDenied","LIFECYCLE_BUSY")]
        elif fault=="arm_position":
            assert pre["state"]=="IN_FLIGHT" and pre["attempts"]==[(3,3,"FILLED",True),(7,None,"CREATED",False)]
            assert len(own_rows)==1 and arms2==ack_rows==physical_rows==[] and len(book.orders)==1
            with db.connect() as c:
                row=c.execute(sa.select(sc.orders).where(sa.cast(sc.orders.c.order_id,sa.String)==own_rows[0]["order_id"])).mappings().one()
                assert row["status"]=="CREATED" and row["kis_odno"] is None and row["submitted_at"] is None
        elif fault=="final_action":
            assert pre["state"]=="UNCERTAIN" and pre["attempts"]==[(3,3,"FILLED",True),(7,None,"UNRESOLVED",False)]
            assert len(own_rows)==len(arms2)==1 and ack_rows==physical_rows==[] and len(book.orders)==1
            with db.connect() as c:
                row=c.execute(sa.select(sc.orders).where(sa.cast(sc.orders.c.order_id,sa.String)==own_rows[0]["order_id"])).mappings().one()
                assert row["status"]=="UNRESOLVED_ACK" and row["kis_odno"] is None
        elif fault=="ack_order":
            assert pre["state"]=="UNCERTAIN" and pre["attempts"]==[(3,3,"FILLED",True),(7,None,"UNRESOLVED",False)]
            assert len(book.orders)==2 and book.orders[-1]["qty"]==7
            assert len(ack_rows)==len(physical_rows)==1 and ack_rows[0]["status"]==physical_rows[0]["status"]=="PENDING"
            with db.connect() as c:
                own_order=c.execute(sa.select(sc.orders).where(sa.cast(sc.orders.c.order_id,sa.String)==own_rows[0]["order_id"])).mappings().one()
                assert own_order["status"]=="CREATED" and own_order["kis_odno"] is None and own_order["acked_at"] is None
        else:
            assert fault=="native_order_lock" and pre["state"]=="IN_FLIGHT" and pre["attempts"]==[(3,3,"FILLED",True),(7,None,"ACKED",False)]
            assert len(book.orders)==2 and book.orders[-1]["qty"]==7
            assert len(ack_rows)==len(physical_rows)==1 and ack_rows[0]["status"]==physical_rows[0]["status"]=="APPLIED"
            own=own_rows[0]
            prior_native=receipt_projection();prior_inv=inventory()
            book.set_fill(book.orders[-1],1)
            raw=deepcopy(book.rows[book.orders[-1]["odno"]])
            ctx=RunContext(run_id=e.run_id,env="practice",strategy="pb1_pullback_close",started_at=now,dry_run=True)
            def held_native():
                try:
                    with selected.native_invocation(book):
                        return reconcile_today(engine=db,kis=book,ctx=ctx,trade_date=now.date(),target_ack=(TARGET,"SELL",book.orders[-1]["odno"],own["client_key"]))
                except Exception as ex:return {"error":type(ex).__name__}
            pool=ThreadPoolExecutor(max_workers=1)
            try:
                with hold("order","native_writer",own_order=own["order_id"]):
                    f=pool.submit(held_native)
                    deadline=time.monotonic()+3
                    assert worker_seen.wait(timeout=2)
                    with db.connect().execution_options(isolation_level="AUTOCOMMIT") as c:
                        while not f.done() and time.monotonic()<deadline and not edges:
                            for pid in set(worker_pid):
                                held=c.exec_driver_sql("SELECT pg_blocking_pids(%s)",(pid,)).scalar_one()
                                if active_block[0]["holder_pid"] in held:edges.append((pid,active_block[0]["holder_pid"]))
                            time.sleep(.005)
                    outcome=f.result(timeout=4)
                    assert edges and all(a!=b for a,b in edges)
            finally:
                # The holder has already rolled back if an assertion or
                # timeout occurs; never wait for a worker while retaining it.
                pool.shutdown(wait=True,cancel_futures=True)
            post_inv=inventory();post_native=receipt_projection()
            added=[z for z in post_native if z not in prior_native]
            print("DA_NATIVE_ACTUAL_LOCK_PENDING "+json.dumps(dict(outcome=outcome,edges=edges,errors=writer_errors,
                changed=[i for i,(a,b) in enumerate(zip(prior_inv,post_inv)) if a!=b],new_status=[z["status"] for z in added]),sort_keys=True,default=str))
            assert prior_inv[:9]+prior_inv[10:]==post_inv[:9]+post_inv[10:] and all(z in post_native for z in prior_native)
            assert len(added)==1 and added[0]["status"]=="PENDING" and added[0]["digest"]==_raw_digest(selected.scope_sha,raw)
            assert json.loads(added[0]["raw_body"])==raw and all(added[0][k] is None for k in ("order_id","attempt_id","cumulative","amount"))
            assert actual_position(db,TARGET)["qty"]==7 and actual_economics(db,TARGET)[0]==3
            # Known genuine ACK and exact same native partial after actual
            # holder released. Original historical writer may apply once; no
            # new physical fake/permission or invented retry.
            settle(db,book,book.orders[-1],now,7)
            assert claim(db,cycle)["state"]=="SATISFIED" and actual_position(db,TARGET)["qty"]==0
            assert actual_economics(db,TARGET)[0]==10 and Decimal(actual_economics(db,TARGET)[1])==940
        if fault!="native_order_lock":assert actual_position(db,TARGET)["qty"]==7 and actual_economics(db,TARGET)[0]==3
        RunsRepo(db).finish_run(e.run_id,"FINISHED")
        assert len(blockers)==1 and any(pid!=blockers[0]["holder_pid"] for label,pid,kind in writer_sql if label==blockers[0]["label"])
        if fault in ("reserve_order","arm_position","final_action","ack_order"):
            assert any(code=="55P03" and kind=="NOWAIT" and pid!=blockers[0]["holder_pid"] for label,pid,code,kind in writer_errors),writer_errors
        elif fault=="native_order_lock":
            assert any(code=="55P03" and kind=="FOR_UPDATE" and pid!=blockers[0]["holder_pid"] for label,pid,code,kind in writer_errors),writer_errors
        else:assert not writer_errors and any(kind=="TRY_ADVISORY" for label,pid,kind in writer_sql)
    else:
        assert claim(db,cycle)==first and inventory()==initial_inventory
    invariant=inventory()
    target_source=0 if fault=="native_order_lock" else 7
    rows3=[(s,target_source,target_source) if s==TARGET else (s,10,10) for s in symbols]
    @contextmanager
    def peer_guard():
        if fault=="peer_order_held":
            with hold("order","independent_peer_while_target_held"):yield
        else:yield
    with peer_guard():
        rr,ee=phase(now,rows3,SIBLING,residual_window)
        assert rr.get("submitted")==1 and book.orders[-1]["qty"]==10 and book.orders[-1]["code"]==SIBLING
        order=book.orders[-1]
        with db.connect() as c:peer_key=c.execute(sa.select(sc.orders.c.client_order_key).where(sc.orders.c.kis_odno==order["odno"])).scalar_one()
        ctx=RunContext(run_id=order["run_id"],env="practice",strategy="pb1_pullback_close",started_at=now,dry_run=True)
        for qty in (1,10):
            book.set_fill(order,qty)
            for _ in (0,1):
                with selected.native_invocation(book):out=reconcile_today(engine=db,kis=book,ctx=ctx,trade_date=now.date(),target_ack=(SIBLING,"SELL",order["odno"],peer_key))
                assert out.get("target_only") is True and actual_economics(db,SIBLING)[0]==qty and inventory()==invariant
        RunsRepo(db).finish_run(order["run_id"],"FINISHED")
    assert actual_position(db,SIBLING)["qty"]==0 and Decimal(actual_economics(db,SIBLING)[1])==940
    assert active_block[0] is None
    if fault=="peer_order_held":
        assert len(blockers)==1 and not writer_errors and claim(db,cycle)==first
        assert any(pid!=blockers[0]["holder_pid"] for label,pid,kind in writer_sql)
    print("DA_SELECTED_CONTENTION_ACTUAL "+json.dumps(dict(holds=n,fault=fault,blockers=blockers,writer_sql=writer_sql,writer_errors=writer_errors,
        selected_errors=selected_errors,blocking_edges=edges,target_econ=actual_economics(db,TARGET),target_holding=actual_position(db,TARGET)["qty"],
        terminal=claim(db,cycle),sibling=actual_economics(db,SIBLING),physical_traces=traces,source_auth=False,production=False),sort_keys=True,default=str))
    db.dispose()
