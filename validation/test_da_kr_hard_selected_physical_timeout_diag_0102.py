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
from trader.kr.hard_exit_residual_fixture import receipts,legs,leg_arms,ack_receipts,SelectedDenied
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
def test_actual_selected_second_native_physical_timeout_diagnostic(monkeypatch,tmp_path):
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
    fault="timeout"
    assert os.environ.get("DA_HARD_PHYSICAL_FAULT")=="timeout"
    required=True
    monkeypatch.setenv("KR_PRACTICE_ORDER_HASHKEY_REQUIRED","1")
    traces=[];fault_marks=[];quota_horizon=[]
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
        captured_header=[]
        orig_headers=api._headers
        def headers(tr_id,*a,**k):
            value=orig_headers(tr_id,*a,**k)
            if tr_id=="VTTC0011U":captured_header.append(value)
            return value
        api._headers=headers
        old_wait=api._wait_before_order_submit
        def order_wait():
            result=old_wait()
            if target_second:
                if fault=="source_wait":
                    api.invalidate_balance_cache(reason="fixture-after-original-rate-wait-before-physical")
                    fault_marks.append("source_invalidated_after_original_wait")
                elif fault=="header_mutation":
                    assert len(captured_header)==1
                    captured_header[0]["custtype"]="B"
                    fault_marks.append("exact_generated_header_mutated")
                elif fault=="attribute_loss":
                    assert ACTIVE.get() is getattr(api,"_validation_da_second_transport",None)
                    del api._validation_da_second_transport
                    fault_marks.append("api_attribute_removed_context_live")
                elif fault=="quota_denied":
                    assert kis_shared_http_budget.penalize(environment="practice",appkey=kw.APP_KEY,seconds=12)
                    # Exact actual local lease, never guessed or reset.
                    pp=kis_shared_http_budget._path("practice",kw.APP_KEY)
                    import fcntl
                    with kis_shared_http_budget._locked_file(pp) as fl:
                        fcntl.flock(fl.fileno(),fcntl.LOCK_SH|fcntl.LOCK_NB)
                        state=kis_shared_http_budget._read(fl,time.monotonic(),kis_shared_http_budget._rate())
                    quota_horizon.append(state["cooldown_until"])
                    fault_marks.append("actual_local_shared_cooldown")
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
                return local_response({"HASH":""} if target_second and fault=="hash_fail" else {"HASH":"isolated-hash"},url)
            assert url.endswith("/trading/order-cash") and hdr["tr_id"]=="VTTC0011U"
            assert (hash_body==[kwargs["data"]] and hdr.get("hashkey")=="isolated-hash") if required else (not hash_body and "hashkey" not in hdr)
            assert not pending and api._current_hard_exit_balance_proof(e._balance_snapshot,e._balance_snapshot_source,code)==p
            if code==TARGET and o==7:
                inv=ACTIVE.get();assert inv is not None and inv.api is api and inv.entered and inv.attempted and inv.permit.physical_started
            else:assert ACTIVE.get() is None
            this.append(("physical",code,o))
            if target_second and fault=="reject":return local_response(dict(rt_cd="1",msg_cd="FIXTURE_REJECT",msg1="fixture reject",output={}),url)
            result=book.sell_stock_market(code,o)
            if target_second and fault=="timeout":raise requests.exceptions.ReadTimeout("isolated actual local fake lost response")
            if target_second and fault=="source_after_return":
                api.invalidate_balance_cache(reason="fixture-actual-physical-entry-before-return")
                fault_marks.append("source_invalidated_after_fake_entry")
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
            if target_second:
                inv=ACTIVE.get();assert inv is not None and inv.permit.physical_started
                original_hash=inv.before_hash
                def inspect_hash(api,body,tr_id,is_sell):
                    fault_marks.append(("original_hash_body_qty",body["ORD_QTY"]))
                    return original_hash(api,body,tr_id,is_sell)
                inv.before_hash=inspect_hash
                if fault=="clamp":
                    fresh=[dict(z) for z in raw]
                    next(z for z in fresh if z["pdno"]==TARGET)["ord_psbl_qty"]="3"
                    api.invalidate_balance_cache(reason="fixture-actual-new-generic-clamp")
                    pending.extend(pages(fresh))
                    fault_marks.append("original_new_balance_pages_orderable3")
                elif fault=="no_trade":
                    monkeypatch.setenv("NO_TRADE","1")
                elif fault=="closed":
                    old_market=market_clock[0]
                    actual_gate=orig_live(reason="isolated-actual-native-closed-control")
                    if not actual_gate.allow_live_gate:
                        market_clock[0]=actual_gate.now_kst
                        fault_marks.append(("actual_host_closed",actual_gate.reason))
                    else:
                        market_clock[0]=datetime(2027,1,2,13,0,tzinfo=KST)
                        assert not orig_live(now_kst=market_clock[0],reason="isolated-explicit-closed-fixture").allow_live_gate
                        fault_marks.append(("explicit_synthetic_closed",market_clock[0].isoformat()))
                try:return native_send(symbol,qty)
                finally:
                    if fault=="no_trade":monkeypatch.setenv("NO_TRADE","0")
                    elif fault=="closed":market_clock[0]=old_market
            return native_send(symbol,qty)
        api.sell_stock_market=fake_send
        r=tick(e,pos_input(actual_position(db,code),h,o,plans[code]),window)
        assert r["decision_reason"]=="EXIT_HARD_STOP",r
        source_marks.append(dict(code=code,window=window,holding=h,orderable=o,proof_at_input=True,page_count=len(p.page_ids),
            result=r.get("order_result"),submitted=r.get("submitted",0),wall_ms=(time.perf_counter_ns()-start)/1e6))
        # Every real source request stayed inside the original pager. Unexpected
        # additional HTTP through mock is a failing assertion, never network.
        expected=[("balance","",""),("balance","FK-A","NK-A")]
        if target_second:
            if fault=="clamp":expected+=list(expected);total_gets+=2
            elif fault in ("no_trade","closed"):pass
            elif fault in ("source_wait","header_mutation","attribute_loss","hash_fail","quota_denied"):expected+=[("hash","7")]
            else:expected+=[("hash","7"),("physical",code,7)]
        else:expected+=[("hash",str(o)),("physical",code,o)]
        print("DA_SELECTED_PHYSICAL_ADVERSE_TRACE "+json.dumps(dict(fault=fault,code=code,this=this,expected=expected,result=r.get("order_result"),
            gate_rows=gate_rows[-4:],fault_marks=fault_marks),sort_keys=True,default=str))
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
    r,e=phase(now,rows2,TARGET,residual_window)
    print("DA_SELECTED_SECOND_ROUTE "+json.dumps(dict(window=residual_window,result=r.get("order_result"),skip=r.get("order_skip_reasons"),
        decision=r.get("decision_reason"),selected_type=r.get("selected_denial_type"),claim=claim(db,cycle),boundaries=boundaries),sort_keys=True,default=str))
    positive=fault=="source_after_return"
    physical_entered=any(z[0]=="physical" and z[1:]==(TARGET,7) for tr in traces for z in tr)
    assert physical_entered==(fault in ("timeout","reject","source_after_return"))
    assert r["decision_reason"]=="EXIT_HARD_STOP" and r.get("submitted",0)==int(positive),r
    if not positive:assert r.get("order_result")=="DA_SELECTED_SECOND_TRANSPORT_UNRESOLVED",r
    assert [(z["code"],z["qty"]) for z in book.orders]==([(TARGET,3),(TARGET,7)] if fault in ("timeout","source_after_return") else [(TARGET,3)])
    sc=schema_for_engine(db)
    def receipt_inventory():
        with db.connect() as c:
            return ([dict(z) for z in c.execute(sa.select(ack_receipts)).mappings()],
                [dict(z) for z in c.execute(sa.select(physical_receipts)).mappings()])
    def target_invariant():
        with db.connect() as c:
            tables=(sc.orders,sc.fills,sc.positions,sc.execution_claims,sc.execution_attempts,roots,arms,legs,leg_arms,receipts,ack_receipts,physical_receipts)
            filters=(sc.orders.c.code==TARGET,sc.fills.c.code==TARGET,sc.positions.c.code==TARGET,
                sc.execution_claims.c.lifecycle_id==cycle,sc.execution_attempts.c.action_key==first_identity.action_key,
                roots.c.action_key==first_identity.action_key,arms.c.action_key==first_identity.action_key,
                legs.c.action_key==first_identity.action_key,leg_arms.c.action_key==first_identity.action_key,
                receipts.c.scope==selected.scope_sha,ack_receipts.c.scope==selected.scope_sha,physical_receipts.c.scope==selected.scope_sha)
            return [sorted(json.dumps(dict(z),sort_keys=True,default=str) for z in c.execute(sa.select(t).where(f)).mappings()) for t,f in zip(tables,filters)]
    ack_rows,raw_physical=receipt_inventory()
    pre=claim(db,cycle)
    if positive:
        assert len(ack_rows)==len(raw_physical)==1 and ack_rows[0]["status"]==raw_physical[0]["status"]=="APPLIED"
        settle(db,book,book.orders[-1],now,7)
        assert claim(db,cycle)["state"]=="SATISFIED" and actual_position(db,TARGET)["qty"]==0
        assert actual_economics(db,TARGET)[0]==10 and Decimal(actual_economics(db,TARGET)[1])==940
    else:
        assert pre["state"]=="UNCERTAIN" and pre["active"] is not None and pre["attempts"]==[(3,3,"FILLED",True),(7,None,"UNRESOLVED",False)]
        assert ack_rows==[] and len(raw_physical)==int(fault=="reject")
        if fault=="reject":assert raw_physical[0]["status"]=="PENDING" and json.loads(raw_physical[0]["raw"])["rt_cd"]=="1"
        assert actual_position(db,TARGET)["qty"]==7 and actual_economics(db,TARGET)[0]==3
        # Even after no-row timeout, actual exact minted permit and a coherent
        # dataclass copy cannot reenter the wrapper permission context.
        permit=selected._physical_permit;assert permit is not None and permit.physical_started
        copies=(permit,replace(permit,physical_started=False,ack_captured=False))
        for test_permit in copies:
            with pytest.raises(SelectedDenied,match="PHYSICAL_INVOCATION"):
                with selected.physical_invocation(e,test_permit):pytest.fail("reentry context unexpectedly granted")
        if fault=="clamp":assert ("original_hash_body_qty","3") in fault_marks
        if fault=="timeout":
            late_before=target_invariant()
            old_native=receipt_projection()
            def all_position_rows():
                with db.connect() as c:
                    return {z["code"]:dict(z) for z in c.execute(sa.select(sc.positions).where(sc.positions.c.env=="practice")).mappings().all()}
            before_positions=all_position_rows()
            dml=[]
            import traceback,re
            def original_dml(conn,cursor,statement,parameters,context,executemany):
                # Record the actual SQL statement's assignment names and exact
                # original call stack, never actual bound params or raw tokens.
                sql=str(statement or "")
                match=re.match(r"\s*(UPDATE|INSERT INTO|DELETE FROM)\s+(?:public\.)?[\"']?positions[\"']?\b",sql,re.I)
                if match:
                    assignments=[]
                    if match.group(1).upper()=="UPDATE":
                        body=re.split(r"\s+WHERE\s+",re.split(r"\s+SET\s+",sql,maxsplit=1,flags=re.I)[-1],maxsplit=1,flags=re.I)[0]
                        assignments=re.findall(r"([A-Za-z_][A-Za-z0-9_]*)\s*=",body)
                    stack=[(fr.filename.split("/trader/",1)[1],fr.name,fr.lineno) for fr in traceback.extract_stack(limit=40) if "/trader/" in fr.filename]
                    dml.append(dict(op=match.group(1).upper(),assignments=assignments,stack=stack))
            sa.event.listen(db,"before_cursor_execute",original_dml)
            book.set_fill(book.orders[-1],7)
            expected_late=deepcopy(book.rows[book.orders[-1]["odno"]])
            ctx=RunContext(run_id=book.orders[-1]["run_id"],env="practice",strategy="pb1_pullback_close",started_at=now,dry_run=True)
            try:
                try:
                    with selected.native_invocation(book):out=reconcile_today(engine=db,kis=book,ctx=ctx,trade_date=now.date())
                except Exception as ex:out={"error":type(ex).__name__}
            finally:sa.event.remove(db,"before_cursor_execute",original_dml)
            after_positions=all_position_rows()
            changed={code:{k:dict(before=before_positions[code][k],after=after_positions[code][k]) for k in before_positions[code]
                if before_positions[code][k]!=after_positions[code][k]} for code in before_positions}
            changed={k:v for k,v in changed.items() if v}
            print("DA_TIMEOUT_ORIGINAL_POSITION_FIELD_DIAG "+json.dumps(dict(changed=changed,dml=dml,outcome=out),sort_keys=True,default=str))
            fault_marks.append(("late_native_retained",str(out.get("error") or out.get("degraded") or out.get("ok"))))
            assert actual_economics(db,TARGET)[0]==3 and actual_position(db,TARGET)["qty"]==7
            late_after=target_invariant()
            new_native=receipt_projection()
            from trader.kr.hard_exit_residual_fixture import _raw_digest
            added=[z for z in new_native if z not in old_native]
            print("DA_PHYSICAL_TIMEOUT_LATE_EXACT "+json.dumps(dict(changed_tables=[i for i,(a,b) in enumerate(zip(late_before,late_after)) if a!=b],
                old_count=len(old_native),new_count=len(new_native),added_status=[z["status"] for z in added],result=fault_marks[-1],
                action=claim(db,cycle)),sort_keys=True,default=str))
            # This separate diagnostic intentionally reproduces the original
            # red full-position criterion (not a waiver or safety PASS).
            # All *other* target rows must stay exact; original position
            # delta is exposed in full and remains HOLD until independently
            # assessed. No further order or recovery after the diagnostic.
            assert late_before[2]!=late_after[2] and TARGET in changed and dml
            assert late_before[:2]+late_before[3:9]+late_before[10:]==late_after[:2]+late_after[3:9]+late_after[10:]
            assert len(new_native)==len(old_native)+1 and all(z in new_native for z in old_native) and len(added)==1
            row=added[0]
            assert row["status"]=="PENDING" and row["digest"]==_raw_digest(selected.scope_sha,expected_late)
            assert json.loads(row["raw_body"])==expected_late and expected_late["odno"]==book.orders[-1]["odno"] and expected_late["tot_ccld_qty"]=="7"
            assert all(row[k] is None for k in ("order_id","attempt_id","cumulative","amount"))
            assert len(book.orders)==2 and book.orders[-1]["qty"]==7 and claim(db,cycle)==pre
            print("DA_PHYSICAL_TIMEOUT_DIAGNOSTIC_COMPLETE "+json.dumps(dict(holds=n,original_full_invariant=False,changed_fields={k:sorted(v) for k,v in changed.items()},
                original_dml_count=len(dml),target_econ=actual_economics(db,TARGET),holding=actual_position(db,TARGET)["qty"],
                raw_native_pending=1,claim=pre,physical_reentry_denied=True,source_auth=False,production=False),sort_keys=True,default=str))
            db.dispose()
            return
    RunsRepo(db).finish_run(e.run_id,"FINISHED")
    invariant=target_invariant()
    if fault=="quota_denied":
        assert len(quota_horizon)==1 and any(not z[2] and z[3]=="DEADLINE" for z in shared),shared
        # Wait only to the actual persisted original dummy cooldown before
        # independent new source, do not reset the lease or use stale proof.
        delay=max(0.0,quota_horizon[0]-time.monotonic())
        assert delay<=12
        time.sleep(delay+.03)
        assert time.monotonic()>=quota_horizon[0]
        fault_marks.append(("peer_waited_actual_local_cooldown",delay))
    target_source=0 if positive or fault=="timeout" else 7
    rows3=[(s,target_source,target_source) if s==TARGET else (s,10,10) for s in symbols]
    r,e=phase(now,rows3,SIBLING,residual_window)
    assert r.get("submitted")==1 and book.orders[-1]["qty"]==10 and book.orders[-1]["code"]==SIBLING
    order=book.orders[-1]
    with db.connect() as c:peer_key=c.execute(sa.select(sc.orders.c.client_order_key).where(sc.orders.c.kis_odno==order["odno"])).scalar_one()
    ctx=RunContext(run_id=order["run_id"],env="practice",strategy="pb1_pullback_close",started_at=now,dry_run=True)
    for qty in (1,10):
        book.set_fill(order,qty)
        for _ in (0,1):
            with selected.native_invocation(book):result=reconcile_today(engine=db,kis=book,ctx=ctx,trade_date=now.date(),
                target_ack=(SIBLING,"SELL",order["odno"],peer_key))
            assert result.get("target_only") is True and actual_economics(db,SIBLING)[0]==qty and target_invariant()==invariant
    RunsRepo(db).finish_run(order["run_id"],"FINISHED")
    assert actual_position(db,SIBLING)["qty"]==0 and Decimal(actual_economics(db,SIBLING)[1])==940
    print("DA_SELECTED_PHYSICAL_ADVERSE_ACTUAL "+json.dumps(dict(holds=n,fault=fault,physical_entered=physical_entered,
        target_econ=actual_economics(db,TARGET),target_holding=actual_position(db,TARGET)["qty"],terminal=claim(db,cycle),
        sibling_econ=actual_economics(db,SIBLING),traces=traces,physical_status=[z["status"] for z in raw_physical],outer_ack=[z["status"] for z in ack_rows],
        fault_marks=fault_marks,local_admission=admissions,shared_admission=shared,source_auth=False,production=False),sort_keys=True,default=str))
    db.dispose()
