
"""Actual native TP stage reserve/readback with disposable PostgreSQL only.

No KIS, production account, order or operating DB. The production route invokes
reserve in a separate integration case; its other authorities/transport are
test doubles, while reserve and exact stage proof use real fixture PostgreSQL.
"""
from __future__ import annotations

import hashlib
import os
import random
import statistics
import time
import uuid
import json
from types import SimpleNamespace
from datetime import datetime, timezone

import pytest
from sqlalchemy import event, text

from tests.us.test_us_postgres_integration_real import amgn_pg_engine, _enable_mock_practice_router_permissions
from trader.us.db import repos

pytestmark=pytest.mark.skipif(not os.getenv("PBCORE_TEST_POSTGRES_URL"),
                             reason="isolated PG fixture required")
FLAG="US_TP_STAGE_RESERVE_CURRENT_PROOF"
ACCOUNT="practice:offline-reserve-proof"
HASH=hashlib.sha256(ACCOUNT.encode()).hexdigest()
EPOCH="e3d79991-73aa-425d-971b-cbb80c7e9c10"
PORTFOLIO="f6f8b13e-10d9-481f-8f0d-8987be0946c0"
TD="2026-12-30"
PREV="2026-12-29"
CONTRACT="fixture-original-native-contract"

def init(e,m):
    from trader.db.schema import schema_for_engine
    from trader import account_state
    assert e.url.host in ("127.0.0.1","localhost")
    assert e.url.database=="us_ci_amgn_original_buy_proof"
    m.setenv("WSL_RUN_MARKET","US")
    m.setenv("KIS_ENV","practice")
    m.setenv("STRATEGY_ENV","practice")
    m.setenv(FLAG,"1")
    m.setattr(account_state,"get_account_key",lambda **_:ACCOUNT)
    m.setattr(account_state,"resolve_env_name",lambda **_:"practice")
    schema_for_engine(e).trading_epochs.create(e,checkfirst=True)
    with e.begin() as c:
        c.execute(text("""
          INSERT INTO trading_epochs(trading_epoch_id,env,account_id,status,reason)
          VALUES (:ep,'practice',:a,'ACTIVE','CI_TP_RESERVE')
        """),{"ep":EPOCH,"a":ACCOUNT})
    repos.reset_memory_stores()

def ids(i,*,symbol=None,attempt=None,key=None,cycle=None,action=None):
    ix=str(i)
    p=dict(td=TD,epoch=EPOCH,account=HASH,portfolio=PORTFOLIO,
           sym=symbol or f"FIX{i}",cycle=cycle or "reserve-cycle-"+ix,
           action=action or "reserve-action-"+ix,attempt=attempt or "reserve-attempt-"+ix,
           key=key or "US_PC_fixture_reserve_tp1_"+ix,qty=2)
    p["meta"]={
        "submit_attempt_id":p["attempt"],"tp_pending_deferred_to_claim":True,
        "profit_capture_stage":"tp1","strategy_owner":"US_STANDARD",
        "source_entry_contract_sha256":CONTRACT,"position_lifecycle_id":p["cycle"],
        "position_cycle_id":p["cycle"],"portfolio_epoch_id":PORTFOLIO,
        "broker_account_hash":HASH,
    }
    return p

def insert_event(c,p,event_kind="BROKER_CLAIM_PREPARED",*,attempt=None,day=None,key=None):
    c.execute(text("""
       INSERT INTO us_order_events(
         event_id,trade_date,event_type,event_timestamp,client_order_key,
         submit_attempt_id,symbol,side,requested_qty,idempotency_key,
         trading_epoch_id,profit_capture_stage,cumulative_filled_qty)
       VALUES (CAST(:id AS uuid),:day,:kind,NOW(),:key,:attempt,:sym,'SELL',:qty,:idem,:epoch,'tp1',0)
    """),{**p,"id":str(uuid.uuid4()),"day":day or p["td"],"kind":event_kind,
           "attempt":attempt or p["attempt"],"key":key or p["key"],
           "idem":str(uuid.uuid4())})

def seed(e,p,*,partial=False,blocked=False):
    with e.begin() as c:
        c.execute(text("""
          INSERT INTO us_execution_claims(action_key,env,account_id,market,trading_epoch_id,
          strategy_owner,lifecycle_id,action,target_qty,filled_qty_before_attempt,
          action_state,active_attempt_id,trade_date,action_instance)
          VALUES (:action,'practice',:account,'US',:epoch,'US_STANDARD',:cycle,'tp1',
                  :target,:filled,'IN_FLIGHT',:attempt,:td,:instance)
        """),{**p,"target":3 if partial else 2,"filled":1 if partial else 0,
               "instance":p.get("action_instance")})
        c.execute(text("""
          INSERT INTO us_execution_attempts(attempt_id,action_key,attempt_no,
          requested_qty,client_order_key,attempt_state,authoritative)
          VALUES (:attempt,:action,:n,:qty,:key,'CREATED',FALSE)
        """),{**p,"n":2 if partial else 1})
        prior_meta={**p["meta"]}
        if blocked:prior_meta["submit_attempt_id"]="prior-unclaimed"
        c.execute(text("""
          INSERT INTO us_order_intents(trade_date,client_order_key,symbol,exchange,
             side,qty,limit_price_usd,notional_usd,status,trading_epoch_id,meta)
          VALUES (:td,:key,:sym,'NYSE','SELL',:qty,104,208,:status,:epoch,CAST(:meta_json AS jsonb))
        """),{**p,"status":"BLOCKED" if blocked else "PENDING",
               "meta_json":json.dumps(prior_meta)})
        insert_event(c,p)
        if partial:
            previous=p["attempt"]+"-old"
            oldkey=p["key"]+"-old"
            c.execute(text("""
                INSERT INTO us_execution_attempts(attempt_id,action_key,attempt_no,
                requested_qty,client_order_key,attempt_state,authoritative,cumulative_filled_qty)
                VALUES (:prior,:action,1,3,:oldkey,'CANCELLED_PARTIAL_FILL',TRUE,1)
            """),{**p,"prior":previous,"oldkey":oldkey})
            meta={**p["meta"],"submit_attempt_id":previous,"execution_action_key":p["action"],
                  "fill_evidence_type":"KIS_ORDER_CUMULATIVE_ACTUAL","broker_open_qty":0,
                  "broker_raw_row":{"order_no":"0000000123","filled_qty_present":True,
                                    "remaining_qty_present":True,"filled_qty":1,
                                    "requested_qty":3,"remaining_qty":0}}
            c.execute(text("""
                INSERT INTO us_orders(trade_date,client_order_key,symbol,exchange,side,
                order_no,qty_requested,qty_filled,status,dry_run,trading_epoch_id,meta)
                VALUES (:prior_day,:oldkey,:sym,'NYSE','SELL','0000000123',3,1,
                        'CANCELLED',FALSE,:epoch,CAST(:meta AS jsonb))
            """),{**p,"prior_day":PREV,"oldkey":oldkey,"meta":json.dumps(meta)})
            previous_state={"position_lifecycle_id":p["cycle"],"tp1_pending":False,"tp1_done":False,
                  "meta":{"tp1_qty":3,"tp1_filled_qty":1,"tp1_order_keys":[oldkey],
                          "tp1_fills_by_order_key":{oldkey:1}}}
            c.execute(text("""
                INSERT INTO us_profit_capture_lifecycle(trade_date,symbol,position_lifecycle_id,
                   stage,stage_status,client_order_key,requested_qty,cumulative_filled_qty,trading_epoch_id,state)
                VALUES (:prior_day,:sym,:cycle,'tp1','NOT_TRIGGERED',:oldkey,3,1,:epoch,CAST(:state AS jsonb))
            """),{**p,"prior_day":PREV,"oldkey":oldkey,"state":json.dumps(previous_state)})

def reserve(p):
    return repos.reserve_us_profit_capture_stage_after_claim(
        trade_date=p["td"],symbol=p["sym"],stage="tp1",
        position_lifecycle_id=p["cycle"],client_order_key=p["key"],
        attempt_id=p["attempt"],action_key=p["action"],qty=p["qty"],
        notional_usd=208.,limit_price_usd=104.,intent_meta=p["meta"])

def drop_times(v):
    if isinstance(v,dict):
        return {k:drop_times(x) for k,x in v.items()
                if k not in ("updated_at","last_profit_capture_at","tp1_at","tp2_at","tp3_at")}
    if isinstance(v,list):return [drop_times(x) for x in v]
    return v

def snapshot(e,p):
    with e.connect() as c:
        row=c.execute(text("""
            SELECT stage_status,client_order_key,requested_qty,cumulative_filled_qty,state
              FROM us_profit_capture_lifecycle WHERE trade_date=:td
               AND symbol=:sym AND position_lifecycle_id=:cycle AND stage='tp1'
               AND trading_epoch_id=:epoch
        """),p).mappings().one_or_none()
        return None if row is None else drop_times(dict(row))

def stats(values):
    v=sorted(values)
    return dict(mean=statistics.mean(v),p50=statistics.median(v),
                p95=v[(95*len(v)+99)//100-1],max=max(v))

@pytest.mark.skipif(os.getenv("US_TP_RESERVE_PERFORMANCE")!="1",
                    reason="mandatory dedicated same-input native PG benchmark")
@pytest.mark.parametrize("holdings",[5,10,15])
def test_actual_stage_reserve_native_pg_batches(amgn_pg_engine,monkeypatch,holdings):
    e=amgn_pg_engine;init(e,monkeypatch)
    inputs=[ids(i) for i in range(holdings)]
    for p in inputs:seed(e,p)
    rng=random.Random(419+holdings)
    orders=[["0","1"],["1","0"]]*15;rng.shuffle(orders)
    samples={"0":[],"1":[]};counts={"sql":0,"checkout":0}
    def sql(*_):counts["sql"]+=1
    def checkout(*_):counts["checkout"]+=1
    for repeat,arms in enumerate([["0","1"]]+orders):
        pair={}
        for arm in arms:
            monkeypatch.setenv(FLAG,arm)
            with e.begin() as c:
                c.exec_driver_sql("DELETE FROM us_profit_capture_lifecycle")
            counts.update(sql=0,checkout=0)
            event.listen(e,"before_cursor_execute",sql);event.listen(e.pool,"checkout",checkout)
            try:
                start=time.perf_counter()
                for p in inputs:assert reserve(p)
                elapsed=(time.perf_counter()-start)*1000
            finally:
                event.remove(e,"before_cursor_execute",sql);event.remove(e.pool,"checkout",checkout)
            pair[arm]=(elapsed,dict(counts),[snapshot(e,p) for p in inputs])
            if repeat:samples[arm].append(elapsed)
        a,b=pair["0"],pair["1"]
        assert a[2]==b[2]
        assert all(x["stage_status"]=="PENDING" and x["requested_qty"]==2 and
                   x["cumulative_filled_qty"]==0 for x in a[2])
        assert a[1]["sql"]-b[1]["sql"]==3*holdings
        assert a[1]["checkout"]-b[1]["checkout"]==holdings
    print("US_TP_RESERVE_REAL_PG_BATCH",{"holdings":holdings,"pairs":30,
          "base":stats(samples["0"]),"candidate":stats(samples["1"]),
          "base_counts":a[1],"candidate_counts":b[1],
          "wins":sum(x<y for x,y in zip(samples["1"],samples["0"]))})

@pytest.mark.parametrize("fault",["historical_pending","historical_done","current_pending","wrong_owner",
                                  "wrong_qty","wrong_attempt","broker_order","foreign_journal",
                                  "ack_journal","partial_unknown","old_attempt_conflict","epoch_ended"])
def test_stage_reserve_still_denies_all_conflicting_evidence(amgn_pg_engine,monkeypatch,fault):
    e=amgn_pg_engine;init(e,monkeypatch);p=ids(0)
    seed(e,p,blocked=fault=="old_attempt_conflict")
    with e.begin() as c:
        if fault in ("historical_pending","historical_done","current_pending"):
            c.execute(text("""
                INSERT INTO us_profit_capture_lifecycle(trade_date,symbol,position_lifecycle_id,
                  stage,stage_status,client_order_key,requested_qty,cumulative_filled_qty,trading_epoch_id,state)
                VALUES (:day,:sym,:cycle,'tp1',:status,'old-key',2,0,:epoch,'{}')
            """),{**p,"day":TD if fault=="current_pending" else PREV,
                   "status":"DONE" if fault=="historical_done" else "PENDING"})
        elif fault=="wrong_owner":
            c.exec_driver_sql("UPDATE us_execution_claims SET strategy_owner='TQQQ_INFINITE'")
        elif fault=="wrong_qty":
            c.exec_driver_sql("UPDATE us_execution_attempts SET requested_qty=3")
        elif fault=="wrong_attempt":
            c.exec_driver_sql("UPDATE us_execution_claims SET active_attempt_id='wrong'")
        elif fault=="broker_order":
            c.execute(text("""
              INSERT INTO us_orders(trade_date,client_order_key,symbol,exchange,side,qty_requested,status,dry_run,trading_epoch_id)
              VALUES (:td,:key,:sym,'NYSE','SELL',2,'OPEN',FALSE,:epoch)
            """),p)
        elif fault=="foreign_journal":insert_event(c,p,attempt="foreign")
        elif fault=="ack_journal":insert_event(c,p,event_kind="BROKER_ACK_RECEIVED")
        elif fault=="partial_unknown":
            c.exec_driver_sql("UPDATE us_execution_claims SET filled_qty_before_attempt=1,target_qty=3")
        elif fault=="old_attempt_conflict":
            c.execute(text("""
               INSERT INTO us_execution_attempts(attempt_id,action_key,attempt_no,requested_qty,
                client_order_key,attempt_state,authoritative)
               VALUES ('prior-conflict',:action,2,2,:key,'ABANDONED_PRE_SUBMIT',TRUE)
            """),p)
        elif fault=="epoch_ended":c.exec_driver_sql("UPDATE trading_epochs SET status='ENDED'")
    before=snapshot(e,p)
    for arm in ("0","1"):
        monkeypatch.setenv(FLAG,arm)
        try:result=reserve(p)
        except RuntimeError:
            assert fault=="epoch_ended"
        else:assert result is False, fault
        assert snapshot(e,p)==before

def test_real_partial_remainder_and_duplicate_fence_preserved(amgn_pg_engine,monkeypatch):
    e=amgn_pg_engine;init(e,monkeypatch);p=ids(0);seed(e,p,partial=True)
    states=[]
    for arm in ("0","1"):
        monkeypatch.setenv(FLAG,arm)
        with e.begin() as c:c.execute(text("DELETE FROM us_profit_capture_lifecycle WHERE trade_date=:td"),p)
        assert reserve(p)
        row=snapshot(e,p)
        assert row["requested_qty"]==3 and row["cumulative_filled_qty"]==1
        assert row["stage_status"]=="PENDING"
        assert reserve(p) is False  # no new native economic stage
        assert snapshot(e,p)==row
        states.append(row)
    assert states[0]==states[1]

@pytest.mark.parametrize("failure",["no_write","raise"])
def test_intent_rearm_rollback_when_stage_readback_unverified(amgn_pg_engine,monkeypatch,failure):
    e=amgn_pg_engine;init(e,monkeypatch);p=ids(0);seed(e,p,blocked=True)
    def bad(*args,**kwargs):
        if failure=="raise":raise RuntimeError("fixture write error")
    with monkeypatch.context() as m:
        m.setattr(repos,"mark_us_profit_capture_stage",bad)
        with pytest.raises(RuntimeError):reserve(p)
    with e.connect() as c:
        row=c.execute(text("SELECT status,meta FROM us_order_intents WHERE client_order_key=:key"),p).mappings().one()
        assert row["status"]=="BLOCKED" and row["meta"]["submit_attempt_id"]=="prior-unclaimed"
    assert snapshot(e,p) is None

def test_epoch_rotated_during_lock_wait_prevents_stage_write(amgn_pg_engine,monkeypatch):
    e=amgn_pg_engine;init(e,monkeypatch);p=ids(0);seed(e,p)
    changed=[False]
    def after(conn,cursor,sql,params,context,many):
        if "FROM us_order_intents" in sql and "FOR UPDATE" in sql and not changed[0]:
            changed[0]=True
            with e.begin() as other:
                other.exec_driver_sql("UPDATE trading_epochs SET status='ENDED'")
                other.execute(text("""INSERT INTO trading_epochs(trading_epoch_id,env,account_id,status,reason)
                    VALUES ('next','practice',:a,'ACTIVE','fixture rollover')"""),{"a":ACCOUNT})
    event.listen(e,"after_cursor_execute",after)
    try:assert reserve(p) is False
    finally:event.remove(e,"after_cursor_execute",after)
    assert changed[0] and snapshot(e,p) is None


def actual_router_case(e,m,arm,suffix,*,foreign_journal=False,submit_arm=None,submit_fault=None):
    from unittest.mock import patch
    from trader.us.execution import order_router, order_journal
    from trader.us.execution.tick_context import TickExecutionContext
    from trader.us.execution.kis_us_client import KisUSPreSubmitError
    # This fixture isolates the target production reserve/readback/gate in
    # the actual route. Other router risk/claim acquisition and broker I/O
    # are test doubles; it is not a full native account authority test.
    m.setenv("WSL_RUN_MARKET","")
    m.setenv("US_ATOMIC_CLAIM_OUTBOX_ENABLED","0")
    m.setenv("US_ACCOUNT_RESERVATION_MODE","OFF")
    m.setenv("US_RECONCILE_WORKER_MODE","LEGACY")
    m.setenv("DRY_RUN","0")
    m.setenv(FLAG,arm)
    _enable_mock_practice_router_permissions(m)
    m.setattr(order_router.us_cfg,"assert_us_paper_order_allowed",lambda:None)
    m.setattr(order_router,"resolve_dry_run_for_us_order",lambda:False)
    m.setattr(order_router,"canonical_order_risk_check",lambda *_a,**_kw:None)
    m.setattr(order_router,"same_day_semantic_sell_exists",lambda *_a,**_kw:False)
    m.setattr(order_router,"enrich_sell_exchange",lambda *_a,**_kw:"NYSE")
    m.setattr(order_router,"_get_broker_position",lambda *_a,**_kw:{
        "symbol":"GILD","qty":22,"orderable_qty":22,"currency":"USD","avg_price":100.})
    m.setattr(order_router,"_validate_take_profit_with_fresh_broker_position",lambda *_a,**_kw:{
        "ok":True,"broker_avg_price":100.,"return_rate":.04})
    m.setattr(order_router,"_SENT_ORDER_KEYS",set())
    m.setattr(order_router,"_BLOCKED_INTENT_KEYS",set())
    m.setattr(repos,"_get_engine_or_none",lambda:None)
    m.setattr(repos,"load_today_order_keys",lambda **_:set())
    m.setattr(repos,"save_order_intent",lambda *_a,**_kw:True)
    m.setattr(repos,"save_order_ack",lambda *_a,**_kw:True)
    actual_release=repos.release_execution_action_before_submit
    actual_stage_release=repos.release_us_profit_capture_pre_http_abort
    releases=[];stage_releases=[]
    m.setattr(repos,"release_execution_action_before_submit",lambda *_a,**_kw:True)
    holder={};posts=[];journal=[];reserve_times=[]
    actual_reserve=repos.reserve_us_profit_capture_stage_after_claim
    actual_verify=repos.verify_us_tp_claim_stage_at_http_boundary
    actual_observe=repos.record_execution_action_observation
    submit_times=[];submit_counts=[];callback_times=[]
    if submit_arm=="default":m.delenv("US_TP_SUBMITTED_HISTORY_PROJECTION",raising=False)
    elif submit_arm is not None:m.setenv("US_TP_SUBMITTED_HISTORY_PROJECTION",submit_arm)
    cycle="route-stage-cycle-"+suffix
    key="US_PC_route_reserve_tp1_"+suffix
    def claim(identity,*_args,attempt_id,client_order_key,**_kw):
        assert client_order_key==key
        p=ids(suffix,symbol="GILD",attempt=attempt_id,key=key,cycle=cycle,
              action=identity.action_key if submit_arm is not None else "route-stage-claim-"+suffix)
        p["action_instance"]=identity.action_instance
        holder["params"]=p
        seed(e,p)
        if foreign_journal:
            with e.begin() as c:insert_event(c,p,attempt="foreign-attempt")
        return SimpleNamespace(acquired=True,action_key=p["action"],reason="")
    def reserve_wrapper(**kwargs):
        with patch.object(repos,"_get_engine_or_none",return_value=e), \
             patch.dict(os.environ,{"WSL_RUN_MARKET":"US"}):
            start=time.perf_counter()
            result=actual_reserve(**kwargs)
            reserve_times.append(1000*(time.perf_counter()-start))
        return result
    def verify_wrapper(**kwargs):
        with patch.object(repos,"_get_engine_or_none",return_value=e), \
             patch.dict(os.environ,{"WSL_RUN_MARKET":"US"}):
            return actual_verify(**kwargs)
    def observe(*args,**kwargs):
        if submit_arm is not None:
            if kwargs.get("state")!="SUBMITTED":
                with patch.object(repos,"_get_engine_or_none",return_value=e), \
                     patch.dict(os.environ,{"WSL_RUN_MARKET":"US"}):
                    return actual_observe(*args,**kwargs)
            assert kwargs.get("_native_us_tp_pre_io")=={"client_order_key":key,"requested_qty":2}
            p=holder["params"];thrown=[False]
            def rollback_after_update(conn,cursor,sql,params,ctx,many):
                if "UPDATE us_execution_attempts SET" in sql and not thrown[0]:
                    thrown[0]=True
                    raise RuntimeError("fixture post attempted-state write failure")
            if submit_fault in ("ambiguous_current","prior_ambiguous","superseded","foreign_account","changed_key","changed_qty",
                                "missing_current","missing_predecessor","ordinal_gap","invalid_prior_request"):
                with e.begin() as c:
                    if submit_fault=="ambiguous_current":
                        c.execute(text("UPDATE us_execution_claims SET action_state='UNCERTAIN' WHERE action_key=:action"),p)
                        c.execute(text("UPDATE us_execution_attempts SET attempt_state='UNRESOLVED' WHERE attempt_id=:attempt"),p)
                    elif submit_fault=="foreign_account":
                        c.execute(text("UPDATE us_execution_claims SET account_id='foreign' WHERE action_key=:action"),p)
                    elif submit_fault=="changed_key":
                        c.execute(text("UPDATE us_execution_attempts SET client_order_key='foreign' WHERE attempt_id=:attempt"),p)
                    elif submit_fault=="changed_qty":
                        c.execute(text("UPDATE us_execution_attempts SET requested_qty=3 WHERE attempt_id=:attempt"),p)
                    elif submit_fault=="missing_current":
                        c.execute(text("DELETE FROM us_execution_attempts WHERE attempt_id=:attempt"),p)
                    elif submit_fault=="missing_predecessor":
                        c.execute(text("UPDATE us_execution_attempts SET attempt_no=3 WHERE attempt_id=:attempt"),p)
                    else:
                        prior_case=submit_fault in ("prior_ambiguous","ordinal_gap","invalid_prior_request")
                        if prior_case:
                            c.execute(text("UPDATE us_execution_attempts SET attempt_no=2 WHERE attempt_id=:attempt"),p)
                        if submit_fault=="invalid_prior_request":
                            # Simulate a legacy/malformed schema missing its
                            # positive-requested constraint in disposable CI.
                            c.exec_driver_sql("ALTER TABLE us_execution_attempts DROP CONSTRAINT IF EXISTS us_execution_attempts_requested_qty_check")
                        bad_terminal=submit_fault in ("ordinal_gap","invalid_prior_request")
                        c.execute(text("""
                            INSERT INTO us_execution_attempts(attempt_id,action_key,attempt_no,
                                requested_qty,client_order_key,attempt_state,authoritative,cumulative_filled_qty)
                            VALUES (:other,:action,:num,:requested,:other_key,:state,:auth,:filled)
                        """),{**p,"other":p["attempt"]+"-foreign","other_key":p["key"]+"-foreign",
                               "num":0 if submit_fault=="ordinal_gap" else 1 if prior_case else 2,
                               "requested":0 if submit_fault=="invalid_prior_request" else 2,
                               "state":"ABANDONED_PRE_SUBMIT" if bad_terminal else "UNRESOLVED",
                               "auth":bad_terminal,"filled":0 if bad_terminal else None})
            if submit_fault=="rollback":event.listen(e,"after_cursor_execute",rollback_after_update)
            count={"sql":0,"checkout":0}
            def count_sql(*_):count["sql"]+=1
            def count_checkout(*_):count["checkout"]+=1
            event.listen(e,"before_cursor_execute",count_sql)
            event.listen(e.pool,"checkout",count_checkout)
            try:
                with patch.object(repos,"_get_engine_or_none",return_value=e), \
                     patch.dict(os.environ,{"WSL_RUN_MARKET":"US"}):
                    started=time.perf_counter()
                    return actual_observe(*args,**kwargs)
            finally:
                submit_times.append(1000*(time.perf_counter()-started))
                submit_counts.append(count)
                event.remove(e,"before_cursor_execute",count_sql)
                event.remove(e.pool,"checkout",count_checkout)
                if submit_fault=="rollback":
                    event.remove(e,"after_cursor_execute",rollback_after_update)
                    assert thrown[0]
        if kwargs.get("state")=="SUBMITTED":
            with e.begin() as c:
                c.execute(text("UPDATE us_execution_attempts SET attempt_state='SUBMITTED' WHERE attempt_id=:attempt"),
                          holder["params"])
    def append(kind,intent,**_kw):
        journal.append(kind)
        if kind=="BROKER_SUBMIT_STARTED" or (submit_arm is not None and kind in {
            "BROKER_SUBMIT_ABORTED_PRE_IO","BROKER_SUBMIT_PRE_IO_AUTHORITY_CONFLICT"}):
            with e.begin() as c:insert_event(c,holder["params"],event_kind=kind)
    def release_claim(*args,**kwargs):
        releases.append(True)
        with patch.object(repos,"_get_engine_or_none",return_value=e), \
             patch.dict(os.environ,{"WSL_RUN_MARKET":"US"}):
            return actual_release(*args,**kwargs)
    def release_stage(*args,**kwargs):
        stage_releases.append(True)
        with patch.object(repos,"_get_engine_or_none",return_value=e), \
             patch.dict(os.environ,{"WSL_RUN_MARKET":"US"}):
            return actual_stage_release(*args,**kwargs)
    m.setattr(repos,"claim_execution_action",claim)
    m.setattr(repos,"reserve_us_profit_capture_stage_after_claim",reserve_wrapper)
    m.setattr(repos,"verify_us_tp_claim_stage_at_http_boundary",verify_wrapper)
    m.setattr(repos,"record_execution_action_observation",observe)
    if submit_arm is not None:
        m.setattr(repos,"release_execution_action_before_submit",release_claim)
        m.setattr(repos,"release_us_profit_capture_pre_http_abort",release_stage)
    m.setattr(order_journal,"append_order_event",append)
    class FakeNativeBroker:
        _env="practice"
        def __init__(self):self.callback=None
        def set_before_order_http(self,fn):self.callback=fn
        def clear_before_order_http(self):self.callback=None
        def bind_tick_context(self,_):pass
        def get_us_price(self,*args,**kwargs):
            return {"_quote_quality":"FRESH","_quote_source":"KIS_LIVE",
                    "_quote_asof_epoch":time.time(),"output":{"last":"104"}}
        def place_us_sell_order(self,symbol,exchange,qty,price):
            assert self.callback is not None
            started=time.perf_counter()
            try:self.callback()
            finally:callback_times.append(1000*(time.perf_counter()-started))
            posts.append((symbol,qty,price))
            return {"ok":True,"order_no":"fixture-fake-"+suffix}
    m.setattr(order_router,"NativeKisUSClient",FakeNativeBroker)
    broker=FakeNativeBroker()
    intent={"symbol":"GILD","exchange":"NYSE","side":"SELL","qty":2,
            "limit_price":104.,"notional_usd":208.,"client_order_key":key,
            "trade_date":TD,"trading_epoch_id":EPOCH,"strategy_owner":"US_STANDARD",
            "position_lifecycle_id":cycle,"position_action":"TAKE_PROFIT_SELL",
            "reason":"TAKE_PROFIT_TP1","meta":{
                "profit_capture_stage":"tp1","position_lifecycle_id":cycle,
                "strategy_owner":"US_STANDARD","reason":"TAKE_PROFIT_TP1",
                "last_profit_capture_at":datetime.now(timezone.utc).isoformat(),
                "broker_avg_price":"100","tp_threshold_fraction":".03",
                "source_entry_contract_sha256":CONTRACT,
                "tp_pending_deferred_to_claim":True}}
    context=TickExecutionContext(TD,"am","fixture-"+suffix,1,"tick-"+suffix,
                                deadline=time.monotonic()+90.)
    start=time.perf_counter()
    result=order_router.route_order(intent,kis_client=broker,context=context)
    elapsed=1000*(time.perf_counter()-start)
    assert len(reserve_times)==1
    if foreign_journal:
        assert result.get("broker_submit") is False and not posts,result
        assert snapshot(e,holder["params"]) is None
        assert "BROKER_SUBMIT_ABORTED_PRE_IO" in journal
    elif submit_fault:
        assert result.get("broker_submit") is False and not posts,result
        with e.connect() as c:
            p=holder["params"]
            attempt=c.execute(text("SELECT attempt_state FROM us_execution_attempts WHERE attempt_id=:attempt"),p).scalar_one_or_none()
            claim_state=c.execute(text("SELECT action_state FROM us_execution_claims WHERE action_key=:action"),p).scalar_one()
            intent_state=c.execute(text("SELECT status FROM us_order_intents WHERE client_order_key=:key"),p).scalar_one()
        if submit_fault=="rollback":
            # A benign local transition rollback has no contradictory older
            # evidence. The exact durable current abort may safely release
            # current Claim/stage and terminalize the intent for reevaluation.
            assert attempt=="ABANDONED_PRE_SUBMIT" and claim_state=="OPEN"
            assert releases==stage_releases==[True]
            assert "BROKER_SUBMIT_ABORTED_PRE_IO" in journal
            assert "BROKER_SUBMIT_PRE_IO_AUTHORITY_CONFLICT" not in journal
            assert snapshot(e,p)["stage_status"]=="NOT_TRIGGERED" and intent_state=="BLOCKED"
            assert result.get("fresh_signal_required") is True
            assert result.get("retry_order") is False
            assert result.get("requires_reconcile") is False
        else:
            assert result.get("requires_reconcile") is True and result.get("retry_order") is False
            assert "BROKER_SUBMIT_PRE_IO_AUTHORITY_CONFLICT" in journal
            assert "BROKER_SUBMIT_ABORTED_PRE_IO" not in journal
            assert releases==stage_releases==[]
            assert snapshot(e,p)["stage_status"]=="PENDING" and intent_state=="PENDING"
            # Current callback has not sent; historical evidence still fences
            # false release. No newer/foreign/uncertain row is rewritten.
            assert attempt==(None if submit_fault=="missing_current" else
                "UNRESOLVED" if submit_fault=="ambiguous_current" else "CREATED"),attempt
            assert claim_state==("UNCERTAIN" if submit_fault=="ambiguous_current" else "IN_FLIGHT")
    else:
        assert result["status"]=="ACK",result
        assert posts==[("GILD",2,104.)]
        row=snapshot(e,holder["params"])
        assert row["stage_status"]=="PENDING" and row["requested_qty"]==2
        assert "BROKER_ACK_RECEIVED" in journal
    result_times=dict(route_ms=elapsed,reserve_ms=reserve_times[0])
    if submit_arm is not None:
        assert len(submit_times)==len(submit_counts)==len(callback_times)==1
        result_times["submit_claim_ms"]=submit_times[0]
        result_times["callback_ms"]=callback_times[0]
        result_times["submit_sql"]=submit_counts[0]["sql"]
        result_times["submit_checkout"]=submit_counts[0]["checkout"]
        if not submit_fault:
            with e.connect() as c:
                row=c.execute(text("""SELECT c.action_state,a.attempt_state,c.target_qty,a.requested_qty
                    FROM us_execution_claims c JOIN us_execution_attempts a ON a.action_key=c.action_key
                    WHERE a.attempt_id=:attempt"""),holder["params"]).mappings().one()
                assert row["action_state"]=="IN_FLIGHT" and row["attempt_state"]=="ACKED"
                assert row["target_qty"]==row["requested_qty"]==2
    return result_times

@pytest.mark.skipif(os.getenv("US_TP_RESERVE_PERFORMANCE")!="1",
                    reason="mandatory dedicated full router synthetic performance replay")
def test_full_route_with_actual_pg_reserve_same_valid_native_fake_order(amgn_pg_engine,monkeypatch):
    e=amgn_pg_engine;init(e,monkeypatch)
    rng=random.Random(913)
    orders=[["0","1"],["1","0"]]*15;rng.shuffle(orders)
    samples={"0":[],"1":[]}
    for n,arms in enumerate([["0","1"]]+orders):
        for arm in arms:
            with monkeypatch.context() as m:
                row=actual_router_case(e,m,arm,f"{n}-{arm}")
            if n:samples[arm].append(row)
    print("US_TP_RESERVE_FULL_ROUTE_STAGE_PG",{
        arm:{k:stats([r[k] for r in rows]) for k in rows[0]}
        for arm,rows in samples.items()})

def test_actual_router_rejects_foreign_journal_before_fake_http(amgn_pg_engine,monkeypatch):
    e=amgn_pg_engine;init(e,monkeypatch)
    with monkeypatch.context() as m:
        actual_router_case(e,m,"1","foreign",foreign_journal=True)


@pytest.mark.parametrize("arm",["0","1"])
def test_locked_active_tp_submit_native_partial_retry_economics(amgn_pg_engine,monkeypatch,arm):
    from trader.execution_state import SemanticActionIdentity
    from datetime import date
    e=amgn_pg_engine;init(e,monkeypatch)
    monkeypatch.setenv("US_TP_SUBMITTED_HISTORY_PROJECTION",arm)
    identity=SemanticActionIdentity("practice",HASH,"US",EPOCH,"US_STANDARD",
             "submit-proof-partial","tp1",date.fromisoformat(TD))
    p=ids(0,cycle=identity.lifecycle_id,action=identity.action_key)
    seed(e,p,partial=True)
    assert reserve(p)
    transition=lambda:repos.record_execution_action_observation(identity,attempt_id=p["attempt"],
        state="SUBMITTED",cumulative_filled_qty=None,authoritative=False,_native_us_tp_pre_io={"client_order_key":p["key"],"requested_qty":p["qty"]})
    transition()
    with e.connect() as c:
        row=c.execute(text("""
            SELECT c.action_state,c.active_attempt_id,c.filled_qty_before_attempt,c.target_qty,
                   a.attempt_state,a.requested_qty,a.authoritative
              FROM us_execution_claims c JOIN us_execution_attempts a ON a.action_key=c.action_key
             WHERE a.attempt_id=:attempt
        """),p).mappings().one()
        assert row["action_state"]=="IN_FLIGHT" and row["active_attempt_id"]==p["attempt"]
        assert row["filled_qty_before_attempt"]==1 and row["target_qty"]==3
        assert row["attempt_state"]=="SUBMITTED" and row["requested_qty"]==2 and row["authoritative"] is False
    with pytest.raises(RuntimeError,match="US_TP_NATIVE_SUBMIT_ATTEMPT_FENCED"):
        transition()  # cannot re-arm a possibly-sent attempt by repeating SUBMITTED
    assert snapshot(e,p)["cumulative_filled_qty"]==1

@pytest.mark.parametrize("fault",["ambiguous_current","prior_ambiguous","superseded","foreign_account","changed_key","changed_qty",
                                  "missing_current","missing_predecessor","ordinal_gap","invalid_prior_request","rollback"])
@pytest.mark.parametrize("arm",["0","1"])
def test_native_tp_active_claim_changed_or_rolled_back_never_reaches_http(amgn_pg_engine,monkeypatch,fault,arm):
    e=amgn_pg_engine;init(e,monkeypatch)
    with monkeypatch.context() as m:
        actual_router_case(e,m,"1",fault+arm,submit_arm=arm,submit_fault=fault)

@pytest.mark.skipif(os.getenv("US_TP_RESERVE_PERFORMANCE")!="1",
                    reason="mandatory dedicated actual callback native PG benchmark")
def test_actual_callback_active_tp_submit_history_full_route(amgn_pg_engine,monkeypatch):
    e=amgn_pg_engine;init(e,monkeypatch)
    rng=random.Random(872)
    samples={"0":[],"1":[]}
    arms=[["0","1"],["1","0"]]*15;rng.shuffle(arms)
    for n,pair in enumerate([["0","1"]]+arms):
        results={}
        for arm in pair:
            with monkeypatch.context() as m:
                result=actual_router_case(e,m,"1",f"submit-{n}-{arm}",submit_arm=arm)
            results[arm]=result
            if n:samples[arm].append(result)
        assert results["0"]["submit_sql"]-results["1"]["submit_sql"]==2
        assert results["0"]["submit_checkout"]==results["1"]["submit_checkout"]==1
    print("US_TP_SUBMITTED_FULL_CALLBACK_REAL_PG",{
        arm:{k:stats([r[k] for r in rows]) for k in rows[0]}
        for arm,rows in samples.items()})


def test_native_tp_conflict_journal_is_not_unsent_release_certificate():
    from trader.us.execution.order_journal import proven_unsent_attempts,broker_submission_possible_for_client_key
    common={"client_order_key":"fixture-key","submit_attempt_id":"fixture-attempt"}
    evidence=[{**common,"event_type":"BROKER_SUBMIT_STARTED"},
              {**common,"event_type":"BROKER_SUBMIT_PRE_IO_AUTHORITY_CONFLICT"}]
    assert proven_unsent_attempts(evidence)==set()
    assert broker_submission_possible_for_client_key(evidence,"fixture-key") is True
    benign=[{**common,"event_type":"BROKER_SUBMIT_STARTED"},
            {**common,"event_type":"BROKER_SUBMIT_ABORTED_PRE_IO"}]
    assert proven_unsent_attempts(benign)=={("fixture-key","fixture-attempt")}
    assert broker_submission_possible_for_client_key(benign,"fixture-key") is False


def test_native_tp_default_projection_off_retains_actual_positive_and_conflict_fences(amgn_pg_engine,monkeypatch):
    e=amgn_pg_engine;init(e,monkeypatch)
    with monkeypatch.context() as m:
        sample=actual_router_case(e,m,"1","default-valid",submit_arm="default")
        assert sample["submit_sql"]==7 and sample["submit_checkout"]==1
    with monkeypatch.context() as m:
        actual_router_case(e,m,"1","default-prior-conflict",submit_arm="default",submit_fault="prior_ambiguous")
