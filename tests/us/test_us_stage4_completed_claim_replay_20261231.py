"""Actual Stage4 full persistence cycles after verified pre-HTTP aborts.

All messages and account/order rows are disposable synthetic fixtures.
No broker network, operating DB, or order authority.
"""
from __future__ import annotations
from copy import deepcopy
from datetime import datetime,timezone
import hashlib
import os
import random
import statistics
import time
import uuid
from unittest.mock import patch

import pytest
import sqlalchemy as sa
from tests.us.test_us_postgres_integration_real import pg_engine
from trader.us.db import repos
from trader.us.execution import authoritative_reconcile_worker as worker
from trader.us.execution.stage4_fill_memo import VerifiedFillPersistenceMemo
from trader.us.entry_exit_contract import build_us_entry_exit_contract

pytestmark=pytest.mark.skipif(os.getenv("US_COMPLETED_CLAIM_TEST_PG")!="1",
                             reason="isolated native Stage4 PostgreSQL fixture")
TD="2026-12-30"
ACCOUNT="practice:completed-claim-fixture"
FP=hashlib.sha256(ACCOUNT.encode()).hexdigest()
EPOCH="completed-claim-fixture"
PORT="completed-claim-portfolio"
GROUPS=[("PANW","tp1",1,6),("LSCC","tp1",4,5),("PANW","tp2",1,3),("ZS","tp1",2,21),("ZS","tp2",2,3)]
HOLDINGS=["PANW","LSCC","ZS","PG","DHR","TMO","AAPL","MSFT","V","MA","APP","GD","REGN","COST","KO"]


def identity(sym,stage):
    a=hashlib.sha256((sym+"-"+stage).encode()).hexdigest()
    cycle="cycle-"+sym
    no=str(10000+next(i for i,x in enumerate(GROUPS) if x[:2]==(sym,stage)))
    return a,cycle,no


def prepare(e,monkeypatch,tmp_path):
    assert os.getenv("PBCORE_TEST_POSTGRES_URL")=="postgresql+psycopg://fixture:fixture@127.0.0.1:55441/us_claim_replay"
    monkeypatch.setenv("WSL_RUN_MARKET","US");monkeypatch.setenv("KIS_ENV","practice")
    monkeypatch.setenv("STRATEGY_ENV","practice")
    monkeypatch.setattr("trader.account_state.get_account_key",lambda **_:ACCOUNT)
    monkeypatch.setattr("trader.account_state.resolve_env_name",lambda *a,**kw:"practice")
    from trader.us.execution import fill_evidence_inbox,order_journal,reservation_reconcile_worker
    monkeypatch.setattr(fill_evidence_inbox,"inbox_path",lambda **_:tmp_path/"does-not-exist")
    # Keep unrelated recovery/reservation phases isolated and explicitly
    # non-broker. The actual economic persistence, stage consumers, ACK
    # reconciliation and worker result path remain the production code.
    monkeypatch.setattr(order_journal,"replay_order_journal",
                        lambda *a,**kw:{"status":"NO_ACTIVE_CLAIMS","unresolved_count":0})
    monkeypatch.setattr(reservation_reconcile_worker,"reconcile_proven_reservations_once",
                        lambda **kw:{"unresolved":0})
    with e.begin() as c:
        c.exec_driver_sql("""
            CREATE TABLE IF NOT EXISTS trading_epochs(
              trading_epoch_id TEXT PRIMARY KEY,env TEXT NOT NULL,account_id TEXT NOT NULL,
              status TEXT NOT NULL,reason TEXT NOT NULL,started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
              ended_at TIMESTAMPTZ,created_at TIMESTAMPTZ NOT NULL DEFAULT NOW())
        """)
        c.exec_driver_sql("CREATE UNIQUE INDEX IF NOT EXISTS uq_trading_epochs_active ON trading_epochs(env,account_id) WHERE status='ACTIVE'")
        c.execute(sa.text("INSERT INTO trading_epochs(trading_epoch_id,env,account_id,status,reason) VALUES (:e,'practice',:a,'ACTIVE','ISOLATED') ON CONFLICT (trading_epoch_id) DO NOTHING"),{"e":EPOCH,"a":ACCOUNT})
        c.exec_driver_sql("ALTER TABLE us_orders ADD COLUMN IF NOT EXISTS env TEXT NOT NULL DEFAULT 'practice'")
        c.exec_driver_sql("ALTER TABLE us_order_intents ADD COLUMN IF NOT EXISTS env TEXT NOT NULL DEFAULT 'practice'")


def seed(e,holdings):
    rows=[]
    with e.begin() as c:
        for table in ("us_execution_attempts","us_execution_claims","us_order_events",
                      "us_fills","us_orders","us_profit_capture_lifecycle","us_positions"):
            c.exec_driver_sql("DELETE FROM "+table)
        for s in HOLDINGS[:holdings]:
            c.execute(sa.text("""
                INSERT INTO us_positions(as_of,symbol,exchange,qty,avg_cost,current_px,meta,trading_epoch_id)
                VALUES (:td,:s,'NASDAQ',20,100,104,'{}'::jsonb,:e)
            """),{"td":TD,"s":s,"e":EPOCH})
        for sym,st,qty,num in GROUPS:
            action,cycle,no=identity(sym,st)
            current=f"{sym}-{st}-attempt-{num}";key=f"US_PC_{sym}_{st}_{num}"
            p={"e":EPOCH,"a":FP,"p":PORT,"cycle":cycle,"td":TD,"action":action,
               "stage":st.upper(),"qty":qty,"attempt":current,"key":key,"sym":sym,"no":no}
            c.execute(sa.text("""
                INSERT INTO us_execution_claims(action_key,env,account_id,market,trading_epoch_id,
                    portfolio_epoch_id,position_cycle_id,strategy_owner,lifecycle_id,action,
                    target_qty,cumulative_filled_qty,remaining_target_qty,filled_qty_before_attempt,
                    active_attempt_id,action_state,trade_date,claim_conflicts)
                VALUES (:action,'practice',:a,'US',:e,:p,:cycle,'US_STANDARD',:cycle,:stage,
                    :qty,0,:qty,0,:attempt,'IN_FLIGHT',:td,0)
            """),p)
            for n in range(1,num+1):
                aid=f"{sym}-{st}-attempt-{n}";ck=f"US_PC_{sym}_{st}_{n}"
                c.execute(sa.text("""
                    INSERT INTO us_execution_attempts(attempt_id,action_key,attempt_no,requested_qty,client_order_key,
                           cumulative_filled_qty,attempt_state,authoritative)
                    VALUES (:aid,:action,:n,:qty,:ck,NULL,:state,:auth)
                """),{**p,"aid":aid,"n":n,"ck":ck,
                      "state":"ACKED" if n==num else "ABANDONED_PRE_SUBMIT","auth":n<num})
                if n<num:
                    for event in ("BROKER_CLAIM_PREPARED","BROKER_SUBMIT_STARTED","BROKER_SUBMIT_ABORTED_PRE_IO"):
                        event_id=str(uuid.uuid4())
                        assert repos.append_us_order_event({
                            "event_id":event_id,"trade_date":TD,"event_type":event,
                            "event_timestamp":datetime.now(timezone.utc).isoformat(),"session":"am",
                            "session_run_id":"fixture","tick_id":"fixture","trading_epoch_id":EPOCH,
                            "client_order_key":ck,"submit_attempt_id":aid,"symbol":sym,"side":"SELL",
                            "requested_qty":qty,"raw_broker_order_no":None,"canonical_broker_order_no":None,
                            "position_lifecycle_id":cycle,"position_cycle_id":cycle,"portfolio_epoch_id":PORT,
                            "broker_account_hash":FP,"profit_capture_stage":st,"cumulative_filled_qty":None,
                            "payload":{"strategy_owner":"US_STANDARD"},"idempotency_key":event_id,
                        },_conn=c)
            contract=build_us_entry_exit_contract({"symbol":sym,"strategy_owner":"US_STANDARD",
                  "book":"SWING_BOOK","horizon":"SWING_CARRY","exit_policy":"US_SWING_DEFAULT"})
            meta={"strategy_owner":"US_STANDARD","broker_account_hash":FP,"trading_epoch_id":EPOCH,
                  "portfolio_epoch_id":PORT,"position_cycle_id":cycle,"position_lifecycle_id":cycle,
                  "profit_capture_stage":st,"execution_action_key":action,"submit_attempt_id":current,
                  "entry_exit_contract":contract,"entry_exit_contract_sha256":contract["sha256"],
                  "entry_exit_contract_version":contract["version"],"broker_avg_price":100.0}
            c.execute(sa.text("""
                INSERT INTO us_orders(trade_date,client_order_key,symbol,exchange,side,qty_requested,qty_filled,
                    avg_price_usd,order_no,status,env,dry_run,account_id,trading_epoch_id,portfolio_epoch_id,
                    position_cycle_id,meta)
                VALUES (:td,:key,:sym,'NASDAQ','SELL',:qty,0,NULL,:no,'ACK','practice',FALSE,:a,:e,:p,:cycle,CAST(:meta AS jsonb))
            """),{**p,"meta":repos._json_param(meta)})
            rows.append({"trade_date":TD,"symbol":sym,"exchange":"NASDAQ","side":"SELL",
                         "order_no":no,"order_no_raw":no,"qty":qty,"price_usd":104.0,
                         "avg_price_usd":104.0,"requested_qty":qty,"remaining_qty":0,
                         "cumulative_filled_qty":qty,"fill_evidence_type":"KIS_ORDER_CUMULATIVE_ACTUAL",
                         "broker_execution_time_status":"UNKNOWN_KIS_ORDER_CUMULATIVE",
                         "broker_executed_at":None,"status":"FILLED","raw":{"order_no":no,"qty":qty},
                         "meta":{"source_endpoint":"KIS_INQUIRE_CCNL","is_synthetic":False,
                                 "fill_evidence_type":"KIS_ORDER_CUMULATIVE_ACTUAL",
                                 "broker_execution_time_status":"UNKNOWN_KIS_ORDER_CUMULATIVE",
                                 "broker_executed_at":None,"remaining_qty":0,"requested_qty":qty,
                                 "cumulative_filled_qty":qty}})
    return rows


def snapshot(e):
    with e.connect() as c:
        claims=c.execute(sa.text("""
            SELECT action_key,action_state,target_qty,cumulative_filled_qty,remaining_target_qty,
                   active_attempt_id,claim_conflicts,filled_qty_before_attempt FROM us_execution_claims ORDER BY action_key
        """)).all()
        attempts=c.execute(sa.text("""
            SELECT attempt_id,attempt_state,authoritative,requested_qty,cumulative_filled_qty
            FROM us_execution_attempts ORDER BY attempt_id
        """)).all()
        orders=c.execute(sa.text("""
            SELECT symbol,client_order_key,qty_filled,avg_price_usd,status,meta->>'strategy_owner',
                   meta->>'execution_action_key',meta->>'submit_attempt_id',meta->>'fee_usd'
            FROM us_orders ORDER BY client_order_key
        """)).all()
        fills=c.execute(sa.text("""
            SELECT symbol,client_order_key,qty,price_usd,meta->>'fill_evidence_type',
                   CAST(meta->>'realized_pnl_usd' AS numeric),account_id,portfolio_epoch_id,position_cycle_id
            FROM us_fills ORDER BY client_order_key
        """)).all()
        stages=c.execute(sa.text("""
            SELECT symbol,stage,stage_status,client_order_key,requested_qty,cumulative_filled_qty
            FROM us_profit_capture_lifecycle ORDER BY symbol,stage
        """)).all()
        events=c.execute(sa.text("""
            SELECT client_order_key,event_type,cumulative_filled_qty,payload->>'settlement_atomic'
            FROM us_order_events ORDER BY client_order_key,event_type,
                cumulative_filled_qty NULLS FIRST,(payload->>'settlement_atomic') NULLS FIRST
        """)).all()
        balances=c.execute(sa.text("SELECT symbol,qty,avg_cost,current_px FROM us_positions ORDER BY symbol")).all()
        return claims,attempts,orders,fills,stages,events,balances


def full_cycle(e,rows,clock,*,delay=0):
    source=deepcopy(rows)
    observed=datetime.now(timezone.utc).isoformat()
    for rec in source:
        for d in (rec,rec["meta"]):
            d.update({"observed_at":observed,"broker_observed_at":observed,"execution_received_at":observed})
    counters={"sql":0,"claim_writes":0,"attempt_writes":0}
    def count(conn,cursor,stmt,*a):
        counters["sql"]+=1
        if delay:time.sleep(delay/1000)
        u=stmt.strip().upper()
        if u.startswith("UPDATE US_EXECUTION_CLAIMS"):counters["claim_writes"]+=1
        if u.startswith("UPDATE US_EXECUTION_ATTEMPTS"):counters["attempt_writes"]+=1
    clock[0]+=121
    sa.event.listen(e,"before_cursor_execute",count)
    try:
        start=time.perf_counter()
        result=worker.run_reconcile_once(provider=object(),trade_date=TD,session_run_id="fixture",
                 writer_generation="fixture",conn=None,
                 scope={"env":"practice","market":"US","account_id":FP,"trading_epoch_id":EPOCH},
                 prefetched_fills={"status":"OK","fills":source})
        elapsed=(time.perf_counter()-start)*1000
    finally:sa.event.remove(e,"before_cursor_execute",count)
    assert result["filled_rows"]==5 and result["reconcile_status"]=="OK"
    assert result["replay_status"]=="NO_ACTIVE_CLAIMS" and result["unresolved_count"]==0
    assert result["fill_receipt_commit"] is not None  # full TTL save, not memo hit
    return counters,elapsed,result["latency"]["phases_ms"]["db_fill_persist_or_memo"]


def stats(v):
    v=sorted(v)
    return {"mean_ms":statistics.mean(v),"p50_ms":statistics.median(v),
            "p95_ms":v[(95*len(v)+99)//100-1],"max_ms":max(v)}


def test_real_worker_repeated_terminal_claim_receipts(pg_engine,monkeypatch,tmp_path):
    prepare(pg_engine,monkeypatch,tmp_path)
    # This test isolates the original per-claim delta, not the subsequent
    # whole-receipt witness. The dedicated witness test exercises both arms.
    monkeypatch.setenv("US_STAGE4_TERMINAL_RECEIPT_WITNESS","0")
    clock=[0.]
    monkeypatch.setattr(worker,"_STAGE4_FILL_MEMOS",{TD:VerifiedFillPersistenceMemo(clock=lambda:clock[0])})
    for holdings in (5,10,15):
        rows=seed(pg_engine,holdings)
        with patch.dict(os.environ,{"US_RECONCILE_COMPLETED_CLAIM_NOOP":"0"}):
            full_cycle(pg_engine,rows,clock)
        expected=snapshot(pg_engine)
        assert len(expected[0])==len(expected[2])==len(expected[3])==len(expected[4])==5
        assert len(expected[1])==38 and all(r[1]=="SATISFIED" for r in expected[0])
        for delay,repeats in ((0,20),(2,10)):
            rng=random.Random(holdings+delay)
            orders=[("0","1"),("1","0")]*(repeats//2);rng.shuffle(orders)
            samples={"0":[],"1":[]};persistence={"0":[],"1":[]}
            for pair in orders:
                for flag in pair:
                    with patch.dict(os.environ,{"US_RECONCILE_COMPLETED_CLAIM_NOOP":flag}):
                        counters,elapsed,persist=full_cycle(pg_engine,rows,clock,delay=delay)
                    assert snapshot(pg_engine)==expected
                    assert counters["claim_writes"]==counters["attempt_writes"]==(5 if flag=="0" else 0),counters
                    samples[flag].append(elapsed);persistence[flag].append(persist)
                    if flag=="0":base=counters
                    else:new=counters
                assert base["sql"]-new["sql"]>=15
            print("US_STAGE4_ACTUAL_REPEATED_TERMINAL_CLAIMS",{"holdings":holdings,
                  "receipt_count":5,"prior_attempts":33,"repeats":repeats,"delay_per_sql_ms":delay,
                  "baseline":stats(samples["0"]),"candidate":stats(samples["1"]),
                  "baseline_persist":stats(persistence["0"]),"candidate_persist":stats(persistence["1"]),
                  "counts":{"baseline":base,"candidate":new}})
    # 75 PM full-save-count isolated replay (not a reconstruction of the
    # market's actual timing or unlogged source digests).
    repeated={"0":[],"1":[]}; rechecks={"0":[],"1":[]}
    for index in range(75):
        for flag in (("0","1") if index%2==0 else ("1","0")):
            with patch.dict(os.environ,{"US_RECONCILE_COMPLETED_CLAIM_NOOP":flag}):
                counters,elapsed,persist=full_cycle(pg_engine,rows,clock)
            assert snapshot(pg_engine)==expected
            assert counters["claim_writes"]==counters["attempt_writes"]==(5 if flag=="0" else 0)
            repeated[flag].append(elapsed);rechecks[flag].append(persist)
    print("US_STAGE4_75_FULL_SAVE_REPLAY",{
        "holdings":15,"receipt_count":5,"each_arm_repeats":75,
        "baseline":stats(repeated["0"]),"candidate":stats(repeated["1"]),
        "baseline_persist":stats(rechecks["0"]),"candidate_persist":stats(rechecks["1"])})
    # Same raw cumulative number, changed native price/fee: still use full
    # economic path, not skipped because the claim was already satisfied.
    corrected=deepcopy(rows);corrected[0]["price_usd"]=corrected[0]["avg_price_usd"]=105.5
    corrected[0]["raw"]["price"]=105.5;corrected[0]["meta"]["fee_usd"]=1.23
    with patch.dict(os.environ,{"US_RECONCILE_COMPLETED_CLAIM_NOOP":"1"}):
        full_cycle(pg_engine,corrected,clock)
    fixed=snapshot(pg_engine)
    assert any(v[1].startswith("US_PC_PANW_tp1") and float(v[3])==105.5 and v[-1]=="1.23" for v in fixed[2])
    assert any(v[1].startswith("US_PC_PANW_tp1") and float(v[3])==105.5 for v in fixed[3])

    # A missing exact prior abort record cannot qualify for the no-op.
    with pg_engine.begin() as c:
        c.execute(sa.text("DELETE FROM us_order_events WHERE client_order_key='US_PC_PANW_tp1_1' AND event_type='BROKER_SUBMIT_ABORTED_PRE_IO'"))
    with patch.dict(os.environ,{"US_RECONCILE_COMPLETED_CLAIM_NOOP":"1"}):
        counters,_,_=full_cycle(pg_engine,corrected,clock)
    assert counters["claim_writes"]==counters["attempt_writes"]==1

    # An outbox failure after the no-op must still rollback all changes and
    # invalidate memo; no successful worker result / READY is returned.
    before=snapshot(pg_engine)
    changed=deepcopy(corrected);changed[1]["price_usd"]=changed[1]["avg_price_usd"]=106.0
    real_append=repos.append_us_order_event
    def fail_event(event,**kw):
        if event.get("event_type")=="ORDER_FILLED" and event.get("symbol")=="LSCC":
            return False
        return real_append(event,**kw)
    with patch.object(repos,"append_us_order_event",side_effect=fail_event),\
         patch.dict(os.environ,{"US_RECONCILE_COMPLETED_CLAIM_NOOP":"1"}):
        with pytest.raises(RuntimeError,match="US_STAGE4_FILLS_PERSIST_UNVERIFIED"):
            full_cycle(pg_engine,changed,clock)
    assert snapshot(pg_engine)==before
    assert worker._STAGE4_FILL_MEMOS[TD]._digest is None

    # Restart cannot use the process memo. The next full current broker
    # observation reconstructs exact history and retains complete economics.
    monkeypatch.setattr(worker,"_STAGE4_FILL_MEMOS",{TD:VerifiedFillPersistenceMemo(clock=lambda:clock[0])})
    with patch.dict(os.environ,{"US_RECONCILE_COMPLETED_CLAIM_NOOP":"1"}):
        counters,_,_=full_cycle(pg_engine,corrected,clock)
    assert counters["claim_writes"]==1  # missing abort still requires full flow
    assert snapshot(pg_engine)==before
    # Prior non-authoritative or unknown terminality is not no-send proof,
    # even if its cumulative field is NULL. Let original canonical flow run.
    with pg_engine.begin() as c:
        c.execute(sa.text("UPDATE us_execution_attempts SET authoritative=FALSE WHERE attempt_id='ZS-tp1-attempt-1'"))
    with patch.dict(os.environ,{"US_RECONCILE_COMPLETED_CLAIM_NOOP":"1"}):
        counters,_,_=full_cycle(pg_engine,corrected,clock)
    assert counters["claim_writes"]==counters["attempt_writes"]==2
    # Contradictory broker status in even an otherwise exact abort event
    # payload must decline the optimization (typed ID alone is not enough).
    with pg_engine.begin() as c:
        c.execute(sa.text("""
            UPDATE us_order_events SET payload=payload || '{"broker_status":"ACKED"}'::jsonb
            WHERE client_order_key='US_PC_ZS_tp2_1' AND event_type='BROKER_SUBMIT_ABORTED_PRE_IO'
        """))
    with patch.dict(os.environ,{"US_RECONCILE_COMPLETED_CLAIM_NOOP":"1"}):
        counters,_,_=full_cycle(pg_engine,corrected,clock)
    assert counters["claim_writes"]==counters["attempt_writes"]==3
    # A missing prior attempt row cannot disappear from proof even if the
    # remaining attempts are non-economic. The original path is required.
    with pg_engine.begin() as c:
        c.execute(sa.text("DELETE FROM us_execution_attempts WHERE attempt_id='PANW-tp2-attempt-1'"))
    with patch.dict(os.environ,{"US_RECONCILE_COMPLETED_CLAIM_NOOP":"1"}):
        counters,_,_=full_cycle(pg_engine,corrected,clock)
    assert counters["claim_writes"]==counters["attempt_writes"]==4
    # The exact no-send event must belong to the original attempted qty.
    with pg_engine.begin() as c:
        c.execute(sa.text("""
            UPDATE us_order_events SET requested_qty=requested_qty+1
            WHERE client_order_key='US_PC_LSCC_tp1_1' AND event_type='BROKER_SUBMIT_ABORTED_PRE_IO'
        """))
    with patch.dict(os.environ,{"US_RECONCILE_COMPLETED_CLAIM_NOOP":"1"}):
        counters,_,_=full_cycle(pg_engine,corrected,clock)
    assert counters["claim_writes"]==counters["attempt_writes"]==5
    # A cumulative regression cannot be hidden by the completed claim fast
    # path. The original native economic validation rejects it before claim.
    partial=deepcopy(corrected)
    partial[1].update({"qty":3,"cumulative_filled_qty":3,"remaining_qty":1})
    partial[1]["meta"].update({"cumulative_filled_qty":3,"remaining_qty":1})
    with patch.dict(os.environ,{"US_RECONCILE_COMPLETED_CLAIM_NOOP":"1"}):
        with pytest.raises(RuntimeError,match="US_STAGE4_FILLS_PERSIST_UNVERIFIED"):
            full_cycle(pg_engine,partial,clock)
    assert worker._STAGE4_FILL_MEMOS[TD]._digest is None
