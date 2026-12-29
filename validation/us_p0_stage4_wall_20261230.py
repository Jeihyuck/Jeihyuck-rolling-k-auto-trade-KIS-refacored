"""Validation-only real Stage4 cycle, exact native-shaped fake GET and loopback PG.

Actual worker run_reconcile_once + get_fills_today + cumulative fill persistence +
current-fill stage readers + actual active-claim replay (no active current
claims in this scenario) + durable READY health. ACK and reservation service
boundaries are explicitly fixed successful no-debt fixtures. Synthetic writer
runs in-process; not a complete WSL session/production replay. Delays are
synthetic 10ms per SQL roundtrip, 50ms fake GET. 40/73s health ages are
virtual persisted evidence ages, not elapsed sleep. No orders/HTTP/external DB.
"""
import hashlib
import json
import os
import time
import uuid
from copy import deepcopy
from pathlib import Path
from types import SimpleNamespace
import pytest
import sqlalchemy as sa
from tests.us.test_us_postgres_integration_real import pg_engine


@pytest.fixture
def safe_pg_engine(request):
    url=sa.engine.make_url(os.environ["PBCORE_TEST_POSTGRES_URL"])
    if url.host not in {"localhost","127.0.0.1","::1"} or url.database!="us_ci":
        pytest.fail("refusing non-disposable PostgreSQL")
    return request.getfixturevalue("pg_engine")


@pytest.mark.parametrize("count",(5,10,15))
def test_stage4_paired_worker(monkeypatch,tmp_path,safe_pg_engine,count):
    engine=safe_pg_engine
    from trader.us.db import repos
    from trader.us.execution import authoritative_reconcile_worker as worker
    from trader.us.execution import reconcile, reservation_reconcile_worker
    import requests
    # Unexpected network is a fatal assertion, not a silent mock.
    def fail_http(*a,**kw):
        pytest.fail("external HTTP forbidden")
    monkeypatch.setattr(requests.sessions.Session,"request",fail_http)
    for k,v in {"KIS_ENV":"practice","STRATEGY_ENV":"practice",
        "CANO":"00000000","ACNT_PRDT_CD":"01","DISABLE_REAL_TRADING":"1",
        "US_RECONCILE_WORKER_MODE":"WORKER","US_STAGE4_WORKER_ALIVE":"1",
        "US_STAGE4_WRITER_AUTHORIZED":"1","US_PROTECTIVE_STOP_LEDGER_MODE":"ENFORCE",
        "US_STAGE4_PROCESS_PROOF_REQUIRED":"0","US_ORDER_JOURNAL_DIR":str(tmp_path/"journal"),
        "US_FILL_EVIDENCE_INBOX_DIR":str(tmp_path/"inbox"),"DRY_RUN":"1",
        "US_KIS_ORDER_ALLOWED":"0","WSL_RUN_MARKET":""}.items():
        monkeypatch.setenv(k,v)
    from trader.account_state import get_account_key
    account=get_account_key(env="practice")
    account_hash=hashlib.sha256(account.encode()).hexdigest()
    epoch="stage4-validation-only"
    generation=str(uuid.uuid4())
    scope={"env":"practice","market":"US","account_id":account_hash,"trading_epoch_id":epoch}
    monkeypatch.setenv("US_STAGE4_EXPECTED_GENERATION",generation)
    monkeypatch.setattr(repos,"_active_us_epoch",lambda *a,**kw:epoch)
    monkeypatch.setattr(repos,"_us_execution_claim_scope",lambda **kw:scope)
    monkeypatch.setattr(worker,"_STAGE4_FILL_MEMOS",{})
    repos.reset_memory_stores()
    day="2026-12-29"
    symbols="GD APP ZS LSCC PANW RTX CME REGN AAPL MSFT NVDA AMZN GOOGL META TSLA".split()[:count]
    raw=[]
    # Synthetic durable originals, same account/date/native identity. The
    # historical source for a real position is not assumed by this fixture.
    with engine.begin() as conn:
        conn.exec_driver_sql(Path("migrations/0059_us_stage4_reconcile_health.sql").read_text())
        conn.execute(sa.text("ALTER TABLE us_orders ADD COLUMN IF NOT EXISTS env TEXT"))
        conn.execute(sa.text("DELETE FROM us_stage4_reconcile_health WHERE trading_epoch_id=:e"),{"e":epoch})
        for i,symbol in enumerate(symbols):
            no=str(100001+i)
            qty=3
            meta={"broker_account_hash":account_hash,"trading_epoch_id":epoch,
                  "strategy_owner":"US_STANDARD","portfolio_epoch_id":"fixture-portfolio",
                  "position_cycle_id":"fixture-"+symbol,"position_lifecycle_id":"fixture-"+symbol}
            conn.execute(sa.text("""INSERT INTO us_orders
              (trade_date,client_order_key,symbol,exchange,side,qty_requested,qty_filled,
               avg_price_usd,order_no,status,meta,trading_epoch_id,env,account_id,
               portfolio_epoch_id,position_cycle_id)
              VALUES (CAST(:day AS date),:key,:sym,'NASDAQ','BUY',3,0,NULL,:no,'ACK',
              CAST(:meta AS jsonb),:epoch,'practice',:account,'fixture-portfolio',:cycle)"""),
              {"day":day,"key":"fixture-"+symbol,"sym":symbol,"no":no,"meta":json.dumps(meta),
               "epoch":epoch,"account":account_hash,"cycle":"fixture-"+symbol})
            raw.append({"pdno":symbol,"ovrs_excg_cd":"NASD","sll_buy_dvsn_cd":"02",
               "odno":no,"ord_dt":"20261229","ord_tmd":"233000","ft_ord_qty":str(qty),
               "ft_ccld_qty":str(qty),"nccs_qty":"0","ft_ccld_unpr3":"10.25","status":"FILLED"})
    calls={"get":0,"read":0,"write":0,"other":0}
    def native_read(**kwargs):
        calls["get"]+=1
        time.sleep(.05)
        return deepcopy(raw)
    provider=SimpleNamespace(_offline=False,
        _get_client=lambda:SimpleNamespace(get_us_fills_today=native_read))
    # Actual active-claim replay is left intact. This fixture contains only
    # original ACK order rows, no active attempts, and a deterministic no-debt
    # ACK/reservation result. Existing tests cover unresolved claims separately.
    monkeypatch.setattr(reconcile,"reconcile_ack_orders_with_balance",
        lambda **kw:{"status":"OK","pending_count":0,"unresolved_count":0})
    monkeypatch.setattr(reservation_reconcile_worker,"reconcile_proven_reservations_once",
        lambda **kw:{"unresolved":0})
    def sql_delay(conn,cur,statement,params,ctx,many):
        verb=str(statement).lstrip().split(maxsplit=1)[0].upper()
        bucket="read" if verb in {"SELECT","WITH"} else "write" if verb in {"INSERT","UPDATE","DELETE"} else "other"
        calls[bucket]+=1
        time.sleep(.01)
    def reset():
        for k in calls:calls[k]=0
    key=worker.advisory_key(scope)
    with engine.connect() as writer,engine.connect() as competitor:
        assert writer.execute(sa.text("SELECT pg_try_advisory_lock(:k)"),{"k":key}).scalar_one()
        writer.commit()
        assert not competitor.execute(sa.text("SELECT pg_try_advisory_lock(:k)"),{"k":key}).scalar_one()
        competitor.commit()
        def cycle(prefetch=None):
            return worker.run_reconcile_once(provider=provider,trade_date=day,
                 session_run_id="stage4-validation",writer_generation=generation,
                 conn=writer,scope=scope,prefetched_fills=prefetch)
        def verify():
            with engine.connect() as c:
                rows=c.execute(sa.text("""SELECT o.symbol,o.status,o.qty_filled,
                   f.qty AS native_qty FROM us_orders o JOIN us_fills f
                   ON f.client_order_key=o.client_order_key
                   WHERE o.trading_epoch_id=:e
                   ORDER BY o.symbol"""),{"e":epoch}).mappings().all()
            assert len(rows)==count and all(x["status"]=="FILLED" and int(x["qty_filled"])==int(x["native_qty"])==3 for x in rows),rows
            return [(x["symbol"],int(x["qty_filled"])) for x in rows]
        try:
            sa.event.listen(engine,"before_cursor_execute",sql_delay)
            for rep in range(4):
                reset()
                st=time.perf_counter()
                result=cycle()
                # READY only after actual cumulative settlement returns.
                with engine.begin() as c:
                    worker.publish_health(c,scope=scope,generation=generation,state="READY",result=result)
                wall=time.perf_counter()-st
                captured=dict(calls)
                assert result["reconcile_status"]=="OK" and result["replay_status"]=="OK",result
                assert worker.read_worker_health()["filled_rows"]==count
                proof=verify()
                assert captured["get"]==1
                print("US_P0_STAGE4_BENCHMARK="+json.dumps({
                  "count":count,"replicate":rep,"warmup":rep==0,"wall_sec":wall,
                  "phases_ms":result["latency"]["phases_ms"],"calls":captured,
                  "economics":proof,"unresolved":result["unresolved_count"],
                  "case":"unchanged_native_cumulative","failure":False},sort_keys=True))
            sa.event.remove(engine,"before_cursor_execute",sql_delay)
            # Simulate virtual health-evidence ages without waiting 40/73 real
            # seconds. Existing policy must reject stale, never extend TTL.
            for age in (40,73):
                with engine.begin() as c:
                    c.execute(sa.text("UPDATE us_stage4_reconcile_health SET evidence_at=NOW()-make_interval(secs=>:age) WHERE trading_epoch_id=:e"),
                        {"age":age,"e":epoch})
                with pytest.raises(RuntimeError,match="STALE"):
                    worker.read_worker_health()
                with engine.begin() as c:
                    worker.publish_health(c,scope=scope,generation=generation,state="READY",result=cycle())
                assert worker.read_worker_health()["filled_rows"]==count
            before=verify()
            with pytest.raises(RuntimeError,match="KIS_FILLS_UNVERIFIED"):
                cycle({"status":"TEMP_ERROR","fills":[]})
            with engine.begin() as c:
                worker.publish_health(c,scope=scope,generation=generation,state="FAILED")
            with pytest.raises(RuntimeError,match="NOT_READY"):
                worker.read_worker_health()
            assert verify()==before
            # A fresh writer memo cannot inherit a prior successful in-memory
            # receipt state. Keep singleton lock, reset memo, then new commit.
            worker._STAGE4_FILL_MEMOS.clear()
            recovered=cycle()
            with engine.begin() as c:
                worker.publish_health(c,scope=scope,generation=generation,state="READY",result=recovered)
            assert worker.read_worker_health()["filled_rows"]==count
            assert verify()==before
        finally:
            writer.execute(sa.text("SELECT pg_advisory_unlock(:k)"),{"k":key})
            writer.commit()
    print("US_P0_STAGE4_FAULT_RECOVERY="+json.dumps({"count":count,
       "virtual_stale_ages":[40,73],"failed_fetch_fenced":True,
       "restart_readback":True,"same_economics":True,"singleton":True}))
