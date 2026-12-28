"""Archived AM budget overrun shape, no DB/KIS traffic."""
from types import SimpleNamespace
from unittest.mock import patch
import pytest

from trader.us.execution import protective_stop_settlement_worker as worker
from trader.us.execution.stop_settlement_budget import StopSettlementBudget, StopSettlementBudgetExpired


def test_expired_preflight_never_starts_another_db_or_balance(monkeypatch):
    from trader import account_state
    from trader.us.db import repos
    from trader.us import protective_stop_obligation as obligation
    from trader.us.execution import reconcile
    clock=[0.0];calls=[]
    monkeypatch.setattr("time.monotonic",lambda:clock[0])
    monkeypatch.setattr(account_state,"resolve_env_name",lambda:"practice")
    monkeypatch.setattr(account_state,"get_account_key",lambda **kw:"practice:fake:01")
    debts=[dict(account_id="practice:fake:01",trading_epoch_id="epoch",symbol="DHR",lifecycle_id=str(i)) for i in range(10)]
    monkeypatch.setattr(obligation,"load_pending_stop_obligations",lambda **kw:debts)
    class Result:
        def scalar_one(self):return 0
    class Conn:
        def __enter__(self):return self
        def __exit__(self,*_):pass
        def execute(self,statement,params):
            calls.append(str(statement))
            # Simulate one unexpectedly slow real DB preflight. Subsequent
            # original query and KIS balance must not start after deadline.
            clock[0]+=10.1
            return Result()
    monkeypatch.setattr(repos,"_get_engine_or_none",lambda:SimpleNamespace(connect=lambda:Conn()))
    monkeypatch.setattr(reconcile,"reconcile_positions",lambda **kw:pytest.fail("expired balance must not start"))
    monkeypatch.setattr(obligation,"satisfy_stop_obligation_from_broker_proof",lambda **kw:pytest.fail("no proof"))
    outcome=worker.settle_verified_stop_debts_once(provider=object(),trade_date="2026-12-24",
                    limit=4,deadline_monotonic=10.0)
    assert outcome["status"]=="DEFERRED_BUDGET"
    assert outcome["budget_stage"]=="preflight_original"
    assert outcome["total_pending"]==10 and outcome["settled"]==0
    assert len(calls)==1


def test_late_balance_read_cannot_persist_new_position_snapshot(monkeypatch):
    from trader.us.execution import reconcile
    from trader.us.db import repos
    clock=[0.0]
    monkeypatch.setattr("time.monotonic",lambda:clock[0])
    def late(_):
        clock[0]=10.05
        return {"positions":[],"balance_complete":True,"balance_authoritative":True,
                "balance_parse_status":"OK"}
    monkeypatch.setattr(reconcile,"_get_balance_force_refresh",late)
    monkeypatch.setattr(repos,"save_position_snapshot",lambda *a,**kw:pytest.fail("late snapshot must not write"))
    with pytest.raises(StopSettlementBudgetExpired,match="balance_received"):
        reconcile.reconcile_positions(provider=object(),trade_date="2026-12-24",
            stop_settlement_budget=StopSettlementBudget(10.0))


def test_postgres_transaction_local_timeout_shrinks_and_no_statement_after_expiry(monkeypatch):
    clock=[0.0];monkeypatch.setattr("time.monotonic",lambda:clock[0])
    calls=[]
    conn=SimpleNamespace(dialect=SimpleNamespace(name="postgresql"),
         execute=lambda stmt,params:calls.append((str(stmt),params)))
    b=StopSettlementBudget(10.0)
    b.prepare(conn,"preflight")
    clock[0]=6.0
    b.prepare(conn,"terminal_update",reserve=.25)
    assert [x[1]["ms"] for x in calls]==["10000","3750"]
    assert all("statement_timeout" in x[0] and "lock_timeout" in x[0] and "true" in x[0] for x in calls)
    clock[0]=10.0
    with pytest.raises(StopSettlementBudgetExpired):b.prepare(conn,"late")
    assert len(calls)==2


def test_boundary_hands_exact_single_deadline_and_preserves_close_budget(monkeypatch,caplog):
    from trader.us.execution import authoritative_reconcile_worker as ar
    from trader.us import protective_stop_obligation as obligation
    import logging
    clock=[100.0];monkeypatch.setattr("time.monotonic",lambda:clock[0])
    calls=[]
    class Provider:
        def fork_for_stage(self,*,stage_deadline):
            calls.append(("fork",stage_deadline));return self
    monkeypatch.setattr(obligation,"refresh_soft_stop_fill_progress",lambda **kw:{"checked":0})
    monkeypatch.setattr(ar,"recover_stop_tp_conflicts_once",lambda **kw:{"checked":0})
    def settle(**kw):
        calls.append(("settle",kw["deadline_monotonic"]))
        return {"status":"DEFERRED_BUDGET","total_pending":None}
    monkeypatch.setattr(worker,"settle_verified_stop_debts_once",settle)
    # The function identity, not a name string, selects the existing 45s close budget.
    with caplog.at_level(logging.INFO):
        for phase in ("AM_START","CLOSE"):
            ar.report_stop_recovery_at_boundary(provider=Provider(),trade_date="2026-12-24",phase=phase)
    assert [c[1] for c in calls if c[0]=="settle"]==[110,145]
    assert "RECOVERY_UNRESOLVED" in caplog.text


@pytest.mark.skipif(not __import__("os").getenv("PBCORE_TEST_POSTGRES_URL"),
                    reason="dedicated loopback PostgreSQL not configured")
def test_real_pg_local_timeout_respects_tighter_limit_and_rolls_back():
    import os,time
    from sqlalchemy import create_engine,text
    from sqlalchemy.engine import make_url
    from sqlalchemy.exc import DBAPIError
    url=make_url(os.environ["PBCORE_TEST_POSTGRES_URL"])
    if url.host not in ("127.0.0.1","localhost") or url.get_backend_name()!="postgresql":
        pytest.skip("only isolated loopback PostgreSQL is permitted")
    engine=create_engine(url)
    try:
        with engine.connect() as conn:
            original=conn.execute(text("SHOW statement_timeout")).scalar_one()
            conn.rollback()
            tx=conn.begin()
            conn.execute(text("SET LOCAL statement_timeout='50ms'"))
            b=StopSettlementBudget(time.monotonic()+2)
            b.prepare(conn,"local_sql")
            assert conn.execute(text("SHOW statement_timeout")).scalar_one()=="50ms"
            with pytest.raises(DBAPIError):
                conn.execute(text("SELECT pg_sleep(0.25)"))
            tx.rollback()
            assert conn.execute(text("SHOW statement_timeout")).scalar_one()==original
    finally:
        engine.dispose()
