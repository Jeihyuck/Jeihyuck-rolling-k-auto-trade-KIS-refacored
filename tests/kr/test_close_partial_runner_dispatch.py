"""Offline close proof → existing canonical economic writer, synthetic data only."""
from datetime import date, datetime
from zoneinfo import ZoneInfo

import pytest
import sqlalchemy as sa
import trader.reconcile_kis as rk
from trader.account_state import get_account_key
from trader.db.schema import schema_for_engine
from trader.db.repos import PositionsRepo
from trader.kr.recovery_scope_20261104 import KRRecoveryScope
import trader.kr.recovery_scope_20261104 as scope_module
from trader.run_context import RunContext
from tests.kr.test_pr359_sell_crash_repro import isolated_engine
from tests.kr.test_kr_pr249_kis_stub_end_to_end import KISDailyReplay, _accepted_sell
import ast
import logging
import os
from pathlib import Path

def runner_dispatch():
    source=Path("trader/pb1_runner.py").read_text()
    nodes=ast.parse(source)
    match=[n for n in ast.walk(nodes) if isinstance(n,ast.If)
           and 'KR_CLOSE_PARTIAL_EXACT_RECONCILE_ENABLED' in ast.unparse(n.test)]
    assert len(match)==1
    gate=match[0]
    assert source.index('[KR_CLOSE][POSTSUBMIT_RECONCILE]') < source.index('[KR_CLOSE][PARTIAL_EXACT]') < source.index('[KR_CLOSE][SELL_EVIDENCE_QUEUE]')
    return compile(ast.Module(body=[gate],type_ignores=[]), "pb1_runner.py", "exec")

DAY = date(2026, 10, 22)
NOW = datetime(2026, 10, 22, 15, 19, tzinfo=ZoneInfo("Asia/Seoul"))
CODE = "005930"
ODNO = "0000000042"
KEY = "offline-close-late-eight"
PARTIAL = dict(pdno=CODE, ord_dt="20261022", ord_tmd="151810", sll_buy_dvsn_cd="01",
               odno=ODNO, ord_qty="80", tot_ccld_qty="72", tot_ccld_amt="7200",
               avg_prvs="100", ord_stat_cd="PARTIAL_FILLED", market="J", cncl_yn="N")
COMPLETE = dict(PARTIAL, tot_ccld_qty="80", tot_ccld_amt="8040",
                avg_prvs="100.5", ord_stat_cd="FILLED")

@pytest.mark.parametrize("isolated_engine", ["postgres"], indirect=True)
@pytest.mark.parametrize("fail_once", [False, True])
def test_actual_close_dispatch_with_existing_writer(monkeypatch, isolated_engine, fail_once):
    engine = isolated_engine
    schema = schema_for_engine(engine)
    with engine.begin() as conn:
        conn.exec_driver_sql("""CREATE TABLE kr_infinite_state
          (strategy_id TEXT, symbol TEXT, cycle_id TEXT, trading_epoch_id TEXT, status TEXT)""")
        conn.exec_driver_sql("""CREATE TABLE kr_infinite_order_intents
          (id INTEGER PRIMARY KEY, strategy_id TEXT, symbol TEXT, cycle_id TEXT, side TEXT,
           broker_order_id TEXT, trade_date DATE, trading_epoch_id TEXT, requested_qty INTEGER,
           filled_qty INTEGER, status TEXT)""")
    position, order_id = _accepted_sell(engine, code=CODE, ordered_qty=80, pre_qty=80,
                                       avg_price=90, odno=ODNO, order_key=KEY)
    with engine.begin() as conn:
        conn.execute(sa.update(schema.orders).where(schema.orders.c.order_id == order_id)
                     .values(stage="CLOSE_POLICY"))
    scope = KRRecoveryScope("practice", get_account_key(env="practice"),
                             str(position["trading_epoch_id"]))
    monkeypatch.setattr(scope_module, "resolve_kr_recovery_scope", lambda **kwargs: scope)
    monkeypatch.setattr(rk, "now_kst", lambda: NOW)
    monkeypatch.setattr(rk, "_execution_claim_integrity_reason", lambda *a, **kw: None)
    ctx = RunContext(run_id=None, env="practice", strategy="pb1_pullback_close",
                     started_at=NOW, dry_run=True)

    def read():
        with engine.connect() as conn:
            return tuple(list(conn.execute(sa.select(t)).mappings()) for t in
                         (schema.orders, schema.fills, schema.positions))

    assert rk.reconcile_today(engine=engine, kis=KISDailyReplay(PARTIAL), ctx=ctx, trade_date=DAY)["ok"]
    (order,), (fill,), (pos,) = read()
    assert (order["status"], fill["qty"], pos["qty"]) == ("PARTIAL_FILLED", 72, 8)
    assert float(pos["realized_pnl"]) == pytest.approx(720)

    dispatch = runner_dispatch()
    def call(kis, *, account_ok=True, seconds=60, accepted=True, deadline=123.0,
             env="practice", broker_env="practice"):
        kis.env = broker_env
        namespace=dict(postsubmit_reconcile_ok=account_ok, env_effective=env, kis=kis,
            get_kr_tick_deadline=lambda:deadline, os=os, engine=engine, post_ctx=ctx,
            policy_results=[{"result":"ACCEPTED" if accepted else "REJECTED",
                             "_close_accepted_order_id":order_id}],
            _remaining_seconds=lambda:seconds, now_kst=lambda:NOW,
            logger=logging.getLogger(__name__))
        exec(dispatch,namespace)
        assert namespace["postsubmit_reconcile_ok"] is account_ok

    class Exact(KISDailyReplay):
        def inquire_daily_ccld(self, **kwargs):
            assert kwargs == dict(start_date="20261022",end_date="20261022",
                exact_symbol=CODE,exact_order_no=ODNO,require_shared_budget=True)
            return super().inquire_daily_ccld(**kwargs)

    exact=Exact(COMPLETE)
    monkeypatch.setenv("KR_CLOSE_PARTIAL_EXACT_RECONCILE_ENABLED", "0")
    call(exact)
    monkeypatch.delenv("KR_CLOSE_PARTIAL_EXACT_RECONCILE_ENABLED", raising=False)
    call(exact,env="real")
    call(exact,broker_env="real")
    call(exact,account_ok=False)
    call(exact,deadline=None)
    call(exact,seconds=5)
    call(exact,accepted=False)
    assert exact.calls==0
    before=read()
    call(Exact(PARTIAL))
    assert read()==before

    if fail_once:
        with monkeypatch.context() as faults:
            def interrupt(*args,**kwargs):
                raise RuntimeError("OFFLINE_POSITION_WRITE_INTERRUPTED")
            faults.setattr(PositionsRepo,"reconcile_sell_execution",interrupt)
            call(Exact(COMPLETE))
        assert read()==before

    call(exact)
    call(exact)
    assert exact.calls==1
    (order,), (fill,), (pos,) = read()
    assert (order["status"],fill["qty"],pos["qty"],pos["status"])==("FILLED",80,0,"CLOSED")
    assert float(pos["realized_pnl"])==pytest.approx(840)
