"""Exact native cumulative sell watermark; fake GET only, disposable PostgreSQL.

Use the observed final 80 shares / KRW 2,011,900 as a numeric fixture.
The 72-share gross, original order key, date, cost and account are synthetic.
"""
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime
from threading import Barrier, local
from zoneinfo import ZoneInfo

import pytest
import sqlalchemy as sa
import trader.reconcile_kis as rk
import trader.kr.recovery_scope_20261104 as scope_module
from trader.account_state import get_account_key
from trader.db.repos import OrdersRepo
from trader.db.schema import schema_for_engine
from trader.kr.recovery_scope_20261104 import KRRecoveryScope
from trader.run_context import RunContext
from tests.kr.test_pr359_sell_crash_repro import isolated_engine
from tests.kr.test_kr_pr249_kis_stub_end_to_end import KISDailyReplay, _accepted_sell

DAY = date(2026, 10, 22)
NOW = datetime(2026, 10, 22, 15, 19, tzinfo=ZoneInfo("Asia/Seoul"))
CODE = "005930"
ODNO = "0000000042"
KEY = "offline-native-cumulative-mico-shaped"
PARTIAL = dict(pdno=CODE, ord_dt="20261022", ord_tmd="151810",
               sll_buy_dvsn_cd="01", odno=ODNO, ord_qty="80",
               tot_ccld_qty="72", tot_ccld_amt="1810710", avg_prvs="25148.75",
               ord_stat_cd="PARTIAL_FILLED", market="J", cncl_yn="N")
COMPLETE = dict(PARTIAL, tot_ccld_qty="80", tot_ccld_amt="2011900",
                ord_stat_cd="FILLED")


@pytest.fixture
def ledger(monkeypatch, isolated_engine):
    engine = isolated_engine
    assert engine.dialect.name == "postgresql"
    schema = schema_for_engine(engine)
    with engine.begin() as conn:
        conn.exec_driver_sql("""CREATE TABLE kr_infinite_state
          (strategy_id TEXT, symbol TEXT, cycle_id TEXT, trading_epoch_id TEXT, status TEXT)""")
        conn.exec_driver_sql("""CREATE TABLE kr_infinite_order_intents
          (id INTEGER PRIMARY KEY, strategy_id TEXT, symbol TEXT, cycle_id TEXT, side TEXT,
           broker_order_id TEXT, trade_date DATE, trading_epoch_id TEXT, requested_qty INTEGER,
           filled_qty INTEGER, status TEXT)""")
    pos, order_id = _accepted_sell(engine, code=CODE, ordered_qty=80, pre_qty=80,
                                   avg_price=24725, odno=ODNO, order_key=KEY)
    with engine.begin() as conn:
        conn.execute(sa.update(schema.orders).where(schema.orders.c.order_id == order_id)
                     .values(stage="CLOSE_POLICY"))
    scope = KRRecoveryScope("practice", get_account_key(env="practice"),
                            str(pos["trading_epoch_id"]))
    repo = OrdersRepo(engine)
    _, claim = repo.claim_execution_action(
        env="practice", market="KR", strategy_owner="KR_STANDARD",
        lifecycle_id=str(pos["position_cycle_id"]), action="SELL:EXIT_DAY:FULL_EXIT",
        trade_date=DAY, attempt_id="original", requested_qty=80,
        client_order_key=KEY, fresh_validation=True,
    )
    assert claim.acquired
    repo.record_execution_claim_for_order(KEY, state="ACKED",
                                         cumulative_filled_qty=None, authoritative=False)
    monkeypatch.setattr(scope_module, "resolve_kr_recovery_scope", lambda **kw: scope)
    monkeypatch.setattr(rk, "now_kst", lambda: NOW)
    monkeypatch.setattr(rk, "_execution_claim_integrity_reason", lambda *a, **kw: None)
    # Only the exact scoped source lookup is synchronized in the concurrency
    # case. Do not change the economics writer, DB lock or scope guard.
    monkeypatch.setenv("KR_RECONCILE_BULK_SOURCE_LOOKUP_ENABLED", "0")

    def apply(row):
        ctx = RunContext(run_id=None, env="practice", strategy="pb1_pullback_close",
                         started_at=NOW, dry_run=True)
        return rk.reconcile_today(engine=engine, kis=KISDailyReplay(dict(row)),
                                  ctx=ctx, trade_date=DAY)

    def read():
        with engine.connect() as conn:
            return tuple(list(conn.execute(sa.select(t)).mappings()) for t in
                         (schema.orders, schema.fills, schema.positions,
                          schema.execution_claims, schema.execution_attempts))

    return engine, order_id, apply, read


def assert_economics(read, qty, gross):
    (order,), (fill,), (pos,), (claim,), (attempt,) = read()
    assert order["status"] == ("FILLED" if qty == 80 else "PARTIAL_FILLED")
    response = order["response_json"]
    assert response["confirmed_fill_qty"] == qty
    assert response["confirmed_fill_notional"] == gross
    assert response["confirmed_fill_price"] == pytest.approx(gross / qty)
    assert fill["qty"] == qty
    assert float(fill["price"]) == pytest.approx(gross / qty)
    assert pos["qty"] == 80 - qty
    assert pos["status"] == ("CLOSED" if qty == 80 else "OPEN")
    assert float(pos["realized_pnl"]) == pytest.approx(gross - 24725 * qty)


@pytest.mark.parametrize("isolated_engine", ["postgres"], indirect=True)
def test_mico_forward_duplicate_restart_and_reverse(ledger):
    engine, _, apply, read = ledger
    for _ in range(2):
        assert apply(PARTIAL)["ok"]
        assert_economics(read, 72, 1810710)  # Eight still unresolved, not filled.
    engine.dispose()  # fresh connection pool; verify persisted state
    for _ in range(2):
        assert apply(COMPLETE)["ok"]
        assert_economics(read, 80, 2011900)

    for late in (PARTIAL, dict(PARTIAL, tot_ccld_amt="1800000", avg_prvs="25000")):
        before = read()
        stale = apply(late)
        assert not stale["ok"]
        assert stale["execution_claim_observation_failure_details"][0]["error"] == (
            "KR_NATIVE_SELL_CUMULATIVE_REGRESSION")
        assert read() == before
        assert_economics(read, 80, 2011900)

    engine.dispose()
    assert apply(COMPLETE)["ok"]
    assert_economics(read, 80, 2011900)


@pytest.mark.parametrize("isolated_engine", ["postgres"], indirect=True)
def test_mico_concurrent_72_80_no_duplicate_after_retry(monkeypatch, ledger):
    _, order_id, apply, read = ledger
    barrier, thread_state = Barrier(2), local()
    original = OrdersRepo.get_order_by_kis_odno_scoped

    def lookup(self, *args, **kwargs):
        order = original(self, *args, **kwargs)
        if (order and str(order.get("order_id")) == order_id
                and not getattr(thread_state, "waited", False)):
            thread_state.waited = True
            barrier.wait(timeout=15)
        return order

    monkeypatch.setattr(OrdersRepo, "get_order_by_kis_odno_scoped", lookup)
    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(apply, row) for row in (PARTIAL, COMPLETE)]
        outcomes = []
        for fut in futures:
            try:
                outcomes.append(("ok", fut.result(timeout=30)))
            except Exception as exc:
                outcomes.append(("error", str(exc)))
    monkeypatch.setattr(OrdersRepo, "get_order_by_kis_odno_scoped", original)
    assert sum(kind == "ok" for kind, _ in outcomes) == 1, outcomes
    assert sum(kind == "error" and "KR_NATIVE_SELL_STALE_ORDER_RETRY" in value
               for kind, value in outcomes) == 1, outcomes
    assert apply(COMPLETE)["ok"]
    before = read()
    assert not apply(PARTIAL)["ok"]
    assert read() == before
    assert apply(COMPLETE)["ok"]
    assert_economics(read, 80, 2011900)
