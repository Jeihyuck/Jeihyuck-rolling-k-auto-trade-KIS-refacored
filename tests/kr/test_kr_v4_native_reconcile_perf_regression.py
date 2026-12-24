"""Offline identical-input native CCLD regression; SQLite timings are not KIS/PG latency."""
from collections import Counter
from copy import deepcopy
from datetime import date, datetime
from time import perf_counter
from zoneinfo import ZoneInfo

import pytest
import sqlalchemy as sa

from trader.db.repos import OrdersRepo
from trader.db.schema import schema_for_engine
from trader.reconcile_kis import reconcile_today
from trader.run_context import RunContext
from tests.kr.test_kr_20261006_execution_convergence import _db
from tests.kr.test_kr_pr249_kis_stub_end_to_end import _accepted_sell, KISDailyReplay


FLAGS = ("KR_RECONCILE_FLAT_OBSERVATION", "KR_RECONCILE_TERMINAL_NATIVE_NOOP",
         "KR_RECONCILE_CLOSED_POSITION_NOOP")
DAY = date(2026, 10, 22)


def _scenario(monkeypatch, n, enabled, mixed=False):
    for flag in FLAGS:
        monkeypatch.setenv(flag, str(int(enabled)))
    engine = _db()
    schema = schema_for_engine(engine)
    rows, counts = [], Counter()
    orders = OrdersRepo(engine)

    for i in range(n):
        code, odno, key = f"{251970+i:06}", f"{40226+i:010}", f"perf-{i}"
        pos, _ = _accepted_sell(engine, code=code, ordered_qty=17, pre_qty=17,
                                avg_price=68400, odno=odno, order_key=key)
        _, claim = orders.claim_execution_action(
            env="practice", market="KR", strategy_owner="PB1",
            lifecycle_id=str(pos["position_cycle_id"]), action="SELL:EXIT_DAY:FULL_EXIT",
            trade_date=DAY, attempt_id=f"perf-attempt-{i}", requested_qty=17,
            client_order_key=key, fresh_validation=True,
        )
        assert claim.acquired
        orders.record_execution_claim_for_order(key, state="ACKED",
                                               cumulative_filled_qty=None,
                                               authoritative=False)
        qty = 10 if mixed and i == 0 else 17
        rows.append({"pdno": code, "sll_buy_dvsn_cd": "01", "ord_qty": "17",
                     "tot_ccld_qty": str(qty), "tot_ccld_amt": str(qty * 68500),
                     "avg_prvs": "68500", "odno": odno, "ord_dt": "20261022",
                     "ord_tmd": "151810", "ord_stat_cd": "PARTIAL_FILLED" if qty < 17 else "FILLED",
                     "market": "J", "cncl_yn": "N"})

    class Broker(KISDailyReplay):
        def inquire_daily_ccld(self, **kwargs):
            super().inquire_daily_ccld(**kwargs)
            return {"rt_cd": "0", "output1": deepcopy(rows), "output2": []}
    broker = Broker(rows[0])
    ctx = RunContext(run_id=None, env="practice", strategy="pb1_pullback_close",
                     started_at=datetime(2026, 10, 22, 15, 18, tzinfo=ZoneInfo("Asia/Seoul")),
                     dry_run=True)

    @sa.event.listens_for(engine, "before_cursor_execute")
    def track(conn, cursor, stmt, params, context, many):
        tokens = stmt.lower().lstrip().split()
        if tokens[0] == "update":
            counts[tokens[1]] += 1

    def snapshot():
        # Only compare business state; database-generated IDs, timestamps and
        # intentional observation JSON representations differ between scenarios.
        cols = {
            "orders": ("code", "status", "qty", "kis_odno", "client_order_key"),
            "fills": ("code", "qty", "price"),
            "positions": ("code", "status", "qty", "realized_pnl"),
            "execution_claims": ("action", "target_qty", "cumulative_filled_qty",
                                 "remaining_target_qty", "action_state", "claim_conflicts"),
            "execution_attempts": ("attempt_id", "requested_qty", "cumulative_filled_qty",
                                   "attempt_state", "authoritative"),
        }
        with engine.connect() as conn:
            return {name: sorted((tuple(row[c] for c in names) for row in
                    conn.execute(sa.select(getattr(schema, name))).mappings()), key=repr)
                    for name, names in cols.items()}

    def run(steps):
        counts.clear()
        started = perf_counter()
        results = [reconcile_today(engine=engine, kis=broker, ctx=ctx, trade_date=DAY)
                   for _ in range(steps)]
        return dict(counts), perf_counter()-started, [(r.get("ok"), r.get("fills")) for r in results]

    try:
        first = run(1)
        settled = snapshot()
        duplicate = run(5)
        assert snapshot() == settled
        if mixed:
            rows[0].update(tot_ccld_qty="17", tot_ccld_amt="1164500", ord_stat_cd="FILLED")
        else:
            rows[0]["fixture_later_broker_note"] = "verified new evidence"
        changed = run(1)
        final = snapshot()
        return first, duplicate, changed, settled, final
    finally:
        engine.dispose()


@pytest.mark.parametrize("n", [3, 10, 20, 30])
def test_same_input_full_close_noop_comparison(monkeypatch, n):
    baseline = _scenario(monkeypatch, n, False)
    candidate = _scenario(monkeypatch, n, True)
    assert baseline[3:] == candidate[3:]
    assert all(result[2] == [(True, 0)] * 5 for result in (baseline[1], candidate[1]))
    assert baseline[1][0].get("orders", 0) == baseline[1][0].get("positions", 0) == n * 5
    assert candidate[1][0].get("orders", 0) == candidate[1][0].get("positions", 0) == 0
    assert candidate[2][0].get("orders", 0) > 0
    assert candidate[2][0].get("positions", 0) == 0
    print(f"SQLite full-close n={n}: baseline phases={baseline[:3]}, candidate phases={candidate[:3]}")


def test_same_input_partial_then_full_comparison(monkeypatch):
    baseline = _scenario(monkeypatch, 3, False, mixed=True)
    candidate = _scenario(monkeypatch, 3, True, mixed=True)
    assert baseline[3:] == candidate[3:]
    assert any(p[1:3] == ("OPEN", 7) for p in candidate[3]["positions"])
    assert all(p[1:3] == ("CLOSED", 0) for p in candidate[4]["positions"])
    assert all(c[2] == 17 and c[3] == 0 for c in candidate[4]["execution_claims"])
    assert all(a[2] == 17 and a[4] for a in candidate[4]["execution_attempts"])
    assert candidate[1][0].get("positions", 0) > 0  # partial remains active
    print(f"SQLite partial/full: baseline phases={baseline[:3]}, candidate phases={candidate[:3]}")
