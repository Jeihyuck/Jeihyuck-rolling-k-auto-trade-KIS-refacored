"""Guard the KR practice native CCLD partial-sale replay against recursive audit writes."""
from copy import deepcopy
from datetime import date, datetime
from zoneinfo import ZoneInfo

import pytest
import sqlalchemy as sa

import trader.reconcile_kis as reconcile
from tests.kr.test_kr_20261006_execution_convergence import _db
from tests.kr.test_kr_pr249_kis_stub_end_to_end import KISDailyReplay, _accepted_sell
from trader.db.schema import schema_for_engine
from trader.kr.reconcile_order_noop import same_partial_sell_update, same_replayed_native_partial_sell
from trader.run_context import RunContext


def test_native_eleven_observations_preserve_partial_order_and_keep_new_fill_path(monkeypatch):
    engine = _db()
    schema = schema_for_engine(engine)
    rows = []
    for i in range(10):
        code, odno = f"{251970 + i:06}", f"{40226 + i:010}"
        _accepted_sell(
            engine, code=code, ordered_qty=17, pre_qty=17,
            avg_price=68400, odno=odno, order_key=f"cc-v4-partial-{i}",
        )
        rows.append({
            "pdno": code, "sll_buy_dvsn_cd": "01", "ord_qty": "17", "tot_ccld_qty": "10",
            "tot_ccld_amt": "685000", "avg_prvs": "68500", "odno": odno, "ord_dt": "20261022",
            "ord_tmd": "151810", "ord_stat_cd": "PARTIAL_FILLED", "market": "J", "cncl_yn": "N",
        })

    class KIS(KISDailyReplay):
        def inquire_daily_ccld(self, **kwargs):
            result = super().inquire_daily_ccld(**kwargs)
            return {**result, "output1": deepcopy([*rows, rows[-1]])}

    # The older isolated harness cannot verify account-wide operational health;
    # all order identity, fill, claim attempt and position writes are real.
    monkeypatch.setattr(reconcile, "_execution_claim_integrity_reason", lambda *args, **kwargs: None)
    ctx = RunContext(run_id=None, env="practice", strategy="pb1_pullback_close",
                     started_at=datetime(2026, 10, 22, 15, 18, tzinfo=ZoneInfo("Asia/Seoul")),
                     dry_run=True)

    def run():
        return reconcile.reconcile_today(
            engine=engine, kis=KIS(rows[0]), ctx=ctx, trade_date=date(2026, 10, 22),
        )

    def read(table):
        with engine.connect() as conn:
            return {r["code"]: dict(r) for r in conn.execute(sa.select(table)).mappings()}

    assert run()["ok"]
    old_orders = read(schema.orders)
    assert all(r["request_json"]["_reconcile_observation"]["kis_row"]["odno"]
               == r["kis_odno"] for r in old_orders.values())
    old_positions = read(schema.positions)
    old_fills = read(schema.fills)
    writes = {"orders": 0, "positions": 0}

    @sa.event.listens_for(engine, "before_cursor_execute")
    def track(conn, cursor, stmt, params, ctx, many):
        for table in writes:
            if stmt.lower().lstrip().startswith(f"update {table} "):
                writes[table] += 1

    for _ in range(3):
        result = run()
        assert result["ok"] and result["fills"] == 0
    assert writes == {"orders": 0, "positions": 33}
    assert read(schema.orders) == old_orders
    assert read(schema.fills) == old_fills
    assert {c: (p["qty"], p["realized_pnl"], p["position_meta"])
            for c, p in read(schema.positions).items()} == {
        c: (p["qty"], p["realized_pnl"], p["position_meta"]) for c, p in old_positions.items()
    }

    # A changed cumulative quantity/notional and full terminal status must
    # use normal settlement. Existing immutable request provenance survives.
    code = rows[0]["pdno"]
    rows[0].update(tot_ccld_qty="17", tot_ccld_amt="1164500", ord_stat_cd="FILLED")
    result = run()
    assert result["ok"] and writes["orders"] > 0
    order = read(schema.orders)[code]
    pos = read(schema.positions)[code]
    assert order["status"] == "FILLED"
    assert order["response_json"]["confirmed_fill_qty"] == 17
    assert order["request_json"]["position_lifecycle_id"] == old_orders[code]["request_json"]["position_lifecycle_id"]
    assert pos["qty"] == 0 and pos["status"] == "CLOSED"


@pytest.mark.parametrize("field", ["request", "response", "status", "epoch", "unknown_ack"])
def test_only_exact_priced_reobservation_can_be_a_noop(field):
    stamp = datetime(2026, 10, 22, 6, 18, tzinfo=ZoneInfo("UTC"))
    prior = {"kis_row": {"odno": "123"}, "position_lifecycle_id": "c",
             "_reconcile_observation": {"old_audit": True}}
    request = {"kis_row": {"odno": "123"}, "position_lifecycle_id": "c",
               "_reconcile_observation": deepcopy(prior)}
    response = {"broker_cumulative_evidence_type": "KIS_ORDER_CUMULATIVE_EXECUTION",
                "source_order_id": "o", "source_client_order_key": "k",
                "confirmed_fill_qty": 10, "confirmed_fill_notional": 1000,
                "confirmed_fill_price": 100, "applied_broker_fill_ids": ["x"]}
    previous = {"request_json": {"_reconcile_observation": prior}, "response_json": response,
                "status": "PARTIAL_FILLED", "qty": 17, "order_id": "o",
                "client_order_key": "k", "broker_order_id": "123", "kis_odno": "123",
                "submitted_at": stamp, "acked_at": stamp}
    assert same_replayed_native_partial_sell(persisted=previous, request=request, response=response, qty=17)
    if field == "status":
        previous["status"] = "CANCELLED"
    elif field == "unknown_ack":
        previous["status"] = "UNRESOLVED_ACK"
    elif field == "epoch":
        request["position_lifecycle_id"] = "other"
    elif field == "response":
        response = {**response, "confirmed_fill_notional": 1010}
    else:
        request["kis_row"]["other"] = "updated"
    assert not same_replayed_native_partial_sell(persisted=previous, request=request, response=response, qty=17)
    # A note added after the initial match (e.g. orphan-run provenance) is
    # still an order UPDATE, even if no economic difference was detected.
    assert not same_partial_sell_update(
        persisted=previous,
        incoming={**previous, "response_json": {**response, "reconcile_run_id_action": "NULL_RUN_ID"}},
    )
