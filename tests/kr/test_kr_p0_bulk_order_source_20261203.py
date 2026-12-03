"""P0-E: exact source/epoch broker lookup batch is not a fill shortcut."""
from datetime import date
from pathlib import Path

from trader.kr.reconcile_source_bulk import (
    canonical_order_no, index_scoped_source_rows,
)

DAY = date(2026, 12, 3)


def row(order_id, *, code="000001", side="BUY", odno="123", broker_no=None):
    return {
        "order_id": order_id, "code": code, "side": side,
        "kis_odno": odno, "broker_order_id": broker_no,
    }


def test_one_source_normalizes_native_odnos_and_broker_number_variants():
    rows = [row("durable-1", odno="123", broker_no="0000000123"),
            row("durable-2", code="000002", side="SELL", odno="456")]
    idx = index_scoped_source_rows(rows, trade_date=DAY)
    assert idx[("000001", "BUY", DAY, "0000000123")]["order_id"] == "durable-1"
    assert idx[("000002", "SELL", DAY, "0000000456")]["order_id"] == "durable-2"
    assert canonical_order_no("0000000123") == canonical_order_no("123")


def test_duplicate_durable_source_claim_is_explicitly_ambiguous():
    idx = index_scoped_source_rows(
        [row("first", odno="123"), row("second", odno="0000000123")],
        trade_date=DAY,
    )
    assert ("000001", "BUY", DAY, "0000000123") in idx
    assert idx[("000001", "BUY", DAY, "0000000123")] is None


def test_one_row_with_both_native_id_fields_is_not_false_ambiguity():
    idx = index_scoped_source_rows(
        [row("one", odno="123", broker_no="123")], trade_date=DAY)
    assert idx[("000001", "BUY", DAY, "0000000123")]["order_id"] == "one"


def test_bad_rows_do_not_become_positive_source_proof():
    assert index_scoped_source_rows(
        [{"code": "000001", "side": "BUY", "kis_odno": "123"},
         row("x", code="nope", odno="123"),
         row("y", code="000001", side="OTHER", odno="123"),
         row("z", odno="", broker_no="")],
        trade_date=DAY,
    ) == {}


def test_buy_and_sell_same_native_odn_do_not_cross_claim():
    idx = index_scoped_source_rows(
        [row("buy", odno="123"), row("sell", side="SELL", odno="123")],
        trade_date=DAY,
    )
    assert idx[("000001", "BUY", DAY, "0000000123")]["order_id"] == "buy"
    assert idx[("000001", "SELL", DAY, "0000000123")]["order_id"] == "sell"


def test_authoritative_reconcile_keeps_all_broker_and_owner_checks():
    root = Path(__file__).resolve().parents[2]
    reconciler = (root / "trader" / "reconcile_kis.py").read_text("utf-8")
    repo = (root / "trader" / "db" / "repos.py").read_text("utf-8")
    assert "index_original_orders_for_kr_reconcile" in reconciler
    assert "_bulk_source_index is not None" in reconciler
    assert "if not _bulk_hit:" in reconciler
    assert "KR_RECONCILE_DOUBLE_OWNER_CLAIM_BLOCK" in reconciler
    assert "KR_RECONCILE_SOURCE_LOOKUP_UNVERIFIED" in reconciler
    assert "target_ack is None and _inbox_evidence is None" in reconciler
    begin = repo.index("def index_original_orders_for_kr_reconcile(")
    end = repo.index("def has_blocking_order_today(", begin)
    body = repo[begin:end]
    for required in (
        "schema.portfolio_epochs.c.account_id == account_id",
        "schema.portfolio_epochs.c.trading_epoch_id == trading_epoch_id",
        'schema.portfolio_epochs.c.status == "ACTIVE"',
        "schema.orders.c.trading_epoch_id == trading_epoch_id",
        "schema.orders.c.position_cycle_id.is_not(None)",
        'schema.orders.c.stage != "RECONCILE"',
        ".limit(safe_limit + 1)",
        "fail_open=False",
    ):
        assert required in body
