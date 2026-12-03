"""Safe per-fill idempotence: no write only on byte-for-byte KIS parity."""
from decimal import Decimal
from pathlib import Path
from copy import deepcopy

from trader.kr.cumulative_fill_noop import identical_native_cumulative_fill

UPDATES = (
    "raw_json", "broker_fill_id", "position_cycle_id",
    "portfolio_epoch_id", "fill_meta_json", "entry_reason",
    "entry_style_selected", "entry_decision_family",
    "stop_price_at_entry", "pivot_price_at_entry", "entry_rule_version",
    "qty", "price", "market",
)


def _row():
    return {
        "fill_id": "persisted",
        "order_id": "exact-order", "code": "000001", "side": "BUY",
        "broker_fill_id": "KIS:ORDER:CUMULATIVE",
        "qty": 15, "price": 47805.0, "market": "KOSPI",
        "trading_epoch_id": "current", "portfolio_epoch_id": "portfolio",
        "position_cycle_id": "cycle", "entry_reason": None,
        "entry_style_selected": None, "entry_decision_family": None,
        "stop_price_at_entry": None, "pivot_price_at_entry": None,
        "entry_rule_version": None,
        "raw_json": {"kis_response": {"tot_ccld_qty": "15", "tot_ccld_amt": "717075"}},
        "fill_meta_json": {"evidence_kind": "KIS_ORDER_CUMULATIVE_EXECUTION"},
    }


def _same(old, new):
    return identical_native_cumulative_fill(
        existing=old, incoming=new, update_keys=UPDATES,
        existing_broker_notional=Decimal("717075"),
        incoming_broker_notional=Decimal("717075"),
    )


def test_identical_full_original_broker_evidence_is_noop():
    old = _row()
    assert _same(old, deepcopy(old))
    text_row = dict(old)
    import json
    text_row["raw_json"] = json.dumps(old["raw_json"], sort_keys=True)
    assert _same(text_row, deepcopy(old))


def test_same_quantity_different_broker_amount_is_correction_not_noop():
    old, new = _row(), _row()
    assert not identical_native_cumulative_fill(
        existing=old, incoming=new, update_keys=UPDATES,
        existing_broker_notional=Decimal("717075"),
        incoming_broker_notional=Decimal("717076"),
    )
    new["raw_json"]["kis_response"]["tot_ccld_amt"] = "717076"
    assert not _same(old, new)


def test_new_qty_or_new_price_or_owner_requires_original_atomic_write():
    old = _row()
    for field, changed in [
        ("qty", 16), ("price", 47806.), ("broker_fill_id", "different"),
        ("trading_epoch_id", "old"), ("position_cycle_id", "other"),
        ("order_id", "other"), ("code", "000002"), ("market", "KOSDAQ"),
        ("fill_meta_json", {"correction": "new"}), ("entry_rule_version", "v2"),
    ]:
        new = deepcopy(old)
        new[field] = changed
        assert not _same(old, new), field


def test_missing_original_notional_and_missing_persisted_fields_are_not_noops():
    old = _row()
    new = deepcopy(old)
    assert not identical_native_cumulative_fill(
        existing=old, incoming=new, update_keys=UPDATES,
        existing_broker_notional=None,
        incoming_broker_notional=Decimal("717075"),
    )
    del old["fill_meta_json"]
    assert not _same(old, new)
    assert not _same(_row(), {**new, "order_id": None})


def test_cumulative_noop_is_below_collision_checks_and_only_in_fills_repo():
    repo = (Path(__file__).resolve().parents[2] / "trader/db/repos.py").read_text("utf-8")
    import re
    start = repo.index("    def upsert_fill(")
    # A substring search for four spaces also matches a nested eight-space
    # helper. Match the real class-method indentation at the start of a line.
    next_method = re.search(r"^    def ", repo[start + 8:], flags=re.MULTILINE)
    end = start + 8 + next_method.start() if next_method else len(repo)
    method = repo[start:end]
    assert method.index("KR_FILL_TRADING_EPOCH_COLLISION") < method.index(
        "identical_native_cumulative_fill("
    )
    assert method.index("KR_FILL_POSITION_CYCLE_COLLISION") < method.index(
        "identical_native_cumulative_fill("
    )
    assert "if order_cumulative:" in method
    assert 'claim_skip=0 order_skip=0' in method
