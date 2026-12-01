"""KR416 DB trace audit keeps broker original inquiry as mandatory external proof."""
from scripts.kr416_trace_audit_readonly import classify_db_lifecycle, verify_original_kis_record


def order(status="FILLED"):
    return {
        "order_id": "id-1", "client_order_key": "key-1",
        "kis_odno": "00009999", "code": "000006", "side": "BUY",
        "status": status, "qty": 3,
        "request_json": {
            "kr416_wake_hint": {
                "code": "000006", "bar_ts": "2026-12-01T09:30:00+09:00",
                "trade_date": "2026-12-01",
                "tier": "WARM", "link_type": "WAKE_HINT_NOT_CAUSAL_PROOF",
                "is_order_authorization": False,
            },
        },
    }


def fill(qty=3, **kw):
    return {"order_id": "id-1", "kis_odno": "00009999", "code": "000006",
            "side": "BUY", "qty": qty, **kw}


def test_full_db_fill_still_requires_original_kis_read_only_proof():
    observed = classify_db_lifecycle(order(), [fill(1), fill(2)])
    assert observed["status"] == "DB_FILLED_BROKER_ORIGINAL_UNVERIFIED"
    assert observed["db_filled_qty"] == 3 and observed["fill_rows"] == 2
    assert observed["broker_original_verified"] is False


def test_status_filled_with_missing_fill_is_evidence_mismatch():
    observed = classify_db_lifecycle(order(), [])
    assert observed["status"] == "IMPLEMENTATION_EVIDENCE_MISMATCH"


def test_same_symbol_but_wrong_kis_order_or_side_cannot_claim_fill():
    wrong = fill()
    wrong["kis_odno"] = "99999999"
    observed = classify_db_lifecycle(order(), [wrong])
    assert observed["status"] == "IMPLEMENTATION_EVIDENCE_MISMATCH"
    assert observed["conflicting_fill_rows"] == 1


def test_order_trace_without_hint_does_not_claim_provenance():
    row = order()
    row["request_json"] = {}
    assert classify_db_lifecycle(row, [fill()])["status"] == "NO_NATIVE_MINUTE_TRACE"


def test_unfilled_ack_is_not_broker_fill():
    result = classify_db_lifecycle(order(status="ACKED"), [])
    assert result["status"] == "ACK_PENDING_FILL"
    assert result["db_filled_qty"] == 0


def test_partial_fill_must_not_be_reported_as_fully_filled():
    result = classify_db_lifecycle(order(status="PARTIAL_FILLED"), [fill(1)])
    assert result["status"] == "DB_PARTIAL_FILL_BROKER_ORIGINAL_UNVERIFIED"
    assert result["db_filled_qty"] == 1 and result["ordered_qty"] == 3
    assert result["broker_original_verified"] is False


def test_invalid_fill_quantity_and_missing_intent_key_are_mismatches():
    assert classify_db_lifecycle(order(), [fill(4), fill(-1)])["status"] == "IMPLEMENTATION_EVIDENCE_MISMATCH"
    assert classify_db_lifecycle(order(), [fill("bad")])["status"] == "IMPLEMENTATION_EVIDENCE_MISMATCH"
    assert classify_db_lifecycle({**order(), "client_order_key": ""}, [fill()])["status"] == "IMPLEMENTATION_EVIDENCE_MISMATCH"


def test_accepted_without_fill_is_pending_not_completed():
    assert classify_db_lifecycle(order(status="ACCEPTED"), [])["status"] == "ACK_PENDING_FILL"


def test_original_kis_exact_order_code_buy_and_quantity():
    record = classify_db_lifecycle(order(), [fill(3)])
    original = [{"ord_dt": "20261201", "odno": "00009999", "pdno": "000006",
                 "sll_buy_dvsn_cd": "02", "tot_ccld_qty": "3"}]
    ok = verify_original_kis_record(record, original)
    assert ok["broker_original_verified"] is True
    assert ok["kis_original_filled_qty"] == 3
    assert verify_original_kis_record(record, [
        {"ord_dt": "20261201", "odno": "00009999", "pdno": "000006",
         "sll_buy_dvsn_cd": "01", "tot_ccld_qty": "3"},
    ])["broker_original_verified"] is False
    assert verify_original_kis_record(record, [
        {"ord_dt": "20261201", "odno": "00009999", "pdno": "000007",
         "sll_buy_dvsn_cd": "02", "tot_ccld_qty": "3"},
    ])["broker_original_verified"] is False
    assert verify_original_kis_record(record, [
        {"ord_dt": "20261201", "odno": "00009999", "pdno": "000006",
         "sll_buy_dvsn_cd": "02", "tot_ccld_qty": "2"},
    ])["broker_original_verified"] is False


def test_original_kis_order_number_reuse_wrong_day_and_excess_quantity_rejected():
    record = classify_db_lifecycle(order(), [fill(3)])
    original = {"ord_dt": "20261201", "odno": "00009999", "pdno": "000006",
                "sll_buy_dvsn_cd": "02", "tot_ccld_qty": "3"}
    for override in ({"ord_dt": "20261130"}, {"ord_dt": ""},
                     {"tot_ccld_qty": "4"}, {"tot_ccld_qty": "-1"}):
        assert verify_original_kis_record(record, [
            {**original, **override},
        ])["broker_original_verified"] is False
    assert verify_original_kis_record(record, [original, original])[
        "broker_original_verified"] is True
    partial = {**original, "tot_ccld_qty": "2"}
    assert verify_original_kis_record(record, [partial, partial])[
        "broker_original_verified"] is False
    missing_cumulative = {k: v for k, v in original.items() if k != "tot_ccld_qty"}
    missing_cumulative["ccld_qty"] = "3"
    assert verify_original_kis_record(record, [missing_cumulative])[
        "broker_original_verified"] is False


def test_trace_day_must_match_native_bar_day():
    record = classify_db_lifecycle(order(), [fill(3)])
    original = {"ord_dt": "20261201", "odno": "00009999", "pdno": "000006",
                "sll_buy_dvsn_cd": "02", "tot_ccld_qty": "3"}
    for trace_date in ("20261130", None):
        assert verify_original_kis_record(
            {**record, "trade_date": trace_date}, [original],
        )["broker_original_verified"] is False


def test_unverified_practice_scope_rejected(monkeypatch):
    import pytest
    from scripts import kr416_trace_audit_readonly as audit
    monkeypatch.setattr(audit, "get_account_key", lambda **kw: "practice:unknown:01")
    with pytest.raises(RuntimeError, match="ACCOUNT_SCOPE_UNVERIFIED"):
        audit._practice_scope()


def test_partial_original_kis_proof_never_claims_full_fill():
    record = classify_db_lifecycle(order(status="PARTIAL_FILLED"), [fill(1)])
    original = {"ord_dt": "20261201", "odno": "00009999", "pdno": "000006",
                "sll_buy_dvsn_cd": "02", "tot_ccld_qty": "1"}
    partial = verify_original_kis_record(record, [original, original])
    assert partial["broker_partial_verified"] is True
    assert partial["broker_original_verified"] is False
    assert partial["broker_proof_status"] == "KIS_ORIGINAL_PARTIAL_MATCHED"
    assert partial["kis_original_filled_qty"] == 1
    assert verify_original_kis_record(record, [
        {**original, "tot_ccld_qty": "3"}])["broker_partial_verified"] is False
    assert verify_original_kis_record(record, [
        {**original, "tot_ccld_qty": "2"}])["broker_partial_verified"] is False


def test_canonical_trace_without_wake_and_order_state_requires_original_fill():
    from scripts.kr416_trace_audit_readonly import lifecycle_state
    row = order()
    row["request_json"] = {"kr416_canonical_ready": {
        "version": "kr416_canonical_ready_v1", "state": "READY",
        "source": "CANONICAL_PRE_SUBMIT", "code": "000006",
        "bar_ts": "2026-12-01T09:30:00+09:00", "trade_date": "2026-12-01",
        "decision_at": "2026-12-01T09:31:00+09:00", "is_order_authorization": False}}
    observed = classify_db_lifecycle(row, [fill(3)])
    assert observed["trace_source"] == "CANONICAL_PRE_SUBMIT"
    assert lifecycle_state(observed) == "ORDER_PENDING"
    original = {"ord_dt": "20261201", "odno": "00009999", "pdno": "000006",
                "sll_buy_dvsn_cd": "02", "tot_ccld_qty": "3"}
    assert lifecycle_state(verify_original_kis_record(observed, [original])) == "FILLED"
    assert lifecycle_state(verify_original_kis_record(observed, [])) == "ORDER_PENDING"
    assert lifecycle_state(classify_db_lifecycle(row, [])) == "DATA_WAIT"
    assert lifecycle_state(classify_db_lifecycle(order("ACKED"), [])) == "ORDER_PENDING"


def test_locked_symbol_projection_never_downgrades_pending_or_filled():
    from datetime import datetime
    from trader.kr.opening_bar_contract import KST
    from scripts.kr416_trace_audit_readonly import project_locked_symbols
    lock = {"state": "PREP_COLLECTION_ACTIVE", "epoch": "e1",
            "hot": ["000006", "000007"], "warm": ["000008", "000009"]}
    now = datetime(2026, 12, 1, 10, 0, tzinfo=KST)
    records = [
        {"code": "000006", "trading_epoch_id": "e1",
         "status": "DB_FILLED_BROKER_ORIGINAL_UNVERIFIED", "broker_original_verified": True},
        {"code": "000007", "trading_epoch_id": "e1", "status": "ACK_PENDING_FILL"},
        {"code": "000008", "trading_epoch_id": "old",
         "status": "DB_FILLED_BROKER_ORIGINAL_UNVERIFIED", "broker_original_verified": True},
    ]
    events = [{"code": code, "tier": tier, "is_order_authorization": False}
              for code, tier in [("000006", "HOT"), ("000007", "HOT"), ("000008", "WARM")]]
    states = project_locked_symbols(lock=lock, now=now, events=events, records=records,
                                   untraced=[{"code": "000009", "trading_epoch_id": "e1"}])
    assert [(r["code"], r["state"]) for r in states] == [
        ("000006", "FILLED"), ("000007", "ORDER_PENDING"),
        ("000008", "PRICE_WAIT"), ("000009", "DATA_WAIT")]
    assert all(r["is_order_authorization"] is False for r in states)
    for hour, minute, state in [(8, 55, "LOCKED"), (9, 10, "COLLECTING"), (9, 31, "DATA_WAIT")]:
        rows = project_locked_symbols(lock=lock, now=now.replace(hour=hour, minute=minute),
                                      events=[], records=[], untraced=[])
        assert all(r["state"] == state for r in rows)
