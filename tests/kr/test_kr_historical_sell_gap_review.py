import json

import pytest

from scripts.kr_historical_sell_gap_review import read_close_result, review_close_result


def _row(**changes):
    return {"order_id": "mock-private-original-id", "code": "011200",
            "order_status": "UNRESOLVED_ACK", "source_order_day": "2026-12-15",
            "requested_sell_qty": 53, "durable_priced_sell_qty": 0,
            "broker_confirmed_nonexecution_qty": 0, "kis_odno": None,
            "db_position_closed": False, "recovery_owner": "PB1", **changes}


def _result(*rows, **changes):
    return {"close_remaining_gaps": list(rows), "close_remaining_gap_count": len(rows),
            "close_audit_verified": True, "day_close_verified": False, **changes}


@pytest.mark.parametrize("status", ["EXPIRED", "ERROR", "UNRESOLVED_ACK"])
def test_local_status_and_closed_position_never_prove_settlement(status):
    result = review_close_result(_result(_row(order_status=status, db_position_closed=True)))
    assert result["classification_counts"]["EVIDENCE_INSUFFICIENT"] == 1
    assert result["close_audit_execution_verified"] is True
    assert result["settlement_reverified"] is False
    assert result["recovery_authorized"] is False
    assert result["cases"][0]["proposed_change"] is None


@pytest.mark.parametrize("durable,nonexecution", [(53,0),(0,53),(20,33),(54,0)])
def test_archive_aggregate_even_if_complete_is_not_original_proof(durable,nonexecution):
    res = review_close_result(_result(_row(kis_odno="0000000042",
        durable_priced_sell_qty=durable,broker_confirmed_nonexecution_qty=nonexecution)))
    assert res["classification_counts"]["EVIDENCE_INSUFFICIENT"] == 1
    assert all(n == 0 for k,n in res["classification_counts"].items() if k != "EVIDENCE_INSUFFICIENT")


def test_40_gap_inventory_and_no_sensitive_order_ids(tmp_path):
    rows = [_row(order_id=f"private-{n}",order_status="EXPIRED",code="035760",
                db_position_closed=True) for n in range(37)]
    rows += [_row(order_id="private-a",order_status="ERROR"),
             _row(order_id="private-b",order_status="ERROR"),_row()]
    source=tmp_path/"close.log"
    source.write_text("other log\n[KR_CROSS_DAY_SELL][RESULT] "+json.dumps(_result(*rows)))
    report = review_close_result(read_close_result(source))
    assert report["archive_gap_count"] == 40
    assert report["status_counts"] == {"EXPIRED":37,"ERROR":2,"UNRESOLVED_ACK":1}
    assert report["classification_counts"]["EVIDENCE_INSUFFICIENT"] == 40
    assert "private-" not in json.dumps(report)
    assert report["cases"][-1]["requested_qty"] == 53
    assert report["cases"][-1]["archive_row_number"] == 40


@pytest.mark.parametrize("result", [_result(_row(),_row()),_result(_row(),close_remaining_gap_count=2),
    _result({"code":"011200"}),_result("malformed")])
def test_duplicate_or_incomplete_population_fails_closed(result):
    with pytest.raises(ValueError):
        review_close_result(result)


def test_multiple_result_markers_are_ambiguous(tmp_path):
    path=tmp_path/"close.log"
    line="[KR_CROSS_DAY_SELL][RESULT] "+json.dumps(_result(_row()))
    path.write_text(line+"\n"+line)
    with pytest.raises(ValueError, match="NOT_UNIQUE"):
        read_close_result(path)


def test_bad_quantity_not_silently_zeroed():
    result=review_close_result(_result(_row(requested_sell_qty=53.5)))
    assert result["cases"][0]["requested_qty"] is None
    assert "ARCHIVED_QUANTITY_INVALID" in result["cases"][0]["reasons"]
