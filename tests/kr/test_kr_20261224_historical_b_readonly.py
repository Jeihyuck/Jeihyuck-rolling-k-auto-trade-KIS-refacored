"""Synthetic witness only, no DB or KIS I/O. Not an operational recovery."""
from datetime import date, datetime, timezone

from trader.kr.cross_day_sell_auto_reconcile import classify_pending_historical_sells


def _row(**changes):
    row = {"order_id":"fixture", "env":"practice", "strategy":"pb1_pullback_close",
           "side":"SELL", "code":"011200", "qty":53,
           "status":"UNRESOLVED_ACK", "kis_odno":None, "broker_order_id":None,
           "trading_epoch_id":"epoch", "portfolio_epoch_id":"portfolio",
           "position_cycle_id":"cycle", "submitted_at":datetime(2026,12,15,0,33,tzinfo=timezone.utc)}
    return {**row, **changes}


def _select(rows):
    return classify_pending_historical_sells(rows, today=date(2026,12,24), epoch_id="epoch")


def test_hmm_missing_ack_is_not_recoverable_from_holdings():
    order = _row(current_holding_qty=54)
    ready, blocked = _select([order])
    assert not ready
    assert blocked == [{"order_id":"fixture","reason":"ORIGINAL_SELL_IDENTITY_OR_QTY_INVALID"}]
    assert order["qty"] == 53 and order["status"] == "UNRESOLVED_ACK"


def test_local_expiry_and_error_are_excluded_from_existing_automatic_queue():
    # This is a queue-coverage observation, not proof of no execution.
    # Such orders require an independent read-only audit, not blind replay.
    for status in ("EXPIRED", "ERROR"):
        order = _row(status=status)
        assert _select([order]) == ([], [])
        acknowledged = _row(status=status,kis_odno="0000000042")
        assert _select([acknowledged]) == ([], [])
        assert acknowledged["status"] == status


def test_completed_mico_not_queued_by_historical_selector():
    order = _row(order_id="mico-close-synthetic",code="151860",qty=80,status="FILLED",
                 kis_odno="0000000043", _economic_repair_required=False,
                 reconciled_qty=80)
    assert _select([order]) == ([],[])
    assert order["reconciled_qty"] == 80
