"""P06: exact 2026-12-01 pre-HTTP TP1 Stage4 replay race.

No KIS HTTP. Strict rules permit only same Attempt's zero-quantity,
zero-broker-number Stage4 READ-ONLY NO_MATCH diagnostics. An ambiguous
broker outcome, foreign Attempt or actual fill continues to fence.
"""
import pytest
from trader.us.db.repos import _tp_journal_exact_pre_http_attempt


ATTEMPT = "us421-original-attempt-proof"


def _event(kind, *, attempt=ATTEMPT, status=None,
           broker_no=None, qty=0):
    return {
        "event_type": kind,
        "submit_attempt_id": attempt,
        "raw_broker_order_no": broker_no,
        "canonical_broker_order_no": broker_no,
        "cumulative_filled_qty": qty,
        "payload": {"broker_status": status} if status is not None else {},
    }


def _original_same_attempt_no_match_chain():
    return [
        _event("BROKER_CLAIM_PREPARED"),
        _event("BROKER_SUBMIT_STARTED"),
        _event("JOURNAL_REPLAY_STARTED"),
        _event("JOURNAL_REPLAY_UNRESOLVED", status="NO_MATCH"),
    ]


def test_original_tp_stage4_no_match_does_not_claim_false_broker_submit():
    events = _original_same_attempt_no_match_chain()
    assert _tp_journal_exact_pre_http_attempt(events, attempt_id=ATTEMPT)


@pytest.mark.parametrize("mutant", [
    _event("JOURNAL_REPLAY_UNRESOLVED", status="UNKNOWN"),
    _event("JOURNAL_REPLAY_UNRESOLVED", status="TEMP_ERROR"),
    _event("JOURNAL_REPLAY_UNRESOLVED", status="FILLED"),
    _event("JOURNAL_REPLAY_STARTED", status="ACK"),
    _event("BROKER_ACK_RECEIVED"),
    _event("ORDER_FILLED", qty=1),
    _event("BROKER_SUBMIT_ABORTED_PRE_IO"),
    _event("JOURNAL_REPLAY_UNRESOLVED", attempt="other-attempt", status="NO_MATCH"),
    _event("JOURNAL_REPLAY_UNRESOLVED", status="NO_MATCH", broker_no="123456"),
    _event("JOURNAL_REPLAY_UNRESOLVED", status="NO_MATCH", qty=1),
])
def test_broker_uncertainty_fill_foreign_attempt_or_abort_stays_fenced(mutant):
    events = _original_same_attempt_no_match_chain() + [mutant]
    assert not _tp_journal_exact_pre_http_attempt(events, attempt_id=ATTEMPT)


def test_no_current_submit_started_never_authorizes_tp():
    events = [
        _event("BROKER_CLAIM_PREPARED"),
        _event("JOURNAL_REPLAY_STARTED"),
        _event("JOURNAL_REPLAY_UNRESOLVED", status="NO_MATCH"),
    ]
    assert not _tp_journal_exact_pre_http_attempt(events, attempt_id=ATTEMPT)
    assert not _tp_journal_exact_pre_http_attempt([], attempt_id=ATTEMPT)
    assert not _tp_journal_exact_pre_http_attempt(
        _original_same_attempt_no_match_chain(), attempt_id=""
    )
