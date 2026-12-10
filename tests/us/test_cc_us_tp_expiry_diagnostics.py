from concurrent.futures import ThreadPoolExecutor
import hashlib
import logging
import math
import pytest
from trader.us.execution import order_router as router

def quote(ts,last="10.5"):
    return {"_quote_quality":"FRESH","_quote_source":"KIS_LIVE","_quote_asof_epoch":ts,
            "output":{"last":last}}

def intent():
    return {"limit_price":"10.5","meta":{"broker_avg_price":"10","tp_threshold_fraction":".03"}}

@pytest.mark.parametrize("ts,clock_class",[(94.75,"OLDER_THAN_BUDGET"),(100.1,"QUOTE_AHEAD_OF_CLOCK"),(math.nan,"NONFINITE")])
def test_same_abort_distinct_allowlisted_evidence(caplog,ts,clock_class):
    with caplog.at_level(logging.INFO):
        original=router._tp_live_quote_threshold_proven(intent(),quote(ts),now_epoch=100)
        tagged=router._tp_live_quote_threshold_proven(intent(),quote(ts),now_epoch=100,diagnostic_phase="WIRE")
    assert original==tagged==(False,"US_TP_LIVE_QUOTE_EXPIRED")
    messages=[r.getMessage() for r in caplog.records if "[US_TP_QUOTE_EXPIRY]" in r.getMessage()]
    assert messages==[f"[US_TP_QUOTE_EXPIRY] phase=WIRE clock_class={clock_class} attempt_ref=UNAVAILABLE"]

def test_fresh_boundary_still_allowed_and_no_unapproved_tag(caplog):
    with caplog.at_level(logging.INFO):
        assert router._tp_live_quote_threshold_proven(intent(),quote(95),now_epoch=100,diagnostic_phase="WIRE")[0]
        assert not router._tp_live_quote_threshold_proven(intent(),quote(87),now_epoch=100,diagnostic_phase="raw-hint")[0]
    assert not any("[US_TP_QUOTE_EXPIRY]" in r.getMessage() for r in caplog.records)

def test_logging_failure_cannot_change_reason(monkeypatch):
    def broken(*_,**__): raise RuntimeError("simulated logging outage")
    monkeypatch.setattr(router.logger,"info",broken)
    assert router._tp_live_quote_threshold_proven(intent(),quote(94),now_epoch=100,diagnostic_phase="AFTER_SUBMIT")==(
        False,"US_TP_LIVE_QUOTE_EXPIRED")


def test_interleaved_attempts_have_distinct_refs_without_raw_inputs(caplog):
    caplog.set_level(logging.INFO)
    def emit(symbol, attempt, phase):
        test_intent = dict(intent(), symbol=symbol, submit_attempt_id=attempt,
                           client_order_key="raw-order-key-not-for-log")
        return router._tp_live_quote_threshold_proven(
            test_intent, quote(93), now_epoch=100, diagnostic_phase=phase,
        )

    attempts = {
        "CME": "offline-attempt-one",
        "ICE": "offline-attempt-two",
        "U": "offline-attempt-three",
    }
    with ThreadPoolExecutor(max_workers=3) as executor:
        futures = [
            executor.submit(emit, symbol, attempt, phase)
            for phase in ("AFTER_SUBMIT", "LATE_READ_RETURNED")
            for symbol, attempt in attempts.items()
        ]
    assert all(future.result() == (False, "US_TP_LIVE_QUOTE_EXPIRED") for future in futures)
    events = [r.getMessage() for r in caplog.records if "[US_TP_QUOTE_EXPIRY]" in r.getMessage()]
    assert len(events) == 6
    for attempt in attempts.values():
        ref = hashlib.sha256(f"us-tp-expiry:{attempt}".encode()).hexdigest()[:24]
        phases = {line.split("phase=")[1].split()[0] for line in events if line.endswith(ref)}
        assert phases == {"AFTER_SUBMIT", "LATE_READ_RETURNED"}
        assert not any(attempt in line or "raw-order-key-not-for-log" in line for line in events)
