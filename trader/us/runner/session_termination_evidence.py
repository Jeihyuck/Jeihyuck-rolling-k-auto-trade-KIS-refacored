"""Evidence-only scheduled session termination classification.

Never grant order authority, change deadlines or clear protective/reconcile
failure. An explicit early-stop result is distinct from an otherwise failed
session whose actual loop reached its scheduled protection boundary.
"""
from __future__ import annotations
from datetime import datetime


def _aware_time(value):
    try:
        value=datetime.fromisoformat(str(value).replace("Z","+00:00"))
        return value if value.tzinfo is not None and value.utcoffset() is not None else None
    except (TypeError,ValueError,OverflowError):
        return None


def termination_evidence(*, expected, planned_stop, observed_end, original_reason,
                         received_signal, observed_slots, expected_slots, early_breach):
    safe_reasons={"graceful_shutdown","market_skip","max_ticks",
                  "force_now_single_tick","scheduled_end_safe_degraded",
                  "SIGINT","SIGTERM","system_exit","no_tick_executed","tick_timeout"}
    return {"version":1,"real_schedule":expected is True,
            "planned_protection_stop_et":planned_stop,
            "observed_loop_end_et":observed_end,
            "pre_coverage_end_reason":(original_reason if original_reason in safe_reasons
                                       else "OTHER_UNVERIFIED"),
            "received_signal":received_signal or "",
            "observed_regular_slots":observed_slots,"expected_regular_slots":expected_slots,
            "explicit_early_breach":early_breach is True}


def classify_schedule_end(row):
    """Return explicit EARLY / BOUNDARY_REACHED / UNVERIFIED, or no reported failure.

    Any FAILED_* outcome is still a report failure. Only direct schedule
    evidence may attach an early-termination reason; missing/ambiguous data
    remains a failure, not proof of an early end or successful protection.
    """
    if not isinstance(row,dict):
        return "NO_REPORTED_FAILURE"
    statuses={str(row.get(k) or "").upper() for k in ("liveness_status","final_status","status")}
    explicitly_early=(
        "FAILED_EARLY_TERMINATION" in statuses
        or row.get("surface_reason")=="early_termination_min_ticks_not_met"
        or row.get("reason")=="scheduled_session_coverage_unverified"
    )
    if not explicitly_early and not any(s.startswith("FAILED") for s in statuses):
        return "NO_REPORTED_FAILURE"
    proof=row.get("schedule_termination_evidence")
    if not isinstance(proof,dict) or proof.get("version")!=1 or proof.get("real_schedule") is not True:
        return "REPORTED_EARLY" if explicitly_early else "UNVERIFIED"
    planned=_aware_time(proof.get("planned_protection_stop_et"))
    ended=_aware_time(proof.get("observed_loop_end_et"))
    if planned is None or ended is None:
        return "REPORTED_EARLY" if explicitly_early else "UNVERIFIED"
    if ended<planned:
        return "CONFIRMED_EARLY"
    if explicitly_early or proof.get("explicit_early_breach") is True:
        # Existing slot-coverage failure remains fatal, but reaching the
        # observed wall boundary is not a physical early termination.
        return "SLOT_COVERAGE_BREACH_AT_BOUNDARY"
    observed,expected=proof.get("observed_regular_slots"),proof.get("expected_regular_slots")
    if (type(observed) is int and type(expected) is int and 0<expected<=observed
            and proof.get("pre_coverage_end_reason")=="graceful_shutdown"
            and proof.get("received_signal")==""
            and proof.get("explicit_early_breach") is False):
        return "BOUNDARY_REACHED"
    return "UNVERIFIED"
