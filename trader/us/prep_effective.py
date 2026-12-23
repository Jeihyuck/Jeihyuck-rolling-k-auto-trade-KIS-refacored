"""Canonical helpers for deciding whether a US PREP result is operationally usable.

Entry quality and session/exit liveness are intentionally separate.  A PREP that
completed successfully but blocks new BUYs (cluster cap, underfill, risk/data
quality) is still an effective same-day contract and must not be overwritten by
recovery with a newer STARTED row.
"""
from __future__ import annotations

from collections.abc import Sequence
from typing import Any


# These are completed PREP states, not permission to open new BUYs.  Do not
# accept arbitrary *_BLOCKED states: a system or provider failure must remain
# ineligible for reuse even if its label contains ENTRY_BLOCKED.
_EXIT_ONLY_COMPLETE_STATUSES = frozenset({
    "RISK_OFF_ENTRY_BLOCKED",
    "DEFENSE_CRASH_ENTRY_BLOCKED",
})


def is_effective_prep_status(status: object) -> bool:
    """Recognize completion independently of the new-entry policy."""
    text = str(status or "").strip().upper()
    return (
        text in {"OK", "OK_WITH_WARNINGS"}
        or text.startswith("OK_WITH_WARNINGS_")
        or text in _EXIT_ONLY_COMPLETE_STATUSES
    )


def locked_rows_match_prep_run(
    prep: dict[str, Any] | None,
    rows: Sequence[Any] | None,
) -> bool:
    """Bind the DB locked watchlist to the PREP run that claims completion.

    Same-day rows from an older PREP must never validate a newer completed PREP.
    Every locked row is therefore required to carry the exact completed run_id.
    Missing/blank run ids fail closed.
    """
    if not isinstance(prep, dict):
        return False
    expected_run_id = str(prep.get("run_id") or "").strip()
    if not expected_run_id or not rows:
        return False
    for row in rows:
        if not isinstance(row, dict):
            return False
        if str(row.get("run_id") or "").strip() != expected_run_id:
            return False
    return True




def db_prep_entry_permission(status: object, result: dict[str, Any] | None) -> tuple[bool, str]:
    """A completed PREP is not automatically a BUY-authorizing PREP.

    The exit/close liveness contract may be valid while new entries remain
    prohibited. Never equate trade_can_proceed=1 to entry_can_proceed=1.
    """
    data = result if isinstance(result, dict) else {}
    normalized = str(status or "").strip().upper()
    if normalized not in {"OK", "OK_WITH_WARNINGS"} and not normalized.startswith("OK_WITH_WARNINGS_"):
        return False, "prep_completion_not_entry_eligible"
    for key in ("entry_can_proceed", "exit_can_proceed", "trade_can_proceed",
                "final30_trade_ready", "contract_ok", "allow_new_buy"):
        value = data.get(key)
        if value not in (1, True, "1", "true", "True"):
            return False, f"db_entry_contract_{key}_not_proven"
    if (data.get("contract_version") != "us_sector_rotation_v3"
            or data.get("market_regime_version") != "us_leading_regime_v1"):
        return False, "db_entry_contract_version_unverified"
    if data.get("force_entry_block") in (1, True, "1", "true", "True"):
        return False, "db_entry_force_block"
    if str(data.get("trade_block_reason") or "ok").lower() not in {
        "ok", "ok_crash_rebound_limited",
    }:
        return False, "db_entry_trade_block_reason"
    return True, "ok_db_entry_contract_verified"


def resolve_session_prep_cache(
    latest_attempt: dict[str, Any] | None,
    completed_candidate: dict[str, Any] | None,
    locked_rows: Sequence[Any] | None,
) -> tuple[dict[str, Any], str]:
    """Choose only a completed, exact-run cache for order-capable Tick children.

    Do not turn STARTED into OK or silently borrow rows from another PREP.
    This function is data selection only: session/preflight permission remains
    independently authoritative, including code SHA and EXIT_ONLY markers.
    """
    latest = dict(latest_attempt or {})
    if is_effective_prep_status(latest.get("status")):
        return latest, "latest_effective"
    completed = dict(completed_candidate or {})
    if (is_effective_prep_status(completed.get("status"))
            and completed.get("finished_at") is not None
            and locked_rows_match_prep_run(completed, locked_rows)):
        return completed, "completed_same_run_proven"
    return latest, "unverified_incomplete"



def authorize_recovered_prep_guard(
    *,
    candidate: dict[str, Any] | None,
    locked_rows: Sequence[Any] | None,
    fresh_guard: dict[str, Any] | None,
    trade_date: str,
    current_revision: str,
    manifest_revision_verified: bool,
) -> tuple[bool, str]:
    """Never promote a cached PREP without a newly proven session guard.

    An old STARTED cache, valid EXIT_ONLY record, mismatched selected watchlist,
    unpinned code or preflight marker must never authorize a new BUY.
    """
    prep = candidate if isinstance(candidate, dict) else {}
    guard = fresh_guard if isinstance(fresh_guard, dict) else {}
    if not manifest_revision_verified or not current_revision or current_revision == "unknown":
        return False, "run_manifest_revision_unverified"
    if str(prep.get("trade_date") or trade_date) != trade_date:
        return False, "recovery_prep_trade_date_mismatch"
    if not is_effective_prep_status(prep.get("status")):
        return False, "recovery_prep_not_completed"
    if not locked_rows_match_prep_run(prep, locked_rows):
        return False, "recovery_prep_watchlist_identity_unverified"
    data = prep.get("result") if isinstance(prep.get("result"), dict) else {}
    allowed, reason = db_prep_entry_permission(prep.get("status"), data)
    if not allowed:
        return False, reason
    if guard.get("ok") is not True or guard.get("entry_can_proceed") is not True:
        return False, "recovery_fresh_guard_not_entry_authorized"
    if str(guard.get("guard_state") or "").upper() != "PREP_OK":
        return False, "recovery_guard_state_not_prep_ok"
    if not bool(guard.get("exit_can_proceed", False)):
        return False, "recovery_exit_liveness_unverified"
    if bool(guard.get("version_mismatch") or guard.get("run_revision_mismatch")):
        return False, "recovery_run_revision_mismatch"
    if str(data.get("run_revision") or data.get("git_commit_sha") or "") != current_revision:
        return False, "recovery_candidate_revision_mismatch"
    guard_contract = guard.get("contract") if isinstance(guard.get("contract"), dict) else {}
    guard_run = str(guard_contract.get("run_id") or guard.get("run_id") or "").strip()
    if not guard_run or guard_run != str(prep.get("run_id") or "").strip():
        return False, "recovery_guard_candidate_run_mismatch"
    return True, "recovered_prep_contract_and_guard_verified"


def clear_recovered_us_prep_preflight_marker(
    *, trade_date: str, expected_run_id: str, current_revision: str,
) -> tuple[bool, str]:
    """Re-run the original preflight proof before clearing its EXIT_ONLY marker.

    Only the automated `prep_missing_after_preflight_recovery` marker can be
    retired. Operator/invalid-schema markers remain untouched. No new BUY
    permission is returned: the session must re-read the authoritative guard.
    """
    import json
    from pathlib import Path
    from trader.us.run_manifest import verify_run_revision

    path = Path("runtime/health") / f"us-prep-missing-{trade_date}.json"
    if not path.exists():
        return True, "no_preflight_marker"
    try:
        raw = path.read_bytes()
        identity = path.stat()
        payload = json.loads(raw.decode("utf-8"))
    except (OSError, ValueError, UnicodeError, TypeError):
        return False, "preflight_marker_unreadable"
    expected_marker = {
        "trade_date": trade_date,
        "status": "EXIT_ONLY",
        "reason": "prep_missing_after_preflight_recovery",
        "entry_can_proceed": 0,
        "exit_can_proceed": 1,
        "close_can_proceed": 1,
    }
    if (not isinstance(payload, dict)
            or any(type(payload.get(k)) is not type(v) or payload.get(k) != v
                   for k, v in expected_marker.items())):
        return False, "preflight_marker_not_auto_recoverable"
    if not expected_run_id or not current_revision or current_revision == "unknown":
        return False, "preflight_recovery_identity_missing"
    try:
        if verify_run_revision(trade_date, current_revision).get("ok") is not True:
            return False, "preflight_recovery_revision_unverified"
    except (OSError, ValueError, TypeError, AttributeError):
        return False, "preflight_recovery_revision_unverified"
    # This is the same source checker invoked by the canonical WSL preflight.
    # It verifies actual artifact + DB completed run + scored locked watchlist.
    proof = check_effective_prep_sources(trade_date)
    if proof.get("ok") is not True or str(proof.get("run_id") or "") != expected_run_id:
        return False, "preflight_recovery_artifact_db_run_unverified"
    if proof.get("entry_authorized") is not True:
        return False, "preflight_recovery_entry_not_authorized"
    if proof.get("entry_revision") != current_revision:
        return False, "preflight_recovery_entry_revision_mismatch"
    try:
        current = path.stat()
        if (current.st_ino, current.st_mtime_ns, current.st_size) != (
                identity.st_ino, identity.st_mtime_ns, identity.st_size):
            return False, "preflight_marker_changed_during_recovery"
        if path.read_bytes() != raw:
            return False, "preflight_marker_content_changed"
        path.unlink()
    except OSError:
        return False, "preflight_marker_cleanup_failed"
    return True, "preflight_marker_cleared_after_full_source_proof"

def is_effective_prep_contract(
    contract: dict[str, Any] | None,
    rows: Sequence[Any] | None,
    *,
    trade_date: str | None = None,
    min_rows: int = 10,
) -> bool:
    """Return whether a same-day PREP artifact is safe to reuse.

    This answers only whether recovery should regard PREP as completed.  It does
    *not* re-enable entries.  ``entry_can_proceed`` may legitimately be false;
    existing-position exit/close liveness remains authoritative.
    """
    if not isinstance(contract, dict):
        return False
    if trade_date and str(contract.get("trade_date") or "") not in {"", str(trade_date)}:
        return False
    if not is_effective_prep_status(contract.get("status")):
        return False
    if len(rows or ()) < max(1, int(min_rows)):
        return False

    trade_can_proceed = bool(int(contract.get("trade_can_proceed", 0) or 0))
    contract_ok = bool(contract.get("contract_ok", trade_can_proceed))
    exit_can_proceed = bool(int(contract.get("exit_can_proceed", trade_can_proceed) or 0))
    if not contract_ok or not exit_can_proceed:
        return False

    row_count = len(rows or ())
    declared_count = int(contract.get("final30_scored_count", row_count) or row_count)
    score_nonzero_count = int(contract.get("score_nonzero_count", declared_count) or 0)
    if declared_count > 0 and declared_count != row_count:
        return False
    if score_nonzero_count != declared_count:
        return False
    return True


def entry_revision_proof(trade_date: str, contract: dict, prep: dict) -> tuple[bool, str]:
    """A BUY-ready artifact must agree with DB completion and the actual pin."""
    import re
    from trader.us.run_manifest import verify_run_revision

    data = prep.get("result") if isinstance(prep.get("result"), dict) else {}
    yes = (1, True, "1", "true", "True")
    artifact_entry = contract.get("entry_can_proceed") in yes
    db_entry = data.get("entry_can_proceed") in yes
    if not artifact_entry and not db_entry:
        return True, "exit_only_no_entry_revision_required"
    if not artifact_entry or not db_entry:
        return False, "entry_permission_mismatch"
    allowed, reason = db_prep_entry_permission(prep.get("status"), data)
    if not allowed:
        return False, reason
    artifact_rev = str(contract.get("run_revision") or contract.get("git_commit_sha") or "")
    db_rev = str(data.get("run_revision") or data.get("git_commit_sha") or "")
    if not re.fullmatch(r"[0-9a-fA-F]{40}", artifact_rev) or artifact_rev != db_rev:
        return False, "artifact_db_revision_mismatch"
    try:
        verdict = verify_run_revision(trade_date, artifact_rev)
        manifest = verdict.get("manifest") or {}
        if verdict.get("ok") is not True or str(manifest.get("trade_date") or "") != trade_date:
            return False, "run_manifest_revision_unverified"
    except (ValueError, OSError, TypeError, AttributeError):
        return False, "run_manifest_revision_unverified"
    return True, "entry_revision_verified"


def _exact_sparse_exit_only(contract: dict, rows: Sequence[Any],
                            trade_date: str) -> bool:
    """A narrow completion proof, NOT a reduced entry minimum."""
    import math
    import re
    from trader.us.prep_contract import _compute_final30_hash
    if (not isinstance(contract, dict) or not isinstance(rows, (list, tuple))
            or not 0 < len(rows) < 20
            or contract.get("market") != "US" or contract.get("env") != "practice"
            or contract.get("trade_date") != trade_date
            or contract.get("status") != "OK_WITH_WARNINGS_ENTRY_BLOCKED_UNDERFILLED"
            or contract.get("underfilled_tier") != "blocked_underfilled"
            or contract.get("trade_block_reason") != "final30_below_absolute_min"
            or contract.get("contract_ok") is not True
            or contract.get("final30_trade_ready") is not False
            or type(contract.get("entry_can_proceed")) is not int
            or contract["entry_can_proceed"] != 0
            or contract.get("trade_can_proceed") != 1
            or contract.get("exit_can_proceed") != 1
            or contract.get("close_can_proceed") != 1
            or contract.get("final30_scored_count") != len(rows)
            or contract.get("score_nonzero_count") != len(rows)
            or not re.fullmatch(r"[0-9a-fA-F]{40}", str(contract.get("run_revision") or ""))):
        return False
    try:
        symbols = {str(row["symbol"]).strip().upper() for row in rows}
        if len(symbols) != len(rows) or "" in symbols:
            return False
        if any(not math.isfinite(float(row.get("score_final") or 0))
               or float(row.get("score_final") or 0) <= 0 for row in rows):
            return False
        return (contract.get("final30_hash") ==
                _compute_final30_hash({"final30_scored": rows}))
    except (AttributeError, KeyError, TypeError, ValueError, OverflowError):
        return False


def _sparse_db_completion_matches(contract, prep, locked_rows, trade_date):
    data = prep.get("result") if isinstance(prep, dict) else None
    return (
        isinstance(data, dict)
        and prep.get("status") == contract["status"]
        and str(prep.get("trade_date") or "") == trade_date
        and prep.get("finished_at") is not None
        and data.get("prep_lock_verification") == "VERIFIED"
        and type(data.get("prep_lock_symbol_count")) is int
        and data["prep_lock_symbol_count"] == 0
        and data.get("run_id") == contract.get("run_id")
        and data.get("run_revision") == contract.get("run_revision")
        and data.get("final30_hash") == contract.get("final30_hash")
        and len(locked_rows) == contract["final30_scored_count"]
        and _exact_sparse_exit_only(data, locked_rows, trade_date)
    )


def check_effective_prep_sources(trade_date: str, *, min_rows: int = 10) -> dict[str, Any]:
    """One read-only artifact/DB/provenance verdict for all WSL PREP gates.

    Recovery may skip rebuilding only when preflight would accept these exact
    sources. Missing identity never falls back to a newer/unrelated DB run.
    Entry-blocked completed contracts remain completed without granting BUYs.
    """
    from trader.us.path_contract import load_us_final30_scored, load_us_prep_contract
    from trader.us.db.repos import load_us_prep_completion_for_run, load_locked_us_watchlist
    from trader.us.score_columns import validate_us_entry_provenance_contract

    contract = load_us_prep_contract(trade_date) or {}
    artifact_rows = load_us_final30_scored(trade_date) or []
    run_id = str(contract.get("run_id") or "").strip()
    result = {"ok": False, "trade_date": trade_date, "reason": "artifact_contract_invalid"}
    # The minimum is an entry standard, not grounds to erase a proven
    # completed exit-only PREP. No other short status bypasses it.
    sparse_exit_only = (len(artifact_rows) < min_rows
                        and _exact_sparse_exit_only(contract, artifact_rows, trade_date))
    proof_min_rows = len(artifact_rows) if sparse_exit_only else min_rows
    if not is_effective_prep_contract(contract, artifact_rows, trade_date=trade_date, min_rows=proof_min_rows):
        return result
    if not run_id:
        return {**result, "reason": "artifact_run_id_missing"}
    prep = load_us_prep_completion_for_run(trade_date, run_id) or {}
    locked_rows = load_locked_us_watchlist(trade_date=trade_date, min_count=proof_min_rows, allow_degraded=True) or []
    provenance = validate_us_entry_provenance_contract(locked_rows)
    same_run = run_id == str(prep.get("run_id") or "").strip()
    ok = (
        same_run and is_effective_prep_status(prep.get("status"))
        and len(locked_rows) >= proof_min_rows
        and provenance.get("ok") is True
        and locked_rows_match_prep_run(prep, locked_rows)
    )
    if sparse_exit_only:
        ok = ok and _sparse_db_completion_matches(contract, prep, locked_rows, trade_date)
    revision_ok, revision_reason = entry_revision_proof(trade_date, contract, prep) if ok else (False, "db_live_contract_invalid")
    ok = ok and revision_ok
    entry_authorized = bool(ok and not sparse_exit_only and revision_reason == "entry_revision_verified")
    return {**result, "ok": bool(ok), "reason": "ok" if ok else revision_reason,
            "entry_authorized": entry_authorized,
            "entry_revision": str(contract.get("run_revision") or contract.get("git_commit_sha") or "") if entry_authorized else None,
            "benchmark_recovery_required": benchmark_recovery_required(contract),
            "run_id": run_id if ok else None,
            "status": contract.get("status"), "artifact_count": len(artifact_rows),
            "locked_count": len(locked_rows), "provenance_ok": provenance.get("ok") is True}


def benchmark_recovery_required(contract: dict[str, Any]) -> bool:
    """Recover a data failure, not a valid strategy/risk-off BUY prohibition."""
    return (
        contract.get("recoverable_contract") is True
        and (
            contract.get("benchmark_daily_failed") is True
            or contract.get("trade_block_reason") == "BENCHMARK_DAILY_DATA_UNAVAILABLE"
        )
    )
