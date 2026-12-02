#!/usr/bin/env python3
"""US415 KIS PRACTICE WSL acceptance probe: strictly read-only, no broker POST.

Run only in the same prepared WSL environment as US PREP after 10:00 ET:
    python scripts/us415_wsl_readonly_acceptance.py --trade-date YYYY-MM-DD \
        --expected-sha <exact deployed commit SHA>

Outputs a JSON evidence summary without raw account identity, token, price,
KIS credentials or order authorization. A local DB's 'KIS_OVERSEAS_1M'
source label is NOT an independent KIS response/ACK/fill certification.
"""
from __future__ import annotations

import argparse
from contextlib import closing
from datetime import date, datetime, timezone
import hashlib
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
from zoneinfo import ZoneInfo

NY = ZoneInfo("America/New_York")


def evaluate(*, trade_date: str, expected_sha: str) -> tuple[dict, int]:
    from trader.us.path_contract import us_prep_contract_path, us_final30_scored_path
    from trader.us.entry_timing.opening_observer import (
        load_preminute_priority, opening_locked_coverage, standard_entry_pairs,
        store_path,
    )
    from trader.us.entry_timing.opening_observer import resolve_locked_scope

    report: dict = {
        "schema": "US415_WSL_READONLY_EVIDENCE_V1",
        "market": "US", "env": "practice", "trade_date": trade_date,
        "broker_order_submitted_by_probe": False,
        "actual_kis_order_ack_certified": False,
        "actual_kis_fill_certified": False,
    }
    revision = subprocess.check_output(
        ["git", "rev-parse", "HEAD"], text=True, timeout=5).strip()
    report["deployed_sha"] = revision
    if revision != expected_sha:
        report.update(status="BLOCKED_SHA_MISMATCH")
        return report, 2
    if not date.fromisoformat(trade_date) or not expected_sha:
        report.update(status="BLOCKED_DATE_OR_SHA")
        return report, 2
    # This is the exact broker scope constructor used by PREP and TRADE.
    # Never print the raw account scope, epoch, or account digest.
    try:
        scope = resolve_locked_scope(env="practice")
    except (ValueError, RuntimeError):
        report.update(status="BLOCKED_ACCOUNT_OR_EPOCH_UNVERIFIED")
        return report, 2
    report["scope_sha256"] = hashlib.sha256(
        ("practice:" + scope).encode()).hexdigest()[:16]
    contract = json.loads(us_prep_contract_path(trade_date).read_text(encoding="utf-8"))
    final30 = json.loads(us_final30_scored_path(trade_date).read_text(encoding="utf-8"))
    rows = final30.get("final30_scored")
    if not isinstance(rows, list):
        report.update(status="BLOCKED_FINAL30_MISSING")
        return report, 2
    pairs = standard_entry_pairs(rows)
    lanes, state = load_preminute_priority(
        env="practice", scope=scope, trade_date=trade_date, pairs=pairs,
        prep_only=True, verified_prep_contract=contract,
    )
    report["prep_lock_state"] = state
    if state != "PREP_VALID":
        report.update(status="BLOCKED_PREP_LOCK_UNVERIFIED")
        return report, 2
    # No KIS or DB write. Only an existing scoped SQLite snapshot is opened.
    path = store_path(env="practice", account_scope=scope, trade_date=trade_date)
    if not path.is_file():
        report.update(status="BLOCKED_MINUTE_STORE_MISSING",
                      selected=len(lanes["HOT"]) + len(lanes["WARM"]))
        return report, 2
    with closing(sqlite3.connect(
            "file:" + str(path.resolve()) + "?mode=ro",
            uri=True, timeout=0.5)) as db:
        coverage = opening_locked_coverage(db, trade_date=trade_date, lanes=lanes)
        report["coverage"] = coverage
        # Local native bars are not KIS response certification. Even complete
        # historical backfill must report a failed live 5-second persistence
        # target. Never infer BAR_TO_DECISION latency from this local probe.
        sample_count = int(coverage.get("first_persist_lag_samples") or 0)
        target_count = int(coverage.get("observed") or 0)
        p95 = coverage.get("bar_close_to_first_persist_p95_ms")
        report["native_bar_first_persist_5s_sla"] = (
            "PASS" if target_count > 0 and sample_count == target_count
            and p95 is not None and p95 <= 5000
            else "FAIL" if target_count > 0 and sample_count == target_count
            and p95 is not None else "UNVERIFIED"
        )
        report["bar_to_canonical_decision_10s_sla"] = "UNVERIFIED_BY_READONLY_PROBE"
        latest = db.execute(
            "SELECT MAX(observed_utc) FROM verified_bars WHERE trade_date=? "
            "AND owner='US_STANDARD' AND source='KIS_OVERSEAS_1M'",
            (trade_date,)).fetchone()
        report["last_persisted_observation_utc"] = latest[0] if latest else None
    now = datetime.now(NY)
    report["observed_at_utc"] = datetime.now(timezone.utc).isoformat()
    from datetime import time
    opening_end = datetime.combine(date.fromisoformat(trade_date),
                                   time(10, 0), tzinfo=NY)
    report["market_session_opening_closed"] = now >= opening_end
    if not report["market_session_opening_closed"]:
        report["status"] = "PENDING_OPENING_SESSION_OR_DIFFERENT_DATE"
        return report, 3
    if coverage["state"] != "COMPLETE_FOR_SELECTED":
        report["status"] = "BLOCKED_OPENING_1M_INCOMPLETE"
        return report, 2
    # Data coverage is not order routing or fill certification.
    report["status"] = "LOCAL_PERSISTED_1M_COVERAGE_PASS_ONLY"
    return report, 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--trade-date", required=True)
    parser.add_argument("--expected-sha", required=True)
    args = parser.parse_args()
    try:
        if (len(args.expected_sha) != 40 or
                any(c not in "0123456789abcdef" for c in args.expected_sha.lower())):
            raise ValueError("invalid_exact_sha")
        result, code = evaluate(trade_date=args.trade_date,
                                expected_sha=args.expected_sha)
    except Exception as exc:
        # Never serialize broker scope, db connection strings or exception
        # detail; only safe class and stage-level evidence.
        result = {"schema": "US415_WSL_READONLY_EVIDENCE_V1",
                  "status": "BLOCKED_RUNTIME_PROBE_ERROR",
                  "error_type": type(exc).__name__,
                  "broker_order_submitted_by_probe": False}
        code = 2
    print(json.dumps(result, sort_keys=True, ensure_ascii=False))
    return code


if __name__ == "__main__":
    sys.exit(main())
