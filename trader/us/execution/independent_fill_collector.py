"""Independent KIS PRACTICE *read-only* fill-evidence collector (P14/P18).

Starts from PREP and survives the AM/Afternoon process lifecycle.  Its ONLY
durable mutation is a private SQLite broker-evidence inbox; it cannot route,
submit, cancel or modify economic PostgreSQL state.  The already-authoritative
Stage4 process consumes the evidence with its existing atomic settlement.
"""
from __future__ import annotations

import argparse
import fcntl
import logging
import os
import subprocess
import sys
import time
from datetime import datetime, time as clock_time
from pathlib import Path
from zoneinfo import ZoneInfo

from trader.us.execution.fill_evidence_inbox import (
    connect_inbox, enqueue_verified_snapshot, identity_key, inbox_path,
)
from trader.us.runtime_paths import _PROJECT_ROOT

_LOG = logging.getLogger(__name__)
_NY = ZoneInfo("America/New_York")


def collector_should_run(*, env: str, trade_date: str, now: datetime) -> bool:
    from trader.us.market_calendar import is_us_trading_day, regular_close_time_for_date
    day = now.astimezone(_NY).date()
    if env != "practice" or day.isoformat() != trade_date or not is_us_trading_day(day):
        return False
    return now.astimezone(_NY).time() < regular_close_time_for_date(day)


def require_reader_scope(*, env: str, account_id: str, epoch_id: str,
                         trade_date: str, expected_scope: str) -> str:
    computed = identity_key(env=env, account_id=account_id,
                            epoch_id=epoch_id, trade_date=trade_date)
    if computed != expected_scope:
        raise RuntimeError("US_FILL_COLLECTOR_IDENTITY_CHANGED")
    return computed


def run_collector(
    *, env: str, trade_date: str, expected_scope: str,
    poll_sec: float = 5.0, max_runtime_sec: float = 12 * 3600,
) -> int:
    if (env != "practice" or os.getenv("KIS_ENV", "practice").lower() != "practice"
            or os.getenv("US_SHARED_KIS_LIMITER_ENABLED") != "1"
            or os.getenv("US_RECONCILE_WORKER_MODE") != "WORKER"
            or os.getenv("US_SIGNAL_ONLY") == "1"):
        raise RuntimeError("US_FILL_COLLECTOR_UNAUTHORIZED")
    from trader.us.execution.stage4_code_integrity import assert_stage4_worker_code_pin
    verified_sha = assert_stage4_worker_code_pin(
        trade_date=trade_date, expected_sha=os.getenv("US_CODE_SHA", ""),
    )
    from trader.us.db.repos import _get_engine_or_none, _us_execution_claim_scope
    scope = _us_execution_claim_scope()
    require_reader_scope(
        env=env, account_id=str(scope.get("account_id") or ""),
        epoch_id=str(scope.get("trading_epoch_id") or ""),
        trade_date=trade_date, expected_scope=expected_scope,
    )
    engine = _get_engine_or_none()
    if engine is None:
        raise RuntimeError("US_FILL_COLLECTOR_DB_UNAVAILABLE")
    path = inbox_path(
        env=env, account_id=scope["account_id"],
        epoch_id=scope["trading_epoch_id"], trade_date=trade_date,
    )
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    lock_path = path.with_suffix(".lock")
    lock_fd = os.open(lock_path, os.O_CREAT | os.O_RDWR | getattr(os, "O_NOFOLLOW", 0), 0o600)
    try:
        try:
            fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            _LOG.info("[US_FILL_COLLECTOR][ALREADY_RUNNING] order_writer=0")
            return 0
        db = connect_inbox(path)
        try:
            from trader.us.data_provider import USDataProvider
            from trader.us.execution.fills import get_fills_today
            from trader.us.execution.authoritative_reconcile_worker import read_scoped_ack_count
            provider = USDataProvider(offline=False, env="practice")
            start = time.monotonic()
            last_request = -1e9
            last_check = -1e9
            ack_cursor = None
            last_new_ack_at = -1e9
            interval = max(3.0, min(30.0, float(poll_sec)))
            _LOG.info(
                "[US_FILL_COLLECTOR][START] trade_date=%s scope_hash=%s sha=%s "
                "economic_writer=0 broker_post=0",
                trade_date, expected_scope[:12], verified_sha[:12],
            )
            while time.monotonic() - start < max_runtime_sec:
                now = datetime.now(_NY)
                if not collector_should_run(env=env, trade_date=trade_date, now=now):
                    return 0
                if now.time() < clock_time(9, 30):
                    time.sleep(2.0)
                    continue
                # Do not allow a reset practice account/epoch to reuse old
                # broker evidence.  Stale scope is fatal to this reader only.
                if time.monotonic() - last_check >= 30:
                    last_check = time.monotonic()
                    fresh_scope = _us_execution_claim_scope()
                    require_reader_scope(
                        env=env, account_id=str(fresh_scope.get("account_id") or ""),
                        epoch_id=str(fresh_scope.get("trading_epoch_id") or ""),
                        trade_date=trade_date, expected_scope=expected_scope,
                    )
                    assert_stage4_worker_code_pin(
                        trade_date=trade_date, expected_sha=verified_sha,
                    )
                # Scoped ACK watch is a *hint to read KIS*, not fill proof.
                # A 30s fallback also catches a fill before its ACK is saved.
                new_ack = False
                try:
                    with engine.connect() as conn:
                        count = read_scoped_ack_count(
                            conn=conn, scope=scope, trade_date=trade_date,
                        )
                    new_ack = (ack_cursor is None and count > 0) or (
                        ack_cursor is not None and count > ack_cursor
                    )
                    ack_cursor = count
                    if new_ack:
                        last_new_ack_at = time.monotonic()
                except Exception as exc:
                    _LOG.warning(
                        "[US_FILL_COLLECTOR][ACK_READ_FAILED] type=%s fallback=BOUNDED_GET",
                        type(exc).__name__,
                    )
                # A stale historical ACK must not sustain fast account-wide
                # KIS polling for the rest of the trading day.  Use a short
                # current-ACK priority window, then a slow correctness
                # backstop for late/ACK-before-fill and missing-ACK events.
                hot_ack = time.monotonic() - last_new_ack_at <= 180.0
                due = time.monotonic() - last_request >= (
                    interval if hot_ack else 30.0
                )
                if due:
                    last_request = time.monotonic()
                    try:
                        response = get_fills_today(
                            provider=provider, signal_only=False,
                            trade_date=trade_date,
                        )
                        if response.get("status") != "OK":
                            _LOG.warning(
                                "[US_FILL_COLLECTOR][BROKER_UNVERIFIED] status=%s "
                                "action=RETRY_NO_SETTLEMENT",
                                response.get("status"),
                            )
                        else:
                            evidence = enqueue_verified_snapshot(
                                db, scope_key=expected_scope,
                                fills=response.get("fills") or [],
                            )
                            if evidence.get("inserted"):
                                _LOG.info(
                                    "[US_FILL_COLLECTOR][PROOF_DURABLE] trade_date=%s "
                                    "digest=%s broker_rows=%s order_writer=0",
                                    trade_date, evidence["digest"][:12],
                                    len(response.get("fills") or []),
                                )
                    except Exception as exc:
                        _LOG.warning(
                            "[US_FILL_COLLECTOR][RECEIVE_DEFERRED] type=%s "
                            "evidence=NOT_CERTIFIED",
                            type(exc).__name__,
                        )
                time.sleep(1.0)
            _LOG.warning("[US_FILL_COLLECTOR][DEADLINE] action=EXIT_SAFE")
            return 0
        finally:
            db.close()
    finally:
        os.close(lock_fd)


def start_fill_evidence_collector(*, trade_date: str, env: str = "practice"):
    """Spawn a day-scoped singleton; safe to call from PREP, AM or Afternoon.

    The child owns a Linux flock, so subsequent scheduled sessions can
    restart a dead reader without creating duplicate KIS consumers.
    """
    if (env != "practice" or os.getenv("US_FILL_EVIDENCE_COLLECTOR_ENABLED", "1") != "1"
            or os.getenv("US_RECONCILE_WORKER_MODE") != "WORKER"
            or os.getenv("US_SHARED_KIS_LIMITER_ENABLED") != "1"):
        return None
    from trader.us.db.repos import _us_execution_claim_scope
    scope = _us_execution_claim_scope()
    key = identity_key(
        env=env, account_id=str(scope.get("account_id") or ""),
        epoch_id=str(scope.get("trading_epoch_id") or ""), trade_date=trade_date,
    )
    log_dir = _PROJECT_ROOT / "runtime" / "logs"
    log_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    output = log_dir / ("us-fill-evidence-" + trade_date + "-" + key[:12] + ".log")
    flags = os.O_WRONLY | os.O_CREAT | os.O_APPEND | getattr(os, "O_NOFOLLOW", 0)
    with os.fdopen(os.open(output, flags, 0o600), "a", encoding="utf-8") as stream:
        child = subprocess.Popen(
            [sys.executable, "-m",
             "trader.us.execution.independent_fill_collector",
             "--trade-date", trade_date, "--scope", key],
            cwd=str(_PROJECT_ROOT),
            env={
                **os.environ,
                "KIS_ENV": "practice",
                "DRY_RUN": "1",
                "ALLOW_REAL_ORDER": "0",
                "US_KIS_ORDER_ALLOWED": "0",
                "US_ORDER_ARMED": "0",
                "US_SIGNAL_ONLY": "0",
                "US_OFFLINE": "0",
                "US_FILL_EVIDENCE_READER_ONLY": "1",
            },
            stdin=subprocess.DEVNULL, stdout=stream, stderr=stream,
            close_fds=True, start_new_session=True,
        )
    return child


def main() -> int:
    logging.basicConfig(level=logging.INFO)
    parser = argparse.ArgumentParser()
    parser.add_argument("--trade-date", required=True)
    parser.add_argument("--scope", required=True)
    args = parser.parse_args()
    return run_collector(
        env="practice", trade_date=args.trade_date,
        expected_scope=args.scope,
        poll_sec=float(os.getenv("US_FILL_EVIDENCE_POLL_SEC", "5")),
    )


if __name__ == "__main__":
    raise SystemExit(main())
