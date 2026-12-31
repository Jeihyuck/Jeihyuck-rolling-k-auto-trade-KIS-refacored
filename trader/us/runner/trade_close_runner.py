# -*- coding: utf-8 -*-
"""US Trade Close Runner.

- fills 조회
- positions reconcile
- 미체결 주문 점검
- pnl snapshot
- report 준비
"""
from __future__ import annotations

import argparse
import atexit
import logging
import sys

logger = logging.getLogger(__name__)


def run_trade_close(env: str = "practice", offline: bool = False, force_now: str | None = None) -> dict:
    logger.info("[US_TRADE_CLOSE][START] env=%s offline=%s", env, offline)
    logger.info(
        "[US_TRADE_CLOSE][FORCE_NOW] enabled=%s force_now=%s",
        1 if force_now else 0,
        force_now or "",
    )

    from trader.us.data_provider import USDataProvider
    from trader.us.db.repos import (
        save_fills_with_result, save_position_snapshot, save_reconcile_log,
    )
    from trader.us.market_calendar import now_ny
    from datetime import datetime
    from zoneinfo import ZoneInfo
    import os

    provider = USDataProvider(offline=offline)

    NY_TZ = ZoneInfo("America/New_York")
    if force_now:
        now = datetime.fromisoformat(force_now).astimezone(NY_TZ)
    else:
        now = now_ny()
    trade_date = now.strftime("%Y-%m-%d")

    from trader.us.utils.session_guard import acquire_us_session_running_lock, release_us_session_running_lock
    run_id = os.getenv("GITHUB_RUN_ID", "local-close")
    running_lock = acquire_us_session_running_lock(trade_date, "close", run_id)
    if not running_lock.get("acquired"):
        logger.warning(
            "[US_TRADE_CLOSE][SKIP_DUPLICATE_RUNNING] trade_date=%s reason=%s",
            trade_date, running_lock.get("reason"),
        )
        return {
            "status": "SKIP",
            "reason": "duplicate_session_running",
            "detail_status": "SKIP_DUPLICATE_RUNNING",
            "trade_date": trade_date,
        }
    atexit.register(release_us_session_running_lock, trade_date, "close", run_id)

    try:
        # ── close entry 정책 ─────────────────────────────────────────────────
        close_entry_enabled = os.getenv("US_CLOSE_ENTRY_ENABLED", "0") == "1"
        if not close_entry_enabled:
            logger.info("[US_CLOSE][ENTRY_DISABLED] reason=US_CLOSE_ENTRY_ENABLED=0")

        # 1. Fills 조회
        fills: list[dict] = []
        fills_status = "SKIP" if offline else "UNKNOWN"
        fills_error = ""
        if not offline:
            try:
                from trader.us.execution.fills import get_fills_today
                fills_result = get_fills_today(provider=provider, trade_date=trade_date)
                fills_status = fills_result.get("status", "UNKNOWN")
                fills = fills_result["fills"]
                fills_error = fills_result.get("error", "")
                if fills_status != "OK":
                    logger.error(
                        "[US_TRADE_CLOSE][ERROR] fills failed: status=%s error=%s",
                        fills_status,
                        fills_error,
                    )
                logger.info("[US_TRADE_CLOSE][FILLS] count=%d status=%s", len(fills), fills_status)
            except Exception as exc:
                logger.error("[US_TRADE_CLOSE][ERROR] fills exception: %s", exc)
                fills_status = "ERROR"
                fills_error = str(exc)
        else:
            logger.info("[US_TRADE_CLOSE][FILLS] offline — skipping KIS fills")

        # 2. Fills DB 저장
        try:
            if fills:
                fill_save_result = save_fills_with_result(fills, trade_date=trade_date)
            else:
                fill_save_result = {"status": "OK", "inserted_count": 0, "updated_count": 0, "unchanged_count": 0, "regression_count": 0}
            if fill_save_result.get("status") != "OK":
                fills_status = fill_save_result.get("status", "ERROR")
                fills_error = fill_save_result.get("error") or fills_status
                logger.error("[US_FILLS][SAVE][FAILED] result=%s", fill_save_result)
            logger.info("[US_FILLS][SAVE] count=%d result=%s", len(fills), fill_save_result)
        except Exception as exc:
            logger.warning("[US_TRADE_CLOSE][WARN] save_fills failed: %s", exc)
            fills_status = "DB_ERROR"
            fills_error = str(exc)

        # 3. Final ACK reconciliation against the just-saved KIS snapshots.
        ack_reconcile_result: dict = {
            "status": "SKIP",
            "pending_count": 0,
            "confirmed_count": 0,
            "balance_reconcile_count": 0,
            "unresolved_count": 0,
            "failed_count": 0,
        }
        active_claim_recovery_result: dict = {"status": "SKIP", "unresolved_count": 0}
        if not offline:
            try:
                from trader.us.execution.order_journal import (
                    replay_order_journal, report_historical_order_recovery,
                )
                active_claim_recovery_result = replay_order_journal(
                    trade_date, provider=provider,
                    include_active_claims=True, active_claim_date_scope="current",
                )
                logger.info("[US_TRADE_CLOSE][ACTIVE_CLAIM_RECOVERY] result=%s", active_claim_recovery_result)
            except Exception as exc:
                active_claim_recovery_result = {
                    "status": "ERROR", "error": str(exc), "failed_count": 1, "unresolved_count": 1,
                }
                logger.error("[US_TRADE_CLOSE][ACTIVE_CLAIM_RECOVERY_ERROR] %s", exc)
            historical_recovery = report_historical_order_recovery(
                provider=provider, trade_date=trade_date, phase="CLOSE",
            )
            active_claim_recovery_result["historical_recovery"] = historical_recovery
            if os.getenv("US_RECONCILE_WORKER_MODE", "LEGACY") == "WORKER" and env == "practice":
                from trader.us.execution.authoritative_reconcile_worker import report_stop_recovery_at_boundary

                report_stop_recovery_at_boundary(provider=provider, trade_date=trade_date, phase="CLOSE")
            ack_reconcile_result["active_claim_recovery"] = active_claim_recovery_result
            try:
                from trader.us.execution.reconcile import reconcile_ack_orders_with_balance
                ack_reconcile_result = reconcile_ack_orders_with_balance(
                    provider=provider,
                    trade_date=trade_date,
                    env=env,
                )
                ack_reconcile_result["active_claim_recovery"] = active_claim_recovery_result
                logger.info("[US_TRADE_CLOSE][ACK_RECONCILE] result=%s", ack_reconcile_result)
            except Exception as exc:
                ack_reconcile_result = {
                    "status": "ERROR",
                    "error": str(exc),
                    "pending_count": 0,
                    "confirmed_count": 0,
                    "balance_reconcile_count": 0,
                    "unresolved_count": 0,
                    "failed_count": 1,
                }
                logger.error("[US_TRADE_CLOSE][ACK_RECONCILE_ERROR] %s", exc)

        # 4. Reconcile
        reconcile_result: dict = {
            "status": "SKIP",
            "balance_fetch_status": "SKIP",
            "authoritative_positions": False,
            "preserve_previous_positions": True,
            "positions": [],
            "position_count": 0,
        }
        if not offline:
            try:
                from trader.us.execution.reconcile import reconcile_positions
                reconcile_result = reconcile_positions(provider=provider, trade_date=trade_date)
                logger.info("[US_TRADE_CLOSE][RECONCILE] status=%s", reconcile_result.get("status"))
            except TypeError as exc:
                logger.error("[US_TRADE_CLOSE][CONTRACT_ERROR] reconcile TypeError: %s", exc)
                reconcile_result = {
                    "status": "CONTRACT_ERROR",
                    "reason": "reconcile_internal_type_error",
                    "balance_fetch_status": "FAILED",
                    "authoritative_positions": False,
                    "preserve_previous_positions": True,
                    "error": str(exc),
                    "positions": [],
                    "position_count": 0,
                }
            except Exception as exc:
                logger.error("[US_TRADE_CLOSE][ERROR] reconcile failed: %s", exc)
                reconcile_result = {
                    "status": "TEMP_ERROR",
                    "balance_fetch_status": "FAILED",
                    "authoritative_positions": False,
                    "preserve_previous_positions": True,
                    "error": str(exc),
                    "positions": [],
                    "position_count": 0,
                }

        # 4. Positions DB 저장 — only authoritative OK zero/positions may overwrite snapshot.
        positions = reconcile_result.get("positions", [])
        position_snapshot_error = ""
        try:
            can_save_positions = (
                reconcile_result.get("status") == "OK"
                and reconcile_result.get("balance_fetch_status") == "OK"
                and reconcile_result.get("authoritative_positions") is True
                and reconcile_result.get("preserve_previous_positions") is False
            )
            if not can_save_positions:
                logger.warning(
                    "[US_RECONCILE][SKIP_ZERO_SNAPSHOT] reason=balance_fetch_failed preserve_previous=1 "
                    "status=%s balance_fetch_status=%s authoritative_positions=%s",
                    reconcile_result.get("status"),
                    reconcile_result.get("balance_fetch_status"),
                    reconcile_result.get("authoritative_positions"),
                )
            else:
                save_position_snapshot(positions, trade_date=trade_date, balance_fetch_status="OK",
                                       balance_parse_status="OK", authoritative_positions=True,
                                       preserve_previous_positions=False, close_source="kis_final_balance")
                logger.info("[US_POSITIONS][SNAPSHOT][SAVE] count=%d", len(positions))
        except Exception as exc:
            position_snapshot_error = str(exc)
            logger.error("[US_TRADE_CLOSE][ERROR] save_position_snapshot failed: %s", exc)

        # Independent reporting observation. Never make a delayed practice
        # summary part of the SELL/BUY gate or replace native positions.
        account_summary = {"status": "UNAVAILABLE", "reason": "offline_or_replay"}
        if not offline and not force_now and env == "practice":
            try:
                reader = getattr(provider, "get_account_summary_observation", None)
                if callable(reader):
                    observed = reader()
                    if isinstance(observed, dict):
                        account_summary = observed
            except Exception as exc:
                account_summary = {"status": "UNAVAILABLE", "reason": type(exc).__name__}
        logger.info("[US_ACCOUNT_SUMMARY][CLOSE] status=%s reason=%s",
                    account_summary.get("status"), account_summary.get("reason", ""))

        # 5. Reconcile log DB 저장
        try:
            save_reconcile_log({
                "status": reconcile_result.get("status", "OK"),
                "message": reconcile_result.get("error", ""),
                "position_count": len(positions),
                "total_pvs": reconcile_result.get("total_pvs", 0),
                "detail": {
                    "env": env,
                    "runner": "trade_close",
                    "total_pvs_semantics": reconcile_result.get("total_pvs_semantics", "holdings_market_value_usd"),
                    "total_pvs_source": reconcile_result.get("total_pvs_source", "unknown"),
                    "account_equity_source": reconcile_result.get("account_equity_source", "unknown"),
                    "account_summary_observation": account_summary,
                },
            }, trade_date=trade_date)
            logger.info("[US_RECONCILE_LOG][SAVE]")
        except Exception as exc:
            logger.warning("[US_TRADE_CLOSE][WARN] save_reconcile_log failed: %s", exc)

        # 6. Balance snapshot
        balance = {}
        balance_fetch_ok = False
        try:
            balance = provider.get_balance()
            balance_fetch_ok = (
                isinstance(balance, dict)
                and str(balance.get("balance_parse_status", "OK")) == "OK"
                and balance.get("balance_complete") is not False
                and balance.get("balance_authoritative") is not False
            )
        except Exception as exc:
            logger.warning("[US_TRADE_CLOSE][WARN] balance fetch failed: %s", exc)

        # 7. Final balance delta classification for same-day ACK orders
        close_order_classification = {"status": "SKIP", "orders": [], "counts": {}, "pending_order_count": 0}
        if not offline:
            try:
                from trader.us.execution.reconcile import classify_ack_orders_with_final_balance
                close_order_classification = classify_ack_orders_with_final_balance(provider=provider, trade_date=trade_date, env=env)
                logger.info(
                    "[US_TRADE_CLOSE][ORDER_FINAL_CLASSIFICATION] status=%s pending=%s counts=%s",
                    close_order_classification.get("status"),
                    close_order_classification.get("pending_order_count"),
                    close_order_classification.get("counts"),
                )
            except Exception as exc:
                close_order_classification = {"status": "ERROR", "error": str(exc), "orders": [], "counts": {}, "pending_order_count": 0}
                logger.warning("[US_TRADE_CLOSE][WARN] order final classification failed: %s", exc)

        broker_recovery_health: dict = {"available": False, "reason": "offline_mode"}
        if not offline:
            try:
                from trader.us.db.repos import load_broker_recovery_health
                broker_recovery_health = load_broker_recovery_health(trade_date)
            except Exception as exc:
                broker_recovery_health = {
                    "available": False,
                    "recovery_health_error_count": 1,
                    "error": type(exc).__name__,
                }
                logger.error("[US_TRADE_CLOSE][BROKER_RECOVERY_HEALTH_ERROR] %s", exc)
            try:
                broker_recovery_health["historical_tp_resolution"] = historical_recovery.get("historical_tp_resolution") or {}
                broker_recovery_health["historical_tp_unresolved_count"] = int(historical_recovery.get("historical_tp_unresolved_count") or 0)
                broker_recovery_health["historical_recovery_unresolved"] = int(
                    historical_recovery.get("unresolved_count") or 0
                )
                if broker_recovery_health.get("execution_claim_source_date_breakdown_available") is True:
                    broker_recovery_health["historical_recovery_unresolved"] = max(
                        int(broker_recovery_health.get("unresolved_source_date_prior") or 0),
                        int(historical_recovery.get("unresolved_count") or 0),
                    )
                    broker_recovery_health["unresolved_execution_actions"] = (
                        int(broker_recovery_health.get("unresolved_source_date_current") or 0)
                        + int(broker_recovery_health.get("unresolved_source_date_other_or_unknown") or 0)
                    )
                    broker_recovery_health["duplicate_semantic_submit_detection_count"] = (
                        int(broker_recovery_health.get("claim_conflicts_source_date_current") or 0)
                        + int(broker_recovery_health.get("claim_conflicts_source_date_other_or_unknown") or 0)
                    )
                broker_recovery_health["unresolved_execution_actions"] = max(
                    int(broker_recovery_health.get("unresolved_execution_actions") or 0),
                    int(active_claim_recovery_result.get("unresolved_count") or 0),
                )
            except (TypeError, ValueError, OverflowError):
                broker_recovery_health["unresolved_execution_actions"] = 1

        # 8. Daily report
        try:
            from trader.us.runner.daily_report_runner import (
                _broker_recovery_health_errors,
                run_daily_report,
            )
            final_positions_authoritative = bool(
                reconcile_result.get("status") == "OK"
                and reconcile_result.get("balance_fetch_status") == "OK"
                and reconcile_result.get("balance_parse_status", "OK") == "OK"
                and reconcile_result.get("preserve_previous_positions") is False
            )
            direct_positions = positions if final_positions_authoritative else None
            direct_balance = reconcile_result if final_positions_authoritative else None
            if not final_positions_authoritative and balance_fetch_ok:
                candidate_positions = balance.get("positions")
                if isinstance(candidate_positions, list):
                    direct_positions = candidate_positions
                    direct_balance = balance
            if isinstance(direct_balance, dict):
                direct_balance = {**direct_balance, "account_summary_observation": account_summary}
            daily_report_result = run_daily_report(
                env=env, session="close", trade_date=trade_date, offline=offline,
                final_balance=direct_balance, final_positions=direct_positions, kis_fills=fills,
                close_order_classification={
                    **close_order_classification,
                    "native_close_phase_evidence": {
                        "fills_status": str(fills_status or "UNKNOWN").upper(),
                        "reconcile_status": str(reconcile_result.get("status") or "UNKNOWN").upper(),
                        "ack_reconcile_status": str(ack_reconcile_result.get("status") or "UNKNOWN").upper(),
                        "ack_failed_count": ack_reconcile_result.get("failed_count"),
                        "ack_unresolved_count": ack_reconcile_result.get("unresolved_error_count",
                                                       ack_reconcile_result.get("unresolved_count")),
                        "position_snapshot_error": bool(position_snapshot_error),
                        "offline": bool(offline),
                    },
                }, close_run_id=run_id,
                broker_recovery_health=broker_recovery_health,
            )
        except Exception as exc:
            logger.warning("[US_TRADE_CLOSE][WARN] daily report failed: %s", exc)
            daily_report_result = {"status": "ERROR", "report": {"report_consistency": "REPORT_INCONSISTENT"}}
            from trader.us.runner.daily_report_runner import _broker_recovery_health_errors

        # 9. Status 계산
        status = "OK"
        daily_report_result = daily_report_result or {"status": "OK", "report": {"report_consistency": "OK"}}
        pending_count = int(close_order_classification.get("pending_order_count") or 0)
        report_consistency = (daily_report_result.get("report") or {}).get("report_consistency", "OK")
        from trader.us.runner.daily_report_runner import worsen_consistency

        broker_recovery_integrity_errors = (
            _broker_recovery_health_errors(broker_recovery_health) if not offline else []
        )
        report_errors = (daily_report_result.get("report") or {}).get("errors") or []
        missing_sell_cost_basis = any(
            "ERROR_MISSING_SELL_COST_BASIS" in str(error) for error in report_errors
        ) or any(
            "FILLED_SELL_COST_BASIS_MISSING" in error
            for error in broker_recovery_integrity_errors
        )
        reconcile_status = str(reconcile_result.get("status") or "UNKNOWN").upper()
        ack_reconcile_status = str(ack_reconcile_result.get("status") or "UNKNOWN").upper()
        ack_reconcile_failed = bool(
            ack_reconcile_status not in {"OK", "SKIP", "WARN"}
            or int(ack_reconcile_result.get("failed_count") or 0) > 0
            or int(ack_reconcile_result.get("unresolved_error_count", ack_reconcile_result.get("unresolved_count", 0)) or 0) > 0
        )
        ack_unresolved_count = int(ack_reconcile_result.get("unresolved_count") or 0)
        pending_count = max(pending_count, ack_unresolved_count)
        open_order_pending_count = max(
            int(close_order_classification.get("open_order_pending_count") or 0),
            int(ack_reconcile_result.get("open_order_pending_count") or 0),
        )
        reconcile_error_statuses = {
            "CONTRACT_ERROR",
            "FATAL_ERROR",
            "POSITION_PERSIST_ERROR",
            "FILL_ACCOUNTING_INVARIANT_FAILED",
            "RECONCILE_UPDATE_FAILED",
            "EVIDENCE_QUANTITY_REGRESSION",
            "EVIDENCE_QUANTITY_CONFLICT",
            "EVIDENCE_QUANTITY_OVERFLOW",
            "TEMP_ERROR",
        }
        final_balance_unresolved = not offline and (
            reconcile_status == "TEMP_ERROR"
            or str(reconcile_result.get("balance_fetch_status") or "").upper()
            in {"FAILED", "ERROR", "TEMP_ERROR", "INCOMPLETE"}
        )
        if final_balance_unresolved:
            report_consistency = worsen_consistency(report_consistency, "FAILED")
            report_data = daily_report_result.setdefault("report", {})
            report_data["report_consistency"] = report_consistency
            report_data.setdefault("errors", []).append("FINAL_BALANCE_UNRESOLVED")
            report_data["manual_reconcile_required"] = 1
            daily_report_result["status"] = "FAILED_RECONCILE"
        if (
            fills_status in {"DB_ERROR", "EVIDENCE_QUANTITY_REGRESSION"}
            or position_snapshot_error
            or reconcile_status in reconcile_error_statuses
            or ack_reconcile_failed
            or broker_recovery_integrity_errors
            or missing_sell_cost_basis
        ):
            report_consistency = worsen_consistency(report_consistency, "FAILED")
            (daily_report_result.get("report") or {})["report_consistency"] = report_consistency
        report_failed = (
            daily_report_result.get("status") not in {"OK", "OK_WITH_WARNINGS", "WARNING_OPEN_ORDER_PENDING"}
            or bool((daily_report_result.get("report") or {}).get("errors"))
            or report_consistency != "OK"
        )
        if fills_status in {"CONTRACT_ERROR", "DB_ERROR", "EVIDENCE_QUANTITY_REGRESSION"}:
            status = "ERROR"
        elif reconcile_status in reconcile_error_statuses:
            status = "ERROR"
        elif ack_reconcile_failed:
            status = "ERROR"
        elif broker_recovery_integrity_errors or missing_sell_cost_basis:
            status = "ERROR"
        elif position_snapshot_error:
            status = "ERROR"
        elif report_failed:
            status = "ERROR"
        elif close_order_classification.get("status") == "ERROR":
            status = "ERROR"
        elif pending_count > 0:
            status = "DEGRADED_ACK_UNRESOLVED"
        elif open_order_pending_count > 0:
            status = "OK_WITH_WARNINGS"
            logger.warning(
                "[US_CLOSE][ORDER_RECONCILE][SUMMARY] ack_total=%s fill_confirmed=%s balance_confirmed=%s "
                "open_order_pending=%s cancelled=%s expired=%s unresolved_error=0 "
                "status=WARNING_OPEN_ORDER_PENDING exit_code=0",
                ack_reconcile_result.get("pending_count", 0), ack_reconcile_result.get("confirmed_count", 0),
                ack_reconcile_result.get("balance_reconcile_count", 0), open_order_pending_count,
                ack_reconcile_result.get("cancelled_count", 0), ack_reconcile_result.get("expired_count", 0),
            )
        elif (
            fills_status not in ("OK", "SKIP") or reconcile_status not in ("OK", "SKIP")
            or broker_recovery_health.get("historical_recovery_unresolved")
        ):
            status = "OK_WITH_WARNINGS"

        # Independently report any approved US_STANDARD portfolio giveback
        # episode. Close never fabricates a filled order or retries UNKNOWN.
        portfolio_guard_close = {"status": "OFF", "orders_checked": 0}
        if os.getenv("US_PORTFOLIO_GUARD_ACTIVE", "0") == "1":
            try:
                from trader.us.portfolio_profit_guard_store import (
                    portfolio_guard_close_health,
                )
                portfolio_guard_close = portfolio_guard_close_health(
                    env=env, offline=offline,
                )
            except Exception as _guard_close_exc:
                portfolio_guard_close = {
                    "status": "UNVERIFIED", "orders_checked": 0,
                    "manual_reconcile_required": True,
                }
                logger.error(
                    "[US_PORT_GUARD][CLOSE_REPORT_FAIL] type=%s",
                    type(_guard_close_exc).__name__,
                )
            logger.info(
                "[US_PORT_GUARD][CLOSE] status=%s checked=%s",
                portfolio_guard_close.get("status"),
                portfolio_guard_close.get("orders_checked"),
            )
            if portfolio_guard_close.get("status") not in {"WATCH", "COMPLETE"}:
                status = "ERROR"
                report_consistency = worsen_consistency(
                    report_consistency, "FAILED",
                )

        # 10. Final 로그
        if status == "OK":
            logger.info("[US_TRADE_CLOSE][OK]")
        elif status == "OK_WITH_WARNINGS":
            logger.warning(
                "[US_TRADE_CLOSE][WARNINGS] fills_status=%s reconcile_status=%s",
                fills_status,
                reconcile_status,
            )
        else:
            logger.error(
                "[US_TRADE_CLOSE][ERROR] final_status=ERROR fills_status=%s reconcile_status=%s fills_error=%s position_snapshot_error=%s",
                fills_status,
                reconcile_status,
                fills_error,
                position_snapshot_error,
            )

        return {
            "status": status,
            "fills_status": fills_status,
            "fills_error": fills_error,
            "fills_count": len(fills),
            "positions_count": len(positions),
            "reconcile_status": reconcile_status,
            "ack_reconcile_status": ack_reconcile_status,
            "ack_reconcile_result": ack_reconcile_result,
            "balance": balance,
            "account_summary_observation": account_summary,
            "close_entry_enabled": close_entry_enabled,
            "order_final_classification": close_order_classification.get("orders", []),
            "order_final_classification_counts": close_order_classification.get("counts", {}),
            "pending_order_count": close_order_classification.get("pending_order_count", 0),
            "open_order_pending_count": open_order_pending_count,
            "daily_report_status": daily_report_result.get("status"),
            "report_consistency": report_consistency,
            "close_integrity_status": (daily_report_result.get("report") or {}).get("close_integrity_status", "UNKNOWN"),
            "native_close_phase_diagnostics": (daily_report_result.get("report") or {}).get("native_close_phase_diagnostics", {"status": "NOT_RECORDED"}),
            "session_phase_diagnostics": (daily_report_result.get("report") or {}).get("session_phase_diagnostics", {}),
            "position_snapshot_error": position_snapshot_error,
            "broker_recovery_health": broker_recovery_health,
            "portfolio_guard_close": portfolio_guard_close,
            "broker_recovery_integrity_errors": broker_recovery_integrity_errors,
            "manual_reconcile_required": bool(
                broker_recovery_integrity_errors or missing_sell_cost_basis
                or report_failed or pending_count > 0
                or (portfolio_guard_close.get("status")
                    not in {"OFF", "WATCH", "COMPLETE"})
            ),
            "reconcile_required": bool(
                broker_recovery_integrity_errors or missing_sell_cost_basis
                or report_failed or pending_count > 0
                or (portfolio_guard_close.get("status")
                    not in {"OFF", "WATCH", "COMPLETE"})
            ),
        }
    finally:
        release_us_session_running_lock(trade_date, "close", run_id=run_id)


def main() -> None:
    from trader.us.utils.logging_utils import setup_us_logging
    setup_us_logging()
    parser = argparse.ArgumentParser(description="US Trade Close Runner")
    parser.add_argument("--env", default="practice")
    parser.add_argument("--offline", action="store_true")
    parser.add_argument("--force-now", dest="force_now", default=None)
    args = parser.parse_args()
    result = run_trade_close(env=args.env, offline=args.offline, force_now=args.force_now)
    if result["status"] == "ERROR":
        sys.exit(1)


if __name__ == "__main__":
    main()
