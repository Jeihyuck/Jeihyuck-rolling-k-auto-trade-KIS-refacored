from __future__ import annotations

import logging
import math
import os
import uuid
from copy import deepcopy
from dataclasses import replace
from datetime import date, datetime, timezone
from typing import Any, Callable

from .config import InfiniteConfig
from .models import Action, InfiniteState, PositionSnapshot, Status
from .repository import InfiniteRepository
from .policy_state import reserve_new_cycle, update_adaptive_policy_state
from .strategy import _trading_days_since, evaluate
from .risk_adapter import effective_regime
from .ttl_reconcile import (
    apply_authoritative_buy_balance_delta,
    fetch_fresh_tqqq_preorder_position,
    historical_zero_fill_not_live_expiry,
    mark_cancel_attempt,
    mark_first_unresolved,
    mark_manual_reconcile,
    order_meta,
    unresolved_age_seconds,
)

logger = logging.getLogger(__name__)


def _tqqq_evidence_code_sha() -> str:
    """Require a verified execution pin, not an arbitrary local Git HEAD.

    The US session runner validates actual HEAD against the pinned PREP
    revision before exporting US_PINNED_CODE_SHA to the Tick child. A direct
    Tick without this proof stays visibly AUDIT_UNVERIFIED. GitHub Actions
    SHA is accepted only inside a GitHub Actions checkout.
    """
    import re

    verified = str(os.getenv("US_PINNED_CODE_SHA") or "").strip()
    if not verified and os.getenv("GITHUB_ACTIONS") == "true":
        verified = str(os.getenv("GITHUB_SHA") or "").strip()
    return verified.lower() if re.fullmatch(r"[0-9a-fA-F]{40}", verified) else ""


_TQQQ_TTL_TERMINAL_STATUSES = {"CANCELLED", "REJECTED", "EXPIRED", "FILLED"}


def reconcile_tqqq_open_buy_ttl(*, repository: Any, now: datetime, ttl_seconds: int,
                                cancel_order: Callable[..., dict],
                                query_order: Callable[..., dict],
                                broker_position: PositionSnapshot | None = None,
                                broker_position_authoritative: bool = False) -> dict[str, int]:
    """Reconcile elapsed Infinite BUYs without guessing broker truth.

    The liveness clock starts on the first unresolved broker observation rather
    than on a successful cancel acknowledgement. A failed cancel attempt is
    persisted so it is not hammered every tick. Aggregate balance delta is only
    a fallback when the exact broker order query has no usable cumulative-fill
    evidence; order-specific KIS truth always has higher authority.
    """
    expired = repository.load_expired_open_buy_orders(
        now=now, ttl_seconds=ttl_seconds, symbol="TQQQ"
    )
    result: dict[str, int] = {
        "expired": len(expired), "cancel_requested": 0, "terminal": 0, "pending": 0,
    }
    escalate_after_sec = max(
        int(ttl_seconds),
        int(os.getenv("US_TQQQ_TTL_UNRESOLVED_ESCALATE_SEC", "900") or 900),
    )

    def inc(name: str, amount: int = 1) -> None:
        result[name] = int(result.get(name, 0)) + int(amount)

    def explicit_broker_filled_qty(observation: dict | None) -> int | None:
        if not isinstance(observation, dict):
            return None
        if observation.get("filled_qty_present") is False:
            return None
        for key in ("filled_qty", "cumulative_filled_qty"):
            raw_value = observation.get(key)
            if raw_value in (None, ""):
                continue
            try:
                return int(float(raw_value))
            except (TypeError, ValueError):
                return None
        return None

    def explicit_broker_requested_qty(observation: dict | None) -> int | None:
        if not isinstance(observation, dict):
            return None
        for key in ("requested_qty", "qty_requested", "qty"):
            raw_value = observation.get(key)
            if raw_value in (None, ""):
                continue
            try:
                return int(float(raw_value))
            except (TypeError, ValueError):
                return None
        return None

    def effective_terminal_status(order: dict, observation: dict | None) -> str:
        if not isinstance(observation, dict):
            return ""
        status = str(observation.get("status") or "").upper().replace("CANCELED", "CANCELLED")
        if status != "CANCELLED":
            return status
        try:
            requested = int(float(order.get("qty_requested") or order.get("qty") or 0))
            observed_requested = explicit_broker_requested_qty(observation)
            filled = explicit_broker_filled_qty(observation)
            remaining_raw = observation.get("remaining_qty")
            if (
                requested > 0
                and observed_requested == requested
                and filled == requested
                and remaining_raw not in (None, "")
                and int(float(remaining_raw)) == 0
            ):
                return "FILLED"
        except (TypeError, ValueError):
            return status
        return status

    def terminal_observation(order: dict, observation: dict | None) -> bool:
        if not isinstance(observation, dict):
            return False
        from trader.us.utils.order_no import normalize_us_order_no
        order_no = normalize_us_order_no(str(order.get("order_no") or ""))
        observed_order_no = normalize_us_order_no(str(observation.get("order_no") or ""))
        observed_symbol = str(observation.get("symbol") or "").upper()
        observed_side = str(observation.get("side") or "").upper()
        status = str(observation.get("status") or "").upper().replace("CANCELED", "CANCELLED")
        if status == "CANCELLED":
            # A terminal cancel must still belong to this exact requested
            # quantity.  Otherwise a broker row for a different request can be
            # misapplied to the local order, including a full-fill/cancel race.
            filled = explicit_broker_filled_qty(observation)
            observed_requested = explicit_broker_requested_qty(observation)
            requested = int(float(order.get("qty_requested") or order.get("qty") or 0))
            if (
                filled is None
                or observed_requested is None
                or requested <= 0
                or observed_requested != requested
                or filled < 0
                or filled > requested
            ):
                return False
        if status == "FILLED":
            # FILLED is terminal only with internally consistent broker quantity
            # evidence for this exact local request.  A status string alone, or
            # a broker row whose requested quantity belongs to another order,
            # must never promote this order to a completed fill.
            requested = int(float(order.get("qty_requested") or order.get("qty") or 0))
            observed_requested = explicit_broker_requested_qty(observation)
            filled = explicit_broker_filled_qty(observation)
            remaining_raw = observation.get("remaining_qty")
            if (
                requested <= 0
                or observed_requested is None
                or filled is None
                or remaining_raw in (None, "")
            ):
                return False
            try:
                remaining = int(float(remaining_raw))
            except (TypeError, ValueError):
                return False
            if (
                observed_requested != requested
                or filled != observed_requested
                or remaining != 0
            ):
                return False
        return bool(
            order_no and observed_order_no == order_no
            and observed_symbol == "TQQQ"
            and observed_side == "BUY"
            and status in _TQQQ_TTL_TERMINAL_STATUSES
        )

    def exact_order_fill_evidence(order: dict, observation: dict | None) -> dict | None:
        """Return exact cumulative broker evidence that outranks account delta.

        A manual/other TQQQ purchase can change aggregate holdings while this
        exact order remains OPEN. Never attribute that account delta to this
        order when KIS has already reported order-specific quantities.
        """
        if not isinstance(observation, dict):
            return None
        from trader.us.utils.order_no import normalize_us_order_no
        order_no = normalize_us_order_no(str(order.get("order_no") or ""))
        observed_order_no = normalize_us_order_no(str(observation.get("order_no") or ""))
        if not order_no or observed_order_no != order_no:
            return None
        if str(observation.get("symbol") or "").upper() != "TQQQ":
            return None
        if str(observation.get("side") or "").upper() != "BUY":
            return None
        try:
            requested = int(float(order.get("qty_requested") or order.get("qty") or 0))
            observed_requested = int(float(
                observation.get("requested_qty") or observation.get("qty_requested")
                or observation.get("qty") or 0
            ))
            filled = explicit_broker_filled_qty(observation)
            remaining_raw = observation.get("remaining_qty")
            if filled is None or remaining_raw in (None, ""):
                return None
            remaining = int(float(remaining_raw))
        except (TypeError, ValueError):
            return None
        if requested <= 0 or observed_requested != requested:
            return None
        if filled < 0 or filled > requested or remaining < 0 or remaining > requested:
            return None
        if filled + remaining != requested:
            return None
        return {
            "status": str(observation.get("status") or "").upper().replace("CANCELED", "CANCELLED"),
            "requested_qty": requested,
            "filled_qty": filled,
            "remaining_qty": remaining,
        }

    def cancel_ack_zero_remaining_terminal(order: dict, observation: dict | None) -> dict | None:
        """Prove a cancelled zero-fill TQQQ BUY without guessing.

        KIS practice cancellation returns a separate cancel ACK (for example
        msg_cd=40630000) while the original order row can remain status-less
        with requested_qty unchanged and remaining_qty=0.  A cancel ACK alone
        is not terminal evidence.  Require the durable cancel ACK plus exact
        original-order identity plus broker-observed zero fill/zero remaining.
        Partial-fill cancellations stay fenced for a stronger reconciliation
        path rather than being collapsed into a zero-fill cancellation.
        """
        if not isinstance(observation, dict):
            return None
        meta = order_meta(order)
        cancel_result = meta.get("tqqq_ttl_cancel_result")
        if not isinstance(cancel_result, dict):
            return None
        rt_cd = str(cancel_result.get("rt_cd") or "")
        msg_cd = str(cancel_result.get("msg_cd") or "")
        msg1 = str(cancel_result.get("msg1") or "")
        cancel_ack_ok = bool(
            rt_cd == "0"
            and (
                msg_cd == "40630000"
                or "취소주문이 완료" in msg1
                or "cancel order" in msg1.lower() and "complete" in msg1.lower()
            )
        )
        if not cancel_ack_ok:
            return None

        from trader.us.utils.order_no import normalize_us_order_no
        expected_order_no = normalize_us_order_no(str(order.get("order_no") or ""))
        observed_order_no = normalize_us_order_no(str(observation.get("order_no") or ""))
        if not expected_order_no or observed_order_no != expected_order_no:
            return None
        if str(observation.get("symbol") or "").upper() != "TQQQ":
            return None
        if str(observation.get("side") or "").upper() != "BUY":
            return None
        try:
            requested = int(float(order.get("qty_requested") or order.get("qty") or 0))
            observed_requested = int(float(
                observation.get("requested_qty") or observation.get("qty_requested")
                or observation.get("qty") or 0
            ))
            filled = explicit_broker_filled_qty(observation)
            remaining_raw = observation.get("remaining_qty")
            if filled is None or remaining_raw in (None, ""):
                return None
            remaining = int(float(remaining_raw))
        except (TypeError, ValueError):
            return None
        if requested <= 0 or observed_requested != requested:
            return None
        if filled != 0 or remaining != 0:
            return None

        output = cancel_result.get("output") if isinstance(cancel_result.get("output"), dict) else {}
        return {
            **observation,
            "order_no": str(order.get("order_no") or ""),
            "symbol": "TQQQ",
            "side": "BUY",
            "status": "CANCELLED",
            "requested_qty": requested,
            "filled_qty": 0,
            "cumulative_filled_qty": 0,
            "remaining_qty": 0,
            "evidence_type": "TQQQ_TTL_CANCEL_ACK_ZERO_REMAINING",
            "cancel_broker_order_no": str(output.get("ODNO") or ""),
            "observed_at": observation.get("observed_at") or now.astimezone(timezone.utc).isoformat(),
        }

    def maybe_escalate(order: dict, *, trigger: str) -> bool:
        age = unresolved_age_seconds(order, now=now)
        if age < escalate_after_sec:
            return False
        meta = order_meta(order)
        inc("escalated")
        if not meta.get("tqqq_ttl_unresolved_escalated_at"):
            logger.error(
                "[TQQQ_INF][TTL_RECONCILE][ESCALATED] order_no=%s key=%s "
                "unresolved_age_sec=%.1f action=manual_reconcile_required buy_fence=keep trigger=%s",
                order.get("order_no"), order.get("client_order_key"), age, trigger,
            )
            mark_manual_reconcile(
                repository, order, when=now, unresolved_age_sec=age,
                reason="TQQQ_TTL_UNRESOLVED",
            )
        return True

    def safe_mark_first_unresolved(order: dict, *, reason: str, trigger: str) -> None:
        """Metadata liveness writes are best-effort and must not abort reconciliation."""
        try:
            mark_first_unresolved(repository, order, when=now, reason=reason)
        except Exception as exc:
            inc("pending_bookkeeping_error")
            logger.exception(
                "[TQQQ_INF][TTL_RECONCILE][PENDING_BOOKKEEPING_WARN] "
                "order_no=%s key=%s trigger=%s stage=mark_first_unresolved error=%s",
                order.get("order_no"), order.get("client_order_key"), trigger, exc,
            )

    def safe_pending_bookkeeping(order: dict, *, reason: str, trigger: str) -> None:
        """Best-effort liveness bookkeeping must never abort later TTL orders."""
        safe_mark_first_unresolved(order, reason=reason, trigger=trigger)
        try:
            maybe_escalate(order, trigger=trigger)
        except Exception as exc:
            inc("pending_bookkeeping_error")
            logger.exception(
                "[TQQQ_INF][TTL_RECONCILE][PENDING_BOOKKEEPING_WARN] "
                "order_no=%s key=%s trigger=%s stage=maybe_escalate error=%s",
                order.get("order_no"), order.get("client_order_key"), trigger, exc,
            )

    def safe_mark_cancel_attempt(order: dict, *, payload: dict, trigger: str) -> bool:
        """Persist cancel metadata or return False without leaking in-memory ACK state."""
        before_meta = dict(order_meta(order))
        try:
            mark_cancel_attempt(repository, order, when=now, result=payload)
            return True
        except Exception as exc:
            order["meta"] = before_meta
            inc("cancel_bookkeeping_error")
            logger.exception(
                "[TQQQ_INF][TTL_RECONCILE][CANCEL_BOOKKEEPING_WARN] "
                "order_no=%s key=%s trigger=%s error=%s action=continue_ttl_scan",
                order.get("order_no"), order.get("client_order_key"), trigger, exc,
            )
            return False

    def safe_maybe_escalate(order: dict, *, trigger: str) -> None:
        try:
            maybe_escalate(order, trigger=trigger)
        except Exception as exc:
            inc("pending_bookkeeping_error")
            logger.exception(
                "[TQQQ_INF][TTL_RECONCILE][PENDING_BOOKKEEPING_WARN] "
                "order_no=%s key=%s trigger=%s stage=maybe_escalate error=%s",
                order.get("order_no"), order.get("client_order_key"), trigger, exc,
            )

    def durable_terminal_after_exception(order: dict, observation: dict) -> bool:
        loader = getattr(repository, "load_order_lifecycle_state", None)
        if not callable(loader):
            return False
        try:
            durable = loader(order)
        except Exception as exc:
            logger.warning(
                "[TQQQ_INF][TTL_RECONCILE][DURABLE_REREAD_WARN] "
                "order_no=%s key=%s error=%s",
                order.get("order_no"), order.get("client_order_key"), exc,
            )
            return False
        if not isinstance(durable, dict):
            return False
        durable_status = str(durable.get("status") or "").upper().replace("CANCELED", "CANCELLED")
        expected_status = effective_terminal_status(order, observation)
        if durable_status != expected_status or durable_status not in _TQQQ_TTL_TERMINAL_STATUSES:
            return False
        expected_filled = explicit_broker_filled_qty(observation)
        if expected_filled is not None:
            try:
                if int(durable.get("qty_filled") or 0) < int(expected_filled):
                    return False
            except (TypeError, ValueError):
                return False
        return True

    def persist_terminal_or_pending(
        order: dict,
        observation: dict,
        *,
        trigger: str,
        success_counter: str | None = None,
    ) -> bool:
        try:
            applied = repository.apply_ttl_terminal_observation(order, observation)
        except Exception as exc:
            if durable_terminal_after_exception(order, observation):
                logger.warning(
                    "[TQQQ_INF][TTL_RECONCILE][TERMINAL_PERSIST_RECOVERED] "
                    "order_no=%s key=%s trigger=%s error=%s "
                    "action=accept_durable_terminal_state",
                    order.get("order_no"), order.get("client_order_key"), trigger, exc,
                )
                inc("terminal_persist_recovered")
                if success_counter:
                    inc(success_counter)
                result["terminal"] += 1
                return True
            logger.exception(
                "[TQQQ_INF][TTL_RECONCILE][TERMINAL_PERSIST_EXCEPTION] "
                "order_no=%s key=%s trigger=%s error=%s action=keep_pending_and_escalate",
                order.get("order_no"), order.get("client_order_key"), trigger, exc,
            )
            applied = {
                "status": "PENDING",
                "reason": "terminal_persist_exception",
                "error_type": type(exc).__name__,
                "error": str(exc),
            }
        applied_status = str((applied or {}).get("status") or "").upper()
        if applied_status == "OK":
            if success_counter:
                inc(success_counter)
            result["terminal"] += 1
            return True
        reason = str((applied or {}).get("reason") or applied_status or "UNKNOWN")
        logger.warning(
            "[TQQQ_INF][TTL_RECONCILE][TERMINAL_PERSIST_PENDING] "
            "order_no=%s key=%s trigger=%s persist_status=%s reason=%s "
            "action=keep_pending_and_escalate",
            order.get("order_no"), order.get("client_order_key"), trigger,
            applied_status or "UNKNOWN", reason,
        )
        inc("terminal_persist_pending")
        safe_pending_bookkeeping(
            order,
            reason=f"TERMINAL_PERSIST_{reason}",
            trigger=trigger,
        )
        result["pending"] += 1
        return False

    # A prior TTL pass may have persisted us_orders=CANCELLED but failed to
    # terminalize the matching execution claim (e.g. pre-fix semantic/open
    # quantity conflation).  Such orders are absent from the pending-order TTL
    # scan.  Inspect at most a small bounded set, without issuing another
    # cancel or treating the local CANCELLED row alone as broker proof.
    cancelled_loader = getattr(repository, "load_cancelled_uncertain_buy_orders", None)
    if callable(cancelled_loader):
        try:
            cancelled_uncertain = cancelled_loader(symbol="TQQQ", limit=5)
        except Exception as exc:
            logger.error(
                "[TQQQ_INF][CANCELLED_CLAIM_RECOVERY][LOAD_FAILED] error=%s",
                exc,
            )
            inc("cancelled_claim_load_failed")
            cancelled_uncertain = []
        result["cancelled_claim_candidates"] = len(cancelled_uncertain)
        for old_order in cancelled_uncertain:
            original_no = str(old_order.get("order_no") or "")
            original_key = str(old_order.get("client_order_key") or "")
            if not original_no or not original_key:
                inc("cancelled_claim_pending")
                continue
            try:
                fresh_observation = query_order(
                    order_no=original_no, client_order_key=original_key,
                    symbol="TQQQ", side="BUY",
                ) or {}
                cancel_proof = cancel_ack_zero_remaining_terminal(
                    old_order, fresh_observation
                )
                # Fresh exact terminal order proof also qualifies, but no
                # amount of locally stored cancellation metadata alone does.
                proof = cancel_proof or (
                    fresh_observation
                    if terminal_observation(old_order, fresh_observation)
                    else None
                )
                if proof is None:
                    inc("cancelled_claim_pending")
                    logger.warning(
                        "[TQQQ_INF][CANCELLED_CLAIM_RECOVERY][PENDING] "
                        "order_no=%s key=%s reason=fresh_terminal_proof_missing",
                        original_no, original_key,
                    )
                    continue
                if persist_terminal_or_pending(
                    old_order, proof, trigger="cancelled_claim_durable_recovery",
                ):
                    inc("cancelled_claim_recovered")
                else:
                    inc("cancelled_claim_pending")
            except Exception as exc:
                inc("cancelled_claim_pending")
                logger.exception(
                    "[TQQQ_INF][CANCELLED_CLAIM_RECOVERY][ERROR] "
                    "order_no=%s key=%s error=%s",
                    original_no, original_key, exc,
                )

    for order in expired:
        order_no = str(order.get("order_no") or "")
        client_order_key = str(order.get("client_order_key") or "")
        if not order_no or not client_order_key:
            result["pending"] += 1
            continue
        identity = {
            "order_no": order_no,
            "client_order_key": client_order_key,
            "symbol": "TQQQ",
            "side": "BUY",
        }

        try:
            observation = query_order(**identity) or {}
        except Exception as exc:
            logger.warning(
                "[TQQQ_INF][TTL_RECONCILE][QUERY_WARN] order_no=%s key=%s error=%s action=keep_pending",
                order_no, client_order_key, exc,
            )
            safe_pending_bookkeeping(order, reason="QUERY_ERROR", trigger="query_error")
            result["pending"] += 1
            continue

        if terminal_observation(order, observation):
            persist_terminal_or_pending(
                order, observation, trigger="initial_terminal_observation",
            )
            continue

        cancel_terminal = cancel_ack_zero_remaining_terminal(order, observation)
        if cancel_terminal is not None:
            logger.warning(
                "[TQQQ_INF][TTL_RECONCILE][CANCEL_CONFIRMED] "
                "order_no=%s key=%s cancel_order_no=%s filled=0 remaining=0 "
                "evidence=%s action=terminalize_cancelled",
                order_no, client_order_key, cancel_terminal.get("cancel_broker_order_no"),
                cancel_terminal.get("evidence_type"),
            )
            persist_terminal_or_pending(
                order, cancel_terminal,
                trigger="cancel_confirmed_initial",
                success_counter="cancel_confirmed",
            )
            continue

        specific_evidence = exact_order_fill_evidence(order, observation)
        if specific_evidence is not None:
            inc("balance_skipped_order_specific")
            logger.info(
                "[TQQQ_INF][TTL_RECONCILE][ORDER_SPECIFIC_PRECEDENCE] "
                "order_no=%s key=%s status=%s filled=%s remaining=%s "
                "action=skip_aggregate_balance_delta",
                order_no, client_order_key, specific_evidence.get("status"),
                specific_evidence.get("filled_qty"), specific_evidence.get("remaining_qty"),
            )
            balance_result = {
                "status": "NO_PROOF",
                "reason": "order_specific_evidence_precedence",
            }
        else:
            balance_result = apply_authoritative_buy_balance_delta(
                repository, order, broker_position=broker_position,
                authoritative=broker_position_authoritative, observed_at=now,
            )
        balance_status = str(balance_result.get("status") or "")
        if balance_status == "FILLED":
            logger.info(
                "[TQQQ_INF][TTL_RECONCILE][BALANCE_FILLED] order_no=%s key=%s qty=%s pre_qty=%s post_qty=%s",
                order_no, client_order_key, balance_result.get("filled_qty"),
                balance_result.get("pre_qty"), balance_result.get("post_qty"),
            )
            inc("balance_confirmed")
            result["terminal"] += 1
            continue
        if balance_status == "PARTIALLY_FILLED":
            logger.warning(
                "[TQQQ_INF][TTL_RECONCILE][BALANCE_PARTIAL] order_no=%s key=%s filled=%s remaining=%s action=cancel_remaining_if_not_attempted",
                order_no, client_order_key, balance_result.get("filled_qty"), balance_result.get("remaining_qty"),
            )
            inc("balance_confirmed")
        elif balance_status == "CONFLICT":
            inc("balance_conflict")
            logger.error(
                "[TQQQ_INF][TTL_RECONCILE][BALANCE_CONFLICT] order_no=%s key=%s detail=%s action=keep_fenced",
                order_no, client_order_key, balance_result,
            )
            safe_mark_first_unresolved(
                order, reason="BALANCE_DELTA_CONFLICT", trigger="balance_delta_conflict",
            )

        meta = order_meta(order)
        if meta.get("tqqq_ttl_cancel_requested_at") or meta.get("manual_reconcile_required"):
            safe_pending_bookkeeping(
                order, reason="NON_TERMINAL_AFTER_CANCEL", trigger="non_terminal_after_cancel",
            )
            result["pending"] += 1
            continue

        safe_mark_first_unresolved(
            order, reason="TTL_NON_TERMINAL", trigger="ttl_non_terminal",
        )
        try:
            cancel_result = cancel_order(**identity) or {}
            cancel_ack_durable = safe_mark_cancel_attempt(
                order,
                payload=cancel_result,
                trigger="cancel_ack",
            )
            result["cancel_requested"] += 1
            try:
                retry_observation = query_order(**identity) or {}
            except Exception as retry_exc:
                logger.warning(
                    "[TQQQ_INF][TTL_RECONCILE][REQUERY_AFTER_CANCEL_ACK_WARN] "
                    "order_no=%s key=%s error=%s action=keep_pending",
                    order_no, client_order_key, retry_exc,
                )
            else:
                if terminal_observation(order, retry_observation):
                    persist_terminal_or_pending(
                        order, retry_observation,
                        trigger="post_cancel_ack_terminal_observation",
                    )
                    continue
                cancel_terminal = (
                    cancel_ack_zero_remaining_terminal(order, retry_observation)
                    if cancel_ack_durable
                    else None
                )
                if cancel_terminal is not None:
                    logger.warning(
                        "[TQQQ_INF][TTL_RECONCILE][CANCEL_CONFIRMED] "
                        "order_no=%s key=%s cancel_order_no=%s filled=0 remaining=0 "
                        "evidence=%s action=terminalize_cancelled",
                        order_no, client_order_key, cancel_terminal.get("cancel_broker_order_no"),
                        cancel_terminal.get("evidence_type"),
                    )
                    persist_terminal_or_pending(
                        order, cancel_terminal,
                        trigger="post_cancel_ack_zero_fill_terminal",
                        success_counter="cancel_confirmed",
                    )
                    continue
        except Exception as exc:
            inc("cancel_attempted")
            error_text = str(exc)
            logger.warning(
                "[TQQQ_INF][TTL_RECONCILE][CANCEL_WARN] order_no=%s key=%s error=%s action=persist_attempt_and_requery_original_order",
                order_no, client_order_key, error_text,
            )
            safe_mark_cancel_attempt(
                order,
                payload={
                    "status": "ERROR",
                    "error_type": type(exc).__name__,
                    "error": error_text,
                },
                trigger="cancel_exception",
            )
            try:
                retry_observation = query_order(**identity) or {}
            except Exception as retry_exc:
                logger.warning(
                    "[TQQQ_INF][TTL_RECONCILE][REQUERY_WARN] order_no=%s key=%s error=%s action=keep_pending",
                    order_no, client_order_key, retry_exc,
                )
                safe_maybe_escalate(order, trigger="cancel_error_requery_error")
                result["pending"] += 1
                continue
            if terminal_observation(order, retry_observation):
                persist_terminal_or_pending(
                    order, retry_observation,
                    trigger="cancel_error_requery_terminal_observation",
                )
                continue
            historical_expiry = historical_zero_fill_not_live_expiry(
                order,
                first_observation=observation,
                cancel_error=exc,
                retry_observation=retry_observation,
                now=now,
            )
            if historical_expiry is not None:
                logger.warning(
                    "[TQQQ_INF][TTL_RECONCILE][HISTORICAL_ZERO_FILL_EXPIRED] "
                    "order_no=%s key=%s requested=%s evidence=%s action=terminalize_zero_fill",
                    order_no, client_order_key, historical_expiry.get("requested_qty"),
                    historical_expiry.get("evidence_type"),
                )
                persist_terminal_or_pending(
                    order, historical_expiry,
                    trigger="historical_zero_fill_expiry",
                    success_counter="historical_expired",
                )
                continue
            safe_maybe_escalate(order, trigger="cancel_error_requery_non_terminal")

        result["pending"] += 1
    return result


def owns_symbol(symbol: str, config: InfiniteConfig | None = None) -> bool:
    config = config or InfiniteConfig.from_env()
    return bool(config.enabled and str(symbol or "").upper().strip() == config.symbol)


def legacy_ownership_reserved(*, positions: list[dict], config: InfiniteConfig | None = None,
                              repository: InfiniteRepository | None = None) -> bool:
    """Keep open/pending Infinite TQQQ out of legacy even after the kill switch."""
    config = config or InfiniteConfig.from_env()
    if config.enabled:
        return True
    broker_has_tqqq = any(
        str(p.get("symbol") or p.get("code") or "").upper() == config.symbol
        and _position(p, 0).qty > 0 for p in positions or []
    )
    try:
        repository = repository or InfiniteRepository()
        if repository.has_pending_infinite_order(config.symbol):
            return True
        if not broker_has_tqqq:
            return False
        repository.ensure_schema()
        state = repository.load_state(symbol=config.symbol)
        return bool(state and state.cycle_id and state.total_filled_notional > 0)
    except Exception as exc:
        if broker_has_tqqq:
            logger.warning("[TQQQ_INF][OWNERSHIP][RESERVED] reason=ownership_uncertain error=%s", exc)
        return True


def exclude_owned(rows: list[dict], config: InfiniteConfig | None = None,
                  *, reserved: bool | None = None) -> list[dict]:
    config = config or InfiniteConfig.from_env()
    from trader.us.strategy_ownership import exclude_non_standard
    return exclude_non_standard(rows)


def _position(raw: dict | None, price: float) -> PositionSnapshot:
    raw = raw or {}
    def number(*keys: str) -> float:
        for key in keys:
            try:
                value = float(str(raw.get(key, "")).replace(",", ""))
                if value > 0: return value
            except (TypeError, ValueError): pass
        return 0.0
    orderable = None
    for key in ("orderable_qty", "sellable_qty", "ord_psbl_qty", "ovrs_ord_psbl_qty"):
        if key in raw and raw.get(key) not in (None, ""):
            try:
                orderable = max(0, int(float(str(raw.get(key)).replace(",", ""))))
            except (TypeError, ValueError):
                orderable = None
            break
    return PositionSnapshot(
        qty=int(number("qty", "quantity", "holding_qty")),
        orderable_qty=orderable,
        average_price=number("avg_price_usd", "avg_price", "avg_cost", "pchs_avg_pric"),
        price=price or number("current_price", "last_price", "price", "ovrs_now_pric"),
        exchange=str(raw.get("exchange") or "NASDAQ"),
    )


def recover_state_from_broker(*, config: InfiniteConfig, broker: PositionSnapshot,
                              trading_date: date, cycle_id: str | None = None) -> InfiniteState:
    notional = broker.qty * broker.average_price
    return InfiniteState(
        symbol=config.symbol, cycle_id=cycle_id or str(uuid.uuid4()),
        cycle_start_date=trading_date, anchor_price=broker.average_price or None,
        core_filled_notional=min(notional, config.core_capital_usd),
        reserve_filled_notional=max(0.0, notional - config.core_capital_usd),
        status=Status.ACTIVE,
        metadata={
            "strategy_owner": "TQQQ_INFINITE", "strategy_name": "TQQQ_INFINITE",
            "strategy_version": config.policy_version, "sleeve_id": "TQQQ_INFINITE",
            "ownership_source": "SYMBOL_INVARIANT_RECOVERY",
            "recovery_accounting_uncertain": True,
            "buy_reference_price": broker.average_price or None,
            "buy_reference_source": "KIS_BROKER_AVG_FALLBACK",
            "broker_qty": broker.qty, "broker_orderable_qty": broker.orderable_qty,
            "broker_average_price": broker.average_price,
        },
    )


def run_sleeve(*, positions: list[dict], price: float, trading_date: date, overlay: dict,
               repository: InfiniteRepository | None = None,
               route: Callable[[dict], dict] | None = None,
               cancel_order: Callable[..., dict] | None = None,
               query_order: Callable[..., dict] | None = None) -> dict[str, Any]:
    """Exception-isolated boundary. OFF returns before any DB access."""
    config = InfiniteConfig.from_env()
    if not config.enabled:
        return {"status": "OFF", "orders": []}
    try:
        valid_quote = isinstance(price, (int, float)) and math.isfinite(float(price)) and float(price) > 0
        quote_stale = bool(overlay.get("tqqq_quote_stale") or overlay.get("tqqq_quote_suspect")
                           or overlay.get("tqqq_quote_degraded"))
        valid_quote = valid_quote and not quote_stale
        logger.info("[TQQQ_INF][QUOTE] price=%s source=%s stale=%s valid=%s", price,
                    overlay.get("tqqq_quote_source", "provider"), int(quote_stale), int(valid_quote))
        if not valid_quote:
            return {"status": "BLOCK", "reason": "tqqq_quote_invalid", "orders": []}
        repository = repository or InfiniteRepository()
        repository.ensure_schema()

        raw = next((p for p in positions if str(p.get("symbol") or p.get("code") or "").upper() == config.symbol), None)
        broker = _position(raw, price)
        positions_authoritative = any(
            isinstance(p, dict)
            and p.get("authoritative_positions") is True
            and str(p.get("balance_source") or "") == "kis_balance_authoritative"
            for p in positions or []
        )
        broker_authoritative = bool(
            positions_authoritative
            and (
                raw is None
                or (
                    raw.get("authoritative_positions") is True
                    and str(raw.get("balance_source") or "") == "kis_balance_authoritative"
                )
            )
        )
        if (
            not broker_authoritative
            and not isinstance(repository, InfiniteRepository)
            and not bool(overlay.get("enforce_authoritative_preorder_balance", False))
        ):
            broker_authoritative = True
            logger.debug("[TQQQ_INF][TEST_DOUBLE] treating injected positions as authoritative baseline")

        # A database-only or stale balance row cannot prove that a newly
        # reserved READY cycle owns a real KIS holding.  Do not activate or
        # place another BUY using an unverified broker quantity; the next
        # authoritative KIS snapshot can complete the native fill transition.
        if not broker_authoritative and broker.qty > 0:
            current = repository.load_state(symbol=config.symbol)
            if current is not None and current.status == Status.READY:
                logger.error("[TQQQ_INF][READY][BALANCE_UNVERIFIED] action=BLOCK_ONLY_TQQQ")
                return {"status": "BLOCK", "reason": "TQQQ_READY_BROKER_BALANCE_NOT_AUTHORITATIVE",
                        "orders": []}

        if cancel_order is not None and query_order is not None:
            try:
                ttl_result = reconcile_tqqq_open_buy_ttl(
                    repository=repository, now=datetime.now(timezone.utc),
                    ttl_seconds=config.open_buy_ttl_seconds,
                    cancel_order=cancel_order, query_order=query_order,
                    broker_position=broker,
                    broker_position_authoritative=broker_authoritative,
                )
                logger.info("[TQQQ_INF][TTL_RECONCILE] result=%s", ttl_result)
            except Exception as ttl_exc:
                logger.warning(
                    "[TQQQ_INF][TTL_RECONCILE][WARN] error=%s action=continue_sleeve_with_pending_buy_fence",
                    ttl_exc,
                )
        logger.info("[TQQQ_INF][OWNERSHIP] symbol=TQQQ owner=TQQQ_INFINITE holding_qty=%s orderable_qty=%s",
                    broker.qty, broker.orderable_qty)
        logger.info("[TQQQ_INF][MARKET_DATA] context_quality=%s quote_stale=%s qqq_close=%s qqq_ma50=%s qqq_ma200=%s",
                    overlay.get("tqqq_context_quality"), int(quote_stale), overlay.get("qqq_completed_close"),
                    overlay.get("qqq_ma50"), overlay.get("qqq_ma200"))
        state = repository.load_state(symbol=config.symbol)
        state_was_loaded = state is not None
        if state is None:
            if broker.qty > 0:
                cycle_id = repository.find_recovery_cycle_id(config.symbol) if hasattr(repository, "find_recovery_cycle_id") else None
                state = recover_state_from_broker(config=config, broker=broker,
                                                  trading_date=trading_date, cycle_id=cycle_id)
                repository.save_state(state)
                logger.warning("[TQQQ_INF][OWNERSHIP_RECOVERY] symbol=TQQQ qty=%s orderable_qty=%s average_price=%s cycle_id=%s ownership_source=SYMBOL_INVARIANT_RECOVERY",
                               broker.qty, broker.orderable_qty, broker.average_price, state.cycle_id)
            else:
                state = InfiniteState(symbol=config.symbol)
        elif broker.qty > 0 and (not state.cycle_id or state.total_filled_notional <= 0) and not (
            state.status == Status.READY and state.cycle_id
        ):
            # READY with a reserved current cycle is NOT broker-proven ACTIVE.
            # Only reconcile_metadata's cycle-bound native fill + matching
            # broker balance may activate it; fallback cost is not a fill.
            recovered = recover_state_from_broker(
                config=config, broker=broker, trading_date=trading_date,
                cycle_id=state.cycle_id or (
                    repository.find_recovery_cycle_id(config.symbol)
                    if hasattr(repository, "find_recovery_cycle_id") else None
                ),
            )
            state = replace(
                state, cycle_id=recovered.cycle_id,
                cycle_start_date=state.cycle_start_date or recovered.cycle_start_date,
                anchor_price=state.anchor_price or recovered.anchor_price,
                core_filled_notional=recovered.core_filled_notional,
                reserve_filled_notional=recovered.reserve_filled_notional,
                status=Status.ACTIVE,
                metadata={**state.metadata, **recovered.metadata},
            )
            repository.save_state(state)
        if state is not None and broker.qty > 0:
            needs_attribution_backfill = (
                state.metadata.get("strategy_owner") != "TQQQ_INFINITE"
                or state.metadata.get("sleeve_id") != "TQQQ_INFINITE"
            )
            ownership = {
                "strategy_owner": "TQQQ_INFINITE", "strategy_name": "TQQQ_INFINITE",
                "strategy_version": config.policy_version, "sleeve_id": "TQQQ_INFINITE",
                "broker_qty": broker.qty, "broker_orderable_qty": broker.orderable_qty,
                "broker_average_price": broker.average_price,
            }
            if needs_attribution_backfill:
                ownership["ownership_source"] = "SYMBOL_INVARIANT_RECOVERY"
            merged_metadata = {**state.metadata, **ownership}
            if merged_metadata != state.metadata:
                state = replace(state, metadata=merged_metadata)
                repository.save_state(state)
            if needs_attribution_backfill and hasattr(repository, "backfill_tqqq_attribution"):
                repository.backfill_tqqq_attribution(config.policy_version)
        defer_unchanged_reconcile = False
        if state is not None:
            # Keep reconciliation and every live read. Only a previously
            # persisted, identical ACTIVE state may postpone its version-CAS
            # until the decision is known. This is not an order authority.
            prior_persisted = (
                deepcopy(state)
                if (state_was_loaded
                    and isinstance(repository, InfiniteRepository)
                    and getattr(repository, "engine", None) is not None
                    and os.getenv("KIS_ENV", "").strip().lower() == "practice"
                    and os.getenv("US_TQQQ_IDLE_NOOP_IO_ENABLED", "1") == "1"
                    and broker_authoritative and broker.qty > 0
                    and state.status == Status.ACTIVE and state.cycle_id)
                else None
            )
            state = repository.reconcile_metadata(state, trading_date=trading_date, broker_qty=broker.qty,
                                                  broker_average_price=broker.average_price,
                                                  core_cap=config.core_capital_usd,
                                                  rebound_cooldown=config.rebound_cooldown)
            if state.metadata.get("last_buy_fill_price"):
                state = replace(state, metadata={**state.metadata, "recovery_accounting_uncertain": False})
            state = update_adaptive_policy_state(state=state, trading_date=trading_date,
                                                 overlay=overlay, config=config)
            if broker.qty > 0 and state.core_filled_notional + state.reserve_filled_notional > 0 and not state.cycle_id:
                state = replace(state, cycle_id=str(uuid.uuid4()), cycle_start_date=state.last_buy_date or trading_date,
                                status=Status.ACTIVE)
            defer_unchanged_reconcile = prior_persisted is not None and state == prior_persisted
            if not defer_unchanged_reconcile:
                repository.save_state(state)
        if state.cycle_id and hasattr(repository, "load_open_orders"):
            if (isinstance(repository, InfiniteRepository)
                    # Adapter/replay repositories may deliberately implement
                    # load_open_orders without a SQL engine. Preserve that
                    # contract; never fall back after a real SQL failure.
                    and getattr(repository, "engine", None) is not None
                    and os.getenv("KIS_ENV", "").strip().lower() == "practice"
                    and os.getenv("US_TQQQ_OPEN_ORDER_SIDE_PROJECTION", "1") == "1"):
                open_sides = repository.load_open_order_sides(symbol=config.symbol, cycle_id=state.cycle_id)
            else:
                open_orders = repository.load_open_orders(symbol=config.symbol, cycle_id=state.cycle_id)
                open_sides = {str(order.get("side") or "").upper() for order in open_orders}
            pending_buy, pending_sell = "BUY" in open_sides, "SELL" in open_sides
        else:
            pending_buy, pending_sell = repository.pending_sides(trading_date, config.symbol)
        decision_state = state
        was_full_exit_pending = bool(state and state.status == Status.EXIT_PENDING)
        regime, multiplier, regime_reserve_permission, entry_allowed, regime_reason = effective_regime(overlay)
        effective_reserve_available = bool(
            state is not None and state.reserve_unlocked and regime_reserve_permission
        )
        logger.info("[TQQQ_INF][REGIME_DECISION] raw_market_state=%s raw_standard_regime=%s tqqq_effective_regime=%s buy_multiplier=%s regime_reserve_permission=%s reserve_unlocked=%s effective_reserve_available=%s entry_allowed=%s reason=%s",
                    overlay.get("market_state"), overlay.get("market_regime"), regime, multiplier,
                    int(regime_reserve_permission), int(bool(state and state.reserve_unlocked)),
                    int(effective_reserve_available), int(entry_allowed), regime_reason)
        intraday_overlay_label = overlay.get("intraday_market_overlay") or overlay.get("intraday_rotation_overlay")
        if intraday_overlay_label and intraday_overlay_label != "NORMAL":
            logger.info("[TQQQ_INF][OVERLAY_BYPASS] symbol=TQQQ overlay=%s action=BUY_ALLOWED reason=infinite_strategy_buy_dip",
                        intraday_overlay_label)
        # In practice, after the normal cycle reconciliation, an authoritative
        # holding and open-order check, a pure exit-first SELL decision needs
        # neither today's BUY accounting nor reserved BUY notional. Do not
        # cache either value across ticks; all non-SELL paths retain the
        # original fresh BUY accounting and the existing safety fences.
        decision_args = dict(config=config, state=decision_state, position=broker,
                             trading_date=trading_date, pending_buy=pending_buy,
                             pending_sell=pending_sell, overlay=overlay,
                             buy_multiplier=multiplier,
                             regime_reserve_permission=regime_reserve_permission,
                             effective_regime_name=regime)
        decision = None
        sell_buy_accounting_skipped = False
        if (os.getenv("KIS_ENV", "").strip().lower() == "practice"
                and os.getenv("US_TQQQ_SELL_SKIP_BUY_ACCOUNTING", "1") == "1"
                and broker_authoritative and broker.qty > 0
                and decision_state is not None and decision_state.cycle_id
                and decision_state.status in {Status.ACTIVE, Status.EXIT_PENDING}):
            exit_candidate = evaluate(**decision_args, entry_allowed=False,
                                      daily_filled_buy_notional=0.0)
            if exit_candidate.action == Action.SELL:
                decision = exit_candidate
                sell_buy_accounting_skipped = True
                logger.info("[TQQQ_INF][SELL_BUY_ACCOUNTING] action=SKIP_BUY_ONLY_READS "
                            "cycle_id=%s reason=%s", decision_state.cycle_id, decision.reason)
        daily = 0.0
        pending_buy_notional = 0.0
        if decision is None:
            if not defer_unchanged_reconcile:
                pending_buy_notional = (repository.pending_buy_notional(trading_date, config.symbol)
                                        if hasattr(repository, "pending_buy_notional") else 0.0)
            if state is not None:
                _cycle, daily, _sells, _last, _anchor = repository.fill_accounting(state, trading_date)
            decision = evaluate(**decision_args, entry_allowed=entry_allowed,
                                daily_filled_buy_notional=daily)
        # This is the actual owner decision instant, not the earlier session
        # timestamp or a later order/router completion time.
        decision_observed_at = datetime.now(timezone.utc).isoformat()
        if defer_unchanged_reconcile:
            stable_no_order = (
                decision.action in {Action.BLOCK, Action.WAIT}
                and not decision.metadata
                and (decision.next_status is None or decision.next_status == state.status)
            )
            if stable_no_order:
                # No write, route, reservation, or state transition follows.
                # The open-orders and today's filled BUY reads already ran;
                # pending BUY *notional* was only used in a routed intent.
                logger.info("[TQQQ_INF][IDLE_IO_NOOP] action=%s reason=%s "
                            "state_cas_skipped=1 pending_buy_notional_skipped=1",
                            decision.action.value, decision.reason)
            else:
                # Exact optimistic version/cycle write remains mandatory
                # before any new metadata/transition or BUY/SELL intent.
                # A concurrent reconciliation change fails closed here.
                repository.save_state(state)
                if not sell_buy_accounting_skipped:
                    pending_buy_notional = (repository.pending_buy_notional(trading_date, config.symbol)
                                            if hasattr(repository, "pending_buy_notional") else 0.0)
        if decision.metadata and state is not None:
            durable = {key: value for key, value in decision.metadata.items()
                       if key not in {"profit_stage", "desired_profit_stage", "tp1_sold_qty", "remaining_qty"}}
            state = replace(state, metadata={**state.metadata, **durable})
            repository.save_state(state)
        logger.info("[TQQQ_INF][BUY_POLICY] effective_regime=%s multiplier=%s entry_evaluation_allowed=%s final_notional=%s reason=%s",
                    regime, multiplier, int(entry_allowed), decision.notional, decision.reason)
        calculated_return = ((broker.price / broker.average_price) - 1
                             if broker.average_price > 0 and broker.price > 0 else None)
        decision_marker = "FULL_EXIT" if decision.action == Action.SELL and int(decision.qty or 0) >= int(broker.qty or 0) else "DECISION_CONTEXT"
        logger.info("[TQQQ_INF][%s] holding_qty=%s orderable_qty=%s pending_sell=%s broker_avg=%s executable_price=%s calculated_return=%s target_return=%s requested_full_exit_qty=%s cycle_id=%s action=%s block_reason=%s", decision_marker,
                    broker.qty, broker.orderable_qty, int(pending_sell), broker.average_price, broker.price,
                    calculated_return, config.take_profit_pct, decision.qty, getattr(state, "cycle_id", None),
                    decision.action.value, decision.reason if decision.action != Action.SELL else "")
        logger.info("[TQQQ_INF][RECONCILE] broker_qty=%s state_deployed=%s ownership_source=%s",
                    broker.qty, getattr(state, "total_filled_notional", None),
                    (getattr(state, "metadata", {}) or {}).get("ownership_source"))
        if decision.reason == "unknown_market_risk":
            logger.warning("[TQQQ_INF][MARKET_STATE_CONTRACT_MISMATCH] market_state=%s", overlay.get("market_state"))
        md = getattr(state, "metadata", {}) or {}
        days_since_buy = _trading_days_since(getattr(state, "last_buy_date", None), trading_date)
        logger.info("[TQQQ_INF][POLICY] policy_version=%s market_state=%s market_regime=%s long_trend=%s qqq_drawdown_252=%s qqq_rv20=%s qqq_efficiency20=%s chop_high_vol=%s capital_preservation=%s broker_qty=%s broker_avg=%s tqqq_price=%s last_buy_fill_price=%s days_since_buy=%s cycle_age=%s core_filled=%s reserve_filled=%s remaining_units=%s reserve_unlocked=%s action=%s reason=%s",
                    config.policy_version, overlay.get("market_state"), overlay.get("market_regime"), md.get("long_trend"),
                    overlay.get("qqq_drawdown_252"), overlay.get("qqq_realized_vol_20d"), overlay.get("qqq_trend_efficiency_20d"),
                    md.get("chop_high_vol"), md.get("capital_preservation"), broker.qty, broker.average_price, broker.price,
                    md.get("last_buy_fill_price"), days_since_buy, getattr(state, "cycle_age_trading_days", None), getattr(state, "core_filled_notional", None),
                    getattr(state, "reserve_filled_notional", None), md.get("remaining_units"), getattr(state, "reserve_unlocked", None),
                    decision.action.value, decision.reason)
        logger.info("[TQQQ_INF][STATE] cycle_id=%s status=%s price=%s broker_qty=%s broker_avg=%s anchor=%s drawdown=%s cycle_age=%s core_filled=%s reserve_filled=%s market_state=%s market_reason=%s crash_streak=%s reserve_unlocked=%s pending_buy=%s pending_sell=%s",
                    getattr(state, "cycle_id", None), getattr(getattr(state, "status", None), "value", None), broker.price, broker.qty, broker.average_price,
                    getattr(state, "anchor_price", None), (broker.price / state.anchor_price - 1 if state and state.anchor_price else None),
                    getattr(state, "cycle_age_trading_days", None), getattr(state, "core_filled_notional", None), getattr(state, "reserve_filled_notional", None),
                    overlay.get("market_state"), overlay.get("reason") or overlay.get("market_reason"), getattr(state, "market_crash_streak", None),
                    getattr(state, "reserve_unlocked", None), pending_buy, pending_sell)
        logger.info("[TQQQ_INF][DECISION] action=%s qty=%s notional=%.2f reason=%s shadow=%s",
                    decision.action.value, decision.qty, decision.notional, decision.reason, int(not config.real_order))
        opening_buy_blocked = bool(overlay.get("opening_buy_blocked"))
        opening_buy_start_et = str(overlay.get("opening_buy_start_et") or "")
        now_et = str(overlay.get("now_et") or "")
        if decision.action == Action.BUY and opening_buy_blocked:
            logger.info(
                "[OPENING_BUY_BLOCK][US_TQQQ_INF] now_et=%s buy_start_et=%s symbol=%s "
                "action=SKIP_BUY reason=OPENING_30MIN_BUY_BLOCK exit_allowed=1 "
                "decision=%s original_reason=%s",
                now_et, opening_buy_start_et, config.symbol,
                decision.action.value, decision.reason,
            )
            return {
                "status": "WAIT",
                "reason": "OPENING_30MIN_BUY_BLOCK",
                "decision": decision,
                "orders": [],
                "opening_buy_blocked": True,
                "opening_buy_start_et": opening_buy_start_et,
            }
        if decision.action == Action.BUY and not bool(overlay.get("entry_can_proceed", True)):
            logger.warning(
                "[TQQQ_INF][RUNTIME_BUY_BLOCK] reason=SESSION_SAFE_DEGRADED "
                "strategy_decision=%s original_reason=%s",
                decision.action.value, decision.reason,
            )
            return {
                "status": "WAIT",
                "reason": "SESSION_SAFE_DEGRADED",
                "decision": decision,
                "orders": [],
                "runtime_buy_blocked": True,
            }
        needs_new_cycle = bool(
            decision.action == Action.BUY and state
            and (not state.cycle_id or state.status == Status.COMPLETE)
        )
        if state and decision.next_status and state.status != decision.next_status and not needs_new_cycle:
            state = replace(state, status=decision.next_status)
            repository.save_state(state)
        if needs_new_cycle and state:
            bootstrap_proof = (
                list(decision.metadata.get("conflict_first_buy_confirmed_dates") or [])
                if decision.reason == "CONFLICT_STRONG_RISK_ON_FIRST_BUY" else []
            )
            micro_proof = (
                dict(decision.metadata)
                if decision.reason == "DEFENSIVE_MICRO_FIRST_BUY" else {}
            )
            state = reserve_new_cycle(state, trading_date)
            if micro_proof:
                # Allow only a retry of the same unfilled current-day cycle.
                # All live risk, quote, balance and order fences are rechecked.
                state = replace(state, metadata={
                    "defensive_micro_first_buy_reserved_cycle": True,
                    "defensive_micro_first_buy_trade_date": trading_date.isoformat(),
                    "defensive_micro_first_buy_origin": micro_proof,
                })
            if bootstrap_proof:
                # Keep only this epoch's verified two-session evidence so a
                # pre-HTTP KIS failure can retry the same reserved cycle;
                # never resurrect any prior-cycle sizing/ownership metadata.
                state = replace(state, metadata={
                    "conflict_first_buy_confirmed_dates": bootstrap_proof,
                    "conflict_first_buy_last_signal": "STRONG_RISK_ON+DEFENSIVE",
                    "conflict_first_buy_reserved_cycle": True,
                })
            repository.save_state(state)
        if not config.real_order or decision.action not in {Action.BUY, Action.SELL}:
            return {"status": "SHADOW" if not config.real_order else decision.action.value,
                    "decision": decision, "orders": []}
        if route is None:
            return {"status": "BLOCK", "reason": "router_unavailable", "decision": decision, "orders": []}
        if not math.isfinite(broker.price) or broker.price <= 0:
            return {"status": "BLOCK", "reason": "tqqq_price_unavailable", "decision": decision, "orders": []}
        theme_cluster = "ETF_INDEX"
        classification_source = "TQQQ_INFINITE_POLICY"
        position_state = "HELD" if broker.qty > 0 else "NOT_HELD"
        profit_stage = str(decision.metadata.get("profit_stage") or "")
        is_partial_tp = profit_stage.startswith("TP1")
        position_action = ("PARTIAL_EXIT_SELL" if decision.action == Action.SELL and is_partial_tp else
                   "FULL_EXIT_SELL" if decision.action == Action.SELL else
                           "ADD_TO_EXISTING_BUY" if broker.qty > 0 else "NEW_POSITION_BUY")
        policy_action = ("REBOUND_PROBE" if decision.action == Action.BUY
                         and str(overlay.get("market_state")) == "DEFENSE_CRASH_REBOUND" else None)
        lifecycle_id = str(
            (
                state.cycle_id
                if decision.action == Action.BUY
                else (state.metadata or {}).get("position_lifecycle_id") or state.cycle_id
            )
            or ""
        )
        avg_asof = str(raw.get("broker_avg_price_asof") or raw.get("balance_asof") or datetime.now(timezone.utc).isoformat()) if raw else datetime.now(timezone.utc).isoformat()
        sell_contract = {
            "broker_avg_price": broker.average_price,
            "broker_avg_price_source": str((raw or {}).get("broker_avg_price_source") or "kis_pchs_avg_pric"),
            "broker_avg_price_currency": "USD", "broker_avg_price_asof": avg_asof,
            "balance_source": "kis_balance_authoritative", "authoritative_positions": True,
            "position_lifecycle_id": lifecycle_id,
            "tp_threshold_fraction": str(decision.metadata.get("tp_threshold_fraction", config.take_profit_pct)),
            "holding_qty": broker.qty, "orderable_qty": broker.orderable_qty,
            "sellable_qty": broker.orderable_qty, "available_qty": broker.orderable_qty,
            "partial_exit_allowed": is_partial_tp,
            "profit_stage": profit_stage or None,
        } if decision.action == Action.SELL else {}
        buy_contract = {}
        if decision.action == Action.BUY:
            baseline_broker = broker
            baseline_asof = avg_asof
            if isinstance(repository, InfiniteRepository):
                fresh = fetch_fresh_tqqq_preorder_position()
                if fresh.get("authoritative") is not True or not isinstance(fresh.get("position"), PositionSnapshot):
                    logger.error(
                        "[TQQQ_INF][BUY_BLOCK] reason=authoritative_preorder_balance_unavailable "
                        "detail=%s action=fail_closed_without_broker_baseline",
                        fresh.get("reason"),
                    )
                    return {
                        "status": "BLOCK", "reason": "authoritative_preorder_balance_unavailable",
                        "decision": decision, "orders": [], "baseline_detail": fresh.get("reason"),
                    }
                fresh_broker = fresh["position"]
                if int(fresh_broker.qty) != int(broker.qty):
                    logger.error(
                        "[TQQQ_INF][BUY_BLOCK] reason=preorder_balance_position_changed "
                        "decision_qty_before=%s fresh_qty=%s action=reevaluate_next_tick",
                        broker.qty, fresh_broker.qty,
                    )
                    return {
                        "status": "BLOCK", "reason": "preorder_balance_position_changed",
                        "decision": decision, "orders": [],
                    }
                baseline_broker = fresh_broker
                baseline_asof = str(fresh.get("observed_at") or datetime.now(timezone.utc).isoformat())
                broker_authoritative = True
            if not broker_authoritative:
                logger.error(
                    "[TQQQ_INF][BUY_BLOCK] reason=authoritative_preorder_balance_unavailable "
                    "holding_qty=%s action=fail_closed_without_broker_baseline",
                    broker.qty,
                )
                return {
                    "status": "BLOCK", "reason": "authoritative_preorder_balance_unavailable",
                    "decision": decision, "orders": [],
                }
            buy_contract = {
                "pre_order_holding_qty": int(baseline_broker.qty),
                "pre_order_orderable_qty": int(baseline_broker.orderable_qty if baseline_broker.orderable_qty is not None else baseline_broker.qty),
                "pre_order_avg_price": float(baseline_broker.average_price or 0.0),
                "pre_order_balance_asof": baseline_asof,
                "pre_order_balance_source": "kis_balance_authoritative",
            }
        stage_key = profit_stage or ("BUY" if decision.action == Action.BUY else decision.action.value)
        client_order_key = f"TQQQ_INF_V3:{state.cycle_id}:{trading_date.isoformat()}:{stage_key}"
        if decision.action == Action.SELL and was_full_exit_pending:
            sequence = (repository.next_full_exit_sequence(trading_date, state.cycle_id)
                        if hasattr(repository, "next_full_exit_sequence") else 1)
            client_order_key += f":RETRY:{sequence}"
        intent = {
            "symbol": config.symbol, "exchange": broker.exchange or "NASDAQ", "side": decision.action.value,
            "qty": decision.qty, "limit_price": broker.price, "notional_usd": decision.notional,
            "trade_date": trading_date.isoformat(),
            "client_order_key": client_order_key,
            "position_lifecycle_id": lifecycle_id,
            **({"semantic_action": "TQQQ_INFINITE_BUY"} if decision.action == Action.BUY else {}),
            "strategy": "TQQQ_INFINITE_V3", "strategy_owner": "TQQQ_INFINITE",
            "strategy_name": "TQQQ_INFINITE", "strategy_version": config.policy_version,
            "sleeve_id": "TQQQ_INFINITE", "theme_cluster": theme_cluster,
            "classification_source": classification_source, "position_state": position_state,
            "position_action": position_action,
            **sell_contract, **buy_contract,
            "reason": "TAKE_PROFIT_TQQQ_INFINITE" if decision.action == Action.SELL else decision.reason,
            "meta": {"strategy": "TQQQ_INFINITE_V3", "reason": decision.reason, **sell_contract, **buy_contract,
                     "strategy_owner": "TQQQ_INFINITE", "strategy_name": "TQQQ_INFINITE",
                     "strategy_version": config.policy_version, "sleeve_id": "TQQQ_INFINITE",
                     "theme_cluster": theme_cluster, "classification_source": classification_source,
                     "position_state": position_state, "position_action": position_action,
                     "policy_action": policy_action,
                     "book": "TQQQ_INFINITE", "horizon": "INFINITE_CYCLE",
                     "cycle_id": state.cycle_id,
                     "position_lifecycle_id": lifecycle_id,
                     **({"semantic_action": "TQQQ_INFINITE_BUY"} if decision.action == Action.BUY else {}),
                     "profit_stage": decision.metadata.get("profit_stage"),
                     "tp1_sold_qty": decision.metadata.get("tp1_sold_qty"),
                     "remaining_qty": decision.metadata.get("remaining_qty"),
                     "return_rate_at_decision": decision.metadata.get("return_rate_at_decision"),
                     "owner_strategy": "TQQQ_INFINITE",
                     "remaining_units": md.get("remaining_units"),
                     "overlay_bypass": True,
                     "overlay_ignored_reason": "infinite_strategy_buy_dip",
                     **({"tqqq_buy_accounting_status": "NOT_APPLICABLE_SELL"}
                        if sell_buy_accounting_skipped else {
                            "tqqq_daily_committed_before_usd": daily + pending_buy_notional,
                            "tqqq_cycle_committed_before_usd": state.total_filled_notional + pending_buy_notional,
                        }),
                     "tqqq_max_daily_buy_usd": config.max_daily_buy_usd,
                     "tqqq_max_total_capital_usd": config.max_total_capital_usd,
                     **({"tqqq_conflict_first_buy_evidence": dict(decision.metadata)}
                        if decision.reason == "CONFLICT_STRONG_RISK_ON_FIRST_BUY" else {}),
                     **({"tqqq_defensive_micro_first_buy_evidence": dict(decision.metadata)}
                        if decision.reason == "DEFENSIVE_MICRO_FIRST_BUY" else {})},
        }
        # TQQQ has its own owner/policy. Record the *actual* strategy
        # decision in the same durable intent the normal router will persist.
        # Audit is read-only for authorization; missing code revision must
        # remain explicitly unverified rather than a fabricated digest.
        if decision.action == Action.BUY:
            try:
                from trader.us.decision_evidence_5w1h import build_decision_evidence
                _code_sha = _tqqq_evidence_code_sha()
                if not _code_sha:
                    intent["meta"]["entry_decision_evidence_status"] = "CODE_SHA_UNVERIFIED"
                    logger.warning("[TQQQ_INF][5W1H][CODE_SHA_UNVERIFIED] "
                                   "symbol=TQQQ action=AUDIT_MISSING_NOT_BROKER_BLOCK")
                else:
                    _ev = build_decision_evidence(
                        decision_id="TQQQ_INFINITE:BUY:" + client_order_key,
                        side="BUY", strategy_owner="TQQQ_INFINITE",
                        symbol=config.symbol, decision_at=decision_observed_at,
                        policy_version=str(config.policy_version),
                        code_sha=_code_sha,
                        position_lifecycle_id=lifecycle_id,
                        decision_reason=str(decision.reason),
                        facts={
                            "decision_price_usd": broker.price,
                            "broker_qty_before": broker.qty,
                            "broker_avg_usd_before": broker.average_price,
                            "quote_source": overlay.get("tqqq_quote_source"),
                            "quote_asof": overlay.get("tqqq_quote_asof"),
                            "quote_stale": quote_stale,
                            "entry_allowed": entry_allowed,
                        },
                        thresholds={
                            "max_daily_buy_usd": config.max_daily_buy_usd,
                            "max_total_capital_usd": config.max_total_capital_usd,
                        },
                        market_context={
                            "market_state": overlay.get("market_state"),
                            "market_regime": overlay.get("market_regime"),
                            "tqqq_effective_regime": regime,
                        },
                        sizing={
                            "qty": decision.qty,
                            "limit_price": broker.price,
                            "notional_usd": decision.notional,
                            "position_action": position_action,
                            "buy_multiplier": multiplier,
                            "daily_buy_filled_before": daily,
                            "pending_buy_notional_before": pending_buy_notional,
                        },
                    )
                    intent["meta"]["entry_decision_evidence_5w1h"] = _ev
                    intent["meta"]["entry_decision_evidence_sha256"] = _ev["sha256"]
                    intent["meta"]["entry_decision_evidence_status"] = "VERIFIED"
                    intent["entry_decision_id"] = _ev["what"]["decision_id"]
            except (TypeError, ValueError, OverflowError) as _audit_exc:
                logger.warning("[TQQQ_INF][5W1H][CAPTURE_FAILED] type=%s "
                               "action=BROKER_POLICY_UNCHANGED",
                               type(_audit_exc).__name__)
                intent["meta"]["entry_decision_evidence_status"] = "AUDIT_UNVERIFIED"
        elif decision.action == Action.SELL:
            # Only an actual KIS-filled BUY from THIS owner/account/epoch/cycle
            # can bind a TQQQ SELL. An ACK, current balance or newest symbol
            # snapshot is not original BUY evidence. Audit is never authority.
            intent["meta"]["exit_decision_evidence_status"] = "ENTRY_PROOF_REQUIRED"
            _sha = _tqqq_evidence_code_sha()
            if _sha and hasattr(repository, "load_verified_cycle_entry_evidence"):
                try:
                    from trader.us.decision_evidence_5w1h import (
                        build_exit_evidence_from_entry, verify_exit_entry_link,
                    )
                    _entry = repository.load_verified_cycle_entry_evidence(
                        cycle_id=lifecycle_id,
                    )
                    if isinstance(_entry, dict):
                        _entry_identity = _entry.get("what") or {}
                        _entry_owner = _entry.get("who") or {}
                        if (not isinstance(_entry_identity, dict)
                                or not isinstance(_entry_owner, dict)
                                or _entry_identity.get("position_lifecycle_id") != lifecycle_id
                                or _entry_identity.get("symbol") != "TQQQ"
                                or _entry_identity.get("side") != "BUY"
                                or _entry_owner.get("strategy_owner") != "TQQQ_INFINITE"):
                            raise ValueError("TQQQ_ENTRY_NOT_THIS_EXACT_CYCLE")
                        _sell_ev = build_exit_evidence_from_entry(
                            entry_evidence=_entry,
                            decision_id="TQQQ_INFINITE:SELL:" + client_order_key,
                            decision_at=decision_observed_at,
                            decision_reason=str(decision.reason),
                            current_facts={
                                "decision_price_usd": broker.price,
                                "broker_qty_before": broker.qty,
                                "broker_avg_usd_before": broker.average_price,
                                "quote_source": overlay.get("tqqq_quote_source"),
                                "quote_asof": overlay.get("tqqq_quote_asof"),
                                "quote_stale": quote_stale,
                            },
                            changed_since_entry={
                                "entry_decision_price_usd":
                                    (_entry.get("why") or {}).get("facts", {}).get("decision_price_usd"),
                                "exit_decision_price_usd": broker.price,
                                "original_buy_decision_id": _entry["what"]["decision_id"],
                            },
                            sizing={
                                "qty": decision.qty,
                                "limit_price": broker.price,
                                "notional_usd": decision.notional,
                                "profit_stage": profit_stage or "FULL_EXIT",
                                "position_action": position_action,
                            },
                            market_context={
                                "market_state": overlay.get("market_state"),
                                "market_regime": overlay.get("market_regime"),
                                "tqqq_effective_regime": regime,
                            },
                            execution_code_sha=_sha,
                        )
                        if not verify_exit_entry_link(_sell_ev, _entry):
                            raise ValueError("TQQQ_EXIT_ORIGINAL_ENTRY_LINK_INVALID")
                        intent["meta"]["exit_decision_evidence_5w1h"] = _sell_ev
                        intent["meta"]["exit_decision_evidence_sha256"] = _sell_ev["sha256"]
                        intent["meta"]["exit_decision_evidence_status"] = "VERIFIED"
                        intent["meta"]["source_entry_decision_id"] = _entry["what"]["decision_id"]
                        intent["meta"]["source_entry_decision_evidence_sha256"] = _entry["sha256"]
                        intent["meta"]["entry_decision_evidence_5w1h"] = _entry
                        intent["entry_decision_id"] = _entry["what"]["decision_id"]
                except (TypeError, ValueError, KeyError) as _audit_exc:
                    intent["meta"]["exit_decision_evidence_status"] = "ENTRY_LINK_UNVERIFIED"
                    logger.warning(
                        "[TQQQ_INF][5W1H][SELL_ORIGINAL_UNVERIFIED] type=%s "
                        "action=BROKER_POLICY_UNCHANGED",
                        type(_audit_exc).__name__,
                    )
            elif not _sha:
                intent["meta"]["exit_decision_evidence_status"] = "CODE_SHA_UNVERIFIED"

        result = route(intent)
        if (decision.action == Action.SELL and state is not None
                and str(result.get("status") or "").upper() in {"ACK", "ACCEPTED", "SUBMITTED", "PENDING"}):
            desired = str(decision.metadata.get("desired_profit_stage") or profit_stage or "").upper()
            pending_stage = f"{desired}_SUBMITTED" if desired and not desired.endswith("_SUBMITTED") else desired
            state = replace(state, status=Status.EXIT_PENDING,
                            metadata={**state.metadata, "pending_profit_stage": pending_stage})
            repository.save_state(state)
        logger.info("[TQQQ_INF][ORDER_STATUS] side=%s requested_qty=%s status=%s cycle_id=%s",
                    decision.action.value, decision.qty, result.get("status", "UNKNOWN"), state.cycle_id)
        return {"status": result.get("status", "UNKNOWN"), "decision": decision, "orders": [result]}
    except Exception as exc:
        logger.exception("[TQQQ_INF][BLOCK] reason=isolated_exception error=%s", exc)
        return {"status": "BLOCK", "reason": "isolated_exception", "error": str(exc), "orders": []}
