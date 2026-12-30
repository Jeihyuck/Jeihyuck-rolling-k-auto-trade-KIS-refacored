"""Native KR PB1 V3 runner proposal using the original US V3 policy.

This module cannot submit. The enclosing PB1 engine must obtain the same
native SELL claim, durable stage reservation and original KIS fill proof as TP.

Never label DB/cache/third-party OHLCV as KIS-verified history. Without a
KIS-origin, completed daily chart the runner fails closed. A same-day daily
high is NOT evidence of a high after the original BUY; only later daily highs
and current native executable bid are eligible. Missing KR trend provenance
disables only trend-specific US rules (R1/R2); US R3/R4 still run on native
price/ATR evidence without a synthetic HEALTHY/TRIM/EXIT state.
"""
from __future__ import annotations

from datetime import date, datetime, timedelta
from typing import Any, Mapping

from trader.kr.us_standard_profit_parity import (
    STAGES, evaluate_v3_runner_shadow, verified_contract, verified_tp_retry_remainder,
)
from trader.us.pb1.swing_runner_exit_v3 import (
    chandelier_from_verified_completed_bars,
)

_ALLOWED = {"kis"}
_RUNNER = {"PROFIT_DEFENSE_PARTIAL", "RUNNER_FINAL"}


def _day(value: Any) -> date | None:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if value is None:
        return None
    try:
        text = str(value).strip().replace("Z", "+00:00")
        return date.fromisoformat(text[:10])
    except (TypeError, ValueError):
        return None


def _valid_daily_rows(rows: Any, *, source: str | None,
                      today: date) -> list[dict] | None:
    if str(source or "").lower() not in _ALLOWED:
        return None
    if rows is None:
        return None
    if hasattr(rows, "to_dict"):
        rows = rows.to_dict("records")
    if not isinstance(rows, list):
        return None
    clean = []
    for row in rows:
        if not isinstance(row, Mapping):
            return None
        d = _day(row.get("date"))
        if d is None:
            return None
        # Never include a forming market-session daily bar.
        if d >= today:
            continue
        try:
            high = float(row["high"])
            low = float(row["low"])
            close = float(row["close"])
        except (TypeError, ValueError, KeyError):
            return None
        import math
        if not all(math.isfinite(x) and x > 0 for x in (high, low, close)):
            return None
        if not low <= close <= high:
            return None
        clean.append({
            "trade_date": d.isoformat(), "high": high,
            "low": low, "close": close,
            "complete": True, "source": "KIS_DAILY_VERIFIED",
            "adjustment_basis": "KIS_DAILY_NATIVE",
        })
    clean.sort(key=lambda x: x["trade_date"])
    if len(clean) < 24 or len({x["trade_date"] for x in clean}) != len(clean):
        return None
    last_day = date.fromisoformat(clean[-1]["trade_date"])
    if (today - last_day) > timedelta(days=7):
        return None
    return clean


def _runner_stage_diagnostic(stage: str, value: Any, contract: Mapping[str, Any]) -> dict:
    """Report the durable journal evidence; never advance or release a stage."""
    state = value if isinstance(value, Mapping) else {}
    status = str(state.get("status") or "UNKNOWN").upper()
    def exact(value: Any) -> int | None:
        if isinstance(value, bool):
            return None
        if isinstance(value, int) and value >= 0:
            return value
        if isinstance(value, str) and value.isascii() and value.isdecimal():
            return int(value)
        return None
    target = exact(state.get("target_qty"))
    filled = exact(state.get("cumulative_filled_qty"))
    # The journal's cumulative quantity spans all attempts for this stage,
    # whereas ACK/PARTIAL_FILLED refer to the *current* attempt. A retry may
    # be ACKed with zero current fills and positive prior cumulative fills.
    # Legacy first-attempt records may lack the base/target pair; infer a
    # zero base only if there is no retry evidence or half-present tuple.
    retry_fields = ("attempt_base_filled_qty", "attempt_target_qty")
    retry_shape = any(key in state for key in retry_fields) or bool(state.get("cancelled_attempts"))
    if retry_shape:
        attempt_base = exact(state.get("attempt_base_filled_qty"))
        attempt_target = exact(state.get("attempt_target_qty"))
        attempt_filled = exact(state.get("attempt_filled_qty"))
    else:
        attempt_base = 0
        attempt_target = target
        attempt_filled = exact(state.get("attempt_filled_qty", filled))
    attempt_qty_verified = (
        target is not None and filled is not None
        and attempt_base is not None and attempt_target is not None
        and attempt_filled is not None and attempt_target > 0
        and attempt_base + attempt_target == target
        and attempt_base + attempt_filled == filled
        and 0 <= attempt_filled <= attempt_target
    )
    scope_ok = (
        state.get("version") == "kr_pb1_tp_durable_stage_v1"
        and state.get("stage") == stage
        and state.get("contract_sha256") == contract.get("sha256")
    )
    identity_ok = (
        bool(str(state.get("client_order_key") or "").strip())
        and bool(str(state.get("broker_odno") or "").strip())
        and _day(state.get("trade_date")) is not None
    )
    if (status == "FILLED" and scope_ok and identity_ok and target is not None
            and target > 0 and target == filled and state.get("broker_fill_proven") is True):
        classification = "COMPLETED_BROKER_PROVEN"
    elif status == "NOT_TRIGGERED":
        classification = "NOT_TRIGGERED"
    elif (status in {"ACK", "PARTIAL_FILLED"} and scope_ok and identity_ok
          and attempt_qty_verified and attempt_target > attempt_filled
          and state.get("broker_fill_proven") is not True
          and ((status == "ACK" and attempt_filled == 0)
               or (status == "PARTIAL_FILLED" and attempt_filled > 0))):
        classification = "BROKER_ACCEPTED_PENDING"
    elif status == "RETRY_READY" and scope_ok and verified_tp_retry_remainder(state) is not None:
        classification = "CANCEL_REMAINDER_VERIFIED_RECHECK_REQUIRED"
    else:
        classification = "UNVERIFIED_OR_UNSETTLED"
    return {"status": status, "classification": classification,
            "target_qty": target, "cumulative_filled_qty": filled,
            "attempt_base_filled_qty": attempt_base, "attempt_target_qty": attempt_target,
            "attempt_filled_qty": attempt_filled, "attempt_qty_verified": attempt_qty_verified,
            "journal_scope_verified": scope_ok, "order_identity_present": identity_ok,
            "broker_fill_proven": state.get("broker_fill_proven") is True}


def _log_kr_runner_diagnostic(*, contract, stage_states, result, evidence) -> None:
    """Log the actual KR-only proposal and evidence, without changing authority."""
    import json
    import logging

    try:
        stages = {stage: _runner_stage_diagnostic(stage, stage_states.get(stage), contract)
                  for stage in (*[item[0] for item in STAGES], "PROFIT_DEFENSE_PARTIAL", "RUNNER_FINAL")}
        logging.getLogger(__name__).info(
            "[KR_V3_RUNNER][POLICY_DIAGNOSTIC] code=%s data=%s",
            contract.get("code"),
            json.dumps({
                "stages": stages, "evidence": evidence,
                "proposal_action": result.get("action"),
                "proposal_reason": result.get("reason"),
                "proposal_qty": result.get("qty", 0),
                "order_authorized": False,
            }, sort_keys=True, allow_nan=False),
        )
    except Exception:
        # Diagnostics must not interfere with an otherwise valid protective exit.
        logging.getLogger(__name__).warning("[KR_V3_RUNNER][DIAGNOSTIC_UNAVAILABLE]")


def evaluate_kr_v3_runner(
    *, contract: Mapping[str, Any], stage_states: Mapping[str, Mapping[str, Any]],
    position: Mapping[str, Any], verified_entry_price: float,
    executable_price: float, holding_qty: int, orderable_qty: int,
    completed_daily: Any, completed_daily_source: str | None,
    today: date, unresolved_sell: bool,
) -> dict:
    """Return an ACTIVE_RUNNER candidate or explicit HOLD/BLOCK with provenance.

    V3 decisions are *proposals*. No broker permission is conferred here.
    """
    diagnostic_evidence: dict[str, Any] = {
        "holding_qty": holding_qty, "orderable_qty": orderable_qty,
        "unresolved_sell": unresolved_sell, "daily_source": completed_daily_source,
        "final_conditions": {"R1": None, "R2": None, "R3": None, "R4": None},
    }
    diagnostic_enabled = False

    def trace(result: dict) -> dict:
        if diagnostic_enabled:
            _log_kr_runner_diagnostic(contract=contract, stage_states=stage_states,
                                      result=result, evidence=diagnostic_evidence)
        return result

    def hold(reason: str) -> dict:
        return trace({"action": "HOLD", "reason": reason, "order_authorized": False})

    if not verified_contract(contract) or contract.get("runner_version") != "US_V3":
        return {"action": "BLOCK", "reason": "V3_FROZEN_CONTRACT_INVALID",
                "order_authorized": False}
    diagnostic_enabled = contract.get("activation_mode") == "ACTIVE_PRACTICE"
    if contract.get("activation_mode") != "ACTIVE_PRACTICE":
        return hold("V3_NOT_APPROVED_FOR_NATIVE_ORDER")
    if unresolved_sell:
        return trace({"action": "BLOCK", "reason": "V3_UNRESOLVED_SELL",
                      "order_authorized": False})
    for stage, *_ in STAGES:
        saved = dict(stage_states.get(stage) or {})
        if saved.get("status") != "FILLED" or saved.get("broker_fill_proven") is not True:
            return trace({"action": "BLOCK", "reason": "V3_PREDECESSOR_KIS_FILL_UNPROVEN",
                          "stage": stage, "order_authorized": False})
    rows = _valid_daily_rows(completed_daily, source=completed_daily_source, today=today)
    if not rows:
        return hold("V3_KIS_COMPLETED_DAILY_PROOF_MISSING")
    entry_date = _day(position.get("entry_date") or position.get("last_fill_at"))
    if entry_date is None or entry_date > today:
        return hold("V3_ORIGINAL_ENTRY_DATE_UNVERIFIED")
    # KIS daily entry-day HIGH could predate BUY and hence is ineligible.
    later_highs = [
        bar["high"] for bar in rows
        if date.fromisoformat(bar["trade_date"]) > entry_date
    ]
    if not later_highs:
        return hold("V3_POST_ENTRY_KIS_HIGH_MISSING")
    try:
        bid = float(executable_price)
        entry = float(verified_entry_price)
        if bid <= 0 or entry <= 0:
            return hold("V3_EXECUTABLE_PRICE_INVALID")
    except (TypeError, ValueError, OverflowError):
        return hold("V3_EXECUTABLE_PRICE_INVALID")
    verified_high = max(max(later_highs), bid)
    atr = chandelier_from_verified_completed_bars(
        rows, decision_date=today.isoformat(), atr_period=14,
        lookback=22, multiplier=3.0, ratchet=True,
    )
    if atr.get("valid") is not True:
        return hold("V3_COMPLETED_CHANDELIER_UNVERIFIED:" + str(atr.get("reason")))
    # The native KR wrapper intentionally has no verified trend. R1/R2 cannot
    # trigger; R3/R4 are the exact predicates evaluated by the shared V3 rule.
    # Record potential signals separately from stage gating/actual proposals.
    try:
        frozen = contract["runner_policy"]
        peak_gain = (verified_high - entry) / entry
        current_gain = (bid - entry) / entry
        giveback = (peak_gain - current_gain) / peak_gain if peak_gain > 0 else 0.0
        diagnostic_evidence.update({
            "verified_entry": entry, "verified_high": verified_high,
            "policy_price_input": bid,
            "peak_gain": peak_gain, "current_gain": current_gain,
            "giveback": giveback, "high_drawdown": (verified_high - bid) / verified_high,
            "trend_state": "UNKNOWN", "trend_verified": False,
            "atr14": atr.get("atr14"), "chandelier_stop": atr.get("stop"),
            "two_completed_below_stop": atr.get("two_completed_below_stop"),
            "final_conditions": {
                "R1": False, "R2": False,
                "R3": (atr.get("valid") is True
                       and atr.get("two_completed_below_stop") is True
                       and bid < float(atr["stop"])),
                "R4": (peak_gain >= float(frozen["peak_activation"])
                       and giveback >= float(frozen["max_giveback"])),
            },
        })
    except (KeyError, TypeError, ValueError, OverflowError, ZeroDivisionError):
        pass
    partial_state = dict(stage_states.get("PROFIT_DEFENSE_PARTIAL") or {})
    partial = str(partial_state.get("status") or "NOT_TRIGGERED").upper()
    if partial == "FILLED":
        # KR native journal calls completed KIS fills FILLED; the original
        # US V3 pure policy calls the same terminal evidence DONE. Do not
        # translate a merely ACKed/partial/unverified record into DONE.
        def _exact_runner_qty(value: Any) -> int | None:
            if isinstance(value, bool):
                return None
            if isinstance(value, int):
                return value if value > 0 else None
            if isinstance(value, str) and value.isascii() and value.isdecimal():
                number = int(value)
                return number if number > 0 else None
            return None

        target = _exact_runner_qty(partial_state.get("target_qty"))
        filled = _exact_runner_qty(partial_state.get("cumulative_filled_qty"))
        if (
            partial_state.get("broker_fill_proven") is not True
            or not str(partial_state.get("broker_odno") or "").strip()
            or target is None or filled != target
        ):
            return hold("V3_PARTIAL_KIS_FILL_INTEGRITY_UNVERIFIED")
        partial = "DONE"
    final_state = dict(stage_states.get("RUNNER_FINAL") or {})
    final = str(final_state.get("status") or "NOT_TRIGGERED").upper()
    # A confirmed cancellation releases only the original stage remainder.
    # Re-evaluate the *same* US V3 signal with current evidence, never treat
    # cancellation as an independent SELL signal or open another stage.
    retry_stage, retry_qty = None, None
    if partial == "RETRY_READY" or final == "RETRY_READY":
        if partial == "RETRY_READY" and final != "NOT_TRIGGERED":
            return hold("V3_RETRY_STAGE_CONFLICT")
        if final == "RETRY_READY" and partial not in {"NOT_TRIGGERED", "DONE"}:
            return hold("V3_RETRY_STAGE_CONFLICT")
        retry_stage = "PROFIT_DEFENSE_PARTIAL" if partial == "RETRY_READY" else "RUNNER_FINAL"
        retry_state = partial_state if retry_stage == "PROFIT_DEFENSE_PARTIAL" else final_state
        retry_qty = verified_tp_retry_remainder(retry_state)
        if retry_qty is None or retry_state.get("stage") != retry_stage:
            return hold("V3_CANCEL_RETRY_PROOF_INVALID")
        # Quantities here are authoritative current broker shares, already
        # reconciled by the enclosing router; never reconstruct inventory.
        if (isinstance(holding_qty, bool) or not isinstance(holding_qty, int)
                or isinstance(orderable_qty, bool) or not isinstance(orderable_qty, int)
                or orderable_qty != holding_qty or retry_qty > orderable_qty
                or (retry_stage == "RUNNER_FINAL" and retry_qty != holding_qty)
                or (retry_stage == "PROFIT_DEFENSE_PARTIAL" and retry_qty >= holding_qty)):
            return hold("V3_CANCEL_RETRY_REMAINING_QTY_UNAVAILABLE")
        if retry_stage == "PROFIT_DEFENSE_PARTIAL":
            partial = "NOT_TRIGGERED"
        else:
            final = "NOT_TRIGGERED"
    # The original US evaluator performs all R1-R4 priority and quantity
    # calculations. Unknown KR trend is never manufactured as verified.
    result = evaluate_v3_runner_shadow(
        contract=contract, stage_states=stage_states,
        verified_entry_price=entry, verified_high=verified_high,
        executable_price=bid, holding_qty=holding_qty,
        orderable_qty=orderable_qty, high_verified=True,
        trend_state="UNKNOWN", trend_verified=False,
        atr_evidence=atr, partial_stage_status=partial,
        final_stage_status=final, unresolved_sell=unresolved_sell,
    )
    if result.get("source_policy_action") != "SELL":
        return trace({**result, "action": "HOLD",
                      "order_authorized": False})
    stage = str(result.get("stage") or "")
    quantity = result.get("qty")
    if stage not in _RUNNER or isinstance(quantity, bool) or not isinstance(quantity, int) or quantity <= 0:
        return trace({"action": "BLOCK", "reason": "V3_ORDER_STAGE_OR_QTY_INVALID",
                      "order_authorized": False})
    if retry_stage is not None:
        if stage != retry_stage:
            return hold("V3_CANCEL_RETRY_REQUIRES_SAME_FRESH_SIGNAL")
        # Preserve the original signed stage's remaining quantity, not the
        # new percentage computed on the already reduced holding.
        quantity = retry_qty
    return trace({**result, "action": "ACTIVE_RUNNER", "stage": stage,
                  "qty": quantity, "cancel_retry": retry_stage is not None,
                  "native_source": "KIS_COMPLETED_DAILY_VERIFIED",
                  "verified_high": verified_high, "atr_evidence": atr,
                  "order_authorized": False})



# A direct original KIS HTTP response only. The generic get_daily_candles()
# and OHLCV provider read DB/Parquet caches and cannot attest provenance.
# Do not turn those values into falsely labelled "KIS_DAILY_VERIFIED".
_NATIVE_CACHE: dict[tuple[str, str, str], tuple[float, list[dict]]] = {}


def load_kr_kis_native_completed_daily(
    *, kis: Any, code: str, today: date,
) -> tuple[list[dict] | None, str | None]:
    """Read-only bounded native KIS daily chart; cache verified response <=10min.

    Do not use this on real accounts or in HTTP-disabled diagnostic mode.
    The broker wrapper's stage deadline still governs native HTTP calls.
    """
    import os
    import time
    from trader.kis_wrapper import API_BASE_URL, _pick_tr, kis_http_enabled

    symbol = str(code).zfill(6)
    if (
        str(getattr(kis, "env", "")).lower() != "practice"
        or str(os.getenv("KIS_ENV", "")).lower() != "practice"
        or not kis_http_enabled() or not symbol.isdecimal()
    ):
        return None, None
    account = str(getattr(kis, "CANO", "") or "")
    key = (account, symbol, today.isoformat())
    now = time.monotonic()
    saved = _NATIVE_CACHE.get(key)
    if saved is not None and now - saved[0] <= 600:
        return saved[1], "kis"
    chart_ids = _pick_tr("practice", "DAILY_CHART")
    if not chart_ids:
        return None, None
    # KIS returns recent daily bars as output2, sometimes in descending
    # order. 120 calendar days is sufficient for US V3 ATR14+22 chandelier.
    params = {
        "fid_cond_mrkt_div_code": "J",
        "fid_input_iscd": symbol,
        "fid_input_date_1": (today - timedelta(days=120)).strftime("%Y%m%d"),
        "fid_input_date_2": today.strftime("%Y%m%d"),
        "fid_org_adj_prc": "0",
        "fid_period_div_code": "D",
    }
    url = f"{API_BASE_URL}/uapi/domestic-stock/v1/quotations/inquire-daily-itemchartprice"
    for tr in list(chart_ids)[:1]:
        try:
            response = kis._safe_request(
                "GET", url, headers=kis._headers(tr), params=params,
                timeout=(2.5, 6.0),
            )
            if response.status_code != 200:
                continue
            payload = response.json()
            if not isinstance(payload, dict) or str(payload.get("rt_cd")) != "0":
                continue
            raw = payload.get("output2")
            if not isinstance(raw, list):
                continue
            bars = []
            for row in raw:
                if not isinstance(row, dict):
                    return None, None
                # KIS sometimes pads chart responses with empty-date rows;
                # these are not completed candles and must not poison the
                # valid dated portion of the *same* original native response.
                if not str(row.get("stck_bsop_date") or "").strip():
                    continue
                try:
                    d = str(row["stck_bsop_date"])
                    parsed = date.fromisoformat(d)
                    if parsed >= today:
                        continue
                    bars.append({
                        "date": parsed.isoformat(),
                        "high": float(row["stck_hgpr"]),
                        "low": float(row["stck_lwpr"]),
                        "close": float(row["stck_clpr"]),
                    })
                except (KeyError, ValueError, TypeError):
                    return None, None
            valid = _valid_daily_rows(bars, source="kis", today=today)
            if valid is not None:
                _NATIVE_CACHE[key] = (now, bars)
                return bars, "kis"
        except Exception:
            # A transient KIS error is NOT authorization to use DB-derived
            # prices/unknown ATR in a profit-defense native order.
            continue
    return None, None
