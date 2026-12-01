"""KR416 non-authorizing wake-hint provenance for persisted PB1 BUY intents.

A wake hint is ONLY an observation that caused a fresh canonical reevaluation.
It never implies policy READY, BUY permission, API submission, ACK or fill.
"""
from __future__ import annotations

from datetime import datetime
import json

from trader.kr.opening_bar_contract import KST


def wake_hint_for_order(*, raw: str | None, code: str,
                        trade_date: str, now: datetime) -> dict | None:
    """Return evidence metadata only when its owner, date, code and age match."""
    if now.tzinfo is None:
        return None
    try:
        payload = json.loads(raw or "")
        if (not isinstance(payload, dict)
                or payload.get("env") != "practice"
                or payload.get("owner") != "PB1"
                or payload.get("trade_date") != trade_date
                or trade_date != now.astimezone(KST).date().isoformat()
                or payload.get("is_order_authorization") is not False
                or not isinstance(payload.get("events"), list)):
            return None
        normalized = str(code or "").strip().removeprefix("A").zfill(6)
        latest = None
        latest_trace = None
        for event in payload["events"]:
            if not isinstance(event, dict):
                continue
            if (event.get("code") != normalized
                    or event.get("tier") not in {"HOT", "WARM"}
                    or event.get("is_order_authorization") is not False
                    or not isinstance(event.get("proof_sha256"), str)
                    or len(event["proof_sha256"]) != 64
                    or any(ch not in "0123456789abcdefABCDEF"
                           for ch in event["proof_sha256"])):
                continue
            try:
                candle = datetime.fromisoformat(event["bar_ts"])
            except (ValueError, TypeError, KeyError):
                continue
            if (candle.tzinfo is None
                    or candle.astimezone(KST).date().isoformat() != trade_date
                    or not 60 <= (now - candle).total_seconds() <= 180):
                continue
            if latest is not None and candle <= latest:
                continue
            latest = candle
            latest_trace = {
                "version": "kr416_wake_hint_v1", "trade_date": trade_date,
                "code": normalized, "tier": event["tier"],
                "bar_ts": candle.isoformat(),
                "proof_sha256": event["proof_sha256"],
                "source": "READONLY_NATIVE_COMPLETED_MINUTE_WAKE",
                "link_type": "WAKE_HINT_NOT_CAUSAL_PROOF",
                "is_order_authorization": False,
            }
            # Optional capture time comes from the same native monitor, not
            # the tick's overall start. Reject clock reversal or stale data.
            capture = event.get("captured_at")
            if capture:
                try:
                    captured = datetime.fromisoformat(capture)
                    if (captured.tzinfo is not None
                            and 60 <= (captured - candle).total_seconds() <= 180
                            and 0 <= (now - captured).total_seconds() <= 180):
                        latest_trace["captured_at"] = captured.isoformat()
                except (ValueError, TypeError, OverflowError):
                    pass
        return latest_trace
    except (ValueError, TypeError, KeyError, AttributeError, OverflowError):
        return None
    return None


def canonical_ready_evidence(*, code: str, trade_date: str, now: datetime,
                             timing: dict, stage: str) -> dict | None:
    """Historical canonical gate evidence, including non-wake BUY ticks."""
    try:
        symbol = str(code).removeprefix("A").zfill(6)
        if (len(symbol) != 6 or not symbol.isascii() or not symbol.isdigit()
                or symbol == "122630" or stage.upper() in {"PB1-CLOSE", "PB1-ADD"}
                or now.tzinfo is None or now.astimezone(KST).date().isoformat() != trade_date
                or timing.get("state") != "READY_SHADOW"
                or timing.get("mode") != "ENFORCE" or timing.get("approved") is not True
                or timing.get("is_order_authorization") is not False):
            return None
        bar = datetime.fromisoformat(timing["latest_bar_ts"])
        evaluated = datetime.fromisoformat(timing["evaluated_at_kst"])
        if (bar.tzinfo is None or evaluated.tzinfo is None
                or bar.astimezone(KST).date().isoformat() != trade_date
                or not 60 <= (evaluated - bar).total_seconds() <= 180
                or not 0 <= (now - evaluated).total_seconds() <= 180
                or not 60 <= (now - bar).total_seconds() <= 180):
            return None
        return {"version": "kr416_canonical_ready_v1", "trade_date": trade_date,
                "code": symbol, "bar_ts": bar.isoformat(),
                "decision_at": evaluated.isoformat(), "recorded_at": now.isoformat(),
                "state": "READY", "stage": stage,
                "reason": timing.get("reason"), "source": "CANONICAL_PRE_SUBMIT",
                "is_order_authorization": False}
    except (ValueError, TypeError, KeyError, AttributeError, OverflowError):
        return None


def timing_wait_state(timing_state) -> str:
    return "PRICE_WAIT" if timing_state in {"WAIT", "READY_SHADOW"} else "DATA_WAIT"


def elapsed_evidence_ms(start, end) -> float | None:
    """Only real timezone-aware observations in chronological order."""
    try:
        left = datetime.fromisoformat(start) if isinstance(start, str) else start
        right = datetime.fromisoformat(end) if isinstance(end, str) else end
        if left.tzinfo is None or right.tzinfo is None:
            return None
        elapsed = (right - left).total_seconds()
        return round(elapsed * 1000, 2) if 0 <= elapsed <= 86400 else None
    except (ValueError, TypeError, AttributeError, OverflowError):
        return None
