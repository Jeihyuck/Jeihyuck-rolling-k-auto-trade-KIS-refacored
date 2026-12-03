"""Restrict verified KR416 minute wake *work* to the signaled PREP members.

This is NOT a broker or order authorization. The canonical PB1 engine still
performs protection, account/epoch preflight, risk, size, claim, pre-submit
broker verification and the one KIS writer before any new BUY. On missing,
malformed or stale wake evidence, use all previously validated locked members.
"""
from __future__ import annotations

from datetime import datetime
import json
from typing import Any

from trader.kr.opening_bar_contract import KST


def event_scoped_new_buy_codes(
    *, locked_codes: list[str], locked_tiers: dict[str, str],
    raw_wake: str | None, date: str, now: datetime,
    scope_hash: str, current_epoch: str | None,
) -> tuple[list[str], dict[str, Any]]:
    """Return candidates in the original locked order, never new members.

    Current epoch is independently verified by the caller's locked scan.
    A digest is an account-match check, not cryptographic broker authority.
    """
    original = list(locked_codes)
    fallback = {"mode": "FULL_FALLBACK", "reason": "WAKE_UNAVAILABLE",
                "events": 0, "is_order_authorization": False}
    if not raw_wake:
        return original, fallback
    if not current_epoch or not scope_hash:
        return original, {**fallback, "reason": "LOCK_SCOPE_UNVERIFIED"}
    if now.tzinfo is None or now.astimezone(KST).date().isoformat() != date:
        return original, {**fallback, "reason": "CLOCK_OR_DATE_UNVERIFIED"}
    try:
        data = json.loads(raw_wake)
        if not isinstance(data, dict):
            raise ValueError("NOT_A_DICT")
        events = data.get("events")
        if (data.get("env") != "practice" or data.get("owner") != "PB1"
                or data.get("trade_date") != date
                or data.get("account_scope_hash") != scope_hash
                or data.get("is_order_authorization") is not False
                or not isinstance(events, list) or not 1 <= len(events) <= 10):
            raise ValueError("INVALID_WAKE_SCOPE")
        chosen: set[str] = set()
        for event in events:
            if not isinstance(event, dict):
                raise ValueError("INVALID_EVENT")
            code, tier, digest = (event.get("code"), event.get("tier"),
                                  event.get("proof_sha256"))
            if (code not in original or code == "122630"
                    or tier not in {"HOT", "WARM"}
                    or locked_tiers.get(code) != tier
                    or event.get("is_order_authorization") is not False
                    # A previous-epoch wake must not narrow this tick's
                    # current-epoch candidate competition.
                    or event.get("trading_epoch_id") != current_epoch
                    or not isinstance(digest, str) or len(digest) != 64
                    or any(char not in "0123456789abcdefABCDEF" for char in digest)):
                raise ValueError("EVENT_MEMBER_OR_PROOF_UNVERIFIED")
            stamp = datetime.fromisoformat(str(event.get("bar_ts") or ""))
            if (stamp.tzinfo is None
                    or stamp.astimezone(KST).date().isoformat() != date
                    or not 60 <= (now - stamp).total_seconds() <= 180):
                raise ValueError("EVENT_BAR_STALE")
            chosen.add(code)
        if not chosen:
            raise ValueError("NO_VERIFIED_WAKE")
        narrowed = [code for code in original if code in chosen]
        return narrowed, {
            "mode": "EVENT_SCOPED",
            "reason": "VERIFIED_NATIVE_MINUTE_HINT",
            "events": len(events),
            "is_order_authorization": False,
        }
    except (TypeError, ValueError, KeyError, OverflowError, AttributeError):
        return original, {**fallback, "reason": "WAKE_SCOPE_OR_BAR_INVALID"}


def preserves_full_competitor_set(
    *, canonical_locked_codes: list[str], scoped_codes: list[str],
) -> bool:
    """Fail-closed proof that an event scope cannot alter rank or slots.

    All competing PREP candidates may change on an intraday quote even
    without another native minute notification. Under the unchanged PB1
    score, risk and sizing policies, omitting *any* remaining competitor
    is therefore not proven safe. True only if the proposed scope contains
    the full active competitor set (order preserved by the caller).
    Already-proven HELD/PENDING removals are made before this check.
    This is an order-policy invariance proof, not a broker BUY permit.
    """
    full = list(canonical_locked_codes)
    scoped = list(scoped_codes)
    return bool(
        full and len(full) == len(set(full))
        and scoped and len(scoped) == len(set(scoped))
        and set(scoped) == set(full)
    )
