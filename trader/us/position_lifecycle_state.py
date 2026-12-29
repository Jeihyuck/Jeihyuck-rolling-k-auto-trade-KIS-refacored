# -*- coding: utf-8 -*-
"""Persistent US position lifecycle and high-watermark state."""
from __future__ import annotations

import hashlib
import logging
import os
from datetime import datetime, timezone
from typing import Any

from trader.us.db.repos import (
    load_latest_open_us_position_lifecycles,
    load_latest_us_position_risk_state,
    load_us_position_risk_state,
    save_us_position_risk_state,
)

logger = logging.getLogger(__name__)

_ENTRY_POLICY_FIELDS = (
    "book", "horizon", "exit_policy", "entry_strategy",
    "entry_signal_type", "partial_exit_allowed",
    "entry_exit_contract", "entry_exit_contract_sha256", "entry_exit_contract_version",
    "entry_reason", "entry_style_selected", "entry_style_raw", "entry_component",
    "reasons", "filters_passed", "score_breakdown", "explanation_quality",
)


def _entry_policy(pos: dict) -> dict:
    meta = pos.get("meta") if isinstance(pos.get("meta"), dict) else {}
    return {
        field: pos.get(field) if pos.get(field) is not None else meta.get(field)
        for field in _ENTRY_POLICY_FIELDS
        if (pos.get(field) if pos.get(field) is not None else meta.get(field)) is not None
    }


def _iso(now: datetime) -> str:
    return (now if now.tzinfo else now.replace(tzinfo=timezone.utc)).isoformat()


def _sym(v: Any) -> str:
    return str(v or "").strip().upper()


def _f(v: Any, default: float = 0.0) -> float:
    try:
        x = float(v)
        return x if x == x else default
    except Exception:
        return default


def _i(v: Any, default: int = 0) -> int:
    try:
        return int(float(v or 0))
    except Exception:
        return default


def _new_lifecycle_id(
    symbol: str,
    trade_date: str,
    opened_at: str,
    entry_price: float,
    qty: int,
    identity: dict[str, str],
    prior_lifecycle_id: str | None = None,
) -> str:
    raw = "|".join((
        identity["env"],
        identity["account_id"],
        identity["trading_epoch_id"],
        identity["strategy_owner"],
        symbol,
        trade_date,
        opened_at,
        f"{entry_price:.6f}",
        str(qty),
        prior_lifecycle_id or "",
    ))
    return hashlib.sha256(raw.encode()).hexdigest()[:24]


def _position_entry_price(pos: dict) -> float:
    for k in ("entry_price", "avg_price_usd", "avg_cost", "average_price", "avg_buy_price"):
        v = _f(pos.get(k))
        if v > 0:
            return v
    qty = _i(pos.get("qty"))
    buy_amount = _f(pos.get("buy_amount_usd"))
    return buy_amount / qty if qty > 0 and buy_amount > 0 else 0.0


def _position_identity(pos: dict, *, env: str | None) -> dict[str, str]:
    meta = pos.get("meta") if isinstance(pos.get("meta"), dict) else {}
    contract = meta.get("entry_exit_contract") if isinstance(meta.get("entry_exit_contract"), dict) else {}

    def value(*keys: str) -> str:
        for key in keys:
            raw = pos.get(key) if pos.get(key) not in (None, "") else meta.get(key)
            if raw not in (None, ""):
                return str(raw).strip()
        return ""

    resolved_env = value("env", "trading_env") or str(env or "").strip().lower()
    account_id = value("account_id", "account_key")
    # Scoped position rows store the broker SHA256 in the SQL account_id
    # column, while lifecycle state and trading_epochs use the raw account
    # key. Only normalize an explicit, cryptographically matching pair.
    # Never replace a conflicting account with the current runtime account.
    row_account = str(pos.get("account_id") or "").strip()
    raw_account = str(meta.get("account_id") or "").strip()
    if row_account and raw_account and row_account != raw_account:
        expected_hash = hashlib.sha256(raw_account.encode("utf-8")).hexdigest()
        asserted_hashes = [
            str(source.get("broker_account_hash") or "").strip()
            for source in (pos, meta)
            if source.get("broker_account_hash") not in (None, "")
        ]
        if (row_account == expected_hash and asserted_hashes
                and all(h == expected_hash for h in asserted_hashes)):
            account_id = raw_account
        else:
            # Return a nonempty invalid identity so the normal current-account
            # guard rejects it; do not let missing-account fallback adopt it.
            account_id = "CONFLICTING_POSITION_ACCOUNT_SCOPE"
            logger.error(
                "[US_POSITION][LIFECYCLE][ACCOUNT_SCOPE_CONFLICT] symbol=%s",
                _sym(pos.get("symbol")),
            )
    if not account_id:
        try:
            from trader.account_state import get_account_key
            account_id = get_account_key(env=resolved_env)
        except Exception:
            account_id = ""
    return {
        "env": resolved_env.lower(),
        "account_id": account_id,
        "trading_epoch_id": value("trading_epoch_id"),
        "portfolio_epoch_id": value("portfolio_epoch_id"),
        "position_cycle_id": value("position_cycle_id", "position_lifecycle_id"),
        "strategy_owner": (
            value("strategy_owner", "sleeve_id")
            or str(contract.get("strategy_owner") or contract.get("sleeve_id") or "").strip()
        ).upper(),
        "position_lifecycle_id": value(
            "position_lifecycle_id", "position_cycle_id", "lifecycle_id", "cycle_id",
        ),
    }


def _lifecycle_matches_identity(lifecycle: dict, identity: dict[str, str]) -> bool:
    if not all(identity.get(key) for key in (
        "env", "account_id", "trading_epoch_id", "strategy_owner",
    )):
        return False
    expected = {
        "env": identity["env"],
        "trading_epoch_id": identity["trading_epoch_id"],
        "strategy_owner": identity["strategy_owner"],
    }
    for field, value in expected.items():
        stored = lifecycle.get(field) or (
            lifecycle.get("sleeve_id") if field == "strategy_owner" else None
        )
        if not stored or str(stored).strip().lower() != value.lower():
            return False
    if lifecycle.get("account_id") and str(lifecycle["account_id"]).strip() != identity["account_id"]:
        return False
    if identity.get("position_lifecycle_id") and str(lifecycle.get("lifecycle_id") or "") != identity["position_lifecycle_id"]:
        return False
    if os.getenv("WSL_RUN_MARKET", "").upper() == "US":
        portfolio = str(identity.get("portfolio_epoch_id") or "")
        if not portfolio or str(lifecycle.get("portfolio_epoch_id") or "") != portfolio:
            return False
        if str(lifecycle.get("position_cycle_id") or "") != str(lifecycle.get("lifecycle_id") or ""):
            return False
    return bool(lifecycle.get("lifecycle_id"))


def _identity_is_current(identity: dict[str, str]) -> bool:
    if identity.get("account_id") == "CONFLICTING_POSITION_ACCOUNT_SCOPE":
        return False
    if not all(identity.get(key) for key in (
        "env", "account_id", "trading_epoch_id", "strategy_owner",
    )):
        return False
    try:
        from trader.account_state import get_account_key, resolve_env_name
        from trader.us.db.repos import _active_us_epoch, _get_engine_or_none

        if _get_engine_or_none() is None:
            return True
        if resolve_env_name() != identity["env"]:
            logger.error("[US_POSITION][LIFECYCLE][CURRENT_SCOPE_REJECTED] field=env")
            return False
        if get_account_key(env=identity["env"]) != identity["account_id"]:
            logger.error("[US_POSITION][LIFECYCLE][CURRENT_SCOPE_REJECTED] field=account_id")
            return False
        if str(_active_us_epoch() or "") != identity["trading_epoch_id"]:
            logger.error("[US_POSITION][LIFECYCLE][CURRENT_SCOPE_REJECTED] field=trading_epoch_id")
            return False
        return True
    except Exception as exc:
        logger.error("[US_POSITION][LIFECYCLE][CURRENT_SCOPE_UNAVAILABLE] error_type=%s",
                     type(exc).__name__)
        return False


def _bind_authoritative_position_identity(
    pos: dict,
    *,
    identity: dict[str, str],
    trade_date: str,
    fills: list[dict] | None,
    authoritative: bool,
    preloaded_risk_candidates: list[dict] | None = None,
) -> dict[str, str]:
    """Bind missing broker identity only from active-account or exact evidence."""
    if authoritative and not identity.get("trading_epoch_id"):
        try:
            from trader.us.db.repos import _active_us_epoch

            active_epoch = str(_active_us_epoch() or "")
        except Exception:
            active_epoch = ""
        if active_epoch:
            identity["trading_epoch_id"] = active_epoch
            pos["trading_epoch_id"] = active_epoch

    if not identity.get("trading_epoch_id"):
        return identity

    # Nov-10 AMGN: original intent/order carry account+epoch+portfolio+cycle,
    # but normalized KIS balance and some fill columns do not. Bridge only a
    # *fresh authoritative* zero->fully-filled original BUY proved by KIS,
    # exact account SHA256 and immutable signed contract. No ticker-only
    # historical adoption, no mutation of any original execution record.
    if authoritative and (
        not identity.get("position_lifecycle_id")
        or not identity.get("portfolio_epoch_id")
    ):
        from trader.us.original_buy_lineage import load_verified_us_original_buy_scope
        proof = load_verified_us_original_buy_scope(
            symbol=_sym(pos.get("symbol")), trade_date=trade_date,
            qty=_i(pos.get("qty")), identity=identity,
        )
        if proof is not None and all(
            not identity.get(key) or identity[key] == str(proof.get(key) or "")
            for key in ("env", "account_id", "trading_epoch_id", "strategy_owner",
                        "portfolio_epoch_id", "position_lifecycle_id", "position_cycle_id")
        ):
            for key in ("strategy_owner", "portfolio_epoch_id",
                        "position_cycle_id", "position_lifecycle_id"):
                identity[key] = str(proof[key])
                pos[key] = str(proof[key])
            pos["_verified_original_buy_fill"] = proof
            pos["lifecycle_identity_source"] = "EXACT_ORIGINAL_KIS_CUMULATIVE_FULL_BUY"
            return identity

    lifecycle_matches: dict[str, tuple[str, dict]] = {}
    try:
        from trader.us.db.repos import load_us_position_risk_state_candidates

        rows = (
            preloaded_risk_candidates if preloaded_risk_candidates is not None
            else load_us_position_risk_state_candidates(_sym(pos.get("symbol")), trade_date)
        )
    except Exception:
        rows = []
    for row in rows:
        state = row.get("state") if isinstance(row.get("state"), dict) else {}
        lifecycle = state.get("lifecycle") if isinstance(state.get("lifecycle"), dict) else {}
        row_epoch = str(row.get("trading_epoch_id") or lifecycle.get("trading_epoch_id") or "")
        lifecycle_env = str(lifecycle.get("env") or lifecycle.get("trading_env") or "").lower()
        lifecycle_account = str(lifecycle.get("account_id") or lifecycle.get("account_key") or "")
        owner = str(lifecycle.get("strategy_owner") or lifecycle.get("sleeve_id") or "").upper()
        lifecycle_id = str(lifecycle.get("lifecycle_id") or "")
        if (
            row_epoch == identity["trading_epoch_id"]
            and lifecycle_env == identity["env"]
            and lifecycle_account == identity["account_id"]
            and owner and lifecycle_id and lifecycle.get("is_open") is True
            and (
                not identity.get("strategy_owner")
                or identity["strategy_owner"] == owner
            )
            and (
                not identity.get("position_lifecycle_id")
                or identity["position_lifecycle_id"] == lifecycle_id
            )
        ):
            lifecycle_matches[lifecycle_id] = (owner, lifecycle)

    if len(lifecycle_matches) == 1:
        lifecycle_id, (owner, _lifecycle) = next(iter(lifecycle_matches.items()))
        portfolio = str(_lifecycle.get("portfolio_epoch_id") or "")
        cycle = str(_lifecycle.get("position_cycle_id") or "")
        if os.getenv("WSL_RUN_MARKET", "").upper() == "US" and (
            not portfolio or cycle != lifecycle_id
            or (identity.get("portfolio_epoch_id")
                and identity["portfolio_epoch_id"] != portfolio)
        ):
            return identity
        if portfolio:
            identity["portfolio_epoch_id"] = portfolio
            identity["position_cycle_id"] = lifecycle_id
            pos["portfolio_epoch_id"] = portfolio
            pos["position_cycle_id"] = lifecycle_id
        identity["strategy_owner"] = identity.get("strategy_owner") or owner
        identity["position_lifecycle_id"] = (
            identity.get("position_lifecycle_id") or lifecycle_id
        )
        if not pos.get("strategy_owner"):
            pos["strategy_owner"] = identity["strategy_owner"]
        if not pos.get("position_lifecycle_id"):
            pos["position_lifecycle_id"] = identity["position_lifecycle_id"]
        return identity

    fill_matches: list[tuple[str, str, str]] = []
    for fill in fills or []:
        meta = fill.get("meta") if isinstance(fill.get("meta"), dict) else {}
        if (
            _sym(fill.get("symbol")) != _sym(pos.get("symbol"))
            or str(fill.get("side") or "").upper() != "BUY"
            or _i(fill.get("qty")) <= 0
            or str(fill.get("trading_epoch_id") or meta.get("trading_epoch_id") or "")
            != identity["trading_epoch_id"]
            or str(fill.get("env") or meta.get("env") or meta.get("trading_env") or "").lower()
            != identity["env"]
            or str(fill.get("account_id") or meta.get("account_id") or meta.get("account_key") or "")
            != identity["account_id"]
        ):
            continue
        contract = meta.get("entry_exit_contract") if isinstance(meta.get("entry_exit_contract"), dict) else {}
        owner = str(
            fill.get("strategy_owner") or meta.get("strategy_owner")
            or fill.get("sleeve_id") or meta.get("sleeve_id")
            or contract.get("strategy_owner") or ""
        ).strip().upper()
        lifecycle_id = str(
            fill.get("position_lifecycle_id") or meta.get("position_lifecycle_id")
            or fill.get("position_cycle_id") or meta.get("position_cycle_id") or ""
        ).strip()
        portfolio = str(fill.get("portfolio_epoch_id") or meta.get("portfolio_epoch_id") or "")
        cycle = str(fill.get("position_cycle_id") or meta.get("position_cycle_id") or lifecycle_id)
        strict = os.getenv("WSL_RUN_MARKET", "").upper() == "US"
        if (
            owner and (not strict or bool(portfolio and lifecycle_id and cycle == lifecycle_id))
            and (not identity.get("portfolio_epoch_id")
                 or identity["portfolio_epoch_id"] == portfolio)
            and (not identity.get("strategy_owner") or identity["strategy_owner"] == owner)
            and (
                not identity.get("position_lifecycle_id")
                or lifecycle_id == identity["position_lifecycle_id"]
            )
        ):
            fill_matches.append((owner, lifecycle_id, portfolio))

    owners = {owner for owner, _, _ in fill_matches}
    lifecycle_ids = {lifecycle_id for _, lifecycle_id, _ in fill_matches if lifecycle_id}
    portfolio_ids = {portfolio for _, _, portfolio in fill_matches if portfolio}
    if len(owners) == 1:
        identity["strategy_owner"] = next(iter(owners))
        if not pos.get("strategy_owner"):
            pos["strategy_owner"] = identity["strategy_owner"]
        if len(lifecycle_ids) == 1 and all(lifecycle_id for _, lifecycle_id, _ in fill_matches):
            identity["position_lifecycle_id"] = next(iter(lifecycle_ids))
            identity["position_cycle_id"] = identity["position_lifecycle_id"]
            if not pos.get("position_lifecycle_id"):
                pos["position_lifecycle_id"] = identity["position_lifecycle_id"]
            pos["position_cycle_id"] = identity["position_lifecycle_id"]
        if len(portfolio_ids) == 1 and len(portfolio_ids) == len(
            {portfolio for _, _, portfolio in fill_matches}
        ) and all(portfolio for _, _, portfolio in fill_matches):
            identity["portfolio_epoch_id"] = next(iter(portfolio_ids))
            pos["portfolio_epoch_id"] = identity["portfolio_epoch_id"]
    return identity


def _confirmed_buy_fill(
    fills: list[dict] | None,
    symbol: str,
    identity: dict[str, str],
    *,
    after: str | datetime | None = None,
) -> tuple[dict, str] | None:
    """Return the earliest actual BUY fill tied to this account, epoch, and owner.

    When a prior lifecycle closed on the same trade date, ignore fills from the
    old cycle by requiring the BUY timestamp to be strictly after closed_at.
    """
    lower_bound: datetime | None = None
    if after:
        try:
            if isinstance(after, datetime):
                lower_bound = after if after.tzinfo else after.replace(tzinfo=timezone.utc)
            else:
                lower_bound = datetime.fromisoformat(str(after).replace("Z", "+00:00"))
                if lower_bound.tzinfo is None:
                    lower_bound = lower_bound.replace(tzinfo=timezone.utc)
            lower_bound = lower_bound.astimezone(timezone.utc)
        except Exception:
            lower_bound = None

    candidates: list[tuple[datetime, str, dict]] = []
    observed_only_candidates: list[dict] = []
    for fill in fills or []:
        if _sym(fill.get("symbol")) != _sym(symbol) or str(fill.get("side") or "").upper() != "BUY":
            continue
        meta = fill.get("meta") if isinstance(fill.get("meta"), dict) else {}
        contract = meta.get("entry_exit_contract") if isinstance(meta.get("entry_exit_contract"), dict) else {}
        epoch = fill.get("trading_epoch_id") or meta.get("trading_epoch_id")
        owner = (
            fill.get("strategy_owner") or meta.get("strategy_owner")
            or fill.get("sleeve_id") or meta.get("sleeve_id")
            or contract.get("strategy_owner")
        )
        lifecycle_id = (
            fill.get("position_lifecycle_id") or meta.get("position_lifecycle_id")
            or fill.get("position_cycle_id") or meta.get("position_cycle_id")
        )
        fill_env = fill.get("env") or meta.get("env") or meta.get("trading_env")
        fill_account = fill.get("account_id") or meta.get("account_id")
        if (
            str(epoch or "") != identity["trading_epoch_id"]
            or str(owner or "").strip().upper() != identity["strategy_owner"]
            or str(fill_env or "").strip().lower() != identity["env"]
            or str(fill_account or "").strip() != identity["account_id"]
            or (
                identity.get("position_lifecycle_id")
                and str(lifecycle_id or "") != identity["position_lifecycle_id"]
            )
        ):
            continue
        raw = fill.get("filled_at") or fill.get("execution_timestamp")
        if not raw:
            # P13: a cumulative KIS order proves original BUY qty but not
            # when its individual execution occurred. A first BUY can open
            # a position at the first authoritative position observation,
            # clearly labeled NOT BROKER EXECUTION. An old closed cycle is
            # NEVER re-opened from an unknown execution time.
            if (lower_bound is None
                    and fill.get("broker_execution_time_status")
                        == "UNKNOWN_KIS_ORDER_CUMULATIVE"
                    and (fill.get("broker_observed_at") or meta.get("broker_observed_at"))
                    and meta.get("lineage_resolution")
                        == "EXACT_ORIGINAL_KIS_CUMULATIVE_FULL_BUY"):
                observed_only_candidates.append(fill)
            continue
        try:
            if isinstance(raw, datetime):
                dt = raw if raw.tzinfo else raw.replace(tzinfo=timezone.utc)
                text_value = dt.isoformat()
            else:
                text_value = str(raw)
                dt = datetime.fromisoformat(text_value.replace("Z", "+00:00"))
                if dt.tzinfo is None:
                    dt = dt.replace(tzinfo=timezone.utc)
            dt_utc = dt.astimezone(timezone.utc)
            if lower_bound is not None and dt_utc <= lower_bound:
                continue
            candidates.append((dt_utc, text_value, fill))
        except Exception:
            continue
    if not candidates:
        if len(observed_only_candidates) == 1:
            return observed_only_candidates[0], None
        return None
    candidates.sort(key=lambda item: item[0])
    _, opened_at, fill = candidates[0]
    return fill, opened_at


def _save_lifecycle(symbol: str, trade_date: str, lifecycle: dict, *, base: dict | None = None) -> dict:
    # The generic risk-state writer replaces the whole state JSONB, so an
    # older tick can otherwise erase a concurrent TP/stop or high-watermark.
    # Persist this leaf atomically and return the exact merged DB version.
    from trader.us.db.repos import save_us_position_lifecycle_atomic
    return save_us_position_lifecycle_atomic(symbol, trade_date, lifecycle)


def reconcile_us_position_lifecycles(
    *,
    positions: list[dict],
    trade_date: str,
    now: datetime,
    authoritative: bool,
    fills: list[dict] | None = None,
    env: str | None = None,
    managed_owners: set[str] | None = None,
) -> dict[str, dict]:
    """Carry scoped open lifecycle state forward; never close another sleeve."""
    now_iso = _iso(now)
    from trader.us.strategy_ownership import owner_for_symbol
    owners = {str(o).upper() for o in managed_owners} if managed_owners is not None else None
    # Even an owner-unknown/mismatched broker holding is evidence of NONZERO.
    # It may not be mutated by this owner, nor mistaken for an absent holding.
    held_in_full_broker_observation = {
        _sym(p.get("symbol")) for p in positions or []
        if _sym(p.get("symbol")) and _i(p.get("qty")) > 0
    }
    current: dict[str, dict] = {
        _sym(p.get("symbol")): p for p in positions or []
        if _sym(p.get("symbol")) and _i(p.get("qty")) > 0
        and (
            owners is None
            or (
                owner_for_symbol(p.get("symbol")) in owners
                and str(
                    p.get("strategy_owner")
                    or (p.get("meta") or {}).get("strategy_owner")
                    or owner_for_symbol(p.get("symbol"))
                ).upper() in owners
            )
        )
    }
    out: dict[str, dict] = {}
    open_latest = load_latest_open_us_position_lifecycles(trade_date)
    # Reuse bounded history for exact identity recovery rather than one query
    # per position. Failure retains the legacy per-symbol read semantics.
    from trader.us.db.repos import load_us_position_risk_state_candidates_batch
    risk_candidates_by_symbol = load_us_position_risk_state_candidates_batch(
        list(current), trade_date,
    ) if current else {}

    for symbol, pos in current.items():
        qty = _i(pos.get("qty"))
        entry = _position_entry_price(pos)
        if os.getenv("WSL_RUN_MARKET", "").upper() == "US":
            from trader.us.execution.us_legacy_nine_active_sell import enrich_legacy_nine_v2_decision_position
            original = enrich_legacy_nine_v2_decision_position(pos, trade_date=trade_date)
            if original is not pos and original.get("legacy_nine_decision_only_provisional") is True:
                pos.update(original)
                # Restore an independently proven historical peak even when
                # the first live quote is unavailable. This is a carry of the
                # original price/time pair, not a new price observation or
                # permission to SELL under a retroactive portfolio identity.
                archive = original.get("_verified_legacy_runtime_lifecycle") or {}
                if authoritative and archive.get("lifecycle_id"):
                    current_row = next((row for row in risk_candidates_by_symbol.get(symbol, [])
                                        if str(row.get("trading_epoch_id") or "") ==
                                           str(archive.get("trading_epoch_id") or "")), {})
                    leaf = (current_row.get("state") or {}).get("lifecycle") or {}
                    peak_durable = (
                        str(current_row.get("trade_date") or "") == str(trade_date)
                        and all(str(leaf.get(key) or "") == str(archive.get(key) or "")
                                for key in ("lifecycle_id", "account_id", "env",
                                            "trading_epoch_id", "strategy_owner",
                                            "portfolio_epoch_id", "position_cycle_id"))
                        and leaf.get("is_open") is True
                        and _f(leaf.get("high_watermark")) >= _f(archive.get("high_watermark")) > 0
                        and leaf.get("high_watermark_at")
                        and leaf.get("high_watermark_source") == "us_position_risk_state"
                        and (leaf.get("entry_policy") or {}).get("entry_exit_contract_sha256")
                            == (archive.get("entry_policy") or {}).get("entry_exit_contract_sha256")
                    )
                    try:
                        restored = leaf if peak_durable else update_us_position_high_watermark(
                            symbol=symbol, trade_date=trade_date,
                            lifecycle_id=str(archive["lifecycle_id"]),
                            current_price=0.0, entry_price=0.0, now=now, position=pos,
                        )
                        if restored.get("is_open") is True:
                            pos.update({
                                "high_watermark": restored.get("high_watermark"),
                                "max_price": restored.get("high_watermark"),
                                "high_watermark_at": restored.get("high_watermark_at"),
                                "high_watermark_source": restored.get("high_watermark_source"),
                                "high_watermark_lifecycle_id": restored.get("lifecycle_id"),
                            })
                    except Exception as exc:
                        logger.warning(
                            "[US_POSITION][LIFECYCLE][LEGACY_HWM_RESTORE_UNVERIFIED] symbol=%s type=%s",
                            symbol, type(exc).__name__,
                        )
                # Legacy original scope is not a canonical portfolio. Do not
                # manufacture one; the router proves forward SELL separately.
                logger.info(
                    "[US_POSITION][LIFECYCLE][LEGACY_ORIGINAL_LINK_VERIFIED] symbol=%s",
                    symbol,
                )
                continue
        identity = _position_identity(pos, env=env)
        identity = _bind_authoritative_position_identity(
            pos,
            identity=identity,
            trade_date=trade_date,
            fills=fills,
            authoritative=authoritative,
            preloaded_risk_candidates=risk_candidates_by_symbol.get(symbol),
        )
        if not all(identity.get(key) for key in (
            "env", "account_id", "trading_epoch_id", "strategy_owner",
        )):
            pos["lifecycle_identity_status"] = "MISSING_OR_AMBIGUOUS"
            logger.error(
                "[US_POSITION][LIFECYCLE][IDENTITY_MISSING] symbol=%s env=%s epoch=%s owner=%s action=PROTECTIVE",
                symbol, identity.get("env") or "NA",
                identity.get("trading_epoch_id") or "NA",
                identity.get("strategy_owner") or "NA",
            )
            continue
        # For unchanged canonical same-day state, a single fresh statement
        # proves both the active account epoch and the current risk row.
        # Any lifecycle mutation or uncertain proof retains the original
        # scope check, latest-row read and atomic writer.
        exact_noop_latest = None
        try:
            from trader.us.lifecycle_exact_noop_read import read_exact_same_day_lifecycle
            exact_candidate = read_exact_same_day_lifecycle(symbol, trade_date, identity)
            if exact_candidate is not None:
                candidate_leaf = (exact_candidate.get("state") or {}).get("lifecycle") or {}
                from trader.us.position_contract_provenance import carry_entry_policy
                if (
                    isinstance(candidate_leaf, dict)
                    and candidate_leaf.get("is_open") is True
                    and _lifecycle_matches_identity(candidate_leaf, identity)
                    and candidate_leaf.get("account_id") == identity["account_id"]
                    and str(exact_candidate.get("trade_date")) == str(trade_date)
                    and str(exact_candidate.get("trading_epoch_id")) == identity["trading_epoch_id"]
                    and candidate_leaf.get("last_seen_qty") == qty
                    and candidate_leaf.get("last_seen_trade_date") == trade_date
                    and candidate_leaf.get("last_holding_day_counted") == trade_date
                    and candidate_leaf.get("identity_status") == "IDENTIFIED"
                    and candidate_leaf.get("entry_policy") == carry_entry_policy(
                        dict(candidate_leaf.get("entry_policy") or {}), _entry_policy(pos),
                    )
                ):
                    exact_noop_latest = exact_candidate
        except Exception as exc:
            logger.debug("[US_POSITION][LIFECYCLE][EXACT_NOOP_UNAVAILABLE] symbol=%s type=%s", symbol, type(exc).__name__)
        if exact_noop_latest is None and not _identity_is_current(identity):
            pos["lifecycle_identity_status"] = "AMBIGUOUS_OR_MISMATCHED"
            logger.error(
                "[US_POSITION][LIFECYCLE][IDENTITY_MISMATCH] symbol=%s env=%s epoch=%s owner=%s action=PROTECTIVE",
                symbol, identity["env"], identity["trading_epoch_id"],
                identity["strategy_owner"],
            )
            continue
        if os.getenv("WSL_RUN_MARKET", "").upper() == "US" and (
            not identity.get("portfolio_epoch_id")
            or not identity.get("position_lifecycle_id")
            or (identity.get("position_cycle_id")
                and identity["position_cycle_id"] != identity["position_lifecycle_id"])
        ):
            pos["lifecycle_identity_status"] = "ORIGINAL_PORTFOLIO_CYCLE_UNVERIFIED"
            logger.error(
                "[US_POSITION][LIFECYCLE][ORIGINAL_SCOPE_FENCED] "
                "symbol=%s action=NO_CURRENT_CYCLE_ADOPTION", symbol,
            )
            continue
        # Resolve latest lifecycle after binding authoritative identity.
        latest = (exact_noop_latest if exact_noop_latest is not None
                  else load_latest_us_position_risk_state(symbol, trade_date))
        lifecycle = dict(((latest.get("state") or {}).get("lifecycle") or {}))
        if (not lifecycle and identity.get("portfolio_epoch_id")
                and identity.get("position_lifecycle_id")
                and os.getenv("WSL_RUN_MARKET", "").upper() == "US"):
            # Today's soft-stop counters can be persisted before the
            # lifecycle leaf is carried. An empty leaf is not a new cycle.
            # Use only the newest nonempty leaf in the same epoch; never
            # search past a closed or conflicting lifecycle to revive an old one.
            for candidate in risk_candidates_by_symbol.get(symbol, []):
                if str(candidate.get("trading_epoch_id") or "") != identity["trading_epoch_id"]:
                    continue
                previous = ((candidate.get("state") or {}).get("lifecycle") or {})
                if not previous:
                    continue
                if (previous.get("is_open") is True
                        and previous.get("account_id") == identity["account_id"]
                        and _lifecycle_matches_identity(previous, identity)):
                    latest = candidate
                    lifecycle = dict(previous)
                break
        # A persisted same-day lifecycle can be reused only with an exact
        # owner/account/epoch/lifecycle match. A prior-day row must still be
        # carried into today's row; a stale tick may never overwrite newer
        # state, and a changed broker holding must be persisted.
        _persisted_current_lifecycle = (
            dict(lifecycle)
            if str(latest.get("trade_date") or "") == str(trade_date)
            and str(latest.get("trading_epoch_id") or "") == identity["trading_epoch_id"]
            and _lifecycle_matches_identity(lifecycle, identity)
            else None
        )
        if lifecycle and not _lifecycle_matches_identity(lifecycle, identity):
            lifecycle = {}
        if not lifecycle or lifecycle.get("is_open") is False:
            original_proof = pos.get("_verified_original_buy_fill")
            candidate_fills = list(fills or [])
            native_standard = (
                os.getenv("WSL_RUN_MARKET", "").upper() == "US"
                and identity["strategy_owner"] == "US_STANDARD"
            )
            if native_standard:
                # A canonical position already has its BUY-time cycle.
                # Do not manufacture a new ID from today's balance/price if
                # the risk leaf has not been created (or was lost). Resolve
                # the actual signed original BUY through the same source
                # query used by the authoritative snapshot writer.
                from trader.us.original_buy_lineage import load_verified_us_original_buy_scope
                original_proof = (
                    load_verified_us_original_buy_scope(
                        symbol=symbol, trade_date=trade_date, qty=qty, identity=identity,
                    )
                    if authoritative and lifecycle.get("is_open") is not False else None
                )
                if not original_proof or any(
                    str(original_proof.get(k) or "") != identity.get(k)
                    for k in ("env", "account_id", "trading_epoch_id", "strategy_owner",
                              "portfolio_epoch_id", "position_cycle_id", "position_lifecycle_id")
                ):
                    pos["lifecycle_identity_status"] = "ORIGINAL_BUY_SCOPE_UNVERIFIED"
                    logger.error(
                        "[US_POSITION][LIFECYCLE][ORIGINAL_BUY_REQUIRED] "
                        "symbol=%s action=NO_SYNTHETIC_CYCLE", symbol,
                    )
                    continue
                # Only the independently matched native fill can initialize
                # the canonical open state; unrelated same-symbol fills are
                # not candidates for this creation.
                candidate_fills = []
            if isinstance(original_proof, dict):
                # Original broker-positive evidence already independently
                # matched intent/order/account/cycle; no synthetic fill.
                candidate_fills.append(original_proof)
            confirmed_buy = _confirmed_buy_fill(
                candidate_fills, symbol, identity,
                after=lifecycle.get("closed_at") if lifecycle else None,
            )
            confirmed_fill, confirmed_opened_at = confirmed_buy or ({}, None)
            fill_meta = confirmed_fill.get("meta") if isinstance(confirmed_fill.get("meta"), dict) else {}
            fill_lifecycle_id = str(
                confirmed_fill.get("position_lifecycle_id")
                or fill_meta.get("position_lifecycle_id")
                or confirmed_fill.get("position_cycle_id")
                or fill_meta.get("position_cycle_id")
                or ""
            ).strip()
            _original_unknown_clock = bool(
                native_standard and confirmed_fill
                and confirmed_fill.get("broker_execution_time_status")
                    == "UNKNOWN_KIS_ORDER_CUMULATIVE"
                and not (lifecycle or {}).get("closed_at")
                and confirmed_fill.get("broker_observed_at")
                and fill_meta.get("lineage_resolution")
                    == "EXACT_ORIGINAL_KIS_CUMULATIVE_FULL_BUY"
            )
            if native_standard and (
                (not confirmed_opened_at and not _original_unknown_clock)
                or fill_lifecycle_id != identity.get("position_lifecycle_id")
            ):
                pos["lifecycle_identity_status"] = "ORIGINAL_BUY_SCOPE_UNVERIFIED"
                logger.error("[US_POSITION][LIFECYCLE][ORIGINAL_BUY_FILL_REJECTED] symbol=%s", symbol)
                continue
            opened_at = confirmed_opened_at or now_iso
            opened_at_source = (
                "confirmed_buy_fill" if confirmed_opened_at else
                "first_authoritative_position_observation_execution_time_unknown"
                if _original_unknown_clock else
                "first_authoritative_position_observation"
            )
            lifecycle_id = _new_lifecycle_id(
                symbol, trade_date, opened_at, entry, qty, identity,
                str(lifecycle.get("lifecycle_id") or "") if lifecycle else None,
            )
            if fill_lifecycle_id:
                lifecycle_id = fill_lifecycle_id
            fill_policy = _entry_policy(confirmed_fill) if confirmed_buy else {}
            lifecycle = {
                "lifecycle_id": lifecycle_id,
                "is_open": True,
                "opened_trade_date": trade_date,
                "opened_at": opened_at,
                "opened_at_source": opened_at_source,
                "closed_trade_date": None,
                "closed_at": None,
                "entry_price": entry,
                "first_seen_qty": qty,
                "last_seen_qty": qty,
                "last_seen_trade_date": trade_date,
                "holding_trade_days": 1,
                "last_holding_day_counted": trade_date,
                "high_watermark": max(entry, _f(pos.get("current_price_usd") or pos.get("current_price") or pos.get("current_px"))),
                "high_watermark_at": now_iso,
                "high_watermark_source": "us_position_risk_state",
                "entry_policy": fill_policy if fill_lifecycle_id == lifecycle_id else {},
            }
            lifecycle.update({
                "env": identity["env"],
                "account_id": identity["account_id"],
                "trading_epoch_id": identity["trading_epoch_id"],
                "portfolio_epoch_id": identity.get("portfolio_epoch_id") or "",
                "position_cycle_id": lifecycle_id,
                "strategy_owner": identity["strategy_owner"],
                "sleeve_id": identity["strategy_owner"],
            })
            identity["position_lifecycle_id"] = lifecycle_id
        else:
            if os.getenv("WSL_RUN_MARKET", "").upper() == "US":
                if (not identity.get("portfolio_epoch_id")
                    or str(lifecycle.get("portfolio_epoch_id") or "")
                       != identity["portfolio_epoch_id"]
                    or str(lifecycle.get("position_cycle_id") or "")
                       != str(lifecycle.get("lifecycle_id") or "")):
                    pos["lifecycle_identity_status"] = "PORTFOLIO_CYCLE_UNVERIFIED"
                    continue
            lifecycle["last_seen_qty"] = qty
            lifecycle["last_seen_trade_date"] = trade_date
            if lifecycle.get("last_holding_day_counted") != trade_date:
                lifecycle["holding_trade_days"] = _i(lifecycle.get("holding_trade_days"), 1) + 1
                lifecycle["last_holding_day_counted"] = trade_date
            identity["position_lifecycle_id"] = str(lifecycle.get("lifecycle_id") or "")
        # A derived risk row must not overwrite the exact signed BUY payload.
        # Reuse it only after the account/epoch/cycle match above; null loss is
        # repaired from the valid original, never by recomputing a signature.
        from trader.us.position_contract_provenance import carry_entry_policy
        lifecycle["entry_policy"] = carry_entry_policy(
            dict(lifecycle.get("entry_policy") or {}), _entry_policy(pos),
        )
        lifecycle["identity_status"] = "IDENTIFIED"
        if _persisted_current_lifecycle is not None and lifecycle == _persisted_current_lifecycle:
            # Exact no-op: avoiding a remote DB write does not discard a real
            # late fill. Qty, lifecycle identity, stage or date changes still
            # take the existing atomic writer route.
            logger.debug(
                "[US_POSITION][LIFECYCLE_PERSIST_NOOP] symbol=%s trade_date=%s lifecycle_id=%s",
                symbol, trade_date, lifecycle.get("lifecycle_id"),
            )
        else:
            if exact_noop_latest is not None:
                # Defensive invariant: the narrow read is never authority to
                # write. A future policy-field change must return to the full
                # validation path on the next observation.
                logger.error("[US_POSITION][LIFECYCLE][EXACT_NOOP_DRIFT] symbol=%s action=DEFER_MUTATION",symbol)
                pos["lifecycle_identity_status"] = "AMBIGUOUS_OR_MISMATCHED"
                continue
            lifecycle = _save_lifecycle(symbol, trade_date, lifecycle)
        carried_policy = dict(lifecycle.get("entry_policy") or {})
        pos.update({
            "position_lifecycle_id": lifecycle.get("lifecycle_id"),
            "position_cycle_id": lifecycle.get("position_cycle_id") or lifecycle.get("lifecycle_id"),
            "portfolio_epoch_id": lifecycle.get("portfolio_epoch_id"),
            "opened_trade_date": lifecycle.get("opened_trade_date"),
            "opened_at": lifecycle.get("opened_at"),
            "opened_at_source": lifecycle.get("opened_at_source"),
            "holding_trade_days": lifecycle.get("holding_trade_days"),
            "lifecycle_state_source": "us_position_risk_state",
            "lifecycle_identity_status": "IDENTIFIED",
            **carried_policy,
        })
        pos_meta = dict(pos.get("meta") or {})
        pos_meta.update(carried_policy)
        pos["meta"] = pos_meta
        out[symbol] = lifecycle
        logger.info("[US_POSITION][LIFECYCLE] symbol=%s lifecycle_id=%s is_open=%d opened_trade_date=%s holding_trade_days=%s", symbol, lifecycle.get("lifecycle_id"), 1, lifecycle.get("opened_trade_date"), lifecycle.get("holding_trade_days"))

    if authoritative:
        for symbol, lifecycle in (open_latest or {}).items():
            if owners is not None:
                persisted_owner = str(lifecycle.get("strategy_owner") or "").upper()
                # Unknown owner must never be closed by a scoped reconciliation;
                # an absent symbol in an owner's filtered snapshot is not zero.
                if persisted_owner not in owners or owner_for_symbol(symbol) not in owners:
                    continue
            if symbol in current or symbol in held_in_full_broker_observation:
                continue
            closed = dict(lifecycle)
            closed.update({"is_open": False, "closed_trade_date": trade_date, "closed_at": now_iso, "last_seen_qty": 0})
            closed = _save_lifecycle(symbol, trade_date, closed)
            out[symbol] = closed
            logger.info("[US_POSITION][LIFECYCLE] symbol=%s lifecycle_id=%s is_open=0 opened_trade_date=%s holding_trade_days=%s", symbol, closed.get("lifecycle_id"), closed.get("opened_trade_date"), closed.get("holding_trade_days"))
    return out


def _same_transaction_hwm_row(*, symbol, trade_date, lifecycle_id, current_price,
                              entry_price, position, committed_risk_state):
    """Reuse only the immediately committed same-day row for a no-op HWM.

    The caller still performs all current identity and original BUY checks.
    New highs, old dates, incomplete identities and non-atomic reads must use
    the existing durable load/write path. No across-tick memo or guessed HWM.
    """
    from trader.us.db.repos import CommittedUSRiskState
    if (not isinstance(committed_risk_state, CommittedUSRiskState)
            or not isinstance(position, dict)
            or os.getenv("WSL_RUN_MARKET", "").upper() != "US"
            or str(committed_risk_state.get("trade_date")) != str(trade_date)
            or _sym(committed_risk_state.get("symbol")) != symbol):
        return None
    identity = _position_identity(position, env=None)
    leaf = (committed_risk_state.get("state") or {}).get("lifecycle") or {}
    if (not isinstance(leaf, dict)
            or _sym(position.get("symbol")) != symbol
            or identity.get("position_lifecycle_id") != lifecycle_id
            or leaf.get("lifecycle_id") != lifecycle_id
            or not all(identity.get(k) for k in ("env","account_id","trading_epoch_id","strategy_owner"))
            or str(committed_risk_state.get("trading_epoch_id") or "") != identity["trading_epoch_id"]
            or any(str(leaf.get(k) or "") != identity[k] for k in
                   ("env","account_id","trading_epoch_id","strategy_owner"))
            or leaf.get("is_open") is not True
            or leaf.get("high_watermark_source") != "us_position_risk_state"
            or not leaf.get("high_watermark_at")):
        return None
    if identity.get("portfolio_epoch_id"):
        if (not _lifecycle_matches_identity(leaf, identity)
                or identity.get("position_cycle_id") != lifecycle_id):
            return None
    elif leaf.get("portfolio_epoch_id") or leaf.get("position_cycle_id"):
        return None
    import math
    high = _f(leaf.get("high_watermark"))
    if (not all(math.isfinite(x) and x > 0 for x in (high, _f(current_price), _f(entry_price)))
            or max(_f(current_price), _f(entry_price)) > high):
        return None
    return committed_risk_state


def update_us_position_high_watermark(*, symbol: str, trade_date: str, lifecycle_id: str, current_price: float, entry_price: float, now: datetime, position: dict | None = None, committed_risk_state: dict | None = None) -> dict:
    symbol = _sym(symbol)
    latest = _same_transaction_hwm_row(
        symbol=symbol, trade_date=trade_date, lifecycle_id=lifecycle_id,
        current_price=current_price, entry_price=entry_price, position=position,
        committed_risk_state=committed_risk_state)
    if latest is None:
        latest = load_latest_us_position_risk_state(symbol, trade_date)
    else:
        logger.info("[US_POSITION][HIGH_WATERMARK_REUSE_COMMITTED] symbol=%s lifecycle_id=%s", symbol, lifecycle_id)
    lifecycle = dict(((latest.get("state") or {}).get("lifecycle") or {}))
    # Native US exit evaluation must update only the already-bound open
    # lifecycle. Legacy V2 retains its original historical risk lifecycle;
    # its separate prospective SELL scope must never replace the BUY history.
    if position is not None and os.getenv("WSL_RUN_MARKET", "").upper() == "US":
        identity = _position_identity(position, env=None)
        if (_sym(position.get("symbol")) != symbol
                or identity.get("position_lifecycle_id") != lifecycle_id):
            raise ValueError("US_HIGH_WATERMARK_ORIGINAL_SCOPE_UNVERIFIED")
        if not identity.get("portfolio_epoch_id"):
            from trader.us.execution.us_legacy_nine_active_sell import (
                enrich_legacy_nine_v2_decision_position,
            )
            # The caller's provisional flag is NOT sufficient proof.
            # Re-prove original BUY, native net fills and exact historical
            # runtime scope through the existing read-only legacy bridge.
            proven = enrich_legacy_nine_v2_decision_position(position, trade_date=trade_date)
            original = proven.get("_verified_legacy_runtime_lifecycle") or {}
            proven_identity = _position_identity(proven, env=None)
            if (
                proven is position
                or proven.get("legacy_nine_decision_only_provisional") is not True
                or not _identity_is_current(proven_identity)
                or original.get("lifecycle_id") != lifecycle_id
                or original.get("is_open") is not True
                or original.get("portfolio_epoch_id")
                or original.get("position_cycle_id")
                or any(str(original.get(k) or "") != proven_identity.get(k)
                       for k in ("account_id", "env", "trading_epoch_id", "strategy_owner"))
                or (lifecycle and (
                    lifecycle.get("lifecycle_id") != lifecycle_id
                    or lifecycle.get("is_open") is not True
                    or any(str(lifecycle.get(k) or "") != str(original.get(k) or "")
                           for k in ("account_id", "env", "trading_epoch_id", "strategy_owner",
                                     "portfolio_epoch_id", "position_cycle_id"))
                ))
                or _f(original.get("high_watermark")) <= 0
                or not original.get("high_watermark_at")
            ):
                raise ValueError("US_HIGH_WATERMARK_LEGACY_ORIGINAL_UNVERIFIED")
            # Keep original opening date and recorded peak/time. Never
            # manufacture a canonical portfolio/cycle for a legacy risk row.
            current_leaf = dict(lifecycle)
            lifecycle = dict(original)
            # A verified later risk leaf can have a higher peak than the
            # archived BUY-time history. Preserve the peak/timestamp pair
            # from the exact same original scope instead of fencing every
            # tick after the first new high.
            if current_leaf:
                original_sha = (original.get("entry_policy") or {}).get("entry_exit_contract_sha256")
                current_sha = (current_leaf.get("entry_policy") or {}).get("entry_exit_contract_sha256")
                if current_sha != original_sha:
                    raise ValueError("US_HIGH_WATERMARK_LEGACY_CONTRACT_CONFLICT")
                if _f(current_leaf.get("high_watermark")) >= _f(original.get("high_watermark")):
                    if (not current_leaf.get("high_watermark_at")
                            or current_leaf.get("high_watermark_source") != "us_position_risk_state"):
                        raise ValueError("US_HIGH_WATERMARK_LEGACY_PEAK_PROOF_MISSING")
                    for field in ("high_watermark", "high_watermark_at", "high_watermark_source"):
                        lifecycle[field] = current_leaf[field]
        elif (
            identity.get("position_cycle_id") != lifecycle_id
            or not _identity_is_current(identity)
            or not _lifecycle_matches_identity(lifecycle, identity)
            or lifecycle.get("is_open") is not True
        ):
            raise ValueError("US_HIGH_WATERMARK_ORIGINAL_SCOPE_UNVERIFIED")
    now_iso = _iso(now)
    same = lifecycle.get("lifecycle_id") == lifecycle_id
    previous = _f(lifecycle.get("high_watermark")) if same else 0.0
    new_high = max(previous, _f(current_price), _f(entry_price)) if same else max(_f(current_price), _f(entry_price))
    # Already durable same-day high-watermark: avoid a redundant UPDATE at
    # every tick. A prior-day row, missing provenance, or new record must
    # still be written, and any new price high always goes through the atomic
    # writer. This cannot discard actual broker fills or position transitions.
    if (
        same
        and new_high == previous
        and str(latest.get("trade_date") or "") == str(trade_date)
        and ((latest.get("state") or {}).get("lifecycle") or {}).get("lifecycle_id") == lifecycle_id
        and _f(((latest.get("state") or {}).get("lifecycle") or {}).get("high_watermark")) == new_high
        and ((latest.get("state") or {}).get("lifecycle") or {}).get("high_watermark_at") == lifecycle.get("high_watermark_at")
        and ((latest.get("state") or {}).get("lifecycle") or {}).get("high_watermark_source") == "us_position_risk_state"
        and lifecycle.get("high_watermark_source") == "us_position_risk_state"
        and lifecycle.get("high_watermark_at")
        and lifecycle.get("is_open") is True
    ):
        logger.info(
            "[US_POSITION][HIGH_WATERMARK_NOOP] symbol=%s lifecycle_id=%s "
            "saved=%.4f reason=same_cycle_same_day_non_increasing",
            symbol, lifecycle_id, previous,
        )
        return lifecycle
    lifecycle.update({"lifecycle_id": lifecycle_id, "high_watermark": new_high, "high_watermark_at": now_iso if new_high != previous else lifecycle.get("high_watermark_at") or now_iso, "high_watermark_source": "us_position_risk_state"})
    if "is_open" not in lifecycle:
        lifecycle["is_open"] = True
    lifecycle = _save_lifecycle(symbol, trade_date, lifecycle)
    logger.info("[US_POSITION][HIGH_WATERMARK] symbol=%s lifecycle_id=%s previous=%.4f current=%.4f saved=%.4f source=us_position_risk_state", symbol, lifecycle_id, previous, current_price, new_high)
    return lifecycle
