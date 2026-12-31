"""Fresh all-venue native balance evidence for observation, never submit authority.

A deliberate cadence skip is not a failed native inquiry. A same-session proof
may be reused only while its *original* clocks and immutable scope, native
quantity/identity and exact Stage4/fill marker remain current. This module does
not mutate the Tick's broker cache, positions, orders, or execution claims.
"""
from __future__ import annotations

import math
import time
from decimal import Decimal, InvalidOperation

from .protection_coverage import _key

_FULL_VENUES = {"NASD", "NYSE", "AMEX"}
_MAX_REUSE_AGE = 30.0
_MAX_BALANCE_AGE = 60.0


def _exact_qty(value):
    if isinstance(value, bool):
        raise ValueError("boolean quantity")
    try:
        qty = Decimal(str(value).replace(",", "").strip())
    except (ValueError, InvalidOperation, TypeError) as exc:
        raise ValueError("quantity") from exc
    if not qty.is_finite() or qty < 0 or qty != qty.to_integral_value():
        raise ValueError("quantity")
    return int(qty)


def _quantities(rows, *, native=False):
    if not isinstance(rows, list):
        raise ValueError("missing roster")
    answer = {}
    seen = set()
    for row in rows:
        if not isinstance(row, dict):
            raise ValueError("invalid row")
        if native:
            symbols = [str(row[k]).strip().upper() for k in
                       ("ovrs_pdno", "pdno", "PDNO", "symbol") if row.get(k) not in (None, "")]
            quantities = [_exact_qty(row[k]) for k in
                          ("ovrs_cblc_qty", "cblc_qty", "hldg_qty", "qty")
                          if row.get(k) not in (None, "")]
        else:
            symbols = [str(row.get("symbol") or "").strip().upper()]
            quantities = [_exact_qty(row.get("qty"))]
        if (not symbols or not symbols[0] or len(set(symbols)) != 1
                or not quantities or len(set(quantities)) != 1
                or symbols[0] in seen):
            raise ValueError("ambiguous native holding")
        seen.add(symbols[0])
        if quantities[0]:
            answer[symbols[0]] = quantities[0]
    return answer


def _original_venue_quantities(originals):
    # Reconcile the actual individual native pages, not merely counts. The
    # broker client's documented identical/same-venue page deduplication is
    # permitted only for identical evidence; distinct proven venues sum qty.
    venues = {"NASD":"NASD","NASDAQ":"NASD","NYSE":"NYSE","NYS":"NYSE",
              "AMEX":"AMEX","AMS":"AMEX"}
    seen = {}
    total = {}
    for requested, original in originals.items():
        for row in original["output1"]:
            if not isinstance(row, dict):
                raise ValueError("invalid original row")
            symbols = [str(row[k]).strip().upper() for k in ("ovrs_pdno","pdno","PDNO","symbol")
                       if row.get(k) not in (None,"")]
            quantities = [_exact_qty(row[k]) for k in ("ovrs_cblc_qty","cblc_qty","hldg_qty","qty")
                          if row.get(k) not in (None,"")]
            declared = [venues.get(str(row[k]).strip().upper()) for k in
                        ("ovrs_excg_cd","exchange") if row.get(k) not in (None,"")]
            # tr_mket_name may be a human display name, not a venue code.
            market_name = venues.get(str(row.get("tr_mket_name") or "").strip().upper())
            if market_name is not None:
                declared.append(market_name)
            if (not symbols or not symbols[0] or len(set(symbols))!=1 or not quantities
                    or len(set(quantities))!=1 or not declared or None in declared
                    or len(set(declared))!=1):
                raise ValueError("ambiguous original row")
            pair=(symbols[0],declared[0])
            if pair in seen:
                if seen[pair] != row:
                    raise ValueError("conflicting duplicate original")
                continue
            seen[pair]=row
            if quantities[0]:
                total[symbols[0]]=total.get(symbols[0],0)+quantities[0]
    return total


def native_quantities(balance):
    """Require an explicit complete *all-venue* native source; no normalizer defaults."""
    try:
        raw = balance["raw_balance"]
        if (not isinstance(raw, dict) or raw.get("rt_cd") != "0"
                or raw.get("balance_complete") is not True
                or raw.get("balance_authoritative") is not True
                or raw.get("failed_exchanges") != {} or raw.get("balance_conflicts") != []
                or balance.get("balance_parse_status") != "OK"):
            return None
        venues = raw.get("queried_exchanges")
        originals, counts = raw.get("raw_by_exchange"), raw.get("exchange_result_counts")
        if (not isinstance(venues, list) or len(venues) != 3 or set(venues) != _FULL_VENUES
                or not isinstance(originals, dict) or set(originals) != _FULL_VENUES
                or not isinstance(counts, dict) or set(counts) != _FULL_VENUES):
            return None
        for venue in venues:
            original = originals[venue]
            if (not isinstance(original, dict) or original.get("rt_cd") != "0"
                    or not isinstance(original.get("output1"), list)
                    or counts[venue] != len(original["output1"])):
                return None
        qty = _quantities(raw.get("output1"), native=True)
        normalized = _quantities(balance.get("positions"))
        original_qty = _original_venue_quantities(originals)
        return qty if qty == normalized == original_qty else None
    except (KeyError, TypeError, ValueError, InvalidOperation):
        return None


def roster_fingerprint(positions, *, account_digest, epoch):
    """Quantity and exact standard lifecycle identity; dedicated TQQQ stays separate."""
    try:
        qty = _quantities(positions)
        standard = []
        unknown = 0
        for p in positions:
            symbol = str(p.get("symbol") or "").strip().upper()
            if not qty.get(symbol) or symbol == "TQQQ":
                continue
            key = _key(p)
            if (key is None or key[0] != "practice" or key[1] != account_digest
                    or key[2] != epoch
                    or p.get("epoch_visibility_status") == "STALE_EPOCH_VISIBLE_PROTECTIVE"):
                unknown += 1
                continue
            standard.append([list(key), qty[symbol]])
        standard.sort()
        return {"quantities": qty, "standard": standard, "unknown_count": unknown}
    except (TypeError, ValueError):
        return None


def stage4_marker(health, fills):
    """Changes to any current fill row, READY generation or pending state revoke reuse."""
    try:
        if (health.get("worker_state") != "READY"
                or health.get("reconcile_status") not in ("OK", "WARN")
                or int(health["pending_count"]) != 0 or int(health["unresolved_count"]) != 0
                or not health.get("writer_generation") or not health.get("evidence_at")):
            return None
        from trader.us.execution.stage4_fill_memo import fills_digest
        return [str(health["writer_generation"]), str(health["evidence_at"]),
                str(health["replay_status"]), int(health["filled_rows"]), fills_digest(fills)]
    except (KeyError, TypeError, ValueError, OverflowError):
        return None


def make_proof(balance, positions, scope, marker, *, started, received, now, source):
    fingerprint = roster_fingerprint(positions, account_digest=scope["account_digest"],
                                     epoch=scope["epoch"])
    native = native_quantities(balance)
    if (native is None or fingerprint is None or native != fingerprint["quantities"]
            or not all(math.isfinite(x) for x in (started, received, now))
            or not 0 <= started <= received <= now or now - started > _MAX_BALANCE_AGE):
        return None
    return {"v": 1, "scope": dict(scope), "marker": marker, "roster": fingerprint,
            "observed_mono": started, "received_mono": received, "source": source}


def reusable_proof(proof, positions, scope, marker, *, now):
    """Only reuse on exact same source state; never refresh its timestamps."""
    try:
        if (not isinstance(proof, dict) or proof.get("v") != 1 or proof.get("scope") != scope
                or marker is None or proof.get("marker") != marker
                or proof.get("source") not in ("NATIVE_FULL_RECONCILE", "NATIVE_READONLY_REFRESH")
                or not 0 <= proof["observed_mono"] <= proof["received_mono"] <= now
                or now - proof["observed_mono"] > _MAX_REUSE_AGE):
            return None
        fingerprint = roster_fingerprint(positions, account_digest=scope["account_digest"],
                                         epoch=scope["epoch"])
        return proof if (fingerprint is not None and fingerprint["unknown_count"] == 0
                         and proof.get("roster") == fingerprint) else None
    except (KeyError, TypeError, ValueError):
        return None


def refresh_readonly(*, env, admitted_scope, deadline):
    """Bounded canonical native GET only; never bind to an order Tick context."""
    import os
    from trader.us.execution.kis_us_client import KisUSClient
    from trader.us.data_provider import normalize_us_balance
    from trader.us.utils.session_guard import _child_fence_scope
    from trader.account_state import get_account_key
    from hashlib import sha256
    if (env != "practice" or os.getenv("KIS_ENV", "").lower().strip() != "practice"
            or os.getenv("US_SHARED_KIS_LIMITER_ENABLED", "0") != "1"
            or _child_fence_scope(env) != admitted_scope
            or time.monotonic() >= deadline):
        raise ValueError("coverage observation scope unavailable")
    client = KisUSClient(env=env, offline=False)
    actual = sha256(get_account_key(env=env, cano=client._cano,
                                   product_code=client._acnt_prdt_cd).encode()).hexdigest()
    if actual != admitted_scope["account_digest"]:
        raise ValueError("coverage client account mismatch")
    client._stage_deadline = deadline
    client._stage_max_attempts = 1
    started = time.monotonic()
    raw = client.get_us_balance(force_refresh=True)
    received = time.monotonic()
    if received > deadline or _child_fence_scope(env) != admitted_scope:
        raise ValueError("coverage native observation expired")
    return normalize_us_balance(raw), started, received


def observe_for_tick(*, env, offline, admitted_scope, trade_date, session_run_id,
                     session_generation, authoritative_recon, intentional_skip,
                     native_balance, native_received, reconcile_started, positions,
                     stage4_health, fills, prior_proof, context):
    """Resolve exactly one eligible observation, with no order/DB writes."""
    status = "FAILED_OR_PARTIAL"
    if not authoritative_recon and not intentional_skip:
        return None, status, False
    try:
        from trader.us.utils.session_guard import _child_fence_scope
        from trader.us.db.repos import _us_execution_claim_scope
        admitted = _child_fence_scope(env)
        claim = _us_execution_claim_scope()
        if (offline or env != "practice" or not admitted_scope or admitted != admitted_scope
                or claim.get("env") != "practice"
                or claim.get("account_id") != admitted["account_digest"]
                or not claim.get("trading_epoch_id")):
            return None, "SCOPE_UNAVAILABLE", False
        scope = {**admitted, "epoch": str(claim["trading_epoch_id"]),
                 "trade_date": str(trade_date), "session_run_id": str(session_run_id),
                 "session_generation": int(session_generation)}
        marker = stage4_marker(stage4_health, fills)
        if authoritative_recon:
            if native_received is None:
                return None, "FULL_NATIVE_RECEIPT_MISSING", False
            proof = make_proof(native_balance, positions, scope, marker,
                               started=reconcile_started, received=native_received,
                               now=time.monotonic(), source="NATIVE_FULL_RECONCILE")
            return proof, ("NATIVE_FULL_RECONCILE" if proof else "FULL_ROSTER_UNVERIFIED"), False
        proof = reusable_proof(prior_proof, positions, scope, marker, now=time.monotonic())
        if proof is not None and proof.get("collector_generation") and proof.get("ws_connection_generation"):
            return proof, "INTERVAL_SKIP_REUSED_NATIVE_PROOF", True
        if context.remaining_sec() <= 15 or context.is_cancelled():
            return None, "INTERVAL_SKIP_BUDGET_UNAVAILABLE", False
        # A bounded new native inquiry is needed only when no exact fresh
        # observation is available. Do not re-run or write full reconciliation.
        started = time.monotonic()
        try:
            balance, observed, received = refresh_readonly(
                env=env, admitted_scope=admitted,
                deadline=started + min(8.0, context.remaining_sec()-15))
            proof = make_proof(balance, positions, scope, marker, started=observed,
                               received=received, now=time.monotonic(),
                               source="NATIVE_READONLY_REFRESH")
            return proof, ("INTERVAL_SKIP_NATIVE_REFRESH" if proof
                           else "INTERVAL_SKIP_REFRESH_UNVERIFIED"), False
        finally:
            context.metrics["protection_balance_readonly_ms"] = (time.monotonic()-started)*1000.0
    except Exception:
        return None, ("INTERVAL_SKIP_REFRESH_FAILED" if intentional_skip else
                      "BALANCE_OBSERVE_UNAVAILABLE"), False
