"""Practice-only native terminal SELL balance wake; no order or DB write.

A positive persisted position is never retired from historical fill alone.
The narrowly proved final persistent stop is only a reason to request the
ordinary complete native custody refresh sooner. If its snapshot transaction
fails, an independently fresh, exact all-venue zero observation may remove
only that old lifecycle from this Tick's in-memory protection roster. No
durable position, claim, stage, journal or account capacity proof is changed.
"""
from __future__ import annotations
from dataclasses import dataclass
import hashlib
import logging
import math
import time

logger = logging.getLogger(__name__)

_MAX_NATIVE_AGE = 60.0
_MAX_CANDIDATES = 30


def _candidate_positions(positions, trade_date, account):
    if not isinstance(positions, list) or not account:
        return {}
    seen = {}
    candidates = {}
    for row in positions:
        if not isinstance(row, dict):
            continue
        symbol = str(row.get("symbol") or "").strip().upper()
        if not symbol:
            continue
        seen[symbol] = seen.get(symbol, 0) + 1
        m = row.get("meta")
        if (not isinstance(m, dict) or symbol == "TQQQ"
                or str(row.get("as_of") or "") != str(trade_date)
                or row.get("epoch_visibility_status") == "STALE_EPOCH_VISIBLE_PROTECTIVE"):
            continue
        cycle = str(row.get("position_cycle_id") or "")
        portfolio = str(row.get("portfolio_epoch_id") or "")
        epoch = str(row.get("trading_epoch_id") or "")
        qty = row.get("qty")
        # Current scoped DB position copies only. Never guess a lifecycle
        # from a ticker, default owner, legacy diagnostic or missing account.
        if (type(qty) is not int or qty <= 0 or not cycle or not portfolio or not epoch
                or row.get("account_id") != account
                or m.get("broker_account_hash") != account
                or m.get("position_lifecycle_id") != cycle
                or m.get("position_cycle_id") != cycle
                or m.get("portfolio_epoch_id") != portfolio
                or m.get("strategy_owner") != "US_STANDARD"
                or m.get("lineage_identity_status") not in {
                    "VERIFIED_ORIGINAL_KIS_BUY", "VERIFIED_CURRENT_EPOCH_CONTINUITY"}
                or m.get("balance_source") != "kis_balance_authoritative"
                or row.get("position_lifecycle_id") not in (None, "", cycle)
                or row.get("strategy_owner") not in (None, "", "US_STANDARD")
                or row.get("env") not in (None, "", "practice")
                or m.get("env") not in (None, "", "practice")):
            continue
        candidates[symbol] = (epoch, portfolio, cycle)
    return {s:v for s,v in candidates.items() if seen[s] == 1}


def terminal_full_sell_refresh_symbols(*, positions, trade_date, env, admitted_scope):
    """Exact current-day native terminal order is a read-only wake hint.

    One scoped read plus active epoch, only when cached standard holdings
    already carry complete identity. Do not revive or release other claims.
    """
    if (env != "practice" or not isinstance(admitted_scope, dict)
            or admitted_scope.get("env") != "practice"):
        return ()
    account = admitted_scope.get("account_digest")
    candidates = _candidate_positions(positions, trade_date, account)
    if not candidates or len(candidates) > _MAX_CANDIDATES:
        return ()
    try:
        from sqlalchemy import text
        from trader.account_state import get_account_key, resolve_env_name
        from trader.us.utils.session_guard import _child_fence_scope
        from trader.us.db.repos import _get_engine_or_none
        from trader.us.strategy_ownership import owner_for_symbol, STANDARD_OWNER
        raw_account=get_account_key(env=env)
        if (resolve_env_name() != "practice" or _child_fence_scope(env) != admitted_scope
                or hashlib.sha256(raw_account.encode()).hexdigest() != account):
            return ()
        engine = _get_engine_or_none()
        if engine is None or engine.dialect.name != "postgresql":
            return ()
        with engine.connect() as conn:
            matching = {s:v for s,v in candidates.items() if owner_for_symbol(s) == STANDARD_OWNER}
            if not matching:
                return ()
            # The normal no-proof skip needs exactly one DB statement.
            # Join the unique live epoch in the SAME PostgreSQL snapshot as
            # order/claim/fill/outbox, rather than a prior cached epoch.
            rows = conn.execute(text("""
                WITH active_epoch AS (
                    SELECT trading_epoch_id FROM trading_epochs
                    WHERE env='practice' AND account_id=:raw_account AND status='ACTIVE' LIMIT 2
                )
                SELECT o.symbol,o.trading_epoch_id,o.portfolio_epoch_id,o.position_cycle_id
                FROM us_orders o
                JOIN us_execution_claims c ON c.action_key=o.meta->>'execution_action_key'
                JOIN us_execution_attempts a ON a.action_key=c.action_key
                    AND a.attempt_id=o.meta->>'submit_attempt_id'
                    AND a.client_order_key=o.client_order_key
                WHERE o.trade_date=CAST(:td AS date) AND o.env='practice'
                  AND (SELECT count(*) FROM active_epoch)=1
                  AND o.trading_epoch_id=(SELECT trading_epoch_id FROM active_epoch LIMIT 1)
                  AND o.account_id=:account
                  AND o.symbol=ANY(CAST(:symbols AS text[]))
                  AND o.side='SELL' AND o.status='FILLED' AND o.dry_run IS FALSE
                  AND o.qty_requested>0 AND o.qty_filled=o.qty_requested
                  AND NULLIF(o.order_no,'') IS NOT NULL AND NULLIF(o.client_order_key,'') IS NOT NULL
                  AND o.meta->>'exit_reason'='persistent_soft_stop_full_exit'
                  AND o.meta->>'source_endpoint'='KIS_INQUIRE_CCNL'
                  AND o.meta->>'strategy_owner'='US_STANDARD'
                  AND o.meta->>'broker_account_hash'=o.account_id
                  AND o.meta->>'portfolio_epoch_id'=o.portfolio_epoch_id
                  AND o.meta->>'position_cycle_id'=o.position_cycle_id
                  AND o.meta->>'position_lifecycle_id'=o.position_cycle_id
                  AND o.meta->>'pre_order_position_source'='kis_broker_balance_pre_submit'
                  AND o.meta->>'pre_order_holding_qty'=CAST(o.qty_requested AS text)
                  AND o.meta->>'pre_order_position_qty'=CAST(o.qty_requested AS text)
                  AND o.meta->>'pre_order_orderable_qty'=CAST(o.qty_requested AS text)
                  AND o.meta->>'expected_post_order_qty'='0'
                  AND c.env=o.env AND c.market='US' AND c.account_id=o.account_id
                  AND c.trading_epoch_id=o.trading_epoch_id AND c.trade_date=o.trade_date
                  AND c.strategy_owner='US_STANDARD' AND c.portfolio_epoch_id=o.portfolio_epoch_id
                  AND c.position_cycle_id=o.position_cycle_id AND c.lifecycle_id=o.position_cycle_id
                  AND c.action_state='SATISFIED' AND c.active_attempt_id IS NULL
                  AND c.claim_conflicts=0 AND c.target_qty=o.qty_requested
                  AND c.cumulative_filled_qty=o.qty_filled AND c.remaining_target_qty=0
                  AND a.attempt_no=1 AND a.attempt_state='FILLED' AND a.authoritative IS TRUE
                  AND a.requested_qty=o.qty_requested AND a.cumulative_filled_qty=o.qty_filled
                  AND (SELECT count(*) FROM us_execution_attempts aa WHERE aa.action_key=c.action_key)=1
                  AND (SELECT count(*) FROM us_fills f
                       WHERE f.trade_date=o.trade_date AND f.symbol=o.symbol
                         AND f.order_no=o.order_no AND f.client_order_key=o.client_order_key)=1
                  AND EXISTS (SELECT 1 FROM us_fills f WHERE f.trade_date=o.trade_date
                      AND f.symbol=o.symbol AND f.side='SELL' AND f.order_no=o.order_no
                      AND f.client_order_key=o.client_order_key AND f.trading_epoch_id=o.trading_epoch_id
                      AND f.account_id=o.account_id AND f.portfolio_epoch_id=o.portfolio_epoch_id
                      AND f.position_cycle_id=o.position_cycle_id AND f.qty=o.qty_filled
                      AND f.price_usd>0 AND f.meta->>'fill_evidence_type'='KIS_ORDER_CUMULATIVE_ACTUAL'
                      AND f.meta->>'source'='broker_order_observation'
                      AND f.meta->>'is_synthetic'='false'
                      AND COALESCE(f.meta->>'synthetic','false')='false'
                      AND COALESCE(f.meta->>'synthetic_fill','false')='false'
                      AND COALESCE(f.meta->>'accounting_active','true')='true'
                      AND f.meta->>'cumulative_filled_qty'=CAST(o.qty_filled AS text)
                      AND f.meta->>'strategy_owner'='US_STANDARD'
                      AND f.meta->>'broker_account_hash'=o.account_id
                      AND f.meta->>'portfolio_epoch_id'=o.portfolio_epoch_id
                      AND f.meta->>'position_cycle_id'=o.position_cycle_id
                      AND f.meta->>'position_lifecycle_id'=o.position_cycle_id)
                  AND EXISTS (SELECT 1 FROM us_order_events e WHERE e.trade_date=o.trade_date
                      AND e.symbol=o.symbol AND e.side='SELL' AND e.client_order_key=o.client_order_key
                      AND e.submit_attempt_id=a.attempt_id AND e.event_type='ORDER_FILLED'
                      AND e.account_id=o.account_id AND e.trading_epoch_id=o.trading_epoch_id
                      AND e.portfolio_epoch_id=o.portfolio_epoch_id AND e.position_cycle_id=o.position_cycle_id
                      AND e.position_lifecycle_id=o.position_cycle_id
                      AND e.canonical_broker_order_no=o.order_no
                      AND e.requested_qty=o.qty_requested AND e.cumulative_filled_qty=o.qty_filled
                      AND e.payload->>'settlement_atomic'='true'
                      AND e.payload->>'source'='broker_order_observation')
                  AND NOT EXISTS (SELECT 1 FROM us_execution_claims cc WHERE cc.env=o.env
                      AND cc.account_id=o.account_id AND cc.trading_epoch_id=o.trading_epoch_id
                      AND cc.lifecycle_id=o.position_cycle_id AND cc.action_key<>c.action_key
                      AND (cc.active_attempt_id IS NOT NULL
                           OR cc.action_state NOT IN ('SATISFIED','OPEN')
                           OR (cc.action_state='OPEN' AND
                               (cc.cumulative_filled_qty<>0 OR EXISTS (
                                  SELECT 1 FROM us_execution_attempts ca
                                  WHERE ca.action_key=cc.action_key
                                    AND (ca.attempt_state<>'ABANDONED_PRE_SUBMIT' OR ca.authoritative IS NOT TRUE
                                         OR COALESCE(ca.cumulative_filled_qty,0)<>0))))))
                  AND NOT EXISTS (SELECT 1 FROM us_orders later WHERE later.trade_date=o.trade_date
                      AND later.symbol=o.symbol AND later.env=o.env AND later.trading_epoch_id=o.trading_epoch_id
                      AND later.account_id=o.account_id AND later.id<>o.id AND later.created_at>=o.created_at)
                LIMIT 31
            """),{"td":str(trade_date),"account":account,"raw_account":raw_account,"symbols":list(matching)}).mappings().all()
            if len(rows) > _MAX_CANDIDATES:
                return ()
            proved = {};epochs=set()
            for row in rows:
                sym = str(row["symbol"])
                if matching.get(sym) == (row["trading_epoch_id"], row["portfolio_epoch_id"], row["position_cycle_id"]):
                    proved[sym] = proved.get(sym, 0) + 1
                    epochs.add(row["trading_epoch_id"])
            # The uncommon positive wake needs fresh post-proof active
            # epoch confirmation. A concurrent rollover/multiple ACTIVE
            # generation may not prune even an old exact terminal order.
            if proved:
                current=conn.execute(text("""SELECT trading_epoch_id FROM trading_epochs
                    WHERE env='practice' AND account_id=:raw_account AND status='ACTIVE' LIMIT 2"""),
                    {"raw_account":raw_account}).scalars().all()
                if len(current)!=1 or epochs!={current[0]}:return ()
        # Recheck actual config, never trust a stale caller account.
        return tuple(sorted(s for s,n in proved.items() if n == 1)) if _child_fence_scope(env)==admitted_scope else ()
    except Exception as exc:
        logger.warning("[US_POSITION][TERMINAL_SELL_REFRESH_DEFER] reason=%s",type(exc).__name__)
        return ()


@dataclass(frozen=True)
class TerminalZeroProtectionProof:
    symbol: str
    account: str
    epoch: str
    portfolio: str
    cycle: str
    cached_qty: int
    expires_mono: float

    @property
    def identity(self):
        return (self.symbol,self.account,self.epoch,self.portfolio,self.cycle)


def _exact_row_identity(row, account):
    """Same exact lot or UNKNOWN. Raw account aliases may only hash to it."""
    if not isinstance(row,dict):return None
    meta=row.get("meta")
    if meta is None:meta={}
    if not isinstance(meta,dict):return None
    sources=(row,meta)
    def one(*names):
        values={str(d[k]).strip() for d in sources for k in names if d.get(k) not in (None,"")}
        return next(iter(values)) if len(values)==1 and "" not in values else None
    sym=one("symbol")
    epoch=one("trading_epoch_id")
    portfolio=one("portfolio_epoch_id")
    cycle=one("position_cycle_id")
    life=one("position_lifecycle_id")
    owner=one("strategy_owner","sleeve_id")
    env=one("env","trading_env")
    if (not sym or not epoch or not portfolio or not cycle or life!=cycle
            or owner!="US_STANDARD" or env!="practice"):
        return None
    hashes=[str(d["broker_account_hash"]).strip() for d in sources if d.get("broker_account_hash") not in (None,"")]
    aliases=[str(d[k]).strip() for d in sources for k in ("account_id","account_key") if d.get(k) not in (None,"")]
    if (not account or not (hashes or aliases) or any(a!=account for a in hashes)
            or any(a!=account and hashlib.sha256(a.encode()).hexdigest()!=account for a in aliases)):
        return None
    return (sym.upper(),account,epoch,portfolio,cycle)


def _proof_current(proof,context=None):
    if type(proof) is not TerminalZeroProtectionProof or time.monotonic()>proof.expires_mono:
        return False
    invalidated=getattr(context,"invalidated_symbols",None)
    if not isinstance(invalidated,(set,frozenset)) or proof.symbol in invalidated:
        return False
    return True


def _position_matches(row,proof):
    return (type(proof) is TerminalZeroProtectionProof
            and _exact_row_identity(row,proof.account)==proof.identity
            and type(row.get("qty")) is int and row["qty"]==proof.cached_qty)


def protection_positions_without_exact_native_zero(positions,proofs,context=None,*,require_context=True):
    """Filter only the exact old positive lot; any changed evidence restores it."""
    if not isinstance(proofs,dict) or not proofs:
        return list(positions)
    out=[]
    current=getattr(context,"positions_by_symbol",None)
    for row in positions:
        symbol=str(row.get("symbol") or "").upper() if isinstance(row,dict) else ""
        p=proofs.get(symbol)
        if (_proof_current(p,context) and _position_matches(row,p)
                and ((not require_context and not current)
                     or (isinstance(current,dict) and _position_matches(current.get(symbol),p)))):
            continue
        out.append(row)
    return out


def skip_exact_native_zero_exit(intent, context):
    """Deny old exact-lot route only; ambiguity/new identity uses canonical router."""
    if not isinstance(intent,dict) or context is None:
        return False
    symbol=str(intent.get("symbol") or "").upper()
    proofs=getattr(context,"_native_zero_terminal_proofs",None)
    p=proofs.get(symbol) if isinstance(proofs,dict) else None
    current=getattr(context,"positions_by_symbol",None)
    return bool(_proof_current(p,context) and isinstance(current,dict)
        and _position_matches(current.get(symbol),p)
        and _exact_row_identity(intent,p.account)==p.identity)


def fresh_closed_position_proofs_for_failed_snapshot(*, positions, recon, native_balance,
        started, received, trade_date, env, admitted_scope):
    """In-memory exclusion only; failed snapshot remains failed for coverage."""
    if (env != "practice" or not isinstance(recon, dict)
            or recon.get("status") != "POSITION_PERSIST_ERROR"
            or recon.get("balance_fetch_status") != "OK"
            or recon.get("balance_parse_status") != "OK"
            or recon.get("authoritative_positions") is not True
            or recon.get("preserve_previous_positions") is not True
            or recon.get("block_new_entry") is not True):
        return {}
    def fresh():
        now=time.monotonic()
        return (type(started) in (int,float) and type(received) in (int,float)
                and math.isfinite(started) and math.isfinite(received)
                and 0 <= started <= received <= now and now-started <= _MAX_NATIVE_AGE)
    if not fresh():
        return {}
    from trader.us.runner.protection_balance_observation import native_quantities, _quantities
    try:
        native=native_quantities(native_balance)
        if native is None or native != _quantities(recon.get("positions")):
            return {}
        account=(admitted_scope or {}).get("account_digest")
        candidates=_candidate_positions(positions,trade_date,account)
        proved=terminal_full_sell_refresh_symbols(positions=positions,trade_date=trade_date,
            env=env,admitted_scope=admitted_scope)
        if not fresh():return {}
        proofs={}
        for row in positions:
            if not isinstance(row,dict):continue
            symbol=str(row.get("symbol") or "").upper()
            if symbol not in proved or symbol in native or symbol not in candidates:continue
            epoch,portfolio,cycle=candidates[symbol]
            p=TerminalZeroProtectionProof(symbol,account,epoch,portfolio,cycle,row["qty"],started+_MAX_NATIVE_AGE)
            if _position_matches(row,p):
                proofs[symbol]=p
        return proofs
    except (TypeError,ValueError,KeyError,AttributeError):
        return {}
