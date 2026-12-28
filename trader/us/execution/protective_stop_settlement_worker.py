"""Broker-evidenced settlement for outstanding PB1 protective stop debt.

Called only by the authorized Stage4 reconciliation writer *after* durable
fills and ACK reconciliation. Never infers terminality from local OPEN,
cancel ACK, a missing DB row, or a missing KIS original-date observation.
"""
from __future__ import annotations

import hashlib
import json
import logging
import time
from datetime import datetime, timezone

from sqlalchemy import text

logger=logging.getLogger(__name__)
_DEFERRED_SETTLEMENT_CURSOR=0


def _verified_original_book(snapshot, *, source_day, account_fingerprint):
    """Require native account/date/completeness proof before sharing a book."""
    from trader.us.execution.historical_tp_resolution import digest
    if not isinstance(snapshot, dict) or snapshot.get("status") != "OK":
        return None
    scope, query, rows = (snapshot.get("scope") or {}, snapshot.get("query") or {},
                          snapshot.get("rows"))
    if not (isinstance(scope, dict) and isinstance(query, dict)
            and scope.get("verified") is True
            and scope.get("source") == "kis_authenticated_order_book"
            and scope.get("market") == "US" and scope.get("env") == "practice"
            and scope.get("account_id") == account_fingerprint
            and scope.get("query_trade_date") == source_day
            and query.get("complete") is True
            and query.get("us_trade_date") == source_day
            and query.get("query_id") and isinstance(query.get("pages"), int)
            and query["pages"] > 0
            and all(query.get(k) is True for k in
                    ("all_symbols", "all_sides", "all_statuses", "all_exchanges"))
            and isinstance(rows, list)
            and snapshot.get("rows_sha256") == digest(rows)):
        return None
    return rows


def settle_verified_stop_debts_once(*, provider, trade_date: str,
                                    limit: int=4, current_orders_only: bool=False,
                                    deadline_monotonic: float | None=None) -> dict:
    from sqlalchemy.exc import DBAPIError
    from trader.us.execution.stop_settlement_budget import (
        StopSettlementBudget, StopSettlementBudgetExpired,
    )
    budget=StopSettlementBudget(deadline_monotonic) if deadline_monotonic is not None else None
    progress={"checked":0,"settled":0,"blocked":0,"total_pending":None}
    try:
        return _settle_verified_stop_debts(provider=provider,trade_date=trade_date,
            limit=limit,current_orders_only=current_orders_only,budget=budget,progress=progress)
    except (StopSettlementBudgetExpired,DBAPIError) as exc:
        sqlstate=getattr(getattr(exc,"orig",None),"sqlstate",None) or getattr(getattr(exc,"orig",None),"pgcode",None)
        if budget is None or (not isinstance(exc,StopSettlementBudgetExpired) and sqlstate not in {"57014","55P03"}):
            raise
        result={**progress,"status":"DEFERRED_BUDGET","budget_stage":budget.stage}
        logger.warning("[US_STAGE4][STOP_SETTLEMENT][DEFERRED_BUDGET] result=%s action=KEEP_UNVERIFIED_FENCES",result)
        return result


def _settle_verified_stop_debts(*, provider, trade_date: str, limit: int,
                                 current_orders_only: bool,budget,progress) -> dict:
    from trader.account_state import get_account_key, resolve_env_name
    from trader.us.db.repos import _get_engine_or_none
    from trader.us.data_provider import USDataProvider
    from trader.us.execution.kis_us_client import KisUSClientError
    from trader.us.execution.reconcile import reconcile_positions
    from trader.us.protective_tp_recovery import broker_proves_terminal_after_cancel
    from trader.us.protective_stop_obligation import (
        load_pending_stop_obligations,satisfy_stop_obligation_from_broker_proof,
    )

    if resolve_env_name()!="practice":
        raise RuntimeError("STAGE4_STOP_SETTLEMENT_PRACTICE_ONLY")
    # Never request an expensive broker balance merely to prove that no
    # protective debts exist. This worker is invoked every Stage4 cycle.
    if budget is not None:budget.require("load_pending")
    debts=load_pending_stop_obligations(env="practice",**({"budget":budget} if budget else {}))
    progress["total_pending"]=len(debts)
    if budget is not None:budget.require("load_pending_done")
    if not debts:
        return {"checked":0,"settled":0,"blocked":0,"total_pending":0}
    global _DEFERRED_SETTLEMENT_CURSOR
    account=str(get_account_key(env="practice"))
    engine=_get_engine_or_none()
    if engine is None:
        raise RuntimeError("STAGE4_STOP_SETTLEMENT_DB_UNAVAILABLE")
    account_claim=hashlib.sha256(account.encode("utf-8")).hexdigest()
    # Stage4 calls this with limit=1. Repeatedly taking debts[:1] starves
    # every later obligation if the first remains permanently fenced.
    count=min(20,max(1,int(limit)),len(debts))
    start=_DEFERRED_SETTLEMENT_CURSOR % len(debts)
    selected=[debts[(start+index)%len(debts)] for index in range(count)]
    _DEFERRED_SETTLEMENT_CURSOR=(start+count)%len(debts)

    # Cheap scoped DB preflight BEFORE the expensive three-exchange KIS
    # balance query. An active original claim means terminal settlement is
    # forbidden irrespective of holdings. Keep all those fences in place.
    eligible=[]
    blocked=0
    for debt in selected:
        progress["blocked"]=blocked
        if budget is not None:budget.require("preflight_claim")
        symbol=str(debt.get("symbol") or "").upper()
        life=str(debt.get("lifecycle_id") or "")
        epoch=str(debt.get("trading_epoch_id") or "")
        if (not symbol or symbol=="TQQQ" or not life or not epoch
                or str(debt.get("account_id") or "")!=account):
            blocked+=1
            continue
        with engine.connect() as conn:
            if budget is not None:budget.prepare(conn,"preflight_claim")
            active=conn.execute(text("""
                SELECT COUNT(*)
                FROM us_execution_claims c
                WHERE c.env='practice' AND c.market='US'
                  AND c.trading_epoch_id=:epoch AND c.account_id=:account
                  AND c.strategy_owner='US_STANDARD' AND c.lifecycle_id=:life
                  AND c.action_state IN (
                      'IN_FLIGHT','UNCERTAIN','PARTIALLY_SATISFIED'
                  )
            """),{"epoch":epoch,"account":account_claim,"life":life}).scalar_one()
        if int(active or 0)>0:
            blocked+=1
            continue
        # A terminal stop obligation requires an original-date TP or completed-stop KIS proof.
        # If this lifecycle has NO original TP order at all, three-exchange
        # balance I/O and another position DB write cannot possibly settle it.
        # This cheap SELECT is not a terminality inference: a missing original
        # order leaves the stop obligation and every fence unchanged.
        if budget is not None:budget.require("preflight_original")
        with engine.connect() as conn:
            if budget is not None:budget.prepare(conn,"preflight_original")
            candidate_originals = conn.execute(text("""
                SELECT CASE
                    WHEN :current_orders_only AND bool_or(trade_date <> CAST(:trade_date AS DATE))
                    THEN 0 ELSE COUNT(*) END
                FROM (
                    SELECT DISTINCT o.trade_date, o.symbol, o.order_no,
                           o.qty_requested, o.qty_filled, o.env, o.trading_epoch_id
                    FROM us_orders o
                    JOIN us_execution_claims c
                      ON c.action_key=o.meta->>'execution_action_key'
                      AND c.trading_epoch_id=o.trading_epoch_id
                     AND c.env=o.env AND c.trade_date=o.trade_date
                     AND c.lifecycle_id=:life AND c.account_id=:account
                     AND c.strategy_owner='US_STANDARD'
                     AND c.market='US'
                     AND (
                       c.action=upper(o.meta->>'profit_capture_stage')
                       OR (
                           coalesce(o.meta->>'profit_capture_stage','')=''
                           AND upper(o.meta->>'exit_family') IN ('HARD_STOP','SOFT_STOP')
                           AND o.meta->>'stop_type' IN (
                               'hard_stop_full_exit','hard_stop_loss',
                               'persistent_soft_stop_full_exit'
                           )
                           AND c.action=upper(o.meta->>'reason')
                           AND c.action_state='SATISFIED'
                           AND c.cumulative_filled_qty=o.qty_requested
                           AND c.remaining_target_qty=0
                           AND o.status='FILLED' AND o.qty_filled=o.qty_requested
                           AND EXISTS (
                               SELECT 1 FROM us_fills f
                               WHERE f.trade_date=o.trade_date
                                 AND f.trading_epoch_id=o.trading_epoch_id
                                 AND f.client_order_key=o.client_order_key
                                 AND f.symbol=o.symbol AND f.side='SELL'
                                 AND ltrim(f.order_no,'0')=ltrim(o.order_no,'0')
                                 AND f.meta->>'position_lifecycle_id'=:life
                                 AND f.meta->>'execution_action_key'=c.action_key
                                 AND f.meta->>'fill_evidence_type'
                                     IN ('KIS_ORDER_CUMULATIVE_ACTUAL','KIS_EXECUTION_ACTUAL')
                                 AND coalesce((f.meta->>'cumulative_filled_qty')::integer,0)
                                     >= o.qty_requested
                           )
                       )
                   )
                    WHERE o.env='practice' AND o.trading_epoch_id=:epoch
                      AND o.symbol=:symbol AND o.side='SELL'
                      AND o.order_no IS NOT NULL
                    AND o.meta->>'position_lifecycle_id'=:life
                    AND upper(o.meta->>'strategy_owner')='US_STANDARD'
                    LIMIT 50
                ) exact_original_tp
            """), {
                "life":life, "account":account_claim,
                "epoch":epoch, "symbol":symbol, "trade_date":trade_date,
                "current_orders_only":current_orders_only,
            }).scalar_one()
        if not (0 < int(candidate_originals or 0) < 50):
            blocked+=1
            logger.info(
                "[US_STAGE4][STOP_SETTLEMENT][NO_ORIGINAL_TP_PROOF] "
                "symbol=%s reason=NO_MATCHING_OR_TOO_MANY_ORIGINALS "
                "action=KEEP_FENCE_SKIP_KIS_BALANCE",
                symbol,
            )
            continue
        eligible.append(debt)
    if not eligible:
        result={"checked":0,"settled":0,"blocked":blocked,
                "total_pending":len(debts)}
        logger.info("[US_STAGE4][STOP_SETTLEMENT][BROKER_BALANCE_SKIPPED] "
                    "reason=no_eligible_debt result=%s",result)
        return result

    progress["blocked"]=blocked
    if budget is not None:budget.require("balance_start")
    broker_balance=reconcile_positions(provider=provider,trade_date=trade_date,
        **({"stop_settlement_budget":budget} if budget else {}))
    if budget is not None:budget.require("balance_done")
    if not (broker_balance.get("status")=="OK"
            and broker_balance.get("balance_fetch_status")=="OK"
            and broker_balance.get("authoritative_positions") is True
            and broker_balance.get("preserve_previous_positions") is False):
        raise RuntimeError("STAGE4_STOP_SETTLEMENT_BALANCE_UNVERIFIED")
    held={
        str(row.get("symbol") or "").upper():int(row.get("qty") or 0)
        for row in (broker_balance.get("positions") or [])
    }
    checked=0
    settled=0
    # Fresh account/date books are shared only inside this bounded invocation.
    # The native selector still checks each order number and symbol; never
    # persist a cached terminal result or treat an unavailable book as empty.
    native_book_provider = isinstance(provider, USDataProvider)
    original_books = {}
    unavailable_days = set()
    for debt in eligible:
        progress.update(checked=checked,settled=settled,blocked=blocked)
        if budget is not None:budget.require("post_balance_claim")
        symbol=str(debt.get("symbol") or "").upper()
        life=str(debt.get("lifecycle_id") or "")
        epoch=str(debt.get("trading_epoch_id") or "")
        if (not symbol or symbol=="TQQQ" or not life or not epoch
                or str(debt.get("account_id") or "")!=account):
            blocked+=1
            continue
        if held.get(symbol,0)!=0:
            continue
        checked+=1
        # Re-check the claim AFTER balance I/O. A new claim appearing while
        # KIS was slow must still prevent terminal debt settlement.
        progress["checked"]=checked
        with engine.connect() as conn:
            if budget is not None:budget.prepare(conn,"post_balance_claim")
            active=conn.execute(text("""
                SELECT COUNT(*)
                FROM us_execution_claims c
                WHERE c.env='practice' AND c.market='US'
                  AND c.trading_epoch_id=:epoch AND c.account_id=:account
                  AND c.strategy_owner='US_STANDARD' AND c.lifecycle_id=:life
                  AND c.action_state IN (
                      'IN_FLIGHT','UNCERTAIN','PARTIALLY_SATISFIED'
                  )
            """),{"epoch":epoch,"account":account_claim,"life":life}).scalar_one()
            if int(active or 0)>0:
                blocked+=1
                continue
            if budget is not None:budget.prepare(conn,"post_balance_originals")
            orders=conn.execute(text("""
                SELECT DISTINCT o.trade_date,o.symbol,o.order_no,
                       o.qty_requested,o.qty_filled,o.env,o.trading_epoch_id,
                       o.meta->>'stop_type' AS stop_type,
                       o.meta->>'profit_capture_stage' AS profit_capture_stage
                FROM us_orders o
                JOIN us_execution_claims c
                  ON c.action_key=o.meta->>'execution_action_key'
                  AND c.trading_epoch_id=o.trading_epoch_id
                 AND c.env=o.env AND c.trade_date=o.trade_date
                 AND c.lifecycle_id=:life AND c.account_id=:account
                 AND c.strategy_owner='US_STANDARD'
                 AND c.market='US'
                 AND (
                     c.action=upper(o.meta->>'profit_capture_stage')
                     OR (
                         coalesce(o.meta->>'profit_capture_stage','')=''
                         AND upper(o.meta->>'exit_family') IN ('HARD_STOP','SOFT_STOP')
                         AND o.meta->>'stop_type' IN (
                             'hard_stop_full_exit','hard_stop_loss',
                             'persistent_soft_stop_full_exit'
                         )
                         AND c.action=upper(o.meta->>'reason')
                         AND c.action_state='SATISFIED'
                         AND c.cumulative_filled_qty=o.qty_requested
                         AND c.remaining_target_qty=0
                         AND o.status='FILLED' AND o.qty_filled=o.qty_requested
                         AND EXISTS (
                             SELECT 1 FROM us_fills f
                             WHERE f.trade_date=o.trade_date
                               AND f.trading_epoch_id=o.trading_epoch_id
                               AND f.client_order_key=o.client_order_key
                               AND f.symbol=o.symbol AND f.side='SELL'
                               AND ltrim(f.order_no,'0')=ltrim(o.order_no,'0')
                               AND f.meta->>'position_lifecycle_id'=:life
                               AND f.meta->>'execution_action_key'=c.action_key
                               AND f.meta->>'fill_evidence_type'
                                   IN ('KIS_ORDER_CUMULATIVE_ACTUAL','KIS_EXECUTION_ACTUAL')
                               AND coalesce((f.meta->>'cumulative_filled_qty')::integer,0)
                                   >= o.qty_requested
                         )
                     )
                 )
                WHERE o.env='practice' AND o.trading_epoch_id=:epoch
                  AND o.symbol=:symbol AND o.side='SELL'
                  AND o.order_no IS NOT NULL
                  AND o.meta->>'position_lifecycle_id'=:life
                  AND upper(o.meta->>'strategy_owner')='US_STANDARD'
                ORDER BY o.trade_date
                LIMIT 50
            """),{"life":life,"account":account_claim,"epoch":epoch,
                   "symbol":symbol}).mappings().all()
        # No KIS original-order coverage is NOT broker-open-orders=0 proof.
        if (
            not orders or len(orders) >= 50
            or (current_orders_only and any(str(order["trade_date"]) != trade_date for order in orders))
        ):
            blocked+=1
            continue
        originals=[]
        for order_row in orders:
            if budget is not None:budget.require("original_day_lookup")
            order=dict(order_row)
            source_day = str(order["trade_date"])
            try:
                lookup = dict(order_no=str(order["order_no"]), symbol=symbol,
                              trade_date=source_day)
                if native_book_provider:
                    if source_day in unavailable_days:
                        originals = []
                        break
                    now_mono = time.monotonic()
                    deadline = getattr(getattr(provider, "_client", None),
                                       "_stage_deadline", None)
                    if deadline is not None and now_mono >= deadline:
                        raise KisUSClientError("original order book stage expired")
                    cached = original_books.get(source_day)
                    if cached is None or not 0 <= now_mono - cached[0] <= 15.0:
                        snapshot = provider.get_original_day_order_snapshot(source_day)
                        book = _verified_original_book(
                            snapshot, source_day=source_day,
                            account_fingerprint=account_claim,
                        )
                        if book is None:
                            raise KisUSClientError("original order book unavailable")
                        cached = (time.monotonic(), book)
                        original_books[source_day] = cached
                    if deadline is not None and time.monotonic() >= deadline:
                        raise KisUSClientError("original order book stage expired")
                    lookup["order_book_snapshot"] = cached[1]
                if budget is not None:budget.require("original_fill_lookup")
                evidence = provider.get_fills_by_order_no(**lookup)
                if budget is not None:budget.require("original_fill_received")
            except KisUSClientError as exc:
                # One missing historical source must not discard independent
                # debt processing. The affected lifecycle keeps every fence;
                # do not retry the same failed source in this invocation.
                if native_book_provider:
                    unavailable_days.add(source_day)
                    original_books.pop(source_day, None)
                logger.warning(
                    "[US_STAGE4][STOP_SETTLEMENT][ORIGINAL_UNAVAILABLE] "
                    "symbol=%s source_day=%s error_type=%s action=KEEP_FENCE",
                    symbol, source_day, type(exc).__name__,
                )
                originals = []
                break
            # Native shared evidence also requires exact original SELL and
            # explicit quantities, not a cancel-child row or inferred zero.
            if native_book_provider and (
                    not isinstance(evidence, dict)
                    or evidence.get("side") != "SELL"
                    or evidence.get("broker_operation") != "ORDER"
                    or evidence.get("us_trade_date") != source_day
                    or evidence.get("requested_qty_present") is not True
                    or evidence.get("remaining_qty_present") is not True
                    or any(type(evidence.get(k)) is not int or evidence[k] < 0
                           for k in ("requested_qty", "filled_qty", "remaining_qty"))
                    or evidence["filled_qty"] > evidence["requested_qty"]):
                originals = []
                break
            if not broker_proves_terminal_after_cancel(order,evidence):
                originals=[]
                break
            originals.append({"order_no":str(order["order_no"]),
                              "trade_date":str(order["trade_date"]),
                              "status":str(evidence["status"]),
                              "filled_qty":int(evidence["filled_qty"]),
                              "broker_open_qty":int(evidence["remaining_qty"]),
                              "stop_type":str(order.get("stop_type") or ""),
                              "profit_capture_stage":str(order.get("profit_capture_stage") or "")})
        if not originals:
            blocked+=1
            continue
        now=datetime.now(timezone.utc).isoformat()
        receipt=hashlib.sha256(
            json.dumps(originals,sort_keys=True).encode("utf-8")
        ).hexdigest()
        proof={
            "env":"practice","account_id":account,
            "trading_epoch_id":epoch,"strategy_owner":"US_STANDARD",
            "symbol":symbol,"lifecycle_id":life,
            "position_source":"KIS_AUTHORITATIVE",
            "open_orders_source":"KIS_AUTHORITATIVE",
            "fills_reconciled":True,"claims_reconciled":True,
            "broker_terminal_order_states":True,
            "broker_holding_qty":0,"broker_open_sell_qty":0,
            "broker_evidence_ref":"KIS-original-date:"+receipt,
            "observed_at":now,"terminal_orders":originals,
        }
        if budget is not None:budget.require("terminal_commit",reserve=.25)
        if satisfy_stop_obligation_from_broker_proof(debt=debt,proof=proof,
                **({"budget":budget} if budget else {})):
            settled+=1
        else:
            blocked+=1
    progress.update(checked=checked,settled=settled,blocked=blocked)
    result={"checked":checked,"settled":settled,"blocked":blocked,
            "total_pending":len(debts)}
    logger.info("[US_STAGE4][STOP_SETTLEMENT] %s",result)
    return result
