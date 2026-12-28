"""Explicit approval-only zero-fill repair for a historical ACKed legacy US TP.

No caller in the normal tick/route invokes this administrative operation. The
default is a read-only preview; execution requires the exact freshly recomputed
approval digest. It never sends new broker orders, binds a new portfolio/cycle,
changes holdings, or fabricates fills. Partial/full observations remain fenced
for their separate economic settlement path.
"""
from __future__ import annotations

from datetime import date, datetime, timezone
from decimal import Decimal, InvalidOperation
import hashlib
import hmac
import json
import os
import re
from uuid import uuid4
from zoneinfo import ZoneInfo

from sqlalchemy import text

from trader.us.execution.historical_tp_resolution import digest, number
from trader.us.execution.order_journal import _replay_order_row_matches, _replay_detail_identity_conflicts
from trader.us.utils.order_no import normalize_us_order_no


EVIDENCE = "KIS_ORDER_STATUS_ACTUAL"
AUDIT_KIND = "US_LEGACY_ACK_ZERO_FILL_APPROVED_V1"


class Unverified(RuntimeError):
    """Credential-free failure; caller must retain all fences."""


def require(condition, reason):
    if not condition:
        raise Unverified(reason)


def _meta(row):
    value = row.get("meta")
    require(isinstance(value, dict), "ORIGINAL_META_INVALID")
    return value


def _rows(conn, sql, params):
    return [dict(row) for row in conn.execute(text(sql), params).mappings().all()]


def _one(conn, sql, params):
    rows = _rows(conn, sql, params)
    require(len(rows) == 1, "ORIGINAL_LOCAL_ROW_NOT_UNIQUE")
    return rows[0]


def _legacy_identity_matches(row, *, account, epoch, cycle):
    meta = _meta(row)
    return (str(row.get("trading_epoch_id") or "") == epoch
            and meta.get("trading_epoch_id") in (None, "", epoch)
            and meta.get("strategy_owner") == "US_STANDARD"
            and meta.get("position_lifecycle_id") == cycle
            and all(source.get(key) in (None, "", account)
                    for source in (row, meta)
                    for key in ("account_id", "broker_account_hash"))
            and all(not source.get(key) for source in (row, meta)
                    for key in ("portfolio_epoch_id", "position_cycle_id")))


def _verify_native(snapshot, *, lookup, terminal, now):
    day, broker_account, symbol, side, requested, order_no, original = (
        lookup[k] for k in ("day", "account", "symbol", "side", "requested", "order_no", "journal"))
    require(isinstance(snapshot, dict) and snapshot.get("status") == "OK",
            "NATIVE_SOURCE_DAY_UNAVAILABLE")
    scope, query = snapshot.get("scope") or {}, snapshot.get("query") or {}
    require(scope.get("verified") is True and scope.get("source") == "kis_authenticated_order_book"
            and scope.get("market") == "US" and scope.get("env") == "practice"
            and scope.get("account_id") == broker_account and scope.get("query_trade_date") == day
            and bool(scope.get("account_product_code")), "NATIVE_ACCOUNT_SCOPE_UNVERIFIED")
    require(query.get("complete") is True and query.get("us_trade_date") == day
            and query.get("query_id") and (number(query.get("pages")) or 0) > 0
            and all(query.get(k) is True for k in ("all_symbols", "all_sides", "all_statuses", "all_exchanges")),
            "NATIVE_SOURCE_DAY_NOT_COMPLETE")
    try:
        observed = datetime.fromisoformat(str(snapshot.get("observed_at")).replace("Z", "+00:00"))
        age = (now - observed).total_seconds()
    except (TypeError, ValueError):
        age = -1
    require(0 <= age <= 120, "NATIVE_SNAPSHOT_EXPIRED")
    rows = snapshot.get("rows")
    require(isinstance(rows, list) and digest(rows) == snapshot.get("rows_sha256"),
            "NATIVE_SNAPSHOT_INTEGRITY_CONFLICT")
    require(all(isinstance(r,dict) and r.get("normalization_result")=="normalized"
                and r.get("symbol") and r.get("side") in {"BUY","SELL"}
                and normalize_us_order_no(r.get("order_no")) and r.get("trade_date")
                for r in rows), "NATIVE_SOURCE_ROWS_UNVERIFIED")
    # Exact original order, NOT child cancel ODNO, current day, or symbol+qty.
    matches = [r for r in rows if isinstance(r, dict)
               and any(normalize_us_order_no(r.get(k)) == normalize_us_order_no(order_no)
                       for k in ("raw_order_no", "order_no", "canonical_order_no"))]
    require(bool(matches), "ACK_NOT_RETURNED_NO_TERMINAL_PROOF")
    facts = set()
    for row in matches:
        ident = dict(order_no=order_no, symbol=symbol, side=side, requested_qty=requested,
                     source_trade_date=day, journal_event=original, lookup_context=scope)
        require(row.get("broker_operation") == "ORDER" and row.get("normalization_result") == "normalized"
                and row.get("exchange") and row.get("trade_date")
                and all(row.get(k) is True for k in ("requested_qty_present", "filled_qty_present", "remaining_qty_present"))
                and normalize_us_order_no(row.get("canonical_order_no")) == normalize_us_order_no(order_no)
                and _replay_order_row_matches(row, **ident)
                and not _replay_detail_identity_conflicts(row, **ident), "NATIVE_EXACT_ORDER_IDENTITY_CONFLICT")
        status = str(row.get("status") or "").upper().replace("CANCELED", "CANCELLED")
        filled, remaining = number(row.get("filled_qty")), number(row.get("broker_open_qty", row.get("remaining_qty")))
        require(filled is not None and remaining == 0, "NATIVE_TERMINAL_QUANTITY_UNKNOWN")
        if terminal == "zero":
            require(status in {"CANCELLED", "REJECTED"} and filled == 0,
                    "NATIVE_ZERO_FILL_NOT_PROVEN")
            price = None
        else:
            require(status == "FILLED" and filled == requested, "NATIVE_ORIGINAL_BUY_NOT_FILLED")
            try:
                price = Decimal(str(row.get("avg_price") or row.get("avg_price_usd") or 0))
            except (InvalidOperation, TypeError, ValueError):
                price = Decimal(0)
            require(price.is_finite() and price > 0, "NATIVE_ORIGINAL_BUY_PRICE_UNVERIFIED")
        facts.add((status, filled, remaining, str(price) if price is not None else None))
    require(len(facts) == 1, "NATIVE_MULTIPLE_TERMINAL_OBSERVATIONS_CONFLICT")
    status, filled, remaining, price = facts.pop()
    # Stable semantics belong in the approval digest. Query/observed clocks
    # change across fresh revalidation, so include them only in the preview.
    return {"status": status, "filled": filled, "remaining": remaining, "price": price,
            "requested": requested, "day": day, "order_sha256": digest(normalize_us_order_no(order_no))}


def _read_candidate(conn, *, source_day, symbol, stage_name, today, lock):
    from trader.account_state import get_account_key, resolve_env_name
    from trader.us.db import repos
    from trader.us.execution.us_legacy_nine_active_sell import (
        _READ_ONLY_ORIGINAL_DECISION, _evidence_from_db, eligible_standard_symbol,
    )

    require(resolve_env_name() == "practice" and os.getenv("KIS_ENV") == "practice"
            and os.getenv("WSL_RUN_MARKET", "").upper() == "US",
            "PRACTICE_SCOPE_REQUIRED")
    raw_account = get_account_key(env="practice")
    require(bool(raw_account) and eligible_standard_symbol(symbol), "OWNER_OR_ACCOUNT_UNVERIFIED")
    account = hashlib.sha256(raw_account.encode()).hexdigest()
    epoch = str(repos._active_us_epoch(conn, required=True) or "")
    require(bool(epoch), "ACTIVE_EPOCH_UNVERIFIED")
    lock_clause = " FOR UPDATE" if lock else ""
    params = dict(day=source_day, symbol=symbol, stage=stage_name, epoch=epoch)
    stage = _one(conn, """SELECT * FROM us_profit_capture_lifecycle
        WHERE trade_date=:day AND symbol=:symbol AND stage=:stage AND trading_epoch_id=:epoch
        """ + lock_clause, params)
    key, cycle = str(stage.get("client_order_key") or ""), str(stage.get("position_lifecycle_id") or "")
    requested = number(stage.get("requested_qty"))
    order_no = normalize_us_order_no(stage.get("raw_broker_order_no"))
    require(cycle and requested and order_no
            and re.fullmatch(re.escape(f"US_PC_{source_day}_{symbol}_{cycle}_TAKE_PROFIT_{stage_name.upper()}")
                             + r"(?:_R[1-9][0-9]*)?", key)
            and order_no == normalize_us_order_no(stage.get("canonical_broker_order_no"))
            and stage.get("stage_status") == "PENDING" and number(stage.get("cumulative_filled_qty")) == 0,
            "ORIGINAL_ACK_STAGE_UNVERIFIED")
    p = {"key": key}
    attempt = _one(conn, "SELECT * FROM us_execution_attempts WHERE client_order_key=:key" + lock_clause, p)
    action_key, attempt_id = str(attempt.get("action_key") or ""), str(attempt.get("attempt_id") or "")
    require(action_key and attempt_id and attempt.get("attempt_state") == "ACKED"
            and number(attempt.get("requested_qty")) == requested
            and number(attempt.get("cumulative_filled_qty")) == 0, "ORIGINAL_ACK_ATTEMPT_UNVERIFIED")
    claim = _one(conn, "SELECT * FROM us_execution_claims WHERE action_key=:action" + lock_clause,
                 {"action": action_key})
    require(claim.get("env") == "practice" and claim.get("market") == "US"
            and claim.get("account_id") == account and str(claim.get("trading_epoch_id")) == epoch
            and claim.get("strategy_owner") == "US_STANDARD" and claim.get("lifecycle_id") == cycle
            and str(claim.get("action") or "").lower() == stage_name and str(claim.get("trade_date")) == source_day
            and claim.get("action_state") == "IN_FLIGHT" and str(claim.get("active_attempt_id")) == attempt_id
            and not claim.get("portfolio_epoch_id") and not claim.get("position_cycle_id")
            and number(claim.get("target_qty")) == requested
            and number(claim.get("remaining_target_qty")) == requested
            and all(number(claim.get(k)) == 0 for k in
                    ("cumulative_filled_qty", "filled_qty_before_attempt", "claim_conflicts")),
            "ORIGINAL_ACK_CLAIM_UNVERIFIED")
    require(len(_rows(conn, "SELECT attempt_id FROM us_execution_attempts WHERE action_key=:action" + lock_clause,
                      {"action": action_key})) == 1, "ORIGINAL_ACK_OTHER_ATTEMPTS_UNVERIFIED")
    order = _one(conn, "SELECT * FROM us_orders WHERE client_order_key=:key" + lock_clause, p)
    intent = _one(conn, "SELECT * FROM us_order_intents WHERE client_order_key=:key" + lock_clause, p)
    for row, quantity in ((order, "qty_requested"), (intent, "qty")):
        meta = _meta(row)
        require(str(row.get("trade_date")) == source_day and row.get("symbol") == symbol and row.get("side") == "SELL"
                and row.get("exchange") == order.get("exchange") and bool(row.get("exchange"))
                and number(row.get(quantity)) == requested and _legacy_identity_matches(row, account=account, epoch=epoch, cycle=cycle)
                and meta.get("submit_attempt_id") == attempt_id and meta.get("profit_capture_stage") == stage_name
                and meta.get("execution_action_key") in (None, "", action_key), "ORIGINAL_ACK_ORDER_INTENT_SCOPE_CONFLICT")
    require(order.get("env") == "practice" and order.get("dry_run") is False
            and order.get("status") in {"OPEN", "ACK"} and number(order.get("qty_filled")) == 0
            and normalize_us_order_no(order.get("order_no")) == order_no
            and _meta(order).get("execution_action_key") == action_key and intent.get("status") == "SENT",
            "ORIGINAL_ACK_ORDER_NOT_OPEN")
    # Global-key checks plus broker-number checks on the active source epoch
    # disallow duplicate physical-order attribution and hidden economics.
    require(not _rows(conn, """SELECT client_order_key FROM us_orders
        WHERE trade_date=:day AND trading_epoch_id=:epoch
          AND ltrim(order_no,'0')=:order_no AND client_order_key<>:key""",
        {**params, "order_no": order_no, "key": key}), "ORIGINAL_ACK_DUPLICATE_BROKER_NUMBER")
    require(not _rows(conn, """SELECT client_order_key FROM us_fills
        WHERE client_order_key=:key OR (trade_date=:day AND trading_epoch_id=:epoch
          AND ltrim(order_no,'0')=:order_no)""", {**params, "order_no": order_no, "key": key}),
        "ORIGINAL_ACK_LOCAL_FILL_CONFLICT")
    journal = _rows(conn, """SELECT * FROM us_order_events WHERE client_order_key=:key
        ORDER BY event_timestamp,event_id""" + lock_clause, p)
    submits, acks, prepared = [], [], []
    for event in journal:
        require(str(event.get("trade_date")) == source_day and str(event.get("trading_epoch_id")) == epoch
                and event.get("submit_attempt_id") == attempt_id and event.get("symbol") == symbol
                and event.get("side") == "SELL" and number(event.get("cumulative_filled_qty") or 0) == 0
                and event.get("account_id") in (None,"",account)
                and not event.get("portfolio_epoch_id") and not event.get("position_cycle_id"),
                "ORIGINAL_ACK_JOURNAL_CONFLICT")
        if event.get("event_type") == "BROKER_CLAIM_PREPARED":
            prepared.append(event)
        if event.get("event_type") == "BROKER_SUBMIT_STARTED":
            submits.append(event)
        if event.get("event_type") in {"BROKER_ACK_RECEIVED", "BROKER_ACK_RECOVERED"}:
            acks.append(event)
        require(event.get("event_type") not in {
            "BROKER_SUBMIT_ABORTED_PRE_IO", "BROKER_SUBMIT_ABORTED_BEFORE_BOUNDARY",
            "ORDER_FILLED", "ORDER_PARTIALLY_FILLED", "ORDER_CANCELLED", "ORDER_REJECTED",
            "JOURNAL_REPLAY_FILL_CONFIRMED",
        }, "ORIGINAL_ACK_CONTRADICTORY_TERMINAL_OR_ABORT_JOURNAL")
        # Any populated broker number on retained history must be exact.
        require(all(not event.get(k) or normalize_us_order_no(event[k]) == order_no
                    for k in ("raw_broker_order_no", "canonical_broker_order_no")),
                "ORIGINAL_ACK_JOURNAL_ORDER_CONFLICT")
    require(len(prepared) == 1 and len(submits) == 1 and bool(acks), "ORIGINAL_ACK_JOURNAL_MISSING")
    # Legacy CLAIM_PREPARED payload was a sparse durable DB event. Its
    # locked columns are complete; require those exact values without
    # fabricating optional fields. Submit and ACK carry the full payload.
    prep = prepared[0]
    require(prep.get("position_lifecycle_id") == cycle
            and prep.get("profit_capture_stage") == stage_name
            and number(prep.get("requested_qty")) == requested,
            "ORIGINAL_ACK_PREPARED_IDENTITY_UNVERIFIED")
    for value in (prep.get("payload") or {}, (prep.get("payload") or {}).get("meta") or {}):
        require(all(value.get(k) in (None,"",expected) for k,expected in
            (("client_order_key",key),("submit_attempt_id",attempt_id),("symbol",symbol),
             ("side","SELL"),("exchange",order["exchange"]),("strategy_owner","US_STANDARD"),
             ("position_lifecycle_id",cycle),("trading_epoch_id",epoch),
             ("profit_capture_stage",stage_name),("broker_account_hash",account)))
            and not value.get("portfolio_epoch_id") and not value.get("position_cycle_id"),
            "ORIGINAL_ACK_PREPARED_PAYLOAD_CONFLICT")
    for event in submits + acks:
        payload = event.get("payload") or {}
        meta = payload.get("meta") or {}
        require(event.get("position_lifecycle_id") == cycle and event.get("profit_capture_stage") == stage_name
                and number(event.get("requested_qty")) == requested
                and payload.get("client_order_key") == key and payload.get("submit_attempt_id") == attempt_id
                and payload.get("symbol") == symbol and payload.get("side") == "SELL"
                and payload.get("exchange") == order["exchange"] and number(payload.get("qty")) == requested
                and (payload.get("strategy_owner") or meta.get("strategy_owner")) == "US_STANDARD"
                and (payload.get("position_lifecycle_id") or meta.get("position_lifecycle_id")) == cycle
                and (payload.get("trading_epoch_id") or meta.get("trading_epoch_id")) == epoch
                and all(value.get(k) in (None, "", expected) for value in (payload, meta)
                        for k, expected in (("strategy_owner", "US_STANDARD"),
                                            ("position_lifecycle_id", cycle),
                                            ("trading_epoch_id", epoch),
                                            ("profit_capture_stage", stage_name)))
                and all(not value.get(k) or str(value[k]) == account
                        for value in (payload, meta) for k in ("broker_account_hash", "account_id"))
                and not any(value.get(k) for value in (payload, meta)
                            for k in ("position_cycle_id", "portfolio_epoch_id")),
                "ORIGINAL_ACK_JOURNAL_IDENTITY_UNVERIFIED")
    require(all(normalize_us_order_no(event.get("raw_broker_order_no")) == order_no for event in acks),
            "ORIGINAL_ACK_NUMBER_UNVERIFIED")
    current = repos.load_us_profit_capture_state(today, [symbol], {symbol:cycle}, _conn=conn).get(symbol, {})
    require(current.get(stage_name+"_pending") and not current.get(stage_name+"_done")
            and current.get(stage_name+"_order_key") == key, "NEWER_OR_CHANGED_TP_STAGE")
    original, _ = _evidence_from_db(conn, symbol=symbol, trade_date=today,
        active_epoch=epoch, raw_account=raw_account, intent=_READ_ONLY_ORIGINAL_DECISION)
    target = (source_day, order_no, requested, 0)
    def canonical_sells(rows):
        return [(str(d), normalize_us_order_no(no), number(q), number(f)) for d,no,q,f in rows]
    require(original and original["original_cycle"] == cycle
            and original["source_buy_day"] < source_day and original["v2_sha"]
            and original["original_v2_contract"]["sha256"] == original["v2_sha"]
            and original["exchange"] == order["exchange"]
            and canonical_sells(original["old_unresolved"]) == [target]
            and canonical_sells(original["zero_fill_sell_proofs"]) == [target],
            "ORIGINAL_BUY_OR_SAME_CYCLE_LINEAGE_UNVERIFIED")
    buy_params = {"symbol":symbol,"epoch":epoch,"day":original["source_buy_day"],
                  "ono":normalize_us_order_no(original["source_buy_order"])}
    buy = _one(conn, """SELECT * FROM us_orders WHERE trade_date=:day
        AND trading_epoch_id=:epoch AND symbol=:symbol AND side='BUY'
        AND ltrim(order_no,'0')=:ono""" + lock_clause, buy_params)
    buy_key = str(buy.get("client_order_key") or "")
    require(buy_key, "ORIGINAL_BUY_CLIENT_KEY_UNVERIFIED")
    buy_intent = _one(conn, "SELECT * FROM us_order_intents WHERE client_order_key=:key" + lock_clause,
                     {"key":buy_key})
    fill = _one(conn, """SELECT * FROM us_fills WHERE trade_date=:day
        AND trading_epoch_id=:epoch AND symbol=:symbol AND side='BUY'
        AND ltrim(order_no,'0')=:ono""" + lock_clause, buy_params)
    require(buy.get("status") in {"FILLED","RECONCILED"} and buy_intent.get("status")=="SENT"
            and buy_intent.get("symbol")==symbol and buy_intent.get("side")=="BUY"
            and str(buy_intent.get("trade_date"))==original["source_buy_day"]
            and str(buy_intent.get("trading_epoch_id"))==epoch
            and buy_intent.get("exchange")==buy.get("exchange")
            and fill.get("client_order_key")==buy_key
            and all(number(row.get(qty_column))==original["source_buy_qty"] for row,qty_column in (
                (buy,"qty_requested"),(buy,"qty_filled"),(buy_intent,"qty"),(fill,"qty")))
            and all(_meta(row).get("entry_exit_contract_sha256")==original["v2_sha"]
                    and _meta(row).get("strategy_owner")=="US_STANDARD"
                    for row in (buy,buy_intent,fill))
            and _meta(buy_intent).get("position_lifecycle_id")==f"ENTRY:US_STANDARD:{symbol}"
            and all(row.get("account_id") in (None,"",account,raw_account)
                    and _meta(row).get("broker_account_hash") in (None,"",account)
                    and not row.get("portfolio_epoch_id") and not row.get("position_cycle_id")
                    for row in (buy,buy_intent,fill)),
            "ORIGINAL_BUY_INTENT_FILL_CHAIN_CONFLICT")
    try:
        buy_price = Decimal(str(buy["avg_price_usd"]))
        fill_price = Decimal(str(fill["price_usd"]))
    except (InvalidOperation, ValueError, TypeError):
        raise Unverified("ORIGINAL_BUY_PRICE_UNVERIFIED")
    require(buy_price.is_finite() and buy_price > 0 and buy_price == fill_price,
            "ORIGINAL_BUY_PRICE_CONFLICT")
    return {"stage":stage, "attempt":attempt, "claim":claim, "order":order, "intent":intent,
            "original_buy_price":str(buy_price),"original_buy_order":buy,
            "original_buy_intent":buy_intent,"original_buy_fill":fill,
            "journal":journal, "current":current, "original":original, "epoch":epoch,
            "account":account, "key":key, "cycle":cycle, "requested":requested,
            "order_no":order_no, "action_key":action_key, "attempt_id":attempt_id}


def _proof(candidate, *, source_day, symbol, stage_name, buy_snapshot, sell_snapshot, now):
    original = candidate["original"]
    base = dict(account=candidate["account"], symbol=symbol)
    buy = _verify_native(buy_snapshot, lookup={
        **base, "day":original["source_buy_day"], "side":"BUY", "requested":original["source_buy_qty"],
        "order_no":original["source_buy_order"],
        "journal":{"exchange":original["exchange"], "strategy_owner":"US_STANDARD",
                   "trading_epoch_id":candidate["epoch"]}},
        terminal="filled", now=now)
    require(Decimal(buy["price"]) == Decimal(candidate["original_buy_price"]),
            "NATIVE_ORIGINAL_BUY_LOCAL_PRICE_CONFLICT")
    sell = _verify_native(sell_snapshot, lookup={
        **base, "day":source_day, "side":"SELL", "requested":candidate["requested"],
        "order_no":candidate["order_no"],
        "journal":{"exchange":candidate["order"]["exchange"], "strategy_owner":"US_STANDARD",
                   "trading_epoch_id":candidate["epoch"]}},
        terminal="zero", now=now)
    return {"kind":AUDIT_KIND,"source_trade_date":source_day,"symbol":symbol,"stage":stage_name,
            "buy":buy,"sell":sell,"local_sha256":digest(candidate)}


def _source_evidence(buy_snapshot, sell_snapshot):
    return {kind:{"rows_sha256":snap["rows_sha256"], "observed_at":snap["observed_at"],
                 "query_id":str(snap["query"]["query_id"]), "pages":snap["query"]["pages"]}
            for kind,snap in (("buy",buy_snapshot),("sell",sell_snapshot))}


def _apply(conn, candidate, proof, approved_digest, *, now, source_day, symbol, stage_name,
           source_evidence):
    from trader.us.db import repos
    from trader.us.profit_capture import sync_profit_capture_stage_from_order
    key = candidate["key"]
    status = proof["sell"]["status"]
    requested, attempt_id = candidate["requested"], candidate["attempt_id"]
    raw_order_no = str(candidate["order"]["order_no"])
    patch = {"historical_ack_zero_fill_proof":proof,"historical_ack_approval_digest":approved_digest,
             "historical_ack_source_evidence":source_evidence,
             "fill_evidence_type":EVIDENCE,"broker_status":status,"broker_reported_status":status,
             "broker_open_qty":0,"filled_quantity_status":"KNOWN","remaining_qty":requested,
             "semantic_action_remaining_qty":requested}
    params = {"key":key,"day":source_day,"epoch":candidate["epoch"],"status":status,
              "meta":json.dumps(patch, separators=(",",":"))}
    # Preserve intent SENT as historical fact: it really reached KIS. Its
    # terminal proof metadata is atomic with order, claim, stage and outbox.
    require(conn.execute(text("""UPDATE us_orders SET status=:status,
         meta=COALESCE(meta,'{}'::jsonb)||CAST(:meta AS jsonb),updated_at=now()
         WHERE trade_date=:day AND trading_epoch_id=:epoch AND client_order_key=:key
           AND status IN ('OPEN','ACK') AND qty_filled=0"""), params).rowcount == 1,
         "ACK_ORDER_WRITE_CONFLICT")
    require(conn.execute(text("""UPDATE us_order_intents SET meta=COALESCE(meta,'{}'::jsonb)||CAST(:meta AS jsonb)
         WHERE trade_date=:day AND trading_epoch_id=:epoch AND client_order_key=:key AND status='SENT'"""),
         params).rowcount == 1, "ACK_INTENT_WRITE_CONFLICT")
    claim = repos.record_execution_action_observation_by_key(candidate["action_key"], attempt_id=attempt_id,
               state="CANCELLED" if status == "CANCELLED" else "REJECTED_EXPLICIT",
               cumulative_filled_qty=0, authoritative=True, _conn=conn)
    require(claim.action_state == "RETRYABLE" and not claim.active_attempt_id
            and claim.cumulative_filled_qty == 0 and claim.remaining_target_qty == requested,
            "ACK_CLAIM_TERMINAL_POSTCONDITION_FAILED")
    sync_profit_capture_stage_from_order(trade_date=source_day, symbol=symbol,
        position_lifecycle_id=candidate["cycle"], order_meta=_meta(candidate["order"]),
        client_order_key=key, broker_order_no=raw_order_no, profit_capture_stage=stage_name,
        order_status=status, evidence_type=EVIDENCE, filled_qty=0, requested_qty=requested, _conn=conn)
    current = repos.load_us_profit_capture_state(source_day,[symbol],{symbol:candidate["cycle"]},_conn=conn).get(symbol,{})
    require(current.get(stage_name+"_order_key") == key and not current.get(stage_name+"_pending")
            and not current.get(stage_name+"_done")
            and (current.get("meta") or {}).get("last_status") == status
            and (current.get("meta") or {}).get("last_evidence_type") == EVIDENCE,
            "ACK_STAGE_TERMINAL_POSTCONDITION_FAILED")
    idem = digest({"kind":AUDIT_KIND,"approval":approved_digest})
    require(repos.append_us_order_event({
        "event_id":str(uuid4()),"trade_date":source_day,
        "event_type":"ORDER_CANCELLED" if status=="CANCELLED" else "ORDER_REJECTED",
        "event_timestamp":now.isoformat(),"session":None,"session_run_id":None,"tick_id":None,
        "client_order_key":key,"submit_attempt_id":attempt_id,"symbol":symbol,"side":"SELL",
        "requested_qty":requested,"raw_broker_order_no":raw_order_no,"canonical_broker_order_no":candidate["order_no"],
        "position_lifecycle_id":candidate["cycle"],"profit_capture_stage":stage_name,
        "cumulative_filled_qty":0,"trading_epoch_id":candidate["epoch"],
        "payload":patch,"idempotency_key":idem,
    }, _conn=conn), "ACK_APPROVED_OUTBOX_FAILED")
    audit = _one(conn, "SELECT payload,client_order_key,submit_attempt_id FROM us_order_events WHERE idempotency_key=:idem",
                 {"idem":idem})
    require(audit["client_order_key"]==key and audit["submit_attempt_id"]==attempt_id
            and (audit.get("payload") or {}).get("historical_ack_approval_digest")==approved_digest
            and digest(audit["payload"]["historical_ack_zero_fill_proof"])==approved_digest,
            "ACK_APPROVED_OUTBOX_POSTCONDITION_FAILED")


def _already_applied(conn, *, source_day, symbol, stage_name, approved_digest):
    """Repeat the exact approved audit only; never touch a newer TP key."""
    from trader.us.db import repos
    from trader.account_state import get_account_key, resolve_env_name
    require(resolve_env_name() == "practice" and os.getenv("KIS_ENV") == "practice"
            and os.getenv("WSL_RUN_MARKET", "").upper() == "US", "PRACTICE_SCOPE_REQUIRED")
    epoch = str(repos._active_us_epoch(conn, required=True) or "")
    account = hashlib.sha256(get_account_key(env="practice").encode()).hexdigest()
    rows = _rows(conn, """SELECT * FROM us_order_events WHERE trade_date=:day
        AND trading_epoch_id=:epoch AND symbol=:symbol AND profit_capture_stage=:stage
        AND idempotency_key=:idem AND payload->>'historical_ack_approval_digest'=:approval""",
        {"day":source_day,"epoch":epoch,"symbol":symbol,"stage":stage_name,
         "idem":digest({"kind":AUDIT_KIND,"approval":approved_digest}),"approval":approved_digest})
    if not rows:
        return False
    require(len(rows)==1, "ACK_APPROVAL_EVENT_NOT_UNIQUE")
    event = rows[0]
    key = event["client_order_key"]
    order = _one(conn, "SELECT * FROM us_orders WHERE client_order_key=:key", {"key":key})
    attempt = _one(conn, "SELECT * FROM us_execution_attempts WHERE client_order_key=:key", {"key":key})
    claim = _one(conn, "SELECT * FROM us_execution_claims WHERE action_key=:action",
                 {"action":attempt["action_key"]})
    require(claim.get("account_id") == account and claim.get("trading_epoch_id") == epoch
            and claim.get("env")=="practice" and claim.get("market")=="US"
            and claim.get("strategy_owner")=="US_STANDARD"
            and order.get("status") in {"CANCELLED","REJECTED"}
            and number(order.get("qty_filled")) == 0
            and _meta(order).get("historical_ack_approval_digest") == approved_digest
            and attempt.get("attempt_state") in {"CANCELLED_ZERO_FILL","REJECTED_EXPLICIT"}
            and attempt.get("authoritative") is True and number(attempt.get("cumulative_filled_qty")) == 0
            and str(attempt.get("attempt_id")) == str(event.get("submit_attempt_id"))
            and not _rows(conn, "SELECT 1 AS present FROM us_fills WHERE client_order_key=:key", {"key":key}),
            "ACK_APPROVAL_REPLAY_CONTRADICTED")
    return True


def resolve_historical_ack_zero_fill(*, provider, source_day, symbol, stage_name, today,
                                     approved_digest=None):
    """Preview by default. Caller may apply ONLY after separate approval of digest.

    Fresh complete native evidence and exact current data are rechecked on
    each invocation. No unapproved write, no broker submission, no price used
    for the future TP. A subsequent regular tick must use fresh price, original
    strategy, custody, reservation and pre-HTTP gates.
    """
    from trader.us.db import repos
    apply_started = False
    try:
        require(date.fromisoformat(source_day) < date.fromisoformat(today)
                and date.fromisoformat(today) == datetime.now(ZoneInfo("America/New_York")).date()
                and stage_name in {"tp1","tp2","tp3"} and str(symbol).isupper(),
                "HISTORICAL_REPAIR_INPUT_INVALID")
        require(approved_digest is None or bool(re.fullmatch(r"[0-9a-f]{64}", approved_digest)),
                "APPROVAL_DIGEST_INVALID")
        engine = repos._get_engine_or_none()
        require(engine is not None, "DURABLE_DB_UNAVAILABLE")
        args = dict(source_day=source_day, symbol=symbol, stage_name=stage_name, today=today)
        with engine.connect() as conn:
            conn.execute(text("SET TRANSACTION READ ONLY"))
            if approved_digest is not None and _already_applied(conn, source_day=source_day,
                    symbol=symbol, stage_name=stage_name, approved_digest=approved_digest):
                return {"status":"ALREADY_APPLIED","approval_digest":approved_digest,
                        "database_mutated":False,"retry_order":False}
            candidate = _read_candidate(conn, **args, lock=False)
        reader = getattr(provider,"get_original_day_order_snapshot",None)
        require(callable(reader), "NATIVE_ORIGINAL_DAY_READER_UNAVAILABLE")
        buy_snapshot = reader(candidate["original"]["source_buy_day"])
        sell_snapshot = reader(source_day)
        now = datetime.now(timezone.utc)
        proof = _proof(candidate, source_day=source_day, symbol=symbol, stage_name=stage_name,
                       buy_snapshot=buy_snapshot, sell_snapshot=sell_snapshot, now=now)
        approval = digest(proof)
        source_evidence = _source_evidence(buy_snapshot,sell_snapshot)
        if approved_digest is None:
            return {"status":"APPROVAL_REQUIRED","approval_digest":approval,"proof":proof,
                    "source_evidence":source_evidence,
                    "database_mutated":False,"retry_order":False}
        require(hmac.compare_digest(approved_digest,approval), "APPROVAL_DIGEST_CHANGED_REPREVIEW")
        # Do not hold DB locks during KIS GET. SERIALIZABLE+row locks fences
        # both concurrent manual repairs and later observed state changes.
        apply_started = True
        with engine.connect().execution_options(isolation_level="SERIALIZABLE") as conn:
            with conn.begin():
                conn.execute(text("SET LOCAL lock_timeout='1000ms'"))
                conn.execute(text("SET LOCAL statement_timeout='5000ms'"))
                current = _read_candidate(conn, **args, lock=True)
                proof = _proof(current, source_day=source_day, symbol=symbol, stage_name=stage_name,
                               buy_snapshot=buy_snapshot, sell_snapshot=sell_snapshot, now=datetime.now(timezone.utc))
                require(hmac.compare_digest(digest(proof),approved_digest), "APPROVED_LOCAL_STATE_CHANGED")
                _apply(conn,current,proof,approved_digest,now=datetime.now(timezone.utc),
                       source_day=source_day,symbol=symbol,stage_name=stage_name,
                       source_evidence=source_evidence)
        return {"status":"APPLIED_ZERO_FILL_TERMINAL","approval_digest":approval,
                "database_mutated":True,"retry_order":False}
    except Unverified as exc:
        return {"status":"FENCED_NO_APPLY","reason":str(exc),"database_mutated":False,"retry_order":False}
    except Exception as exc:
        # If the DB connection drops after commit, only the durable outbox
        # can resolve the outcome; do not claim a rollback merely from a
        # client-side exception. The same approval can be checked read-only.
        return {"status":"APPLY_OUTCOME_UNVERIFIED" if apply_started else "UNAVAILABLE",
                "error_type":type(exc).__name__,
                "database_mutated":None if apply_started else False,"retry_order":False}
