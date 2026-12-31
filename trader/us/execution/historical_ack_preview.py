"""Read-only discovery of original-day broker evidence for historical ACKed TPs.

Broker proof can recover the original order's observation, not its local
portfolio ownership. No execution or settlement state is changed here.
"""
from __future__ import annotations

from datetime import date, datetime, timezone
from decimal import Decimal, InvalidOperation
import re

from trader.us.execution.historical_tp_resolution import digest, number
from trader.us.utils.order_no import normalize_us_order_no


def _value(event, name):
    meta = event.get("meta")
    values = [v for v in (event.get(name), meta.get(name) if isinstance(meta, dict) else None)
              if v not in (None, "")]
    if len({str(v) for v in values}) > 1:
        raise ValueError("ORIGINAL_JOURNAL_METADATA_CONFLICT")
    return values[0] if values else None


def acknowledged_tp_lookup(claim, submitted, events, *, today):
    """Bind exact historical journal/ACK and original durable claim, not latest holdings."""
    try:
        source = str(submitted.get("trade_date") or "")
        if date.fromisoformat(source) >= date.fromisoformat(today):
            return None
        key, attempt = str(submitted.get("client_order_key") or ""), str(submitted.get("submit_attempt_id") or "")
        symbol, side = str(submitted.get("symbol") or "").upper(), str(submitted.get("side") or "").upper()
        stage = str(_value(submitted, "profit_capture_stage") or "").upper()
        lifecycle = str(_value(submitted, "position_lifecycle_id") or "")
        epoch = str(_value(submitted, "trading_epoch_id") or "")
        quantity = number(submitted.get("qty"))
        if not (key and attempt and symbol and symbol != "TQQQ" and side == "SELL"
                and lifecycle and epoch and quantity and stage in {"TP1", "TP2", "TP3"}
                and re.fullmatch(re.escape(f"US_PC_{source}_{symbol}_{lifecycle}_TAKE_PROFIT_{stage}")
                                 + r"(?:_R[1-9][0-9]*)?", key)
                and _value(submitted, "strategy_owner") == "US_STANDARD"
                and submitted.get("exchange")
                and claim.get("account_id") and claim.get("action_key")
                and claim.get("env") == "practice" and claim.get("market") == "US"
                and claim.get("strategy_owner") == "US_STANDARD"
                and str(claim.get("trade_date")) == source
                and str(claim.get("lifecycle_id")) == lifecycle and str(claim.get("trading_epoch_id")) == epoch
                and claim.get("client_order_key") == key and claim.get("active_attempt_id") == attempt
                and claim.get("attempt_state") == "ACKED" and claim.get("action") == stage
                and number(claim.get("requested_qty")) == quantity
                and not claim.get("portfolio_epoch_id") and not claim.get("position_cycle_id")
                and not _value(submitted, "portfolio_epoch_id") and not _value(submitted, "position_cycle_id")):
            return None
        # Old events may lack account scope, but may not explicitly conflict with
        # the original claim's hashed account or the historical submit identity.
        if _value(submitted, "broker_account_hash") not in (None, "", claim["account_id"]):
            return None
        if _value(submitted, "env") not in (None, "", "practice"):
            return None
        acknowledgements = [event for event in events
            if event.get("event_type") in {"BROKER_ACK_RECEIVED", "BROKER_ACK_RECOVERED"}]
        if not acknowledgements:
            return None
        numbers = set()
        for ack in acknowledgements:
            if (str(ack.get("trade_date")) != source or ack.get("client_order_key") != key
                    or ack.get("submit_attempt_id") != attempt or ack.get("symbol") != symbol
                    or ack.get("side") != side or number(ack.get("qty")) != quantity
                    or str(_value(ack, "position_lifecycle_id") or "") != lifecycle
                    or str(_value(ack, "trading_epoch_id") or "") != epoch
                    or _value(ack, "strategy_owner") != "US_STANDARD"
                    or str(_value(ack, "profit_capture_stage") or "").upper() != stage
                    or _value(ack, "broker_account_hash") not in (None, "", claim["account_id"])
                    or _value(ack, "env") not in (None, "", "practice")
                    or ack.get("exchange") != submitted["exchange"]
                    or _value(ack, "portfolio_epoch_id") or _value(ack, "position_cycle_id")):
                return None
            order_no = normalize_us_order_no(ack.get("broker_order_no"))
            if not order_no or order_no == "0":
                return None
            numbers.add(order_no)
        if len(numbers) != 1:
            return None
        return {"source_trade_date": source, "symbol": symbol, "side": side,
                "stage": stage, "requested_qty": quantity, "order_no": numbers.pop(),
                "account_id": claim["account_id"], "submitted": submitted}
    except (ValueError, TypeError, KeyError):
        return None


def assess_acknowledged_tp_snapshot(lookup, snapshot, *, now=None):
    """Only a fresh, complete account-wide query yields a broker observation.

    Even a terminal observation is not settlement authority until independently
    verified original BUY/portfolio attribution and atomic applying are available.
    """
    def report(reason, **facts):
        return {"symbol": lookup["symbol"], "stage": lookup["stage"],
                "source_trade_date": lookup["source_trade_date"],
                "reason": reason, "order_sha256": digest(lookup["order_no"]),
                "source_day_observation_only": True,
                "current_active_order_status": "UNVERIFIED_ACCOUNT_WIDE_OPEN_BOOK",
                "unsent_proven": False,
                "settlement_authorized": False, "retry_authorized": False, **facts}
    if not isinstance(snapshot, dict) or snapshot.get("status") != "OK":
        return report("ORIGINAL_DAY_UNAVAILABLE")
    scope, query = snapshot.get("scope"), snapshot.get("query")
    source = lookup["source_trade_date"]
    if not isinstance(scope, dict) or not (
            scope.get("verified") is True and scope.get("source") == "kis_authenticated_order_book"
            and scope.get("env") == "practice" and scope.get("market") == "US"
            and scope.get("account_id") == lookup["account_id"]
            and scope.get("query_trade_date") == source):
        return report("ORIGINAL_DAY_ACCOUNT_SCOPE_UNVERIFIED")
    if not isinstance(query, dict) or not (
            query.get("complete") is True and query.get("us_trade_date") == source
            and query.get("query_id") and (number(query.get("pages")) or 0) > 0
            and all(query.get(k) is True for k in ("all_symbols", "all_sides", "all_statuses", "all_exchanges"))):
        return report("ORIGINAL_DAY_QUERY_NOT_COMPLETE")
    try:
        observed_at = datetime.fromisoformat(str(snapshot["observed_at"]).replace("Z", "+00:00"))
        age = ((now or datetime.now(timezone.utc)) - observed_at).total_seconds()
        if observed_at.tzinfo is None or not 0 <= age <= 120:
            return report("ORIGINAL_DAY_SNAPSHOT_STALE")
    except (TypeError, ValueError, KeyError):
        return report("ORIGINAL_DAY_SNAPSHOT_STALE")
    rows = snapshot.get("rows")
    if not isinstance(rows, list) or digest(rows) != snapshot.get("rows_sha256"):
        return report("ORIGINAL_DAY_SNAPSHOT_INTEGRITY_INVALID")
    from trader.us.execution.order_journal import _replay_order_row_matches, _replay_detail_identity_conflicts
    wanted = lookup["order_no"]
    matching = [row for row in rows if isinstance(row, dict) and any(
        normalize_us_order_no(row.get(k)) == wanted
        for k in ("order_no", "raw_order_no", "canonical_order_no"))]
    if not matching:
        return report("ACK_ORDER_NOT_RETURNED_NOT_NONEXECUTION_PROOF")
    facts = set()
    for row in matching:
        identity = dict(order_no=wanted, symbol=lookup["symbol"], side="SELL",
                        requested_qty=lookup["requested_qty"], source_trade_date=source,
                        journal_event=lookup["submitted"], lookup_context=scope)
        qty = number(row.get("filled_qty"))
        remaining = number(row.get("broker_open_qty", row.get("remaining_qty")))
        status = str(row.get("status") or "").upper().replace("CANCELED", "CANCELLED")
        if (row.get("normalization_result") != "normalized"
                or row.get("broker_operation") != "ORDER"
                or not row.get("exchange") or not row.get("trade_date")
                or row.get("requested_qty_present") is not True
                or row.get("filled_qty_present") is not True
                or row.get("remaining_qty_present") is not True
                or qty is None or remaining is None
                or normalize_us_order_no(row.get("canonical_order_no") or wanted) != wanted
                or not _replay_order_row_matches(row, **identity)
                or _replay_detail_identity_conflicts(row, **identity)):
            return report("ACK_ORDER_IDENTITY_OR_QUANTITY_CONFLICT")
        if qty:
            try:
                price = Decimal(str(row.get("avg_price") or row.get("avg_price_usd") or 0))
                if not price.is_finite() or price <= 0:
                    return report("ACK_ORDER_FILL_PRICE_UNVERIFIED")
            except (InvalidOperation, ValueError, TypeError):
                return report("ACK_ORDER_FILL_PRICE_UNVERIFIED")
        else:
            price = Decimal(0)
        facts.add((status, qty, remaining, price))
    if len(facts) != 1:
        return report("ACK_ORDER_MULTIPLE_CONFLICTING_OBSERVATIONS")
    status, filled, broker_open, price = facts.pop()
    requested = lookup["requested_qty"]
    if filled == requested and broker_open == 0 and status in {"FILLED", "CANCELLED"}:
        reason = "ACK_ORDER_FULL_FILL_OBSERVED"
    elif status in {"CANCELLED", "REJECTED", "EXPIRED"} and broker_open == 0 and filled < requested:
        reason = "ACK_ORDER_ZERO_FILL_TERMINAL_OBSERVED" if filled == 0 else "ACK_ORDER_PARTIAL_TERMINAL_OBSERVED"
    elif status in {"ACK", "OPEN", "PARTIALLY_FILLED"} and filled + broker_open == requested and broker_open > 0:
        reason = "ACK_ORDER_STILL_OPEN_OBSERVED"
    else:
        return report("ACK_ORDER_STATUS_QUANTITY_CONFLICT")
    return report(reason, broker_status=status, requested_qty=requested,
                  cumulative_filled_qty=filled, broker_open_qty=broker_open,
                  broker_avg_price=str(price) if filled else None,
                  snapshot_sha256=snapshot["rows_sha256"], pages=query["pages"],
                  source_day_observed_at=observed_at.isoformat())


def preview_historical_ack(claim, submitted, events, *, today, snapshot_reader, cache, budget_available):
    """At most one fresh GET-only complete original-day book per replay day."""
    lookup = acknowledged_tp_lookup(claim, submitted, events, today=today)
    if lookup is None:
        return None
    day = lookup["source_trade_date"]
    if not budget_available():
        return {"symbol": lookup["symbol"], "stage": lookup["stage"], "source_trade_date": day,
                "reason": "DEFERRED_TO_NEXT_BOUNDARY_BUDGET",
                "source_day_observation_only": True,
                "current_active_order_status": "UNVERIFIED_ACCOUNT_WIDE_OPEN_BOOK",
                "unsent_proven": False,
                "settlement_authorized": False, "retry_authorized": False}
    if day not in cache:
        try:
            cache[day] = snapshot_reader(day) if callable(snapshot_reader) else {"status": "UNSUPPORTED"}
        except Exception:
            cache[day] = {"status": "UNAVAILABLE"}
    return assess_acknowledged_tp_snapshot(lookup, cache[day])
