"""Bounded read-only evidence for a historical ACK at AM_START/CLOSE.

An original-day OPEN observation is NOT proof of a currently live order.
Custody proves the current authenticated account's observed quantity, not
which lifecycle owns it. Never resolve, rebind, settle, or resubmit an ACK.
"""
from __future__ import annotations

from datetime import date, datetime, timezone
from decimal import Decimal, InvalidOperation
import time
from zoneinfo import ZoneInfo

from sqlalchemy import event, text

from trader.us.execution.historical_tp_resolution import digest
from trader.us.execution.historical_ack_zero_fill_repair import (
    Unverified, _read_candidate, _verify_native,
)
from trader.us.utils.order_no import normalize_us_order_no

_VENUES = frozenset({"NASD", "NYSE", "AMEX"})
_SOURCE_OBSERVATIONS = frozenset({
    "ACK_ORDER_FULL_FILL_OBSERVED", "ACK_ORDER_PARTIAL_TERMINAL_OBSERVED",
    "ACK_ORDER_ZERO_FILL_TERMINAL_OBSERVED", "ACK_ORDER_STILL_OPEN_OBSERVED",
})


def _time(value):
    result = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    if result.tzinfo is None:
        raise ValueError("timestamp_not_aware")
    return result


def _integral_quantity(row, fields):
    quantities = []
    for field in fields:
        value = row.get(field)
        if value in (None, ""):
            continue
        if isinstance(value, bool):
            return None
        try:
            amount = Decimal(str(value))
        except (InvalidOperation, TypeError, ValueError):
            return None
        if (not amount.is_finite() or amount < 0
                or amount != amount.to_integral_value()):
            return None
        quantities.append(int(amount))
    return quantities[0] if quantities and len(set(quantities)) == 1 else None


def _symbol(row):
    values = {str(row.get(k)).strip().upper() for k in
              ("ovrs_pdno", "pdno", "PDNO", "symbol") if row.get(k)}
    return next(iter(values)) if len(values) == 1 else None


def _quantities(row):
    holding = _integral_quantity(row, ("ovrs_cblc_qty", "cblc_qty", "hldg_qty"))
    orderable = _integral_quantity(row, (
        "ord_psbl_qty", "sll_psbl_qty", "sellable_qty", "orderable_qty"))
    return (holding, orderable) if (
        holding is not None and orderable is not None and 0 <= orderable <= holding
    ) else None


def assess_current_custody(snapshot, *, account, today, symbol, expected, now):
    """Use complete raw venue pages, not a normalized/defaulted qty alone."""
    def result(reason, **facts):
        return {"reason": reason, **facts}

    if not isinstance(snapshot, dict) or snapshot.get("status") != "OK":
        return result("CURRENT_CUSTODY_UNAVAILABLE")
    scope = snapshot.get("scope")
    if not isinstance(scope, dict) or not (
            scope.get("verified") is True and scope.get("env") == "practice"
            and scope.get("market") == "US"
            and scope.get("source") == "kis_authenticated_balance"
            and scope.get("account_id") == account
            and scope.get("query_trade_date") == today):
        return result("CURRENT_CUSTODY_ACCOUNT_SCOPE_UNVERIFIED")
    try:
        started, observed = _time(snapshot["started_at"]), _time(snapshot["observed_at"])
        if not started <= observed <= now or (now - started).total_seconds() > 120:
            return result("CURRENT_CUSTODY_STALE")
    except (KeyError, TypeError, ValueError):
        return result("CURRENT_CUSTODY_STALE")
    raw = snapshot.get("raw")
    if not isinstance(raw, dict) or digest(raw) != snapshot.get("raw_sha256"):
        return result("CURRENT_CUSTODY_INTEGRITY_UNVERIFIED")
    venues = raw.get("queried_exchanges")
    books, counts = raw.get("raw_by_exchange"), raw.get("exchange_result_counts")
    if not (
        raw.get("rt_cd") == "0"
        and raw.get("balance_complete") is True
        and raw.get("balance_authoritative") is True
        and not raw.get("failed_exchanges") and not raw.get("balance_conflicts")
        and isinstance(venues, list) and len(venues) == 3
        and all(isinstance(v, str) for v in venues) and set(venues) == _VENUES
        and isinstance(books, dict) and set(books) == _VENUES
        and isinstance(counts, dict) and set(counts) == _VENUES
        and isinstance(raw.get("output1"), list)
    ):
        return result("CURRENT_CUSTODY_FULL_VENUE_PAGES_UNVERIFIED")

    # The native client returns a venue response only after its pagination
    # completes. Compare exact raw counts and symbol sets. Never trust its
    # merged default orderable=holding fallback when a source field is absent.
    target_rows, symbols, row_count = [], set(), 0
    for venue, book in books.items():
        rows = book.get("output1") if isinstance(book, dict) and book.get("rt_cd") == "0" else None
        if not isinstance(rows, list) or type(counts[venue]) is not int or counts[venue] != len(rows):
            return result("CURRENT_CUSTODY_VENUE_ROW_COUNT_UNVERIFIED")
        row_count += len(rows)
        for row in rows:
            name = _symbol(row) if isinstance(row, dict) else None
            if not name:
                return result("CURRENT_CUSTODY_VENUE_ROW_IDENTITY_UNVERIFIED")
            symbols.add(name)
            if name == symbol:
                target_rows.append(row)
    merged_rows = raw["output1"]
    merged_symbols = [_symbol(row) if isinstance(row, dict) else None for row in merged_rows]
    if (type(raw.get("raw_count")) is not int or raw["raw_count"] != row_count
            or None in merged_symbols or len(set(merged_symbols)) != len(merged_symbols)
            or set(merged_symbols) != symbols):
        return result("CURRENT_CUSTODY_RAW_MERGE_CONFLICT")
    matches = [row for row in merged_rows if _symbol(row) == symbol]
    if not target_rows:
        return result("CURRENT_CUSTODY_SYMBOL_NOT_RETURNED")
    # A multi-row target needs a separate native lot attribution proof. Do
    # not guess that duplicated/cross-venue target quantities should be summed.
    if len(target_rows) != 1 or len(matches) != 1:
        return result("CURRENT_CUSTODY_TARGET_ROWS_AMBIGUOUS")
    quantities = _quantities(target_rows[0])
    if quantities is None or quantities != _quantities(matches[0]):
        return result("CURRENT_CUSTODY_QUANTITY_UNVERIFIED")
    holding, orderable = quantities
    return result(
        "CURRENT_CUSTODY_MATCHES_LOCAL_QUANTITY" if holding == expected
        else "CURRENT_CUSTODY_LOCAL_QUANTITY_CONFLICT",
        observed_holding_qty=holding, observed_orderable_qty=orderable,
        local_expected_qty=expected, observed_at=observed.isoformat(),
        all_venue_pages_complete=True,
    )


def _read_exact_candidate(*, today, lookup, claim, deadline):
    from trader.us.db import repos

    if time.monotonic() >= deadline:
        raise Unverified("BOUNDARY_EVIDENCE_BUDGET_EXHAUSTED")
    engine = repos._get_engine_or_none()
    if engine is None:
        raise Unverified("DURABLE_DB_UNAVAILABLE")
    with engine.connect().execution_options(isolation_level="REPEATABLE READ") as conn:
        conn.execute(text("SET TRANSACTION READ ONLY"))
        # Bound any one DB statement. Each subsequent query additionally
        # checks the same existing ten-second AM/CLOSE replay deadline.
        conn.execute(text("SET LOCAL statement_timeout='500ms'"))
        # Keep a real SQLAlchemy Connection: active_trading_epoch_id uses
        # SQLAlchemy inspection. A proxy would fail inspection in production.
        # The connection-local event also checks inspector statements.
        def check_budget(*_args):
            if time.monotonic() >= deadline:
                raise Unverified("BOUNDARY_EVIDENCE_BUDGET_EXHAUSTED")
        event.listen(conn, "before_cursor_execute", check_budget)
        try:
            candidate = _read_candidate(
                conn, source_day=lookup["source_trade_date"], symbol=lookup["symbol"],
                stage_name=lookup["stage"].lower(), today=today, lock=False,
            )
        finally:
            event.remove(conn, "before_cursor_execute", check_budget)
    submitted = lookup["submitted"]
    if not (
        candidate["account"] == lookup["account_id"] == claim.get("account_id")
        and candidate["epoch"] == str(claim.get("trading_epoch_id") or "")
        and candidate["key"] == submitted.get("client_order_key")
        and candidate["attempt_id"] == submitted.get("submit_attempt_id")
        and candidate["cycle"] == str(claim.get("lifecycle_id") or "")
        and candidate["order_no"] == lookup["order_no"]
        and candidate["requested"] == lookup["requested_qty"]
    ):
        raise Unverified("BOUNDARY_ORIGINAL_ACK_IDENTITY_CHANGED")
    return candidate


def _native_buy(candidate, snapshot, *, symbol, now):
    original = candidate["original"]
    proof = _verify_native(snapshot, lookup={
        "account": candidate["account"], "symbol": symbol,
        "day": original["source_buy_day"], "side": "BUY",
        "requested": original["source_buy_qty"], "order_no": original["source_buy_order"],
        "journal": {"exchange": original["exchange"], "strategy_owner": "US_STANDARD",
                    "trading_epoch_id": candidate["epoch"]},
    }, terminal="filled", now=now)
    if Decimal(proof["price"]) != Decimal(candidate["original_buy_price"]):
        raise Unverified("NATIVE_ORIGINAL_BUY_LOCAL_PRICE_CONFLICT")
    return {"reason": "NATIVE_ORIGINAL_BUY_VERIFIED",
            "source_trade_date": proof["day"], "filled_qty": proof["filled"],
            "pages": snapshot["query"]["pages"]}


def collect_boundary_evidence(*, observation, claim, submitted, events, today, provider,
                              snapshots_by_day, custody_cache, deadline):
    """No write or submit path. Share GETs in one replay only; never reuse stale pages."""
    from trader.us.execution.historical_ack_preview import acknowledged_tp_lookup

    result = {"local_original": "NOT_VERIFIED",
              "original_buy": {"reason": "NOT_VERIFIED"},
              "current_custody": {"reason": "NOT_VERIFIED"},
              "local_state_rechecked": False,
              "current_active_order_status": "UNVERIFIED_ACCOUNT_WIDE_OPEN_BOOK",
              "settlement_authorized": False, "retry_authorized": False}
    try:
        if observation.get("reason") not in _SOURCE_OBSERVATIONS:
            raise Unverified("EXACT_ORIGINAL_SELL_OBSERVATION_UNAVAILABLE")
        if date.fromisoformat(today) != datetime.now(ZoneInfo("America/New_York")).date():
            raise Unverified("CURRENT_US_TRADE_DATE_UNVERIFIED")
        lookup = acknowledged_tp_lookup(claim, submitted, events, today=today)
        if lookup is None:
            raise Unverified("EXACT_ORIGINAL_ACK_UNVERIFIED")
        candidate = _read_exact_candidate(today=today, lookup=lookup, claim=claim, deadline=deadline)
        result["local_original"] = "DB_ORIGINAL_ACK_BUY_AND_LIFECYCLE_VERIFIED"
        original = candidate["original"]
        buy_day = original["source_buy_day"]
        try:
            if time.monotonic() >= deadline:
                raise Unverified("BOUNDARY_EVIDENCE_BUDGET_EXHAUSTED")
            if buy_day not in snapshots_by_day:
                snapshots_by_day[buy_day] = {"status": "UNAVAILABLE"}
                snapshots_by_day[buy_day] = provider.get_original_day_order_snapshot(buy_day)
            result["original_buy"] = _native_buy(
                candidate, snapshots_by_day[buy_day], symbol=lookup["symbol"],
                now=datetime.now(timezone.utc),
            )
        except Unverified as exc:
            result["original_buy"] = {"reason": str(exc)}
        except Exception as exc:
            result["original_buy"] = {"reason": "NATIVE_ORIGINAL_BUY_UNAVAILABLE",
                                      "error_type": type(exc).__name__}
        try:
            if time.monotonic() >= deadline:
                raise Unverified("BOUNDARY_EVIDENCE_BUDGET_EXHAUSTED")
            if "snapshot" not in custody_cache:
                custody_cache["snapshot"] = {"status": "UNAVAILABLE"}
                reader = getattr(provider, "get_historical_ack_current_custody_snapshot", None)
                if callable(reader):
                    custody_cache["snapshot"] = reader(today)
            result["current_custody"] = assess_current_custody(
                custody_cache["snapshot"], account=candidate["account"], today=today,
                symbol=lookup["symbol"], expected=original["holding"], now=datetime.now(timezone.utc),
            )
        except Unverified as exc:
            result["current_custody"] = {"reason": str(exc)}
        except Exception as exc:
            result["current_custody"] = {"reason": "CURRENT_CUSTODY_UNAVAILABLE",
                                         "error_type": type(exc).__name__}
        # Local scope/qty/lineage may have changed while network reads ran.
        rechecked = _read_exact_candidate(today=today, lookup=lookup, claim=claim, deadline=deadline)
        if digest(candidate) != digest(rechecked):
            raise Unverified("BOUNDARY_LOCAL_STATE_CHANGED")
        result["local_state_rechecked"] = True
        # The local candidate proves a zero-fill pending ACK. A nonzero
        # original-day observation conflicts with that accounting evidence
        # even if the separately observed aggregate custody matches its qty.
        observed_fill = observation.get("cumulative_filled_qty")
        if type(observed_fill) is not int or observed_fill < 0:
            result.update(status="READONLY_EVIDENCE_INCOMPLETE",
                          reason="SOURCE_DAY_FILLED_QUANTITY_UNVERIFIED")
        elif observed_fill:
            result.update(status="READONLY_EVIDENCE_INCOMPLETE",
                          reason="SOURCE_DAY_FILL_NOT_REFLECTED_IN_ZERO_FILL_LOCAL_ACK")
        else:
            result["status"] = (
                "READONLY_ORIGINAL_AND_QUANTITY_OBSERVATIONS_SCOPE_MATCHED"
                if (result["original_buy"]["reason"] == "NATIVE_ORIGINAL_BUY_VERIFIED"
                    and result["current_custody"]["reason"] == "CURRENT_CUSTODY_MATCHES_LOCAL_QUANTITY")
                else "READONLY_EVIDENCE_INCOMPLETE"
            )
    except Unverified as exc:
        result.update(status="READONLY_EVIDENCE_INCOMPLETE", reason=str(exc))
    except Exception as exc:
        result.update(status="READONLY_EVIDENCE_INCOMPLETE",
                      reason="BOUNDARY_LOCAL_EVIDENCE_UNAVAILABLE", error_type=type(exc).__name__)
    return result
