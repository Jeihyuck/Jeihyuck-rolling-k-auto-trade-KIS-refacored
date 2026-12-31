"""Append-only, fsync'd order journal used before any broker submission."""
from __future__ import annotations

import hashlib
import json
import logging
import os
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)


def _replay_account_identity(value: object, lookup_context: dict | None) -> str:
    """One canonical comparison for KIS raw CANO and durable account hash.

    Only an authenticated, account-and-product-scoped KIS query may bind
    CANO to an internal hash. Unproven raw IDs are never guessed into hashes.
    """
    ctx = lookup_context or {}
    raw = str(value or "").strip().upper()
    cano = str(ctx.get("broker_account_no") or "").strip().upper()
    digest = str(ctx.get("account_id") or "").strip().upper()
    if (raw and cano and digest and raw == cano
            and ctx.get("verified") is True
            and ctx.get("source") == "kis_authenticated_order_book"
            and ctx.get("account_product_code")
            and ctx.get("env")):
        return digest
    return raw


def _replay_order_row_matches(row: dict, *, order_no: str, symbol: str, side: str,
                              requested_qty: int, source_trade_date: str,
                              journal_event: dict, lookup_context: dict | None = None) -> bool:
    """Use a memoized KIS order only when its complete available identity agrees.

    Rows lacking original requested quantity are NOT suitable for fast-path
    reconstruction; the caller falls back to an independent broker lookup.
    A KST broker date may be one day after its US trade date.
    """
    from trader.us.utils.order_no import normalize_us_order_no

    if not isinstance(row, dict) or requested_qty <= 0:
        return False
    if (normalize_us_order_no(row.get("order_no") or row.get("raw_order_no") or "")
            != normalize_us_order_no(order_no)
            or str(row.get("symbol") or "").upper() != symbol
            or str(row.get("side") or "").upper() != side):
        return False
    if (str(row.get("normalization_result") or "").lower() == "quarantined"
            or row.get("filled_qty_present") is False
            or row.get("requested_qty_present") is False):
        return False

    def integral(value):
        try:
            number = float(value)
            return int(number) if number.is_integer() and 0 <= number < float("inf") else None
        except (TypeError, ValueError, OverflowError):
            return None

    original_qty = next((row.get(k) for k in (
        "requested_qty", "qty_requested", "ord_qty", "ft_ord_qty"
    ) if row.get(k) not in (None, "")), None)
    if integral(original_qty) != requested_qty:
        return False
    filled = integral(row.get("filled_qty"))
    if filled is None or filled > requested_qty:
        return False
    remaining_raw = next((row.get(k) for k in ("broker_open_qty", "remaining_qty")
                          if row.get(k) not in (None, "")), None)
    if remaining_raw is not None:
        remaining = integral(remaining_raw)
        if remaining is None or filled + remaining > requested_qty:
            return False

    metadata = journal_event.get("meta") if isinstance(journal_event.get("meta"), dict) else {}
    ctx = lookup_context or {}
    scoped = (ctx.get("verified") is True
              and ctx.get("source") == "kis_authenticated_order_book"
              and str(ctx.get("query_trade_date") or "").replace("-", "")
                  == str(source_trade_date).replace("-", "")
              and str(ctx.get("market") or "").upper() == "US"
              and bool(ctx.get("account_id")))
    def recorded(key):
        return journal_event.get(key) or metadata.get(key)

    # In normalized KIS rows NASD/NASDAQ refer to the same exchange. Account,
    # market and owner fields can be provider-scoped rather than row-scoped;
    # whenever both sides carry one, a disagreement disqualifies reuse.
    def exchange_name(value):
        return {"NASD": "NASDAQ", "NAS": "NASDAQ", "NYSE": "NYSE",
                "AMEX": "AMEX", "AMS": "AMEX"}.get(str(value or "").upper(),
                                                str(value or "").upper())
    # KIS proves account + market + source day via the authenticated query.
    # It does NOT know the original local session/generation/epoch/owner.
    # Those identities belong to the immutable submit/ACK journal, NEVER
    # to the current tick's lookup context or a synthesized ORDER_OPEN row.
    def canonical_account(value):
        return _replay_account_identity(value, ctx if scoped else None)

    for field in ("exchange", "market", "account_id", "account_key", "cano"):
        local = recorded(field)
        actual = row.get(field)
        if actual in (None, "") and field == "market":
            if not scoped:
                return False
            actual = ctx["market"]
        elif actual in (None, "") and field == "account_id" and scoped:
            actual = ctx["account_id"]
        if actual in (None, ""):
            continue
        if local not in (None, ""):
            if field == "exchange":
                if exchange_name(local) != exchange_name(actual):
                    return False
            elif field in {"account_id", "account_key", "cano"}:
                if canonical_account(local) != canonical_account(actual):
                    return False
            elif str(local).upper() != str(actual).upper():
                return False
        if field in {"account_id", "account_key", "cano"} and scoped:
            if canonical_account(actual) != canonical_account(ctx["account_id"]):
                return False

    for field in ("session", "session_run_id", "session_generation",
                  "trading_epoch_id", "strategy_owner"):
        explicit_broker_value = row.get(field)
        immutable = recorded(field)
        if explicit_broker_value not in (None, ""):
            if immutable in (None, "") or str(immutable).upper() != str(explicit_broker_value).upper():
                return False
        # Missing KIS-internal metadata does not imply the CURRENT lookup
        # tick had the same session or epoch as the ORIGINAL submission.
    if row.get("trade_date") in (None, "") and not scoped:
        return False
    if (row.get("account_id") in (None, "") and row.get("cano") in (None, "")
            and not scoped):
        return False

    expected_date = str(source_trade_date).replace("-", "")
    explicit_us_date = row.get("us_trade_date") or row.get("original_us_trade_date")
    if explicit_us_date and str(explicit_us_date).replace("-", "") != expected_date:
        return False
    broker_date = row.get("trade_date")
    if broker_date:
        date_str = str(broker_date).replace("-", "")
        try:
            et_date = datetime.strptime(expected_date, "%Y%m%d")
            valid_source_dates = {
                expected_date, (et_date + timedelta(days=1)).strftime("%Y%m%d"),
            }
            if date_str not in valid_source_dates:
                return False
        except ValueError:
            return False
    return True



def _replay_detail_identity_conflicts(row: dict, *, order_no: str, symbol: str,
                                      side: str, requested_qty: int,
                                      source_trade_date: str, journal_event: dict,
                                      lookup_context: dict | None) -> bool:
    """Reject any explicit broker detail contradicting journal or scoped lookup."""
    from trader.us.utils.order_no import normalize_us_order_no
    if not isinstance(row, dict):
        return True
    metadata = journal_event.get("meta") if isinstance(journal_event.get("meta"), dict) else {}
    context = lookup_context or {}
    for key, target in (("order_no", normalize_us_order_no(order_no)),
                        ("raw_order_no", normalize_us_order_no(order_no))):
        value = row.get(key)
        if value and normalize_us_order_no(value) != target:
            return True
    if (row.get("symbol") and str(row["symbol"]).upper() != symbol
            or row.get("side") and str(row["side"]).upper() != side):
        return True
    for key in ("requested_qty", "qty_requested", "ord_qty", "ft_ord_qty"):
        value = row.get(key)
        if value not in (None, ""):
            try:
                if float(value) != requested_qty:
                    return True
            except (TypeError, ValueError):
                return True
            break
    for key in ("account_id", "account_key", "cano", "market", "session",
                "session_run_id", "session_generation", "trading_epoch_id",
                "strategy_owner", "exchange"):
        value = row.get(key)
        if value in (None, ""):
            continue
        expected = journal_event.get(key) or metadata.get(key)
        if expected in (None, ""):
            expected = context.get("account_id" if key in {"account_id", "account_key", "cano"} else key)
        if expected not in (None, ""):
            lhs, rhs = str(value).upper(), str(expected).upper()
            if key in {"account_id", "account_key", "cano"}:
                lhs = _replay_account_identity(value, context)
                rhs = _replay_account_identity(expected, context)
                if context.get("verified") is True and context.get("account_id"):
                    scope_account = _replay_account_identity(context["account_id"], context)
                    if lhs != scope_account:
                        return True
            if key == "exchange":
                aliases = {"NASD": "NASDAQ", "NAS": "NASDAQ", "AMS": "AMEX"}
                lhs, rhs = aliases.get(lhs, lhs), aliases.get(rhs, rhs)
            if lhs != rhs:
                return True
    us_date = row.get("us_trade_date") or row.get("original_us_trade_date")
    if us_date and str(us_date).replace("-", "") != str(source_trade_date).replace("-", ""):
        return True
    broker_date = row.get("trade_date")
    if broker_date:
        try:
            base = datetime.strptime(str(source_trade_date).replace("-", ""), "%Y%m%d")
            valid_dates = {base.strftime("%Y%m%d"),
                           (base + timedelta(days=1)).strftime("%Y%m%d")}
            if str(broker_date).replace("-", "") not in valid_dates:
                return True
        except ValueError:
            return True
    return False


def journal_path(trade_date: str) -> Path:
    root = Path(os.getenv("US_ORDER_JOURNAL_DIR", "runtime/us/order_journal"))
    return root / f"{trade_date}.jsonl"


def append_order_event(event_type: str, intent: dict, *, context: Any | None = None,
                       broker_order_no: str = "", broker_status: str = "", raw_response: Any = None,
                       require_db: bool = False) -> dict:
    td = str(intent.get("trade_date") or getattr(context, "trade_date", ""))
    if not td:
        raise OSError("journal event requires trade_date")
    raw = json.dumps(raw_response or {}, sort_keys=True, ensure_ascii=False, default=str)
    meta = intent.get("meta") if isinstance(intent.get("meta"), dict) else {}
    pre_order_position_qty = intent.get("pre_order_position_qty")
    if pre_order_position_qty is None:
        pre_order_position_qty = meta.get("pre_order_position_qty")
    position_lifecycle_id = intent.get("position_lifecycle_id")
    if position_lifecycle_id is None:
        position_lifecycle_id = meta.get("position_lifecycle_id")
    limit_price = intent.get("limit_price")
    if limit_price is None:
        limit_price = intent.get("limit_price_usd")
    if limit_price is None:
        limit_price = meta.get("limit_price") or meta.get("limit_price_usd")
    canonical_no = ""
    if broker_order_no:
        from trader.us.utils.order_no import normalize_us_order_no
        canonical_no = normalize_us_order_no(broker_order_no)
    is_sell = str(intent.get("side") or "").upper() == "SELL"
    sell_audit = {
        key: (intent.get(key) if intent.get(key) is not None else meta.get(key)) if is_sell else None
        for key in (
            "exit_family", "broker_avg_price", "broker_avg_price_source", "entry_price",
            "decision_price", "executable_price", "return_rate_at_decision", "pnl_pct",
            "expected_realized_pnl",
        )
    }
    # Persist a small, typed proof envelope in JSONL and in DB JSONB.
    # A SHA of the raw broker response by itself is NOT reconciliation proof.
    # Never store the raw CANO, KIS tokens or the unsanitized broker row.
    is_multi_broker_proof = event_type == "JOURNAL_REPLAY_MULTI_ATTEMPT_BROKER_EVIDENCE"
    observation = raw_response if isinstance(raw_response, dict) else {}
    proof_scope = observation.get("broker_lookup_scope")
    proof_scope = proof_scope if isinstance(proof_scope, dict) else {}
    broker_proof = None
    if is_multi_broker_proof:
        if not (proof_scope.get("verified") is True
                and proof_scope.get("provider_source") == "kis_authenticated_order_book"
                and proof_scope.get("market") == "US"
                and proof_scope.get("account_id")
                and proof_scope.get("source_trade_date")):
            raise ValueError("MULTI_BROKER_EVIDENCE_SCOPE_UNVERIFIED")
        broker_proof = {
            "requested_qty": observation.get("broker_requested_qty"),
            "cumulative_filled_qty": observation.get("cumulative_filled_qty"),
            "remaining_qty": observation.get("broker_remaining_qty"),
            "avg_price": observation.get("broker_avg_price"),
            "observed_at": observation.get("broker_observed_at") or datetime.now(timezone.utc).isoformat(),
            "lookup_scope": {
                key: proof_scope.get(key) for key in (
                    "source_trade_date", "market", "provider_source",
                    "verified", "account_id", "account_product_code", "env"
                )
            },
        }
        for field in ("requested_qty", "cumulative_filled_qty", "remaining_qty"):
            value = broker_proof[field]
            if value is not None:
                try:
                    numeric = float(value)
                except (TypeError, ValueError, OverflowError):
                    raise ValueError(f"MULTI_BROKER_EVIDENCE_INVALID_{field}")
                if not numeric.is_integer() or not 0 <= numeric < float("inf"):
                    raise ValueError(f"MULTI_BROKER_EVIDENCE_INVALID_{field}")
                broker_proof[field] = int(numeric)
        price = broker_proof["avg_price"]
        if price not in (None, ""):
            try:
                price = float(price)
            except (TypeError, ValueError, OverflowError):
                raise ValueError("MULTI_BROKER_EVIDENCE_INVALID_PRICE")
            if not 0 <= price < float("inf"):
                raise ValueError("MULTI_BROKER_EVIDENCE_INVALID_PRICE")
            broker_proof["avg_price"] = price

    event = {
        "event_id": str(uuid.uuid4()), "event_type": event_type, "trade_date": td,
        "session": intent.get("session") or getattr(context, "session", ""),
        "session_run_id": intent.get("session_run_id") or getattr(context, "session_run_id", ""),
        "session_generation": intent.get("session_generation") or getattr(context, "session_generation", 0),
        "tick_id": intent.get("tick_id") or getattr(context, "tick_id", ""),
        "prep_run_id": intent.get("prep_run_id") or getattr(context, "prep_run_id", ""),
        "run_source": intent.get("run_source") or (intent.get("meta") or {}).get("run_source") or os.getenv("US_RUN_SOURCE", ""),
        "client_order_key": intent.get("client_order_key", ""), "symbol": intent.get("symbol", ""),
        "submit_attempt_id": intent.get("submit_attempt_id") or meta.get("submit_attempt_id") or "",
        "exchange": intent.get("exchange", ""), "side": intent.get("side", ""), "qty": intent.get("qty", 0),
        "requested_qty": intent.get("qty", intent.get("requested_qty", 0)),
        "submitted_at_utc": intent.get("submitted_at_utc") or meta.get("submitted_at_utc") or datetime.now(timezone.utc).isoformat(),
        "profit_capture_stage": meta.get("profit_capture_stage"),
        "broker_order_no": broker_order_no, "broker_status": broker_status,
        "pre_order_position_qty": pre_order_position_qty,
        "pre_order_holding_qty": intent.get("pre_order_holding_qty", meta.get("pre_order_holding_qty", pre_order_position_qty)),
        "pre_order_orderable_qty": intent.get("pre_order_orderable_qty", meta.get("pre_order_orderable_qty")),
        "requested_sell_qty": meta.get("requested_sell_qty") if is_sell else None,
        "expected_post_order_qty": meta.get("expected_post_order_qty"),
        "pre_order_position_source": intent.get("pre_order_position_source") or meta.get("pre_order_position_source"),
        "position_lifecycle_id": position_lifecycle_id,
        "position_cycle_id": intent.get("position_cycle_id") or meta.get("position_cycle_id"),
        "portfolio_epoch_id": intent.get("portfolio_epoch_id") or meta.get("portfolio_epoch_id"),
        "broker_account_hash": intent.get("broker_account_hash") or meta.get("broker_account_hash"),
        "trading_epoch_id": intent.get("trading_epoch_id") or meta.get("trading_epoch_id"),
        "strategy_owner": intent.get("strategy_owner") or meta.get("strategy_owner"),
        "strategy_name": intent.get("strategy_name") or meta.get("strategy_name"),
        "strategy_version": intent.get("strategy_version") or meta.get("strategy_version"),
        "position_action": intent.get("position_action") or meta.get("position_action"),
        "reason": intent.get("reason") or meta.get("reason"),
        "limit_price": limit_price, "order_price": intent.get("order_price") or meta.get("order_price"),
        "notional_usd": intent.get("notional_usd") or meta.get("notional_usd"),
        **sell_audit,
        "meta": meta,
        "cumulative_filled_qty": (raw_response or {}).get("cumulative_filled_qty") if isinstance(raw_response, dict) else None,
        "fill_price": (raw_response or {}).get("fill_price") if isinstance(raw_response, dict) else None,
        "broker_execution_id": (raw_response or {}).get("broker_execution_id") if isinstance(raw_response, dict) else None,
        "execution_timestamp": (raw_response or {}).get("execution_timestamp") if isinstance(raw_response, dict) else None,
        "fees": (raw_response or {}).get("fees") if isinstance(raw_response, dict) else None,
        "timestamp": datetime.now(timezone.utc).isoformat(), "raw_response_hash": hashlib.sha256(raw.encode()).hexdigest(),
    }
    if broker_proof is not None:
        event["broker_evidence"] = broker_proof
        event["cumulative_filled_qty"] = broker_proof["cumulative_filled_qty"]
        event["broker_remaining_qty"] = broker_proof["remaining_qty"]
        event["broker_avg_price"] = broker_proof["avg_price"]
        event["broker_observed_at"] = broker_proof["observed_at"]
    idem_material = "|".join(str(v or "") for v in (
        td, event.get("submit_attempt_id"), canonical_no, event_type,
        event.get("cumulative_filled_qty"), event.get("broker_execution_id"),
        event.get("raw_response_hash")))
    if broker_proof is not None:
        # Observations at different retrieval times with identical cumulative
        # truth must not create new DB fill events or bypass the claim fence.
        stable_proof = {
            "trade_date": td, "attempt": event["submit_attempt_id"],
            "client_order_key": event["client_order_key"],
            "order_no": canonical_no, "event_type": event_type,
            "status": str(broker_status or "").upper(),
            "requested_qty": broker_proof["requested_qty"],
            "filled_qty": broker_proof["cumulative_filled_qty"],
            "remaining_qty": broker_proof["remaining_qty"],
            "avg_price": broker_proof["avg_price"],
            "lookup_scope": broker_proof["lookup_scope"],
        }
        idem_material = json.dumps(stable_proof, sort_keys=True, default=str)
    event["idempotency_key"] = hashlib.sha256(idem_material.encode()).hexdigest()
    event["raw_broker_order_no"] = broker_order_no
    event["canonical_broker_order_no"] = canonical_no
    from trader.us.db.repos import append_us_order_event
    fallback_allowed = bool(os.getenv("PYTEST_CURRENT_TEST") or os.getenv("US_OFFLINE") == "1" or os.getenv("OFFLINE") == "1")
    db_required = require_db or not fallback_allowed
    durable_buy_ack = db_required and event["side"] == "BUY" and event_type == "BROKER_ACK_RECEIVED"
    local_ack_saved = False
    path = journal_path(td)
    if durable_buy_ack:
        # Preserve the actual broker order number before a slow or failed DB
        # commit. The spool is read only by replay and matched to DB STARTED.
        try:
            _append_local_order_event(
                path.with_suffix(".buy-ack-pending.jsonl"),
                {**event, "ledger_source": "jsonl_db_pending"},
            )
            local_ack_saved = True
        except OSError:
            logger.error("[US_ORDER_JOURNAL][BUY_ACK_LOCAL_WRITE_FAILED] attempt=%s",
                         event["submit_attempt_id"])

    db_saved = append_us_order_event(_db_event_from_journal(event))
    if not db_saved and db_required:
        reason = (
            "durable_order_event_db_unavailable_local_ack_preserved" if local_ack_saved
            else "durable_order_event_ledger_unavailable"
        )
        raise OSError(reason)
    event["ledger_source"] = "postgres" if db_saved else "jsonl_test_fallback"
    _append_local_order_event(path, event)
    return event


def _append_local_order_event(path: Path, event: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    line = json.dumps(event, ensure_ascii=False, sort_keys=True, default=str) + "\n"
    new_file = not path.exists()
    fd = os.open(path, os.O_APPEND | os.O_CREAT | os.O_WRONLY, 0o600)
    try:
        encoded = line.encode()
        if os.write(fd, encoded) != len(encoded):
            raise OSError("short_order_journal_write")
        os.fsync(fd)
    finally:
        os.close(fd)
    if new_file:
        directory_fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(directory_fd)
        finally:
            os.close(directory_fd)


def _db_event_from_journal(event: dict) -> dict:
    return {
        "event_id": event["event_id"], "trade_date": event["trade_date"], "event_type": event["event_type"],
        "event_timestamp": event["timestamp"], "session": event.get("session"),
        "session_run_id": event.get("session_run_id"), "tick_id": event.get("tick_id"),
        "client_order_key": event.get("client_order_key"), "submit_attempt_id": event.get("submit_attempt_id"),
        "symbol": event.get("symbol"), "side": event.get("side"), "requested_qty": event.get("requested_qty"),
        "raw_broker_order_no": event.get("raw_broker_order_no"),
        "canonical_broker_order_no": event.get("canonical_broker_order_no"),
        "position_lifecycle_id": event.get("position_lifecycle_id"),
        "position_cycle_id": event.get("position_cycle_id"),
        "portfolio_epoch_id": event.get("portfolio_epoch_id"),
        "broker_account_hash": event.get("broker_account_hash"),
        "trading_epoch_id": event.get("trading_epoch_id"),
        "strategy_owner": event.get("strategy_owner"),
        "profit_capture_stage": event.get("profit_capture_stage"),
        "cumulative_filled_qty": event.get("cumulative_filled_qty"),
        "payload": event, "idempotency_key": event["idempotency_key"],
    }


def _restore_local_buy_acks(trade_date: str, db_events: list[dict]) -> list[dict]:
    """Replay fsynced ACKs only when their original DB submit event is present."""
    from trader.us.db.repos import append_us_order_event

    try:
        content = journal_path(trade_date).with_suffix(".buy-ack-pending.jsonl").read_bytes()
    except FileNotFoundError:
        return db_events
    # A writer may have the next line in flight. A line without its final
    # newline is never treated as an ACK.
    lines = content.split(b"\n")[:-1]
    identity_fields = (
        "trade_date", "client_order_key", "submit_attempt_id", "symbol", "side",
        "requested_qty", "broker_account_hash", "portfolio_epoch_id",
        "position_cycle_id", "trading_epoch_id", "strategy_owner",
    )
    def identity(event: dict) -> tuple:
        return tuple(event.get(field) for field in identity_fields)

    started = {
        identity(event) for event in db_events
        if event.get("event_type") == "BROKER_SUBMIT_STARTED" and event.get("side") == "BUY"
    }
    saved_keys = {event.get("idempotency_key") for event in db_events}
    recovered = []
    for line in lines:
        if not line:
            continue
        event = json.loads(line)
        key = event.get("idempotency_key")
        if (event.get("event_type") != "BROKER_ACK_RECEIVED" or not key
                or key in saved_keys or identity(event) not in started):
            continue
        event["ledger_source"] = "postgres"
        if not append_us_order_event(_db_event_from_journal(event)):
            raise OSError("buy_ack_replay_db_write_failed")
        recovered.append(event)
        saved_keys.add(key)
    return [*db_events, *recovered]


def load_order_events(trade_date: str, *, session_run_id: str | None = None) -> list[dict]:
    from trader.us.db.repos import load_us_order_events
    db_events = load_us_order_events(trade_date, session_run_id=session_run_id)
    if db_events is not None:
        return db_events
    fallback_allowed = bool(os.getenv("PYTEST_CURRENT_TEST") or os.getenv("US_OFFLINE") == "1" or os.getenv("OFFLINE") == "1")
    if not fallback_allowed:
        raise OSError("durable_order_event_ledger_unavailable")
    path = journal_path(trade_date)
    if not path.exists():
        return []
    # Offline JSONL may contain repeated deliveries of the same cumulative
    # observation (the DB ledger already uses UNIQUE idempotency_key).
    # Retain the earliest durable event, never add the same broker fill twice.
    unique: dict[str, dict] = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        event = json.loads(line)
        if session_run_id and event.get("session_run_id") != session_run_id:
            continue
        identity = str(event.get("idempotency_key") or event.get("event_id") or "")
        if not identity:
            raise ValueError("order_journal_event_missing_identity")
        unique.setdefault(identity, event)
    return list(unique.values())


# Both events certify that no order HTTP call occurred. An ACK/fill/unknown
# outcome contradicts that certificate and must remain fenced for inspection.
_PRE_IO_ABORTS = {"BROKER_SUBMIT_ABORTED_BEFORE_BOUNDARY", "BROKER_SUBMIT_ABORTED_PRE_IO"}
_BROKER_POSSIBLE = {
    "BROKER_ACK_RECEIVED", "BROKER_ACK_RECOVERED", "BROKER_SUBMIT_RESULT_UNKNOWN",
    "DB_ACK_PERSISTED", "JOURNAL_REPLAY_DB_ACK_RESTORED",
    "ORDER_FILLED", "ORDER_PARTIALLY_FILLED", "ORDER_REJECTED",
    "ORDER_OPEN", "ORDER_CANCELLED", "JOURNAL_REPLAY_FILL_CONFIRMED",
    "JOURNAL_REPLAY_MULTI_ATTEMPT_BROKER_EVIDENCE",
}


def _proven_unsent(types: set[str]) -> bool:
    return bool(types & _PRE_IO_ABORTS) and not bool(types & _BROKER_POSSIBLE)


def proven_unsent_attempts(events: list[dict]) -> set[tuple[str, str]]:
    """Classify immutable attempts; contradictory broker evidence wins."""
    types_by_attempt: dict[tuple[str, str], set[str]] = {}
    for event in events:
        identity = (str(event.get("client_order_key") or ""),
                    str(event.get("submit_attempt_id") or ""))
        types_by_attempt.setdefault(identity, set()).add(str(event.get("event_type") or ""))
    return {identity for identity, types in types_by_attempt.items() if _proven_unsent(types)}


def broker_submission_possible_for_client_key(events: list[dict], client_order_key: str) -> bool:
    """Conservatively classify TP route exceptions from immutable journal proof.

    BROKER_SUBMIT_STARTED alone is *not* proof of a sent order: a later
    before-boundary / PRE_IO abort certifies the attempt never reached HTTP.
    This applies per attempt; another ACK, actual fill or unknown outcome for
    the same client key must still keep the protective SELL reservation fenced.
    """
    key = str(client_order_key or "").strip()
    if not key:
        # An exception lacking a stable key cannot be safely correlated.
        return True
    filtered = [event for event in events
                if str(event.get("client_order_key") or "").strip() == key]
    proven_unsent = proven_unsent_attempts(filtered)
    for event in filtered:
        event_type = str(event.get("event_type") or "")
        attempt = str(event.get("submit_attempt_id") or "")
        if event_type in _BROKER_POSSIBLE:
            return True
        if (event_type == "BROKER_SUBMIT_STARTED"
                and (key, attempt) not in proven_unsent):
            return True
    return False


def aggregate_order_events(trade_date: str, *, session_run_id: str | None = None) -> dict:
    """Aggregate immutable unique submit attempts; reconciliation never adds submits."""
    from trader.us.utils.order_no import normalize_us_order_no
    events = load_order_events(trade_date, session_run_id=session_run_id)
    submits: dict[str, dict] = {}
    lifecycle: dict[str, set[str]] = {}
    fill_execution_keys: set[tuple] = set()
    partial_observation_keys: set[tuple] = set()
    attempt_types: dict[str, set[str]] = {}
    for event in events:
        attempt_types.setdefault(str(event.get("submit_attempt_id") or "").strip(), set()).add(
            str(event.get("event_type") or ""))
    aborted = {attempt for attempt, types in attempt_types.items() if _proven_unsent(types)}
    for event in events:
        attempt = str(event.get("submit_attempt_id") or "").strip()
        if not attempt:
            continue
        event_type = str(event.get("event_type") or "")
        if event_type == "BROKER_SUBMIT_STARTED" and attempt not in aborted:
            submits.setdefault(attempt, event)
        lifecycle.setdefault(attempt, set()).add(event_type)
        if attempt in aborted:
            continue
        if event_type in {"ORDER_PARTIALLY_FILLED", "ORDER_FILLED"}:
            event_key = (attempt, event.get("broker_order_no"), event_type, event.get("raw_response_hash"))
            fill_execution_keys.add(event_key)
            if event_type == "ORDER_PARTIALLY_FILLED": partial_observation_keys.add(event_key)
    ack = {a for a, types in lifecycle.items() if a not in aborted and types & {"BROKER_ACK_RECEIVED", "BROKER_ACK_RECOVERED"}}
    rejected = {a for a, types in lifecycle.items() if a not in aborted and "ORDER_REJECTED" in types}
    filled = {a for a, types in lifecycle.items() if a not in aborted and "ORDER_FILLED" in types}
    with_fills = {a for a, types in lifecycle.items() if a not in aborted
                  and types & {"ORDER_FILLED", "ORDER_PARTIALLY_FILLED"}}
    unresolved_submit_count = sum(
        1
        for attempt, types in lifecycle.items()
        if attempt in submits
        and attempt not in aborted
        and (
            not (types & {"BROKER_ACK_RECEIVED", "BROKER_ACK_RECOVERED", "ORDER_REJECTED"})
            or (
                bool(types & {"BROKER_ACK_RECEIVED", "BROKER_ACK_RECOVERED"})
                and not (types & {"DB_ACK_PERSISTED", "JOURNAL_REPLAY_DB_ACK_RESTORED"})
            )
        )
    )
    from trader.us.execution.report_scope import population_scope
    filled_scope = population_scope([
        e for e in events if e.get("event_type") in {"ORDER_FILLED", "ORDER_PARTIALLY_FILLED"}
    ], trade_date)
    buy = sum(str(e.get("side") or "").upper() == "BUY" for e in submits.values())
    sell = sum(str(e.get("side") or "").upper() == "SELL" for e in submits.values())
    return {"scope": "trade_day", "orders_sent_total": len(submits), "buy_orders_count": buy,
            "sell_orders_count": sell, "orders_ack_total": len(ack), "orders_reject_total": len(rejected),
            "orders_fill_confirmed": len(filled), "orders_with_confirmed_fills": len(with_fills),
            "fill_execution_row_count": len(fill_execution_keys),
            "journal_fill_observation_count": len(fill_execution_keys),
            "partial_fill_observation_count": len(partial_observation_keys),
            "unresolved_submit_attempt_count": unresolved_submit_count,
            "unique_submit_attempt_count": len(submits),
            "unique_client_order_count": len({e.get('client_order_key') for e in submits.values()}),
            "unique_broker_order_count": len({
                normalize_us_order_no(e.get("canonical_broker_order_no") or e.get("broker_order_no")
                                      or e.get("raw_broker_order_no"))
                for e in events if e.get("canonical_broker_order_no") or e.get("broker_order_no")
                                   or e.get("raw_broker_order_no")}),
            "journal_order_population": {
                "scope": "session" if session_run_id else "trade_day", "trade_date": trade_date,
                "filled_identity_scope": filled_scope,
                "acknowledged_orders": len(ack), "filled_orders": len(filled),
                "unfilled_acknowledged_orders": len(ack - filled),
                "filled_broker_order_numbers": sorted({
                    normalize_us_order_no(e.get("canonical_broker_order_no") or e.get("broker_order_no")
                                          or e.get("raw_broker_order_no"))
                    for e in events if e.get("event_type") in {"ORDER_FILLED", "ORDER_PARTIALLY_FILLED"}
                    and (e.get("canonical_broker_order_no") or e.get("broker_order_no") or e.get("raw_broker_order_no"))}),
            }}


def order_audit_timelines(trade_date: str) -> dict[str, dict]:
    """Derive immutable submit/ACK/fill timestamps from production journal events."""
    timelines: dict[str, dict] = {}
    for event in load_order_events(trade_date):
        key = str(event.get("client_order_key") or "")
        if not key: continue
        row = timelines.setdefault(key, {})
        typ, ts = event.get("event_type"), event.get("timestamp")
        if typ == "BROKER_SUBMIT_STARTED": row.setdefault("submitted_at", ts)
        if typ in {"BROKER_ACK_RECEIVED", "BROKER_ACK_RECOVERED"}: row.setdefault("acknowledged_at", ts)
        if typ == "ORDER_FILLED":
            row["filled_at"] = event.get("execution_timestamp") or ts
            row["fill_price"] = event.get("fill_price")
            row["filled_qty"] = event.get("cumulative_filled_qty")
            row["fees"] = event.get("fees")
    return timelines


def match_ambiguous_submit_to_broker_order(*, trade_date: str, symbol: str, side: str,
        requested_qty: int, limit_price: float, submitted_at_utc: str,
        exchange: str, broker_rows: list[dict]) -> dict:
    """Return exactly one high-confidence broker candidate or fail closed."""
    from trader.us.symbols import normalize_us_exchange
    window = float(os.getenv("US_AMBIGUOUS_MATCH_WINDOW_SEC", "120"))
    price_tolerance = float(os.getenv("US_AMBIGUOUS_MATCH_PRICE_TOLERANCE", "0.02"))
    try: wanted_exchange = normalize_us_exchange(exchange)
    except Exception: wanted_exchange = str(exchange or "").upper()
    try: submitted = datetime.fromisoformat(str(submitted_at_utc).replace("Z", "+00:00"))
    except Exception: return {"status": "AMBIGUOUS_SUBMIT_IDENTITY_INVALID", "matches": []}
    if submitted.tzinfo is None:
        submitted = submitted.replace(tzinfo=timezone.utc)
    from zoneinfo import ZoneInfo
    wanted_trade_date = str(trade_date).replace("-", "")
    eligible = []
    for row in broker_rows or []:
        if str(row.get("symbol") or row.get("pdno") or "").upper() != symbol.upper(): continue
        if str(row.get("side") or "").upper() != side.upper(): continue
        if int(row.get("requested_qty") or row.get("qty") or 0) != int(requested_qty): continue
        try: row_exchange = normalize_us_exchange(str(row.get("exchange") or row.get("raw_exchange") or exchange))
        except Exception: row_exchange = str(row.get("exchange") or row.get("raw_exchange") or "").upper()
        if wanted_exchange and row_exchange and row_exchange != wanted_exchange: continue
        row_price = float(row.get("limit_price") or row.get("order_price") or 0)
        if limit_price > 0 and row_price > 0 and abs(row_price - limit_price) > price_tolerance: continue
        time_raw = row.get("submitted_at_utc") or row.get("order_timestamp")
        if not time_raw: continue
        try:
            observed = datetime.fromisoformat(str(time_raw).replace("Z", "+00:00"))
            if observed.tzinfo is None: observed = observed.replace(tzinfo=timezone.utc)
            row_trade_date = str(
                row.get("us_trade_date")
                or observed.astimezone(ZoneInfo("America/New_York")).date().isoformat()
            ).replace("-", "")
            if row_trade_date != wanted_trade_date: continue
            if abs((observed - submitted).total_seconds()) > window: continue
        except Exception: continue
        eligible.append(row)
    groups: dict[str, list[dict]] = {}
    from trader.us.utils.order_no import normalize_us_order_no
    for row in eligible:
        key = normalize_us_order_no(row.get("original_order_no") or row.get("orgn_odno") or row.get("order_no"))
        if key: groups.setdefault(key, []).append(row)
    matches=[]
    priority={"ACK":1,"ACK_PENDING":1,"OPEN":2,"PARTIALLY_FILLED":3,"FILLED":4}
    for canonical, rows in groups.items():
        identities={(str(r.get("symbol") or "").upper(),str(r.get("side") or "").upper(),str(r.get("exchange") or "").upper(),int(r.get("requested_qty") or 0)) for r in rows}
        if len(identities)!=1:
            return {"status":"AMBIGUOUS_BROKER_EVIDENCE_CONFLICT","matches":rows}
        quantities={int(r.get("requested_qty") or 0) for r in rows}
        if len(quantities)!=1: return {"status":"AMBIGUOUS_BROKER_EVIDENCE_CONFLICT","matches":rows}
        best=max(rows,key=lambda r:(priority.get(str(r.get("status") or "").upper(),0),str(r.get("observed_at") or r.get("submitted_at_utc") or "")))
        merged={**best,"canonical_order_no":canonical,"order_no":best.get("raw_order_no") or best.get("order_no"),
                "filled_qty":max(int(r.get("filled_qty") or 0) for r in rows),
                "submitted_at_utc":min(str(r.get("submitted_at_utc")) for r in rows if r.get("submitted_at_utc"))}
        merged["remaining_qty"]=max(0,int(merged.get("requested_qty") or 0)-int(merged.get("filled_qty") or 0))
        matches.append(merged)
    if len(matches) == 1: return {"status": "MATCHED", "match": matches[0], "matches": matches}
    return {"status": "NO_MATCH" if not matches else "AMBIGUOUS_MULTIPLE_BROKER_CANDIDATES", "matches": matches}


def replay_order_journal(trade_date: str, session_run_id: str | None = None,
                         tick_id: str | None = None, provider: Any | None = None,
                         include_active_claims: bool = False,
                         active_claims_only: bool = False,
                         deadline_monotonic: float | None = None,
                         active_claim_offset: int = 0,
                         active_claim_date_scope: str = "all",
                         historical_ack_boundary_phase: str | None = None) -> dict:
    """Restore broker truth without resubmission.

    An optional pre-route deadline defers work, never resolves a claim. Full
    close replay has no such deadline and still examines every historical fill.
    """
    def budget_available() -> bool:
        return deadline_monotonic is None or time.monotonic() < deadline_monotonic

    if historical_ack_boundary_phase is not None and (
            historical_ack_boundary_phase not in {"AM_START", "CLOSE"}
            or active_claim_date_scope != "historical" or not active_claims_only
            or not include_active_claims or deadline_monotonic is None):
        raise ValueError("historical_ack_evidence_requires_a_bounded_session_boundary")
    if active_claim_date_scope not in {"all", "current", "historical"}:
        raise ValueError("invalid_active_claim_date_scope")
    if active_claim_date_scope == "historical" and not active_claims_only:
        raise ValueError("historical_replay_requires_active_claims_only")
    events = []
    if not active_claims_only or active_claim_date_scope == "all":
        events = _restore_local_buy_acks(
            trade_date, load_order_events(trade_date, session_run_id=session_run_id),
        )
    if tick_id:
        events = [e for e in events if e.get("tick_id") == tick_id]
    # Full submit/ACK history is used ONLY for conflicting-order detection.
    # The operational replay may subsequently select only the active attempt.
    collision_evidence_events = list(events)
    active_claim_errors = []
    active_attempt_keys: set[tuple[str, str]] = set()
    active_claim_by_attempt: dict[tuple[str, str], dict | None] = {}
    historical_ack_observations: list[dict] = []
    historical_ack_boundary_contexts: list[tuple] = []
    if include_active_claims:
        try:
            from trader.us.db.repos import load_active_execution_claim_attempts
            active_claims = load_active_execution_claim_attempts()
            # A single broker/journal replay must see one consistent journal
            # snapshot per source date. Re-reading identical historical dates
            # for each active claim adds redundant DB I/O and cannot discover
            # later fills until the next broker evidence reconciliation anyway.
            source_events_by_date: dict[str, list[dict]] = {}
            reused_source_dates = 0
            for claim in active_claims:
                source_date = str(claim.get("trade_date") or "")
                if active_claim_date_scope == "current" and source_date != trade_date:
                    continue
                if active_claim_date_scope == "historical" and source_date >= trade_date:
                    continue
                key = str(claim.get("client_order_key") or "")
                attempt_id = str(claim.get("active_attempt_id") or "")
                if not source_date or not key or not attempt_id:
                    active_claim_errors.append({
                        "symbol": "", "side": "", "reason": "active_claim_identity_incomplete",
                    })
                    continue
                active_attempt_keys.add((key, attempt_id))
                claim_key = (key, attempt_id)
                active_claim_by_attempt[claim_key] = (
                    None if claim_key in active_claim_by_attempt else claim
                )
                if source_date == trade_date and not active_claims_only:
                    continue
                if source_date not in source_events_by_date:
                    source_events_by_date[source_date] = _restore_local_buy_acks(
                        source_date, load_order_events(source_date),
                    )
                else:
                    reused_source_dates += 1
                source_events = source_events_by_date[source_date]
                # Retain every submit attempt for this active claim key BEFORE
                # applying the active-only filter. An older KIS ACK/fill cannot
                # be made invisible merely because the claim points at a retry.
                collision_evidence_events.extend(
                    event for event in source_events
                    if str(event.get("client_order_key") or "") == key
                )
                attempt_events = [
                    event for event in source_events
                    if str(event.get("client_order_key") or "") == key
                    and str(event.get("submit_attempt_id") or "") == attempt_id
                ]
                if not any(event.get("event_type") == "BROKER_SUBMIT_STARTED" for event in attempt_events):
                    active_claim_errors.append({
                        "symbol": "", "side": "", "reason": "active_claim_submit_journal_missing",
                    })
                    continue
                if _proven_unsent({str(e.get("event_type") or "") for e in attempt_events}):
                    # A still-active claim means its original pre-I/O release
                    # failed. Do not report recovery OK or silently release it
                    # from replay; keep the durable fence visible for audit.
                    submit = next(e for e in attempt_events
                                  if e.get("event_type") == "BROKER_SUBMIT_STARTED")
                    active_claim_errors.append({
                        "symbol": str(submit.get("symbol") or "").upper(),
                        "side": str(submit.get("side") or "").upper(),
                        "reason": "active_claim_pre_io_release_requires_audit",
                    })
                events.extend(attempt_events)
            logger.info(
                "[US_ORDER_JOURNAL][ACTIVE_CLAIM_SOURCE_MEMO] "
                "claims=%d unique_dates=%d duplicate_reads_eliminated=%d",
                len(active_claims), len(source_events_by_date), reused_source_dates,
            )
        except Exception as exc:
            active_claim_errors.append({
                "symbol": "", "side": "", "reason": f"active_claim_lookup_failed:{type(exc).__name__}",
            })
    if active_claims_only:
        events = [
            event for event in events
            if (
                str(event.get("client_order_key") or ""),
                str(event.get("submit_attempt_id") or ""),
            ) in active_attempt_keys
        ]
        unique_events = {}
        for event in events:
            event_id = str(event.get("event_id") or "")
            identity = event_id or repr(sorted(event.items()))
            unique_events[identity] = event
        events = list(unique_events.values())
    # A durable order key may have multiple attempts across restarts. Split
    # broker-possible attempts rather than discarding an earlier real fill
    # when a later attempt has been submitted under the same client key.
    grouped: dict[tuple[str, str], list[dict]] = {}
    for event in events:
        key = str(event.get("client_order_key") or "").strip()
        attempt = str(event.get("submit_attempt_id") or "").strip()
        if key:
            grouped.setdefault((key, attempt), []).append(event)
    # Use UNSLICED submit history for collisions, never the filtered active
    # replay set. This is critical when active_claims_only=True in production.
    evidence_grouped: dict[tuple[str, str], list[dict]] = {}
    for evidence_event in collision_evidence_events:
        evidence_key = str(evidence_event.get("client_order_key") or "").strip()
        evidence_attempt = str(evidence_event.get("submit_attempt_id") or "").strip()
        if evidence_key:
            evidence_grouped.setdefault((evidence_key, evidence_attempt), []).append(evidence_event)
    # us_orders is one row per client_order_key. Never overwrite it with a
    # second real KIS order number created by a conflicting retry.
    by_client_key: dict[str, set[str]] = {}
    possible_attempts_by_client_key: dict[str, set[str]] = {}
    for (client_key, attempt), attempt_events in evidence_grouped.items():
        types = {event.get("event_type") for event in attempt_events}
        if ("BROKER_SUBMIT_STARTED" in types
                and not _proven_unsent(types)):
            possible_attempts_by_client_key.setdefault(client_key, set()).add(attempt)
        from trader.us.utils.order_no import normalize_us_order_no
        broker_numbers = {
            normalize_us_order_no(e.get("broker_order_no"))
            for e in attempt_events
            if e.get("event_type") in {"BROKER_ACK_RECEIVED", "BROKER_ACK_RECOVERED"}
            and e.get("broker_order_no")
        }
        by_client_key.setdefault(client_key, set()).update(broker_numbers)
    conflicting_client_keys = {
        key for key, order_nos in by_client_key.items()
        if len(order_nos) > 1
        or len(possible_attempts_by_client_key.get(key, ())) > 1
    }
    counts = {"db_ack_restored_count": 0, "broker_full_fill_count": 0,
              "broker_partial_fill_count": 0, "broker_unfilled_ack_count": 0,
              "broker_rejected_count": 0, "broker_unknown_count": 0,
              "identity_mismatch_count": 0, "failed_count": 0, "deferred_count": 0,
              "balance_estimate_count": 0}
    unresolved_symbol_sides: list[list[str]] = []
    for error in active_claim_errors:
        counts["failed_count"] += 1
        unresolved_symbol_sides.append([error["symbol"], error["side"]])
    grouped = {
        identity: attempt_events for identity, attempt_events in grouped.items()
        if not _proven_unsent({str(e.get("event_type") or "") for e in attempt_events})
    }
    if deadline_monotonic is not None and grouped:
        # Rotate only bounded pre-route work so an old unresolved first action
        # cannot monopolize every tick. All attempts retain durable fences.
        items = list(grouped.items())
        offset = int(active_claim_offset) % len(items)
        grouped = dict(items[offset:] + items[:offset])
    if not grouped:
        unresolved = counts["failed_count"]
        return {
            "status": "ERROR" if unresolved else "OK",
            **counts,
            "restored_ack_count": 0,
            "filled_count": 0,
            "broker_confirmed_count": 0,
            "unresolved_count": unresolved,
            "unresolved_symbol_sides": unresolved_symbol_sides,
            "events_scanned": 0,
            "balance_fetched": False,
            "historical_ack_observations": historical_ack_observations,
        }
    from trader.us.db.repos import save_order_ack, mark_order_filled_by_reconcile, apply_broker_order_observation
    from trader.us.execution.evidence_policy import require_broker_proof_for_balance_estimate
    from trader.us.utils.order_no import normalize_us_order_no
    # Query authoritative snapshots once per timeout, not once per journal row.
    balance = None
    # The 2026-10-13 incident made >600 KIS CCNL requests in 35 ticks.
    # Historical active claims often share an original trade date; do not
    # fetch that broker order book repeatedly within one reconciliation.
    # This memo never survives a replay/tick, so genuine later broker fills
    # are rediscovered on the next fresh invocation.
    orders_by_trade_date: dict[str, list[dict] | None] = {}
    source_scope_by_trade_date: dict[str, dict] = {}
    fills_by_trade_date: dict[str, list[dict] | None] = {}
    original_ack_snapshots_by_day: dict[str, dict] = {}

    def orders_for_trade_date(source_trade_date: str) -> list[dict] | None:
        if not budget_available():
            return None
        if source_trade_date not in orders_by_trade_date:
            try:
                method = getattr(provider, "get_today_orders", None)
                rows = method(trade_date=source_trade_date) if callable(method) else None
                orders_by_trade_date[source_trade_date] = rows if isinstance(rows, list) else None
                provenance = getattr(provider, "get_order_lookup_provenance", None)
                scope = provenance(source_trade_date) if callable(provenance) else {}
                source_scope_by_trade_date[source_trade_date] = scope if isinstance(scope, dict) else {}
            except Exception:
                orders_by_trade_date[source_trade_date] = None
        return orders_by_trade_date[source_trade_date]

    def fills_for_trade_date(source_trade_date: str) -> list[dict] | None:
        if not budget_available():
            return None
        if source_trade_date not in fills_by_trade_date:
            try:
                from trader.us.execution.fills import get_fills_today
                response = get_fills_today(provider=provider, trade_date=source_trade_date)
                fills_by_trade_date[source_trade_date] = (
                    response.get("fills") if response.get("status") == "OK" else None
                )
            except Exception:
                fills_by_trade_date[source_trade_date] = None
        return fills_by_trade_date[source_trade_date]

    # Historical broker order/fill evidence is authoritative. A three-
    # exchange account balance request must not precede every replay when
    # the source-date KIS order already proves the attempt's status. Fetch
    # balance only in the existing unverified-order fallback; never cache
    # across invocations, so a missing order remains durably unresolved.
    balance_checked = False
    positions_by_symbol: dict[str, dict] = {}

    def position_from_authoritative_balance(symbol: str) -> dict | None:
        nonlocal balance, balance_checked
        if active_claim_date_scope == "historical":
            return None
        if not balance_checked:
            balance_checked = True
            if provider is not None and budget_available():
                try:
                    balance = provider.get_balance(force_refresh=True)
                except TypeError:
                    try:
                        balance = provider.get_balance()
                    except Exception:
                        balance = None
                except Exception:
                    balance = None
                if isinstance(balance, dict):
                    for pos in balance.get("positions") or []:
                        positions_by_symbol[
                            str(pos.get("symbol") or pos.get("pdno") or "").upper()
                        ] = pos
        return positions_by_symbol.get(symbol)

    collision_keys_recorded: set[str] = set()
    for (key, active_attempt), order_events in grouped.items():
        # Each submit attempt retains its own immutable owner, order number
        # and broker outcome. Processing all broker-possible attempts is
        # essential when an earlier fill arrives AFTER a newer ACK.
        submitted = next(
            (event for event in reversed(order_events)
             if event.get("event_type") == "BROKER_SUBMIT_STARTED"), None,
        )
        if submitted is None:
            continue
        types = {e.get("event_type") for e in order_events}
        if _proven_unsent(types):
            continue
        # Later ORDER_OPEN/REPLAY snapshots may have empty original session,
        # generation=0 or qty=0. They cannot overwrite submitted identity.
        latest = submitted
        if (
            os.getenv("WSL_RUN_MARKET", "").upper() == "US"
            and str(submitted.get("strategy_owner") or
                    (submitted.get("meta") or {}).get("strategy_owner") or
                    "").upper() == "US_STANDARD"
        ):
            # An authenticated KIS query proves broker account/date/order,
            # NOT today's local portfolio/cycle ownership of a historical
            # order. Never silently bind legacy replay to the active epoch.
            original_meta = submitted.get("meta") if isinstance(
                submitted.get("meta"), dict,
            ) else {}
            try:
                from trader.account_state import get_account_key, resolve_env_name
                from trader.us.db.repos import _get_engine_or_none, _active_us_epoch
                from trader.us.execution.recovery_identity import (
                    USRecoveryIdentityError, USRecoveryScope,
                    current_us_portfolio_epoch, assert_recovery_scope,
                )
                env = resolve_env_name()
                account_key = get_account_key(env=env)
                account_hash = hashlib.sha256(account_key.encode("utf-8")).hexdigest()
                engine = _get_engine_or_none()
                if engine is None:
                    raise USRecoveryIdentityError("REPLAY_DATABASE_UNAVAILABLE")
                with engine.connect() as scope_conn:
                    active_epoch = str(_active_us_epoch(scope_conn, required=True) or "")
                    active_portfolio = current_us_portfolio_epoch(
                        scope_conn, env=env, account_key=account_key,
                        trading_epoch_id=active_epoch,
                        strategy_owner="US_STANDARD",
                    )
                actual_cycle = str(
                    submitted.get("position_cycle_id")
                    or original_meta.get("position_cycle_id") or ""
                )
                if not actual_cycle:
                    raise USRecoveryIdentityError("POSITION_CYCLE_UNVERIFIED")
                current_scope = USRecoveryScope(
                    env=env, account_id=account_hash,
                    trading_epoch_id=active_epoch,
                    portfolio_epoch_id=active_portfolio,
                    position_cycle_id=actual_cycle,
                    strategy_owner="US_STANDARD",
                ).as_dict()
                current_scope["broker_account_hash"] = current_scope.pop("account_id")
                current_scope["position_lifecycle_id"] = actual_cycle
                assert_recovery_scope(
                    submitted, current_scope,
                    original_meta=original_meta,
                )
            except Exception as exc:
                counts["identity_mismatch_count"] += 1
                counts["broker_unknown_count"] += 1
                unresolved_symbol_sides.append([
                    str(submitted.get("symbol") or "").upper(),
                    str(submitted.get("side") or "").upper(),
                ])
                # The immutable scope fence is not permission to suppress the
                # original-day broker GET. A historical ACKed TP with exact
                # durable claim+submit+ACK may acquire read-only evidence while
                # remaining fully fenced; never bind today's cycle or replay
                # the order against incomplete local ownership.
                if active_claim_date_scope == "historical" and key not in conflicting_client_keys:
                    from trader.us.execution.historical_ack_preview import preview_historical_ack
                    try:
                        claim = active_claim_by_attempt.get((key, active_attempt)) or {}
                        observation = preview_historical_ack(
                            claim, submitted, order_events, today=trade_date,
                            snapshot_reader=getattr(provider, "get_original_day_order_snapshot", None),
                            cache=original_ack_snapshots_by_day, budget_available=budget_available,
                        )
                    except Exception:
                        observation = {"symbol": str(submitted.get("symbol") or "").upper(),
                                       "reason": "HISTORICAL_ACK_PREVIEW_UNAVAILABLE",
                                       "settlement_authorized": False, "retry_authorized": False}
                    if observation is not None:
                        historical_ack_observations.append(observation)
                        logger.info("[US_ORDER_JOURNAL][HISTORICAL_ACK_PREVIEW] evidence=%s", observation)
                        if historical_ack_boundary_phase is not None:
                            historical_ack_boundary_contexts.append((observation, claim, submitted, order_events))
                logger.error(
                    "[US_ORDER_JOURNAL][ORIGINAL_SCOPE_UNVERIFIED] symbol=%s "
                    "side=%s type=%s action=KEEP_CLAIM_FENCED_NO_REBIND",
                    submitted.get("symbol"), submitted.get("side"),
                    type(exc).__name__,
                )
                continue
        if not budget_available():
            # Keep the durable fence and expose every deferred identity. No
            # fabricated cancellation/fill/terminal state and no journal churn.
            counts["deferred_count"] += 1
            counts["broker_unknown_count"] += 1
            unresolved_symbol_sides.append([str(latest.get("symbol") or "").upper(),
                                            str(latest.get("side") or "").upper()])
            continue
        if key in conflicting_client_keys:
            # The broker may have filled an older attempt after the newer
            # submit. Never rewrite the one-key DB row with either order no.
            # Store observed broker evidence per attempt, keep fencing, and
            # allow the independent fill-ingestion path to attribute it.
            broker_nos = sorted(by_client_key.get(key) or ())
            if key not in collision_keys_recorded:
                collision_keys_recorded.add(key)
                # The ACTIVE attempt is only one member of the collision.
                # Persist *every* known historical attempt's independent
                # broker order evidence, even when production replays active
                # claims only. None of this writes us_orders or clears claims.
                for (history_key, history_attempt), historical in evidence_grouped.items():
                    if history_key != key:
                        continue
                    historical_submit = next(
                        (event for event in reversed(historical)
                         if event.get("event_type") == "BROKER_SUBMIT_STARTED"), None)
                    if historical_submit is None:
                        continue
                    historical_ack = next(
                        (event for event in reversed(historical)
                         if event.get("event_type") in {"BROKER_ACK_RECEIVED", "BROKER_ACK_RECOVERED"}
                         and event.get("broker_order_no")), None)
                    original_no = str((historical_ack or {}).get("broker_order_no") or "")
                    if not original_no:
                        continue
                    source_day = str(historical_submit.get("trade_date") or trade_date)
                    rows = orders_for_trade_date(source_day) if provider else None
                    lookup_scope = source_scope_by_trade_date.get(source_day) or {}
                    scope_verified = (
                        lookup_scope.get("verified") is True
                        and lookup_scope.get("source") == "kis_authenticated_order_book"
                        and str(lookup_scope.get("query_trade_date") or "").replace("-", "")
                            == source_day.replace("-", "")
                        and str(lookup_scope.get("market") or "").upper() == "US"
                        and bool(lookup_scope.get("account_id"))
                    )
                    if not scope_verified:
                        continue
                    for row in (rows or []):
                        symbol = str(historical_submit.get("symbol") or "").upper()
                        side = str(historical_submit.get("side") or "").upper()
                        requested = int(historical_submit.get("qty") or 0)
                        if not (_replay_order_row_matches(
                                row, order_no=original_no,
                                symbol=symbol, side=side, requested_qty=requested,
                                source_trade_date=source_day,
                                journal_event=historical_submit,
                                lookup_context=lookup_scope,
                            ) and not _replay_detail_identity_conflicts(
                                row, order_no=original_no,
                                symbol=symbol, side=side, requested_qty=requested,
                                source_trade_date=source_day,
                                journal_event=historical_submit,
                                lookup_context=lookup_scope,
                            )):
                            continue
                        evidence_scope = {
                            "source_trade_date": source_day,
                            "market": "US",
                            "provider_source": "kis_authenticated_order_book",
                            "verified": True,
                            "account_id": str(lookup_scope["account_id"]),
                            "account_product_code": str(lookup_scope.get("account_product_code") or ""),
                            "env": str(lookup_scope.get("env") or ""),
                        }
                        append_order_event(
                            "JOURNAL_REPLAY_MULTI_ATTEMPT_BROKER_EVIDENCE",
                            historical_submit,
                            broker_order_no=original_no,
                            broker_status=str(row.get("status") or "UNKNOWN"),
                            raw_response={
                                "cumulative_filled_qty": row.get("filled_qty"),
                                "broker_remaining_qty": row.get("remaining_qty", row.get("broker_open_qty")),
                                "broker_avg_price": row.get("avg_price", row.get("avg_price_usd")),
                                "broker_observed_at": (row.get("observed_at") or row.get("updated_at")
                                                       or row.get("order_timestamp") or row.get("order_time")),
                                "broker_requested_qty": row.get("requested_qty"),
                                "broker_lookup_scope": evidence_scope,
                            },
                        )
            counts["broker_unknown_count"] += 1
            unresolved_symbol_sides.append([str(latest.get("symbol") or "").upper(),
                                            str(latest.get("side") or "").upper()])
            append_order_event(
                "JOURNAL_REPLAY_UNRESOLVED", latest,
                broker_status="MULTIPLE_BROKER_ORDERS_SAME_CLIENT_KEY",
                raw_response={"broker_order_numbers": broker_nos,
                              "reason": "us_orders_one_key_identity_collision"},
            )
            continue
        event_trade_date = str(latest.get("trade_date") or trade_date)
        event_orders = orders_for_trade_date(event_trade_date) if provider is not None else None
        append_order_event("JOURNAL_REPLAY_STARTED", latest)
        ack = next((e for e in reversed(order_events) if e.get("event_type") in {"BROKER_ACK_RECEIVED", "BROKER_ACK_RECOVERED"}), None)
        symbol, side, requested = str(latest.get("symbol") or "").upper(), str(latest.get("side") or "").upper(), int(latest.get("qty") or 0)
        if not ack or not str(ack.get("broker_order_no") or ""):
            match = match_ambiguous_submit_to_broker_order(
                trade_date=event_trade_date, symbol=symbol, side=side, requested_qty=requested,
                limit_price=float(latest.get("limit_price") or 0),
                submitted_at_utc=str(latest.get("submitted_at_utc") or latest.get("timestamp") or ""),
                exchange=str(latest.get("exchange") or ""), broker_rows=event_orders or [])
            if match.get("status") != "MATCHED":
                counts["broker_unknown_count"] += 1; unresolved_symbol_sides.append([symbol, side])
                append_order_event("JOURNAL_REPLAY_UNRESOLVED", latest, broker_status=str(match.get("status")), raw_response={"candidate_count": len(match.get("matches") or [])}); continue
            matched = match["match"]
            recovered_no = str(matched.get("raw_order_no") or matched.get("order_no") or matched.get("odno") or "")
            ack = append_order_event("BROKER_ACK_RECOVERED", latest, broker_order_no=recovered_no,
                                     broker_status=str(matched.get("status") or "ACK"), raw_response=matched)
        order_no = str(ack["broker_order_no"])
        try:
            recovered_meta = {**dict(ack.get("meta") or {}),
                "session": ack.get("session"), "session_run_id": ack.get("session_run_id"),
                "session_generation": ack.get("session_generation"), "tick_id": ack.get("tick_id"),
                "prep_run_id": ack.get("prep_run_id"), "submit_attempt_id": ack.get("submit_attempt_id"),
                "position_lifecycle_id": ack.get("position_lifecycle_id") or (ack.get("meta") or {}).get("position_lifecycle_id")}
            if save_order_ack({"client_order_key": key,"symbol": symbol,"exchange": ack.get("exchange"),"side": side,
                "qty_requested": requested,"qty_filled": 0,"order_no": order_no,"status": "ACK",
                "meta": recovered_meta}, trade_date=event_trade_date):
                counts["db_ack_restored_count"] += 1
                append_order_event("JOURNAL_REPLAY_DB_ACK_RESTORED", ack, broker_order_no=order_no, broker_status="JOURNAL_ACK_DB_RESTORED")
            broker_fill = None
            if provider is not None:
                # A fresh account-scoped order book was already fetched for
                # this source trade date in THIS invocation. Match the exact
                # broker order/symbol/side here instead of causing another
                # full KIS CCNL REST request per unresolved action. Reject
                # quarantined/quantity-regressing observations; do not cache
                # across ticks or generations.
                if isinstance(event_orders, list):
                    matches = [
                        row for row in event_orders
                        if _replay_order_row_matches(
                            row, order_no=order_no, symbol=symbol, side=side,
                            requested_qty=requested, source_trade_date=event_trade_date,
                            journal_event=latest,
                            lookup_context=source_scope_by_trade_date.get(event_trade_date),
                        )
                    ]
                    if matches:
                        def _fill_obs_time(row):
                            return str(
                                row.get("observed_at") or row.get("updated_at")
                                or row.get("order_timestamp") or row.get("order_time") or ""
                            )
                        best = max(
                            matches,
                            key=lambda row: (int(row.get("filled_qty") or 0), _fill_obs_time(row)),
                        )
                        conflict = any(
                            _fill_obs_time(row) > _fill_obs_time(best)
                            and int(row.get("filled_qty") or 0) < int(best.get("filled_qty") or 0)
                            for row in matches
                        )
                        broker_fill = dict(best)
                        broker_fill["filled_qty"] = int(best.get("filled_qty") or 0)
                        broker_fill["status"] = (
                            "EVIDENCE_QUANTITY_REGRESSION" if conflict
                            else str(best.get("status") or "OK")
                        )
                if broker_fill is None:
                    detail = getattr(provider, "get_fills_by_order_no", None)
                    if callable(detail) and budget_available():
                        try:
                            broker_fill = detail(order_no=order_no, symbol=symbol, trade_date=event_trade_date)
                        except TypeError as exc:
                            counts["failed_count"] += 1
                            unresolved_symbol_sides.append([symbol, side])
                            append_order_event("JOURNAL_REPLAY_FAILED", ack, broker_order_no=order_no, broker_status="PROVIDER_CONTRACT_ERROR", raw_response={"error": str(exc)})
                            continue
                # Direct per-order broker lookup is allowed only if no returned
                # explicit identity contradicts the durable submitted action.
                # Missing fields remain the KIS API call's scoped contract;
                # conflicting fields are NEVER silently accepted as a fallback.
                if (isinstance(broker_fill, dict)
                        and _replay_detail_identity_conflicts(
                            broker_fill, order_no=order_no, symbol=symbol,
                            side=side, requested_qty=requested,
                            source_trade_date=event_trade_date,
                            journal_event=latest,
                            lookup_context=source_scope_by_trade_date.get(event_trade_date),
                        )):
                    broker_fill = {"status": "EVIDENCE_IDENTITY_CONFLICT",
                                   "symbol": symbol, "side": side}
                # The fresh, identity-checked order row/detail is already the
                # broker observation. Fetch a source-day fill list only if
                # neither source supplied an observation. Never skip this
                # fallback merely because the order book was reachable.
                if not broker_fill:
                    event_fills = fills_for_trade_date(event_trade_date)
                else:
                    event_fills = None
                if not broker_fill and isinstance(event_fills, list):
                    matched = [f for f in event_fills if normalize_us_order_no(f.get("order_no")) == normalize_us_order_no(order_no) and str(f.get("symbol") or symbol).upper() == symbol and str(f.get("side") or side).upper() == side and not _replay_detail_identity_conflicts(
                        f, order_no=order_no, symbol=symbol, side=side,
                        requested_qty=requested, source_trade_date=event_trade_date,
                        journal_event=latest,
                        lookup_context=source_scope_by_trade_date.get(event_trade_date),
                    )]
                    if matched:
                        def _cum(row):
                            return int(row.get("cumulative_filled_qty") or row.get("filled_qty") or row.get("qty") or 0)
                        def _obs(row):
                            return str(row.get("observed_at") or row.get("updated_at") or row.get("filled_at") or "")
                        best = max(matched, key=lambda row: (_cum(row), _obs(row)))
                        later_regression = any(_obs(row) > _obs(best) and _cum(row) < _cum(best) for row in matched)
                        broker_fill = {"filled_qty": _cum(best), "cumulative_filled_qty": _cum(best),
                                       "avg_price": float(best.get("avg_price") or best.get("price") or best.get("price_usd") or 0),
                                       "symbol": best.get("symbol"), "side": best.get("side"),
                                       "status": "EVIDENCE_QUANTITY_REGRESSION" if later_regression else best.get("status")}
            broker_fill_status = str(
                (broker_fill or {}).get("evidence_status")
                or (broker_fill or {}).get("status")
                or "OK"
            ).upper()
            if broker_fill_status == "EVIDENCE_IDENTITY_CONFLICT":
                counts["identity_mismatch_count"] += 1
                unresolved_symbol_sides.append([symbol, side])
                append_order_event("JOURNAL_REPLAY_FAILED", ack,
                                   broker_order_no=order_no,
                                   broker_status=broker_fill_status,
                                   raw_response=broker_fill)
                continue
            if broker_fill_status in {
                "EVIDENCE_QUANTITY_REGRESSION",
                "EVIDENCE_IDENTITY_CONFLICT",
                "EVIDENCE_QUANTITY_CONFLICT",
                "EVIDENCE_QUANTITY_OVERFLOW",
                "FILL_ACCOUNTING_INVARIANT_FAILED",
                "CONTRACT_ERROR",
                "RECONCILE_UPDATE_FAILED",
            }:
                counts["failed_count"] += 1
                unresolved_symbol_sides.append([symbol, side])
                append_order_event(
                    "JOURNAL_REPLAY_FAILED",
                    ack,
                    broker_order_no=order_no,
                    broker_status=broker_fill_status,
                    raw_response=broker_fill,
                )
                continue
            if broker_fill and int(broker_fill.get("filled_qty") or 0) > 0:
                if str(broker_fill.get("symbol") or symbol).upper()!=symbol or str(broker_fill.get("side") or side).upper()!=side:
                    counts["identity_mismatch_count"] += 1; unresolved_symbol_sides.append([symbol,side]); continue
                cumulative=int(broker_fill["filled_qty"])
                fill_price = float(broker_fill.get("avg_price") or broker_fill.get("avg_price_usd") or 0)
                result = apply_broker_order_observation(
                    trade_date=event_trade_date,
                    client_order_key=key,
                    raw_order_no=order_no,
                    canonical_order_no=normalize_us_order_no(order_no),
                    symbol=symbol,
                    side=side,
                    requested_qty=requested,
                    filled_qty=cumulative,
                    # Open broker quantity is zero after a partial cancel;
                    # the semantic target still has requested-cumulative left.
                    remaining_qty=max(0, requested - cumulative),
                    broker_status=(
                        str(broker_fill.get("status") or "").upper().replace("CANCELED", "CANCELLED")
                        if str(broker_fill.get("status") or "").upper() in
                        {"CANCELLED", "CANCELED", "EXPIRED", "REJECTED"}
                        else "FILLED" if cumulative >= requested else "PARTIALLY_FILLED"
                    ),
                    evidence_type="KIS_ORDER_CUMULATIVE_ACTUAL",
                    observed_at=broker_fill.get("observed_at"),
                    raw_row={**broker_fill, "requested_qty": requested, "avg_price": fill_price},
                )
                if result.get("status") == "EVIDENCE_QUANTITY_CONFLICT":
                    counts["identity_mismatch_count"] += 1; unresolved_symbol_sides.append([symbol,side])
                    append_order_event("JOURNAL_REPLAY_FAILED", ack, broker_order_no=order_no, broker_status="EVIDENCE_QUANTITY_CONFLICT", raw_response=result)
                    continue
                if result.get("status") != "OK": raise RuntimeError(result.get("status"))
                if result.get("observation_ignored") or result.get("requires_reconcile"):
                    counts["failed_count"] += 1
                    unresolved_symbol_sides.append([symbol, side])
                    append_order_event(
                        "JOURNAL_REPLAY_FAILED",
                        ack,
                        broker_order_no=order_no,
                        broker_status=str(result.get("observation_ignored") or "EXECUTION_STATE_NOT_RECONCILED"),
                        raw_response=result,
                    )
                    continue
                bucket="broker_full_fill_count" if cumulative>=requested else "broker_partial_fill_count"; counts[bucket]+=1
                append_order_event("JOURNAL_REPLAY_FILL_CONFIRMED",ack,broker_order_no=order_no,
                                   broker_status="BROKER_FILL_CONFIRMED" if cumulative>=requested else "BROKER_PARTIAL_FILL_CONFIRMED")
                append_order_event("ORDER_FILLED" if cumulative>=requested else "ORDER_PARTIALLY_FILLED", ack,
                    broker_order_no=order_no, broker_status="FILLED" if cumulative>=requested else "PARTIALLY_FILLED",
                    raw_response={"cumulative_filled_qty": cumulative, "fill_price": fill_price,
                                  "execution_timestamp": broker_fill.get("execution_timestamp") or broker_fill.get("observed_at"),
                                  "broker_execution_id": broker_fill.get("broker_execution_id"), "fees": broker_fill.get("fees")})
            else:
                broker_order = next((o for o in (event_orders or []) if _replay_order_row_matches(
                    o, order_no=order_no, symbol=symbol, side=side,
                    requested_qty=requested, source_trade_date=event_trade_date,
                    journal_event=latest,
                    lookup_context=source_scope_by_trade_date.get(event_trade_date),
                )), None)
                # A scoped per-order response is also broker evidence. Do not
                # lose a verified zero-fill cancellation/rejection merely
                # because the historical list endpoint omitted that order.
                if broker_order is None and isinstance(broker_fill, dict) and broker_fill_status in {
                    "ACK", "OPEN", "REJECTED", "CANCELLED", "CANCELED", "EXPIRED"
                }:
                    broker_order = broker_fill
                if broker_order:
                    broker_symbol=str(broker_order.get("symbol") or broker_order.get("pdno") or symbol).upper()
                    broker_side=str(broker_order.get("side") or side).upper()
                    if broker_symbol!=symbol or broker_side!=side:
                        counts["identity_mismatch_count"]+=1; unresolved_symbol_sides.append([symbol,side])
                    else:
                        observed_status = str(broker_order.get("status") or "ACK").upper()
                        result = apply_broker_order_observation(trade_date=event_trade_date, client_order_key=key,
                            raw_order_no=str(broker_order.get("raw_order_no") or broker_order.get("order_no") or order_no),
                            canonical_order_no=normalize_us_order_no(broker_order.get("order_no") or order_no),
                            symbol=symbol, side=side, requested_qty=requested,
                            filled_qty=broker_order.get("filled_qty"),
                            remaining_qty=(None if broker_order.get("filled_qty") is None
                                           else max(0, requested - int(broker_order["filled_qty"]))),
                            broker_status=observed_status, evidence_type="KIS_ORDER_STATUS_ACTUAL",
                            observed_at=broker_order.get("observed_at"), raw_row=broker_order)
                        if result.get("status") != "OK": raise RuntimeError(result.get("status"))
                        if result.get("requires_reconcile") or result.get("observation_ignored"):
                            counts["broker_unknown_count"] += 1
                            unresolved_symbol_sides.append([symbol, side])
                            append_order_event(
                                "JOURNAL_REPLAY_UNRESOLVED",
                                ack,
                                broker_order_no=order_no,
                                broker_status=str(result.get("filled_quantity_status") or observed_status),
                                raw_response=result,
                            )
                            continue
                        if observed_status in {"REJECTED","REJECT","CANCELLED","CANCELED","EXPIRED"}: counts["broker_rejected_count"]+=1
                        else: counts["broker_unfilled_ack_count"]+=1
                else:
                    pre_qty_raw = latest.get("pre_order_position_qty")
                    if pre_qty_raw is None:
                        pre_qty_raw = latest.get("pre_qty")
                    if pre_qty_raw is None and isinstance(latest.get("meta"), dict):
                        pre_qty_raw = latest["meta"].get("pre_order_position_qty")
                    post_pos = position_from_authoritative_balance(symbol)
                    post_qty_raw = (post_pos or {}).get("qty") or (post_pos or {}).get("holding_qty") or (post_pos or {}).get("ovrs_cblc_qty")
                    if pre_qty_raw is not None and post_qty_raw is not None and requested > 0:
                        try:
                            pre_qty = int(float(pre_qty_raw)); post_qty = int(float(post_qty_raw))
                            delta = (pre_qty - post_qty) if side == "SELL" else (post_qty - pre_qty)
                        except Exception:
                            delta = 0
                        if delta > 0:
                            if require_broker_proof_for_balance_estimate(latest):
                                # Never infer a KIS fill from a holdings delta.
                                # Historical claim remains in-flight, preventing
                                # a replacement order while evidence is missing.
                                counts["broker_unknown_count"] += 1
                                unresolved_symbol_sides.append([symbol, side])
                                logger.warning(
                                    "[US_JOURNAL][BALANCE_ESTIMATE_PENDING_BROKER] "
                                    "symbol=%s side=%s source_trade_date=%s "
                                    "action=KEEP_ORIGINAL_ATTEMPT_FENCED",
                                    symbol, side, event_trade_date,
                                )
                                continue
                            cumulative = min(delta, requested)
                            result=mark_order_filled_by_reconcile(order_no=order_no,client_order_key=key,symbol=symbol,side=side,
                                filled_qty=cumulative,requested_qty=requested,cumulative_filled_qty=cumulative,
                                avg_price_usd=float(latest.get("limit_price") or latest.get("price") or 0),source="journal_replay_balance_delta",
                                evidence_type="BALANCE_DELTA_SYNTHETIC",trade_date=event_trade_date,meta={"journal_replay":True})
                            if result.get("status") != "OK": raise RuntimeError(result.get("status"))
                            # Accounting estimate is not execution proof and
                            # cannot clean a durable execution fence.
                            counts["balance_estimate_count"] += 1
                            counts["broker_unknown_count"] += 1
                            unresolved_symbol_sides.append([symbol, side])
                            append_order_event("JOURNAL_REPLAY_BALANCE_ESTIMATE",ack,broker_order_no=order_no,
                                               broker_status="BALANCE_ESTIMATE_PENDING_BROKER")
                        else:
                            counts["broker_unknown_count"]+=1; unresolved_symbol_sides.append([symbol,side])
                    else:
                        counts["broker_unknown_count"]+=1; unresolved_symbol_sides.append([symbol,side])
        except Exception as exc:
            # Journal stores only the hash of raw error payloads. Emit a
            # credential-free diagnostic so Stage4 recovery failures can be
            # isolated by error TYPE, symbol/side/source-date, not guessed
            # from a generic BROKER_RECOVERY_NOT_VERIFIED. Keep the claim.
            logger.error(
                "[US_JOURNAL][REPLAY_FAILED_DETAIL] symbol=%s side=%s "
                "source_trade_date=%s error_type=%s action=KEEP_CLAIM_FENCED",
                symbol, side, event_trade_date, type(exc).__name__,
            )
            counts["failed_count"]+=1; unresolved_symbol_sides.append([symbol,side])
            append_order_event("JOURNAL_REPLAY_FAILED",latest,raw_response={"error":str(exc)})
    # Supplemental custody/BUY diagnostics may use only the *remaining* old
    # claim replay budget, after every existing replay candidate was handled.
    # Neither a native observation nor a quantity match clears the original
    # identity fence. This cache lives only within one boundary replay.
    if historical_ack_boundary_contexts:
        from trader.us.execution.historical_ack_boundary_evidence import collect_boundary_evidence
        custody_cache = {}
        for obs, claim, submitted, attempt_events in historical_ack_boundary_contexts:
            evidence = collect_boundary_evidence(
                observation=obs, claim=claim, submitted=submitted, events=attempt_events,
                today=trade_date, provider=provider, snapshots_by_day=original_ack_snapshots_by_day,
                custody_cache=custody_cache, deadline=deadline_monotonic,
            )
            obs["boundary_evidence"] = evidence
            logger.info("[US_ORDER_JOURNAL][HISTORICAL_ACK_BOUNDARY_EVIDENCE] "
                        "phase=%s symbol=%s evidence=%s", historical_ack_boundary_phase,
                        obs.get("symbol"), evidence)
    confirmed=sum(counts[k] for k in ("broker_full_fill_count","broker_partial_fill_count","broker_unfilled_ack_count","broker_rejected_count"))
    unresolved=counts["broker_unknown_count"]+counts["identity_mismatch_count"]+counts["failed_count"]
    status="ERROR" if counts["failed_count"] else "UNRESOLVED" if unresolved or (counts["db_ack_restored_count"] and not confirmed) else "OK"
    return {"status":status,**counts,"restored_ack_count":counts["db_ack_restored_count"],
            "filled_count":counts["broker_full_fill_count"]+counts["broker_partial_fill_count"],
            "broker_confirmed_count":confirmed,"unresolved_count":unresolved,
            "unresolved_symbol_sides":unresolved_symbol_sides,"events_scanned":len(events),
            "balance_fetched":balance is not None,
            "historical_ack_observations": historical_ack_observations}


def report_historical_order_recovery(*, provider: Any, trade_date: str, phase: str) -> dict:
    """Attempt old claims once at a session boundary and report unresolved debt."""
    from trader.us.execution.tp_retry_boundary import repair_tp_retries_at_boundary
    tp_retry = repair_tp_retries_at_boundary(trade_date=trade_date, phase=phase)
    try:
        deadline = time.monotonic() + 10.0
        fork = getattr(provider, "fork_for_stage", None)
        result = replay_order_journal(
            trade_date,
            provider=fork(stage_deadline=deadline) if callable(fork) else provider,
            include_active_claims=True,
            active_claims_only=True,
            active_claim_date_scope="historical",
            deadline_monotonic=deadline,
            historical_ack_boundary_phase=phase if phase in {"AM_START", "CLOSE"} else None,
        )
    except Exception as exc:
        result = {"status": "ERROR", "unresolved_count": 1, "error": type(exc).__name__}
    result["tp_retry_boundary"] = tp_retry
    from trader.us.execution.historical_tp_resolution import resolve_historical_tp_at_boundary
    result["historical_tp_resolution"] = resolve_historical_tp_at_boundary(
        provider=provider, trade_date=trade_date, phase=phase,
    )
    _tp_resolution = result["historical_tp_resolution"]
    result["historical_tp_unresolved_count"] = len(_tp_resolution.get("unresolved") or []) + int(
        _tp_resolution.get("status") == "UNAVAILABLE")
    unresolved = (
        result.get("status") not in {"OK", "RECOVERED", "NO_ACTIVE_CLAIMS"}
        or bool(result.get("unresolved_count")) or bool(result["historical_tp_unresolved_count"])
    )
    logger.log(
        logging.WARNING if unresolved else logging.INFO,
        "[US_ORDER_JOURNAL][HISTORICAL_RECOVERY] phase=%s trade_date=%s "
        "status=%s replay_status=%s unresolved_count=%s action=%s",
        phase, trade_date, "RECOVERY_UNRESOLVED" if unresolved else "OK",
        result.get("status"), result.get("unresolved_count"),
        "KEEP_ORDER_FENCES_AND_CONTINUE" if unresolved else "CONTINUE",
    )
    return result
