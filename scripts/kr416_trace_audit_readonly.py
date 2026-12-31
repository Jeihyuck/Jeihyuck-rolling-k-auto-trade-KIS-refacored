"""KR416 exact BUY intent -> DB ACK/fill readonly evidence audit.

Never calls KIS trading API or creates/retries orders. DB fill evidence cannot
replace the original KIS executed-order inquiry; OPERATION PASS requires both.
Usage: python scripts/kr416_trace_audit_readonly.py --trade-date YYYY-MM-DD
"""
from __future__ import annotations

import argparse
from datetime import date, datetime, time, timedelta
import json
from typing import Any

from sqlalchemy import text

from trader.account_state import get_account_key
from trader.db import make_engine
from trader.kr.opening_bar_contract import KST


def _json_object(value: Any) -> dict:
    if isinstance(value, dict):
        return value
    try:
        parsed = json.loads(value or "")
        return parsed if isinstance(parsed, dict) else {}
    except (ValueError, TypeError):
        return {}


def classify_db_lifecycle(order: dict, fills: list[dict]) -> dict:
    """Exact three-key identity; no status-only or symbol-only fill inference."""
    identity = {
        "order_id": str(order.get("order_id") or ""),
        "client_order_key": str(order.get("client_order_key") or ""),
        "kis_odno": str(order.get("kis_odno") or ""),
        "code": str(order.get("code") or ""),
    }
    payload = _json_object(order.get("request_json"))
    ready = payload.get("kr416_canonical_ready")
    hint = ready if ready is not None else payload.get("kr416_wake_hint")
    if not isinstance(hint, dict) or hint.get("is_order_authorization") is not False:
        return {**identity, "status": "NO_NATIVE_MINUTE_TRACE",
                "broker_original_verified": False}
    if (hint.get("code") != identity["code"].removeprefix("A").zfill(6)
            or (ready is None and hint.get("link_type") != "WAKE_HINT_NOT_CAUSAL_PROOF")
            or (ready is not None and (
                ready.get("version") != "kr416_canonical_ready_v1"
                or ready.get("state") != "READY"
                or ready.get("source") != "CANONICAL_PRE_SUBMIT"))):
        return {**identity, "status": "TRACE_IDENTITY_CONFLICT",
                "broker_original_verified": False}
    exact = []
    conflicts = 0
    for fill in fills:
        if (str(fill.get("order_id") or "") != identity["order_id"]
                or str(fill.get("code") or "") != identity["code"]
                or str(fill.get("side") or "").upper() != "BUY"
                or str(fill.get("kis_odno") or "") != identity["kis_odno"]):
            conflicts += 1
            continue
        exact.append(fill)
    qty = 0
    invalid_qty = False
    try:
        requested = int(order.get("qty") or 0)
    except (ValueError, TypeError, OverflowError):
        requested = 0
    for row in exact:
        try:
            fill_qty = int(row.get("qty") or 0)
            if fill_qty <= 0:
                invalid_qty = True
            else:
                qty += fill_qty
        except (ValueError, TypeError, OverflowError):
            invalid_qty = True
    status = str(order.get("status") or "").upper()
    if (conflicts or invalid_qty or requested <= 0
            or not identity["order_id"] or not identity["client_order_key"]
            or str(order.get("side") or "").upper() != "BUY"
            or (status == "FILLED" and qty != requested)
            or qty > requested):
        state = "IMPLEMENTATION_EVIDENCE_MISMATCH"
    elif not identity["kis_odno"]:
        state = "BROKER_ACK_UNVERIFIED"
    elif qty == requested:
        state = "DB_FILLED_BROKER_ORIGINAL_UNVERIFIED"
    elif qty > 0:
        state = "DB_PARTIAL_FILL_BROKER_ORIGINAL_UNVERIFIED"
    elif status in {"ACKED", "ACCEPTED", "SUBMITTED", "OPEN", "PARTIAL",
                    "PARTIAL_FILLED", "UNRESOLVED_ACK"}:
        state = "ACK_PENDING_FILL"
    else:
        state = "NO_MATCHING_FILL"
    from trader.kr.minute_order_trace import elapsed_evidence_ms
    wake = payload.get("kr416_wake_hint")
    capture = None
    if (isinstance(wake, dict) and wake.get("is_order_authorization") is False
            and wake.get("code") == identity["code"].removeprefix("A").zfill(6)
            and wake.get("trade_date") == hint.get("trade_date")
            and wake.get("bar_ts") == hint.get("bar_ts")
            and wake.get("link_type") == "WAKE_HINT_NOT_CAUSAL_PROOF"):
        capture = wake.get("captured_at")
    return {
        **identity, "bar_ts": hint.get("bar_ts"), "tier": hint.get("tier"),
        "trade_date": hint.get("trade_date"),
        "trace_source": "CANONICAL_PRE_SUBMIT" if ready is not None else "WAKE_HINT",
        "decision_at": hint.get("decision_at"),
        "capture_to_db_intent_ms": elapsed_evidence_ms(capture, order.get("created_at")),
        "capture_to_db_ack_ms": elapsed_evidence_ms(capture, order.get("acked_at")),
        "decision_to_db_intent_ms": elapsed_evidence_ms(hint.get("decision_at"), order.get("created_at")),
        "latency_basis": "EXACT_SYMBOL_AND_BAR_DB_TIMESTAMPS_NOT_CAUSAL_PROOF",
        "status": state, "db_status": status, "ordered_qty": requested,
        "db_filled_qty": qty, "fill_rows": len(exact),
        "conflicting_fill_rows": conflicts,
        "broker_original_verified": False,
    }


def lifecycle_state(record: dict) -> str:
    """Projection from authoritative order/fill evidence, not a second ledger."""
    state = record.get("status")
    if state == "DB_FILLED_BROKER_ORIGINAL_UNVERIFIED" and record.get("broker_original_verified") is True:
        return "FILLED"
    if state in {"DB_FILLED_BROKER_ORIGINAL_UNVERIFIED", "DB_PARTIAL_FILL_BROKER_ORIGINAL_UNVERIFIED",
                 "ACK_PENDING_FILL", "BROKER_ACK_UNVERIFIED"}:
        return "ORDER_PENDING"
    if record.get("db_status") in {"REJECTED", "CANCELLED", "CANCELED", "ERROR"} and state == "NO_MATCHING_FILL":
        return "TERMINAL_NO_FILL"
    return "DATA_WAIT"


def _normalized_broker_no(value: Any) -> str:
    return str(value or "").strip().lstrip("0") or "0"


def verify_original_kis_record(record: dict, original_rows: list[dict]) -> dict:
    """Read-only broker evidence: strict trade date/order no/code/side/quantity.

    This evidence is NOT sufficient for OPERATION PASS by itself; runtime SHA,
    PREP lock, native proof, ordering and exact fill reconciliation also matter.
    """
    full = record.get("status") == "DB_FILLED_BROKER_ORIGINAL_UNVERIFIED"
    partial = record.get("status") == "DB_PARTIAL_FILL_BROKER_ORIGINAL_UNVERIFIED"
    if not (full or partial):
        return {**record, "broker_original_verified": False,
                "broker_partial_verified": False}
    key = _normalized_broker_no(record.get("kis_odno"))
    try:
        expected_date = date.fromisoformat(record["trade_date"])
        bar = datetime.fromisoformat(record["bar_ts"])
        if bar.tzinfo is None or bar.astimezone(KST).date() != expected_date:
            raise ValueError("trace date mismatch")
    except (ValueError, TypeError, KeyError):
        return {**record, "broker_original_verified": False,
                "broker_proof_status": "TRACE_TRADE_DATE_UNVERIFIED"}
    matches = [
        row for row in original_rows
        if isinstance(row, dict)
        and str(row.get("ord_dt") or "") == expected_date.strftime("%Y%m%d")
        and _normalized_broker_no(row.get("odno")) == key
        and str(row.get("pdno") or "").removeprefix("A").zfill(6)
        == str(record.get("code") or "").removeprefix("A").zfill(6)
        and str(row.get("sll_buy_dvsn_cd") or "") == "02"
    ]
    if not matches or key == "0":
        return {**record, "broker_original_verified": False,
                "broker_proof_status": "KIS_ORIGINAL_NOT_MATCHED"}
    try:
        # KIS cumulative quantities are authoritative. Do not sum rows without
        # unique execution IDs: duplicate pages could falsely prove a full fill.
        totals = [int(row["tot_ccld_qty"]) for row in matches]
        if any(value < 0 for value in totals):
            raise ValueError("negative cumulative quantity")
        qty = max(totals)
        requested, recorded = int(record["ordered_qty"]), int(record["db_filled_qty"])
        verified = full and qty == recorded == requested and qty > 0
        partial_verified = partial and 0 < qty == recorded < requested
    except (ValueError, TypeError, KeyError, OverflowError):
        qty = 0
        verified = partial_verified = False
    return {**record, "broker_original_verified": verified,
            "broker_partial_verified": partial_verified,
            "broker_proof_status": (
                "KIS_ORIGINAL_MATCHED" if verified else
                "KIS_ORIGINAL_PARTIAL_MATCHED" if partial_verified else
                "KIS_ORIGINAL_QTY_MISMATCH"),
            "kis_original_filled_qty": qty}


def _practice_scope() -> str:
    scope = get_account_key(env="practice")
    parts = scope.split(":")
    if len(parts) != 3 or parts[0] != "practice" or not all(p.isdigit() for p in parts[1:]):
        raise RuntimeError("KIS_PRACTICE_ACCOUNT_SCOPE_UNVERIFIED")
    return scope


def fetch_kis_original_practice(*, trade_date: date) -> list[dict]:
    """Explicit opt-in; GET only. Reject DIAG stubs, account or paging uncertainty."""
    from trader.kis_wrapper import KisAPI, kis_http_enabled
    if not kis_http_enabled():
        raise RuntimeError("KIS_HTTP_DISABLED_NO_BROKER_EVIDENCE")
    kis = KisAPI(kis_env="practice")
    if str(getattr(kis, "env", "")).lower() != "practice":
        raise RuntimeError("KIS_ENV_NOT_PRACTICE")
    if get_account_key(env="practice", kis=kis) != _practice_scope():
        raise RuntimeError("KIS_ORIGINAL_ACCOUNT_SCOPE_MISMATCH")
    collected = []
    fk = nk = ""
    seen_cursors = set()
    for _ in range(10):
        response = kis.inquire_daily_ccld(
            start_date=trade_date.strftime("%Y%m%d"),
            end_date=trade_date.strftime("%Y%m%d"),
            ctx_area_fk100=fk, ctx_area_nk100=nk,
        )
        if (not isinstance(response, dict)
                or str(response.get("rt_cd")) != "0"
                or response.get("_diag_stub")
                or response.get("_fill_source") == "daily_ccld_fail_open"):
            raise RuntimeError("KIS_ORIGINAL_UNAVAILABLE_OR_STUB")
        rows = response.get("output1")
        if not isinstance(rows, list) or not all(isinstance(x, dict) for x in rows):
            raise RuntimeError("KIS_ORIGINAL_MALFORMED")
        collected.extend(rows)
        next_fk = str(response.get("ctx_area_fk100") or "")
        next_nk = str(response.get("ctx_area_nk100") or "")
        if not next_fk and not next_nk:
            return collected
        cursor = (next_fk, next_nk)
        if cursor in seen_cursors:
            raise RuntimeError("KIS_ORIGINAL_PAGINATION_LOOP")
        seen_cursors.add(cursor)
        fk, nk = cursor
    raise RuntimeError("KIS_ORIGINAL_PAGINATION_INCOMPLETE")


def query_readonly(*, trade_date: date, engine=None) -> dict:
    """Always use a READ ONLY transaction; never update order or position state."""
    account_scope = _practice_scope()
    own_engine = engine is None
    db = engine or make_engine()
    start = datetime.combine(trade_date, time.min, tzinfo=KST)
    end = start + timedelta(days=1)
    try:
        with db.connect() as conn:
            conn.exec_driver_sql("SET TRANSACTION READ ONLY")
            orders = conn.execute(text("""
                SELECT o.order_id, o.client_order_key, o.kis_odno, o.code, o.side, o.strategy,
                       o.status, o.qty, o.request_json, o.trading_epoch_id,
                       o.stage, o.created_at, o.acked_at
                FROM orders o
                JOIN trading_epochs e ON e.trading_epoch_id = o.trading_epoch_id
                    AND e.env = o.env
                WHERE o.env = 'practice' AND e.account_id = :account_scope
                  AND o.created_at >= :start AND o.created_at < :end
                  AND o.side = 'BUY' AND o.strategy = 'pb1_pullback_close'
                ORDER BY o.created_at ASC LIMIT 1001
            """), {"start": start, "end": end, "account_scope": account_scope}).mappings().all()
            if len(orders) > 1000:
                raise RuntimeError("KR416_AUDIT_ORDER_LIMIT_EXCEEDED")
            entries = []
            untraced = []
            for row in orders:
                order = dict(row)
                if str(order.get("stage") or "").upper() in {"PB1-CLOSE", "PB1-ADD"}:
                    continue
                request = _json_object(order.get("request_json"))
                if not any(k in request for k in ("kr416_canonical_ready", "kr416_wake_hint")):
                    untraced.append({"code": str(order.get("code") or ""),
                                     "trading_epoch_id": str(order.get("trading_epoch_id") or "")})
                    continue
                fills = conn.execute(text("""
                    SELECT order_id, kis_odno, code, side, qty, price, filled_at,
                           trading_epoch_id
                    FROM fills WHERE env = 'practice' AND order_id = :oid
                """), {"oid": str(row["order_id"])}).mappings().all()
                record = classify_db_lifecycle(order, list(map(dict, fills)))
                if any(fill.get("trading_epoch_id") != order.get("trading_epoch_id")
                       for fill in fills):
                    record.update(status="IMPLEMENTATION_EVIDENCE_MISMATCH",
                                  broker_original_verified=False)
                if record.get("trade_date") != trade_date.isoformat():
                    record.update(status="TRACE_TRADE_DATE_UNVERIFIED",
                                  broker_original_verified=False)
                entries.append({**record, "lifecycle_state": lifecycle_state(record),
                                "trading_epoch_id": str(order.get("trading_epoch_id") or "")})
        return {"trade_date": trade_date.isoformat(), "env": "practice",
                "read_only": True, "traced_orders": len(entries),
                "broker_original_verified": False,
                "operation_pass": False,
                "untraced_orders": untraced,
                "evidence": entries}
    finally:
        if own_engine:
            db.dispose()


def project_locked_symbols(*, lock: dict, now: datetime, events: list[dict],
                           records: list[dict], untraced: list[dict]) -> list[dict]:
    """Read-only state projection. A collector can never downgrade an order.

    Scope is the verified current PREP epoch and its frozen membership. READY
    evidence is recorded inside the canonical intent; a persisted intent is
    already ORDER_PENDING. A fresh native event alone is only PRICE_WAIT
    (awaiting canonical price/risk evaluation), never permission.
    """
    if lock.get("state") != "PREP_COLLECTION_ACTIVE" or not lock.get("epoch") or now.tzinfo is None:
        return []
    current = now.astimezone(KST).time()
    result = []
    for tier in ("hot", "warm"):
        for code in lock.get(tier, []):
            matching = [r for r in records if r.get("code") == code
                        and r.get("trading_epoch_id") == lock["epoch"]]
            unknown = any(r.get("code") == code and r.get("trading_epoch_id") == lock["epoch"]
                          for r in untraced)
            states = {lifecycle_state(r) for r in matching}
            if "FILLED" in states:
                state, reason = "FILLED", "EXACT_DB_AND_ORIGINAL_KIS"
            elif "ORDER_PENDING" in states:
                state, reason = "ORDER_PENDING", "DURABLE_ORDER_NOT_FULLY_VERIFIED"
            elif unknown or "DATA_WAIT" in states:
                state, reason = "DATA_WAIT", "ORDER_EVIDENCE_UNVERIFIED"
            elif "TERMINAL_NO_FILL" in states:
                state, reason = "TERMINAL_NO_FILL", "AUTHORITATIVE_TERMINAL_ORDER"
            elif current < time(9, 0):
                state, reason = "LOCKED", "IMMUTABLE_PREP"
            elif current < time(9, 30):
                state, reason = "COLLECTING", "OPENING_WINDOW"
            elif any(e.get("code") == code and e.get("tier") == tier.upper()
                     and e.get("is_order_authorization") is False for e in events):
                state, reason = "PRICE_WAIT", "NATIVE_EVENT_AWAITING_CANONICAL_EVALUATION"
            else:
                state, reason = "DATA_WAIT", "NO_FRESH_VERIFIED_NATIVE_EVENT"
            result.append({"code": code, "tier": tier.upper(), "state": state,
                           "reason": reason, "is_order_authorization": False})
    return result


def session_state_readonly(*, report: dict, trade_date: date) -> dict:
    """Current session only; never backdate a manifest or substitute a later SHA."""
    from trader.kr.entry_priority_queue import load_prep_collection, locked_mode
    from trader.kr.locked_minute_events import read_new_verified_events
    now = datetime.now(KST)
    if now.date() != trade_date or not locked_mode():
        return {"state": "SESSION_SCOPE_UNVERIFIED", "symbols": []}
    scope = _practice_scope()
    lock = load_prep_collection(date=trade_date.isoformat(), account_scope=scope,
                                now=now, verify_active_epoch=True)
    if not lock:
        return {"state": "PREP_LOCK_UNVERIFIED", "symbols": []}
    events = read_new_verified_events(date=trade_date.isoformat(), account_scope=scope,
                                      now=now, seen={})
    return {"state": "READONLY_SESSION_SNAPSHOT", "observed_at": now.isoformat(),
            "universe_hash": lock["universe_hash"],
            "symbols": project_locked_symbols(lock=lock, now=now, events=events,
                                                records=report["evidence"],
                                                untraced=report["untraced_orders"])}


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--trade-date", type=date.fromisoformat, required=True)
    parser.add_argument("--with-kis", action="store_true",
                        help="Opt in to readonly original KIS practice GET; never POST")
    parser.add_argument("--session-state", action="store_true",
                        help="Add read-only current verified HOT/WARM state projection")
    args = parser.parse_args()
    report = query_readonly(trade_date=args.trade_date)
    if args.with_kis:
        raw = fetch_kis_original_practice(trade_date=args.trade_date)
        verified = [verify_original_kis_record(row, raw) for row in report["evidence"]]
        report["evidence"] = [{**row, "lifecycle_state": lifecycle_state(row)}
                              for row in verified]
        report["broker_original_verified"] = bool(report["evidence"]) and all(
            row.get("broker_original_verified") is True
            for row in report["evidence"]
        )
    if args.session_state:
        report["session_state"] = session_state_readonly(report=report, trade_date=args.trade_date)
    print(json.dumps(report, ensure_ascii=False, sort_keys=True, default=str))
    # Zero means the requested evidence check succeeded, never OPERATION PASS.
    if not report["traced_orders"]:
        return 2
    if args.with_kis and not report["broker_original_verified"]:
        return 3
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
