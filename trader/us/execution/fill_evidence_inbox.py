"""P14/P18 durable, practice-only KIS cumulative-fill evidence inbox.

An independent broker *reader* may write immutable evidence to this private
SQLite inbox.  Only the existing authoritative Stage4 PostgreSQL writer may
apply economic state via save_fills_with_result.  Never infer a fill from ACK,
order-time, a local clock or an unknown/synthetic KIS row.
"""
from __future__ import annotations

import hashlib
import json
import os
import sqlite3
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Callable

from trader.us.runtime_paths import _PROJECT_ROOT


def identity_key(*, env: str, account_id: str, epoch_id: str, trade_date: str) -> str:
    if env != "practice" or not account_id or not epoch_id:
        raise ValueError("US_FILL_INBOX_UNVERIFIED_SCOPE")
    date.fromisoformat(trade_date)
    return hashlib.sha256(
        json.dumps([env, account_id, epoch_id, trade_date], separators=(",", ":")).encode()
    ).hexdigest()


def inbox_path(*, env: str, account_id: str, epoch_id: str,
               trade_date: str, base: Path | None = None) -> Path:
    token = identity_key(env=env, account_id=account_id, epoch_id=epoch_id,
                         trade_date=trade_date)
    root = Path(base) if base is not None else _PROJECT_ROOT / "runtime" / "us" / "fill-evidence"
    return root / (trade_date + "-" + token[:24] + ".sqlite3")


def connect_inbox(path: Path) -> sqlite3.Connection:
    path = Path(path)
    path.parent.mkdir(parents=True, mode=0o700, exist_ok=True)
    path.parent.chmod(0o700)
    if path.is_symlink():
        raise ValueError("US_FILL_INBOX_SYMLINK_DENIED")
    db = sqlite3.connect(str(path), timeout=4.0)
    try:
        os.chmod(path, 0o600)
        db.execute("PRAGMA journal_mode=WAL")
        db.execute("PRAGMA synchronous=FULL")
        db.execute("""CREATE TABLE IF NOT EXISTS broker_evidence (
            digest TEXT PRIMARY KEY,
            identity_key TEXT NOT NULL,
            received_at_utc TEXT NOT NULL,
            payload TEXT NOT NULL,
            committed_at_utc TEXT,
            settled_state TEXT NOT NULL DEFAULT 'PENDING'
        )""")
        db.execute("CREATE INDEX IF NOT EXISTS idx_us_fill_inbox_pending ON broker_evidence(settled_state,received_at_utc)")
        db.commit()
        return db
    except Exception:
        db.close()
        raise


def _economic_projection(fills: list[dict]) -> list[str]:
    if not isinstance(fills, list):
        raise ValueError("US_FILL_INBOX_INVALID_BROKER_RESPONSE")
    rows = []
    for fill in fills:
        if not isinstance(fill, dict):
            raise ValueError("US_FILL_INBOX_NONOBJECT_EVIDENCE")
        meta = fill.get("meta") if isinstance(fill.get("meta"), dict) else {}
        if (fill.get("fill_evidence_type") or meta.get("fill_evidence_type")) != "KIS_ORDER_CUMULATIVE_ACTUAL":
            raise ValueError("US_FILL_INBOX_NONAUTHENTIC_EVIDENCE")
        if meta.get("is_synthetic") or meta.get("synthetic"):
            raise ValueError("US_FILL_INBOX_SYNTHETIC_DENIED")
        order = str(fill.get("order_no_norm") or fill.get("order_no") or "").strip()
        symbol = str(fill.get("symbol") or "").strip().upper()
        side = str(fill.get("side") or "").strip().upper()
        try:
            qty = int(fill.get("cumulative_filled_qty") or fill.get("qty") or 0)
            price = float(fill.get("avg_price_usd") or fill.get("price") or 0)
        except (ValueError, TypeError, OverflowError) as exc:
            raise ValueError("US_FILL_INBOX_BAD_QUANTITY_OR_PRICE") from exc
        import math
        if not order or not symbol or side not in {"BUY", "SELL"} or qty <= 0 or not math.isfinite(price) or price <= 0:
            raise ValueError("US_FILL_INBOX_INVALID_ORDER_PROOF")
        rows.append(json.dumps([
            order, symbol, str(fill.get("exchange") or "").strip().upper(),
            side, qty, format(price, ".12g"),
            str(fill.get("order_timestamp_utc") or fill.get("order_timestamp") or ""),
        ], separators=(",", ":")))
    rows.sort()
    return rows


def evidence_digest(fills: list[dict]) -> str:
    # Receipt/observation clock and HTTP response ordering are NOT economic
    # evidence.  Partial/late fills alter cumulative qty and therefore digest.
    stable = _economic_projection(fills)
    return hashlib.sha256(json.dumps(stable, separators=(",", ":")).encode()).hexdigest()


def enqueue_verified_snapshot(
    db: sqlite3.Connection, *, scope_key: str, fills: list[dict],
    received_at_utc: str | None = None,
) -> dict:
    if not isinstance(scope_key, str) or len(scope_key) != 64:
        raise ValueError("US_FILL_INBOX_SCOPE_KEY_INVALID")
    if not fills:
        return {"status": "EMPTY_BROKER_SNAPSHOT", "inserted": 0}
    digest = evidence_digest(fills)
    received_at_utc = received_at_utc or datetime.now(timezone.utc).isoformat()
    parsed = datetime.fromisoformat(received_at_utc.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        raise ValueError("US_FILL_INBOX_RECEIPT_NOT_UTC")
    payload = json.dumps(fills, sort_keys=True, ensure_ascii=True, default=str,
                         allow_nan=False, separators=(",", ":"))
    with db:
        row = db.execute(
            """INSERT OR IGNORE INTO broker_evidence
               (digest,identity_key,received_at_utc,payload,settled_state)
               VALUES (?,?,?,?,'PENDING')""",
            (digest,scope_key,received_at_utc,payload),
        )
    return {"status": "DURABLE_EVIDENCE", "inserted": int(row.rowcount), "digest": digest}


def drain_verified_snapshots(
    db: sqlite3.Connection, *, scope_key: str,
    persist: Callable[[list[dict]], dict], limit: int = 8,
) -> dict:
    """Only Stage4's original economic writer may call this function.

    On any PG/DB/claim failure do not ACK the inbox; replay on next cycle.
    Existing us_fills idempotency and atomic Settlement remain authoritative.
    """
    if not isinstance(scope_key, str) or len(scope_key) != 64:
        raise ValueError("US_FILL_INBOX_SCOPE_KEY_INVALID")
    rows = db.execute(
        """SELECT digest,identity_key,payload,received_at_utc
             FROM broker_evidence WHERE settled_state='PENDING'
             ORDER BY received_at_utc,digest LIMIT ?""",
        (max(1, min(int(limit), 32)),),
    ).fetchall()
    settled = 0
    receipt_commit_ms: list[float] = []
    unknown_receipt = 0
    negative_receipt = 0
    for digest, stored_scope, payload, received in rows:
        if stored_scope != scope_key:
            raise RuntimeError("US_FILL_INBOX_FOREIGN_SCOPE_BLOCKED")
        try:
            fills = json.loads(payload)
            if evidence_digest(fills) != digest:
                raise ValueError("US_FILL_INBOX_EVIDENCE_TAMPERED")
            # Never convert a receipt timestamp into broker execution time.
            # Retain the earliest collector observation for latency reporting.
            for fill in fills:
                meta = fill.get("meta") if isinstance(fill.get("meta"), dict) else {}
                fill["execution_received_at"] = received
                meta["execution_received_at"] = received
                fill["meta"] = meta
            result = persist(fills)
            if not isinstance(result, dict) or str(result.get("status")) != "OK":
                return {"status": "SETTLEMENT_UNVERIFIED", "settled": settled,
                        "remaining": len(rows) - settled,
                        "receipt_to_commit": _inbox_latency(receipt_commit_ms, unknown_receipt,
                                                            negative_receipt)}
            committed = datetime.now(timezone.utc)
            with db:
                db.execute(
                    """UPDATE broker_evidence
                        SET settled_state='COMMITTED',committed_at_utc=?
                        WHERE digest=? AND identity_key=? AND settled_state='PENDING'""",
                    (committed.isoformat(), digest, scope_key),
                )
            try:
                receipt = datetime.fromisoformat(received.replace("Z", "+00:00"))
                if receipt.tzinfo is None:
                    unknown_receipt += 1
                else:
                    duration = (committed - receipt).total_seconds() * 1000.0
                    if duration < 0:
                        negative_receipt += 1
                    else:
                        receipt_commit_ms.append(duration)
            except (TypeError, ValueError):
                unknown_receipt += 1
            settled += 1
        except Exception:
            # No forged COMMITTED event; retain exact historical proof.
            raise
    return {"status": "OK", "settled": settled, "remaining": len(rows) - settled,
            "receipt_to_commit": _inbox_latency(receipt_commit_ms, unknown_receipt,
                                                negative_receipt)}


def _inbox_latency(samples: list[float], unknown: int, negative: int) -> dict:
    from trader.us.execution.stage4_phase_latency import latency_percentiles
    return {
        **latency_percentiles(samples),
        "unknown_count": unknown,
        "negative_count": negative,
        "metric": "FIRST_DURABLE_KIS_RECEIPT_TO_PG_COMMIT_RETURN",
        "broker_execution_to_commit": "UNKNOWN_UNLESS_BROKER_EXPLICITLY_PROVEN",
    }


def pending_evidence_count(db: sqlite3.Connection) -> int:
    return int(db.execute("SELECT COUNT(*) FROM broker_evidence WHERE settled_state='PENDING'").fetchone()[0])


def read_only_inbox_health(
    *, env: str, account_id: str, epoch_id: str,
    trade_date: str, base: Path | None = None,
) -> dict:
    """Close/read-only scope evidence; absence is UNKNOWN, never pending=0."""
    path = inbox_path(env=env, account_id=account_id,
                      epoch_id=epoch_id, trade_date=trade_date, base=base)
    if path.is_symlink():
        return {"status": "INVALID_SYMLINK", "pending": None}
    if not path.is_file():
        return {"status": "NOT_PRESENT", "pending": None, "committed": None}
    key = identity_key(env=env, account_id=account_id,
                       epoch_id=epoch_id, trade_date=trade_date)
    from contextlib import closing
    try:
        # Do not create a missing file or start a SQLite writer at Close.
        with closing(sqlite3.connect("file:" + path.as_posix() + "?mode=ro",
                                     uri=True, timeout=2.0)) as db:
            rows = db.execute(
                """SELECT identity_key,settled_state,received_at_utc,committed_at_utc
                     FROM broker_evidence"""
            ).fetchall()
    except sqlite3.Error:
        return {"status": "READ_UNVERIFIED", "pending": None, "committed": None}
    if any(row[0] != key for row in rows):
        return {"status": "FOREIGN_SCOPE", "pending": None, "committed": None}
    pending = sum(row[1] == "PENDING" for row in rows)
    committed = sum(row[1] == "COMMITTED" for row in rows)
    samples = []
    unknown = 0
    for _, state, received, settled in rows:
        if state != "COMMITTED":
            continue
        try:
            a = datetime.fromisoformat(received.replace("Z", "+00:00"))
            b = datetime.fromisoformat(settled.replace("Z", "+00:00"))
            if a.tzinfo is None or b.tzinfo is None:
                unknown += 1
                continue
            ms = (b - a).total_seconds() * 1000.0
            if ms >= 0:
                samples.append(ms)
            else:
                unknown += 1
        except (TypeError, ValueError, AttributeError):
            unknown += 1
    return {
        "status": "PENDING_SETTLEMENT" if pending else "OK",
        "pending": pending, "committed": committed,
        "receipt_to_commit": _inbox_latency(samples, unknown, 0),
    }


def has_pending_evidence(path: Path, *, scope_key: str) -> bool:
    """Bounded read-only Stage4 wake check; no SQLite file creation or PG write."""
    path = Path(path)
    if not path.is_file() or path.is_symlink():
        return False
    if not isinstance(scope_key, str) or len(scope_key) != 64:
        raise ValueError("US_FILL_INBOX_SCOPE_KEY_INVALID")
    from contextlib import closing
    with closing(sqlite3.connect(
        "file:" + path.as_posix() + "?mode=ro", uri=True, timeout=0.2,
    )) as db:
        return bool(db.execute(
            """SELECT EXISTS(
               SELECT 1 FROM broker_evidence
                WHERE identity_key=? AND settled_state='PENDING' LIMIT 1
            )""", (scope_key,),
        ).fetchone()[0])
