"""Read-only, separate-process US opening observer and durable minute-bar store.

Only actual KIS overseas-stock 1-minute OHLCV populates verified bars.
Irregular WS quote snapshots go in a separate table, NEVER fabricated bars.
No broker order/router imports, claims, or BUY/SELL permission.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import logging
import math
import os
from pathlib import Path
import sqlite3
import sys
import threading
import time
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

from trader.us.entry_timing.opportunity import normalize_bars
from trader.us.runtime_paths import _PROJECT_ROOT as _US_PROJECT_ROOT

LOG = logging.getLogger(__name__)
NY = ZoneInfo("America/New_York")


def resolve_locked_scope(*, env: str = "practice",
                         supplied_scope: str | None = None) -> str:
    """Common verified PREP/AM/Afternoon account plus active-epoch scope."""
    if env != "practice":
        raise ValueError("PREP_LOCK_PRACTICE_ONLY")
    from trader.us.utils.session_guard import _child_fence_scope
    from trader.db.trading_epoch import active_trading_epoch_id
    epoch = active_trading_epoch_id(env=env, required=True)
    if not epoch:
        raise ValueError("PREP_LOCK_EPOCH_UNVERIFIED")
    resolved = str(_child_fence_scope(env)) + ":" + str(epoch)
    if supplied_scope and supplied_scope.strip() != resolved:
        raise ValueError("PREP_LOCK_ACCOUNT_OR_EPOCH_MISMATCH")
    return resolved


def store_path(*, env: str, account_scope: str, trade_date: str,
               base: str | Path = "runtime/private") -> Path:
    if env != "practice" or not account_scope or len(trade_date) != 10:
        raise ValueError("observer_requires_practice_account_scope_and_day")
    digest = hashlib.sha256((env + ":" + account_scope).encode()).hexdigest()[:20]
    root = Path(base)
    if not root.is_absolute():
        root = _US_PROJECT_ROOT / root
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    return root / ("us-entry-window-" + digest + "-" + trade_date + ".sqlite3")


def open_store(path: Path) -> sqlite3.Connection:
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    fd = os.open(path, os.O_CREAT | os.O_RDWR, 0o600)
    os.close(fd)
    db = sqlite3.connect(path, timeout=0.5)
    db.execute("PRAGMA busy_timeout=500")
    db.execute("PRAGMA journal_mode=WAL")
    db.executescript("""
    CREATE TABLE IF NOT EXISTS verified_bars (
        trade_date TEXT NOT NULL, symbol TEXT NOT NULL, owner TEXT NOT NULL,
        minute_et TEXT NOT NULL, source TEXT NOT NULL, row_json TEXT NOT NULL,
        observed_utc TEXT NOT NULL,
        PRIMARY KEY (trade_date,symbol,owner,minute_et,source)
    );
    CREATE TABLE IF NOT EXISTS bar_conflicts (
        trade_date TEXT NOT NULL, symbol TEXT NOT NULL, owner TEXT NOT NULL,
        minute_et TEXT NOT NULL, source TEXT NOT NULL,
        incoming_sha256 TEXT NOT NULL, original_row_json TEXT NOT NULL,
        incoming_row_json TEXT NOT NULL, observed_utc TEXT NOT NULL,
        status TEXT NOT NULL DEFAULT 'UNRESOLVED',
        PRIMARY KEY (trade_date,symbol,owner,minute_et,source,incoming_sha256)
    );
    CREATE INDEX IF NOT EXISTS ix_us_minute_unresolved
    ON bar_conflicts(trade_date,symbol,owner,minute_et,status);
    CREATE TABLE IF NOT EXISTS bar_repair_candidate (
        trade_date TEXT NOT NULL, symbol TEXT NOT NULL, owner TEXT NOT NULL,
        minute_et TEXT NOT NULL, candidate_json TEXT NOT NULL,
        first_epoch REAL NOT NULL, last_epoch REAL NOT NULL,
        response_ids_json TEXT NOT NULL,
        PRIMARY KEY (trade_date,symbol,owner,minute_et)
    );
    CREATE TABLE IF NOT EXISTS bar_conflict_resolution_history (
        trade_date TEXT NOT NULL, symbol TEXT NOT NULL, owner TEXT NOT NULL,
        minute_et TEXT NOT NULL, resolved_epoch REAL NOT NULL,
        original_row_json TEXT, accepted_row_json TEXT NOT NULL,
        response_ids_json TEXT NOT NULL,
        PRIMARY KEY (trade_date,symbol,owner,minute_et,resolved_epoch)
    );
    -- P03 analysis-events are NOT order/claim authority. Durable across
    -- AM/Afternoon and process restarts: never replay an uncertain minute
    -- merely because a session-local set was reset.
    CREATE TABLE IF NOT EXISTS minute_analysis_ledger (
        trade_date TEXT NOT NULL, generation TEXT NOT NULL,
        symbol TEXT NOT NULL, exchange TEXT NOT NULL,
        minute_et TEXT NOT NULL, state TEXT NOT NULL,
        dispatched_at_utc TEXT NOT NULL,
        acknowledged_at_utc TEXT,
        PRIMARY KEY(trade_date,generation,symbol,exchange,minute_et)
    );
    CREATE INDEX IF NOT EXISTS ix_us_minute_analysis_latest
      ON minute_analysis_ledger(trade_date,generation,symbol,exchange,minute_et);
    -- Analysis-only negative entry evidence, never an order/claim receipt.
    CREATE TABLE IF NOT EXISTS minute_analysis_guard_skips (
        trade_date TEXT NOT NULL, generation TEXT NOT NULL,
        symbol TEXT NOT NULL, exchange TEXT NOT NULL, minute_et TEXT NOT NULL,
        session_run_id TEXT NOT NULL, tick_id TEXT NOT NULL,
        session_generation INTEGER NOT NULL, reason TEXT NOT NULL,
        PRIMARY KEY(trade_date,generation,symbol,exchange,minute_et)
    );
    -- Append-only report evidence, never an order or replay certificate.
    -- Old minute rows are not rewritten; a fresh dispatch is required.
    CREATE TABLE IF NOT EXISTS minute_analysis_outcomes (
        trade_date TEXT NOT NULL, generation TEXT NOT NULL,
        symbol TEXT NOT NULL, exchange TEXT NOT NULL, minute_et TEXT NOT NULL,
        session_run_id TEXT NOT NULL, tick_id TEXT NOT NULL,
        session_generation INTEGER NOT NULL, classification TEXT NOT NULL,
        PRIMARY KEY(trade_date,generation,symbol,exchange,minute_et,
                    session_run_id,tick_id,session_generation)
    );
    CREATE TABLE IF NOT EXISTS hot_retry_events (
        trade_date TEXT NOT NULL, symbol TEXT NOT NULL, exchange TEXT NOT NULL,
        manifest_generation TEXT NOT NULL, event_id TEXT NOT NULL,
        observed_epoch REAL NOT NULL, quote_received_epoch REAL NOT NULL,
        state TEXT NOT NULL,
        PRIMARY KEY (trade_date,symbol,exchange)
    );
    CREATE TABLE IF NOT EXISTS quote_samples (
        trade_date TEXT NOT NULL, symbol TEXT NOT NULL, owner TEXT NOT NULL,
        received_epoch REAL NOT NULL, last REAL NOT NULL, source TEXT NOT NULL,
        generation TEXT NOT NULL, bid REAL, ask REAL,
        PRIMARY KEY (trade_date,symbol,owner,received_epoch,source,generation)
    );
    """)
    # Backward-compatible upgrade of an observer created by an earlier
    # candidate SHA. Never overwrite or invent historical quote prices.
    existing = {row[1] for row in db.execute("PRAGMA table_info(quote_samples)")}
    for column in ("bid", "ask"):
        if column not in existing:
            db.execute(f"ALTER TABLE quote_samples ADD COLUMN {column} REAL")
    db.commit()
    return db


def _observe_conflict_candidate(db, *, key, payload, prior_payload,
                                observation_id, observed_epoch, timestamp):
    """Resolve only three separately received, spaced native HTTP observations.

    Replaying the same rows or local quote data can never increment proof.
    A different candidate resets the sequence. Original conflict and
    correction history remain durable.
    """
    prev = db.execute(
        "SELECT candidate_json,first_epoch,last_epoch,response_ids_json FROM bar_repair_candidate "
        "WHERE trade_date=? AND symbol=? AND owner=? AND minute_et=?", key).fetchone()
    if prev and prev[0] != payload:
        db.execute("DELETE FROM bar_repair_candidate WHERE trade_date=? AND symbol=? AND owner=? AND minute_et=?", key)
        prev = None
    if not observation_id or observed_epoch is None or not math.isfinite(observed_epoch):
        return False
    first, last, ids = (prev[1], prev[2], json.loads(prev[3])) if prev else (observed_epoch, observed_epoch, [])
    if observation_id in ids or (ids and observed_epoch-last < 60.0):
        return False
    ids.append(observation_id)
    last = observed_epoch
    db.execute("INSERT INTO bar_repair_candidate VALUES(?,?,?,?,?,?,?,?) "
               "ON CONFLICT(trade_date,symbol,owner,minute_et) DO UPDATE SET "
               "candidate_json=excluded.candidate_json,first_epoch=excluded.first_epoch,"
               "last_epoch=excluded.last_epoch,response_ids_json=excluded.response_ids_json",
               (*key, payload, first, last, json.dumps(ids)))
    if len(ids) < 3 or last-first < 120.0:
        return False
    db.execute("INSERT INTO bar_conflict_resolution_history VALUES(?,?,?,?,?,?,?,?)",
               (*key, last, prior_payload, payload, json.dumps(ids)))
    db.execute("INSERT INTO verified_bars VALUES(?,?,?,?,?,?,?) "
               "ON CONFLICT(trade_date,symbol,owner,minute_et,source) DO UPDATE SET "
               "row_json=excluded.row_json,observed_utc=excluded.observed_utc",
               (*key, "KIS_OVERSEAS_1M", payload, timestamp))
    db.execute("UPDATE bar_conflicts SET status='RESOLVED' WHERE trade_date=? AND symbol=? "
               "AND owner=? AND minute_et=? AND source='KIS_OVERSEAS_1M' AND status='UNRESOLVED'", key)
    db.execute("DELETE FROM bar_repair_candidate WHERE trade_date=? AND symbol=? AND owner=? AND minute_et=?", key)
    LOG.info("[US_OPENING_OBSERVER][CONFLICT_RESOLVED] symbol=%s minute=%s independent_reads=%d span_sec=%.1f",
             key[1], key[3], len(ids), last-first)
    return True


def persist_bars(db: sqlite3.Connection, *, trade_date: str, symbol: str,
                 owner: str, native_rows: list[dict], now_et: datetime,
                 observation_id: str | None = None, observed_epoch: float | None = None) -> int:
    """Idempotent native-bar persistence; no partial current minute."""
    if owner != "US_STANDARD" or symbol.upper() == "TQQQ":
        return 0
    verified = normalize_bars(native_rows, trade_date=trade_date, now_et=now_et)
    timestamp = datetime.now(timezone.utc).isoformat()
    # normalize_bars intentionally produces one bar per completed minute for
    # ordinary decisions. Before that deduplication can hide contradictory
    # native rows inside a SINGLE KIS response, compare the normalized source
    # rows independently and keep both versions as durable conflict evidence.
    _batch_versions: dict[str, dict[str, str]] = {}
    for raw in native_rows or []:
        for normalized in normalize_bars(
            [raw], trade_date=trade_date, now_et=now_et,
        ):
            payload = json.dumps(
                normalized, sort_keys=True, separators=(",", ":"), allow_nan=False,
            )
            minute = normalized["time_et"]
            _batch_versions.setdefault(minute, {})[
                hashlib.sha256(payload.encode("utf-8")).hexdigest()
            ] = payload
    _batch_conflicts = {
        minute: versions for minute, versions in _batch_versions.items()
        if len(versions) > 1
    }
    changed = 0
    with db:
        for minute, versions in _batch_conflicts.items():
            payloads = list(versions.values())
            original = payloads[0]
            for new_payload in payloads[1:]:
                db.execute(
                    "INSERT OR IGNORE INTO bar_conflicts "
                    "(trade_date,symbol,owner,minute_et,source,incoming_sha256,"
                    "original_row_json,incoming_row_json,observed_utc,status) "
                    "VALUES (?,?,?,?,?,?,?,?,?,'UNRESOLVED')",
                    (
                        trade_date, symbol.upper(), owner, minute,
                        "KIS_OVERSEAS_1M",
                        hashlib.sha256(new_payload.encode("utf-8")).hexdigest(),
                        original, new_payload, timestamp,
                    ),
                )
            # A formerly resolved variant may recur; reopen quarantine
            # without erasing the earlier resolution history.
            db.execute("UPDATE bar_conflicts SET status='UNRESOLVED' WHERE trade_date=? AND symbol=? "
                       "AND owner=? AND minute_et=? AND source='KIS_OVERSEAS_1M'",
                       (trade_date, symbol.upper(), owner, minute))
            db.execute("DELETE FROM bar_repair_candidate WHERE trade_date=? AND symbol=? AND owner=? AND minute_et=?",
                       (trade_date, symbol.upper(), owner, minute))
            LOG.warning(
                "[US_OPENING_OBSERVER][SAME_BATCH_NATIVE_BAR_CONFLICT] "
                "symbol=%s minute=%s variants=%d action=QUARANTINE_NO_REWRITE",
                symbol.upper(), minute, len(payloads),
            )
        for row in verified:
            if row["time_et"] in _batch_conflicts:
                # Never let an arbitrary response ordering select an authority
                # for the conflicted minute. Existing trusted rows are also
                # excluded by load_bars() via the durable conflict quarantine.
                continue
            prior = db.execute(
                "SELECT row_json FROM verified_bars WHERE trade_date=? AND symbol=? "
                "AND owner=? AND minute_et=? AND source='KIS_OVERSEAS_1M'",
                (trade_date, symbol.upper(), owner, row["time_et"]),
            ).fetchone()
            payload = json.dumps(row, sort_keys=True, separators=(",", ":"), allow_nan=False)
            key = (trade_date, symbol.upper(), owner, row["time_et"])
            if prior and prior[0] != payload:
                # Completed native minutes may be corrected or conflict. A
                # second observation is *not* automatically authoritative.
                # Preserve both payloads, quarantine only this minute, and
                # require independent native correction evidence to resolve.
                db.execute(
                    "INSERT OR IGNORE INTO bar_conflicts "
                    "(trade_date,symbol,owner,minute_et,source,incoming_sha256,"
                    "original_row_json,incoming_row_json,observed_utc,status) "
                    "VALUES (?,?,?,?,?,?,?,?,?,'UNRESOLVED')",
                    (trade_date, symbol.upper(), owner, row["time_et"],
                     "KIS_OVERSEAS_1M",
                     hashlib.sha256(payload.encode("utf-8")).hexdigest(),
                     prior[0], payload, timestamp),
                )
                db.execute("UPDATE bar_conflicts SET status='UNRESOLVED' WHERE trade_date=? AND symbol=? "
                           "AND owner=? AND minute_et=? AND source='KIS_OVERSEAS_1M' AND incoming_sha256=?",
                           (*key, hashlib.sha256(payload.encode("utf-8")).hexdigest()))
                LOG.warning(
                    "[US_OPENING_OBSERVER][COMPLETED_BAR_CONFLICT] "
                    "symbol=%s minute=%s action=QUARANTINE_NO_REWRITE",
                    symbol.upper(), row["time_et"],
                )
            unresolved = db.execute(
                "SELECT 1 FROM bar_conflicts WHERE trade_date=? AND symbol=? AND owner=? "
                "AND minute_et=? AND source='KIS_OVERSEAS_1M' AND status='UNRESOLVED' LIMIT 1", key
            ).fetchone()
            if unresolved:
                changed += int(_observe_conflict_candidate(
                    db, key=key, payload=payload, prior_payload=prior[0] if prior else None,
                    observation_id=observation_id, observed_epoch=observed_epoch, timestamp=timestamp))
                continue
            if prior:
                continue
            db.execute(
                "INSERT INTO verified_bars VALUES(?,?,?,?,?,?,?)",
                (trade_date, symbol.upper(), owner, row["time_et"],
                 "KIS_OVERSEAS_1M", payload, timestamp),
            )
            changed += 1
    return changed


def load_bars(db: sqlite3.Connection, *, trade_date: str, symbol: str,
              owner: str = "US_STANDARD", limit: int = 450) -> list[dict]:
    if owner != "US_STANDARD" or symbol.upper() == "TQQQ":
        return []
    rows = db.execute(
        "SELECT row_json FROM verified_bars WHERE trade_date=? AND symbol=? "
        "AND owner=? AND source='KIS_OVERSEAS_1M' "
        "AND NOT EXISTS (SELECT 1 FROM bar_conflicts c "
        "WHERE c.trade_date=verified_bars.trade_date "
        "AND c.symbol=verified_bars.symbol AND c.owner=verified_bars.owner "
        "AND c.minute_et=verified_bars.minute_et AND c.source=verified_bars.source "
        "AND c.status='UNRESOLVED') "
        "ORDER BY minute_et DESC LIMIT ?",
        (trade_date, symbol.upper(), owner, max(1, min(450, limit))),
    ).fetchall()
    return [json.loads(row[0]) for row in reversed(rows)]



def opening_locked_coverage(db: sqlite3.Connection, *, trade_date: str,
                            lanes: dict, now_et: datetime | None = None) -> dict:
    """Native opening 30m coverage AND first-persist latency, never WS bars.

    A historical backfill may satisfy 30/30 but will NOT pass the 5-second
    live-persistence target. The original immutable observed_utc timestamp
    is used; missing or conflicted bars never count as on-time samples.
    """
    from datetime import timedelta
    from trader.us.entry_timing.opportunity import opening_coverage
    selected = list(lanes.get("HOT") or []) + list(lanes.get("WARM") or [])
    if len(selected) > 8 or len(set(selected)) != len(selected):
        raise ValueError("US415_OPENING_LOCK_SCOPE_INVALID")

    def percentile_ms(values: list[float], q: float) -> float | None:
        if not values:
            return None
        values = sorted(values)
        return round(values[max(0, math.ceil(q * len(values)) - 1)], 1)

    open_at = datetime.fromisoformat(trade_date + "T09:30:00").replace(tzinfo=NY)
    close_at = open_at + timedelta(minutes=30)
    current = datetime.now(NY) if now_et is None else now_et
    if current.tzinfo is None:
        raise ValueError("US_OPENING_COVERAGE_TIME_UNVERIFIED")
    completed_before = current.astimezone(NY).replace(second=0, microsecond=0)
    # Only completed exchange minutes are expected; never count future bars
    # or report a false 240-bar shortfall before 10:00 ET.
    completed_before = max(open_at, min(completed_before, close_at))
    expected_per_symbol = int((completed_before - open_at).total_seconds() // 60)
    counts = []
    lag_all: list[float] = []
    for symbol, _exchange in selected:
        if not symbol or symbol == "TQQQ":
            raise ValueError("US415_OPENING_OWNER_INVALID")
        bars = load_bars(db, trade_date=trade_date, symbol=symbol,
                         owner="US_STANDARD")
        # A replay store can contain newer verified bars than the audit
        # observation time. They are not yet eligible for this snapshot.
        eligible_bars = []
        for bar in bars:
            try:
                stamp = datetime.fromisoformat(bar["time_et"])
                if (stamp.tzinfo is not None and
                        open_at <= stamp.astimezone(NY) < completed_before):
                    eligible_bars.append(bar)
            except (ValueError, TypeError, KeyError, OverflowError):
                continue
        coverage = opening_coverage(eligible_bars, trade_date)
        lags: list[float] = []
        for minute_raw, persisted_raw in db.execute("""
            SELECT b.minute_et, b.observed_utc FROM verified_bars b
             WHERE b.trade_date=? AND b.symbol=? AND b.owner='US_STANDARD'
               AND b.source='KIS_OVERSEAS_1M'
               AND NOT EXISTS (
                   SELECT 1 FROM bar_conflicts c
                    WHERE c.trade_date=b.trade_date AND c.symbol=b.symbol
                      AND c.owner=b.owner AND c.minute_et=b.minute_et
                      AND c.source=b.source AND c.status='UNRESOLVED')
        """, (trade_date, symbol)).fetchall():
            try:
                minute = datetime.fromisoformat(minute_raw)
                persisted = datetime.fromisoformat(persisted_raw)
                if (minute.tzinfo is None or persisted.tzinfo is None
                        or not open_at <= minute < completed_before):
                    continue
                lag_ms = (persisted - (minute + timedelta(minutes=1))).total_seconds()*1000.0
                if math.isfinite(lag_ms) and lag_ms >= 0:
                    lags.append(lag_ms)
            except (ValueError, TypeError, OverflowError):
                continue
        lag_all.extend(lags)
        counts.append({
            "symbol": symbol, "observed": coverage["observed_1m"],
            "expected_completed": expected_per_symbol,
            "missing": max(0, expected_per_symbol - coverage["observed_1m"]),
            "opening_high": coverage["opening_high"],
            "opening_low": coverage["opening_low"],
            "first_persist_lag_samples": len(lags),
            "bar_close_to_first_persist_p95_ms": percentile_ms(lags, 0.95),
            "bar_close_to_first_persist_over_5s": sum(t > 5000 for t in lags),
        })
    present = sum(row["observed"] for row in counts)
    target = expected_per_symbol * len(selected)
    finalized = expected_per_symbol == 30
    state = ("OPENING_IN_PROGRESS" if not finalized else
             ("COMPLETE_FOR_SELECTED" if selected and present == target
              else "DATA_WAIT"))
    return {
        "state": state,
        "selected": len(selected), "observed": present,
        "expected_selected": target,
        "expected_full_opening": 30 * len(selected),
        "completed_minutes_per_symbol": expected_per_symbol,
        "opening_30m_finalized": finalized,
        "missing": max(0, target - present),
        "target_8x30_met": finalized and len(selected) == 8 and present == 240,
        "latency_measure": "BAR_CLOSE_TO_FIRST_NATIVE_BAR_PERSIST",
        "first_persist_lag_samples": len(lag_all),
        "bar_close_to_first_persist_p50_ms": percentile_ms(lag_all, 0.5),
        "bar_close_to_first_persist_p95_ms": percentile_ms(lag_all, 0.95),
        "bar_close_to_first_persist_p99_ms": percentile_ms(lag_all, 0.99),
        "bar_close_to_first_persist_max_ms": percentile_ms(lag_all, 1.0),
        "bar_close_to_first_persist_over_5s": sum(t > 5000 for t in lag_all),
        "symbols": counts,
    }


def persist_ws_sample(db: sqlite3.Connection, *, trade_date: str,
                      symbol: str, quote: dict, owner: str = "US_STANDARD") -> bool:
    """Audit-only WS quote. The reader must never call these values OHLCV."""
    if owner != "US_STANDARD" or symbol.upper() == "TQQQ":
        return False
    try:
        received = float(quote["received_at"])
        last = float(quote["last"])
        generation = str(quote["collector_generation"])
        if (not generation or received <= 0 or last <= 0 or
                not math.isfinite(last) or not math.isfinite(received) or
                abs(time.time() - received) > 15):
            return False
        bid_raw, ask_raw = quote.get("bid"), quote.get("ask")
        try:
            bid, ask = float(bid_raw), float(ask_raw)
            if not (math.isfinite(bid) and math.isfinite(ask)
                    and 0 < bid <= ask):
                bid, ask = None, None
        except (TypeError, ValueError, OverflowError):
            bid, ask = None, None
    except (TypeError, KeyError, ValueError, OverflowError):
        return False
    with db:
        db.execute(
            "INSERT OR IGNORE INTO quote_samples "
            "(trade_date,symbol,owner,received_epoch,last,source,generation,bid,ask) "
            "VALUES (?,?,?,?,?,?,?,?,?)",
            (trade_date, symbol.upper(), owner, received, last,
             "KIS_WEBSOCKET_COLLECTOR", generation, bid, ask),
        )
    return True


def load_latest_ws_quote(db: sqlite3.Connection, *, trade_date: str,
                         symbol: str, now_epoch: float,
                         owner: str = "US_STANDARD") -> dict:
    if owner != "US_STANDARD" or symbol.upper() == "TQQQ":
        return {}
    row = db.execute(
        "SELECT received_epoch,last,generation,bid,ask FROM quote_samples "
        "WHERE trade_date=? AND symbol=? AND owner=? "
        "ORDER BY received_epoch DESC LIMIT 1",
        (trade_date, symbol.upper(), owner),
    ).fetchone()
    if row is None:
        return {}
    age = now_epoch - float(row[0])
    if age < -2 or age > 15:
        return {}
    # Bid and ask are not invented. The entry engine needs current KIS bid/ask.
    return {"last": float(row[1]), "age_sec": age,
            "bid": float(row[3]) if row[3] is not None else None,
            "ask": float(row[4]) if row[4] is not None else None,
            "received_at": float(row[0]),
            "source": "KIS_WEBSOCKET_COLLECTOR",
            "collector_generation": row[2]}


def load_quote_samples(db: sqlite3.Connection, *, trade_date: str,
                       symbol: str, owner: str = "US_STANDARD",
                       limit: int = 3000) -> list[dict]:
    """Return historical WS last/bid/ask as actually observed, never inferred."""
    if owner != "US_STANDARD" or symbol.upper() == "TQQQ":
        return []
    rows = db.execute(
        "SELECT received_epoch,last,bid,ask,generation FROM quote_samples "
        "WHERE trade_date=? AND symbol=? AND owner=? "
        "ORDER BY received_epoch DESC LIMIT ?",
        (trade_date, symbol.upper(), owner, max(1, min(10000, limit))),
    ).fetchall()
    return [
        {"received_at": float(row[0]), "last": float(row[1]),
         "bid": float(row[2]) if row[2] is not None else None,
         "ask": float(row[3]) if row[3] is not None else None,
         "collector_generation": row[4], "source": "KIS_WEBSOCKET_COLLECTOR"}
        for row in reversed(rows)
    ]


def standard_entry_pairs(watchlist: list[dict], limit: int = 30) -> list[tuple[str, str]]:
    """Canonicalize PREP exchanges without network and isolate strategy owner."""
    from trader.us.symbols import resolve_exchange
    aliases = {
        "NASDAQ": "NASDAQ", "NASD": "NASDAQ", "NAS": "NASDAQ",
        "NYSE": "NYSE", "NYS": "NYSE",
        "AMEX": "AMEX", "AMS": "AMEX",
    }
    pairs: list[tuple[str, str]] = []
    seen: set[str] = set()
    for raw in watchlist or []:
        if not isinstance(raw, dict):
            continue
        symbol = str(raw.get("symbol") or "").upper().strip()
        meta = raw.get("meta") if isinstance(raw.get("meta"), dict) else {}
        owner = str(raw.get("strategy_owner") or meta.get("strategy_owner") or "US_STANDARD").upper()
        if not symbol or symbol == "TQQQ" or owner != "US_STANDARD" or symbol in seen:
            continue
        exchange_raw = str(raw.get("exchange") or "").upper().strip()
        if not exchange_raw:
            exchange_raw = str(resolve_exchange(symbol) or "").upper().strip()
        exchange = aliases.get(exchange_raw)
        if exchange is None:
            continue
        seen.add(symbol)
        pairs.append((symbol, exchange))
        if len(pairs) >= max(1, min(30, limit)):
            break
    return pairs



def priority_manifest_path(*, env: str, scope: str, trade_date: str,
                           base: str | Path = "runtime/private") -> Path:
    """Same scoped day as the bar DB, different atomic read-only manifest."""
    return store_path(env=env, account_scope=scope, trade_date=trade_date,
                      base=base).with_suffix(".priority.json")


def publish_preminute_candidates(
    *, env: str, scope: str, trade_date: str, candidates: list[tuple],
    now_epoch: float | None = None, hot_limit: int = 4, warm_limit: int = 4,
    base: str | Path = "runtime/private", prep_contract: dict | None = None,
) -> dict:
    """Publish a non-authorizing, pre-1m shortlist without KIS network I/O.

    Call before the actual 1m ENFORCE gate to avoid candidate starvation.
    Eligible scores are pre-minute facts, not an executable BUY. An atomic
    replace keeps observers from consuming truncated/part-written JSON.
    """
    import tempfile
    epoch = time.time() if now_epoch is None else float(now_epoch)
    if env != "practice" or not scope or not math.isfinite(epoch):
        raise ValueError("US_PRIORITY_SCOPE_INVALID")
    ranked = []
    seen = set()
    from trader.us.symbols import resolve_exchange
    for candidate in candidates:
        if not isinstance(candidate, (tuple, list)) or len(candidate) < 5:
            continue
        score, raw_symbol, raw_exchange, _price, meta = candidate[:5]
        sym = str(raw_symbol or "").strip().upper()
        meta = meta if isinstance(meta, dict) else {}
        owner = str(meta.get("strategy_owner") or "US_STANDARD").upper()
        if not sym or sym == "TQQQ" or owner != "US_STANDARD" or sym in seen:
            continue
        try:
            score_value = float(score)
        except (TypeError, ValueError, OverflowError):
            continue
        if not math.isfinite(score_value) or score_value <= 0:
            continue
        exchange = str(raw_exchange or resolve_exchange(sym) or "").upper()
        exchange = {"NASD": "NASDAQ", "NAS": "NASDAQ", "NYS": "NYSE",
                    "AMS": "AMEX"}.get(exchange, exchange)
        if exchange not in {"NASDAQ", "NYSE", "AMEX"}:
            continue
        seen.add(sym)
        ranked.append({"symbol": sym, "exchange": exchange, "score": score_value,
                       "position_state": str(meta.get("position_state") or ""),
                       "rank_final30": meta.get("rank_final30"),
                       "entry_style": str(meta.get("entry_style_selected") or
                                          meta.get("entry_style") or ""),
                       "eligibility_reason": str(meta.get("prep_eligibility_reason") or
                                                 "PROVISIONAL_UNVERIFIED")})
    # Event evaluation only uses strategy-owned preminute metadata.
    # Never infer an entry family from PREP rank or publish an order intent.
    from trader.us.pb1.us_explain import normalize_us_entry_style
    event_inputs = {}
    if prep_contract is None:
        for candidate in candidates:
            if not isinstance(candidate, (tuple, list)) or len(candidate) < 5:
                continue
            sym = str(candidate[1] or "").strip().upper()
            meta = candidate[4] if isinstance(candidate[4], dict) else {}
            if (sym not in seen or sym in event_inputs
                    or str(meta.get("strategy_owner") or "US_STANDARD").upper() != "US_STANDARD"
                    or str(meta.get("position_state") or "") != "NOT_HELD"):
                continue
            family = normalize_us_entry_style(meta.get("entry_style_selected") or meta.get("entry_style"))
            if family not in {"ENTRY_PULLBACK","ENTRY_MOMENTUM","ENTRY_BREAKOUT"}:
                continue
            fields = {}
            for key in ("breakout_pivot_price","pivot_price","timing_target_reference"):
                try:
                    value = float(meta.get(key))
                    if math.isfinite(value) and value > 0:
                        fields[key] = value
                except (ValueError, TypeError, OverflowError):
                    pass
            event_inputs[sym] = {"family":family,"prep":fields}
    # First prioritize new candidates; retained/add BUY candidates are still
    # eligible for WARM collection and are not treated as global excludes.
    ranked.sort(key=lambda row: row["position_state"] == "HELD")
    hot_cap = max(0, min(4, int(hot_limit)))
    desired_hot = ranked[:hot_cap]
    hot = list(desired_hot)
    # Collection-only hysteresis: an eligible, unheld incumbent at rank
    # HOT+1 or HOT+2 survives a single new challenger publication. A challenger
    # ranked HOT on two consecutive fresh manifests takes its slot. A removed,
    # held, stale or scope-invalid incumbent has no retention privilege.
    if prep_contract is None and hot_cap and len(ranked) > hot_cap:
        pairs = [(row["symbol"], row["exchange"]) for row in ranked]
        previous, previous_state = load_preminute_priority(
            env=env, scope=scope, trade_date=trade_date, pairs=pairs,
            now_epoch=epoch, base=base)
        if previous_state == "VALID":
            previous_path = priority_manifest_path(
                env=env, scope=scope, trade_date=trade_date, base=base)
            try:
                prior = json.loads(previous_path.read_text(encoding="utf-8"))
                prior_desired = prior.get("desired_hot")
                # The extra read must match the previously validated HOT list
                # and exact scope, time, and ranked membership.
                if (isinstance(prior_desired, list) and len(prior_desired) <= 4
                        and prior.get("hot") == [{"symbol": a, "exchange": b} for a,b in previous["HOT"]]
                        and prior.get("schema") == "US_PREMINUTE_PRIORITY_V1"
                        and prior.get("owner") == "US_STANDARD"
                        and prior.get("env") == env and prior.get("trade_date") == trade_date
                        and prior.get("is_order_authorization") is False
                        and prior.get("scope_sha256") == hashlib.sha256((env+":"+scope).encode()).hexdigest()
                        and float(prior["created_epoch"]) < epoch <= float(prior["expires_epoch"])
                        <= float(prior["created_epoch"]) + 180.00001):
                    prior_raw = {(row["symbol"],row["exchange"]) for row in prior_desired}
                    if prior_raw <= set(pairs):
                        desired_pairs = {(row["symbol"],row["exchange"]) for row in desired_hot}
                        challengers = [row for row in reversed(desired_hot)
                            if (row["symbol"],row["exchange"]) not in prior_raw
                            and (row["symbol"],row["exchange"]) not in previous["HOT"]]
                        incumbents = [row for row in ranked[hot_cap:hot_cap+2]
                            if row["position_state"] == "NOT_HELD"
                            and (row["symbol"],row["exchange"]) in previous["HOT"]
                            and (row["symbol"],row["exchange"]) not in desired_pairs]
                        for incumbent, challenger in zip(incumbents, challengers):
                            hot[hot.index(challenger)] = incumbent
            except (OSError, ValueError, TypeError, KeyError, AttributeError):
                pass
    hot_keys = {(row["symbol"],row["exchange"]) for row in hot}
    remaining = [row for row in ranked if (row["symbol"],row["exchange"]) not in hot_keys]
    warm = remaining[:max(0, min(4, int(warm_limit)))]
    payload = {
        "schema": "US_PREMINUTE_PRIORITY_V1", "env": env,
        "owner": "US_STANDARD", "trade_date": trade_date,
        "scope_sha256": hashlib.sha256((env + ":" + scope).encode()).hexdigest(),
        "created_epoch": epoch, "expires_epoch": epoch + 180.0,
        "generation": str(os.getpid()) + ":" + str(epoch),
        "hot": [{"symbol": x["symbol"], "exchange": x["exchange"]} for x in hot],
        "warm": [{"symbol": x["symbol"], "exchange": x["exchange"]} for x in warm],
        "cold": [{"symbol": x["symbol"], "exchange": x["exchange"]} for x in remaining[len(warm):]],
        "desired_hot": [{"symbol": x["symbol"], "exchange": x["exchange"]} for x in desired_hot],
        "is_order_authorization": False,
        "hot_event_inputs": {r["symbol"]: event_inputs[r["symbol"]] for r in ranked
                             if r["symbol"] in event_inputs},
    }
    path = priority_manifest_path(env=env, scope=scope, trade_date=trade_date, base=base)
    if prep_contract is None:
        # A new canonical tick may publish exactly the same execution shortlist.
        # Retain the previous event namespace only while its manifest is fresh
        # and every strategy-owned input and ordered lane is unchanged. The
        # event reader still requires a fresh (<=5s) native quote and the full
        # canonical WAIT/READY, risk and order gates. Never revive an expired
        # generation, or carry an event across candidate/strategy changes.
        try:
            if path.stat().st_size <= 65536:
                prior_event = json.loads(path.read_text(encoding="utf-8"))
                identity_keys = ("schema", "env", "owner", "trade_date",
                    "scope_sha256", "is_order_authorization", "hot", "warm",
                    "cold", "desired_hot", "hot_event_inputs")
                prior_created = float(prior_event["created_epoch"])
                prior_expires = float(prior_event["expires_epoch"])
                prior_generation = prior_event["generation"]
                if (isinstance(prior_generation, str) and prior_generation
                        and all(k in prior_event and prior_event[k] == payload[k] for k in identity_keys)
                        and prior_event["is_order_authorization"] is False
                        and math.isfinite(prior_created) and math.isfinite(prior_expires)
                        and prior_created < epoch <= prior_expires <= prior_created + 180.00001):
                    payload["generation"] = prior_generation
        except (OSError, ValueError, TypeError, KeyError, AttributeError, OverflowError):
            pass
    if prep_contract is not None:
        from datetime import date
        from trader.us.market_calendar import is_us_trading_day, regular_close_time_for_date
        day = date.fromisoformat(trade_date)
        close = datetime.combine(day, regular_close_time_for_date(day), tzinfo=NY).timestamp()
        if not is_us_trading_day(day) or epoch >= close:
            raise ValueError("PREP_COLLECTION_OUTSIDE_SESSION")
        members = [
            {"symbol": row["symbol"], "exchange": row["exchange"],
             "tier": tier, "rank_final30": row["rank_final30"],
             "score": row["score"], "entry_style": row["entry_style"],
             "position_state": row["position_state"],
             "eligibility_reason": row["eligibility_reason"],
             "strategy_owner": "US_STANDARD"}
            for tier, items in (("HOT", hot), ("WARM", warm))
            for row in items
        ]
        member_digest = hashlib.sha256(json.dumps(
            members, sort_keys=True, separators=(",", ":"), allow_nan=False
        ).encode()).hexdigest()
        payload.update(schema="US_PREP_COLLECTION_PRIORITY_V2", market="US",
                       kind="COLLECTION_PRIORITY", expires_epoch=close,
                       final30_digest=prep_contract["final30_hash"],
                       prep_contract_hash=_prep_collection_contract_hash(prep_contract),
                       source_code_sha=prep_contract["run_revision"],
                       prep_run_id=str(prep_contract.get("run_id") or ""),
                       trading_epoch_id=scope.rsplit(":", 1)[-1],
                       universe_version="US_PREP_COLLECTION_PRIORITY_V2",
                       selected_at=datetime.fromtimestamp(epoch, NY).isoformat(),
                       members=members, member_digest=member_digest,
                       selection_reason="PREP_FINAL30_EXISTING_RANK",
                       position_and_quantity_state=(
                           "DB_EPOCH_PENDING_POSITION_SCREENED"
                           if os.getenv("US_LOCKED_PREP_UNIVERSE_ENABLED", "0") == "1"
                           else "PROVISIONAL_UNVERIFIED"))
        path = path.with_suffix(".prep.json")
    if prep_contract is not None and path.exists():
        # The day-long PREP lock is immutable. A second PREP cannot silently
        # swap its eight candidates even if a new 180s execution shortlist or
        # process restart would otherwise allow a rebind.
        try:
            previous = json.loads(path.read_text(encoding="utf-8"))
            immutable = ("schema", "market", "kind", "owner", "env",
                         "trade_date", "scope_sha256", "final30_digest",
                         "prep_contract_hash", "source_code_sha",
                         "hot", "warm", "cold", "members", "member_digest",
                         "is_order_authorization")
            if not all(previous.get(k) == payload.get(k) for k in immutable):
                raise ValueError("US_PREP_LOCK_CONFLICT")
            if (float(previous.get("expires_epoch", 0)) != payload["expires_epoch"]
                    or float(previous.get("created_epoch", 0)) > epoch + 5):
                raise ValueError("US_PREP_LOCK_TIME_CONFLICT")
            LOG.info("[US_PREP][HOT_WARM_LOCKED] date=%s hot=%d warm=%d preserved=1",
                     trade_date, len(payload["hot"]), len(payload["warm"]))
            return {"hot": len(payload["hot"]), "warm": len(payload["warm"]),
                    "generation": previous["generation"]}
        except (OSError, TypeError, KeyError, json.JSONDecodeError) as exc:
            raise ValueError("US_PREP_LOCK_UNREADABLE") from exc
    if prep_contract is not None:
        LOG.info("[US_PREP][HOT_WARM_LOCKED] date=%s hot=%d warm=%d preserved=0",
                 trade_date, len(payload["hot"]), len(payload["warm"]))
    temp_name = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w", encoding="utf-8", dir=path.parent, prefix=path.name + ".",
            suffix=".tmp", delete=False,
        ) as stream:
            temp_name = stream.name
            json.dump(payload, stream, sort_keys=True, separators=(",", ":"))
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temp_name, path)
    finally:
        if temp_name is not None:
            try:
                Path(temp_name).unlink(missing_ok=True)
            except OSError:
                pass
    return {"hot": len(hot), "warm": len(warm), "generation": payload["generation"]}


def _prep_collection_contract_hash(contract: dict) -> str:
    return hashlib.sha256(json.dumps(contract, sort_keys=True, separators=(",", ":"),
                                     allow_nan=False).encode()).hexdigest()


def publish_prep_collection_priority(*, env, scope, trade_date, rows, contract,
                                     now_epoch=None, base="runtime/private"):
    """Existing PREP rank, never a new scoring or order decision."""
    from trader.us.prep_contract import _compute_final30_hash
    if (not isinstance(contract, dict) or contract.get("market") != "US"
            or contract.get("env") != env or contract.get("trade_date") != trade_date
            or contract.get("contract_ok") is not True
            or not contract.get("run_revision") or contract["run_revision"] == "unknown"
            or contract.get("final30_hash") != _compute_final30_hash({"final30_scored": rows})):
        raise ValueError("PREP_COLLECTION_CONTRACT_INVALID")
    # In approved US practice sessions the PREP shortlist is screened against
    # a fresh, active-epoch durable snapshot. It is NOT a KIS authorization:
    # the canonical live BUY path still rechecks positions, orders, and risk.
    strict = env == "practice" and os.getenv("US_LOCKED_PREP_UNIVERSE_ENABLED", "0") == "1"
    held, pending = set(), set()
    if strict and int(contract.get("entry_can_proceed", 0) or 0) == 1:
        from trader.us.db.repos import load_us_prep_entry_admission_snapshot
        symbols = [str(row.get("symbol") or "").strip().upper() for row in rows
                   if isinstance(row, dict)]
        snapshot = load_us_prep_entry_admission_snapshot(
            symbols=symbols, trade_date=trade_date)
        held, pending = snapshot["held"], snapshot["pending"]
    elif strict:
        LOG.info("[US_PREP][ELIGIBILITY_BLOCK] date=%s reason=prep_entry_gate",
                 trade_date)
    from trader.us.pb1.us_explain import validate_tradable_us_entry_style
    candidates = []
    for row in sorted(rows, key=lambda x: int(x.get("rank_final30") or 999)):
        meta = row.get("meta") if isinstance(row.get("meta"), dict) else {}
        symbol = str(row.get("symbol") or "").strip().upper()
        owner = str(row.get("strategy_owner") or meta.get("strategy_owner") or "US_STANDARD").upper()
        # Use the SAME established strategy-family validator as the
        # canonical PB1 preflight. No new scoring or threshold is introduced.
        # A held ADD retains its original lifecycle style and is not rejected
        # merely because today's Final30 lacks a new-entry family.
        style_valid, selected_style = validate_tradable_us_entry_style(
            row.get("entry_style_selected") or meta.get("entry_style_selected")
            or row.get("entry_style") or meta.get("entry_style"))
        if strict and symbol not in held and not style_valid:
            LOG.info("[US_PREP][ELIGIBILITY_EXCLUDED] symbol=%s "
                     "reason=untradable_new_entry_style family=%s", symbol, selected_style)
            continue
        if strict and (int(contract.get("entry_can_proceed", 0) or 0) != 1
                       or owner != "US_STANDARD" or symbol in pending):
            if symbol in pending:
                LOG.info("[US_PREP][ELIGIBILITY_EXCLUDED] symbol=%s reason=pending_order",
                         symbol)
            continue
        candidates.append((row.get("score_final") or row.get("final_score") or row.get("score"),
                           row.get("symbol"), row.get("exchange"), None,
                           {**meta, "strategy_owner": owner,
                            "rank_final30": row.get("rank_final30"),
                            "entry_style_selected": row.get("entry_style_selected") or meta.get("entry_style_selected"),
                            "position_state": ("HELD" if symbol in held else "NOT_HELD")
                                              if strict else "PROVISIONAL_UNKNOWN",
                            "prep_eligibility_reason": "DB_EPOCH_PENDING_POSITION_SCREENED"
                                                       if strict else "PROVISIONAL_UNVERIFIED"}))
    LOG.info("[US_PREP][ELIGIBILITY_SNAPSHOT] date=%s strict=%d final30=%d "
             "eligible=%d held=%d pending=%d",
             trade_date, int(strict), len(rows), len(candidates), len(held), len(pending))
    stats = publish_preminute_candidates(
        env=env, scope=scope, trade_date=trade_date,
        candidates=candidates, now_epoch=now_epoch, base=base,
        prep_contract=contract,
    )
    # Exact tier readback, not merely counts or file existence. The same
    # schema+hash checking reader used by canonical entry must accept HOT
    # and WARM in the same immutable order before PREP reports success.
    lanes, state = load_preminute_priority(
        env=env, scope=scope, trade_date=trade_date,
        pairs=standard_entry_pairs(rows), now_epoch=now_epoch,
        base=base, prep_only=True, verified_prep_contract=contract,
    )
    path = priority_manifest_path(
        env=env, scope=scope, trade_date=trade_date, base=base,
    ).with_suffix(".prep.json")
    try:
        expected = json.loads(path.read_text(encoding="utf-8"))
        expected_hot = [(item["symbol"], item["exchange"])
                        for item in expected["hot"]]
        expected_warm = [(item["symbol"], item["exchange"])
                         for item in expected["warm"]]
    except (OSError, ValueError, TypeError, KeyError, json.JSONDecodeError) as exc:
        LOG.error("[US_PREP][LOCK_READBACK_FAILED] reason=UNREADABLE_OR_INVALID")
        raise ValueError("PREP_LOCK_READBACK_FAILED") from exc
    if (state != "PREP_VALID"
            or lanes["HOT"] != expected_hot
            or lanes["WARM"] != expected_warm
            or len(lanes["HOT"]) != int(stats["hot"])
            or len(lanes["WARM"]) != int(stats["warm"])):
        LOG.error("[US_PREP][LOCK_READBACK_FAILED] state=%s", state)
        raise ValueError("PREP_LOCK_READBACK_FAILED")
    LOG.info("[US_PREP][LOCK_TIER_READBACK_VERIFIED] date=%s hot=%d warm=%d",
             trade_date, stats["hot"], stats["warm"])
    return stats


def load_preminute_priority(
    *, env: str, scope: str, trade_date: str,
    pairs: list[tuple[str, str]], now_epoch: float | None = None,
    base: str | Path = "runtime/private", prep_only: bool = False,
    verified_prep_contract: dict | None = None,
) -> tuple[dict[str, list[tuple[str, str]]], str]:
    """Return validated HOT/WARM/COLD, or explicit MISSING/STALE/INVALID."""
    available = {sym: exch for sym, exch in pairs}
    fallback = {"HOT": [], "WARM": [], "COLD": []}
    path = priority_manifest_path(env=env, scope=scope, trade_date=trade_date, base=base)
    if prep_only:
        path = path.with_suffix(".prep.json")
    try:
        if not path.is_file():
            return fallback, "MISSING"
        if path.stat().st_size > 65536:
            return fallback, "INVALID"
        payload = json.loads(path.read_text(encoding="utf-8"))
        epoch = time.time() if now_epoch is None else float(now_epoch)
        if (not isinstance(payload, dict)
                or payload.get("schema") != ("US_PREP_COLLECTION_PRIORITY_V2" if prep_only else "US_PREMINUTE_PRIORITY_V1")
                or payload.get("owner") != "US_STANDARD"
                or payload.get("env") != env
                or payload.get("trade_date") != trade_date
                or payload.get("is_order_authorization") is not False
                or payload.get("scope_sha256") != hashlib.sha256(
                    (env + ":" + scope).encode()).hexdigest()):
            return fallback, "INVALID"
        created = float(payload["created_epoch"])
        expires = float(payload["expires_epoch"])
        if not all(map(math.isfinite, (created, expires, epoch))):
            return fallback, "INVALID"
        if created > epoch + 5:
            return fallback, "INVALID"
        if prep_only:
            from datetime import date
            from trader.us.market_calendar import regular_close_time_for_date, is_us_trading_day
            day = date.fromisoformat(trade_date)
            close = datetime.combine(day, regular_close_time_for_date(day), tzinfo=NY).timestamp()
            c = verified_prep_contract or {}
            if (not is_us_trading_day(day) or expires != close
                    or payload.get("trading_epoch_id") != scope.rsplit(":", 1)[-1]
                    or payload.get("market") != "US" or payload.get("kind") != "COLLECTION_PRIORITY"
                    or c.get("contract_ok") is not True or c.get("env") != env
                    or c.get("trade_date") != trade_date or c.get("market") != "US"
                    or payload.get("final30_digest") != c.get("final30_hash")
                    or payload.get("source_code_sha") != c.get("run_revision")
                    or payload.get("prep_contract_hash") != _prep_collection_contract_hash(c)):
                return fallback, "INVALID"
        elif expires > created + 180.0 + 1e-5:
            return fallback, "INVALID"
        if expires < epoch:
            return fallback, "STALE"
        lanes: dict[str, list[tuple[str, str]]] = {"HOT": [], "WARM": [], "COLD": []}
        selected = set()
        for lane, cap in (("HOT", 4), ("WARM", 4), ("COLD", 30)):
            rows = payload.get(lane.lower())
            if not isinstance(rows, list) or len(rows) > cap:
                return fallback, "INVALID"
            for raw in rows:
                if not isinstance(raw, dict):
                    return fallback, "INVALID"
                sym = str(raw.get("symbol") or "").upper()
                exch = str(raw.get("exchange") or "").upper()
                if sym not in available or exch != available[sym] or sym in selected:
                    return fallback, "INVALID"
                selected.add(sym)
                lanes[lane].append((sym, exch))
        if prep_only:
            # A lock is not verified by its names alone: selected metadata
            # must be tamper-evident and follow the exact same immutable tiers.
            members = payload.get("members")
            expected = [(tier, pair) for tier in ("HOT", "WARM")
                        for pair in lanes[tier]]
            if not isinstance(members, list) or len(members) != len(expected):
                return fallback, "INVALID"
            for member, (tier, pair) in zip(members, expected):
                if (not isinstance(member, dict)
                        or member.get("tier") != tier
                        or (member.get("symbol"), member.get("exchange")) != pair
                        or member.get("strategy_owner") != "US_STANDARD"
                        or member.get("eligibility_reason") not in {
                            "DB_EPOCH_PENDING_POSITION_SCREENED", "PROVISIONAL_UNVERIFIED"
                        }):
                    return fallback, "INVALID"
            digest = hashlib.sha256(json.dumps(
                members, sort_keys=True, separators=(",", ":"), allow_nan=False
            ).encode()).hexdigest()
            if payload.get("member_digest") != digest:
                return fallback, "INVALID"
        return lanes, "PREP_VALID" if prep_only else "VALID"
    except (OSError, ValueError, TypeError, KeyError, json.JSONDecodeError):
        return fallback, "INVALID"


def merge_collection_priorities(execution, prep):
    """Collection-only rank: eligible execution symbols first, then PREP.
    
    An empty execution shortlist is not a prohibition on observing verified
    PREP candidates. Both manifests were scope-checked before this merge.
    Never return a broker permission or admit a symbol outside those lists.
    """
    ranked = list(dict.fromkeys(
        execution["HOT"] + execution["WARM"] +
        prep["HOT"] + prep["WARM"] + execution["COLD"] + prep["COLD"]
    ))[:30]
    return {"HOT": ranked[:4], "WARM": ranked[4:8], "COLD": ranked[8:]}


def _underfilled_observation_lanes(*, env, contract, rows):
    """Observation rank of an already hash-verified, entry-blocked PREP.

    Never generate an entry lock, new score, order intent or authorization.
    The existing immutable PREP manifest remains empty for the BUY reader.
    Only this read-only collector can use these bounded lanes.
    """
    if (env != "practice"
            or os.getenv("US_LOCKED_PREP_UNIVERSE_ENABLED", "0") != "1"
            or os.getenv("US_UNDERFILLED_OBSERVATION_ENABLED", "1") != "1"
            or contract.get("entry_can_proceed") != 0
            or contract.get("underfilled_tier") != "blocked_underfilled"
            or contract.get("trade_block_reason") != "final30_below_absolute_min"
            or not isinstance(rows, list) or not 0 < len(rows) < 20
            or contract.get("final30_scored_count") != len(rows)):
        return None
    from trader.us.pb1.us_explain import validate_tradable_us_entry_style
    selected = []
    for row in sorted(rows, key=lambda r: int(r.get("rank_final30") or 999)):
        valid, _ = validate_tradable_us_entry_style(row.get("entry_style_selected"))
        score = float(row.get("score_final") or row.get("final_score")
                      or row.get("score") or 0)
        if not valid or not math.isfinite(score) or score <= 0:
            continue
        # Explicit exchange required: do not invent missing venue evidence.
        if not row.get("exchange"):
            continue
        selected.extend(standard_entry_pairs([row]))
    selected = list(dict.fromkeys(selected))[:8]
    return {"HOT": selected[:4], "WARM": selected[4:8], "COLD": []}


def collection_priorities(*, env, scope, trade_date, pairs, now_epoch=None,
                          base="runtime/private", allow_prep_rebind=False):
    """Keep PREP observation independent from execution eligibility.

    A full-day observer may rebind to a newly verified same-day PREP
    contract after recovery replaces Final30. Rebind only after checking the
    account/epoch-scoped collection manifest; never trust a loose watchlist.
    """
    kw = dict(env=env, scope=scope, trade_date=trade_date, pairs=pairs,
              now_epoch=now_epoch, base=base)
    lanes, state = load_preminute_priority(**kw)
    try:
        from trader.us.path_contract import us_prep_contract_path, us_final30_scored_path
        from trader.us.prep_contract import _compute_final30_hash
        contract = json.loads(us_prep_contract_path(trade_date).read_text(encoding="utf-8"))
        payload = json.loads(us_final30_scored_path(trade_date).read_text(encoding="utf-8"))
        rows = payload.get("final30_scored") or []
        verified_pairs = standard_entry_pairs(rows)
        changed = set(verified_pairs) != set(pairs)
        if (payload.get("trade_date") != trade_date or payload.get("env") != env
                or contract.get("final30_hash") != _compute_final30_hash({"final30_scored": rows})):
            if allow_prep_rebind:
                # A partial PREP replacement is not authority to keep polling
                # the old universe, even if its execution manifest is still fresh.
                return {"HOT": [], "WARM": [], "COLD": []}, "PREP_REBIND_UNVERIFIED"
            return lanes, state
        if changed and not allow_prep_rebind:
            return lanes, state
        verified_kw = {**kw, "pairs":verified_pairs}
        fallback, prep_state = load_preminute_priority(**verified_kw, prep_only=True,
                                                        verified_prep_contract=contract)
        if prep_state == "PREP_VALID":
            # For an explicitly underfilled PREP, observe ranked valid
            # candidates while the canonical BUY lock stays empty.
            if not fallback["HOT"] and not fallback["WARM"]:
                observe = _underfilled_observation_lanes(
                    env=env, contract=contract, rows=rows)
                if observe is not None:
                    LOG.debug("[US_1M][PREP_OBSERVATION_ONLY] date=%s hot=%d warm=%d entry_authorization=0",
                              trade_date, len(observe["HOT"]), len(observe["WARM"]))
                    return observe, "PREP_OBSERVATION_ONLY"
            # A verified PREP universe is the immutable *collection* authority
            # for this date. Execution tick priorities must never admit COLD
            # or displace a locked symbol (even while their 180s TTL is valid).
            LOG.debug("[US_1M][PREP_LOCK_CONSUMED] date=%s hot=%d warm=%d",
                      trade_date, len(fallback["HOT"]), len(fallback["WARM"]))
            return fallback, prep_state
        if changed or allow_prep_rebind:
            return {"HOT": [], "WARM": [], "COLD": []}, "PREP_REBIND_UNVERIFIED"
    except (OSError, ValueError, TypeError, KeyError, AttributeError):
        if allow_prep_rebind:
            return {"HOT": [], "WARM": [], "COLD": []}, "PREP_REBIND_UNVERIFIED"
    return lanes, state




def diagnose_locked_prep_readback_failure(*, env: str, scope: str,
                                          trade_date: str, contract: dict,
                                          now_epoch: float | None = None,
                                          base: str | Path = "runtime/private") -> str:
    """Classify immutable PREP failure without granting or altering BUY rights.

    This is diagnostic only: the canonical reader below still rejects every
    non-PREP_VALID lock. Never log raw account identity, broker payloads or
    the original manifest JSON.
    """
    try:
        path = priority_manifest_path(
            env=env, scope=scope, trade_date=trade_date, base=base,
        ).with_suffix(".prep.json")
        if not path.is_file():
            return "PREP_LOCK_FILE_MISSING"
        if path.stat().st_size > 65536:
            return "PREP_LOCK_SCHEMA_INVALID"
        payload = json.loads(path.read_text(encoding="utf-8"))
        if (not isinstance(payload, dict) or
                payload.get("schema") != "US_PREP_COLLECTION_PRIORITY_V2" or
                payload.get("owner") != "US_STANDARD" or
                payload.get("env") != env or
                payload.get("market") != "US" or
                payload.get("kind") != "COLLECTION_PRIORITY"):
            return "PREP_LOCK_SCHEMA_INVALID"
        if payload.get("trade_date") != trade_date:
            return "PREP_LOCK_DATE_MISMATCH"
        if payload.get("trading_epoch_id") != scope.rsplit(":", 1)[-1]:
            return "PREP_LOCK_EPOCH_MISMATCH"
        expected_scope_hash = hashlib.sha256((env + ":" + scope).encode()).hexdigest()
        if payload.get("scope_sha256") != expected_scope_hash:
            return "PREP_LOCK_ACCOUNT_MISMATCH"
        now = time.time() if now_epoch is None else float(now_epoch)
        if not math.isfinite(now):
            return "PREP_LOCK_SCHEMA_INVALID"
        created, expiry = float(payload["created_epoch"]), float(payload["expires_epoch"])
        if not all(math.isfinite(x) for x in (created, expiry)):
            return "PREP_LOCK_SCHEMA_INVALID"
        if expiry < now:
            return "PREP_LOCK_EXPIRED"
        if payload.get("final30_digest") != contract.get("final30_hash"):
            return "PREP_LOCK_FINAL30_HASH_MISMATCH"
        if payload.get("prep_contract_hash") != _prep_collection_contract_hash(contract):
            return "PREP_LOCK_CONTRACT_HASH_MISMATCH"
        members = payload.get("members")
        if not isinstance(members, list):
            return "PREP_LOCK_SCHEMA_INVALID"
        expected_hash = hashlib.sha256(json.dumps(
            members, sort_keys=True, separators=(",", ":"), allow_nan=False
        ).encode()).hexdigest()
        if payload.get("member_digest") != expected_hash:
            return "PREP_LOCK_MEMBER_HASH_MISMATCH"
        return "PREP_LOCK_READBACK_FAILED"
    except (OSError, ValueError, TypeError, KeyError, OverflowError,
            AttributeError, json.JSONDecodeError):
        return "PREP_LOCK_SCHEMA_INVALID"



def locked_prep_entry_pairs(*, env: str, scope: str, trade_date: str,
                            base: str | Path = "runtime/private",
                            now_epoch: float | None = None) -> set[tuple[str, str]]:
    """Fail closed unless PREP-scored rows and scoped day-long lock agree.

    Collection selection is not order permission. A canonical entry tick still
    checks the fresh position, strategy, risk, account reservation and broker.
    """
    from trader.us.path_contract import us_prep_contract_path, us_final30_scored_path
    from trader.us.prep_contract import _compute_final30_hash
    try:
        contract = json.loads(us_prep_contract_path(trade_date).read_text(encoding="utf-8"))
        scored = json.loads(us_final30_scored_path(trade_date).read_text(encoding="utf-8"))
    except FileNotFoundError as exc:
        raise ValueError("US_LOCKED_PREP_SOURCE_INVALID:PREP_LOCK_FILE_MISSING") from exc
    except (OSError, ValueError, TypeError, json.JSONDecodeError) as exc:
        raise ValueError("US_LOCKED_PREP_SOURCE_INVALID:PREP_LOCK_SCHEMA_INVALID") from exc
    if not isinstance(contract, dict) or not isinstance(scored, dict):
        raise ValueError("US_LOCKED_PREP_SOURCE_INVALID:PREP_LOCK_SCHEMA_INVALID")
    rows = scored.get("final30_scored")
    if not isinstance(rows, list) or len(rows) > 30:
        raise ValueError("US_LOCKED_PREP_SOURCE_INVALID:PREP_LOCK_SCHEMA_INVALID")
    if scored.get("trade_date") != trade_date or scored.get("env") != env:
        raise ValueError("US_LOCKED_PREP_SOURCE_INVALID:PREP_LOCK_DATE_MISMATCH")
    if contract.get("final30_hash") != _compute_final30_hash({"final30_scored": rows}):
        raise ValueError("US_LOCKED_PREP_SOURCE_INVALID:PREP_LOCK_FINAL30_HASH_MISMATCH")
    pairs = standard_entry_pairs(rows)
    lanes, state = load_preminute_priority(
        env=env, scope=scope, trade_date=trade_date, pairs=pairs,
        base=base, now_epoch=now_epoch, prep_only=True, verified_prep_contract=contract)
    if state != "PREP_VALID" or len(lanes["HOT"]) > 4 or len(lanes["WARM"]) > 4:
        reason = diagnose_locked_prep_readback_failure(
            env=env, scope=scope, trade_date=trade_date, contract=contract,
            now_epoch=now_epoch, base=base,
        )
        LOG.error("[US_ENTRY][PREP_LOCK_NOT_VERIFIED] code=%s action=BLOCK_STANDARD_NEW_BUY",
                  reason)
        raise ValueError("US_LOCKED_PREP_NOT_VERIFIED:" + reason)
    frozen = set(lanes["HOT"] + lanes["WARM"])
    if len(frozen) != len(lanes["HOT"]) + len(lanes["WARM"]) or len(frozen) > 8:
        raise ValueError("US_LOCKED_PREP_DUPLICATE_OR_OVERCAP")
    return frozen


def next_priority_pair(
    lanes: dict[str, list[tuple[str, str]]],
    *, slot: int, offsets: dict[str, int],
    promoted_hot: set[tuple[str, str]] | None = None,
    last_hot_attempt: dict[tuple[str, str], float] | None = None,
    now_mono: float | None = None,
    poll_interval_sec: float = 10.0,
) -> tuple[tuple[str, str], str] | None:
    """Alternate HOT/WARM; never schedule COLD entry collection.

    Attempt time is scheduling evidence, not proof of a fresh completed bar.
    An overdue established symbol wins over repeated promotions. The next
    ordinary HOT slot still honors unattempted promotions and rotation.
    """
    if any(len(lanes.get(tier) or []) > cap for tier, cap in (("HOT", 4), ("WARM", 4), ("COLD", 30))):
        return None
    schedule = ("HOT", "WARM")
    preferred = schedule[slot % len(schedule)]
    tier = preferred if lanes.get(preferred) else ("WARM" if preferred == "HOT" else "HOT")
    lane = lanes.get(tier) or []
    if not lane:
        return None
    pos = offsets.get(tier, 0)
    offsets[tier] = pos + 1
    if tier == "HOT":
        rotated = [lane[(pos + i) % len(lane)] for i in range(len(lane))]
        if last_hot_attempt is not None and now_mono is not None:
            # Reserve one normal poll interval before the 60s attempt
            # target. This is admission priority, not a latency guarantee.
            cutoff = now_mono - max(0.0, 60.0 - max(0.0, poll_interval_sec))
            due = [pair for pair in rotated if pair in last_hot_attempt
                   and last_hot_attempt[pair] <= cutoff]
            if due:
                return min(due, key=lambda pair: last_hot_attempt[pair]), tier
            unseen = [pair for pair in rotated if pair not in last_hot_attempt]
            if unseen:
                return next((pair for pair in unseen if pair in (promoted_hot or set())), unseen[0]), tier
        if promoted_hot:
            for candidate in rotated:
                if candidate in promoted_hot:
                    return candidate, tier
    return lane[pos % len(lane)], tier


def _minute_repair_targets(db, *, trade_date, symbol, requested_at):
    """Separate missing completed bars from quarantined native conflicts."""
    from datetime import timedelta
    present = {b["time_et"] for b in load_bars(db, trade_date=trade_date, symbol=symbol)}
    conflicts = {row[0] for row in db.execute(
        "SELECT DISTINCT minute_et FROM bar_conflicts WHERE trade_date=? AND symbol=? "
        "AND owner='US_STANDARD' AND status='UNRESOLVED'", (trade_date, symbol.upper()))}
    opening = requested_at.replace(hour=9, minute=30, second=0, microsecond=0)
    # Detect gaps across the *whole* regular session, not just the opening
    # 30 and latest four minutes; actual repair I/O remains capped per slot.
    elapsed = min(390, max(0, int((requested_at-opening).total_seconds() // 60)))
    expected = {(opening + timedelta(minutes=i)).isoformat() for i in range(elapsed)}
    latest_boundary = requested_at.replace(second=0, microsecond=0)
    expected.update(at.isoformat() for i in range(1,5)
                    if (at := latest_boundary - timedelta(minutes=i)) >= opening)
    return expected - present - conflicts, conflicts


def collect_hot_minutes(client, db, *, symbol, exchange, trade_date,
                        repair_due: bool, still_hot, max_pages: int = 4, clock=None) -> dict:
    """Latest first, then bounded native pages for a locked HOT/WARM symbol."""
    cursor = ""
    seen = set()
    requests = changed = 0
    native_received = parsed_completed = 0
    missing = conflicts = None
    clock = clock or time.monotonic
    deadline = clock() + 8.0
    while requests < max(1, min(4, int(max_pages))) and clock() < deadline:
        if not still_hot() or clock() >= deadline:
            break
        page = client.get_us_intraday_1m_page(
            symbol, exchange, before_key=cursor, deadline_monotonic=deadline,
        )
        requests += 1
        requested_at = page["requested_at"].astimezone(NY)
        if requested_at.date().isoformat() != trade_date:
            break
        native_received += len(page["rows"])
        parsed_completed += len(normalize_bars(page["rows"], trade_date=trade_date,
                                                now_et=requested_at))
        changed += persist_bars(db, trade_date=trade_date, symbol=symbol,
                                owner="US_STANDARD", native_rows=page["rows"],
                                now_et=requested_at, observation_id=page["observation_id"],
                                observed_epoch=page["observed_epoch"])
        if repair_due:
            missing, conflicts = _minute_repair_targets(
                db, trade_date=trade_date, symbol=symbol, requested_at=requested_at)
        if not repair_due or clock() >= deadline:
            break
        targets = missing | conflicts
        next_key = str(page.get("next_key") or "")
        # KEYB is derived from the actual preceding response, never a
        # fabricated anchor. Only continue if unresolved evidence is older.
        if (not targets or not next_key or next_key in seen
                or next_key[:8] != trade_date.replace("-", "")
                or (cursor and next_key >= cursor)
                or min(datetime.fromisoformat(t).strftime("%Y%m%d%H%M%S") for t in targets) > next_key):
            break
        seen.add(next_key)
        cursor = next_key
        LOG.info("[US_OPENING_OBSERVER][HISTORICAL_REPAIR] symbol=%s cursor=%s targets=%d",
                 symbol, cursor, len(targets))
    return {"requests": requests, "changed": changed,
            "native_received": native_received, "parsed_completed": parsed_completed,
            "missing_targets": len(missing) if missing is not None else None,
            "conflict_targets": len(conflicts) if conflicts is not None else None}



# Across completed minute boundaries, never start a second physical KIS
# query batch while an earlier slow request is still alive. A stuck native
# read can only defer new market data; it must not cause duplicate bursts.
_NATIVE_BATCH_INFLIGHT = threading.Lock()


def collect_locked_native_minute_batch(
    *, pairs, client_factory, db, trade_date, still_eligible,
    deadline_sec: float = 9.0, max_workers: int = 2,
    monotonic=None,
) -> dict:
    """P02: one native KIS 1m GET per frozen member, one SQLite writer.

    Network GETs can overlap within strict caps, but KIS clients are NOT
    shared across threads (their request deadline is mutable). Every GET
    still uses the account-wide shared limiter, which yields to urgent SELL.
    This reduces serial per-symbol slot delay; it is not a <=5s SLA promise.
    An incomplete/failed request stays visibly missing, never synthesized.
    """
    from concurrent.futures import ThreadPoolExecutor, as_completed
    mono = monotonic or time.monotonic
    eligible = list(dict.fromkeys(pairs or []))
    if (not eligible or len(eligible) > 8
            or any(not isinstance(pair, tuple) or len(pair) != 2
                   or not all(isinstance(v, str) and v for v in pair)
                   for pair in eligible)
            or not callable(client_factory) or not callable(still_eligible)):
        return {"status": "INVALID_LOCKED_BATCH", "requested": 0, "persisted": 0,
                "failed": 0, "deferred": 0}
    deadline = mono() + max(1.0, min(12.0, float(deadline_sec)))
    workers = max(1, min(4, int(max_workers)))
    selected = [pair for pair in eligible if still_eligible(pair)]
    if not selected:
        return {"status": "NO_VERIFIED_MEMBERS", "requested": 0,
                "persisted": 0, "failed": 0, "deferred": 0}

    def fetch(pair):
        # A separate native client per task prevents sharing mutable
        # _stage_deadline or token state across network threads.
        client = client_factory()
        attempts = 0
        while mono() < deadline and attempts < 32:
            if not still_eligible(pair):
                return pair, None
            attempts += 1
            try:
                return pair, client.get_us_intraday_1m_page(
                    pair[0], pair[1], deadline_monotonic=deadline,
                )
            except Exception as exc:
                # A read-only KIS background slot MUST defer to an urgent
                # SELL instead of weakening the account-scoped rate limiter.
                # Only this exact pre-HTTP limiter deferral is retryable.
                from trader.us.execution.shared_kis_limiter import (
                    SharedLimiterUnavailable,
                )
                cause = exc
                deferred = False
                for _ in range(5):
                    if cause is None:
                        break
                    if (isinstance(cause, SharedLimiterUnavailable)
                            and str(cause) == "shared_KIS_background_deferred"):
                        deferred = True
                        break
                    cause = getattr(cause, "__cause__", None)
                if not deferred:
                    raise
                remain = deadline - mono()
                if remain <= 0.05:
                    break
                time.sleep(min(0.22, max(0.01, remain)))
        return pair, None

    from concurrent.futures import TimeoutError as FutureTimeout
    if not _NATIVE_BATCH_INFLIGHT.acquire(blocking=False):
        return {
            "status": "PRIOR_BATCH_STILL_IN_FLIGHT", "members": len(selected),
            "requested": 0, "persisted": 0, "failed": 0,
            "deferred": len(selected), "overdue": len(selected),
        }
    requested = persisted = failed = deferred = 0
    overdue = 0
    processed_futures = set()
    pool = ThreadPoolExecutor(max_workers=workers)
    futures = {}
    # Completion callbacks retain the guard until every physical task has
    # ended, even after this invocation returns at its hard deadline.
    # Callbacks never write SQLite or publish a trading evaluation.
    uncompleted = set()
    guard = threading.Lock()

    def _batch_member_finished(future):
        with guard:
            uncompleted.discard(future)
            if not uncompleted and _NATIVE_BATCH_INFLIGHT.locked():
                _NATIVE_BATCH_INFLIGHT.release()

    try:
        # Submit and record every future first, then attach callbacks. The
        # done callback may run inline if an ultra-fast fetch already ended.
        futures = {pool.submit(fetch, pair): pair for pair in selected}
        with guard:
            uncompleted.update(futures)
        for future in futures:
            future.add_done_callback(_batch_member_finished)
        try:
            for future in as_completed(
                futures, timeout=max(0.0, deadline - mono()),
            ):
                pair = futures[future]
                processed_futures.add(future)
                try:
                    fetched, page = future.result()
                    if fetched != pair or page is None:
                        deferred += 1
                        continue
                    requested += 1
                    if (not still_eligible(pair) or
                            page["requested_at"].astimezone(NY).date().isoformat() != trade_date):
                        deferred += 1
                        continue
                    # Each verified response is persisted immediately, not
                    # after every other HOT/WARM member has finished.
                    persisted += persist_bars(
                        db, trade_date=trade_date, symbol=pair[0],
                        owner="US_STANDARD", native_rows=page["rows"],
                        now_et=page["requested_at"].astimezone(NY),
                        observation_id=page["observation_id"],
                        observed_epoch=page["observed_epoch"],
                    )
                except Exception as exc:
                    failed += 1
                    LOG.warning(
                        "[US_1M][LOCKED_BATCH_MEMBER_UNVERIFIED] symbol=%s type=%s "
                        "action=NO_ORDER", pair[0], type(exc).__name__,
                    )
        except FutureTimeout:
            overdue = sum(not f.done() for f in futures)
            # A completed result not yet handled by the SQLite writer is
            # ALSO unverified; never report a false 8/8 or OK.
            deferred += len(futures) - len(processed_futures)
            LOG.warning(
                "[US_1M][BATCH_DEADLINE] overdue=%d unpersisted=%d total=%d "
                "action=SKIP_OVERDUE_NO_SYNTHETIC_BAR_NO_OVERLAP",
                overdue, len(futures) - len(processed_futures), len(futures),
            )
    finally:
        # Timeout must NOT block on still-running workers. Their per-request
        # deadline remains enforced by KisUSClient._request_budget, and the
        # completion guard prevents a newer batch until physical GETs exit.
        pool.shutdown(wait=False, cancel_futures=True)
        if not futures:
            with guard:
                if _NATIVE_BATCH_INFLIGHT.locked():
                    _NATIVE_BATCH_INFLIGHT.release()
    return {
        "status": "OK" if not failed and not deferred else "PARTIAL",
        "members": len(selected), "requested": requested,
        "persisted": persisted, "failed": failed, "deferred": deferred,
        "overdue": overdue,
        "elapsed_ms": round(max(0.0, mono() - (deadline - max(1.0, min(12.0, float(deadline_sec))))) * 1000, 1),
    }



def repair_retry_delay(result):
    """A successful GET is not proof of repaired coverage.

    Retry missing bars on the next ordinary eligible HOT slot, but never
    accelerate conflict observation beyond its existing 60s spacing.
    """
    missing = result.get("missing_targets")
    conflicts = result.get("conflict_targets")
    if result.get("requests",0) <= 0 or missing is None or conflicts is None:
        return None
    if missing:
        return 0.0
    if conflicts:
        return 60.0
    return 120.0


def start_prep_observer(*, env: str, scope: str, trade_date: str, rows: list[dict],
                        now_et=None, base="runtime/private", log_base="runtime/logs"):
    """Launch the existing singleton READ-ONLY observer after verified PREP.

    No new broker client/order authority; the child owns its existing lock.
    AM/PM keep their existing recovery launch in case the child died.
    """
    from datetime import date
    from trader.us.market_calendar import is_us_trading_day, regular_close_time_for_date
    import subprocess
    import tempfile
    now_et = now_et or datetime.now(NY)
    day = date.fromisoformat(trade_date)
    if (env != "practice" or now_et.tzinfo is None
            or now_et.astimezone(NY).date() != day or not is_us_trading_day(day)
            or now_et.astimezone(NY).time() >= regular_close_time_for_date(day)):
        return None
    pairs = standard_entry_pairs(rows)
    if not pairs:
        return None
    key = hashlib.sha256((env + ":" + scope).encode()).hexdigest()[:20]
    # The PREP launcher must publish the child manifest in the same
    # repository-root private store used by the actual day-lock reader.
    # A relative base is never interpreted from the launcher's CWD.
    root = store_path(
        env=env, account_scope=scope, trade_date=trade_date,
        base=base,
    ).parent
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    watchlist = root / ("us-opening-watchlist-" + key + "-" + trade_date + ".json")
    temp_name = None
    try:
        with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=root,
                                         delete=False) as handle:
            temp_name = handle.name
            json.dump([{"symbol": sym, "exchange": exch} for sym,exch in pairs], handle)
        os.replace(temp_name, watchlist)
    finally:
        if temp_name:
            Path(temp_name).unlink(missing_ok=True)
    log_dir = Path(log_base)
    if not log_dir.is_absolute():
        log_dir = _US_PROJECT_ROOT / log_dir
    log_dir.mkdir(parents=True, exist_ok=True)
    path = log_dir / ("us-opening-observer-" + trade_date + "-" + key + ".log")
    flags = os.O_CREAT | os.O_APPEND | os.O_WRONLY | os.O_NOFOLLOW
    # Keep the scan-only restriction out of the read-only observer.
    child_env = dict(os.environ)
    child_env.pop("US_PREP_SCAN_NO_WS", None)
    with os.fdopen(os.open(path, flags, 0o600), "a", encoding="utf-8") as stream:
        return subprocess.Popen(
            [sys.executable, "-m", "trader.us.entry_timing.opening_observer",
             "--env", env, "--scope", scope, "--trade-date", trade_date,
             "--parent-pid", str(os.getpid()), "--watchlist-file", str(watchlist),
             "--continuous"],
            env={**child_env, "KIS_ENV":"practice", "DRY_RUN":"1",
                 "ALLOW_REAL_ORDER":"0", "US_KIS_ORDER_ALLOWED":"0",
                 "TRADING_REGION":"US", "US_ORDER_ARMED":"0",
                 "LIVE_TRADING_ENABLED":"0", "US_LIVE_TRADING_ENABLED":"0"},
            stdin=subprocess.DEVNULL, stdout=stream, stderr=stream,
            close_fds=True, start_new_session=True,
        )


def _run_hot_quote_observer(*, stop, session_valid, env, scope, trade_date,
                            pairs, continuous, quote_reader, path, collection_rank=None):
    """Watch collector quotes even while the native minute reader is blocked."""
    from trader.us.entry_timing.hot_event_evaluator import poll_hot_events, refresh_collection_rank
    from trader.marketdata.us_ws_collector import get_quotes_many
    from trader.us.market_calendar import regular_close_time_for_date

    seen = {}
    next_rank_refresh=0.0
    db = sqlite3.connect(path, timeout=0.1)
    try:
        while not stop.is_set():
            now = datetime.now(NY)
            if now.date().isoformat() != trade_date or now.time() >= regular_close_time_for_date(now.date()):
                break
            if session_valid() and (now.hour, now.minute) >= (10, 0):
                try:
                    lanes, state = collection_priorities(
                        env=env, scope=scope, trade_date=trade_date, pairs=pairs,
                        now_epoch=now.timestamp(), allow_prep_rebind=continuous)
                    if state in {"VALID", "PREP_VALID"}:
                        poll_hot_events(db, env=env, scope=scope, trade_date=trade_date,
                                        hot_pairs=lanes["HOT"] + lanes["WARM"], now_et=now, quote_reader=quote_reader,
                                        seen=seen, live_clock=lambda: datetime.now(NY))
                        # No intraday dynamic re-ranking: PREP membership and
                        # HOT/WARM tiers remain locked for this session.
                    else:
                        seen.clear()
                except Exception as exc:
                    db.rollback()
                    LOG.warning("[US_HOT_EVENT][UNAVAILABLE] error=%s action=NO_ORDER", type(exc).__name__)
            else:
                seen.clear()
            stop.wait(1.0)
    finally:
        db.close()


def run_observer(*, env: str, trade_date: str, scope: str,
                 parent_pid: int, watchlist: list[dict],
                 min_interval_sec: float = 10.0,
                 max_runtime_sec: float = 12.0 * 60.0 * 60.0,
                 continuous: bool = False) -> int:
    if env != "practice" or (not continuous and parent_pid < 2):
        return 2
    # The child cannot submit, cancel, or route orders. Existing KIS client
    # maintains its own practice-only guard; process permission also denies it.
    os.environ.update({
        "KIS_ENV": "practice", "DRY_RUN": "1", "ALLOW_REAL_ORDER": "0",
        "US_KIS_ORDER_ALLOWED": "0", "TRADING_REGION": "US",
        "US_ORDER_ARMED": "0", "LIVE_TRADING_ENABLED": "0",
        "US_LIVE_TRADING_ENABLED": "0",
        "US_OPENING_OBSERVER_READ_ONLY": "1",
        "US_SHARED_KIS_LIMITER_ENABLED": "1",
    })
    from trader.us.market_calendar import is_us_trading_day, regular_close_time_for_date
    from datetime import date
    day = date.fromisoformat(trade_date)
    if not is_us_trading_day(day):
        LOG.info("[US_OPENING_OBSERVER][HOLIDAY] date=%s action=NO_COLLECTION", trade_date)
        return 0
    close_time = regular_close_time_for_date(day)
    pairs = standard_entry_pairs(watchlist)
    if not pairs:
        LOG.warning("[US_OPENING_OBSERVER][NO_WATCHLIST] action=NO_ORDER")
        return 2
    from trader.us.execution.kis_us_client import KisUSClient
    from trader.marketdata.us_ws_collector import get_quote, subscribe_many, ensure_started
    db = open_store(store_path(env=env, account_scope=scope, trade_date=trade_date))
    client = KisUSClient(env="practice", offline=False)
    ws_on = os.getenv("US_WS_COLLECTOR_ENABLED", "0") == "1"
    next_subscription_refresh = 0.0
    next_opening_audit = 0.0
    # Eight eligible symbols x seven-second ordinary slots = 56s
    # before HTTP/server delay; measure misses instead of asserting SLA.
    interval = max(6.0, float(min_interval_sec))
    start = time.monotonic()
    next_poll = 0.0
    event_stop = threading.Event()
    event_worker = None
    from trader.us.entry_timing.hot_event_evaluator import CollectionRankState, collection_manifest
    collection_rank=CollectionRankState()
    def dynamic_lanes(lanes):
        # PREP membership and tier stay fixed all day. Price-specific hints
        # can change assessment urgency, never the locked collection lanes.
        return lanes
    pointer = 0
    priority_offsets = {"HOT": 0, "WARM": 0, "COLD": 0}
    last_priority_state = None
    next_repair_by_symbol = {}
    previous_hot = set()
    promoted_hot = set()
    last_hot_attempt = {}
    next_epoch_check = 0.0
    epoch_verified = not continuous
    fetch_enabled = os.getenv("US_OPENING_OBSERVER_BAR_FETCH_ENABLED", "1") == "1"
    # Practice-only locked PREP burst. Explicit 0 restores prior serial
    # collector. A missing PREP lock never upgrades to a dynamic universe.
    batch_enabled = (
        fetch_enabled
        and os.getenv("US_LOCKED_PREP_UNIVERSE_ENABLED", "0") == "1"
        and os.getenv("US_OPENING_NATIVE_BATCH_ENABLED", "1") == "1"
    )
    last_batch_minute = ""
    try:
        while (continuous or os.getppid() == parent_pid) and time.monotonic() - start <= max_runtime_sec:
            now_et = datetime.now(NY)
            if now_et.date().isoformat() != trade_date or now_et.time() >= close_time:
                break
            if continuous and time.monotonic() >= next_epoch_check:
                epoch_verified = False
                next_epoch_check = time.monotonic() + 60.0
                try:
                    from trader.db.trading_epoch import active_trading_epoch_id
                    active = active_trading_epoch_id(env="practice", required=True)
                    epoch_verified = bool(active and scope.rsplit(":", 1)[-1] == str(active))
                    if not epoch_verified:
                        LOG.warning("[US_OPENING_OBSERVER][EPOCH_CHANGED] action=STOP_COLLECTION")
                        break
                except Exception as exc:
                    epoch_verified = False
                    LOG.warning("[US_OPENING_OBSERVER][EPOCH_UNVERIFIED] type=%s action=PAUSE_COLLECTION", type(exc).__name__)
            if not epoch_verified:
                time.sleep(2.0)
                continue
            if (now_et.hour, now_et.minute) < (9, 25):
                time.sleep(2.0)
                continue
            if ws_on and event_worker is None:
                # Dedicated collector IPC and local SQLite connection. The
                # main thread retains the native minute client and its quota.
                def session_valid():
                    if continuous:
                        return epoch_verified and time.monotonic() < next_epoch_check
                    return os.getppid() == parent_pid
                event_worker = threading.Thread(
                    name="us-hot-quote-observer", daemon=True, target=_run_hot_quote_observer,
                    kwargs=dict(stop=event_stop, session_valid=session_valid, env=env, scope=scope,
                                trade_date=trade_date, pairs=pairs, continuous=continuous,
                                quote_reader=lambda sym, exch: get_quote(
                                    sym, exch, env=env, max_age_sec=5, timeout_sec=.11),
                                path=store_path(env=env, account_scope=scope, trade_date=trade_date),
                                collection_rank=collection_rank))
                event_worker.start()
            if time.monotonic() < next_poll:
                time.sleep(min(1.0, next_poll - time.monotonic()))
                continue
            # Collector starts asynchronously; subscription warmup must
            # retry after readiness/reconnect, not fire once and disappear.
            lanes, priority_state = collection_priorities(
                env=env, scope=scope, trade_date=trade_date,
                pairs=pairs, now_epoch=time.time(), allow_prep_rebind=continuous,
            )
            lanes=dynamic_lanes(lanes)
            # Real persisted bar coverage across all selected members, not
            # just the one symbol fetched in this rate-limited collector slot.
            if ((now_et.hour, now_et.minute) >= (10, 0)
                    and priority_state in {"PREP_VALID", "PREP_OBSERVATION_ONLY"}
                    and time.monotonic() >= next_opening_audit):
                next_opening_audit = time.monotonic() + 60.0
                try:
                    coverage = opening_locked_coverage(
                        db, trade_date=trade_date, lanes=lanes)
                    LOG.info("[US_1M][OPENING_COVERAGE] payload=%s",
                             json.dumps(coverage, sort_keys=True, allow_nan=False))
                except (ValueError, OSError, sqlite3.Error) as exc:
                    LOG.warning("[US_1M][OPENING_COVERAGE_UNAVAILABLE] type=%s "
                                "action=DATA_WAIT", type(exc).__name__)
            if ws_on and time.monotonic() >= next_subscription_refresh:
                try:
                    ensure_started(env=env, offline=False)
                except Exception as exc:
                    LOG.warning("[US_OPENING_OBSERVER][COLLECTOR_START_WARN] type=%s", type(exc).__name__)
                from trader.us.symbols import resolve_quote_exchange
                benchmark_pairs = [(sym, resolve_quote_exchange(sym)) for sym in ("SPY","QQQ","SMH")]
                # Benchmark subscriptions are independent of the entry shortlist.
                # Do not bulk-prewarm COLD ahead of held/exit-owner quotes.
                targets = list(dict.fromkeys(benchmark_pairs + lanes["HOT"] + lanes["WARM"]))
                for _i in range(0, len(targets), 16):
                    subscribe_many(targets[_i:_i + 16], env=env, timeout_sec=0.3)
                next_subscription_refresh = time.monotonic() + 30.0
            if (now_et.hour, now_et.minute) < (9, 30):
                time.sleep(2.0)
                continue
            if batch_enabled and priority_state in {"PREP_VALID", "PREP_OBSERVATION_ONLY"}:
                # Align each eight-member native read to a completed NY
                # minute. One GET per frozen member per minute; never open
                # extra independent polling paths to the same native source.
                from datetime import timedelta
                boundary = now_et.replace(second=0, microsecond=0)
                completed_minute = boundary - timedelta(minutes=1)
                opening_at = now_et.replace(
                    hour=9, minute=30, second=0, microsecond=0,
                )
                if completed_minute >= opening_at and now_et.second >= 1:
                    bucket = completed_minute.isoformat()
                    if bucket != last_batch_minute:
                        last_batch_minute = bucket
                        frozen_pairs = list(lanes["HOT"] + lanes["WARM"])
                        frozen_tiers = {
                            pair: "HOT" if pair in lanes["HOT"] else "WARM"
                            for pair in frozen_pairs
                        }
                        def _batch_member_valid(pair):
                            if not epoch_verified:
                                return False
                            live = datetime.now(NY)
                            if (live.date().isoformat() != trade_date
                                    or live.time() >= close_time):
                                return False
                            current, state = collection_priorities(
                                env=env, scope=scope, trade_date=trade_date,
                                pairs=pairs, now_epoch=live.timestamp(),
                                allow_prep_rebind=False,
                            )
                            return (
                                state in {"PREP_VALID", "PREP_OBSERVATION_ONLY"}
                                and pair in current[frozen_tiers[pair]]
                            )
                        # KIS client carries mutable request deadline;
                        # creating a separate client per task is mandatory.
                        summary = collect_locked_native_minute_batch(
                            pairs=frozen_pairs, client_factory=lambda:
                                KisUSClient(env="practice", offline=False),
                            db=db, trade_date=trade_date,
                            still_eligible=_batch_member_valid,
                            deadline_sec=float(os.getenv(
                                "US_OPENING_NATIVE_BATCH_DEADLINE_SEC", "9",
                            )),
                            max_workers=int(os.getenv(
                                "US_OPENING_NATIVE_BATCH_WORKERS", "2",
                            )),
                        )
                        LOG.info(
                            "[US_1M][LOCKED_NATIVE_BATCH] minute_et=%s "
                            "hot=%d warm=%d summary=%s order_submit=0",
                            bucket, len(lanes["HOT"]), len(lanes["WARM"]),
                            json.dumps(summary, sort_keys=True),
                        )
                # Keep normal observer alive across minute boundaries even
                # though native GET is no longer serial per seven-second slot.
                next_poll = time.monotonic() + min(
                    1.0, max(0.1, 60.0 - now_et.second),
                )
                continue
            if pointer == 0 or priority_state != last_priority_state:
                LOG.info(
                    "[US_OPENING_OBSERVER][PRIORITY_SCOPE] state=%s hot=%d warm=%d cold=%d "
                    "source=PREMINUTE_NOT_ORDER_AUTHORITY",
                    priority_state, len(lanes["HOT"]), len(lanes["WARM"]),
                    len(lanes["COLD"]),
                )
            last_priority_state = priority_state
            current_hot = set(lanes["HOT"])
            promoted_hot.intersection_update(current_hot)
            promoted_hot.update(current_hot - previous_hot)
            previous_hot = current_hot
            # A demoted or removed symbol must not inherit a previous HOT
            # attempt deadline when it later earns a new HOT admission.
            last_hot_attempt = {pair: at for pair, at in last_hot_attempt.items()
                                if pair in current_hot}
            picked = next_priority_pair(lanes, slot=pointer, offsets=priority_offsets,
                                        promoted_hot=promoted_hot, last_hot_attempt=last_hot_attempt,
                                        now_mono=time.monotonic(), poll_interval_sec=interval)
            pointer += 1
            if picked is None:
                LOG.warning("[US_OPENING_OBSERVER][NO_COLLECTION_TARGET] action=NO_ORDER")
                next_poll = time.monotonic() + interval
                continue
            (symbol, exchange), tier = picked
            next_poll = time.monotonic() + interval
            quote = None
            try:
                quote = get_quote(symbol, exchange, env=env, timeout_sec=0.13)
                if quote:
                    persist_ws_sample(db, trade_date=trade_date,
                                      symbol=symbol, quote=quote)
            except (OSError, ValueError, RuntimeError) as exc:
                LOG.warning("[US_OPENING_OBSERVER][WS_MISS] symbol=%s error=%s",
                            symbol, type(exc).__name__)
            if not fetch_enabled:
                continue
            try:
                def _still_hot():
                    current, state = collection_priorities(env=env, scope=scope,
                        trade_date=trade_date, pairs=pairs, now_epoch=time.time(),
                        allow_prep_rebind=continuous)
                    current=dynamic_lanes(current)
                    live = datetime.now(NY)
                    return (epoch_verified and live.date().isoformat() == trade_date
                            and live.time() < close_time and state in {"VALID", "PREP_VALID", "PREP_OBSERVATION_ONLY"}
                            and (symbol, exchange) in current[tier])
                promoted = tier == "HOT" and (symbol, exchange) in promoted_hot
                repair_due = promoted or time.monotonic() >= next_repair_by_symbol.get(symbol, 0.0)
                # A failed/deferred native read must not consume the repair
                # cooldown. A newly promoted HOT symbol gets its first backfill
                # on a HOT slot without increasing the WARM/COLD request quota.
                if tier == "HOT" and _still_hot():
                    # Track attempted admission even if the native call fails;
                    # do not mistake it for a verified bar or retry endlessly.
                    attempted_at = time.monotonic()
                    previous_attempt = last_hot_attempt.get((symbol, exchange))
                    last_hot_attempt[(symbol, exchange)] = attempted_at
                    LOG.info("[US_OPENING_OBSERVER][HOT_ATTEMPT_INTERVAL] symbol=%s interval_sec=%s target_sec=60",
                             symbol, "UNKNOWN" if previous_attempt is None else round(attempted_at-previous_attempt, 3))
                result = collect_hot_minutes(client, db, symbol=symbol, exchange=exchange,
                    trade_date=trade_date, repair_due=repair_due, still_hot=_still_hot, max_pages=4 if tier == "HOT" else 2)
                delay = repair_retry_delay(result) if repair_due else None
                if delay is not None:
                    next_repair_by_symbol[symbol] = time.monotonic() + delay
                    promoted_hot.discard((symbol, exchange))
                    LOG.info("[US_OPENING_OBSERVER][REPAIR_OUTCOME] symbol=%s missing=%s conflicts=%s retry_after_sec=%s",
                             symbol,result["missing_targets"],result["conflict_targets"],delay)
                elif promoted:
                    LOG.info("[US_OPENING_OBSERVER][PROMOTION_REPAIR_DEFERRED] symbol=%s", symbol)
                _verified = load_bars(db, trade_date=trade_date, symbol=symbol)
                _now = datetime.now(NY)
                _opening = _now.replace(hour=9, minute=30, second=0, microsecond=0)
                _expected = min(390, max(0, int((_now - _opening).total_seconds() // 60)))
                LOG.info("[US_1M][DATA_PIPELINE_PROOF] symbol=%s tier=%s native_requests=%d "
                         "native_received=%d parsed_completed=%d new_verified_rows=%d "
                         "entry_reader_rows=%d expected_opening=%d source=KIS_OVERSEAS_1M action=NO_ORDER",
                         symbol, tier, result["requests"], result["native_received"],
                         result["parsed_completed"], result["changed"],
                         len(_verified), min(30, _expected))
                LOG.info("[US_1M][COLLECTION_PROGRESS] symbol=%s tier=%s "
                         "expected_bars=%d verified_bars=%d missing_targets=%s conflict_targets=%s",
                         symbol, tier, _expected, len(_verified),
                         result["missing_targets"], result["conflict_targets"])
                from trader.marketdata.opening_range_intelligence import analyze_opening_range
                summary = analyze_opening_range(
                    market="US", trade_date=trade_date, now=datetime.now(NY),
                    bars=_verified,
                    # Market-specific structural target must be provided by
                    # the actual strategy adapter before a ceiling is emitted.
                    quote=quote or {},
                )
                LOG.info("[US_OPENING_OBSERVER][OPENING_INTELLIGENCE] symbol=%s tier=%s %s",
                         symbol, tier, json.dumps(summary, sort_keys=True, allow_nan=False))
            except Exception as exc:
                # Missing bars must remain WAIT. Never block an unrelated SELL.
                LOG.warning("[US_OPENING_OBSERVER][BAR_UNAVAILABLE] symbol=%s error=%s",
                            symbol, type(exc).__name__)
    finally:
        event_stop.set()
        if event_worker is not None:
            event_worker.join(timeout=2.0)
        db.close()
    return 0


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--env", choices=["practice"], required=True)
    parser.add_argument("--trade-date", required=True)
    parser.add_argument("--scope", required=True)
    parser.add_argument("--parent-pid", type=int, required=True)
    parser.add_argument("--watchlist-file", type=Path, required=True)
    parser.add_argument("--continuous", action="store_true")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO)
    with args.watchlist_file.open(encoding="utf-8") as fh:
        rows = json.load(fh)
    if not isinstance(rows, list):
        return 2
    kwargs = dict(env=args.env, trade_date=args.trade_date, scope=args.scope,
                  parent_pid=args.parent_pid, watchlist=rows,
                  min_interval_sec=float(os.getenv("US_OPENING_OBSERVER_INTERVAL_SEC", "10")))
    if not args.continuous:
        return run_observer(**kwargs)
    # Linux/WSL process-held advisory lock, not a PID file. A second AM/PM
    # launcher exits without opening the DB or calling the broker. Never
    # unlink the lock file (which could allow separate locked inodes).
    import fcntl
    lock = store_path(env=args.env, account_scope=args.scope,
                      trade_date=args.trade_date).with_suffix(".observer.lock")
    fd = os.open(str(lock), os.O_CREAT | os.O_RDWR, 0o600)
    try:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            LOG.info("[US_OPENING_OBSERVER][ALREADY_RUNNING] action=NO_COLLECTION")
            return 0
        # PREP starts after daily candidate scans; early recovery must not
        # exhaust an arbitrary 8-hour daemon cap before normal market close.
        # The actual exchange close, date and active epoch still terminate it.
        return run_observer(**kwargs, continuous=True, max_runtime_sec=12*3600)
    finally:
        os.close(fd)


if __name__ == "__main__":
    sys.exit(main())
