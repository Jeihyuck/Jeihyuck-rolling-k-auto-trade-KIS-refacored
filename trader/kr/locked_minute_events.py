"""KR416: durable, non-authorizing completed-minute notifications for a locked PB1 PREP.

The observer may publish an authenticated native completed-bar notification.
Only the existing SERIAL PB1 loop may consume it and run the canonical engine.
This module never sends a KIS order or converts a price hint to an order permit.
"""
from __future__ import annotations

from trader.kr.regular_opening_clock import opening_clock
from datetime import datetime, time as dtime, timedelta
from hashlib import sha256
from pathlib import Path
import fcntl
import json
import logging
import os
import tempfile

from trader.kr.entry_priority_queue import (
    _canonical, _code, _collection_scope_ok, _scope_digest, load_prep_collection,
    prep_collection_path,
)
from trader.kr.opening_bar_contract import (
    KST, OpeningProofLockTimeout, _acquire_opening_proof_lock,
    clean_completed_bars, load_opening_proof,
)

LOG = logging.getLogger(__name__)
VERSION = "kr_p0_416_minute_events_v2"


def event_path(*, date: str, account_scope: str) -> Path:
    """Use the shared WSL repository runtime, not a process-specific temp root."""
    return prep_collection_path(date, account_scope).with_suffix(".minute-events.json")


def _load_events(*, date: str, account_scope: str, universe_hash: str,
                 trading_epoch_id: str) -> dict | None:
    try:
        body = json.loads(event_path(date=date, account_scope=account_scope).read_text(encoding="utf-8"))
        digest = body.pop("sha256", None)
        if (not isinstance(body, dict)
                or body.get("version") != VERSION
                or body.get("trade_date") != date
                or body.get("market") != "KR" or body.get("env") != "practice"
                or body.get("owner") != "PB1"
                or body.get("account_scope_hash") != _scope_digest(account_scope)
                or body.get("universe_hash") != universe_hash
                or not trading_epoch_id
                or body.get("trading_epoch_id") != trading_epoch_id
                or body.get("order_authorization") is not False
                or not isinstance(body.get("events"), dict)
                or digest != sha256(_canonical(body)).hexdigest()):
            return None
        body["sha256"] = digest
        return body
    except (ValueError, OSError, TypeError, KeyError, AttributeError):
        return None


def publish_completed_minute(*, date: str, account_scope: str, code: str,
                             observed_at: datetime, proof: dict | None) -> dict:
    """Publish one latest VERIFIED, completed, non-conflicting KIS bar per symbol.

    No event is written for an invalid PREP lock, an unknown origin, an
    incomplete/future/stale/contested candle, or a 09:30-before observation.
    """
    now = observed_at.astimezone(KST)
    symbol = _code(code)
    if (observed_at.tzinfo is None
            or now.date().isoformat() != date
            or not opening_clock(now.date(), 30) <= now.time() < dtime(15, 31)
            or not _collection_scope_ok(account_scope)
            or not symbol or symbol == "122630"):
        return {"state": "OUT_OF_SCOPE"}
    lock = load_prep_collection(date=date, account_scope=account_scope, now=now)
    if lock is None:
        return {"state": "PREP_INVALID"}
    tier = ("HOT" if symbol in lock["hot"] else
            "WARM" if symbol in lock["warm"] else None)
    if tier is None:
        return {"state": "OUTSIDE_LOCK"}
    if (not isinstance(proof, dict) or proof.get("env") != "practice"
            or proof.get("code") != symbol
            or proof.get("trade_date") != date
            or proof.get("source") != "KIS_FHKST03010200"
            or not proof.get("sha256")):
        return {"state": "UNVERIFIED_PROOF"}
    bars = clean_completed_bars(proof.get("bars") or [], now)
    if not bars:
        return {"state": "DATA_WAIT"}
    latest = datetime.fromisoformat(bars[-1]["timestamp"])
    if (latest.tzinfo is None or latest.date().isoformat() != date
            or latest.time() < opening_clock(now.date())
            or latest + timedelta(minutes=1) > now
            or (now - latest).total_seconds() > 180):
        return {"state": "STALE_OR_UNFINISHED"}
    if latest.isoformat() in set(proof.get("source_conflicts") or []):
        return {"state": "UNVERIFIED_PROOF"}
    event = {
        "code": symbol, "tier": tier,
        "bar_ts": latest.isoformat(), "proof_sha256": proof["sha256"],
        "observed_at": now.isoformat(),
        # Preserve the source PREP epoch, rather than tagging old native bars
        # with whichever epoch happens to be active at a later evaluation.
        "trading_epoch_id": lock["epoch"],
        "is_order_authorization": False,
    }
    path = event_path(date=date, account_scope=account_scope)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.with_suffix(".lock").open("a+b") as fd:
        try:
            _acquire_opening_proof_lock(fd, timeout_seconds=1.0)
        except OpeningProofLockTimeout:
            return {"state": "EVENT_LOCK_TIMEOUT"}
        try:
            if path.exists():
                body = _load_events(date=date, account_scope=account_scope,
                                    universe_hash=lock["universe_hash"],
                    trading_epoch_id=lock["epoch"])
                if body is None:
                    return {"state": "EVENT_STORE_UNTRUSTED"}
            else:
                body = {
                    "version": VERSION, "trade_date": date,
                    "market": "KR", "env": "practice", "owner": "PB1",
                    "account_scope_hash": _scope_digest(account_scope),
                    "universe_hash": lock["universe_hash"],
                    "trading_epoch_id": lock["epoch"],
                    "order_authorization": False, "events": {},
                }
            prior = body["events"].get(symbol) or {}
            if not isinstance(prior, dict):
                return {"state": "EVENT_STORE_UNTRUSTED"}
            prior_ts = prior.get("bar_ts")
            if prior_ts is not None:
                try:
                    previous = datetime.fromisoformat(prior_ts)
                    if previous.tzinfo is None:
                        return {"state": "EVENT_STORE_UNTRUSTED"}
                except (ValueError, TypeError):
                    return {"state": "EVENT_STORE_UNTRUSTED"}
                # A native-proof repair/readback can change the stored digest
                # without advancing the latest completed minute. Refresh that
                # notification, but never replay an older bar or re-authorize
                # a minute already consumed (the reader dedupes by bar_ts).
                if latest < previous or (
                    latest == previous
                    and prior.get("proof_sha256") == event["proof_sha256"]
                ):
                    return {"state": "UNCHANGED", "code": symbol, "tier": tier}
            body["events"][symbol] = event
            body.pop("sha256", None)
            body["sha256"] = sha256(_canonical(body)).hexdigest()
            temp_path = None
            try:
                with tempfile.NamedTemporaryFile(
                    mode="w", encoding="utf-8", dir=path.parent,
                    prefix="kr416-minute-", suffix=".tmp", delete=False,
                ) as tmp:
                    temp_path = tmp.name
                    json.dump(body, tmp, ensure_ascii=False, sort_keys=True)
                    tmp.flush()
                    os.fsync(tmp.fileno())
                os.replace(temp_path, path)
            finally:
                if temp_path and os.path.exists(temp_path):
                    os.unlink(temp_path)
        finally:
            fcntl.flock(fd.fileno(), fcntl.LOCK_UN)
    # Publish/verify time is measured against the original KIS 1m bar close,
    # never confused with eventual PB1 evaluation or broker order latency.
    _close_to_publish_ms = int(max(
        0.0, (now - (latest + timedelta(minutes=1))).total_seconds()
    ) * 1000)
    LOG.info(
        "[KR_LATENCY][BAR_CLOSE_TO_NATIVE_PUBLISH] code=%s tier=%s bar_ts=%s "
        "delay_ms=%s observed_at=%s source=KIS_FHKST03010200 "
        "usable_snapshot_sla=UNVERIFIED order_authorization=0",
        symbol, tier, event["bar_ts"], _close_to_publish_ms, now.isoformat(),
    )
    LOG.info("[KR_MINUTE_EVALUATION] code=%s tier=%s bar_ts=%s "
             "phase=EVENT_PERSISTED action=CANONICAL_REEVALUATE_REQUEST order_authorization=0",
             symbol, tier, event["bar_ts"])
    return {"state": "PUBLISHED", **event}


def read_new_verified_events(*, date: str, account_scope: str,
                             now: datetime, seen: dict[str, str]) -> list[dict]:
    """Return changed events, but verify their source store and native proof.

    This is a wake notification only. It must not be used as a final timing,
    risk, capital, ownership, quote freshness or order authorization verdict.
    """
    if (now.tzinfo is None or now.astimezone(KST).date().isoformat() != date
            or not opening_clock(now.astimezone(KST).date(), 30) <= now.astimezone(KST).time() < dtime(15, 5)
            or not _collection_scope_ok(account_scope)):
        return []
    lock = load_prep_collection(date=date, account_scope=account_scope, now=now)
    if not lock:
        return []
    body = _load_events(date=date, account_scope=account_scope,
                        universe_hash=lock["universe_hash"],
                        trading_epoch_id=lock["epoch"])
    if not body:
        return []
    accepted = []
    for symbol, event in body["events"].items():
        tier = ("HOT" if symbol in lock["hot"] else
                "WARM" if symbol in lock["warm"] else None)
        if (not isinstance(event, dict) or tier is None or event.get("code") != symbol
                or event.get("tier") != tier
                or event.get("trading_epoch_id") != lock["epoch"]
                or event.get("is_order_authorization") is not False):
            continue
        timestamp = event.get("bar_ts")
        _previous_seen = seen.get(symbol)
        _seen_stamp, _sep, _seen_digest = (
            _previous_seen.partition("|")
            if isinstance(_previous_seen, str) else ("", "", "")
        )
        # An existing same-minute native proof can be repaired. Re-check
        # the latest digest when a prior bar has the same timestamp but a
        # different validated revision. Legacy timestamp-only cursors still
        # suppress that same bar, preserving historical caller semantics.
        if (not isinstance(timestamp, str)
                or (_seen_stamp == timestamp and (
                    not _sep or _seen_digest == event.get("proof_sha256")))):
            continue
        try:
            at = datetime.fromisoformat(timestamp)
            if (at.tzinfo is None or at.astimezone(KST).date().isoformat() != date
                    or not 60 <= (now - at).total_seconds() <= 180):
                continue
            proof = load_opening_proof(
                env="practice", account_scope=account_scope,
                code=symbol, now=now, max_age_seconds=180,
            )
            if (not proof or proof.get("sha256") != event.get("proof_sha256")
                    or timestamp in set(proof.get("source_conflicts") or [])):
                continue
            bars = clean_completed_bars(proof.get("bars") or [], now)
            if not bars or bars[-1].get("timestamp") != timestamp:
                continue
            accepted.append(dict(event))
        except (ValueError, TypeError, AttributeError, OverflowError, OSError):
            continue
    return sorted(accepted, key=lambda row: (row["bar_ts"], row["code"]))
