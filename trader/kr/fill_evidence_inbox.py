"""KR PB1 practice native cumulative execution inbox.

Independent GET reader persists evidence; ONLY canonical PB1 reconcile_today
may apply it. No order submission, new economic writer or BUY authorization.
"""
from __future__ import annotations

from contextlib import closing
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
import hashlib
import json
import logging
import os
from pathlib import Path
import sqlite3
import time
from uuid import UUID
from zoneinfo import ZoneInfo

KST = ZoneInfo("Asia/Seoul")


def _json(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def scope_key(scope, day: date) -> str:
    if scope.env != "practice" or not scope.account_key or not scope.trading_epoch_id:
        raise ValueError("KR_INBOX_SCOPE_INVALID")
    return hashlib.sha256(_json(["KR", "PB1", scope.env, scope.account_key,
                                scope.trading_epoch_id, day.isoformat()]).encode()).hexdigest()


def inbox_path(scope, day: date, base: Path | None = None) -> Path:
    if base is None:
        from trader.runtime_paths import repo_root
        base = repo_root() / "runtime" / "kr" / "fill-evidence"
    return Path(base) / (day.isoformat() + "-" + scope_key(scope, day)[:32] + ".sqlite3")


def connect(path: Path):
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    if path.parent.is_symlink() or path.is_symlink():
        raise ValueError("KR_INBOX_SYMLINK")
    if path.parent.stat().st_uid != os.getuid() or path.parent.stat().st_mode & 0o077:
        raise ValueError("KR_INBOX_DIRECTORY_PERMISSIONS")
    db = sqlite3.connect(str(path), timeout=0.5)
    try:
        os.chmod(path, 0o600)
        db.execute("PRAGMA journal_mode=WAL")
        db.execute("PRAGMA synchronous=FULL")
        db.execute("""CREATE TABLE IF NOT EXISTS evidence (
            digest TEXT PRIMARY KEY, scope TEXT NOT NULL, identity TEXT NOT NULL,
            raw TEXT NOT NULL, received TEXT NOT NULL, committed TEXT,
            state TEXT NOT NULL DEFAULT 'PENDING')""")
        db.execute("CREATE INDEX IF NOT EXISTS kr_inbox_pending ON evidence(state,received)")
        db.execute("""CREATE TABLE IF NOT EXISTS replay_retry (
            digest TEXT PRIMARY KEY, next_attempt TEXT NOT NULL)""")
        db.execute("CREATE INDEX IF NOT EXISTS kr_inbox_order_pending ON evidence(identity,state,received)")
        db.commit()
        return db
    except BaseException:
        db.close()
        raise


def _qty(value):
    x = Decimal(str(value))
    if not x.is_finite() or x < 0 or x != x.to_integral_value():
        raise ValueError("KR_INBOX_QUANTITY")
    return int(x)


def _order_no(value):
    s = str(value or "").strip()
    if not s.isascii() or not s.isdigit() or int(s) <= 0:
        raise ValueError("KR_INBOX_ODNO")
    return str(int(s))


def native_identity(order, scope, day):
    fields = ("order_id", "client_order_key", "position_cycle_id", "portfolio_epoch_id", "trading_epoch_id")
    code = str(order.get("code") or "")
    if (order.get("env") != "practice" or order.get("strategy") != "pb1_pullback_close"
            or order.get("side") not in {"BUY", "SELL"} or code == "122630"
            or len(code) != 6 or not code.isascii() or not code.isdigit()
            or str(order.get("trading_epoch_id") or "") != scope.trading_epoch_id
            or not all(order.get(k) for k in fields)):
        raise ValueError("KR_INBOX_ORDER_SCOPE")
    at = order.get("submitted_at") or order.get("acked_at") or order.get("created_at")
    if not isinstance(at, datetime):
        at = datetime.fromisoformat(str(at))
    if at.tzinfo is None or at.astimezone(KST).date() != day:
        raise ValueError("KR_INBOX_ORDER_DAY")
    # Only frozen DAY V2 SELLs may use the zero-fill cancellation lane.
    # Preserve the original identity format for all other orders.
    from trader.kr.day_trade_cancel import is_day_v2_sell
    request=order.get("request_json") or {}
    day_cancel=(isinstance(request,dict) and is_day_v2_sell(order,request))
    return {**({"day_v2_cancel": True} if day_cancel else {}),
            **{k:str(order[k]) for k in fields}, "scope":scope_key(scope, day),
            "code":code, "side":order["side"], "day":day.isoformat(),
            "odno":_order_no(order.get("kis_odno")), "requested":_qty(order["qty"])}


def native_economics(raw, identity):
    """Only exact native cumulative qty+notional; no individual fill mixing."""
    try:
        if (not isinstance(raw, dict) or raw.get("pdno") != identity["code"]
                or raw.get("ord_dt") != identity["day"].replace("-", "")
                or str(raw.get("sll_buy_dvsn_cd")) != ("02" if identity["side"] == "BUY" else "01")
                or _order_no(raw.get("odno")) != identity["odno"]
                or any(raw.get(k) for k in ("ccld_no", "trade_id", "exec_id",
                                            "_diag_stub", "_stub", "synthetic", "is_synthetic"))
                or _qty(raw["ord_qty"]) != identity["requested"]):
            return None
        qty = _qty(raw["tot_ccld_qty"])
        amount = Decimal(str(raw["tot_ccld_amt"]))
        avg = Decimal(str(raw["avg_prvs"]))
        if qty == 0:
            # A zero fill is never a BUY or a generic no-trade proof.
            # Require exact native terminal cancellation of this DAY SELL.
            if (identity.get("day_v2_cancel") is not True or identity["side"]!="SELL"
                    or not amount.is_finite() or amount != 0):
                return None
            from trader.kr.day_trade_cancel import exact_cancel_proof
            proof=exact_cancel_proof(raw,order={"code":identity["code"],
                "kis_odno":identity["odno"],"qty":identity["requested"]},
                trade_date=date.fromisoformat(identity["day"]))
            return (0,amount) if proof is not None else None
        if (not 0 < qty <= identity["requested"] or not amount.is_finite() or amount <= 0
                or not avg.is_finite() or avg <= 0
                or abs(amount/qty-avg) > max(Decimal("1"), avg*Decimal("0.001"))):
            return None
        return qty, amount
    except (KeyError, TypeError, ValueError, InvalidOperation, OverflowError):
        return None


def enqueue(db, *, identity, response, received=None):
    if (not isinstance(response, dict) or str(response.get("rt_cd")) != "0"
            or any(response.get(k) for k in ("_diag_stub","_stub","_ccld_status","_kis_disabled"))
            or not isinstance(response.get("output1"), list)):
        return 0
    inserted = 0
    at = received or datetime.now(timezone.utc)
    if at.tzinfo is None:
        raise ValueError("KR_INBOX_RECEIPT_CLOCK")
    for raw in response["output1"]:
        economics = native_economics(raw, identity)
        if economics is None:
            continue
        # Exact raw digest prevents tampered replays. Duplicate snapshots are
        # idempotent; new cumulative qty/amount/cancel state are preserved.
        digest = hashlib.sha256(_json([identity, raw]).encode()).hexdigest()
        with db:
            inserted += db.execute(
                "INSERT OR IGNORE INTO evidence(digest,scope,identity,raw,received) VALUES(?,?,?,?,?)",
                (digest,identity["scope"],_json(identity),_json(raw),at.astimezone(timezone.utc).isoformat()),
            ).rowcount
    return inserted


def pending(db, key, limit=4, *, ready_at=None):
    bound = max(1,min(int(limit),16))
    if ready_at is None:
        rows = db.execute("SELECT digest,scope,identity,raw,received FROM evidence WHERE state='PENDING' ORDER BY received,rowid LIMIT ?", (bound,)).fetchall()
    else:
        # FIFO within an exact original order. A retry of order A cannot
        # prevent independent order B from receiving canonical settlement.
        if ready_at.tzinfo is None:
            raise ValueError("KR_INBOX_RETRY_CLOCK")
        rows = db.execute("""SELECT e.digest,e.scope,e.identity,e.raw,e.received
            FROM evidence e LEFT JOIN replay_retry r ON r.digest=e.digest
            WHERE e.state='PENDING'
              AND (r.next_attempt IS NULL OR r.next_attempt<=?)
              AND NOT EXISTS (SELECT 1 FROM evidence p
                    WHERE p.identity=e.identity AND p.state='PENDING'
                      AND (p.received<e.received OR (p.received=e.received AND p.rowid<e.rowid)))
            ORDER BY e.received,e.rowid LIMIT ?""",
            (ready_at.astimezone(timezone.utc).isoformat(),bound)).fetchall()
    result = []
    for digest, scope, ident, raw, received in rows:
        identity, payload = json.loads(ident), json.loads(raw)
        if (scope != key or identity.get("scope") != key
                or hashlib.sha256(_json([identity,payload]).encode()).hexdigest() != digest
                or native_economics(payload, identity) is None):
            raise RuntimeError("KR_INBOX_EVIDENCE_INTEGRITY")
        result.append((digest, identity, payload, received))
    return result


def defer_replay(db,digest,key,*,now=None):
    """Retain the original pending evidence; bounded per-order retry delay."""
    now=now or datetime.now(timezone.utc)
    if now.tzinfo is None:
        raise ValueError("KR_INBOX_RETRY_CLOCK")
    due=(now.astimezone(timezone.utc)+timedelta(seconds=5)).isoformat()
    with db:
        db.execute("""INSERT INTO replay_retry(digest,next_attempt)
            SELECT digest,? FROM evidence WHERE digest=? AND scope=? AND state='PENDING'
            ON CONFLICT(digest) DO UPDATE SET next_attempt=excluded.next_attempt""",
            (due,digest,key))


def mark_committed(db, digest, key, received):
    now = datetime.now(timezone.utc)
    with db:
        n = db.execute("UPDATE evidence SET state='COMMITTED',committed=? WHERE digest=? AND scope=? AND state='PENDING'",
                       (now.isoformat(),digest,key)).rowcount
        if n:
            db.execute("DELETE FROM replay_retry WHERE digest=?", (digest,))
    if n:
        latency = (now-datetime.fromisoformat(received)).total_seconds()*1000
        return latency if latency >= 0 else None
    return None


def _stored_order_object(value):
    """Legacy practice order JSON may be returned as physical PostgreSQL TEXT."""
    if value is None:
        return {}
    if isinstance(value, dict):
        return value
    if not isinstance(value, str):
        raise ValueError("KR_INBOX_ORDER_JSON_INVALID")

    def unique_pairs(pairs):
        obj = {}
        for key, item in pairs:
            if key in obj:
                raise ValueError("KR_INBOX_ORDER_JSON_INVALID")
            obj[key] = item
        return obj

    def reject_constant(_):
        raise ValueError("KR_INBOX_ORDER_JSON_INVALID")

    obj = json.loads(value, object_pairs_hook=unique_pairs, parse_constant=reject_constant)
    if not isinstance(obj, dict):
        raise ValueError("KR_INBOX_ORDER_JSON_INVALID")
    return obj


def claim_lifecycle(order):
    """Match the canonical PB1 claim identity, not candidate owner labels."""
    req=_stored_order_object(order.get("request_json"))
    if order["side"]=="SELL":
        return str(req.get("position_lifecycle_id") or order["position_cycle_id"])
    if str(order.get("stage") or "").upper()=="PB1-ADD":
        return str(order["position_cycle_id"])
    meta=req.get("entry_meta") or {}
    features=req.get("features") or {}
    if not isinstance(meta,dict) or not isinstance(features,dict):
        raise ValueError("KR_INBOX_ENTRY_IDENTITY")
    return str(meta.get("position_lifecycle_id") or features.get("position_lifecycle_id")
               or f"PB1_ENTRY:{order['strategy']}:{order.get('market')}:{order['mode']}:{order['code']}").strip()


def _readback_scoped_order(conn, schema, scope, order_id):
    """One original-order read, with the same positive active portfolio proof."""
    import sqlalchemy as sa
    from trader.kr.recovery_scope_20261104 import scoped_portfolio_predicates
    o, e = schema.orders, schema.portfolio_epochs
    # Match the original order_matches_recovery_scope predicates, not just
    # epoch status. The Python native_identity check still checks all fields.
    query = sa.select(o).where(
        o.c.order_id == order_id,
        o.c.strategy == "pb1_pullback_close",
        o.c.env == scope.env,
        o.c.trading_epoch_id == scope.trading_epoch_id,
        sa.exists(sa.select(1).where(
            e.c.portfolio_epoch_id == o.c.portfolio_epoch_id,
            *scoped_portfolio_predicates(schema, scope),
            e.c.strategy == "pb1_pullback_close",
        )),
    )
    return conn.execute(query).mappings().one_or_none()


def _readback_position_and_attempt(conn, schema, scope, day, identity, lifecycle):
    """Read independent bounded proof sets in one statement, without a fan-out join.

    Two is enough to retain the original one_or_none ambiguity fence. The
    NULL projection carries the real column types (not text/JSON coercion of
    quantities or booleans).  No ownership or economic predicate is dropped.
    """
    import sqlalchemy as sa
    p, a, c = schema.positions, schema.execution_attempts, schema.execution_claims
    position = sa.select(
        sa.literal("position").label("proof_kind"),
        p.c.entry_meta_json.label("entry_meta_json"),
        p.c.position_meta.label("position_meta"),
        sa.cast(sa.null(), a.c.authoritative.type).label("authoritative"),
        sa.cast(sa.null(), a.c.cumulative_filled_qty.type).label("cumulative_filled_qty"),
        sa.cast(sa.null(), a.c.attempt_state.type).label("attempt_state"),
    ).where(
        p.c.env=="practice",p.c.strategy=="pb1_pullback_close",
        p.c.position_cycle_id==identity["position_cycle_id"],
        p.c.portfolio_epoch_id==identity["portfolio_epoch_id"],
        p.c.trading_epoch_id==identity["trading_epoch_id"],
        p.c.code==identity["code"],p.c.status.in_(("OPEN","CLOSED")),
    ).limit(2).subquery()
    attempt = sa.select(
        sa.literal("attempt").label("proof_kind"),
        sa.cast(sa.null(), p.c.entry_meta_json.type).label("entry_meta_json"),
        sa.cast(sa.null(), p.c.position_meta.type).label("position_meta"),
        a.c.authoritative.label("authoritative"),
        a.c.cumulative_filled_qty.label("cumulative_filled_qty"),
        a.c.attempt_state.label("attempt_state"),
    ).select_from(a.join(c,a.c.action_key==c.c.action_key)).where(
        a.c.client_order_key==identity["client_order_key"],
        c.c.env=="practice",c.c.market=="KR",
        c.c.account_id==hashlib.sha256(scope.account_key.encode()).hexdigest(),
        c.c.trading_epoch_id==scope.trading_epoch_id,
        c.c.strategy_owner=="PB1",
        c.c.lifecycle_id==lifecycle if lifecycle is not None else sa.false(),
        c.c.trade_date==day,
        a.c.requested_qty==identity["requested"],
    ).limit(2).subquery()
    rows = conn.execute(sa.union_all(sa.select(position), sa.select(attempt))).mappings().all()
    return ([r for r in rows if r["proof_kind"] == "position"],
            [r for r in rows if r["proof_kind"] == "attempt"])


def _one_readback_proof(rows):
    # Preserve the sequential reader's distinction: ambiguity raises rather
    # than being mistaken for a missing proof or selecting an arbitrary row.
    if len(rows) > 1:
        from sqlalchemy.exc import MultipleResultsFound
        raise MultipleResultsFound("Multiple rows were found when one or none was required")
    return rows[0] if rows else None


def durable_applied(engine, scope, day, identity, raw):
    """Read back original order, exact native fills and cumulative economics.

    A newer proven cumulative snapshot supersedes old evidence only when
    the stored original order/fill identity and positive economics agree.
    """
    import sqlalchemy as sa
    from trader.db.schema import schema_for_engine
    schema = schema_for_engine(engine)
    with engine.connect() as conn:
        # Inbox inputs always carry an exact PB1 practice scope; no legacy
        # unscoped fixture is permitted to authorize consumption.
        order = _readback_scoped_order(conn, schema, scope, identity["order_id"])
        if (order is None or not order.get("position_cycle_id") or not order.get("portfolio_epoch_id")
                or not order.get("order_id") or native_identity(order,scope,day) != identity):
            raise RuntimeError("KR_INBOX_ORIGINAL_ORDER_CHANGED")
        try:
            response = _stored_order_object(order.get("response_json"))
            request = _stored_order_object(order.get("request_json"))
            # Do not upgrade a legacy receipt to DAY-v2 cancellation proof
            # merely by decoding its stored request.
            from trader.kr.day_trade_cancel import is_day_v2_sell
            if is_day_v2_sell(order, request) != (identity.get("day_v2_cancel") is True):
                return False
            qty, amount = native_economics(raw, identity)
            confirmed = _qty(response.get("confirmed_fill_qty") or 0)
            notional = Decimal(str(response.get("confirmed_fill_notional") or 0))
            if confirmed < qty or confirmed > identity["requested"] or not notional.is_finite() or notional < 0:
                return False
            zero_cancel=(qty==0 and identity.get("day_v2_cancel") is True)
            if zero_cancel:
                from trader.kr.day_trade_cancel import persisted_cancel_proof
                if (confirmed!=0 or notional!=0 or order.get("status")!="CANCELLED"
                        or persisted_cancel_proof(order,response) is None
                        or response.get("day_v2_cancellation_row")!=raw):
                    return False
            elif notional<=0:
                return False
            if confirmed == qty and notional != amount:
                return False
            # A terminal cancellation must not be discarded merely because
            # its cumulative fill quantity was previously committed.
            if _qty(raw.get("cncl_cfrm_qty") or 0) > 0:
                if order.get("status") not in {"CANCELLED","FILLED"}:
                    return False
                if identity.get("day_v2_cancel") is True and order.get("status")=="CANCELLED":
                    from trader.kr.day_trade_cancel import persisted_cancel_proof
                    if persisted_cancel_proof(order,response) is None:
                        return False
            fills = conn.execute(sa.select(schema.fills).where(
                schema.fills.c.order_id == order["order_id"])).mappings().all()
            seen, total_qty, total_amount = set(),0,Decimal(0)
            for fill in fills:
                meta = fill.get("fill_meta_json") or {}
                fid = str(fill.get("broker_fill_id") or fill.get("trade_id") or "")
                q, px = _qty(fill["qty"]),Decimal(str(fill["price"]))
                if (not isinstance(meta,dict) or meta.get("fill_source") not in {"daily_ccld","daily_ccld_order_cumulative"}
                        or not fid or fid in seen or q <= 0 or not px.is_finite() or px <= 0
                        or any(str(fill.get(k) or "") != str(order.get(k) or "") for k in
                               ("order_id","env","code","side","kis_odno","position_cycle_id","portfolio_epoch_id","trading_epoch_id"))):
                    return False
                seen.add(fid); total_qty += q; total_amount += px*q
            if total_qty != confirmed or abs(total_amount-notional) > Decimal("1"):
                return False
            # The fill row alone cannot prove position or claim settlement.
            try:
                lifecycle = claim_lifecycle({**order, "request_json": request})
            except (TypeError,ValueError,KeyError,AttributeError,InvalidOperation,OverflowError):
                # A malformed lifecycle cannot prove an attempt; still keep
                # the prior position ambiguity/absence checks in order.
                lifecycle = None
            positions, attempts = _readback_position_and_attempt(
                conn, schema, scope, day, identity, lifecycle,
            )
            position = _one_readback_proof(positions)
            if position is None:
                return False
            if zero_cancel:
                # No execution means no economic watermark is created. The
                # original position must still exist, and the attempt below
                # must prove authoritative cancellation with zero fills.
                pass
            elif identity["side"]=="BUY":
                marker=(position.get("entry_meta_json") or {}).get("broker_truth_buy_applied_orders",{}).get(identity["order_id"],{})
                if (_qty(marker.get("qty") or 0)!=confirmed
                        or abs(Decimal(str(marker.get("notional") or 0))-notional)>Decimal("1")):
                    return False
            else:
                marker=(position.get("position_meta") or {}).get("sell_execution_reconcile",{}).get(identity["order_id"],{})
                if (_qty(marker.get("qty_accounted") or 0)!=confirmed
                        or _qty(marker.get("pnl_accounted_qty") or 0)!=confirmed
                        or abs(Decimal(str(marker.get("pnl_accounted_notional") or 0))-notional)>Decimal("1")):
                    return False
            if lifecycle is None:
                return False
            attempt = _one_readback_proof(attempts)
            return bool(attempt and attempt["authoritative"] is True
                        and _qty(attempt["cumulative_filled_qty"] or 0)==confirmed
                        and attempt["attempt_state"] in ({"CANCELLED"} if zero_cancel else
                            {"FILLED","PARTIALLY_FILLED","CANCELLED"}))
        except (TypeError,ValueError,KeyError,AttributeError,InvalidOperation,OverflowError):
            return False


def pending_wake(path, key, seen):
    """Read-only wake hint for due FIFO evidence, never order authorization.

    A hint is not proof that the canonical writer ran. Re-arm at the durable
    retry deadline (if replay deferred), or after a bounded 30s if the tick
    never reached replay. Keep the serial canonical writer unchanged.
    """
    if path is None or path.is_symlink() or not path.is_file():
        return None
    try:
        now = datetime.now(timezone.utc)
        with closing(sqlite3.connect(path.resolve().as_uri()+"?mode=ro",uri=True,timeout=0.1)) as db:
            db.execute("BEGIN")  # readiness and retry marker share a read snapshot
            ready = pending(db,key,limit=16,ready_at=now)
            if not ready:
                return None
            digests = [row[0] for row in ready]
            markers = dict(db.execute(
                "SELECT digest,next_attempt FROM replay_retry WHERE digest IN ("+
                ",".join("?" for _ in digests)+")", digests))
            for digest, identity, _, _ in ready:
                marker = markers.get(digest)
                previous = seen.get(digest)
                if (previous is None or previous[0] != marker
                        or now-previous[1] >= timedelta(seconds=30)):
                    seen[digest] = (marker, now)
                    return {"kind":"KR_FILL_EVIDENCE_PENDING","code":identity["code"],
                            "is_order_authorization":False}
    except (OSError,ValueError,sqlite3.Error,RuntimeError):
        return None
    return None


def pending_backlog_summary(db, key, now):
    """Observe only pending receipt counts in this local SQLite inbox.

    Retry time is NOT FIFO eligibility, and a missing/invalid clock never
    becomes elapsed zero. No raw receipt, identity, account or order number
    is returned. The canonical reader still owns every integrity decision.
    """
    if not isinstance(now,datetime) or now.tzinfo is None or now.utcoffset() is None:
        raise ValueError("KR_INBOX_RETRY_CLOCK")
    row=db.execute("""SELECT
        COALESCE(SUM(CASE WHEN e.scope=? THEN 1 ELSE 0 END),0),
        COALESCE(SUM(CASE WHEN e.scope=? AND r.next_attempt IS NOT NULL
            AND julianday(r.next_attempt)>julianday(?) THEN 1 ELSE 0 END),0),
        COALESCE(SUM(CASE WHEN e.scope=? AND r.next_attempt IS NOT NULL
            AND julianday(r.next_attempt) IS NULL THEN 1 ELSE 0 END),0),
        COALESCE(SUM(CASE WHEN e.scope<>? THEN 1 ELSE 0 END),0),
        MIN(CASE WHEN e.scope=? THEN e.received END),
        COALESCE(SUM(CASE WHEN e.scope=? AND julianday(e.received) IS NULL THEN 1 ELSE 0 END),0)
        FROM evidence e LEFT JOIN replay_retry r ON r.digest=e.digest
        WHERE e.state='PENDING'""",
        (key,key,now.astimezone(timezone.utc).isoformat(),key,key,key,key)).fetchone()
    oldest=None
    if row[4] is not None and not row[5]:
        try:
            at=datetime.fromisoformat(row[4])
            if at.tzinfo is not None and at.utcoffset() is not None and at<=now:
                oldest=round((now-at).total_seconds(),3)
        except (ValueError,TypeError,OverflowError):
            pass
    return {"pending":int(row[0]),"retry_wait":int(row[1]),
            "retry_clock_invalid":int(row[2]),"other_scope_pending":int(row[3]),
            "oldest_age_sec":oldest}


def _backlog_error_reason(exc):
    reason=str(exc)
    return reason if reason in {
        "KR_INBOX_EVIDENCE_INTEGRITY","KR_INBOX_SCOPE_INVALID","KR_INBOX_RETRY_CLOCK",
        "KR_INBOX_ORDER_SCOPE","KR_INBOX_ORDER_DAY","KR_INBOX_ORIGINAL_ORDER_CHANGED",
        "KR_INBOX_DURABLE_IDENTITY_CHANGED","KR_TARGET_ACK_DURABLE_SOURCE_MISMATCH",
        "KR_INBOX_REQUEST_IDENTITY","KR_INBOX_ENTRY_IDENTITY",
    } else "UNCLASSIFIED"


def _log_pending_backlog(db,key,*,selected,readbacks,deferred,reason,run_id):
    began=time.monotonic()
    try:
        stats=pending_backlog_summary(db,key,datetime.now(timezone.utc))
        logging.getLogger(__name__).info(
            "[KR_FILL_INBOX][BACKLOG] state=OBSERVED pending=%s retry_wait=%s "
            "retry_clock_invalid=%s other_scope_pending=%s oldest_age_sec=%s "
            "selected=%s readback_attempts=%s deferred=%s reason=%s run_id=%s elapsed_ms=%.3f",
            stats["pending"],stats["retry_wait"],stats["retry_clock_invalid"],
            stats["other_scope_pending"],stats["oldest_age_sec"],selected,readbacks,deferred,reason,
            run_id,(time.monotonic()-began)*1000,
        )
    except (sqlite3.Error,ValueError,TypeError,OverflowError):
        # A failed diagnostic is not proof of an empty queue. In particular,
        # do not swallow the runner's hard timeout or canonical error.
        logging.getLogger(__name__).warning("[KR_FILL_INBOX][BACKLOG] state=UNVERIFIED reason=LOCAL_READ_FAILED")


def drain(*, engine, kis, ctx, scope, day, limit=4, base=None):
    """Canonical serial writer only; does not consume unverified evidence."""
    import logging
    from trader.reconcile_kis import reconcile_today
    try:
        run_id=str(UUID(str(getattr(ctx,"run_id",""))))
    except (ValueError,TypeError,AttributeError):
        run_id="UNRESOLVED"
    def timed_readback(phase, ident, raw):
        # Distinguish the read-only proof cost from the canonical target
        # reconciliation and SQLite queue commit. No new DB/API request.
        began = time.monotonic()
        outcome = "ERROR"
        try:
            applied = durable_applied(engine, scope, day, ident, raw)
            outcome = "PROVEN" if applied else "UNPROVEN"
            return applied
        finally:
            logging.getLogger(__name__).info(
                "[KR_LATENCY][CCLD_DURABLE_READBACK] run_id=%s phase=%s outcome=%s elapsed_ms=%.3f",
                run_id, phase, outcome, (time.monotonic() - began) * 1000.0,
            )

    path = inbox_path(scope,day,base)
    if not path.is_file():
        logging.getLogger(__name__).info("[KR_FILL_INBOX][BACKLOG] state=UNVERIFIED reason=LOCAL_INBOX_ABSENT run_id=%s",run_id)
        return 0
    count = 0
    with closing(connect(path)) as db:
        key=scope_key(scope,day)
        selected=deferred=0
        reason="NONE"
        def note_defer(cause):
            nonlocal reason
            if reason == "NONE":
                reason = cause
            elif reason != cause:
                reason = "MULTIPLE_DEFER_REASONS"
        try:
            receipts=pending(db,key,limit,ready_at=datetime.now(timezone.utc))
            selected=len(receipts)
            for digest, ident, raw, received in receipts:
                try:
                    if not timed_readback("BEFORE_REPLAY", ident, raw):
                        result = reconcile_today(engine=engine,kis=kis,ctx=ctx,trade_date=day,
                            target_ack=(ident["code"],ident["side"],str(raw["odno"]),ident["client_order_key"]),
                            _inbox_evidence=(ident,raw))
                        if not result.get("ok") or not timed_readback("AFTER_REPLAY", ident, raw):
                            defer_replay(db,digest,ident["scope"])
                            deferred+=1
                            note_defer("READBACK_UNPROVEN_AFTER_REPLAY" if result.get("ok")
                                       else "CANONICAL_REPLAY_NOT_OK")
                            continue
                except RuntimeError as exc:
                    if str(exc) not in {"KR_INBOX_ORIGINAL_ORDER_CHANGED","KR_INBOX_DURABLE_IDENTITY_CHANGED",
                                        "KR_TARGET_ACK_DURABLE_SOURCE_MISMATCH"}:
                        raise
                    # Do not let a missing/contradictory original order delay
                    # unrelated verified economic work. Never clear its fence.
                    defer_replay(db,digest,ident["scope"])
                    deferred+=1
                    note_defer(str(exc))
                    logging.getLogger(__name__).warning(
                        "[KR_FILL_INBOX][ORIGINAL_DEFERRED] digest=%s reason=%s",
                        digest[:12],str(exc))
                    continue
                ms = mark_committed(db,digest,ident["scope"],received)
                count += 1
                logging.getLogger(__name__).info("[KR_FILL_INBOX][READBACK] digest=%s receipt_to_readback_ms=%s broker_execution_to_commit=UNVERIFIED",digest[:12],ms)
        except Exception as exc:
            reason=_backlog_error_reason(exc)
            # Preserve the exact existing exception and fallback; do not
            # spend an additional query after the canonical hard timeout.
            if type(exc).__name__ in {"TickTimeoutError","TimeoutError"}:
                reason="TIMEOUT"
                logging.getLogger(__name__).warning("[KR_FILL_INBOX][BACKLOG] state=UNVERIFIED reason=TIMEOUT")
            raise
        except BaseException:
            reason="INTERRUPTED"
            raise
        finally:
            if reason not in {"TIMEOUT","INTERRUPTED"}:
                _log_pending_backlog(db,key,selected=selected,readbacks=count,deferred=deferred,reason=reason,run_id=run_id)
    return count
