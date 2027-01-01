"""Read-only restart discovery for durable, not-yet-applied receipts.

A page is a candidate list, not authority to apply or send an order.
Existing market receipt runtimes must revalidate each digest and original
evidence. The caller starts a new scan after the last page, so late arrivals
behind the cursor remain discoverable. Out-of-scope debt remains visible.
"""
from dataclasses import dataclass
from hashlib import sha256

import sqlalchemy as sa

from .decision_events import Scope
from .reservation_gateway import IsolatedReservationGateway
from .settlement_inbox import _digest


@dataclass(frozen=True)
class ReceiptRecoveryCursor:
    scope: Scope
    after_attempt: str
    current_only: bool = False


@dataclass(frozen=True)
class ReceiptCandidate:
    digest: str
    side: str
    cumulative_qty: int


@dataclass(frozen=True)
class ReceiptRecoveryAttempt:
    attempt_id: str
    status: str
    receipts: tuple[ReceiptCandidate, ...] = ()


@dataclass(frozen=True)
class ReceiptRecoveryPage:
    attempts: tuple[ReceiptRecoveryAttempt, ...]
    next_cursor: ReceiptRecoveryCursor | None


def _exact_duplicate_us_cumulatives(rows,scope):
    """Admission only: retain both native witnesses for ordinary US drain.

    A repeated cumulative watermark is not a repeated execution. Preserve
    original raw receipts and let the canonical locked drain revalidate ACK,
    order linkage and economics for every witness independently.
    """
    from datetime import date
    from dataclasses import replace
    from decimal import Decimal
    from trader.settlement.core import SettlementObservation,SettlementConflict
    from .original_ack_identity import standard_us_numeric_receipt,receipt_order_identity
    reference=None;digests=set()
    try:
        for row in rows:
            body=row["body"];raw=dict(body["observation"])
            if (scope.market!="US" or body["identity"]["strategy_owner"]!="US_STANDARD"
                    or raw["strategy_owner"]!="US_STANDARD"
                    or raw["evidence_type"]!="KIS_ORDER_CUMULATIVE_ACTUAL"
                    or not standard_us_numeric_receipt(scope.market,raw["strategy_owner"],raw["broker_order_no"])
                    or not isinstance(raw["evidence_digest"],str) or not raw["evidence_digest"].strip()
                    or raw["evidence_digest"] in digests
                    or not isinstance(raw["execution_price"],str)
                    or raw["execution_qty"] is not None or raw["pre_holding_qty"] is not None
                    or raw["post_holding_qty"] is not None or raw["exclusive_order_proof"] is not False):
                return False
            raw["broker_trade_date"]=date.fromisoformat(raw["broker_trade_date"])
            raw["execution_price"]=Decimal(raw["execution_price"])
            obs=SettlementObservation(**raw)
            digests.add(obs.evidence_digest)
            canonical=replace(obs,evidence_digest="same-cumulative",
                broker_order_no=receipt_order_identity(scope.market,obs.strategy_owner,obs.broker_order_no))
            if reference is not None and reference!=canonical:return False
            reference=canonical
        return len(digests)>1
    except (SettlementConflict,ValueError,TypeError,ArithmeticError,AttributeError,KeyError):
        return False


def _review(attempt, rows, scope, account):
    if any(r["state"] == "CONFLICT" for r in rows):
        return ReceiptRecoveryAttempt(attempt, "REVIEW_CONFLICT")
    candidates = []
    order_identity = None
    try:
        for row in rows:
            body = row["body"]
            identity = body["identity"]
            obs = body["observation"]
            if (_digest(body) != row["digest"] or body["attempt_id"] != attempt
                    or body["symbol"] != row["symbol"] or identity["market"] != scope.market
                    or identity["account_id"] != account or identity["env"] != "practice"):
                raise ValueError("receipt identity mismatch")
            if (identity["trade_date"] != scope.trading_date.isoformat()
                    or identity["trading_epoch_id"] != scope.epoch):
                return ReceiptRecoveryAttempt(attempt, "REVIEW_HISTORICAL_SCOPE")
            side, qty, requested = obs["side"], obs["cumulative_qty"], obs["requested_qty"]
            if (obs["market"] != scope.market or obs["account_scope"] != account
                    or obs["env"] != "practice" or obs["trading_epoch_id"] != scope.epoch
                    or obs["broker_trade_date"] != identity["trade_date"]
                    or obs["strategy_owner"] != identity["strategy_owner"]
                    or obs["position_cycle_id"] != identity["lifecycle_id"]
                    or obs["currency"] != ("KRW" if scope.market == "KR" else "USD")
                    or side not in ("BUY", "SELL") or type(qty) is not int
                    or type(requested) is not int or not 0 < qty <= requested):
                raise ValueError("receipt economics mismatch")
            from .original_ack_identity import receipt_order_identity
            key = (identity, row["symbol"], side, requested, obs["client_order_key"],
                   receipt_order_identity(scope.market,identity["strategy_owner"],obs["broker_order_no"]), obs["exchange"])
            if not all(isinstance(v, str) and v for v in key[4:]):
                raise ValueError("missing original order identity")
            if order_identity is not None and key != order_identity:
                raise ValueError("mixed attempt")
            order_identity = key
            candidates.append(ReceiptCandidate(row["digest"], side, qty))
        if len({r.cumulative_qty for r in candidates}) != len(candidates):
            groups={}
            for row in rows:
                groups.setdefault(row["body"]["observation"]["cumulative_qty"],[]).append(row)
            if any(len(group)>1 and not _exact_duplicate_us_cumulatives(group,scope)
                   for group in groups.values()):
                return ReceiptRecoveryAttempt(attempt, "REVIEW_AMBIGUOUS_CUMULATIVE")
            # The newly admitted chain must also preserve distinct source
            # witnesses across cumulative watermarks, not just within a group.
            sources=[row["body"]["observation"]["evidence_digest"] for row in rows]
            if (not all(isinstance(d,str) and d.strip() for d in sources)
                    or len(set(sources))!=len(sources)):
                return ReceiptRecoveryAttempt(attempt, "REVIEW_AMBIGUOUS_CUMULATIVE")
    except (KeyError, TypeError, ValueError, AttributeError):
        return ReceiptRecoveryAttempt(attempt, "REVIEW_INVALID_RECEIPT")
    return ReceiptRecoveryAttempt(attempt, "READY_FOR_REVALIDATION",
                                  tuple(sorted(candidates, key=lambda r: (r.cumulative_qty,r.digest))))


def discover_pending_receipts(gateway, scope, *, cursor=None, attempt_limit=4, receipt_limit=32,
                              current_only=False):
    """Bound work by attempts and rows; never split a large ambiguous attempt.

    The query is account/market scoped, including historical debts so that
    they cannot be silently lost. A historical scope needs its own review.
    PENDING and CONFLICT remain unchanged; APPLIED receipts never reenter this
    discovery path. The independent current-only lane selects attempts with a
    current date/epoch witness, then reviews every pending/conflicting row of
    those attempts. The default full audit must still run independently to
    expose historical and malformed debt. A selection witness is not proof.
    Concurrent arrival can require another scan; a candidate
    list is not a transactionally locked or verified settlement snapshot.
    """
    if not isinstance(gateway, IsolatedReservationGateway) or not isinstance(scope, Scope):
        raise ValueError("isolated gateway and scope required")
    if (type(attempt_limit) is not int or not 1 <= attempt_limit <= 32
            or type(receipt_limit) is not int or not 1 <= receipt_limit <= 128):
        raise ValueError("bounded recovery page required")
    if type(current_only) is not bool:
        raise ValueError("explicit recovery lane required")
    if cursor is not None and (not isinstance(cursor, ReceiptRecoveryCursor)
            or cursor.scope != scope or cursor.current_only is not current_only
            or not isinstance(cursor.after_attempt, str)):
        raise ValueError("recovery cursor scope mismatch")
    account = sha256(scope.account.encode()).hexdigest()
    r = gateway.receipts
    predicate = (r.c.market == scope.market, r.c.account == account,
                 r.c.state.in_(("PENDING", "CONFLICT")))
    query = sa.select(r.c.attempt_id).where(*predicate)
    if current_only:
        # Filter attempt IDs only. Do not filter the second query: a mixed
        # historical/current chain, conflict or malformed sibling must fence
        # the whole attempt rather than disappear from revalidation.
        query = query.where(
            r.c.body["identity"]["trade_date"].as_string() == scope.trading_date.isoformat(),
            r.c.body["identity"]["trading_epoch_id"].as_string() == scope.epoch)
    if cursor is not None:
        query = query.where(r.c.attempt_id > cursor.after_attempt)
    query = query.distinct().order_by(r.c.attempt_id).limit(attempt_limit + 1)
    results = []
    with gateway.engine.connect() as c:
        ids = c.execute(query).scalars().all()
        selected = ids[:attempt_limit]
        # Keep each attempt's original bounded lookup, but issue the
        # selected lookups as one SQL statement. A partition/window over
        # all outstanding receipts would lose the per-attempt row cap.
        # Selecting from each limited subquery works in both PostgreSQL
        # and SQLite, and permits the existing attempt/state index.
        grouped = {attempt: [] for attempt in selected}
        if selected:
            parts = [
                sa.select(sa.select(r).where(*predicate, r.c.attempt_id == attempt)
                          .order_by(r.c.digest).limit(receipt_limit + 1).subquery())
                for attempt in selected
            ]
            batch = parts[0] if len(parts) == 1 else sa.union_all(*parts)
            for row in c.execute(batch).mappings():
                grouped[row["attempt_id"]].append(row)
        for attempt in selected:
            rows = sorted(grouped[attempt], key=lambda row: row["digest"])
            if len(rows) > receipt_limit:
                results.append(ReceiptRecoveryAttempt(attempt, "REVIEW_RECEIPT_LIMIT"))
            elif rows:
                results.append(_review(attempt, rows, scope, account))
            else:
                results.append(ReceiptRecoveryAttempt(attempt, "RECHECK_CONCURRENT_CHANGE"))
    next_cursor = ReceiptRecoveryCursor(scope, ids[attempt_limit - 1], current_only) if len(ids) > attempt_limit else None
    return ReceiptRecoveryPage(tuple(results), next_cursor)


@dataclass(frozen=True)
class ReceiptDrainAttempt:
    attempt_id: str
    status: str
    results: tuple[tuple[str, str], ...] = ()


@dataclass(frozen=True)
class ReceiptDrainPage:
    attempts: tuple[ReceiptDrainAttempt, ...]
    next_cursor: ReceiptRecoveryCursor | None
    limit_reached: bool


def _refresh_large_current_receipt_page(runtime, page):
    """One rare bounded reread for selected oversized current US attempts.

    The original selected ID witnessed current scope. Read *all* current
    physical pending/conflicting rows for that attempt, including old/mixed
    bodies. The existing review remains a candidate proof, never authority.
    """
    selected=[a.attempt_id for a in page.attempts if a.status=="REVIEW_RECEIPT_LIMIT"]
    if not selected:return page
    if len(selected)>4 or len(set(selected))!=len(selected):
        raise ValueError("bounded selected oversize attempts required")
    g=runtime.g;scope=runtime.scope;r=g.receipts
    account=sha256(scope.account.encode()).hexdigest()
    predicate=(r.c.market==scope.market,r.c.account==account,r.c.state.in_(("PENDING","CONFLICT")))
    grouped={a:[] for a in selected}
    parts=[sa.select(sa.select(r).where(*predicate,r.c.attempt_id==a).order_by(r.c.digest).limit(129).subquery())
           for a in selected]
    with g.engine.connect() as c:
        for row in c.execute(parts[0] if len(parts)==1 else sa.union_all(*parts)).mappings():
            grouped[row["attempt_id"]].append(row)
    revised={}
    for a,raw in grouped.items():
        if len(raw)>128:revised[a]=ReceiptRecoveryAttempt(a,"REVIEW_RECEIPT_LIMIT_MAX128")
        elif raw:revised[a]=_review(a,sorted(raw,key=lambda r:r["digest"]),scope,account)
        else:revised[a]=ReceiptRecoveryAttempt(a,"RECHECK_CONCURRENT_CHANGE")
    return ReceiptRecoveryPage(tuple(revised.get(a.attempt_id,a) for a in page.attempts),page.next_cursor)


def _drain_fair_large_current_page(runtime, page, max_drains, lock_timeout_ms):
    """Ordinary small chains first, then at most two consecutive per visit.

    No extra total drain budget; existing locked drain is the sole economic
    boundary. A partial attempt remains durable PENDING; the current cursor
    visits the next selected page and wraps/restarts, rather than starving
    every later attempt behind one long chain. Historical audit is unchanged.
    """
    from trader.settlement.core import SettlementConflict
    if len({a.attempt_id for a in page.attempts})!=len(page.attempts):
        raise ValueError("duplicate receipt attempt")
    ready=[a for a in page.attempts if a.status=="READY_FOR_REVALIDATION"]
    # Stable short-chain priority; within each class retain selected order.
    ready.sort(key=lambda a:len(a.receipts)>2)
    state={a.attempt_id: [a.status, [], 0] for a in page.attempts}
    used=0
    for a in ready:
        if not a.receipts:state[a.attempt_id][0]="REVIEW_INVALID_RECEIPT"
    while used<max_drains:
        active=[a for a in ready if state[a.attempt_id][0]=="READY_FOR_REVALIDATION"]
        if not active:break
        for a in active:
            record=state[a.attempt_id]
            for _ in range(2):
                if used>=max_drains or record[0]!="READY_FOR_REVALIDATION":break
                candidate=a.receipts[record[2]]
                used+=1
                try:
                    if len(a.receipts)>2 and candidate.side=="SELL":
                        result=runtime.drain(candidate.digest,lock_timeout_ms=lock_timeout_ms,_fair_finalize_scope=runtime.scope)
                    else:result=runtime.drain(candidate.digest,lock_timeout_ms=lock_timeout_ms)
                except SettlementConflict:
                    result="REVIEW_SETTLEMENT_CONFLICT"
                except sa.exc.DBAPIError as exc:
                    if (exc.connection_invalidated or
                            (getattr(exc.orig,"sqlstate",None) or getattr(exc.orig,"pgcode",None))!="55P03"):
                        raise
                    result="DEFERRED_LOCK_CONTENTION"
                record[1].append((candidate.digest,result));record[2]+=1
                if result!="APPLIED":
                    record[0]=(result if result in ("REVIEW_SETTLEMENT_CONFLICT","DEFERRED_LOCK_CONTENTION")
                               else "REVIEW_RECEIPT_STATE")
                elif record[2]==len(a.receipts):record[0]="APPLIED"
            if used>=max_drains:break
    limit=False;attempts=[]
    for a in page.attempts:
        status,results,_=state[a.attempt_id]
        if status=="READY_FOR_REVALIDATION":
            status="DEFERRED_RECEIPT_LIMIT";limit=True
        attempts.append(ReceiptDrainAttempt(a.attempt_id,status,tuple(results)))
    return ReceiptDrainPage(tuple(attempts),page.next_cursor,limit)


def drain_pending_receipts(runtime, *, cursor=None, attempt_limit=4,
                           receipt_limit=32, max_drains=8, current_only=False,
                           lock_timeout_ms=1000,_fair_large_current=False):
    """Run one bounded isolated receipt-worker page, independent of order work.

    Only existing market-specific drain methods may apply a candidate. No
    transport, cancellation or new authority is constructed. A conflict in a
    cumulative chain stops its later receipts, not unrelated attempts. Database
    or unexpected failures propagate, except exact PostgreSQL lock-unavailable
    (55P03) with a valid connection: the atomic receipt transaction rolls
    back, the attempt remains pending and an unrelated attempt can proceed.
    The worker caps each economic transaction lock wait; no total page wall
    deadline is claimed. The durable inbox remains replayable.
    The cursor advances across completed/reviewed attempts only. A drain limit
    resumes at the unfinished attempt, or a fresh scan after restart, without
    losing remaining debt. This limits work count, not an individual SQL call's
    wall time. Historical scope remains review-only. Current-only workers
    do not spend their page on historical debt; schedule the default full
    audit separately, with its own cursor. Neither lane changes authority.
    """
    from .kr_receipt_runtime import IsolatedKRReceiptRuntime
    from .us_receipt_runtime import IsolatedUSReceiptRuntime
    from trader.settlement.core import SettlementConflict
    from .recovery_budget import receipt_lock_config
    if type(runtime) not in (IsolatedKRReceiptRuntime, IsolatedUSReceiptRuntime):
        raise ValueError("isolated native receipt runtime required")
    if type(max_drains) is not int or not 1 <= max_drains <= 32:
        raise ValueError("bounded drain count required")
    if receipt_lock_config(lock_timeout_ms) is None:
        raise ValueError("bounded receipt worker lock wait required")
    page = runtime.discover_pending(cursor=cursor, attempt_limit=attempt_limit,
                                    receipt_limit=receipt_limit, current_only=current_only)
    if (_fair_large_current is True and type(runtime) is IsolatedUSReceiptRuntime and current_only is True
            and (attempt_limit,receipt_limit,max_drains)==(4,32,8)
            and any(a.status=="REVIEW_RECEIPT_LIMIT" or
                    a.status=="READY_FOR_REVALIDATION" and len(a.receipts)>2 for a in page.attempts)):
        return _drain_fair_large_current_page(runtime,_refresh_large_current_receipt_page(runtime,page),max_drains,lock_timeout_ms)
    attempts, used, resume = [], 0, cursor
    for attempt in page.attempts:
        if attempt.status != "READY_FOR_REVALIDATION":
            attempts.append(ReceiptDrainAttempt(attempt.attempt_id, attempt.status))
        else:
            results, status = [], "APPLIED"
            for candidate in attempt.receipts:
                if used >= max_drains:
                    attempts.append(ReceiptDrainAttempt(attempt.attempt_id,
                        "DEFERRED_RECEIPT_LIMIT", tuple(results)))
                    return ReceiptDrainPage(tuple(attempts), resume, True)
                used += 1
                try:
                    if type(runtime) is IsolatedKRReceiptRuntime:
                        result = (runtime.drain_buy if candidate.side == "BUY"
                                  else runtime.drain_sell)(candidate.digest,lock_timeout_ms=lock_timeout_ms)
                    else:
                        result = runtime.drain(candidate.digest,lock_timeout_ms=lock_timeout_ms)
                except SettlementConflict:
                    result = "REVIEW_SETTLEMENT_CONFLICT"
                except sa.exc.DBAPIError as exc:
                    if (exc.connection_invalidated or
                            (getattr(exc.orig,"sqlstate",None) or getattr(exc.orig,"pgcode",None)) != "55P03"):
                        raise
                    result = "DEFERRED_LOCK_CONTENTION"
                results.append((candidate.digest, result))
                if result != "APPLIED":
                    status = (result if result in ("REVIEW_SETTLEMENT_CONFLICT","DEFERRED_LOCK_CONTENTION")
                              else "REVIEW_RECEIPT_STATE")
                    break
            attempts.append(ReceiptDrainAttempt(attempt.attempt_id, status, tuple(results)))
        resume = ReceiptRecoveryCursor(runtime.scope, attempt.attempt_id, current_only)
    return ReceiptDrainPage(tuple(attempts), page.next_cursor, False)
