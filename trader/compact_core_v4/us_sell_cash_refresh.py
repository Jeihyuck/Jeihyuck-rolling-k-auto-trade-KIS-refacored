"""Isolated KR/US account-wide original SELL cash refresh; no calculated credit.

The adapter supplies a complete current-day original order book, a fresh
independent broker balance/cash sample (including actual fee/settlement
semantics), and the cash revision obtained *before* fetching those pages.
This is an isolated proof contract, not an authenticated KIS adapter.
"""
from dataclasses import dataclass, asdict
from decimal import Decimal
from hashlib import sha256
import sqlalchemy as sa

from .buy_cash_gate import IsolatedBuyCashGate, _micros
from .close_review import FinalBrokerSnapshot, _proof_valid
from .close_order_review import FinalOrderSnapshot, _valid, compare_orders
from .decision_events import Scope
from .settlement_inbox import _digest


@dataclass(frozen=True)
class USSellCashProof:
    scope: Scope
    previous_snapshot_id: str
    snapshot_id: str
    revision: int
    writer_term: int
    original_orders: FinalOrderSnapshot
    broker_snapshot: FinalBrokerSnapshot


@dataclass(frozen=True)
class KRSellCashProof(USSellCashProof):
    """Distinct native KRW account scope; never accepted by the US gateway."""


def _json(value):
    if isinstance(value, dict): return {k:_json(v) for k,v in value.items()}
    if isinstance(value, (list, tuple)): return [_json(v) for v in value]
    if isinstance(value, Decimal): return str(value)
    if hasattr(value, "isoformat"): return value.isoformat()
    return value


class _SellCashEvidenceExpired(RuntimeError):
    """Rollback both the native cash journal and snapshot on expiry."""


class IsolatedUSSellCashRefresh:
    market="US"
    currency="USD"
    proof_type=USSellCashProof

    def __init__(self, cash_gate):
        if not isinstance(cash_gate,IsolatedBuyCashGate):
            raise ValueError("isolated cash gate required")
        self.buy,self.g=cash_gate,cash_gate.g

    def refresh(self, *, scope, writer_term, now, proof,_close_context=None,_owned_context=None):
        if (not isinstance(scope,Scope) or scope.market!=self.market or type(proof) is not self.proof_type
                or proof.scope!=scope or type(writer_term) is not int or writer_term<1
                or type(proof.writer_term) is not int or proof.writer_term!=writer_term
                or type(proof.revision) is not int or proof.revision<0
                or any(not isinstance(v,str) or not v for v in (proof.previous_snapshot_id,proof.snapshot_id))
                or proof.previous_snapshot_id==proof.snapshot_id
                or not isinstance(proof.original_orders,FinalOrderSnapshot)
                or not isinstance(proof.broker_snapshot,FinalBrokerSnapshot)):
            return "SELL_CASH_PROOF_UNPROVEN"
        if _close_context is not None:
            from .owned_close_controller import _CloseCashContext
            if type(_close_context) is not _CloseCashContext:return "SELL_CASH_CLOSE_OWNER_UNPROVEN"
        if _owned_context is not None:
            from .owned_intraday_sell_cash import _OwnedSellCashContext
            if self.market!="US" or _close_context is not None or type(_owned_context) is not _OwnedSellCashContext:
                return "SELL_CASH_OWNED_PROOF_UNPROVEN"
        clock=now if callable(now) else None
        now=clock() if clock is not None else now
        orders,broker=proof.original_orders,proof.broker_snapshot
        # Original order pages must be at or before the cash sample. Both
        # must be fresh and same day. The clock is owned by the runtime.
        if (not _valid(orders,scope,orders.observed_at,now)
                or not _proof_valid(broker,orders.observed_at,now,scope)
                or not any(o.side=="SELL" and o.filled>0 for o in orders.orders)):
            return "SELL_CASH_ORIGINAL_EVIDENCE_UNPROVEN"
        checked_at=now
        def evidence_current():
            nonlocal checked_at
            if clock is None:return True
            current=clock()
            if (not _valid(orders,scope,orders.observed_at,current)
                    or not _proof_valid(broker,orders.observed_at,current,scope)
                    or current<checked_at):return False
            checked_at=current
            return True
        digest=_digest(_json(asdict(proof)))
        key=dict(market=self.market,account=sha256(scope.account.encode()).hexdigest())
        g,b=self.g,self.buy
        journal=b.sell_cash_refreshes
        try:
            with g.engine.begin() as c:
                writer=g._locked(c,g.writer,key,"term")
                cash=g._locked(c,b.cash,key,"spendable_micros")
                if (writer is None or writer["epoch"]!=scope.epoch or writer["term"]!=writer_term
                        or cash is None or cash["epoch"]!=scope.epoch or cash["currency"]!=self.currency):
                    return "SELL_CASH_WRITER_OR_SCOPE_UNPROVEN"
                if not evidence_current():
                    return "SELL_CASH_ORIGINAL_EVIDENCE_UNPROVEN"
                if _close_context is not None and not _close_context.locked(c,gateway=g,cash=b,scope=scope,
                        writer_term=writer_term,proof=proof):
                    return "SELL_CASH_CLOSE_OWNER_UNPROVEN"
                if _owned_context is not None and not _owned_context.locked(c,gateway=g,cash=b,scope=scope,
                        writer_term=writer_term,proof=proof):return "SELL_CASH_OWNED_PROOF_UNPROVEN"
                now=checked_at
                old=c.execute(sa.select(journal).where(g._where(journal,key),journal.c.snapshot_id==proof.snapshot_id)).mappings().one_or_none()
                if old is not None:
                    return ("SELL_CASH_ALREADY_APPLIED" if old["proof_digest"]==digest
                            and not cash["uncertain"] and cash["snapshot_id"]==proof.snapshot_id
                            and cash["revision"]==proof.revision+1 else "SELL_CASH_SNAPSHOT_REUSED_OR_STALE")
                if (not cash["uncertain"] or cash["revision"]!=proof.revision
                        or cash["snapshot_id"]!=proof.previous_snapshot_id):
                    return "SELL_CASH_REVISION_STALE"
                if c.execute(sa.select(journal.c.snapshot_id).where(g._where(journal,key),sa.or_(
                        journal.c.previous_snapshot_id==proof.snapshot_id,
                        journal.c.source_digest==broker.source_digest))).first():
                    return "SELL_CASH_SNAPSHOT_REUSED_OR_STALE"
                bj=b.cash_refreshes
                if c.execute(sa.select(bj.c.attempt_id).where(g._where(bj,key),sa.or_(
                        bj.c.snapshot_id==proof.snapshot_id,bj.c.previous_snapshot_id==proof.snapshot_id))).first():
                    return "SELL_CASH_SNAPSHOT_REUSED_OR_STALE"
                # Never release BUY cash reservations or infer order terminality
                # from balance. A prior-day outstanding order also blocks cash.
                for table in (g.reservations,b.reserved):
                    if c.execute(sa.select(table.c.attempt_id).where(g._where(table,key),
                            table.c.terminal.is_(False)).limit(1)).first():
                        return "SELL_CASH_UNRESOLVED_RESERVATION"
                br=b.reserved
                if c.execute(sa.select(br.c.attempt_id).select_from(br.outerjoin(bj,br.c.attempt_id==bj.c.attempt_id)).where(
                        g._where(br,key),br.c.terminal.is_(True),
                        sa.or_(bj.c.attempt_id.is_(None),bj.c.market!=self.market,bj.c.account!=key["account"])).limit(1)).first():
                    return "SELL_CASH_TERMINAL_BUY_PROOF_MISSING"
                if c.execute(sa.select(g.receipts.c.digest).where(g._where(g.receipts,key),
                        g.receipts.c.state.in_(("PENDING","CONFLICT"))).limit(1)).first():
                    return "SELL_CASH_PENDING_ACCOUNT_RECEIPT"
                a=g.actions
                if c.execute(sa.select(a.c.action_key).where(a.c.market==self.market,a.c.account_id==key["account"],
                        a.c.env=="practice",sa.or_(a.c.active_attempt_id.is_not(None),a.c.action_state=="UNCERTAIN")).limit(1)).first():
                    return "SELL_CASH_UNRESOLVED_NATIVE_CLAIM"
                actual={r["symbol"]:r for r in c.execute(sa.select(g.custody).where(g._where(g.custody,key))).mappings()}
                original={r.symbol:r for r in broker.holdings}
                for symbol in set(actual)|set(original):
                    local,remote=actual.get(symbol),original.get(symbol)
                    if local is not None and local["uncertain"]:
                        return "SELL_CASH_CUSTODY_UNVERIFIED"
                    if ((local["holding"] if local else 0)!=(remote.holding if remote else 0)
                            or (local["orderable"] if local else 0)!=(remote.orderable if remote else 0)):
                        return "SELL_CASH_CUSTODY_MISMATCH"
                # Exact complete original orders against priced native ledger in
                # two batched queries, not N per-symbol broker lookups.
                global_reasons=set();problems=set()
                compare_orders(g,c,b,scope,key,orders,orders.observed_at,now,global_reasons,
                               lambda symbol,reason:problems.add((symbol,reason)))
                if global_reasons or problems:
                    return "SELL_CASH_ORIGINAL_ORDER_MISMATCH"
                # Full account comparison may itself span the native evidence
                # TTL. Never make old broker spendable current after that wait.
                if not evidence_current():return "SELL_CASH_ORIGINAL_EVIDENCE_UNPROVEN"
                c.execute(journal.insert().values(**key,snapshot_id=proof.snapshot_id,
                    previous_snapshot_id=proof.previous_snapshot_id,proof_digest=digest,source_digest=broker.source_digest))
                c.execute(b.cash.update().where(g._where(b.cash,key)).values(snapshot_id=proof.snapshot_id,
                    spendable_micros=_micros(broker.spendable,self.currency),uncertain=False,revision=proof.revision+1))
                if not evidence_current():raise _SellCashEvidenceExpired()
                # No external clock after the optional typed close source
                # final local ownership/freshness proof. Registry row remains
                # locked in this same writer/cash transaction.
                if _close_context is not None and not _close_context.current(proof):raise _SellCashEvidenceExpired()
                if _owned_context is not None and not _owned_context.current_locked(c,proof):raise _SellCashEvidenceExpired()
        except _SellCashEvidenceExpired:
            return "SELL_CASH_ORIGINAL_EVIDENCE_UNPROVEN"
        return "SELL_CASH_REFRESHED_NO_ORDER_AUTHORITY"


class IsolatedKRSellCashRefresh(IsolatedUSSellCashRefresh):
    """Use the same account-wide economic gate; scope and currency are strict."""
    market="KR"
    currency="KRW"
    proof_type=KRSellCashProof
