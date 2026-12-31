"""Common isolated KR/US Infinite lifecycle closure, never order authority."""
from dataclasses import asdict,dataclass
from hashlib import sha256
import sqlalchemy as sa
from .decision_payload import _dump
from .settlement_inbox import _digest
from .us_sell_cash_refresh import USSellCashProof,KRSellCashProof,_json
from .close_order_review import _valid,FinalOrderSnapshot,compare_orders
from .close_review import _proof_valid,FinalBrokerSnapshot
from .decision_events import Scope
from .buy_cash_gate import _micros
from .tqqq_exit_ledger import terminal_exit
from .kr_infinite_exit_ledger import read_kr_infinite_terminal_exit


@dataclass(frozen=True)
class CycleCloseRevalidation:
    """Fresh separately observed native account proof; never cash authority."""
    original_orders: FinalOrderSnapshot
    broker_snapshot: FinalBrokerSnapshot


class _CloseEvidenceExpired(RuntimeError):
    """Rollback the closure and its revalidation marker together."""


def _current(orders,broker,scope,at):
    return (_valid(orders,scope,orders.observed_at,at) and
            _proof_valid(broker,orders.observed_at,at,scope))


def _same_economics(old,new):
    # Complete native books may arrive in another order; no new order,
    # amendment, fill, cash or physical holding change is silently accepted.
    def holdings(b):return {h.symbol:(h.holding,h.orderable) for h in b.holdings if h.holding or h.orderable}
    return (frozenset(old.original_orders.orders)==frozenset(new.original_orders.orders)
            and old.broker_snapshot.spendable==new.broker_snapshot.spendable
            and holdings(old.broker_snapshot)==holdings(new.broker_snapshot))


def _revalidate_account(db,g,buy,scope,key,current,at):
    # Original cash journal is already clean: revalidation is read only.
    for t in (g.reservations,buy.reserved):
        if db.execute(sa.select(t.c.attempt_id).where(g._where(t,key),t.c.terminal.is_(False)).limit(1)).first():
            return False
    if db.execute(sa.select(g.receipts.c.digest).where(g._where(g.receipts,key),
        g.receipts.c.state.in_(("PENDING","CONFLICT"))).limit(1)).first():return False
    a=g.actions
    if db.execute(sa.select(a.c.action_key).where(a.c.market==scope.market,a.c.account_id==key["account"],
        a.c.env=="practice",sa.or_(a.c.active_attempt_id.is_not(None),a.c.action_state=="UNCERTAIN")).limit(1)).first():return False
    actual={r["symbol"]:r for r in db.execute(sa.select(g.custody).where(g._where(g.custody,key))).mappings()}
    remote={r.symbol:r for r in current.broker_snapshot.holdings}
    for symbol in set(actual)|set(remote):
        local,broker=actual.get(symbol),remote.get(symbol)
        if (local is not None and local["uncertain"]
                or (local["holding"] if local else 0)!=(broker.holding if broker else 0)
                or (local["orderable"] if local else 0)!=(broker.orderable if broker else 0)):
            return False
    reasons=set();problems=set()
    compare_orders(g,db,buy,scope,key,current.original_orders,current.original_orders.observed_at,at,
                   reasons,lambda symbol,reason:problems.add((symbol,reason)))
    return not (reasons or problems)


def complete_native_cycle(buy,*,scope,writer_term,now,cycle,proof,outcomes,events,market,revalidation=None):
    if market=="US":
        prefix,currency,symbol,owner,proof_type,table,read=("TQQQ","USD","TQQQ","TQQQ_INFINITE",USSellCashProof,buy.tqqq_cycle_close,terminal_exit)
    elif market=="KR":
        prefix,currency,symbol,owner,proof_type,table,read=("KR_INF","KRW","122630","KR_INFINITE",KRSellCashProof,buy.kr_infinite_cycle_close,read_kr_infinite_terminal_exit)
    else:raise ValueError("native Infinite market required")
    if (not isinstance(cycle,str) or not cycle or type(proof) is not proof_type
        or not isinstance(scope,Scope) or type(writer_term) is not int or writer_term<1
        or not isinstance(proof.original_orders,FinalOrderSnapshot) or not isinstance(proof.broker_snapshot,FinalBrokerSnapshot)
        or proof.scope!=scope or scope.market!=market or proof.writer_term!=writer_term
        or not _current(proof.original_orders,proof.broker_snapshot,scope,proof.broker_snapshot.observed_at)):
        return prefix+"_CLOSE_ORIGINAL_EVIDENCE_UNPROVEN"
    if not callable(now):return prefix+"_CLOSE_ORIGINAL_EVIDENCE_UNPROVEN"
    clock=now;checked=clock()
    current=proof
    if revalidation is not None:
        if (type(revalidation) is not CycleCloseRevalidation
                or not isinstance(revalidation.original_orders,FinalOrderSnapshot)
                or not isinstance(revalidation.broker_snapshot,FinalBrokerSnapshot)
                or not _current(revalidation.original_orders,revalidation.broker_snapshot,scope,checked)
                or revalidation.original_orders.observed_at<=proof.original_orders.observed_at
                or revalidation.broker_snapshot.observed_at<=proof.broker_snapshot.observed_at
                or revalidation.original_orders.source_digest==proof.original_orders.source_digest
                or revalidation.broker_snapshot.source_digest==proof.broker_snapshot.source_digest
                or not _same_economics(proof,revalidation)):
            return prefix+"_CLOSE_REVALIDATION_UNPROVEN"
        current=revalidation
    def evidence_current():
        nonlocal checked
        at=clock()
        if not _current(current.original_orders,current.broker_snapshot,scope,at) or at<checked:return False
        checked=at;return True
    if not evidence_current():return prefix+"_CLOSE_ORIGINAL_EVIDENCE_UNPROVEN"
    key=dict(market=market,account=sha256(scope.account.encode()).hexdigest())
    g=buy.g;k={**key,"epoch":scope.epoch,"cycle":cycle};pd=_digest(_json(asdict(proof)))
    try:
        with g.engine.begin() as db:
            writer=g._locked(db,g.writer,key,"term");cash=g._locked(db,buy.cash,key,"spendable_micros")
            custody=g._locked(db,g.custody,{**key,"symbol":symbol},"holding")
            if (writer is None or writer["epoch"]!=scope.epoch or writer["term"]!=writer_term
                or cash is None or cash["epoch"]!=scope.epoch or cash["currency"]!=currency or cash["uncertain"] or cash["snapshot_id"]!=proof.snapshot_id
                or cash["revision"]!=proof.revision+1 or cash["spendable_micros"]!=_micros(proof.broker_snapshot.spendable,currency)
                or custody is None or custody["uncertain"] or custody["holding"]!=0 or custody["orderable"]!=0
                or any(h.symbol==symbol and (h.holding or h.orderable) for h in proof.broker_snapshot.holdings)):
                return prefix+"_CLOSE_CASH_OR_CUSTODY_UNPROVEN"
            if not evidence_current():return prefix+"_CLOSE_ORIGINAL_EVIDENCE_UNPROVEN"
            binding=db.execute(sa.select(g.binding.c.symbol).where(g._where(g.binding,{**key,"epoch":scope.epoch,
                "owner":owner,"lifecycle":cycle}))).scalar_one_or_none()
            if binding!=symbol:return prefix+"_CLOSE_CYCLE_UNPROVEN"
            applied=db.execute(sa.select(buy.sell_cash_refreshes).where(g._where(buy.sell_cash_refreshes,key),
                buy.sell_cash_refreshes.c.snapshot_id==proof.snapshot_id)).mappings().one_or_none()
            if (applied is None or applied["proof_digest"]!=pd or applied["source_digest"]!=proof.broker_snapshot.source_digest
                    or applied["previous_snapshot_id"]!=proof.previous_snapshot_id):
                return prefix+"_CLOSE_CASH_PROOF_NOT_APPLIED"
            if revalidation is not None and not _revalidate_account(db,g,buy,scope,key,current,checked):
                return prefix+"_CLOSE_REVALIDATION_UNPROVEN"
            final=read(db,g,scope=scope,cycle=cycle,outcomes=outcomes,events=events)
            if final.status!=prefix+"_TERMINAL_EXIT_VERIFIED" or final.day!=scope.trading_date:
                return prefix+"_CLOSE_TERMINAL_RECEIPT_UNPROVEN"
            originals=[o for o in proof.original_orders.orders if o.symbol==symbol and o.side=="SELL"
                and o.broker_order_no==final.broker_order_no and o.requested==o.filled==final.qty and o.cancelled==o.open_qty==0
                and (market!="KR" or o.exchange=="KRX" and o.notional==final.amount)]
            if len(originals)!=1:return prefix+"_CLOSE_TERMINAL_ORDER_UNPROVEN"
            values=dict(exit_day=final.day,exit_attempt=final.attempt_id,exit_digest=final.digest,
                cash_snapshot_id=proof.snapshot_id,cash_proof_digest=pd,custody_snapshot_id=custody["snapshot_id"],custody_revision=custody["revision"])
            if market=="KR":values["portfolio_epoch"]=final.portfolio_epoch
            digest=sha256(_dump({**k,**values,"exit_day":final.day.isoformat()}).encode()).hexdigest()
            row=db.execute(sa.select(table).where(g._where(table,k))).mappings().one_or_none()
            if row is not None:return prefix+"_CYCLE_CLOSE_ALREADY_PROVEN" if row["close_digest"]==digest and all(row[v]==x for v,x in values.items()) else prefix+"_CYCLE_CLOSE_CONFLICT"
            if not evidence_current():return prefix+"_CLOSE_ORIGINAL_EVIDENCE_UNPROVEN"
            db.execute(table.insert().values(**k,**values,close_digest=digest))
            if revalidation is not None:
                fresh_digest=_digest(_json(asdict(revalidation)))
                db.execute(buy.infinite_cycle_close_revalidation.insert().values(**k,close_digest=digest,
                    cash_proof_digest=pd,evidence_digest=fresh_digest,cash_snapshot_id=proof.snapshot_id,cash_revision=cash["revision"],
                    original_order_source=revalidation.original_orders.source_digest,broker_source=revalidation.broker_snapshot.source_digest,
                    order_observed_at=revalidation.original_orders.observed_at.isoformat(),broker_observed_at=revalidation.broker_snapshot.observed_at.isoformat()))
            if not evidence_current():raise _CloseEvidenceExpired()
    except _CloseEvidenceExpired:
        return prefix+"_CLOSE_ORIGINAL_EVIDENCE_UNPROVEN"
    return prefix+"_CYCLE_COMPLETE_NO_ORDER_AUTHORITY"
