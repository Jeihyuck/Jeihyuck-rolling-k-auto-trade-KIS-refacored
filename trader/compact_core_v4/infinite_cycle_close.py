"""Common isolated KR/US Infinite lifecycle closure, never order authority."""
from dataclasses import asdict
from hashlib import sha256
import sqlalchemy as sa
from .decision_payload import _dump
from .settlement_inbox import _digest
from .us_sell_cash_refresh import USSellCashProof,KRSellCashProof,_json
from .close_order_review import _valid,FinalOrderSnapshot
from .close_review import _proof_valid,FinalBrokerSnapshot
from .decision_events import Scope
from .buy_cash_gate import _micros
from .tqqq_exit_ledger import terminal_exit
from .kr_infinite_exit_ledger import read_kr_infinite_terminal_exit


def complete_native_cycle(buy,*,scope,writer_term,now,cycle,proof,outcomes,events,market):
    if market=="US":
        prefix,currency,symbol,owner,proof_type,table,read=("TQQQ","USD","TQQQ","TQQQ_INFINITE",USSellCashProof,buy.tqqq_cycle_close,terminal_exit)
    elif market=="KR":
        prefix,currency,symbol,owner,proof_type,table,read=("KR_INF","KRW","122630","KR_INFINITE",KRSellCashProof,buy.kr_infinite_cycle_close,read_kr_infinite_terminal_exit)
    else:raise ValueError("native Infinite market required")
    if (not isinstance(cycle,str) or not cycle or type(proof) is not proof_type
        or not isinstance(scope,Scope) or type(writer_term) is not int or writer_term<1
        or not isinstance(proof.original_orders,FinalOrderSnapshot) or not isinstance(proof.broker_snapshot,FinalBrokerSnapshot)
        or proof.scope!=scope or scope.market!=market or proof.writer_term!=writer_term
        or not _valid(proof.original_orders,scope,proof.original_orders.observed_at,now)
        or not _proof_valid(proof.broker_snapshot,proof.original_orders.observed_at,now,scope)):
        return prefix+"_CLOSE_ORIGINAL_EVIDENCE_UNPROVEN"
    key=dict(market=market,account=sha256(scope.account.encode()).hexdigest())
    g=buy.g;k={**key,"epoch":scope.epoch,"cycle":cycle};pd=_digest(_json(asdict(proof)))
    with g.engine.begin() as db:
        writer=g._locked(db,g.writer,key,"term");cash=g._locked(db,buy.cash,key,"spendable_micros")
        custody=g._locked(db,g.custody,{**key,"symbol":symbol},"holding")
        if (writer is None or writer["epoch"]!=scope.epoch or writer["term"]!=writer_term
            or cash is None or cash["epoch"]!=scope.epoch or cash["currency"]!=currency or cash["uncertain"] or cash["snapshot_id"]!=proof.snapshot_id
            or cash["revision"]!=proof.revision+1 or cash["spendable_micros"]!=_micros(proof.broker_snapshot.spendable,currency)
            or custody is None or custody["uncertain"] or custody["holding"]!=0 or custody["orderable"]!=0
            or any(h.symbol==symbol and (h.holding or h.orderable) for h in proof.broker_snapshot.holdings)):
            return prefix+"_CLOSE_CASH_OR_CUSTODY_UNPROVEN"
        binding=db.execute(sa.select(g.binding.c.symbol).where(g._where(g.binding,{**key,"epoch":scope.epoch,
            "owner":owner,"lifecycle":cycle}))).scalar_one_or_none()
        if binding!=symbol:return prefix+"_CLOSE_CYCLE_UNPROVEN"
        applied=db.execute(sa.select(buy.sell_cash_refreshes).where(g._where(buy.sell_cash_refreshes,key),
            buy.sell_cash_refreshes.c.snapshot_id==proof.snapshot_id)).mappings().one_or_none()
        if (applied is None or applied["proof_digest"]!=pd or applied["source_digest"]!=proof.broker_snapshot.source_digest
                or applied["previous_snapshot_id"]!=proof.previous_snapshot_id):
            return prefix+"_CLOSE_CASH_PROOF_NOT_APPLIED"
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
        db.execute(table.insert().values(**k,**values,close_digest=digest))
    return prefix+"_CYCLE_COMPLETE_NO_ORDER_AUTHORITY"
