"""Final account risk witness for isolated US BUY fake transport.

The native policy/source adapter must independently prove the snapshot and
freshness. This gate binds that fixture proof to the original durable slot
claim, all account custody revisions and existing risk reservations. It cannot
create broker permission or recover unknown submissions.
"""
from dataclasses import dataclass
from datetime import datetime,timedelta
from hashlib import sha256
import sqlalchemy as sa
from .buy_cash_gate import IsolatedSlotAdmission,risk_holdings_digest
from .holding_ownership import HoldingProof
from .decision_payload import _dump,_scope
from .us_projected_exposure import ProjectedExposure


@dataclass(frozen=True)
class BuyRiskPreIOProof:
    admission:IsolatedSlotAdmission
    cash_revision:int
    holdings:HoldingProof
    custody_rows:tuple[tuple[str,str,int,int,int],...]
    qty:int
    price_micros:int
    verified_final_risk:bool
    source_witness:str
    max_age:timedelta

    def digest(self):
        a=self.admission
        return sha256(_dump(["US_BUY_PREIO_RISK_V1",_scope(a.scope),a.digest,a.capacity,
            a.exposure.digest,a.exposure.cluster,a.snapshot_at,a.holdings_digest,
            self.cash_revision,self.custody_rows,self.qty,self.price_micros,
            self.source_witness,str(self.max_age)]).encode()).hexdigest()


def valid_risk_proof(proof,scope,now):
    if (not isinstance(proof,BuyRiskPreIOProof) or not isinstance(proof.admission,IsolatedSlotAdmission)
            or proof.admission.scope!=scope or scope.market!="US"
            or not isinstance(proof.admission.exposure,ProjectedExposure) or not proof.admission.exposure.valid()
            or not isinstance(proof.holdings,HoldingProof) or proof.holdings.scope!=scope
            or not proof.holdings.account_proven or proof.holdings.blocked
            or proof.verified_final_risk is not True or type(proof.cash_revision) is not int or proof.cash_revision<0
            or type(proof.qty) is not int or proof.qty<1 or type(proof.price_micros) is not int or proof.price_micros<1
            or not isinstance(proof.source_witness,str) or not proof.source_witness.strip()
            or not isinstance(proof.max_age,timedelta) or proof.max_age<=timedelta(0)
            or not isinstance(now,datetime) or now.tzinfo is None or now.utcoffset() is None
            or not isinstance(proof.custody_rows,tuple)
            or any(not isinstance(r,tuple) or len(r)!=5 or not all(isinstance(x,str) and x for x in r[:2])
                or any(type(x) is not int or x<0 for x in r[2:]) or r[4]>r[3] for r in proof.custody_rows)):
        return False
    try:
        at=datetime.fromisoformat(proof.admission.snapshot_at)
        return (at.tzinfo is not None and at.utcoffset() is not None
                and timedelta(0)<=now-at<=proof.max_age
                and risk_holdings_digest(proof.holdings)==proof.admission.holdings_digest)
    except (ValueError,TypeError,ArithmeticError):return False


def check_risk_before_fake_send(c,buy,key,reservation,scope,proof,now,cash_revision):
    """Caller holds writer then cash lock. No network or writes."""
    if scope.market!="US":return proof is None
    g=buy.g
    budget=c.execute(sa.select(buy.slot_budget).where(g._where(buy.slot_budget,key))).mappings().one_or_none()
    claim=c.execute(sa.select(buy.slot_claims).where(buy.slot_claims.c.attempt_id==reservation["attempt_id"])).mappings().one_or_none()
    if budget is None and claim is None:
        return proof is None # legacy fixture-only path
    if budget is None or claim is None or not valid_risk_proof(proof,scope,now):return False
    a=proof.admission
    if (any(budget[k]!=v for k,v in dict(epoch=scope.epoch,digest=a.digest,capacity=a.capacity,
            exposure_digest=a.exposure.digest,snapshot_at=a.snapshot_at,holdings_digest=a.holdings_digest).items())
            or any(claim[k]!=v for k,v in {**key,"epoch":scope.epoch,"digest":a.digest,
                "cluster":a.exposure.cluster,"notional_micros":proof.qty*proof.price_micros}.items())
            or reservation["qty"]!=proof.qty or reservation["price_micros"]!=proof.price_micros):
        return False
    if cash_revision!=proof.cash_revision:return False
    rows=c.execute(sa.select(g.custody).where(g._where(g.custody,key))).mappings().all()
    actual=tuple(sorted((r["symbol"],r["snapshot_id"],r["revision"],r["holding"],r["orderable"]) for r in rows))
    if any(r["uncertain"] for r in rows) or actual!=tuple(sorted(proof.custody_rows)):return False
    if sorted((r["symbol"],r["holding"],r["orderable"]) for r in rows if r["holding"]>0)!=sorted((h.symbol,h.quantity,h.orderable) for h in proof.holdings.proven):
        return False
    if c.execute(sa.select(g.receipts.c.digest).where(g._where(g.receipts,key),g.receipts.c.state.in_(("PENDING","CONFLICT"))).limit(1)).first():
        return False
    # All nonterminal account BUY reservations must be accounted in this
    # budget; an orphan or inconsistent charge cannot silently vanish.
    r,sc=buy.reserved,buy.slot_claims
    invalid=c.execute(sa.select(r.c.attempt_id).select_from(r.outerjoin(sc,r.c.attempt_id==sc.c.attempt_id)).where(
        g._where(r,key),r.c.terminal.is_(False),sa.or_(r.c.infinite_trade_date.is_(None),r.c.symbol!="TQQQ"),sa.or_(sc.c.attempt_id.is_(None),
        sc.c.market!=r.c.market,sc.c.account!=r.c.account,sc.c.epoch!=r.c.epoch,
        sc.c.digest!=a.digest,sc.c.cluster.is_(None),sc.c.notional_micros.is_(None),
        sc.c.notional_micros!=r.c.qty*r.c.price_micros)).limit(1)).first()
    if invalid:return False
    # Re-evaluate native caps with all reserved exposure; exclude this order
    # from pending and add it exactly once. All same-account claims count.
    others=c.execute(sa.select(buy.slot_claims.c.cluster,sa.func.count(),sa.func.sum(buy.slot_claims.c.notional_micros),
        sa.func.count(buy.slot_claims.c.notional_micros)).where(g._where(buy.slot_claims,key),
        buy.slot_claims.c.digest==a.digest,buy.slot_claims.c.attempt_id!=reservation["attempt_id"]).group_by(buy.slot_claims.c.cluster)).all()
    if any(k is None or amount is None or n!=known for k,n,amount,known in others):return False
    if 1+sum(n for _,n,_,_ in others)>a.capacity:return False
    return a.exposure.block_reason({k:int(amount) for k,_,amount,_ in others},proof.qty*proof.price_micros) is None
