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


def _risk_metadata_matches(budget,claim,key,reservation,scope,proof,now,cash_revision):
    if budget is None or claim is None or not valid_risk_proof(proof,scope,now):return False
    a=proof.admission
    if (any(budget[k]!=v for k,v in dict(epoch=scope.epoch,digest=a.digest,capacity=a.capacity,
            exposure_digest=a.exposure.digest,snapshot_at=a.snapshot_at,holdings_digest=a.holdings_digest).items())
            or any(claim[k]!=v for k,v in {**key,"epoch":scope.epoch,"digest":a.digest,
                "cluster":a.exposure.cluster,"notional_micros":proof.qty*proof.price_micros}.items())
            or reservation["qty"]!=proof.qty or reservation["price_micros"]!=proof.price_micros):
        return False
    return cash_revision==proof.cash_revision


def _risk_custody_matches(rows,proof):
    actual=tuple(sorted((r["symbol"],r["snapshot_id"],r["revision"],r["holding"],r["orderable"]) for r in rows))
    if any(r["uncertain"] for r in rows) or actual!=tuple(sorted(proof.custody_rows)):return False
    return sorted((r["symbol"],r["holding"],r["orderable"]) for r in rows if r["holding"]>0)==sorted((h.symbol,h.quantity,h.orderable) for h in proof.holdings.proven)


def _risk_peer_caps(others,proof):
    a=proof.admission
    if any(k is None or amount is None or n!=known for k,n,amount,known in others):return False
    if 1+sum(n for _,n,_,_ in others)>a.capacity:return False
    return a.exposure.block_reason({k:int(amount) for k,_,amount,_ in others},proof.qty*proof.price_micros) is None


def _managed_pg_projection_eligible(c,proof,scope,now):
    """Only exact valid managed fixture proof; all old invalid/legacy paths remain."""
    if (c.dialect.name!="postgresql" or type(proof) is not BuyRiskPreIOProof
            or type(proof.admission) is not IsolatedSlotAdmission
            or type(proof.admission.exposure) is not ProjectedExposure
            or type(proof.holdings) is not HoldingProof
            or type(proof.admission.digest) is not str or len(proof.admission.digest)!=64
            or any(ch not in "0123456789abcdef" for ch in proof.admission.digest)):
        return False
    try:return valid_risk_proof(proof,scope,now)
    except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):return False


def _build_managed_pg_risk_projection(buy):
    """Tagged exact typed fresh read. Caller already owns writer + cash.

    UNION ALL keeps each independent cardinality, all physical custody and
    the original per-cluster nullable SUM/count semantics without a
    cross-product, JSON conversion or lost empty-group guard.
    """
    g=buy.g;b,sc,c,r,rec=buy.slot_budget,buy.slot_claims,g.custody,buy.reserved,g.receipts
    key={k:sa.bindparam("risk_"+k,type_=b.c[k].type) for k in ("market","account")}
    attempt=sa.bindparam("risk_attempt",type_=sc.c.attempt_id.type)
    digest=sa.bindparam("risk_digest",type_=sc.c.digest.type)
    fields=(
        ("market",sa.String()),("account",sa.String()),("epoch",sa.String()),("digest",sa.String()),
        ("capacity",sa.Integer()),("exposure_digest",sa.String()),("snapshot_at",sa.String()),("holdings_digest",sa.String()),
        ("cluster",sa.String()),("notional_micros",sa.BigInteger()),
        ("symbol",sa.String()),("snapshot_id",sa.String()),("revision",sa.Integer()),
        ("holding",sa.Integer()),("orderable",sa.Integer()),("uncertain",sa.Boolean()),
        ("peer_n",sa.BigInteger()),("peer_amount",sa.Numeric()),("peer_known",sa.BigInteger()),
        ("pending",sa.Boolean()),("invalid",sa.Boolean())
    )
    def tagged(tag,**values):
        return sa.select(sa.literal(tag,type_=sa.String()).label("risk_tag"),
            *(values[name].label(name) if name in values else sa.cast(sa.null(),typ).label(name) for name,typ in fields))
    budget=tagged("budget",**{k:b.c[k] for k in ("market","account","epoch","digest","capacity","exposure_digest","snapshot_at","holdings_digest")}
        ).select_from(b).where(g._where(b,key))
    claim=tagged("claim",**{k:sc.c[k] for k in ("market","account","epoch","digest","cluster","notional_micros")}
        ).select_from(sc).where(sc.c.attempt_id==attempt)
    custody=tagged("custody",**{k:c.c[k] for k in ("symbol","snapshot_id","revision","holding","orderable","uncertain")}
        ).select_from(c).where(g._where(c,key))
    pending=sa.exists(sa.select(rec.c.digest).where(g._where(rec,key),rec.c.state.in_(("PENDING","CONFLICT"))))
    invalid=sa.exists(sa.select(r.c.attempt_id).select_from(r.outerjoin(sc,r.c.attempt_id==sc.c.attempt_id)).where(
        g._where(r,key),r.c.terminal.is_(False),sa.or_(r.c.infinite_trade_date.is_(None),r.c.symbol!="TQQQ"),sa.or_(sc.c.attempt_id.is_(None),
        sc.c.market!=r.c.market,sc.c.account!=r.c.account,sc.c.epoch!=r.c.epoch,
        sc.c.digest!=digest,sc.c.cluster.is_(None),sc.c.notional_micros.is_(None),
        sc.c.notional_micros!=r.c.qty*r.c.price_micros)))
    guard=tagged("guard",pending=pending,invalid=invalid)
    peers=tagged("peer",cluster=sc.c.cluster,peer_n=sa.func.count(),
        peer_amount=sa.func.sum(sc.c.notional_micros),peer_known=sa.func.count(sc.c.notional_micros)
        ).select_from(sc).where(g._where(sc,key),sc.c.digest==digest,sc.c.attempt_id!=attempt).group_by(sc.c.cluster)
    return sa.union_all(budget,claim,custody,guard,peers)


def _check_managed_pg_risk(c,buy,key,reservation,scope,proof,now,cash_revision):
    stmt=getattr(buy,"_pg_managed_risk_projection",None)
    if stmt is None:
        stmt=_build_managed_pg_risk_projection(buy)
        # Only immutable SQL syntax, not a result or proof.
        buy._pg_managed_risk_projection=stmt
    rows=c.execute(stmt,dict(risk_market=key["market"],risk_account=key["account"],
        risk_attempt=reservation["attempt_id"],risk_digest=proof.admission.digest)).mappings().all()
    budget=claim=guard=None;custody=[];others=[];groups=set()
    for row in rows:
        tag=row["risk_tag"]
        if tag=="budget":
            if budget is not None:return False
            budget=row
        elif tag=="claim":
            if claim is not None:return False
            claim=row
        elif tag=="guard":
            if guard is not None:return False
            guard=row
        elif tag=="custody":custody.append(row)
        elif tag=="peer":
            if row["cluster"] in groups:return False
            groups.add(row["cluster"])
            others.append((row["cluster"],row["peer_n"],row["peer_amount"],row["peer_known"]))
        else:return False
    if guard is None:return False
    if budget is None and claim is None:return proof is None
    # Recheck the existing exact proof and same semantic failure precedence
    # against this fresh read, never authorize from the eligibility precheck.
    if not _risk_metadata_matches(budget,claim,key,reservation,scope,proof,now,cash_revision):return False
    if not _risk_custody_matches(custody,proof):return False
    if guard["pending"] is not False or guard["invalid"] is not False:return False
    return _risk_peer_caps(others,proof)


def check_risk_before_fake_send(c,buy,key,reservation,scope,proof,now,cash_revision):
    """Caller holds writer then cash lock. No network or writes."""
    if scope.market!="US":return proof is None
    if _managed_pg_projection_eligible(c,proof,scope,now):
        return _check_managed_pg_risk(c,buy,key,reservation,scope,proof,now,cash_revision)
    g=buy.g
    budget=c.execute(sa.select(buy.slot_budget).where(g._where(buy.slot_budget,key))).mappings().one_or_none()
    claim=c.execute(sa.select(buy.slot_claims).where(buy.slot_claims.c.attempt_id==reservation["attempt_id"])).mappings().one_or_none()
    if budget is None and claim is None:
        return proof is None # legacy fixture-only path
    if not _risk_metadata_matches(budget,claim,key,reservation,scope,proof,now,cash_revision):return False
    a=proof.admission
    rows=c.execute(sa.select(g.custody).where(g._where(g.custody,key))).mappings().all()
    if not _risk_custody_matches(rows,proof):return False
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
    return _risk_peer_caps(others,proof)
