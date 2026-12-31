"""Isolated US risk snapshot rollover once old obligations are fully settled.

No implicit time-based reset. A complete independently verified new portfolio
projection and exact local cash/custody/terminal evidence are required. This
first slice does not roll the budget with outstanding BUY or SELL reservations,
nor across trading epochs. Real terminal-order slots stay immutable for audit;
only the separate exact local never-armed BUY proof can release an unused slot.
"""
from dataclasses import dataclass
from datetime import datetime,timezone
from hashlib import sha256
import sqlalchemy as sa
from .buy_cash_gate import IsolatedBuyCashGate,IsolatedSlotAdmission,risk_holdings_digest
from .decision_payload import _dump,_scope
from .decision_events import Scope
from .holding_ownership import HoldingProof
from .us_projected_exposure import ProjectedExposure


@dataclass(frozen=True)
class EntryRiskRefreshProof:
    previous_digest:str
    admission:IsolatedSlotAdmission
    writer_term:int
    cash_snapshot_id:str
    cash_revision:int
    holdings:HoldingProof
    # All local custody rows, including zero holdings; exact revision and id.
    custody_revisions:tuple[tuple[str,str,int],...]
    settled_attempt_ids:tuple[str,...]
    verified_projection_after_terminal:bool
    source_witness:str


def _hex(s):
    return isinstance(s,str) and len(s)==64 and all(x in "0123456789abcdef" for x in s)


def _time(s):
    if not isinstance(s,str):raise ValueError("timestamp required")
    t=datetime.fromisoformat(s)
    if t.tzinfo is None or t.utcoffset() is None or t.astimezone(timezone.utc).isoformat(timespec="microseconds")!=s:
        raise ValueError("canonical UTC timestamp required")
    return t


class IsolatedEntryRiskRefresh:
    def __init__(self,buy):
        if not isinstance(buy,IsolatedBuyCashGate):raise ValueError("isolated cash gate required")
        self.buy,self.g=buy,buy.g

    def refresh(self,proof):
        if not isinstance(proof,EntryRiskRefreshProof):return "RISK_REFRESH_UNPROVEN"
        a=proof.admission
        if (not isinstance(a,IsolatedSlotAdmission) or not isinstance(a.scope,Scope) or a.scope.market!="US" or
                not _hex(a.digest) or not _hex(proof.previous_digest) or a.digest==proof.previous_digest
                or type(a.capacity) is not int or not 0<a.capacity<=2**31-1
                or not isinstance(a.exposure,ProjectedExposure) or not a.exposure.valid()
                or not isinstance(proof.holdings,HoldingProof) or proof.holdings.scope!=a.scope
                or not proof.holdings.account_proven or proof.holdings.blocked
                or proof.verified_projection_after_terminal is not True
                or type(proof.writer_term) is not int or type(proof.cash_revision) is not int or proof.cash_revision<0
                or not isinstance(proof.cash_snapshot_id,str) or not proof.cash_snapshot_id
                or not isinstance(proof.source_witness,str) or not proof.source_witness.strip()
                or not isinstance(proof.custody_revisions,tuple) or not isinstance(proof.settled_attempt_ids,tuple)
                or any(not isinstance(x,tuple) or len(x)!=3 or not isinstance(x[0],str) or
                    not isinstance(x[1],str) or type(x[2]) is not int or x[2]<0 for x in proof.custody_revisions)
                or any(not isinstance(x,str) or not x for x in proof.settled_attempt_ids)):
            return "RISK_REFRESH_UNPROVEN"
        try:
            new_time=_time(a.snapshot_at)
            if risk_holdings_digest(proof.holdings)!=a.holdings_digest:return "RISK_REFRESH_HOLDING_PROOF_MISMATCH"
            proof_payload=_dump(["RISK_REFRESH_V1",_scope(a.scope),proof.previous_digest,
                a.digest,a.capacity,a.exposure.digest,a.snapshot_at,a.holdings_digest,proof.writer_term,
                proof.cash_snapshot_id,proof.cash_revision,proof.custody_revisions,proof.settled_attempt_ids,
                proof.source_witness])
            digest=sha256(proof_payload.encode()).hexdigest()
        except (ValueError,TypeError,ArithmeticError):return "RISK_REFRESH_UNPROVEN"
        key=dict(market="US",account=sha256(a.scope.account.encode()).hexdigest())
        g,b=self.g,self.buy
        with g.engine.begin() as c:
            w=g._locked(c,g.writer,key,"term")
            cash=g._locked(c,b.cash,key,"spendable_micros")
            if (w is None or w["epoch"]!=a.scope.epoch or w["term"]!=proof.writer_term
                    or cash is None or cash["epoch"]!=a.scope.epoch or cash["uncertain"]
                    or cash["currency"]!="USD" or cash["snapshot_id"]!=proof.cash_snapshot_id
                    or cash["revision"]!=proof.cash_revision):
                return "RISK_REFRESH_WRITER_OR_CASH_STALE"
            budget=c.execute(sa.select(b.slot_budget).where(g._where(b.slot_budget,key))).mappings().one_or_none()
            if budget is None or budget["epoch"]!=a.scope.epoch:return "RISK_REFRESH_BUDGET_UNPROVEN"
            j=b.risk_refreshes
            old=c.execute(sa.select(j).where(g._where(j,{**key,"previous_digest":proof.previous_digest}))).mappings().one_or_none()
            if old is not None:
                return "RISK_REFRESH_ALREADY_APPLIED" if old["proof_digest"]==digest and budget["digest"]==a.digest else "RISK_REFRESH_SNAPSHOT_REPLAY_CONFLICT"
            if budget["digest"]!=proof.previous_digest or budget["exposure_digest"] is None:
                return "RISK_REFRESH_PREVIOUS_SNAPSHOT_STALE"
            try:
                if new_time<=_time(budget["snapshot_at"]):return "RISK_REFRESH_SNAPSHOT_TIME_STALE"
            except (ValueError,TypeError):return "RISK_REFRESH_PREVIOUS_SNAPSHOT_UNPROVEN"
            # A newly verified projection must be observed strictly after
            # any exact local never-armed release whose unused slot belonged
            # to this prior digest. Otherwise rolling once could permanently
            # strand the later validated retry chain.
            from .us_prepared_buy_retirement import REASON
            no_send=g.local_no_send
            for local in c.execute(sa.select(no_send).where(g._where(no_send,{**key,"epoch":a.scope.epoch}),
                no_send.c.reason==REASON,sa.or_(
                    no_send.c.us_buy_no_send_proof["slot"]["digest"].as_string()==proof.previous_digest,
                    no_send.c.us_buy_no_send_proof["budget"]["digest"].as_string()==proof.previous_digest))).mappings():
                body=local["us_buy_no_send_proof"]
                try:
                    if not isinstance(body,dict) or sha256(_dump(body).encode()).hexdigest()!=local["us_buy_no_send_digest"]:
                        return "RISK_REFRESH_LOCAL_NO_SEND_UNPROVEN"
                    if body["slot"]["digest"]!=proof.previous_digest:continue
                    retired=datetime.fromisoformat(body["checked_at"])
                    if (retired.tzinfo is None or retired.utcoffset() is None or local["writer_term"]!=proof.writer_term
                            or body["budget"]!=dict(budget)):
                        return "RISK_REFRESH_LOCAL_NO_SEND_UNPROVEN"
                    if new_time<=retired:return "RISK_REFRESH_POST_RETIREMENT_SNAPSHOT_REQUIRED"
                except (KeyError,TypeError,ValueError,AttributeError):return "RISK_REFRESH_LOCAL_NO_SEND_UNPROVEN"
            if c.execute(sa.select(j.c.new_digest).where(g._where(j,key),sa.or_(j.c.new_digest==a.digest,j.c.previous_digest==a.digest))).first():
                return "RISK_REFRESH_SNAPSHOT_REUSED"
            for table in (b.reserved,g.reservations):
                if c.execute(sa.select(table.c.attempt_id).where(g._where(table,key),table.c.terminal.is_(False)).limit(1)).first():
                    return "RISK_REFRESH_OUTSTANDING_RESERVATION"
            if c.execute(sa.select(g.receipts.c.digest).where(g._where(g.receipts,key),g.receipts.c.state.in_(("PENDING","CONFLICT"))).limit(1)).first():
                return "RISK_REFRESH_PENDING_RECEIPT"
            rows=c.execute(sa.select(g.custody).where(g._where(g.custody,key))).mappings().all()
            actual=tuple(sorted((r["symbol"],r["snapshot_id"],r["revision"]) for r in rows))
            if any(r["uncertain"] for r in rows) or actual!=tuple(sorted(proof.custody_revisions)):
                return "RISK_REFRESH_CUSTODY_STALE"
            if sorted((r["symbol"],r["holding"],r["orderable"]) for r in rows if r["holding"]>0)!=sorted((p.symbol,p.quantity,p.orderable) for p in proof.holdings.proven):
                return "RISK_REFRESH_HOLDINGS_MISMATCH"
            for p in proof.holdings.proven:
                binding=c.execute(sa.select(g.binding.c.symbol).where(g._where(g.binding,
                    {**key,"epoch":a.scope.epoch,"owner":p.owner,"lifecycle":p.cycle_id}))).scalar_one_or_none()
                if binding!=p.symbol:return "RISK_REFRESH_OWNERSHIP_UNPROVEN"
            claims=c.execute(sa.select(b.slot_claims).where(g._where(b.slot_claims,key),b.slot_claims.c.digest==budget["digest"])).mappings().all()
            ids=tuple(sorted(r["attempt_id"] for r in claims))
            if ids!=tuple(sorted(proof.settled_attempt_ids)):
                return "RISK_REFRESH_ATTEMPT_SET_UNPROVEN"
            # Terminal flag alone is not proof. Check original cash release
            # journal and authoritative native state for every charged attempt.
            for claim in claims:
                aid=claim["attempt_id"]
                r=c.execute(sa.select(b.reserved).where(b.reserved.c.attempt_id==aid)).mappings().one_or_none()
                cash_j=c.execute(sa.select(b.cash_refreshes).where(b.cash_refreshes.c.attempt_id==aid)).mappings().one_or_none()
                t=c.execute(sa.select(g.attempts).where(g.attempts.c.attempt_id==aid)).mappings().one_or_none()
                if (r is None or not r["terminal"] or r["epoch"]!=a.scope.epoch
                        or any(r[k]!=v for k,v in key.items()) or claim["notional_micros"]!=r["qty"]*r["price_micros"]
                        or cash_j is None or any(cash_j[k]!=v for k,v in key.items())
                        or t is None or not t["authoritative"] or t["action_key"]!=r["action_key"]
                        or t["requested_qty"]!=r["qty"] or t["cumulative_filled_qty"]!=r["filled_qty"]
                        or t["client_order_key"]!=r["client_key"] or t["attempt_state"] not in {"FILLED","CANCELLED_ZERO_FILL","CANCELLED_PARTIAL_FILL"}):
                    return "RISK_REFRESH_TERMINAL_UNPROVEN"
                action=c.execute(sa.select(g.actions).where(g.actions.c.action_key==r["action_key"])).mappings().one_or_none()
                if action is None or action["active_attempt_id"] is not None or action["cumulative_filled_qty"]!=r["filled_qty"]:
                    return "RISK_REFRESH_TERMINAL_UNPROVEN"
                if t["attempt_state"]=="FILLED" and (r["filled_qty"]!=r["qty"] or action["action_state"]!="SATISFIED"):
                    return "RISK_REFRESH_TERMINAL_UNPROVEN"
                if t["attempt_state"] in {"CANCELLED_ZERO_FILL","CANCELLED_PARTIAL_FILL"}:
                    cancel=c.execute(sa.select(g.cancel_proofs).where(g.cancel_proofs.c.attempt_id==aid)).mappings().one_or_none()
                    if (cancel is None or any(cancel[k]!=v for k,v in key.items()) or
                            cancel["filled"]!=r["filled_qty"] or cancel["cancelled"]!=r["qty"]-r["filled_qty"] or
                            (t["attempt_state"]=="CANCELLED_ZERO_FILL")!=(r["filled_qty"]==0)):
                        return "RISK_REFRESH_TERMINAL_UNPROVEN"
            transition=_dump(["RISK_REFRESH_TRANSITION_V1",dict(budget),proof_payload])
            c.execute(j.insert().values(**key,previous_digest=proof.previous_digest,new_digest=a.digest,proof_digest=digest,
                transition_payload=transition,transition_digest=sha256(transition.encode()).hexdigest()))
            changed=c.execute(b.slot_budget.update().where(g._where(b.slot_budget,{**key,"digest":proof.previous_digest})).values(
                digest=a.digest,capacity=a.capacity,exposure_digest=a.exposure.digest,snapshot_at=a.snapshot_at,holdings_digest=a.holdings_digest))
            if changed.rowcount!=1:raise RuntimeError("risk budget changed; rollback")
        return "RISK_REFRESHED_NO_ORDER_AUTHORITY"
