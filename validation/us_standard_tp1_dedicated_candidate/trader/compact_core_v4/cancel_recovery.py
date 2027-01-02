"""S09 exact isolated terminal cancellation proof, not broker recovery authority."""
from dataclasses import dataclass,asdict
from datetime import date
from decimal import Decimal

import sqlalchemy as sa
from trader.execution_state import SemanticActionIdentity
from trader.settlement.schema import applications, evidence
from .reservation_gateway import IsolatedReservationGateway
from .recovery_budget import BoundaryRecoveryBudget, RecoveryBudgetExpired
from .boundary_budget_errors import is_native_budget_timeout


@dataclass(frozen=True)
class CancellationCustodyWitness:
    writer_term: int
    revision: int
    snapshot_id: str
    holding: int
    notional: Decimal
    ack_proof_digest: str

    def valid(self):
        return (all(type(x) is int and x>=0 for x in (self.writer_term,self.revision,self.holding))
                and isinstance(self.snapshot_id,str) and bool(self.snapshot_id)
                and isinstance(self.notional,Decimal) and self.notional.is_finite() and self.notional>=0
                and isinstance(self.ack_proof_digest,str) and bool(self.ack_proof_digest))


@dataclass(frozen=True)
class TerminalCancellationEvidence:
    broker_order_no: str
    cancel_order_no: str
    client_key: str
    trade_date: date
    exchange: str
    requested: int
    filled: int
    cancelled: int
    open_qty: int
    proof_digest: str
    authoritative: bool
    custody_witness: CancellationCustodyWitness | None = None

    def valid(self):
        return (self.authoritative is True and type(self.trade_date) is date
                and all(isinstance(v,str) and v for v in (self.broker_order_no,self.cancel_order_no,self.client_key,self.exchange,self.proof_digest))
                and all(type(v) is int and v>=0 for v in (self.requested,self.filled,self.cancelled,self.open_qty))
                and self.requested>0 and self.cancelled>0 and self.open_qty==0 and self.filled+self.cancelled==self.requested
                and (self.custody_witness is None or (isinstance(self.custody_witness,CancellationCustodyWitness)
                     and self.custody_witness.valid() and (self.filled==0)==(self.custody_witness.notional==0))))


def tqqq_cancel_body(identity,attempt_id,proof):
    i=asdict(identity);i["trade_date"]=identity.trade_date.isoformat()
    p=asdict(proof);p.pop("proof_digest");p["trade_date"]=proof.trade_date.isoformat()
    if proof.custody_witness is not None:p["custody_witness"]["notional"]=str(proof.custody_witness.notional)
    return dict(identity=i,symbol="TQQQ",attempt_id=attempt_id,proof=p)


def tqqq_cancel_digest(identity,attempt_id,proof):
    from .settlement_inbox import _digest
    return _digest(tqqq_cancel_body(identity,attempt_id,proof))


@dataclass(frozen=True)
class BoundaryCancelCandidate:
    identity: SemanticActionIdentity
    symbol: str
    attempt_id: str
    proof: TerminalCancellationEvidence


class IsolatedCancelRecovery:
    def __init__(self,gateway:IsolatedReservationGateway,*,tqqq_stage_tables=None):
        if not isinstance(gateway,IsolatedReservationGateway):raise ValueError("isolated gateway required")
        self.g=gateway
        self._tqqq_stage_tables=tqqq_stage_tables

    def recover_boundary(self, *, candidates: tuple[BoundaryCancelCandidate, ...],
                         budget: BoundaryRecoveryBudget) -> tuple[str, ...]:
        """Process an already selected, verified-source batch (max four).

        No broker I/O, retry, or original-order inference here. The independent
        boundary scheduler owns candidate discovery and fair rotation. A deferred
        candidate and all untouched candidates retain their existing fences.
        """
        if (not isinstance(candidates, tuple) or len(candidates)>4
                or not all(isinstance(c, BoundaryCancelCandidate) for c in candidates)
                or not isinstance(budget, BoundaryRecoveryBudget)):
            raise ValueError("bounded recovery batch required")
        if any(not isinstance(c.attempt_id,str) or not c.attempt_id for c in candidates) or len({c.attempt_id for c in candidates})!=len(candidates):
            raise ValueError("unique recovery attempt required")
        results=[]
        for c in candidates:
            result=self.apply(identity=c.identity,symbol=c.symbol,attempt_id=c.attempt_id,
                              proof=c.proof,budget=budget)
            results.append(result)
            if result=="DEFERRED_BUDGET":
                results.extend(["NOT_ATTEMPTED_BUDGET"]*(len(candidates)-len(results)))
                break
        return tuple(results)

    def _proven_partial_settlement(self,conn,identity,ack,proof,budget=None):
        where={"env":"practice","market":identity.market,"account_scope":identity.account_id,"trading_epoch_id":identity.trading_epoch_id,
               "strategy_owner":identity.strategy_owner,"position_cycle_id":identity.lifecycle_id,"client_order_key":proof.client_key,
               "broker_trade_date":proof.trade_date,"exchange":proof.exchange,"side":"SELL","requested_qty":proof.requested}
        if budget is not None:budget.prepare(conn,"partial_ledger")
        lookup={k:v for k,v in where.items() if k!="requested_qty"} if proof.custody_witness is not None else where
        # Two rows suffice to disprove uniqueness; do not select only the
        # desired requested quantity when an original custody witness exists.
        # Read application + its exact evidence in one statement/snapshot.
        stmt=sa.select(applications)
        if proof.filled:
            stmt=sa.select(applications,evidence).select_from(applications.outerjoin(
                evidence,evidence.c.evidence_id==applications.c.last_evidence_id))
        rows=conn.execute(stmt.where(self.g._where(applications,lookup)).limit(2)).mappings().all()
        if budget is not None:budget.require("partial_ledger_done")
        if proof.custody_witness is not None and any(row["requested_qty"]!=proof.requested for row in rows):return False
        if proof.filled==0:
            return not rows or (len(rows)==1 and rows[0]["applied_qty"]==0 and rows[0]["priced_qty"]==0
                                and (proof.custody_witness is None or rows[0]["applied_notional"]==0))
        if len(rows)!=1:return False
        row=rows[0]
        if row["applied_qty"]!=proof.filled or row["priced_qty"]!=proof.filled or not row["last_evidence_id"]:return False
        if proof.custody_witness is not None and (row["price_status"]!="CONFIRMED" or row["applied_notional"]!=proof.custody_witness.notional):return False
        if row[evidence.c.evidence_id] is None:return False
        if proof.custody_witness is not None and (any(row[evidence.c[k]]!=v for k,v in where.items() if k!="requested_qty")
                or row["currency"]!=("KRW" if identity.market=="KR" else "USD") or row[evidence.c.currency]!=row["currency"]):return False
        return (row[evidence.c.settlement_key]==row[applications.c.settlement_key] and row[evidence.c.broker_order_no]==ack["broker_order_no"]
                and row[evidence.c.confirmed_cumulative_qty]==proof.filled and row[evidence.c.evidence_type]=="KIS_ORDER_CUMULATIVE_ACTUAL")

    def apply(self,*,identity:SemanticActionIdentity,symbol:str,attempt_id:str,proof:TerminalCancellationEvidence,budget:BoundaryRecoveryBudget|None=None)->str:
        # Only callers in the independent recovery lane supply a shared budget.
        # Exceptions leave the existing transaction before being classified.
        if budget is not None and not isinstance(budget,BoundaryRecoveryBudget):
            raise ValueError("invalid recovery budget")
        try:
            return self._apply(identity=identity,symbol=symbol,attempt_id=attempt_id,proof=proof,budget=budget)
        except RecoveryBudgetExpired:
            return "DEFERRED_BUDGET"
        except sa.exc.DBAPIError as exc:
            if budget is not None and is_native_budget_timeout(exc):
                return "DEFERRED_BUDGET"
            raise

    def _apply(self,*,identity,symbol,attempt_id,proof,budget):
        if (not isinstance(identity,SemanticActionIdentity) or identity.env!="practice" or not isinstance(proof,TerminalCancellationEvidence)
                or not proof.valid() or proof.trade_date!=identity.trade_date or not isinstance(symbol,str) or not symbol or not isinstance(attempt_id,str) or not attempt_id):return "CANCEL_PROOF_UNVERIFIED"
        native_tqqq=(identity.market=="US" and symbol=="TQQQ" and identity.strategy_owner=="TQQQ_INFINITE"
            and identity.action=="TAKE_PROFIT_TQQQ_INFINITE" and identity.action_instance is not None)
        native_body=None
        if native_tqqq:
            if (proof.custody_witness is None or proof.proof_digest!=tqqq_cancel_digest(identity,attempt_id,proof)):
                return "TQQQ_NATIVE_CANCEL_PROOF_UNVERIFIED"
            native_body=tqqq_cancel_body(identity,attempt_id,proof)
        physical=dict(market=identity.market,account=identity.account_id,symbol=symbol)
        key={k:v for k,v in physical.items() if k!="symbol"}
        if budget is not None:budget.require("connect",reserve=.25)
        with self.g.engine.begin() as conn:
            if budget is not None:budget.prepare(conn,"writer",reserve=.25)
            writer=self.g._locked(conn,self.g.writer,key,"term")
            if budget is not None:budget.prepare(conn,"custody",reserve=.25)
            custody=self.g._locked(conn,self.g.custody,physical,"holding")
            if writer is None or custody is None or writer["epoch"]!=identity.trading_epoch_id:return "CANCEL_SCOPE_UNPROVEN"
            witness=proof.custody_witness
            if native_tqqq:
                recorded=conn.execute(sa.select(self.g.tqqq_cancel_proofs).where(self.g.tqqq_cancel_proofs.c.attempt_id==attempt_id)).mappings().one_or_none()
                if recorded is not None:
                    terminal=conn.execute(sa.select(self.g.cancel_proofs).where(self.g.cancel_proofs.c.attempt_id==attempt_id)).mappings().one_or_none()
                    expected={**key,"trade_date":proof.trade_date,"exchange":proof.exchange,"cancel_order_no":proof.cancel_order_no,
                        "proof_digest":proof.proof_digest,"filled":proof.filled,"cancelled":proof.cancelled}
                    if (recorded["digest"]==proof.proof_digest and recorded["body"]==native_body and terminal is not None
                        and all(terminal[k]==v for k,v in expected.items())):return "CANCEL_ALREADY_APPLIED"
                    conn.execute(self.g.custody.update().where(self.g._where(self.g.custody,physical)).values(uncertain=True,uncertain_reason="CANCEL_IDENTITY_CONFLICT"))
                    return "CANCEL_IDENTITY_CONFLICT_FENCED"
            if witness is not None and (writer["term"]!=witness.writer_term or custody["revision"]!=witness.revision
                    or custody["snapshot_id"]!=witness.snapshot_id or custody["holding"]!=witness.holding):
                return "CANCEL_STALE_CUSTODY_WITNESS"
            if budget is not None:budget.prepare(conn,"reservation",reserve=.25)
            r=conn.execute(sa.select(self.g.reservations).where(self.g.reservations.c.attempt_id==attempt_id).with_for_update()).mappings().one_or_none()
            if budget is not None:budget.prepare(conn,"original_ack",reserve=.25)
            ack=conn.execute(sa.select(self.g.ack_bindings).where(self.g.ack_bindings.c.attempt_id==attempt_id)).mappings().one_or_none()
            if (r is None or ack is None or r["action_key"]!=identity.action_key or any(r[k]!=v for k,v in physical.items())
                    or r["client_key"]!=proof.client_key or r["requested"]!=proof.requested or r["filled"]!=proof.filled
                    or ack["side"]!="SELL" or ack["symbol"]!=symbol or ack["broker_order_no"]!=proof.broker_order_no or ack["client_key"]!=proof.client_key or ack["exchange"]!=proof.exchange or ack["trade_date"]!=proof.trade_date):
                return "CANCEL_ORIGINAL_ACK_OR_RESERVATION_UNPROVEN"
            if witness is not None and (r["writer_term"]!=witness.writer_term or ack["market"]!=identity.market
                    or ack["account"]!=identity.account_id or ack["proof_digest"]!=witness.ack_proof_digest):
                return "CANCEL_STALE_ORIGINAL_ACK_WITNESS"
            if budget is not None:budget.prepare(conn,"pending_fill",reserve=.25)
            pending=conn.execute(sa.select(self.g.receipts.c.digest).where(self.g._where(self.g.receipts,physical),self.g.receipts.c.state.in_(("PENDING","CONFLICT"))).limit(1)).scalar_one_or_none()
            if pending is not None:return "FILL_EVIDENCE_PENDING"
            if not self._proven_partial_settlement(conn,identity,ack,proof,budget):return "CANCEL_PARTIAL_SETTLEMENT_UNPROVEN"
            table=self.g.cancel_proofs
            canonical={**key,"trade_date":proof.trade_date,"exchange":proof.exchange,"cancel_order_no":proof.cancel_order_no,"proof_digest":proof.proof_digest,"filled":proof.filled,"cancelled":proof.cancelled}
            if budget is not None:budget.prepare(conn,"cancel_replay",reserve=.25)
            old=conn.execute(sa.select(table).where(table.c.attempt_id==attempt_id)).mappings().one_or_none()
            if old is not None:
                exact=all(old[k]==v for k,v in canonical.items())
                if native_tqqq:
                    recorded=conn.execute(sa.select(self.g.tqqq_cancel_proofs).where(self.g.tqqq_cancel_proofs.c.attempt_id==attempt_id)).mappings().one_or_none()
                    exact=exact and recorded is not None and recorded["digest"]==proof.proof_digest and recorded["body"]==native_body
                if exact:return "CANCEL_ALREADY_APPLIED"
                if budget is not None:budget.prepare(conn,"conflict_fence",reserve=.25)
                conn.execute(self.g.custody.update().where(self.g._where(self.g.custody,physical)).values(uncertain=True,uncertain_reason="CANCEL_IDENTITY_CONFLICT"))
                if budget is not None:budget.require("conflict_before_commit",reserve=.25)
                return "CANCEL_IDENTITY_CONFLICT_FENCED"
            if r["terminal"]:return "CANCEL_TERMINAL_CONFLICT"
            if budget is not None:budget.prepare(conn,"cancel_peer",reserve=.25)
            peer=conn.execute(sa.select(table.c.attempt_id).where(self.g._where(table,{k:v for k,v in canonical.items() if k not in {"proof_digest","filled","cancelled"}}))).scalar_one_or_none()
            if peer is not None:
                if budget is not None:budget.prepare(conn,"peer_scope",reserve=.25)
                other=conn.execute(sa.select(self.g.ack_bindings).where(self.g.ack_bindings.c.attempt_id==peer)).mappings().one()
                for affected in (physical,{k:other[k] for k in physical}):
                    if budget is not None:budget.prepare(conn,"peer_conflict_fence",reserve=.25)
                    conn.execute(self.g.custody.update().where(self.g._where(self.g.custody,affected)).values(uncertain=True,uncertain_reason="CANCEL_IDENTITY_CONFLICT"))
                if budget is not None:budget.require("peer_conflict_before_commit",reserve=.25)
                return "CANCEL_IDENTITY_CONFLICT_FENCED"
            base_qty=0
            # Isolated ordinary-US TP1 ordinal2 fixture only. Keep all
            # original native cancel/receipt/replay/peer guards above.
            if (identity.market=="US" and identity.strategy_owner=="US_STANDARD"
                    and identity.action=="SELL:TAKE_PROFIT_TP1" and identity.action_instance is None
                    and getattr(self.g,"us_standard_tp1_second_proofs",None) is not None):
                t=conn.execute(sa.select(self.g.attempts.c.attempt_no,self.g.attempts.c.action_key).where(
                    self.g.attempts.c.attempt_id==attempt_id)).one_or_none()
                m=conn.execute(sa.select(self.g.us_standard_tp1_second_proofs.c.attempt_id).where(
                    self.g.us_standard_tp1_second_proofs.c.attempt_id==attempt_id)).scalar_one_or_none()
                if t is None or t.action_key!=identity.action_key:return "US_STANDARD_TP1_SECOND_CANCEL_PREFIX_UNPROVEN"
                if t.attempt_no!=1 or m is not None:
                    from .us_standard_tp1_native_fixture import USStandardTP1FixtureRoute
                    from .us_standard_tp1_second_fixture import USStandardTP1SecondFixture
                    authority=getattr(self.g,"_us_standard_tp1_fixture",None)
                    if (t.attempt_no!=2 or m!=attempt_id or type(authority) is not USStandardTP1FixtureRoute
                            or type(authority.second) is not USStandardTP1SecondFixture or not authority.second.partial_mode):
                        return "US_STANDARD_TP1_SECOND_CANCEL_PREFIX_UNPROVEN"
                    base_qty=authority.second.cancel_base(conn,identity,attempt_id,proof,custody)
                    if type(base_qty) is not int or base_qty<=0:return "US_STANDARD_TP1_SECOND_CANCEL_PREFIX_UNPROVEN"
            if native_tqqq:
                action=conn.execute(sa.select(self.g.actions.c.filled_qty_before_attempt).where(
                    self.g.actions.c.action_key==identity.action_key)).scalar_one_or_none()
                if action:
                    from .tqqq_exit_ledger import verified_partial_attempt_base
                    from .decision_events import Scope
                    from hashlib import sha256
                    if self._tqqq_stage_tables is None:return "TQQQ_PARTIAL_EXIT_LINEAGE_UNPROVEN"
                    pr=conn.execute(sa.select(self.g.tqqq_exit_proofs.c.payload).where(
                        self.g.tqqq_exit_proofs.c.attempt_id==attempt_id)).scalar_one_or_none()
                    try:
                        market,account,day,epoch=pr["data"]["scope"]
                        if (market!="US" or date.fromisoformat(day)!=identity.trade_date or epoch!=identity.trading_epoch_id
                            or sha256(account.encode()).hexdigest()!=identity.account_id):return "TQQQ_PARTIAL_EXIT_LINEAGE_UNPROVEN"
                        scope=Scope(market,account,identity.trade_date,epoch)
                    except (KeyError,TypeError,AttributeError,ValueError):return "TQQQ_PARTIAL_EXIT_LINEAGE_UNPROVEN"
                    base_qty=verified_partial_attempt_base(conn,self.g,identity=identity,attempt_id=attempt_id,scope=scope,
                        outcomes=self._tqqq_stage_tables[0],events=self._tqqq_stage_tables[1])
                    if base_qty is None or base_qty!=action:return "TQQQ_PARTIAL_EXIT_LINEAGE_UNPROVEN"
            if budget is not None:budget.prepare(conn,"native_claim",reserve=.25)
            snap=self.g.claims.record_observation(identity,attempt_id=attempt_id,state="CANCELLED",cumulative_filled_qty=proof.filled,authoritative=True,_conn=conn)
            if snap.active_attempt_id is not None or snap.cumulative_filled_qty!=base_qty+proof.filled:
                raise RuntimeError("native terminal claim state unproven")
            if budget is not None:budget.prepare(conn,"cancel_proof",reserve=.25)
            conn.execute(table.insert().values(**canonical,attempt_id=attempt_id))
            if native_tqqq:
                conn.execute(self.g.tqqq_cancel_proofs.insert().values(attempt_id=attempt_id,digest=proof.proof_digest,body=native_body))
            if budget is not None:budget.prepare(conn,"terminal_reservation",reserve=.25)
            conn.execute(self.g.reservations.update().where(self.g.reservations.c.attempt_id==attempt_id).values(terminal=True))
            reason=(custody["uncertain_reason"] or "UNCLASSIFIED_CUSTODY_FENCE") if custody["uncertain"] and custody["uncertain_reason"] not in {"FILL_REQUIRES_FRESH_CUSTODY","TERMINAL_REQUIRES_FRESH_CUSTODY"} else "TERMINAL_REQUIRES_FRESH_CUSTODY"
            if budget is not None:budget.prepare(conn,"custody_fence",reserve=.25)
            conn.execute(self.g.custody.update().where(self.g._where(self.g.custody,physical)).values(uncertain=True,uncertain_reason=reason,revision=custody["revision"]+1))
            if budget is not None:budget.require("terminal_before_commit",reserve=.25)
        return "CANCEL_PROVEN_RESERVATION_TERMINAL_REFRESH_REQUIRED"
