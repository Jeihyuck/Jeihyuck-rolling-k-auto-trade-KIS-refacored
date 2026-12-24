"""S09 exact isolated terminal cancellation proof, not broker recovery authority."""
from dataclasses import dataclass
from datetime import date

import sqlalchemy as sa
from trader.execution_state import SemanticActionIdentity
from trader.settlement.schema import applications, evidence
from .reservation_gateway import IsolatedReservationGateway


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

    def valid(self):
        return (self.authoritative is True and type(self.trade_date) is date
                and all(isinstance(v,str) and v for v in (self.broker_order_no,self.cancel_order_no,self.client_key,self.exchange,self.proof_digest))
                and all(type(v) is int and v>=0 for v in (self.requested,self.filled,self.cancelled,self.open_qty))
                and self.requested>0 and self.cancelled>0 and self.open_qty==0 and self.filled+self.cancelled==self.requested)


class IsolatedCancelRecovery:
    def __init__(self,gateway:IsolatedReservationGateway):
        if not isinstance(gateway,IsolatedReservationGateway):raise ValueError("isolated gateway required")
        self.g=gateway

    def _proven_partial_settlement(self,conn,identity,ack,proof):
        where={"env":"practice","market":identity.market,"account_scope":identity.account_id,"trading_epoch_id":identity.trading_epoch_id,
               "strategy_owner":identity.strategy_owner,"position_cycle_id":identity.lifecycle_id,"client_order_key":proof.client_key,
               "broker_trade_date":proof.trade_date,"exchange":proof.exchange,"side":"SELL","requested_qty":proof.requested}
        rows=conn.execute(sa.select(applications).where(self.g._where(applications,where))).mappings().all()
        if proof.filled==0:
            return not rows or (len(rows)==1 and rows[0]["applied_qty"]==0 and rows[0]["priced_qty"]==0)
        if len(rows)!=1:return False
        row=rows[0]
        if row["applied_qty"]!=proof.filled or row["priced_qty"]!=proof.filled or not row["last_evidence_id"]:return False
        e=conn.execute(sa.select(evidence).where(evidence.c.evidence_id==row["last_evidence_id"])).mappings().one_or_none()
        return (e is not None and e["settlement_key"]==row["settlement_key"] and e["broker_order_no"]==ack["broker_order_no"]
                and e["confirmed_cumulative_qty"]==proof.filled and e["evidence_type"]=="KIS_ORDER_CUMULATIVE_ACTUAL")

    def apply(self,*,identity:SemanticActionIdentity,symbol:str,attempt_id:str,proof:TerminalCancellationEvidence)->str:
        if (not isinstance(identity,SemanticActionIdentity) or identity.env!="practice" or not isinstance(proof,TerminalCancellationEvidence)
                or not proof.valid() or proof.trade_date!=identity.trade_date or not isinstance(symbol,str) or not symbol or not isinstance(attempt_id,str) or not attempt_id):return "CANCEL_PROOF_UNVERIFIED"
        physical=dict(market=identity.market,account=identity.account_id,symbol=symbol)
        key={k:v for k,v in physical.items() if k!="symbol"}
        with self.g.engine.begin() as conn:
            writer=self.g._locked(conn,self.g.writer,key,"term")
            custody=self.g._locked(conn,self.g.custody,physical,"holding")
            if writer is None or custody is None or writer["epoch"]!=identity.trading_epoch_id:return "CANCEL_SCOPE_UNPROVEN"
            r=conn.execute(sa.select(self.g.reservations).where(self.g.reservations.c.attempt_id==attempt_id).with_for_update()).mappings().one_or_none()
            ack=conn.execute(sa.select(self.g.ack_bindings).where(self.g.ack_bindings.c.attempt_id==attempt_id)).mappings().one_or_none()
            if (r is None or ack is None or r["action_key"]!=identity.action_key or any(r[k]!=v for k,v in physical.items())
                    or r["client_key"]!=proof.client_key or r["requested"]!=proof.requested or r["filled"]!=proof.filled
                    or ack["side"]!="SELL" or ack["symbol"]!=symbol or ack["broker_order_no"]!=proof.broker_order_no or ack["client_key"]!=proof.client_key or ack["exchange"]!=proof.exchange or ack["trade_date"]!=proof.trade_date):
                return "CANCEL_ORIGINAL_ACK_OR_RESERVATION_UNPROVEN"
            pending=conn.execute(sa.select(self.g.receipts.c.digest).where(self.g._where(self.g.receipts,physical),self.g.receipts.c.state.in_(("PENDING","CONFLICT"))).limit(1)).scalar_one_or_none()
            if pending is not None:return "FILL_EVIDENCE_PENDING"
            if not self._proven_partial_settlement(conn,identity,ack,proof):return "CANCEL_PARTIAL_SETTLEMENT_UNPROVEN"
            table=self.g.cancel_proofs
            canonical={**key,"trade_date":proof.trade_date,"exchange":proof.exchange,"cancel_order_no":proof.cancel_order_no,"proof_digest":proof.proof_digest,"filled":proof.filled,"cancelled":proof.cancelled}
            old=conn.execute(sa.select(table).where(table.c.attempt_id==attempt_id)).mappings().one_or_none()
            if old is not None:
                if all(old[k]==v for k,v in canonical.items()):return "CANCEL_ALREADY_APPLIED"
                conn.execute(self.g.custody.update().where(self.g._where(self.g.custody,physical)).values(uncertain=True,uncertain_reason="CANCEL_IDENTITY_CONFLICT"))
                return "CANCEL_IDENTITY_CONFLICT_FENCED"
            if r["terminal"]:return "CANCEL_TERMINAL_CONFLICT"
            peer=conn.execute(sa.select(table.c.attempt_id).where(self.g._where(table,{k:v for k,v in canonical.items() if k not in {"proof_digest","filled","cancelled"}}))).scalar_one_or_none()
            if peer is not None:
                other=conn.execute(sa.select(self.g.reservations).where(self.g.reservations.c.attempt_id==peer)).mappings().one()
                for affected in (physical,{k:other[k] for k in physical}):
                    conn.execute(self.g.custody.update().where(self.g._where(self.g.custody,affected)).values(uncertain=True,uncertain_reason="CANCEL_IDENTITY_CONFLICT"))
                return "CANCEL_IDENTITY_CONFLICT_FENCED"
            snap=self.g.claims.record_observation(identity,attempt_id=attempt_id,state="CANCELLED",cumulative_filled_qty=proof.filled,authoritative=True,_conn=conn)
            if snap.active_attempt_id is not None or snap.cumulative_filled_qty!=proof.filled:
                raise RuntimeError("native terminal claim state unproven")
            conn.execute(table.insert().values(**canonical,attempt_id=attempt_id))
            conn.execute(self.g.reservations.update().where(self.g.reservations.c.attempt_id==attempt_id).values(terminal=True))
            reason=(custody["uncertain_reason"] or "UNCLASSIFIED_CUSTODY_FENCE") if custody["uncertain"] and custody["uncertain_reason"] not in {"FILL_REQUIRES_FRESH_CUSTODY","TERMINAL_REQUIRES_FRESH_CUSTODY"} else "TERMINAL_REQUIRES_FRESH_CUSTODY"
            conn.execute(self.g.custody.update().where(self.g._where(self.g.custody,physical)).values(uncertain=True,uncertain_reason=reason,revision=custody["revision"]+1))
        return "CANCEL_PROVEN_RESERVATION_TERMINAL_REFRESH_REQUIRED"
