"""S09: isolated initial-BUY original ACK and cross-side broker identity.

Only caller-provided synthetic original ACK evidence after a durable possible
send can bind. A balance or a successful fake response is not an ACK witness.
This component neither releases cash nor applies a fill.
"""
from datetime import date
import sqlalchemy as sa
from trader.execution_state import SemanticActionIdentity
from trader.settlement.core import SettlementConflict
from .buy_cash_gate import IsolatedBuyCashGate


class IsolatedBuyAckInbox:
    def __init__(self,cash_gate):
        if not isinstance(cash_gate,IsolatedBuyCashGate):raise ValueError("isolated cash gate required")
        self.buy,self.g=cash_gate,cash_gate.g
        self.engine=cash_gate.engine

    def _lock(self,c,identity,symbol,attempt_id):
        key=dict(market=identity.market,account=identity.account_id)
        physical=dict(key,symbol=symbol)
        writer=self.g._locked(c,self.g.writer,key,"term")
        cash=self.g._locked(c,self.buy.cash,key,"spendable_micros")
        custody=self.g._locked(c,self.g.custody,physical,"holding")
        if writer is None or cash is None or custody is None or writer["epoch"]!=identity.trading_epoch_id or cash["epoch"]!=identity.trading_epoch_id:
            raise SettlementConflict("BUY_ACK_SCOPE_UNPROVEN")
        r=c.execute(sa.select(self.buy.reserved).where(self.buy.reserved.c.attempt_id==attempt_id).with_for_update()).mappings().one_or_none()
        if (r is None or r["action_key"]!=identity.action_key or r["epoch"]!=identity.trading_epoch_id
                or any(r[k]!=v for k,v in physical.items())):
            raise SettlementConflict("BUY_RESERVATION_UNPROVEN")
        return physical,r,custody,cash

    def bind_ack(self,*,identity,symbol,attempt_id,client_key,broker_order_no,exchange,proof_digest,authoritative_ack):
        if (authoritative_ack is not True or not isinstance(identity,SemanticActionIdentity) or identity.env!="practice"
                or type(identity.trade_date) is not date or any(not isinstance(x,str) or not x for x in (symbol,attempt_id,client_key,broker_order_no,exchange,proof_digest))):
            raise SettlementConflict("BUY_ACK_PROVENANCE_UNPROVEN")
        key=dict(market=identity.market,account=identity.account_id,trade_date=identity.trade_date,exchange=exchange,broker_order_no=broker_order_no)
        table=self.g.ack_bindings
        with self.engine.begin() as c:
            physical,r,_,_=self._lock(c,identity,symbol,attempt_id)
            if r["client_key"]!=client_key:raise SettlementConflict("BUY_ACK_CLIENT_KEY_CONFLICT")
            previous=c.execute(sa.select(table).where(table.c.attempt_id==attempt_id)).mappings().one_or_none()
            if previous is not None:
                if all(previous[k]==v for k,v in key.items()) and previous["client_key"]==client_key and previous["proof_digest"]==proof_digest and previous["side"]=="BUY" and previous["symbol"]==symbol:
                    return "BUY_ACK_ALREADY_BOUND"
                self._fence(c,physical)
                return "BUY_ACK_IDENTITY_CONFLICT_FENCED"
            j=c.execute(sa.select(self.g.dispatch_journal).where(self.g.dispatch_journal.c.attempt_id==attempt_id).with_for_update()).mappings().one_or_none()
            a=c.execute(sa.select(self.g.actions).where(self.g.actions.c.action_key==identity.action_key).with_for_update()).mappings().one_or_none()
            t=c.execute(sa.select(self.g.attempts).where(self.g.attempts.c.attempt_id==attempt_id).with_for_update()).mappings().one_or_none()
            if (r["terminal"] or j is None or j["action_key"]!=identity.action_key or j["writer_term"]!=r["writer_term"]
                    or j["status"] not in {"POSSIBLE_SEND","FAKE_ACK_LOST","FAKE_ACK_OBSERVED"}
                    or a is None or t is None or a["active_attempt_id"]!=attempt_id or t["action_key"]!=identity.action_key
                    or t["attempt_state"]!="UNRESOLVED" or t["requested_qty"]!=r["qty"] or t["client_order_key"]!=client_key):
                raise SettlementConflict("BUY_ACK_POSSIBLE_SEND_UNPROVEN")
            peer=c.execute(sa.select(table).where(self.g._where(table,key))).mappings().one_or_none()
            if peer is not None:
                for affected in (physical,{k:peer[k] for k in physical}):self._fence(c,affected)
                return "BUY_ACK_ORDER_ALREADY_BOUND_FENCED"
            self.g.claims.record_observation(identity,attempt_id=attempt_id,state="ACKED",cumulative_filled_qty=0,authoritative=True,_conn=c)
            c.execute(table.insert().values(**key,attempt_id=attempt_id,symbol=symbol,side="BUY",client_key=client_key,proof_digest=proof_digest))
        return "BUY_ACK_BOUND_NO_DISPATCH"

    def _fence(self,c,physical):
        c.execute(self.g.custody.update().where(self.g._where(self.g.custody,physical)).values(uncertain=True,uncertain_reason="ACK_IDENTITY_CONFLICT"))
