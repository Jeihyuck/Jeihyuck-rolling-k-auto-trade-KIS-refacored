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
from .kr_ack_evidence import verify_original_ack


class IsolatedBuyAckInbox:
    def __init__(self,cash_gate):
        if not isinstance(cash_gate,IsolatedBuyCashGate):raise ValueError("isolated cash gate required")
        self.buy,self.g=cash_gate,cash_gate.g
        self.engine=cash_gate.engine

    def _lock(self,c,identity,symbol,attempt_id,*,_return_writer=False):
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
        # The optional proof is only for a caller inside this same writer-locked
        # transaction. Never retain it across a retry, connection or source read.
        return (physical,r,custody,cash,writer) if _return_writer else (physical,r,custody,cash)

    def bind_ack(self,*,identity,symbol,attempt_id,client_key,broker_order_no,exchange,proof_digest,authoritative_ack):
        return self._bind_ack(identity=identity,symbol=symbol,attempt_id=attempt_id,client_key=client_key,
            broker_order_no=broker_order_no,exchange=exchange,proof_digest=proof_digest,
            authoritative_ack=authoritative_ack,verified_native=None)

    def bind_kr_original_ack(self,*,identity,symbol,attempt_id,client_key,receipt):
        try:
            native=verify_original_ack(identity=identity,symbol=symbol,attempt_id=attempt_id,
                client_key=client_key,receipt=receipt,side="BUY")
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError) as exc:
            raise SettlementConflict("KR_BUY_ORIGINAL_ACK_UNPROVEN") from exc
        return self._bind_ack(identity=identity,symbol=symbol,attempt_id=attempt_id,client_key=client_key,
            broker_order_no=native.broker_order_no,exchange="KRX",proof_digest=native.proof_digest,
            authoritative_ack=True,verified_native=native)

    def _bind_ack(self,*,identity,symbol,attempt_id,client_key,broker_order_no,exchange,proof_digest,authoritative_ack,verified_native):
        if (authoritative_ack is not True or not isinstance(identity,SemanticActionIdentity) or identity.env!="practice"
                or type(identity.trade_date) is not date or any(not isinstance(x,str) or not x for x in (symbol,attempt_id,client_key,broker_order_no,exchange,proof_digest))):
            raise SettlementConflict("BUY_ACK_PROVENANCE_UNPROVEN")
        key=dict(market=identity.market,account=identity.account_id,trade_date=identity.trade_date,exchange=exchange,broker_order_no=broker_order_no)
        table=self.g.ack_bindings
        with self.engine.begin() as c:
            physical,r,_,_=self._lock(c,identity,symbol,attempt_id)
            if r["client_key"]!=client_key:raise SettlementConflict("BUY_ACK_CLIENT_KEY_CONFLICT")
            j=c.execute(sa.select(self.g.dispatch_journal).where(self.g.dispatch_journal.c.attempt_id==attempt_id).with_for_update()).mappings().one_or_none()
            if (r["native_kr_order_required"] or j is not None and j["kr_native_intent"] is not None) and verified_native is None:
                raise SettlementConflict("KR_BUY_RETAINED_ORIGINAL_ACK_REQUIRED")
            if verified_native is not None and (not r["native_kr_order_required"] or j is None or j["kr_native_intent"]!=verified_native.intent
                    or j["token_digest"]!=verified_native.dispatch_token_digest or j["action_key"]!=identity.action_key
                    or j["writer_term"]!=r["writer_term"] or j["status"] not in {"POSSIBLE_SEND","FAKE_ACK_LOST","FAKE_ACK_OBSERVED"}
                    or r["qty"]!=verified_native.intent["requested_qty"] or r["price_micros"]!=verified_native.intent["price_micros"]):
                raise SettlementConflict("KR_BUY_RETAINED_POSSIBLE_SEND_UNPROVEN")
            if verified_native is not None and identity.strategy_owner=="KR_INFINITE":
                try:
                    from .kr_infinite_add import freeze_infinite_buy_intent
                    from datetime import datetime
                    canonical=freeze_infinite_buy_intent(r["native_infinite_buy_proof"],identity=identity,
                        symbol=symbol,attempt_id=attempt_id,client_key=client_key,requested_qty=r["qty"],
                        submitted_at=datetime.fromisoformat(verified_native.intent["submitted_at"]))
                    if canonical!=verified_native.intent:raise ValueError("native unit mismatch")
                except (ValueError,TypeError,KeyError,AttributeError):
                    raise SettlementConflict("KR_BUY_RETAINED_POSSIBLE_SEND_UNPROVEN")
            from .original_ack_identity import original_ack_filter,original_ack_matches
            matches=c.execute(sa.select(table).where(sa.or_(
                table.c.attempt_id==attempt_id,original_ack_filter(table,key)))).mappings().all()
            previous=next((row for row in matches if row["attempt_id"]==attempt_id),None)
            peers=[row for row in matches if row["attempt_id"]!=attempt_id and original_ack_matches(row,key)]
            if peers and previous is not None and original_ack_matches(previous,key):
                for affected in [physical]+[{k:peer[k] for k in physical} for peer in peers]:self._fence(c,affected)
                return "BUY_ACK_ORDER_ALREADY_BOUND_FENCED"
            if previous is not None:
                if all(previous[k]==v for k,v in key.items()) and previous["client_key"]==client_key and previous["proof_digest"]==proof_digest and previous["side"]=="BUY" and previous["symbol"]==symbol and (verified_native is None or (previous["native_receipt_digest"]==verified_native.receipt_digest and previous["native_received_at"]==verified_native.received_at)):
                    return "BUY_ACK_ALREADY_BOUND"
                self._fence(c,physical)
                return "BUY_ACK_IDENTITY_CONFLICT_FENCED"
            a=c.execute(sa.select(self.g.actions).where(self.g.actions.c.action_key==identity.action_key).with_for_update()).mappings().one_or_none()
            t=c.execute(sa.select(self.g.attempts).where(self.g.attempts.c.attempt_id==attempt_id).with_for_update()).mappings().one_or_none()
            if (r["terminal"] or j is None or j["action_key"]!=identity.action_key or j["writer_term"]!=r["writer_term"]
                    or j["status"] not in {"POSSIBLE_SEND","FAKE_ACK_LOST","FAKE_ACK_OBSERVED"}
                    or a is None or t is None or a["active_attempt_id"]!=attempt_id or t["action_key"]!=identity.action_key
                    or t["attempt_state"]!="UNRESOLVED" or t["requested_qty"]!=r["qty"] or t["client_order_key"]!=client_key):
                raise SettlementConflict("BUY_ACK_POSSIBLE_SEND_UNPROVEN")
            if peers:
                for affected in [physical]+[{k:peer[k] for k in physical} for peer in peers]:self._fence(c,affected)
                return "BUY_ACK_ORDER_ALREADY_BOUND_FENCED"
            self.g.claims.record_observation(identity,attempt_id=attempt_id,state="ACKED",cumulative_filled_qty=0,authoritative=True,_conn=c)
            c.execute(table.insert().values(**key,attempt_id=attempt_id,symbol=symbol,side="BUY",client_key=client_key,proof_digest=proof_digest,
                native_receipt_digest=verified_native.receipt_digest if verified_native is not None else None,
                native_received_at=verified_native.received_at if verified_native is not None else None))
        return "BUY_ACK_BOUND_NO_DISPATCH"

    def _fence(self,c,physical):
        c.execute(self.g.custody.update().where(self.g._where(self.g.custody,physical)).values(uncertain=True,uncertain_reason="ACK_IDENTITY_CONFLICT"))
