"""Isolated KR PB1 final pretrade denial (#441).

Only a CREATED, never-armed semantic attempt can be retired. The same account
writer lock used by the final pre-I/O fence makes absence of the dispatch
journal meaningful in this isolated engine. No timeout/past EXPIRED record can
be promoted into no-send evidence. No broker rejection or cancel is fabricated.
"""
from hashlib import sha256
import sqlalchemy as sa

from trader.execution_state import SemanticActionIdentity
from .decision_events import Scope
from .reservation_gateway import IsolatedReservationGateway,ReservationResult


class IsolatedLocalNoSend:
    def __init__(self,gateway):
        if not isinstance(gateway,IsolatedReservationGateway):raise ValueError("isolated gateway required")
        self.g=gateway

    def deny_pretrade(self,*,scope,identity,symbol,attempt_id,client_key,writer_term,
                      reason="KR_PB1_SELL_PRETRADE_DENIED"):
        if (not isinstance(scope,Scope) or not isinstance(identity,SemanticActionIdentity)
                or scope.market!="KR" or identity.env!="practice" or identity.market!="KR"
                or identity.strategy_owner!="PB1" or identity.account_id!=sha256(scope.account.encode()).hexdigest()
                or identity.trading_epoch_id!=scope.epoch or identity.trade_date!=scope.trading_date
                or not identity.action.upper().startswith("SELL:")
                or not isinstance(symbol,str) or len(symbol)!=6 or not symbol.isascii() or not symbol.isdecimal() or symbol=="122630"
                or not all(isinstance(v,str) and v for v in (attempt_id,client_key))
                or type(writer_term) is not int or writer_term<0 or reason!="KR_PB1_SELL_PRETRADE_DENIED"):
            return "LOCAL_NO_SEND_SCOPE_UNPROVEN"
        g=self.g;key=dict(market=scope.market,account=identity.account_id);physical={**key,"symbol":symbol}
        with g.engine.begin() as conn:
            writer=g._locked(conn,g.writer,key,"term")
            custody=g._locked(conn,g.custody,physical,"holding")
            if writer is None or custody is None or writer["epoch"]!=scope.epoch or writer["term"]!=writer_term:
                return "LOCAL_NO_SEND_WRITER_UNPROVEN"
            r=conn.execute(sa.select(g.reservations).where(g.reservations.c.attempt_id==attempt_id).with_for_update()).mappings().one_or_none()
            if (r is None or any(r[k]!=v for k,v in physical.items()) or r["action_key"]!=identity.action_key
                    or r["client_key"]!=client_key or r["writer_term"]!=writer_term or r["filled"]!=0
                    or r["native_economics_mode"] is not None):
                return "LOCAL_NO_SEND_RESERVATION_UNPROVEN"
            bound=conn.execute(sa.select(g.binding.c.symbol).where(g._where(g.binding,{**key,"epoch":scope.epoch,
                        "owner":identity.strategy_owner,"lifecycle":identity.lifecycle_id}))).scalar_one_or_none()
            if bound!=symbol:return "LOCAL_NO_SEND_LIFECYCLE_UNPROVEN"
            t=conn.execute(sa.select(g.attempts).where(g.attempts.c.attempt_id==attempt_id).with_for_update()).mappings().one_or_none()
            a=conn.execute(sa.select(g.actions).where(g.actions.c.action_key==identity.action_key).with_for_update()).mappings().one_or_none()
            if (t is None or a is None or t["action_key"]!=identity.action_key or t["requested_qty"]!=r["requested"]
                    or t["client_order_key"]!=client_key or a["trade_date"]!=scope.trading_date):
                return "LOCAL_NO_SEND_CLAIM_UNPROVEN"
            # Once any send journal exists, even POSSIBLE_SEND before the
            # network call, recovery must remain ambiguous, never release.
            for table in (g.dispatch_journal,g.ack_bindings,g.receipts,g.cancel_proofs):
                if conn.execute(sa.select(table.c.attempt_id).where(table.c.attempt_id==attempt_id).limit(1)).scalar_one_or_none() is not None:
                    return "LOCAL_NO_SEND_EXTERNAL_EVIDENCE_PRESENT"
            proof=dict(**physical,epoch=scope.epoch,lifecycle=identity.lifecycle_id,action_key=identity.action_key,
                    client_key=client_key,trade_date=scope.trading_date,writer_term=writer_term,requested=r["requested"],
                    reason=reason,broker_submit=False,order_http_attempted=False)
            prior=conn.execute(sa.select(g.local_no_send).where(g.local_no_send.c.attempt_id==attempt_id)).mappings().one_or_none()
            if prior is not None:
                if (all(prior[k]==v for k,v in proof.items()) and r["terminal"]
                        and t["attempt_state"]=="ABANDONED_PRE_SUBMIT" and t["authoritative"] is True
                        and a["active_attempt_id"]!=attempt_id):
                    return "LOCAL_NO_SEND_ALREADY_RECORDED"
                return "LOCAL_NO_SEND_PROOF_CONFLICT"
            if (r["terminal"] or t["attempt_state"]!="CREATED" or t["authoritative"] is not False
                    or t["cumulative_filled_qty"] is not None or a["active_attempt_id"]!=attempt_id
                    or a["action_state"]!="IN_FLIGHT"):
                return "LOCAL_NO_SEND_NOT_CREATED"
            g.claims.abandon_created_before_submit(identity,attempt_id=attempt_id,_conn=conn)
            conn.execute(g.local_no_send.insert().values(attempt_id=attempt_id,**proof))
            conn.execute(g.reservations.update().where(g.reservations.c.attempt_id==attempt_id).values(terminal=True))
        # Custody quantity, revision, external orders, and other fences unchanged.
        return "LOCAL_NO_SEND_RECORDED_NO_DISPATCH"

    def reserve_after_denial(self,*,prior_attempt_id,verified_fresh_decision,**kwargs):
        """A new decision, not automatically resubmitting the denied order."""
        if verified_fresh_decision is not True:
            return ReservationResult("FRESH_DECISION_REQUIRED",kwargs.get("attempt_id",""))
        if not isinstance(prior_attempt_id,str) or not prior_attempt_id:
            return ReservationResult("LOCAL_NO_SEND_RETRY_UNPROVEN",kwargs.get("attempt_id",""))
        return self.g.reserve_sell(**kwargs,_prior_no_send=prior_attempt_id,_no_send_fresh_decision=True)
