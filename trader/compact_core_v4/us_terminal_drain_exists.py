"""Bounded live proof for an already APPLIED US ordinary full SELL receipt.

Only the statement is retained. Every replay reads the original receipt,
native terminal economics and linked dispatch in a fresh database snapshot.
No observation, account state, or proof result is cached.
"""
from decimal import Decimal
import sqlalchemy as sa
from trader.settlement.core import SettlementObservation,canonical_settlement_key,_evidence_id,SettlementConflict
from trader.settlement.schema import applications,evidence
from .original_ack_identity import original_ack_aliases


class ExactTerminalUSDrainExists:
    def __init__(self,g,buy,outcome):
        self.g=g
        rr,r,k,w,c=g.receipts,g.reservations,g.ack_bindings,g.writer,g.custody
        j,a,t,b,cash=g.dispatch_journal,g.actions,g.attempts,g.binding,buy.cash
        p=sa.bindparam
        physical=dict(market="US",account=p("account"),symbol=p("symbol"))
        scope=("env","market","account_scope","trading_epoch_id","strategy_owner","position_cycle_id",
               "client_order_key","broker_trade_date","exchange","side","currency")
        values=dict(env="practice",market="US",account_scope=p("account"),trading_epoch_id=p("epoch"),
                    strategy_owner="US_STANDARD",position_cycle_id=p("cycle"),client_order_key=p("client"),
                    broker_trade_date=p("trade_date"),exchange=p("exchange"),side="SELL",currency="USD")
        # Each subplan is bounded by a primary/unique key and evaluated in
        # the SAME fresh statement snapshot. Independent EXISTS avoids a
        # global 12-table join-order search on PostgreSQL. No proof is cached.
        def proof(table,*conditions):
            return sa.exists(sa.select(1).select_from(table).where(*conditions))
        def key(table):return (table.c.market=="US",table.c.account==p("account"))
        rsrc=(r.join(w,sa.and_(w.c.market==r.c.market,w.c.account==r.c.account))
               .join(j,j.c.attempt_id==r.c.attempt_id))
        esrc=applications.join(evidence,evidence.c.evidence_id==applications.c.last_evidence_id)
        peer=k.alias("terminal_peer_ack");pending=rr.alias("terminal_pending")
        where=[
            rr.c.digest==p("digest"),rr.c.state=="APPLIED",rr.c.attempt_id==p("attempt"),g._where(rr,physical),
            proof(rsrc,r.c.attempt_id==p("attempt"),g._where(r,physical),
                r.c.action_key==p("action_key"),r.c.client_key==p("client"),
                r.c.requested==p("qty"),r.c.filled==p("qty"),r.c.terminal.is_(True),r.c.native_economics_mode.is_(None),
                w.c.epoch==p("epoch"),w.c.term==r.c.writer_term,
                j.c.action_key==p("action_key"),j.c.writer_term==r.c.writer_term,j.c.token_digest!="",
                j.c.status.in_(("POSSIBLE_SEND","FAKE_ACK_LOST","FAKE_ACK_OBSERVED"))),
            proof(k,k.c.attempt_id==p("attempt"),g._where(k,physical),k.c.side=="SELL",
                k.c.exchange==p("exchange"),k.c.broker_order_no==p("broker"),k.c.client_key==p("client"),
                k.c.trade_date==p("trade_date"),k.c.proof_digest!=""),
            proof(outcome,outcome.c.attempt_id==p("attempt"),outcome.c.action_key==p("action_key"),
                outcome.c.client_key==p("client"),outcome.c.qty==p("qty")),
            proof(c,g._where(c,physical),c.c.revision>=0),
            proof(cash,*key(cash),cash.c.epoch==p("epoch"),cash.c.currency=="USD",cash.c.revision>=0),
            proof(b,g._where(b,physical),b.c.epoch==p("epoch"),b.c.owner=="US_STANDARD",b.c.lifecycle==p("cycle")),
            proof(a,a.c.action_key==p("action_key"),a.c.market=="US",a.c.env=="practice",
                a.c.account_id==p("account"),a.c.trading_epoch_id==p("epoch"),
                a.c.strategy_owner=="US_STANDARD",a.c.lifecycle_id==p("cycle"),a.c.trade_date==p("trade_date"),
                a.c.action==p("native_action"),a.c.action_instance.is_not_distinct_from(p("action_instance")),a.c.claim_conflicts==0,
                a.c.action_state=="SATISFIED",a.c.active_attempt_id.is_(None),a.c.target_qty==p("qty"),
                a.c.cumulative_filled_qty==p("qty"),a.c.remaining_target_qty==0,a.c.filled_qty_before_attempt==0),
            proof(t,t.c.attempt_id==p("attempt"),t.c.action_key==p("action_key"),t.c.requested_qty==p("qty"),
                t.c.cumulative_filled_qty==p("qty"),t.c.client_order_key==p("client"),
                t.c.attempt_state=="FILLED",t.c.authoritative.is_(True)),
            ~proof(g.cancel_proofs,g.cancel_proofs.c.attempt_id==p("attempt")),
            ~proof(pending,pending.c.attempt_id==p("attempt"),pending.c.state.in_(("PENDING","CONFLICT"))),
            ~proof(peer,peer.c.attempt_id!=p("attempt"),peer.c.market=="US",peer.c.account==p("account"),
                peer.c.trade_date==p("trade_date"),peer.c.exchange==p("exchange"),
                peer.c.broker_order_no.in_(p("aliases",expanding=True))),
            proof(esrc,applications.c.settlement_key==p("settlement_key"),
                applications.c.requested_qty==p("qty"),applications.c.applied_qty==p("qty"),applications.c.priced_qty==p("qty"),
                applications.c.applied_notional==p("notional"),applications.c.price_status=="CONFIRMED",
                applications.c.settlement_status=="SETTLED",evidence.c.evidence_id==p("evidence_id"),
                evidence.c.settlement_key==p("settlement_key"),evidence.c.broker_order_no==p("broker"),
                evidence.c.confirmed_cumulative_qty==p("qty"),evidence.c.evidence_type=="KIS_ORDER_CUMULATIVE_ACTUAL",
                evidence.c.evidence_digest==p("evidence_digest"),evidence.c.execution_price==p("price"),evidence.c.execution_qty.is_(None),
                *(applications.c[f]==values[f] for f in scope),*(evidence.c[f]==values[f] for f in scope))]
        self.statement=sa.select(rr.c.body,rr.c.native_kr_book_proof).where(*where)

    def exact(self,*,identity,physical,attempt,obs,body,digest):
        if (identity.env!="practice" or identity.market!="US" or identity.strategy_owner!="US_STANDARD"
            or type(obs) is not SettlementObservation or obs.env!=identity.env or obs.market!="US"
            or obs.account_scope!=identity.account_id or obs.trading_epoch_id!=identity.trading_epoch_id
            or obs.strategy_owner!=identity.strategy_owner or obs.position_cycle_id!=identity.lifecycle_id
            or obs.broker_trade_date!=identity.trade_date or obs.side!="SELL" or obs.currency!="USD"
            or obs.evidence_type!="KIS_ORDER_CUMULATIVE_ACTUAL" or obs.execution_qty is not None
            or any(not isinstance(v,str) or not v for v in (obs.broker_order_no,obs.client_order_key,obs.exchange,obs.evidence_digest))
            or type(obs.requested_qty) is not int or type(obs.cumulative_qty) is not int
            or not 0<obs.cumulative_qty==obs.requested_qty
            or not isinstance(obs.execution_price,Decimal) or not obs.execution_price.is_finite() or obs.execution_price<=0):
            return False
        params=dict(account=identity.account_id,symbol=physical["symbol"],epoch=identity.trading_epoch_id,
            cycle=identity.lifecycle_id,client=obs.client_order_key,trade_date=identity.trade_date,exchange=obs.exchange,
            broker=obs.broker_order_no,attempt=attempt,action_key=identity.action_key,qty=obs.requested_qty,
            native_action=identity.action.strip().upper(),action_instance=identity.action_instance,
            settlement_key=canonical_settlement_key(obs),evidence_id=_evidence_id(obs),digest=digest,
            aliases=list(original_ack_aliases("US",obs.broker_order_no)),notional=obs.execution_price*Decimal(obs.cumulative_qty),
            price=obs.execution_price,evidence_digest=obs.evidence_digest)
        with self.g.engine.connect() as conn:
            row=conn.execute(self.statement,params).mappings().one_or_none()
        if row is None:return False
        if row["body"]!=body:raise SettlementConflict("ISOLATED_RECEIPT_DIGEST_CONFLICT")
        return row["native_kr_book_proof"] is None
