"""US ordinary terminal receive: unite existing link and exact replay reads.

Only an immutable parameterized statement is reused. Original native
observation, link and priced ledger are always revalidated in a fresh
SQL snapshot; missing/changed proofs take the existing locked receive.
"""
from dataclasses import asdict
from decimal import Decimal
import sqlalchemy as sa
from trader.settlement.core import SettlementObservation,canonical_settlement_key,_evidence_id,SettlementConflict
from trader.settlement.schema import applications,evidence
from .original_ack_identity import original_ack_aliases
from .settlement_inbox import _digest


def eligible(identity,observation,authoritative):
    return (authoritative is True and identity.strategy_owner=="US_STANDARD" and type(observation) is SettlementObservation
            and observation.env==identity.env and observation.market==identity.market
            and observation.account_scope==identity.account_id and observation.trading_epoch_id==identity.trading_epoch_id
            and observation.strategy_owner==identity.strategy_owner and observation.position_cycle_id==identity.lifecycle_id
            and observation.broker_trade_date==identity.trade_date and observation.side=="SELL" and observation.currency=="USD"
            and observation.evidence_type=="KIS_ORDER_CUMULATIVE_ACTUAL" and observation.execution_qty is None
            and type(observation.requested_qty) is int and type(observation.cumulative_qty) is int
            and 0<observation.cumulative_qty==observation.requested_qty
            and isinstance(observation.execution_price,Decimal) and observation.execution_price.is_finite()
            and observation.execution_price>0
            and all(isinstance(x,str) and x for x in (observation.client_order_key,observation.broker_order_no,observation.exchange,observation.evidence_digest)))


class ExactUSReceiveProof:
    def __init__(self,g,outcome):
        self.g=g
        rr,r,k,w,c=g.receipts,g.reservations,g.ack_bindings,g.writer,g.custody
        j=g.dispatch_journal;p=sa.bindparam
        physical=dict(market="US",account=p("account"),symbol=p("symbol"))
        scope=("env","market","account_scope","trading_epoch_id","strategy_owner","position_cycle_id",
               "client_order_key","broker_trade_date","exchange","side","currency")
        values=dict(env="practice",market="US",account_scope=p("account"),trading_epoch_id=p("epoch"),
                    strategy_owner="US_STANDARD",position_cycle_id=p("cycle"),client_order_key=p("client"),
                    broker_trade_date=p("trade_date"),exchange=p("exchange"),side="SELL",currency="USD")
        def proof(table,*conditions):
            return sa.exists(sa.select(1).select_from(table).where(*conditions))
        esrc=applications.join(evidence,evidence.c.evidence_id==applications.c.last_evidence_id)
        peer=k.alias("terminal_peer_ack")
        linked=(outcome.join(r,r.c.attempt_id==outcome.c.attempt_id).join(j,j.c.attempt_id==r.c.attempt_id))
        link=[outcome.c.attempt_id==p("attempt"),outcome.c.action_key==p("action_key"),outcome.c.client_key==p("client"),
              r.c.action_key==p("action_key"),r.c.client_key==p("client"),g._where(r,physical),outcome.c.qty==r.c.requested,
              j.c.action_key==p("action_key"),j.c.writer_term==r.c.writer_term,
              j.c.status.in_(("POSSIBLE_SEND","FAKE_ACK_LOST","FAKE_ACK_OBSERVED"))]
        # Exactly the existing US terminal fast-receive predicates, scoped to
        # the same linked reservation. Keep miss distinct from missing link.
        exact=[
            rr.c.digest==p("digest"),rr.c.state=="APPLIED",rr.c.attempt_id==p("attempt"),g._where(rr,physical),
            r.c.requested==p("qty"),r.c.filled==p("qty"),r.c.terminal.is_(True),r.c.native_economics_mode.is_(None),
            proof(k,k.c.attempt_id==p("attempt"),g._where(k,physical),k.c.side=="SELL",
                k.c.exchange==p("exchange"),k.c.broker_order_no==p("broker"),k.c.client_key==p("client"),
                k.c.trade_date==p("trade_date")),
            proof(w,w.c.market=="US",w.c.account==p("account"),w.c.epoch==p("epoch")),
            proof(c,g._where(c,physical)),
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
        self.statement=sa.select(outcome.c.qty,rr.c.body,rr.c.native_kr_book_proof).select_from(
            linked.outerjoin(rr,sa.and_(*exact))).where(*link)

    def read(self,identity,symbol,attempt,obs):
        i=asdict(identity);i["trade_date"]=identity.trade_date.isoformat()
        o=asdict(obs);o["broker_trade_date"]=obs.broker_trade_date.isoformat();o["execution_price"]=str(obs.execution_price)
        body=dict(identity=i,symbol=symbol,attempt_id=attempt,observation=o);digest=_digest(body)
        params=dict(account=identity.account_id,symbol=symbol,epoch=identity.trading_epoch_id,
            cycle=identity.lifecycle_id,client=obs.client_order_key,trade_date=identity.trade_date,exchange=obs.exchange,
            broker=obs.broker_order_no,attempt=attempt,action_key=identity.action_key,qty=obs.requested_qty,
            settlement_key=canonical_settlement_key(obs),evidence_id=_evidence_id(obs),digest=digest,
            aliases=list(original_ack_aliases("US",obs.broker_order_no)),notional=obs.execution_price*Decimal(obs.cumulative_qty),
            price=obs.execution_price,evidence_digest=obs.evidence_digest)
        with self.g.engine.connect() as conn:
            row=conn.execute(self.statement,params).mappings().one_or_none()
        if row is None:raise SettlementConflict("US_RECEIPT_LINKED_POSSIBLE_SEND_UNPROVEN")
        if row["body"] is None:return None
        if row["body"]!=body:raise SettlementConflict("ISOLATED_RECEIPT_DIGEST_CONFLICT")
        return digest if row["native_kr_book_proof"] is None else None
