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
    return (authoritative is True and identity.env=="practice" and identity.market=="US" and identity.strategy_owner=="US_STANDARD" and type(observation) is SettlementObservation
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


def current_terminal_kind(identity,obs):
    # Recognize legacy raw aliases that normalize to the same semantic key.
    # Do not let malformed identity spelling skip the APPLIED-only guard.
    return (str(identity.market).strip().upper()=="US"
        and str(identity.strategy_owner).strip().upper()=="US_STANDARD"
        and type(obs) is SettlementObservation and obs.side=="SELL" and obs.currency=="USD"
        and obs.evidence_type=="KIS_ORDER_CUMULATIVE_ACTUAL" and obs.execution_qty is None
        and type(obs.cumulative_qty) is int and type(obs.requested_qty) is int
        and 0<obs.cumulative_qty==obs.requested_qty)


def terminal_claim_exists(g,*,account,epoch,cycle,trade_date,action,instance,action_key,attempt,client,qty):
    """Exact current native ordinary terminal claim; no new economic authority.

    The original US_STANDARD apply path proves cumulative == native attempt
    qty (unlike dedicated continuation). A completed zero-fill retry can
    have ordinal >1. Other history is not reconstructed here.
    """
    a,t=g.actions,g.attempts
    later=t.alias("terminal_later_attempt")
    prior=t.alias("terminal_prior_attempt")
    preceding=(prior.c.action_key==a.c.action_key,prior.c.attempt_no<t.c.attempt_no)
    count=sa.select(sa.func.count()).select_from(prior).where(*preceding).scalar_subquery()
    zero_state=sa.or_(
        sa.and_(prior.c.attempt_state=="ABANDONED_PRE_SUBMIT",prior.c.cumulative_filled_qty.is_(None)),
        sa.and_(prior.c.attempt_state.in_(("REJECTED_EXPLICIT","CANCELLED_ZERO_FILL")),prior.c.cumulative_filled_qty==0))
    invalid=sa.or_(prior.c.attempt_no<=0,prior.c.authoritative.is_not(True),prior.c.requested_qty<=0,
        prior.c.client_order_key.is_(None),prior.c.client_order_key=="",prior.c.client_order_key==t.c.client_order_key,
        ~sa.func.coalesce(zero_state,False))
    return sa.exists(sa.select(1).select_from(a.join(t,t.c.action_key==a.c.action_key)).where(
        a.c.action_key==action_key,a.c.env=="practice",a.c.market=="US",a.c.account_id==account,
        a.c.trading_epoch_id==epoch,a.c.strategy_owner=="US_STANDARD",a.c.lifecycle_id==cycle,
        a.c.action==action,a.c.action_instance.is_not_distinct_from(instance),a.c.trade_date==trade_date,
        a.c.action_state=="SATISFIED",a.c.active_attempt_id.is_(None),a.c.target_qty==qty,
        a.c.cumulative_filled_qty==qty,a.c.remaining_target_qty==0,a.c.filled_qty_before_attempt==0,
        t.c.attempt_id==attempt,t.c.attempt_no>0,t.c.client_order_key==client,t.c.requested_qty==qty,
        t.c.cumulative_filled_qty==qty,t.c.authoritative.is_(True),t.c.attempt_state=="FILLED",
        count==t.c.attempt_no-1,~sa.exists(sa.select(1).select_from(prior).where(*preceding,invalid)),
        ~sa.exists(sa.select(1).select_from(later).where(later.c.action_key==a.c.action_key,
                  later.c.attempt_no>t.c.attempt_no))))


def claim_for_observation(g,identity,attempt,obs):
    return terminal_claim_exists(g,account=identity.account_id,epoch=identity.trading_epoch_id,
        cycle=identity.lifecycle_id,trade_date=identity.trade_date,action=identity.action.strip().upper(),
        instance=identity.action_instance,action_key=identity.action_key,attempt=attempt,
        client=obs.client_order_key,qty=obs.requested_qty)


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
        receipt=[rr.c.digest==p("digest"),rr.c.state=="APPLIED",rr.c.attempt_id==p("attempt"),g._where(rr,physical)]
        exact=[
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
        claim=terminal_claim_exists(g,account=p("account"),epoch=p("epoch"),cycle=p("cycle"),
            trade_date=p("trade_date"),action=p("action",type_=sa.String),instance=p("instance",type_=sa.String),
            action_key=p("action_key"),attempt=p("attempt"),client=p("client"),qty=p("qty"))
        self.statement=sa.select(outcome.c.qty,rr.c.body,rr.c.native_kr_book_proof,
            sa.case((rr.c.digest.is_not(None),claim),else_=True).label("claim_proven"),
            sa.case((rr.c.digest.is_not(None),sa.and_(*exact)),else_=False).label("exact_proven")).select_from(
            linked.outerjoin(rr,sa.and_(*receipt))).where(*link)

    def read(self,identity,symbol,attempt,obs):
        i=asdict(identity);i["trade_date"]=identity.trade_date.isoformat()
        o=asdict(obs);o["broker_trade_date"]=obs.broker_trade_date.isoformat();o["execution_price"]=str(obs.execution_price)
        body=dict(identity=i,symbol=symbol,attempt_id=attempt,observation=o);digest=_digest(body)
        params=dict(account=identity.account_id,symbol=symbol,epoch=identity.trading_epoch_id,
            cycle=identity.lifecycle_id,client=obs.client_order_key,trade_date=identity.trade_date,exchange=obs.exchange,
            broker=obs.broker_order_no,attempt=attempt,action_key=identity.action_key,qty=obs.requested_qty,
            settlement_key=canonical_settlement_key(obs),evidence_id=_evidence_id(obs),digest=digest,
            aliases=list(original_ack_aliases("US",obs.broker_order_no)),notional=obs.execution_price*Decimal(obs.cumulative_qty),
            price=obs.execution_price,evidence_digest=obs.evidence_digest,
            action=identity.action.strip().upper(),instance=identity.action_instance)
        with self.g.engine.connect() as conn:
            row=conn.execute(self.statement,params).mappings().one_or_none()
        if row is None:raise SettlementConflict("US_RECEIPT_LINKED_POSSIBLE_SEND_UNPROVEN")
        if row["body"] is None:return None
        if row["body"]!=body:raise SettlementConflict("ISOLATED_RECEIPT_DIGEST_CONFLICT")
        if row["claim_proven"] is not True:raise SettlementConflict("US_TERMINAL_RECEIVE_CLAIM_UNPROVEN")
        return digest if row["exact_proven"] is True and row["native_kr_book_proof"] is None else None
