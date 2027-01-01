"""Exact current KR PB1 APPLIED native receipt semantic claim guard.

No receipt reconstruction, fill authority, order permission or mutation.
A lower-watermark historical APPLIED receipt/drain remains an audit read.
An earlier exact terminal attempt with a later durable attempt is historical
as well; the current action's authority is never inferred from that digest.
"""
import sqlalchemy as sa
from trader.settlement.core import ExactKRCumulativeSellObservation
from trader.settlement.schema import applications,evidence


def current_kind(identity,obs):
    return (str(identity.market).strip().upper()=="KR"
        and str(identity.strategy_owner).strip().upper()=="PB1"
        and type(obs) is ExactKRCumulativeSellObservation
        and obs.side=="SELL" and obs.currency=="KRW"
        and obs.evidence_type=="KIS_ORDER_CUMULATIVE_ACTUAL" and obs.execution_qty is None
        and type(obs.cumulative_qty) is int and type(obs.requested_qty) is int
        and 0<obs.cumulative_qty<=obs.requested_qty)


def eligible(identity,obs,authoritative):
    return (authoritative is True and current_kind(identity,obs)
        and identity.env=="practice" and identity.market=="KR" and identity.strategy_owner=="PB1"
        and identity.action_instance is None
        and obs.env==identity.env and obs.market==identity.market
        and obs.account_scope==identity.account_id and obs.trading_epoch_id==identity.trading_epoch_id
        and obs.strategy_owner==identity.strategy_owner and obs.position_cycle_id==identity.lifecycle_id
        and obs.broker_trade_date==identity.trade_date
        and all(isinstance(x,str) and x for x in
            (obs.client_order_key,obs.broker_order_no,obs.exchange,obs.evidence_digest))
        and obs.execution_price is not None)


def claim_for_observation(g,identity,symbol,attempt_id,obs):
    """Fresh indexed claim and attempt-state consistency.

    Current latest attempt supports active partial, exact terminal cancellation,
    full completion and contiguous prior attempts. Prior positive raw economics
    must have their own exact physical reservation/ACK/settlement witness; raw
    historical book payloads are not independently re-authenticated here.
    The acquisition-time filled-before snapshot is not the action's live sum.
    """
    a=g.actions.alias("kr_receive_action")
    t=g.attempts.alias("kr_receive_attempt")
    r=g.reservations.alias("kr_receive_reservation")
    prior=g.attempts.alias("kr_receive_prior")
    later=g.attempts.alias("kr_receive_later")
    peer=g.attempts.alias("kr_receive_peer")
    lr=g.reservations.alias("kr_receive_later_reservation")
    pr=g.reservations.alias("kr_receive_prior_reservation")
    pa=g.ack_bindings.alias("kr_receive_prior_ack")
    pc=g.cancel_proofs.alias("kr_receive_prior_cancel")
    pn=g.local_no_send.alias("kr_receive_prior_no_send")
    app=applications.alias("kr_receive_prior_app")
    ev=evidence.alias("kr_receive_prior_evidence")
    rec=g.receipts.alias("kr_receive_prior_receipt")
    ca=g.cancel_proofs.alias("kr_receive_current_cancel")
    ack=g.ack_bindings.alias("kr_receive_current_ack")
    qty=obs.cumulative_qty;requested=obs.requested_qty
    def phys(table):
        return sa.and_(table.c.market=="KR",table.c.account==identity.account_id,table.c.symbol==symbol)
    older=sa.and_(prior.c.action_key==a.c.action_key,prior.c.attempt_no<t.c.attempt_no)
    newer=sa.exists(sa.select(1).select_from(later).where(later.c.action_key==a.c.action_key,
        later.c.attempt_no>t.c.attempt_no))
    later_real=sa.exists(sa.select(1).select_from(later.join(lr,lr.c.attempt_id==later.c.attempt_id)).where(
        later.c.action_key==a.c.action_key,later.c.attempt_no>t.c.attempt_no,
        later.c.client_order_key.is_not(None),later.c.client_order_key!="",later.c.requested_qty>0,
        lr.c.action_key==a.c.action_key,phys(lr),lr.c.client_key==later.c.client_order_key,
        lr.c.requested==later.c.requested_qty).correlate(a,t))
    prior_count=sa.select(sa.func.count()).select_from(prior).where(older).correlate(a,t).scalar_subquery()
    prior_qty=sa.select(sa.func.coalesce(sa.func.sum(prior.c.cumulative_filled_qty),0)).select_from(prior).where(older).correlate(a,t).scalar_subquery()
    pr_base=sa.and_(pr.c.attempt_id==prior.c.attempt_id,pr.c.action_key==a.c.action_key,
        phys(pr),pr.c.client_key==prior.c.client_order_key,pr.c.requested==prior.c.requested_qty,
        pr.c.terminal.is_(True))
    prior_ack=sa.and_(pa.c.attempt_id==prior.c.attempt_id,phys(pa),pa.c.side=="SELL",
        pa.c.trade_date<=identity.trade_date,pa.c.client_key==prior.c.client_order_key,
        pa.c.broker_order_no.is_not(None),pa.c.broker_order_no!="",pa.c.proof_digest.is_not(None),pa.c.proof_digest!="")
    cancel_prior=sa.exists(sa.select(1).select_from(pc).where(pc.c.attempt_id==prior.c.attempt_id,
        pc.c.market=="KR",pc.c.account==identity.account_id,pc.c.trade_date==pa.c.trade_date,
        pc.c.exchange==pa.c.exchange,pc.c.filled==prior.c.cumulative_filled_qty,
        pc.c.cancelled==prior.c.requested_qty-prior.c.cumulative_filled_qty,
        pc.c.cancelled>0,pc.c.proof_digest!="").correlate(prior,pa))
    no_send=sa.exists(sa.select(1).select_from(pr.join(pn,pn.c.attempt_id==pr.c.attempt_id)).where(
        pr_base,pr.c.filled==0,phys(pn),pn.c.action_key==a.c.action_key,pn.c.client_key==prior.c.client_order_key,
        pn.c.epoch==identity.trading_epoch_id,pn.c.lifecycle==identity.lifecycle_id,pn.c.trade_date<=identity.trade_date,
        pn.c.requested==prior.c.requested_qty,pn.c.writer_term==pr.c.writer_term,
        pn.c.broker_submit.is_(False),pn.c.order_http_attempted.is_(False),
        ~sa.exists(sa.select(1).select_from(pa).where(pa.c.attempt_id==prior.c.attempt_id)).correlate(prior),
        ~sa.exists(sa.select(1).select_from(g.dispatch_journal).where(
            g.dispatch_journal.c.attempt_id==prior.c.attempt_id)).correlate(prior)).correlate(a,prior))
    rejected=sa.exists(sa.select(1).select_from(pr).where(pr_base,pr.c.filled==0).correlate(a,prior))
    zero_cancel=sa.exists(sa.select(1).select_from(pr.join(pa,pa.c.attempt_id==pr.c.attempt_id)).where(
        pr_base,pr.c.filled==0,prior_ack,cancel_prior).correlate(a,prior))
    fields=dict(env="practice",market="KR",account_scope=identity.account_id,
        trading_epoch_id=identity.trading_epoch_id,strategy_owner="PB1",position_cycle_id=identity.lifecycle_id,
        side="SELL",currency="KRW")
    stable=rec.c.native_kr_book_proof["data"]["stable"]
    raw_applied=sa.exists(sa.select(1).select_from(rec).where(rec.c.attempt_id==prior.c.attempt_id,phys(rec),
        rec.c.state=="APPLIED",rec.c.native_kr_book_proof["digest"].as_string().is_not(None),
        rec.c.native_kr_book_proof["digest"].as_string()!="",
        stable["source"].as_string()=="kis_authenticated_order_book",stable["account"].as_string()==identity.account_id,
        stable["epoch"].as_string()==identity.trading_epoch_id,stable["date"].as_string()==sa.cast(pa.c.trade_date,sa.String),
        stable["symbol"].as_string()==symbol,stable["side"].as_string()=="SELL",
        stable["broker_order_no"].as_string()==pa.c.broker_order_no,
        stable["requested"].as_integer()==prior.c.requested_qty,stable["filled"].as_integer()==prior.c.cumulative_filled_qty,
        stable["row_digest"].as_string()==ev.c.evidence_digest).correlate(prior,pa,ev))
    economics=sa.exists(sa.select(1).select_from(app.join(ev,ev.c.evidence_id==app.c.last_evidence_id)).where(
        *(app.c[k]==v for k,v in fields.items()),*(ev.c[k]==v for k,v in fields.items()),
        app.c.client_order_key==prior.c.client_order_key,ev.c.client_order_key==prior.c.client_order_key,
        app.c.broker_trade_date==pa.c.trade_date,ev.c.broker_trade_date==pa.c.trade_date,
        app.c.exchange==pa.c.exchange,ev.c.exchange==pa.c.exchange,ev.c.broker_order_no==pa.c.broker_order_no,
        app.c.requested_qty==prior.c.requested_qty,app.c.applied_qty==prior.c.cumulative_filled_qty,
        app.c.priced_qty==prior.c.cumulative_filled_qty,app.c.applied_notional>0,app.c.price_status=="CONFIRMED",
        app.c.settlement_status==sa.case((prior.c.cumulative_filled_qty==prior.c.requested_qty,"SETTLED"),else_="PARTIALLY_SETTLED"),
        ev.c.settlement_key==app.c.settlement_key,ev.c.confirmed_cumulative_qty==prior.c.cumulative_filled_qty,
        ev.c.evidence_type=="KIS_ORDER_CUMULATIVE_ACTUAL",ev.c.execution_qty.is_(None),
        ev.c.evidence_digest!="",ev.c.execution_price>0,raw_applied).correlate(prior,pa))
    positive_prior=sa.exists(sa.select(1).select_from(pr.join(pa,pa.c.attempt_id==pr.c.attempt_id)).where(
        pr_base,prior_ack,pr.c.filled==prior.c.cumulative_filled_qty,
        pr.c.native_economics_mode=="KR_EXACT_CUMULATIVE_V1",economics,
        sa.or_(sa.and_(prior.c.attempt_state=="FILLED",prior.c.cumulative_filled_qty==prior.c.requested_qty),
            sa.and_(prior.c.attempt_state=="CANCELLED_PARTIAL_FILL",prior.c.cumulative_filled_qty<prior.c.requested_qty,
                cancel_prior))).correlate(a,prior))
    prior_state=sa.or_(
        sa.and_(prior.c.attempt_state=="ABANDONED_PRE_SUBMIT",prior.c.cumulative_filled_qty.is_(None),no_send),
        sa.and_(prior.c.attempt_state=="REJECTED_EXPLICIT",prior.c.cumulative_filled_qty==0,rejected),
        sa.and_(prior.c.attempt_state=="CANCELLED_ZERO_FILL",prior.c.cumulative_filled_qty==0,zero_cancel),
        sa.and_(prior.c.cumulative_filled_qty>0,prior.c.cumulative_filled_qty<=prior.c.requested_qty,positive_prior))
    invalid_prior=sa.or_(prior.c.attempt_no<=0,prior.c.authoritative.is_not(True),prior.c.requested_qty<=0,
        prior.c.client_order_key.is_(None),prior.c.client_order_key=="",prior.c.client_order_key==t.c.client_order_key,
        sa.exists(sa.select(1).select_from(peer).where(peer.c.action_key==a.c.action_key,peer.c.attempt_id!=prior.c.attempt_id,
            peer.c.client_order_key==prior.c.client_order_key)).correlate(a,prior),
        ~sa.func.coalesce(prior_state,False))
    invalid=sa.exists(sa.select(1).select_from(prior).where(older,invalid_prior).correlate(a,t))
    cancel_current=sa.exists(sa.select(1).select_from(ca.join(ack,ack.c.attempt_id==ca.c.attempt_id)).where(
        ca.c.attempt_id==t.c.attempt_id,ca.c.market=="KR",ca.c.account==identity.account_id,
        ca.c.trade_date==identity.trade_date,ca.c.exchange==obs.exchange,ca.c.filled==qty,
        ca.c.cancelled==requested-qty,ca.c.cancelled>0,ca.c.proof_digest!="",
        phys(ack),ack.c.side=="SELL",ack.c.trade_date==identity.trade_date,
        ack.c.exchange==obs.exchange,ack.c.broker_order_no==obs.broker_order_no,
        ack.c.client_key==obs.client_order_key).correlate(t))
    active_partial=sa.and_(t.c.attempt_state=="PARTIALLY_FILLED",qty<requested,r.c.terminal.is_(False))
    terminal=sa.or_(sa.and_(t.c.attempt_state=="FILLED",qty==requested,r.c.terminal.is_(True)),
        sa.and_(t.c.attempt_state=="CANCELLED_PARTIAL_FILL",qty<requested,r.c.terminal.is_(True),cancel_current))
    latest=sa.and_(~newer,prior_count==t.c.attempt_no-1,~invalid,a.c.claim_conflicts==0,a.c.trade_date==identity.trade_date,
        a.c.target_qty>0,a.c.filled_qty_before_attempt>=0,a.c.filled_qty_before_attempt<=prior_qty,
        a.c.cumulative_filled_qty==prior_qty+qty,a.c.remaining_target_qty==a.c.target_qty-prior_qty-qty,
        a.c.remaining_target_qty>=0,
        sa.or_(sa.and_(active_partial,a.c.active_attempt_id==t.c.attempt_id,
                a.c.action_state=="PARTIALLY_SATISFIED",a.c.remaining_target_qty>0),
            sa.and_(terminal,a.c.active_attempt_id.is_(None),
                a.c.action_state==sa.case((a.c.remaining_target_qty==0,"SATISFIED"),else_="PARTIALLY_SATISFIED"))))
    # Preserve a genuine older terminal attempt's APPLIED audit receipt.
    historical=sa.and_(newer,later_real,terminal,a.c.trade_date>=identity.trade_date)
    return sa.exists(sa.select(1).select_from(a.join(t,t.c.action_key==a.c.action_key).join(r,r.c.attempt_id==t.c.attempt_id)).where(
        a.c.action_key==identity.action_key,a.c.env=="practice",a.c.market=="KR",a.c.account_id==identity.account_id,
        a.c.trading_epoch_id==identity.trading_epoch_id,a.c.strategy_owner=="PB1",a.c.lifecycle_id==identity.lifecycle_id,
        a.c.action==identity.action,a.c.action_instance.is_(None),
        t.c.attempt_id==attempt_id,t.c.attempt_no>0,t.c.attempt_no<=64,t.c.authoritative.is_(True),
        t.c.client_order_key==obs.client_order_key,t.c.requested_qty==requested,t.c.cumulative_filled_qty==qty,
        phys(r),r.c.action_key==identity.action_key,r.c.client_key==obs.client_order_key,
        r.c.requested==requested,r.c.filled==qty,r.c.native_economics_mode=="KR_EXACT_CUMULATIVE_V1",
        sa.or_(latest,historical)))
