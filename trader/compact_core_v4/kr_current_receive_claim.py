"""Exact current KR PB1 APPLIED native receipt semantic claim guard.

No receipt reconstruction, fill authority, order permission or mutation.
A lower-watermark historical APPLIED receipt/drain remains an audit read.
A same-watermark receive is not a historical bypass just because a later
reservation exists. Previously APPLIED drain remains historical audit.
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


def parameters(identity,symbol,attempt_id,obs):
    return dict(kr_claim_account=identity.account_id,kr_claim_epoch=identity.trading_epoch_id,kr_claim_cycle=identity.lifecycle_id,
        kr_claim_date=identity.trade_date,kr_claim_identity=identity.action_key,kr_claim_action=identity.action,
        kr_claim_symbol=symbol,kr_claim_attempt=attempt_id,kr_claim_client=obs.client_order_key,kr_claim_exchange=obs.exchange,
        kr_claim_order=obs.broker_order_no,kr_claim_qty=obs.cumulative_qty,kr_claim_requested=obs.requested_qty)

def claim_for_observation(g,*,single_only=False):
    """Cache immutable SQL syntax only; caller binds fresh values and executes every read."""
    attr="_kr_current_receipt_single_sql" if single_only else "_kr_current_receipt_claim_sql"
    cached=getattr(g,attr,None)
    if cached is None:
        cached=_build_claim(g,single_only=single_only);setattr(g,attr,cached)
    return cached

def _build_claim(g,*,single_only=False):
    """Current single/never-armed retry only; unsupported positive prior history is not a current certificate."""
    a=g.actions.alias("kr_receive_a");t=g.attempts.alias("kr_receive_t");r=g.reservations.alias("kr_receive_r")
    p=g.attempts.alias("kr_receive_prior");l=g.attempts.alias("kr_receive_later")
    pr=g.reservations.alias("kr_receive_pr");pn=g.local_no_send.alias("kr_receive_pn")
    peer=g.attempts.alias("kr_receive_peer");pa=g.actions.alias("kr_receive_peer_action")
    lr=g.reservations.alias("kr_receive_lr");ca=g.cancel_proofs.alias("kr_receive_cancel");ack=g.ack_bindings.alias("kr_receive_ack")
    account=sa.bindparam("kr_claim_account",type_=sa.String);epoch=sa.bindparam("kr_claim_epoch",type_=sa.String)
    cycle=sa.bindparam("kr_claim_cycle",type_=sa.String);day=sa.bindparam("kr_claim_date",type_=sa.Date)
    key=sa.bindparam("kr_claim_identity",type_=sa.String);action=sa.bindparam("kr_claim_action",type_=sa.String)
    symbol=sa.bindparam("kr_claim_symbol",type_=sa.String);attempt_id=sa.bindparam("kr_claim_attempt",type_=sa.String)
    client=sa.bindparam("kr_claim_client",type_=sa.String);exchange=sa.bindparam("kr_claim_exchange",type_=sa.String)
    order_no=sa.bindparam("kr_claim_order",type_=sa.String)
    qty=sa.bindparam("kr_claim_qty",type_=sa.Integer);requested=sa.bindparam("kr_claim_requested",type_=sa.Integer)
    def phys(x):return sa.and_(x.c.market=="KR",x.c.account==account,x.c.symbol==symbol)
    older=sa.and_(p.c.action_key==a.c.action_key,p.c.attempt_no<t.c.attempt_no)
    newer=sa.exists(sa.select(1).select_from(l).where(l.c.action_key==a.c.action_key,l.c.attempt_no>t.c.attempt_no))
    count=sa.select(sa.func.count()).select_from(p).where(older).correlate(a,t).scalar_subquery()
    # Exact same scoped absence predicates as pretrade_no_send_conflict,
    # plus the cross-attempt ACK-client check in KR native TP ledger.
    duplicate=sa.exists(sa.select(1).select_from(peer.join(pa,peer.c.action_key==pa.c.action_key)).where(
        peer.c.attempt_id!=p.c.attempt_id,peer.c.client_order_key==p.c.client_order_key,
        pa.c.env=="practice",pa.c.market=="KR",pa.c.account_id==account).correlate(p))
    ext=[sa.exists(sa.select(1).select_from(x).where(x.c.attempt_id==p.c.attempt_id).correlate(p))
        for x in (g.dispatch_journal,g.ack_bindings,g.receipts,g.cancel_proofs)]
    ext += [sa.exists(sa.select(1).select_from(x).where(x.c.env=="practice",x.c.market=="KR",
        x.c.account_scope==account,x.c.client_order_key==p.c.client_order_key).correlate(p))
        for x in (applications,evidence)]
    ext.append(sa.exists(sa.select(1).select_from(g.ack_bindings).where(g.ack_bindings.c.market=="KR",
        g.ack_bindings.c.account==account,g.ack_bindings.c.client_key==p.c.client_order_key).correlate(p)))
    no_send=sa.exists(sa.select(1).select_from(pr.join(pn,pn.c.attempt_id==pr.c.attempt_id)).where(
        pr.c.attempt_id==p.c.attempt_id,phys(pr),pr.c.action_key==a.c.action_key,pr.c.client_key==p.c.client_order_key,
        pr.c.requested==requested,pr.c.terminal.is_(True),pr.c.filled==0,pr.c.native_economics_mode.is_(None),
        phys(pn),pn.c.action_key==a.c.action_key,pn.c.client_key==p.c.client_order_key,
        pn.c.epoch==epoch,pn.c.lifecycle==cycle,pn.c.trade_date==day,
        pn.c.requested==requested,pn.c.writer_term==pr.c.writer_term,pn.c.reason=="KR_PB1_SELL_PRETRADE_DENIED",
        pn.c.broker_submit.is_(False),pn.c.order_http_attempted.is_(False),~duplicate,~sa.or_(*ext)).correlate(a,p))
    invalid=sa.exists(sa.select(1).select_from(p).where(older,sa.or_(p.c.attempt_no<=0,p.c.authoritative.is_not(True),
        p.c.requested_qty!=requested,p.c.client_order_key.is_(None),p.c.client_order_key=="",
        p.c.client_order_key==t.c.client_order_key,p.c.attempt_state!="ABANDONED_PRE_SUBMIT",
        p.c.cumulative_filled_qty.is_not(None),~no_send)).correlate(a,t))
    cancel=sa.exists(sa.select(1).select_from(ca.join(ack,ack.c.attempt_id==ca.c.attempt_id)).where(
        ca.c.attempt_id==t.c.attempt_id,ca.c.market=="KR",ca.c.account==account,ca.c.trade_date==day,
        ca.c.exchange==exchange,ca.c.filled==qty,ca.c.cancelled==requested-qty,ca.c.cancelled>0,ca.c.proof_digest!="",
        ca.c.cancel_order_no!="",ca.c.cancel_order_no!=order_no,phys(ack),ack.c.side=="SELL",ack.c.trade_date==day,
        ack.c.exchange==exchange,ack.c.broker_order_no==order_no,ack.c.client_key==client).correlate(t))
    no_cancel=~sa.exists(sa.select(1).select_from(ca).where(ca.c.attempt_id==t.c.attempt_id).correlate(t))
    active=sa.and_(t.c.attempt_state=="PARTIALLY_FILLED",qty<requested,r.c.terminal.is_(False),no_cancel)
    terminal=sa.or_(sa.and_(t.c.attempt_state=="FILLED",qty==requested,r.c.terminal.is_(True),no_cancel),
        sa.and_(t.c.attempt_state=="CANCELLED_PARTIAL_FILL",qty<requested,r.c.terminal.is_(True),cancel))
    has_prior=sa.exists(sa.select(1).select_from(p).where(older).correlate(a,t))
    prior_ok=sa.case((t.c.attempt_no==1,~has_prior),else_=sa.and_(count==t.c.attempt_no-1,~invalid))
    any_other=sa.exists(sa.select(1).select_from(p).where(p.c.action_key==a.c.action_key,
        p.c.attempt_id!=t.c.attempt_id).correlate(a,t))
    history_ok=(sa.and_(t.c.attempt_no==1,~any_other) if single_only else sa.and_(~newer,prior_ok))
    latest=sa.and_(history_ok,a.c.claim_conflicts==0,a.c.trade_date==day,
        a.c.target_qty==requested,a.c.filled_qty_before_attempt==0,a.c.cumulative_filled_qty==qty,
        a.c.remaining_target_qty==requested-qty,sa.or_(
        sa.and_(active,a.c.active_attempt_id==t.c.attempt_id,a.c.action_state=="PARTIALLY_SATISFIED"),
        sa.and_(terminal,a.c.active_attempt_id.is_(None),a.c.action_state==sa.case((qty==requested,"SATISFIED"),else_="PARTIALLY_SATISFIED"))))
    return sa.exists(sa.select(1).select_from(a.join(t,t.c.action_key==a.c.action_key).join(r,r.c.attempt_id==t.c.attempt_id)).where(
        a.c.action_key==key,a.c.env=="practice",a.c.market=="KR",a.c.account_id==account,
        a.c.trading_epoch_id==epoch,a.c.strategy_owner=="PB1",a.c.lifecycle_id==cycle,
        a.c.action==action,a.c.action_instance.is_(None),t.c.attempt_id==attempt_id,t.c.attempt_no>0,t.c.attempt_no<=64,
        t.c.authoritative.is_(True),t.c.client_order_key==client,t.c.requested_qty==requested,t.c.cumulative_filled_qty==qty,
        phys(r),r.c.action_key==key,r.c.client_key==client,r.c.requested==requested,r.c.filled==qty,
        r.c.native_economics_mode=="KR_EXACT_CUMULATIVE_V1",latest))
