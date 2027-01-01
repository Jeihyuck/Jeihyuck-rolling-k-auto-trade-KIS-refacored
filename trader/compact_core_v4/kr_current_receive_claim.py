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

def claim_for_observation(g,*,single_only=False,balance_only=False):
    """Cache immutable SQL syntax only; caller binds fresh values and executes every read."""
    attr=("_kr_current_receipt_balance_sql" if balance_only else
          "_kr_current_receipt_single_sql" if single_only else "_kr_current_receipt_claim_sql")
    cached=getattr(g,attr,None)
    if cached is None:
        cached=_build_claim(g,single_only=single_only,balance_only=balance_only);setattr(g,attr,cached)
    return cached

def _build_claim(g,*,single_only=False,balance_only=False):
    """Exact current single/local-no-send lineage; positive broker history remains unavailable."""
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
        for x in ((g.ack_bindings,g.receipts,g.cancel_proofs) if balance_only else
                  (g.dispatch_journal,g.ack_bindings,g.receipts,g.cancel_proofs))]
    ext += [sa.exists(sa.select(1).select_from(x).where(x.c.env=="practice",x.c.market=="KR",
        x.c.account_scope==account,x.c.client_order_key==p.c.client_order_key).correlate(p))
        for x in (applications,evidence)]
    ext.append(sa.exists(sa.select(1).select_from(g.ack_bindings).where(g.ack_bindings.c.market=="KR",
        g.ack_bindings.c.account==account,g.ack_bindings.c.client_key==p.c.client_order_key).correlate(p)))
    balance_journal=()
    reason="KR_PB1_SELL_PRETRADE_DENIED"
    if balance_only:
        reason="BALANCE_PRE_TRANSPORT_DENIED"
        j=g.dispatch_journal.alias("kr_receive_denied_journal")
        balance_journal=(p.c.attempt_no==1,sa.exists(sa.select(1).select_from(j).where(
            j.c.attempt_id==p.c.attempt_id,j.c.action_key==a.c.action_key,j.c.writer_term==pr.c.writer_term,
            j.c.status=="PROVEN_NO_TRANSPORT_BALANCE",j.c.token_digest!="",j.c.snapshot_id!="").correlate(a,p,pr)))
    no_send=sa.exists(sa.select(1).select_from(pr.join(pn,pn.c.attempt_id==pr.c.attempt_id)).where(
        pr.c.attempt_id==p.c.attempt_id,phys(pr),pr.c.action_key==a.c.action_key,pr.c.client_key==p.c.client_order_key,
        pr.c.requested==requested,pr.c.terminal.is_(True),pr.c.filled==0,pr.c.native_economics_mode.is_(None),
        phys(pn),pn.c.action_key==a.c.action_key,pn.c.client_key==p.c.client_order_key,
        pn.c.epoch==epoch,pn.c.lifecycle==cycle,pn.c.trade_date==day,
        pn.c.requested==requested,pn.c.writer_term==pr.c.writer_term,pn.c.reason==reason,
        pn.c.broker_submit.is_(False),pn.c.order_http_attempted.is_(False),~duplicate,~sa.or_(*ext),*balance_journal).correlate(a,p))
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
    history_ok=(sa.and_(t.c.attempt_no==2,count==1,~newer,~invalid,a.c.action=="SELL:HARD_STOP:FULL_EXIT") if balance_only else
        sa.and_(t.c.attempt_no==1,~any_other) if single_only else sa.and_(~newer,prior_ok))
    balance_current_checks=()
    if balance_only:
        # The original balance-rearm acquisition requires the new client key
        # to be unique within the physical account across all action owners
        # and epochs. A later same-client orphan cannot become a certificate.
        current_peer=g.attempts.alias("kr_receive_current_client_peer")
        current_action=g.actions.alias("kr_receive_current_client_action")
        current_ack=g.ack_bindings.alias("kr_receive_current_client_ack")
        balance_current_checks=(
            ~sa.exists(sa.select(1).select_from(current_peer.join(current_action,
                current_peer.c.action_key==current_action.c.action_key)).where(
                current_peer.c.attempt_id!=t.c.attempt_id,current_peer.c.client_order_key==client,
                current_action.c.env=="practice",current_action.c.market=="KR",current_action.c.account_id==account).correlate(t)),
            ~sa.exists(sa.select(1).select_from(current_ack).where(current_ack.c.attempt_id!=t.c.attempt_id,
                current_ack.c.market=="KR",current_ack.c.account==account,current_ack.c.client_key==client).correlate(t)))
    latest=sa.and_(history_ok,*balance_current_checks,a.c.claim_conflicts==0,a.c.trade_date==day,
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


def current_claim_under_writer(conn,g,*,identity,symbol,attempt_id,obs):
    """Existing proof first; only the actual balance-denial rearm uses the rare locked reader."""
    params=parameters(identity,symbol,attempt_id,obs)
    if conn.execute(sa.select(claim_for_observation(g)),params).scalar_one() is True:
        return True
    if identity.action!="SELL:HARD_STOP:FULL_EXIT":
        return False
    if conn.execute(sa.select(claim_for_observation(g,balance_only=True)),params).scalar_one() is not True:
        return False
    return _balance_history(conn,g,identity=identity,symbol=symbol,attempt_id=attempt_id,obs=obs)


def _balance_history(conn,g,*,identity,symbol,attempt_id,obs):
    """Exact durable prior and current native hard-stop links; no historic source reconstruction.

    Caller holds existing account writer/custody lock. Only the supported first
    balance denial and one actual rearm may qualify. The old full balance
    packet is not reconstructed; the retained no-transport proof, exact prior
    and new native intents and distinct original account snapshot IDs are
    verified as historical local lineage. No current custody/cash proof granted.
    """
    from datetime import datetime
    from hashlib import sha256
    from .decision_events import Lane,EventKind,ClockSource
    from .decision_payload import decode,event_identity
    from .durable_decision_inbox import IsolatedDurableDecisionInbox
    from .decision_reservation_handoff import IsolatedDecisionReservationHandoff
    from .kr_pb1_native_proposal import kr_proof_digest
    from .kr_ack_evidence import KRSubmitIntent
    from trader.settlement.core import SettlementConflict
    inbox=IsolatedDurableDecisionInbox(g.engine)
    outcomes=IsolatedDecisionReservationHandoff(inbox,g).outcomes
    e=inbox.events
    inspector=sa.inspect(conn)
    if not all(inspector.has_table(x.name,schema=x.schema) for x in (outcomes,e)):
        return False
    t,r,j=g.attempts,g.reservations,g.dispatch_journal
    source=(t.join(r,r.c.attempt_id==t.c.attempt_id).join(j,j.c.attempt_id==t.c.attempt_id)
            .join(outcomes,outcomes.c.attempt_id==t.c.attempt_id).join(e,e.c.identity==outcomes.c.identity))
    rows=conn.execute(sa.select(*t.c,*r.c,*j.c,*outcomes.c,*e.c).select_from(source)
        .where(t.c.action_key==identity.action_key).order_by(t.c.attempt_no).limit(3)).mappings().all()
    if len(rows)!=2:return False
    def text(v):return isinstance(v,str) and bool(v)
    def hex_value(v,n):return isinstance(v,str) and len(v)==n and all(c in "0123456789abcdef" for c in v)
    def snapshot(v):
        prefix="account-balance-"
        return isinstance(v,str) and v.startswith(prefix) and hex_value(v[len(prefix):],32)
    def aware(v):
        value=datetime.fromisoformat(v)
        if value.tzinfo is None or value.utcoffset() is None:raise ValueError("native aware clock required")
        return value
    old,new=rows
    try:
        checked=[]
        for i,row in enumerate(rows,1):
            attempt=row[t.c.attempt_id];client=row[t.c.client_order_key]
            if (row[t.c.attempt_no]!=i or not text(attempt) or not text(client)
                    or row[t.c.action_key]!=identity.action_key or row[t.c.requested_qty]!=obs.requested_qty
                    or row[r.c.market]!="KR" or row[r.c.account]!=identity.account_id or row[r.c.symbol]!=symbol
                    or row[r.c.action_key]!=identity.action_key or row[r.c.client_key]!=client
                    or row[r.c.requested]!=obs.requested_qty or row[j.c.action_key]!=identity.action_key
                    or row[j.c.writer_term]!=row[r.c.writer_term] or not snapshot(row[j.c.snapshot_id])
                    or not hex_value(row[j.c.token_digest],64)
                    or row[outcomes.c.action_key]!=identity.action_key or row[outcomes.c.client_key]!=client
                    or row[outcomes.c.qty]!=obs.requested_qty
                    or row[e.c.state]!="DONE" or row[e.c.token] is not None or row[e.c.term] is not None
                    or row[e.c.symbol]!=symbol or row[e.c.digest]!=row[outcomes.c.digest]):
                return False
            if i==1:
                if row[j.c.status]!="PROVEN_NO_TRANSPORT_BALANCE":return False
            elif (attempt!=attempt_id or client!=obs.client_order_key
                    or row[j.c.status] not in ("POSSIBLE_SEND","FAKE_ACK_LOST","FAKE_ACK_OBSERVED")):return False
            item=decode(row[e.c.payload],row[e.c.digest]);event=item.event;scope=event.scope
            if (item.lane is not Lane.PB1_PROTECTION or item.quote is None or event.kind is not EventKind.QUOTE
                    or event.clock_source is not ClockSource.NATIVE_EXCHANGE or event.symbol!=symbol
                    or scope.market!="KR" or sha256(scope.account.encode()).hexdigest()!=identity.account_id
                    or scope.epoch!=identity.trading_epoch_id or scope.trading_date!=identity.trade_date
                    or row[e.c.lane_key]!=inbox.key(scope,Lane.PB1_PROTECTION)
                    or event_identity(item)!=row[outcomes.c.identity]):
                return False
            proof=row[outcomes.c.native_kr_proof];intent=row[j.c.kr_native_intent]
            if (not isinstance(proof,dict) or kr_proof_digest(proof)!=row[outcomes.c.native_kr_proof_digest]
                    or set(proof)!={"kind","action_key","cycle","native_lifecycle","portfolio_epoch","symbol","event_id",
                        "event_digest","holding","orderable","qty","reason","stage","order_type","quote_deadline",
                        "policy_digest","contract_sha","stage_ledger_digest"}
                    or proof.get("kind")!="KR_PB1_NATIVE_PROTECTION_V2" or not hex_value(proof.get("policy_digest"),64)
                    or proof.get("reason")!="EXIT_HARD_STOP" or proof.get("stage")!="FULL_EXIT"
                    or proof.get("action_key")!=identity.action_key or proof.get("cycle")!=identity.lifecycle_id
                    or proof.get("symbol")!=symbol or proof.get("event_id")!=row[outcomes.c.identity]
                    or proof.get("event_digest")!=row[outcomes.c.digest]
                    or any(type(proof.get(k)) is not int or proof[k]!=obs.requested_qty for k in ("qty","holding","orderable"))
                    or proof.get("contract_sha") is not None or proof.get("stage_ledger_digest") is not None
                    or not text(proof.get("portfolio_epoch")) or not text(proof.get("native_lifecycle"))
                    or not isinstance(intent,dict)):
                return False
            submitted=aware(intent["submitted_at"])
            if (not event.source_at<=event.observed_at<=submitted<=aware(proof["quote_deadline"])
                    or KRSubmitIntent(proof["portfolio_epoch"],proof["order_type"],submitted).freeze(
                        identity=identity,symbol=symbol,attempt_id=attempt,client_key=client,requested_qty=obs.requested_qty)!=intent):
                return False
            checked.append((event,proof,submitted))
        (oe,op,ot),(ne,np,nt)=checked
        return (old[t.c.attempt_id]!=new[t.c.attempt_id] and old[t.c.client_order_key]!=new[t.c.client_order_key]
            and old[r.c.writer_term]==new[r.c.writer_term] and old[j.c.snapshot_id]!=new[j.c.snapshot_id]
            and old[j.c.token_digest]!=new[j.c.token_digest]
            and old[outcomes.c.identity]!=new[outcomes.c.identity] and oe.scope==ne.scope
            and oe.source_at<ne.source_at and oe.observed_at<ne.observed_at and ot<ne.source_at<=nt
            and op["portfolio_epoch"]==np["portfolio_epoch"] and op["native_lifecycle"]==np["native_lifecycle"])
    except (SettlementConflict,ValueError,TypeError,KeyError,AttributeError,ArithmeticError,RecursionError):
        return False
