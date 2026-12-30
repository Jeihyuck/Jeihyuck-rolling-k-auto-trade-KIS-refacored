"""KR final-review partition for prior local positive SELL economic debt.

A current-day original order book cannot prove or clear an earlier trade.
This account-scoped aggregate detects incomplete/conflicting local evidence;
it never asserts historical broker completeness and writes nothing.
"""
import sqlalchemy as sa
from trader.settlement.schema import applications,evidence

_FIELDS=("env","market","account_scope","trading_epoch_id","strategy_owner",
         "position_cycle_id","client_order_key","broker_trade_date","exchange","side","currency")


def prior_sell_debt(g,conn,*,scope,key):
    """Exclusive reason per economic application, plus separately orphaned records.

    Count records, not shares or broker orders. The aggregate is called only
    from the KR final close comparison, in its read-only account snapshot.
    No additional activity in validation, protection, reservation or receipts.
    """
    if scope.market!="KR":raise ValueError("KR prior SELL review only")
    account=key["account"]
    app=applications.alias("prior_sell_application")
    last=evidence.alias("prior_sell_last_evidence")
    peer=evidence.alias("prior_sell_peer_evidence")
    def scoped(table):
        return sa.and_(table.c.env=="practice",table.c.market=="KR",table.c.account_scope==account,
            table.c.side=="SELL",table.c.broker_trade_date<scope.trading_date)
    def fields_match(ev,a):
        return sa.and_(*(ev.c[name]==a.c[name] for name in _FIELDS))
    # Positive applied shares (or impossible negative quantities) carry
    # economic debt even if the receipt row is already APPLIED/terminal.
    prior=sa.and_(scoped(app),sa.or_(app.c.applied_qty!=0,app.c.priced_qty!=0,app.c.applied_notional!=0))
    valid_owner=sa.and_(app.c.strategy_owner.in_(("PB1","KR_INFINITE")),app.c.currency=="KRW",
        app.c.trading_epoch_id!="",app.c.position_cycle_id!="",app.c.client_order_key!="",app.c.exchange!="")
    price_ok=sa.and_(app.c.applied_qty>0,app.c.applied_qty<=app.c.requested_qty,
        app.c.priced_qty==app.c.applied_qty,app.c.price_status=="CONFIRMED",app.c.applied_notional>0,
        app.c.applied_notional==sa.cast(app.c.applied_notional,sa.BigInteger),
        app.c.settlement_status==sa.case((app.c.applied_qty==app.c.requested_qty,"SETTLED"),else_="PARTIALLY_SETTLED"))
    last_ok=sa.and_(last.c.evidence_id.is_not(None),last.c.settlement_key==app.c.settlement_key,
        fields_match(last,app),last.c.confirmed_cumulative_qty==app.c.applied_qty,
        last.c.evidence_type.in_(("KIS_ORDER_CUMULATIVE_ACTUAL","KIS_EXECUTION_ACTUAL")),
        last.c.execution_price>0,last.c.evidence_digest!="",last.c.broker_order_no.is_not(None),
        last.c.broker_order_no!="")
    # Explicit null predicates are essential: SQL UNKNOWN is not proof.
    last_valid=sa.func.coalesce(last_ok,False)
    conflicting=sa.exists(sa.select(1).select_from(peer).where(peer.c.settlement_key==app.c.settlement_key,
        sa.or_(~fields_match(peer,app),peer.c.confirmed_cumulative_qty<0,
            peer.c.confirmed_cumulative_qty>app.c.applied_qty,peer.c.broker_order_no.is_(None),
            peer.c.broker_order_no!=last.c.broker_order_no)).correlate(app,last))
    r,a,t,k,c,b=g.reservations,g.actions,g.attempts,g.ack_bindings,g.cancel_proofs,g.binding
    owner_symbol=sa.or_(sa.and_(app.c.strategy_owner=="PB1",r.c.symbol!="122630"),
                       sa.and_(app.c.strategy_owner=="KR_INFINITE",r.c.symbol=="122630"))
    owner_link=sa.exists(sa.select(1).select_from(b).where(b.c.market==r.c.market,b.c.account==r.c.account,
        b.c.epoch==a.c.trading_epoch_id,b.c.owner==a.c.strategy_owner,b.c.lifecycle==a.c.lifecycle_id,
        b.c.symbol==r.c.symbol)).correlate(r,a)
    cancel_ok=sa.and_(c.c.market=="KR",c.c.account==account,c.c.trade_date==app.c.broker_trade_date,
        c.c.exchange==app.c.exchange,c.c.filled==app.c.applied_qty,c.c.cancelled==app.c.requested_qty-app.c.applied_qty,
        c.c.cancel_order_no.is_not(None),c.c.cancel_order_no!="",c.c.proof_digest!="")
    terminal=sa.or_(sa.and_(app.c.applied_qty==app.c.requested_qty,t.c.attempt_state=="FILLED",c.c.attempt_id.is_(None)),
        sa.and_(app.c.applied_qty<app.c.requested_qty,t.c.attempt_state=="CANCELLED_PARTIAL_FILL",cancel_ok))
    rr=g.receipts
    body=rr.c.body;obs=body["observation"];ident=body["identity"]
    native=rr.c.native_kr_book_proof;stable=native["data"]["stable"]
    def txt(v):return sa.cast(v.as_string(),sa.Text)
    def number(col):return sa.cast(col,sa.Text)
    amount=number(sa.cast(app.c.applied_notional,sa.BigInteger))
    receipt_conditions=(
        rr.c.market=="KR",rr.c.account==account,rr.c.symbol==r.c.symbol,rr.c.attempt_id==r.c.attempt_id,
        rr.c.state=="APPLIED",sa.func.length(rr.c.digest)==64,
        txt(body["attempt_id"])==r.c.attempt_id,txt(body["symbol"])==r.c.symbol,
        txt(ident["env"])=="practice",txt(ident["market"])=="KR",txt(ident["account_id"])==account,
        txt(ident["strategy_owner"])==app.c.strategy_owner,txt(ident["lifecycle_id"])==app.c.position_cycle_id,
        txt(ident["trading_epoch_id"])==app.c.trading_epoch_id,txt(ident["trade_date"])==number(app.c.broker_trade_date),
        txt(obs["side"])=="SELL",txt(obs["currency"])=="KRW",txt(obs["client_order_key"])==r.c.client_key,
        txt(obs["broker_trade_date"])==number(app.c.broker_trade_date),txt(obs["exchange"])==app.c.exchange,
        txt(obs["broker_order_no"])==last.c.broker_order_no,txt(obs["evidence_digest"])==last.c.evidence_digest,
        txt(obs["evidence_type"])=="KIS_ORDER_CUMULATIVE_ACTUAL",
        txt(obs["requested_qty"])==number(app.c.requested_qty),txt(obs["cumulative_qty"])==number(app.c.applied_qty),
        txt(obs["cumulative_notional"])==amount,
        sa.func.length(txt(native["digest"]))==64,
        txt(stable["source"])=="kis_authenticated_order_book",txt(stable["account"])==account,
        txt(stable["epoch"])==app.c.trading_epoch_id,txt(stable["date"])==number(app.c.broker_trade_date),
        txt(stable["symbol"])==r.c.symbol,txt(stable["broker_order_no"])==last.c.broker_order_no,
        txt(stable["side"])=="SELL",txt(stable["row_digest"])==last.c.evidence_digest,
        txt(stable["requested"])==number(app.c.requested_qty),txt(stable["filled"])==number(app.c.applied_qty),
        txt(stable["cumulative_notional"])==amount,
        sa.func.length(txt(native["data"]["book_rows_sha256"]))==64,
        txt(native["data"]["query_id"])!="")
    receipt_link=sa.exists(sa.select(1).select_from(rr).where(*receipt_conditions)).correlate(r,app,last)
    source=r.join(a,r.c.action_key==a.c.action_key).join(t,r.c.attempt_id==t.c.attempt_id).join(
        k,r.c.attempt_id==k.c.attempt_id).outerjoin(c,r.c.attempt_id==c.c.attempt_id)
    # Original order number is never inferred from a local fill or a
    # current-day book. A valid earlier local proof is only a known linkage.
    link_conditions=(
        r.c.market=="KR",r.c.account==account,r.c.client_key==app.c.client_order_key,
        r.c.requested==app.c.requested_qty,r.c.filled==app.c.applied_qty,r.c.terminal.is_(True),owner_symbol,
        a.c.env=="practice",a.c.market=="KR",a.c.account_id==account,
        a.c.trading_epoch_id==app.c.trading_epoch_id,a.c.strategy_owner==app.c.strategy_owner,
        a.c.lifecycle_id==app.c.position_cycle_id,a.c.action.like("SELL:%"),
        sa.or_(a.c.active_attempt_id.is_(None),a.c.active_attempt_id!=r.c.attempt_id),owner_link,
        t.c.action_key==r.c.action_key,t.c.client_order_key==r.c.client_key,t.c.requested_qty==r.c.requested,
        t.c.cumulative_filled_qty==r.c.filled,t.c.authoritative.is_(True),terminal,
        k.c.market=="KR",k.c.account==account,k.c.symbol==r.c.symbol,k.c.side=="SELL",
        k.c.trade_date==app.c.broker_trade_date,k.c.exchange==app.c.exchange,k.c.client_key==r.c.client_key,
        k.c.broker_order_no==last.c.broker_order_no,k.c.proof_digest!="",k.c.native_receipt_digest.is_not(None),
        sa.func.length(k.c.native_receipt_digest)==64,k.c.native_received_at.is_not(None))
    link_count=sa.select(sa.func.count()).select_from(source).where(*link_conditions,receipt_link).correlate(app,last).scalar_subquery()
    reason=sa.case((~valid_owner,"PRIOR_SELL_OWNER_OR_SCOPE_UNPROVEN"),
        (~price_ok,"PRIOR_SELL_PRICE_UNPROVEN"),(~last_valid,"PRIOR_SELL_ORIGINAL_EVIDENCE_UNPROVEN"),
        (conflicting,"PRIOR_SELL_EVIDENCE_CONFLICT"),(link_count!=1,"PRIOR_SELL_ACK_OR_TERMINAL_LINK_UNPROVEN"),
        else_=None)
    classified=sa.select(app.c.settlement_key,reason.label("reason")).select_from(
        app.outerjoin(last,app.c.last_evidence_id==last.c.evidence_id)).where(prior).cte("prior_sell_classified")
    # Evidence from a proven prior account must not disappear because the
    # referenced application is missing or belongs to another scope/date.
    # When its own scoped prior application already exists, that single
    # application owns the conflict classification (no duplicate count).
    ev=evidence.alias("prior_orphan_sell_evidence");other=applications.alias("prior_orphan_sell_application")
    own=sa.exists(sa.select(1).select_from(other).where(other.c.settlement_key==ev.c.settlement_key,scoped(other),
        sa.or_(other.c.applied_qty!=0,other.c.priced_qty!=0,other.c.applied_notional!=0))).correlate(ev)
    orphan=sa.select(sa.literal("PRIOR_SELL_ORPHAN_OR_FOREIGN_APPLICATION_EVIDENCE").label("reason")).select_from(ev).where(
        scoped(ev),ev.c.confirmed_cumulative_qty>0,~own)
    # A known prior positive completed reservation with no matching
    # economic application is separately unresolved. ACK/trade-date
    # evidence must establish its old day; a zero-fill denial is outside
    # this positive-economic partition and remains under existing review.
    old_app=applications.alias("prior_reservation_application")
    day=sa.func.coalesce(k.c.trade_date,a.c.trade_date)
    has_app=sa.exists(sa.select(1).select_from(old_app).where(scoped(old_app),
        old_app.c.trading_epoch_id==a.c.trading_epoch_id,old_app.c.strategy_owner==a.c.strategy_owner,
        old_app.c.position_cycle_id==a.c.lifecycle_id,old_app.c.client_order_key==r.c.client_key,
        old_app.c.broker_trade_date==day,
        sa.or_(old_app.c.applied_qty!=0,old_app.c.priced_qty!=0,old_app.c.applied_notional!=0))).correlate(r,a,k)
    no_app=sa.select(sa.literal("PRIOR_SELL_RESERVATION_WITHOUT_ECONOMIC_APPLICATION").label("reason")).select_from(
        r.join(a,r.c.action_key==a.c.action_key).outerjoin(k,r.c.attempt_id==k.c.attempt_id)).where(
        r.c.market=="KR",r.c.account==account,r.c.terminal.is_(True),r.c.filled>0,
        a.c.env=="practice",a.c.market=="KR",a.c.account_id==account,day<scope.trading_date,~has_app)
    # Classify SQL-provable debt in the grouped result. Only otherwise
    # consistent candidates expose their compact retained receipt witness to
    # the existing Python verifier. SQL predicates alone cannot recreate the
    # canonical JSON digest/shape and page proof. Keep this a single statement
    # (including the expected-candidate count), stream by application key, and
    # transfer no entire order-book history or per-attempt query.
    rows=sa.union_all(sa.select(classified.c.reason),orphan,no_app).subquery()
    null_text=sa.cast(sa.null(),sa.Text)
    null_json=sa.cast(sa.null(),rr.c.body.type)
    aggregate=sa.select(sa.literal("reason").label("kind"),rows.c.reason,
        sa.func.count().label("records"),null_text.label("application_key"),null_text.label("receipt_digest"),
        null_json.label("receipt_body"),null_json.label("native_proof")).where(
        rows.c.reason.is_not(None)).group_by(rows.c.reason)
    expected=sa.select(sa.literal("expected"),null_text,sa.func.count(),null_text,null_text,null_json,null_json).where(
        classified.c.reason.is_(None)).select_from(classified)
    witnesses=sa.select(sa.literal("witness"),null_text,sa.literal(0),app.c.settlement_key,rr.c.digest,
        rr.c.body,rr.c.native_kr_book_proof).select_from(
        app.join(classified,app.c.settlement_key==classified.c.settlement_key)
        .join(last,app.c.last_evidence_id==last.c.evidence_id)
        .join(source,r.c.client_key==app.c.client_order_key)
        .join(rr,rr.c.attempt_id==r.c.attempt_id)).where(
            classified.c.reason.is_(None),*link_conditions,*receipt_conditions)
    combined=sa.union_all(aggregate,expected,witnesses).subquery()
    query=sa.select(combined).order_by(combined.c.kind,combined.c.application_key)
    from .kr_sell_native_amount import verify_native_kr_book_proof
    from .settlement_inbox import _digest
    counts={};expected_count=seen=0
    previous=None;witness_count=0;valid_count=0
    proof_reason="PRIOR_SELL_NATIVE_RECEIPT_PROOF_UNPROVEN"
    def complete_group():
        nonlocal seen
        if previous is not None:
            seen+=1
            if witness_count!=1 or valid_count!=1:
                counts[proof_reason]=counts.get(proof_reason,0)+1
    for row in conn.execute(query).mappings().yield_per(128):
        if row["kind"]=="expected":
            expected_count=int(row["records"]);continue
        if row["kind"]=="reason":
            counts[row["reason"]]=int(row["records"]);continue
        app_key=row["application_key"]
        if app_key!=previous:
            complete_group()
            previous=app_key;witness_count=valid_count=0
        witness_count+=1
        body=row["receipt_body"]
        try:
            valid=(_digest(body)==row["receipt_digest"]
                and verify_native_kr_book_proof(row["native_proof"],body=body))
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):
            valid=False
        valid_count+=int(valid)
    complete_group()
    if expected_count!=seen:
        # Unexpected missing/duplicate projected application is not proof.
        counts[proof_reason]=counts.get(proof_reason,0)+abs(expected_count-seen)
    return tuple(sorted(counts.items()))
