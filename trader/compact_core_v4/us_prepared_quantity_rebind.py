"""Bounded same-cycle positive reduction proof for prepared ordinary US BUY.

No roster membership change, source read, write, or transport. An existing
canonical pre-SELL HOLD is a durable historical snapshot: the native SELL
dispatch journal must use that exact snapshot and the one completed ordinary
soft-stop receipt must exactly explain the smaller current holding. This
narrow slice does not infer zero exits, partial attempts, prior retries,
quantity increases, dedicated ETF changes or new ownership.
"""
from datetime import datetime,timedelta
from decimal import Decimal
from hashlib import sha256
import sqlalchemy as sa

from trader.execution_state import SemanticActionIdentity
from trader.settlement.core import SettlementObservation,SettlementConflict,canonical_settlement_key,_evidence_id
from trader.settlement.schema import applications,evidence
from .decision_events import Lane,ClockSource
from .decision_payload import _dump,decode,event_identity
from .original_ack_identity import original_ack_aliases
from .settlement_inbox import _decode_sell_receipt

def _digest(value):return sha256(_dump(value).encode()).hexdigest()
def _aware(v):return isinstance(v,datetime) and v.tzinfo is not None and v.utcoffset() is not None
def _hex(v,n):return isinstance(v,str) and len(v)==n and all(c in "0123456789abcdef" for c in v)

def changed_quantities(expected,current):
    """Exactly the original ordered symbol/owner/cycle roster, only reductions."""
    original=expected.proven;fresh=current.proven
    if tuple((p.symbol,p.owner,p.cycle_id) for p in original)!=tuple((p.symbol,p.owner,p.cycle_id) for p in fresh):
        return None
    if len({p.symbol for p in original})!=len(original):return None
    changes={}
    for before,after in zip(original,fresh):
        if before==after:continue
        if (before.owner!="US_STANDARD" or before.symbol=="TQQQ" or
                any(type(x) is not int for x in (before.quantity,before.orderable,after.quantity,after.orderable)) or
                not 0<after.quantity<before.quantity<=2_147_483_647
                or before.orderable!=before.quantity or after.orderable!=after.quantity):
            return None
        changes[before.symbol]=(before,after)
    return changes

class _Unproven(Exception):pass

def need(value):
    if not value:raise _Unproven()

def one(rows):
    need(len(rows)==1);return rows[0]

def _event(row,scope,lane_key,symbol,*,state,digest=None):
    need(row["lane_key"]==lane_key and row["symbol"]==symbol and row["state"]==state
        and row["token"] is None and row["term"] is None
        and (digest is None or row["digest"]==digest))
    item=decode(row["payload"],row["digest"]);ev=item.event
    need(item.lane is Lane.PB1_PROTECTION and ev.scope==scope and ev.symbol==symbol
        and ev.source_id=="US_WS_COLLECTOR" and ev.clock_source is ClockSource.NATIVE_EXCHANGE
        and item.quote is not None and item.quote.has_two_sided_quote
        and event_identity(item)==row["identity"]
        and ev.source_at<=ev.observed_at<=ev.source_at+timedelta(seconds=5))
    return ev

def verify_reduction(db,runtime,before,after,current_row,current_body,current_event,current_completed):
    """Exact terminal soft-stop reduction, called under original BUY writer.

    Existing current custody/canonical HOLD must already be proven by caller.
    Historical evidence is not current quote/price/order authority.
    """
    try:return _verify(db,runtime,before,after,current_row,current_body,current_event,current_completed)
    except (_Unproven,SettlementConflict,ValueError,TypeError,KeyError,AttributeError,ArithmeticError,sa.exc.SQLAlchemyError):
        return False

def _verify(db,rt,before,after,current_row,current_body,current_event,current_completed,*,terminal_only=False,zero_book=None,zero_discovery=False):
    g=rt._gateway;scope=rt._scope;term=rt._writer_term;inbox=rt._inbox
    symbol=before.symbol;account=sha256(scope.account.encode()).hexdigest()
    lane_key=inbox.key(scope,Lane.PB1_PROTECTION);qty=before.quantity-after.quantity
    closed=zero_book is not None or zero_discovery
    need(not (zero_book is not None and (zero_discovery or terminal_only)) and (not zero_discovery or terminal_only)
        and before.owner==after.owner=="US_STANDARD" and before.cycle_id==after.cycle_id and before.symbol==after.symbol
        and type(qty) is int and 0<qty<=before.quantity and before.orderable==before.quantity
        and after.orderable==after.quantity and after.quantity>=0
        and (closed and after.quantity==0 or not closed and after.quantity>0)
        and (terminal_only or current_body["holding"]==after.quantity
            and (closed or current_row["coverage_lifecycle"]==before.cycle_id)))
    phys=dict(market="US",account=account,symbol=symbol)
    def where(t,**kwargs):return sa.and_(*(t.c[k]==v for k,v in kwargs.items()))
    def read(q,cap=2):
        rows=[dict(r) for r in db.execute(q.limit(cap+1)).mappings()]
        need(len(rows)<=cap);return rows
    def find(t,**kwargs):return sa.select(t).where(where(t,**kwargs))
    a,t,r,k,j,e,o=(g.actions,g.attempts,g.reservations,g.ack_bindings,g.dispatch_journal,inbox.events,rt._sell.outcomes)
    ident=SemanticActionIdentity("practice",account,"US",scope.epoch,"US_STANDARD",before.cycle_id,
        "SELL:HARD_STOP_FULL_EXIT" if closed else "SELL:SOFT_STOP_LOSS",scope.trading_date)
    # Narrow one current-day SELL action and one initial attempt. More
    # complicated economic chains remain blocked instead of inferred.
    action=one(read(sa.select(a).where(a.c.market=="US",a.c.account_id==account,a.c.env=="practice",
        a.c.trading_epoch_id==scope.epoch,a.c.strategy_owner=="US_STANDARD",a.c.lifecycle_id==before.cycle_id,
        a.c.trade_date==scope.trading_date,a.c.action.like("SELL:%"))))
    need(action["action_key"]==ident.action_key and action["action"]==ident.action and action["action_instance"] is None
        and (action["action_state"],action["target_qty"],action["cumulative_filled_qty"],action["remaining_target_qty"],
            action["filled_qty_before_attempt"],action["active_attempt_id"],action["claim_conflicts"])==
            ("SATISFIED",qty,qty,0,0,None,0))
    attempt=one(read(find(t,action_key=ident.action_key)))
    attempt_id=attempt["attempt_id"];client=attempt["client_order_key"]
    need(all(isinstance(v,str) and v for v in (attempt_id,client)) and
        (attempt["attempt_no"],attempt["attempt_state"],attempt["requested_qty"],attempt["cumulative_filled_qty"])==(1,"FILLED",qty,qty)
        and attempt["authoritative"] is True)
    res=one(read(sa.select(r).where(sa.or_(r.c.action_key==ident.action_key,r.c.attempt_id==attempt_id))))
    need(all(res[name]==value for name,value in phys.items())
        and (res["attempt_id"],res["client_key"],res["action_key"],res["requested"],res["filled"],res["terminal"],res["writer_term"])==
            (attempt_id,client,ident.action_key,qty,qty,True,term) and res["native_economics_mode"] is None)
    # A physical orphan or another same-day SELL reservation is not hidden
    # merely because the selected action join is exact.
    need(not read(sa.select(r.c.attempt_id).select_from(r.outerjoin(a,r.c.action_key==a.c.action_key)).where(
        where(r,**phys),r.c.attempt_id!=attempt_id,sa.or_(a.c.action_key.is_(None),a.c.trade_date==scope.trading_date)),cap=1))
    no=g.local_no_send;can=g.cancel_proofs
    need(not read(sa.select(no.c.attempt_id).where(sa.or_(no.c.attempt_id==attempt_id,no.c.action_key==ident.action_key,
        sa.and_(no.c.market=="US",no.c.account==account,no.c.client_key==client))),cap=1)
        and not read(find(can,attempt_id=attempt_id),cap=1))
    ack=one(read(sa.select(k).where(sa.or_(k.c.attempt_id==attempt_id,
        sa.and_(where(k,**phys),k.c.side=="SELL",k.c.trade_date==scope.trading_date),
        sa.and_(k.c.market=="US",k.c.account==account,k.c.client_key==client)))))
    need(ack["attempt_id"]==attempt_id)
    need(all(ack[name]==value for name,value in phys.items()) and
        (ack["client_key"],ack["side"],ack["trade_date"])==(client,"SELL",scope.trading_date)
        and all(isinstance(ack[name],str) and ack[name] for name in ("exchange","broker_order_no","proof_digest")))
    aliases=original_ack_aliases("US",ack["broker_order_no"])
    need(bool(aliases) and read(sa.select(k).where(k.c.market=="US",k.c.account==account,
        k.c.trade_date==scope.trading_date,k.c.exchange==ack["exchange"],k.c.broker_order_no.in_(aliases)))==[ack])
    journal=one(read(sa.select(j).where(sa.or_(j.c.attempt_id==attempt_id,j.c.action_key==ident.action_key))))
    need((journal["attempt_id"],journal["action_key"],journal["writer_term"])==(attempt_id,ident.action_key,term)
        and journal["status"] in ("POSSIBLE_SEND","FAKE_ACK_LOST","FAKE_ACK_OBSERVED")
        and _hex(journal["token_digest"],64) and isinstance(journal["snapshot_id"],str)
        and journal["snapshot_id"].startswith("account-balance-")
        and (terminal_only or closed or journal["snapshot_id"]!=current_row["snapshot_id"]))
    def outcome_scope(table,own_lane):
        event=e.alias("rebind_linked_event_"+own_lane.value.lower())
        return sa.select(table).select_from(table.outerjoin(event,event.c.identity==table.c.identity)).where(sa.or_(
            table.c.attempt_id==attempt_id,table.c.action_key==ident.action_key,
            sa.and_(table.c.client_key==client,sa.or_(event.c.identity.is_(None),
                event.c.lane_key==inbox.key(scope,own_lane)))))
    # A same-attempt/action or exact current scoped client cannot own
    # another outcome, particularly a contradictory BUY.
    need(not read(outcome_scope(rt._buy.outcomes,Lane.ENTRY),cap=1))
    out=one(read(outcome_scope(o,Lane.PB1_PROTECTION)))
    need((out["action_key"],out["attempt_id"],out["client_key"],out["qty"])==(ident.action_key,attempt_id,client,qty))
    sellrow=one(read(find(e,identity=out["identity"])))
    sell_event=_event(sellrow,scope,lane_key,symbol,state="DONE",digest=out["digest"])
    need(type(sellrow["id"]) is int)
    if terminal_only:
        need(_aware(current_completed) and sell_event.observed_at<=current_completed)
    elif closed:
        need(sell_event.observed_at<=zero_book.observed_at<=current_completed)
    else:
        need(sellrow["id"]<current_row["coverage_row_id"] and sell_event.observed_at<=current_event.observed_at<=current_completed)
    # The immediately preceding completed decision must actually be the
    # canonical historical HOLD for this original physical dispatch snapshot.
    if not terminal_only:
        prior=db.execute(sa.select(e).where(e.c.lane_key==lane_key,e.c.symbol==symbol,e.c.id<sellrow["id"],
            e.c.state.in_(("NO_ORDER","DONE"))).order_by(e.c.id.desc()).limit(1)).mappings().one_or_none()
        need(prior is not None)
        prior=dict(prior)
        prev_event=_event(prior,scope,lane_key,symbol,state="NO_ORDER")
        proof=prior["coverage_proof"]
        need(isinstance(proof,dict) and _digest(proof)==prior["coverage_digest"])
        fields=dict(kind="US_STANDARD_HOLD_COVERAGE_V1",event_id=prior["identity"],event_digest=prior["digest"],
            account=account,epoch=scope.epoch,date=scope.trading_date.isoformat(),symbol=symbol,
            clock_source=ClockSource.NATIVE_EXCHANGE.value,lifecycle=before.cycle_id,
            native_lifecycle=proof.get("native_lifecycle") if closed else current_body["native_lifecycle"],
            portfolio=proof.get("portfolio") if closed else current_body["portfolio"],
            contract=proof.get("contract") if closed else current_body["contract"],
            reason=prior["no_order_reason"],writer_term=term,lane_term=current_body["lane_term"],
            snapshot=journal["snapshot_id"],holding=before.quantity,orderable=before.orderable)
        need(all(proof.get(name)==value for name,value in fields.items())
            and all(type(proof.get(name)) is int for name in ("writer_term","lane_term","revision","holding","orderable"))
            and all(isinstance(proof.get(x),str) and proof[x] for x in ("native_lifecycle","portfolio","contract"))
            and proof["revision"]<current_body["revision"] and proof["revision"]>=0
            and proof["reason"] in ("US_NATIVE_PROTECTION_HOLD","US_NATIVE_PROTECTION_ONE_SHARE")
            and _hex(proof.get("source_token"),32) and _hex(proof.get("source_digest"),64)
            and proof["source_token"]!=current_body["source_token"])
        prior_completed=datetime.fromisoformat(proof["completed_at"])
        prior_source=datetime.fromisoformat(proof["source_observed"])
        current_source=datetime.fromisoformat(current_body["source_observed"])
        need(all(_aware(v) for v in (prior_completed,prior_source,current_source))
            and prior_source<=prior_completed<prior_source+timedelta(seconds=30)
            and prev_event.source_at<=prev_event.observed_at<=prior_completed<=sell_event.observed_at<=current_source<=current_completed
            and prior_completed-prev_event.source_at<=timedelta(seconds=5)
            and prev_event.generation==sell_event.generation)
    # Every applied cumulative native SELL receipt, including the partial
    # intermediate, must exactly belong to this retained attempt/account.
    rec=g.receipts
    observations=[]
    related=sa.or_(rec.c.attempt_id==attempt_id,rec.c.body["attempt_id"].as_string()==attempt_id,
        sa.and_(rec.c.body["observation"]["account_scope"].as_string()==account,
            rec.c.body["observation"]["market"].as_string()=="US",rec.c.body["observation"]["client_order_key"].as_string()==client),
        sa.and_(where(rec,**phys),rec.c.body["observation"]["side"].as_string()=="SELL",
            rec.c.body["observation"]["broker_trade_date"].as_string()==scope.trading_date.isoformat()))
    scope_fields=("env","market","account_scope","trading_epoch_id","strategy_owner","position_cycle_id",
        "client_order_key","broker_trade_date","exchange","side","currency")
    exp=("practice","US",account,scope.epoch,"US_STANDARD",before.cycle_id,client,scope.trading_date,ack["exchange"],"SELL","USD")
    for rr in read(sa.select(rec).where(related),cap=32):
        need(rr["state"]=="APPLIED" and rr["native_kr_book_proof"] is None)
        body,ri,obs,aid,physical=_decode_sell_receipt(rr,rr["digest"])
        need(type(obs) is SettlementObservation and ri==ident and aid==attempt_id and physical==phys
            and tuple(getattr(obs,name) for name in scope_fields)==exp and obs.broker_order_no in aliases
            and obs.evidence_type=="KIS_ORDER_CUMULATIVE_ACTUAL" and (not terminal_only or obs.execution_qty is None)
            and type(obs.cumulative_qty) is int
            and obs.requested_qty==qty and 0<obs.cumulative_qty<=qty
            and isinstance(obs.execution_price,Decimal) and obs.execution_price.is_finite() and obs.execution_price>0)
        observations.append(obs)
    full=one([obs for obs in observations if obs.cumulative_qty==qty])
    need(len({obs.cumulative_qty for obs in observations})==len(observations))
    sk=canonical_settlement_key(full)
    def economic(tbl):
        return sa.select(tbl).where(tbl.c.market=="US",tbl.c.account_scope==account,
            sa.or_(tbl.c.client_order_key==client,sa.and_(tbl.c.trading_epoch_id==scope.epoch,
                tbl.c.position_cycle_id==before.cycle_id,tbl.c.broker_trade_date==scope.trading_date,tbl.c.side=="SELL")))
    app=one(read(economic(applications)));evs=read(economic(evidence),cap=32)
    need(app["settlement_key"]==sk and tuple(app[name] for name in scope_fields)==exp
        and (app["requested_qty"],app["applied_qty"],app["priced_qty"],app["price_status"],app["settlement_status"])==
            (qty,qty,qty,"CONFIRMED","SETTLED")
        and app["applied_notional"]==full.execution_price*Decimal(qty)
        and app["last_evidence_id"]==_evidence_id(full)
        and {v["evidence_id"] for v in evs}=={_evidence_id(v) for v in observations})
    for obs in observations:
        ev=one([v for v in evs if v["evidence_id"]==_evidence_id(obs)])
        need(ev["settlement_key"]==sk and tuple(ev[name] for name in scope_fields)==exp and ev["broker_order_no"] in aliases
            and ev["execution_qty"] is None
            and (ev["evidence_type"],ev["evidence_digest"],ev["confirmed_cumulative_qty"],ev["execution_price"])==
            (obs.evidence_type,obs.evidence_digest,obs.cumulative_qty,obs.execution_price))
    if zero_book is not None:
        exact=[o for o in zero_book.rows if o.symbol==symbol]
        need(len(exact)==1)
        o=exact[0]
        need(o.side=="SELL" and o.exchange==ack["exchange"] and o.order_no in aliases
            and o.requested==o.filled==qty and o.cancelled==o.open_qty==0 and o.notional==app["applied_notional"])
    if zero_discovery or zero_book is not None:return attempt_id,ack["broker_order_no"],ack["exchange"],qty,app["applied_notional"]
    return True

def verify_cash_terminal(db,rt,symbol):
    """Read-only terminal ordinary reduction lineage before current custody.

    Only derives expected remaining qty from the exact stored local position
    for arithmetic, NOT broker orderable or cash/order authority. Existing
    full current account custody/cash proofs must follow before cash commit.
    """
    from dataclasses import replace
    try:
        p=[p for p in rt.verified_workset.holding_proof.proven if p.symbol==symbol]
        need(len(p)==1);before=p[0]
        g=rt._gateway;scope=rt._scope;phys=dict(market="US",account=rt.receipts.account,symbol=symbol)
        bindings=db.execute(sa.select(g.binding).where(g._where(g.binding,phys))).mappings().all()
        need(len(bindings)==1 and (bindings[0]["epoch"],bindings[0]["owner"],bindings[0]["lifecycle"])==
            (scope.epoch,before.owner,before.cycle_id))
        row=db.execute(sa.select(g.custody).where(g._where(g.custody,phys))).mappings().one_or_none()
        need(row is not None and type(row["holding"]) is int and 0<row["holding"]<before.quantity)
        after=replace(before,quantity=row["holding"],orderable=row["holding"])
        return _verify(db,rt,before,after,row,None,None,rt._gate.clock(),terminal_only=True)
    except (_Unproven,SettlementConflict,ValueError,TypeError,KeyError,AttributeError,ArithmeticError,sa.exc.SQLAlchemyError):
        return False
