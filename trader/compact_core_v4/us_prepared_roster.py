"""Append one newly settled native PB1 BUY to the isolated protective roster."""
from datetime import date
from decimal import Decimal
from hashlib import sha256

import sqlalchemy as sa
from sqlalchemy.dialects import sqlite,postgresql

from trader.execution_state import SemanticActionIdentity
from trader.settlement.core import SettlementObservation,SettlementConflict,canonical_settlement_key,_evidence_id
from trader.settlement.schema import applications,evidence
from .decision_events import Lane
from .settlement_inbox import _digest
from .buy_cash_gate import _micros
from .original_ack_identity import original_ack_aliases
from .holding_ownership import ProvenHolding
from dataclasses import replace


class _RosterUnproven(Exception):
    pass


def verify_settled_buy_lineage(db,runtime,*,identity,symbol,attempt_id,client_key,receipt_digest,expected_qty,term,require_native):
    """Read-only original BUY lineage; caller holds its existing writer fence.

    Shared with roster admission. No membership, cash, custody, order or
    historical source is changed by this helper.
    """
    scope=runtime._scope;g=runtime._gateway
    account=dict(market="US",account=sha256(scope.account.encode()).hexdigest())
    physical={**account,"symbol":symbol}
    if require_native:
        from .us_new_holding_admission import native_terminal_marker_current
    runtime.receipts._linked(side="BUY",identity=identity,symbol=symbol,attempt_id=attempt_id,
        client_key=client_key,_connection=db,_expected_qty=expected_qty)
    br=runtime._cash_gate.reserved
    reserve=db.execute(sa.select(br).where(br.c.attempt_id==attempt_id)).mappings().one()
    if reserve["qty"]!=expected_qty or reserve["filled_qty"]!=expected_qty:raise _RosterUnproven()
    a,t=g.actions,g.attempts
    action=db.execute(sa.select(a).where(a.c.action_key==identity.action_key)).mappings().one()
    attempt=db.execute(sa.select(t).where(t.c.attempt_id==attempt_id)).mappings().one()
    if ((action["env"],action["account_id"],action["market"],action["trading_epoch_id"],
            action["strategy_owner"],action["lifecycle_id"],action["action"],action["trade_date"])!= (
            "practice",account["account"],"US",scope.epoch,"US_STANDARD",identity.lifecycle_id,"ENTRY",scope.trading_date)
            or action["action_state"]!="SATISFIED" or action["active_attempt_id"] is not None
            or (require_native and (action["action_instance"] is not None or action["remaining_target_qty"]!=0))
            or action["target_qty"]!=expected_qty or action["cumulative_filled_qty"]!=expected_qty
            or attempt["action_key"]!=identity.action_key or attempt["attempt_state"]!="FILLED"
            or attempt["requested_qty"]!=expected_qty or attempt["client_order_key"]!=client_key
            or attempt["authoritative"] is not True or attempt["cumulative_filled_qty"]!=expected_qty):raise _RosterUnproven()
    k=g.ack_bindings
    ack=db.execute(sa.select(k).where(k.c.attempt_id==attempt_id)).mappings().one()
    if (ack["market"],ack["account"],ack["symbol"],ack["side"],ack["trade_date"],ack["client_key"])!=(
            "US",account["account"],symbol,"BUY",scope.trading_date,client_key) or not ack["proof_digest"]:raise _RosterUnproven()
    aliases=original_ack_aliases("US",ack["broker_order_no"])
    if not aliases or db.execute(sa.select(k.c.attempt_id).where(k.c.market=="US",
            k.c.account==account["account"],k.c.trade_date==scope.trading_date,k.c.exchange==ack["exchange"],
            k.c.attempt_id!=attempt_id,k.c.broker_order_no.in_(aliases)).limit(1)).first():raise _RosterUnproven()
    if require_native and not native_terminal_marker_current(db,runtime,identity,symbol,attempt_id,client_key,receipt_digest,reserve,term,ack):
        raise _RosterUnproven()
    rec=g.receipts
    row=db.execute(sa.select(rec).where(rec.c.digest==receipt_digest)).mappings().one()
    if (row["market"],row["account"],row["symbol"],row["attempt_id"],row["state"])!=(
            "US",account["account"],symbol,attempt_id,"APPLIED") or _digest(row["body"])!=receipt_digest:raise _RosterUnproven()
    body=row["body"];ident=dict(body["identity"]);ident["trade_date"]=date.fromisoformat(ident["trade_date"])
    raw=dict(body["observation"]);raw["broker_trade_date"]=date.fromisoformat(raw["broker_trade_date"])
    raw["execution_price"]=Decimal(raw["execution_price"]);obs=SettlementObservation(**raw)
    if (SemanticActionIdentity(**ident)!=identity or body["symbol"]!=symbol or body["attempt_id"]!=attempt_id
            or (obs.env,obs.market,obs.account_scope,obs.trading_epoch_id,obs.strategy_owner,obs.position_cycle_id,
                obs.client_order_key,obs.side,obs.broker_trade_date,obs.exchange,obs.currency)!=(
                "practice","US",account["account"],scope.epoch,"US_STANDARD",identity.lifecycle_id,
                client_key,"BUY",scope.trading_date,ack["exchange"],"USD")
            or obs.broker_order_no not in aliases
            or obs.evidence_type!="KIS_ORDER_CUMULATIVE_ACTUAL"
            or (obs.requested_qty,obs.cumulative_qty)!=(expected_qty,expected_qty)):raise _RosterUnproven()
    sk=canonical_settlement_key(obs)
    app=db.execute(sa.select(applications).where(applications.c.settlement_key==sk)).mappings().one()
    ev=db.execute(sa.select(evidence).where(evidence.c.evidence_id==app["last_evidence_id"])).mappings().one()
    scope_fields=("env","market","account_scope","trading_epoch_id","strategy_owner","position_cycle_id",
        "client_order_key","broker_trade_date","exchange","side","currency")
    expected=("practice","US",account["account"],scope.epoch,"US_STANDARD",identity.lifecycle_id,
        client_key,scope.trading_date,ack["exchange"],"BUY","USD")
    if tuple(app[f] for f in scope_fields)!=expected or tuple(ev[f] for f in scope_fields)!=expected:
        raise _RosterUnproven()
    if (app["requested_qty"],app["applied_qty"],app["priced_qty"],app["price_status"],app["settlement_status"])!=(
            expected_qty,expected_qty,expected_qty,"CONFIRMED","SETTLED") or (
            _micros(app["applied_notional"],"USD")!=reserve["filled_cost_micros"]
            or app["applied_notional"]!=obs.execution_price*Decimal(expected_qty)
            or ev["evidence_id"]!=_evidence_id(obs) or ev["settlement_key"]!=sk
            or ev["evidence_type"]!=obs.evidence_type or ev["evidence_digest"]!=obs.evidence_digest
            or ev["broker_order_no"] not in aliases or ev["execution_price"]!=obs.execution_price
            or ev["confirmed_cumulative_qty"]!=expected_qty
            or (require_native and ev["execution_qty"]!=obs.execution_qty)):raise _RosterUnproven()
    if db.execute(sa.select(rec.c.digest).where(g._where(rec,physical),
            rec.c.state.in_(("PENDING","CONFLICT"))).limit(1)).first():raise _RosterUnproven()
    return reserve,action,attempt,ack,obs,app,ev


def activate_settled_pb1_holding(runtime,*,identity,symbol,attempt_id,client_key,receipt_digest,
                                  custody_snapshot_id,capacity_per_symbol,term,_native_admission=None):
    """Verified terminal BUY/custody adds advisory membership, never execution authority.

    Never prune old members or mutate old events. A duplicate cannot consume
    a second capacity slot. A previously empty roster can be initialized
    transactionally only with the same complete original evidence.
    """
    scope=runtime._scope;inbox=runtime._inbox;g=runtime._gateway
    account=dict(market="US",account=sha256(scope.account.encode()).hexdigest())
    physical={**account,"symbol":symbol}
    automatic=_native_admission is not None
    if automatic:
        from .us_new_holding_admission import NativeAdmissionContext, current_native_holding, native_terminal_marker_current
        if type(_native_admission) is not NativeAdmissionContext or not _native_admission.active():
            return "US_PB1_ROSTER_EVIDENCE_UNPROVEN"
    if (not isinstance(identity,SemanticActionIdentity) or identity.env!="practice"
            or identity.market!="US" or identity.account_id!=account["account"]
            or identity.strategy_owner!="US_STANDARD" or identity.action!="ENTRY"
            or (automatic and identity.action_instance is not None)
            or identity.trading_epoch_id!=scope.epoch or identity.trade_date!=scope.trading_date
            or not isinstance(symbol,str) or symbol=="TQQQ" or (not automatic and symbol not in runtime._workset.pb1_holdings)
            or (automatic and (symbol not in runtime._workset.entry_candidates or runtime._prepared is None))
            or any(not isinstance(x,str) or not x for x in (attempt_id,client_key,receipt_digest,custody_snapshot_id))
            or type(term) is not int or term!=runtime._writer_term
            or type(capacity_per_symbol) is not int or not 1<=capacity_per_symbol<=2_147_483_647):
        return "US_PB1_ROSTER_EVIDENCE_UNPROVEN"
    holding=runtime.verified_workset.holding_proof
    if any(s in ("*",symbol) for s,_ in holding.blocked):return "US_PB1_ROSTER_EVIDENCE_UNPROVEN"
    matches=[p for p in holding.proven if (p.symbol,p.owner,p.cycle_id)==(symbol,"US_STANDARD",identity.lifecycle_id)]
    if not automatic and len(matches)!=1:return "US_PB1_ROSTER_EVIDENCE_UNPROVEN"
    if automatic and (len(matches)>1 or any(p.symbol==symbol and p not in matches for p in holding.proven)):
        return "US_PB1_ROSTER_EVIDENCE_UNPROVEN"
    p=matches[0] if matches else None
    key=inbox.key(scope,Lane.PB1_PROTECTION)
    try:
        with inbox.engine.begin() as db:
            if automatic and db.dialect.name=="postgresql":
                # Automatic background admission never queues behind a busy
                # protection lane/writer. A failed attempt rolls back; retry
                # belongs to the next existing account cadence, not this lock.
                db.exec_driver_sql("SET LOCAL lock_timeout = '10ms'")
                db.exec_driver_sql("SET LOCAL statement_timeout = '100ms'")
            insert=sqlite.insert if db.dialect.name=="sqlite" else postgresql.insert
            db.execute(insert(inbox.lanes).values(key=key,term=term,capacity=capacity_per_symbol,
                symbol_capacity=capacity_per_symbol).on_conflict_do_nothing(index_elements=["key"]))
            nonblocking=automatic and db.dialect.name=="postgresql"
            owner=(db.execute(sa.select(inbox.lanes).where(inbox.lanes.c.key==key).with_for_update(nowait=True)).mappings().one_or_none()
                if nonblocking else inbox._lock(db,key))
            if owner is None or owner["term"]!=term or owner["symbol_capacity"]!=capacity_per_symbol:raise _RosterUnproven()
            writer=(db.execute(sa.select(g.writer).where(g._where(g.writer,account)).with_for_update(nowait=True)).mappings().one_or_none()
                if nonblocking else g._locked(db,g.writer,account,"term"))
            if writer is None or writer["term"]!=term or writer["epoch"]!=scope.epoch:raise _RosterUnproven()
            custody=(db.execute(sa.select(g.custody).where(g._where(g.custody,physical)).with_for_update(nowait=True)).mappings().one_or_none()
                if nonblocking else g._locked(db,g.custody,physical,"revision"))
            if automatic:
                if (custody is None or not current_native_holding(db,runtime,identity,symbol,custody,_native_admission)):
                    raise _RosterUnproven()
                p=ProvenHolding(symbol,"US_STANDARD",identity.lifecycle_id,custody["holding"],custody["orderable"])
            if (custody is None or custody["uncertain"] or custody["snapshot_id"]!=custody_snapshot_id
                    or (custody["holding"],custody["orderable"])!=(p.quantity,p.orderable)
                    or p.quantity<=0 or not 0<p.orderable<=p.quantity):raise _RosterUnproven()
            b=g.binding
            if db.execute(sa.select(b.c.owner,b.c.lifecycle).where(g._where(b,{**physical,"epoch":scope.epoch}))).all()!=[("US_STANDARD",identity.lifecycle_id)]:
                raise _RosterUnproven()
            verify_settled_buy_lineage(db,runtime,identity=identity,symbol=symbol,attempt_id=attempt_id,
                client_key=client_key,receipt_digest=receipt_digest,expected_qty=p.quantity,term=term,
                require_native=automatic)
            symbols=inbox.symbols
            old=db.execute(sa.select(symbols.c.symbol).where(symbols.c.lane_key==key)).scalars().all()
            if owner["capacity"]!=capacity_per_symbol*max(1,len(old)):raise _RosterUnproven()
            if automatic and not (runtime._workset.pb1_holdings-{symbol})<=set(old):raise _RosterUnproven()
            already=symbol in old
            if not already:
                capacity=capacity_per_symbol*(len(old)+1)
                if capacity>2_147_483_647:raise _RosterUnproven()
                db.execute(symbols.insert().values(lane_key=key,symbol=symbol))
                db.execute(inbox.lanes.update().where(inbox.lanes.c.key==key).values(capacity=capacity))
            if automatic and not current_native_holding(db,runtime,identity,symbol,custody,_native_admission):
                raise _RosterUnproven()
        if automatic:
            # The lane transaction is durable before either local routing
            # snapshot changes. A revoked owner cannot publish a local hint;
            # revalidation by its successor can reuse the same member.
            if not _native_admission.fresh(_native_admission.observed):return "US_NEW_HOLDING_SOURCE_OR_OWNER_FENCED"
            with runtime._new_holding_lock:
                current=runtime._verified_workset
                hp=current.holding_proof
                if any(s in ("*",symbol) for s,_ in hp.blocked):return "US_PB1_ROSTER_EVIDENCE_UNPROVEN"
                existing=[row for row in hp.proven if row.symbol==symbol]
                if existing and existing!=[p]:return "US_PB1_ROSTER_EVIDENCE_UNPROVEN"
                work=replace(runtime._workset,pb1_holdings=runtime._workset.pb1_holdings|{symbol})
                hp=replace(hp,proven=tuple(sorted(set(hp.proven)|{p},key=lambda row:row.symbol)))
                runtime._verified_workset=replace(current,holding_proof=hp,
                    prep_result=replace(current.prep_result,workset=work))
                runtime._workset=work
            return "US_NEW_HOLDING_PROTECTION_ADMITTED"
        return "US_PB1_ROSTER_ALREADY_ACTIVE" if already else "US_PB1_ROSTER_ACTIVATED_NO_ORDER_AUTHORITY"
    except sa.exc.DBAPIError as exc:
        # The transaction context has exited (and rolled back) before this
        # diagnostic. Only actual PostgreSQL lock-unavailable has an explicit
        # retryable status; no second attempt or stale proof is used here.
        if automatic and (getattr(exc.orig,"sqlstate",None) or getattr(exc.orig,"pgcode",None))=="55P03":
            return "US_PB1_ROSTER_RETRYABLE_LOCK_BUSY"
        return "US_PB1_ROSTER_EVIDENCE_UNPROVEN"
    except (_RosterUnproven,SettlementConflict,ValueError,TypeError,KeyError,AttributeError,ArithmeticError,sa.exc.SQLAlchemyError):
        return "US_PB1_ROSTER_EVIDENCE_UNPROVEN"
