"""Exact isolated one-time rearm after a proven balance-denied hard stop.

A caller's freshness flag is never retry authority. The same account lock and
the claimed advisory transaction hold all the original attempt and new event
proof together. No broker calls, no economic writes in this proof reader.
"""
from dataclasses import dataclass
from datetime import datetime
import sqlalchemy as sa
from .decision_events import Lane, EventKind, ClockSource
from .decision_payload import decode, encode, event_identity
from .durable_decision_inbox import DurableDecisionClaim, IsolatedDurableDecisionInbox
from .kr_pb1_native_proposal import KRProtectionProof,kr_proof_digest
from .us_hard_stop_protection import USHardStopAdvisory


@dataclass(frozen=True)
class NativeHardStopRearm:
    prior_attempt_id: str
    claim: DurableDecisionClaim
    inbox: IsolatedDurableDecisionInbox
    outcomes: object
    native_proof: KRProtectionProof | USHardStopAdvisory
    quote_deadline: datetime


@dataclass(frozen=True)
class NativeKRTpRearm(NativeHardStopRearm):
    """First exact unarmed TP1/2/3 retirement; never an armed TP retry."""


def verify_balance_denial_rearm(conn,g,request,*,scope,identity,symbol,attempt_id,
                                client_key,qty,writer_term,inventory,clock):
    """Return true only for the first exact retired, never-transported hard stop."""
    is_tp=type(request) is NativeKRTpRearm
    if (type(request) not in (NativeHardStopRearm,NativeKRTpRearm) or not isinstance(request.claim,DurableDecisionClaim)
            or type(request.inbox) is not IsolatedDurableDecisionInbox
            or request.inbox.engine is not g.engine or request.outcomes is not
                request.inbox.metadata.tables.get("cc_v4_iso_advisory_reservation")
            or not callable(clock) or not isinstance(request.prior_attempt_id,str)
            or not request.prior_attempt_id or request.prior_attempt_id==attempt_id):
        return False
    claim=request.claim;event=claim.item.event;prior=request.prior_attempt_id
    native=request.native_proof;deadline=request.quote_deadline
    if not isinstance(deadline,datetime) or deadline.utcoffset() is None:return False
    if (claim.scope!=scope or event.scope!=scope or claim.lane is not Lane.PB1_PROTECTION
            or claim.item.lane is not claim.lane or claim.item.quote is None
            or event.kind is not EventKind.QUOTE or event.clock_source is not ClockSource.NATIVE_EXCHANGE
            or event.symbol!=symbol or event_identity(claim.item)!=claim.identity
            or identity.action_instance is not None or inventory["uncertain"]
            or (not is_tp and (inventory["holding"]!=qty or inventory["orderable"]!=qty))):
        return False
    if is_tp:
        if (scope.market!="KR" or identity.strategy_owner!="PB1" or symbol=="122630"
                or type(native) is not KRProtectionProof or native.identity!=identity
                or native.stage not in ("KR_US_TP1","KR_US_TP2","KR_US_TP3")
                or native.reason!="KR_TAKE_PROFIT_"+native.stage.removeprefix("KR_US_")
                or identity.action!=f"SELL:{native.reason}:{native.stage}"
                or native.qty!=qty or native.holding!=inventory["holding"]
                or native.orderable!=inventory["orderable"] or native.contract_sha is None
                or native.stage_ledger_digest is None or native.event_id!=claim.identity
                or native.symbol!=symbol or native.quote_deadline!=deadline.isoformat()):
            return False
    elif scope.market=="KR":
        if (identity.strategy_owner!="PB1" or symbol=="122630"
                or identity.action!="SELL:HARD_STOP:FULL_EXIT"
                or type(native) is not KRProtectionProof or native.identity!=identity
                or native.reason!="EXIT_HARD_STOP" or native.stage!="FULL_EXIT"
                or native.qty!=qty or native.holding!=qty or native.orderable!=qty
                or native.contract_sha is not None or native.stage_ledger_digest is not None
                or native.event_id!=claim.identity or native.symbol!=symbol
                or native.quote_deadline!=deadline.isoformat()):
            return False
    elif (scope.market!="US" or identity.strategy_owner!="US_STANDARD" or symbol=="TQQQ"
            or identity.action!="SELL:HARD_STOP_FULL_EXIT" or type(native) is not USHardStopAdvisory
            or native.action!="hard_stop_full_exit" or native.sell_qty!=qty):
        return False
    try:
        from .balance_custody_evidence import account_balance_current
        proof=inventory["account_source_proof"]
        if (not isinstance(proof,dict) or not inventory["snapshot_id"].startswith("account-balance-")
                or not account_balance_current(inventory,scope,identity,writer_term,clock,conn=conn,gateway=g)):
            return False
        fresh_at=datetime.fromisoformat(proof["observed"])
        if not fresh_at<=event.source_at<=event.observed_at<=clock()<=deadline:
            return False
        if scope.market=="KR" and native.event_digest!=encode(claim.item)[1]:
            return False
    except (ValueError,TypeError,AttributeError,KeyError,OverflowError):
        return False
    inbox=request.inbox;events=inbox.events;outcomes=request.outcomes
    lane_key=inbox.key(scope,claim.lane);payload,digest=encode(claim.item)
    lane=conn.execute(sa.select(inbox.lanes).where(inbox.lanes.c.key==lane_key)).mappings().one_or_none()
    row=conn.execute(sa.select(events).where(events.c.identity==claim.identity)).mappings().one_or_none()
    if (lane is None or lane["term"]!=claim.term or row is None
            or row["lane_key"]!=lane_key or row["state"]!="CLAIMED" or row["term"]!=claim.term
            or not isinstance(claim.token,str) or not claim.token or row["token"]!=claim.token or row["symbol"]!=symbol
            or row["payload"]!=payload or row["digest"]!=digest):
        return False
    if conn.execute(sa.select(outcomes.c.identity).where(outcomes.c.identity==claim.identity)).first():
        return False
    def one(table,column,value):
        return conn.execute(sa.select(table).where(column==value)).mappings().one_or_none()
    p=one(g.local_no_send,g.local_no_send.c.attempt_id,prior)
    r=one(g.reservations,g.reservations.c.attempt_id,prior)
    t=one(g.attempts,g.attempts.c.attempt_id,prior)
    j=one(g.dispatch_journal,g.dispatch_journal.c.attempt_id,prior)
    a=one(g.actions,g.actions.c.action_key,identity.action_key)
    old=one(outcomes,outcomes.c.attempt_id,prior)
    def valid_snapshot(value):
        prefix="account-balance-"
        return (isinstance(value,str) and value.startswith(prefix)
                and len(value)==len(prefix)+32 and all(c in "abcdef0123456789" for c in value[len(prefix):]))
    physical=dict(market=scope.market,account=identity.account_id,symbol=symbol)
    # KR can also prove a local CREATED attempt never armed.  That primitive
    # records no-send only under account lock with no dispatch journal or
    # external evidence. Do not treat mere journal absence as proof.
    unarmed=(scope.market=="KR" and p is not None and j is None
        and p["reason"]=="KR_PB1_SELL_PRETRADE_DENIED")
    if (any(x is None for x in (p,r,t,a,old)) or (j is None and not unarmed)
            or (is_tp and not unarmed)
            or any(p[k]!=v for k,v in physical.items())
            or any(r[k]!=v for k,v in physical.items())
            or p["epoch"]!=scope.epoch or p["lifecycle"]!=identity.lifecycle_id
            or p["trade_date"]!=scope.trading_date or p["action_key"]!=identity.action_key
            or (not unarmed and p["reason"]!="BALANCE_PRE_TRANSPORT_DENIED") or p["broker_submit"] is not False
            or p["order_http_attempted"] is not False or p["requested"]!=qty
            or p["writer_term"]!=writer_term or p["client_key"]==client_key
            or any(r[k]!=p[k] for k in ("action_key","requested","writer_term","client_key"))
            or r["terminal"] is not True or r["filled"]!=0 or r["native_economics_mode"] is not None
            or t["attempt_no"]!=1 or t["action_key"]!=identity.action_key
            or t["attempt_state"]!="ABANDONED_PRE_SUBMIT" or t["authoritative"] is not True
            or t["requested_qty"]!=qty or t["client_order_key"]!=p["client_key"]
            or t["cumulative_filled_qty"] is not None
            or not valid_snapshot(inventory["snapshot_id"])
            or (not unarmed and (j["status"]!="PROVEN_NO_TRANSPORT_BALANCE" or j["writer_term"]!=writer_term
                or j["action_key"]!=identity.action_key or j["snapshot_id"]==inventory["snapshot_id"]
                or not valid_snapshot(j["snapshot_id"])
                or len(j["token_digest"])!=64 or any(c not in "abcdef0123456789" for c in j["token_digest"])))
            or any(a[k]!=v for k,v in dict(env=identity.env,market=scope.market,
                    account_id=identity.account_id,trading_epoch_id=scope.epoch,trade_date=scope.trading_date,
                    strategy_owner=identity.strategy_owner,lifecycle_id=identity.lifecycle_id,
                    action=identity.action,action_instance=None).items())
            or a["action_state"]!="OPEN" or a["active_attempt_id"] is not None
            or a["cumulative_filled_qty"]!=0 or a["remaining_target_qty"]!=qty
            or a["target_qty"]!=qty or a["filled_qty_before_attempt"]!=0
            or old["action_key"]!=identity.action_key or old["qty"]!=qty
            or old["client_key"]!=p["client_key"] or old["identity"]==claim.identity):
        return False
    if conn.execute(sa.select(g.attempts.c.attempt_id).where(
            g.attempts.c.action_key==identity.action_key,g.attempts.c.attempt_id!=prior).limit(1)).first():
        return False
    # The new caller key cannot alias an existing attempt, including BUYs
    # or another strategy owner in this physical account.
    ak=g.actions;at=g.attempts
    if conn.execute(sa.select(at.c.attempt_id).select_from(at.join(ak,at.c.action_key==ak.c.action_key)).where(
            ak.c.env==identity.env,ak.c.market==scope.market,ak.c.account_id==identity.account_id,
            at.c.client_order_key==client_key).limit(1)).first():
        return False
    if one(at,at.c.attempt_id,attempt_id) is not None:
        return False
    prior_event=one(events,events.c.identity,old["identity"])
    if (prior_event is None or prior_event["state"]!="DONE" or prior_event["lane_key"]!=lane_key
            or prior_event["symbol"]!=symbol or prior_event["digest"]!=old["digest"]):
        return False
    try:
        old_item=decode(prior_event["payload"],prior_event["digest"])
        old_e=old_item.event
        if (event_identity(old_item)!=old["identity"] or old_item.lane is not Lane.PB1_PROTECTION
                or old_item.quote is None or old_e.scope!=scope or old_e.symbol!=symbol
                or old_e.kind is not EventKind.QUOTE
                or not (old_e.observed_at<fresh_at and old_e.source_at<event.source_at)):
            return False
        if scope.market=="KR":
            old_proof=old["native_kr_proof"]
            if (not isinstance(old_proof,dict) or kr_proof_digest(old_proof)!=old["native_kr_proof_digest"]
                    or old_proof.get("reason")!=("EXIT_HARD_STOP" if not is_tp else native.reason)
                    or old_proof.get("stage")!=("FULL_EXIT" if not is_tp else native.stage)
                    or old_proof.get("action_key")!=identity.action_key or old_proof.get("cycle")!=identity.lifecycle_id
                    or old_proof.get("symbol")!=symbol or old_proof.get("qty")!=qty
                    or old_proof.get("holding")!=(qty if not is_tp else native.holding)
                    or old_proof.get("orderable")!=(qty if not is_tp else native.orderable)
                    or old_proof.get("native_lifecycle")!=native.native_lifecycle_id
                    or old_proof.get("portfolio_epoch")!=native.portfolio_epoch_id
                    or old_proof.get("event_id")!=old["identity"] or old_proof.get("event_digest")!=old["digest"]
                    or old_proof.get("contract_sha")!=(None if not is_tp else native.contract_sha)
                    or old_proof.get("stage_ledger_digest")!=(None if not is_tp else native.stage_ledger_digest)
                    or (is_tp and old_proof.get("order_type")!=native.order_type)):
                return False
            if unarmed:
                from .local_no_send import pretrade_no_send_conflict
                if pretrade_no_send_conflict(conn,g,identity=identity,attempt_id=prior,client_key=p["client_key"]):
                    return False
            else:
                from .kr_ack_evidence import KRSubmitIntent
                intent=j["kr_native_intent"]
                if (not isinstance(intent,dict) or not
                        old_e.observed_at<=datetime.fromisoformat(intent["submitted_at"])<fresh_at
                        or KRSubmitIntent(native.portfolio_epoch_id,old_proof["order_type"],
                            datetime.fromisoformat(intent["submitted_at"])).freeze(identity=identity,
                            symbol=symbol,attempt_id=prior,client_key=p["client_key"],requested_qty=qty)!=intent):
                    return False
        elif j["kr_native_intent"] is not None:
            return False
    except (ValueError,TypeError,AttributeError,KeyError,OverflowError):
        return False
    if conn.execute(sa.select(g.binding.c.owner,g.binding.c.lifecycle).where(
            g._where(g.binding,{**physical,"epoch":scope.epoch}))).all()!=[(identity.strategy_owner,identity.lifecycle_id)]:
        return False
    for table in (g.ack_bindings,g.receipts,g.cancel_proofs):
        if conn.execute(sa.select(table.c.attempt_id).where(table.c.attempt_id==prior).limit(1)).first():
            return False
    if conn.execute(sa.select(g.ack_bindings.c.attempt_id).where(
            g.ack_bindings.c.market==scope.market,g.ack_bindings.c.account==identity.account_id,
            g.ack_bindings.c.client_key==p["client_key"]).limit(1)).first():
        return False
    from trader.settlement.schema import applications,evidence
    for table in (applications,evidence):
        if conn.execute(sa.select(table.c.settlement_key).where(
                table.c.env==identity.env,table.c.market==scope.market,
                table.c.account_scope==identity.account_id,table.c.client_order_key==p["client_key"]).limit(1)).first():
            return False
    buy=g.metadata.tables.get("cc_v4_iso_buy_cash_reservation")
    if buy is None or conn.execute(sa.select(buy.c.attempt_id).where(
            g._where(buy,physical),buy.c.terminal.is_(False)).limit(1)).first():
        return False
    return True
