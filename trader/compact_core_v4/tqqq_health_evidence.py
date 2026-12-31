"""Read-only dedicated TQQQ decision-health evidence, never order authority."""
from copy import deepcopy
from dataclasses import asdict
from datetime import date,datetime,timedelta
from hashlib import sha256
from math import isfinite
import sqlalchemy as sa

from trader.execution_state import SemanticActionIdentity
from .decision_events import Lane,ClockSource
from .decision_payload import encode,_scope,_dump
from .tqqq_native_buy import _canonical,witness_digest,defensive_micro_budget_valid,_micros
from .native_quote_generation_fence import NativeQuoteGenerationFence
from .tqqq_protection import evaluate_tqqq_protection

HOLD_KIND="US_TQQQ_HOLD_HEALTH_V1"
HOLD_REASONS={
    ("WAIT","price_above_buy_premium"):"US_TQQQ_PROTECTION_PRICE_WAIT",
    ("BLOCK","tqqq_effective_regime_entry_block"):"US_TQQQ_PROTECTION_ENTRY_BLOCK",
}
JOINT_REASON="US_TQQQ_NATIVE_PRICE_WAIT_BOTH"


def _digest(body):return sha256(_dump(body).encode()).hexdigest()


def _native_event(claim):
    e=claim.item.event
    return (claim.lane is Lane.INFINITE_PROTECTION and claim.scope.market=="US"
            and e.scope==claim.scope and e.symbol=="TQQQ" and e.source_id=="US_WS_COLLECTOR"
            and e.clock_source is ClockSource.NATIVE_EXCHANGE and claim.item.quote.has_two_sided_quote)


def prepare_hold_health(claim,*,native,state,position,decision,reason,buy_witness=None):
    """Freeze the exact evaluated inputs before the account writer is held."""
    try:
        original=deepcopy(native);normalized=deepcopy(state)
        frozen=original|{"state":normalized}
        if (not _native_event(claim) or frozen["position"]!=position
                or evaluate_tqqq_protection(claim.item,scope=claim.scope,**frozen)!=decision
                or type(decision.native_qty) is not int or decision.native_qty!=0
                or type(decision.advisory_sell_qty) is not int or decision.advisory_sell_qty!=0):return None
        action=decision.native_action.value
        expected=HOLD_REASONS.get((action,decision.native_reason))
        if buy_witness is not None:
            if expected!="US_TQQQ_PROTECTION_PRICE_WAIT" or witness_digest(buy_witness)!=buy_witness.native_source_digest:return None
            expected=JOINT_REASON
        if not expected or expected!=reason:return None
        policy=dict(frozen)
        for name in ("state","position","config"):policy[name]=asdict(policy[name])
        policy["original_state"]=asdict(original["state"])
        return original,normalized,_digest(_canonical(policy)),action,decision.native_reason
    except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):return None


def build_hold_health(runtime,claim,*,seed,native,state,position,prior,decision,holding,reason,
                      writer_term,max_quote_age,buy_witness=None):
    """Seal locked custody and original no-order result; never authorize.

    Expensive pure source snapshot and parity evaluation were outside the
    writer lock. Recheck exact caller inputs before using that proof. Any
    inability to seal simply leaves prior disposition diagnostically unknown.
    """
    try:
        if seed is None:return {}
        original,normalized,policy_digest,action,native_reason=seed
        event=claim.item.event;now=runtime._protection_gate.clock()
        if (native!=original or state!=normalized or original["position"]!=position
                or decision.native_action.value!=action or decision.native_reason!=native_reason
                or not _native_event(claim) or not runtime._native_quote_fence.current(event)
                or not event.source_at<=event.observed_at<=now
                or now-event.source_at>max_quote_age or now-event.observed_at>max_quote_age):return {}
        # Prior stage digest identifies the historical proof checked by the
        # existing locked path. It is not a new stage or balance assertion.
        body=dict(kind=HOLD_KIND,event_id=claim.identity,event_digest=encode(claim.item)[1],
            account=sha256(claim.scope.account.encode()).hexdigest(),epoch=claim.scope.epoch,date=claim.scope.trading_date.isoformat(),
            symbol="TQQQ",clock_source=event.clock_source.value,source_at=event.source_at.isoformat(),
            observed_at=event.observed_at.isoformat(),completed_at=now.isoformat(),max_age_s=max_quote_age.total_seconds(),
            writer_term=writer_term,lane_term=claim.term,cycle=normalized.cycle_id,
            snapshot=holding["snapshot_id"],revision=holding["revision"],holding=holding["holding"],orderable=holding["orderable"],
            prior_status=prior.status,prior_digest=prior.digest,prior_residual=prior.residual,
            native_action=action,native_reason=native_reason,native_qty=0,advisory_sell_qty=0,
            policy_digest=policy_digest,joint_buy_witness=None if buy_witness is None else buy_witness.native_source_digest,
            reason=reason)
        return dict(coverage_proof=body,coverage_digest=_digest(body))
    except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):return {}


def _sha(value):
    return isinstance(value,str) and len(value)==64 and all(c in "0123456789abcdef" for c in value)


def _is_hold(body,stored,claim,term,reason,digest):
    event=claim.item.event
    try:
        if (not isinstance(body,dict) or _digest(body)!=stored or body["kind"]!=HOLD_KIND
                or body["event_id"]!=claim.identity or body["event_digest"]!=digest
                or body["account"]!=sha256(claim.scope.account.encode()).hexdigest()
                or body["epoch"]!=claim.scope.epoch or body["date"]!=claim.scope.trading_date.isoformat()
                or body["symbol"]!="TQQQ" or body["clock_source"]!=event.clock_source.value
                or body["source_at"]!=event.source_at.isoformat() or body["observed_at"]!=event.observed_at.isoformat()
                or body["writer_term"]!=term or body["lane_term"]!=claim.term or body["reason"]!=reason
                or type(body["native_qty"]) is not int or body["native_qty"]!=0
                or type(body["advisory_sell_qty"]) is not int or body["advisory_sell_qty"]!=0
                or not _sha(body["policy_digest"]) or not isinstance(body["cycle"],str) or not body["cycle"]
                or not isinstance(body["snapshot"],str) or not body["snapshot"]
                or type(body["revision"]) is not int or body["revision"]<0
                or type(body["holding"]) is not int or body["holding"]<=0
                or type(body["orderable"]) is not int or body["holding"]!=body["orderable"]
                or type(body["writer_term"]) is not int or type(body["lane_term"]) is not int
                or type(body["prior_residual"]) is not int
                or type(body["max_age_s"]) not in (int,float) or not isfinite(body["max_age_s"]) or body["max_age_s"]<=0):return False
        expected=HOLD_REASONS.get((body["native_action"],body["native_reason"]))
        if reason==JOINT_REASON:
            if expected!="US_TQQQ_PROTECTION_PRICE_WAIT" or not _sha(body["joint_buy_witness"]):return False
        elif expected!=reason or body["joint_buy_witness"] is not None:return False
        if body["prior_status"]=="TQQQ_FIRST_EXIT_ABSENT":
            if body["prior_digest"] is not None or body["prior_residual"]!=0:return False
        elif (body["prior_status"]!="TQQQ_FIRST_EXIT_VERIFIED" or not _sha(body["prior_digest"])
                or body["prior_residual"]!=body["holding"]):return False
        at=datetime.fromisoformat(body["completed_at"]);age=timedelta(seconds=body["max_age_s"])
        return (age>timedelta(0) and event.source_at<=event.observed_at<=at
                and at-event.source_at<=age and at-event.observed_at<=age)
    except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):return False


def _is_buy(row,claim,term,digest):
    """Historical exact reservation evidence, never final order/fill proof."""
    try:
        proof=row["buy_proof"];data=proof["data"];actual=_digest(data)
        i=dict(data["identity"]);i["trade_date"]=date.fromisoformat(i["trade_date"])
        ident=SemanticActionIdentity(**i)
        return (proof["kind"]=="TQQQ_NATIVE_BUY_V1" and proof["digest"]==actual==row["buy_evidence"]
                and data["scope"]==_scope(claim.scope) and data["symbol"]=="TQQQ"
                and data["event_id"]==claim.identity and data["event_digest"]==digest==row["buy_digest"]
                and data["quote_deadline"]==row["buy_deadline"]
                and datetime.fromisoformat(data["quote_deadline"])>=claim.item.event.observed_at
                and row["buy_deadline_digest"]==NativeQuoteGenerationFence.deadline_digest(claim.identity,digest,ident.action_key,row["buy_attempt"],row["buy_deadline"])
                and _sha(data["witness_digest"]) and ident.env=="practice" and ident.market=="US"
                and ident.account_id==sha256(claim.scope.account.encode()).hexdigest()
                and ident.trading_epoch_id==claim.scope.epoch and ident.strategy_owner=="TQQQ_INFINITE"
                and ident.action=="TQQQ_INFINITE_BUY" and ident.trade_date==claim.scope.trading_date
                and ident.action_instance==claim.scope.trading_date.isoformat()
                and ident.action_key==row["buy_action"]==row["reserve_action"]
                and row["buy_attempt"]==row["reserve_attempt"]==row["attempt_id"] and row["buy_attempt"] is not None
                and row["attempt_action"]==row["action_id"]==ident.action_key
                and row["attempt_client"]==row["reserve_client"] and row["attempt_qty"]==data["qty"]
                and type(row["attempt_no"]) is int and row["attempt_no"]>0
                and row["action_env"]==ident.env and row["action_market"]==ident.market and row["action_account"]==ident.account_id
                and row["action_epoch"]==ident.trading_epoch_id and row["action_owner"]==ident.strategy_owner
                and row["action_cycle"]==ident.lifecycle_id and row["action_kind"]==ident.action
                and row["action_instance"]==ident.action_instance and row["action_date"]==ident.trade_date
                and row["action_target"]==data["qty"]
                and row["buy_client"]==row["reserve_client"]==f"TQQQ_INF_V3:{ident.lifecycle_id}:{claim.scope.trading_date.isoformat()}:BUY"
                and row["reserve_market"]=="US" and row["reserve_account"]==ident.account_id
                and row["reserve_symbol"]=="TQQQ" and row["reserve_epoch"]==claim.scope.epoch and row["reserve_term"]==term
                and row["reserve_date"]==claim.scope.trading_date
                and row["buy_currency"]==row["reserve_currency"]=="USD"
                and type(data["qty"]) is int and data["qty"]>0 and data["qty"]==row["buy_qty"]==row["reserve_qty"]
                and data["price_micros"]==row["buy_price"]==row["reserve_price"]
                and data["price_micros"] in {_micros(p,"USD") for p in (claim.item.quote.last,claim.item.quote.bid,claim.item.quote.ask) if p is not None}
                and data["fee_micros"]==row["buy_fee"]==row["reserve_fee"]
                and row["reserve_amount"]==data["qty"]*data["price_micros"]+data["fee_micros"]
                and data["daily_committed_micros"]+data["qty"]*data["price_micros"]<=data["daily_cap_micros"]
                and data["cycle_committed_micros"]+data["qty"]*data["price_micros"]<=data["cycle_cap_micros"]
                and row["reserve_amount"]<=data["available_micros"] and defensive_micro_budget_valid(data))
    except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):return False


def dedicated_completion(runtime,claim,term):
    """Exact read-only evidence for dedicated HOLD/BUY, SELL stays old path."""
    if not _native_event(claim):return None
    inbox=runtime._inbox;e=inbox.events;b=runtime._buy.outcomes;s=runtime._sell.outcomes
    g=runtime._gateway;r=runtime._cash_gate.reserved;a=g.actions;t=g.attempts;sr=g.reservations;payload,digest=encode(claim.item)
    with inbox.engine.connect() as db:
        row=db.execute(sa.select(e.c.state,e.c.no_order_reason,e.c.coverage_proof,e.c.coverage_digest,
            s.c.identity.label("sell_event"),b.c.identity.label("buy_event"),
            s.c.digest.label("sell_digest"),s.c.action_key.label("sell_action"),s.c.qty.label("sell_qty"),
            s.c.attempt_id.label("sell_attempt"),s.c.client_key.label("sell_client"),
            sr.c.attempt_id.label("sell_res_attempt"),sr.c.action_key.label("sell_res_action"),sr.c.requested.label("sell_res_qty"),
            sr.c.client_key.label("sell_res_client"),sr.c.market.label("sell_res_market"),sr.c.account.label("sell_res_account"),
            sr.c.symbol.label("sell_res_symbol"),sr.c.writer_term.label("sell_res_term"),
            t.c.attempt_id.label("attempt_id"),t.c.action_key.label("attempt_action"),t.c.client_order_key.label("attempt_client"),
            t.c.requested_qty.label("attempt_qty"),t.c.attempt_no.label("attempt_no"),
            a.c.action_key.label("action_id"),a.c.env.label("action_env"),a.c.market.label("action_market"),a.c.account_id.label("action_account"),
            a.c.trading_epoch_id.label("action_epoch"),a.c.strategy_owner.label("action_owner"),a.c.lifecycle_id.label("action_cycle"),
            a.c.action.label("action_kind"),a.c.action_instance.label("action_instance"),a.c.trade_date.label("action_date"),a.c.target_qty.label("action_target"),
            b.c.digest.label("buy_digest"),b.c.native_evidence.label("buy_evidence"),b.c.action_key.label("buy_action"),
            b.c.native_quote_deadline.label("buy_deadline"),b.c.native_quote_deadline_digest.label("buy_deadline_digest"),
            b.c.attempt_id.label("buy_attempt"),b.c.client_key.label("buy_client"),b.c.qty.label("buy_qty"),
            b.c.price_micros.label("buy_price"),b.c.fee_micros.label("buy_fee"),b.c.currency.label("buy_currency"),
            r.c.native_tqqq_buy_proof.label("buy_proof"),r.c.attempt_id.label("reserve_attempt"),r.c.action_key.label("reserve_action"),
            r.c.client_key.label("reserve_client"),r.c.market.label("reserve_market"),r.c.account.label("reserve_account"),
            r.c.symbol.label("reserve_symbol"),r.c.epoch.label("reserve_epoch"),r.c.writer_term.label("reserve_term"),
            r.c.infinite_trade_date.label("reserve_date"),r.c.qty.label("reserve_qty"),r.c.price_micros.label("reserve_price"),
            r.c.fee_micros.label("reserve_fee"),r.c.currency.label("reserve_currency"),r.c.reserved_micros.label("reserve_amount")
            ).select_from(e.outerjoin(b,b.c.identity==e.c.identity).outerjoin(r,r.c.attempt_id==b.c.attempt_id)
                .outerjoin(t,t.c.attempt_id==r.c.attempt_id).outerjoin(a,a.c.action_key==t.c.action_key)
                .outerjoin(s,s.c.identity==e.c.identity).outerjoin(sr,sr.c.attempt_id==s.c.attempt_id)).where(e.c.identity==claim.identity,e.c.lane_key==inbox.key(claim.scope,claim.lane),
                  e.c.symbol=="TQQQ",e.c.digest==digest,e.c.payload==payload)).mappings().one_or_none()
    if row is None:return "EXACT_EVENT_UNPROVEN"
    if row["state"]=="NO_ORDER":
        if row["buy_event"] is None and row["sell_event"] is None and _is_hold(row["coverage_proof"],row["coverage_digest"],claim,term,row["no_order_reason"],digest):
            return "CANONICAL_DEDICATED_HOLD_RECORDED"
        return "DEDICATED_NO_ORDER_HEALTH_UNVERIFIED"
    if row["state"]=="DONE" and row["buy_event"] is not None:
        if row["sell_event"] is None and _is_buy(row,claim,term,digest):return "EXACT_DEDICATED_BUY_RESERVATION_LINK"
        return "DEDICATED_BUY_OR_OTHER_HEALTH_UNVERIFIED"
    if row["state"]=="DONE":
        # Preserve exact old SELL diagnostic in this same read, with no
        # second SQL roundtrip on the native dedicated SELL path.
        if (row["sell_event"] is not None and row["sell_digest"]==digest and row["sell_res_attempt"] is not None
                and row["sell_attempt"]==row["sell_res_attempt"] and row["sell_client"]==row["sell_res_client"]
                and row["sell_action"]==row["sell_res_action"] and row["sell_qty"]==row["sell_res_qty"]
                and row["sell_res_market"]=="US" and row["sell_res_account"]==sha256(claim.scope.account.encode()).hexdigest()
                and row["sell_res_symbol"]=="TQQQ" and row["sell_res_term"]==term):
            return "EXACT_SELL_RESERVATION_LINK"
        return "DEDICATED_BUY_OR_OTHER_HEALTH_UNVERIFIED"
    return "CLAIM_UNRESOLVED"
