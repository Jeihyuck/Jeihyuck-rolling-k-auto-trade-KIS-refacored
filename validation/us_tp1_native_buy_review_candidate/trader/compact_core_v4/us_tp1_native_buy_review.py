"""Validation-only typed US TP1 candidate enrollment at original new BUY.

This is a prospective, explicit fixture plan, not a production policy producer.
It verifies the original native advisory evidence preimage and current bound
native quote. Historical audit never upgrades a receipt proxy or grants fresh
authority. The shared atomic enrollment/cash/outcome/receipt transaction is
owned by the common validation fixture, not this module.
"""
from dataclasses import dataclass
from datetime import timedelta
from decimal import Decimal
from hashlib import sha256
import json,re
from trader.us.entry_exit_contract import verify_us_entry_exit_contract
from trader.compact_core_v4.decision_events import ClockSource,EventKind,Lane
from trader.compact_core_v4.decision_payload import encode,event_identity,_dump,_event
from trader.compact_core_v4.durable_decision_inbox import DurableDecisionClaim
from trader.compact_core_v4.native_quote_generation_fence import NativeQuoteGenerationFence
from trader.compact_core_v4.shared_quotes import QuoteSnapshot
from trader.compact_core_v4.us_entry_advisory import evaluate_us_entry_advisory
from trader.compact_core_v4.ws_owner import ScopedWSOwner,WSOwner
from trader.execution_state import SemanticActionIdentity
from .us_tp1_policy_review import ReviewScope,freeze_new_cycle_review,verify_review

VERSION="US_PROSPECTIVE_TP1_NATIVE_BUY_FIXTURE_V1"
STYLE={"ENTRY_PULLBACK":"entry_pullback","ENTRY_MOMENTUM":"entry_momentum"}
MODES={"BASELINE":"BASELINE","FULL":"US_FULL","SELECTIVE":"US_SELECTIVE"}
def _hash(s):return sha256(s.encode()).hexdigest()
def _digest(s):return type(s) is str and re.fullmatch("[0-9a-f]{64}",s) is not None
def _id(s):return type(s) is str and bool(s) and s==s.strip() and s.upper() not in ("NONE","NULL","UNKNOWN","NA")
def _check(c,msg):
    if not c:raise ValueError("US_TP1_FIXTURE:"+msg)

@dataclass(frozen=True)
class ProspectiveUSReviewPlan:
    scope:ReviewScope
    portfolio_epoch_id:str
    portfolio_definition_digest:str
    base_body:str
    expected_base_sha:str
    mode:str
    giveback_enabled:bool
    enrollment_provenance:str="EXPLICIT_NEW_FIXTURE_V4"
    def contract(self):
        _check(type(self.scope) is ReviewScope and self.scope.valid() and _id(self.portfolio_epoch_id)
               and _digest(self.portfolio_definition_digest) and self.enrollment_provenance=="EXPLICIT_NEW_FIXTURE_V4"
               and self.mode in MODES and type(self.giveback_enabled) is bool
               and _digest(self.expected_base_sha),"prospective plan")
        base=json.loads(self.base_body)
        _check(type(base) is dict and _dump(base)==self.base_body and verify_us_entry_exit_contract(base)
               and base.get("sha256")==self.expected_base_sha,"original signed contract")
        review=freeze_new_cycle_review(base_contract=base,scope=self.scope,
              new_position_action="NEW_POSITION_BUY",mode=self.mode,giveback_enabled=self.giveback_enabled)
        return base,review

def _native_context(plan,ident,symbol,item,bar_event_id,ctx,native,owner):
    base,review=plan.contract()
    _check(type(ident) is SemanticActionIdentity
        and ident.env=="practice" and ident.market=="US" and ident.strategy_owner=="US_STANDARD"
        and ident.action=="ENTRY" and ident.action_instance is None
        and item.lane is Lane.ENTRY and item.event.kind is EventKind.MINUTE_COMPLETED
        and item.event.clock_source is ClockSource.NATIVE_EXCHANGE
        and item.event.symbol==symbol==plan.scope.symbol
        and item.event.scope.market=="US" and item.event.scope.epoch==ident.trading_epoch_id==plan.scope.epoch
        and _hash(item.event.scope.account)==ident.account_id==plan.scope.account
        and ident.lifecycle_id==plan.scope.cycle and item.event.scope.trading_date==ident.trade_date
        and event_identity(item)==bar_event_id and item.bar is not None
        and native.get("identity")==ident and type(native.get("qty")) is int and native["qty"]>0
        and native.get("_kr_buy_proof") is None
        and native.get("_tqqq_buy") is None,"owner cycle original ENTRY scope")
    quote,style,now=ctx["quote"],ctx["style"],ctx["now"];age=ctx["max_quote_age"]
    normalized=STYLE.get(style)
    _check(type(quote) is QuoteSnapshot and type(owner) is WSOwner and quote.event.scope==item.event.scope==owner.scope
        and quote.event.source_id==owner.source_id=="US_WS_COLLECTOR" and quote.event.generation==owner.generation
        and quote.event.kind is EventKind.QUOTE and quote.event.clock_source is ClockSource.NATIVE_EXCHANGE
        and quote.event.symbol==symbol and quote.event.source_at<=quote.event.observed_at<=now
        and type(age) is timedelta and timedelta(0)<age<=timedelta(seconds=15)
        and now-quote.event.source_at<=age and now-quote.event.observed_at<=age
        and item.event.observed_at<=now and quote.bid is not None and quote.ask is not None
        and 0<quote.bid<=quote.ask and quote.last>0 and ctx["verified_quote_owner"] is True
        and normalized is not None,"native exchange quote and exact style")
    _check(base.get("entry_strategy_detail",{}).get("selected_style")==normalized
        and base.get("entry_provenance",{}).get("entry_style_selected")==normalized,
        "original signed entry style")
    d=evaluate_us_entry_advisory(item,quote=quote,now=now,style=style,
              prep=ctx["prep"],thresholds=ctx["thresholds"],
              verified_quote_owner=ctx["verified_quote_owner"],max_quote_age=age)
    _,bar_digest=encode(item)
    proof=_dump(["US_NATIVE_TIMING_V1",bar_digest,_event(quote.event),
          str(quote.last),str(quote.bid),str(quote.ask),now.isoformat(),
          style,ctx["prep"],ctx["thresholds"],str(age),ctx["policy_witness"],d])
    evidence=_hash(proof)
    _check(d.get("state")=="READY" and d.get("broker_authorized") is False
        and _digest(native.get("_native_evidence")) and native["_native_evidence"]==evidence
        and ctx.get("native_preimage")==proof,
        "original timing preimage")
    _check(verify_review(review,base_contract=base,scope=plan.scope) is not None,"review contract")
    obs=_dump([_event(quote.event),str(quote.last),str(quote.bid),str(quote.ask)])
    envelope=dict(version=VERSION,fixture_only=True,scope=plan.scope.payload(),
          portfolio_epoch_id=plan.portfolio_epoch_id,portfolio_definition_digest=plan.portfolio_definition_digest,
          provenance=plan.enrollment_provenance,legacy_sha=plan.expected_base_sha,candidate_sha=review.digest,candidate_body=review.body,
          native_owner_digest=_hash(_dump([owner.owner_id,owner.generation,owner.term,owner.source_id])),
          native_quote_digest=_hash(obs),native_evidence=evidence,bar_event_id=bar_event_id,
          bar_event_digest=bar_digest,decision_at=now.isoformat(),entry_style=style,
          normalized_style=normalized,action_key=ident.action_key,attempt_id=native["attempt_id"],
          client_order_key=native["client_order_key"],qty=native["qty"])
    return dict(candidate_payload=json.loads(review.body),candidate_sha=review.digest,base_payload=base,legacy_sha=plan.expected_base_sha,
        mode=MODES[plan.mode],entry_style=style,normalized_style=normalized,buy_event_digest=bar_digest,
        buy_event_at=now.isoformat(),candidate_lifecycle_id=plan.scope.lifecycle,
        candidate_portfolio_epoch_id=plan.portfolio_epoch_id,lifecycle_provenance=plan.enrollment_provenance,
        market_envelope_json=_dump(envelope),market_envelope_sha=_hash(_dump(envelope)))

def build_adapter(plan,*,fence,gate,owner,ident,symbol,claim,ctx,native):
    """At the original handoff boundary, prior to common cash reservation."""
    _check(type(plan) is ProspectiveUSReviewPlan and type(fence) is NativeQuoteGenerationFence
           and type(gate) is ScopedWSOwner,"bound native source fixture")
    _check(type(claim) is DurableDecisionClaim and claim.scope==claim.item.event.scope and claim.lane is Lane.ENTRY
        and native.get("verified_entry_authorized") is True and native.get("verified_fresh_cash") is True
        and native.get("currency")=="USD","original current claim")
    result=_native_context(plan,ident,symbol,claim.item,claim.identity,ctx,native,owner)
    observed=fence.read_bound_observation(gate,owner,symbol,now=ctx["now"],
         max_source_age=ctx["max_quote_age"],max_observed_age=ctx["max_quote_age"],
         require_two_sided=True,require_exchange_clock=True)
    _check(observed==ctx["quote"],"exact current bound observation")
    return result

def verify_adapter(saved,plan,*,owner,ident,symbol,claim,ctx,native):
    """Historical audit uses exact retained original facts; never order authority."""
    try:return type(claim) is DurableDecisionClaim and type(saved) is dict and _dump(saved)==_dump(_native_context(plan,ident,symbol,claim.item,claim.identity,ctx,native,owner))
    except (ValueError,KeyError,TypeError,ArithmeticError,AttributeError):return False


def verify_historical_adapter(saved,plan,*,owner,ctx):
    """Common bridge's original DONE bar/receipt projection; no live claim token."""
    try:
        _check(ctx.order_authorized is False and ctx.bar_event_digest==encode(ctx.item)[1]
            and ctx.native_kr_buy_proof is None,"original historical context")
        native=dict(identity=ctx.identity,qty=ctx.requested_qty,attempt_id=ctx.attempt_id,
            client_order_key=ctx.client_key,_native_evidence=ctx.native_evidence)
        expected=_native_context(plan,ctx.identity,ctx.symbol,ctx.item,ctx.bar_event_id,
                                     ctx.original_context,native,owner)
        return type(saved) is dict and _dump(saved)==_dump(expected)
    except (ValueError,KeyError,TypeError,ArithmeticError,AttributeError):return False
