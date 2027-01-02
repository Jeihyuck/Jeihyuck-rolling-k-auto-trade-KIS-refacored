"""Validation-only typed KR selective TP1 bridge for the common BUY probe.

This module owns no tables, transaction, production contract enrollment or
route authority. Invoke only inside the common isolated experiment on the
original prospective BUY evaluator/handoff context. The common writer must
prove original claim uniqueness and atomic enrollment; later readers must use
original retained evidence, not a new current holding/quote or a backfill.
"""
from datetime import datetime, timedelta
from decimal import Decimal
from hashlib import sha256
from typing import Mapping
from zoneinfo import ZoneInfo
import json

from trader.execution_state import SemanticActionIdentity
from trader.kr.us_standard_profit_parity import verified_contract
from trader.compact_core_v4.buy_cash_gate import _micros
from trader.compact_core_v4.decision_events import Lane, EventKind, ClockSource
from trader.compact_core_v4.decision_inputs import BoundDecisionInput
from trader.compact_core_v4.decision_payload import encode,event_identity,_dump as native_dump,_event as native_event
from trader.compact_core_v4.durable_decision_inbox import DurableDecisionClaim
from trader.compact_core_v4.kr_ack_evidence import KRBuyOrderWitness,_digest as kr_digest
from trader.compact_core_v4.shared_quotes import QuoteSnapshot
from trader.compact_core_v4.kr_selective_tp1_review import (
    KRSelectiveTP1Review, freeze_new_kr_selective_tp1_review, STYLES,
)


def _dump(value):
    return json.dumps(value,sort_keys=True,separators=(",",":"),ensure_ascii=False,allow_nan=False)


def _sha(text):
    return sha256(text.encode("utf-8")).hexdigest()


def _is_sha(value):
    return type(value) is str and len(value)==64 and all(c in "0123456789abcdef" for c in value)


def _clock(value):
    return isinstance(value,datetime) and value.tzinfo is not None and value.utcoffset() is not None


def _identity(ident):
    return dict(env=ident.env,market=ident.market,account_sha256=ident.account_id,
        trading_epoch_id=ident.trading_epoch_id,strategy_owner=ident.strategy_owner,cycle=ident.lifecycle_id,
        action=ident.action,action_instance=ident.action_instance,trade_date=ident.trade_date.isoformat(),
        action_key=ident.action_key)


def _unique_pairs(pairs):
    out={}
    for k,v in pairs:
        if k in out:raise ValueError("KR_TYPED_ENROLLMENT_DUPLICATE_JSON")
        out[k]=v
    return out


def _envelope_from_original(*,ident,symbol,item,bar_event_id,bar_event_digest,quote,style,
                            now,max_age,preimage,proof,base_contract):
    # Immutable original BUY context can be replayed after restart without
    # constructing a synthetic current CLAIMED token.
    if (type(ident) is not SemanticActionIdentity or not isinstance(item,BoundDecisionInput)
            or ident.env!="practice" or ident.market!="KR" or ident.strategy_owner!="PB1"
            or ident.action!="BUY_ENTRY:ENTRY" or ident.action_instance is not None
            or item.lane is not Lane.ENTRY or item.event.kind is not EventKind.MINUTE_COMPLETED
            or item.bar is None or item.event.symbol!=symbol
            or item.event.scope.market!="KR" or item.event.scope.epoch!=ident.trading_epoch_id
            or item.event.scope.trading_date!=ident.trade_date or _sha(item.event.scope.account)!=ident.account_id
            or event_identity(item)!=bar_event_id or encode(item)[1]!=bar_event_digest):
        raise ValueError("KR_TYPED_ENROLLMENT_ORIGINAL_BUY_SCOPE_UNPROVEN")
    scope=item.event.scope
    if (style not in STYLES or not isinstance(quote,QuoteSnapshot)
            or quote.event.scope!=scope or quote.event.symbol!=symbol
            or quote.event.kind is not EventKind.QUOTE or quote.event.source_id!="KR_WS_SHARED"
            or quote.event.clock_source is not ClockSource.NATIVE_EXCHANGE or not quote.has_two_sided_quote
            or not _clock(now) or now.astimezone(ZoneInfo("Asia/Seoul")).date()!=scope.trading_date
            or item.event.observed_at>now or not isinstance(max_age,timedelta) or max_age<=timedelta(0)
            or not timedelta(0)<=now-quote.event.source_at<=max_age
            or not timedelta(0)<=now-quote.event.observed_at<=max_age):
        raise ValueError("KR_TYPED_ENROLLMENT_ACTUAL_EVALUATOR_UNPROVEN")
    if (not isinstance(proof,dict) or not _is_sha(proof.get("evidence"))
            or type(preimage) is not str or not 0<len(preimage)<=2_000_000):
        raise ValueError("KR_TYPED_ENROLLMENT_NATIVE_BUY_PROOF_REQUIRED")
    pre=json.loads(preimage,object_pairs_hook=_unique_pairs)
    if (native_dump(pre)!=preimage or type(pre) is not list or len(pre)!=17 or pre[0]!="KR_NATIVE_WS_TIMING_V2"
            or pre[1]!=bar_event_digest or pre[2]!=native_event(quote.event)
            or pre[3:6]!=[str(quote.last),str(quote.bid),str(quote.ask)]
            or pre[6]!=now.isoformat() or pre[7]!=style or pre[13]!=str(max_age)
            or not isinstance(pre[15],dict) or pre[15].get("state")!="READY_SHADOW"
            or pre[15].get("not_order_authorization") is not True
            or not isinstance(pre[16],list) or _sha(preimage)!=proof["evidence"]):
        raise ValueError("KR_TYPED_ENROLLMENT_ACTUAL_EVIDENCE_PREIMAGE_CONFLICT")
    expected=KRBuyOrderWitness(proof["portfolio_epoch_id"],proof["order_type"],True).freeze(
        identity=ident,symbol=symbol,attempt_id=proof["attempt_id"],client_key=proof["client_key"],
        requested_qty=proof["requested_qty"],price_micros=_micros(quote.ask,"KRW"),
        evidence=proof["evidence"],event_id=bar_event_id,event_digest=bar_event_digest,
        cash_snapshot_id=proof["cash_snapshot_id"],custody_snapshot_id=proof["custody_snapshot_id"],
        quote_deadline=min(quote.event.source_at,quote.event.observed_at)+max_age)
    if proof!=expected:raise ValueError("KR_TYPED_ENROLLMENT_NATIVE_BUY_PROOF_CONFLICT")
    candidate=freeze_new_kr_selective_tp1_review(base=base_contract,buy_scope=scope,
        environment=ident.env,symbol=symbol,cycle=ident.lifecycle_id,entry_style=style,
        original_buy_event_digest=bar_event_digest,original_buy_event_at=now,explicitly_selected=True)
    contract_payload=candidate.payload()
    base_payload=json.loads(_dump(dict(base_contract)))
    body=dict(kind="KR_SELECTIVE_TP1_REVIEW_ENROLLMENT_V1",fixture_only=True,order_authorized=False,
        identity=_identity(ident),symbol=symbol,entry_style=style,
        candidate_payload=contract_payload,candidate_sha=candidate.sha256,
        base_payload=base_payload,legacy_sha=base_contract["sha256"],
        event_id=bar_event_id,buy_event_digest=bar_event_digest,buy_event_at=now.isoformat(),
        original_native_buy_digest=kr_digest(proof),native_evidence=proof["evidence"],
        original_buy_portfolio_epoch_id=proof["portfolio_epoch_id"],
        candidate_lifecycle_id=None,lifecycle_provenance="UNPROVEN_NATIVE_LIFECYCLE",
        quote_source_id=quote.event.source_id,quote_generation=quote.event.generation,
        quote_sequence=quote.event.sequence,quote_clock=quote.event.clock_source.value,
        quote_source_at=quote.event.source_at.isoformat(),quote_observed_at=quote.event.observed_at.isoformat(),
        quote_bid=str(quote.bid),quote_ask=str(quote.ask),quote_deadline=proof["quote_deadline"])
    envelope_json=_dump(body)
    return dict(candidate_payload=contract_payload,candidate_sha=candidate.sha256,
        base_payload=base_payload,legacy_sha=base_contract["sha256"],mode="KR_SELECTIVE",
        entry_style=style,normalized_style=style,buy_event_digest=bar_event_digest,buy_event_at=now.isoformat(),
        candidate_lifecycle_id=None,candidate_portfolio_epoch_id=proof["portfolio_epoch_id"],
        lifecycle_provenance="UNPROVEN_NATIVE_LIFECYCLE",market_envelope_json=envelope_json,
        market_envelope_sha=_sha(envelope_json),fixture_only=True,order_authorized=False)


def build_kr_policy_review_envelope(*,ident,symbol,claim,ctx,native,base_contract,explicitly_selected):
    """Freeze a typed experiment contract from the original prospective BUY.

    Common fixture still owns actual writer transaction/no-retrofit check.
    """
    if explicitly_selected is not True:return None
    if (type(claim) is not DurableDecisionClaim or claim.lane is not Lane.ENTRY
            or claim.scope!=claim.item.event.scope or event_identity(claim.item)!=claim.identity
            or not isinstance(ctx,Mapping) or not isinstance(native,Mapping)
            or native.get("identity")!=ident or native.get("currency")!="KRW"
            or native.get("verified_entry_authorized") is not True or native.get("verified_fresh_cash") is not True
            or not isinstance(native.get("limit_price"),Decimal) or native["limit_price"]!=ctx["quote"].ask
            or not _is_sha(native.get("_native_evidence"))
            or type(native.get("writer_term")) is not int or native["writer_term"]<=0):
        raise ValueError("KR_TYPED_ENROLLMENT_NEW_BUY_CONTEXT_UNPROVEN")
    proof=native.get("_kr_buy_proof")
    if (not isinstance(proof,dict) or proof.get("evidence")!=native["_native_evidence"]
            or proof.get("attempt_id")!=native["attempt_id"] or proof.get("client_key")!=native["client_order_key"]
            or proof.get("requested_qty")!=native["qty"] or proof.get("cash_snapshot_id")!=native["cash_snapshot_id"]
            or proof.get("custody_snapshot_id")!=native["custody_snapshot_id"]
            or native_dump(ctx["native_evidence_preimage"])!=ctx["native_preimage"]):
        raise ValueError("KR_TYPED_ENROLLMENT_LIVE_NATIVE_PROOF_CONFLICT")
    return _envelope_from_original(ident=ident,symbol=symbol,item=claim.item,bar_event_id=claim.identity,
        bar_event_digest=encode(claim.item)[1],quote=ctx["quote"],style=ctx["style"],now=ctx["now"],
        max_age=ctx["max_quote_age"],preimage=ctx["native_preimage"],proof=proof,base_contract=base_contract)


def verify_kr_policy_review_envelope(binding,*,ident,symbol,claim,ctx,native,base_contract):
    """Replay original prospective fixture context; equality is not authority."""
    try:
        expected=build_kr_policy_review_envelope(ident=ident,symbol=symbol,claim=claim,ctx=ctx,
                     native=native,base_contract=base_contract,explicitly_selected=True)
        return isinstance(binding,dict) and binding==expected
    except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):
        return False


def verify_kr_policy_review_envelope_from_history(binding,*,ident,symbol,item,bar_event_id,
        bar_event_digest,quote,style,decision_at,max_quote_age,native_evidence_preimage,
        native_kr_buy_proof,base_contract):
    """Exact immutable original BUY evidence, no synthetic claim or current input."""
    try:
        expected=_envelope_from_original(ident=ident,symbol=symbol,item=item,bar_event_id=bar_event_id,
            bar_event_digest=bar_event_digest,quote=quote,style=style,now=decision_at,max_age=max_quote_age,
            preimage=native_evidence_preimage,proof=native_kr_buy_proof,base_contract=base_contract)
        return isinstance(binding,dict) and binding==expected
    except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):
        return False


def kr_target_review_binding(review,*,enrolled,current_claim):
    """Normalize an actual pure candidate target after exact common BUY audit.

    This does not certify the audit, entitlement, current stage/custody or
    write an order. The common registry must validate the actual writer and
    pristine target scope atomically, and may not reconstruct from later quotes.
    """
    try:
        if (type(review) is not KRSelectiveTP1Review or review.order_authorized
                or review.legacy_decision.order_authorized or review.legacy_decision.stage!="TP1"
                or type(review.target_qty) is not int or review.target_qty<=0
                or review.classification not in ("FULL","KEEP25","FALLBACK")
                or not isinstance(review.target_payload_json,str) or not _is_sha(review.target_digest)
                or _sha(review.target_payload_json)!=review.target_digest
                or not isinstance(enrolled,dict) or enrolled.get("fixture_only") is not True
                or enrolled.get("order_authorized") is not False
                or not isinstance(enrolled.get("market_envelope_json"),str)
                or _sha(enrolled["market_envelope_json"])!=enrolled.get("market_envelope_sha")
                or type(current_claim) is not DurableDecisionClaim
                or current_claim.lane is not Lane.PB1_PROTECTION or current_claim.item.lane is not Lane.PB1_PROTECTION
                or current_claim.item.quote is None or current_claim.item.event.scope!=current_claim.scope
                or event_identity(current_claim.item)!=current_claim.identity):
            return None
        env=json.loads(enrolled["market_envelope_json"]);p=json.loads(review.target_payload_json)
        if _dump(env)!=enrolled["market_envelope_json"] or _dump(p)!=review.target_payload_json:return None
        if not isinstance(enrolled.get("candidate_payload"),dict):return None
        c=enrolled["candidate_payload"]
        _,event_digest=encode(current_claim.item);scope=current_claim.scope;q=current_claim.item.quote
        if (env.get("fixture_only") is not True or env.get("order_authorized") is not False
                or enrolled.get("candidate_lifecycle_id") is not None
                or enrolled.get("lifecycle_provenance")!="UNPROVEN_NATIVE_LIFECYCLE"
                or not verified_contract(enrolled["base_payload"]) or enrolled["base_payload"]["sha256"]!=enrolled["legacy_sha"]
                or _sha(_dump(c))!=enrolled["candidate_sha"]
                or env.get("candidate_payload")!=c or env.get("candidate_sha")!=enrolled["candidate_sha"]
                or env.get("legacy_sha")!=enrolled["legacy_sha"] or env.get("base_payload")!=enrolled["base_payload"]
                or p.get("candidate_contract_sha")!=enrolled["candidate_sha"] or p.get("legacy_contract_sha")!=enrolled["legacy_sha"]
                or c.get("original_buy_event_digest")!=enrolled["buy_event_digest"]
                or c.get("original_buy_event_at")!=enrolled["buy_event_at"]
                or p.get("original_buy_event_digest")!=enrolled["buy_event_digest"]
                or p.get("original_buy_event_at")!=enrolled["buy_event_at"]
                or p.get("environment")!="practice" or p.get("market")!=scope.market or scope.market!="KR"
                or p.get("account_sha256")!=_sha(scope.account) or p.get("trading_epoch_id")!=scope.epoch
                or p.get("trading_date")!=scope.trading_date.isoformat()
                or c.get("account_sha256")!=p["account_sha256"] or c.get("trading_epoch_id")!=p["trading_epoch_id"]
                or p.get("symbol")!=current_claim.item.event.symbol or p.get("symbol")!=c.get("symbol")
                or p.get("cycle")!=c.get("cycle") or p.get("stage")!="TP1"
                or p.get("event_id")!=current_claim.identity or p.get("event_digest")!=event_digest
                or p.get("target_qty")!=review.target_qty or p.get("classification")!=review.classification
                or p.get("reason")!=review.reason
                or type(p.get("holding_qty")) is not int or type(p.get("orderable_qty")) is not int
                or not 0<review.target_qty<=p["orderable_qty"]<=p["holding_qty"]
                or q.event.source_id!="KR_WS_SHARED" or q.event.clock_source is not ClockSource.NATIVE_EXCHANGE
                or p.get("trigger_field") not in ("last","bid") or q.bid is None
                or Decimal(p["decision_bid"])!=q.bid or Decimal(p["trigger_price"])!=getattr(q,p["trigger_field"])):
            return None
        when=datetime.fromisoformat(p["decision_at"]);deadline=datetime.fromisoformat(p["quote_deadline"])
        if not q.event.observed_at<=when<=deadline:return None
        if (review.classification=="FULL" and p.get("holding_qty")!=review.target_qty
                or review.classification!="FULL" and review.legacy_decision.target_qty!=review.target_qty):
            return None
        return dict(target_qty=review.target_qty,first_decision_price=Decimal(p["trigger_price"]),
            decision_bid=Decimal(p["decision_bid"]),mode=review.classification,reason=review.reason,
            candidate_sha=enrolled["candidate_sha"],event_id=current_claim.identity,event_digest=event_digest,
            decision_payload_json=review.target_payload_json,decision_digest=review.target_digest,
            fixture_only=True,order_authorized=False)
    except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):
        return None
