"""Existing KR PB1 native stop/staged TP policy -> isolated economic identity.

The canonical V4 economic identity is the proven *position cycle*. The exact
native lifecycle and portfolio epoch are retained beside it, not silently
substituted for it. No broker authentication or live order authority here.
Later TP stages require their exact settled stage journal; cancelled retries remain separate.
"""
from dataclasses import dataclass
from datetime import timedelta
from hashlib import sha256
from typing import Mapping
from decimal import Decimal
import json

from trader.execution_state import SemanticActionIdentity, exit_stage_for_reason
from trader.kr.pb1_stability import normalize_sell_reason_family
from trader.position_lifecycle import lifecycle_is_authoritative
from .decision_events import Lane
from .decision_inputs import BoundDecisionInput
from .decision_payload import encode, event_identity
from .holding_ownership import HoldingProof
from .kr_stop_protection import evaluate_kr_stop_protection
from .kr_tp_protection import evaluate_kr_tp_protection


@dataclass(frozen=True)
class KRProtectionProof:
    identity: SemanticActionIdentity
    symbol: str
    event_id: str
    event_digest: str
    native_lifecycle_id: str
    portfolio_epoch_id: str
    holding: int
    orderable: int
    qty: int
    reason: str
    stage: str
    order_type: str
    quote_deadline: str
    policy_digest: str
    contract_sha: str | None = None
    stage_ledger_digest: str | None = None

    def payload(self):
        return dict(kind="KR_PB1_NATIVE_PROTECTION_V2",action_key=self.identity.action_key,
                    cycle=self.identity.lifecycle_id,native_lifecycle=self.native_lifecycle_id,
                    portfolio_epoch=self.portfolio_epoch_id, symbol=self.symbol,
                    event_id=self.event_id,event_digest=self.event_digest,holding=self.holding,
                    orderable=self.orderable,qty=self.qty,reason=self.reason,stage=self.stage,
                    order_type=self.order_type,quote_deadline=self.quote_deadline,
                    policy_digest=self.policy_digest,contract_sha=self.contract_sha,
                    stage_ledger_digest=self.stage_ledger_digest)


def kr_proof_digest(payload):
    return sha256(json.dumps(payload,sort_keys=True,separators=(",",":"),allow_nan=False).encode()).hexdigest()


@dataclass(frozen=True)
class KRProtectionProposal:
    status: str
    proof: KRProtectionProof | None = None


def propose_pb1_protection(item, *, holdings, position, contract, stage_states,
                           native_tick_id, native_mark, native_price_field,
                           now, max_quote_age, verified_quote_owner,
                           verified_native_policy, verified_stage_state,
                           unresolved_sell, other_safety_exit, order_type, stage_ledger_digest=None):
    """Native paper stop takes precedence over TP and unavailable TP state.

    The independent producer must supply verified current position and policy
    state; distinct native tick ID is retained rather than synthesized from
    every WebSocket event. No policy or quantity invented.
    """
    blocked=lambda status:KRProtectionProposal(status)
    if (not isinstance(item,BoundDecisionInput) or item.lane is not Lane.PB1_PROTECTION
            or item.event.scope.market!="KR" or item.quote is None
            or not isinstance(holdings,HoldingProof) or not holdings.account_proven
            or holdings.scope!=item.event.scope or not isinstance(position,Mapping)
            or verified_native_policy is not True or verified_quote_owner is not True
            or not all(type(v) is bool for v in (verified_stage_state,unresolved_sell,other_safety_exit))
            or not isinstance(max_quote_age,timedelta) or max_quote_age<=timedelta(0)
            or order_type not in ("MARKET","LIMIT")):
        return blocked("KR_NATIVE_PROTECTION_UNPROVEN")
    try:
        e=item.event;s=e.scope
        if not (timedelta(0)<=now-e.source_at<=max_quote_age and timedelta(0)<=now-e.observed_at<=max_quote_age):
            return blocked("KR_NATIVE_QUOTE_UNPROVEN")
        matches=[h for h in holdings.proven if h.symbol==e.symbol and h.owner=="PB1"]
        if len(matches)!=1:return blocked("KR_NATIVE_HOLDING_UNPROVEN")
        h=matches[0]
        if (not lifecycle_is_authoritative(position) or position.get("position_origin")!="SYSTEM"
                or position.get("status")!="OPEN" or position.get("position_book")!="SWING_BOOK"
                or position.get("exit_policy_family")!="SWING_STAGED_EXIT"
                or position.get("position_cycle_id")!=h.cycle_id
                or not isinstance(position.get("position_lifecycle_id"),str)
                or not position["position_lifecycle_id"].strip()
                or position["position_lifecycle_id"].startswith("PB1_POSITION_FALLBACK:")
                or not isinstance(position.get("portfolio_epoch_id"),str)
                or not position["portfolio_epoch_id"].strip()
                or position.get("trading_epoch_id")!=s.epoch):
            return blocked("KR_NATIVE_POSITION_IDENTITY_UNPROVEN")
        if unresolved_sell:return blocked("KR_NATIVE_UNRESOLVED_SELL")
        stop=evaluate_kr_stop_protection(item,holdings=holdings,position=position,
            native_mark=native_mark,native_price_field=native_price_field,native_tick_id=native_tick_id)
        if not stop.native.eligible:return blocked("KR_NATIVE_STOP_CONTEXT_UNPROVEN")
        active_contract_sha=None
        if stop.native.hard_touched:
            qty=stop.advisory_sell_qty;reason="EXIT_HARD_STOP"
            stage=exit_stage_for_reason(reason,requested_sell_qty=qty,broker_qty_before=h.quantity)
            policy=dict(stop_reason=stop.native.reason,metadata=stop.native.update_meta,
                        hard=True,soft=False)
        elif other_safety_exit:
            return blocked("KR_OTHER_NATIVE_PROTECTION_ROUTE_REQUIRED")
        elif stop.native.soft_confirmed:
            qty=stop.advisory_sell_qty;reason="KR_PB1_SOFT_STOP_3PCT"
            stage=exit_stage_for_reason(reason,requested_sell_qty=qty,broker_qty_before=h.quantity,
                                       sell_pct=stop.native.sell_pct)
            policy=dict(stop_reason=stop.native.reason,metadata=stop.native.update_meta,
                        hard=False,soft=True)
        else:
            if verified_stage_state is not True:return blocked("KR_NATIVE_TP_STAGE_UNPROVEN")
            tp=evaluate_kr_tp_protection(item,scope=s,position_cycle_id=h.cycle_id,
                contract=contract,stage_states=stage_states,authoritative_position=True,
                holding_qty=h.quantity,orderable_qty=h.orderable,
                verified_entry_price=position["avg_buy_price"],native_decision_price=native_mark,
                native_price_field=native_price_field,unresolved_sell=False)
            if tp.action=="BLOCK":return blocked("KR_NATIVE_TP_BLOCKED")
            if tp.action=="RUNNER":return blocked("KR_NATIVE_RUNNER_ROUTE_REQUIRED")
            if tp.action!="ACTIVE_TP" or tp.target_qty<=0:return blocked("KR_NATIVE_PROTECTION_NOT_TRIGGERED")
            # No stage flags alone. The runtime reads a bounded exact native
            # ledger, and the gateway revalidates its digest under writer lock.
            # Cancellation retry still belongs to a separate exact proof path.
            state=stage_states.get(tp.stage) or {}
            if (tp.stage not in ("TP1","TP2","TP3") or tp.reason!="REQUIRES_KR_DURABLE_BROKER_STAGE_GATE"
                    or not isinstance(stage_ledger_digest,str) or len(stage_ledger_digest)!=64
                    or any(c not in "0123456789abcdef" for c in stage_ledger_digest)
                    or str(state.get("status") or "NOT_TRIGGERED").upper()!="NOT_TRIGGERED"
                    or state.get("target_qty",0) not in (0,None)
                    or state.get("filled_qty",0) not in (0,None)):
                return blocked("KR_NATIVE_EXACT_STAGE_LEDGER_REQUIRED")
            qty=tp.target_qty;reason="KR_TAKE_PROFIT_"+tp.stage;stage="KR_US_"+tp.stage
            active_contract_sha=contract["sha256"]
            policy=dict(tp_reason=tp.reason,contract_sha=active_contract_sha,stage_state=dict(state),
                        stage_ledger_digest=stage_ledger_digest,stop_reason=stop.native.reason,metadata=stop.native.update_meta)
        if type(qty) is not int or not 0<qty<=h.orderable:return blocked("KR_NATIVE_SELL_QTY_UNPROVEN")
        # Native action labels (PB1 engine uses SELL:{reason_family}:{stage});
        # V4 keys by the verified economic cycle, retains native lifecycle
        # separately for exact original-order reconciliation.
        identity=SemanticActionIdentity("practice",sha256(s.account.encode()).hexdigest(),"KR",
            s.epoch,"PB1",h.cycle_id,f"SELL:{normalize_sell_reason_family(reason)}:{stage}",s.trading_date)
        _,digest=encode(item)
        policy.update(native_tick_id=native_tick_id,native_price_field=native_price_field,
            native_mark=str(Decimal(str(native_mark))),entry_price=str(Decimal(str(position["avg_buy_price"]))),
            effective_hard_stop=str(stop.native.effective_hard_stop),
            native_prior_tick=str(position.get("position_meta",{}).get("kr_paper_stop36_last_tick","")),
            native_prior_count=str(position.get("position_meta",{}).get("kr_paper_stop36_breach_ticks",0)))
        pd=sha256(json.dumps(policy,sort_keys=True,separators=(",",":"),allow_nan=False).encode()).hexdigest()
        deadline=min(e.source_at,e.observed_at)+max_quote_age
        proof=KRProtectionProof(identity,e.symbol,event_identity(item),digest,position["position_lifecycle_id"],
            position["portfolio_epoch_id"],h.quantity,h.orderable,qty,reason,stage,order_type,deadline.isoformat(),pd,
            active_contract_sha,stage_ledger_digest if active_contract_sha is not None else None)
        return KRProtectionProposal("KR_NATIVE_PROTECTION_PROPOSED",proof)
    except (ValueError,TypeError,ArithmeticError,KeyError,AttributeError):
        return blocked("KR_NATIVE_PROTECTION_UNPROVEN")
