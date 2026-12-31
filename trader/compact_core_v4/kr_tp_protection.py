"""S06: existing KR PB1 staged-TP policy on an exact bound event.

Pure advisory evaluation only. Frozen policy/ledger and native position basis
are provided by a later authoritative adapter; no order, DB or broker call.
"""
from copy import deepcopy
from decimal import Decimal
from hashlib import sha256
from typing import Mapping, Any

from trader.kr.us_standard_profit_parity import StageDecision, calculate_next_tp_stage, verified_contract

from .decision_events import Scope, Lane
from .decision_inputs import BoundDecisionInput


def evaluate_kr_tp_protection(
    item: BoundDecisionInput, *, scope: Scope, position_cycle_id: str,
    contract: Mapping[str, Any], stage_states: Mapping[str, Mapping[str, Any]],
    authoritative_position: bool, holding_qty: int, orderable_qty: int,
    verified_entry_price: float, native_decision_price: float,
    native_price_field: str, unresolved_sell: bool,
) -> StageDecision:
    """Same unchanged native TP policy; every outcome remains advisory.

    The field selection is supplied from the native quote contract, never
    inferred here. The eventual runner must repeat original KIS/DB and stage
    journal checks, freshness and order reservation before executing any signal.
    """
    if (not isinstance(item, BoundDecisionInput) or item.lane is not Lane.PB1_PROTECTION
            or item.event.scope != scope or scope.market != "KR" or item.quote is None
            or authoritative_position is not True or type(unresolved_sell) is not bool
            or not isinstance(position_cycle_id, str) or not position_cycle_id):
        raise ValueError("KR TP protection context unproven")
    if (not verified_contract(contract) or contract.get("code") != item.event.symbol
            or contract.get("account_sha256") != sha256(scope.account.encode()).hexdigest()
            or contract.get("trading_epoch_id") != scope.epoch
            or contract.get("position_cycle_id") != position_cycle_id):
        raise ValueError("KR frozen TP contract scope unproven")
    if native_price_field not in ("bid", "last"):
        raise ValueError("native sell decision price field unproven")
    price = getattr(item.quote, native_price_field)
    if price is None or Decimal(str(native_decision_price)) != price:
        raise ValueError("native decision price does not match bound observation")
    result = calculate_next_tp_stage(contract=deepcopy(contract), stage_states=deepcopy(stage_states),
                                     holding_qty=holding_qty, orderable_qty=orderable_qty,
                                     verified_entry_price=verified_entry_price,
                                     executable_price=native_decision_price,
                                     unresolved_sell=unresolved_sell)
    if result.order_authorized:
        raise RuntimeError("pure KR TP result unexpectedly grants order permission")
    return result
