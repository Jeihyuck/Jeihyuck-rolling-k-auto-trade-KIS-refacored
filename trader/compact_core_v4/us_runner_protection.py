"""S06 pure US_STANDARD v3 runner advisory. Hard/soft stops remain separate.

Only a previously verified exact lifecycle's original BUY contract, high,
trend, completed daily ATR, and durable stage snapshot may enter this adapter.
These inputs are not recovered or reconstructed here. No gateway authority.
"""
from copy import deepcopy
from decimal import Decimal
from typing import Mapping, Any

from trader.us.entry_exit_contract import verify_us_entry_exit_contract, US_SWING_V3_CONTRACT_VERSION
from trader.us.pb1.swing_runner_exit_v3 import evaluate_v3_runner
from .decision_events import Lane
from .decision_inputs import BoundDecisionInput
from .holding_ownership import HoldingProof


def evaluate_us_runner_protection(item: BoundDecisionInput, *, holdings: HoldingProof,
                                  position: Mapping[str, Any], evidence: Mapping[str, Any],
                                  native_mark: float, native_price_field: str) -> dict:
    if (not isinstance(item, BoundDecisionInput) or item.lane is not Lane.PB1_PROTECTION
            or item.quote is None or item.event.scope.market != "US"
            or not isinstance(holdings, HoldingProof) or not holdings.account_proven
            or holdings.scope != item.event.scope or not isinstance(position, Mapping)
            or not isinstance(evidence, Mapping)):
        raise ValueError("US runner context unproven")
    symbol = item.event.symbol
    matched = [p for p in holdings.proven if p.symbol == symbol and p.owner == "US_STANDARD"]
    if (len(matched) != 1 or position.get("symbol") != symbol or symbol == "TQQQ"
            or position.get("strategy_owner") != "US_STANDARD"
            or position.get("position_cycle_id") != matched[0].cycle_id
            or position.get("trading_epoch_id") != holdings.scope.epoch
            or type(position.get("qty")) is not int or position["qty"] != matched[0].quantity
            or type(position.get("orderable_qty")) is not int
            or position["orderable_qty"] != matched[0].orderable):
        raise ValueError("US runner holding mismatch")
    contract = deepcopy(position.get("entry_exit_contract"))
    if (not isinstance(contract, dict) or contract.get("version") != US_SWING_V3_CONTRACT_VERSION
            or not verify_us_entry_exit_contract(contract)):
        raise ValueError("original v3 contract unverified")
    if (not isinstance(position.get("position_lifecycle_id"), str)
            or not position["position_lifecycle_id"] or not position.get("portfolio_epoch_id")
            or evidence.get("scope") != holdings.scope or evidence.get("symbol") != symbol
            or evidence.get("position_lifecycle_id") != position["position_lifecycle_id"]
            or evidence.get("position_cycle_id") != matched[0].cycle_id
            or evidence.get("portfolio_epoch_id") != position["portfolio_epoch_id"]
            or evidence.get("contract_sha") != contract["sha256"]
            or evidence.get("verified_original_snapshot") is not True):
        raise ValueError("US runner evidence scope unverified")
    if native_price_field not in ("bid", "last"):
        raise ValueError("native mark field required")
    mark = getattr(item.quote, native_price_field)
    if mark is None or Decimal(str(native_mark)) != mark:
        raise ValueError("native mark does not match event")
    return evaluate_v3_runner(
        entry_price=position.get("entry_price"), verified_high=evidence.get("verified_high"),
        current_price=native_mark, holding_qty=matched[0].quantity,
        orderable_qty=matched[0].orderable, trend_state=evidence.get("trend_state", "UNKNOWN"),
        trend_verified=evidence.get("trend_verified") is True,
        high_verified=evidence.get("high_verified") is True,
        atr_evidence=deepcopy(evidence.get("atr_evidence")),
        partial_stage_status=evidence.get("partial_stage_status", "UNKNOWN"),
        final_stage_status=evidence.get("final_stage_status", "UNKNOWN"),
        policy=contract["management"]["runner_exit"],
    )
