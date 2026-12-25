"""Isolated US standard entry policy evidence, before native timing/cash claim.

Use the existing shared PREP permission, frozen observation/entry split,
market-state reason, intraday quantity scaling, portfolio cluster guard and
per-tick slot cap. No owner override, new strategy threshold or broker authority.
Inputs are verified snapshot witnesses; the gate charges projected cluster
exposure atomically. Final native risk and verified next-snapshot transition
remain separate requirements.
"""
from datetime import datetime,timedelta,timezone
import hashlib
import math
from .decision_payload import _dump,_scope
from .buy_cash_gate import IsolatedSlotAdmission,risk_holdings_digest
from .us_projected_exposure import parse_projected_exposure
from .prep_workset import PrepLockEvidence,build_workset
from .us_atr_evidence import USATRSelection
from .holding_ownership import HoldingProof
from trader.us.runner.tick_entry_permission import resolve_shared_tick_entry_evaluation_permission
from trader.us.runner.new_position_limit_scope import explain_effective_new_position_limit
from trader.us.market_state_overlay import resolve_market_state_entry_block_reason,apply_intraday_overlay_to_qty
from trader.us.portfolio_cluster_guard import filter_watchlist_rows_for_cluster_guard
from trader.us.rotation import theme_cluster_for


def evaluate_us_frozen_entry_policy(*,scope,symbol,style,now,snapshot_at,max_snapshot_age,
                            prep_lock,holdings,native_guard,prep_contract,overlay,
                            cluster_guard,candidate,available_slots,original_qty,
                            final_qty,session_execution_mode,timeout_entry_block,
                            verified_policy_sources,original_setup_witness,final_preflight_witness,projected_risk=None,atr_selection=None):
    """Return (reason, evidence digest, shared slot admission); accepted result is not dispatch authority."""
    blocked=lambda reason:(reason,None,None)
    if (not isinstance(prep_lock,PrepLockEvidence) or prep_lock.scope!=scope
            or scope.market!="US" or not isinstance(holdings,HoldingProof)
            or holdings.scope!=scope or not holdings.account_proven or holdings.blocked
            or verified_policy_sources is not True
            or not all(isinstance(x,str) and x.strip() for x in (original_setup_witness,final_preflight_witness))
            or not all(isinstance(x,datetime) and x.tzinfo is not None and x.utcoffset() is not None for x in (now,snapshot_at))
            or not isinstance(max_snapshot_age,timedelta) or max_snapshot_age<=timedelta(0)
            or not timedelta(0)<=now-snapshot_at<=max_snapshot_age
            or not isinstance(session_execution_mode,str) or not session_execution_mode.strip()
            or type(timeout_entry_block) is not bool
            or any(type(x) is not int or x<0 for x in (available_slots,original_qty,final_qty))
            or min(original_qty,final_qty)<1
            or not all(isinstance(x,dict) for x in (native_guard,prep_contract,overlay,cluster_guard,candidate))):
        return blocked("US_POLICY_EVIDENCE_UNPROVEN")
    work=build_workset(scope=scope,pb1_holdings=holdings.pb1_symbols,
                       infinite_holdings=holdings.infinite_symbols,
                       verified_position_ownership=True,prep=prep_lock).workset
    if symbol not in work.entry_candidates or symbol in (work.pb1_holdings|work.infinite_holdings):
        return blocked("US_FROZEN_ENTRY_NOT_ELIGIBLE")
    if (type(native_guard.get("entry_can_proceed")) is not bool
            or type(native_guard.get("exit_can_proceed")) is not bool
            or not isinstance(native_guard.get("guard_state"),str) or not native_guard["guard_state"].strip()
            or not resolve_shared_tick_entry_evaluation_permission(native_guard,
                timeout_entry_block=timeout_entry_block,session_execution_mode=session_execution_mode)):
        return blocked("US_NATIVE_SESSION_ENTRY_BLOCK")
    # Exact contract fields must be present; never treat missing proof as
    # normal. No crash-rebound override is reconstructed in this narrow path.
    if (prep_contract.get("contract_version")!="us_sector_rotation_v3"
            or prep_contract.get("market_regime_version")!="us_leading_regime_v1"
            or prep_contract.get("entry_can_proceed") is not True
            or prep_contract.get("final30_trade_ready") is not True
            or prep_contract.get("cluster_contract_ok") is not True
            or prep_contract.get("allow_new_buy") is not True
            or prep_contract.get("force_entry_block") is not False
            or not isinstance(prep_contract.get("status"),str) or not prep_contract["status"].strip()
            or prep_contract["status"] in ("DEGRADED","ERROR")
            or prep_contract.get("cap_violations") != []
            or type(prep_contract.get("score_nonzero_count")) is not int
            or type(prep_contract.get("final30_scored_count")) is not int
            or prep_contract["score_nonzero_count"]<=0
            or prep_contract["score_nonzero_count"]!=prep_contract["final30_scored_count"]
            or prep_contract.get("market_regime") not in {"RISK_ON","GROWTH_LEADERSHIP","NEUTRAL","DEFENSIVE"}):
        return blocked("US_PREP_CONTRACT_ENTRY_BLOCK")
    # Data quality is independent of score, rank and native contract flags.
    # Bind the exact source pool and finalized selector evidence before
    # considering cash, slots or projected sector exposure.
    atr_digest=(atr_selection.verify_candidate(prep_lock,candidate,prep_contract["final30_scored_count"])
                if isinstance(atr_selection,USATRSelection) else None)
    if atr_digest is None:return blocked("US_PREP_ATR_EVIDENCE_UNPROVEN")
    if (candidate.get("symbol")!=symbol or candidate.get("entry_style")!=style
            or candidate.get("position_state")!="NOT_HELD"
            or not isinstance(candidate.get("theme_cluster"),str)
            or candidate["theme_cluster"]!=theme_cluster_for(symbol,candidate)
            or type(candidate.get("rank_final30")) is not int or candidate["rank_final30"]<1
            or any(type(candidate.get(key)) not in (int,float) or not math.isfinite(candidate[key])
                   for key in ("trend_score","score_final"))
            or not all(type(overlay.get(key)) is bool for key in ("allow_new_buy","allow_ai_tech_buy","force_entry_block"))
            or overlay.get("market_state") not in {"NORMAL","RISK_ON","STRONG_RISK_ON","DEFENSE_CAUTION","DEFENSE_RISK_OFF","DEFENSE_CRASH_PENDING","DEFENSE_CRASH_CONFIRMED"}
            or overlay.get("market_regime") not in {"RISK_ON","GROWTH_LEADERSHIP","NEUTRAL","DEFENSIVE","RISK_OFF"}
            or overlay.get("intraday_market_overlay") not in {"NORMAL","INTRADAY_CAUTION","INTRADAY_RISK_OFF","INTRADAY_MARKET_CRASH","INTRADAY_DATA_UNKNOWN"}
            or overlay.get("intraday_rotation_overlay") not in {"NORMAL","INTRADAY_SEMI_CRASH"}
            or cluster_guard.get("portfolio_cluster_guard_status") not in {"OK","OVER_CAP"}
            or not isinstance(cluster_guard.get("blocked_clusters"),list)
            or not all(isinstance(x,str) for x in cluster_guard["blocked_clusters"])):
        return blocked("US_POLICY_EVIDENCE_UNPROVEN")
    reason=resolve_market_state_entry_block_reason(symbol=symbol,cluster=candidate["theme_cluster"],
            trend_score=candidate["trend_score"],score_final=candidate["score_final"],
            rank_final30=candidate["rank_final30"],position_state="NOT_HELD",overlay=overlay)
    if reason:return blocked(reason)
    kept,rejected=filter_watchlist_rows_for_cluster_guard([candidate],cluster_guard)
    if not kept or rejected:return blocked("BLOCKED_CLUSTER_EXPOSURE")
    effective=prep_contract.get("effective_max_new_positions",overlay.get("effective_max_new_positions"))
    if type(effective) is not int or effective<0:return blocked("US_POLICY_EVIDENCE_UNPROVEN")
    overlay_effective=overlay.get("effective_max_new_positions")
    if overlay_effective is not None and (type(overlay_effective) is not int or overlay_effective<0):
        return blocked("US_POLICY_EVIDENCE_UNPROVEN")
    slots=explain_effective_new_position_limit(available_current_position_slots=available_slots,
                                                effective_max_new_positions=effective)
    if overlay_effective is not None:
        slots=explain_effective_new_position_limit(available_current_position_slots=slots["tick_new_slots_after_cap"],
                                                   effective_max_new_positions=overlay_effective)
    if slots["tick_new_slots_after_cap"]<=0:return blocked("US_NEW_POSITION_LIMIT")
    qty,blocked_qty,reason=apply_intraday_overlay_to_qty(original_qty,candidate["theme_cluster"],overlay,"US_STANDARD")
    if blocked_qty:return blocked(reason)
    if qty!=final_qty:return blocked("US_NATIVE_OVERLAY_QTY_MISMATCH")
    try:
        exposure=parse_projected_exposure(cluster=candidate["theme_cluster"],snapshot_at=snapshot_at,proof=projected_risk)
    except (ValueError,TypeError,ArithmeticError,OverflowError):
        return blocked("US_PROJECTED_EXPOSURE_UNPROVEN")
    try:
        raw=_dump(["US_FROZEN_ENTRY_POLICY_V1",_scope(scope),symbol,style,now.isoformat(),
                   snapshot_at.isoformat(),str(max_snapshot_age),prep_lock.native_lock_digest,
                   prep_lock.hot,prep_lock.warm,sorted(prep_lock.entry_candidates),
                   [[p.symbol,p.owner,p.cycle_id,p.quantity,p.orderable] for p in holdings.proven],
                   native_guard,prep_contract,overlay,cluster_guard,candidate,slots,
                   original_qty,final_qty,session_execution_mode,timeout_entry_block,
                   original_setup_witness,final_preflight_witness,exposure.digest,atr_digest])
    except (ValueError,TypeError,ArithmeticError):return blocked("US_POLICY_EVIDENCE_UNPROVEN")
    # Candidate-specific evidence is deliberately excluded from the common
    # capacity identity. Multiple candidates in the same verified snapshot
    # must contend for the same native remaining-slot bound.
    slot_raw=_dump(["US_NATIVE_SLOT_SNAPSHOT_V1",_scope(scope),snapshot_at.isoformat(),
        prep_lock.native_lock_digest,[[p.symbol,p.owner,p.cycle_id,p.quantity,p.orderable] for p in holdings.proven],
        available_slots,effective,overlay_effective,slots["tick_new_slots_after_cap"],atr_digest])
    admission=IsolatedSlotAdmission(scope,hashlib.sha256(slot_raw.encode()).hexdigest(),slots["tick_new_slots_after_cap"],exposure,snapshot_at.astimezone(timezone.utc).isoformat(timespec="microseconds"),risk_holdings_digest(holdings))
    return "US_NATIVE_POLICY_ADVISORY_ALLOWED",hashlib.sha256(raw.encode()).hexdigest(),admission
