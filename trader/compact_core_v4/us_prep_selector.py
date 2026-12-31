"""US PREP selection adapter: computed ATR -> native ranking/caps -> lock.

Only a verified upstream ranked/qualified score pool is accepted. The
market-specific contract remains authoritative for entry permission. This
adapter never fabricates strategy qualification or a native lock.
"""
from copy import deepcopy
import math
from .native_us_selector import choose_native_roster, _CORE_ETFS
from .native_us_final30_quality import verify_us_final30_scored_rows
from .us_atr_evidence import USATRPool, USATRSelection, _symbol, _value
from .prep_workset import PrepLockEvidence, build_workset
from dataclasses import dataclass,replace
from .decision_events import Scope


@dataclass(frozen=True)
class NativeRoster:
    scope: Scope
    source_digest: str
    final_symbols: tuple[str,...]
    observation_symbols: tuple[str,...]
    atr_valid_candidate_count: int
    candidate_quality_ok: bool
    final30_scored: tuple[dict,...]
    top50_scored: tuple[dict,...]
    cluster_contract: dict
    quality: dict
    cap_repair: dict
    fallback: dict


def select_us_prep(pool, ranked_rows, *, constraints, rotation_regime,
                   blocked_clusters, standby_capacity_priority, verified_native_scores):
    if (not isinstance(pool,USATRPool) or verified_native_scores is not True
            or not isinstance(ranked_rows,(list,tuple)) or not isinstance(constraints,dict)
            or not isinstance(rotation_regime,str) or not rotation_regime
            or not isinstance(blocked_clusters,frozenset)
            or any(not isinstance(x,str) or not x for x in blocked_clusters)
            or type(standby_capacity_priority) is not bool
            or not isinstance(constraints.get("market_regime"),str)
            or type(constraints.get("allow_new_buy")) is not bool
            or type(constraints.get("force_entry_block")) is not bool
            or any(type(constraints.get(k)) not in (int,float) or not math.isfinite(constraints[k])
                   or not 0<=constraints[k]<=1 for k in ("max_ai_tech_ratio","max_single_cluster_ratio"))):
        raise ValueError("unverified native PREP selection inputs")
    rows=[];eligible=set();seen=set()
    for original in ranked_rows:
        if not isinstance(original,dict):
            raise ValueError("invalid qualified native row")
        symbol=original.get("symbol")
        score=original.get("score_final")
        if (not _symbol(symbol) or symbol=="TQQQ" or symbol in seen
                or symbol not in pool._rows_by_symbol
                or type(score) not in (int,float) or not math.isfinite(score) or score<=0
                or not isinstance(original.get("theme_cluster"),str) or not original["theme_cluster"]
                or not isinstance(original.get("exchange"),str) or not original["exchange"]
                or not isinstance(original.get("reason_json"),dict)
                or any(type(original.get(k)) not in (int,float) or not math.isfinite(original[k]) or original[k]<=0
                       for k in ("agent_a_score","agent_b_score"))
                or original.get("entry_style_selected") not in
                   {"pb1_pullback","momentum","momentum_pullback","breakout","vcp","pullback","ENTRY_PULLBACK","ENTRY_MOMENTUM","ENTRY_BREAKOUT","ENTRY_VCP"}):
            raise ValueError("unproven qualified native scoring row")
        seen.add(symbol)
        if original.get("blocked_by_cluster_cap") or original["theme_cluster"] in blocked_clusters:
            continue
        if str(original.get("asset_type","")).lower()=="etf" and symbol not in _CORE_ETFS:
            continue
        row=deepcopy(original)
        rows.append(row)
        computed=pool._rows_by_symbol[symbol]
        # Scoring used ATR too: a stale/mismatched score row is not silently
        # patched with a new ATR. It may be observed, not admitted to BUY.
        if (computed.valid and computed.value==_value(row.get("atr_pct"))
                and computed.status==row.get("atr_status")):
            eligible.add(symbol)
    risk_off=constraints["market_regime"]=="RISK_OFF"
    final,top50,cluster,repair,fallback=choose_native_roster(rows,constraints=constraints,
        rotation_regime=rotation_regime,blocked_clusters=blocked_clusters,
        standby_capacity_priority=standby_capacity_priority,
        eligible_symbols=eligible if eligible and not risk_off else None)
    # Native diagnostic subset can remain visible even when all ATR inputs fail.
    cap_ok=cluster["cluster_contract_ok"] and not cluster["cap_violations"]
    quality=verify_us_final30_scored_rows(final,required_rows=len(final),source="V4_NATIVE_PREP",
        practice_degraded=cap_ok)
    symbols=tuple(r["symbol"] for r in final)
    # Native quality contract is a gate, not an alternative entry authorization.
    candidate_quality_ok=bool(final and cap_ok and quality["ok"] and set(symbols)<=eligible and not risk_off
                              and constraints["allow_new_buy"] and not constraints["force_entry_block"])
    return NativeRoster(pool.scope,pool.source_digest,symbols,symbols[:8],len(eligible),
                        candidate_quality_ok,tuple(final),tuple(top50),cluster,quality,repair,fallback)


def bind_selected_us_prep(pool, roster, native_lock):
    """Bind *actual supplied* lock to exact selector result; no new authority.

    A separately verified native PREP contract and intraday policy still own
    strategy/entry eligibility. A failed quality gate clears only entries.
    """
    if (not isinstance(pool,USATRPool) or not isinstance(roster,NativeRoster)
            or roster.scope!=pool.scope or roster.source_digest!=pool.source_digest
            or not isinstance(native_lock,PrepLockEvidence) or native_lock.scope!=pool.scope):
        raise ValueError("unproven native selector lock")
    work=build_workset(scope=pool.scope,pb1_holdings=frozenset(),infinite_holdings=frozenset(),
                       verified_position_ownership=True,prep=native_lock)
    if work.prep_state not in ("PREP_VERIFIED","PREP_OBSERVATION_ONLY"):
        raise ValueError("invalid native lock")
    final=roster.final_symbols
    if not set(native_lock.hot+native_lock.warm)<=set(final):
        raise ValueError("native lock outside selected roster")
    if roster.candidate_quality_ok is not True:
        native_lock=replace(native_lock,entry_candidates=frozenset())
    return USATRSelection(pool,final,native_lock)
