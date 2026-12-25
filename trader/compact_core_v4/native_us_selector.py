"""Pure native US selector slice from dual-agent a9abeee4.

Exact native bucket/cap/ETF/refill and replacement-first code. Incoming rows
are already ranked by verified native strategy scoring, NOT generated here.
No KIS, DB, environment flag, or legacy US package import.
"""
from __future__ import annotations
import math
import logging
from typing import Any
from .native_us_rotation import AI_CLUSTERS, AI_CAP_CLUSTERS, cluster_caps_for_regime, select_bucket_champions, theme_cluster_for

logger=logging.getLogger(__name__)
_MAX_ETF_IN_FINAL30=5
_CORE_ETFS={"SPY","QQQ","QQQM","SMH","SOXX"}


def _safe_float(val: Any, default: float = 0.0) -> float:
    if val is None or val == "":
        return default
    try:
        return float(str(val).replace(",", ""))
    except Exception:
        return default

def _cluster_counts(rows: list[dict]) -> dict[str, int]:
    counts: dict[str, int] = {}
    for row in rows or []:
        cluster = row.get("theme_cluster") or theme_cluster_for(str(row.get("symbol") or ""), row)
        counts[cluster] = counts.get(cluster, 0) + 1
    return counts

def _final30_cap_violations(counts: dict[str, int], total: int, regime: str) -> list[str]:
    if total <= 0:
        return []
    caps = cluster_caps_for_regime(regime)
    violations: list[str] = []
    ai_count = sum(counts.get(c, 0) for c in AI_CLUSTERS)
    ai_cap = float(caps.get("AI_TECH_COMBINED", caps.get("AI_COMBINED", 1.0)))
    if ai_count / total > ai_cap:
        violations.append("AI_TECH_COMBINED")
    single_cap = caps.get("SINGLE_CLUSTER")
    if single_cap is not None:
        for cluster, n in counts.items():
            if n / total > float(single_cap):
                violations.append(cluster)
    return violations

def validate_final30_cluster_contract(final30: list[dict], regime: str) -> dict[str, Any]:
    counts = _cluster_counts(final30)
    total = len(final30 or [])
    violations = _final30_cap_violations(counts, total, regime)
    ai_count = sum(counts.get(c, 0) for c in AI_CLUSTERS)
    if str(regime) == "AI_OFF_ROTATION":
        if counts.get("AI_SEMI", 0) > 3 and "AI_SEMI" not in violations:
            violations.append("AI_SEMI")
        if counts.get("MEGA_TECH", 0) > 2 and "MEGA_TECH" not in violations:
            violations.append("MEGA_TECH")
        non_tech = total - ai_count
        if total and non_tech / total < 0.50 and "NON_TECH_MIN" not in violations:
            violations.append("NON_TECH_MIN")
    return {
        "cluster_contract_ok": not violations,
        "final30_cluster_cap_clean": not violations,
        "cap_violations": violations,
        "final30_cluster_counts": counts,
        "final30_ai_tech_ratio": ai_count / max(1, total),
        "rotation_regime": regime,
    }

def can_add_under_cluster_caps(selected: list[dict], candidate: dict, regime: str, finaln: int) -> bool:
    sym = str(candidate.get("symbol") or "")
    if not sym or sym in {str(r.get("symbol") or "") for r in selected}:
        return False
    test = list(selected) + [candidate]
    counts = _cluster_counts(test)
    violations = _final30_cap_violations(counts, max(finaln, len(test)), regime)
    if str(regime) == "AI_OFF_ROTATION":
        if counts.get("AI_SEMI", 0) > 3 and "AI_SEMI" not in violations:
            violations.append("AI_SEMI")
        if counts.get("MEGA_TECH", 0) > 2 and "MEGA_TECH" not in violations:
            violations.append("MEGA_TECH")
    return not violations

def refill_under_cluster_caps(selected: list[dict], candidate_pool: list[dict], finaln: int, regime: str, blocked_clusters: set[str] | None, prefer_non_tech: bool = True) -> tuple[list[dict], dict[str, Any]]:
    blocked_clusters = blocked_clusters or set()
    out = list(selected)
    used = {str(r.get("symbol") or "") for r in out}
    pool = [r for r in candidate_pool if str(r.get("symbol") or "") not in used and (r.get("theme_cluster") or theme_cluster_for(str(r.get("symbol") or ""), r)) not in blocked_clusters]
    if prefer_non_tech:
        pool.sort(key=lambda r: ((r.get("theme_cluster") or theme_cluster_for(str(r.get("symbol") or ""), r)) in AI_CLUSTERS, -float(r.get("score_final") or 0)))
    else:
        pool.sort(key=lambda r: -float(r.get("score_final") or 0))
    attempted = 0
    for row in pool:
        if len(out) >= finaln:
            break
        attempted += 1
        if can_add_under_cluster_caps(out, row, regime, finaln):
            out.append(row)
    # If non-tech supply is insufficient, prefer returning fewer than finaln over a dirty cap.
    while out and not validate_final30_cluster_contract(out, regime).get("cluster_contract_ok"):
        ai_indexes = [idx for idx, r in enumerate(out) if (r.get("theme_cluster") or theme_cluster_for(str(r.get("symbol") or ""), r)) in AI_CLUSTERS]
        if not ai_indexes:
            break
        drop_idx = min(ai_indexes, key=lambda idx: float(out[idx].get("score_final") or 0.0))
        out.pop(drop_idx)
    return out, {"fallback_fill_used": len(out) > len(selected), "fallback_fill_count": max(0, len(out) - len(selected)), "fallback_fill_cap_safe": bool(validate_final30_cluster_contract(out, regime).get("cluster_contract_ok")), "fallback_fill_attempted": attempted}

def effective_final30_cap_violations(
    rows: list[dict], constraints: dict, rotation_regime: str,
) -> list[str]:
    """Judge the *actual* executable list, not a hypothetical 30-name list.

    The market-state cap is separate from the rotation cap.  Both must hold.
    A missing candidate is never counted as an imaginary diversifier.
    """
    if not rows:
        return ["FINAL30_EMPTY"]
    counts = _cluster_counts(rows)
    total = len(rows)
    ai_count = sum(counts.get(cluster, 0) for cluster in AI_CLUSTERS)
    violations = list(validate_final30_cluster_contract(rows, rotation_regime)["cap_violations"])
    if ai_count / total > float(constraints.get("max_ai_tech_ratio", 1.0)) + 1e-12:
        violations.append("AI_TECH_COMBINED")
    if max(counts.values(), default=0) / total > float(constraints.get("max_single_cluster_ratio", 1.0)) + 1e-12:
        violations.append("SINGLE_CLUSTER")
    return list(dict.fromkeys(violations))

def repair_final30_effective_caps(
    selected: list[dict], candidate_pool: list[dict], constraints: dict,
    finaln: int, rotation_regime: str, blocked_clusters: set[str] | None = None,
) -> tuple[list[dict], dict]:
    """Repair fixed-size rosters before removing a candidate or relaxing nothing.

    Pool rows have already passed the strategy admission stage. Never invent
    scores or promote a blocked/zero-score/non-core ETF row to fill capacity.
    Each swap strictly reduces integer cap excess, so repair cannot cycle.
    """
    out = list(selected)
    blocked_clusters = blocked_clusters or set()
    dropped: list[str] = []
    added: list[str] = []
    original_count = len(out)
    original_violations = effective_final30_cap_violations(out, constraints, rotation_regime)
    replacement_rejections: dict[str, int] = {}
    search_diagnostics = {"evaluated_swaps": 0, "non_improving_swaps": 0,
                          "accepted_swaps": 0, "forced_deletions": 0}

    def reject(reason: str) -> bool:
        replacement_rejections[reason] = replacement_rejections.get(reason, 0) + 1
        return False

    def cluster(row):
        return row.get("theme_cluster") or theme_cluster_for(str(row.get("symbol") or ""), row)

    def eligible(row):
        symbol = str(row.get("symbol") or "").strip()
        score = _safe_float(row.get("score_final"))
        if not symbol:
            return reject("missing_symbol")
        if not math.isfinite(score) or score <= 0:
            return reject("invalid_or_nonpositive_score")
        if cluster(row) in blocked_clusters or row.get("blocked_by_cluster_cap"):
            return reject("blocked_cluster")
        if _is_etf_row(row) and symbol.upper() not in _CORE_ETFS:
            return reject("not_permitted_core_etf")
        return True

    pool = sorted((r for r in candidate_pool or [] if eligible(r)),
                  key=lambda r: -float(r["score_final"]))

    def excess(rows):
        total = len(rows)
        if not total:
            return 1
        counts = _cluster_counts(rows)
        caps = cluster_caps_for_regime(rotation_regime)
        ai_cap = min(float(constraints.get("max_ai_tech_ratio", 1)),
                     float(caps.get("AI_TECH_COMBINED", caps.get("AI_COMBINED", 1))))
        if rotation_regime == "AI_OFF_ROTATION":
            ai_cap = min(ai_cap, 0.50)
        single_cap = min(float(constraints.get("max_single_cluster_ratio", 1)),
                         float(caps.get("SINGLE_CLUSTER", 1)))
        capacity = math.floor(single_cap * total + 1e-9)
        value = sum(max(0, n - capacity) for n in counts.values())
        value += max(0, sum(counts.get(c, 0) for c in AI_CLUSTERS)
                     - math.floor(ai_cap * total + 1e-9))
        if rotation_regime == "AI_OFF_ROTATION":
            value += max(0, counts.get("AI_SEMI", 0) - 3)
            value += max(0, counts.get("MEGA_TECH", 0) - 2)
        value += max(0, sum(_is_etf_row(r) for r in rows) - _MAX_ETF_IN_FINAL30)
        return value

    def replace_before_drop():
        while effective_final30_cap_violations(out, constraints, rotation_regime):
            before = excess(out)
            used = {str(r.get("symbol") or "").upper() for r in out}
            best = None
            # Lowest-score removal first; replacements keep pool score order.
            for idx in sorted(range(len(out)), key=lambda i: float(out[i].get("score_final") or 0)):
                for row in pool:
                    if str(row["symbol"]).upper() in used:
                        continue
                    trial = out[:idx] + [row] + out[idx + 1:]
                    search_diagnostics["evaluated_swaps"] += 1
                    after = excess(trial)
                    if after >= before:
                        search_diagnostics["non_improving_swaps"] += 1
                        continue
                    key = (after, float(out[idx].get("score_final") or 0), -float(row["score_final"]))
                    if best is None or key < best[0]:
                        best = (key, idx, row)
            if best is None:
                break
            _, idx, row = best
            dropped.append(str(out[idx].get("symbol") or ""))
            added.append(str(row["symbol"]))
            out[idx] = row
            search_diagnostics["accepted_swaps"] += 1

    def fill_before_swap_or_drop() -> None:
        """Exact feasible expansion over ALL remaining Final30 slots.

        Single append may be cap-dirty while a full expansion is cap-clean.
        Dynamic programming groups interchangeable candidates by cluster and
        ETF status; it searches possible cardinalities from largest to smallest
        without a 3-name horizon or a truncated beam. The best-scored prefix
        of each group is sufficient for each count because all cap constraints
        depend on group counts, not symbol identity.
        """
        slots = min(max(0, finaln - len(out)), len(pool))
        if not slots:
            return
        selected_symbols = {str(r.get("symbol") or "").upper() for r in out}
        candidates = {}
        for row in pool:
            symbol = str(row.get("symbol") or "").upper()
            if symbol in selected_symbols or symbol in candidates:
                continue
            candidates[symbol] = row
        by_cluster: dict[str, dict[bool, list[dict]]] = {}
        for row in candidates.values():
            group = by_cluster.setdefault(cluster(row), {False: [], True: []})
            group[bool(_is_etf_row(row))].append(row)
        for groups in by_cluster.values():
            for rows in groups.values():
                rows.sort(key=lambda r: (-float(r["score_final"]), str(r["symbol"])))
        initial_counts = _cluster_counts(out)
        initial_ai = sum(initial_counts.get(name, 0) for name in AI_CLUSTERS)
        initial_etf = sum(_is_etf_row(r) for r in out)
        rotation_caps = cluster_caps_for_regime(rotation_regime)
        ai_ratio = min(float(constraints.get("max_ai_tech_ratio", 1.0)),
                       float(rotation_caps.get("AI_TECH_COMBINED",
                                               rotation_caps.get("AI_COMBINED", 1.0))))
        single_ratio = min(float(constraints.get("max_single_cluster_ratio", 1.0)),
                           float(rotation_caps.get("SINGLE_CLUSTER", 1.0)))
        if rotation_regime == "AI_OFF_ROTATION":
            ai_ratio = min(ai_ratio, 0.50)

        # No arbitrary search cap: the state space is bounded by finaln, AI
        # capacity and the existing ETF limit, NOT combinations of symbols.
        search_diagnostics["joint_search_method"] = "exact_cluster_dp"
        search_diagnostics["joint_search_complete"] = True
        for target in range(min(finaln, len(out) + len(candidates)), len(out), -1):
            need = target - len(out)
            per_cluster_limit = math.floor(single_ratio * target + 1e-9)
            ai_limit = math.floor(ai_ratio * target + 1e-9)
            if (initial_ai > ai_limit or initial_etf > _MAX_ETF_IN_FINAL30
                    or any(count > per_cluster_limit for count in initial_counts.values())):
                continue
            # dp[(filled, ai_added, etf_added)] -> (score, selected_rows)
            dp = {(0, 0, 0): (0.0, ())}
            for name, groups in sorted(by_cluster.items()):
                non_etf, etfs = groups[False], groups[True]
                capacity = max(0, per_cluster_limit - initial_counts.get(name, 0))
                if rotation_regime == "AI_OFF_ROTATION":
                    if name == "AI_SEMI":
                        capacity = min(capacity, 3 - initial_counts.get(name, 0))
                    if name == "MEGA_TECH":
                        capacity = min(capacity, 2 - initial_counts.get(name, 0))
                nxt = {}
                for (filled, ai_added, etf_added), (score, selected_rows) in dp.items():
                    left = min(capacity, need - filled)
                    for normal_n in range(min(left, len(non_etf)) + 1):
                        for etf_n in range(min(left - normal_n, len(etfs)) + 1):
                            new_filled = filled + normal_n + etf_n
                            new_ai = ai_added + (normal_n + etf_n if name in AI_CLUSTERS else 0)
                            new_etf = etf_added + etf_n
                            if initial_ai + new_ai > ai_limit or initial_etf + new_etf > _MAX_ETF_IN_FINAL30:
                                continue
                            choice = (*non_etf[:normal_n], *etfs[:etf_n])
                            new_score = score + sum(float(r["score_final"]) for r in choice)
                            key = (new_filled, new_ai, new_etf)
                            previous = nxt.get(key)
                            search_diagnostics["evaluated_swaps"] += 1
                            if previous is None or new_score > previous[0]:
                                nxt[key] = (new_score, selected_rows + choice)
                dp = nxt
                if not dp:
                    break
            choices = [(score, rows) for (filled, _ai, _etf), (score, rows)
                       in dp.items() if filled == need]
            if not choices:
                continue
            for _score, chosen in sorted(choices, key=lambda item: -item[0]):
                trial = out + list(chosen)
                if not effective_final30_cap_violations(trial, constraints, rotation_regime):
                    out.extend(chosen)
                    added.extend(str(r["symbol"]) for r in chosen)
                    search_diagnostics["joint_refill_count"] = search_diagnostics.get("joint_refill_count", 0) + 1
                    search_diagnostics["joint_refill_slots"] = len(chosen)
                    return
        search_diagnostics["joint_refill_slots"] = 0

    fill_before_swap_or_drop()

    for _ in range(len(out)):
        replace_before_drop()
        violations = effective_final30_cap_violations(out, constraints, rotation_regime)
        if not violations:
            break
        counts = _cluster_counts(out)
        if "AI_TECH_COMBINED" in violations or "NON_TECH_MIN" in violations:
            offender = lambda row: (
                row.get("theme_cluster") or theme_cluster_for(str(row.get("symbol") or ""), row)
            ) in AI_CLUSTERS
        elif "AI_SEMI" in violations or "MEGA_TECH" in violations:
            target = "AI_SEMI" if "AI_SEMI" in violations else "MEGA_TECH"
            offender = lambda row: (
                row.get("theme_cluster") or theme_cluster_for(str(row.get("symbol") or ""), row)
            ) == target
        elif "SINGLE_CLUSTER" in violations:
            largest = max(counts, key=counts.get)
            offender = lambda row: (
                row.get("theme_cluster") or theme_cluster_for(str(row.get("symbol") or ""), row)
            ) == largest
        else:
            # Unknown policy violation: never approve an unverified list.
            break
        indices = [idx for idx, row in enumerate(out) if offender(row)]
        if not indices:
            break
        drop = min(indices, key=lambda idx: float(out[idx].get("score_final") or 0))
        dropped.append(str(out[drop].get("symbol") or ""))
        out.pop(drop)
        search_diagnostics["forced_deletions"] += 1

    # Repair may have deleted offenders AFTER the first joint-search (which
    # could have had zero free slots). Search the NEW roster with the actual
    # remaining capacity before diagnosing underfill; this also permits a
    # jointly cap-clean refill that cannot be reached one candidate at a time.
    if len(out) < finaln:
        fill_before_swap_or_drop()

    if not effective_final30_cap_violations(out, constraints, rotation_regime):
        seen = {str(row.get("symbol") or "") for row in out}
        # Revisit every previously blocked candidate after ANY successful
        # addition changes the true denominator or another cap's slack.
        while len(out) < finaln:
            changed = False
            for row in pool:
                if len(out) >= finaln:
                    break
                sym = str(row.get("symbol") or "")
                cluster = row.get("theme_cluster") or theme_cluster_for(sym, row)
                if not sym or sym in seen or cluster in blocked_clusters:
                    continue
                if effective_final30_cap_violations(out + [row], constraints, rotation_regime):
                    continue
                if sum(_is_etf_row(r) for r in out + [row]) > _MAX_ETF_IN_FINAL30:
                    continue
                out.append(row)
                seen.add(sym)
                added.append(sym)
                changed = True
            if not changed:
                break
    remaining = effective_final30_cap_violations(out, constraints, rotation_regime)
    # All filtered-out alternatives are accounted for in the PREP artifact.
    # A missing replacement must not silently turn a >=25-member normal tier
    # into a degraded underfill tier without explicit operator evidence.
    if len(out) < original_count:
        used = {str(row.get("symbol") or "").upper() for row in out}
        for row in pool:
            if str(row.get("symbol") or "").upper() in used:
                continue
            trial = out + [row]
            if effective_final30_cap_violations(trial, constraints, rotation_regime):
                reject("would_violate_effective_caps")
            elif sum(_is_etf_row(item) for item in trial) > _MAX_ETF_IN_FINAL30:
                reject("would_exceed_etf_cap")
            else:
                reject("not_selected_after_repair")
    present_symbols = {str(row.get("symbol") or "").upper() for row in out}
    initially_selected = {str(row.get("symbol") or "").upper() for row in selected}
    # A previously selected offender is not a newly available QUALIFIED
    # replacement merely because the cap repair had to remove it. The full
    # joint search above already tried adding it back if genuinely feasible.
    # Count only additional admitted candidates when diagnosing supply.
    unique_remaining = {
        str(row.get("symbol") or "").upper() for row in pool
        if str(row.get("symbol") or "").upper() not in present_symbols
        and str(row.get("symbol") or "").upper() not in initially_selected
    }
    # A zero-candidate joint search is still an exhausted supply, not an
    # unexplored possible combination. No search result is inferred from the
    # original roster's cardinality after a forced deletion.
    needed = max(0, finaln - len(out))
    if remaining:
        failure_reason = "no_cap_safe_roster"
    elif needed == 0:
        failure_reason = ""
    elif len(unique_remaining) < needed:
        failure_reason = "qualified_replacement_pool_exhausted"
    elif search_diagnostics.get("joint_search_complete"):
        # Feasible cardinalities have been checked exactly by cluster DP.
        # Eligible candidates exist, but no cap-clean joint completion does.
        failure_reason = "cap_constrained_no_feasible_expansion"
    else:
        failure_reason = "replacement_search_incomplete"
    return out, {
        "missing_target_slots": needed,
        "remaining_eligible_replacements": len(unique_remaining),
        "original_count": original_count,
        "original_cap_violations": original_violations,
        "replacement_pool_count": len(candidate_pool or []),
        "eligible_replacement_pool_count": len(pool),
        "replacement_rejection_reasons": replacement_rejections,
        "replacement_search": search_diagnostics,
        "dropped": dropped,
        "added": added,
        "cap_violations": remaining,
        "cluster_contract_ok": not remaining,
        "actual_final30_count": len(out),
        "repair_failure_reason": failure_reason,
    }

def _is_etf_row(row: dict) -> bool:
    return str(row.get("asset_type") or "").lower() == "etf" or str(row.get("symbol") or "").upper() in _CORE_ETFS

def _enforce_final30_etf_cap(selected: list[dict], sorted_pool: list[dict], finaln: int, max_etf: int, blocked_clusters: set[str] | None = None) -> list[dict]:
    blocked_clusters = blocked_clusters or set()
    kept: list[dict] = []
    dropped_symbols: set[str] = set()
    etf_count = 0
    for row in selected:
        if _is_etf_row(row):
            if etf_count >= max_etf:
                dropped_symbols.add(str(row.get("symbol") or ""))
                continue
            etf_count += 1
        kept.append(row)
    existing = {str(r.get("symbol") or "") for r in kept}
    for row in sorted_pool:
        if len(kept) >= finaln:
            break
        sym = str(row.get("symbol") or "")
        if not sym or sym in existing or sym in dropped_symbols:
            continue
        if row.get("theme_cluster") in blocked_clusters:
            continue
        if _is_etf_row(row):
            continue
        kept.append(row)
        existing.add(sym)
    return kept[:finaln]

def is_vcp_standby_only(row: dict) -> bool:
    """An armed, not-yet-broken-out VCP must not crowd out active BUY proofs."""
    return bool(
        row.get("entry_style_selected") == "vcp"
        and row.get("vcp_setup_armed_before_breakout") is True
    )

def prioritize_qualified_buy_candidates(rows: list[dict]) -> list[dict]:
    """Protect active verified BUY opportunity across the 50/30 capacity cut."""
    return sorted(
        rows, key=lambda row: (is_vcp_standby_only(row), -float(row.get("score_final") or 0.)),
    )


def choose_native_roster(broader_scored, *, constraints, rotation_regime, blocked_clusters, standby_capacity_priority, eligible_symbols):
    """Native selection flow after scoring/concentration penalty.
    
    eligible_symbols=None preserves diagnostic roster (Risk-Off or no valid ATR);
    otherwise use verified ATR intersection for all selection and refill.
    """
    finaln=30
    topk=50
    rotation_context={"rotation_regime":rotation_regime}
    if standby_capacity_priority:
        sorted_broader = prioritize_qualified_buy_candidates(broader_scored)
    else:
        sorted_broader = sorted(broader_scored, key=lambda r: -r["score_final"])

    # top50 선택 (ETF는 최대 5개까지)

    top50: list[dict] = []
    etf_count = 0
    for row in sorted_broader:
        if len(top50) >= topk:
            break
        is_etf = row.get("asset_type") == "etf" or row.get("symbol") in _CORE_ETFS
        if is_etf:
            # core ETF만 허용
            if row.get("symbol") not in _CORE_ETFS:
                continue
            if etf_count >= _MAX_ETF_IN_FINAL30:
                continue
            etf_count += 1
        top50.append(row)

    # top50이 topk 미만이면 non-ETF 종목으로 채움
    if len(top50) < topk:
        top50_syms = {r["symbol"] for r in top50}
        for row in sorted_broader:
            if len(top50) >= topk:
                break
            if row["symbol"] not in top50_syms:
                top50.append(row)
                top50_syms.add(row["symbol"])

    logger.info("[US_WATCHLIST][TOP50] rows=%d", len(top50))

    selection_top50=top50
    if eligible_symbols is not None:
        sorted_broader=[row for row in sorted_broader if row["symbol"] in eligible_symbols]
        selection_top50=[row for row in top50 if row["symbol"] in eligible_symbols]
    # final30: bucket champion selection.  Do not simply take top score rows;
    # regime quotas and cluster caps prevent AI/tech concentration during rotations.
    if standby_capacity_priority:
        top50_sorted = prioritize_qualified_buy_candidates(selection_top50)
        # Bucket selectors may internally re-rank by score. Exclude standby
        # rows from the primary active selection entirely, then allow the
        # existing cap-safe refill to take standby when capacity remains.
        active_top50 = [r for r in top50_sorted if not is_vcp_standby_only(r)]
        active_broader = [r for r in sorted_broader if not is_vcp_standby_only(r)]
        bucket_input = active_top50 if len(active_top50) >= finaln else active_broader
    else:
        top50_sorted = sorted(selection_top50, key=lambda r: -r["score_final"])
        bucket_input = top50_sorted if len(top50_sorted) >= finaln else sorted_broader
    final30, bucket_meta = select_bucket_champions(
        bucket_input,
        finaln,
        str(rotation_context.get("rotation_regime") or "NEUTRAL"),
        blocked_clusters=blocked_clusters,
    )
    fallback_meta = {"fallback_fill_used": False, "fallback_fill_count": 0, "fallback_fill_cap_safe": True}
    if len(final30) < finaln:
        before = len(final30)
        final30, fallback_meta = refill_under_cluster_caps(final30, sorted_broader, finaln, str(rotation_context.get("rotation_regime") or "NEUTRAL"), blocked_clusters, prefer_non_tech=True)
        fallback_meta["fallback_fill_used"] = fallback_meta.get("fallback_fill_used") or len(final30) > before

    final30 = _enforce_final30_etf_cap(final30[:finaln], sorted_broader, finaln, _MAX_ETF_IN_FINAL30, blocked_clusters)
    final30, etf_refill_meta = refill_under_cluster_caps(final30, sorted_broader, finaln, str(rotation_context.get("rotation_regime") or "NEUTRAL"), blocked_clusters, prefer_non_tech=True)
    _regime_overlay = constraints
    if constraints.get("market_regime") == "RISK_OFF":
        # RISK_OFF blocks new BUYs in the prep contract.  Preserve final30 as a
        # diagnostic/visibility artifact instead of deleting candidates because
        # the very tight RISK_OFF sector caps cannot be satisfied by an
        # underfilled list.
        regime_cap_meta = {
            "sector_cap_enforced": True,
            "risk_off_entry_block": True,
            "before_ai_tech_ratio": sum(
                1 for r in final30 if (r.get("theme_cluster") or theme_cluster_for(str(r.get("symbol") or ""), r)) in AI_CLUSTERS
            ) / max(1, finaln),
            "after_ai_tech_ratio": sum(
                1 for r in final30 if (r.get("theme_cluster") or theme_cluster_for(str(r.get("symbol") or ""), r)) in AI_CLUSTERS
            ) / max(1, finaln),
            "blocked_by_cluster_cap": [],
            "sector_cap_replacements": [],
            "cap_violations": [],
            "risk_off_cap_warning": "entry_blocked_but_final30_preserved",
        }
    else:
        # Keep the roster intact until replacement-first repair below. The
        # legacy target-slot pass deletes candidates before trying a swap.
        regime_cap_meta = {"sector_cap_enforced": True, "cap_violations": [],
                           "blocked_by_cluster_cap": [], "sector_cap_replacements": []}
    fallback_meta["fallback_fill_used"] = bool(fallback_meta.get("fallback_fill_used") or etf_refill_meta.get("fallback_fill_used"))
    fallback_meta["fallback_fill_count"] = int(fallback_meta.get("fallback_fill_count") or 0) + int(etf_refill_meta.get("fallback_fill_count") or 0)
    fallback_meta["fallback_fill_cap_safe"] = bool(fallback_meta.get("fallback_fill_cap_safe", True) and etf_refill_meta.get("fallback_fill_cap_safe", True))

    if constraints.get("market_regime") != "RISK_OFF":
        # The sector-cap stage uses target slots (30) when assembling the list.
        # Reassess *actual* 28/29 names at PREP admission, and repair by
        # score-ranked replacement/removal instead of blocking every BUY.
        # Do not bypass separate crash/data-quality/session safety gates.
        final30, actual_cap_repair = repair_final30_effective_caps(
            final30, sorted_broader, constraints, finaln,
            str(rotation_context.get("rotation_regime") or "NEUTRAL"), blocked_clusters,
        )
        regime_cap_meta["cap_violations"] = actual_cap_repair["cap_violations"]
        regime_cap_meta["cap_repair"] = actual_cap_repair
        regime_cap_meta["sector_cap_replacements"] = actual_cap_repair["added"]
        regime_cap_meta["blocked_by_cluster_cap"] = list(dict.fromkeys(
            list(regime_cap_meta.get("blocked_by_cluster_cap") or [])
            + actual_cap_repair["dropped"]
        ))
        logger.info("[US_FINAL30][EFFECTIVE_CAP_REPAIR] %s", actual_cap_repair)

    # rank 부여 + final30_scored 구성
    final30_scored: list[dict] = []
    for rank, row in enumerate(sorted(final30, key=lambda r: -r["score_final"]), start=1):
        scored = dict(row)
        scored["rank_final30"] = rank
        scored["reason_json"]["rank_final30"] = rank
        logger.info(
            "[US_DUAL_AGENT][EXPLAIN] symbol=%s rank=%d agent_a=%.4f agent_b=%.4f final=%.4f style=%s",
            scored["symbol"],
            rank,
            scored["agent_a_score"],
            scored["agent_b_score"],
            scored["score_final"],
            scored["entry_style_selected"],
        )
        final30_scored.append(scored)

    cluster_contract = validate_final30_cluster_contract(final30_scored, str(rotation_context.get("rotation_regime") or "NEUTRAL"))
    if constraints.get("market_regime") != "RISK_OFF":
        actual_violations = effective_final30_cap_violations(
            final30_scored, constraints,
            str(rotation_context.get("rotation_regime") or "NEUTRAL"),
        )
        regime_cap_meta["cap_violations"] = actual_violations
    if regime_cap_meta.get("cap_violations"):
        cluster_contract["cluster_contract_ok"] = False
        cluster_contract["final30_cluster_cap_clean"] = False
        cluster_contract["cap_violations"] = list(set(list(cluster_contract.get("cap_violations") or []) + list(regime_cap_meta.get("cap_violations") or [])))
    return final30_scored, top50, cluster_contract, regime_cap_meta, fallback_meta
