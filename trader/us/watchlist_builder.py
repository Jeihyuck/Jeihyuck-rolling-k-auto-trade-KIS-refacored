# -*- coding: utf-8 -*-
"""US Dual-Agent Watchlist Builder.

candidate_pool → broader_scored → top50 → final30 → final30_scored

Agent A: Universe Discovery / Market Score
Agent B: Strategy Entry Score

한국장 파일 import 금지.
"""
from __future__ import annotations

import logging
import math
import os
from typing import Any

from trader.us.rotation import (
    AI_CAP_CLUSTERS, AI_CLUSTERS, apply_cap_flags,
    classify_rotation_regime, cluster_caps_for_regime, compute_cluster_exposure,
    period_return, select_bucket_champions, theme_cluster_for,
)
from trader.us.symbols import resolve_quote_exchange

logger = logging.getLogger(__name__)

# 허용 ETF 최대 비율 (final30 중 최대 5개)
_MAX_ETF_IN_FINAL30 = 5

# 핵심 ETF 집합
_CORE_ETFS: set[str] = {"SPY", "QQQ", "QQQM", "SMH", "SOXX"}

AI_BASKET_SYMBOLS: tuple[str, ...] = (
    "NVDA", "AMD", "AVGO", "ARM", "MU", "TSM", "ASML", "AMAT", "LRCX", "PLTR", "MSFT", "META",
)
AI_BASKET_EXCHANGE_MAP: dict[str, str] = {
    "NVDA": "NASDAQ", "AMD": "NASDAQ", "AVGO": "NASDAQ", "ARM": "NASDAQ", "MU": "NASDAQ",
    "TSM": "NYSE", "ASML": "NASDAQ", "AMAT": "NASDAQ", "LRCX": "NASDAQ",
    "PLTR": "NASDAQ", "MSFT": "NASDAQ", "META": "NASDAQ",
}


def _env_float(key: str, default: float) -> float:
    try:
        return float(os.getenv(key, str(default)))
    except Exception:
        return default


def _env_int(key: str, default: int) -> int:
    try:
        return int(os.getenv(key, str(default)))
    except Exception:
        return default


def _safe_float(val: Any, default: float = 0.0) -> float:
    if val is None or val == "":
        return default
    try:
        return float(str(val).replace(",", ""))
    except Exception:
        return default


# ──────────────────────────────────────────────────────────────────────────────
# Agent A: Universe Discovery / Market Score
# ──────────────────────────────────────────────────────────────────────────────

_THEME_TAGS = {
    "ai_semiconductor_extended": "ai_semiconductor",
    "ai_platform_software": "ai_software",
    "data_center_infra": "data_center",
    "energy_power_ai": "ai_energy",
    "growth_liquidity_watch": "growth_liquidity",
    "core_etf": "etf",
    "manual_seed": "manual_seed",
}


def _compute_agent_a_score(row: dict) -> tuple[float, list[str]]:
    """Agent A: RS + volume + liquidity + sector_theme."""
    rs_20d_score = _safe_float(row.get("rs_20d_score"), 0.5)
    rs_60d_score = _safe_float(row.get("rs_60d_score"), 0.5)
    rs_120d_score = _safe_float(row.get("rs_120d_score"), 0.5)
    volume_accel_score = _safe_float(row.get("volume_accel_score"), 0.5)
    liquidity_score = _safe_float(row.get("liquidity_score"), 0.5)
    near_high_score = _safe_float(row.get("near_high_score"), 0.5)

    # Sector theme bonus
    source_tags = row.get("source_tags", [])
    theme_labels = []
    sector_theme_score = 0.5  # neutral default
    for tag in source_tags:
        label = _THEME_TAGS.get(tag)
        if label:
            theme_labels.append(label)
            if "ai" in label or "semiconductor" in label:
                sector_theme_score = max(sector_theme_score, 0.85)
            elif "data_center" in label or "energy" in label:
                sector_theme_score = max(sector_theme_score, 0.75)
            elif "growth" in label:
                sector_theme_score = max(sector_theme_score, 0.65)

    agent_a_score = round(
        0.30 * rs_60d_score
        + 0.20 * rs_20d_score
        + 0.15 * rs_120d_score
        + 0.15 * volume_accel_score
        + 0.10 * liquidity_score
        + 0.10 * sector_theme_score,
        4,
    )
    agent_a_score = max(0.0, min(1.0, agent_a_score))

    reasons: list[str] = []
    if rs_60d_score >= 0.7:
        reasons.append("rs_60d_top_decile")
    if liquidity_score >= 0.7:
        reasons.append("high_dollar_volume")
    if theme_labels:
        reasons.append(f"{theme_labels[0]}_theme")
    if near_high_score >= 0.8:
        reasons.append("near_52w_high")
    if volume_accel_score >= 0.7:
        reasons.append("volume_acceleration")

    return agent_a_score, reasons


# ──────────────────────────────────────────────────────────────────────────────
# Agent B: Strategy Entry Score
# ──────────────────────────────────────────────────────────────────────────────

def _compute_pb1_score(row: dict, daily_rows: list[dict]) -> float:
    """PB1 pullback 점수."""
    pullback_quality = _safe_float(row.get("pullback_quality"), 0.5)
    trend_score = _safe_float(row.get("trend_score"), 0.5)
    near_high_score = _safe_float(row.get("near_high_score"), 0.5)
    return round((pullback_quality * 0.5 + trend_score * 0.3 + near_high_score * 0.2), 4)


def _compute_momentum_score(row: dict) -> float:
    """Momentum 점수."""
    rs_20d_score = _safe_float(row.get("rs_20d_score"), 0.5)
    rs_60d_score = _safe_float(row.get("rs_60d_score"), 0.5)
    volume_accel_score = _safe_float(row.get("volume_accel_score"), 0.5)
    return round((rs_20d_score * 0.4 + rs_60d_score * 0.4 + volume_accel_score * 0.2), 4)


def _compute_pullback_score(row: dict) -> float:
    """Pullback 점수."""
    return _safe_float(row.get("pullback_quality"), 0.5)


def _compute_breakout_score(row: dict) -> float:
    """Breakout 점수: 고점 대비 근접 + 거래량 가속."""
    near_high = _safe_float(row.get("near_high_score"), 0.5)
    vol_accel = _safe_float(row.get("volume_accel_score"), 0.5)
    return round((near_high * 0.6 + vol_accel * 0.4), 4)


def _compute_vcp_score(row: dict) -> float:
    """VCP (Volatility Contraction Pattern) 점수."""
    atr_pct = _safe_float(row.get("atr_pct"), 0.05)
    trend_score = _safe_float(row.get("trend_score"), 0.5)
    # ATR이 낮을수록 VCP 가능성 높음
    atr_score = max(0.0, 1.0 - atr_pct / 0.10) if atr_pct < 0.10 else 0.0
    return round((atr_score * 0.5 + trend_score * 0.5), 4)


def _select_entry_style(
    row: dict,
    pb1_score: float,
    momentum_score: float,
    pullback_score: float,
    breakout_score: float,
    vcp_score: float | None = None,
) -> str:
    """Select among independently qualified entry styles.

    VCP requires confirmed Minervini-style contraction, trend-template and
    a verifiable pivot break; the score-only ATR proxy is NOT a VCP signal.
    Absence of that evidence keeps historical PB1/Momentum/Breakout behavior.
    """
    scores = {
        "momentum_pullback": momentum_score * 0.4 + pullback_score * 0.6,
        "breakout": breakout_score,
        "pb1_pullback": pb1_score,
        "momentum": momentum_score,
    }
    # Each standalone family is evaluated against its own evidence, *before*
    # comparing eligible candidates. With the opt-in enabled, a missing PREP
    # proof contract must NOT make Momentum/Breakout eligible by default.
    independent_mode = os.getenv("US_INDEPENDENT_MOMENTUM_BREAKOUT_ENABLED", "0") == "1"
    if independent_mode:
        proof_valid = (
            row.get("independent_entry_contract_v1") is True
            and row.get("entry_signal_proof_source") == "completed_daily_ohlcv"
        )
        if not proof_valid or row.get("momentum_pass") is not True:
            scores.pop("momentum", None)
            scores.pop("momentum_pullback", None)
        if not proof_valid or row.get("breakout_pass") is not True:
            scores.pop("breakout", None)
    verified_vcp_prep_proof = (
        os.getenv("US_MINERVINI_VCP_PROOF_ENABLED", "0") != "1"
        or (
            row.get("vcp_evidence_source") == "completed_daily_ohlcv"
            and _safe_float(row.get("vcp_daily_avg_volume20"), 0.0) > 0
        )
    )
    if (
        row.get("vcp_pass") is True
        and row.get("trend_template_pass") is True
        and verified_vcp_prep_proof
        and vcp_score is not None
    ):
        pivot = _safe_float(row.get("pivot_price"), 0.0)
        close = _safe_float(row.get("close") or row.get("price"), 0.0)
        arming_enabled = (
            os.getenv("US_VCP_PREBREAKOUT_ARMING_ENABLED", "0") == "1"
            and os.getenv("US_MINERVINI_VCP_PROOF_ENABLED", "0") == "1"
        )
        if arming_enabled:
            from trader.us.four_family_arbitration import verified_vcp_arming_eligibility
            verified, waiting_for_pivot = verified_vcp_arming_eligibility(row)
            if verified:
                scores["vcp"] = vcp_score
                row["vcp_setup_armed_before_breakout"] = bool(waiting_for_pivot)
            else:
                row.pop("vcp_setup_armed_before_breakout", None)
        elif pivot > 0 and close >= pivot:
            # Preserve unarmed legacy PREP selector behavior.
            scores["vcp"] = vcp_score
    if independent_mode:
        # Record *each* independently eligible style, not only the selected
        # winner. This is PREP observability, NOT another BUY order. Existing
        # US_STANDARD owner, per-symbol order key and risk guards remain shared.
        row["independent_eligible_entry_styles"] = sorted(scores)
        row["independent_arbitration_mode"] = "proof_first_one_order_per_symbol"
        row["independent_proof_status"] = {
            "momentum": bool(
                row.get("independent_entry_contract_v1") is True
                and row.get("entry_signal_proof_source") == "completed_daily_ohlcv"
                and row.get("momentum_pass") is True
            ),
            "breakout": bool(
                row.get("independent_entry_contract_v1") is True
                and row.get("entry_signal_proof_source") == "completed_daily_ohlcv"
                and row.get("breakout_pass") is True
            ),
            "vcp": bool(
                row.get("vcp_pass") is True
                and row.get("trend_template_pass") is True
                and "vcp" in scores
            ),
        }
    return max(scores, key=lambda k: scores[k])


def summarize_us_entry_style_funnel(
    broader_scored: list[dict],
    top50: list[dict],
    final30: list[dict],
) -> dict:
    """Observe four-family PREP proofs after #201 evaluators, without trading side effects.

    Proof absence (None/NOT_EVALUATED) and genuine evaluated false (0) must
    not be conflated. The authoritative independent proof status is computed
    by _select_entry_style on the upstream candidate row, after verifying
    completed-daily OHLCV provenance and the VCP pivot gate. Bare legacy
    *_pass booleans are never trusted as independent strategy proof.
    """
    def status(row: dict, family: str) -> bool | None:
        proof = row.get("independent_proof_status")
        valid_independent_source = (
            row.get("independent_entry_contract_v1") is True
            and row.get("entry_signal_proof_source") == "completed_daily_ohlcv"
        )
        valid_vcp_source = (
            row.get("vcp_evidence_source") == "completed_daily_ohlcv"
            and _safe_float(row.get("vcp_daily_avg_volume20"), 0.0) > 0
        )
        # Even the arbitration result is *not proof that a signal was
        # evaluated* if the upstream producer never produced valid evidence.
        if isinstance(proof, dict) and type(proof.get(family)) is bool:
            if family in {"momentum", "breakout"} and valid_independent_source:
                return proof[family]
            if family == "vcp" and valid_vcp_source:
                return proof[family]
        # Upstream signal producer may be enabled while arbitration is off.
        # In that case the completed-daily contract is still a valid signal
        # observation, but not evidence that an independent BUY was allowed.
        if family in {"momentum", "breakout"}:
            if (
                row.get("independent_entry_contract_v1") is True
                and row.get("entry_signal_proof_source") == "completed_daily_ohlcv"
                and type(row.get(family + "_pass")) is bool
            ):
                return row[family + "_pass"]
            return None
        if (
            row.get("vcp_evidence_source") != "completed_daily_ohlcv"
            or _safe_float(row.get("vcp_daily_avg_volume20"), 0.0) <= 0
            or type(row.get("vcp_pass")) is not bool
            or type(row.get("trend_template_pass")) is not bool
            or "pivot_price" not in row
        ):
            return None
        pivot = _safe_float(row.get("pivot_price"), 0.0)
        last = _safe_float(row.get("close") or row.get("price"), 0.0)
        if (
            os.getenv("US_VCP_PREBREAKOUT_ARMING_ENABLED", "0") == "1"
            and os.getenv("US_MINERVINI_VCP_PROOF_ENABLED", "0") == "1"
        ):
            from trader.us.four_family_arbitration import verified_vcp_arming_eligibility
            return verified_vcp_arming_eligibility(row)[0]
        return bool(
            row.get("vcp_pass") is True
            and row.get("trend_template_pass") is True
            and pivot > 0
            and last >= pivot
        )

    stages = {"broader_scored": broader_scored, "top50": top50, "final30": final30}
    result: dict[str, dict] = {}
    for stage, stage_rows in stages.items():
        stage_rows = stage_rows or []
        styles: dict[str, int] = {}
        for row in stage_rows:
            name = str(row.get("entry_style_selected") or "UNKNOWN").strip().lower()
            styles[name] = styles.get(name, 0) + 1
        evidence = {
            family: [s for row in stage_rows if (s := status(row, family)) is not None]
            for family in ("vcp", "momentum", "breakout")
        }
        coverage = {
            family: (
                "NOT_EVALUATED" if not votes
                else "COMPLETE" if len(votes) == len(stage_rows)
                else "PARTIAL"
            )
            for family, votes in evidence.items()
        }
        result[stage] = {
            "total": len(stage_rows),
            "styles": dict(sorted(styles.items())),
            **{
                family + "_proof_pass": sum(votes) if votes else None
                for family, votes in evidence.items()
            },
            "proof_evaluated_counts": {family: len(votes) for family, votes in evidence.items()},
            "proof_coverage": coverage,
        }
    return result


def _compute_agent_b_score(row: dict, daily_rows: list[dict]) -> tuple[float, list[str], str]:
    """Agent B: Strategy Entry Score."""
    pb1_score = _compute_pb1_score(row, daily_rows)
    momentum_score = _compute_momentum_score(row)
    pullback_score = _compute_pullback_score(row)
    breakout_score = _compute_breakout_score(row)
    vcp_score = _compute_vcp_score(row)
    trend_score = _safe_float(row.get("trend_score"), 0.5)

    agent_b_score = round(
        0.30 * pb1_score
        + 0.20 * momentum_score
        + 0.20 * pullback_score
        + 0.15 * breakout_score
        + 0.10 * trend_score
        + 0.05 * vcp_score,
        4,
    )
    agent_b_score = max(0.0, min(1.0, agent_b_score))

    entry_style = _select_entry_style(row, pb1_score, momentum_score, pullback_score, breakout_score, vcp_score)

    reasons: list[str] = []
    ma20 = row.get("ma20")
    ma50 = row.get("ma50")
    ma150 = row.get("ma150")
    price = _safe_float(row.get("price"))
    if ma20 and ma50 and ma150 and price > 0:
        if price > ma20 and price > ma50 and price > ma150:
            reasons.append("above_ma20_ma50_ma150")
    rs_20d = _safe_float(row.get("rs_20d"))
    rs_60d = _safe_float(row.get("rs_60d"))
    if rs_20d > 0.05 and rs_60d > 0.10:
        reasons.append("positive_momentum_20d_60d")
    pullback_pct = _safe_float(row.get("pullback_pct"))
    if -0.15 <= pullback_pct <= 0.05:
        reasons.append("pullback_within_15pct")
    if _safe_float(row.get("volume_accel_score")) >= 0.6:
        reasons.append("volume_acceleration")

    return agent_b_score, reasons, entry_style, pb1_score, momentum_score, pullback_score, breakout_score, trend_score, vcp_score


# ──────────────────────────────────────────────────────────────────────────────
# Final Score
# ──────────────────────────────────────────────────────────────────────────────

def _compute_final_score(agent_a_score: float, agent_b_score: float, liquidity_score: float, risk_score: float, row: dict | None = None, rotation_context: dict | None = None) -> float:
    agent_a_w = _env_float("US_AGENT_A_WEIGHT", 0.40)
    agent_b_w = _env_float("US_AGENT_B_WEIGHT", 0.45)
    liq_w = _env_float("US_LIQUIDITY_WEIGHT", 0.10)
    risk_w = _env_float("US_RISK_WEIGHT", 0.05)
    base = (
        agent_a_w * agent_a_score
        + agent_b_w * agent_b_score
        + liq_w * liquidity_score
        + risk_w * risk_score
    )
    if not row:
        return round(max(0.0, min(1.0, base)), 4)

    # Rotation-aware score overlay requested for US prep:
    # stock_momentum 35%, sector relative strength 25%, stock-vs-sector alpha 15%,
    # volume quality 10%, volatility-adjusted trend 10%, drawdown control 5%, minus concentration penalty.
    sector_rs = _safe_float(row.get("sector_relative_strength"), _safe_float(row.get("sector_rs_score"), 0.5))
    stock_alpha = _safe_float(row.get("stock_vs_sector_alpha"), _safe_float(row.get("rs_20d_score"), 0.5) - sector_rs + 0.5)
    volume_quality = _safe_float(row.get("volume_quality"), _safe_float(row.get("volume_accel_score"), 0.5))
    vol_adj_trend = _safe_float(row.get("volatility_adjusted_trend"), _safe_float(row.get("trend_score"), 0.5) * risk_score)
    drawdown_control = _safe_float(row.get("drawdown_control"), risk_score)
    stock_momentum = agent_b_score
    rotation_score = (
        0.35 * stock_momentum
        + 0.25 * sector_rs
        + 0.15 * max(0.0, min(1.0, stock_alpha))
        + 0.10 * volume_quality
        + 0.10 * vol_adj_trend
        + 0.05 * drawdown_control
    )
    score = 0.5 * base + 0.5 * rotation_score
    regime = str((rotation_context or {}).get("rotation_regime") or "NEUTRAL")
    cluster = theme_cluster_for(str(row.get("symbol") or ""), row)
    if regime == "AI_OFF_ROTATION" and cluster in AI_CAP_CLUSTERS:
        score -= 0.08
    return round(max(0.0, min(1.0, score)), 4)


def _compute_risk_score(row: dict) -> float:
    """낮은 ATR = 높은 risk score (안정적)."""
    atr_pct = _safe_float(row.get("atr_pct"), 0.05)
    if atr_pct <= 0.04:
        return 0.9
    elif atr_pct <= 0.06:
        return 0.8
    elif atr_pct <= 0.08:
        return 0.7
    elif atr_pct <= 0.12:
        return 0.6
    elif atr_pct <= 0.15:
        return 0.4
    else:
        return 0.2


# ──────────────────────────────────────────────────────────────────────────────
# Main builder
# ──────────────────────────────────────────────────────────────────────────────

def build_us_watchlist(
    *,
    trade_date: str,
    as_of_date: str | None = None,
    env: str,
    candidate_pool: list[dict],
    provider: Any,
    force_rebuild: bool = False,
    market_regime_constraints: dict | None = None,
) -> dict:
    """US Dual-Agent Watchlist 빌드.

    Args:
        trade_date: YYYY-MM-DD
        as_of_date: KIS dailyprice BYMD 기준일. None이면 trade_date와 동일.
        env: practice / live
        candidate_pool: build_us_candidate_pool()["rows"] 결과
        provider: USDataProvider 인스턴스
        force_rebuild: 캐시 무시 재빌드
        market_regime_constraints: prep_runner에서 1회 계산한 authoritative regime constraints

    Returns:
        watchlist result dict (broader_scored, top50, final30, final30_scored)
    """
    as_of_date = as_of_date or trade_date
    topk = _env_int("US_WATCHLIST_TOPK", 50)
    finaln = _env_int("US_WATCHLIST_FINALN", 30)

    logger.info("[US_WATCHLIST][START] candidate_pool=%d", len(candidate_pool))
    logger.info(
        "[US_WATCHLIST][DATE_POLICY] trade_date=%s as_of_date=%s",
        trade_date,
        as_of_date,
    )

    constraints = dict(market_regime_constraints or {
        "market_regime": "NEUTRAL",
        "max_ai_tech_ratio": 0.35,
        "max_single_cluster_ratio": 1.0,  # fallback-only: legacy/unit providers may not classify clusters.
        "sector_cap_enforced": True,
    })
    rotation_context = _build_rotation_context(provider, candidate_pool, as_of_date)
    logger.info(
        "[US_ROTATION][REGIME] rotation_regime=%s qqq_vs_spy_3d=%.4f smh_vs_spy_3d=%.4f dia_vs_spy_3d=%.4f rsp_vs_spy_3d=%.4f strongest=%s weakest=%s",
        rotation_context.get("rotation_regime"), rotation_context.get("qqq_vs_spy_3d", 0.0),
        rotation_context.get("smh_vs_spy_3d", 0.0), rotation_context.get("dia_vs_spy_3d", 0.0),
        rotation_context.get("rsp_vs_spy_3d", 0.0), rotation_context.get("strongest_sectors"), rotation_context.get("weakest_sectors"),
    )

    portfolio_cluster_weights: dict[str, Any] = {}
    blocked_clusters: set[str] = set()
    try:
        from trader.us.db.repos import load_positions
        positions = load_positions(as_of=trade_date)
        portfolio_cluster_weights = apply_cap_flags(compute_cluster_exposure(positions), str(rotation_context.get("rotation_regime") or "NEUTRAL"))
        blocked_clusters = {c for c, v in portfolio_cluster_weights.items() if v.get("over_cap")}
    except Exception as exc:
        logger.info("[US_ROTATION][PORTFOLIO_EXPOSURE][SKIP] %s", exc)

    broader_scored: list[dict] = []

    for row in candidate_pool:
        symbol = row.get("symbol", "")
        daily = []

        # Agent A
        agent_a_score, agent_a_reasons = _compute_agent_a_score(row)

        # Agent B
        (agent_b_score, agent_b_reasons, entry_style,
         pb1_score, momentum_score, pullback_score,
         breakout_score, trend_score, vcp_score) = _compute_agent_b_score(row, daily)

        # Risk
        risk_score = _compute_risk_score(row)
        liquidity_score = _safe_float(row.get("liquidity_score"), 0.5)

        # Final
        theme_cluster = theme_cluster_for(symbol, row)
        row["theme_cluster"] = theme_cluster
        score_final = _compute_final_score(agent_a_score, agent_b_score, liquidity_score, risk_score, row=row, rotation_context=rotation_context)

        # tech_score (종합 기술적 점수)
        tech_score = round(
            _safe_float(row.get("trend_score"), 0.5) * 0.4
            + _safe_float(row.get("rs_60d_score"), 0.5) * 0.3
            + _safe_float(row.get("near_high_score"), 0.5) * 0.3,
            4,
        )

        # reason_json
        reason_json = {
            "symbol": symbol,
            "rank_final30": 0,  # 나중에 갱신
            "score_final": score_final,
            "theme_cluster": theme_cluster,
            "rotation_regime": rotation_context.get("rotation_regime"),
            "agent_a": {
                "score": agent_a_score,
                "reasons": agent_a_reasons,
            },
            "agent_b": {
                "score": agent_b_score,
                "reasons": agent_b_reasons,
            },
            "risk": {
                "atr_pct": _safe_float(row.get("atr_pct")),
                "risk_score": risk_score,
            },
            "entry_style_selected": entry_style,
            "entry_style_raw": entry_style,
        }

        scored_row = {
            **row,
            "agent_a_score": agent_a_score,
            "agent_b_score": agent_b_score,
            "score_final": score_final,
            "tech_score": tech_score,
            "risk_score": risk_score,
            "pb1_score": pb1_score,
            "momentum_score": momentum_score,
            "pullback_score": pullback_score,
            "breakout_score": breakout_score,
            "vcp_score": vcp_score,
            "entry_style_selected": entry_style,
            "entry_style_raw": entry_style,
            "theme_cluster": theme_cluster,
            "rotation_regime": rotation_context.get("rotation_regime"),
            "reason_json": reason_json,
            "trade_date": trade_date,
            # candidate_score는 candidate_pool_builder에서 넘어옴
        }
        broader_scored.append(scored_row)

    if os.getenv("US_FOUR_FAMILY_FAIR_ARBITRATION_ENABLED", "0") == "1":
        from trader.us.four_family_arbitration import rank_verified_families
        broader_scored, independent_funnel = rank_verified_families(broader_scored)
        logger.info("[US_FOUR_FAMILY][FAIR_FUNNEL] %s", independent_funnel)
        if len(broader_scored) < finaln:
            # Keep all existing strict behavior outside practice and on an
            # empty cohort. A nonempty practice shortlist belongs to the
            # existing PREP contract, which owns entry eligibility.
            if env != "practice" or not broader_scored:
                raise RuntimeError(
                    f"US_FOUR_FAMILY_SIGNALS_UNDERFILLED qualified={len(broader_scored)} required={finaln}"
                )
            logger.warning(
                "[US_FOUR_FAMILY][PREP_SHORTLIST] qualified=%d target=%d "
                "policy=DEFER_TO_PREP_CONTRACT no_unqualified_refill=1",
                len(broader_scored), finaln,
            )

    _apply_concentration_penalty(broader_scored, finaln, str(rotation_context.get("rotation_regime") or "NEUTRAL"), blocked_clusters)
    logger.info("[US_DUAL_AGENT][SCORE] broader_scored=%d", len(broader_scored))

    # A pre-pivot VCP is an armed watch candidate, NOT yet an executable BUY.
    # Keep every qualified family, but fill limited candidate capacity using
    # actual confirmed non-VCP entry proofs before standby-only VCP setups.
    standby_capacity_priority = (
        os.getenv("US_VCP_PREBREAKOUT_ARMING_ENABLED", "0") == "1"
        and os.getenv("US_MINERVINI_VCP_PROOF_ENABLED", "0") == "1"
        and os.getenv("US_FOUR_FAMILY_FAIR_ARBITRATION_ENABLED", "0") == "1"
    )
    if standby_capacity_priority:
        from trader.us.four_family_arbitration import (
            is_vcp_standby_only, prioritize_qualified_buy_candidates,
        )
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

    # Preserve broader/top50 diagnostic observations. Only the Final30
    # eligibility/repair pool is narrowed, never backfill with known bad
    # ATR merely to hit a count. When none is valid, keep the old diagnostic
    # artifact and let strict validation explicitly enforce EXIT_ONLY.
    from trader.us.final30_quality import has_verified_positive_atr
    atr_valid_broader=[row for row in sorted_broader if has_verified_positive_atr(row)]
    atr_valid_top50=[row for row in top50 if has_verified_positive_atr(row)]
    atr_valid_count=len(atr_valid_broader)
    selection_top50=top50
    if env=="practice" and constraints.get("market_regime")!="RISK_OFF" and atr_valid_broader:
        sorted_broader=atr_valid_broader
        selection_top50=atr_valid_top50
    logger.info("[US_WATCHLIST][ATR_ELIGIBILITY] verified_positive=%d broader=%d diagnostic_only_if_zero=1",
                atr_valid_count,len(broader_scored))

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
    final30_cluster_counts = cluster_contract["final30_cluster_counts"]
    ai_count = sum(1 for r in final30_scored if r.get("theme_cluster") in AI_CLUSTERS)
    final30_cap_violations = list(cluster_contract.get("cap_violations") or [])
    logger.info(
        "[US_ROTATION][FINAL30] rotation_regime=%s final30_cluster_counts=%s final30_ai_tech_ratio=%.4f cap_violations=%s blocked_by_cluster_cap=%s selected_by_bucket_champion=%s",
        rotation_context.get("rotation_regime"), final30_cluster_counts, ai_count / max(1, len(final30_scored)),
        final30_cap_violations + [c for c, v in portfolio_cluster_weights.items() if v.get("over_cap")], sorted(blocked_clusters),
        bool((bucket_meta or {}).get("selected_by_bucket_champion")),
    )

    strategy_funnel = summarize_us_entry_style_funnel(
        broader_scored, top50, final30_scored,
    )
    logger.info(
        "[US_STRATEGY_FUNNEL][PREP] trade_date=%s broader=%s top50=%s final30=%s",
        trade_date,
        strategy_funnel["broader_scored"],
        strategy_funnel["top50"],
        strategy_funnel["final30"],
    )

    logger.info(
        "[US_WATCHLIST][STAGE_COUNTS] upstream_universe=%d filtered_universe=%d"
        " candidate_pool=%d broader_scored=%d top50=%d final30=%d",
        len(candidate_pool),
        len(candidate_pool),
        len(candidate_pool),
        len(broader_scored),
        len(top50),
        len(final30_scored),
    )

    return {
        "trade_date": trade_date,
        "env": env,
        "status": "OK" if cluster_contract.get("cluster_contract_ok") else "FAILED_CLUSTER_CAP_CONTRACT",
        "broader_scored_count": len(broader_scored),
        "atr_valid_candidate_count": atr_valid_count,
        "top50_count": len(top50),
        "final30_count": len(final30),
        "final30_scored_count": len(final30_scored),
        "broader_scored": broader_scored,
        "strategy_funnel": strategy_funnel,
        "top50_scored": top50,
        "final30": final30,
        "final30_scored": final30_scored,
        "rotation_regime": rotation_context.get("rotation_regime"),
        "rotation_context": rotation_context,
        "final30_cluster_counts": final30_cluster_counts,
        "final30_ai_tech_ratio": ai_count / max(1, len(final30_scored)),
        "portfolio_cluster_weights": portfolio_cluster_weights,
        "cap_violations": final30_cap_violations + [c for c, v in portfolio_cluster_weights.items() if v.get("over_cap")],
        "blocked_by_cluster_cap": sorted(set(blocked_clusters) | set(regime_cap_meta.get("blocked_by_cluster_cap") or [])),
        "sector_cap_enforced": True,
        "sector_cap_replacements": regime_cap_meta.get("sector_cap_replacements", []),
        "market_regime_constraints": constraints,
        "market_state_overlay": constraints,
        "selected_by_bucket_champion": bool((bucket_meta or {}).get("selected_by_bucket_champion")),
        "cluster_contract_ok": bool(cluster_contract.get("cluster_contract_ok")),
        "final30_cluster_cap_clean": bool(cluster_contract.get("final30_cluster_cap_clean")),
        **fallback_meta,
    }


def _build_rotation_context(provider: Any, candidate_pool: list[dict], as_of_date: str) -> dict[str, Any]:
    symbols = ["SPY", "QQQ", "SMH", "DIA", "IWM", "RSP", "XLK", "XLI", "XLF", "XLV", "XLP", "XLU", "XLE"]
    returns: dict[str, dict[int, float]] = {}
    missing_symbols: list[str] = []
    symbol_quality: dict[str, str] = {}
    for sym in symbols:
        exchange = resolve_quote_exchange(sym)
        closes: list[float] = []
        try:
            if callable(getattr(provider, "get_completed_daily_prices", None)) and getattr(getattr(provider, "get_completed_daily_prices", None), "__module__", "") != "unittest.mock":
                rows = provider.get_completed_daily_prices(sym, exchange, trade_date=as_of_date, required_bars=260, allow_http_sync=True)
            else:
                rows = provider.get_daily_prices(sym, exchange, as_of_date=as_of_date)
            closes = [_safe_float(r.get("close") or r.get("price")) for r in (rows or []) if _safe_float(r.get("close") or r.get("price")) > 0]
        except Exception as exc:
            logger.warning("[US_ROTATION][BENCHMARK_DATA_MISSING] symbol=%s exchange=%s error=%s", sym, exchange, exc)
            closes = []
        if len(closes) <= 3:
            missing_symbols.append(sym)
            symbol_quality[sym] = "missing_or_insufficient"
        else:
            symbol_quality[sym] = "ok"
        returns[sym] = {d: period_return(closes, d) for d in (1, 3, 5, 20)}

    ai_basket_returns: dict[str, float] = {}
    ai_missing: list[str] = []
    for sym in AI_BASKET_SYMBOLS:
        exchange = AI_BASKET_EXCHANGE_MAP.get(sym, "NASDAQ")
        closes: list[float] = []
        try:
            if callable(getattr(provider, "get_completed_daily_prices", None)) and getattr(getattr(provider, "get_completed_daily_prices", None), "__module__", "") != "unittest.mock":
                rows = provider.get_completed_daily_prices(sym, exchange, trade_date=as_of_date, required_bars=260, allow_http_sync=True)
            else:
                rows = provider.get_daily_prices(sym, exchange, as_of_date=as_of_date)
            closes = [_safe_float(r.get("close") or r.get("price")) for r in (rows or []) if _safe_float(r.get("close") or r.get("price")) > 0]
        except Exception as exc:
            logger.warning("[US_ROTATION][AI_BASKET_DATA_MISSING] symbol=%s exchange=%s error=%s", sym, exchange, exc)
            closes = []
        if len(closes) <= 3:
            ai_missing.append(sym)
            continue
        ai_basket_returns[sym] = period_return(closes, 3)
    ai_basket_3d = sum(ai_basket_returns.values()) / len(ai_basket_returns) if ai_basket_returns else None
    ai_basket_status = "ok" if ai_basket_returns else "unavailable"

    ctx = classify_rotation_regime(returns, ai_basket_3d=ai_basket_3d)
    core_rel = {k: float(ctx.get(f"{k.lower()}_vs_spy_3d", 0.0) or 0.0) for k in ("QQQ", "SMH", "DIA", "RSP")}
    zero_relative_return_symbols = [k for k, v in core_rel.items() if abs(v) < 1e-12]
    rotation_context_suspect = len(zero_relative_return_symbols) == 4
    ai_basket_suspect = bool(ai_basket_returns) and all(abs(float(v or 0.0)) < 1e-12 for v in ai_basket_returns.values())
    policy = os.getenv("US_ROTATION_SUSPECT_POLICY", "block").strip().lower() or "block"
    if len([s for s in ("SPY", "QQQ", "SMH", "DIA", "RSP") if s in missing_symbols]) >= 2:
        ctx["rotation_regime"] = "UNKNOWN"
    elif rotation_context_suspect and policy == "conservative":
        ctx["rotation_regime"] = "CONSERVATIVE_ROTATION"
    ctx["benchmark_returns"] = returns
    ctx["benchmark_exchange_map"] = {sym: resolve_quote_exchange(sym) for sym in symbols}
    ctx["benchmark_data_quality"] = "ok" if not missing_symbols else "degraded"
    ctx["benchmark_symbol_quality"] = symbol_quality
    ctx["missing_symbols"] = missing_symbols
    ctx["ai_basket_symbols"] = list(AI_BASKET_SYMBOLS)
    ctx["ai_basket_returns_3d"] = ai_basket_returns
    ctx["ai_basket_3d"] = ai_basket_3d
    ctx["ai_basket_status"] = ai_basket_status
    ctx["ai_basket_missing_symbols"] = ai_missing
    ctx["regime_confidence"] = 0.5 if missing_symbols or ai_basket_status == "unavailable" else 1.0
    ctx["rotation_context_suspect"] = rotation_context_suspect
    ctx["ai_basket_suspect"] = ai_basket_suspect
    ctx["zero_relative_return_symbols"] = zero_relative_return_symbols
    ctx["rotation_suspect_policy"] = policy
    logger.warning("[US_ROTATION][DATA_QUALITY] benchmark_data_quality=%s rotation_context_suspect=%s ai_basket_suspect=%s missing_symbols=%s zero_relative_return_symbols=%s policy=%s", ctx.get("benchmark_data_quality"), rotation_context_suspect, ai_basket_suspect, missing_symbols, zero_relative_return_symbols, policy)
    ctx["cluster_caps"] = cluster_caps_for_regime(str(ctx.get("rotation_regime") or "NEUTRAL"))
    return ctx


def _apply_concentration_penalty(rows: list[dict], finaln: int, regime: str, blocked_clusters: set[str] | None = None) -> None:
    """Apply score penalties before final bucket selection.

    If one theme cluster would dominate more than 35% of the provisional top30,
    reduce that cluster's score. In AI_OFF_ROTATION, AI-cap clusters receive an
    additional haircut, and clusters already over portfolio cap are marked as
    blocked for new buys.
    """
    blocked_clusters = blocked_clusters or set()
    provisional = sorted(rows, key=lambda r: float(r.get("score_final") or 0.0), reverse=True)[:finaln]
    counts: dict[str, int] = {}
    for row in provisional:
        c = row.get("theme_cluster") or theme_cluster_for(str(row.get("symbol") or ""), row)
        counts[c] = counts.get(c, 0) + 1
    crowded = {c for c, n in counts.items() if n / max(1, finaln) > 0.35}
    for row in rows:
        cluster = row.get("theme_cluster") or theme_cluster_for(str(row.get("symbol") or ""), row)
        penalty = 0.0
        reasons = []
        if cluster in crowded:
            penalty += 0.03
            reasons.append("cluster_over_35pct_provisional_top30")
        if regime == "AI_OFF_ROTATION" and cluster in AI_CAP_CLUSTERS:
            penalty += 0.04
            reasons.append("ai_off_rotation_ai_cluster_haircut")
        if cluster in blocked_clusters:
            penalty += 1.0
            row["blocked_by_cluster_cap"] = True
            reasons.append("portfolio_cluster_cap_exceeded")
        if penalty:
            row["concentration_penalty"] = round(penalty, 4)
            row["concentration_penalty_reasons"] = reasons
            row["score_final"] = round(max(0.0, float(row.get("score_final") or 0.0) - penalty), 4)
            if isinstance(row.get("reason_json"), dict):
                row["reason_json"]["concentration_penalty"] = row["concentration_penalty"]
                row["reason_json"]["concentration_penalty_reasons"] = reasons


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


def enforce_regime_sector_caps(selected: list[dict], candidate_pool: list[dict], constraints: dict, finaln: int) -> tuple[list[dict], dict[str, Any]]:
    max_ai = float((constraints or {}).get("max_ai_tech_ratio", 1.0))
    max_single = float((constraints or {}).get("max_single_cluster_ratio", 1.0))
    regime = str((constraints or {}).get("market_regime") or "NEUTRAL")
    before = list(selected or [])
    before_ai = sum(1 for r in before if (r.get("theme_cluster") or theme_cluster_for(str(r.get("symbol") or ""), r)) in AI_CLUSTERS) / max(1, finaln)
    if regime == "RISK_OFF":
        return before[:finaln], {
            "sector_cap_enforced": True,
            "risk_off_entry_block": True,
            "blocked_by_cluster_cap": [],
            "sector_cap_replacements": [],
            "cap_violations": [],
            "before_ai_tech_ratio": before_ai,
            "after_ai_tech_ratio": before_ai,
            "risk_off_cap_warning": "entry_blocked_but_final30_preserved",
        }
    blocked: list[str] = []
    replacements: list[str] = []
    removed_violation_reasons: set[str] = set()
    out = sorted(before, key=lambda r: float(r.get("score_final") or 0), reverse=True)
    def ratios(rows):
        counts = _cluster_counts(rows); total=max(1,finaln); ai=sum(counts.get(c,0) for c in AI_CLUSTERS)/total; single=max(counts.values() or [0])/total; return ai,single,counts
    while out:
        ai,single,counts = ratios(out)
        if ai <= max_ai and single <= max_single: break
        if ai > max_ai:
            removed_violation_reasons.add("AI_TECH_COMBINED")
            idxs=[i for i,r in enumerate(out) if (r.get("theme_cluster") or theme_cluster_for(str(r.get("symbol") or ""), r)) in AI_CLUSTERS]
        else:
            removed_violation_reasons.add("SINGLE_CLUSTER")
            worst=max(counts, key=counts.get); idxs=[i for i,r in enumerate(out) if (r.get("theme_cluster") or theme_cluster_for(str(r.get("symbol") or ""), r))==worst]
        if not idxs: break
        idx=min(idxs, key=lambda i: float(out[i].get("score_final") or 0))
        blocked.append(str(out[idx].get("symbol") or "")); out.pop(idx)
    used={str(r.get("symbol") or "") for r in out}
    for row in sorted(candidate_pool or [], key=lambda r: float(r.get("score_final") or 0), reverse=True):
        if len(out) >= finaln: break
        sym=str(row.get("symbol") or "")
        if not sym or sym in used: continue
        cluster=row.get("theme_cluster") or theme_cluster_for(sym,row)
        if cluster in AI_CLUSTERS and ratios(out+[row])[0] > max_ai: continue
        if ratios(out+[row])[1] > max_single: continue
        # Prefer replacements from non-AI defensive/cyclical clusters when caps are tight.
        out.append(row); used.add(sym); replacements.append(sym)
    after_ai = ratios(out)[0]
    cap_violations=[]
    ai,single,_=ratios(out)
    if ai > max_ai: cap_violations.append("AI_TECH_COMBINED")
    if single > max_single: cap_violations.append("SINGLE_CLUSTER")
    if len(out) < finaln and blocked:
        cap_violations.extend([r for r in sorted(removed_violation_reasons) if r not in cap_violations])
    logger.info("[US_SECTOR_CAP][ENFORCED] market_regime=%s before_ai_tech_ratio=%.4f after_ai_tech_ratio=%.4f max_ai_tech_ratio=%.4f blocked=%s replacements=%s", regime, before_ai, after_ai, max_ai, blocked, replacements)
    if cap_violations:
        logger.warning("[US_SECTOR_CAP][FAILED] market_regime=%s reason=replacement_pool_insufficient cap_violations=%s blocked=%s replacements=%s", regime, cap_violations, blocked, replacements)
    return out[:finaln], {"sector_cap_enforced": True, "before_ai_tech_ratio": before_ai, "after_ai_tech_ratio": after_ai, "blocked_by_cluster_cap": blocked, "sector_cap_replacements": replacements, "cap_violations": cap_violations}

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
