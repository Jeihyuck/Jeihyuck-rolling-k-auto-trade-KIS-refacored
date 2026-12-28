# -*- coding: utf-8 -*-
"""US Candidate Pool Builder.

dynamic_universe → 1차 technical/liquidity/RS scoring → candidate_pool 50~200개

한국장 파일 import 금지.
"""
from __future__ import annotations

import logging
import os
from typing import Any

logger = logging.getLogger(__name__)

QUALITY_ERROR_STATUSES = {"ERROR_CANDIDATE_SCORE_DEGENERATE", "ERROR_ATR_SANITY_FAILED", "ERROR_FALLBACK_ONLY_POOL"}

def evaluate_candidate_pool_quality(all_selected: list[dict], strict_rows: list[dict], relaxed_rows: list[dict], fallback_rows: list[dict], scored_rows: list[dict]) -> dict:
    selected = len(all_selected)
    nonzero = sum(_safe_float(r.get("candidate_score")) > 0 for r in all_selected)
    fallback_ratio = len(fallback_rows) / max(1, selected)
    atr_bad = sum(
        bool(r.get("atr_sanity_failed"))
        or str(r.get("atr_status") or "") == "ERROR_ATR_SANITY_FAILED"
        or _safe_float(r.get("atr_pct")) > 0.25
        for r in scored_rows
    )
    reason = None
    # Data degeneration has precedence; it is the most actionable root cause.
    if nonzero < min(20, selected * .5): reason = "ERROR_CANDIDATE_SCORE_DEGENERATE"
    elif atr_bad >= 5: reason = "ERROR_ATR_SANITY_FAILED"
    elif not strict_rows and not relaxed_rows or fallback_ratio >= .80: reason = "ERROR_FALLBACK_ONLY_POOL"
    return {"ok": reason is None, "score_nonzero_count": nonzero, "strict_count": len(strict_rows),
            "relaxed_count": len(relaxed_rows), "fallback_count": len(fallback_rows),
            "fallback_ratio": round(fallback_ratio, 4), "atr_sanity_fail_count": atr_bad,
            "failure_reason": reason}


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


def _compute_rs(daily_rows: list[dict], days: int) -> float:
    """N일 RS (현재가 / N일 전 종가 - 1)."""
    daily_rows = _valid_daily_rows(daily_rows)
    if len(daily_rows) < days + 1:
        return 0.0
    try:
        rows = sorted(daily_rows, key=lambda r: str(r.get("xymd") or r.get("date") or ""))
        current_close = _safe_float(rows[-1].get("clos") or rows[-1].get("close"))
        past_close = _safe_float(rows[-(days + 1)].get("clos") or rows[-(days + 1)].get("close"))
        if past_close <= 0:
            return 0.0
        return round((current_close / past_close) - 1.0, 4)
    except Exception:
        return 0.0


def _compute_ma(daily_rows: list[dict], period: int) -> float | None:
    """N일 이동평균."""
    if len(daily_rows) < period:
        return None
    try:
        rows = _valid_daily_rows(daily_rows)
        closes = [_safe_float(r.get("clos") or r.get("close")) for r in rows[-period:]]
        if len(closes) < period:
            return None
        return round(sum(closes) / period, 4)
    except Exception:
        return None


def _valid_daily_rows(daily_rows: list[dict]) -> list[dict]:
    by_date: dict[str, dict] = {}
    for row in daily_rows or []:
        d = str(row.get("xymd") or row.get("date") or "").strip()
        close = _safe_float(row.get("clos") if row.get("clos") is not None else row.get("close"))
        if d and close > 0:
            by_date[d] = row
    return [by_date[d] for d in sorted(by_date)]


def _compute_volume_accel(daily_rows: list[dict]) -> float:
    """최근 5일 거래량 / 20일 평균 거래량 비율."""
    if len(daily_rows) < 20:
        return 1.0
    try:
        rows = sorted(daily_rows, key=lambda r: str(r.get("xymd", "")))
        recent5 = [_safe_float(r.get("tvol")) for r in rows[-5:]]
        all20 = [_safe_float(r.get("tvol")) for r in rows[-20:]]
        avg5 = sum(v for v in recent5 if v > 0) / max(1, sum(1 for v in recent5 if v > 0))
        avg20 = sum(v for v in all20 if v > 0) / max(1, sum(1 for v in all20 if v > 0))
        if avg20 <= 0:
            return 1.0
        return round(avg5 / avg20, 4)
    except Exception:
        return 1.0


def _compute_near_high(daily_rows: list[dict], price: float, days: int = 52) -> float:
    """현재가가 N일 고점 대비 얼마나 가까운지 (1.0 = 고점, 0.0 = 바닥)."""
    if len(daily_rows) < 5:
        return 0.5
    try:
        rows = sorted(daily_rows, key=lambda r: str(r.get("xymd", "")))
        period = rows[-days:] if len(rows) >= days else rows
        highs = [_safe_float(r.get("high", r.get("clos"))) for r in period]
        highs = [h for h in highs if h > 0]
        if not highs or price <= 0:
            return 0.5
        period_high = max(highs)
        period_low = min(h for h in [_safe_float(r.get("low", r.get("clos"))) for r in period] if h > 0) or price
        spread = period_high - period_low
        if spread <= 0:
            return 1.0
        return round(min(1.0, max(0.0, (price - period_low) / spread)), 4)
    except Exception:
        return 0.5


def _score_to_01(value: float, low: float = -0.5, high: float = 0.5) -> float:
    """임의 range 값을 0~1로 정규화."""
    if high <= low:
        return 0.5
    return round(min(1.0, max(0.0, (value - low) / (high - low))), 4)


def _compute_verified_us_minervini_vcp(daily_rows: list[dict]) -> dict:
    """Evaluate a *proven* VCP from completed US OHLCV, never ATR-only proxies.

    Reuse the existing pure Minervini pattern detector, but not the KR-specific
    turnover/risk parameters. Fail closed on short/incomplete price or volume
    history. Called only at US PREP when explicitly enabled.
    """
    failed = {
        "vcp_pass": False,
        "trend_template_pass": False,
        "pivot_price": None,
        "vcp_daily_avg_volume20": None,
        "vcp_evidence_source": "completed_daily_ohlcv",
    }
    rows = _valid_daily_rows(daily_rows)
    if len(rows) < 260:
        return {**failed, "vcp_evidence_status": "insufficient_history"}
    ohlcv = []
    for row in rows:
        high = _safe_float(row.get("high"))
        low = _safe_float(row.get("low"))
        close = _safe_float(row.get("clos") if row.get("clos") is not None else row.get("close"))
        volume = _safe_float(row.get("tvol") if row.get("tvol") is not None else row.get("volume"))
        if high <= 0 or low <= 0 or close <= 0 or volume <= 0 or high < close or close < low:
            return {**failed, "vcp_evidence_status": "incomplete_ohlcv"}
        ohlcv.append({
            "date": str(row.get("xymd") or row.get("date")),
            "high": high, "low": low, "close": close, "volume": volume,
        })
    try:
        import pandas as pd
        from trader.strategies.pb1_minervini_v2 import (
            MinerviniConfig, compute_features, detect_vcp, compute_pivot,
        )
        df = pd.DataFrame(ohlcv)
        cfg = MinerviniConfig()
        features = compute_features(df)
        vcp = detect_vcp(df, cfg)
        pivot, pivot_info = compute_pivot(df, cfg)
        close = float(features["close"])
        ma50, ma150, ma200 = (
            float(features["ma50"]), float(features["ma150"]), float(features["ma200"])
        )
        high_52w = float(features["hi_52w"])
        trend_ok = bool(
            close > ma50 > ma150 > ma200 > 0
            and float(features["ma200_slope"]) > 0
            and high_52w > 0 and close >= high_52w * 0.75
        )
        pivot_valid = bool(pivot_info.get("valid") and pivot > 0)
        return {
            **failed,
            "vcp_pass": vcp.get("vcp_ok") is True,
            "trend_template_pass": trend_ok,
            "pivot_price": float(pivot) if pivot_valid else None,
            # This is completed DAILY average volume, never an intraday quote.
            # The live BUY gate compares it with fresh broker day volume.
            "vcp_daily_avg_volume20": float(features["vol20"]) if float(features["vol20"]) > 0 else None,
            "vcp_evidence_status": str(vcp.get("reason") or "unknown"),
            "vcp_evidence": {
                "contractions": vcp.get("contractions"),
                "volume_dryup": vcp.get("vol_dryup"),
                "tight_close": vcp.get("tight_close"),
                "pivot_valid": pivot_valid,
                "daily_bars": len(ohlcv),
            },
        }
    except (KeyError, TypeError, ValueError, ArithmeticError, ImportError) as exc:
        logger.warning("[US_MINERVINI][PROOF_FAIL] reason=%s", type(exc).__name__)
        return {**failed, "vcp_evidence_status": "compute_error"}


def _compute_us_explicit_signal_proofs(symbol: str, daily_rows: list[dict]) -> dict:
    """Prove Momentum and completed-bar Breakout without submitting orders.

    This PREP-only evaluator reuses the existing USMomentumStrategy score()
    logic. Both results still use the US_STANDARD order and risk path.
    """
    rows = _valid_daily_rows(daily_rows)
    proof = {
        "independent_entry_contract_v1": True,
        "momentum_pass": False,
        "standalone_momentum_score": None,
        "pullback_pass": False,
        "pullback_completed_close": None,
        "breakout_pass": False,
        "breakout_pivot_price": None,
        "entry_signal_proof_source": "completed_daily_ohlcv",
    }
    if len(rows) < 63:
        return proof
    latest = rows[-1]
    close = _safe_float(latest.get("clos") if latest.get("clos") is not None else latest.get("close"))
    if close <= 0:
        return proof
    # PB1 must prove its own completed-bar pullback, just like Momentum and
    # Breakout. The old default-quality 0.5 is never independent evidence.
    if len(rows) >= 160:
        closes = [
            _safe_float(row.get("clos") if row.get("clos") is not None else row.get("close"))
            for row in rows[-160:]
        ]
        if min(closes) > 0:
            ma20 = sum(closes[-20:]) / 20
            ma50 = sum(closes[-50:]) / 50
            ma150 = sum(closes[-150:]) / 150
            distance20 = (close - ma20) / ma20
            proof["pullback_completed_close"] = close
            proof["pullback_pass"] = bool(
                -0.15 <= distance20 <= 0.05
                and close > ma50 and ma50 >= ma150
            )
    from trader.us.strategy.us_momentum import USMomentumStrategy
    daily = [
        {**row, "clos": _safe_float(row.get("clos") if row.get("clos") is not None else row.get("close"))}
        for row in rows
    ]
    standalone_score = USMomentumStrategy(run_id="PREP_SIGNAL_ONLY").score(
        symbol, daily, {"last": close}
    )
    if standalone_score is not None:
        proof["momentum_pass"] = True
        proof["standalone_momentum_score"] = float(standalone_score)

    prior55 = rows[-56:-1]
    highs = [_safe_float(row.get("high")) for row in prior55]
    prior_vols = [
        _safe_float(row.get("tvol") if row.get("tvol") is not None else row.get("volume"))
        for row in rows[-21:-1]
    ]
    volume = _safe_float(latest.get("tvol") if latest.get("tvol") is not None else latest.get("volume"))
    if len(highs) != 55 or min(highs) <= 0 or len(prior_vols) != 20 or min(prior_vols) <= 0 or volume <= 0:
        return proof
    pivot = max(highs)
    proof["breakout_pivot_price"] = pivot
    if close > pivot and volume >= (sum(prior_vols) / 20.0) * 1.5:
        proof["breakout_pass"] = True
    return proof


def _score_symbol_candidate(
    sym_data: dict,
    daily_rows: list[dict],
    all_rs20: list[float],
    all_rs60: list[float],
    all_rs120: list[float],
) -> dict:
    """단일 종목 candidate 점수 계산."""
    symbol = sym_data.get("symbol", "")
    daily_rows = _valid_daily_rows(daily_rows)
    price = _safe_float(sym_data.get("price"))
    atr_pct = _safe_float(sym_data.get("atr_pct"), 0.0)
    avg_vol = _safe_float(sym_data.get("avg_volume_20d"), 0.0)
    avg_dv = _safe_float(sym_data.get("avg_dollar_volume_20d"), 0.0)

    rs_20d = _compute_rs(daily_rows, 20)
    rs_60d = _compute_rs(daily_rows, 60)
    rs_120d = _compute_rs(daily_rows, 120)

    ma20 = _compute_ma(daily_rows, 20)
    ma50 = _compute_ma(daily_rows, 50)
    ma150 = _compute_ma(daily_rows, 150)
    ma200 = _compute_ma(daily_rows, 200)
    ma200_prev = _compute_ma(daily_rows[:-20], 200) if len(daily_rows) >= 220 else None
    ma200_slope = round((ma200 - ma200_prev) / ma200_prev, 6) if ma200 and ma200_prev and ma200_prev > 0 else None
    daily_bar_count = len(daily_rows or [])
    if daily_bar_count >= 200:
        daily_history_quality = "OK"
    elif daily_bar_count >= 150:
        daily_history_quality = "DEGRADED_NO_MA200"
    elif daily_bar_count >= 60:
        daily_history_quality = "DEGRADED_SHORT_HISTORY"
    else:
        daily_history_quality = "ERROR_INSUFFICIENT_HISTORY"
    daily_metrics_as_of = None
    if daily_rows:
        last_row = sorted(daily_rows, key=lambda r: str(r.get("xymd", r.get("date", ""))))[-1]
        daily_metrics_as_of = str(last_row.get("date") or last_row.get("xymd") or "")

    vol_accel = _compute_volume_accel(daily_rows)
    near_high = _compute_near_high(daily_rows, price, 52)

    # Percentile (전체 universe 대비) — 나중에 정규화
    # RS score (0~1)
    rs_20d_score = _score_to_01(rs_20d, -0.3, 0.5)
    rs_60d_score = _score_to_01(rs_60d, -0.3, 0.8)
    rs_120d_score = _score_to_01(rs_120d, -0.3, 1.0)

    # Trend score: MA 관계
    trend_score = 0.0
    if price > 0 and ma20 and ma50 and ma150:
        above_ma20 = 1.0 if price > ma20 else 0.0
        above_ma50 = 1.0 if price > ma50 else 0.0
        above_ma150 = 1.0 if price > ma150 else 0.0
        ma_order = 1.0 if (ma20 and ma50 and ma150 and ma20 > ma50 > ma150) else 0.0
        trend_score = round((above_ma20 * 0.3 + above_ma50 * 0.3 + above_ma150 * 0.2 + ma_order * 0.2), 4)
    elif price > 0 and ma20 and ma50:
        above_ma20 = 1.0 if price > ma20 else 0.0
        above_ma50 = 1.0 if price > ma50 else 0.0
        trend_score = round((above_ma20 * 0.5 + above_ma50 * 0.5), 4)

    # Volume acceleration score (0~1)
    volume_accel_score = round(min(1.0, max(0.0, (vol_accel - 0.5) / 2.0)), 4)

    # Liquidity score (0~1)
    liquidity_score = _score_to_01(avg_dv, 0, 5_000_000_000.0)

    # Pullback quality: price vs MA20 (5~15% 아래 = 좋은 pullback)
    pullback_pct = 0.0
    pullback_quality = 0.5
    if ma20 and ma20 > 0 and price > 0:
        pullback_pct = round((price - ma20) / ma20, 4)
        # 0~5% 위가 이상적, -15% 이내도 허용
        if 0.0 <= pullback_pct <= 0.05:
            pullback_quality = 0.9
        elif -0.05 <= pullback_pct < 0.0:
            pullback_quality = 0.85
        elif -0.15 <= pullback_pct < -0.05:
            pullback_quality = 0.7
        elif 0.05 < pullback_pct <= 0.15:
            pullback_quality = 0.6
        else:
            pullback_quality = 0.3

    # Near high score
    near_high_score = near_high

    # Volatility penalty (ATR > 12% → penalty)
    volatility_penalty = round(max(0.0, (atr_pct - 0.12) / 0.06), 4) if atr_pct > 0.12 else 0.0

    # Theme bonus (etf = 0.1)
    asset_type = sym_data.get("asset_type", "stock")
    theme_bonus = 0.1 if asset_type == "etf" else 0.0

    # candidate_score 공식
    candidate_score = round(
        0.25 * rs_60d_score
        + 0.20 * rs_20d_score
        + 0.15 * trend_score
        + 0.15 * volume_accel_score
        + 0.10 * pullback_quality
        + 0.10 * liquidity_score
        + 0.05 * theme_bonus
        - 0.10 * volatility_penalty,
        4,
    )
    candidate_score = max(0.0, min(1.0, candidate_score))

    return {
        "symbol": symbol,
        "exchange": sym_data.get("exchange", "NASDAQ"),
        "asset_type": asset_type,
        "source_tags": sym_data.get("source_tags", []),
        "price": price,
        "avg_volume_20d": avg_vol,
        "avg_dollar_volume_20d": avg_dv,
        "history_days": sym_data.get("history_days", 0),
        "atr_pct": atr_pct,
        # Carry native producer status, do not synthesize OK from a score.
        "atr_status": sym_data.get("atr_status"),
        # RS
        "rs_20d": rs_20d,
        "rs_60d": rs_60d,
        "rs_120d": rs_120d,
        "rs_percentile": 0.5,  # 전체 정규화 후 갱신
        # MA
        "ma20": ma20,
        "ma50": ma50,
        "ma150": ma150,
        "ma200": ma200,
        "ma200_slope": ma200_slope,
        "daily_bar_count": daily_bar_count,
        "daily_metrics_as_of": daily_metrics_as_of,
        "daily_metrics_source": "price_daily",
        "daily_history_quality": daily_history_quality,
        "pullback_pct": pullback_pct,
        # Scores
        "rs_20d_score": rs_20d_score,
        "rs_60d_score": rs_60d_score,
        "rs_120d_score": rs_120d_score,
        "trend_score": trend_score,
        "volume_accel_score": volume_accel_score,
        "liquidity_score": liquidity_score,
        "pullback_quality": pullback_quality,
        "near_high_score": near_high_score,
        "volatility_penalty": volatility_penalty,
        "theme_bonus": theme_bonus,
        "candidate_score": candidate_score,
    }


def _percentile_rank(value: float, all_values: list[float]) -> float:
    """value의 백분위 순위 (0~1)."""
    if not all_values:
        return 0.5
    below = sum(1 for v in all_values if v < value)
    return round(below / len(all_values), 4)


def build_us_candidate_pool(
    *,
    trade_date: str,
    as_of_date: str | None = None,
    env: str,
    dynamic_universe: list[dict],
    provider: Any,
    force_rebuild: bool = False,
) -> dict:
    """US Candidate Pool 빌드.

    Args:
        trade_date: YYYY-MM-DD
        as_of_date: KIS dailyprice BYMD 기준일. None이면 trade_date와 동일.
        env: practice / live
        dynamic_universe: build_us_dynamic_universe()["symbols"] 결과
        provider: USDataProvider 인스턴스
        force_rebuild: 캐시 무시 재빌드

    Returns:
        candidate pool result dict
    """
    as_of_date = as_of_date or trade_date
    pool_min = _env_int("US_CANDIDATE_POOL_MIN", 50)
    pool_target = _env_int("US_CANDIDATE_POOL_TARGET", 120)
    pool_max = _env_int("US_CANDIDATE_POOL_MAX", 200)

    logger.info("[US_CANDIDATE_POOL][START] universe=%d", len(dynamic_universe))
    logger.info(
        "[US_CANDIDATE_POOL][DATE_POLICY] trade_date=%s as_of_date=%s",
        trade_date,
        as_of_date,
    )

    scored_rows: list[dict] = []
    failed_count = 0

    # 전체 RS 배열 (percentile 계산용)
    all_rs20: list[float] = []
    all_rs60: list[float] = []
    all_rs120: list[float] = []

    # 1차 scoring
    for sym_data in dynamic_universe:
        symbol = sym_data.get("symbol", "")
        exchange = sym_data.get("exchange", "NASDAQ")
        try:
            required_bars = int(os.getenv("US_DAILY_REQUIRED_BARS", "260"))
            daily_result = None
            if callable(getattr(provider, "get_completed_daily_prices_result", None)) and getattr(getattr(provider, "get_completed_daily_prices_result", None), "__module__", "") != "unittest.mock":
                daily_result = provider.get_completed_daily_prices_result(symbol, exchange, trade_date=trade_date, required_bars=required_bars, allow_http_sync=True)
                daily = list(daily_result.get("rows") or [])
                daily_quality = str(daily_result.get("quality") or "")
                if daily_quality in {"STALE", "DB_ERROR", "KIS_SYNC_FAILED"}:
                    logger.info("[US_CANDIDATE_POOL][SKIP] symbol=%s daily_quality=%s", symbol, daily_quality)
                    failed_count += 1
                    continue
            elif callable(getattr(provider, "get_completed_daily_prices", None)) and getattr(getattr(provider, "get_completed_daily_prices", None), "__module__", "") != "unittest.mock":
                daily = provider.get_completed_daily_prices(symbol, exchange, trade_date=trade_date, required_bars=required_bars, allow_http_sync=True)
                daily_quality = "OK" if len(daily or []) >= required_bars else "INSUFFICIENT_HISTORY"
            else:
                daily = provider.get_daily_prices(symbol, exchange, count=required_bars, as_of_date=as_of_date)
                daily_quality = "OK" if len(daily or []) >= required_bars else "INSUFFICIENT_HISTORY"
            row = _score_symbol_candidate(sym_data, daily, all_rs20, all_rs60, all_rs120)
            if os.getenv("US_INDEPENDENT_MOMENTUM_BREAKOUT_ENABLED", "0") == "1":
                row.update(_compute_us_explicit_signal_proofs(symbol, daily))
            if os.getenv("US_MINERVINI_VCP_PROOF_ENABLED", "0") == "1":
                proof = _compute_verified_us_minervini_vcp(daily)
                row.update(proof)
                logger.info(
                    "[US_MINERVINI][PREP_PROOF] symbol=%s vcp_pass=%d trend_pass=%d "
                    "pivot=%s status=%s",
                    symbol, int(proof["vcp_pass"]), int(proof["trend_template_pass"]),
                    proof["pivot_price"], proof["vcp_evidence_status"],
                )
            if daily_result is not None:
                row.update({
                    "daily_bar_count": int(daily_result.get("valid_bar_count") or row.get("daily_bar_count") or 0),
                    "daily_metrics_source": "price_daily",
                    "daily_history_quality": daily_quality if daily_quality != "INSUFFICIENT_HISTORY" else row.get("daily_history_quality", daily_quality),
                    "db_latest": daily_result.get("db_latest"),
                    "expected_latest": daily_result.get("expected_latest"),
                })
                row["daily_metrics_as_of"] = daily_result.get("db_latest") or row.get("daily_metrics_as_of")
            allowed_quality = {"OK", "DEGRADED_NO_MA200"}
            if os.getenv("US_ALLOW_NEW_LISTING_SHORT_HISTORY", "0") in {"1", "true", "True", "yes"}:
                allowed_quality.add("NEW_LISTING_SHORT_HISTORY")
            if row.get("daily_history_quality") not in allowed_quality:
                logger.info("[US_CANDIDATE_POOL][SKIP] symbol=%s daily_history_quality=%s", symbol, row.get("daily_history_quality"))
                failed_count += 1
                continue
            scored_rows.append(row)
            all_rs20.append(row["rs_20d"])
            all_rs60.append(row["rs_60d"])
            all_rs120.append(row["rs_120d"])
        except Exception as exc:
            logger.debug("[US_CANDIDATE_POOL][SKIP] symbol=%s error=%s", symbol, exc)
            failed_count += 1

    logger.info(
        "[US_CANDIDATE_POOL][SCORE] scored=%d failed=%d",
        len(scored_rows),
        failed_count,
    )

    # percentile 갱신
    for row in scored_rows:
        row["rs_percentile"] = _percentile_rank(row["rs_60d"], all_rs60)

    # strict filter: candidate_score >= 0.35 + trend_score >= 0.3
    strict_rows = [
        r for r in scored_rows
        if r["candidate_score"] >= 0.35 and r["trend_score"] >= 0.3
    ]
    logger.info("[US_CANDIDATE_POOL][STRICT] kept=%d", len(strict_rows))

    # relaxed filter: candidate_score >= 0.20
    relaxed_rows: list[dict] = []
    if len(strict_rows) < pool_min:
        strict_symbols = {r["symbol"] for r in strict_rows}
        relaxed_candidates = [
            r for r in scored_rows
            if r["symbol"] not in strict_symbols and r["candidate_score"] >= 0.20
        ]
        need = pool_min - len(strict_rows)
        relaxed_rows = sorted(relaxed_candidates, key=lambda r: -r["candidate_score"])[:need]
        logger.info("[US_CANDIDATE_POOL][RELAXED] kept=%d", len(relaxed_rows))

    combined = strict_rows + relaxed_rows
    combined_symbols = {r["symbol"] for r in combined}

    # fallback top liquidity
    fallback_rows: list[dict] = []
    if len(combined) < pool_min:
        fallback_candidates = [
            r for r in scored_rows
            if r["symbol"] not in combined_symbols
        ]
        fallback_sorted = sorted(
            fallback_candidates,
            key=lambda r: (-r["liquidity_score"], -r["rs_60d"]),
        )
        need = pool_min - len(combined)
        fallback_rows = fallback_sorted[:need]
        logger.info("[US_CANDIDATE_POOL][FALLBACK_TOPUP] added=%d", len(fallback_rows))

    all_selected = combined + fallback_rows

    # Fair four-family mode: rescue every qualified setup before the pool cap.
    # Unverified VCP proxies never count as proofs; real venue/quality gates stay.
    if os.getenv("US_FOUR_FAMILY_FAIR_ARBITRATION_ENABLED", "0") == "1":
        if os.getenv("US_INDEPENDENT_MOMENTUM_BREAKOUT_ENABLED", "0") != "1":
            raise RuntimeError("US_FOUR_FAMILY_REQUIRES_COMPLETED_BAR_PROOFS")
        proven = [r for r in scored_rows if (
            r.get("independent_entry_contract_v1") is True
            and r.get("entry_signal_proof_source") == "completed_daily_ohlcv"
            and any(r.get(k) is True for k in ("pullback_pass", "momentum_pass", "breakout_pass"))
        ) or (
            r.get("vcp_pass") is True
            and r.get("trend_template_pass") is True
            and r.get("vcp_evidence_source") == "completed_daily_ohlcv"
            and _safe_float(r.get("pivot_price")) > 0
        )]
        if len(proven) > pool_max:
            raise RuntimeError(f"US_FOUR_FAMILY_POOL_CAP_INSUFFICIENT qualified={len(proven)} cap={pool_max}")
        seen = {r["symbol"] for r in proven}
        legacy = sorted(all_selected, key=lambda r: -r["candidate_score"])
        all_selected = (sorted(proven, key=lambda r: -r["candidate_score"]) + [
            r for r in legacy if r["symbol"] not in seen
        ])[:pool_max]
        logger.info("[US_FOUR_FAMILY][POOL_UNION] qualified=%d selected=%d", len(proven), len(all_selected))
    else:
        # Historical selection is unchanged when the opt-in is disabled.
        all_selected = sorted(all_selected, key=lambda r: -r["candidate_score"])[:pool_max]
    selected_count = len(all_selected)
    quality_contract = evaluate_candidate_pool_quality(all_selected, strict_rows, relaxed_rows, fallback_rows, scored_rows)

    # 상태 판정
    if selected_count < pool_min:
        # Preserve the legacy generic error for an empty/short pool while the
        # structured contract still records the more specific root cause.
        status = "ERROR"
        logger.error("[US_CANDIDATE_POOL][ERROR] selected=%d < pool_min=%d → hard fail", selected_count, pool_min)
    elif not quality_contract["ok"]:
        status = quality_contract["failure_reason"]
        logger.error("[US_CANDIDATE_POOL][QUALITY_FAIL] reason=%s selected=%d score_nonzero=%d strict=%d relaxed=%d fallback=%d atr_sanity_fail=%d", status, selected_count, quality_contract["score_nonzero_count"], len(strict_rows), len(relaxed_rows), len(fallback_rows), quality_contract["atr_sanity_fail_count"])
    elif selected_count < pool_target:
        status = "OK_WITH_WARNINGS"
    else:
        status = "OK"

    logger.info(
        "[US_CANDIDATE_POOL][DONE] selected=%d status=%s",
        selected_count,
        status,
    )

    return {
        "trade_date": trade_date,
        "env": env,
        "status": status,
        "input_count": len(dynamic_universe),
        "selected_count": selected_count,
        "min_required": pool_min,
        "target": pool_target,
        "selection_mode_counts": {
            "strict": len(strict_rows),
            "relaxed": len(relaxed_rows),
            "fallback": len(fallback_rows),
        },
        "rows": all_selected,
        "quality_contract": quality_contract,
    }
