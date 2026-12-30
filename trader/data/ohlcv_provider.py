from __future__ import annotations

import logging
import os
import threading
import time
from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path
from typing import Iterable, List, Protocol

import pandas as pd
from sqlalchemy.engine import Engine

from trader.runtime_paths import get_ohlcv_cache_dir
from trader.time_utils import now_kst, prev_business_day
from trader.universe.krx_safe import patch_pykrx_logging
from trader.utils.ohlcv import normalize_ohlcv
from trader.db.engine import make_engine
from trader.db.repos import load_price_daily, load_price_daily_conn, upsert_price_daily, upsert_price_daily_conn
from trader.db.retry import run_with_db_retry
from trader.cache_ttl import daily_cache, DAILY_BAR_TTL_SEC
from trader.rate_limit import get_kis_gate
from trader.config import ALLOW_KIS_DAILY_FALLBACK, MARKET_MAP, is_diag_mode

logger = logging.getLogger(__name__)


@dataclass
class OHLCVResult:
    df: pd.DataFrame
    meta: dict


def _completed_daily_cache_recent(result: OHLCVResult, *, session: date | None = None) -> bool:
    """Match KR volume-proof's completed-bar age gate before reusing trade cache.

    A long-enough Parquet or in-memory cache can still be weeks out of date.
    Never count the incomplete current-session bar as historical evidence.
    This is a *cache* freshness check, not approval to trade: the existing
    KR BUY volume-proof and KIS intraday confirmation remain authoritative.
    """
    if result.df is None or result.df.empty or "date" not in result.df.columns:
        return False
    session = session or now_kst().date()
    try:
        dates = pd.to_datetime(result.df["date"], errors="coerce").dt.date
        completed = dates[(dates.notna()) & (dates < session)]
        if completed.empty:
            return False
        age = session - completed.max()
        return timedelta(0) < age <= timedelta(days=14)
    except (ValueError, TypeError, AttributeError):
        return False


class OHLCVProvider(Protocol):
    name: str

    def get_ohlcv(
        self,
        symbol: str,
        days: int,
        *,
        purpose: str | None = None,
        usage_context: str | None = None,
        allow_long_fetch: bool = True,
    ) -> OHLCVResult: ...


class KISOHLCVProvider:
    name = "kis"

    def __init__(self, kis: object, *, db_engine: Engine | None = None) -> None:
        if db_engine is not None and not isinstance(db_engine, Engine):
            raise TypeError("OHLCV_DB_ENGINE_TYPE_UNVERIFIED")
        self.kis = kis
        # This is the caller's Engine, never a long-lived Connection or a new
        # pool. Existing repo helpers still own every transaction and retry.
        self._db_engine = db_engine
        self._warned_keys: set[str] = set()

    def _warn_once(self, key: str, message: str, *args: object) -> None:
        if key in self._warned_keys:
            return
        self._warned_keys.add(key)
        logger.warning(message, *args)

    def get_ohlcv(
        self,
        symbol: str,
        days: int,
        *,
        purpose: str | None = None,
        usage_context: str | None = None,
        allow_long_fetch: bool = True,
    ) -> OHLCVResult:
        cache_key = ("daily", symbol, days)
        cached = daily_cache.get(cache_key)
        if cached and (
            usage_context != "trade" or _completed_daily_cache_recent(cached)
        ):
            logger.debug("[OHLCV][CACHE][HIT] symbol=%s days=%d", symbol, days)
            return cached
        if cached:
            logger.warning(
                "[OHLCV][CACHE][STALE_BYPASS] symbol=%s days=%d layer=daily_ttl action=db_first",
                symbol, days,
            )

        # DB 우선 조회
        db_df_norm = pd.DataFrame()
        db_df_all_norm = pd.DataFrame()
        db_meta: dict = {}
        db_ready = False
        db_rows = 0
        try:
            engine = self._db_engine if self._db_engine is not None else make_engine()
            end_date = now_kst().date()
            start_date = end_date - timedelta(days=max(days, 260))
            candles = load_price_daily(engine, symbol, start_date, end_date)
            db_rows = len(candles)
            if len(candles) > 0:
                df_all = pd.DataFrame(candles)
                raw_all_keys = list(df_all.columns)
                db_df_all_norm, db_all_meta = normalize_ohlcv(df_all)
                db_all_meta.update(
                    {
                        "provider": self.name,
                        "source": "db",
                        "raw_keys": raw_all_keys,
                        "rows": len(db_df_all_norm),
                        "stale_ok": True,
                        "refresh_failed": False,
                    }
                )
            if len(candles) >= days:
                df = pd.DataFrame(candles)
                raw_keys = list(df.columns)
                df_norm, meta = normalize_ohlcv(df)
                df_norm = df_norm.tail(days) if days else df_norm
                meta.update({
                    "provider": self.name,
                    "source": "db",
                    "raw_keys": raw_keys,
                    "rows": len(df_norm),
                    "stale_ok": True,
                    "refresh_failed": False,
                })
                db_df_norm = df_norm
                db_meta = meta
                db_ready = True
            else:
                logger.debug("[OHLCV][DB][MISS] symbol=%s days=%d db_rows=%d", symbol, days, len(candles))
        except Exception as exc:
            logger.debug("[OHLCV][DB][ERROR] symbol=%s err=%s", symbol, exc)

        trade_long_blocked = (
            usage_context == "trade"
            and (not allow_long_fetch)
            and days > 60
            and purpose != "regime"
        )
        if trade_long_blocked:
            logger.warning(
                "[OHLCV][TRADE][LONG_FETCH_BLOCKED] symbol=%s days=%s purpose=%s db_rows=%s",
                symbol,
                days,
                purpose,
                db_rows,
            )
            logger.info(
                "[OHLCV][KIS][SKIP] symbol=%s days=%s usage_context=trade reason=precomputed_only",
                symbol,
                days,
            )
            if db_ready:
                result = OHLCVResult(
                    db_df_norm,
                    {
                        **db_meta,
                        "source": "db",
                        "stale_ok": True,
                        "refresh_failed": True,
                        "refresh_fail_reason": "trade_long_blocked",
                        "long_fetch_blocked": 1,
                        "kis_trade_daily_blocked": 1,
                        "kis_trade_daily_fetch": 0,
                    },
                )
                daily_cache.set(cache_key, result, DAILY_BAR_TTL_SEC)
                return result
            if not db_df_all_norm.empty:
                limited = db_df_all_norm.tail(min(days, len(db_df_all_norm)))
                result = OHLCVResult(
                    limited,
                    {
                        "provider": self.name,
                        "source": "db_short_only",
                        "rows": len(limited),
                        "stale_ok": True,
                        "refresh_failed": True,
                        "refresh_fail_reason": "trade_long_blocked",
                        "long_fetch_blocked": 1,
                        "kis_trade_daily_blocked": 1,
                        "kis_trade_daily_fetch": 0,
                    },
                )
                daily_cache.set(cache_key, result, DAILY_BAR_TTL_SEC)
                return result
            return OHLCVResult(
                pd.DataFrame(),
                {
                    "provider": self.name,
                    "source": "db_insufficient_trade_blocked",
                    "error": "trade_long_blocked",
                    "volume_missing": True,
                    "long_fetch_blocked": 1,
                    "kis_trade_daily_blocked": 1,
                    "kis_trade_daily_fetch": 0,
                },
            )

        skip_refresh_trade = (
            os.getenv("TRADE_SKIP_KIS_DAILY_REFRESH", "1") == "1"
            and (os.getenv("MODE") or "").strip().lower() == "trade"
        )
        if db_ready and skip_refresh_trade:
            result = OHLCVResult(db_df_norm, {**db_meta, "source": "db", "stale_ok": True, "refresh_failed": False})
            daily_cache.set(cache_key, result, DAILY_BAR_TTL_SEC)
            logger.info("[OHLCV][DB][HIT] symbol=%s days=%d rows=%d", symbol, days, len(db_df_norm))
            return result

        # ====================================================================
        # [PREFETCH_ONLY] 장중 외부 OHLCV 호출 차단
        # ====================================================================
        if os.getenv("OHLCV_PREFETCH_ONLY", "0") == "1":
            logger.debug(
                "[OHLCV][PREFETCH_ONLY] symbol=%s days=%d - external fetch blocked (OHLCV_PREFETCH_ONLY=1)",
                symbol, days
            )
            return OHLCVResult(
                pd.DataFrame(),
                {
                    "provider": self.name,
                    "source": "db_insufficient_prefetch_only",
                    "error": "ohlcv_prefetch_only_enabled",
                    "volume_missing": True,
                }
            )
        
        # ====================================================================
        # [DIAG 방화벽] DIAG 모드일 때는 KIS fallback 절대 금지
        # ====================================================================
        if is_diag_mode():
            logger.debug(
                "[OHLCV][DIAG][KIS_BLOCKED] symbol=%s days=%d - KIS fallback disabled in DIAG mode",
                symbol, days
            )
            return OHLCVResult(
                pd.DataFrame(),
                {
                    "provider": self.name,
                    "source": "db_failed_diag_no_kis",
                    "error": "diag_mode_kis_blocked",
                    "volume_missing": True,
                }
            )

        # KIS fallback (LIVE 모드에서만 실행됨)
        # [2026-04-30] trade 모드에서 KIS daily fallback 차단
        _mode = (os.getenv("MODE") or "").strip().lower()
        _is_trade_mode = _mode == "trade"
        _allow_kis_in_trade = os.getenv("PB1_ALLOW_KIS_DAILY_FALLBACK_IN_TRADE", "0") not in {"0", "false", "False"}
        _allow_kis_in_diag = os.getenv("PB1_ALLOW_KIS_DAILY_FALLBACK_IN_DIAG", "1") not in {"0", "false", "False"}
        if _is_trade_mode and not _allow_kis_in_trade:
            logger.info(
                "[OHLCV][TRADE][DAILY_FALLBACK_BLOCKED] code=%s days=%d reason=trade_precomputed_only",
                symbol, days,
            )
            if db_ready:
                result = OHLCVResult(db_df_norm, {**db_meta, "source": "db", "stale_ok": True, "refresh_failed": True, "refresh_fail_reason": "trade_fallback_blocked"})
                daily_cache.set(cache_key, result, DAILY_BAR_TTL_SEC)
                return result
            return OHLCVResult(pd.DataFrame(), {"provider": self.name, "source": "db_blocked", "error": "trade_daily_fallback_blocked", "volume_missing": True})

        # [FIX] D. day window에서 days <= 260이면 fallback 허용 (watchlist 생성/엔트리에 필수)
        fallback_allowed = ALLOW_KIS_DAILY_FALLBACK or (days <= 260)
        if not fallback_allowed:
            logger.warning("[OHLCV][DB][NO_FALLBACK] symbol=%s days=%d", symbol, days)
            if db_ready:
                result = OHLCVResult(db_df_norm, {**db_meta, "source": "db", "stale_ok": True, "refresh_failed": True, "refresh_fail_reason": "no_fallback"})
                daily_cache.set(cache_key, result, DAILY_BAR_TTL_SEC)
                return result
            return OHLCVResult(pd.DataFrame(), {"provider": self.name, "source": "db", "error": "no_fallback", "volume_missing": True})

        gate = get_kis_gate()
        if not gate.allow("inquire-daily"):
            logger.warning("[OHLCV][KIS][GATE_BLOCKED] symbol=%s", symbol)
            if db_ready:
                logger.warning(
                    "[OHLCV][KIS][REFRESH_FAIL_SOFT] symbol=%s cause=gate_blocked using_db_cache=1 db_rows=%s",
                    symbol,
                    len(db_df_norm),
                )
                return OHLCVResult(
                    db_df_norm,
                    {
                        **db_meta,
                        "source": "db",
                        "stale_ok": True,
                        "refresh_failed": True,
                        "refresh_fail_reason": "gate_blocked",
                    },
                )
            logger.error("[OHLCV][KIS][REFRESH_FAIL_HARD] symbol=%s cause=gate_blocked db_rows=%s", symbol, db_rows)
            return OHLCVResult(pd.DataFrame(), {"provider": self.name, "source": "kis", "error": "gate_blocked", "volume_missing": True})

        try:
            if (
                usage_context == "trade"
                and (not allow_long_fetch)
                and days > 60
                and purpose != "regime"
            ):
                logger.info(
                    "[OHLCV][KIS][SKIP] symbol=%s days=%s usage_context=trade reason=precomputed_only",
                    symbol,
                    days,
                )
                return OHLCVResult(
                    db_df_norm if db_ready else pd.DataFrame(),
                    {
                        **(db_meta if db_ready else {"provider": self.name, "source": "db"}),
                        "stale_ok": True,
                        "refresh_failed": True,
                        "refresh_fail_reason": "trade_long_blocked",
                        "long_fetch_blocked": 1,
                        "kis_trade_daily_blocked": 1,
                        "kis_trade_daily_fetch": 0,
                    },
                )
            candles = self.kis.get_daily_candles(symbol, count=max(days, 260))  # type: ignore[attr-defined]
            logger.info("[OHLCV][KIS][FALLBACK] symbol=%s days=%d rows=%d", symbol, days, len(candles))
            # DB upsert for self-healing
            if candles:
                market = MARKET_MAP.get(symbol, "KOSPI")
                try:
                    # The shared Engine is supplied only by the scoped KR PB1
                    # practice path. All other providers retain the existing writer.
                    from trader.db.price_daily_batch import (
                        kr_practice_pb1_daily_batch_enabled, upsert_kr_practice_pb1_daily,
                    )
                    if kr_practice_pb1_daily_batch_enabled(
                            engine, injected_engine=self._db_engine,
                            kis_env=getattr(self.kis, "env", None), code=symbol):
                        upsert_kr_practice_pb1_daily(
                            engine, candles, market, symbol, injected_engine=self._db_engine,
                            kis_env=getattr(self.kis, "env", None),
                        )
                    else:
                        upsert_price_daily(engine, candles, market, symbol)
                    logger.debug("[OHLCV][DB][UPSERT] symbol=%s rows=%d", symbol, len(candles))
                except Exception as exc:
                    logger.debug("[OHLCV][DB][UPSERT_FAIL] symbol=%s err=%s", symbol, exc)
        except Exception as exc:
            self._warn_once(f"fail:{symbol}", "[OHLCV][KIS][FAIL] symbol=%s err=%s", symbol, exc)
            if db_ready:
                logger.warning(
                    "[OHLCV][KIS][REFRESH_FAIL_SOFT] symbol=%s cause=%s using_db_cache=1 db_rows=%s",
                    symbol,
                    str(exc),
                    len(db_df_norm),
                )
                result = OHLCVResult(
                    db_df_norm,
                    {
                        **db_meta,
                        "source": "db",
                        "stale_ok": True,
                        "refresh_failed": True,
                        "refresh_fail_reason": str(exc),
                    },
                )
                daily_cache.set(cache_key, result, DAILY_BAR_TTL_SEC)
                return result
            logger.error("[OHLCV][KIS][REFRESH_FAIL_HARD] symbol=%s cause=%s db_rows=%s", symbol, str(exc), db_rows)
            return OHLCVResult(pd.DataFrame(), {"provider": self.name, "source": "kis", "error": str(exc), "volume_missing": True})

        if not candles:
            if db_ready:
                logger.warning(
                    "[OHLCV][KIS][REFRESH_FAIL_SOFT] symbol=%s cause=empty using_db_cache=1 db_rows=%s",
                    symbol,
                    len(db_df_norm),
                )
                return OHLCVResult(
                    db_df_norm,
                    {
                        **db_meta,
                        "source": "db",
                        "stale_ok": True,
                        "refresh_failed": True,
                        "refresh_fail_reason": "empty",
                    },
                )
            logger.error("[OHLCV][KIS][REFRESH_FAIL_HARD] symbol=%s cause=empty db_rows=%s", symbol, db_rows)
            return OHLCVResult(pd.DataFrame(), {"provider": self.name, "source": "kis", "error": "empty", "volume_missing": True})

        df = pd.DataFrame(candles)
        raw_keys = list(df.columns)
        df_norm, meta = normalize_ohlcv(df)
        df_norm = df_norm.tail(days) if days else df_norm
        meta.update(
            {
                "provider": self.name,
                "source": "db+refresh" if db_ready else "kis",
                "raw_keys": raw_keys,
                "rows": len(df_norm),
                "stale_ok": False,
                "refresh_failed": False,
            }
        )
        result = OHLCVResult(df_norm, meta)
        if usage_context == "trade":
            result.meta["kis_trade_daily_fetch"] = 1
            result.meta["kis_trade_daily_blocked"] = 0
            result.meta.setdefault("long_fetch_blocked", 0)
        daily_cache.set(cache_key, result, DAILY_BAR_TTL_SEC)
        return result


class KRXOHLCVProvider:
    name = "krx"

    def __init__(self, *, lookback_pad_days: int = 40) -> None:
        self.lookback_pad_days = lookback_pad_days
        self._warned_keys: set[str] = set()

    def _warn_once(self, key: str, message: str, *args: object) -> None:
        if key in self._warned_keys:
            return
        self._warned_keys.add(key)
        logger.warning(message, *args)

    def _calc_window(self, days: int) -> tuple[str, str]:
        end = now_kst().date()
        back = max(120, days * 3) + self.lookback_pad_days
        start = end - timedelta(days=back)
        return start.strftime("%Y%m%d"), end.strftime("%Y%m%d")

    def get_ohlcv(
        self,
        symbol: str,
        days: int,
        *,
        purpose: str | None = None,
        usage_context: str | None = None,
        allow_long_fetch: bool = True,
    ) -> OHLCVResult:
        try:
            from pykrx.stock import get_market_ohlcv_by_date
        except Exception as exc:  # pragma: no cover - import guard
            self._warn_once("import_fail", "[OHLCV][KRX][IMPORT_FAIL] symbol=%s err=%s", symbol, exc)
            return OHLCVResult(pd.DataFrame(), {"provider": self.name, "source": self.name, "error": str(exc), "volume_missing": True})

        patch_pykrx_logging()
        start, end = self._calc_window(days)
        try:
            df_raw = get_market_ohlcv_by_date(start, end, symbol)
        except Exception as exc:  # pragma: no cover - network dependent
            self._warn_once(f"fail:{symbol}", "[OHLCV][KRX][FAIL] symbol=%s start=%s end=%s err=%s", symbol, start, end, exc)
            return OHLCVResult(pd.DataFrame(), {"provider": self.name, "source": self.name, "error": str(exc), "volume_missing": True})

        if df_raw is None or df_raw.empty:
            return OHLCVResult(pd.DataFrame(), {"provider": self.name, "source": self.name, "error": "empty", "volume_missing": True})

        df = df_raw.reset_index()
        raw_keys = list(df.columns)
        df_norm, meta = normalize_ohlcv(df)
        df_norm = df_norm.tail(days) if days else df_norm
        meta.update(
            {
                "provider": self.name,
                "source": self.name,
                "raw_keys": raw_keys,
                "rows": len(df_norm),
            }
        )
        return OHLCVResult(df_norm, meta)

    def fetch(self, code: str, start=None, end=None, *, as_of=None, days: int | None = None, **kwargs):
        """
        Backward-compatible adapter for older callers expecting provider.fetch(...).

        Candidate pool builder currently calls `provider.fetch` but this provider was refactored
        to expose `get_ohlcv` / `load` / `read_daily` etc. This adapter routes the call to the
        canonical implementation so build does not crash.
        """
        # Calculate days from start/end if not provided
        if days is None and start is not None and end is not None:
            from datetime import datetime
            if isinstance(start, str):
                start = datetime.strptime(start, "%Y%m%d").date()
            if isinstance(end, str):
                end = datetime.strptime(end, "%Y%m%d").date()
            days = (end - start).days
        
        # Default to 180 days if still not determined
        if days is None:
            days = 180
        
        # Route to get_ohlcv with symbol parameter
        result = self.get_ohlcv(symbol=code, days=days)
        
        # Return DataFrame (unwrap OHLCVResult for backward compatibility)
        return result.df if hasattr(result, 'df') else result


class ChainOHLCVProvider:
    def __init__(self, providers: Iterable[OHLCVProvider], *, env: str | None = None, cache_dir: Path | None = None) -> None:
        self.providers: List[OHLCVProvider] = list(providers)
        base_cache = cache_dir or get_ohlcv_cache_dir()
        self.cache_dir = base_cache / env if env else base_cache
        self.cache_dir.mkdir(parents=True, exist_ok=True)
        self._memory_cache: dict[tuple[str, int], OHLCVResult] = {}

    def _cache_path(self, symbol: str) -> Path:
        return self.cache_dir / f"{symbol}.parquet"

    def _load_cache(self, symbol: str, days: int) -> OHLCVResult | None:
        path = self._cache_path(symbol)
        if not path.exists():
            return None
        try:
            df = pd.read_parquet(path)
        except Exception as exc:  # pragma: no cover - corrupted cache
            logger.warning("[OHLCV][CACHE][READ_FAIL] path=%s err=%s", path, exc)
            return None
        df = df.sort_values("date")
        df = df.tail(days) if days else df
        volume_missing = "volume" not in df.columns or df["volume"].isna().all()
        meta = {"provider": "cache", "source": "cache", "cache_path": str(path), "rows": len(df), "volume_missing": volume_missing, "cache_hit": True}
        return OHLCVResult(df, meta)

    def _persist_cache(self, symbol: str, df: pd.DataFrame) -> None:
        path = self._cache_path(symbol)
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            df.sort_values("date").to_parquet(path, index=False)
            logger.debug("[OHLCV][CACHE][WRITE] path=%s rows=%s", path, len(df))
        except Exception as exc:  # pragma: no cover - filesystem issues
            logger.warning("[OHLCV][CACHE][WRITE_FAIL] path=%s err=%s", path, exc)

    @staticmethod
    def _annotate_result(result: OHLCVResult, *, days: int) -> OHLCVResult:
        result.meta.setdefault("required_days", days)
        result.meta.setdefault("rows", len(result.df))
        result.meta["insufficient_candles"] = len(result.df) < days if days else False
        return result

    def get_ohlcv(
        self,
        symbol: str,
        days: int,
        *,
        purpose: str | None = None,
        usage_context: str | None = None,
        allow_long_fetch: bool = True,
    ) -> OHLCVResult:
        """
        OHLCV 데이터 조회 (DB-first + guarded remote fetch).
        
        Args:
            symbol: 종목코드
            days: 요청 일수
            purpose: 조회 목적 ("regime", "benchmark", "universe", None)
                     - regime/benchmark는 trade-tick에서도 긴 조회 허용 (DB 우선)
        """
        errors: list[str] = []
        best: OHLCVResult | None = None
        memory_key = (symbol, days)
        
        # 메모리 캐시 확인
        cached = self._memory_cache.get(memory_key)
        if cached and (
            usage_context != "trade" or _completed_daily_cache_recent(cached)
        ):
            return self._annotate_result(cached, days=days)
        if cached:
            logger.warning(
                "[OHLCV][CACHE][STALE_BYPASS] symbol=%s days=%d layer=memory action=db_first",
                symbol, days,
            )
            self._memory_cache.pop(memory_key, None)

        # Files are only a cache: a complete but stale Parquet must not
        # short-circuit the DB's latest completed bars during a trading tick.
        cache_result = self._load_cache(symbol, days)
        if cache_result and usage_context == "trade" and not _completed_daily_cache_recent(cache_result):
            logger.warning(
                "[OHLCV][CACHE][STALE_BYPASS] symbol=%s days=%d layer=parquet action=db_first",
                symbol, days,
            )
            cache_result = None
        if cache_result:
            best = self._annotate_result(cache_result, days=days)
            if not cache_result.meta.get("volume_missing") and cache_result.meta.get("rows", 0) >= days:
                self._memory_cache[memory_key] = cache_result
                logger.info(
                    "[OHLCV][DB][HIT] symbol=%s days=%d rows=%d purpose=%s",
                    symbol, days, cache_result.meta.get("rows", 0), purpose or "universe"
                )
                return cache_result
        
        trade_long_blocked = (
            usage_context == "trade"
            and (not allow_long_fetch)
            and days > 60
            and purpose != "regime"
        )
        if trade_long_blocked:
            db_rows = int((best.meta or {}).get("rows", len(best.df)) if best else 0)
            logger.warning(
                "[OHLCV][TRADE][LONG_FETCH_BLOCKED] symbol=%s days=%s purpose=%s db_rows=%s",
                symbol,
                days,
                purpose,
                db_rows,
            )
            logger.info(
                "[OHLCV][KIS][SKIP] symbol=%s days=%s usage_context=trade reason=precomputed_only",
                symbol,
                days,
            )
            if best:
                best.meta["long_fetch_blocked"] = 1
                best.meta["kis_trade_daily_blocked"] = 1
                best.meta.setdefault("kis_trade_daily_fetch", 0)
                return best
            # A stale file cache must not turn a valid PREP-backed entry
            # into 'insufficient_ohlcv'.  The KIS *provider* is DB-first and
            # its trade_long_blocked branch performs no external KIS request.
            # Do not try KRX or other network providers on this path.
            for provider in self.providers:
                if not isinstance(provider, KISOHLCVProvider):
                    continue
                try:
                    recovered = provider.get_ohlcv(
                        symbol, days, purpose=purpose,
                        usage_context=usage_context, allow_long_fetch=False,
                    )
                except Exception as exc:
                    errors.append(f"kr_db_only:{type(exc).__name__}")
                    logger.warning(
                        "[OHLCV][TRADE][DB_ONLY_RECOVERY_FAIL] symbol=%s err=%s",
                        symbol, type(exc).__name__,
                    )
                    continue
                if recovered is None or recovered.df is None or recovered.df.empty:
                    continue
                recovered = self._annotate_result(recovered, days=days)
                recovered.meta["long_fetch_blocked"] = 1
                recovered.meta["kis_trade_daily_blocked"] = 1
                recovered.meta.setdefault("kis_trade_daily_fetch", 0)
                # Persist only a validated recent DB result. The next 100-sec
                # AM tick can reuse this proof baseline instead of querying
                # the same 200 daily rows again.
                if (
                    str(recovered.meta.get("source") or "") in {"db", "db_short_only"}
                    and _completed_daily_cache_recent(recovered)
                ):
                    self._persist_cache(symbol, recovered.df)
                self._memory_cache[memory_key] = recovered
                logger.info(
                    "[OHLCV][TRADE][DB_ONLY_RECOVERY] symbol=%s rows=%d source=%s external_kis=0",
                    symbol, len(recovered.df), recovered.meta.get("source"),
                )
                return recovered
            result = OHLCVResult(
                pd.DataFrame(),
                {
                    "provider": "none",
                    "source": "trade_precomputed_only",
                    "errors": errors,
                    "volume_missing": True,
                    "long_fetch_blocked": 1,
                    "kis_trade_daily_blocked": 1,
                    "kis_trade_daily_fetch": 0,
                },
            )
            result = self._annotate_result(result, days=days)
            self._memory_cache[memory_key] = result
            return result

        for provider in self.providers:
            try:
                result = provider.get_ohlcv(
                    symbol,
                    days,
                    purpose=purpose,
                    usage_context=usage_context,
                    allow_long_fetch=allow_long_fetch,
                )
            except Exception as exc:  # pragma: no cover - provider resilience
                errors.append(f"{provider.name}:exception:{exc}")
                logger.warning("[OHLCV][PROVIDER][FAIL] provider=%s symbol=%s err=%s", provider.name, symbol, exc)
                continue

            if result is None:
                continue

            result.meta.setdefault("provider", getattr(provider, "name", "unknown"))
            result.meta.setdefault("source", getattr(provider, "name", "unknown"))
            result = self._annotate_result(result, days=days)

            if result.df.empty:
                best = best or result
                continue

            volume_missing = bool(result.meta.get("volume_missing"))
            enough = len(result.df) >= days

            if not volume_missing and enough:
                result.meta["errors"] = errors
                if result.meta.get("provider") != "cache":
                    self._persist_cache(symbol, result.df)
                self._memory_cache[memory_key] = result
                return result

            if best is None:
                best = result
                continue

            best_volume_missing = bool(best.meta.get("volume_missing"))
            replace = False
            if best_volume_missing and not volume_missing:
                replace = True
            elif len(result.df) > len(best.df):
                replace = True
            if replace:
                best = result

        if best:
            best.meta["errors"] = errors
            if best.meta.get("provider") not in {"cache", None} and not best.df.empty:
                self._persist_cache(symbol, best.df)
            self._memory_cache[memory_key] = best
            return best

        result = OHLCVResult(pd.DataFrame(), {"provider": "none", "source": "none", "errors": errors, "volume_missing": True})
        result = self._annotate_result(result, days=days)
        self._memory_cache[memory_key] = result
        return result


def _recent_trading_dates(as_of: date, days: int) -> list[date]:
    dates: list[date] = []
    cursor = as_of
    while len(dates) < days:
        if cursor.weekday() >= 5:
            cursor = prev_business_day(cursor)
            continue
        dates.append(cursor)
        cursor = prev_business_day(cursor)
    return sorted(dates)


def find_symbols_with_insufficient_history(
    *,
    symbols: list[str],
    as_of: date,
    min_history_days: int = 150,
) -> tuple[list[str], dict[str, int]]:
    """Return symbols with insufficient OHLCV history and per-symbol row counts."""
    engine = make_engine()
    clean_symbols = [str(s).zfill(6) for s in symbols if s]
    if not clean_symbols:
        return [], {}

    need_rows = max(1, int(min_history_days))
    start_date = as_of - timedelta(days=max(need_rows * 3, need_rows + 30))
    counts: dict[str, int] = {}
    insufficient: list[str] = []

    for symbol in clean_symbols:
        candles = load_price_daily(engine, symbol, start_date, as_of)
        rows = len(candles)
        counts[symbol] = rows
        if rows < need_rows:
            insufficient.append(symbol)

    return insufficient, counts


def upsert_ohlcv_delta(*, symbols: list[str], as_of: date, days: int = 1) -> dict:
    """Fetch recent trading days only and upsert to DB."""
    if os.getenv("MODE") == "trade" and days >= 260:
        raise RuntimeError("TRADE_TICK_FORBIDS_LONG_OHLCV_FETCH")
    if days < 1:
        return {"symbols": 0, "inserted": 0, "updated": 0, "dates": []}

    try:
        import FinanceDataReader as fdr
    except Exception as exc:
        raise RuntimeError(f"FinanceDataReader not available: {exc}")

    engine = make_engine()
    clean_symbols = [str(s).zfill(6) for s in symbols if s]
    dates = _recent_trading_dates(as_of, days)
    if not dates:
        return {"symbols": len(clean_symbols), "inserted": 0, "updated": 0, "dates": []}

    date_min = min(dates)
    date_max = max(dates)
    symbol_candles: list[tuple[str, list[dict]]] = []
    total = len(clean_symbols)
    progress_every = max(1, total // 10) if total else 1
    heartbeat_sec = max(0, int(os.getenv("OHLCV_DELTA_HEARTBEAT_SEC", "60")))
    slow_fetch_warn_sec = max(1, int(os.getenv("OHLCV_DELTA_SLOW_FETCH_WARN_SEC", "20")))
    fetch_retries = max(1, int(os.getenv("OHLCV_FETCH_RETRIES", "3")))
    fetch_backoff_base = max(0.1, float(os.getenv("OHLCV_FETCH_BACKOFF_BASE_SEC", "0.7")))
    ts0 = time.monotonic()
    heartbeat_stop = threading.Event()
    state_lock = threading.Lock()
    heartbeat_state = {
        "processed": 0,
        "collected": 0,
        "current_symbol": "-",
    }

    def _heartbeat_worker() -> None:
        while not heartbeat_stop.wait(heartbeat_sec):
            with state_lock:
                processed_now = int(heartbeat_state["processed"])
                collected_now = int(heartbeat_state["collected"])
                current_symbol_now = str(heartbeat_state["current_symbol"])
            logger.warning(
                "[OHLCV][DELTA_UPSERT][HEARTBEAT] processed=%s/%s collected=%s current_symbol=%s elapsed=%.1fs",
                processed_now,
                total,
                collected_now,
                current_symbol_now,
                time.monotonic() - ts0,
            )

    logger.info(
        "[OHLCV][DELTA_UPSERT][START] symbols=%s as_of=%s days=%s date_range=%s~%s",
        total,
        as_of,
        days,
        date_min,
        date_max,
    )

    heartbeat_thread = None
    if heartbeat_sec > 0 and total > 0:
        heartbeat_thread = threading.Thread(
            target=_heartbeat_worker,
            name="ohlcv-delta-heartbeat",
            daemon=True,
        )
        heartbeat_thread.start()

    try:
        for idx, symbol in enumerate(clean_symbols, start=1):
            with state_lock:
                heartbeat_state["processed"] = idx - 1
                heartbeat_state["collected"] = len(symbol_candles)
                heartbeat_state["current_symbol"] = symbol

            if idx == 1 or idx % progress_every == 0 or idx == total:
                logger.info(
                    "[OHLCV][DELTA_UPSERT][PROGRESS] phase=fetch processed=%s/%s collected=%s elapsed=%.1fs",
                    idx,
                    total,
                    len(symbol_candles),
                    time.monotonic() - ts0,
                )

            started = time.monotonic()
            df = None
            fetch_err = None
            for attempt in range(1, fetch_retries + 1):
                try:
                    df = fdr.DataReader(symbol, start=date_min, end=date_max)
                    fetch_err = None
                    break
                except Exception as exc:
                    fetch_err = exc
                    logger.warning(
                        "[OHLCV][DELTA_UPSERT][FETCH_RETRY] symbol=%s attempt=%s/%s err=%s",
                        symbol,
                        attempt,
                        fetch_retries,
                        exc,
                    )
                    if attempt < fetch_retries:
                        time.sleep(fetch_backoff_base * (2 ** (attempt - 1)))

            if fetch_err is not None:
                logger.warning(
                    "[OHLCV][DELTA_UPSERT][FETCH_FAIL] symbol=%s err=%s",
                    symbol,
                    fetch_err,
                )
                continue

            fetch_elapsed = time.monotonic() - started
            if fetch_elapsed >= slow_fetch_warn_sec:
                logger.warning(
                    "[OHLCV][DELTA_UPSERT][SLOW_FETCH] symbol=%s elapsed=%.1fs threshold=%ss",
                    symbol,
                    fetch_elapsed,
                    slow_fetch_warn_sec,
                )

            if df is None or df.empty:
                continue
            df = df.reset_index()
            df["Date"] = pd.to_datetime(df["Date"], errors="coerce")
            df = df[df["Date"].dt.date.isin(dates)]
            if df.empty:
                continue

            candles = []
            for _, row in df.iterrows():
                dt_val = row.get("Date")
                if hasattr(dt_val, "date"):
                    date_str = dt_val.date().isoformat()
                else:
                    date_str = str(dt_val)[:10]
                candles.append(
                    {
                        "date": date_str,
                        "open": float(row.get("Open", 0)),
                        "high": float(row.get("High", 0)),
                        "low": float(row.get("Low", 0)),
                        "close": float(row.get("Close", 0)),
                        "volume": float(row.get("Volume", 0)),
                    }
                )

            if candles:
                symbol_candles.append((symbol, candles))
    finally:
        with state_lock:
            heartbeat_state["processed"] = total
            heartbeat_state["collected"] = len(symbol_candles)
            heartbeat_state["current_symbol"] = "-"
        heartbeat_stop.set()
        if heartbeat_thread is not None:
            heartbeat_thread.join(timeout=1.0)

    failed_symbols: list[str] = []

    def _apply_db_changes() -> tuple[int, int]:
        inserted_local = 0
        updated_local = 0
        for symbol, candles in symbol_candles:
            def _apply_symbol() -> tuple[int, int]:
                with engine.begin() as conn:
                    existing = load_price_daily_conn(conn, symbol, date_min, date_max)
                    existing_dates = {str(row.get("date"))[:10] for row in existing}
                    new_dates = {c["date"] for c in candles}

                    market = MARKET_MAP.get(symbol, "KOSPI")
                    upsert_price_daily_conn(conn, candles, market, symbol)
                    return len(new_dates - existing_dates), len(new_dates & existing_dates)

            try:
                inserted_one, updated_one = run_with_db_retry(
                    engine,
                    fn=_apply_symbol,
                    operation=f"upsert_ohlcv_delta_db:{symbol}",
                    max_attempts=5,
                )
                inserted_local += inserted_one
                updated_local += updated_one
            except Exception as exc:
                failed_symbols.append(symbol)
                logger.warning("[OHLCV][DELTA_UPSERT][DB_FAIL] symbol=%s err=%s", symbol, exc)

        return inserted_local, updated_local

    inserted, updated = _apply_db_changes()

    logger.info(
        "[OHLCV][DELTA_UPSERT][DONE] symbols=%s days=%s dates=%s inserted=%s updated=%s failed=%s elapsed_total=%.1fs",
        len(clean_symbols),
        days,
        [d.isoformat() for d in dates],
        inserted,
        updated,
        len(failed_symbols),
        time.monotonic() - ts0,
    )
    return {
        "symbols": len(clean_symbols),
        "inserted": inserted,
        "updated": updated,
        "failed": len(failed_symbols),
        "failed_symbols": failed_symbols,
        "dates": dates,
    }


def ensure_ohlcv_history(*, symbols: list[str], lookback_days: int = 520) -> None:
    """Ensure long OHLCV history exists. Weekend/base builds only."""
    mode = (os.getenv("MODE") or "").strip().lower()
    if mode in {"trade", "prep"}:
        raise RuntimeError("PREP_FORBIDS_OHLCV_HISTORY")
    from trader.ohlcv_prefetch import prefetch_ohlcv_to_db

    engine = make_engine()
    members = [{"code": str(s).zfill(6)} for s in symbols if s]
    if not members:
        return
    prefetch_ohlcv_to_db(
        engine=engine,
        members=members,
        days=lookback_days,
        force_rebuild=False,
        env=os.getenv("STRATEGY_ENV", "practice"),
        strategy=os.getenv("CANDIDATE_POOL_STRATEGY_KEY", "pb1_candidate_pool"),
        as_of=now_kst().date(),
    )


def compute_required_prefetch_days(
    *,
    prefetch_days: int,
    vcp_lookback: int,
    rs_lookbacks: list[int],
) -> int:
    """Compute minimum OHLCV days needed for watchlist/derived metrics."""
    sanitized_rs = [int(x) for x in rs_lookbacks if int(x) > 0]
    rs_need = (max(sanitized_rs) + 50) if sanitized_rs else 120
    return int(max(int(prefetch_days), int(vcp_lookback) + 50, rs_need, 252 + 50))
