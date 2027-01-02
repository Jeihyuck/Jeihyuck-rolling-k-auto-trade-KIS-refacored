# -*- coding: utf-8 -*-
"""KIS 해외주식 모의투자 API Client.

국내 kis_wrapper와 분리된 해외주식 전용 클라이언트.
endpoint/tr_id는 kis_us_registry에서만 관리.
"""
from __future__ import annotations

import hashlib
import hmac
from dataclasses import dataclass
import json
import logging
import os
import random
import time
from datetime import datetime, timedelta
from typing import Any

from trader.us import config as us_cfg
from trader.us.execution.kis_us_registry import (
    KIS_VTS_BASE_URL,
    TOKEN_PATH,
    get_tr_info,
    get_order_exchange_code_for_api,
)

logger = logging.getLogger(__name__)


def _endpoint_label(method: str, path: str) -> str:
    tail = str(path or "").strip().split("/")[-1]
    if tail == "order":
        return "POST_order" if method.upper() == "POST" else "GET_order"
    return f"{method.upper()}_{tail}"


def _urgent_kis_request(method: str, path: str, headers: dict) -> bool:
    """Exact registry identity; never infer SELL from the shared order URL."""
    tr_id = str(headers.get("tr_id") or "").upper()
    for name in ("us_sell_order", "us_order_cancel", "us_fills_today"):
        tr = get_tr_info(name)
        if (tr["method"] == method and tr["path"] == path.split("?")[0]
                and tr["tr_id"] == tr_id):
            return True
    return False


def _env_flag(name: str, default: bool = False) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    return str(raw).strip().lower() in {"1", "true", "yes", "y", "on"}


def kis_http_block_enabled() -> bool:
    """Return True when offline QA policy forbids all KIS HTTP.

    This is intentionally stricter than order gating: OFFLINE_MODE/KIS_HTTP_BLOCK
    must stop token, quote, balance, order, and fills HTTP before requests is used.
    """
    if _env_flag("KIS_HTTP_BLOCK"):
        return True
    if _env_flag("OFFLINE_MODE") or _env_flag("US_OFFLINE_MODE"):
        return True
    return False


def record_kis_http_call(method: str, path: str) -> None:
    """Best-effort audit marker for actual KIS HTTP attempts.

    This is an audit marker, not an error. Real HTTP failures must be
    logged at the request/response exception site.
    """
    marker = f"[KIS_HTTP_CALL] method={method} path={path}"
    logger.info(marker)
    audit_file = os.getenv("KIS_HTTP_AUDIT_FILE")
    if audit_file:
        try:
            with open(audit_file, "a", encoding="utf-8") as fh:
                fh.write(marker + "\n")
        except Exception:
            logger.exception("[US_CLIENT][KIS_HTTP_AUDIT_WRITE_FAIL] path=%s", audit_file)



# ---------------------------------------------------------------------------
# BYMD helper
# ---------------------------------------------------------------------------

def resolve_us_dailyprice_bymd(as_of_date: str | None = None) -> str:
    """KIS dailyprice BYMD 파라미터를 결정한다.

    as_of_date가 있으면 해당 날짜의 YYYYMMDD 문자열을 반환한다.
    없으면 현재 NY 시간 기준 오늘 날짜를 반환한다.

    Examples:
        resolve_us_dailyprice_bymd("2026-05-29") == "20260529"
        resolve_us_dailyprice_bymd(None) == "20260531"  # 오늘 기준
    """
    if as_of_date:
        return str(as_of_date).replace("-", "")[:8]
    from zoneinfo import ZoneInfo
    return datetime.now(ZoneInfo("America/New_York")).strftime("%Y%m%d")


def _extract_input_field_name(error_msg: str) -> str:
    """Extract missing field name from KIS INPUT_FIELD_NAME error.
    
    Args:
        error_msg: KIS error message
        
    Returns:
        Extracted field name or empty string
    """
    marker = "INPUT_FIELD_NAME"
    if marker not in error_msg:
        return ""
    tail = error_msg.split(marker, 1)[-1]
    cleaned = tail.replace("'", "").replace('"', "").replace(":", "").strip()
    tokens = cleaned.split()
    return tokens[0] if tokens else ""


# ---------------------------------------------------------------------------
# Token cache (in-process)
# ---------------------------------------------------------------------------
def _safe_header_text(value) -> bool:
    # KIS app credentials and bearer tokens are local header material.
    # Never forward whitespace/control/non-ASCII or malformed Unicode into
    # a requests error whose repr could expose it.
    return (type(value) is str and 0 < len(value) <= 64 * 1024
            and value.isascii() and value.isprintable() and " " not in value)


@dataclass(frozen=True, repr=False)
class _TokenOwner:
    env: str
    base_url: str
    app_key: str
    app_secret: str

    @property
    def key(self) -> str:
        # Versioned, nonreversible local cache namespace. Never log the
        # digest, raw app pair or bearer token.
        try:
            if not all(_safe_header_text(v) for v in
                       (self.env, self.base_url, self.app_key, self.app_secret)):
                raise ValueError("invalid credential encoding")
            body = json.dumps(
                ["us-kis-token-owner-v2", self.env, self.base_url, self.app_key],
                ensure_ascii=True, separators=(",", ":"),
            ).encode("ascii")
            return hmac.new(self.app_secret.encode("ascii"), body, hashlib.sha256).hexdigest()
        except (UnicodeError, TypeError, ValueError):
            raise KisUSClientError("US_TOKEN_OWNER_UNPROVEN") from None


@dataclass(frozen=True, repr=False)
class _TokenEntry:
    owner: str
    token: str
    expires_at: datetime

    def usable(self, owner: _TokenOwner, now: datetime) -> bool:
        return (self.owner == owner.key and _safe_header_text(self.token)
                and type(self.expires_at) is datetime and self.expires_at.tzinfo is None
                and now < self.expires_at - timedelta(minutes=5))


_TOKEN_CACHE: dict[str, _TokenEntry] = {}


def _token_cache_paths(env: str) -> tuple[Path, Path]:
    from pathlib import Path
    safe_env = str(env or "practice").lower().replace("/", "_")
    base = Path("runtime/private")
    base.mkdir(parents=True, exist_ok=True)
    suffix = "real" if safe_env in {"real", "live", "prod", "production"} else "practice"
    # Keep the existing environment-wide refresh lock. The unkeyed file
    # name is retained for compatibility, but never a credential proof.
    return base / f"kis_token_us_{suffix}.json", base / f"kis_token_us_{suffix}.lock"


def _scoped_token_path(owner: _TokenOwner):
    old, _ = _token_cache_paths(owner.env)
    return old.with_name(f"{old.stem}_v2_{owner.key}.json")


_MAX_TOKEN_CACHE_BYTES = 64 * 1024


def _read_token_file(owner: _TokenOwner) -> _TokenEntry | None:
    if type(owner) is not _TokenOwner:
        return None
    try:
        import stat
        cache_path = _scoped_token_path(owner)
        # Invalid private paths are misses, never an indefinite wait on a
        # FIFO/device/symlink or an unbounded file read.
        fd = os.open(cache_path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        try:
            meta = os.fstat(fd)
            if (not stat.S_ISREG(meta.st_mode) or meta.st_mode & 0o077
                    or meta.st_uid != os.getuid() or not 0 < meta.st_size <= _MAX_TOKEN_CACHE_BYTES):
                return None
            with os.fdopen(fd, "rb", closefd=False) as stream:
                raw = stream.read(_MAX_TOKEN_CACHE_BYTES + 1)
            after = os.fstat(fd)
            if (len(raw) != meta.st_size or len(raw) > _MAX_TOKEN_CACHE_BYTES
                    or after.st_size != meta.st_size or after.st_mtime_ns != meta.st_mtime_ns):
                return None
        finally:
            os.close(fd)
        data = json.loads(raw.decode("utf-8"))
        if (type(data) is not dict or type(data.get("v")) is not int or data["v"] != 2
                or data.get("owner") != owner.key or type(data.get("expires_at")) is not str
                or type(data.get("access_token")) is not str):
            return None
        entry = _TokenEntry(owner.key, data["access_token"], datetime.fromisoformat(data["expires_at"]))
        return entry if entry.usable(owner, datetime.utcnow()) else None
    except Exception:
        return None


def _write_token_file(owner: _TokenOwner, entry: _TokenEntry) -> None:
    import tempfile
    from pathlib import Path
    if type(entry) is not _TokenEntry or not entry.usable(owner, datetime.utcnow()):
        raise KisUSClientError("US_TOKEN_CACHE_OWNER_UNPROVEN")
    if len(entry.token) > _MAX_TOKEN_CACHE_BYTES:
        raise KisUSClientError("US_TOKEN_CACHE_SIZE_UNPROVEN")
    try:
        raw = json.dumps({"v": 2, "owner": owner.key, "access_token": entry.token,
                          "expires_at": entry.expires_at.isoformat()}, ensure_ascii=True).encode("ascii")
    except (UnicodeError, TypeError, ValueError):
        raise KisUSClientError("US_TOKEN_CACHE_ENCODING_UNPROVEN") from None
    if len(raw) > _MAX_TOKEN_CACHE_BYTES:
        raise KisUSClientError("US_TOKEN_CACHE_SIZE_UNPROVEN")
    # An owner-specific private file, atomically replaced while the original
    # environment lock is held. mkstemp creates mode 0600. Do not touch the
    # old unkeyed file or expose a fingerprint/path on an OS error.
    tmp = None
    try:
        cache_path = _scoped_token_path(owner)
        fd, tmp_name = tempfile.mkstemp(prefix=f".{cache_path.name}.", dir=cache_path.parent)
        tmp = Path(tmp_name)
        with os.fdopen(fd, "wb") as stream:
            stream.write(raw)
        os.replace(tmp, cache_path)
    except OSError:
        raise KisUSClientError("US_TOKEN_CACHE_WRITE_FAILED") from None
    finally:
        if tmp is not None:
            try:
                tmp.unlink(missing_ok=True)
            except OSError:
                pass


class KisUSClientError(Exception):
    """KIS US API 오류."""


class KisUSPreSubmitError(KisUSClientError, RuntimeError):
    """Known failure before the order HTTP request could have reached KIS."""


class KisUSTemporaryError(KisUSClientError):
    """KIS US API 일시적 오류 (재시도 가능)."""


class KisUSClient:
    """KIS 해외주식 모의투자 API 전용 클라이언트.

    Args:
        env: "practice" 만 허용 (실거래 차단)
        offline: True이면 모든 HTTP 호출 금지 (harness/test 용)
    """

    def __init__(self, env: str = "practice", offline: bool = False) -> None:
        if env.lower() != "practice":
            raise RuntimeError(
                f"[US_CLIENT][BLOCKED] reason=env_not_practice env={env!r}"
            )
        self._env = env
        self._offline = bool(offline or kis_http_block_enabled())
        self._base_url = KIS_VTS_BASE_URL
        self._app_key = us_cfg.KIS_APP_KEY
        self._app_secret = us_cfg.KIS_APP_SECRET
        self._cano = us_cfg.CANO
        self._acnt_prdt_cd = us_cfg.ACNT_PRDT_CD
        self._last_request_time: dict[str, float] = {}  # endpoint별 rate limiting
        self._response_cache: dict[tuple, tuple[float, Any]] = {}
        self._temporary_error_streak: dict[tuple, int] = {}
        self.stats = {
            "get_retry_count": 0,
            "post_retry_count": 0,
            "http_fail_final_count": 0,
            "temp_error_count": 0,
            "temp_recovered_count": 0,
            "temp_unrecovered_count": 0,
            "temp_error_raw_log_count": 0,
            "temp_error_sequence_count": 0,
            "temp_recovered_sequence_count": 0,
            "temp_unrecovered_sequence_count": 0,
            "by_api": {},
            "stale_price_fallback_count": 0,
        }
        masked_cano = (self._cano[:4] + "****") if self._cano else ""
        port = "29443" if "29443" in self._base_url else ""
        logger.info(
            "[US_ACCOUNT][BOOT] env=%s base_url=%s port=%s dry_run=%s live_order=%s cano=%s acnt_prdt_cd=%s is_practice=%s",
            os.getenv("KIS_ENV", self._env),
            self._base_url.replace("https://", ""),
            port,
            str(os.getenv("DRY_RUN", "1")).lower(),
            str(os.getenv("DRY_RUN", "1")).strip() in {"0", "false", "False"},
            masked_cano,
            self._acnt_prdt_cd,
            str(self._env == "practice").lower(),
        )
        self._tick_context = None
        self._stage_deadline: float | None = None
        self._stage_max_attempts: int | None = None
        self._before_order_http = None

    def bind_tick_context(self, context: Any) -> "KisUSClient":
        self._tick_context = context
        return self

    def set_before_order_http(self, callback: Any) -> None:
        self._before_order_http = callback

    def clear_before_order_http(self) -> None:
        self._before_order_http = None

    def _request_budget(self, configured_timeout: float = 10.0, reserve: float = 0.05) -> float:
        """Return a request timeout bounded by the authoritative tick deadline."""
        remaining = float("inf") if self._tick_context is None else float(self._tick_context.remaining_sec())
        stage_deadline = getattr(self, "_stage_deadline", None)
        if stage_deadline is not None:
            remaining = min(remaining, max(0.0, stage_deadline - time.monotonic()))
        if remaining == float("inf"):
            return configured_timeout
        if remaining <= reserve:
            raise KisUSTemporaryError("tick deadline budget exhausted before KIS request")
        return max(0.001, min(configured_timeout, remaining - reserve))

    def _sleep_with_budget(self, delay: float, reserve: float = 0.05) -> bool:
        if self._tick_context is not None and not self._tick_context.has_budget(delay + reserve):
            return False
        stage_deadline = getattr(self, "_stage_deadline", None)
        if stage_deadline is not None and time.monotonic() + delay + reserve > stage_deadline:
            return False
        time.sleep(delay)
        return True

    # ------------------------------------------------------------------
    # Auth
    # ------------------------------------------------------------------

    def _capture_token_owner(self) -> _TokenOwner:
        values = (self._env, self._base_url, self._app_key, self._app_secret)
        if not all(_safe_header_text(x) for x in values):
            raise KisUSClientError("US_TOKEN_OWNER_UNPROVEN")
        return _TokenOwner(*values)

    def _require_token_owner(self, owner: _TokenOwner) -> None:
        if type(owner) is not _TokenOwner or self._capture_token_owner() != owner:
            raise KisUSClientError("US_TOKEN_OWNER_CHANGED")

    def get_access_token(self) -> str:
        """Return a token only under the exact captured local credential owner."""
        self._assert_not_offline("get_access_token")
        return self._get_access_token_for(self._capture_token_owner())

    def _get_access_token_for(self, owner: _TokenOwner) -> str:
        self._assert_not_offline("get_access_token")
        self._require_token_owner(owner)
        key = owner.key
        entry = _TOKEN_CACHE.get(key)
        if type(entry) is _TokenEntry and entry.usable(owner, datetime.utcnow()):
            self._require_token_owner(owner)
            return entry.token

        def from_file():
            self._require_token_owner(owner)
            cached = _read_token_file(owner)
            if type(cached) is _TokenEntry and cached.usable(owner, datetime.utcnow()):
                self._require_token_owner(owner)
                _TOKEN_CACHE[key] = cached
                return cached.token
            return None

        file_token = from_file()
        if file_token is not None:
            logger.info("[US_AUTH][CACHE] source=owner_file")
            return file_token

        import fcntl
        try:
            _, lock_path = _token_cache_paths(owner.env)
            lock_file = lock_path.open("w", encoding="utf-8")
        except OSError:
            raise KisUSClientError("US_TOKEN_CACHE_LOCK_FAILED") from None
        with lock_file as lock_fh:
            while True:
                try:
                    fcntl.flock(lock_fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                    break
                except BlockingIOError as exc:
                    if not self._sleep_with_budget(0.05):
                        raise KisUSTemporaryError("tick deadline exhausted waiting for token lock") from exc
                except OSError:
                    raise KisUSClientError("US_TOKEN_CACHE_LOCK_FAILED") from None
            self._require_token_owner(owner)
            file_token = from_file()
            if file_token is not None:
                logger.info("[US_AUTH][CACHE_AFTER_LOCK] source=owner_file")
                return file_token
            try:
                token = self._request_new_token(_owner=owner)
                self._require_token_owner(owner)
            except Exception as exc:
                # Classification may inspect the original exception, but
                # never expose a raw token, credentials or response.
                self._require_token_owner(owner)
                text = str(exc)
                if "EGW00133" in text or "1분당 1회" in text or "1분 1회" in text or "1 minute" in text or "timeout" in text.lower():
                    logger.warning("[US_AUTH][TOKENP_UNKNOWN_OR_RATE_LIMIT] wait=65")
                    if not self._sleep_with_budget(65.0):
                        raise KisUSTemporaryError(
                            "tick deadline exhausted before token refresh wait"
                        ) from None
                fallback = from_file()
                if fallback is not None:
                    logger.warning("[US_AUTH][TOKENP_FALLBACK] source=owner_file")
                    return fallback
                raise KisUSTemporaryError(f"[US_AUTH][TEMP_ERROR] tokenP failed: {type(exc).__name__}") from None
            self._require_token_owner(owner)
            if not _safe_header_text(token):
                raise KisUSClientError("US_TOKEN_RESPONSE_UNPROVEN")
            entry = _TokenEntry(key, token, datetime.utcnow() + timedelta(hours=23))
            _write_token_file(owner, entry)
            self._require_token_owner(owner)
            _TOKEN_CACHE[key] = entry
            return entry.token

    def _request_new_token(self, *, _owner: _TokenOwner | None = None) -> str:
        self._assert_not_offline("_request_new_token")
        owner = self._capture_token_owner() if _owner is None else _owner
        self._require_token_owner(owner)
        import requests  # lazy import
        url = owner.base_url + TOKEN_PATH
        record_kis_http_call("POST", TOKEN_PATH)
        payload = {
            "grant_type": "client_credentials",
            "appkey": owner.app_key,
            "appsecret": owner.app_secret,
        }
        resp = requests.post(url, json=payload, timeout=self._request_budget())
        resp.raise_for_status()
        data = resp.json()
        token = data.get("access_token")
        if not _safe_header_text(token):
            raise KisUSClientError("[US_AUTH][FAIL] access token unavailable")
        self._require_token_owner(owner)
        logger.info("[US_AUTH][OK] token obtained")
        return token

    # ------------------------------------------------------------------
    # Market Data
    # ------------------------------------------------------------------

    def get_us_price(
        self, symbol: str, exchange: str, *, max_quote_age_sec: float | None = None,
        max_fetch_attempts: int | None = None,
    ) -> dict:
        """해외주식 현재가 조회."""
        self._assert_not_offline("get_us_price")
        tr = get_tr_info("us_price")
        headers = self._build_headers(tr["tr_id"])
        params = {
            "AUTH": "",
            "EXCD": self._resolve_quote_excd(exchange),
            "SYMB": symbol,
        }
        cache_key = ("price", symbol.upper(), self._resolve_quote_excd(exchange))
        ttl = float(os.getenv("US_KIS_PRICE_CACHE_TTL_SEC", "20") or 20)
        if max_quote_age_sec is not None:
            ttl = min(ttl, max(0.0, float(max_quote_age_sec)))
        now_ts = time.time()
        cached = self._response_cache.get(cache_key)
        if cached and 0 <= now_ts - cached[0] <= ttl:
            age_sec = max(0.0, now_ts - float(cached[0]))
            logger.debug("[US_KIS][CACHE_HIT] endpoint=GET_price symbol=%s ttl=%.1f", symbol, ttl)
            cached_payload = dict(cached[1]) if isinstance(cached[1], dict) else cached[1]
            if isinstance(cached_payload, dict):
                cached_payload.update({
                    "_quote_quality": "FRESH_CACHE",
                    "_quote_source": "KIS_CACHE",
                    "_quote_asof_epoch": float(cached[0]),
                    "_quote_age_sec": age_sec,
                })
            return cached_payload
        try:
            fetched_at = time.time()
            fetch_options = ({} if max_fetch_attempts is None else
                             {"max_attempts_override": max_fetch_attempts})
            data = self._get(tr["path"], headers=headers, params=params, **fetch_options)
            if isinstance(data, dict):
                data = dict(data)
                data.update({
                    "_quote_quality": "FRESH",
                    "_quote_source": "KIS_LIVE",
                    "_quote_asof_epoch": fetched_at,
                    "_quote_age_sec": 0.0,
                })
            self._response_cache[cache_key] = (fetched_at, data)
            self._temporary_error_streak[cache_key] = 0
            return data
        except KisUSTemporaryError:
            self._temporary_error_streak[cache_key] = self._temporary_error_streak.get(cache_key, 0) + 1
            if cached and self._temporary_error_streak[cache_key] >= 2:
                self.stats["stale_price_fallback_count"] += 1
                age_sec = max(0.0, time.time() - float(cached[0]))
                logger.warning("[US_KIS][STALE_PRICE_FALLBACK] endpoint=GET_price symbol=%s streak=%d age_sec=%.3f", symbol, self._temporary_error_streak[cache_key], age_sec)
                stale_payload = dict(cached[1]) if isinstance(cached[1], dict) else cached[1]
                if isinstance(stale_payload, dict):
                    stale_payload.update({
                        "_quote_quality": "STALE",
                        "_quote_source": "KIS_STALE_CACHE",
                        "_quote_asof_epoch": float(cached[0]),
                        "_quote_age_sec": age_sec,
                    })
                return stale_payload
            raise

    def get_us_intraday_1m_bars(self, symbol: str, exchange: str, *, count: int = 120) -> list[dict]:
        """READ-ONLY KIS overseas 1-minute bars; never place an order.

        Official KIS overseas-stock minute quotation:
        HHDFS76950200 /uapi/overseas-price/v1/quotations/inquire-time-itemchartprice.
        Returns raw exchange-local rows. Caller MUST discard incomplete/current
        minute bars, wrong trade dates, and missing OHLCV before timing signals.
        """
        self._assert_not_offline("get_us_intraday_1m_bars")
        path = "/uapi/overseas-price/v1/quotations/inquire-time-itemchartprice"
        headers = self._build_headers("HHDFS76950200")
        params = {
            "AUTH": "", "EXCD": self._resolve_quote_excd(exchange),
            "SYMB": str(symbol or "").strip().upper(),
            "NMIN": "1", "PINC": "0", "NEXT": "", "NREC": str(max(1, min(120, int(count)))),
            "FILL": "", "KEYB": "",
        }
        if not params["SYMB"]:
            raise ValueError("missing_intraday_symbol")
        result = self._get(path, headers=headers, params=params)
        if not isinstance(result, dict) or (
            result.get("rt_cd") is not None and str(result.get("rt_cd")) != "0"
        ):
            raise KisUSClientError("KIS_US_1M_BAR_RESPONSE_UNVERIFIED")
        rows = result.get("output2")
        if not isinstance(rows, list):
            raise KisUSClientError("KIS_US_1M_BAR_ROWS_MISSING")
        # Each row keeps its KIS exchange timestamp and native OHLCV.
        # Do not infer minute turnover/VWAP from current-price snapshots.
        logger.info("[US_ENTRY][MINUTE_BARS] symbol=%s rows=%d source=KIS_OVERSEAS_1M",
                    params["SYMB"], len(rows))
        return rows

    def get_us_intraday_1m_page(self, symbol: str, exchange: str, *,
                                before_key: str = "", count: int = 120,
                                deadline_monotonic: float | None = None) -> dict:
        """Bounded authenticated native minute read, with continuation evidence.

        KIS official overseas-stock 030 specifies PINC=1/NEXT=1 and KEYB
        equal to one minute before the preceding page's last minute.
        https://github.com/koreainvestment/open-trading-api/tree/main/examples_llm/overseas_stock/inquire_time_itemchartprice
        Never synthesize missing trades; only the observer's scoped store
        determines whether an actual returned row is admissible.
        """
        from datetime import datetime, timedelta, timezone
        from uuid import uuid4
        self._assert_not_offline("get_us_intraday_1m_page")
        symbol = str(symbol or "").strip().upper()
        if not symbol:
            raise ValueError("missing_intraday_symbol")
        cursor = str(before_key or "")
        if cursor:
            if len(cursor) != 14 or not cursor.isdigit():
                raise ValueError("invalid_native_minute_cursor")
            datetime.strptime(cursor, "%Y%m%d%H%M%S")
        params = {
            "AUTH": "", "EXCD": self._resolve_quote_excd(exchange), "SYMB": symbol,
            "NMIN": "1", "PINC": "1" if cursor else "0", "NEXT": "1" if cursor else "",
            "NREC": str(max(1, min(120, int(count)))), "FILL": "", "KEYB": cursor,
        }
        previous_deadline = getattr(self, "_stage_deadline", None)
        if deadline_monotonic is not None:
            self._stage_deadline = (
                min(previous_deadline, deadline_monotonic) if previous_deadline is not None
                else deadline_monotonic
            )
        try:
            if deadline_monotonic is not None:
                self._request_budget()
            headers = self._build_headers("HHDFS76950200")
            if cursor:
                headers["tr_cont"] = "N"
            requested_at = datetime.now(timezone.utc)
            response = self._get("/uapi/overseas-price/v1/quotations/inquire-time-itemchartprice",
                                 headers=headers, params=params, max_attempts_override=1)
        finally:
            if deadline_monotonic is not None:
                self._stage_deadline = previous_deadline
        observed_at = datetime.now(timezone.utc)
        if not isinstance(response, dict) or str(response.get("rt_cd")) != "0":
            raise KisUSClientError("KIS_US_1M_BAR_RESPONSE_UNVERIFIED")
        rows = response.get("output2")
        if not isinstance(rows, list):
            raise KisUSClientError("KIS_US_1M_BAR_ROWS_MISSING")
        stamps = []
        for row in rows:
            if not isinstance(row, dict):
                continue
            stamp = str(row.get("xymd") or "").replace("-", "") + str(row.get("xhms") or "").replace(":", "").zfill(6)
            try:
                if len(stamp) == 14 and stamp.isdigit():
                    stamps.append(datetime.strptime(stamp, "%Y%m%d%H%M%S"))
            except ValueError:
                continue
        response_meta = response.get("_response_meta") or {}
        cont = str(response_meta.get("tr_cont") or "").upper() if isinstance(response_meta, dict) else ""
        next_key = ""
        if stamps and cont in {"M", "F"}:
            next_key = (min(stamps) - timedelta(minutes=1)).strftime("%Y%m%d%H%M%S")
            if cursor and next_key >= cursor:
                next_key = ""
        logger.info("[US_ENTRY][MINUTE_PAGE] symbol=%s rows=%d cursor=%s next=%s tr_cont=%s",
                    symbol, len(rows), cursor or "LATEST", next_key or "END", cont or "UNKNOWN")
        return {"rows": rows, "next_key": next_key, "requested_at": requested_at,
                "observed_epoch": observed_at.timestamp(), "observation_id": str(uuid4())}

    def get_us_daily_price(self, symbol: str, exchange: str, count: int = 120, as_of_date: str | None = None) -> list[dict]:
        """해외주식 기간별 시세 (일봉)."""
        self._assert_not_offline("get_us_daily_price")
        tr = get_tr_info("us_daily_price")
        headers = self._build_headers(tr["tr_id"])
        # Symbol-level ETF metadata overrides the canonical/listing venue for quotes only.
        from trader.us.symbols import ETF_EXCHANGE_METADATA, resolve_quote_exchange
        if str(symbol).strip().upper() in ETF_EXCHANGE_METADATA:
            exchange = resolve_quote_exchange(symbol)
        bymd = resolve_us_dailyprice_bymd(as_of_date)
        logger.info(
            "[US_DATA_PROVIDER][DAILYPRICE] symbol=%s exchange=%s bymd=%s",
            symbol,
            exchange,
            bymd,
        )
        params = {
            "AUTH": "",
            "EXCD": self._resolve_quote_excd(exchange),
            "SYMB": symbol,
            "GUBN": "0",   # 0: 일, 1: 주, 2: 월
            "BYMD": bymd,
            "MODP": "0",
        }
        cache_key = ("dailyprice", symbol.upper(), self._resolve_quote_excd(exchange), bymd)
        cached = self._response_cache.get(cache_key)
        # Only cache nonempty responses briefly; a recovery run must refetch.
        ttl = max(0.0, float(os.getenv("US_KIS_DAILY_CACHE_TTL_SEC", "60") or 60))
        recovery = os.getenv("US_PREP_RECOVERY_RUN", "0") == "1"
        if cached and not recovery and time.time() - cached[0] < ttl and cached[1].get("output2"):
            logger.debug("[US_KIS][CACHE_HIT] endpoint=GET_dailyprice symbol=%s bymd=%s", symbol, bymd)
            return (cached[1].get("output2") or [])[:count]
        self._response_cache.pop(cache_key, None)
        result = self._get(tr["path"], headers=headers, params=params)
        rows = result.get("output2") or []
        if rows:
            self._response_cache[cache_key] = (time.time(), result)
        return rows[:count]


    def get_us_daily_price_history(
        self,
        symbol: str,
        exchange: str,
        *,
        as_of_date: str,
        required_bars: int = 260,
        stop_at_date: str | None = None,
        max_pages: int = 6,
    ) -> list[dict]:
        """Paginated US daily history fetch, oldest-to-newest with date dedupe."""
        from datetime import timedelta
        from trader.us.dates import canonical_us_bar_date
        rows_by_date: dict = {}
        next_as_of = as_of_date
        seen_pages: set[tuple] = set()
        stop_date = canonical_us_bar_date(stop_at_date) if stop_at_date else None
        pages = 0
        for _ in range(max(1, int(max_pages or 1))):
            page = self.get_us_daily_price(symbol, exchange, int(required_bars), as_of_date=next_as_of)
            dated = []
            for row in page or []:
                d = canonical_us_bar_date(row.get("xymd") or row.get("date") or row.get("stck_bsop_date"))
                if not d:
                    continue
                if stop_date and d <= stop_date:
                    continue
                rows_by_date[d] = row
                dated.append(d)
            pages += 1
            logger.info("[US_OHLCV][PAGE_EVIDENCE] symbol=%s exchange=%s as_of=%s raw_rows=%d accepted_rows=%d stop_at=%s",
                        symbol, exchange, next_as_of, len(page or []), len(dated), stop_at_date)
            page_key = tuple(sorted(dated))
            if not dated or page_key in seen_pages or len(rows_by_date) >= int(required_bars):
                break
            seen_pages.add(page_key)
            oldest = min(dated)
            if stop_date and oldest <= stop_date:
                break
            next_as_of = (oldest - timedelta(days=1)).strftime("%Y%m%d")
        self.last_daily_pages = pages
        out = [rows_by_date[d] for d in sorted(rows_by_date)]
        logger.info("[US_OHLCV][BACKFILL] symbol=%s target=%s fetched=%d pages=%d", symbol, required_bars, len(out), pages)
        return out[-int(required_bars):]

    # ------------------------------------------------------------------
    # Account
    # ------------------------------------------------------------------

    def get_us_present_balance(self) -> dict:
        """Read-only practice account summary, KRW basis; never order authority.

        Official KIS v1_해외주식-008 (VTRP6504R). Practice output1/2 may be
        absent and US holdings may lag during trading. Do not substitute
        this endpoint for the position, orderable cash or native fill API.
        """
        self._assert_not_offline("get_us_present_balance")
        if getattr(self, "env", "practice") != "practice":
            raise KisUSClientError("US_PRESENT_BALANCE_PRACTICE_ONLY")
        tr = get_tr_info("us_present_balance")
        return self._get(
            tr["path"], headers=self._build_headers(tr["tr_id"]),
            params={"CANO": self._cano, "ACNT_PRDT_CD": self._acnt_prdt_cd,
                    "WCRC_FRCR_DVSN_CD": "01", "NATN_CD": "840",
                    "TR_MKET_CD": "00", "INQR_DVSN_CD": "00"},
            max_attempts_override=2,
        )

    def get_us_balance(self, force_refresh: bool = False) -> dict:
        """해외주식 잔고 조회 (다중 거래소).
        
        기본적으로 NASD, NYSE, AMEX 3개 거래소를 조회하여 병합.
        환경변수 US_BALANCE_EXCHANGES로 커스터마이징 가능.
        
        Returns:
            {
                "rt_cd": "0",
                "output1": merged_output1_list,
                "output2": merged_summary_dict,
                "queried_exchanges": ["NASD", "NYSE", "AMEX"],
                "exchange_result_counts": {"NASD": 4, "NYSE": 1, "AMEX": 0},
                "raw_by_exchange": {...}
            }
        """
        self._assert_not_offline("get_us_balance")
        
        default_exchanges = "NASD" if getattr(self, "env", "practice") == "real" else "NASD,NYSE,AMEX"
        exchanges_env = os.getenv("US_BALANCE_EXCHANGES", default_exchanges)
        exchanges = [e.strip().upper() for e in exchanges_env.split(",") if e.strip()]
        if not exchanges:
            exchanges = ["NASD", "NYSE", "AMEX"]
        configured_exchanges = tuple(exchanges)
        configured_budget = max(0.1, float(os.getenv("US_BALANCE_FETCH_BUDGET_SEC", "30")))
        tick_remaining = float("inf") if self._tick_context is None else self._tick_context.remaining_sec()
        # Balance is a pre-routing stage.  Preserve a dedicated portion of the
        # shared tick deadline for exit routing instead of allowing the three
        # exchange sweep to consume it all.
        reserve = max(0.05, float(os.getenv(
            "US_SELL_ROUTING_RESERVE_SEC",
            os.getenv("US_BALANCE_FETCH_RESERVE_SEC", "1"),
        )))
        exchange_by_symbol = getattr(self._tick_context, "exchange_by_symbol", {})
        if tick_remaining < configured_budget + reserve and exchange_by_symbol:
            exchange_map = {"NASDAQ": "NASD", "NYSE": "NYSE", "AMEX": "AMEX"}
            targeted = {
                exchange_map.get(str(exchange).upper(), str(exchange).upper())
                for exchange in exchange_by_symbol.values()
            }
            targeted &= set(exchanges)
            if targeted:
                exchanges = [exchange for exchange in exchanges if exchange in targeted]
                logger.info("[US_BALANCE][TARGETED_EXIT_REFRESH] exchanges=%s", exchanges)

        cache_key = ("balance", tuple(exchanges))
        ttl = float(os.getenv("US_KIS_BALANCE_CACHE_TTL_SEC", "30") or 30)
        cached = self._response_cache.get(cache_key)
        if cached and not force_refresh and time.time() - cached[0] <= ttl and os.getenv("US_KIS_FORCE_BALANCE_REFRESH", "0") not in {"1", "true", "True"}:
            logger.debug("[US_KIS][CACHE_HIT] endpoint=GET_inquire-balance ttl=%.1f", ttl)
            return cached[1]
        prior_stage_deadline = self._stage_deadline
        prior_stage_max_attempts = self._stage_max_attempts
        now_mono = time.monotonic()
        # A nested balance sweep must never extend its parent Stage4/exit
        # deadline. The old assignment temporarily discarded the fork's
        # deadline, then restored an already expired parent before the
        # next source-date inquiry.
        parent_remaining = (float("inf") if prior_stage_deadline is None
                            else max(0.0, prior_stage_deadline - now_mono))
        balance_budget = min(configured_budget, max(0.0, tick_remaining - reserve),
                             parent_remaining)
        if balance_budget <= 0:
            raise KisUSTemporaryError("balance stage budget exhausted before fetch")
        self._stage_deadline = now_mono + balance_budget
        self._stage_max_attempts = (2 if prior_stage_max_attempts is None
                                    else min(2, max(1, int(prior_stage_max_attempts))))
        logger.info("[US_BALANCE] querying exchanges=%s budget_sec=%.3f", exchanges, balance_budget)
        
        try:
            merged_output1: list[dict] = []
            exchange_result_counts: dict[str, int] = {}
            raw_by_exchange: dict[str, Any] = {}
            failed_exchanges: dict[str, str] = {}
            merged_output2: dict = {}
        
            for index, exchange_code in enumerate(exchanges):
                if time.monotonic() >= self._stage_deadline:
                    for skipped in exchanges[index:]:
                        exchange_result_counts[skipped] = 0
                        failed_exchanges[skipped] = "BALANCE_STAGE_BUDGET_EXHAUSTED"
                    break
                try:
                    exchange_data = self._get_us_balance_single_exchange(exchange_code)
                    if time.monotonic() >= self._stage_deadline:
                        # A slow response past the inherited stage budget is
                        # evidence of an incomplete sweep, not an authoritative
                        # account snapshot. Preserve the previous full balance.
                        exchange_result_counts[exchange_code] = 0
                        failed_exchanges[exchange_code] = "BALANCE_STAGE_BUDGET_EXHAUSTED"
                        continue
                    raw_by_exchange[exchange_code] = exchange_data
                
                    # output1 병합
                    ex_output1 = exchange_data.get("output1", [])
                    if isinstance(ex_output1, dict):
                        ex_output1 = [ex_output1]
                    elif not isinstance(ex_output1, list):
                        ex_output1 = []
                
                    # 각 row에 exchange 태깅
                    for row in ex_output1:
                        if isinstance(row, dict):
                            if "ovrs_excg_cd" not in row:
                                row["ovrs_excg_cd"] = exchange_code
                            merged_output1.append(row)
                
                    exchange_result_counts[exchange_code] = len(ex_output1)
                
                    # output2 병합 (첫 번째 유효한 것 사용)
                    if not merged_output2:
                        ex_output2 = exchange_data.get("output2")
                        if isinstance(ex_output2, list) and ex_output2:
                            merged_output2 = ex_output2[0] if isinstance(ex_output2[0], dict) else {}
                        elif isinstance(ex_output2, dict):
                            merged_output2 = ex_output2
                
                    logger.info(
                        "[US_BALANCE][EXCHANGE][DONE] exchange=%s count=%d",
                        exchange_code,
                        len(ex_output1),
                    )
            
                except Exception as exc:
                    logger.warning(
                        "[US_BALANCE][EXCHANGE][ERROR] exchange=%s error=%s",
                        exchange_code,
                        exc,
                    )
                    exchange_result_counts[exchange_code] = 0
                    failed_exchanges[exchange_code] = str(exc)
                    # 일부 거래소 실패 시 계속 진행 (다른 거래소 결과가 있으면 OK)
                    continue
        
            # symbol 중복 병합
            raw_count = sum(exchange_result_counts.values())
            self._balance_conflicts = []
            merged_output1 = self._merge_duplicate_symbols(merged_output1)
            duplicate_skipped = max(0, raw_count - len(merged_output1))
            balance_conflicts = list(self._balance_conflicts)
            if balance_conflicts:
                failed_exchanges["BALANCE_CONFLICT"] = ",".join(balance_conflicts)
        
            logger.info(
                "[US_BALANCE][MERGED] raw_count=%d unique_symbols=%d duplicate_skipped=%d symbols=%s",
                raw_count,
                len(merged_output1),
                duplicate_skipped,
                ",".join([row.get("ovrs_pdno", row.get("pdno", "?")) for row in merged_output1 if isinstance(row, dict)]),
            )
        
            # A successful subset is not a complete account balance. In particular
            # it cannot close positions on venues omitted for a tight tick budget.
            omitted = set(configured_exchanges) - set(exchanges)
            for omitted_exchange in omitted:
                failed_exchanges[omitted_exchange] = "TARGETED_EXIT_REFRESH_NOT_FULL_ACCOUNT"
            balance_complete = not failed_exchanges and len(exchange_result_counts) == len(configured_exchanges)
            result_payload = {
                "rt_cd": "0",
                "output1": merged_output1,
                "output2": merged_output2,
                "queried_exchanges": exchanges,
                "exchange_result_counts": exchange_result_counts,
                "raw_by_exchange": raw_by_exchange,
                "failed_exchanges": failed_exchanges,
                "balance_complete": balance_complete,
                "balance_authoritative": balance_complete,
                "raw_count": raw_count,
                "duplicate_skipped": duplicate_skipped,
                "balance_conflicts": balance_conflicts,
            }
            # Never replace the last-good full snapshot with partial/uncertain data.
            if balance_complete:
                self._response_cache[cache_key] = (time.time(), result_payload)
            return result_payload
        finally:
            self._stage_deadline = prior_stage_deadline
            self._stage_max_attempts = prior_stage_max_attempts
    
    def _get_us_balance_single_exchange(
        self,
        exchange_code: str,
        max_pages: int = 10,
    ) -> dict:
        """단일 거래소에 대한 잔고 조회 (pagination 처리).
        
        Args:
            exchange_code: "NASD", "NYSE", "AMEX" 등
            max_pages: 최대 페이지네이션 수
        
        Returns:
            KIS raw response (output1 list, output2 dict/list)
        """
        tr = dict(get_tr_info("us_balance"))
        tr["tr_id"] = "TTTS3012R" if getattr(self, "env", "practice") == "real" else "VTTS3012R"
        headers = self._build_headers(tr["tr_id"])
        
        logger.info("[US_BALANCE][EXCHANGE][START] exchange=%s", exchange_code)
        
        all_output1: list[dict] = []
        output2: Any = None
        ctx_fk = ""
        ctx_nk = ""
        pagination_complete = False
        
        for page in range(1, max_pages + 1):
            params = {
                "CANO": self._cano,
                "ACNT_PRDT_CD": self._acnt_prdt_cd,
                "OVRS_EXCG_CD": exchange_code,
                "TR_CRCY_CD": "USD",
                "CTX_AREA_FK200": ctx_fk,
                "CTX_AREA_NK200": ctx_nk,
            }
            
            try:
                result = self._get(tr["path"], headers=headers, params=params)
            except Exception as exc:
                logger.warning(
                    "[US_BALANCE][EXCHANGE][PAGE_ERROR] exchange=%s page=%d error=%s",
                    exchange_code,
                    page,
                    exc,
                )
                raise
            
            # output1
            page_output1 = result.get("output1", [])
            if isinstance(page_output1, dict):
                page_output1 = [page_output1]
            elif not isinstance(page_output1, list):
                page_output1 = []
            
            all_output1.extend(page_output1)
            
            # output2 (첫 페이지만)
            if output2 is None:
                output2 = result.get("output2")
            
            # pagination cursor 체크 — 반드시 strip() 처리 (공백 문자열은 다음 페이지 아님)
            next_fk_raw = result.get("ctx_area_fk200") or result.get("CTX_AREA_FK200") or ""
            next_nk_raw = result.get("ctx_area_nk200") or result.get("CTX_AREA_NK200") or ""

            next_fk = str(next_fk_raw).strip()
            next_nk = str(next_nk_raw).strip()
            response_meta = (
                result.get("_response_meta")
                if isinstance(result.get("_response_meta"), dict)
                else {}
            )
            tr_cont = str(response_meta.get("tr_cont") or "").strip().upper()
            if tr_cont and tr_cont not in {"M", "F", "D", "E"}:
                raise KisUSTemporaryError(
                    f"balance pagination unknown status exchange={exchange_code} tr_cont={tr_cont!r}"
                )

            if tr_cont in {"D", "E"}:
                pagination_complete = True
                logger.info(
                    "[US_BALANCE][EXCHANGE][PAGE_END] exchange=%s page=%d reason=tr_cont_%s rows=%d",
                    exchange_code,
                    page,
                    tr_cont,
                    len(page_output1),
                )
                break

            if not next_fk and not next_nk:
                if tr_cont in {"M", "F"}:
                    raise KisUSTemporaryError(
                        f"balance pagination cursor missing exchange={exchange_code} "
                        f"page={page} tr_cont={tr_cont}"
                    )
                pagination_complete = True
                logger.info(
                    "[US_BALANCE][EXCHANGE][PAGE_END] exchange=%s page=%d reason=empty_cursor rows=%d",
                    exchange_code,
                    page,
                    len(page_output1),
                )
                break

            if next_fk == ctx_fk and next_nk == ctx_nk:
                logger.error(
                    "[US_BALANCE][EXCHANGE][PAGINATION_STALLED] exchange=%s page=%d rows=%d",
                    exchange_code,
                    page,
                    len(page_output1),
                )
                raise KisUSTemporaryError(
                    f"balance pagination stalled exchange={exchange_code} page={page}"
                )

            ctx_fk = next_fk
            ctx_nk = next_nk

            logger.debug(
                "[US_BALANCE][EXCHANGE][PAGE] exchange=%s page=%d count=%d next_fk=%s next_nk=%s",
                exchange_code,
                page,
                len(page_output1),
                bool(next_fk),
                bool(next_nk),
            )

        if not pagination_complete:
            logger.error(
                "[US_BALANCE][EXCHANGE][PAGINATION_INCOMPLETE] exchange=%s max_pages=%d rows=%d",
                exchange_code,
                max_pages,
                len(all_output1),
            )
            raise KisUSTemporaryError(
                f"balance pagination incomplete exchange={exchange_code} max_pages={max_pages}"
            )
        
        result_payload = {
            "rt_cd": "0",
            "output1": all_output1,
            "output2": output2,
        }
        return result_payload
    
    def _merge_duplicate_symbols(self, rows: list[dict]) -> list[dict]:
        """symbol 중복 처리.

        원칙:
        1. 완전히 동일한 row (row_key 기준)는 중복 페이지 row → skip.
        2. 같은 symbol + 같은 exchange는 중복 페이지 → skip (합산 금지).
        3. 같은 symbol이라도 다른 exchange이면 cross-exchange 실제 보유 → 제한적 합산 허용.

        Args:
            rows: output1 row list

        Returns:
            중복 제거된 row list
        """
        if not rows:
            return []

        seen_exact_rows: set[tuple] = set()
        symbol_map: dict[str, dict] = {}  # symbol → merged row

        for row in rows:
            if not isinstance(row, dict):
                continue

            # symbol 추출
            symbol = row.get("ovrs_pdno") or row.get("pdno") or row.get("PDNO") or ""
            symbol = str(symbol).strip().upper()
            if not symbol:
                continue

            # exchange 추출
            exchange = (
                row.get("ovrs_excg_cd")
                or row.get("tr_mket_name")
                or row.get("exchange")
                or ""
            )
            exchange = str(exchange).strip().upper()

            # qty / orderable_qty / avg_price / market_value / buy_amount
            qty_raw = (
                row.get("ovrs_cblc_qty")
                or row.get("cblc_qty")
                or row.get("hldg_qty")
                or "0"
            )
            orderable_raw = (
                row.get("ord_psbl_qty")
                or row.get("sll_psbl_qty")
                or qty_raw
            )
            avg_price_raw = (
                row.get("pchs_avg_pric")
                or row.get("pchs_avg_price")
                or "0"
            )
            mv_raw = (
                row.get("ovrs_stck_evlu_amt")
                or row.get("frcr_evlu_amt2")
                or row.get("evlu_amt")
                or "0"
            )
            ba_raw = row.get("frcr_pchs_amt1") or row.get("pchs_amt") or "0"

            row_key = (
                symbol,
                exchange,
                str(qty_raw).strip(),
                str(orderable_raw).strip(),
                str(avg_price_raw).strip(),
                str(mv_raw).strip(),
                str(ba_raw).strip(),
            )

            # 1단계: 완전히 동일한 row → 중복 페이지 skip
            if row_key in seen_exact_rows:
                logger.warning(
                    "[US_BALANCE][DUPLICATE_ROW_SKIP] symbol=%s exchange=%s"
                    " qty=%s orderable_qty=%s avg_price=%s market_value=%s",
                    symbol,
                    exchange,
                    qty_raw,
                    orderable_raw,
                    avg_price_raw,
                    mv_raw,
                )
                continue
            seen_exact_rows.add(row_key)

            # 2단계: 새 symbol → 그냥 추가
            if symbol not in symbol_map:
                symbol_map[symbol] = dict(row)
                continue

            # 3단계: 같은 symbol이 이미 있음
            existing = symbol_map[symbol]
            existing_exchange = (
                existing.get("ovrs_excg_cd")
                or existing.get("tr_mket_name")
                or existing.get("exchange")
                or ""
            )
            existing_exchange = str(existing_exchange).strip().upper()
            existing_qty_raw = (
                existing.get("ovrs_cblc_qty")
                or existing.get("cblc_qty")
                or existing.get("hldg_qty")
                or "0"
            )

            if existing_exchange == exchange and exchange:
                if str(existing_qty_raw).strip() != str(qty_raw).strip() or (
                    str(existing.get("pchs_avg_pric") or existing.get("pchs_avg_price") or "0").strip()
                    != str(avg_price_raw).strip()
                ):
                    conflicts = getattr(self, "_balance_conflicts", None)
                    if isinstance(conflicts, list):
                        conflicts.append(symbol)
                logger.warning(
                    "[US_BALANCE][DUPLICATE_SYMBOL_SAME_EXCHANGE_SKIP]"
                    " symbol=%s exchange=%s existing_qty=%s duplicate_qty=%s",
                    symbol,
                    exchange,
                    existing_qty_raw,
                    qty_raw,
                )
                continue
            if existing_exchange == exchange:
                logger.warning(
                    "[US_BALANCE][DUPLICATE_SYMBOL_NO_EXCHANGE_MERGE]"
                    " symbol=%s existing_qty=%s duplicate_qty=%s",
                    symbol,
                    existing_qty_raw,
                    qty_raw,
                )
            else:
                # 다른 exchange → cross-exchange 실제 보유 → 합산 허용
                logger.warning(
                    "[US_BALANCE][DUPLICATE_SYMBOL_CROSS_EXCHANGE_MERGE]"
                    " symbol=%s existing_exchange=%s new_exchange=%s"
                    " existing_qty=%s new_qty=%s",
                    symbol,
                    existing_exchange,
                    exchange,
                    existing_qty_raw,
                    qty_raw,
                )

            # qty 합산
            qty_keys = ("ovrs_cblc_qty", "cblc_qty", "hldg_qty", "qty")
            for k in qty_keys:
                if k in existing and k in row:
                    existing[k] = str(
                        int(self._safe_numeric(existing[k], 0))
                        + int(self._safe_numeric(row[k], 0))
                    )
                    break

            # market_value 합산
            mv_keys = ("ovrs_stck_evlu_amt", "frcr_evlu_amt2", "evlu_amt")
            for k in mv_keys:
                if k in existing and k in row:
                    existing[k] = str(
                        float(self._safe_numeric(existing[k], 0.0))
                        + float(self._safe_numeric(row[k], 0.0))
                    )
                    break

            # buy_amount 합산
            ba_keys = ("frcr_pchs_amt1", "pchs_amt")
            for k in ba_keys:
                if k in existing and k in row:
                    existing[k] = str(
                        float(self._safe_numeric(existing[k], 0.0))
                        + float(self._safe_numeric(row[k], 0.0))
                    )
                    break

            # pnl 합산
            pnl_keys = ("frcr_evlu_pfls_amt", "evlu_pfls_amt", "ovrs_stck_evlu_pfls_amt")
            for k in pnl_keys:
                if k in existing and k in row:
                    existing[k] = str(
                        float(self._safe_numeric(existing[k], 0.0))
                        + float(self._safe_numeric(row[k], 0.0))
                    )
                    break

        return list(symbol_map.values())
    
    def _safe_numeric(self, val: Any, default: float = 0.0) -> float:
        """숫자 변환 (safe)."""
        if val is None or val == "" or val == "-":
            return default
        if isinstance(val, (int, float)):
            return float(val)
        if isinstance(val, str):
            cleaned = val.replace(",", "").strip()
            if not cleaned or cleaned == "-":
                return default
            try:
                return float(cleaned)
            except (ValueError, TypeError):
                return default
        return default

    def get_us_orderable_cash(
        self,
        symbol: str = "AAPL",
        exchange: str = "NASDAQ",
        price: float = 100.0,
    ) -> dict:
        """해외주식 주문 가능 현금 조회.

        Args:
            symbol:   종목 코드 (ITEM_CD). 모의투자에서 필수.
            exchange: 거래소 코드. get_order_exchange_code_for_api() 로 변환.
            price:    호가 (OVRS_ORD_UNPR). 소수점 2자리 문자열.
        """
        self._assert_not_offline("get_us_orderable_cash")
        tr = get_tr_info("us_orderable_cash")
        headers = self._build_headers(tr["tr_id"])
        excg_code = get_order_exchange_code_for_api(exchange)
        params = {
            "CANO": self._cano,
            "ACNT_PRDT_CD": self._acnt_prdt_cd,
            "OVRS_EXCG_CD": excg_code,
            "OVRS_ORD_UNPR": f"{price:.2f}",
            "ITEM_CD": symbol,
        }
        return self._get(tr["path"], headers=headers, params=params)

    # ------------------------------------------------------------------
    # Orders
    # ------------------------------------------------------------------

    def place_us_buy_order(
        self,
        symbol: str,
        exchange: str,
        qty: int,
        price: float,
        order_type: str = "LIMIT",
    ) -> dict:
        """해외주식 매수 주문 (모의투자)."""
        try:
            self._assert_not_offline("place_us_buy_order")
            us_cfg.assert_us_paper_order_allowed()
            if os.getenv("US_KIS_ORDER_ALLOWED") == "0":
                raise RuntimeError(
                    "[US_KIS_ORDER_BLOCKED] US_KIS_ORDER_ALLOWED=0 — KIS order API disabled in signal-only mode"
                )
            if not callable(self._before_order_http):
                raise KisUSPreSubmitError("BUY requires the durable order router before broker HTTP")
            tr = get_tr_info("us_buy_order")
        except Exception as exc:
            if isinstance(exc, KisUSPreSubmitError):
                raise
            raise KisUSPreSubmitError(f"BUY order setup failed before broker HTTP: {exc}") from exc
        return self._place_order(tr, symbol, exchange, qty, price, order_type)

    def place_us_sell_order(
        self,
        symbol: str,
        exchange: str,
        qty: int,
        price: float,
        order_type: str = "LIMIT",
    ) -> dict:
        """해외주식 매도 주문 (모의투자)."""
        try:
            self._assert_not_offline("place_us_sell_order")
            us_cfg.assert_us_paper_order_allowed()
            if os.getenv("US_KIS_ORDER_ALLOWED") == "0":
                raise RuntimeError(
                    "[US_KIS_ORDER_BLOCKED] US_KIS_ORDER_ALLOWED=0 — KIS order API disabled in signal-only mode"
                )
            tr = get_tr_info("us_sell_order")
        except Exception as exc:
            if isinstance(exc, KisUSPreSubmitError):
                raise
            raise KisUSPreSubmitError(f"SELL order setup failed before broker HTTP: {exc}") from exc
        return self._place_order(tr, symbol, exchange, qty, price, order_type)

    def _place_order(
        self,
        tr: dict,
        symbol: str,
        exchange: str,
        qty: int,
        price: float,
        order_type: str,
    ) -> dict:
        try:
            headers = self._build_headers(tr["tr_id"])
            excg_code = get_order_exchange_code_for_api(exchange)
            body = {
                "CANO": self._cano,
                "ACNT_PRDT_CD": self._acnt_prdt_cd,
                "OVRS_EXCG_CD": excg_code,
                "PDNO": symbol,
                "ORD_QTY": str(qty),
                "OVRS_ORD_UNPR": f"{price:.2f}",
                "ORD_SVR_DVSN_CD": "0",
                "ORD_DVSN": "00",  # 지정가
            }
            order_side = "SELL" if "sell" in tr.get("tr_id", "").lower() or "S" in tr.get("order_side", "") else "BUY"
            logger.info(
                "[US_ORDER][REQUEST_SAFE] side=%s symbol=%s exchange_input=%s exchange_api=%s"
                " qty=%s price=%.2f ord_dvsn=%s tr_id=%s",
                order_side,
                symbol,
                exchange,
                excg_code,
                qty,
                price,
                body.get("ORD_DVSN"),
                tr.get("tr_id", ""),
            )
        except Exception as exc:
            if isinstance(exc, KisUSPreSubmitError):
                raise
            raise KisUSPreSubmitError(f"order request setup failed before broker HTTP: {exc}") from exc
        return self._post(tr["path"], headers=headers, body=body)

    def cancel_us_order(
        self,
        *,
        symbol: str,
        exchange: str,
        order_no: str,
    ) -> dict:
        """Cancel the remaining quantity of one US paper order.

        A successful POST is only a cancel acknowledgement.  Callers must
        re-query broker order/fill state before treating the order as terminal.
        """
        self._assert_not_offline("cancel_us_order")
        us_cfg.assert_us_paper_order_allowed()
        if os.getenv("US_KIS_ORDER_ALLOWED") == "0":
            raise RuntimeError(
                "[US_KIS_ORDER_BLOCKED] US_KIS_ORDER_ALLOWED=0 — KIS cancel API disabled in signal-only mode"
            )
        raw_order_no = str(order_no or "").strip()
        if not raw_order_no:
            raise ValueError("cancel_us_order requires order_no")
        tr = get_tr_info("us_order_cancel")
        headers = self._build_headers(tr["tr_id"])
        body = {
            "CANO": self._cano,
            "ACNT_PRDT_CD": self._acnt_prdt_cd,
            "OVRS_EXCG_CD": get_order_exchange_code_for_api(exchange),
            "PDNO": str(symbol or "").strip().upper(),
            "ORGN_ODNO": raw_order_no,
            "RVSE_CNCL_DVSN_CD": "02",
            "ORD_QTY": "0",
            "OVRS_ORD_UNPR": "0",
            "MGCO_APTM_ODNO": "",
            "ORD_SVR_DVSN_CD": "0",
        }
        logger.info(
            "[US_ORDER][CANCEL_REQUEST_SAFE] symbol=%s exchange=%s order_no=%s tr_id=%s",
            body["PDNO"], body["OVRS_EXCG_CD"], raw_order_no, tr["tr_id"],
        )
        return self._post(tr["path"], headers=headers, body=body)

    # ------------------------------------------------------------------
    # Fills
    # ------------------------------------------------------------------

    @staticmethod
    def _broker_date_range_for_us_session(
        us_trade_date: str, *, observed_at: datetime | None = None,
    ) -> tuple[str, str]:
        """Use both KST order dates, but never ask for future KST date on a live tick.

        During the first hours of the NY session the KST calendar has not yet
        reached the next day. A historical session always retains its full
        two-date query range for order recovery.
        """
        from zoneinfo import ZoneInfo
        requested = datetime.strptime(
            str(us_trade_date).replace("-", ""), "%Y%m%d"
        ).date()
        end_date = requested + timedelta(days=1)
        now = observed_at or datetime.now(tz=ZoneInfo("America/New_York"))
        if now.tzinfo is None:
            raise ValueError("observed_at must be timezone-aware")
        if now.astimezone(ZoneInfo("America/New_York")).date() == requested:
            end_date = min(end_date, now.astimezone(ZoneInfo("Asia/Seoul")).date())
        return requested.strftime("%Y%m%d"), end_date.strftime("%Y%m%d")

    @staticmethod
    def _broker_order_us_trade_date(row: dict) -> str | None:
        """Return the NY trading date of a KIS inquire-ccnl order timestamp.

        KIS order date/time are source-local KST, whereas the strategy trade
        date is America/New_York. Missing source time is *unknown*, not proof
        that an order is outside the requested US session.
        """
        raw_date = str(
            row.get("ord_dt") or row.get("ORD_DT") or row.get("trade_date") or ""
        ).replace("-", "").strip()
        raw_time = str(row.get("ord_tmd") or row.get("ORD_TMD") or "").replace(":", "").strip()
        if not raw_date or not raw_time:
            return None
        from zoneinfo import ZoneInfo
        try:
            # KIS overseas inquire-ccnl ORD_DT is the US market-local
            # session date. ORD_TMD is a Korea wall clock: combining both
            # as one Korea calendar day wrongly excludes midnight fills.
            # Validate the source order clock without re-dating the session.
            datetime.strptime(raw_date + raw_time.zfill(6), "%Y%m%d%H%M%S")
            return datetime.strptime(raw_date, "%Y%m%d").date().isoformat()
        except ValueError as exc:
            raise KisUSClientError(
                f"KIS order date/time schema invalid: source_date={raw_date!r} source_time={raw_time!r}"
            ) from exc

    @classmethod
    def _filter_broker_rows_for_us_trade_date(cls, rows: list[dict], trade_date: str) -> list[dict]:
        """Prevent the two-day KST broker request from importing the next US day."""
        matched: list[dict] = []
        excluded = 0
        for row in rows:
            broker_us_date = cls._broker_order_us_trade_date(row)
            if broker_us_date is None:
                # Real broker evidence lacking both source date and source time
                # cannot be safely assigned to a US trading session.
                if any(row.get(key) not in (None, "") for key in (
                    "pdno", "PDNO", "ft_ord_qty", "ord_qty", "ft_ccld_qty", "nccs_qty"
                )):
                    raise KisUSClientError(
                        "KIS_BROKER_ORDER_DATE_UNVERIFIED: source ord_dt/ord_tmd missing"
                    )
                # Minimal mock/empty status rows carry no executable evidence.
                matched.append(row)
                continue
            if broker_us_date == trade_date:
                matched.append(row)
            else:
                excluded += 1
        logger.info(
            "[US_FILLS][BROKER_KST_TO_ET_DATE_FILTER] requested_us_date=%s "
            "rows_in=%d matched=%d cross_session_excluded=%d",
            trade_date, len(rows), len(matched), excluded,
        )
        return matched

    def get_us_fills_today(self, trade_date: str | None = None) -> list[dict]:
        """Return all same-day overseas order/fill snapshots from KIS practice.

        The practice contract requires blank PDNO/OVRS_EXCG_CD/ORD_DT and date
        range fields. Pagination follows tr_cont plus CTX_AREA_NK200/FK200.
        """
        self._assert_not_offline("get_us_fills_today")
        tr = dict(get_tr_info("us_fills_today"))
        tr["tr_id"] = "TTTS3035R" if getattr(self, "env", "practice") == "real" else "VTTS3035R"
        headers = self._build_headers(tr["tr_id"])

        if trade_date:
            ord_dt = trade_date.replace("-", "")
        else:
            from zoneinfo import ZoneInfo
            from datetime import datetime as dt
            ord_dt = dt.now(tz=ZoneInfo("America/New_York")).strftime("%Y%m%d")

        # A US session crosses midnight in KST: e.g. 2026-10-06 11:14 ET
        # is 2026-10-07 00:14 KST. Query BOTH broker-calendar dates, then
        # match the returned source timestamp to the requested US trade date.
        requested_us_date = datetime.strptime(ord_dt, "%Y%m%d").date().isoformat()
        broker_start_date, broker_end_date = self._broker_date_range_for_us_session(
            ord_dt
        )
        params = self._build_us_fills_params(
            broker_start_date, "PRACTICE_RANGE", end_dt=broker_end_date
        )
        logger.info(
            "[US_FILLS][TRADE_DATE_BRIDGE] us_date=%s broker_kst_start=%s broker_kst_end=%s",
            requested_us_date, ord_dt, broker_end_date,
        )
        all_rows: list[dict] = []
        seen_cursors: set[tuple[str, str]] = set()
        # Query-specific evidence: only a completed cursor walk may be certified.
        # This is read-only metadata, not proof that historic broker orders exist.
        from uuid import uuid4
        self._last_us_fills_query_evidence = {
            "query_id": str(uuid4()),
            "all_symbols": params.get("PDNO") == "",
            "all_sides": params.get("SLL_BUY_DVSN") == "00",
            "all_statuses": params.get("CCLD_NCCS_DVSN") == "00",
            "all_exchanges": params.get("OVRS_EXCG_CD") == "",
            "complete": False, "us_trade_date": requested_us_date,
            "broker_kst_start": broker_start_date,
            "broker_kst_end": broker_end_date, "pages": 0,
        }
        max_pages = 10

        for page_index in range(max_pages):
            page_headers = dict(headers)
            if page_index > 0:
                page_headers["tr_cont"] = "N"
            logger.info(
                "[US_FILLS][REQUEST] schema=PRACTICE_RANGE ord_dt=%s endpoint=inquire-ccnl page=%d",
                ord_dt,
                page_index + 1,
            )
            try:
                result = self._get(
                    tr["path"],
                    headers=page_headers,
                    params=params,
                    suppress_final_log=True,
                )
            except Exception as exc:
                error_msg = str(exc)
                if "EGW002" in error_msg or "RATE" in error_msg.upper():
                    raise KisUSTemporaryError(f"KIS temporary error: {error_msg}") from exc
                raise KisUSClientError(f"KIS fills contract error: {error_msg}") from exc

            rows = result.get("output") or []
            if isinstance(rows, dict):
                rows = [rows]
            all_rows.extend(row for row in rows if isinstance(row, dict))

            response_meta = result.get("_response_meta") if isinstance(result.get("_response_meta"), dict) else {}
            tr_cont = str(response_meta.get("tr_cont") or "").strip().upper()
            nk200 = str(result.get("ctx_area_nk200") or result.get("CTX_AREA_NK200") or "").strip()
            fk200 = str(result.get("ctx_area_fk200") or result.get("CTX_AREA_FK200") or "").strip()
            cursor = (nk200, fk200)

            if tr_cont and tr_cont not in {"M", "F", "D", "E"}:
                raise KisUSClientError(
                    f"KIS fills pagination contract error: unknown tr_cont={tr_cont!r}"
                )

            if tr_cont in {"D", "E"} or (not tr_cont and cursor == ("", "")):
                logger.info(
                    "[US_FILLS][FETCHED] count=%d pages=%d status=OK schema=PRACTICE_RANGE",
                    len(all_rows),
                    page_index + 1,
                )
                filtered = self._filter_broker_rows_for_us_trade_date(
                    all_rows, requested_us_date
                )
                # Emit only counts/dates; no account details or raw KIS pages.
                self._last_us_fills_query_evidence = {
                    **self._last_us_fills_query_evidence,
                    "complete": True, "us_trade_date": requested_us_date,
                    "broker_kst_start": broker_start_date,
                    "broker_kst_end": broker_end_date,
                    "pages": page_index + 1, "raw_rows": len(all_rows),
                    "filtered_rows": len(filtered),
                }
                return filtered

            # M/F explicitly means continuation. If KIS omits the response
            # header but still supplies a cursor, follow the cursor rather than
            # treating a potentially truncated page as complete.
            if cursor == ("", "") or cursor in seen_cursors:
                raise KisUSClientError(
                    f"KIS fills pagination contract error: tr_cont={tr_cont!r} cursor={cursor!r}"
                )
            seen_cursors.add(cursor)
            params = dict(params)
            params["CTX_AREA_NK200"] = nk200
            params["CTX_AREA_FK200"] = fk200

        raise KisUSClientError(f"KIS fills pagination exceeded max_pages={max_pages}")

    def get_us_today_orders(self, trade_date: str | None = None) -> list[dict]:
        """Return KIS same-day overseas order/fill rows for status normalization."""
        return self.get_us_fills_today(trade_date=trade_date)

    def _build_us_fills_params(
        self, ord_dt: str, schema: str, *, end_dt: str | None = None,
    ) -> dict:
        """Build the official KIS practice inquire-ccnl parameter contract."""
        if schema not in {"PRACTICE_RANGE", "ALL_DATES", "ORD_DT", "ORD_RANGE"}:
            raise ValueError(f"unknown fills schema: {schema}")
        real_mode = getattr(self, "env", "practice") == "real"
        return {
            "CANO": self._cano,
            "ACNT_PRDT_CD": self._acnt_prdt_cd,
            "PDNO": "%" if real_mode else "",
            "ORD_STRT_DT": ord_dt,
            "ORD_END_DT": end_dt or ord_dt,
            "SLL_BUY_DVSN": "00",
            "CCLD_NCCS_DVSN": "00",
            "OVRS_EXCG_CD": "NASD" if real_mode else "",
            "SORT_SQN": "DS",
            "ORD_DT": "",
            "ORD_GNO_BRNO": "",
            "ODNO": "",
            "CTX_AREA_NK200": "",
            "CTX_AREA_FK200": "",
        }

    # ------------------------------------------------------------------
    # HTTP helpers
    # ------------------------------------------------------------------

    def _build_headers(self, tr_id: str) -> dict:
        if self._offline:
            token, app_key, app_secret = "OFFLINE_TOKEN", self._app_key, self._app_secret
        else:
            owner = self._capture_token_owner()
            token = self._get_access_token_for(owner)
            self._require_token_owner(owner)
            app_key, app_secret = owner.app_key, owner.app_secret
        return {
            "content-type": "application/json; charset=utf-8",
            "authorization": f"Bearer {token}",
            "appkey": app_key,
            "appsecret": app_secret,
            "tr_id": tr_id,
            "custtype": "P",
        }

    def _resolve_quote_excd(self, exchange: str) -> str:
        from trader.us.symbols import get_quote_exchange_code
        return get_quote_exchange_code(exchange)

    def _get_rate_limit_for_path(self, path: str) -> tuple[float, float]:
        """경로별 rate limit 반환 (min_sec, max_sec)."""
        if "dailyprice" in path:
            return (0.4, 0.7)
        elif "/quotations/price" in path:
            return (0.3, 0.5)
        elif "order" in path.lower():
            return (1.0, 1.0)
        else:
            return (0.7, 0.7)  # trading 기본

    def _apply_rate_limit(self, path: str, *, urgent: bool = False) -> None:
        """API 호출 전 rate limiting 적용."""
        endpoint_key = path.split("?")[0]  # query string 제거
        last_time = self._last_request_time.get(endpoint_key, 0.0)
        min_sec, max_sec = self._get_rate_limit_for_path(path)
        interval = random.uniform(min_sec, max_sec)
        
        elapsed = time.time() - last_time
        if elapsed < interval:
            sleep_time = interval - elapsed
            logger.debug(f"[US_KIS][RATE_LIMIT] path={path!r} sleep={sleep_time:.3f}s")
            if not self._sleep_with_budget(sleep_time):
                raise KisUSTemporaryError(
                    f"rate-limit wait exceeds tick deadline path={path}"
                )
        
        # Optional cross-process, account-wide pacing. Endpoint clocks are
        # local to each KIS client and cannot prevent a WSL Session + Worker
        # from bursting the same account simultaneously.
        if os.getenv("US_SHARED_KIS_LIMITER_ENABLED", "0") == "1":
            try:
                from trader.account_state import get_account_key
                from trader.us.execution.shared_kis_limiter import wait_for_shared_slot
                wait_for_shared_slot(
                    get_account_key(env=self._env),
                    min_interval_sec=max(
                        min_sec,
                        float(os.getenv("US_SHARED_KIS_HTTP_MIN_INTERVAL_SEC", "0.35")),
                    ),
                    sleep_with_budget=self._sleep_with_budget,
                    urgent=urgent,
                    **({"defer_if_busy": True} if (
                        os.getenv("US_OPENING_OBSERVER_READ_ONLY") == "1"
                        and path.split("?")[0] == "/uapi/overseas-price/v1/quotations/inquire-time-itemchartprice"
                    ) else {}),
                )
            except Exception as exc:
                raise KisUSTemporaryError(
                    "account_scoped_shared_KIS_limiter_unavailable"
                ) from exc
        self._last_request_time[endpoint_key] = time.time()

    def _is_temporary_error(self, err: Exception, data: dict | None = None) -> bool:
        """일시적 오류인지 판단 (재시도 가능)."""
        import requests
        
        # HTTP 상태 코드
        if isinstance(err, requests.exceptions.HTTPError):
            if err.response is not None and err.response.status_code in (500, 429, 502, 503, 504):
                return True
        
        # Timeout
        if isinstance(err, (requests.exceptions.Timeout, requests.exceptions.ConnectionError)):
            return True
        
        # KIS 메시지
        if isinstance(err, KisUSClientError):
            err_msg = str(err).lower()
            if any(word in err_msg for word in ["초과", "egw002", "timeout", "temporarily"]):
                return True
        
        # rt_cd 체크
        if data:
            msg1 = data.get("msg1", "").lower()
            if any(word in msg1 for word in ["초과", "egw002", "일시적"]):
                return True
        
        return False

    def _get(self, path: str, headers: dict, params: dict, *, suppress_final_log: bool = False,
             max_attempts_override: int | None = None) -> dict:
        self._assert_not_offline(f"GET {path}")
        """GET 요청 with retry/backoff.
        
        Args:
            path: API path
            headers: HTTP headers
            params: Query parameters
            suppress_final_log: True이면 최종 실패 시 HTTP_FAIL_FINAL 로그 생략
        """
        import requests
        
        max_attempts = max(1, int(max_attempts_override or getattr(self, "_stage_max_attempts", None) or 5))
        backoff_schedule = [0.7, 1.5, 3.0, 5.0]  # seconds
        last_error: Exception | None = None
        had_temp_error = False
        endpoint = _endpoint_label("GET", path)
        
        for attempt in range(1, max_attempts + 1):
            try:
                if (os.getenv("US_SHARED_KIS_LIMITER_ENABLED", "0") == "1"
                        and _urgent_kis_request("GET", path, headers)):
                    self._apply_rate_limit(path, urgent=True)
                else:
                    self._apply_rate_limit(path)
                
                url = self._base_url + path
                record_kis_http_call("GET", path)
                resp = requests.get(url, headers=headers, params=params, timeout=self._request_budget())
                resp.raise_for_status()
                data = resp.json()
                self._check_rt_cd(data)
                if isinstance(data, dict):
                    response_headers = getattr(resp, "headers", {}) or {}
                    tr_cont = str(response_headers.get("tr_cont") or "").strip()
                    if tr_cont:
                        response_meta = (
                            dict(data.get("_response_meta"))
                            if isinstance(data.get("_response_meta"), dict)
                            else {}
                        )
                        response_meta["tr_cont"] = tr_cont
                        data["_response_meta"] = response_meta
                
                # Success after retry
                if attempt > 1 and last_error:
                    self.stats["temp_recovered_count"] += 1
                    self.stats["temp_recovered_sequence_count"] += 1
                    api_stats = self.stats.setdefault("by_api", {}).setdefault(
                        endpoint,
                        {"temp_error": 0, "recovered": 0, "unrecovered": 0, "sequence": 0},
                    )
                    api_stats["recovered"] += 1
                    logger.info(
                        f"[US_KIS][TEMP_RECOVERED] endpoint={path.split('/')[-1]} attempt={attempt}/{max_attempts} "
                        f"last_error={last_error!r}"
                    )
                
                return data
            
            except Exception as err:
                last_error = err
                is_temp = self._is_temporary_error(err, None)
                
                if is_temp and attempt < max_attempts:
                    self.stats["get_retry_count"] += 1
                    self.stats["temp_error_count"] += 1
                    self.stats["temp_error_raw_log_count"] += 1
                    api_stats = self.stats.setdefault("by_api", {}).setdefault(
                        endpoint,
                        {"temp_error": 0, "recovered": 0, "unrecovered": 0, "sequence": 0},
                    )
                    api_stats["temp_error"] += 1
                    if not had_temp_error:
                        had_temp_error = True
                        self.stats["temp_error_sequence_count"] += 1
                        api_stats["sequence"] += 1
                    backoff_sec = backoff_schedule[min(attempt - 1, len(backoff_schedule) - 1)]
                    jitter = random.uniform(0, 0.3 * backoff_sec)
                    sleep_time = backoff_sec + jitter
                    
                    logger.warning(
                        f"[US_KIS][TEMP_ERROR] endpoint=GET_{path.split('/')[-1]} "
                        f"attempt={attempt}/{max_attempts} error={err!r} backoff={sleep_time:.2f}s"
                    )
                    if not self._sleep_with_budget(sleep_time):
                        raise KisUSTemporaryError(
                            f"GET {path} retry aborted: tick deadline budget exhausted"
                        ) from err
                    continue
                
                # 최종 실패
                if not suppress_final_log:
                    self.stats["http_fail_final_count"] += 1
                    logger.error(
                        f"[US_KIS][FINAL_ERROR] attempt={attempt}/{max_attempts} "
                        f"endpoint={path.split('/')[-1]} attempts={max_attempts} error={err!r} temporary={is_temp}"
                    )
                if is_temp:
                    self.stats["temp_unrecovered_count"] += 1
                    self.stats["temp_unrecovered_sequence_count"] += 1
                    api_stats = self.stats.setdefault("by_api", {}).setdefault(
                        endpoint,
                        {"temp_error": 0, "recovered": 0, "unrecovered": 0, "sequence": 0},
                    )
                    api_stats["unrecovered"] += 1
                    raise KisUSTemporaryError(f"GET {path} failed after {attempt} attempts: {err}") from err
                else:
                    raise
        
        raise KisUSTemporaryError(f"GET {path} exhausted {max_attempts} attempts")

    def _post(self, path: str, headers: dict, body: dict) -> dict:
        self._assert_not_offline(f"POST {path}")
        """POST 요청 with retry/backoff."""
        import requests
        
        # Broker order submission is non-idempotent at the HTTP boundary.  A
        # timeout/connection loss/5xx may mean KIS accepted the order, so never
        # blind-replay an order POST; the router journals the unknown outcome
        # and reconciliation establishes broker truth.
        is_order_submit = "order" in path.lower()
        max_attempts = 1 if is_order_submit else 5
        backoff_schedule = [0.7, 1.5, 3.0, 5.0]  # seconds
        last_error: Exception | None = None
        had_temp_error = False
        endpoint = _endpoint_label("POST", path)
        
        for attempt in range(1, max_attempts + 1):
            http_attempted = False
            try:
                if (os.getenv("US_SHARED_KIS_LIMITER_ENABLED", "0") == "1"
                        and _urgent_kis_request("POST", path, headers)):
                    self._apply_rate_limit(path, urgent=True)
                else:
                    self._apply_rate_limit(path)
                
                url = self._base_url + path
                timeout = self._request_budget()
                if is_order_submit and self._before_order_http is not None:
                    callback = self._before_order_http
                    self._before_order_http = None
                    callback()
                if is_order_submit:
                    # The callback can perform authoritative Stage4 and
                    # reservation DB checks. Its elapsed time counts toward
                    # the same Tick deadline; a timeout measured *before*
                    # those checks must not authorize a late native POST.
                    timeout = self._request_budget()
                # A regular-session tick can reach this point after the exchange
                # closes while waiting on quota, the writer or reservation I/O.
                # Cancellations and reconciliation have separate session rules.
                context = getattr(self, "_tick_context", None)
                if (path == get_tr_info("us_buy_order")["path"]
                        and getattr(context, "session", None) in {"am", "afternoon"}):
                    from trader.us import market_calendar
                    now = market_calendar.now_ny()
                    if (context.trade_date != now.date().isoformat()
                            or market_calendar.us_calendar_load_error()
                            or now.year not in market_calendar.us_calendar_supported_years()
                            or not market_calendar.is_us_regular_market_open(now)):
                        raise KisUSPreSubmitError("US_REGULAR_SESSION_CLOSED_BEFORE_HTTP")
                # A pre-HTTP callback may fence the attempt; a logged POST
                # must not be fabricated when requests.post was never reached.
                record_kis_http_call("POST", path)
                http_attempted = True
                if path.endswith("/trading/order"):
                    from trader._s03_transport_timing_candidate import invoke
                    resp = invoke(
                        "US",
                        lambda: requests.post(url, headers=headers, json=body, timeout=timeout),
                        environment=getattr(self, "_env", None),
                    )
                else:
                    resp = requests.post(url, headers=headers, json=body, timeout=timeout)
                resp.raise_for_status()
                data = resp.json()
                self._check_rt_cd(data)
                
                # Success after retry
                if attempt > 1 and last_error:
                    self.stats["temp_recovered_count"] += 1
                    self.stats["temp_recovered_sequence_count"] += 1
                    api_stats = self.stats.setdefault("by_api", {}).setdefault(
                        endpoint,
                        {"temp_error": 0, "recovered": 0, "unrecovered": 0, "sequence": 0},
                    )
                    api_stats["recovered"] += 1
                    logger.info(
                        f"[US_KIS][TEMP_RECOVERED] endpoint={path.split('/')[-1]} attempt={attempt}/{max_attempts} "
                        f"last_error={last_error!r}"
                    )
                
                return data
            
            except Exception as err:
                if is_order_submit and not http_attempted:
                    raise KisUSPreSubmitError(
                        f"POST {path} failed before broker HTTP: {err}"
                    ) from err
                last_error = err
                is_temp = self._is_temporary_error(err, None)
                
                if is_temp and attempt < max_attempts:
                    self.stats["post_retry_count"] += 1
                    self.stats["temp_error_count"] += 1
                    self.stats["temp_error_raw_log_count"] += 1
                    api_stats = self.stats.setdefault("by_api", {}).setdefault(
                        endpoint,
                        {"temp_error": 0, "recovered": 0, "unrecovered": 0, "sequence": 0},
                    )
                    api_stats["temp_error"] += 1
                    if not had_temp_error:
                        had_temp_error = True
                        self.stats["temp_error_sequence_count"] += 1
                        api_stats["sequence"] += 1
                    backoff_sec = backoff_schedule[min(attempt - 1, len(backoff_schedule) - 1)]
                    jitter = random.uniform(0, 0.3 * backoff_sec)
                    sleep_time = backoff_sec + jitter
                    
                    logger.warning(
                        f"[US_KIS][TEMP_ERROR] endpoint=POST_{path.split('/')[-1]} "
                        f"attempt={attempt}/{max_attempts} error={err!r} backoff={sleep_time:.2f}s"
                    )
                    if not self._sleep_with_budget(sleep_time):
                        raise KisUSTemporaryError(
                            f"POST {path} retry aborted: tick deadline budget exhausted"
                        ) from err
                    continue
                
                # 최종 실패
                self.stats["http_fail_final_count"] += 1
                logger.error(
                    f"[US_KIS][FINAL_ERROR] attempt={attempt}/{max_attempts} "
                    f"endpoint={path.split('/')[-1]} attempts={max_attempts} error={err!r} temporary={is_temp}"
                )
                if is_temp:
                    self.stats["temp_unrecovered_count"] += 1
                    self.stats["temp_unrecovered_sequence_count"] += 1
                    api_stats = self.stats.setdefault("by_api", {}).setdefault(
                        endpoint,
                        {"temp_error": 0, "recovered": 0, "unrecovered": 0, "sequence": 0},
                    )
                    api_stats["unrecovered"] += 1
                    raise KisUSTemporaryError(f"POST {path} failed after {attempt} attempts: {err}") from err
                else:
                    raise
        
        raise KisUSTemporaryError(f"POST {path} exhausted {max_attempts} attempts")

    def _check_rt_cd(self, data: dict) -> None:
        rt_cd = data.get("rt_cd")
        if rt_cd and rt_cd != "0":
            msg = data.get("msg1", "unknown error")
            raise KisUSClientError(f"[US_KIS][FAIL] rt_cd={rt_cd} msg={msg!r}")

    def _assert_not_offline(self, method_name: str) -> None:
        if self._offline or kis_http_block_enabled():
            self._offline = True
            raise RuntimeError(
                f"[US_CLIENT][OFFLINE_BLOCK] method={method_name!r} "
                "HTTP calls not allowed in offline mode"
            )
