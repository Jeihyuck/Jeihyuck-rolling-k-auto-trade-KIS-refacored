# -*- coding: utf-8 -*-
# kis_wrapper.py — KIS OpenAPI wrapper (practice/real 공용)
# - 세션/리트라이/레이트리밋
# - 토큰 캐시
# - 시세/일봉/ATR
# - 잔고/주문
# - ✅ 예수금: output2.ord_psbl_cash 우선 사용 (fallback: nrcvb_buy_amt → dnca_tot_amt, 최후: 최근 캐시)
# - ✅ SSL EOF/JSON Decode 등 일시 오류 내성 강화
# - ✅ 시세 0원 방지(J↔U, A접두/무접두 교차, 지수 백오프 재시도)
# - ✅ 잔고 페이징(ctx_area_*) , empty 순간응답 디바운스
# - ✅ [NEW] 세션 리셋/지수형 백오프를 포함한 안전요청(_safe_request), 체결 후 잔고 동기화(refresh_after_order)
# - ✅ [PATCH] 가격조회 TTL 캐시 + inflight 공유 + 레이트리미터 + 서킷 브레이커

import os
import json
import time
import random
import logging
import hashlib
import math
import threading
import uuid
import copy
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
from typing import Dict, List, Optional, Tuple, Any

import requests
import pytz
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from urllib3.exceptions import ConnectTimeoutError, ReadTimeoutError, MaxRetryError, NewConnectionError
from urllib.parse import urlparse
import sqlalchemy as sa

from settings import APP_KEY, APP_SECRET, API_BASE_URL, CANO, ACNT_PRDT_CD, KIS_ENV
from trader.kis_rate_limiter import get_kis_limiter
from trader.runtime_paths import runtime_path
from trader.time_utils import is_trading_day, is_trading_window, now_kst
from trader.config import (
    DAILY_CAPITAL as DEFAULT_DAILY_CAPITAL,
    MARKET_MAP,
    SUBJECT_FLOW_TIMEOUT_SEC,
    SUBJECT_FLOW_RETRY,
)
from trader.fills import append_fill  # legacy patch point; ACK paths must never call it
from trader.db.engine import make_engine
from trader.db.schema import PRICE_DAILY
from trader.rate_limit import get_kis_gate
from trader.cache_ttl import price_cache, PRICE_SNAPSHOT_TTL_SEC
from trader.marketdata.kis_ws_price import get_kis_ws_price_service
from trader.eventlog import emit_event
from trader.kr_price_utils import krx_tick, normalize_kr_order_price, normalize_kr_etf_order_price

from trader.kr.tick_io_trace import (measure_kr_tick_io, kr_tick_io_wait_reason,
    current_kr_tick_wait_reason)
from trader.kr import hard_exit_balance_source as _hard_balance
from trader.kr.hard_exit_transport_context import ACTIVE as _validation_physical_active

logger = logging.getLogger(__name__)


def _krx_tick_for_order(price: float) -> int:
    return krx_tick(price)


def _normalize_kr_order_price(price: float, *, side: str = "BUY") -> tuple[int, int]:
    return normalize_kr_order_price(price, side=side)



def _extract_order_pdno_from_kwargs(kwargs: dict[str, Any]) -> str:
    payload = kwargs.get("json")
    if not isinstance(payload, dict):
        raw_data = kwargs.get("data")
        try:
            if isinstance(raw_data, (bytes, bytearray)):
                payload = json.loads(raw_data.decode("utf-8"))
            elif isinstance(raw_data, str):
                payload = json.loads(raw_data)
        except Exception:
            payload = {}
    return str((payload or {}).get("PDNO") or "")

def _is_kis_tick_size_error_body(body: Any) -> bool:
    if not isinstance(body, dict):
        return False
    return str(body.get("msg_cd") or "").strip() == "40030000" or "호가단위 오류" in str(body.get("msg1") or "")


# ===== [NEW] KIS HTTP 차단 함수 =====
def kis_http_enabled() -> bool:
    """
    KIS API HTTP 호출 허용 여부 판단.
    - FORCE_HTTP=1 → True (DIAG 포함, 최우선 허용)
    - MINERVINI_ONLY=1 → False (FORCE_HTTP=1이면 예외)
    - KIS_HTTP_ENABLED=0/FALSE/NO/OFF → False (차단)
    - KIS_HTTP_ENABLED=AUTO → STRATEGY_MODE=LIVE일 때만 True
    - 그 외 → True
    """
    force_http = os.getenv("FORCE_HTTP", "0").strip() == "1"

    # [CRITICAL] MINERVINI_ONLY가 1이면 무조건 HTTP 차단
    from trader.config import MINERVINI_ONLY
    if MINERVINI_ONLY and not force_http:
        return False
    
    v = os.getenv("KIS_HTTP_ENABLED", "AUTO").strip().upper()
    if v in ("0", "FALSE", "NO", "OFF"):
        return force_http
    if v == "AUTO":
        http_enabled = os.getenv("STRATEGY_MODE", "").strip().upper() == "LIVE"
        return http_enabled or force_http
    return True


def _endpoint_path(endpoint: str) -> str:
    parsed = urlparse(str(endpoint or ""))
    return (parsed.path or str(endpoint or "")).lower()


def _endpoint_name(endpoint: str) -> str:
    path = _endpoint_path(endpoint).rstrip("/")
    if not path:
        return "unknown"
    return path.split("/")[-1] or "unknown"


def is_order_endpoint(endpoint: str) -> bool:
    path = _endpoint_path(endpoint)
    return any(
        token in path
        for token in (
            "/trading/order-cash",
            "/trading/order-rvsecncl",
            "/trading/order-resv",
            "/order-cash",
            "/order-rvsecncl",
            "/order/",
        )
    )


def is_data_endpoint(endpoint: str) -> bool:
    path = _endpoint_path(endpoint)
    if "/oauth2/token" in path:
        return True
    return any(
        token in path
        for token in (
            "/quotations/",
            "inquire-price",
            "inquire-daily-itemchartprice",
            "inquire-asking-price-exp-ccn",
            "inquire-investor",
            "program-trade",
            "market-cap",
            "search-stock-info",
            "inquire-daily-ccld",
            "inquire-balance",
            "inquire-psbl-order",
        )
    )


def _resolve_kis_http_caller_route(default: str = "live") -> str:
    raw = (os.getenv("KIS_HTTP_CALLER_ROUTE") or "").strip().lower()
    if raw:
        return raw
    mode = (os.getenv("MODE") or "").strip().lower()
    strategy_mode = (os.getenv("STRATEGY_MODE") or "").strip().upper()
    if mode == "prep":
        return "prep"
    if strategy_mode == "DIAG" and (
        os.getenv("PB1_DIAG_FULL_EXEC", "0").strip() == "1"
        or os.getenv("FORCE_RUN", "0").strip() == "1"
        or os.getenv("WATCHLIST_MODE", "0").strip() == "1"
    ):
        return "manual_test"
    return default


def kis_http_allowed(endpoint: str, strategy_mode: str, allow_data_http_in_diag: bool, caller_route: str | None = None) -> bool:
    normalized_mode = str(strategy_mode or "").strip().upper()
    route = (caller_route or _resolve_kis_http_caller_route(default="live")).strip().lower() or "live"
    if normalized_mode == "DIAG":
        if is_order_endpoint(endpoint):
            return False
        if is_data_endpoint(endpoint):
            if route == "smoke":
                return False
            return bool(allow_data_http_in_diag)
    return True


def is_trading_endpoint(url: str) -> bool:
    return is_order_endpoint(url)


def kis_explicit_offline_mode() -> bool:
    if os.getenv("KIS_EXPLICIT_OFFLINE", "0").strip() == "1":
        return True
    if (os.getenv("DIAG_KIS_CALLS_ENABLED") or "").strip() == "0":
        return True
    return False


def kis_data_http_allowed_in_diag() -> bool:
    """
    DIAG 모드에서 KIS 데이터 HTTP 허용 여부.
    ALLOW_KIS_DATA_HTTP_IN_DIAG=1이면 데이터 조회 허용.
    """
    return os.getenv("ALLOW_KIS_DATA_HTTP_IN_DIAG", "0").strip() == "1"


def _token_rate_limit_response(status: int, body: Any, text: str = "") -> tuple[bool, str]:
    """Recognize only KIS token issuance throttling; never downgrade generic auth failures."""
    if int(status or 0) not in {401, 403}:
        return False, ""
    payload = body if isinstance(body, dict) else {}
    code = str(payload.get("error_code") or payload.get("msg_cd") or "").strip()
    description = str(
        payload.get("error_description")
        or payload.get("msg1")
        or text
        or ""
    ).strip()
    lowered = description.lower()
    limited = (
        code == "EGW00133"
        or "1분당 1회" in description
        or "1분 1회" in description
        or "1 minute" in lowered
    )
    return limited, f"error_code={code or 'UNKNOWN'} description={description[:240]}"


# ✅ Export public exceptions
__all__ = [
    "KisAPI",
    "KisTemporaryError",
    "KisAuthError",
    "KisTokenRateLimitError",
    "KisPermanentError",
    "KisBalanceUnavailable",
    "NetTemporaryError",
    "DataEmptyError",
    "DataShortError",
    "OrderBlockedError",
    "KISBlockedError",
]

_ORDER_BLOCK_STATE: Dict[str, Any] = {"date": None, "reason": None}
_DAILY_CAP_WARNED = False
_BALANCE_CACHE_INVALID_LOGGED = False
_KIS_BREAKER_LOCK = threading.Lock()
# Process-local lease; concurrent callers of the same practice account may
# not launch a second paginated balance probe. No snapshot is shared.
_KR_BALANCE_PROBE_LOCK = threading.Lock()
_KR_BALANCE_PROBES: set[tuple[str, str, str]] = set()
_KIS_BREAKER_STATE: dict | None = None
_KIS_BREAKER_WINDOW_SEC = int(os.getenv("KIS_BREAKER_WINDOW_SEC", "300") or "300")
_KIS_BREAKER_THRESHOLD_ORDER = int(os.getenv("KIS_BREAKER_THRESHOLD_ORDER", "2") or "2")
_KIS_BREAKER_THRESHOLD_AUTH = int(os.getenv("KIS_BREAKER_THRESHOLD_AUTH", "2") or "2")
_KIS_BREAKER_THRESHOLD_DATA = int(os.getenv("KIS_BREAKER_THRESHOLD_DATA", "10") or "10")
_KIS_BREAKER_OPEN_SEC = int(os.getenv("KIS_BREAKER_OPEN_SEC", "60") or "60")
_KIS_BREAKER_STATS: dict[str, int] = {"open_count": 0, "blocked_count": 0, "policy_count": 0}
_KIS_TEMP_ERROR_CODES: set[str] = {
    code.strip()
    for code in (os.getenv("KIS_TEMP_ERROR_CODES") or "EGW00201").split(",")
    if code.strip()
}


class KisTemporaryError(Exception):
    """429/5xx/timeout 등 재시도 가능한 오류."""


class KisOrderOutcomeUnknown(KisTemporaryError):
    """Order request crossed the HTTP boundary but broker ACK could not be decoded."""


class KisAuthError(Exception):
    """401/403 인증 오류."""


class KisTokenRateLimitError(KisAuthError):
    """KIS tokenP 1분당 1회 제한. retry_after 초 뒤 cache reload 우선."""
    def __init__(self, message: str = "KIS token rate limited", retry_after: int = 65) -> None:
        super().__init__(message)
        self.retry_after = retry_after


class KisPermanentError(Exception):
    """기타 4xx 등 영구 오류."""


class KisBalanceUnavailable(KisTemporaryError):
    """잔고 조회 실패."""


class KisBalanceCircuitOpen(KisBalanceUnavailable):
    """Known open balance circuit, not a recoverable page error this cycle."""


class KisBalancePreRequestDeferred(KisBalanceUnavailable):
    """A local admission/deadline/lease prevented any balance request."""


class KisPsblOrderCircuitOpen(KisTemporaryError):
    """Known open orderable-cash circuit; no additional request this cycle."""


class KisOrderPreSubmitBlocked(KisTemporaryError):
    """The broker order endpoint was provably not called."""


class NetTemporaryError(KisTemporaryError):
    """네트워크/SSL 등 일시적 오류를 의미 (제외 금지, 루프 스킵)."""


def is_kr_order_submit_outcome_ambiguous(exc: BaseException) -> bool:
    """Return True when a domestic order may have reached KIS but ACK was lost.

    Only errors proven to happen before the HTTP order request are retry-safe.
    Every other temporary order error is fenced for broker reconciliation so
    the caller never blindly submits the same economic order again.
    """
    from trader.kr.session_stop import PB1SessionStopOrderOutcomeUnknown
    if isinstance(exc, PB1SessionStopOrderOutcomeUnknown):
        return True
    if isinstance(exc, KisOrderPreSubmitBlocked):
        return False
    if not isinstance(exc, KisTemporaryError):
        return False
    message = str(exc or "").upper()
    definitely_pre_submit = (
        "KR_TICK_DEADLINE_EXHAUSTED_BEFORE_KIS_REQUEST",
        "KR_TICK_DEADLINE_EXHAUSTED_DURING_GLOBAL_LIMITER",
        "KR_TICK_DEADLINE_EXHAUSTED_DURING_ENDPOINT_THROTTLE",
        "KR_TICK_DEADLINE_EXHAUSTED_DURING_RATE_LIMIT",
        "FAST_FAIL BREAKER OPEN",
        "HASHKEY",
    )
    return not any(token in message for token in definitely_pre_submit)


_KR_TICK_DEADLINE_STATE = threading.local()


def set_kr_tick_deadline(deadline_monotonic: float | None) -> None:
    """Bind the authoritative KR tick deadline to all KIS I/O in this thread."""
    _KR_TICK_DEADLINE_STATE.deadline = (
        None if deadline_monotonic is None else float(deadline_monotonic)
    )


def _bounded_quote_attempt_count(requested: int, retry_max: int, cap: int | None = None) -> int:
    """Preserve the general quote retry policy, optionally cap PB1 pretrade retries.

    A pretrade quote must still pass the unchanged source-time freshness and
    tradeability checks; a bounded failure only defers that BUY to a later tick.
    """
    attempts = max(1, int(requested), int(retry_max))
    return min(attempts, max(1, int(cap))) if cap is not None else attempts


def get_kr_tick_deadline() -> float | None:
    """Expose the shared deadline so safety layers can reserve tail budget."""
    value = getattr(_KR_TICK_DEADLINE_STATE, "deadline", None)
    return None if value is None else float(value)


def clear_kr_tick_deadline() -> None:
    _KR_TICK_DEADLINE_STATE.deadline = None


def kr_tick_remaining_sec(stage_deadline: float | None = None) -> float:
    deadlines = []
    tick_deadline = getattr(_KR_TICK_DEADLINE_STATE, "deadline", None)
    if tick_deadline is not None:
        deadlines.append(float(tick_deadline))
    if stage_deadline is not None:
        deadlines.append(float(stage_deadline))
    from trader.kr.session_stop import session_drain_deadline
    drain_deadline = session_drain_deadline()
    if drain_deadline is not None:
        deadlines.append(drain_deadline)
    if not deadlines:
        return float("inf")
    return max(0.0, min(deadlines) - time.monotonic())


def _kr_bounded_timeout(
    configured_timeout: Any,
    *,
    stage_deadline: float | None = None,
    reserve_sec: float = 0.05,
) -> Any:
    """Bound one KIS HTTP call by the shared tick/stage deadline."""
    remaining = kr_tick_remaining_sec(stage_deadline)
    if remaining == float("inf"):
        return configured_timeout
    budget = remaining - max(0.0, float(reserve_sec))
    if budget <= 0.05:
        raise KisTemporaryError("KR_TICK_DEADLINE_EXHAUSTED_BEFORE_KIS_REQUEST")
    if isinstance(configured_timeout, (tuple, list)) and len(configured_timeout) >= 2:
        connect_cfg = max(0.05, float(configured_timeout[0]))
        read_cfg = max(0.05, float(configured_timeout[1]))
        connect_budget = min(connect_cfg, max(0.05, budget * 0.25))
        read_budget = min(read_cfg, max(0.05, budget - connect_budget))
        return (connect_budget, read_budget)
    try:
        configured = max(0.05, float(configured_timeout))
    except Exception:
        configured = budget
    return min(configured, budget)


def _kr_sleep_with_budget(
    delay_sec: float,
    *,
    stage_deadline: float | None = None,
    reserve_sec: float = 0.05,
) -> bool:
    delay = max(0.0, float(delay_sec))
    remaining = kr_tick_remaining_sec(stage_deadline)
    if remaining != float("inf") and remaining < delay + max(0.0, float(reserve_sec)):
        logger.warning(
            "[KR_TICK][DEADLINE_ABORT] action=skip_retry_sleep delay=%.3f remaining=%.3f",
            delay,
            remaining,
        )
        return False
    from trader.kr.session_stop import session_drain_scope_active, session_drain_sleep
    with measure_kr_tick_io("KIS_WAIT", current_kr_tick_wait_reason()):
        if not session_drain_scope_active():
            # Retain original unscoped sleep and its existing clock contract.
            time.sleep(delay)
            return True
        return session_drain_sleep(delay, monotonic=time.monotonic, sleep=time.sleep)


class DataEmptyError(Exception):
    """정상응답이나 캔들이 0개 (실제 데이터 없음)."""
    pass


class DataShortError(Exception):
    """정상응답이나 캔들이 need_n 미만."""
    pass


class OrderBlockedError(RuntimeError):
    """주문 하드 가드에 의해 차단된 경우."""


class KISBlockedError(RuntimeError):
    """DIAG 모드에서 KIS API 차단."""
    pass


def botstate_path(*parts: str) -> Path:
    return runtime_path(*parts)


def normalize_base_url(url: str) -> str:
    """API_BASE_URL을 정규화하여 /uapi 중복을 방지."""
    url = url.rstrip("/")
    if url.endswith("/uapi"):
        url = url[:-5]
    return url


def _build_session():
    s = requests.Session()
    retry = Retry(
        total=0, connect=0, read=0, status=0,
        backoff_factor=0,
        status_forcelist=[],
        allowed_methods=["GET", "POST"],
        raise_on_status=False,
    )
    adapter = HTTPAdapter(max_retries=retry, pool_connections=50, pool_maxsize=50)
    s.mount("https://", adapter)
    s.mount("http://", adapter)
    s.headers.update({"User-Agent": "RKMax/1.0", "Connection": "keep-alive"})
    return s


SESSION = _build_session()


def _get_json(url, params=None, timeout=(3.0, 7.0)):
    try:
        r = SESSION.get(url, params=params, timeout=timeout)
        r.raise_for_status()
        return r.json()
    except requests.exceptions.SSLError as e:
        logger.warning("[NET:SSL_ERROR] %s %s", url, e)
        raise NetTemporaryError()
    except requests.exceptions.RequestException as e:
        logger.warning("[NET:REQ_ERROR] %s %s", url, e)
        raise NetTemporaryError()


def safe_strip(val):
    if val is None:
        return ""
    if isinstance(val, str):
        return val.replace("\n", "").replace("\r", "").strip()
    return str(val).strip()


def _digits_only(value: str) -> str:
    return "".join(ch for ch in str(value or "") if ch.isdigit())


def extract_order_no(response: dict | None) -> str | None:
    if not isinstance(response, dict):
        return None
    output = response.get("output") or response.get("output1") or {}
    if isinstance(output, list) and output:
        output = output[0] if isinstance(output[0], dict) else {}
    if not isinstance(output, dict):
        output = {}
    odno = output.get("ODNO") or output.get("odno") or output.get("ord_no") or response.get("ODNO")
    odno_s = str(odno or "").strip()
    return odno_s or None


def mask_order_response(response: Any) -> dict[str, Any]:
    if not isinstance(response, dict):
        return {"type": type(response).__name__}
    output = response.get("output") or response.get("output1") or {}
    if isinstance(output, list) and output:
        output = output[0] if isinstance(output[0], dict) else {}
    if not isinstance(output, dict):
        output = {}
    return {
        "rt_cd": str(response.get("rt_cd") or ""),
        "msg_cd": str(response.get("msg_cd") or ""),
        "msg1": str(response.get("msg1") or "")[:200],
        "odno": extract_order_no(response),
        "blocked": bool(response.get("blocked")),
        "kis_disabled": bool(response.get("_kis_disabled")),
        "output_keys": sorted(output.keys()),
    }


def is_order_accepted(response: dict | None, *, kis_env: str | None = None) -> bool:
    if not isinstance(response, dict):
        return False
    if response.get("blocked") or response.get("_kis_disabled"):
        return False
    rt_cd = str(response.get("rt_cd") or "").strip()
    msg_cd = str(response.get("msg_cd") or "").strip().upper()
    msg1 = str(response.get("msg1") or "").strip().lower()
    odno = extract_order_no(response)
    env_name = str(kis_env or os.getenv("KIS_ENV") or "practice").strip().lower()
    if rt_cd != "0":
        return False
    if odno:
        return True
    if env_name == "practice":
        return msg_cd not in {"NO_TRADE", "LIVE_GATE_BLOCKED", "ORDER_BLOCK"} and "blocked" not in msg1
    return False


def _attach_order_execution_meta(
    response: dict | None,
    *,
    side: str,
    code: str,
    requested_qty: int,
    submitted_qty: int,
    sellable_qty: int | None = None,
    kis_env: str | None = None,
) -> dict | None:
    if not isinstance(response, dict):
        return response
    accepted = bool(is_order_accepted(response, kis_env=kis_env))
    execution = {
        "side": str(side or "").upper(),
        "code": str(code or "").strip(),
        "requested_qty": int(max(0, requested_qty)),
        "submitted_qty": int(max(0, submitted_qty)),
        "sellable_qty": int(max(0, sellable_qty if sellable_qty is not None else submitted_qty)),
        "accepted": accepted,
        "broker_order_id": extract_order_no(response),
    }
    response["_order_execution"] = execution
    response.setdefault("submitted_qty", execution["submitted_qty"])
    response.setdefault("requested_qty", execution["requested_qty"])
    return response


def _json_dumps(body: dict) -> str:
    return json.dumps(body, ensure_ascii=False, separators=(",", ":"), sort_keys=False)


def _deepcopy_json(value: Any) -> Any:
    try:
        return copy.deepcopy(value)
    except Exception:
        return value


def _env_int(name: str, default: int) -> int:
    try:
        raw = os.getenv(name, "").strip()
        return int(raw) if raw else default
    except Exception:
        return default


def _env_float(name: str, default: float) -> float:
    try:
        raw = os.getenv(name, "").strip()
        return float(raw) if raw else default
    except Exception:
        return default


def _env_first_int(names: tuple[str, ...], default: int) -> int:
    for name in names:
        raw = str(os.getenv(name) or "").strip()
        if not raw:
            continue
        try:
            return int(raw)
        except Exception:
            continue
    return default


def _env_first_float(names: tuple[str, ...], default: float) -> float:
    for name in names:
        raw = str(os.getenv(name) or "").strip()
        if not raw:
            continue
        try:
            return float(raw)
        except Exception:
            continue
    return default


def _is_sensitive_log_key(key: str) -> bool:
    lowered = str(key or "").strip().lower()
    return any(token in lowered for token in ("authorization", "token", "secret", "appkey", "appsecret", "hashkey", "cano"))


def sanitize_headers(headers: dict | None) -> dict[str, Any]:
    masked: dict[str, Any] = {}
    for key, value in (headers or {}).items():
        masked[str(key)] = "***" if _is_sensitive_log_key(str(key)) else value
    return masked


def sanitize_log_mapping(payload: dict | None) -> dict[str, Any]:
    masked: dict[str, Any] = {}
    for key, value in (payload or {}).items():
        lowered = str(key or "").strip().lower()
        if _is_sensitive_log_key(lowered) or lowered in {"access_token", "refresh_token", "appsecret", "appkey"}:
            masked[str(key)] = "***"
        else:
            masked[str(key)] = value
    return masked


def _load_price_policy_config() -> dict[str, float]:
    min_interval_ms = _env_first_float(("KIS_PRICE_MIN_INTERVAL_MS",), 0.0)
    min_interval_sec = _env_first_float(
        ("KIS_PRICE_MIN_INTERVAL_SEC", "KIS_INQUIRE_PRICE_MIN_INTERVAL_SEC"),
        0.0,
    )

    if min_interval_ms > 0:
        price_qps = 1000.0 / min_interval_ms
    elif min_interval_sec > 0:
        price_qps = 1.0 / min_interval_sec
    else:
        price_qps = _env_first_float(("KIS_PRICE_QPS", "PRICE_QPS"), 3.0)
    return {
        "ttl_sec": _env_first_float(("KIS_PRICE_CACHE_TTL_SEC", "PRICE_TTL_SEC", "PRICE_SNAPSHOT_TTL_SEC"), 15.0),
        "qps": price_qps,
        "burst": float(_env_first_int(("KIS_PRICE_BURST", "PRICE_BURST"), 3)),
        "circuit_sec": _env_first_float(("KIS_RATE_LIMIT_COOLDOWN_SEC", "PRICE_CIRCUIT_SEC"), 15.0),
        "jitter_sec": _env_first_float(("KIS_PRICE_JITTER_MAX_SEC", "PRICE_JITTER_MAX_SEC"), 0.12),
    }


def _load_breaker_state() -> dict:
    global _KIS_BREAKER_STATE
    if _KIS_BREAKER_STATE is not None:
        return _KIS_BREAKER_STATE
    if not isinstance(_KIS_BREAKER_STATE, dict):
        _KIS_BREAKER_STATE = {"endpoints": {}}
    return _KIS_BREAKER_STATE


def _save_breaker_state(state: dict) -> None:
    global _KIS_BREAKER_STATE
    _KIS_BREAKER_STATE = state


def _breaker_key(method: str, url: str) -> str:
    parsed = urlparse(url)
    path = parsed.path or url
    return f"{method.upper()} {path}"


def _breaker_policy(method: str, url: str) -> dict[str, Any]:
    _ = method
    endpoint_name = _endpoint_name(url)

    if "/oauth2/token" in _endpoint_path(url):
        category = "auth"
        threshold = _KIS_BREAKER_THRESHOLD_AUTH
        applicable = True

    elif is_order_endpoint(url):
        category = "order"
        threshold = _KIS_BREAKER_THRESHOLD_ORDER
        applicable = True

    else:
        category = "data"
        kr_data_breaker_enabled = os.getenv("KR_KIS_DATA_BREAKER_ENABLED", "1").strip() == "1"

        if kr_data_breaker_enabled and endpoint_name in {
            "inquire-price",
            "inquire-balance",
            "inquire-psbl-order",
            "inquire-daily-ccld",
        }:
            applicable = True
            if endpoint_name == "inquire-price":
                threshold = int(os.getenv("KIS_BREAKER_THRESHOLD_PRICE", "3") or "3")
            elif endpoint_name in {"inquire-balance", "inquire-psbl-order"}:
                threshold = int(os.getenv("KIS_BREAKER_THRESHOLD_BALANCE", "2") or "2")
            else:
                threshold = int(os.getenv("KIS_BREAKER_THRESHOLD_DATA", "5") or "5")
        else:
            applicable = False
            threshold = _KIS_BREAKER_THRESHOLD_DATA

    _KIS_BREAKER_STATS["policy_count"] = int(_KIS_BREAKER_STATS.get("policy_count", 0)) + 1
    logger.info(
        "[KIS][BREAKER_POLICY] endpoint=%s category=%s global_breaker_applicable=%s threshold=%s",
        endpoint_name,
        category,
        int(applicable),
        threshold,
    )
    return {
        "endpoint": endpoint_name,
        "category": category,
        "global_breaker_applicable": applicable,
        "threshold": threshold,
    }


def _breaker_check(method: str, url: str) -> tuple[bool, float | None]:
    policy = _breaker_policy(method, url)
    if not bool(policy.get("global_breaker_applicable")):
        return False, None
    key = _breaker_key(method, url)
    now_ts = time.time()
    with _KIS_BREAKER_LOCK:
        state = _load_breaker_state()
        entry = state.get("endpoints", {}).get(key, {})
        open_until = entry.get("open_until")
        if isinstance(open_until, (int, float)) and now_ts < open_until:
            _KIS_BREAKER_STATS["blocked_count"] = int(_KIS_BREAKER_STATS.get("blocked_count", 0)) + 1
            logger.warning(
                "[KIS][BREAKER_BLOCK] endpoint=%s reason=CIRCUIT_OPEN until=%.0f",
                policy.get("endpoint"),
                float(open_until),
            )
            return True, float(open_until)
    return False, None



def kr_balance_circuit_remaining_seconds(*, env: str) -> float:
    """Read-only, process-local retry horizon for the practice KR balance GET.

    No broker call, auth, breaker statistics, or other endpoint state is touched.
    A zero result is NOT balance evidence: it only permits the serial loop to
    perform its next normal, fresh precheck.
    """
    if (str(env or "").lower() != "practice"
            or os.getenv("KR_BALANCE_CIRCUIT_FAST_FAIL", "1") != "1"
            or os.getenv("KR_KIS_DATA_BREAKER_ENABLED", "1").strip() != "1"):
        return 0.0
    key = "GET /uapi/domestic-stock/v1/trading/inquire-balance"
    with _KIS_BREAKER_LOCK:
        entry = _load_breaker_state().get("endpoints", {}).get(key, {})
        until = entry.get("open_until")
        if not isinstance(until, (int, float)) or not math.isfinite(until):
            return 0.0
        return max(0.0, float(until) - time.time())


def _balance_read_transport_reason(error: BaseException) -> str:
    """Bounded typed cause inspection; do not log exception args or URLs."""
    pending = [error]
    seen = set()
    while pending and len(seen) < 8:
        item = pending.pop()
        if id(item) in seen:
            continue
        seen.add(id(item))
        # urllib3 NewConnectionError subclasses ConnectTimeoutError but may
        # mean refusal/DNS rather than an elapsed connection timeout.
        if isinstance(item, NewConnectionError):
            return "CONNECT_ERROR"
        if isinstance(item, (requests.exceptions.ConnectTimeout, ConnectTimeoutError)):
            return "CONNECT_TIMEOUT"
        if isinstance(item, (requests.exceptions.ReadTimeout, ReadTimeoutError)):
            return "READ_TIMEOUT"
        for cause in (item.__cause__, item.__context__,
                      item.reason if isinstance(item, MaxRetryError) else None,
                      *item.args[:3]):
            if isinstance(cause, BaseException):
                pending.append(cause)
    if isinstance(error, requests.exceptions.Timeout):
        return "TIMEOUT_UNSPECIFIED"
    if isinstance(error, requests.exceptions.SSLError):
        return "TLS_ERROR"
    return "NETWORK_ERROR"


def _psbl_order_circuit_fast_fail_enabled(env: str, method: str, url: str) -> bool:
    return (
        str(env or "").lower() == "practice"
        and method.upper() == "GET"
        and _endpoint_path(url) == "/uapi/domestic-stock/v1/trading/inquire-psbl-order"
        and os.getenv("KR_PSBL_ORDER_CIRCUIT_FAST_FAIL", "1") == "1"
    )


def _kr_balance_fast_fail_enabled(env: str, method: str, url: str) -> bool:
    return (
        str(env or "").lower() == "practice"
        and method.upper() == "GET"
        and _endpoint_path(url) == "/uapi/domestic-stock/v1/trading/inquire-balance"
        and os.getenv("KR_BALANCE_CIRCUIT_FAST_FAIL", "1") == "1"
    )


def _require_kr_balance_circuit_ready(method: str, url: str, stage: str) -> None:
    is_open, until = _breaker_check(method, url)
    if is_open:
        logger.warning(
            "[KR_BALANCE][CIRCUIT_OPEN] stage=%s scope=process_endpoint "
            "remaining_sec=%.3f run_id=%s tick_index=%s action=FAIL_CLOSED native_request=0",
            stage, max(0.0, float(until or 0) - time.time()),
            os.getenv("TRADER_RUN_ID") or "NO_RUN_ID",
            os.getenv("PB1_LOOP_TICK_INDEX") or "NO_LOOP",
        )
        raise KisBalanceCircuitOpen("KR_BALANCE_CIRCUIT_OPEN")


def _require_psbl_order_circuit_ready(method: str, url: str, stage: str) -> None:
    is_open, until = _breaker_check(method, url)
    if is_open:
        logger.warning(
            "[KR_PSBL_ORDER][CIRCUIT_OPEN] stage=%s scope=process_endpoint "
            "remaining_sec=%.3f run_id=%s tick_index=%s action=FAIL_CLOSED",
            stage, max(0.0, float(until or 0) - time.time()),
            os.getenv("TRADER_RUN_ID") or "NO_RUN_ID",
            os.getenv("PB1_LOOP_TICK_INDEX") or "NO_LOOP",
        )
        raise KisPsblOrderCircuitOpen("KR_PSBL_ORDER_CIRCUIT_OPEN")


def _breaker_record_temp_failure(method: str, url: str) -> None:
    policy = _breaker_policy(method, url)
    if not bool(policy.get("global_breaker_applicable")):
        return
    key = _breaker_key(method, url)
    now_ts = time.time()
    with _KIS_BREAKER_LOCK:
        state = _load_breaker_state()
        entry = state.setdefault("endpoints", {}).setdefault(key, {})
        failures = entry.get("failures") or []
        if not isinstance(failures, list):
            failures = []
        window_start = now_ts - _KIS_BREAKER_WINDOW_SEC
        failures = [ts for ts in failures if isinstance(ts, (int, float)) and ts >= window_start]
        failures.append(now_ts)
        entry["failures"] = failures
        previous_open_until = entry.get("open_until")
        if len(failures) >= int(policy.get("threshold") or _KIS_BREAKER_THRESHOLD_DATA):
            entry["open_until"] = now_ts + _KIS_BREAKER_OPEN_SEC
            if not isinstance(previous_open_until, (int, float)) or previous_open_until < now_ts:
                _KIS_BREAKER_STATS["open_count"] = int(_KIS_BREAKER_STATS.get("open_count", 0)) + 1
                logger.warning(
                    "[KIS][BREAKER_OPEN] endpoint=%s category=%s fail_count=%s until=%.0f",
                    policy.get("endpoint"),
                    policy.get("category"),
                    len(failures),
                    float(entry["open_until"]),
                )
        state["endpoints"][key] = entry
        _save_breaker_state(state)


def _breaker_record_success(method: str, url: str) -> None:
    policy = _breaker_policy(method, url)
    if not bool(policy.get("global_breaker_applicable")):
        return
    key = _breaker_key(method, url)
    with _KIS_BREAKER_LOCK:
        state = _load_breaker_state()
        entry = state.get("endpoints", {}).get(key)
        if not entry:
            return
        entry["failures"] = []
        entry.pop("open_until", None)
        state["endpoints"][key] = entry
        _save_breaker_state(state)


def safe_float(value: Any, default: float = 0.0) -> float:
    try:
        if value is None:
            return default
        if isinstance(value, str):
            cleaned = value.replace(",", "").strip()
            if cleaned == "":
                return default
            return float(cleaned)
        return float(value)
    except Exception:
        return default


# ========================================================================
# 가격조회 TTL 캐시 + 레이트리미터 + 서킷 브레이커
# ========================================================================

class _TokenBucket:
    """thread-safe token bucket rate limiter"""
    def __init__(self, rate: float, burst: int):
        self.rate = float(rate)
        self.capacity = int(burst)
        self.tokens = float(burst)
        self.updated = time.time()
        self.lock = threading.Lock()

    def acquire(self) -> float:
        """returns sleep seconds needed (0 if ok)"""
        now = time.time()
        with self.lock:
            elapsed = now - self.updated
            self.updated = now
            self.tokens = min(self.capacity, self.tokens + elapsed * self.rate)
            if self.tokens >= 1.0:
                self.tokens -= 1.0
                return 0.0
            need = 1.0 - self.tokens
            wait = need / self.rate if self.rate > 0 else 1.0
            self.tokens = 0.0
            return max(0.0, wait)


@dataclass
class _PriceRow:
    ts: float
    data: dict


class _PriceCache:
    """
    - TTL cache: same code within TTL won't re-call API
    - inflight: concurrent callers share the same result
    - circuit breaker: after EGW002, pause calls for a while
    """
    def __init__(self, ttl_sec: float, circuit_sec: float):
        self.ttl = float(ttl_sec)
        self.circuit_sec = float(circuit_sec)
        self.cache: Dict[Tuple[str, str], _PriceRow] = {}
        self.inflight: Dict[Tuple[str, str], threading.Event] = {}
        self.inflight_result: Dict[Tuple[str, str], dict] = {}
        self.lock = threading.Lock()
        # Backward-compatible aggregate timestamp for observability/tests.
        # Actual blocking is symbol-scoped so one EGW002 never blacks out
        # unrelated candidates.
        self.circuit_until = 0.0
        self.circuit_until_by_code: Dict[str, float] = {}
        self.cache_hits = 0
        self.cache_misses = 0
        self.rate_limit_hits = 0
        self.retry_waits = 0

    def is_circuit_open(self, code: str | None = None) -> bool:
        now = time.time()
        if code:
            normalized = str(code).strip().lstrip("A")
            return now < float(self.circuit_until_by_code.get(normalized, 0.0) or 0.0)
        return now < self.circuit_until

    def circuit_until_for(self, code: str | None = None) -> float:
        if code:
            return float(self.circuit_until_by_code.get(str(code).strip().lstrip("A"), 0.0) or 0.0)
        return float(self.circuit_until)

    def open_circuit(self, *, code: str | None = None, rate_limited: bool = False):
        until = time.time() + self.circuit_sec
        if code:
            normalized = str(code).strip().lstrip("A")
            self.circuit_until_by_code[normalized] = max(
                float(self.circuit_until_by_code.get(normalized, 0.0) or 0.0),
                until,
            )
        else:
            # Aggregate breaker is reserved for truly non-symbol-specific
            # failures. A single symbol EGW002 must not black out unrelated
            # candidates or hide their fresh WebSocket quotes.
            self.circuit_until = max(self.circuit_until, until)
        if rate_limited:
            self.rate_limit_hits += 1

    def get_cached(self, key: Tuple[str, str]) -> Optional[dict]:
        row = self.cache.get(key)
        if not row:
            return None
        if time.time() - row.ts <= self.ttl:
            return row.data
        return None

    def set_cached(self, key: Tuple[str, str], data: dict):
        self.cache[key] = _PriceRow(ts=time.time(), data=data)

    def record_cache_hit(self) -> None:
        self.cache_hits += 1

    def record_cache_miss(self) -> None:
        self.cache_misses += 1

    def record_retry_wait(self) -> None:
        self.retry_waits += 1

    def snapshot_stats(self, *, reset: bool = False) -> dict[str, int]:
        stats = {
            "cache_hit": int(self.cache_hits),
            "cache_miss": int(self.cache_misses),
            "price_http_fail_count": int(self.rate_limit_hits),
            "retry_count": int(self.retry_waits),
        }
        if reset:
            self.cache_hits = 0
            self.cache_misses = 0
            self.rate_limit_hits = 0
            self.retry_waits = 0
        return stats

    def begin_inflight(self, key: Tuple[str, str]) -> Optional[threading.Event]:
        """
        If already inflight, returns its event (caller should wait).
        Else creates inflight and returns None (caller becomes leader).
        """
        with self.lock:
            ev = self.inflight.get(key)
            if ev:
                return ev
            ev = threading.Event()
            self.inflight[key] = ev
            return None

    def finish_inflight(self, key: Tuple[str, str], data: dict):
        with self.lock:
            self.inflight_result[key] = data
            ev = self.inflight.pop(key, None)
            if ev:
                ev.set()

    def wait_inflight(self, key: Tuple[str, str], ev: threading.Event, timeout: float = 5.0) -> dict:
        remaining = kr_tick_remaining_sec()
        wait_budget = min(float(timeout), max(0.0, remaining - 0.05))
        if wait_budget <= 0:
            return {}
        ok = ev.wait(timeout=wait_budget)
        with self.lock:
            return self.inflight_result.pop(key, {}) if ok else {}


# 환경변수에서 설정 로드
_PRICE_POLICY = _load_price_policy_config()
_PRICE_TTL_SEC = float(_PRICE_POLICY["ttl_sec"])
_PRICE_QPS = float(_PRICE_POLICY["qps"])
_PRICE_BURST = int(_PRICE_POLICY["burst"])
_PRICE_CIRCUIT_SEC = float(_PRICE_POLICY["circuit_sec"])
_PRICE_JITTER_MAX_SEC = float(_PRICE_POLICY["jitter_sec"])

# 전역 인스턴스 생성
_price_rl = _TokenBucket(rate=_PRICE_QPS, burst=_PRICE_BURST)
_price_cache = _PriceCache(ttl_sec=_PRICE_TTL_SEC, circuit_sec=_PRICE_CIRCUIT_SEC)


def get_price_runtime_stats(*, reset: bool = False) -> dict[str, int]:
    return _price_cache.snapshot_stats(reset=reset)


def get_breaker_runtime_stats(*, reset: bool = False) -> dict[str, int]:
    stats = {
        "open_count": int(_KIS_BREAKER_STATS.get("open_count", 0)),
        "blocked_count": int(_KIS_BREAKER_STATS.get("blocked_count", 0)),
        "policy_count": int(_KIS_BREAKER_STATS.get("policy_count", 0)),
    }
    if reset:
        _KIS_BREAKER_STATS.update({"open_count": 0, "blocked_count": 0, "policy_count": 0})
    return stats


def _mark_price_rate_limited(endpoint: str, code: str | None, msg_cd: str, msg1: str | None) -> None:
    logger.warning(
        "[KIS][PRICE_RATE_LIMIT][COOLDOWN] endpoint=%s code=%s cooldown=%.2fs msg_cd=%s msg1=%s",
        endpoint,
        code,
        _PRICE_CIRCUIT_SEC,
        msg_cd,
        msg1,
    )
    _price_cache.open_circuit(code=code, rate_limited=True)


def safe_int(value: Any, default: int = 0) -> int:
    return int(safe_float(value, default=float(default)))


def _normalize_balance_snapshot(snapshot: Any) -> dict | None:
    if not isinstance(snapshot, dict):
        return None
    rt_cd = snapshot.get("rt_cd")
    if rt_cd is not None and str(rt_cd) != "0":
        return None
    output1 = snapshot.get("output1")
    if output1 is None:
        output1 = []
    elif isinstance(output1, dict):
        output1 = [output1]
    elif not isinstance(output1, list):
        output1 = []
    output2 = snapshot.get("output2")
    if output2 is None:
        output2 = {}
    elif isinstance(output2, list):
        output2 = output2[0] if output2 and isinstance(output2[0], dict) else {}
    elif not isinstance(output2, dict):
        output2 = {}
    normalized = dict(snapshot)
    normalized["output1"] = output1
    normalized["output2"] = output2
    return normalized


def _summarize_balance_output2(output2: Any) -> dict[str, Any]:
    summary = output2
    if isinstance(summary, list):
        summary = summary[0] if summary and isinstance(summary[0], dict) else {}
    if not isinstance(summary, dict):
        summary = {}

    cash_total = safe_int(
        summary.get("dnca_tot_amt")
        or summary.get("nxdy_excc_amt")
        or summary.get("prvs_rcdl_excc_amt")
        or 0
    )
    order_possible_cash = safe_int(summary.get("ord_psbl_cash") or 0)
    total_asset = safe_int(summary.get("tot_evlu_amt") or summary.get("nass_amt") or 0)
    market_value = safe_int(summary.get("scts_evlu_amt") or summary.get("evlu_amt_smtl_amt") or 0)
    if market_value <= 0 and total_asset > 0 and cash_total >= 0:
        market_value = max(total_asset - cash_total, 0)
    unrealized = safe_int(summary.get("evlu_pfls_smtl_amt") or 0)
    return_pct = safe_float(summary.get("asst_icdc_erng_rt"), 0.0)
    return {
        "cash_total": int(cash_total or 0),
        "order_possible_cash": int(order_possible_cash or 0),
        "market_value": int(market_value or 0),
        "total_asset": int(total_asset or 0),
        "unrealized": int(unrealized or 0),
        "return_pct": float(return_pct or 0.0),
        "parser": "output2_dict" if summary else "fallback_empty",
    }


def _is_raw_balance_snapshot(snapshot: Any) -> bool:
    if not isinstance(snapshot, dict):
        return False
    output2 = snapshot.get("output2")
    if isinstance(output2, list) and output2:
        first = output2[0]
        return isinstance(first, dict) and bool(first)
    if isinstance(output2, dict) and output2:
        return True
    return False


def _practice_krx_year_end_order_block(now: datetime, environment: str) -> Optional[str]:
    """Exact published KRX regular-session exceptions, not scheduler admission.

    KRX notice 2026-12-17 (20261216003059): last session Dec 30,
    next session Jan 4 at 10:00 KST. Keep the existing regular-session end,
    all other dates, data collection, reconciliation and real account paths.
    """
    if str(environment or "").lower() != "practice":
        return None
    kst = pytz.timezone("Asia/Seoul")
    local = now.astimezone(kst) if now.tzinfo is not None else kst.localize(now)
    day = local.date().isoformat()
    if day in {"2026-12-31", "2027-01-01"}:
        return "KRX_YEAR_END_NO_REGULAR_SESSION"
    if day == "2027-01-04" and (local.hour, local.minute) < (10, 0):
        return "KRX_FIRST_SESSION_DELAYED_OPEN"
    return None


def _assert_practice_krx_year_end_order_open(environment: str, method: str, path: str) -> None:
    if method.upper() != "POST" or path != "/uapi/domestic-stock/v1/trading/order-cash":
        return
    reason = _practice_krx_year_end_order_block(now_kst(), environment)
    if reason is not None:
        logger.warning("[KRX][REGULAR_SESSION][PRE_IO_DENIED] reason=%s native_request=0", reason)
        raise OrderBlockedError(reason)


def _order_block_reason(now: datetime | None = None) -> Optional[str]:
    now = now or now_kst()
    state_date = _ORDER_BLOCK_STATE.get("date")
    state_reason = _ORDER_BLOCK_STATE.get("reason")
    if state_date and state_date != now.date():
        _ORDER_BLOCK_STATE.update({"date": None, "reason": None})
        state_date, state_reason = None, None
    if state_date == now.date() and state_reason:
        return str(state_reason)
    if not is_trading_day(now):
        _ORDER_BLOCK_STATE.update({"date": now.date(), "reason": "NON_TRADING_DAY"})
        return "NON_TRADING_DAY"
    if not is_trading_window(now):
        return "OUTSIDE_TRADING_WINDOW"
    return None


def _assert_orders_allowed(action: str) -> None:
    block = (os.getenv("PB1_BLOCK_ORDERS") or "").strip().lower() in {"1", "true", "yes", "y"}
    diag_rehearsal = (os.getenv("PB1_DIAG_REHEARSAL") or "").strip().lower() in {"1", "true", "yes", "y"}
    mode = (os.getenv("EFFECTIVE_STRATEGY_MODE") or os.getenv("STRATEGY_MODE") or "").strip().upper()
    live = (os.getenv("LIVE_TRADING_ENABLED") or "").strip().lower() in {"1", "true", "yes", "y"}

    if block or diag_rehearsal or mode == "DIAG" or not live:
        raise OrderBlockedError(
            "Orders are blocked. "
            f"action={action} PB1_BLOCK_ORDERS={os.getenv('PB1_BLOCK_ORDERS')} "
            f"mode={mode} LIVE_TRADING_ENABLED={os.getenv('LIVE_TRADING_ENABLED')}"
        )


def _mark_order_blocked(reason: str, now: datetime | None = None) -> None:
    now = now or now_kst()
    _ORDER_BLOCK_STATE.update({"date": now.date(), "reason": reason})


def _is_order_disallowed(resp: Any) -> Optional[str]:
    if not isinstance(resp, dict):
        return None
    msg1 = str(resp.get("msg1") or "")
    msg_cd = str(resp.get("msg_cd") or "")
    msg = f"{msg1} {msg_cd}".strip()
    primary_phrases = ("영업일이 아닙니다", "주문 가능 시간이 아닙니다", "주문가능시간이 아닙니다")
    if any(p in msg1 for p in primary_phrases):
        return msg or "ORDER_NOT_ALLOWED"

    low = msg.lower()
    keywords = ("휴장", "가능시간", "closed")
    if any(k in low for k in keywords):
        return msg or "ORDER_NOT_ALLOWED"
    status = resp.get("_status")
    if isinstance(status, int) and status in (401, 403):
        return f"HTTP_{status}"
    return None


class _RateLimiter:
    def __init__(self, min_interval_sec: float = 0.20):
        self.min_interval = float(min_interval_sec)
        self.last_at: Dict[str, float] = {}
        self._lock = threading.Lock()

    def wait(self, key: str):
        with self._lock:
            # Rate limits measure elapsed time. Wall-clock corrections must
            # never manufacture excessive sleeps inside PB1's fixed tick budget.
            now = time.monotonic()
            last = self.last_at.get(key, 0.0)
            delta = now - last
            if delta < self.min_interval:
                sleep_sec = self.min_interval - delta + random.uniform(0, 0.03)
                logger.debug(
                    "[KIS][RATE_LIMIT][SLEEP] endpoint=%s sleep=%.3f reason=global_qps_guard",
                    key, sleep_sec,
                )
                if not _kr_sleep_with_budget(sleep_sec):
                    logger.warning(
                        "[KR_KIS_IO][BUDGET_FAILURE] stage=rate_limiter endpoint=%s "
                        "wait_sec=%.3f remaining_sec=%.3f",
                        key, sleep_sec, kr_tick_remaining_sec(),
                    )
                    raise KisTemporaryError("KR_TICK_DEADLINE_EXHAUSTED_DURING_RATE_LIMIT")
            self.last_at[key] = time.monotonic()


def _is_egw002_error(response_data: dict | None, msg_cd: str | None = None) -> bool:
    """EGW002 (초당 거래건수 초과) 에러 판별."""
    if msg_cd and str(msg_cd).startswith("EGW002"):
        return True
    if response_data:
        mc = str(response_data.get("msg_cd") or "")
        if mc.startswith("EGW002"):
            return True
        if "초당 거래건수" in str(response_data.get("msg1") or ""):
            return True
    return False


def _egw002_backoff_sleep(attempt: int = 1) -> float:
    """EGW002 발생 시 backoff + jitter 계산 후 sleep. 실제 sleep 시간 반환."""
    base = float(os.getenv("KIS_RATE_LIMIT_BACKOFF_BASE_SEC", os.getenv("KIS_EGW002_BACKOFF_BASE_SEC", "2.0")))
    cap = float(os.getenv("KIS_RATE_LIMIT_BACKOFF_MAX_SEC", os.getenv("KIS_EGW002_BACKOFF_MAX_SEC", "10.0")))
    delay = min(cap, base * (2 ** (attempt - 1))) + random.uniform(0, 0.5)
    logger.warning(
        "[KIS][HTTP][RETRY] reason=EGW002 rate_limit attempt=%s sleep=%.2f base=%.1f cap=%.1f",
        attempt,
        delay,
        base,
        cap,
    )
    if not _kr_sleep_with_budget(delay):
        return 0.0
    return delay


TR_MAP = {
    "practice": {
        "ORDER_BUY": [os.getenv("KIS_TR_ID_ORDER_BUY", "VTTC0012U"), "VTTC0802U"],
        "ORDER_SELL": [os.getenv("KIS_TR_ID_ORDER_SELL", "VTTC0011U"), "VTTC0801U"],
        "BALANCE": [os.getenv("KIS_TR_ID_BALANCE", "VTTC8434R")],
        "PRICE": [os.getenv("KIS_TR_ID_PRICE", "FHKST01010100")],
        "ORDERBOOK": [os.getenv("KIS_TR_ID_ORDERBOOK", "VHKST01010200")],
        "DAILY_CHART": [os.getenv("KIS_TR_ID_DAILY_CHART", "FHKST03010100")],
        "INTRADAY_CHART": [os.getenv("KIS_TR_ID_INTRADAY_CHART", "FHKST03010200")],
        "PSBL_ORDER": [os.getenv("KIS_TR_ID_PSBL_ORDER", "VTTC8908R")],
        "DAILY_CCLD": [os.getenv("KIS_TR_ID_DAILY_CCLD", "VTTC0081R")],
        "TOKEN": "/oauth2/tokenP",
    },
    "real": {
        "ORDER_BUY": [os.getenv("KIS_TR_ID_ORDER_BUY_REAL", "TTTC0012U")],
        "ORDER_SELL": [os.getenv("KIS_TR_ID_ORDER_SELL_REAL", "TTTC0011U")],
        "BALANCE": [os.getenv("KIS_TR_ID_BALANCE_REAL", "TTTC8434R")],
        "PRICE": [os.getenv("KIS_TR_ID_PRICE_REAL", "FHKST01010100")],
        "ORDERBOOK": [os.getenv("KIS_TR_ID_ORDERBOOK_REAL", "FHKST01010200")],
        "DAILY_CHART": [os.getenv("KIS_TR_ID_DAILY_CHART_REAL", "FHKST03010100")],
        "INTRADAY_CHART": [os.getenv("KIS_TR_ID_INTRADAY_CHART_REAL", "FHKST03010200")],
        "PSBL_ORDER": [os.getenv("KIS_TR_ID_PSBL_ORDER_REAL", "TTTC8908R")],
        "DAILY_CCLD": [os.getenv("KIS_TR_ID_DAILY_CCLD_REAL", "TTTC8001R")],
        "TOKEN": "/oauth2/token",
    },
}


def _pick_tr(env: str, key: str) -> List[str]:
    try:
        return TR_MAP[env][key]
    except Exception:
        return []


# --- KisAPI 이하 실전 전체 로직 ---
class KisAPI:
    _token_cache = {"token": None, "expires_at": 0, "issued_at": 0}
    _cache_path: Path | None = None
    _token_lock = threading.Lock()

    def should_cooldown(self, now_kst: datetime | None = None) -> bool:
        """
        VWAP / 롤링K 메인 루프에서 '잠깐 쉬어야 하는 구간'을 체크하는 헬퍼.

        지금은 최소 구현 버전:
        - 항상 False를 리턴해서 쿨다운을 사용하지 않는다.
        - 나중에 점심시간 / 장 마감 직전 / 과열 구간 등 세부 로직을 여기로 옮기면 된다.
        """
        return False

    def __init__(self, kis_env: str | None = None, **kwargs):
        if kis_env is None and "env" in kwargs:
            kis_env = kwargs.pop("env")
        self.CANO = _digits_only(safe_strip(CANO))
        self.ACNT_PRDT_CD = _digits_only(safe_strip(ACNT_PRDT_CD))
        self.env = safe_strip(kis_env or KIS_ENV or "practice").lower()
        if self.env not in ("practice", "real"):
            self.env = "practice"

        # [CHG] 세션 생성 → 멤버로 보관
        self.session = _build_session()

        # [NEW] 네트워크 안전 요청 백오프/세션리셋 파라미터
        self._safe_attempts = max(1, _env_int("KIS_HTTP_MAX_RETRIES", 5))
        self._safe_backoff_base = _env_float("KIS_HTTP_BACKOFF_BASE_SEC", 1.2)
        self._safe_backoff_cap = _env_float("KIS_HTTP_BACKOFF_CAP_SEC", 8.0)
        self._safe_max_seconds = _env_float("KIS_HTTP_MAX_SECONDS", 18.0)

        qps = _env_float("KIS_QPS", 5.0)
        min_interval_sec = 1.0 / qps if qps > 0 else 0.20
        self._limiter = _RateLimiter(min_interval_sec=min_interval_sec)
        # [2026-04-30] 데이터/가격/주문별 세분화된 rate limiter
        self._data_limiter = _RateLimiter(
            min_interval_sec=float(os.getenv("KIS_DATA_MIN_INTERVAL_SEC", "0.35"))
        )
        self._price_limiter = _RateLimiter(
            min_interval_sec=float(os.getenv("KIS_PRICE_MIN_INTERVAL_SEC", "0.35"))
        )
        self._order_limiter = _RateLimiter(
            min_interval_sec=float(os.getenv("KIS_ORDER_MIN_INTERVAL_SEC", "0.25"))
        )
        self._last_hashkey_at = 0.0
        self._last_http_request_at = 0.0
        self._order_hashkey_gap_sec = float(os.getenv("KIS_ORDER_HASHKEY_GAP_SEC", "0.35"))
        self._concurrency_sem = threading.Semaphore(_env_int("KIS_CONCURRENCY", 2))
        self._recent_sells: Dict[str, float] = {}
        self._recent_sells_lock = threading.Lock()
        self._recent_sells_cooldown = 60.0

        self._last_cash: Optional[int] = None  # ✅ 예수금 캐시(네트워크 실패/0원 응답 대응)
        self._balance_cache: Optional[dict] = None
        self._balance_cache_at: Optional[datetime] = None
        self._orderable_cash_cache: Optional[int] = None
        self._orderable_cash_cache_at: Optional[datetime] = None
        self._orderable_cash_cache_ttl_sec = 5.0
        self.safe_mode = False
        self._load_safe_mode_state()

        self.token = self.get_valid_token()
        meta = self._account_param_meta()
        logger.info(
            "[생성자 체크] CANO=%s ACNT_PRDT_CD=%s ENV=%s",
            meta.get("cano_masked"),
            meta.get("acnt_prdt_cd_masked"),
            self.env,
        )

        self._today_open_cache: Dict[str, Tuple[float, float]] = {}  # code -> (open_price, ts)
        self._today_open_ttl = 60 * 60 * 9  # 9시간 TTL (당일만 유효)

        # Daily chart cache: key -> (data, ts)
        self._daily_chart_cache: Dict[Tuple[str, str, str, str, str], Tuple[List[Dict[str, Any]], float]] = {}
        self._daily_chart_ttl = 10 * 60  # 10분 TTL

        # [NEW] 호가 조회 404 쿨다운 캐시
        self.askbid_unavailable_cache: Dict[str, float] = {}  # code -> unavailable_until_timestamp
        self.askbid_cooldown_sec = int(os.getenv("KIS_ASKBID_COOLDOWN_SEC", "3600"))  # 기본 1시간
        self._last_order_submit_at = 0.0
        self._last_data_request_at = 0.0

    def _rate_limit_safe_enabled(self) -> bool:
        return str(os.getenv("PB1_KIS_RATE_LIMIT_SAFE") or "1") == "1"

    def _wait_before_hashkey(self) -> None:
        if self._rate_limit_safe_enabled():
            self._order_limiter.wait("order-hashkey")

    def _wait_before_order_submit(self) -> None:
        if self._rate_limit_safe_enabled():
            self._order_limiter.wait("orders-safe")
            now = time.monotonic()
            required_gap = float(os.getenv("KIS_ORDER_MIN_GAP_SEC", str(self._order_hashkey_gap_sec or 1.10)) or "1.10")
            last_order_anchor = max(float(self._last_hashkey_at or 0.0), float(self._last_order_submit_at or 0.0))
            delta = now - last_order_anchor
            if delta < required_gap:
                sleep_sec = required_gap - delta + random.uniform(0, 0.03)
                logger.warning(
                    "[KIS][RATE_LIMIT][ORDER_GAP] required=%.2f actual=%.2f sleep=%.2f",
                    required_gap,
                    delta,
                    sleep_sec,
                )
                if not _kr_sleep_with_budget(sleep_sec):
                    raise KisTemporaryError("KR_TICK_DEADLINE_EXHAUSTED_DURING_RATE_LIMIT")
            self._last_order_submit_at = time.monotonic()
        self._limiter.wait("orders")

    def _wait_before_data_request(self, endpoint_name: str) -> None:
        if not self._rate_limit_safe_enabled():
            return
        self._data_limiter.wait(endpoint_name)
        required_gap = float(os.getenv("KIS_DATA_MIN_GAP_SEC", "0.35") or "0.35")
        now = time.monotonic()
        delta = now - float(self._last_data_request_at or 0.0)
        if delta < required_gap:
            sleep_sec = required_gap - delta + random.uniform(0, 0.03)
            logger.warning(
                "[KIS][RATE_LIMIT][DATA_GAP] endpoint=%s required=%.2f actual=%.2f sleep=%.2f",
                endpoint_name,
                required_gap,
                delta,
                sleep_sec,
            )
            if not _kr_sleep_with_budget(sleep_sec):
                raise KisTemporaryError("KR_TICK_DEADLINE_EXHAUSTED_DURING_RATE_LIMIT")
        self._last_data_request_at = time.monotonic()

    def _endpoint_min_gap_sec(self, endpoint_name: str, url: str = "") -> float:
        endpoint = str(endpoint_name or "").strip().lower().replace("_", "-")
        path = _endpoint_path(url).lower()
        if endpoint == "hashkey" or "/uapi/hashkey" in path:
            return float(os.getenv("KIS_HASHKEY_MIN_GAP_SEC", "0.50") or "0.50")
        if endpoint in {"order-cash", "order-cash-safe", "orders-safe"} or "order-cash" in path:
            return float(os.getenv("KIS_ORDER_CASH_MIN_GAP_SEC", "0.90") or "0.90")
        if endpoint in {"inquire-balance", "inquire-psbl-order", "psbl-order"} or any(token in path for token in ("inquire-balance", "inquire-psbl-order")):
            return float(os.getenv("KIS_BALANCE_MIN_GAP_SEC", "0.50") or "0.50")
        if endpoint.startswith("inquire") or any(token in path for token in ("inquire-price", "inquire-daily-ccld", "inquire-daily-itemchartprice")):
            return float(os.getenv("KIS_DATA_GLOBAL_MIN_GAP_SEC", "0.30") or "0.30")
        return float(os.getenv("KIS_HTTP_GLOBAL_MIN_GAP_SEC", "0.30") or "0.30")

    def _wait_for_http_gap(self, endpoint_name: str, url: str = "") -> None:
        if not self._rate_limit_safe_enabled():
            return
        required_gap = self._endpoint_min_gap_sec(endpoint_name, url)
        now = time.time()
        delta = now - float(self._last_http_request_at or 0.0)
        if delta < required_gap:
            sleep_sec = required_gap - delta + random.uniform(0, 0.03)
            log_tag = "ORDER_GAP" if ("order-cash" in str(endpoint_name) or "order-cash" in _endpoint_path(url)) else "GLOBAL_GAP"
            logger.warning(
                "[KIS][RATE_LIMIT][%s] endpoint=%s required=%.2f actual=%.2f sleep=%.2f",
                log_tag,
                endpoint_name,
                required_gap,
                delta,
                sleep_sec,
            )
            time.sleep(sleep_sec)
        self._last_http_request_at = time.time()

    def invalidate_balance_cache(self, *, reason: str, codes: list[str] | None = None) -> None:
        with _KR_BALANCE_PROBE_LOCK:
            # A concurrently running probe cannot republish a cache built
            # before this order/receipt invalidation.
            self._balance_invalidation_version = getattr(self, "_balance_invalidation_version", 0) + 1
            self._balance_cache = None
            self._balance_cache_at = None
            if str(getattr(self,"env","") or "").lower()=="practice":
                _hard_balance.advance_locked(self)
                self._hard_balance_return_pair=None
                self._hard_balance_pending_witness=None
                self._hard_balance_runner_link=None
        logger.info(
            "[BALANCE][CACHE][INVALIDATE] reason=%s codes=%s",
            reason,
            list(codes or []),
        )

    def _account_param_meta(self) -> dict:
        cano = _digits_only(self.CANO)
        acnt = _digits_only(self.ACNT_PRDT_CD)
        return {
            "env": self.env,
            "cano_len": len(cano),
            "acnt_prdt_cd_len": len(acnt),
            "cano_masked": f"***{cano[-4:]}" if len(cano) >= 4 else "***",
            "acnt_prdt_cd_masked": f"**{acnt[-1:]}" if len(acnt) >= 1 else "**",
        }

    def _validate_account_params(self) -> tuple[bool, str]:
        meta = self._account_param_meta()
        cano_len = int(meta.get("cano_len") or 0)
        acnt_len = int(meta.get("acnt_prdt_cd_len") or 0)
        if cano_len != 8:
            return False, f"invalid_cano_len:{cano_len}"
        if acnt_len != 2:
            return False, f"invalid_acnt_prdt_cd_len:{acnt_len}"
        return True, "ok"

    def _extract_balance_output2_summary(self, output2: Any) -> dict[str, int | str]:
        row = _as_first_dict(output2) if "_as_first_dict" in globals() else (output2 if isinstance(output2, dict) else {})
        row = row if isinstance(row, dict) else {}
        cash = 0
        cash_key = "none"
        for key in ("dnca_tot_amt", "nxdy_excc_amt", "prvs_rcdl_excc_amt"):
            value = self._cash_to_int(row.get(key))
            if value > 0:
                cash = value
                cash_key = key
                break
        order_possible_cash = 0
        for key in ("ord_psbl_cash", "ord_psbl_amt", "dnca_tot_amt"):
            value = self._cash_to_int(row.get(key))
            if value > 0:
                order_possible_cash = value
                break
        market_value = 0
        market_value_key = "none"
        for key in ("scts_evlu_amt", "evlu_amt_smtl_amt"):
            value = self._cash_to_int(row.get(key))
            if value > 0:
                market_value = value
                market_value_key = key
                break
        total_asset = 0
        total_asset_key = "none"
        for key in ("tot_evlu_amt", "nass_amt"):
            value = self._cash_to_int(row.get(key))
            if value > 0:
                total_asset = value
                total_asset_key = key
                break
        if market_value <= 0 and total_asset > 0 and cash > 0 and total_asset >= cash:
            market_value = max(0, total_asset - cash)
            market_value_key = "tot_evlu_amt_minus_dnca_tot_amt"
        return {
            "cash": cash,
            "order_possible_cash": order_possible_cash,
            "market_value": market_value,
            "total_asset": total_asset,
            "unrealized": self._cash_to_int(row.get("evlu_pfls_smtl_amt")),
            "return_pct": safe_float(row.get("asst_icdc_erng_rt"), 0.0),
            "parser": "output2_dict" if row else "output2_missing",
            "cash_key": cash_key,
            "market_value_key": market_value_key,
            "total_asset_key": total_asset_key,
        }

    def _safe_mode_path(self) -> Path:
        path = botstate_path("runtime", "status", "kis_safe_mode.json")
        path.parent.mkdir(parents=True, exist_ok=True)
        return path

    def _load_safe_mode_state(self) -> None:
        ttl_sec = int(os.getenv("KIS_SAFE_MODE_TTL_SEC", "300") or "300")
        path = self._safe_mode_path()
        if not path.exists():
            logger.info("[KIS_SAFE_MODE][STATE] active=%d outcome=NO_MARKER broker_readiness=UNVERIFIED",
                        int(bool(getattr(self, "safe_mode", False))))
            return
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
            ts_raw = payload.get("ts")
            if not ts_raw:
                logger.info("[KIS_SAFE_MODE][STATE] active=%d outcome=TIMESTAMP_MISSING broker_readiness=UNVERIFIED",
                            int(bool(getattr(self, "safe_mode", False))))
                return
            ts = datetime.fromisoformat(ts_raw)
            if ts.tzinfo is None:
                ts = ts.replace(tzinfo=pytz.timezone("Asia/Seoul"))
            age = (now_kst() - ts).total_seconds()
            if age <= ttl_sec:
                self.safe_mode = True
            # Record the actual policy result, not broker readiness. In
            # particular, TTL expiry alone does not attest fresh orderability.
            # Only known source labels are logged; never echo marker payload.
            marker_reason = ("PSBL_ORDER_TEMP_ERROR"
                             if payload.get("reason") == "psbl_order_temp_error"
                             else "UNVERIFIED_OR_OTHER")
            logger.info(
                "[KIS_SAFE_MODE][STATE] active=%d outcome=%s marker_reason=%s "
                "marker_age_sec=%.3f ttl_sec=%d broker_readiness=UNVERIFIED",
                int(bool(getattr(self, "safe_mode", False))),
                "MARKER_RESTORED" if age <= ttl_sec else "MARKER_EXPIRED",
                marker_reason, age, ttl_sec,
            )
        except Exception:
            logger.info("[KIS_SAFE_MODE][STATE] active=%d outcome=LOAD_FAILED broker_readiness=UNVERIFIED",
                        int(bool(getattr(self, "safe_mode", False))))
            logger.warning("[SAFE_MODE][LOAD_FAIL]", exc_info=True)

    def _set_safe_mode(self, *, reason: str, err: Exception | None = None) -> None:
        was_active = bool(getattr(self, "safe_mode", False))
        self.safe_mode = True
        logger.info(
            "[KIS_SAFE_MODE][STATE] active=1 outcome=%s marker_reason=%s "
            "error_type=%s broker_readiness=UNVERIFIED",
            "RENEWED" if was_active else "ENTERED",
            "PSBL_ORDER_TEMP_ERROR" if reason == "psbl_order_temp_error" else "UNVERIFIED_OR_OTHER",
            type(err).__name__ if err is not None else "NONE",
        )
        try:
            payload = {
                "ts": now_kst().isoformat(),
                "reason": reason,
                "err": str(err) if err else None,
            }
            path = self._safe_mode_path()
            path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
        except Exception:
            logger.warning("[SAFE_MODE][WRITE_FAIL]", exc_info=True)

    def _get_tick_size(self, price: float) -> int:
        """가격에 따른 호가단위(틱사이즈) 반환."""
        tick_table = [
            (1_000_000, 1_000),
            (500_000, 500),
            (100_000, 100),
            (10_000, 50),
            (1_000, 10),
            (100, 1),
            (0, 1),
        ]
        for base, tick in tick_table:
            if price >= base:
                return tick
        return 1

    def _log_kis_resp(self, operation: str, code: str, params: dict, data: dict | None, elapsed_ms: float):
        """Log KIS response for debugging, masking sensitive info."""
        if not data:
            logger.debug("[KIS][%s][FAIL] code=%s elapsed_ms=%.0f", operation, code, elapsed_ms)
            return
        rt_cd = data.get("rt_cd")
        msg1 = data.get("msg1", "")
        # Mask sensitive info if any
        safe_data = {"rt_cd": rt_cd, "msg1": msg1[:100]}  # Truncate long messages
        logger.debug("[KIS][%s][RESP] code=%s rt_cd=%s msg1=%s elapsed_ms=%.0f", operation, code, rt_cd, msg1, elapsed_ms)

    # ===== [NEW] 안전요청 & 세션리셋 =====
    def _reset_session(self):
        try:
            old = self.session
            self.session = _build_session()
            try:
                old.close()
            except Exception:
                pass
            logger.warning("[NET] session reset")
        except Exception as e:
            logger.warning("[NET] session reset failed: %s", e)

    def _safe_request(self, method: str, url: str, *, reset_on_error: bool = True, endpoint: str | None = None, kr_read_attempt_cap: int | None = None, **kwargs) -> requests.Response:
        """
        공통 안전요청 래퍼:
        - DIAG 모드: 주문 차단, 데이터는 ALLOW_KIS_DATA_HTTP_IN_DIAG=1이면 허용
        - MINERVINI_ONLY: FORCE_HTTP=1이 아니면 전체 차단
        - SSLError/일시 오류 시 지수형 백오프 + 세션 리셋 후 재시도
        - 기본 시도 self._safe_attempts
        - [2026-05-01] endpoint별 proactive throttle (inquire_daily_chart 0.7s, order_cash 0.5s, inquire_price 0.4s)
        - [2026-05-01] EGW002 exponential backoff + circuit breaker
        """
        _assert_practice_krx_year_end_order_open(getattr(self, "env", None), method, _endpoint_path(url))
        strategy_mode = os.getenv("STRATEGY_MODE", "").upper()
        force_http = os.getenv("FORCE_HTTP", "0").strip() == "1"
        allow_data_http_in_diag_raw = os.getenv("ALLOW_KIS_DATA_HTTP_IN_DIAG", "0").strip()
        allow_data_http_in_diag = kis_data_http_allowed_in_diag()
        caller_route = _resolve_kis_http_caller_route(default="live")
        logger.info(
            "[KIS][HTTP_POLICY][ENV] strategy_mode=%s allow_data_http_in_diag_raw=%s parsed=%s caller=%s endpoint=%s",
            strategy_mode,
            allow_data_http_in_diag_raw or "0",
            int(allow_data_http_in_diag),
            caller_route,
            endpoint or _endpoint_name(url),
        )
        
        # Check the owned drain before optional admission/throttle work.
        from trader.kr.session_stop import check_native_http_stop, session_drain_deadline
        if session_drain_deadline() is not None:
            check_native_http_stop(environment=self.env, method=method, path=_endpoint_path(url),
                                   monotonic=time.monotonic)
        # ✅ Proactive endpoint-specific throttling
        if endpoint and self._rate_limit_safe_enabled():
            endpoint_intervals = {
                "inquire_daily_chart": 0.7,
                "order_cash": 0.5,
                "inquire_price": 0.4,
            }
            min_interval = endpoint_intervals.get(endpoint)
            if min_interval:
                with self._limiter._lock:
                    now = time.time()
                    last = self._limiter.last_at.get(endpoint, 0.0)
                    delta = now - last
                    if delta < min_interval:
                        sleep_sec = min_interval - delta + random.uniform(0, 0.05)
                        logger.debug(
                            "[KIS][ENDPOINT_THROTTLE] endpoint=%s sleep=%.3f min_interval=%.3f",
                            endpoint, sleep_sec, min_interval,
                        )
                        with kr_tick_io_wait_reason("ENDPOINT_THROTTLE"):
                            if not _kr_sleep_with_budget(
                                sleep_sec, stage_deadline=getattr(self, "_kr_stage_deadline", None)
                            ):
                                raise KisTemporaryError("KR_TICK_DEADLINE_EXHAUSTED_DURING_ENDPOINT_THROTTLE")
                    self._limiter.last_at[endpoint] = time.time()
        
        # ✅ MINERVINI_ONLY: FORCE_HTTP 없으면 전체 차단
        from trader.config import MINERVINI_ONLY
        if MINERVINI_ONLY and not force_http:
            logger.warning("[KIS][HTTP_DISABLED] MINERVINI_ONLY mode, endpoint=%s", url)
            
            class _DiagDummyResponse:
                status_code = 200
                text = ""

                @staticmethod
                def json() -> dict:
                    return {"_kis_disabled": True, "rt_cd": "0", "msg1": "KIS_HTTP_DISABLED"}

            return _DiagDummyResponse()
        if not force_http and not kis_http_allowed(url, strategy_mode, allow_data_http_in_diag, caller_route):
            if is_order_endpoint(url):
                raise KISBlockedError(f"KIS API order endpoint blocked in DIAG mode: {method} {url}")
            if kis_explicit_offline_mode():
                logger.warning("[KIS][HTTP_DISABLED] mode=%s endpoint=%s explicit_offline=1", strategy_mode, _endpoint_name(url))

                class _DiagDummyResponse:
                    status_code = 200
                    text = ""

                    @staticmethod
                    def json() -> dict:
                        return {"_kis_disabled": True, "rt_cd": "0", "msg1": "KIS_HTTP_DISABLED"}

                return _DiagDummyResponse()
            raise KISBlockedError(f"KIS API data endpoint blocked in DIAG mode: {method} {url}")
        
        if (os.getenv("DIAG_KIS_CALLS_ENABLED") or "").strip() == "0":
            logger.warning("[NET][DIAG] KIS calls disabled; skipping request method=%s url=%s", method, url)

            class _DiagDummyResponse:
                status_code = 200
                text = ""

                @staticmethod
                def json() -> dict:
                    return {}

            return _DiagDummyResponse()

        endpoint_name = endpoint or _endpoint_name(url)
        path_lower = _endpoint_path(url)
        check_native_http_stop(environment=self.env, method=method, path=path_lower,
                               monotonic=time.monotonic)
        no_retry_inquire_investor = "inquire-investor" in path_lower
        practice_balance_read = (
            str(self.env or "").lower() == "practice"
            and method.upper() == "GET"
            and path_lower == "/uapi/domestic-stock/v1/trading/inquire-balance"
        )
        balance_fast_fail = _kr_balance_fast_fail_enabled(self.env, method, url)

        psbl_fast_fail = _psbl_order_circuit_fast_fail_enabled(self.env, method, url)
        protected_read_fast_fail = balance_fast_fail or psbl_fast_fail

        def _require_protected_read_circuit_ready(stage: str) -> None:
            if psbl_fast_fail:
                _require_psbl_order_circuit_ready(method, url, stage)
                return
            if balance_fast_fail:
                _require_kr_balance_circuit_ready(method, url, stage)

        # A known-open circuit must not consume the local/observer/shared
        # admission budget, or make the outer pager sleep and retry.
        _require_protected_read_circuit_ready("before_gap")
        balance_gap_started = time.monotonic() if protected_read_fast_fail else 0.0
        self._wait_for_http_gap(endpoint_name, url)
        data_gap_paths = (
            "inquire-price",
            "inquire-balance",
            "inquire-psbl-order",
            "inquire-daily-ccld",
        )
        if method.upper() == "GET" and any(token in path_lower for token in data_gap_paths):
            self._wait_before_data_request(endpoint_name)
        _require_protected_read_circuit_ready("after_gap")
        balance_gap_elapsed = time.monotonic() - balance_gap_started if protected_read_fast_fail else 0.0

        if is_order_endpoint(url):
            configured_order_attempts = max(
                int(os.getenv("KIS_ORDER_RETRY_MAX", str(self._safe_attempts)) or self._safe_attempts), 1
            )
            # Order POSTs are non-idempotent at KIS. A timeout can mean the
            # broker accepted the order but the ACK was lost; blind retry can
            # therefore duplicate a live order. Reconcile before any resubmit.
            attempts = 1
            if configured_order_attempts > 1:
                logger.warning(
                    "[KIS][ORDER][NO_BLIND_RETRY] configured_attempts=%s effective_attempts=1 endpoint=%s",
                    configured_order_attempts, _endpoint_name(url),
                )
        elif any(token in path_lower for token in data_gap_paths):
            attempts = max(int(os.getenv("KIS_DATA_RETRY_MAX", str(self._safe_attempts)) or self._safe_attempts), 1)
        else:
            attempts = max(self._safe_attempts, 1)
        if no_retry_inquire_investor:
            attempts = 1
        if kr_read_attempt_cap is not None and method.upper() == "GET":
            attempts = min(attempts, max(1, int(kr_read_attempt_cap)))
        # The independent KR minute observer must never hold KIS's quota
        # with nested retries. All non-observer callers preserve their
        # original retries and broker submission semantics.
        is_kr_observer = (
            str(os.getenv("KR_PB1_OBSERVER_ONLY") or "") == "1"
            and str(self.env or "").lower() == "practice"
            and str(os.getenv("KR_PB1_KIS_OBSERVER_BUDGET_ENABLED") or "") == "1"
        )
        if is_kr_observer and method.upper() == "GET":
            attempts = 1
        start_ts = time.monotonic()
        auth_refreshed = False
        reset_done = False
        consecutive_temp_failures = 0

        # Unified limiter: account-level global quota + endpoint sub-quota
        parsed = urlparse(url)
        path = parsed.path
        endpoint_category = "data"
        if is_order_endpoint(url):
            endpoint_category = "order"
        elif any(token in path for token in ("inquire-balance", "inquire-psbl-order", "inquire-daily-ccld")):
            endpoint_category = "balance"
        elif "inquire-price" in path:
            endpoint_category = "price"
        gate = get_kis_gate()
        account_key = f"{str(self.CANO or '').strip()}:{str(self.ACNT_PRDT_CD or '').strip()}"
        # Coordinate with the *low-priority collector* across WSL processes.
        # Critical order/balance requests NEVER wait for or acquire an
        # observer slot. Its notice is best-effort and nonblocking.
        if (
            str(self.env or "").lower() == "practice"
            and os.getenv("KR_PB1_KIS_OBSERVER_BUDGET_ENABLED", "0") == "1"
        ):
            from trader.kr.kis_observer_budget import (
                acquire_observer_slot_bounded, note_critical_kr_call,
            )
            if is_kr_observer and method.upper() == "GET" and (
                "inquire-time-itemchartprice" in path_lower
                or "inquire-price" in path_lower
            ):
                # The next native VWAP quote is often immediately after
                # the minute REST call. A short observer-local wait protects
                # its own 0.5RPS budget without starving quote verification.
                # Protected BUY/SELL/balance traffic never waits here.
                granted, quota_reason, budget_wait_sec = acquire_observer_slot_bounded(
                    environment="practice", account_key=account_key,
                    max_wait_sec=2.5,
                )
                if budget_wait_sec > 0.02:
                    logger.info(
                        "[KR][KIS_BUDGET][OBSERVER_SLOT_WAIT] endpoint=%s "
                        "wait_sec=%.2f granted=%s",
                        endpoint_name, budget_wait_sec, int(granted),
                    )
                if not granted:
                    logger.info(
                        "[KR][KIS_BUDGET][OBSERVER_DEFER] endpoint=%s reason=%s "
                        "priority_order_not_waiting=1",
                        endpoint_name, quota_reason,
                    )
                    raise KisTemporaryError(
                        "KR_PB1_OBSERVER_SHARED_BUDGET_" + quota_reason,
                    )
            elif not is_kr_observer and endpoint_category in {"order", "balance"}:
                note_critical_kr_call(
                    environment="practice", account_key=account_key,
                )
        balance_gate_started = time.monotonic() if protected_read_fast_fail else 0.0
        wait_limiter = gate.acquire(
            environment=str(self.env or "practice"),
            account_key=account_key,
            endpoint_category=endpoint_category,
            priority=endpoint_category in {"order", "balance"},
        )
        if wait_limiter > 0:
            if not _kr_sleep_with_budget(
                wait_limiter, stage_deadline=getattr(self, "_kr_stage_deadline", None)
            ):
                raise KisTemporaryError("KR_TICK_DEADLINE_EXHAUSTED_DURING_GLOBAL_LIMITER")

        if protected_read_fast_fail:
            logger.info(
                "[%s][CALL_WAIT] scope=process_endpoint gap_sec=%.3f "
                "local_gate_sec=%.3f requested_wait_sec=%.3f run_id=%s tick_index=%s",
                "KR_PSBL_ORDER" if psbl_fast_fail else "KR_BALANCE",
                balance_gap_elapsed, time.monotonic() - balance_gate_started,
                wait_limiter, os.getenv("TRADER_RUN_ID") or "NO_RUN_ID",
                os.getenv("PB1_LOOP_TICK_INDEX") or "NO_LOOP",
            )
        _require_protected_read_circuit_ready("after_local_admission")
        breaker_open, breaker_until = (
            (False, None) if protected_read_fast_fail else _breaker_check(method, url)
        )
        if breaker_open:
            logger.warning(
                "[NET:FAST_FAIL] breaker=open method=%s url=%s until=%.0f",
                method,
                url,
                breaker_until or 0,
            )
            raise KisTemporaryError(f"FAST_FAIL breaker open for {url}")
        last_err: Exception | None = None
        configured_timeout = kwargs.pop("timeout", (3.0, 7.0))
        from trader.kr import kis_shared_http_budget
        shared_http_enabled = kis_shared_http_budget.enabled(str(self.env or "practice"))

        def _publish_shared_cooldown():
            if shared_http_enabled and not kis_shared_http_budget.penalize(
                environment=str(self.env), appkey=str(APP_KEY or ""),
                seconds=float(os.getenv("KIS_RATE_LIMIT_COOLDOWN_SEC", "8.0") or "8.0"),
            ):
                logger.warning("[KR_SHARED_HTTP][COOLDOWN_NOT_PUBLISHED] endpoint=%s", endpoint_name)

        for i in range(1, attempts + 1):
            if i > 1:
                _require_protected_read_circuit_ready("before_http_admission")
            if shared_http_enabled:
                # Each actual HTTP retry needs its own admission. Failure is
                # before the broker boundary, never a lost ACK or a fill.
                # Do not queue behind a collector; preserve existing local
                # endpoint limits and the observer's cooperative reservation.
                critical = endpoint_category in {"order", "balance"} or "hashkey" in path_lower
                remaining = kr_tick_remaining_sec(getattr(self, "_kr_stage_deadline", None))
                safe_remaining = self._safe_max_seconds - (time.monotonic() - start_ts)
                granted, admission_reason, waited = kis_shared_http_budget.acquire(
                    environment=str(self.env), appkey=str(APP_KEY or ""),
                    priority=critical,
                    observer=str(os.getenv("KR_PB1_OBSERVER_ONLY") or "") == "1",
                    max_wait_sec=max(0.0, min(8.0 if critical else 2.5,
                                               remaining - 0.10, safe_remaining - 0.10)),
                )
                logger.info("[KR_SHARED_HTTP][ADMISSION] endpoint=%s attempt=%s granted=%s reason=%s wait_sec=%.3f priority=%s",
                            endpoint_name, i, int(granted), admission_reason, waited, int(critical))
                if not granted:
                    if (admission_reason == "STATE_OR_CONFIG_UNAVAILABLE"
                            and str(os.getenv("KR_PB1_OBSERVER_ONLY") or "") != "1"):
                        # Optional shared admission infrastructure failed.
                        # The original local/global endpoint gate above is
                        # still mandatory. Never strand an otherwise eligible
                        # protective SELL due solely to an IPC state-file error.
                        # Actual quota waits/cooldowns NEVER take this fallback.
                        logger.error(
                            "[KR_SHARED_HTTP][DEGRADED_LOCAL_GATE] endpoint=%s attempt=%s reason=%s",
                            endpoint_name, i, admission_reason,
                        )
                    else:
                        if is_order_endpoint(url):
                            raise KisOrderPreSubmitBlocked("KR_SHARED_HTTP_PRE_SUBMIT_" + admission_reason)
                        raise KisTemporaryError("KR_SHARED_HTTP_PRE_REQUEST_" + admission_reason)
            if shared_http_enabled:
                _require_protected_read_circuit_ready("before_http")
            # One native attempt may reach an explicit body rejection and
            # then the generic temporary-error handler. Record it once.
            # A local deadline before the request is not a broker failure.
            balance_native_started = False
            balance_failure_recorded = False
            balance_failure_reason = "HTTP_TEMPORARY"

            def _record_attempt_failure(reason: str) -> None:
                nonlocal balance_failure_recorded
                if practice_balance_read:
                    if not balance_native_started or balance_failure_recorded:
                        return
                    balance_failure_recorded = True
                    logger.warning(
                        "[KR_BALANCE][BREAKER_NATIVE_FAILURE] rid=%s attempt=%s "
                        "reason=%s native_request=1 run_id=%s tick_index=%s",
                        native_request_id, i, reason,
                        os.getenv("TRADER_RUN_ID") or "NO_RUN_ID",
                        os.getenv("PB1_LOOP_TICK_INDEX") or "NO_LOOP",
                    )
                _breaker_record_temp_failure(method, url)

            try:
                stage_deadline = getattr(self, "_kr_stage_deadline", None)
                if method.upper() == "GET":
                    check_native_http_stop(environment=self.env, method=method, path=path_lower,
                                           monotonic=time.monotonic)
                request_timeout = _kr_bounded_timeout(
                    configured_timeout, stage_deadline=stage_deadline
                )
                logger.info(
                    "[KIS][FINAL_URL] %s %s tick_remaining=%.3f timeout=%s",
                    method, url, kr_tick_remaining_sec(stage_deadline), request_timeout,
                )
                # PR257: the true order HTTP boundary (not the earlier
                # intent/ORDER_READY log). This contains no tokens/accounts.
                # Existing loop watchdog already owns the monotonic origin.
                try:
                    if method.upper() == "POST" and is_order_endpoint(url):
                        _origin = os.getenv("KR_TICK_ORIGIN_MONOTONIC", "").strip()
                        if _origin:
                            _body = kwargs.get("json")
                            if not isinstance(_body, dict):
                                try:
                                    _raw = kwargs.get("data")
                                    _body = json.loads(
                                        _raw.decode("utf-8") if isinstance(_raw, bytes)
                                        else _raw
                                    ) if isinstance(_raw, (bytes, str)) else {}
                                except (TypeError, ValueError, UnicodeError):
                                    _body = {}
                            try:
                                _elapsed = max(0.0, time.monotonic() - float(_origin))
                            except (TypeError, ValueError, OverflowError):
                                _elapsed = -1.0
                            _code = str((_body or {}).get("PDNO") or "").removeprefix("A").zfill(6)
                            _sell_trs = {str(item) for item in _pick_tr(self.env, "ORDER_SELL")}
                            _tr = str((kwargs.get("headers") or {}).get("tr_id") or "")
                            _side = (
                                "SELL" if (_body or {}).get("SLL_TYPE") or _tr in _sell_trs
                                else "BUY" if (_body or {}).get("PDNO") else "UNKNOWN"
                            )
                            logger.info(
                                "[KR_LATENCY][NATIVE_HTTP_START] side=%s code=%s "
                                "tick_elapsed_s=%.3f tick_index=%s kind=%s run_id=%s",
                                _side, _code, _elapsed,
                                os.getenv("PB1_LOOP_TICK_INDEX") or "NO_LOOP",
                                os.getenv("PB1_SESSION_KIND") or "NO_SESSION",
                                os.getenv("TRADER_RUN_ID") or "NO_RUN_ID",
                            )
                except Exception as _latency_exc:
                    # Telemetry failures must NEVER affect a live order.
                    logger.warning(
                        "[KR_LATENCY][NATIVE_HTTP_PROBE_FAILED] type=%s "
                        "action=CONTINUE_ORIGINAL_BROKER_REQUEST",
                        type(_latency_exc).__name__,
                    )
                # Final cooperative PB1 entry-only stop check after every
                # admission and before the actual native HTTP attempt marker.
                # On the other side of this boundary, never infer no-send from
                # TERM; retain normal ACK or uncertain-response handling.
                _assert_practice_krx_year_end_order_open(self.env, method, path_lower)
                check_native_http_stop(environment=self.env, method=method, path=path_lower,
                                       native_boundary=True, monotonic=time.monotonic)
                if method.upper() == "GET" and session_drain_deadline() is not None:
                    # TERM may arrive between earlier sizing and admission.
                    # Bound the allowed receipt read at the final native seam.
                    request_timeout = _kr_bounded_timeout(
                        configured_timeout, stage_deadline=stage_deadline
                    )
                # One source event per *actual* HTTP attempt. The receipt
                # identifier is created only at the network boundary, never
                # when an OHLCV response is replayed from memory or disk.
                native_request_id = uuid.uuid4().hex
                native_audit = (
                    str(self.env or "").lower() == "practice"
                    and os.getenv("KR_KIS_NATIVE_HTTP_AUDIT", "1") == "1"
                )
                audit_scope = (
                    hashlib.sha256(
                        f"{self.env}:{self.CANO}:{self.ACNT_PRDT_CD}".encode("utf-8")
                    ).hexdigest()[:12] if native_audit else ""
                )
                if native_audit:
                    logger.info(
                        "[KR_KIS_HTTP][ATTEMPT] rid=%s pid=%s scope=%s "
                        "method=%s endpoint=%s category=%s observer=%s",
                        native_request_id, os.getpid(), audit_scope,
                        method.upper(), endpoint_name, endpoint_category,
                        int(bool(is_kr_observer)),
                    )
                detail_balance_read = (
                    native_audit and method.upper() == "GET"
                    and path_lower in {
                        "/uapi/domestic-stock/v1/trading/inquire-balance",
                        "/uapi/domestic-stock/v1/trading/inquire-psbl-order",
                    }
                    and os.getenv("KR_BALANCE_NATIVE_ATTEMPT_DETAIL", "1") == "1"
                )
                detail_attempt_started = time.monotonic() if detail_balance_read else 0.0

                def _log_balance_read_detail(reason: str, status: int | str, quota_reject: bool = False) -> None:
                    if detail_balance_read:
                        logger.info(
                            "[KR_BALANCE_HTTP_DETAIL] rid=%s endpoint=%s attempt=%s "
                            "reason=%s status=%s quota_reject=%s attempt_elapsed_sec=%.3f "
                            "call_elapsed_sec=%.3f timeout=%s run_id=%s tick_index=%s",
                            native_request_id, endpoint_name, i, reason, status, int(quota_reject),
                            max(0.0, detail_attempt_ended - detail_attempt_started),
                            max(0.0, detail_attempt_ended - start_ts), request_timeout,
                            os.getenv("TRADER_RUN_ID") or "NO_RUN_ID",
                            os.getenv("PB1_LOOP_TICK_INDEX") or "NO_LOOP",
                        )

                try:
                    with measure_kr_tick_io("KIS_HTTP", endpoint_name) as io_sample:
                        if method.upper() == "POST" and path.endswith("/trading/order-cash"):
                            from trader._s03_transport_timing_candidate import invoke
                            _selected_transport = _validation_physical_active.get()
                            if _selected_transport is None:
                                resp = invoke("KR", lambda: self.session.request(method, url, timeout=request_timeout, **kwargs), environment=self.env)
                            else:
                                resp = invoke("KR", lambda: _selected_transport.physical(self, method, url, request_timeout, kwargs, native_request_id), environment=self.env)
                        else:
                            balance_native_started = practice_balance_read
                            hard_request=(_hard_balance.before_transport(self,API_BASE_URL,method,url,kwargs,native_request_id)
                                if practice_balance_read else None)
                            resp = self.session.request(
                                method,
                                url,
                                timeout=request_timeout,
                                **kwargs,
                            )
                            if hard_request is not None:_hard_balance.after_transport(hard_request,resp,kwargs)
                        io_sample.http_status(resp.status_code)
                except Exception as native_exc:
                    if detail_balance_read:
                        detail_attempt_ended = time.monotonic()
                        _log_balance_read_detail(_balance_read_transport_reason(native_exc), "NONE")
                    if native_audit:
                        logger.warning(
                            "[KR_KIS_HTTP][NETWORK_ERROR] rid=%s endpoint=%s "
                            "type=%s elapsed_sec=%.3f",
                            native_request_id, endpoint_name,
                            type(native_exc).__name__,
                            max(0.0, time.monotonic() - start_ts),
                        )
                    raise
                if detail_balance_read:
                    detail_attempt_ended = time.monotonic()
                # This attribute is data provenance only, not broker ACK or
                # entry authorization. If attachment fails, native conflict
                # confirmations will remain UNKNOWN/fail-closed.
                try:
                    setattr(resp, "_nullim_http_request_id", native_request_id)
                except (AttributeError, TypeError):
                    pass
                status = resp.status_code
                if detail_balance_read and status != 500 and not (practice_balance_read and 200 <= status < 300):
                    _log_balance_read_detail("HTTP_RESPONSE", status, quota_reject=status == 429)
                if native_audit:
                    logger.info(
                        "[KR_KIS_HTTP][RESPONSE] rid=%s endpoint=%s "
                        "status=%s elapsed_sec=%.3f",
                        native_request_id, endpoint_name, status,
                        max(0.0, time.monotonic() - start_ts),
                    )
                elapsed_ms = (time.monotonic() - start_ts) * 1000
                params = kwargs.get("params", {}) or {}
                json_data = kwargs.get("json", {}) or {}
                params_masked = sanitize_log_mapping(params)
                json_masked = sanitize_log_mapping(json_data)
                headers_masked = sanitize_headers(kwargs.get("headers", {}) or {})
                if status in (401, 403):
                    logger.warning("[KIS][HTTP_FAIL] method=%s url=%s params=%s json=%s headers=%s status=%s elapsed_ms=%.0f resp_text=%s",
                                   method, url, params_masked, json_masked, headers_masked, status, elapsed_ms, resp.text[:500])
                    if "/oauth2/token" in path_lower:
                        try:
                            token_error_body = resp.json()
                        except Exception:
                            token_error_body = {}
                        token_limited, token_detail = _token_rate_limit_response(
                            status, token_error_body, resp.text[:500]
                        )
                        if token_limited:
                            logger.warning(
                                "[KIS][TOKEN_RATE_LIMIT] status=%s detail=%s retry_after=65",
                                status,
                                token_detail,
                            )
                            _breaker_record_temp_failure(method, url)
                            raise KisTokenRateLimitError(
                                f"KIS_TOKEN_RATE_LIMIT EGW00133 {token_detail}",
                                retry_after=65,
                            )
                    if is_order_endpoint(url):
                        # 401/403 is an explicit pre-acceptance auth rejection.
                        # Refresh may prepare the *next* tick, but never resubmit
                        # the same economic order inside this request loop.
                        if not auth_refreshed and "/oauth2/token" not in url:
                            auth_refreshed = True
                            try:
                                logger.warning("[NET:AUTH][ORDER] status=%s url=%s -> refresh token for next attempt/tick only", status, url)
                                self.refresh_token()
                            except Exception as refresh_exc:
                                logger.warning(
                                    "[NET:AUTH][ORDER][REFRESH_FAIL] status=%s url=%s err=%s",
                                    status, url, refresh_exc,
                                )
                        raise KisAuthError(f"HTTP {status} order auth rejection for {url}")
                    if not auth_refreshed and "/oauth2/token" not in url:
                        auth_refreshed = True
                        logger.warning("[NET:AUTH] status=%s url=%s -> refresh token", status, url)
                        self.refresh_token()
                        continue
                    raise KisAuthError(f"HTTP {status} for {url}")
                if status in (429, 500, 502, 503, 504):
                    # KIS sends EGW00201 as HTTP 500 in the 11/26 practice
                    # logs. The ordinary 5xx path previously never inspected
                    # the body, so it missed account quota evidence.
                    rate_limited_500 = False
                    error_body = None
                    if status == 500:
                        try:
                            error_body = resp.json()
                            if isinstance(error_body, dict):
                                rate_limited_500 = _is_egw002_error(
                                    error_body, str(error_body.get("msg_cd") or "")
                                )
                        except (ValueError, TypeError, AttributeError):
                            pass
                    if detail_balance_read and status == 500:
                        _log_balance_read_detail("HTTP_RESPONSE", status, quota_reject=rate_limited_500)
                    if practice_balance_read:
                        balance_failure_reason = "HTTP_QUOTA_REJECT" if status == 429 or rate_limited_500 else f"HTTP_{status}"
                    if status == 429 or rate_limited_500:
                        _publish_shared_cooldown()
                    if rate_limited_500:
                        gate.set_global_cooldown(
                            str(self.env or "practice"), account_key,
                            seconds=float(os.getenv("KIS_RATE_LIMIT_COOLDOWN_SEC", "8.0") or "8.0"),
                        )
                        logger.warning("[KR_SHARED_HTTP][EGW002_HTTP_500] endpoint=%s attempt=%s",
                                       endpoint_name, i)
                    # An authenticated domestic practice response with an
                    # exact gateway reject code and no order output is the
                    # same explicit rejection as the HTTP-200 EGW002 path.
                    # Generic/malformed 500, contradictory success and any
                    # possible broker order identity stay UNCERTAIN.
                    if (status == 500 and self.env == "practice"
                            and method.upper() == "POST"
                            and path_lower.endswith("/trading/order-cash")
                            and isinstance(error_body, dict)
                            and error_body.get("rt_cd") == "1"
                            and error_body.get("msg_cd") == "EGW00201"
                            and rate_limited_500
                            and error_body.get("output") in (None, {})
                            and not any(error_body.get(k) for k in
                                        ("odno", "ODNO", "broker_order_id", "output1", "output2"))
                            and not any(error_body.get(k) for k in
                                        ("_diag_stub", "_stub", "_kis_disabled"))):
                        logger.warning(
                            "[KR][ORDER][HTTP_500_EXPLICIT_QUOTA_REJECT] "
                            "endpoint=%s rid=%s action=RETURN_NO_RESUBMIT",
                            endpoint_name, native_request_id,
                        )
                        return resp
                    if status == 429:
                        gate.set_global_cooldown(
                            str(self.env or "practice"),
                            account_key,
                            seconds=float(os.getenv("KIS_RATE_LIMIT_COOLDOWN_SEC", "8.0") or "8.0"),
                        )
                        if "inquire-price" in _endpoint_path(url):
                            _mark_price_rate_limited(
                                _endpoint_name(url),
                                str((kwargs.get("params") or {}).get("fid_input_iscd") or "") or None,
                                "HTTP_429",
                                "too_many_requests",
                            )
                        if is_order_endpoint(url):
                            logger.warning(
                                "[KIS][ORDER][HTTP_429_EXPLICIT_REJECT] endpoint=%s code=%s action=NO_UNRESOLVED_FENCE",
                                _endpoint_name(url),
                                _extract_order_pdno_from_kwargs(kwargs),
                            )
                            raise KisPermanentError(f"HTTP 429 order rate-limit reject for {url}")
                    logger.warning("[KIS][HTTP_FAIL] method=%s url=%s params=%s json=%s headers=%s status=%s elapsed_ms=%.0f resp_text=%s",
                                   method, url, params_masked, json_masked, headers_masked, status, elapsed_ms, resp.text[:500])
                    raise KisTemporaryError(f"HTTP {status} for {url}")
                try:
                    body = resp.json()
                except Exception as json_err:
                    logger.warning("[KIS][HTTP_FAIL] method=%s url=%s params=%s json=%s headers=%s status=%s elapsed_ms=%.0f resp_text=%s json_parse_err=%s",
                                   method, url, params_masked, json_masked, headers_masked, status, elapsed_ms, resp.text[:500], json_err)
                    if is_order_endpoint(url) and 200 <= status < 300:
                        # HTTP success reached the broker boundary, but we cannot
                        # distinguish accepted/rejected without the JSON body.
                        # Treat exactly like a lost ACK: reconcile, never resubmit.
                        raise KisOrderOutcomeUnknown(
                            f"KR_ORDER_RESPONSE_JSON_UNPARSEABLE status={status} endpoint={_endpoint_name(url)} err={type(json_err).__name__}"
                        ) from json_err
                    body = None
                if detail_balance_read and practice_balance_read and 200 <= status < 300:
                    _log_balance_read_detail(
                        "HTTP_RESPONSE" if isinstance(body, dict) else "HTTP_JSON_UNPROVEN",
                        status, quota_reject=isinstance(body, dict) and _is_egw002_error(body, str(body.get("msg_cd") or "")),
                    )
                if isinstance(body, dict):
                    msg_cd = str(body.get("msg_cd") or "").strip()
                    msg_text = str(body.get("msg1") or "").lower()
                    rt_cd = str(body.get("rt_cd") or "").strip()
                    if native_audit:
                        logger.info(
                            "[KR_KIS_HTTP][BROKER_RESULT] rid=%s endpoint=%s "
                            "http=%s rt_cd=%s msg_cd=%s egw002=%s",
                            native_request_id, endpoint_name, status,
                            rt_cd or "UNKNOWN", msg_cd or "NONE",
                            int(_is_egw002_error(body, msg_cd)),
                        )
                    
                    # ✅ EGW002 (초당 거래건수 초과) 전용 처리: exponential backoff + circuit breaker
                    if _is_egw002_error(body, msg_cd):
                        _publish_shared_cooldown()
                        if is_order_endpoint(url):
                            # A valid KIS JSON body with rt_cd != 0 is explicit
                            # rejection evidence, not a lost ACK. Preserve the
                            # account-wide rate-limit cooldown, but never fence it
                            # as UNRESOLVED_ACK and never auto-resubmit here.
                            gate.set_global_cooldown(
                                str(self.env or "practice"),
                                account_key,
                                seconds=float(os.getenv("KIS_RATE_LIMIT_COOLDOWN_SEC", "8.0") or "8.0"),
                            )
                            logger.warning(
                                "[KIS][ORDER][EXPLICIT_REJECT] endpoint=%s code=%s rt_cd=%s msg_cd=%s msg1=%s action=RETURN_RESPONSE",
                                _endpoint_name(url),
                                _extract_order_pdno_from_kwargs(kwargs),
                                rt_cd,
                                msg_cd,
                                body.get("msg1"),
                            )
                            return resp
                        if no_retry_inquire_investor and msg_cd == "EGW00201" and "초당" in str(body.get("msg1") or ""):
                            logger.warning(
                                "[KR_FLOW][KIS_INVESTOR][RATE_LIMIT_FAIL_SOFT] code=%s action=impute_and_continue",
                                msg_cd,
                            )
                            return resp
                        _record_attempt_failure("BODY_EGW002")
                        gate.set_global_cooldown(
                            str(self.env or "practice"),
                            account_key,
                            seconds=float(os.getenv("KIS_RATE_LIMIT_COOLDOWN_SEC", "8.0") or "8.0"),
                        )

                        if "inquire-price" in _endpoint_path(url):
                            _mark_price_rate_limited(
                                _endpoint_name(url),
                                str((kwargs.get("params") or {}).get("fid_input_iscd") or "") or None,
                                msg_cd,
                                str(body.get("msg1") or ""),
                            )
                        logger.error(
                            "[KIS][EGW002][DETECTED] endpoint=%s attempt=%s msg_cd=%s msg1=%s",
                            endpoint or _endpoint_name(url),
                            i,
                            msg_cd,
                            body.get("msg1"),
                        )
                        # Price breaker is symbol-scoped. The account-wide REST
                        # governor/cooldown still serializes traffic, but a single
                        # symbol may not black out unrelated price candidates.
                        _rate_code = str((kwargs.get("params") or {}).get("fid_input_iscd") or "").strip().lstrip("A")
                        _price_cache.open_circuit(code=_rate_code or None, rate_limited=True)
                        # Only sleep if a retry will really occur.  The
                        # read-only observer deliberately uses attempts=1:
                        # the old code spent 2-10 seconds sleeping *after*
                        # that final rejected response, delaying other
                        # candidates without making any new KIS request.
                        _require_protected_read_circuit_ready("after_rate_limit")
                        if i >= attempts:
                            logger.info(
                                "[KIS][EGW002][FINAL_NO_SLEEP] endpoint=%s "
                                "attempts=%s observer=%s action=DEFER_TO_NEXT_CYCLE",
                                endpoint_name, attempts, int(bool(is_kr_observer)),
                            )
                            raise KisTemporaryError(f"EGW002 msg_cd={msg_cd}")
                        if _egw002_backoff_sleep(attempt=i) <= 0:
                            raise KisTemporaryError("KR_TICK_DEADLINE_EXHAUSTED_BEFORE_EGW002_RETRY")
                        continue
                    
                    if is_order_endpoint(url) and _is_kis_tick_size_error_body(body):
                        logger.error(
                            "[KIS][ORDER][PERMANENT_REJECT] code=%s msg_cd=%s msg1=%s",
                            _extract_order_pdno_from_kwargs(kwargs),
                            msg_cd,
                            body.get("msg1"),
                        )
                        return resp
                    if msg_cd and msg_cd in _KIS_TEMP_ERROR_CODES:
                        if is_order_endpoint(url):
                            logger.warning(
                                "[KIS][ORDER][EXPLICIT_REJECT] endpoint=%s code=%s rt_cd=%s msg_cd=%s msg1=%s action=RETURN_RESPONSE",
                                _endpoint_name(url),
                                _extract_order_pdno_from_kwargs(kwargs),
                                rt_cd,
                                msg_cd,
                                body.get("msg1"),
                            )
                            return resp
                        if msg_cd == "EGW00201":
                            gate.set_global_cooldown(
                                str(self.env or "practice"),
                                account_key,
                                seconds=float(os.getenv("KIS_RATE_LIMIT_COOLDOWN_SEC", "8.0") or "8.0"),
                            )
                        if no_retry_inquire_investor and msg_cd == "EGW00201" and "초당" in str(body.get("msg1") or ""):
                            logger.warning(
                                "[KR_FLOW][KIS_INVESTOR][RATE_LIMIT_FAIL_SOFT] code=%s action=impute_and_continue",
                                msg_cd,
                            )
                            return resp
                        if "inquire-price" in _endpoint_path(url):
                            _mark_price_rate_limited(
                                _endpoint_name(url),
                                str((kwargs.get("params") or {}).get("fid_input_iscd") or "") or None,
                                msg_cd,
                                str(body.get("msg1") or ""),
                            )
                            logger.warning(
                                "[KIS][RATE_LIMIT][EGW00201] endpoint=%s code=%s attempt=%s msg_cd=%s msg1=%s",
                                _endpoint_name(url),
                                (kwargs.get("params") or {}).get("fid_input_iscd"),
                                i,
                                msg_cd,
                                body.get("msg1"),
                            )
                        logger.warning("[KIS][HTTP_FAIL] method=%s url=%s params=%s json=%s headers=%s status=%s elapsed_ms=%.0f resp_text=%s rt_cd=%s msg_cd=%s msg1=%s",
                                       method, url, params_masked, json_masked, headers_masked, status, elapsed_ms, resp.text[:500], rt_cd, msg_cd, body.get("msg1"))
                        raise KisTemporaryError(f"BODY_TEMP_ERROR msg_cd={msg_cd}")
                    if is_order_endpoint(url) and _is_kis_tick_size_error_body(body):
                        logger.error(
                            "[KIS][ORDER][PERMANENT_REJECT] code=%s msg_cd=%s msg1=%s",
                            _extract_order_pdno_from_kwargs(kwargs),
                            msg_cd,
                            body.get("msg1"),
                        )
                        return resp
                    if any(token in msg_text for token in ("timeout", "tempor", "일시", "오류", "지연", "초당")):
                        if is_order_endpoint(url):
                            logger.warning(
                                "[KIS][ORDER][EXPLICIT_REJECT] endpoint=%s code=%s rt_cd=%s msg_cd=%s msg1=%s action=RETURN_RESPONSE",
                                _endpoint_name(url),
                                _extract_order_pdno_from_kwargs(kwargs),
                                rt_cd,
                                msg_cd,
                                body.get("msg1"),
                            )
                            return resp
                        if "inquire-price" in _endpoint_path(url):
                            _mark_price_rate_limited(
                                _endpoint_name(url),
                                str((kwargs.get("params") or {}).get("fid_input_iscd") or "") or None,
                                msg_cd,
                                str(body.get("msg1") or ""),
                            )
                            logger.warning(
                                "[KIS][RATE_LIMIT][EGW00201] endpoint=%s code=%s attempt=%s msg_cd=%s msg1=%s",
                                _endpoint_name(url),
                                (kwargs.get("params") or {}).get("fid_input_iscd"),
                                i,
                                msg_cd,
                                body.get("msg1"),
                            )
                        logger.warning("[KIS][HTTP_FAIL] method=%s url=%s params=%s json=%s headers=%s status=%s elapsed_ms=%.0f resp_text=%s rt_cd=%s msg_cd=%s msg1=%s",
                                       method, url, params_masked, json_masked, headers_masked, status, elapsed_ms, resp.text[:500], rt_cd, msg_cd, body.get("msg1"))
                        raise KisTemporaryError("BODY_TEMP_ERROR msg1")
                if 400 <= status < 500:
                    logger.warning("[KIS][HTTP_FAIL] method=%s url=%s params=%s json=%s headers=%s status=%s elapsed_ms=%.0f resp_text=%s",
                                   method, url, params_masked, json_masked, headers_masked, status, elapsed_ms, resp.text[:500])
                    raise KisPermanentError(f"HTTP {status} for {url}")
                # An HTTP success is not a verified practice balance: a
                # malformed/later page can still invalidate the whole book.
                # Reset only once the complete snapshot passes its shape and
                # terminal-page proof in inquire_balance_all.
                if not practice_balance_read:
                    _breaker_record_success(method, url)
                consecutive_temp_failures = 0  # Reset on success
                return resp
            except requests.exceptions.SSLError as e:
                logger.warning("[NET:SSL_ERROR] attempt=%s url=%s err=%s", i, url, e)
                _record_attempt_failure("TLS_ERROR" if practice_balance_read else "HTTP_TEMPORARY")
                last_err = e
                consecutive_temp_failures += 1
                if reset_on_error and not reset_done and consecutive_temp_failures >= 2:
                    self._reset_session()
                    reset_done = True
            except requests.exceptions.RequestException as e:
                logger.warning("[NET:REQ_ERROR] attempt=%s url=%s err=%s", i, url, e)
                _record_attempt_failure(_balance_read_transport_reason(e) if practice_balance_read else "HTTP_TEMPORARY")
                last_err = e
                consecutive_temp_failures += 1
                if reset_on_error and not reset_done and consecutive_temp_failures >= 2:
                    self._reset_session()
                    reset_done = True
            except (KisOrderOutcomeUnknown, KisBalanceCircuitOpen, KisPsblOrderCircuitOpen):
                raise
            except KisTemporaryError as e:
                logger.warning("[NET:TEMP_ERROR] attempt=%s url=%s err=%s", i, url, e)
                if practice_balance_read and not balance_native_started:
                    logger.warning(
                        "[KR_BALANCE][PRE_REQUEST_DEFER] reason=LOCAL_DEADLINE_OR_ADMISSION "
                        "native_request=0 run_id=%s tick_index=%s",
                        os.getenv("TRADER_RUN_ID") or "NO_RUN_ID",
                        os.getenv("PB1_LOOP_TICK_INDEX") or "NO_LOOP",
                    )
                    raise KisBalancePreRequestDeferred("KR_BALANCE_LOCAL_DEFER_BEFORE_HTTP") from e
                _record_attempt_failure(balance_failure_reason)
                last_err = e
                consecutive_temp_failures += 1
                if reset_on_error and not reset_done and consecutive_temp_failures >= 2:
                    self._reset_session()
                    reset_done = True
            except KisAuthError:
                raise
            except KisPermanentError:
                raise
            _require_protected_read_circuit_ready("after_http_failure")
            if time.monotonic() - start_ts >= self._safe_max_seconds:
                break
            if i >= attempts:
                break
            delay = min(self._safe_backoff_cap, self._safe_backoff_base * (2 ** (i - 1)))
            # 500 에러(초당 거래건수 초과) 시 더 긴 백오프
            if "초당" in str(last_err).lower() or isinstance(last_err, KisTemporaryError):
                delay = random.uniform(1.5, 3.0)  # 강력한 백오프 (rate limit 보호)
            jitter = random.uniform(0.0, delay * 0.25)
            sleep_s = delay + jitter
            logger.warning(
                "[KIS][HTTP][RETRY] attempt=%s/%s sleep=%.2f err=%s",
                i,
                attempts,
                sleep_s,
                last_err,
            )
            with kr_tick_io_wait_reason("HTTP_RETRY"):
                if not _kr_sleep_with_budget(
                    sleep_s, stage_deadline=getattr(self, "_kr_stage_deadline", None)
                ):
                    raise KisTemporaryError("KR_TICK_DEADLINE_EXHAUSTED_BEFORE_KIS_RETRY")
        raise KisTemporaryError(f"request failed after retries: {url} err={last_err}")

    @classmethod
    def _resolve_cache_path(cls) -> Path:
        if cls._cache_path is None:
            env_name = str(os.getenv("KIS_ENV") or os.getenv("STRATEGY_ENV") or "practice").lower()
            suffix = "real" if env_name in {"real", "live", "prod", "production"} else "practice"
            cls._cache_path = botstate_path("runtime", "private", f"kis_token_kr_{suffix}.json")
            cls._cache_path.parent.mkdir(parents=True, exist_ok=True)
        return cls._cache_path

    # ===== 토큰 처리 =====
    def get_valid_token(self):
        with KisAPI._token_lock:
            now = time.time()
            if self._token_cache["token"] and now < self._token_cache["expires_at"] - 300:
                return self._token_cache["token"]

            cache_path = self._resolve_cache_path()
            if cache_path.exists():
                try:
                    with open(cache_path, "r", encoding="utf-8") as f:
                        cache = json.load(f)
                    if "access_token" in cache and now < cache["expires_at"] - 300:
                        issued_at = cache.get("issued_at", cache.get("last_issued", 0))
                        self._token_cache.update({
                            "token": cache["access_token"],
                            "expires_at": cache["expires_at"],
                            "issued_at": issued_at,
                        })
                        logger.info("[토큰캐시] 파일캐시 사용 expires_at=%s", cache["expires_at"])
                        return cache["access_token"]
                except Exception as e:
                    logger.warning(f"[토큰캐시 읽기 실패] {e}")

            if now - self._token_cache["issued_at"] < 61:
                logger.warning("[토큰] 1분 이내 재발급 시도 차단, 기존 토큰 재사용")
                if self._token_cache["token"]:
                    return self._token_cache["token"]
                raise Exception("토큰 발급 제한(1분 1회), 잠시 후 재시도 필요")

            import fcntl
            lock_path = cache_path.with_suffix(cache_path.suffix + ".lock")
            with open(lock_path, "w", encoding="utf-8") as lock_fh:
                fcntl.flock(lock_fh.fileno(), fcntl.LOCK_EX)
                cache_after_lock = self._load_token_cache_file(cache_path, now)
                if cache_after_lock:
                    return cache_after_lock
                try:
                    token, expires_in = self._issue_token_and_expire()
                except KisTokenRateLimitError as exc:
                    retry_after = max(1, int(getattr(exc, "retry_after", 65) or 65))
                    logger.warning(
                        "[토큰] rate limit 감지 -> cache reload before retry retry_after=%s",
                        retry_after,
                    )
                    from trader.kr.session_stop import session_drain_sleep
                    if not session_drain_sleep(retry_after, monotonic=time.monotonic, sleep=time.sleep):
                        raise
                    cache_after_wait = self._load_token_cache_file(cache_path, time.time())
                    if cache_after_wait:
                        return cache_after_wait
                    raise
                except Exception as exc:
                    msg = str(exc)
                    if "EGW00133" in msg or "1분당 1회" in msg or "1분 1회" in msg or "1 minute" in msg:
                        logger.warning("[토큰] legacy rate-limit text 감지 -> cache reload before retry retry_after=65")
                        from trader.kr.session_stop import session_drain_sleep
                        if not session_drain_sleep(65, monotonic=time.monotonic, sleep=time.sleep):
                            raise KisTokenRateLimitError(str(exc), retry_after=65) from exc
                        cache_after_wait = self._load_token_cache_file(cache_path, time.time())
                        if cache_after_wait:
                            return cache_after_wait
                        raise KisTokenRateLimitError(str(exc), retry_after=65) from exc
                    cache_after_error = self._load_token_cache_file(cache_path, time.time())
                    if cache_after_error:
                        return cache_after_error
                    raise
            issued_at = time.time()
            expires_at = issued_at + int(expires_in)
            self._token_cache.update({"token": token, "expires_at": expires_at, "issued_at": issued_at})
            try:
                with open(cache_path, "w", encoding="utf-8") as f:
                    json.dump(
                        {"access_token": token, "expires_at": expires_at, "issued_at": issued_at},
                        f,
                        ensure_ascii=False,
                    )
            except Exception as e:
                logger.warning(f"[토큰캐시 쓰기 실패] {e}")
            logger.info("[토큰캐시] 새 토큰 발급 및 캐시")
            return token

    def _load_token_cache_file(self, cache_path: Path, now: float) -> str | None:
        try:
            if cache_path.exists():
                cache = json.loads(cache_path.read_text(encoding="utf-8"))
                if "access_token" in cache and now < float(cache.get("expires_at", 0)) - 300:
                    issued_at = cache.get("issued_at", cache.get("last_issued", 0))
                    self._token_cache.update({"token": cache["access_token"], "expires_at": cache["expires_at"], "issued_at": issued_at})
                    logger.info("[토큰캐시] 파일캐시 사용 expires_at=%s", cache["expires_at"])
                    return str(cache["access_token"])
        except Exception as e:
            logger.warning(f"[토큰캐시 읽기 실패] {e}")
        return None

    def _issue_token_and_expire(self):
        strategy_mode = os.getenv("STRATEGY_MODE", "").upper()
        intended_live = os.getenv("INTENDED_LIVE", "0").strip()
        dry_run = os.getenv("DRY_RUN", "")
        token_path = TR_MAP[self.env]["TOKEN"]
        url = f"{API_BASE_URL}{token_path}"
        allow_data_http_in_diag_raw = os.getenv("ALLOW_KIS_DATA_HTTP_IN_DIAG", "0").strip()
        allow_data_http_in_diag = kis_data_http_allowed_in_diag()
        caller_route = _resolve_kis_http_caller_route(default="live")
        logger.info(
            "[KIS][TOKEN_POLICY][ENV] STRATEGY_MODE=%s intended_live=%s dry_run=%s ALLOW_KIS_DATA_HTTP_IN_DIAG_RAW=%s parsed=%s caller=%s",
            strategy_mode,
            intended_live,
            dry_run or "",
            allow_data_http_in_diag_raw or "0",
            int(allow_data_http_in_diag),
            caller_route,
        )
        http_allowed = kis_http_allowed(url, strategy_mode, allow_data_http_in_diag, caller_route)
        if not http_allowed:
            explicit_offline = kis_explicit_offline_mode()
            block_reason = "explicit_offline" if explicit_offline else "http_policy_blocked"
            logger.info(
                "[KIS][TOKEN_POLICY] strategy_mode=%s intended_live=%s dry_run=%s allow_data_http_in_diag=%s http_allowed=%s source=%s explicit_offline=%s caller=%s block_reason=%s",
                strategy_mode,
                intended_live,
                dry_run or "",
                int(allow_data_http_in_diag),
                int(http_allowed),
                "dummy_token" if explicit_offline else "blocked",
                int(explicit_offline),
                caller_route,
                block_reason,
            )
            if explicit_offline:
                return "DIAG_DUMMY_TOKEN", 21600
            raise KISBlockedError("token endpoint blocked by HTTP policy")
        logger.info(
            "[KIS][TOKEN_POLICY] strategy_mode=%s intended_live=%s dry_run=%s allow_data_http_in_diag=%s http_allowed=%s source=real_http caller=%s block_reason=none",
            strategy_mode,
            intended_live,
            dry_run or "",
            int(allow_data_http_in_diag),
            int(http_allowed),
            caller_route,
        )
        headers = {"content-type": "application/json"}
        data = {"grant_type": "client_credentials", "appkey": APP_KEY, "appsecret": APP_SECRET}
        try:
            # [CHG] 안전요청 사용
            resp = self._safe_request("POST", url, json=data, headers=headers)
            j = resp.json()
        except Exception as e:
            logger.error(f"[🔑 토큰발급 예외] {e}")
            raise
        if "access_token" in j:
            logger.info(
                "[🔑 토큰발급] 성공 expires_in=%s body=%s",
                j.get("expires_in", 86400),
                sanitize_log_mapping(j),
            )
            return j["access_token"], j.get("expires_in", 86400)
        logger.error("[🔑 토큰발급 실패] %s", sanitize_log_mapping(j if isinstance(j, dict) else {"error": str(j)}))
        raise Exception(f"토큰 발급 실패: {j.get('error_description', j)}")

    def _headers(self, tr_id: str, hashkey: Optional[str] = None, *, cached_token=None):
        h = {
            "authorization": f"Bearer {cached_token if cached_token is not None else self.get_valid_token()}",
            "appkey": APP_KEY,
            "appsecret": APP_SECRET,
            "tr_id": tr_id,
            "custtype": "P",
            "content-type": "application/json; charset=utf-8",
        }
        if hashkey:
            h["hashkey"] = hashkey
        return h

    def refresh_token(self):
        """강제 토큰 재발급: 주문 실패 등에서 재시도 전에 호출."""
        try:
            with KisAPI._token_lock:
                KisAPI._token_cache = {"token": None, "expires_at": 0, "issued_at": 0}
                cache_path = self._resolve_cache_path()
                if cache_path.exists():
                    try:
                        os.remove(cache_path)
                    except Exception:
                        pass
            self.get_valid_token()
            logger.info("[토큰] 강제 재발급 완료")
        except Exception as e:
            logger.error(f"[토큰 재발급 실패] {e}")

    # Domestic cash orders: KIS official sample makes hashkey optional.
    # Practice endpoint explicitly returned EGW00318 on 2026-11-25.
    # Keep other markets/environments and unknown endpoints unchanged.
    def _domestic_cash_order_hashkey(self, body_dict: dict) -> str | None:
        if (str(self.env).lower() == "practice"
                and str(API_BASE_URL).rstrip("/") == "https://openapivts.koreainvestment.com:29443"
                and os.getenv("KR_PRACTICE_ORDER_HASHKEY_REQUIRED", "0") == "0"):
            logger.info("[KIS][ORDER][HASHKEY_OMITTED] scope=KR_PRACTICE_CASH reason=OPTIONAL_KIS_CONTRACT")
            return None
        return self._create_hashkey(body_dict)

    # HashKey
    def _create_hashkey(self, body_dict: dict) -> str:
        url = f"{API_BASE_URL}/uapi/hashkey"
        headers = {
            "content-type": "application/json; charset=utf-8",
            "appkey": APP_KEY,
            "appsecret": APP_SECRET,
        }
        body_str = _json_dumps(body_dict)
        try:
            self._wait_before_hashkey()
            # [CHG] 안전요청 사용
            r = self._safe_request("POST", url, headers=headers, data=body_str.encode("utf-8"))
            j = r.json()
        except Exception as e:
            logger.error(f"[HASHKEY 예외] {e}")
            raise
        hk = j.get("HASH") or j.get("hash") or j.get("hashkey")
        if not hk:
            logger.error(f"[HASHKEY 실패] resp={j}")
            raise Exception(f"HashKey 생성 실패: {j}")
        self._last_hashkey_at = time.monotonic()
        return hk

    # ===== 신규: 예수금/과매수 방지 유틸 =====
    def get_orderable_cash(self, code_hint: str | None = None, price_hint: float | None = None) -> tuple[int, dict]:
        code = safe_strip(code_hint) or "005930"
        cash_meta: dict = {"source": "psbl_order", "raw_fields": {}, "selected_key": None, "clamp_applied": False}
        cash = 0
        cache_stale = False
        try:
            resp = self._inquire_psbl_order(code, price_hint)
            cash, meta = self._parse_cash_from_psbl_order(resp)
            cash_meta.update(meta)
            cash_meta["source"] = "psbl_order"
            # Provenance is only diagnostic metadata: legacy cash fallback
            # remains unchanged. Dedicated KR_INFINITE add-buy entry requires
            # this to be True AND an orderable field, never balance/cached cash.
            cash_meta["native_source_verified"] = bool(
                isinstance(resp, dict)
                and str(resp.get("rt_cd") or "") == "0"
                and not any(bool(resp.get(key)) for key in (
                    "_diag_stub", "_kis_disabled", "_stub",
                ))
            )
            raw_fields = cash_meta.get("raw_fields") or {}
            logger.info(
                "[CASH][PSBL] ord_psbl_cash=%s ord_psbl_amt=%s",
                raw_fields.get("ord_psbl_cash"),
                raw_fields.get("ord_psbl_amt"),
            )
        except Exception as e:
            cache_stale = True
            logger.warning("[CASH][PSBL][FAIL] code=%s err=%s", code, e)
            if self._orderable_cash_cache:
                cash = int(self._orderable_cash_cache)
                cash_meta["source"] = "psbl_order_cache"
                logger.warning(
                    "[CASH][PSBL][FALLBACK_CACHE] value=%s age=%.1fs",
                    cash,
                    (now_kst() - (self._orderable_cash_cache_at or now_kst())).total_seconds()
                    if self._orderable_cash_cache_at
                    else -1.0,
                )
        if cash <= 0:
            try:
                j = self.inquire_balance_all()
                out2 = j.get("output2")
                bal_cash, bal_meta = self._parse_cash_from_output2(out2)
                cash = bal_cash
                cash_meta = {"source": "balance_out2", **bal_meta}
                raw_fields = cash_meta.get("raw_fields") or {}
                logger.info(
                    "[CASH][FALLBACK_BALANCE] ord_psbl_cash=%s ord_psbl_amt=%s nrcvb_buy_amt=%s dnca_tot_amt=%s",
                    raw_fields.get("ord_psbl_cash"),
                    raw_fields.get("ord_psbl_amt"),
                    raw_fields.get("nrcvb_buy_amt"),
                    raw_fields.get("dnca_tot_amt"),
                )
            except Exception as e:
                logger.warning("[CASH][FALLBACK_BALANCE][FAIL] %s", e)
        clamp_applied = bool(cash_meta.get("clamp_applied"))
        if cash < 0:
            cash = 0
            clamp_applied = True
        if cash <= 0 and self._last_cash:
            logger.warning("[CASH][ORDERABLE][FALLBACK_LAST] live=%s → use last=%s", cash, self._last_cash)
            cash = self._last_cash
            cash_meta["source"] = f"{cash_meta.get('source', 'unknown')}_cache"
            cache_stale = True
        cash_meta["clamp_applied"] = clamp_applied
        cash_meta.setdefault("raw_fields", {})
        if cash > 0:
            self._last_cash = cash
            if not cache_stale:
                self._orderable_cash_cache = cash
                self._orderable_cash_cache_at = now_kst()
        self._write_orderable_cash_status(
            cache_stale=cache_stale,
            source=str(cash_meta.get("source") or "unknown"),
            value=int(cash),
        )
        logger.info(
            "[CASH][ORDERABLE] value=%s source=%s clamp=%s",
            cash,
            cash_meta.get("source", "unknown"),
            cash_meta.get("clamp_applied"),
        )
        return cash, cash_meta

    def get_orderable_cash_krw(self, force: bool = False) -> int:
        """
        주문가능현금(원) 단일 조회.
        - psbl order endpoint만 사용
        - 짧은 TTL 캐시 적용
        """
        if not force and self._orderable_cash_cache is not None and self._orderable_cash_cache_at is not None:
            age_s = (now_kst() - self._orderable_cash_cache_at).total_seconds()
            if age_s <= self._orderable_cash_cache_ttl_sec:
                logger.info("[CASH][PSBL][CACHE] hit=True age_s=%.2f", age_s)
                return int(self._orderable_cash_cache)
        logger.info("[CASH][PSBL][CACHE] hit=False force=%s", force)
        cash = 0
        cache_stale = False
        try:
            resp = self._inquire_psbl_order("005930", 1000)
            cash, meta = self._parse_cash_from_psbl_order(resp)
            raw_fields = meta.get("raw_fields") or {}
            logger.info(
                "[CASH][PSBL][KRW] ord_psbl_cash=%s ord_psbl_amt=%s",
                raw_fields.get("ord_psbl_cash"),
                raw_fields.get("ord_psbl_amt"),
            )
        except Exception as exc:
            cache_stale = True
            logger.warning("[CASH][PSBL][KRW][FAIL] err=%s", exc)
            if self._orderable_cash_cache is not None:
                cached = int(self._orderable_cash_cache)
                self._write_orderable_cash_status(cache_stale=True, source="psbl_order_cache", value=cached)
                return cached
            self._write_orderable_cash_status(cache_stale=True, source="psbl_order_fail", value=0)
            return 0
        if cash > 0:
            self._orderable_cash_cache = cash
            self._orderable_cash_cache_at = now_kst()
        self._write_orderable_cash_status(
            cache_stale=cache_stale,
            source="psbl_order",
            value=int(cash),
        )
        return int(max(cash, 0))

    def _parse_total_cash_from_output2(self, out2: Any) -> tuple[int, dict]:
        row = None
        if isinstance(out2, list) and out2:
            row = out2[0]
        elif isinstance(out2, dict):
            row = out2
        else:
            return 0, {"raw_fields": {}, "selected_key": None, "clamp_applied": False}

        raw_fields = {
            "dnca_tot_amt": row.get("dnca_tot_amt"),
            "ord_psbl_cash": row.get("ord_psbl_cash"),
            "nrcvb_buy_amt": row.get("nrcvb_buy_amt"),
        }
        total_cash = self._cash_to_int(row.get("dnca_tot_amt"))
        clamp_applied = False
        if total_cash < 0:
            total_cash = 0
            clamp_applied = True
        return total_cash, {"raw_fields": raw_fields, "selected_key": "dnca_tot_amt", "clamp_applied": clamp_applied}

    def get_cash_summary(self) -> dict:
        total_cash = 0
        order_possible = 0
        source_total = "balance_api"
        source_order_possible = "cash_psbl_api"
        try:
            balance = self.get_balance_cached(force=False)
            out2 = balance.get("output2") if isinstance(balance, dict) else None
            total_cash, total_meta = self._parse_total_cash_from_output2(out2)
            logger.info("[CASH][TOTAL] dnca_tot_amt=%s", (total_meta.get("raw_fields") or {}).get("dnca_tot_amt"))
        except Exception as exc:
            logger.warning("[CASH][TOTAL][FAIL] err=%s", exc)
        try:
            order_possible = self.get_orderable_cash_krw(force=False)
        except Exception as exc:
            logger.warning("[CASH][PSBL][SUMMARY_FAIL] err=%s", exc)
        usable = min(int(total_cash), int(order_possible))
        logger.info(
            "[CASH][SUMMARY] TOTAL_CASH_KRW=%s ORDER_POSSIBLE_CASH_KRW=%s usable=%s",
            total_cash,
            order_possible,
            usable,
        )
        return {
            "total_cash_krw": int(total_cash),
            "order_possible_cash_krw": int(order_possible),
            "source_total": source_total,
            "source_order_possible": source_order_possible,
        }

    def get_cash_available_today(self) -> int:
        """
        당일 매수 가능 예수금(가용현금) 반환.
        ✅ 주문가능조회 → 잔고조회 순으로 파싱.
        실패/0원 시 최근 조회값 캐시 사용.
        """
        try:
            cash, _meta = self.get_orderable_cash()
            if cash < 0:
                logger.warning("[CASH_GUARD] 예수금 음수 감지(%s) → 0으로 처리", cash)
                return 0
            return cash
        except Exception as e:
            logger.error(f"[CASH_QUERY_FAIL] 예수금 조회 실패: {e}")
            return int(self._last_cash or 0)

    def _estimate_buy_cost(self, price: float, qty: int,
                           fee_pct: float = 0.00015, tax_pct: float = 0.0) -> int:
        """매수 예상금액(수수료/세금 포함, 반올림)."""
        try:
            price = float(price)
        except Exception:
            price = 0.0
        try:
            qty = int(qty)
        except Exception:
            qty = 0
        gross = price * qty
        fee = gross * max(0.0, float(fee_pct))
        tax = gross * max(0.0, float(tax_pct))
        return int(round(gross + fee + tax))

    def affordable_qty(self, code: str, price: float, req_qty: int,
                       fee_pct: float = 0.00015, tax_pct: float = 0.0) -> int:
        """
        현재 예수금으로 매수 가능한 수량(요청수량 상한).
        price<=0 또는 예수금 0이면 0.
        """
        try:
            price = float(price)
        except Exception:
            price = 0.0
        if price <= 0:
            return 0
        cash = self.get_cash_available_today()
        if cash <= 0:
            return 0

        try:
            max_qty = int(cash // price)
        except Exception:
            max_qty = 0
        max_qty = min(max_qty, int(req_qty) if req_qty else 0)
        if max_qty <= 0:
            return 0

        lo, hi = 0, max_qty
        while lo < hi:
            mid = (lo + hi + 1) // 2
            cost = self._estimate_buy_cost(price, mid, fee_pct, tax_pct)
            if cost <= cash:
                lo = mid
            else:
                hi = mid - 1
        return lo

    # === 시세 ===
    def _inquire_price_once(self, tr_id: str, market_div: str, code_fmt: str) -> Tuple[Optional[float], str]:
        """
        단일 TR/마켓/코드 조합으로 현재가 1회 조회.
        반환: (가격, 오류코드)
        - 성공: (price, "OK")
        - KIS 초당 제한: (None, "RATE_LIMIT")
        - HTTP 오류: (None, "HTTP_FAIL")
        - 파싱 실패: (None, "PARSE_FAIL")
        """
        url = f"{API_BASE_URL}/uapi/domestic-stock/v1/quotations/inquire-price"
        headers = self._headers(tr_id)
        params = {"fid_cond_mrkt_div_code": market_div, "fid_input_iscd": code_fmt}
        try:
            # [CHG] 안전요청 사용
            resp = self._safe_request("GET", url, headers=headers, params=params, timeout=(3.0, 5.0))
            data = resp.json()
        except Exception as e:
            logger.debug("[PRICE_ONCE_EX] %s/%s %s → %s", market_div, code_fmt, tr_id, e)
            return (None, "HTTP_FAIL")

        if resp.status_code != 200 or data.get("rt_cd") != "0":
            msg_cd = data.get("msg_cd", "")
            logger.warning("[PRICE][FAIL] status=%s rt_cd=%s msg_cd=%s msg1=%s resp_text=%s",
                           resp.status_code, data.get("rt_cd"), msg_cd, data.get("msg1"), resp.text[:300])
            # EGW002 또는 초당 거래건수 메시지 체크
            if msg_cd.startswith("EGW002") or "초당 거래건수" in (data.get("msg1") or ""):
                return (None, "RATE_LIMIT")
            return (None, "HTTP_FAIL")
        if "초당 거래건수" in (data.get("msg1") or ""):
            return (None, "RATE_LIMIT")
        if data.get("output"):
            try:
                px = float(data["output"].get("stck_prpr") or 0)
                if px > 0:
                    return (px, "OK")
                return (None, "PARSE_FAIL")
            except Exception:
                return (None, "PARSE_FAIL")
        return (None, "PARSE_FAIL")

    def get_last_price(self, code: str, *, attempts: int = 2) -> float:
        """
        견고한 현재가 조회 - get_price_snapshot()을 사용하여 중복 호출 방지.
        """
        # ✅ DIAG 모드에서 KIS HTTP 차단 시 DB에서 마지막 가격 조회
        if not kis_http_enabled():
            logger.warning("[PRICE][HTTP_DISABLED] mode=%s code=%s → using DB last price", os.getenv("STRATEGY_MODE"), code)
            try:
                c = safe_strip(code).lstrip("A")
                engine = make_engine()
                with engine.connect() as conn:
                    result = conn.execute(
                        sa.select(PRICE_DAILY.c.close)
                        .where(PRICE_DAILY.c.code == c)
                        .order_by(PRICE_DAILY.c.date.desc())
                        .limit(1)
                    )
                    row = result.fetchone()
                    if row and row.close:
                        price = float(row.close)
                        logger.info("[PRICE][DB_FALLBACK] code=%s price=%s", code, price)
                        return price
            except Exception as e:
                logger.warning("[PRICE][DB_FALLBACK_FAIL] code=%s err=%s", code, e)
            # DB 조회 실패 시 기본값 반환 (100000원 - 임의)
            logger.warning("[PRICE][STUB] code=%s → returning stub price 100000", code)
            return 100000.0
        
        c = safe_strip(code)
        if not c:
            raise ValueError(f"Invalid code: {code}")
        
        # get_price_snapshot()을 통해 캐시된 가격 조회
        quote = self.get_price_snapshot(c, market="J")
        
        # prpr 또는 last 값 추출
        price = quote.get("prpr") or quote.get("last")
        if price and price > 0:
            return float(price)
        
        # U 마켓 시도
        quote = self.get_price_snapshot(c, market="U")
        price = quote.get("prpr") or quote.get("last")
        if price and price > 0:
            return float(price)
        
        raise RuntimeError(f"invalid last price 0 for {code}")

    def get_price_quote(self, code: str, *, diag_mode: bool = False, attempts: int = 2, retry_cap: int | None = None, native_rest_only: bool = False, entry_refresh: bool = False) -> dict:
        """
        inquire-price 래퍼: 현재가와 최우선 호가를 dict로 반환.

        반환 예: {"last": 12345.0, "bid": 12340.0, "ask": 12350.0, "raw": {...}, ...}
        diag_mode=True 이면 실패 시 경고만 남기고 빈 dict 반환.
        - 캐시 우선, 게이트 + 스로틀링 적용
        """
        c = safe_strip(code).lstrip("A")
        if not c:
            return {}

        # Only a selected PB1 practice entry may request the bounded
        # native refresh. Normal pricing remains WS-first.
        if entry_refresh:
            if str(self.env).lower() != "practice" or len(c) != 6 or not c.isdigit() or c == "122630":
                return {}
            native_rest_only = True
            attempts = retry_cap = 1
        # Manual source probes and selected native refreshes bypass cached
        # price evidence; never relabel an old quote as newly received.
        if not native_rest_only:
            ws_service = get_kis_ws_price_service()
            from trader.marketdata import kr_ws_shared

            ws_max_age = _env_float("KIS_WS_FRESH_MAX_AGE_SEC_KR", 5.0)
            ws_wait = _env_float("KIS_WS_INITIAL_WAIT_SEC", 0.35)
            shared_owner = False
            ws_quote = ws_service.get_fresh_quote("KR", c, max_age_sec=ws_max_age)
            if ws_quote is None and kr_ws_shared.enabled() and getattr(self, "env", None) == "practice":
                remaining = kr_tick_remaining_sec(getattr(self, "_kr_stage_deadline", None))
                if remaining > 0.02:
                    shared_owner, ws_quote = kr_ws_shared.read_owner_quote(
                        ws_service, c, max_age_sec=ws_max_age,
                        timeout_sec=min(0.12, remaining - 0.01),
                        required_fields=("last",),
                    )
            if ws_quote is None and not shared_owner:
                ws_service.subscribe_kr(c)
                ws_quote = ws_service.get_fresh_quote("KR", c, max_age_sec=ws_max_age)
            if ws_quote is None and not shared_owner and ws_wait > 0:
                ws_quote = ws_service.wait_for_fresh_quote(
                    "KR", c, max_age_sec=ws_max_age, wait_sec=ws_wait
                )
            if ws_quote:
                logger.debug(
                    "[KIS_WS][PRICE_HIT] market=KR code=%s age_sec=%.3f",
                    c, float(ws_quote.get("age_sec") or 0.0),
                )
                return ws_quote

        # Never report a cached quote as an independent native REST result.
        cache_key = ("inquire-price", c)
        cached = price_cache.get(cache_key) if not native_rest_only else None
        if cached:
            # A generic J/U fallback result is not proof of a canonical
            # domestic J request. Preserve generic callers, but do not
            # publish/reuse ambiguous origin through the KR scoped path.
            if not (retry_cap is not None and len(c) == 6 and c.isascii() and c.isdigit()
                    and getattr(self, "env", None) == "practice"
                    and os.getenv("KR_WS_SHARED_QUOTE_ENABLED") == "1") or (
                        cached.get("native_market_division") == "J"
                        and cached.get("native_requested_code") == c):
                return cached

        # Reuse the exact canonical native price cache across processes.
        # Explicit source probes and selected order-bound refreshes remain independent.
        if (not native_rest_only and retry_cap is not None
                and len(c) == 6 and c.isascii() and c.isdigit() and c != "122630"):
            from trader.marketdata import kr_rest_shared
            if kr_rest_shared.enabled(getattr(self, "env", None)):
                shared = kr_rest_shared.read_cached(appkey=str(APP_KEY or ""), code=c)
                if shared is not None:
                    logger.info("[KR_REST_SHARED][DIRECT_QUOTE_HIT] code=%s age_sec=%.3f",
                                c, shared["age_sec"])
                    return shared

        # Legacy endpoint gate: wait within a bounded budget instead of
        # converting a local throttle/cooldown directly into price_unavailable.
        gate = get_kis_gate()
        gate_wait_budget = _env_float("KIS_PRICE_GATE_MAX_WAIT_SEC", 2.0)
        if not gate.wait_until_allowed("inquire-price", max_wait_sec=gate_wait_budget):
            logger.warning(
                "[PRICE_GATE_BLOCKED] %s reason=cooldown_or_quota wait_budget=%.2f",
                c, gate_wait_budget,
            )
            return {}

        start_time = time.time()
        # PB1 KR pretrade receives a normalized six-digit domestic symbol.
        # Its governed REST fallback must not fan out to U/A variants on every
        # transient failure: those are legacy generic-quote compatibility paths.
        # Bound only the PB1 pretrade call; other callers keep all alternatives.
        pretrade_kr_canonical = retry_cap is not None and c.isdigit() and len(c) == 6
        code_variants = ([c] if pretrade_kr_canonical else
                         ([c, f"A{c}"] if not c.startswith("A") else [c, c[1:]]))
        markets = ("J",) if pretrade_kr_canonical else ("J", "U")
        base = normalize_base_url(API_BASE_URL)
        url = f"{base}/uapi/domestic-stock/v1/quotations/inquire-price"
        last_error: Exception | None = None
        raw_output: dict | None = None
        native_market_division = None
        native_requested_code = None
        native_received_at = None

        def _to_float(val: Any) -> float | None:
            try:
                if val is None:
                    return None
                f = float(val)
                return f if f == f else None  # NaN guard
            except Exception:
                return None

        retry_max = _env_int("KIS_RETRY_MAX", 5)
        base_sleep = _env_float("KIS_RETRY_BASE_SLEEP", 1.2)
        jitter = _env_float("KIS_RETRY_JITTER", 0.5)
        attempts = _bounded_quote_attempt_count(attempts, retry_max, retry_cap)
        if retry_cap is not None:
            logger.info(
                "[KIS][QUOTE][BOUNDED_PRETRADE_RETRY] code=%s max_attempts=%s general_retry_max=%s canonical_kr=%s",
                c, attempts, retry_max, int(pretrade_kr_canonical),
            )
        for attempt in range(1, attempts + 1):
            with self._concurrency_sem:
                self._limiter.wait("price-quote")
                for tr in _pick_tr(self.env, "PRICE"):
                    headers = self._headers(tr)
                    for market_div in markets:
                        for code_fmt in code_variants:
                            params = {"fid_cond_mrkt_div_code": market_div, "fid_input_iscd": code_fmt}
                            try:
                                if entry_refresh:
                                    resp = self._safe_request("GET", url, headers=headers, params=params,
                                                              timeout=(0.8, 1.2), endpoint="inquire_price",
                                                              kr_read_attempt_cap=1)
                                else:
                                    resp = self._safe_request("GET", url, headers=headers, params=params, timeout=(3.0, 5.0), endpoint="inquire_price")
                                data = resp.json()
                            except KisTemporaryError as exc:
                                last_error = exc
                                if entry_refresh:
                                    return {}
                                if diag_mode:
                                    logger.warning("[KIS][QUOTE][TEMP_ERROR] diag mode code=%s attempt=%s err=%s action=bounded_retry", code, attempt, repr(exc))
                                sleep_time = min(base_sleep ** attempt, 10.0) * (1 + random.uniform(0, jitter))
                                if not _kr_sleep_with_budget(
                                    sleep_time, stage_deadline=getattr(self, "_kr_stage_deadline", None)
                                ):
                                    raise KisTemporaryError("KR_TICK_DEADLINE_EXHAUSTED_BEFORE_QUOTE_RETRY")
                                continue
                            except Exception as exc:
                                last_error = exc
                                if entry_refresh:
                                    return {}
                                if diag_mode:
                                    logger.warning("[KIS][QUOTE][WARN] diag mode code=%s attempt=%s err=%s", code, attempt, repr(exc))
                                    return {}
                                continue
                            if "초당 거래건수" in (data.get("msg1") or ""):
                                if entry_refresh:
                                    return {}
                                # Rate limit 초과 시 TEMP_ERROR로 처리
                                last_error = KisTemporaryError("Rate limit exceeded")
                                if diag_mode:
                                    logger.warning("[KIS][QUOTE][RATE_LIMIT] diag mode code=%s attempt=%s action=bounded_retry", code, attempt)
                                sleep_time = min(base_sleep ** attempt, 10.0) * (1 + random.uniform(0, jitter))
                                if not _kr_sleep_with_budget(
                                    sleep_time, stage_deadline=getattr(self, "_kr_stage_deadline", None)
                                ):
                                    raise KisTemporaryError("KR_TICK_DEADLINE_EXHAUSTED_BEFORE_QUOTE_RETRY")
                                continue
                            if resp.status_code == 200 and data.get("rt_cd") == "0" and data.get("output"):
                                raw_output = dict(data["output"])
                                native_market_division = market_div
                                native_requested_code = code_fmt
                                native_received_at = time.time()
                                break
                            else:
                                if entry_refresh:
                                    return {}
                                # Log failure
                                logger.warning("[KIS][QUOTE][FAIL] code=%s status=%s rt_cd=%s msg_cd=%s msg1=%s resp_text=%s",
                                               code, resp.status_code, data.get("rt_cd"), data.get("msg_cd"), data.get("msg1"), resp.text[:300])
                                continue
                        if raw_output is not None:
                            break
                    if raw_output is not None:
                        break
            if raw_output is not None:
                break
            if diag_mode or entry_refresh:
                break
            sleep_time = min(base_sleep ** attempt, 10.0) * (1 + random.uniform(0, jitter))
            if not _kr_sleep_with_budget(
                sleep_time, stage_deadline=getattr(self, "_kr_stage_deadline", None)
            ):
                raise KisTemporaryError("KR_TICK_DEADLINE_EXHAUSTED_BEFORE_QUOTE_RETRY")

        elapsed_ms = (time.time() - start_time) * 1000
        self._log_kis_resp("QUOTE", code, {"attempts": attempts}, raw_output and {"rt_cd": "0", "output": raw_output} or None, elapsed_ms)

        if raw_output is None:
            if diag_mode:
                return {}
            if last_error:
                raise RuntimeError(f"get_price_quote failed for {code}: {last_error}")
            raise RuntimeError(f"get_price_quote failed for {code}")

        last_price = _to_float(raw_output.get("stck_prpr") or raw_output.get("prpr"))
        bid_price = _to_float(raw_output.get("bidp1") or raw_output.get("bidp") or raw_output.get("bid"))
        ask_price = _to_float(raw_output.get("askp1") or raw_output.get("askp") or raw_output.get("ask"))

        # [REMOVED] 호가가 없으면 별도 조회로 보강 - fallback 시 재호출 방지

        quote: dict = {**raw_output}
        quote.setdefault("stck_prpr", last_price)
        quote.setdefault("prpr", last_price)
        # The requested symbol is authenticated by the KIS inquiry endpoint,
        # not a symbol/date returned inside the native output. Keep the two
        # forms of evidence distinct; do not claim a native trade date.
        quote.update({
            "last": last_price, "bid": bid_price, "ask": ask_price,
            "raw": raw_output, "source": "KIS_REST_INQUIRE_PRICE",
            "source_identity": "AUTHENTICATED_REST_REQUEST_BOUND",
            "requested_symbol": c, "market": "KR",
            "native_market_division": native_market_division,
            "native_requested_code": native_requested_code,
            "received_at": native_received_at,  # receipt at successful native response
        })
        # A one-shot native REST probe must not modify normal WS/REST caches.
        if not native_rest_only:
            price_cache.set(cache_key, quote, PRICE_SNAPSHOT_TTL_SEC)
        return quote

    def get_kr_entry_native_trade_quote(self, code: str) -> dict:
        """Bounded native KR trade proof refresh for PB1 practice BUY only.

        Prefer an independently validated trade from the existing WS owner.
        FHPST01060000 returns each trade's exchange HHMMSS, executed price
        and *cumulative* volume together in output2. Never splice a price,
        clock or volume from the ordinary WS/price-cache response. This is
        used only after the normal PB1 volume quote lacks proof; it does not
        alter protective SELL, KR Infinite or any other strategy owner.
        No broker REST request is made on a disabled gate or outside KR
        session. Existing-owner IPC remains independent of the REST gate.
        """
        c = safe_strip(code).lstrip("A")
        if (str(self.env).lower() != "practice"
                or len(c) != 6 or not c.isascii() or not c.isdigit()):
            return {}
        now = now_kst()
        if not (9 <= now.hour < 16) or not (
            (now.hour > 9 or now.minute >= 0)
            and (now.hour < 15 or now.minute <= 5)
        ):
            return {}
        deadline = getattr(self, "_kr_stage_deadline", None)
        if deadline is not None and deadline - time.monotonic() < 4.0:
            logger.info("[KR][NATIVE_VOLUME_PROOF][SKIP] code=%s reason=stage_deadline", c)
            return {}
        # A cached initial tick quote can lack native proof even when a new
        # complete trade has since arrived. Read the already-running WS
        # generation without adding subscriptions or using REST capacity.
        # Keep the same source validation as the owner IPC protocol.
        from trader.marketdata import kr_ws_shared
        if kr_ws_shared.enabled():
            try:
                existing = kr_ws_shared.read_existing_volume_trade(
                    get_kis_ws_price_service(), c,
                    max_age_sec=_env_float("KIS_WS_FRESH_MAX_AGE_SEC_KR", 5.0),
                    timeout_sec=0.12,
                )
                if existing is not None:
                    if deadline is not None and deadline - time.monotonic() < 4.0:
                        return {}
                    logger.info(
                        "[KR][NATIVE_VOLUME_PROOF][SOURCE] code=%s source=KIS_WEBSOCKET "
                        "clock=%s accumulated_vol=%s date_native=1",
                        c, existing["stck_cntg_hour"], existing["acml_vol"],
                    )
                    return existing
            except Exception as exc:
                logger.warning(
                    "[KR][NATIVE_VOLUME_PROOF][WS_UNAVAILABLE] code=%s type=%s",
                    c, type(exc).__name__,
                )
        # Recheck the existing deadline after IPC, before entering REST.
        if deadline is not None and deadline - time.monotonic() < 4.0:
            return {}
        # A distinct read-only KIS endpoint, sharing existing rate gate and
        # KisAPI limiter. One wrapper invocation per eligible code per tick;
        # HTTP-level automatic retry remains subject to _safe_request policy.
        if not get_kis_gate().wait_until_allowed(
            "inquire-time-itemconclusion", max_wait_sec=0.05,
        ):
            logger.info("[KR][NATIVE_VOLUME_PROOF][SKIP] code=%s reason=rate_gate", c)
            return {}
        try:
            url = (
                f"{normalize_base_url(API_BASE_URL)}"
                "/uapi/domestic-stock/v1/quotations/inquire-time-itemconclusion"
            )
            params = {
                "FID_COND_MRKT_DIV_CODE": "J",
                "FID_INPUT_ISCD": c,
                "FID_INPUT_HOUR_1": now.strftime("%H%M%S"),
            }
            with self._concurrency_sem:
                self._limiter.wait("price-quote")
                resp = self._safe_request(
                    "GET", url, headers=self._headers("FHPST01060000"),
                    params=params, timeout=(1.5, 2.0),
                    endpoint="inquire_price",
                )
            body = resp.json()
            if (resp.status_code != 200 or not isinstance(body, dict)
                    or str(body.get("rt_cd")) != "0"):
                return {}
            rows = body.get("output2")
            if not isinstance(rows, list):
                return {}
            # output1 is a DIFFERENT summary: never mix its acml_vol with
            # output2 exchange times. A single output2 trade row is atomic.
            valid = []
            for row in rows:
                if not isinstance(row, dict):
                    continue
                clock = str(row.get("stck_cntg_hour") or "").strip()
                if not (len(clock) == 6 and clock.isdigit()):
                    continue
                try:
                    ts = datetime.strptime(clock, "%H%M%S").time()
                    amount = float(row.get("acml_vol") or 0)
                    last = float(row.get("stck_pbpr") or row.get("stck_prpr") or 0)
                except (TypeError, ValueError, OverflowError):
                    continue
                if not (amount > 0 and last > 0 and
                        math.isfinite(amount) and math.isfinite(last)):
                    continue
                explicit_day = row.get("stck_bsop_date")
                if explicit_day is not None and str(explicit_day).replace("-", "") != now.strftime("%Y%m%d"):
                    continue
                returned_code = str(row.get("stck_shrn_iscd") or row.get("pdno") or "").strip().lstrip("A")
                if returned_code and returned_code.zfill(6) != c:
                    continue
                valid.append((ts, row, amount, last, explicit_day))
            if not valid:
                return {}
            ts, row, volume, last, explicit_day = max(valid, key=lambda item: item[0])
            if not (now.time().replace(tzinfo=None) >= ts):
                # Exchange timestamp cannot be later than the request clock.
                return {}
            # Do not claim a native trade DATE if KIS did not return one.
            quote = {
                "source": "KIS_REST_TIME_ITEMCONCLUSION",
                "source_identity": "AUTHENTICATED_REST_REQUEST_BOUND",
                "requested_symbol": c,
                "stck_cntg_hour": row["stck_cntg_hour"],
                "acml_vol": volume, "last": last, "stck_prpr": last,
                "received_at": time.time(), "market": "KR",
                "raw": dict(row),
                "quote_source_contract": "SAME_OUTPUT2_EXECUTION_ROW",
            }
            if explicit_day is not None:
                quote["stck_bsop_date"] = explicit_day
            logger.info(
                "[KR][NATIVE_VOLUME_PROOF][SOURCE] code=%s source=FHPST01060000 "
                "clock=%s accumulated_vol=%.0f date_native=%s",
                c, row["stck_cntg_hour"], volume, int(explicit_day is not None),
            )
            return quote
        except Exception as exc:
            logger.warning(
                "[KR][NATIVE_VOLUME_PROOF][UNAVAILABLE] code=%s error_type=%s "
                "action=FAIL_CLOSED_NO_ORDER",
                c, type(exc).__name__,
            )
            return {}

    def get_kr_native_quote_readonly(self, code: str) -> dict:
        """One-shot native KR inquire-price GET for operator source diagnosis.

        Never called from PB1 ticks, exits, BUY sizing or the minute observer.
        This is an independent API response, NOT a license to merge fields from
        incompatible quote times or bypass exchange-time/volume proof.
        """
        c = safe_strip(code).lstrip("A")
        if len(c) != 6 or not c.isascii() or not c.isdigit():
            raise ValueError("KR_READONLY_QUOTE_PROBE_INVALID_CODE")
        return self.get_price_quote(
            c, diag_mode=True, attempts=1, retry_cap=1, native_rest_only=True,
        )

    def get_price_only(self, code: str, *, attempts: int = 2) -> dict:
        try:
            price = self.get_last_price(code, attempts=attempts)
        except Exception:
            return {"ask": None, "bid": None, "prpr": None, "fallback_used": "none"}
        return {"ask": None, "bid": None, "prpr": price, "last": price, "fallback_used": "price_only"}

    def get_quote_safe(self, code: str, *, diag_mode: bool = False, attempts: int = 2) -> dict:
        quote: dict | None = None
        reasons = []
        try:
            quote = self.get_price_quote(code, diag_mode=diag_mode, attempts=attempts)
        except Exception as exc:
            reasons.append("HTTP_ERROR")
            if diag_mode:
                logger.warning("[KIS][QUOTE][WARN] code=%s err=%s", code, repr(exc))
                return {"ask": None, "bid": None, "prpr": None, "fallback_used": "none", "reasons": reasons}
            raise
        if not isinstance(quote, dict):
            reasons.append("MISSING_OUTPUT")
            return {"ask": None, "bid": None, "prpr": None, "fallback_used": "none", "reasons": reasons}
        
        ask = quote.get("ask")
        bid = quote.get("bid")
        prpr = quote.get("prpr") or quote.get("stck_prpr") or quote.get("last")
        quote.setdefault("prpr", prpr)
        
        if ask is not None or bid is not None:
            quote["fallback_used"] = "quote"
            return quote
        
        # ask/bid가 None인 경우 reasons 수집
        raw = quote.get("raw", {})
        if not raw:
            reasons.append("MISSING_OUTPUT")
        else:
            # rt_cd 체크
            if str(raw.get("rt_cd", "")) != "0":
                reasons.append("KIS_RT_CD_NOT_0")
            # 필드 존재 체크
            if ask is None and "askp1" not in raw and "askp" not in raw and "ask" not in raw:
                reasons.append("MISSING_FIELDS")
            if bid is None and "bidp1" not in raw and "bidp" not in raw and "bid" not in raw:
                reasons.append("MISSING_FIELDS")
            # 값이 0이나 빈 문자열인지 체크
            for field in ["askp1", "askp", "ask", "bidp1", "bidp", "bid"]:
                val = raw.get(field)
                if val is not None and (val == 0 or val == "" or str(val).strip() == ""):
                    reasons.append("ZERO_OR_BLANK")
                    break
            # 장외/휴장 메시지 체크
            msg1 = str(raw.get("msg1", "")).lower()
            if any(keyword in msg1 for keyword in ["휴장", "장종료", "장전", "단일가", "거래정지"]):
                reasons.append("AFTER_HOURS")
        
        if prpr is not None:
            price_only = self.get_price_only(code, attempts=attempts)
            if price_only.get("prpr") is not None:
                price_only["reasons"] = reasons
                return price_only
        
        return {"ask": None, "bid": None, "prpr": None, "fallback_used": "none", "reasons": reasons}

    def get_quote(self, code: str) -> dict:
        """
        Get quote with last, ask, bid. If ask/bid missing from inquire-price, fallback to inquire-asking-price-exp-ccn.
        Returns: {"last": int, "ask": Optional[int], "bid": Optional[int], "src": "..."}
        """
        c = safe_strip(code)
        if not c:
            raise ValueError("Invalid code")

        # Try inquire-price
        try:
            quote = self.get_price_quote(c, diag_mode=False, attempts=1)
            last = safe_int(quote.get("stck_prpr") or quote.get("prpr") or quote.get("last"))
            ask = safe_int(quote.get("askp1") or quote.get("askp") or quote.get("ask"))
            bid = safe_int(quote.get("bidp1") or quote.get("bidp") or quote.get("bid"))
            if last is not None:
                if ask is not None or bid is not None:
                    return {"last": last, "ask": ask, "bid": bid, "src": "inquire-price"}
                # Fallback to hoga
                try:
                    hoga = self._get_hoga_quote(c)
                    ask = safe_int(hoga.get("askp1"))
                    bid = safe_int(hoga.get("bidp1"))
                    return {"last": last, "ask": ask, "bid": bid, "src": "hoga-fallback"}
                except Exception as e:
                    logger.warning("[QUOTE][HOGA_FAIL] code=%s err=%s", c, e)
                    return {"last": last, "ask": None, "bid": None, "src": "price-only"}
            else:
                raise RuntimeError("No last price")
        except Exception as e:
            logger.warning("[QUOTE][PRICE_FAIL] code=%s err=%s", c, e)
            # Try hoga only
            try:
                hoga = self._get_hoga_quote(c)
                last = safe_int(hoga.get("stck_prpr"))
                ask = safe_int(hoga.get("askp1"))
                bid = safe_int(hoga.get("bidp1"))
                return {"last": last, "ask": ask, "bid": bid, "src": "hoga-only"}
            except Exception as e2:
                logger.warning("[QUOTE][HOGA_FAIL] code=%s err=%s", c, e2)
                raise RuntimeError(f"Failed to get quote for {c}")

    def _get_hoga_quote(self, code: str) -> dict:
        """Get hoga quote using inquire-asking-price-exp-ccn"""
        tr_id = _pick_tr(self.env, "ORDERBOOK")[0]  # FHKST01010200
        url = f"{API_BASE_URL}/uapi/domestic-stock/v1/quotations/inquire-asking-price-exp-ccn"
        headers = self._headers(tr_id)
        params = {"fid_cond_mrkt_div_code": "J", "fid_input_iscd": code}  # Assume J, can adjust
        resp = self._safe_request("GET", url, headers=headers, params=params, timeout=(3.0, 5.0))
        data = resp.json()
        if resp.status_code != 200 or data.get("rt_cd") != "0":
            logger.warning("[HOGA][FAIL] status=%s rt_cd=%s msg_cd=%s msg1=%s resp_text=%s",
                           resp.status_code, data.get("rt_cd"), data.get("msg_cd"), data.get("msg1"), resp.text[:300])
            raise RuntimeError("Hoga API failed")
        # FHKST01010200 returns top-of-book in output1, not output2
        # (expected auction price) or necessarily the legacy output key.
        # Keep the old output shape for legacy adapters.
        book = data.get("output1")
        if not isinstance(book, dict):
            book = data.get("output")
        return dict(book) if isinstance(book, dict) else {}

    def get_kr_observer_quote(self, code: str) -> dict:
        """Read-only collector: request native VWAP and volume, not an orderbook.

        Generic quote fallback still supplies bars/price diagnostics when KIS
        does not expose complete native VWAP evidence. No synthetic fields.
        """
        from trader.marketdata import kr_ws_shared
        c = str(code or "").removeprefix("A")
        if kr_ws_shared.enabled() and getattr(self, "env", None) == "practice":
            service = get_kis_ws_price_service()
            max_age = _env_float("KIS_WS_FRESH_MAX_AGE_SEC_KR", 5.0)
            fields = ("last", "acml_vol", "wghn_avrg_stck_prc")
            local = kr_ws_shared._validated_quote(
                service.get_fresh_quote("KR", c, max_age_sec=max_age),
                symbol=c, max_age_sec=max_age, required_fields=fields,
            )
            if local:
                return local
            remaining = kr_tick_remaining_sec(getattr(self, "_kr_stage_deadline", None))
            if remaining > 0.02:
                _, remote = kr_ws_shared.read_owner_quote(
                    service, c, max_age_sec=max_age,
                    timeout_sec=min(0.12, remaining - 0.01),
                    required_fields=fields,
                )
                if remote:
                    return remote
        return self.get_price_snapshot(c, market="J")

    def get_kr_entry_executable_quote(self, code: str, *, max_age_sec: float = 15.0) -> dict:
        """One bounded orderbook supplement, with separate price/book evidence.

        Only called for a selected PB1 practice entry or verified cancellation
        retry, never for each Final30 symbol or the observer. The original
        price timestamp is immutable; retries may require a stricter TTL.
        """
        from trader.kr.executable_quote import (
            verified_price, compose_orderbook, complete_book, valid_book_supplement,
        )
        c = str(code or "").removeprefix("A")
        price = self.get_price_snapshot(c, market="J")
        if str(self.env).lower() != "practice" or c == "122630":
            return price or {}
        if complete_book(price) and verified_price(price, c, now=time.time(), max_age_sec=min(15.0, max_age_sec)):
            return price
        cached_book = getattr(self, "_kr_entry_book_cache", {})
        previous = cached_book.get(c)
        if previous and valid_book_supplement(previous, c, now=time.time()):
            # Reuse the same authenticated pair only inside both original TTLs.
            return dict(previous)
        if kr_tick_remaining_sec(getattr(self, "_kr_stage_deadline", None)) < 2.5:
            return price or {}
        try:
            if not verified_price(price, c, now=time.time()):
                # 11/26 stale planning cache: one native quote refresh,
                # never a newly stamped copy of that same cached price.
                price = self.get_price_quote(c, attempts=1, retry_cap=1, entry_refresh=True)
                if not verified_price(price, c, now=time.time()):
                    return {}
                if complete_book(price):
                    return price
            if kr_tick_remaining_sec(getattr(self, "_kr_stage_deadline", None)) < 2.5:
                return price or {}
            # Fresh KIS request, not the legacy cached get_quote path.
            started = time.time()
            url = f"{normalize_base_url(API_BASE_URL)}/uapi/domestic-stock/v1/quotations/inquire-asking-price-exp-ccn"
            resp = self._safe_request(
                "GET", url, headers=self._headers(_pick_tr(self.env, "ORDERBOOK")[0]),
                params={"fid_cond_mrkt_div_code": "J", "fid_input_iscd": c},
                timeout=(0.8, 1.2), endpoint="inquire-asking-price-exp-ccn",
                kr_read_attempt_cap=1,
            )
            received = time.time()
            result = compose_orderbook(price, resp, code=c, started=started, received=received)
            if result:
                logger.info("[KR][EXECUTABLE_QUOTE][BOOK_SUPPLEMENT] code=%s price_age_sec=%.3f book_age_sec=%.3f",
                            c, received-float(price["received_at"]), time.time()-received)
                if not hasattr(self, "_kr_entry_book_cache"):
                    self._kr_entry_book_cache = {}
                self._kr_entry_book_cache[c] = dict(result)
                return result
        except Exception as exc:
            logger.warning("[KR][EXECUTABLE_QUOTE][BOOK_UNAVAILABLE] code=%s type=%s", c, type(exc).__name__)
        return price or {}

    def get_current_price(self, code: str) -> float:
        """기존 경량 버전(호환용). 내부적으로 get_last_price 사용."""
        return self.get_last_price(code)

    # --- 시초가 캐시 ---
    def _get_cached_today_open(self, code: str) -> Optional[float]:
        try:
            op, ts = self._today_open_cache.get(code, (None, 0.0))
            if op and (time.time() - ts) < self._today_open_ttl:
                return op
        except Exception:
            pass
        return None

    def _set_cached_today_open(self, code: str, price: float):
        try:
            if price and price > 0:
                self._today_open_cache[code] = (float(price), time.time())
        except Exception:
            pass

    def get_today_open(self, code: str) -> Optional[float]:
        """
        오늘 시초가(09:00 기준).
        1순위: inquire-price stck_oprc
        """
        cached = self._get_cached_today_open(code)
        if cached:
            return cached

        base = normalize_base_url(API_BASE_URL)
        url = f"{base}/uapi/domestic-stock/v1/quotations/inquire-price"
        self._limiter.wait("quotes-open")
        for tr in _pick_tr(self.env, "PRICE"):
            headers = self._headers(tr)
            markets = ["J", "U"]
            c = safe_strip(code)
            codes = [c, f"A{c}"] if not c.startswith("A") else [c, c[1:]]
            for market_div in markets:
                for code_fmt in codes:
                    params = {"fid_cond_mrkt_div_code": market_div, "fid_input_iscd": code_fmt}
                    try:
                        # [CHG] 안전요청 사용
                        resp = self._safe_request("GET", url, headers=headers, params=params, timeout=(3.0, 5.0))
                        data = resp.json()
                    except Exception:
                        continue
                    if "초당 거래건수" in (data.get("msg1") or ""):
                        time.sleep(0.35 + random.uniform(0, 0.15))
                        continue
                    if resp.status_code == 200 and data.get("rt_cd") == "0" and data.get("output"):
                        op_str = data["output"].get("stck_oprc")
                        try:
                            op = float(op_str) if op_str is not None else 0.0
                            if op > 0:
                                self._set_cached_today_open(code, op)
                                return op
                        except Exception:
                            pass
        return None

    def get_orderbook_strength(self, code: str) -> Optional[float]:
        base = normalize_base_url(API_BASE_URL)
        url = f"{base}/uapi/domestic-stock/v1/quotations/inquire-asking-price"
        self._limiter.wait("orderbook")
        for tr in _pick_tr(self.env, "ORDERBOOK"):
            headers = self._headers(tr)
            c = code.strip()
            params = {"fid_cond_mrkt_div_code": "J", "fid_input_iscd": c}
            try:
                # [CHG] 안전요청 사용
                resp = self._safe_request("GET", url, headers=headers, params=params, timeout=(3.0, 5.0))
                data = resp.json()
            except Exception:
                continue
            if resp.status_code == 200 and data.get("rt_cd") == "0" and data.get("output"):
                out = data["output"]
                bid = sum(float(out.get(f"bidp_rsqn{i}") or 0) for i in range(1, 6))
                ask = sum(float(out.get(f"askp_rsqn{i}") or 0) for i in range(1, 6))
                if (bid + ask) > 0:
                    return 100.0 * bid / max(1.0, ask)
        return None

    # === 일봉 ===
    def get_daily_candles(self, code: str, count: int = 30) -> List[Dict[str, Any]]:
        """
        KIS 일봉 조회 (FHKST03010100)
        - 날짜 파라미터(fid_input_date_1, fid_input_date_2) 필수
        - 시장코드 J 고정
        - 종목코드 'A' 접두사 제거(6자리)
        - 0개 → DataEmptyError, 21개 미만 → DataShortError, 네트워크/게이트웨이 → NetTemporaryError
        """
        # ====================================================================
        # [DIAG 방화벽] DIAG 모드에서는 KIS 일봉 API 호출 즉시 차단
        # ====================================================================
        from trader.config import is_diag_mode
        if is_diag_mode():
            logger.error(
                "[KIS][DIAG_BLOCKED] get_daily_candles() called in DIAG mode - symbol=%s count=%s",
                code, count
            )
            raise RuntimeError(
                f"[DIAG_MODE_VIOLATION] KIS daily candles API is forbidden in DIAG mode (symbol={code}). "
                "Use DB or FDR providers only."
            )
        
        # ---- (A) .env 점검: DAILY_CAPITAL 미설정 경고 (함수 최초 1회만) ----
        try:
            global _DAILY_CAP_WARNED
            if not _DAILY_CAP_WARNED:
                if os.getenv("DAILY_CAPITAL") in (None, ""):
                    if (os.getenv("PB1_CAPITAL_MODE") or "CASH").strip().upper() == "CASH":
                        logger.info("[CAPITAL][INFO] DAILY_CAPITAL unused because CAPITAL_MODE=CASH")
                    else:
                        logger.warning(
                            "[ENV] DAILY_CAPITAL 미설정 -> settings/trader.config 기본값(%s) 사용", f"{DEFAULT_DAILY_CAPITAL:,}"
                        )
                _DAILY_CAP_WARNED = True
        except Exception:
            pass

        # ---- (1) 파라미터 구성 ----
        market_code = "J"                         # 시장코드: J 고정
        iscd = code.strip().lstrip("A")          # 종목코드: 'A' 제거(6자리)
        market = MARKET_MAP.get(iscd, "KOSPI")   # 시장 결정

        # 기간: 충분히 넉넉하게(휴장/결측 대비)
        kst = pytz.timezone("Asia/Seoul")
        now_kst = datetime.now(kst)
        to_ymd = now_kst.strftime("%Y%m%d")
        back_days = max(200, count * 4 + 100)
        from_ymd = (now_kst - timedelta(days=back_days)).strftime("%Y%m%d")

        # ---- (2) DB 캐시 조회 ----
        try:
            engine = make_engine()
            with engine.connect() as conn:
                result = conn.execute(
                    sa.select(PRICE_DAILY).where(
                        PRICE_DAILY.c.market == market,
                        PRICE_DAILY.c.code == iscd,
                        PRICE_DAILY.c.date >= from_ymd,
                        PRICE_DAILY.c.date <= to_ymd
                    ).order_by(PRICE_DAILY.c.date)
                )
                db_rows = result.fetchall()
                if len(db_rows) >= count:
                    cached_data = [
                        {
                            "date": row.date.strftime("%Y%m%d"),
                            "open": float(row.open) if row.open else None,
                            "high": float(row.high) if row.high else None,
                            "low": float(row.low) if row.low else None,
                            "close": float(row.close) if row.close else None,
                            "volume": float(row.volume) if row.volume else None,
                        }
                        for row in db_rows
                    ]
                    logger.debug("[DAILY_DB_CACHE_HIT] %s count=%d", iscd, len(cached_data))
                    return cached_data[-count:]
        except Exception as e:
            logger.debug("[DAILY_DB_CACHE_SKIP] %s err=%s", iscd, e)

        # ---- (3) 런타임 캐시 조회 ----
        cache_key = (iscd, from_ymd, to_ymd, "D", "0")
        cached_data, cached_ts = self._daily_chart_cache.get(cache_key, (None, 0))
        if cached_data and (time.time() - cached_ts) < self._daily_chart_ttl:
            logger.debug("[DAILY_CACHE_HIT] %s", iscd)
            return cached_data[-count:] if len(cached_data) > count else cached_data

        # ---- (4) 게이트 확인 및 스로틀링 ----
        gate = get_kis_gate()
        if not gate.allow("inquire-daily"):
            logger.warning("[DAILY_GATE_BLOCKED] %s", iscd)
            raise NetTemporaryError(f"GATE_BLOCKED {iscd}")
        
        # 최소 간격 보장 (스로틀링)
        sleep_time = gate.wait_if_needed("inquire-daily")
        if sleep_time > 0:
            time.sleep(sleep_time)

        url = f"{API_BASE_URL}/uapi/domestic-stock/v1/quotations/inquire-daily-itemchartprice"
        self._limiter.wait("daily")

        last_err = None
        last_cause = "unknown"
        last_msg_cd = None
        last_msg1 = None

        for tr in _pick_tr(self.env, "DAILY_CHART"):   # TR 후보를 순차적으로 시도
            headers = self._headers(tr)
            headers.setdefault("accept", "*/*")
            headers.setdefault("tr_cont", "N")
            headers.setdefault("Connection", "keep-alive")

            params = {
                "fid_cond_mrkt_div_code": market_code,  # 반드시 'J'
                "fid_input_iscd": iscd,                 # 'A' 없이 6자리
                "fid_input_date_1": from_ymd,           # 시작일(YYYYMMDD)
                "fid_input_date_2": to_ymd,             # 종료일(YYYYMMDD)
                "fid_org_adj_prc": "0",
                "fid_period_div_code": "D",
            }

            try:
                # [CHG] 안전요청 사용 (재시도는 _safe_request에서)
                resp = self._safe_request(
                    "GET", url, headers=headers, params=params, timeout=(3.0, 7.0)
                )
                resp.raise_for_status()
                data = resp.json()
                logger.debug("[DAILY_RAW_JSON] %s TR=%s → %s", iscd, tr, data)
            except KisTemporaryError as e:
                last_err = e
                msg = str(e).lower()
                if "timeout" in msg:
                    last_cause = "timeout"
                elif "connection" in msg:
                    last_cause = "connection_error"
                else:
                    last_cause = "temporary_error"
                logger.warning("[DAILY_TEMP_FAIL] %s TR=%s err=%s", iscd, tr, e)
                continue
            except Exception as e:
                last_err = e
                msg = str(e).lower()
                if "json" in msg:
                    last_cause = "json_decode_fail"
                else:
                    last_cause = "request_exception"
                logger.warning("[DAILY_FAIL] %s TR=%s err=%s", iscd, tr, e)
                continue

            if resp.status_code != 200:
                last_cause = f"http_status_{resp.status_code}"
                last_err = RuntimeError(f"http status {resp.status_code}")
                logger.warning("[KIS][DAILY][FAIL] symbol=%s cause=%s", iscd, last_cause)
                continue

            if not isinstance(data, dict):
                last_cause = "empty_body"
                last_err = RuntimeError("empty body")
                logger.warning("[KIS][DAILY][FAIL] symbol=%s cause=%s", iscd, last_cause)
                continue

            rt_cd = data.get("rt_cd")
            last_msg_cd = data.get("msg_cd")
            last_msg1 = data.get("msg1")
            if rt_cd is not None and str(rt_cd) != "0":
                last_cause = "rt_cd_nonzero"
                last_err = RuntimeError(f"rt_cd_nonzero:{rt_cd}")
                logger.warning(
                    "[KIS][DAILY][FAIL] symbol=%s cause=rt_cd_nonzero msg_cd=%s msg1=%s",
                    iscd,
                    last_msg_cd,
                    last_msg1,
                )
                continue

            arr = data.get("output2") or data.get("output1") or data.get("output")
            if arr is None:
                last_cause = "missing_output_field"
                last_err = RuntimeError("missing output field")
                logger.warning("[KIS][DAILY][FAIL] symbol=%s cause=%s", iscd, last_cause)
                continue

            rows: List[Dict[str, Any]] = []
            for r in arr:
                try:
                    d = r.get("stck_bsop_date")
                    o = r.get("stck_oprc")
                    h = r.get("stck_hgpr")
                    l = r.get("stck_lwpr")
                    c = r.get("stck_clpr")
                    v = r.get("acml_vol") or r.get("stck_vol") or r.get("stck_trqu")
                    vol_val = float(v) if v is not None else None
                    val_val = float(r.get("stck_trqu")) if r.get("stck_trqu") else None
                    if d and o is not None and h is not None and l is not None and c is not None:
                        rows.append({
                            "date": d,
                            "open": float(o),
                            "high": float(h),
                            "low": float(l),
                            "close": float(c),
                            "volume": vol_val,
                            "value": val_val,
                        })
                except Exception as e:
                    logger.debug("[DAILY_ROW_SKIP] %s rec=%s err=%s", iscd, r, e)

            rows.sort(key=lambda x: x["date"])

            if len(rows) == 0:
                last_cause = "empty_body"
                last_err = DataEmptyError(f"A{iscd} 0 candles")
                logger.warning("[KIS][DAILY][FAIL] symbol=%s cause=%s", iscd, last_cause)
                continue
            if len(rows) < 21:
                last_cause = "insufficient_rows"
                last_err = DataShortError(f"A{iscd} {len(rows)} candles (<21)")
                logger.warning("[KIS][DAILY][FAIL] symbol=%s cause=%s", iscd, last_cause)
                continue

            # ---- (4) DB upsert ----
            try:
                engine = make_engine()
                with engine.connect() as conn:
                    for row in rows:
                        conn.execute(
                            sa.insert(PRICE_DAILY).values(
                                market=market,
                                code=iscd,
                                date=row["date"],
                                open=row["open"],
                                high=row["high"],
                                low=row["low"],
                                close=row["close"],
                                volume=row["volume"],
                                value=row["value"],
                                source="KIS"
                            ).on_conflict_do_update(
                                index_elements=["market", "code", "date"],
                                set_={
                                    "open": sa.text("EXCLUDED.open"),
                                    "high": sa.text("EXCLUDED.high"),
                                    "low": sa.text("EXCLUDED.low"),
                                    "close": sa.text("EXCLUDED.close"),
                                    "volume": sa.text("EXCLUDED.volume"),
                                    "value": sa.text("EXCLUDED.value"),
                                    "source": sa.text("EXCLUDED.source"),
                                }
                            )
                        )
                    conn.commit()
                    logger.debug("[DAILY_DB_UPSERT] %s rows=%d", iscd, len(rows))
            except Exception as e:
                logger.debug("[DAILY_DB_UPSERT_SKIP] %s err=%s", iscd, e)

            # Cache the full result
            self._daily_chart_cache[cache_key] = (rows, time.time())

            need = max(count, 21)
            return rows[-need:][-count:]

        if last_err:
            logger.warning(
                "[KIS][DAILY][FAIL] symbol=%s cause=%s msg_cd=%s msg1=%s err=%s",
                iscd,
                last_cause,
                last_msg_cd,
                last_msg1,
                last_err,
            )
        raise NetTemporaryError(f"DAILY_FAIL:{last_cause}")

    def inquire_investor(self, code: str, market: str = "KOSDAQ") -> dict:
        """주체수급 조회(inquire-investor) — 실패 시에도 예외를 던지지 않는다."""
        iscd = code.strip().lstrip("A")
        # FID_COND_MRKT_DIV_CODE는 시장(KOSPI/KOSDAQ) 코드가 아니라 상품군 코드(J=주식/ETF/ETN, W=ELW 등)로
        # 쓰이는 사례가 많다. 주식/ETF/ETN 기본값 "J"를 사용하고, 매핑에 W가 명시된 경우에만 W로 전송한다.
        mapped = MARKET_MAP.get(iscd)
        market_code = mapped if mapped in ("J", "W") else "J"
        url = f"{API_BASE_URL}/uapi/domestic-stock/v1/quotations/inquire-investor"
        headers = self._headers("FHKST01010900")
        params = {"FID_COND_MRKT_DIV_CODE": market_code, "FID_INPUT_ISCD": iscd}

        def _safe_num(val: Any) -> int:
            try:
                if val is None:
                    return 0
                if isinstance(val, (int, float)):
                    return int(val)
                return int(str(val).replace(",", ""))
            except Exception:
                return 0

        if os.getenv("KR_INVESTOR_FLOW_ENABLED", "1") not in {"1", "true", "TRUE", "yes", "on"}:
            return {"ok": False, "error": "disabled", "inv": None, "flow_missing": 1, "flow_score_imputed": 1}
        attempts = max(1, int(os.getenv("KR_INVESTOR_FLOW_MAX_RETRIES", "1")) + 1)
        read_timeout = min(float(os.getenv("KR_INVESTOR_FLOW_HTTP_TIMEOUT_SEC", str(SUBJECT_FLOW_TIMEOUT_SEC))), 1.5)
        timeout = (read_timeout, read_timeout)
        stage_started = time.monotonic()
        stage_timeout = float(os.getenv("KR_INVESTOR_FLOW_STAGE_TIMEOUT_SEC", "30"))

        for attempt in range(1, attempts + 1):
            if time.monotonic() - stage_started > stage_timeout:
                logger.warning("[KR_FLOW][STAGE_TIMEOUT] elapsed=%.1f action=stop_flow_enrichment_continue_core", time.monotonic() - stage_started)
                return {"ok": False, "error": "kis_investor_timeout", "inv": None, "flow_missing": 1, "flow_score_imputed": 1, "foreign_20_ratio": 0.0, "inst_20_ratio": 0.0}
            try:
                self._limiter.wait("investor")
                resp = self._safe_request(
                    "get",
                    url,
                    headers=headers,
                    params=params,
                    timeout=timeout,
                )
                data = resp.json()
                if (
                    str(data.get("msg_cd") or "").strip() == "EGW00201"
                    and "초당" in str(data.get("msg1") or "")
                ):
                    logger.warning(
                        "[KR_FLOW][KIS_INVESTOR][RATE_LIMIT_FAIL_SOFT] code=%s action=impute_and_continue",
                        data.get("msg_cd"),
                    )
                    return {"ok": False, "error": "kis_investor_rate_limit", "msg_cd": data.get("msg_cd"), "msg1": data.get("msg1"), "inv": None, "flow_data_available": 0, "flow_missing": 1, "flow_fail_reason": "kis_investor_rate_limit", "flow_score_imputed": 1, "foreign_20_ratio": 0.0, "inst_20_ratio": 0.0}
                output = data.get("output") or data.get("OutBlock_1") or data.get("outblock")
                if isinstance(output, list):
                    output = output[0] if output else {}
                if not isinstance(output, dict):
                    raise ValueError(f"unexpected output type: {type(output)}")
                if not output:
                    raise ValueError(f"empty output: {data}")

                inv = {
                    "prsn_ntby_tr_pbmn": _safe_num(output.get("prsn_ntby_tr_pbmn")),
                    "frgn_ntby_tr_pbmn": _safe_num(output.get("frgn_ntby_tr_pbmn")),
                    "orgn_ntby_tr_pbmn": _safe_num(output.get("orgn_ntby_tr_pbmn")),
                }
                for key in ("prsn_ntby_qty", "frgn_ntby_qty", "orgn_ntby_qty"):
                    if key in output:
                        inv[key] = _safe_num(output.get(key))
                return {"ok": True, "inv": inv}
            except Exception as e:
                err_text = str(e)
                err_type = (
                    "RATE_LIMIT_EGW00201"
                    if "EGW00201" in err_text or "초당 거래건수" in err_text
                    else "HTTP500" if "500" in err_text
                    else "TIMEOUT" if "timeout" in err_text.lower() or "ReadTimeout" in err_text
                    else type(e).__name__
                )
                logger.warning("[KR_FLOW][KIS_INVESTOR][FAIL_SOFT] code=%s err_type=%s action=impute_and_continue", iscd, err_type)
                if attempt >= attempts or os.getenv("KR_INVESTOR_FLOW_FAIL_SOFT", "1") == "1":
                    reason = (
                        "kis_investor_rate_limit" if err_type == "RATE_LIMIT_EGW00201"
                        else "kis_investor_http_500" if err_type == "HTTP500"
                        else "kis_investor_timeout" if err_type == "TIMEOUT"
                        else err_type
                    )
                    return {"ok": False, "error": reason, "inv": None, "flow_data_available": 0, "flow_missing": 1, "flow_fail_reason": reason, "flow_score_imputed": 1, "foreign_20_ratio": 0.0, "inst_20_ratio": 0.0}
                time.sleep(min(0.2 * (2 ** (attempt - 1)), 0.5))

    def get_price_snapshot(self, code: str, market: str = "J") -> dict:
        """
        Single source of truth for inquire-price.
        - rate limited
        - ttl cached
        - inflight dedup
        - circuit breaker on EGW002
        Returns dict with keys: ask, bid, prpr, last, raw (may be empty on error).
        """
        key = (market, code)

        # WebSocket is independent of the REST circuit. A prior EGW002 on this
        # symbol must not hide a newly-arrived fresh streaming quote.
        ws_service = get_kis_ws_price_service()
        from trader.marketdata import kr_ws_shared

        max_age_sec = _env_float("KIS_WS_FRESH_MAX_AGE_SEC_KR", 5.0)
        shared_owner = False
        ws_quote = None
        if (kr_ws_shared.enabled() and getattr(self, "env", None) == "practice"
                and str(market).upper() == "J"):
            ws_quote = ws_service.get_fresh_quote("KR", code, max_age_sec=max_age_sec)
            if ws_quote is None:
                # One bounded IPC read within the caller's existing tick
                # budget. An IPC miss is not a valid price or order permit.
                remaining = kr_tick_remaining_sec()
                if remaining > 0.02:
                    shared_owner, ws_quote = kr_ws_shared.read_owner_quote(
                        ws_service, code, max_age_sec=max_age_sec,
                        timeout_sec=min(0.12, remaining - 0.01),
                        required_fields=("last",),
                    )
                    if ws_quote:
                        logger.info("[KR_WS_SHARED][HIT] code=%s age_sec=%.3f generation=%s owner_pid=%s",
                                    code, ws_quote["age_sec"], ws_quote["shared_generation"],
                                    ws_quote["shared_owner_pid"])
        if not ws_quote and not shared_owner:
            ws_service.subscribe_kr(code)
            ws_quote = ws_service.get_fresh_quote("KR", code, max_age_sec=max_age_sec)
        if ws_quote:
            logger.debug(
                "[KIS_WS][SNAPSHOT_HIT] code=%s age_sec=%.3f",
                code, float(ws_quote.get("age_sec") or 0.0),
            )
            return ws_quote

        # 1) symbol-scoped REST circuit: one bad symbol must not black out all
        # KR candidates.
        if _price_cache.is_circuit_open(code):
            logger.warning(
                "[PRICE][CIRCUIT_OPEN] skip inquire-price key=%s until=%.0f scope=symbol",
                key, _price_cache.circuit_until_for(code),
            )
            cached = _price_cache.get_cached(key)
            return cached or {}

        # 2) ttl cache
        cached = _price_cache.get_cached(key)
        if cached is not None:
            _price_cache.record_cache_hit()
            logger.info("[KIS][PRICE_CACHE][HIT] code=%s market=%s ttl=%ss", code, market, _PRICE_TTL_SEC)
            return cached
        _price_cache.record_cache_miss()
        logger.info("[KIS][PRICE_CACHE][MISS] code=%s market=%s", code, market)

        # 3) inflight dedup
        ev = _price_cache.begin_inflight(key)
        if ev is not None:
            data = _price_cache.wait_inflight(key, ev)
            if data:
                logger.info("[PRICE][INFLIGHT_JOIN] code=%s", code)
            return data

        # leader does the call
        try:
            def fetch_native_or_ws():
                # 4) global rate limit
                sleep_s = _price_rl.acquire()
                if sleep_s > 0:
                    _price_cache.record_retry_wait()
                    logger.debug("[PRICE][RATE_WAIT] code=%s sleep=%.2fs", code, sleep_s)
                    if not _kr_sleep_with_budget(sleep_s):
                        return {}
                if _PRICE_JITTER_MAX_SEC > 0:
                    if not _kr_sleep_with_budget(random.uniform(0.0, _PRICE_JITTER_MAX_SEC)):
                        return {}

                # 5) Canonical KR six-digit quotes must never fan out to the
                # generic legacy U-market / A-prefixed alternatives. The latter
                # generated OPSQ2001 invalid market-code replies during native
                # minute observation, wasting the shared KIS API budget.
                domestic_code = str(code or "").strip().removeprefix("A")
                canonical_kr = (
                    str(market or "").upper() == "J"
                    and len(domestic_code) == 6 and domestic_code.isdigit()
                )
                return self.get_price_quote(
                    domestic_code if canonical_kr else code,
                    diag_mode=False, attempts=2,
                    retry_cap=2 if canonical_kr else None,
                )

            from trader.marketdata import kr_rest_shared
            domestic_code = str(code or "").strip().removeprefix("A")
            canonical_kr = (
                str(market or "").upper() == "J"
                and len(domestic_code) == 6 and domestic_code.isdigit()
            )
            if (canonical_kr and domestic_code != "122630"
                    and kr_rest_shared.enabled(getattr(self, "env", None))):
                remaining = kr_tick_remaining_sec(getattr(self, "_kr_stage_deadline", None))
                observer = os.getenv("KR_PB1_OBSERVER_ONLY") == "1"
                shared_status, data = kr_rest_shared.read_or_fetch(
                    appkey=str(APP_KEY or ""), code=domestic_code,
                    fetch=fetch_native_or_ws,
                    max_join_sec=max(0.0, min(0.15, remaining - 0.05)),
                    defer_on_busy=observer,
                )
                logger.info("[KR_REST_SHARED][PRICE] code=%s status=%s observer=%s",
                            domestic_code, shared_status, int(observer))
                if shared_status in {"BUSY", "UNAVAILABLE"}:
                    # Collector defers; never prevent a protective exit from
                    # obtaining a quote just because a collector owns a read.
                    if observer:
                        return {}
                    data = fetch_native_or_ws()
            else:
                data = fetch_native_or_ws()

            # 6) EGW002 guard (초당 제한)
            msg_cd = str(data.get("msg_cd", ""))
            rt_cd = str(data.get("rt_cd", ""))
            msg1 = str(data.get("msg1", ""))

            if _is_egw002_error(data, msg_cd):
                logger.warning(
                    "[KIS][EGW002][BACKOFF] endpoint=inquire-price code=%s msg_cd=%s msg1=%s attempt=1",
                    code, msg_cd, msg1[:80],
                )
                _price_cache.open_circuit(code=code, rate_limited=True)
                _egw002_backoff_sleep(attempt=1)
            elif rt_cd != "0" and msg_cd.startswith("EGW002"):
                logger.warning("[PRICE][RATE_LIMITED] code=%s msg_cd=%s -> open circuit %ss", code, msg_cd, _PRICE_CIRCUIT_SEC)
                _price_cache.open_circuit(code=code, rate_limited=True)
            elif "초당 거래건수" in msg1:
                logger.warning("[PRICE][RATE_LIMITED] code=%s msg1=%s -> open circuit %ss", code, msg1, _PRICE_CIRCUIT_SEC)
                _price_cache.open_circuit(code=code, rate_limited=True)

            # Never negative-cache an empty quote. A transient miss must be able
            # to recover on the next tick or via the WebSocket cache.
            if data:
                _price_cache.set_cached(key, data)
            return data or {}

        except Exception as exc:
            logger.warning("[PRICE][EXCEPTION] code=%s err=%s", code, repr(exc))
            return {}

        finally:
            _price_cache.finish_inflight(key, _price_cache.get_cached(key) or {})


    # === ATR ===
    def get_atr(self, code: str, window: int = 14) -> Optional[float]:
        try:
            candles = self.get_daily_candles(code, count=window + 2)
            if len(candles) < window + 1:
                return None
            trs: List[float] = []
            for i in range(1, len(candles)):
                h = candles[i]["high"]
                l = candles[i]["low"]
                c_prev = candles[i - 1]["close"]
                tr = max(h - l, abs(h - c_prev), abs(l - c_prev))
                trs.append(tr)
            if not trs:
                return None
            return sum(trs[-window:]) / float(window)
        except Exception as e:
            logger.warning(f"[ATR] 계산 실패 code={code}: {e}")
            return None

    def fetch_daily_ohlcv(self, symbol: str, days: int = 30, **kwargs):
        """Backward-compatible alias for legacy callers expecting DataFrame OHLCV."""
        candles = self.get_daily_candles(symbol, count=days)
        try:
            import pandas as pd
            if not candles:
                return pd.DataFrame(columns=["date", "open", "high", "low", "close", "volume"])
            return pd.DataFrame(candles)
        except Exception:
            return candles

    def get_intraday_candles_today(self, code: str, start_hhmm: str = "090000", *, attempts: int = 3) -> List[Dict[str, Any]]:
        """KIS 주식당일분봉조회 (FHKST03010200 / inquire-time-itemchartprice)
        - FID_COND_MRKT_DIV_CODE: 'J'
        - FID_INPUT_ISCD: 6자리 종목코드('A' 제거)
        - FID_INPUT_HOUR_1: 시작 시간(HHMMSS), 예: '090000'
        - FID_PW_DATA_INCU_YN: 'Y'
        - FID_ETC_CLS_CODE: ''
        """
        market_code = "J"
        iscd = code.strip().lstrip("A")

        url = f"{API_BASE_URL}/uapi/domestic-stock/v1/quotations/inquire-time-itemchartprice"
        self._limiter.wait("intraday")

        last_err = None

        for tr in _pick_tr(self.env, "INTRADAY_CHART"):
            headers = self._headers(tr)
            headers.setdefault("accept", "*/*")
            headers.setdefault("tr_cont", "N")
            headers.setdefault("Connection", "keep-alive")

            params = {
                "fid_cond_mrkt_div_code": market_code,
                "fid_input_iscd": iscd,
                "fid_input_hour_1": start_hhmm,
                "fid_pw_data_incu_yn": "Y",
                "fid_etc_cls_code": "",
            }

            # The read-only priority observer may opt into one bounded
            # attempt; all existing KIS callers keep the original default
            # three-attempt contract.
            native_max_attempts = max(1, min(3, int(attempts)))
            for attempt in range(1, native_max_attempts + 1):
                try:
                    resp = self._safe_request(
                        "GET", url, headers=headers, params=params, timeout=(3.0, 7.0)
                    )
                    resp.raise_for_status()
                    data = resp.json()
                    logger.debug("[INTRADAY_RAW_JSON] %s TR=%s attempt=%d → %s", iscd, tr, attempt, data)
                except requests.exceptions.SSLError as e:
                    last_err = e
                    logger.warning("[NET:SSL_ERROR] INTRADAY %s attempt=%s %s", iscd, attempt, e)
                    if attempt < native_max_attempts:
                        time.sleep(0.4 * attempt)
                    continue
                except requests.exceptions.RequestException as e:
                    last_err = e
                    logger.warning("[NET:REQ_ERROR] INTRADAY %s attempt=%s %s", iscd, attempt, e)
                    if attempt < native_max_attempts:
                        time.sleep(0.4 * attempt)
                    continue
                except ValueError as e:
                    last_err = e
                    logger.warning("[NET:JSON_DECODE] INTRADAY %s attempt=%s %s", iscd, attempt, e)
                    if attempt < native_max_attempts:
                        time.sleep(0.35 + random.uniform(0, 0.15))
                    continue
                except Exception as e:
                    last_err = e
                    logger.warning("[NET:UNEXPECTED] INTRADAY %s attempt=%s %s", iscd, attempt, e)
                    if attempt < native_max_attempts:
                        time.sleep(0.4 * attempt)
                    continue

                if "초당 거래건수" in str(data.get("msg1") or ""):
                    # Final rejection never sleeps. Next cycle or
                    # account-wide throttle may retry without blocking an
                    # unrelated broker-protective SELL.
                    if attempt < native_max_attempts:
                        time.sleep(0.35 + random.uniform(0, 0.15))
                    continue

                arr = data.get("output2") or []
                # HTTP 200 is not broker attestation when KIS rt_cd is
                # nonzero or absent. Do not mint a trusted response receipt
                # or release a source conflict from an error-body payload.
                if (resp.status_code == 200
                        and str(data.get("rt_cd") or "") == "0"
                        and isinstance(arr, list) and arr):
                    # A fresh ID is minted only at this successful KIS HTTP
                    # response boundary (never from cached candle contents).
                    # It permits conflict recovery to require three DISTINCT
                    # network observations rather than three reuses of one
                    # in-memory/native-format response.
                    native_http_observation_id = str(
                        getattr(resp, "_nullim_http_request_id", "") or ""
                    )
                    if not native_http_observation_id:
                        logger.warning(
                            "[KR][NATIVE_MINUTE][HTTP_SOURCE_UNVERIFIED] code=%s "
                            "action=DO_NOT_COUNT_AS_INDEPENDENT_CONFLICT_CONFIRMATION",
                            iscd,
                        )
                    rows: List[Dict[str, Any]] = []
                    for r in arr:
                        try:
                            hhmmss = r.get("stck_cntg_hour")
                            price = r.get("stck_prpr")
                            vol = r.get("cntg_vol")
                            if hhmmss and price is not None and vol is not None:
                                candle = {
                                    "time": str(hhmmss),
                                    "price": float(price),
                                    "volume": float(vol),
                                    "_kis_http_observation_id": native_http_observation_id,
                                }
                                # Preserve actual minute OHLCV when the native
                                # KIS payload supplies them. Never synthesize
                                # open/high/low from the minute-close price.
                                # The timing gate checks all four fields and
                                # exchange-date provenance before granting READY.
                                bar_day = r.get("stck_bsop_date")
                                if bar_day:
                                    candle["date"] = str(bar_day)
                                try:
                                    o = float(r["stck_oprc"])
                                    h = float(r["stck_hgpr"])
                                    l = float(r["stck_lwpr"])
                                    c = float(price)
                                    if all(math.isfinite(x) and x > 0 for x in (o, h, l, c)) and l <= o <= h and l <= c <= h:
                                        candle.update(open=o, high=h, low=l, close=c)
                                except (KeyError, TypeError, ValueError):
                                    pass  # unknown OHLC -> fail closed downstream
                                rows.append(candle)
                        except Exception as e:
                            logger.debug("[INTRADAY_ROW_SKIP] %s rec=%s err=%s", iscd, r, e)

                    rows.sort(key=lambda x: x["time"])
                    if len(rows) == 0:
                        raise DataEmptyError(f"A{iscd} 0 intraday candles")
                    return rows

                last_err = RuntimeError(
                    f"BAD_RESP rt_cd={data.get('rt_cd')} msg={data.get('msg1')}"
                )
                logger.warning("[INTRADAY_BAD_RESP] %s %s", iscd, data)
                if attempt < native_max_attempts:
                    time.sleep(0.4 + random.uniform(0, 0.2))

        if last_err:
            raise last_err
        raise RuntimeError(f"INTRADAY_FAIL A{iscd}")

    def get_vwap_today(self, code: str, start_hhmm: str = "090000") -> float | None:
        """당일 분봉 기준 체결 가격/거래량으로 단순 VWAP 계산."""
        try:
            candles = self.get_intraday_candles_today(code, start_hhmm=start_hhmm)
        except DataEmptyError:
            return None
        except Exception as e:
            logger.warning("[VWAP_FAIL] %s %s", code, e)
            return None

        total_vol = 0.0
        total_tr = 0.0
        for c in candles:
            try:
                v = float(c.get("volume") or 0.0)
                p = float(c.get("price") or 0.0)
            except Exception:
                continue
            if v <= 0 or p <= 0:
                continue
            total_vol += v
            total_tr += v * p

        if total_vol <= 0:
            return None
        return total_tr / total_vol

    def is_market_open(self) -> bool:
        kst = pytz.timezone("Asia/Seoul")
        now = datetime.now(kst)
        if now.weekday() >= 5:
            return False
        open_time = now.replace(hour=9, minute=0, second=0, microsecond=0)
        close_time = now.replace(hour=15, minute=20, second=0, microsecond=0)
        return open_time <= now <= close_time

    # ===== Diagnostics-safe fetchers =====
    def safe_get_daily_candles(self, code: str, count: int = 60) -> List[Dict[str, Any]]:
        try:
            return self.get_daily_candles(code, count=count)
        except Exception as e:
            logger.warning("[DIAG][FETCH] symbol=%s kind=%s error=%s", code, "daily", str(e))
            return []

    def safe_get_intraday_bars(self, code: str, interval: str = "1m") -> List[Dict[str, Any]]:
        try:
            # interval currently unused; KIS only supports 1m intraday endpoint here
            return self.get_intraday_candles_today(code)
        except Exception as e:
            logger.warning("[DIAG][FETCH] symbol=%s kind=%s error=%s", code, "intraday", str(e))
            return []

    def safe_get_prev_close(self, code: str) -> Optional[float]:
        try:
            candles = self.get_daily_candles(code, count=2)
            if candles:
                return float(candles[-1].get("close") or 0.0)
        except Exception as e:
            logger.warning("[DIAG][FETCH] symbol=%s kind=%s error=%s", code, "prev_close", str(e))
        return None

    def safe_compute_vwap(self, intraday_bars: List[Dict[str, Any]]) -> Optional[float]:
        total_vol = 0.0
        total_tr = 0.0
        for bar in intraday_bars or []:
            try:
                vol = float(bar.get("volume") or bar.get("cntg_vol") or 0.0)
                price = float(bar.get("price") or bar.get("stck_prpr") or 0.0)
            except Exception:
                continue
            if vol <= 0 or price <= 0:
                continue
            total_vol += vol
            total_tr += vol * price
        if total_vol <= 0:
            return None
        return total_tr / total_vol

    # ===== 보조 시세/지수/스냅샷 =====
    def get_close_price(self, code: str) -> Optional[float]:
        """최근 일봉 종가(전일 또는 당일 종가) → 실패 시 현재가 폴백."""
        try:
            candles = self.get_daily_candles(code, count=30)
            if candles:
                return float(candles[-1]["close"])
        except Exception as e:
            logger.warning(f"[get_close_price] fail {code}: {e}")
        try:
            return float(self.get_last_price(code))
        except Exception:
            return None

    def get_prev_close(self, code: str) -> Optional[float]:
        """전일 종가."""
        try:
            candles = self.get_daily_candles(code, count=30)
            if len(candles) >= 2:
                return float(candles[-2]["close"])
        except Exception as e:
            logger.warning(f"[get_prev_close] fail {code}: {e}")
        return None

    def get_quote_snapshot(self, code: str) -> Dict[str, Any]:
        """
        간이 스냅샷: 현재가 및 최우선 호가를 묶어서 제공.
        반환 예: {'tp': 12345.0, 'ap': 12350.0, 'bp': 12340.0, 'close': 12345.0}
        ✅ 내부적으로 get_price_snapshot을 사용하여 중복 호출 방지
        """
        out: Dict[str, Any] = {}
        try:
            # ✅ 단일 스냅샷 조회
            snapshot = self.get_price_snapshot(code, market="J")
            tp = snapshot.get("last") or snapshot.get("prpr") or snapshot.get("stck_prpr")
            ap = snapshot.get("ask") or snapshot.get("askp1") or snapshot.get("askp")
            bp = snapshot.get("bid") or snapshot.get("bidp1") or snapshot.get("bidp")
            
            out["tp"] = float(tp) if tp else None
            out["ap"] = float(ap) if ap else None
            out["bp"] = float(bp) if bp else None
            out["close"] = out.get("tp")
        except Exception as exc:
            logger.warning("[QUOTE_SNAPSHOT][FAIL] code=%s err=%s", code, repr(exc))
            out["tp"], out["ap"], out["bp"], out["close"] = None, None, None, None
        return out

    def get_best_ask(self, code: str) -> Optional[float]:
        """최우선 매도호가(askp1)."""
        # [NEW] 쿨다운 캐시 체크
        now = time.time()
        if code in self.askbid_unavailable_cache:
            until = self.askbid_unavailable_cache[code]
            if now < until:
                remaining_sec = int(until - now)
                logger.info("[ASKBID][SKIP] code=%s remaining_sec=%d", code, remaining_sec)
                # Fallback to current price
                quote = self.get_price_quote(code, diag_mode=True)
                if quote and quote.get("last"):
                    prpr = quote["last"]
                    tick_size = self._get_tick_size(prpr)
                    pseudo_ask = prpr + tick_size
                    return pseudo_ask
                return None
            else:
                del self.askbid_unavailable_cache[code]

        start_time = time.time()
        base = normalize_base_url(API_BASE_URL)
        url = f"{base}/uapi/domestic-stock/v1/quotations/inquire-asking-price"
        self._limiter.wait("orderbook-best")
        resp_data = None
        for tr in _pick_tr(self.env, "ORDERBOOK"):
            headers = self._headers(tr)
            c = code.strip()
            params = {"fid_cond_mrkt_div_code": "J", "fid_input_iscd": c}
            try:
                # [CHG] 안전요청 사용
                resp = self._safe_request(
                    "GET", url, headers=headers, params=params, timeout=(3.0, 5.0)
                )
                data = resp.json()
                resp_data = data
            except Exception:
                continue
            if resp.status_code == 404:
                # [NEW] 404 영구 실패로 캐시 등록
                self.askbid_unavailable_cache[code] = time.time() + self.askbid_cooldown_sec
                logger.warning("[ASKBID][COOLDOWN] code=%s until=%s reason=404", code, datetime.fromtimestamp(self.askbid_unavailable_cache[code]).strftime('%Y-%m-%d %H:%M:%S'))
                quote = self.get_price_quote(code, diag_mode=True)
                if quote and quote.get("last"):
                    prpr = quote["last"]
                    tick_size = self._get_tick_size(prpr)
                    pseudo_ask = prpr + tick_size
                    logger.warning("[ASKBID][FALLBACK] code=%s prpr=%.0f tick_size=%d -> ask=%.0f", code, prpr, tick_size, pseudo_ask)
                    return pseudo_ask
                return None
            elif resp.status_code == 200 and data.get("rt_cd") == "0" and data.get("output"):
                elapsed_ms = (time.time() - start_time) * 1000
                self._log_kis_resp("ASKBID", code, params, data, elapsed_ms)
                try:
                    return float(data["output"].get("askp1"))
                except Exception:
                    return None
            # else continue
        elapsed_ms = (time.time() - start_time) * 1000
        self._log_kis_resp("ASKBID", code, params if 'params' in locals() else {}, resp_data, elapsed_ms)
        # [PATCH] Fallback to current price
        logger.warning("[ASKBID][FALLBACK] code=%s -> trying current price", code)
        quote = self.get_price_quote(code, diag_mode=True)
        if quote and quote.get("last"):
            prpr = quote["last"]
            tick_size = self._get_tick_size(prpr)
            pseudo_ask = prpr + tick_size
            logger.warning("[ASKBID][FALLBACK] code=%s prpr=%.0f tick_size=%d -> ask=%.0f", code, prpr, tick_size, pseudo_ask)
            return pseudo_ask
        return None

    def get_best_bid(self, code: str) -> Optional[float]:
        """최우선 매수호가(bidp1)."""
        # [NEW] 쿨다운 캐시 체크
        now = time.time()
        if code in self.askbid_unavailable_cache:
            until = self.askbid_unavailable_cache[code]
            if now < until:
                remaining_sec = int(until - now)
                logger.info("[ASKBID][SKIP] code=%s remaining_sec=%d", code, remaining_sec)
                # Fallback to current price
                quote = self.get_price_quote(code, diag_mode=True)
                if quote and quote.get("last"):
                    prpr = quote["last"]
                    pseudo_bid = prpr
                    return pseudo_bid
                return None
            else:
                del self.askbid_unavailable_cache[code]

        start_time = time.time()
        base = normalize_base_url(API_BASE_URL)
        url = f"{base}/uapi/domestic-stock/v1/quotations/inquire-asking-price"
        self._limiter.wait("orderbook-best")
        resp_data = None
        for tr in _pick_tr(self.env, "ORDERBOOK"):
            headers = self._headers(tr)
            c = code.strip()
            params = {"fid_cond_mrkt_div_code": "J", "fid_input_iscd": c}
            try:
                # [CHG] 안전요청 사용
                resp = self._safe_request(
                    "GET", url, headers=headers, params=params, timeout=(3.0, 5.0)
                )
                data = resp.json()
                resp_data = data
            except Exception:
                continue
            if resp.status_code == 404:
                # [NEW] 404 영구 실패로 캐시 등록
                self.askbid_unavailable_cache[code] = time.time() + self.askbid_cooldown_sec
                logger.warning("[ASKBID][COOLDOWN] code=%s until=%s reason=404", code, datetime.fromtimestamp(self.askbid_unavailable_cache[code]).strftime('%Y-%m-%d %H:%M:%S'))
                quote = self.get_price_quote(code, diag_mode=True)
                if quote and quote.get("last"):
                    prpr = quote["last"]
                    pseudo_bid = prpr
                    logger.warning("[ASKBID][FALLBACK] code=%s prpr=%.0f -> bid=%.0f", code, prpr, pseudo_bid)
                    return pseudo_bid
                return None
            elif resp.status_code == 200 and data.get("rt_cd") == "0" and data.get("output"):
                elapsed_ms = (time.time() - start_time) * 1000
                self._log_kis_resp("ASKBID", code, params, data, elapsed_ms)
                try:
                    return float(data["output"].get("bidp1"))
                except Exception:
                    return None
            # else continue
        elapsed_ms = (time.time() - start_time) * 1000
        self._log_kis_resp("ASKBID", code, params if 'params' in locals() else {}, resp_data, elapsed_ms)
        # [PATCH] Fallback to current price
        logger.warning("[ASKBID][FALLBACK] code=%s -> trying current price", code)
        quote = self.get_price_quote(code, diag_mode=True)
        if quote and quote.get("last"):
            prpr = quote["last"]
            pseudo_bid = prpr
            logger.warning("[ASKBID][FALLBACK] code=%s prpr=%.0f -> bid=%.0f", code, prpr, pseudo_bid)
            return pseudo_bid
        return None

    def get_index_quote(self, index_code: str) -> Dict[str, Optional[float]]:
        """(간이) 지수 스냅샷 placeholder."""
        return {"price": None, "prev_close": None, "vwap": None}

    # ----- 잔고/포지션 -----
    def _normalize_cash_value(self, x: Any) -> str:
        s = safe_strip(x)
        lower = s.lower()
        if lower in {"", "none", "null", "nan"}:
            return ""
        for ch in (",", " ", "_", "+"):
            s = s.replace(ch, "")
        return s

    def _cash_to_int(self, x: Any) -> int:
        try:
            normalized = self._normalize_cash_value(x)
            if normalized == "":
                return 0
            return safe_int(normalized)
        except Exception:
            return 0

    def _parse_cash_from_output2(self, out2: Any) -> tuple[int, dict]:
        """
        ✅ 예수금 파싱 규칙:
        1) ord_psbl_cash (주문가능현금)
        2) nrcvb_buy_amt (매수가능금액)
        3) dnca_tot_amt  (예수금 총액; 결제미수 포함 가능)
        """

        row = None
        if isinstance(out2, list) and out2:
            row = out2[0]
        elif isinstance(out2, dict):
            row = out2
        else:
            return 0, {"raw_fields": {}, "selected_key": None, "clamp_applied": False}

        raw_fields = {
            "ord_psbl_cash": row.get("ord_psbl_cash"),
            "ord_psbl_amt": row.get("ord_psbl_amt"),
            "nrcvb_buy_amt": row.get("nrcvb_buy_amt"),
            "dnca_tot_amt": row.get("dnca_tot_amt"),
        }
        selected_key = None
        cash = 0
        for key in ("ord_psbl_cash", "ord_psbl_amt", "nrcvb_buy_amt", "dnca_tot_amt"):
            if key in row:
                val = self._cash_to_int(row.get(key))
                if val > 0:
                    selected_key = key
                    cash = val
                    break
        
        # ✅ 파싱 실패 시 dnca_tot_amt로 fallback
        if cash <= 0 and "dnca_tot_amt" in row:
            dnca_val = self._cash_to_int(row.get("dnca_tot_amt"))
            if dnca_val > 0:
                logger.warning(
                    "[BALANCE][FALLBACK] ord_psbl_cash parsing failed -> using dnca_tot_amt=%s",
                    dnca_val
                )
                cash = dnca_val
                selected_key = "dnca_tot_amt_fallback"
        
        clamp_applied = False
        if cash <= 0 and selected_key is None and "dnca_tot_amt" in row:
            raw_dnca = str(row.get("dnca_tot_amt") or "")
            if raw_dnca.strip().startswith("-"):
                selected_key = "dnca_tot_amt"
                clamp_applied = True
        if cash < 0:
            cash = 0
            clamp_applied = True
        
        if cash == 0:
            logger.warning(
                "[BALANCE][PARSE_ZERO] all cash fields are zero or missing. raw_fields=%s",
                raw_fields
            )
        
        return cash, {"raw_fields": raw_fields, "selected_key": selected_key, "clamp_applied": clamp_applied}

    def _parse_cash_from_psbl_order(self, resp: Any) -> tuple[int, dict]:
        # ✅ 디버깅: 응늵 구조 로깅
        if isinstance(resp, dict):
            logger.info("[PSBL][RAW_KEYS] top_level_keys=%s", list(resp.keys()))
            if "output" in resp:
                logger.info("[PSBL][RAW_SAMPLE][output] %s", str(resp.get("output"))[:300])
            if "output1" in resp:
                logger.info("[PSBL][RAW_SAMPLE][output1] %s", str(resp.get("output1"))[:300])
            if "output2" in resp:
                logger.info("[PSBL][RAW_SAMPLE][output2] %s", str(resp.get("output2"))[:300])
        
        row = None
        if isinstance(resp, dict):
            if isinstance(resp.get("output"), dict):
                row = resp.get("output")
            elif isinstance(resp.get("output1"), list) and resp.get("output1"):
                row = resp.get("output1")[0]
            elif isinstance(resp.get("output1"), dict):
                row = resp.get("output1")
            elif isinstance(resp.get("output2"), dict):
                row = resp.get("output2")
            elif isinstance(resp.get("output2"), list) and resp.get("output2"):
                row = resp.get("output2")[0]
            else:
                row = resp
        elif isinstance(resp, list) and resp:
            row = resp[0]
        else:
            logger.warning("[PSBL][PARSE_FAIL] unexpected resp type=%s", type(resp))
            return 0, {"raw_fields": {}, "selected_key": None, "clamp_applied": False}

        raw_fields = {
            "ord_psbl_cash": row.get("ord_psbl_cash"),
            "ord_psbl_amt": row.get("ord_psbl_amt"),
            "nrcvb_buy_amt": row.get("nrcvb_buy_amt"),
            "dnca_tot_amt": row.get("dnca_tot_amt"),
        }
        
        selected_key = None
        cash = 0
        for key in ("ord_psbl_cash", "ord_psbl_amt", "nrcvb_buy_amt", "dnca_tot_amt"):
            if key in row:
                val = self._cash_to_int(row.get(key))
                if val > 0:
                    selected_key = key
                    cash = val
                    break
        
        # ✅ 파싱 실패 시 dnca_tot_amt로 fallback
        if cash <= 0 and "dnca_tot_amt" in row:
            dnca_val = self._cash_to_int(row.get("dnca_tot_amt"))
            if dnca_val > 0:
                logger.warning(
                    "[PSBL][FALLBACK] ord_psbl_cash/ord_psbl_amt parsing failed -> using dnca_tot_amt=%s",
                    dnca_val
                )
                cash = dnca_val
                selected_key = "dnca_tot_amt_fallback"
        
        clamp_applied = False
        if cash < 0:
            cash = 0
            clamp_applied = True
        
        if cash == 0:
            logger.warning(
                "[PSBL][PARSE_ZERO] all cash fields are zero or missing. raw_fields=%s",
                raw_fields
            )
        
        return cash, {"raw_fields": raw_fields, "selected_key": selected_key, "clamp_applied": clamp_applied}

    def _write_orderable_cash_status(self, *, cache_stale: bool, source: str, value: int) -> None:
        try:
            path = botstate_path("runtime", "status", "orderable_cash.json")
            payload = {
                "ts": now_kst().isoformat(),
                "cache_stale": cache_stale,
                "source": source,
                "value": int(value),
            }
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
        except Exception:
            logger.warning("[CASH][STATUS][FAIL] cache_stale=%s source=%s", cache_stale, source, exc_info=True)

    def _inquire_psbl_order(self, code_hint: str, price_hint: float | None = None) -> dict:
        """주문가능조회 호출."""
        # ✅ DIAG 모드에서 KIS HTTP 차단 시 stub 반환
        if not kis_http_enabled():
            logger.warning("[CASH][PSBL][HTTP_DISABLED] mode=%s → returning stub", os.getenv("STRATEGY_MODE"))
            return {
                "output": {"ord_psbl_cash": "10000000"},
                "rt_cd": "0",
                "_diag_stub": True,
            }
        
        tr_list = _pick_tr(self.env, "PSBL_ORDER")
        if not tr_list:
            raise RuntimeError("PSBL_ORDER TR 미구성")
        url = f"{API_BASE_URL}/uapi/domestic-stock/v1/trading/inquire-psbl-order"
        if _psbl_order_circuit_fast_fail_enabled(self.env, "GET", url):
            try:
                _require_psbl_order_circuit_ready("GET", url, "before_psbl_headers")
            except KisPsblOrderCircuitOpen as exc:
                # Exactly the same entry-blocking action as the exhausted
                # legacy retry path, without spending time or admission slots.
                self._set_safe_mode(reason="psbl_order_temp_error", err=exc)
                logger.error("[PSBL_ORDER][SAFE_MODE] entry_blocked=1 err=%s", exc)
                raise
        tr = tr_list[0]
        headers = self._headers(tr)
        try:
            ord_unpr = int(float(price_hint)) if price_hint is not None else 1
        except Exception:
            ord_unpr = 1
        params = {
            "CANO": self.CANO,
            "ACNT_PRDT_CD": self.ACNT_PRDT_CD,
            "PDNO": safe_strip(code_hint) or "005930",
            "ORD_UNPR": str(max(ord_unpr, 1)),
            "ORD_DVSN": "00",
            "ORD_DVSN_CD": "00",
            "CMA_EVLU_AMT_ICLD_YN": "N",
            "OVRS_ICLD_YN": "N",
        }
        self._limiter.wait("psbl-order")
        last_exc: Exception | None = None
        for attempt in range(1, 4):
            try:
                resp = self._safe_request("GET", url, headers=headers, params=params, timeout=(3.0, 7.0))
                return resp.json()
            except KisTemporaryError as exc:
                last_exc = exc
                logger.warning("[PSBL_ORDER][RETRY] attempt=%s err=%s", attempt, exc)
                if isinstance(exc, KisPsblOrderCircuitOpen) or attempt >= 3:
                    self._set_safe_mode(reason="psbl_order_temp_error", err=exc)
                    logger.error("[PSBL_ORDER][SAFE_MODE] entry_blocked=1 err=%s", exc)
                    raise
                if not _kr_sleep_with_budget(
                    0.5 * attempt, stage_deadline=getattr(self, "_kr_stage_deadline", None)
                ):
                    raise KisTemporaryError("KR_TICK_DEADLINE_EXHAUSTED_BEFORE_PSBL_RETRY")
        if last_exc:
            raise last_exc
        raise KisTemporaryError("psbl_order_failed")

    def _inquire_balance_page(self, fk: str, nk: str) -> dict:
        """잔고 1페이지 호출(예외는 상위에서 처리)."""
        url = f"{API_BASE_URL}/uapi/domestic-stock/v1/trading/inquire-balance"
        from trader.kr.session_stop import session_drain_deadline
        if self.env == "practice" and session_drain_deadline() is not None:
            # Stop before token acquisition, quota admission or native read.
            # No broker failure, no authoritative empty account.
            raise KisBalancePreRequestDeferred("KR_SESSION_STOP_REQUESTED")
        if _kr_balance_fast_fail_enabled(self.env, "GET", url):
            _require_kr_balance_circuit_ready("GET", url, "before_headers")
        meta = self._account_param_meta()
        tr_list = _pick_tr(self.env, "BALANCE")
        if not tr_list:
            logger.error(
                "[BALANCE][TR_MISSING] env=%s cano_len=%s acnt_prdt_cd_len=%s",
                meta.get("env"),
                meta.get("cano_len"),
                meta.get("acnt_prdt_cd_len"),
            )
            raise RuntimeError("BALANCE TR 미구성")
        tr = tr_list[0]
        ok, reason = self._validate_account_params()
        if not ok:
            logger.error(
                "[BALANCE][PARAM_INVALID] reason=%s env=%s cano_len=%s acnt_prdt_cd_len=%s cano=%s acnt_prdt_cd=%s",
                reason,
                meta.get("env"),
                meta.get("cano_len"),
                meta.get("acnt_prdt_cd_len"),
                meta.get("cano_masked"),
                meta.get("acnt_prdt_cd_masked"),
            )
            raise KisPermanentError(f"BALANCE_ACCOUNT_PARAM_INVALID:{reason}")
        if os.getenv("KIS_FORCE_500_BALANCE", "0") == "1":
            logger.warning("[BALANCE][FORCE_500] env=KIS_FORCE_500_BALANCE=1 -> simulate temp error")
            _breaker_record_temp_failure("GET", url)
            raise KisTemporaryError("forced_500_balance")
        headers = self._headers(tr)
        params = {
            "CANO": self.CANO,
            "ACNT_PRDT_CD": self.ACNT_PRDT_CD,
            "AFHR_FLPR_YN": "N",
            "UNPR_YN": "N",
            "UNPR_DVSN": "01",
            "FUND_STTL_ICLD_YN": "N",
            "FNCG_AMT_AUTO_RDPT_YN": "N",
            "PRCS_DVSN": "01",
            "OFL_YN": "N",
            "INQR_DVSN": "02",
            "CTX_AREA_FK100": fk,
            "CTX_AREA_NK100": nk,
        }
        logger.info(
            "[BALANCE][REQ_SUMMARY] env=%s cano=%s acnt_prdt_cd=%s ctx_fk=%s ctx_nk=%s inqr_dvsn=%s",
            self.env,
            meta.get("cano_masked"),
            meta.get("acnt_prdt_cd_masked"),
            str(params.get("CTX_AREA_FK100") or "")[:4],
            str(params.get("CTX_AREA_NK100") or "")[:4],
            params.get("INQR_DVSN"),
        )
        # [CHG] 안전요청 사용
        # Balance pagination already retries a failed page twice. Avoid
        # multiplying that budget by the generic HTTP retry count (5 by
        # default) in practice. Keep the same cursor and let the existing
        # outer retry handle transient failures. Every HTTP attempt still
        # traverses the common account quota, cooldown and deadline checks.
        balance_retry_kwargs = {}
        if (
            str(self.env or "").lower() == "practice"
            and os.getenv("KR_BALANCE_BOUNDED_PAGE_RETRY", "1") == "1"
        ):
            balance_retry_kwargs["kr_read_attempt_cap"] = 2
        resp = self._safe_request(
            "GET", url, headers=headers, params=params, timeout=(3.0, 7.0),
            **balance_retry_kwargs,
        )
        payload = resp.json()
        if str(getattr(self,"env","") or "").lower()=="practice":
            _hard_balance.accept_page(self,API_BASE_URL,resp,payload,tr,fk,nk)
        if str(payload.get("rt_cd") or "") != "0":
            logger.error(
                "[BALANCE][API_FAIL] rt_cd=%s msg_cd=%s msg1=%s env=%s cano_len=%s acnt_prdt_cd_len=%s cano=%s acnt_prdt_cd=%s",
                payload.get("rt_cd"),
                payload.get("msg_cd"),
                payload.get("msg1"),
                meta.get("env"),
                meta.get("cano_len"),
                meta.get("acnt_prdt_cd_len"),
                meta.get("cano_masked"),
                meta.get("acnt_prdt_cd_masked"),
            )
        return payload

    def inquire_balance_all(self, *, max_empty_retry: int = 2, max_pages: int = 20) -> dict:
        if str(getattr(self, "env", "") or "").lower() != "practice":
            return self._inquire_balance_all_serial(max_empty_retry=max_empty_retry, max_pages=max_pages)
        # Missing account identity falls into one conservative lease; the
        # existing per-page native account validation remains authoritative.
        key = ("practice", str(getattr(self, "CANO", "") or ""),
               str(getattr(self, "ACNT_PRDT_CD", "") or ""))
        with _KR_BALANCE_PROBE_LOCK:
            if key in _KR_BALANCE_PROBES:
                logger.warning(
                    "[KR_BALANCE][PROBE_INFLIGHT] scope=process_account native_request=0 "
                    "run_id=%s tick_index=%s action=FAIL_CLOSED_NO_CACHE_SHARE",
                    os.getenv("TRADER_RUN_ID") or "NO_RUN_ID",
                    os.getenv("PB1_LOOP_TICK_INDEX") or "NO_LOOP",
                )
                raise KisBalancePreRequestDeferred("KR_BALANCE_PROBE_INFLIGHT")
            _KR_BALANCE_PROBES.add(key)
            hard_generation=_hard_balance.advance_locked(self)
            _hard_balance.admit_locked(self,API_BASE_URL,hard_generation)
        try:
            return self._inquire_balance_all_serial(max_empty_retry=max_empty_retry, max_pages=max_pages)
        finally:
            with _KR_BALANCE_PROBE_LOCK:
                _KR_BALANCE_PROBES.discard(key)

    def _inquire_balance_all_serial(self, *, max_empty_retry: int = 2, max_pages: int = 20) -> dict:
        """
        ✅ 페이징/디바운스 적용 잔고 전체 조회
        반환: {'output1': [...], 'output2': {...}, 'ctx_area_fk100': '...', 'ctx_area_nk100': '...'}
        """
        # ✅ DIAG 모드에서 KIS HTTP 차단 시 stub 반환 (output2는 list[dict] 형태로 통일)
        if not kis_http_enabled():
            if os.getenv("RESET_PRACTICE_ACCOUNT") == "1":
                raise RuntimeError("[BALANCE][HTTP_DISABLED][RESET_ABORT] real KIS balance required for account reset")
            logger.warning("[BALANCE][HTTP_DISABLED] mode=%s → returning stub", os.getenv("STRATEGY_MODE"))
            return {
                "output1": [],
                "output2": [{
                    "dnca_tot_amt": "10000000",
                    "nxdy_excc_amt": "10000000",
                    "prvs_rcdl_excc_amt": "10000000",
                    "ord_psbl_cash": "10000000",
                }],
                "ctx_area_fk100": "",
                "ctx_area_nk100": "",
                "_diag_stub": True,
                "_stub": True,
                "_source": "http_disabled_stub",
            }
        
        native_practice = str(getattr(self, "env", "") or "").lower() == "practice"
        fk = nk = ""
        all_rows: List[dict] = []
        out2_last = None  # 🔸 요약 블록(예수금 등) → '첫 페이지' 것만 유지
        empty_cnt = 0
        last_error: Exception | None = None
        page_count = 0
        seen_cursors: set[tuple[str, str]] = set()
        from trader.kr.session_stop import PB1SessionStopBeforeRead
        while True:
            page_count += 1
            if page_count > max(1, int(max_pages)):
                raise KisBalanceUnavailable("KR_BALANCE_PAGINATION_INCOMPLETE")
            try:
                j = self._inquire_balance_page(fk, nk)
            except PB1SessionStopBeforeRead as stop_exc:
                # TERM during headers/admission cannot turn a partially read
                # book into a complete balance or count as a broker failure.
                raise KisBalancePreRequestDeferred("KR_SESSION_STOP_REQUESTED") from stop_exc
            except (KisBalanceCircuitOpen, KisBalancePreRequestDeferred):
                # Preserve whole-snapshot uncertainty. Never return any
                # preceding pages, or spend retries on a known open circuit.
                raise
            except Exception as e:
                logger.exception(
                    "[BALANCE][PAGE_EXCEPTION] ctx_fk=%s ctx_nk=%s retry=%s/%s",
                    str(fk or "")[:4],
                    str(nk or "")[:4],
                    empty_cnt,
                    max_empty_retry,
                )
                last_error = e
                err_text = str(e)
                is_rate_limited = (
                    "EGW00201" in err_text
                    or "EGW00215" in err_text
                    or "초당" in err_text
                    or "rate" in err_text.lower()
                )
                if empty_cnt < max_empty_retry:
                    empty_cnt += 1
                    sleep_s = [0.5, 1.0, 2.0][min(empty_cnt - 1, 2)] if is_rate_limited else 0.7
                    if is_rate_limited:
                        logger.warning(
                            "[KIS][RATE_LIMIT][BACKOFF] api=balance err=%s retry=%s sleep=%.1f",
                            "EGW00215" if "EGW00215" in err_text else "EGW00201" if "EGW00201" in err_text else "UNKNOWN",
                            empty_cnt,
                            sleep_s,
                        )
                    if not _kr_sleep_with_budget(
                        sleep_s, stage_deadline=getattr(self, "_kr_stage_deadline", None)
                    ):
                        raise KisBalanceUnavailable("KR_BALANCE_STAGE_DEADLINE_EXHAUSTED") from e
                    continue
                raise KisBalanceUnavailable(str(e)) from e

            if native_practice and (
                not isinstance(j, dict) or str(j.get("rt_cd")) != "0"
                or not isinstance(j.get("output1"), list)
                or any(not isinstance(row, dict) for row in j["output1"])
                or any(j.get(k) for k in ("_stub", "_diag_stub", "_kis_disabled"))
            ):
                # Native page success and holdings shape must be explicit.
                # A missing output1 is never a verified empty account.
                logger.warning("[KR_BALANCE][PAGE_INVALID] reason=UNPROVEN_NATIVE_PAGE native_request=1")
                raise KisBalanceUnavailable("KR_BALANCE_NATIVE_PAGE_UNPROVEN")
            logger.info(
                "[BALANCE][PAGE_RECV] rt_cd=%s msg_cd=%s rows=%s has_output2=%s",
                j.get("rt_cd"),
                j.get("msg_cd"),
                len(j.get("output1") or []),
                int(bool(j.get("output2"))),
            )
            if empty_cnt > 0:
                logger.info("[KIS][RATE_LIMIT][RECOVERED] api=balance retry=%s", empty_cnt)

            # An error page must never be merged as an authoritative
            # holdings page or interpreted as a successful empty account.
            if j.get("rt_cd") is not None and str(j["rt_cd"])!="0":
                raise KisBalanceUnavailable("KR_BALANCE_PAGE_BROKER_ERROR")
            rows = j.get("output1") or []
            if not rows:
                out2 = j.get("output2")
                rt_cd = str(j.get("rt_cd") or "0")
                if out2 is not None and rt_cd == "0":
                    if out2_last is None:
                        out2_last = out2
                    fk = (j.get("ctx_area_fk100") or "").strip()
                    nk = (j.get("ctx_area_nk100") or "").strip()
                    if fk or nk:
                        raise KisBalanceUnavailable("KR_BALANCE_EMPTY_PAGE_CONTINUATION")
                    break
                empty_cnt += 1
                if empty_cnt <= max_empty_retry:
                    if not _kr_sleep_with_budget(
                        0.6, stage_deadline=getattr(self, "_kr_stage_deadline", None)
                    ):
                        raise KisBalanceUnavailable("KR_BALANCE_STAGE_DEADLINE_EXHAUSTED")
                    continue
                else:
                    detail = "empty_response"
                    if last_error:
                        detail = f"{detail}:{last_error}"
                    raise KisBalanceUnavailable(detail)
            empty_cnt = 0
            all_rows.extend(rows)

            # ✅ '처음 나온' output2만 요약으로 사용 (마지막 페이지 값으로 덮어쓰지 않음)
            out2 = j.get("output2")
            if out2 is not None and out2_last is None:
                out2_last = out2

            next_fk = (j.get("ctx_area_fk100") or "").strip()
            next_nk = (j.get("ctx_area_nk100") or "").strip()
            if not next_fk and not next_nk:
                fk = next_fk
                nk = next_nk
                break
            cursor = (next_fk, next_nk)
            if cursor in seen_cursors:
                raise KisBalanceUnavailable("KR_BALANCE_PAGINATION_STALLED")
            seen_cursors.add(cursor)
            fk, nk = cursor

        if native_practice:
            summary_row = out2_last[0] if isinstance(out2_last, list) and out2_last else out2_last
            if not isinstance(summary_row, dict) or not summary_row:
                logger.warning("[KR_BALANCE][PAGE_INVALID] reason=MISSING_SUMMARY native_request=1")
                raise KisBalanceUnavailable("KR_BALANCE_COMPLETE_SUMMARY_UNPROVEN")
            # The terminal cursor and all page shapes are now proved.
            _breaker_record_success("GET", f"{API_BASE_URL}/uapi/domestic-stock/v1/trading/inquire-balance")
            logger.info(
                "[KR_BALANCE][ORIGINAL_BOOK_COMPLETE] pages=%d holdings=%d "
                "run_id=%s tick_index=%s",
                page_count, len(all_rows), os.getenv("TRADER_RUN_ID") or "NO_RUN_ID",
                os.getenv("PB1_LOOP_TICK_INDEX") or "NO_LOOP",
            )
        out2_summary = _summarize_balance_output2(out2_last or {})
        logger.info(
            "[BALANCE][RESP_SUMMARY] rows=%s has_output2=%s cash=%s order_possible_cash=%s market_value=%s total_asset=%s parser=%s",
            len(all_rows),
            int(bool(out2_last)),
            out2_summary.get("cash_total") or 0,
            out2_summary.get("order_possible_cash") or 0,
            out2_summary.get("market_value") or 0,
            out2_summary.get("total_asset") or 0,
            out2_summary.get("parser") or "unknown",
        )
        merged = {"output1": all_rows, "output2": out2_last, "ctx_area_fk100": fk, "ctx_area_nk100": nk}
        if native_practice:
            # Every native page's explicit rt_cd, holdings shape, terminal
            # cursor and summary were verified above. Preserve that original
            # complete-book evidence through get_balance_cached(return_raw).
            # No marker is issued for HTTP-disabled stubs or unknown real
            # account response shapes.
            merged["rt_cd"] = "0"
            merged["_kr_native_book_complete"] = True
        return merged

    def get_cash_balance(self) -> int:
        """
        ✅ 예수금: output2.ord_psbl_cash 우선.
        실패/0원 시 최근 캐시(self._last_cash) 폴백.
        """
        cash, _meta = self.get_orderable_cash()
        return cash

    def get_positions(self) -> List[Dict]:
        """보유 종목 전체(페이징 병합)."""
        snap = self.get_balance_cached()
        return snap.get("output1") or []

    def get_balance_map(self) -> Dict[str, int]:
        pos = self.get_positions()
        mp: Dict[str, int] = {}
        for row in pos or []:
            try:
                pdno = safe_strip(row.get("pdno"))
                hldg = safe_int(row.get("hldg_qty", "0"))
                ord_psbl = safe_int(row.get("ord_psbl_qty", "0"))
                qty = hldg if hldg > 0 else ord_psbl
                if pdno and qty > 0:
                    mp[pdno] = qty
            except Exception:
                continue
        logger.info(f"[보유수량맵] {len(mp)}종목")
        return mp

    def get_balance_cached(
        self,
        force: bool = False,
        *,
        return_source: bool = False,
        return_raw: bool = False,
    ) -> Dict[str, object] | tuple[Dict[str, object], str] | tuple[Dict[str, object], str, Dict[str, object]]:
        source = "api"
        native_practice = str(getattr(self, "env", "") or "").lower() == "practice"
        raw_snapshot: Dict[str, object] | None = None
        hard_selected=bool(native_practice and return_source and return_raw and type(self) is KisAPI)
        hard_witness=None
        if hard_selected:
            with _KR_BALANCE_PROBE_LOCK:
                self._hard_balance_return_pair=None
                self._hard_balance_pending_witness=None
                self._hard_balance_runner_link=None
        if os.getenv("KIS_FORCE_500_BALANCE", "0") == "1":
            logger.warning("[BALANCE][FORCE_500] env=KIS_FORCE_500_BALANCE=1 -> skip cache and raise")
            raise KisTemporaryError("forced_500_balance")
        with _KR_BALANCE_PROBE_LOCK:
            if not force and self._balance_cache is not None:
                age_s = (now_kst() - self._balance_cache_at).total_seconds() if self._balance_cache_at else 0.0
                cached = _deepcopy_json(self._balance_cache)
                normalized = _normalize_balance_snapshot(cached)
                if normalized:
                    logger.info("[KIS][BALANCE_CACHE] hit=True age_s=%.1f", age_s)
                    self._balance_cache = _deepcopy_json(normalized)
                    source = "wrapper_cache"
                    if return_source and return_raw:
                        return normalized, source, _deepcopy_json(normalized)
                    if return_source:
                        return normalized, source
                    return normalized
                global _BALANCE_CACHE_INVALID_LOGGED
                if not _BALANCE_CACHE_INVALID_LOGGED:
                    if isinstance(cached, dict) and cached.get("rt_cd") not in (None, "0"):
                        reason = f"rt_cd_{cached.get('rt_cd')}"
                    else:
                        reason = "normalize_failed"
                    logger.warning("[KIS][BALANCE_CACHE][INVALID] reason=%s -> refetching raw", reason)
                    _BALANCE_CACHE_INVALID_LOGGED = True
                force = True
        logger.info("[KIS][BALANCE_CACHE] hit=False force=%s", force)
        snap: dict = {}
        prior_stage_deadline = getattr(self, "_kr_stage_deadline", None)
        configured_balance_budget = max(
            0.1, float(os.getenv("KR_BALANCE_FETCH_BUDGET_SEC", "30") or "30")
        )
        routing_reserve = max(
            0.05, float(os.getenv("KR_SELL_ROUTING_RESERVE_SEC", "10") or "10")
        )
        tick_remaining = kr_tick_remaining_sec(prior_stage_deadline)
        if tick_remaining == float("inf"):
            balance_budget = configured_balance_budget
        else:
            balance_budget = min(
                configured_balance_budget, max(0.0, tick_remaining - routing_reserve)
            )
        if balance_budget <= 0.05:
            if native_practice:
                with _KR_BALANCE_PROBE_LOCK:
                    self._balance_cache = None
                    self._balance_cache_at = None
            logger.warning(
                "[KR_KIS_IO][BUDGET_FAILURE] stage=balance_pre_fetch "
                "tick_remaining_sec=%.3f reserve_sec=%.3f configured_sec=%.3f "
                "budget_sec=%.3f action=FAIL_CLOSED",
                tick_remaining, routing_reserve, configured_balance_budget, balance_budget,
            )
            raise KisBalanceUnavailable("KR_BALANCE_BUDGET_EXHAUSTED_BEFORE_FETCH")
        with _KR_BALANCE_PROBE_LOCK:
            invalidation_version = getattr(self, "_balance_invalidation_version", 0)
        balance_started_mono = time.monotonic()
        balance_fetch_outcome = "INVALID_OR_EMPTY"
        self._kr_stage_deadline = time.monotonic() + balance_budget
        logger.info(
            "[KR_BALANCE][DEADLINE] budget_sec=%.3f tick_remaining=%.3f routing_reserve=%.3f",
            balance_budget, tick_remaining, routing_reserve,
        )
        try:
            hard_capture=hard_token=None
            if hard_selected:
                hard_capture,hard_token=_hard_balance.begin(self,API_BASE_URL,invalidation_version)
            try:
                snap = self.inquire_balance_all()
            finally:
                if hard_token is not None:_hard_balance.end(hard_token)
            raw_snapshot = _deepcopy_json(snap)
            normalized = _normalize_balance_snapshot(snap)
            if normalized is None:
                if isinstance(snap, dict) and snap.get("rt_cd") not in (None, "0"):
                    reason = f"rt_cd_{snap.get('rt_cd')}"
                else:
                    reason = "normalize_failed"
                logger.warning("[KIS][BALANCE_CACHE][INVALID] reason=%s source=api", reason)
            else:
                cache_value = _deepcopy_json(normalized)
                with _KR_BALANCE_PROBE_LOCK:
                    if native_practice and invalidation_version != getattr(self, "_balance_invalidation_version", 0):
                        raise KisBalanceUnavailable("KR_BALANCE_INVALIDATED_DURING_PROBE")
                    self._balance_cache = cache_value
                    self._balance_cache_at = now_kst()
                    if hard_selected:
                        hard_witness=_hard_balance.finish(hard_capture,self,API_BASE_URL,snap,normalized,
                            self._balance_cache_at,invalidation_version)
                snap = normalized
                balance_fetch_outcome = "FRESH_OK"
        except KisBalanceUnavailable as e:
            balance_fetch_outcome = "KIS_BALANCE_UNAVAILABLE"
            logger.error("[BALANCE][UNAVAILABLE] endpoint=inquire-balance err_type=%s err=%s", type(e).__name__, e)
            logger.error("[GET_BALANCE_FAIL] %s", e)
            raise
        except RuntimeError:
            balance_fetch_outcome = "RUNTIME_ERROR"
            raise
        except KisTemporaryError as e:
            balance_fetch_outcome = "KIS_TEMPORARY"
            logger.error("[BALANCE][UNAVAILABLE] endpoint=inquire-balance err_type=%s err=%s", type(e).__name__, e)
            logger.error("[GET_BALANCE_FAIL] %s", e)
            raise KisBalanceUnavailable(str(e)) from e
        except Exception as e:
            balance_fetch_outcome = "OTHER_EXCEPTION"
            logger.error("[BALANCE][UNAVAILABLE] endpoint=inquire-balance err_type=%s err=%s", type(e).__name__, e)
            logger.error("[GET_BALANCE_FAIL] %s", e)
            raise KisBalanceUnavailable(str(e)) from e
        finally:
            if native_practice and balance_fetch_outcome != "FRESH_OK":
                # Do not let an unsuccessful forced refresh turn the next
                # ordinary read into a successful stale cache read.
                with _KR_BALANCE_PROBE_LOCK:
                    self._balance_cache = None
                    self._balance_cache_at = None
            self._kr_stage_deadline = prior_stage_deadline
            logger.info(
                "[KR_KIS_IO][BALANCE_FETCH_DONE] outcome=%s elapsed_sec=%.3f "
                "allocated_budget_sec=%.3f tick_remaining_sec=%.3f",
                balance_fetch_outcome,
                max(0.0, time.monotonic() - balance_started_mono),
                balance_budget,
                kr_tick_remaining_sec(prior_stage_deadline),
            )
        snap_copy = _deepcopy_json(snap)
        if return_source and return_raw:
            raw_copy=_deepcopy_json(raw_snapshot or snap_copy)
            if hard_selected:
                with _KR_BALANCE_PROBE_LOCK:
                    pair=_hard_balance.make_return_locked(self,API_BASE_URL,hard_witness,
                        snap_copy,raw_copy,self._hard_balance_probe_active_locked())
                    if pair is not None:self._hard_balance_return_pair=pair
            return snap_copy,source,raw_copy
        if return_source:
            return snap_copy, source
        return snap_copy

    # --- 호환 셔임(기존 trader.py 호출 대응) ---
    def _hard_balance_probe_active_locked(self):
        key=("practice",str(getattr(self,"CANO","") or ""),str(getattr(self,"ACNT_PRDT_CD","") or ""))
        return key in _KR_BALANCE_PROBES

    def _take_hard_balance_return(self,normal,raw,source):
        with _KR_BALANCE_PROBE_LOCK:
            pair=getattr(self,"_hard_balance_return_pair",None)
            witness=_hard_balance.take_pair_locked(self,API_BASE_URL,pair,normal,raw,source,self._hard_balance_probe_active_locked())
            if pair is not None and pair.normal is normal and pair.raw is raw:
                self._hard_balance_return_pair=None
                self._hard_balance_pending_witness=witness
            return witness

    def _bind_hard_balance_runner_snapshot(self,witness,snapshot,source,verified_at):
        with _KR_BALANCE_PROBE_LOCK:
            if witness is None or getattr(self,"_hard_balance_pending_witness",None) is not witness:return
            self._hard_balance_pending_witness=None
            link=_hard_balance.bind_runner_locked(self,API_BASE_URL,witness,snapshot,source,verified_at,
                self._hard_balance_probe_active_locked())
            if link is not None:self._hard_balance_runner_link=link

    def _current_hard_exit_balance_proof(self,snapshot,source,symbol):
        """Selected local source observation only; no order/claim authority."""
        with _KR_BALANCE_PROBE_LOCK:
            link=getattr(self,"_hard_balance_runner_link",None)
            witness,revoke=_hard_balance.target_locked(self,API_BASE_URL,link,snapshot,source,symbol,self._hard_balance_probe_active_locked())
            if revoke:self._hard_balance_runner_link=None
            return witness

    def get_balance(self, force: bool = False, **kwargs) -> Dict[str, object]:
        """
        force=True: 캐시 무시하고 강제 조회.
        과거/미래 호출부 호환을 위해 **kwargs 허용(알 수 없는 인자 무시).
        """
        force = bool(
            force
            or kwargs.get("force_refresh", False)
            or kwargs.get("bypass_cache", False)
        )
        return_source = bool(kwargs.get("return_source", False))
        return_raw = bool(kwargs.get("return_raw", False))
        return self.get_balance_cached(
            force=force,
            return_source=return_source,
            return_raw=return_raw,
        )

    def get_balance_all(self) -> Dict[str, object]:
        """trader.py의 _fetch_balances에서 우선 호출되는 호환용 메서드."""
        return self.get_balance_cached()

    def get_balance_snapshot_safe(self) -> dict:
        """
        잔고조회 결과에서 '총액/주문가능/예수금'을 최대한 안전하게 추출한다.
        실패해도 예외를 최소화하고, 원인 확인을 위한 raw_keys를 남긴다.
        """
        raw = self.get_balance_cached(force=True)
        snap = {
            "total_asset_krw": None,
            "total_eval_krw": None,
            "cash_total_krw": None,
            "orderable_cash_krw": None,
            "deposit_like_krw": None,
            "raw_keys": [],
        }

        if not isinstance(raw, dict):
            return snap

        snap["raw_keys"] = sorted(list(raw.keys()))
        summary = raw.get("output2")
        if isinstance(summary, list):
            summary = summary[0] if summary else None
        if not isinstance(summary, dict):
            summary = raw

        parsed = _summarize_balance_output2(summary)
        snap["cash_total_krw"] = parsed.get("cash_total")
        snap["orderable_cash_krw"] = parsed.get("order_possible_cash")
        snap["total_eval_krw"] = parsed.get("market_value")
        snap["total_asset_krw"] = parsed.get("total_asset")
        snap["deposit_like_krw"] = snap["cash_total_krw"]

        return snap

    def inquire_daily_ccld(
        self,
        *,
        start_date: str,
        end_date: str,
        ctx_area_fk100: str = "",
        ctx_area_nk100: str = "",
        exact_order_no: str | None = None,
        exact_symbol: str | None = None,
        require_shared_budget: bool = False,
    ) -> dict:
        """당일 주문/체결 조회. Cursor args are additive for authoritative pagination."""
        targeted = exact_order_no is not None or exact_symbol is not None
        if require_shared_budget and not targeted:
            raise ValueError("KR_EXACT_CCLD_SCOPE_REQUIRED")
        if targeted and (
            self.env != "practice" or not str(exact_order_no or "").isdigit()
            or not str(exact_symbol or "").isdigit() or len(str(exact_symbol)) != 6
        ):
            raise ValueError("KR_EXACT_CCLD_SCOPE_INVALID")
        # ✅ DIAG 모드에서 KIS HTTP 차단 시 stub 반환
        if not kis_http_enabled():
            logger.warning("[RECONCILE][HTTP_DISABLED] mode=%s endpoint=inquire-daily-ccld → returning empty", os.getenv("STRATEGY_MODE"))
            return {
                "rt_cd": "0",
                "msg1": "KIS_HTTP_DISABLED",
                "output1": [],
                "output2": [],
                "_diag_stub": True,
            }
        
        def _empty_daily_ccld(reason: str) -> dict:
            return {
                "rt_cd": "-1",
                "msg": reason,
                "output1": [],
                "output2": [],
                "_ccld_status": reason,
                "_fill_source": "daily_ccld_fail_open",
            }

        tr_ids = _pick_tr(self.env, "DAILY_CCLD")
        if not tr_ids:
            raise ValueError("KIS daily reconcile TR_ID not configured")
        url = f"{API_BASE_URL}/uapi/domestic-stock/v1/trading/inquire-daily-ccld"
        params = {
            "CANO": self.CANO,
            "ACNT_PRDT_CD": self.ACNT_PRDT_CD,
            "INQR_STRT_DT": start_date,
            "INQR_END_DT": end_date,
            "SLL_BUY_DVSN_CD": "00",
            "INQR_DVSN": "00",
            "PDNO": str(exact_symbol or ""),
            "CCLD_DVSN": "00",
            "INQR_DVSN_3": "00",
            "INQR_DVSN_1": "",
            "ORD_GNO_BRNO": "",
            "ODNO": str(exact_order_no or ""),
            "INQR_DVSN": "00",
            "SORT_SQN": "00",
            "CTX_AREA_FK100": str(ctx_area_fk100 or ""),
            "CTX_AREA_NK100": str(ctx_area_nk100 or ""),
        }
        # KIS current official domestic stock sample uses EXCG_ID_DVSN_CD
        # to cover KRX/NXT/SOR together. Without ALL, Oct-20 practice fills
        # were absent even though the broker ACKed the orders.
        # Preserve existing real-account behavior unless explicitly configured.
        exchange_scope_override = str(os.getenv("KIS_CCLD_EXCG_ID_DVSN_CD") or "").strip().upper()
        if self.env == "practice":
            params["EXCG_ID_DVSN_CD"] = exchange_scope_override or "ALL"
        elif exchange_scope_override:
            params["EXCG_ID_DVSN_CD"] = exchange_scope_override
        logger.info(
            "[RECONCILE][CCLD][QUERY_CONTRACT] env=%s tr_ids=%s exchange_scope=%s",
            self.env, tr_ids, params.get("EXCG_ID_DVSN_CD", "legacy_unspecified"),
        )
        retryable_statuses = {500, 502, 503, 504}
        retry_max = max(1, int(os.getenv("KIS_CCLD_RETRY_MAX", "2") or "2"))
        read_timeout = float(os.getenv("KIS_CCLD_READ_TIMEOUT_SEC", "7") or "7")
        if targeted:
            # A targeted positive-only observation is an optimization. Never
            # retry it for minutes; the canonical full reconciliation remains.
            retry_max = 1
            read_timeout = min(read_timeout, 2.0)
            tr_ids = list(tr_ids)[:1]
        fail_open = str(os.getenv("KIS_CCLD_FAIL_OPEN", "1") or "1") == "1"
        backoff_seq = [0.5, 1.0, 2.0]
        last_err: Exception | None = None
        for attempt in range(1, retry_max + 1):
            for tr_id in tr_ids:
                try:
                    if require_shared_budget:
                        # Optional close proof must not renew auth or wait on the token lock.
                        snapshot = self._token_cache
                        token = snapshot.get("token")
                        if not token or time.time() + 10 >= (snapshot.get("expires_at") or 0):
                            return _empty_daily_ccld("CCLD_CACHED_AUTH_UNAVAILABLE")
                        headers = self._headers(tr_id, cached_token=token)
                    else:
                        headers = self._headers(tr_id)
                    if ctx_area_fk100 or ctx_area_nk100:
                        headers["tr_cont"] = "N"
                    stage_deadline = getattr(self, "_kr_stage_deadline", None)
                    from trader.kr import kis_shared_http_budget
                    reader_only = require_shared_budget or os.getenv("KR_FILL_EVIDENCE_READER_ONLY") == "1"
                    if reader_only and (not targeted or not kis_shared_http_budget.enabled(self.env)):
                        raise KisTemporaryError("KR_FILL_READER_SHARED_BUDGET_REQUIRED")
                    # Canonical CCLD and collector must share the same real
                    # transport admission; never add an unbudgeted reader.
                    if kis_shared_http_budget.enabled(self.env):
                        granted, reason, _ = kis_shared_http_budget.acquire(
                            environment=self.env, appkey=str(APP_KEY or ""), priority=not reader_only,
                            observer=reader_only, max_wait_sec=max(0.0,min(
                                0.5 if reader_only else 2.0,
                                kr_tick_remaining_sec(stage_deadline)-0.1)))
                        if not granted:
                            if reader_only or reason!="STATE_OR_CONFIG_UNAVAILABLE":
                                return _empty_daily_ccld("CCLD_BUDGET_" + reason)
                            logger.error("[KR_SHARED_HTTP][CCLD_DEGRADED_LOCAL_GATE] reason=%s",reason)
                    resp = self.session.request(
                        "GET",
                        url,
                        headers=headers,
                        params=params,
                        timeout=_kr_bounded_timeout(
                            (1.0 if targeted else 3.0, read_timeout), stage_deadline=stage_deadline
                        ),
                    )
                    status = resp.status_code
                    if status in (401, 403):
                        logger.warning("[RECONCILE][AUTH] status=%s tr_id=%s -> refresh token", status, tr_id)
                        if not require_shared_budget:
                            self.refresh_token()
                        raise KisTemporaryError(f"AUTH_REFRESH {status}")
                    if status in retryable_statuses:
                        raise KisTemporaryError(f"HTTP {status}")
                    if 400 <= status < 500:
                        raise KisPermanentError(f"HTTP {status} for {url}")
                    payload = resp.json()
                    if isinstance(payload, dict):
                        response_headers = getattr(resp, "headers", {}) or {}
                        payload["_response_meta"] = {
                            "tr_cont": str(response_headers.get("tr_cont") or "").strip(),
                        }
                    return payload
                except requests.exceptions.Timeout as exc:
                    last_err = exc
                    logger.warning(
                        "[RECONCILE][CCLD][TIMEOUT] retry=%s/%s timeout=%.1f fail_open=%s tr_id=%s",
                        attempt,
                        retry_max,
                        read_timeout,
                        int(fail_open),
                        tr_id,
                    )
                except KisTemporaryError as exc:
                    last_err = exc
                    retryable = any(token in str(exc) for token in ("HTTP 500", "HTTP 502", "HTTP 503", "HTTP 504", "timeout"))
                    logger.warning(
                        "[RECONCILE][TEMP] attempt=%s tr_id=%s err=%s retryable=%s",
                        attempt,
                        tr_id,
                        exc,
                        int(retryable),
                    )
                    if not retryable:
                        return _empty_daily_ccld("TEMP_FAIL")
                except KisPermanentError as exc:
                    last_err = exc
                    logger.warning("[RECONCILE][FAIL] tr_id=%s err=%s", tr_id, exc)
                    return _empty_daily_ccld("PERM_FAIL")
                except requests.exceptions.RequestException as exc:
                    last_err = exc
                    logger.warning("[RECONCILE][FAIL] tr_id=%s err=%s", tr_id, exc)
                    return _empty_daily_ccld("REQ_FAIL")
                except Exception as exc:
                    last_err = exc
                    logger.warning("[RECONCILE][FAIL] tr_id=%s err=%s", tr_id, exc)
                    return _empty_daily_ccld("TEMP_FAIL")
            if attempt < retry_max:
                backoff = backoff_seq[min(attempt - 1, len(backoff_seq) - 1)]
                jitter = random.uniform(0.0, min(0.2, backoff * 0.2))
                if not _kr_sleep_with_budget(
                    backoff + jitter, stage_deadline=getattr(self, "_kr_stage_deadline", None)
                ):
                    return _empty_daily_ccld("TICK_DEADLINE")
        if last_err:
            logger.warning("[RECONCILE][DEGRADED] daily_ccld_failed err=%s fail_open=%s", last_err, int(fail_open))
        if not require_shared_budget:
            self._reset_session()
        return _empty_daily_ccld("TIMEOUT" if fail_open else "TEMP_FAIL")

    # -------------------------------
    # 주문 공통, 시장가/지정가, 매수/매도
    # -------------------------------
    def _order_cash(self, body: dict, *, is_sell: bool) -> Optional[dict]:
        if os.getenv("KR_FILL_EVIDENCE_READER_ONLY") == "1":
            raise KISBlockedError("KR_FILL_READER_BROKER_POST_DENIED")
        url = f"{API_BASE_URL}/uapi/domestic-stock/v1/trading/order-cash"
        
        from trader.config import get_live_gate_status_fresh
        gate = get_live_gate_status_fresh(reason="kis_order_cash")
        if gate.force_block_live or not gate.allow_live_gate:
            logger.warning(
                "[ORDER][BLOCKED] reason=%s code=%s side=%s qty=%s gate_window=%s gate_now=%s",
                gate.reason, body.get("PDNO"), "SELL" if is_sell else "BUY", body.get("ORD_QTY"), gate.window, gate.now_kst.isoformat(),
            )
            return {"blocked": True, "reason": gate.reason, "rt_cd": "1", "msg_cd": "LIVE_GATE_BLOCKED", "msg1": gate.reason}
        _assert_orders_allowed("order_cash")

        # ✅ NO_TRADE 가드: 주문 차단 모드일 때 실제 주문 전송 차단 (intent는 저장됨)
        if os.getenv("NO_TRADE", "0") == "1":
            logger.warning(
                "[NO_TRADE] blocked order submit (test mode) - intent only. code=%s side=%s qty=%s",
                body.get("PDNO"),
                "SELL" if is_sell else "BUY",
                body.get("ORD_QTY")
            )
            return {"blocked": True, "reason": "NO_TRADE", "rt_cd": "1", "msg_cd": "NO_TRADE", "msg1": "NO_TRADE mode - order blocked for testing"}

        # TR 후보 순차 시도
        tr_list = _pick_tr(self.env, "ORDER_SELL" if is_sell else "ORDER_BUY")
        _selected_transport = _validation_physical_active.get()

        now = now_kst()
        block_reason = _practice_krx_year_end_order_block(now, self.env) or _order_block_reason(now)
        if block_reason:
            logger.warning("[ORDER_BLOCK] %s code=%s qty=%s", block_reason, body.get("PDNO"), body.get("ORD_QTY"))
            return {"rt_cd": "1", "msg_cd": "ORDER_BLOCK", "msg1": block_reason, "output": {}}

        # Fallback: 시장가 → IOC시장가 → 최유리
        ord_dvsn_chain = ["01", "13", "03"]
        last_err = None

        for tr_id in tr_list:
            for ord_dvsn in ord_dvsn_chain:
                body["ORD_DVSN"] = ord_dvsn
                body["ORD_UNPR"] = "0"
                if is_sell and not body.get("SLL_TYPE"):
                    body["SLL_TYPE"] = "01"
                body.setdefault("EXCG_ID_DVSN_CD", "KRX")

                # HashKey
                try:
                    if _selected_transport is not None:
                        _selected_transport.before_hash(self,body,tr_id,is_sell)
                    hk = self._domestic_cash_order_hashkey(body)
                    if _selected_transport is not None:
                        _selected_transport.after_hash(self,body,tr_id,hk)
                except Exception as e:
                    if _selected_transport is not None:
                        raise KisOrderOutcomeUnknown("DA_SELECTED_ORDER_ATTEMPT_UNCERTAIN") from None
                    logger.error(f"[ORDER_HASH_FAIL] body={body} ex={e}")
                    last_err = e
                    continue

                headers = self._headers(tr_id, hk)
                if _selected_transport is not None:
                    _selected_transport.capture_headers(self,headers)

                # 레이트리밋(주문은 hashkey 이후 최소 간격 포함)
                self._wait_before_order_submit()

                # [NEW] FORCE_RUN 모드에서 주문 직전 로깅 강화
                log_body_masked = {
                    k: (v if k not in ("CANO", "ACNT_PRDT_CD") else "***")
                    for k, v in body.items()
                }
                from trader.utils.env import env_bool
                dry_run = env_bool("DRY_RUN", default=True)
                live_trading = env_bool("LIVE_TRADING_ENABLED", default=False)
                force_run = env_bool("FORCE_RUN", default=False)
                intended_live = env_bool("INTENDED_LIVE", default=False)
                
                # ✅ CRITICAL ASSERTION: LIVE 의도인데 dry_run이면 즉시 실패
                if intended_live and dry_run:
                    raise RuntimeError(
                        "FATAL: intended_live=True but dry_run=True. This must never happen. "
                        f"INTENDED_LIVE={intended_live} DRY_RUN={dry_run} LIVE_TRADING_ENABLED={live_trading}"
                    )
                
                logger.info(
                    "[ORDER_READY] code=%s side=%s qty=%s price=%s tr_id=%s ord_dvsn=%s DRY_RUN=%s LIVE=%s FORCE_RUN=%s INTENDED_LIVE=%s body=%s",
                    body.get("PDNO"),
                    "SELL" if is_sell else "BUY",
                    body.get("ORD_QTY"),
                    body.get("ORD_UNPR"),
                    tr_id,
                    ord_dvsn,
                    dry_run,
                    live_trading,
                    force_run,
                    intended_live,
                    log_body_masked,
                )
                
                # ✅ ORDER_SENT 로그: 실제 주문 발생 증거
                logger.warning(
                    "[ORDER_SENT] LIVE=%s dry_run=%s code=%s side=%s qty=%s price=%s tr_id=%s ord_dvsn=%s",
                    intended_live,
                    dry_run,
                    body.get("PDNO"),
                    "SELL" if is_sell else "BUY",
                    body.get("ORD_QTY"),
                    body.get("ORD_UNPR"),
                    tr_id,
                    ord_dvsn,
                )
                
                # ✅ ORDER_SENT DB 이벤트 저장
                try:
                    run_id = os.getenv("TRADER_RUN_ID", "unknown")
                    emit_event(
                        as_of=datetime.now(pytz.timezone("Asia/Seoul")).date().isoformat(),
                        event="ORDER_SENT",
                        code=body.get("PDNO"),
                        side="SELL" if is_sell else "BUY",
                        qty=body.get("ORD_QTY"),
                        price=body.get("ORD_UNPR"),
                        tr_id=tr_id,
                        ord_dvsn=ord_dvsn,
                        kis_env=self.env,
                        run_id=run_id,
                        intended_live=intended_live,
                        dry_run=dry_run,
                    )
                except Exception as exc:
                    logger.warning("[ORDER_SENT][EVENT_FAIL] %s", exc)

                # Only errors proven to occur before the broker HTTP boundary may
                # be retried here. Once POST may have reached KIS, the economic
                # order is fenced for reconciliation and is never re-submitted.
                for attempt in range(1, 4):
                    try:
                        resp = self._safe_request(
                            "POST",
                            url,
                            headers=headers,
                            data=_json_dumps(body).encode("utf-8"),
                        )
                    except Exception as e:
                        if _selected_transport is not None:
                            raise KisOrderOutcomeUnknown("DA_SELECTED_ORDER_ATTEMPT_UNCERTAIN") from None
                        if is_kr_order_submit_outcome_ambiguous(e):
                            logger.critical(
                                "[ORDER_SUBMIT_UNRESOLVED] code=%s side=%s tr_id=%s ord_dvsn=%s "
                                "attempt=%s action=NO_RESUBMIT err=%s",
                                body.get("PDNO"), "SELL" if is_sell else "BUY",
                                tr_id, ord_dvsn, attempt, e,
                            )
                            raise
                        if isinstance(e, (KisAuthError, KisPermanentError)):
                            logger.error(
                                "[ORDER_EXPLICIT_REJECT] code=%s side=%s tr_id=%s ord_dvsn=%s "
                                "attempt=%s action=NO_RESUBMIT err=%s",
                                body.get("PDNO"), "SELL" if is_sell else "BUY",
                                tr_id, ord_dvsn, attempt, e,
                            )
                            raise
                        if not isinstance(e, KisTemporaryError):
                            raise
                        # Classifier false + KisTemporaryError means the request
                        # is proven pre-submit (deadline/gate/hashkey path).
                        last_err = e
                        if attempt >= 3:
                            break
                        backoff = min(0.6 * (1.7 ** (attempt - 1)), 5.0) + random.uniform(0, 0.35)
                        logger.warning(
                            "[ORDER_PRE_SUBMIT_RETRY] code=%s side=%s tr_id=%s ord_dvsn=%s "
                            "attempt=%s sleep=%.2f err=%s",
                            body.get("PDNO"), "SELL" if is_sell else "BUY",
                            tr_id, ord_dvsn, attempt, backoff, e,
                        )
                        time.sleep(backoff)
                        continue

                    try:
                        data = resp.json()
                    except Exception as json_err:
                        raise KisOrderOutcomeUnknown(
                            "KR_ORDER_RESPONSE_JSON_UNPARSEABLE_AFTER_POST "
                            f"status={getattr(resp, 'status_code', None)} "
                            f"tr_id={tr_id} ord_dvsn={ord_dvsn} "
                            f"err={type(json_err).__name__}"
                        ) from json_err

                    if resp.status_code == 200 and data.get("rt_cd") == "0":
                        logger.info(
                            f"[ORDER_OK] tr_id={tr_id} ord_dvsn={ord_dvsn} output={data.get('output')}"
                        )
                        logger.info(
                            "[ORDER_ACK_ONLY] code=%s side=%s tr_id=%s ord_dvsn=%s action=WAIT_FOR_RECONCILIATION",
                            body.get("PDNO"),
                            "SELL" if is_sell else "BUY",
                            tr_id,
                            ord_dvsn,
                        )
                        return data

                    msg_cd = data.get("msg_cd", "")
                    msg1 = data.get("msg1", "")
                    # A valid broker response with rt_cd != 0 is explicit
                    # rejection evidence. Do not transform gateway/business
                    # rejects into another economic order (different TR/ORD_DVSN).
                    if msg_cd == "IGW00008" or "MCA" in msg1 or resp.status_code >= 500:
                        logger.error(
                            "[ORDER_FAIL_GATEWAY] code=%s tr_id=%s ord_dvsn=%s "
                            "attempt=%s resp=%s action=NO_RESUBMIT",
                            body.get("PDNO"), tr_id, ord_dvsn, attempt, data,
                        )
                        return data

                    logger.error(
                        "[ORDER_FAIL_BIZ] code=%s tr_id=%s ord_dvsn=%s msg_cd=%s msg1=%s resp=%s",
                        body.get("PDNO"),
                        tr_id,
                        ord_dvsn,
                        msg_cd,
                        msg1,
                        data,
                    )
                    blocked = _is_order_disallowed(data)
                    if blocked:
                        _mark_order_blocked(blocked, now)
                    return data

                logger.warning(f"[ORDER_FALLBACK] tr_id={tr_id} ord_dvsn={ord_dvsn} 실패 → 다음 방식 시도")

        raise Exception(f"주문 실패: {last_err}")

    # -------------------------------
    # 매수/매도 (기본)
    # -------------------------------
    def buy_stock_market(self, pdno: str, qty: int) -> Optional[dict]:
        logger.info("[KIS][ORDER][REQUEST] type=MARKET side=BUY code=%s qty=%s price=0", pdno, qty)
        requested_qty = int(qty or 0)
        body = {
            "CANO": self.CANO,
            "ACNT_PRDT_CD": self.ACNT_PRDT_CD,
            "PDNO": safe_strip(pdno),
            "ORD_QTY": str(int(qty)),
            "ORD_DVSN": "01",  # 시장가
            "ORD_UNPR": "0",
        }
        response = self._order_cash(body, is_sell=False)
        response = _attach_order_execution_meta(
            response,
            side="BUY",
            code=safe_strip(pdno),
            requested_qty=requested_qty,
            submitted_qty=requested_qty,
            sellable_qty=requested_qty,
            kis_env=self.env,
        )
        masked = mask_order_response(response)
        logger.info(
            "[KIS][ORDER][RESPONSE] type=MARKET side=BUY code=%s rt_cd=%s msg_cd=%s msg1=%s odno=%s",
            pdno,
            masked.get("rt_cd"),
            masked.get("msg_cd"),
            masked.get("msg1"),
            masked.get("odno"),
        )
        return response

    def sell_stock_market(self, pdno: str, qty: int) -> Optional[dict]:
        requested_qty = int(qty or 0)
        # --- 강화된 사전점검: 보유수량 우선 ---
        # This is strictly BEFORE the broker order HTTP boundary. Do not
        # classify a balance-budget failure here as an uncertain broker ACK.
        try:
            pos = self.get_positions() or []
        except KisBalanceUnavailable as exc:
            raise KisOrderPreSubmitBlocked(
                "KR_SELL_PRECHECK_PROVEN_BEFORE_ORDER_HTTP: " + str(exc)
            ) from exc
        hldg = 0
        ord_psbl = 0
        for r in pos:
            if safe_strip(r.get("pdno")) == safe_strip(pdno):
                hldg = int(float(r.get("hldg_qty", "0")))
                ord_psbl = int(float(r.get("ord_psbl_qty", "0")))
                break

        sell_qty = min(max(0, int(qty or 0)), max(0, hldg), max(0, ord_psbl))
        logger.info(
            "[SELLABLE][CHECK] code=%s holding_qty=%s orderable_qty=%s strategy_qty=%s sell_qty=%s",
            safe_strip(pdno),
            hldg,
            ord_psbl,
            int(qty or 0),
            sell_qty,
        )
        if sell_qty <= 0:
            return {
                "status": "SKIPPED",
                "rt_cd": "1",
                "msg_cd": "NO_SELLABLE_QTY",
                "msg1": "sellable quantity is zero",
                "blocked": True,
                "skip_reason": "NO_SELLABLE_QTY",
                "pdno": safe_strip(pdno),
                "hldg_qty": hldg,
                "ord_psbl_qty": ord_psbl,
            }

        if qty > sell_qty:
            logger.warning(
                f"[SELL_PRECHECK] 수량 보정: req={qty} -> sellable={sell_qty} (hldg={hldg}, ord_psbl={ord_psbl})"
            )
            qty = sell_qty

        # --- 중복 매도 방지(메모리 기반) ---
        now_ts = time.time()
        with self._recent_sells_lock:
            last = self._recent_sells.get(pdno)
            if last and (now_ts - last) < self._recent_sells_cooldown:
                logger.warning(
                    f"[SELL_DUP_BLOCK] 최근 매도 기록으로 중복 매도 차단 pdno={pdno} "
                    f"last={last} age={now_ts-last:.1f}s"
                )
                return {"status": "SKIPPED", "skip_reason": "DUP_BLOCK"}

        body = {
            "CANO": self.CANO,
            "ACNT_PRDT_CD": self.ACNT_PRDT_CD,
            "PDNO": safe_strip(pdno),
            "SLL_TYPE": "01",  # 일반매도
            "ORD_QTY": str(int(qty)),
            "ORD_DVSN": "01",
            "ORD_UNPR": "0",
            "EXCG_ID_DVSN_CD": "KRX",
        }
        resp = self._order_cash(body, is_sell=True)
        resp = _attach_order_execution_meta(
            resp,
            side="SELL",
            code=safe_strip(pdno),
            requested_qty=requested_qty,
            submitted_qty=int(qty or 0),
            sellable_qty=int(sell_qty or 0),
            kis_env=self.env,
        )
        if resp and isinstance(resp, dict) and resp.get("rt_cd") == "0":
            with self._recent_sells_lock:
                self._recent_sells[pdno] = time.time()
                cutoff = time.time() - (self._recent_sells_cooldown * 5)
                keys_to_del = [k for k, v in self._recent_sells.items() if v < cutoff]
                for k in keys_to_del:
                    del self._recent_sells[k]
        return resp

    def buy_stock_limit(self, pdno: str, qty: int, price: int) -> Optional[dict]:
        from trader.config import get_live_gate_status_fresh
        raw_price = float(price or 0)
        # KODEX Leverage 122630 is an ETF: unlike ordinary KRX equities,
        # ETF limits >=2,000 KRW use a flat 5 KRW quotation unit. Do not
        # force its 55,215-KRW native limit to the stock 55,300-KRW tick.
        # Explicit symbol scope prevents changing any PB1 stock price policy.
        is_kr_inf_etf = safe_strip(pdno).removeprefix("A").zfill(6) == "122630"
        if is_kr_inf_etf:
            normalized_price, tick_size = normalize_kr_etf_order_price(raw_price, side="BUY")
        else:
            normalized_price, tick_size = _normalize_kr_order_price(raw_price, side="BUY")
        if int(round(raw_price)) != int(normalized_price):
            logger.info(
                "[ORDER][PRICE_NORMALIZE] code=%s side=BUY raw=%s normalized=%s tick=%s source=pre_kis_final",
                pdno, int(round(raw_price)), normalized_price, tick_size,
            )
        assert isinstance(normalized_price, int) and normalized_price > 0 and normalized_price % tick_size == 0
        price = normalized_price
        gate = get_live_gate_status_fresh(reason="kis_order_cash")
        logger.info(
            "[ORDER][WRAPPER][ENTER] func=buy_stock_limit code=%s qty=%s price=%s allow_live_gate=%s force_block_live=%s reason=%s NO_TRADE=%s",
            pdno, qty, price, int(gate.allow_live_gate), int(gate.force_block_live), gate.reason, os.getenv("NO_TRADE", "0")
        )
        if gate.force_block_live or not gate.allow_live_gate:
            logger.warning(
                "[ORDER][BLOCKED] reason=%s code=%s side=BUY qty=%s gate_window=%s gate_now=%s",
                gate.reason, pdno, qty, gate.window, gate.now_kst.isoformat(),
            )
            return {"blocked": True, "reason": gate.reason, "rt_cd": "1", "msg_cd": "LIVE_GATE_BLOCKED", "msg1": gate.reason}
        _assert_orders_allowed("buy_stock_limit")
        
        # ✅ NO_TRADE 가드: 주문 차단 모드일 때 실제 주문 전송 차단 (intent는 저장됨)
        if os.getenv("NO_TRADE", "0") == "1":
            logger.warning(
                "[NO_TRADE] blocked order submit (test mode) - intent only. code=%s side=BUY qty=%s price=%s",
                pdno, qty, price
            )
            return {"blocked": True, "reason": "NO_TRADE", "rt_cd": "1", "msg_cd": "NO_TRADE", "msg1": "NO_TRADE mode - order blocked for testing"}
        
        now = now_kst()
        block_reason = _practice_krx_year_end_order_block(now, self.env) or _order_block_reason(now)
        if block_reason:
            logger.warning("[ORDER_BLOCK] %s code=%s qty=%s", block_reason, pdno, qty)
            return {"rt_cd": "1", "msg_cd": "ORDER_BLOCK", "msg1": block_reason, "output": {}}

        body = {
            "CANO": self.CANO,
            "ACNT_PRDT_CD": self.ACNT_PRDT_CD,
            "PDNO": safe_strip(pdno),
            "ORD_QTY": str(int(qty)),
            "ORD_DVSN": "00",  # 지정가
            "ORD_UNPR": str(int(price)),
            "EXCG_ID_DVSN_CD": "KRX",
        }
        payload_price = int(body["ORD_UNPR"])
        assert isinstance(payload_price, int) and payload_price % tick_size == 0
        hk = self._domestic_cash_order_hashkey(body)
        tr_list = _pick_tr(self.env, "ORDER_BUY")
        if not tr_list:
            raise Exception("ORDER_BUY TR 미구성")
        tr_id = tr_list[0]
        headers = self._headers(tr_id, hk)
        url = f"{API_BASE_URL}/uapi/domestic-stock/v1/trading/order-cash"
        logger.info("[KIS][ORDER][REQUEST] type=LIMIT side=BUY code=%s qty=%s price=%s", pdno, qty, price)
        requested_qty = int(qty or 0)
        self._wait_before_order_submit()
        # [CHG] 안전요청 사용
        resp = self._safe_request(
            "POST", url, headers=headers, data=_json_dumps(body).encode("utf-8"), timeout=(3.0, 7.0)
        )
        data = resp.json()
        masked = mask_order_response(data)
        logger.info(
            "[KIS][ORDER][RESPONSE] type=LIMIT side=BUY code=%s rt_cd=%s msg_cd=%s msg1=%s odno=%s",
            pdno,
            masked.get("rt_cd"),
            masked.get("msg_cd"),
            masked.get("msg1"),
            masked.get("odno"),
        )
        if _is_kis_tick_size_error_body(data):
            logger.error(
                "[KIS][ORDER][PERMANENT_REJECT] code=%s msg_cd=%s msg1=%s",
                pdno, data.get("msg_cd"), data.get("msg1"),
            )
            return {**data, "final_status": "PERMANENT_ORDER_REJECT"}
        data = _attach_order_execution_meta(
            data,
            side="BUY",
            code=safe_strip(pdno),
            requested_qty=requested_qty,
            submitted_qty=requested_qty,
            sellable_qty=requested_qty,
            kis_env=self.env,
        )
        if resp.status_code == 200 and data.get("rt_cd") == "0":
            logger.info(f"[BUY_LIMIT_OK] output={data.get('output')}")
            logger.info(
                "[ORDER_ACK_ONLY] code=%s side=BUY tr_id=%s action=WAIT_FOR_RECONCILIATION",
                pdno, tr_id,
            )
            return data
        logger.error(f"[BUY_LIMIT_FAIL] {data}")
        blocked = _is_order_disallowed(data)
        if blocked:
            _mark_order_blocked(blocked, now)
        # Preserve explicit broker rejection evidence. Returning None collapses
        # a real KIS response into the same shape as a lost ACK.
        return data

    def sell_stock_limit(self, pdno: str, qty: int, price: int) -> Optional[dict]:
        from trader.config import get_live_gate_status_fresh
        gate = get_live_gate_status_fresh(reason="kis_order_cash")
        if gate.force_block_live or not gate.allow_live_gate:
            logger.warning(
                "[ORDER][BLOCKED] reason=%s code=%s side=SELL qty=%s gate_window=%s gate_now=%s",
                gate.reason, pdno, qty, gate.window, gate.now_kst.isoformat(),
            )
            return {"blocked": True, "reason": gate.reason, "rt_cd": "1", "msg_cd": "LIVE_GATE_BLOCKED", "msg1": gate.reason}
        _assert_orders_allowed("sell_stock_limit")
        
        # ✅ NO_TRADE 가드: 주문 차단 모드일 때 실제 주문 전송 차단 (intent는 저장됨)
        if os.getenv("NO_TRADE", "0") == "1":
            logger.warning(
                "[NO_TRADE] blocked order submit (test mode) - intent only. code=%s side=SELL qty=%s price=%s",
                pdno, qty, price
            )
            return {"blocked": True, "reason": "NO_TRADE", "rt_cd": "1", "msg_cd": "NO_TRADE", "msg1": "NO_TRADE mode - order blocked for testing"}
        
        now = now_kst()
        block_reason = _practice_krx_year_end_order_block(now, self.env) or _order_block_reason(now)
        if block_reason:
            logger.warning("[ORDER_BLOCK] %s code=%s qty=%s", block_reason, pdno, qty)
            return {"rt_cd": "1", "msg_cd": "ORDER_BLOCK", "msg1": block_reason, "output": {}}

        # --- 강화된 사전점검: 보유수량 우선 ---
        pos = self.get_positions() or []
        hldg = 0
        ord_psbl = 0
        for r in pos:
            if safe_strip(r.get("pdno")) == safe_strip(pdno):
                hldg = int(float(r.get("hldg_qty", "0")))
                ord_psbl = int(float(r.get("ord_psbl_qty", "0")))
                break

        sell_qty = min(max(0, int(qty or 0)), max(0, hldg), max(0, ord_psbl))
        logger.info(
            "[SELLABLE][CHECK] code=%s holding_qty=%s orderable_qty=%s strategy_qty=%s sell_qty=%s",
            safe_strip(pdno),
            hldg,
            ord_psbl,
            int(qty or 0),
            sell_qty,
        )
        if sell_qty <= 0:
            return {
                "status": "SKIPPED",
                "rt_cd": "1",
                "msg_cd": "NO_SELLABLE_QTY",
                "msg1": "sellable quantity is zero",
                "blocked": True,
                "skip_reason": "NO_SELLABLE_QTY",
                "pdno": safe_strip(pdno),
                "hldg_qty": hldg,
                "ord_psbl_qty": ord_psbl,
            }

        requested_qty = int(qty or 0)
        if qty > sell_qty:
            logger.warning(
                f"[SELL_LIMIT_PRECHECK] 수량 보정: req={qty} -> sellable={sell_qty} "
                f"(hldg={hldg}, ord_psbl={ord_psbl})"
            )
            qty = sell_qty

        # 중복 매도 방지(메모리 기반)
        now_ts = time.time()
        with self._recent_sells_lock:
            last = self._recent_sells.get(pdno)
            if last and (now_ts - last) < self._recent_sells_cooldown:
                logger.warning(
                    f"[SELL_DUP_BLOCK_LIMIT] 최근 매도 기록으로 중복 매도 차단 pdno={pdno} "
                    f"last={last} age={now_ts-last:.1f}s"
                )
                return {"status": "SKIPPED", "skip_reason": "DUP_BLOCK"}

        body = {
            "CANO": self.CANO,
            "ACNT_PRDT_CD": self.ACNT_PRDT_CD,
            "PDNO": safe_strip(pdno),
            "SLL_TYPE": "01",
            "ORD_QTY": str(int(qty)),
            "ORD_DVSN": "00",  # 지정가
            "ORD_UNPR": str(int(price)),
            "EXCG_ID_DVSN_CD": "KRX",
        }
        hk = self._domestic_cash_order_hashkey(body)
        tr_list = _pick_tr(self.env, "ORDER_SELL")
        if not tr_list:
            raise Exception("ORDER_SELL TR 미구성")
        tr_id = tr_list[0]
        headers = self._headers(tr_id, hk)
        url = f"{API_BASE_URL}/uapi/domestic-stock/v1/trading/order-cash"
        self._wait_before_order_submit()
        # [CHG] 안전요청 사용
        resp = self._safe_request(
            "POST", url, headers=headers, data=_json_dumps(body).encode("utf-8"), timeout=(3.0, 7.0)
        )
        data = resp.json()
        data = _attach_order_execution_meta(
            data,
            side="SELL",
            code=safe_strip(pdno),
            requested_qty=requested_qty,
            submitted_qty=int(qty or 0),
            sellable_qty=int(sell_qty or 0),
            kis_env=self.env,
        )
        if resp.status_code == 200 and data.get("rt_cd") == "0":
            logger.info(f"[SELL_LIMIT_OK] output={data.get('output')}")
            logger.info(
                "[ORDER_ACK_ONLY] code=%s side=SELL tr_id=%s action=WAIT_FOR_RECONCILIATION",
                pdno, tr_id,
            )
            with self._recent_sells_lock:
                self._recent_sells[pdno] = time.time()
            return data
        logger.error(f"[SELL_LIMIT_FAIL] {data}")
        blocked = _is_order_disallowed(data)
        if blocked:
            _mark_order_blocked(blocked, now)
        return None

    # -------------------------------
    # 매수/매도 (신규 가드 사용 버전)
    # -------------------------------
    def buy_stock_limit_guarded(self, code: str, qty: int, limit_price: int, **kwargs):
        """
        지정가 매수 시 예수금 부족/과매수 자동 축소 또는 스킵.
        ✅ practice 환경에서는 KIS에게 직접 판단을 맡기고, 내부 가드는 생략.
        """
        # 🔸 모의투자(practice) 계좌에서는 예수금 가드 사용 X → 바로 KIS로 주문
        if self.env == "practice":
            logger.info(
                f"[BUY_GUARD] practice env → guard 생략, 직접 지정가 주문 "
                f"(code={code}, qty={qty}, limit={limit_price})"
            )
            return self.buy_stock_limit(code, qty, limit_price)

        try:
            limit_price = int(limit_price)
        except Exception:
            limit_price = 0
        if limit_price <= 0 or int(qty) <= 0:
            raise ValueError("invalid limit buy params")

        # 기준가격: 지정가와 현재가 중 더 보수적인 값 사용(더 높은 값)
        try:
            cur = self.get_last_price(code)
            ref_px = float(cur) if cur is not None else None
        except Exception:
            ref_px = None
        ref_px = float(limit_price) if ref_px is None else max(float(limit_price), float(ref_px))

        adj_qty = self.affordable_qty(code, ref_px, qty)
        if adj_qty <= 0:
            logger.warning(f"[BUY_GUARD] {code} 예수금 부족 → 매수 스킵 (req={qty}, px={ref_px})")
            return {"rt_cd": "1", "msg1": "INSUFFICIENT_CASH", "output": {}}

        if adj_qty < qty:
            logger.info(f"[BUY_GUARD] {code} 요청 {qty} → 가능한 {adj_qty}로 축소 (px={ref_px})")

        # 기존 지정가 매수 호출
        return self.buy_stock_limit(code, adj_qty, limit_price)

    def buy_stock_market_guarded(self, code: str, qty: int, **kwargs):
        """
        시장가 매수 시 예수금 부족/과매수 자동 축소 또는 스킵.
        ✅ practice 환경에서는 KIS에게 직접 판단을 맡기고, 내부 가드는 생략.
        """
        # 🔸 모의투자(practice) 계좌에서는 예수금 가드 사용 X → 바로 KIS로 주문
        if self.env == "practice":
            logger.info(
                f"[BUY_GUARD] practice env → guard 생략, 직접 시장가 주문 "
                f"(code={code}, qty={qty})"
            )
            return self.buy_stock_market(code, qty)

        try:
            cur = self.get_last_price(code)
            ref_px = float(cur) if cur is not None else 0.0
        except Exception:
            ref_px = 0.0

        if ref_px <= 0:
            snap = self.get_quote_snapshot(code)
            ref_px = float(snap.get("tp") or 0.0)

        adj_qty = self.affordable_qty(code, ref_px, qty)
        if adj_qty <= 0:
            logger.warning(
                f"[BUY_GUARD] {code} 예수금 부족 → 매수 스킵 (req={qty}, px≈{ref_px})"
            )
            return {"rt_cd": "1", "msg1": "INSUFFICIENT_CASH", "output": {}}

        if adj_qty < qty:
            logger.info(
                f"[BUY_GUARD] {code} 요청 {qty} → 가능한 {adj_qty}로 축소 (px≈{ref_px})"
            )

        return self.buy_stock_market(code, adj_qty)

    # --- 호환 셔임(기존 trader.py 호출 대응) ---
    def buy_stock(self, code: str, qty: int, price: Optional[int] = None):
        """기존 코드 호환용."""
        if price is None:
            return self.buy_stock_market(code, qty)
        return self.buy_stock_limit(code, qty, price)

    def sell_stock(self, code: str, qty: int, price: Optional[int] = None):
        """기존 코드 호환용."""
        if price is None:
            return self.sell_stock_market(code, qty)
        return self.sell_stock_limit(code, qty, price)

    # ===== [NEW] 주문 후 확인/보조: 체결 후 잔고 동기화 =====
    def refresh_after_order(self, wait_sec: float = 3.0, max_tries: int = 5) -> dict:
        """
        체결 직후 잔고/현금 재조회 (네트워크/지연 내성).
        - 여러 번(기본 5회) 짧게 시도하여 output1/2가 채워진 시점에 반환
        - 실패 시 마지막 성공 스냅샷 또는 빈 dict
        """
        snap: dict = {}
        tries = max(1, int(max_tries))
        delay = max(0.2, float(wait_sec) / tries)
        for i in range(tries):
            try:
                j = self.inquire_balance_all()
                if j and (j.get("output1") or j.get("output2")):
                    snap = j
                    logger.info("[SYNC] balance refreshed (try=%s)", i + 1)
                    break
            except Exception as e:
                logger.warning("[SYNC] balance refresh failed: %s", e)
            time.sleep(delay)
        return snap

    def check_filled(self, order_resp: Optional[dict]) -> bool:
        """간이 체결 확인: 응답 rt_cd == '0'이면 성공으로 간주."""
        try:
            return bool(order_resp and isinstance(order_resp, dict) and order_resp.get("rt_cd") == "0")
        except Exception:
            return False

    def smoke_test_askbid(self, code: str = "005930") -> bool:
        """
        호가 조회 smoke test: 404 캐시 동작 확인.
        """
        logger.info("[SMOKE][ASKBID] Testing code=%s", code)
        try:
            ask1 = self.get_best_ask(code)
            bid1 = self.get_best_bid(code)
            logger.info("[SMOKE][ASKBID] First call: ask=%.0f bid=%.0f", ask1 or 0, bid1 or 0)
            # 두 번째 호출: 캐시되어 API 호출 안 함
            ask2 = self.get_best_ask(code)
            bid2 = self.get_best_bid(code)
            logger.info("[SMOKE][ASKBID] Second call: ask=%.0f bid=%.0f", ask2 or 0, bid2 or 0)
            # 캐시 상태 확인
            if code in self.askbid_unavailable_cache:
                logger.info("[SMOKE][ASKBID] Cache hit for code=%s", code)
            else:
                logger.info("[SMOKE][ASKBID] No cache for code=%s", code)
            return True
        except Exception as e:
            logger.error("[SMOKE][ASKBID] Failed: %s", repr(e))
            return False


def resolve_kr_balance_fail_soft(exc: BaseException, *, env: str = "practice", stale_cache: dict | None = None) -> dict:
    """Return fail-soft balance policy for KR domestic balance timeout."""
    import logging as _logging, os as _os, time as _time
    _logger = _logging.getLogger(__name__)
    _logger.warning("[KIS][BALANCE][TIMEOUT] endpoint=inquire-balance attempt=%s err=%s", 1, exc)
    allow = (env or "practice").lower() == "practice" and _os.getenv("KR_BALANCE_FAIL_SOFT_IN_PRACTICE", "1") == "1"
    if (env or "").lower() in {"real", "live"}:
        allow = _os.getenv("KR_BALANCE_FAIL_SOFT_IN_REAL", "0") == "1"
    if stale_cache:
        age = int(_time.time() - float(stale_cache.get("cached_at", _time.time()))) if isinstance(stale_cache, dict) else 0
        positions = len(stale_cache.get("positions", [])) if isinstance(stale_cache, dict) else 0
        _logger.warning("[KIS][BALANCE][STALE_CACHE] age_sec=%s positions=%s", age, positions)
        return {"status": "WARN", "reason": "BALANCE_TIMEOUT_STALE_CACHE", "balance": stale_cache, "entry_allowed": False, "exit_allowed": True}
    if allow:
        _logger.warning("[KIS][BALANCE][FAIL_SOFT] env=%s action=entry_block_exit_continue", env)
        _logger.info("[RUN_SUMMARY][RESULT] status=WARN reason=BALANCE_TIMEOUT_FAIL_SOFT")
        return {"status": "WARN", "reason": "BALANCE_TIMEOUT_FAIL_SOFT", "balance": None, "entry_allowed": False, "exit_allowed": True}
    raise exc
