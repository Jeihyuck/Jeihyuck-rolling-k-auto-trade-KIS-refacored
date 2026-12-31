# -*- coding: utf-8 -*-
"""미국주식 Data Provider.

offline 모드에서는 fixture 데이터를 반환한다.
online 모드에서는 KisUSClient를 통해 실제 데이터를 가져온다.
"""
from __future__ import annotations

import logging
import math
import os
from decimal import Decimal, InvalidOperation
from datetime import date, datetime, timedelta, timezone
from typing import Any

from sqlalchemy import text
from trader.us.utils.order_no import normalize_us_order_no

logger = logging.getLogger(__name__)
_DAILY_RAW_KEYS_LOGGED: set[str] = set()


def _get_engine():
    """SQLAlchemy engine 반환."""
    try:
        from trader.db.engine import get_engine as _get_engine_impl
        return _get_engine_impl()
    except ImportError:
        # fallback: no DB available
        return None


def _make_stub_daily(symbol: str, count: int = 60) -> list[dict]:
    """offline/test 용 stub daily price 데이터 (xymd 오름차순)."""
    base_price = 100.0
    prices = []
    try:
        from trader.us.market_calendar import previous_completed_us_session, is_us_trading_day
        d = previous_completed_us_session(date.today() + timedelta(days=1))
        dates = []
        cur = d
        while len(dates) < count:
            if is_us_trading_day(cur):
                dates.append(cur)
            cur -= timedelta(days=1)
        dates = list(reversed(dates))
    except Exception:
        d = date.today()
        dates = [d - timedelta(days=count - i - 1) for i in range(count)]
    for i, bar_date in enumerate(dates):
        idx = count - i - 1
        price = base_price * (1 + 0.001 * idx)
        prices.append({
            "xymd": bar_date.strftime("%Y%m%d"),
            "clos": f"{price:.2f}",
            "open": f"{price * 0.99:.2f}",
            "high": f"{price * 1.01:.2f}",
            "low": f"{price * 0.98:.2f}",
            "tvol": "1000000",
            "symbol": symbol,
        })
    # 반드시 오름차순 반환 (전략 코드가 closes[-1]을 최신가로 가정)
    return sorted(prices, key=lambda r: str(r.get("xymd", "")))


def _make_stub_price(symbol: str) -> dict:
    """offline/test 용 stub current price."""
    return {
        "last": "100.00",
        "open": "99.00",
        "high": "101.00",
        "low": "98.00",
        "tvol": "1000000",
        "symbol": symbol,
    }


def _safe_int(val: Any, default: int = 0) -> int:
    """숫자/문자열을 안전하게 int로 변환 (콤마, None, 빈 문자열 처리)."""
    if val is None or val == "" or val == "-":
        return default
    if isinstance(val, int):
        return val
    if isinstance(val, float):
        return int(val)
    if isinstance(val, str):
        cleaned = val.replace(",", "").strip()
        if not cleaned or cleaned == "-":
            return default
        try:
            return int(float(cleaned))
        except (ValueError, TypeError):
            return default
    return default


def _is_valid_nonnegative_integral_qty(val: Any) -> bool:
    """Validate explicit broker quantity evidence without coercing bad data to zero."""
    try:
        if val is None or isinstance(val, bool):
            return False
        cleaned = str(val).replace(",", "").strip()
        if not cleaned or cleaned == "-":
            return False
        qty = Decimal(cleaned)
        return bool(qty.is_finite() and qty >= 0 and qty == qty.to_integral_value())
    except (InvalidOperation, ValueError, TypeError):
        return False


def _safe_float(val: Any, default: float = 0.0) -> float:
    """숫자/문자열을 안전하게 float로 변환 (콤마, None, 빈 문자열 처리)."""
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


def _get_first_valid(row: dict, keys: tuple[str, ...], default: Any = None, *, positive_numeric: bool = False) -> Any:
    """row에서 여러 key 후보 중 첫 번째로 존재하는 값을 반환.

    positive_numeric=True이면 None/blank/0은 결측으로 간주하고 다음 후보를 탐색한다.
    """
    for k in keys:
        if k in row:
            val = row[k]
            if val is None or val == "":
                continue
            if positive_numeric and _safe_float(val, 0.0) <= 0:
                continue
            return val
    return default


# KIS raw 필드 후보 정의
_CLOSE_KEYS = ("clos", "close", "stck_clpr", "ovrs_nmix_prpr", "prpr", "last", "price")
_OPEN_KEYS = ("open", "ovrs_nmix_oprc", "stck_oprc")
_HIGH_KEYS = ("high", "ovrs_nmix_hgpr", "stck_hgpr")
_LOW_KEYS = ("low", "ovrs_nmix_lwpr", "stck_lwpr")
_VOLUME_KEYS = (
    "volume", "vol", "tvol", "acml_vol",
    "cntg_vol", "trqu", "tvol_qty", "ovrs_vol",
)
_VALUE_KEYS = ("value", "amount", "acml_tr_pbmn")
_DATE_KEYS = ("xymd", "date", "stck_bsop_date", "bas_dt", "trad_dvsn")


def _daily_ohlc_price(value: Any) -> float | None:
    """Positive finite completed-bar price, including PostgreSQL NUMERIC.

    SQLAlchemy/psycopg return NUMERIC as Decimal. The general parser does not
    accept Decimal, which silently converted DB high/low/open to zero while
    the string clos/tvol aliases still passed the daily-history check.
    Never infer a missing OHLC field from close or a fabricated value.
    Keep this conversion at the daily-bar boundary, not the order router.
    """
    if isinstance(value, bool):
        return None
    try:
        price = float(value) if isinstance(value, Decimal) else _safe_float(value)
    except (ValueError, TypeError, ArithmeticError, OverflowError):
        return None
    return price if math.isfinite(price) and price > 0 else None


def normalize_daily_row(row: dict) -> dict:
    """KIS raw 일봉 row를 표준 OHLCV dict로 정규화.

    close/open/high/low/volume/date 표준 필드를 보장한다.
    KIS raw 필드 후보를 모두 지원하며, 숫자는 comma 제거 후 float/int로 변환한다.
    """
    close_raw = _get_first_valid(row, _CLOSE_KEYS)
    open_raw = _get_first_valid(row, _OPEN_KEYS)
    high_raw = _get_first_valid(row, _HIGH_KEYS)
    low_raw = _get_first_valid(row, _LOW_KEYS)
    volume_raw = _get_first_valid(row, _VOLUME_KEYS, positive_numeric=True)
    value_raw = _get_first_valid(row, _VALUE_KEYS, positive_numeric=True)
    date_raw = _get_first_valid(row, _DATE_KEYS)

    close_val = _daily_ohlc_price(close_raw)
    open_val = _daily_ohlc_price(open_raw)
    high_val = _daily_ohlc_price(high_raw)
    low_val = _daily_ohlc_price(low_raw)
    volume_val = _safe_int(volume_raw) if volume_raw is not None else 0
    value_val = _safe_float(value_raw) if value_raw is not None else None

    result = dict(row)  # 원본 필드 보존 (기존 코드 호환)
    result["close"] = close_val
    result["open"] = open_val
    result["high"] = high_val
    result["low"] = low_val
    result["volume"] = volume_val
    if value_val is not None:
        result["value"] = value_val
        result["amount"] = value_val
    result["date"] = str(date_raw) if date_raw is not None else None
    # 하위 호환: clos / tvol 필드도 정규화 값으로 갱신
    if close_val is not None:
        result["clos"] = str(close_val)
    result["tvol"] = str(volume_val)
    return result


def _copy_completed_daily_result(result: dict) -> dict:
    """Fast defensive copy for flat OHLCV rows; preserve nested data isolation."""
    from copy import deepcopy
    scalar_types = {str, int, float, bool, type(None), date, datetime, Decimal}
    rows = result.get("rows")
    if type(rows) is not list:
        return deepcopy(result)
    if any(type(value) not in scalar_types
           for key, value in result.items() if key != "rows"):
        return deepcopy(result)
    if any(type(row) is not dict or any(type(value) not in scalar_types
                                      for value in row.values()) for row in rows):
        return deepcopy(result)
    return {**result, "rows": [row.copy() for row in rows]}


def normalize_daily_rows(symbol: str, rows: list[dict]) -> list[dict]:
    """일봉 row list를 정규화하고 필수 로그를 남긴다."""
    rows_raw = len(rows)
    if rows and symbol not in _DAILY_RAW_KEYS_LOGGED:
        _DAILY_RAW_KEYS_LOGGED.add(symbol)
        logger.info(
            "[US_DATA_PROVIDER][DAILY_RAW_KEYS] symbol=%s keys=%s",
            symbol,
            sorted(str(k) for k in rows[0].keys()),
        )
    normalized = [normalize_daily_row(r) for r in rows]
    rows_norm = len(normalized)
    close_nonnull = sum(1 for r in normalized if r.get("close") is not None and r["close"] > 0)
    volume_nonnull = sum(1 for r in normalized if r.get("volume") is not None and r["volume"] > 0)
    logger.info(
        "[US_DATA_PROVIDER][DAILY_NORMALIZE] symbol=%s rows_raw=%d rows_norm=%d"
        " close_nonnull=%d volume_nonnull=%d",
        symbol,
        rows_raw,
        rows_norm,
        close_nonnull,
        volume_nonnull,
    )
    return normalized


def normalize_us_balance(raw: dict) -> dict:
    """KIS 해외잔고 응답을 표준 positions 형태로 정규화.
    
    참고: 한국장 kis_wrapper._normalize_balance_snapshot 패턴을 미국장에 이식.
    
    Args:
        raw: KIS get_us_balance() raw response
    
    Returns:
        {
            "positions": [...],
            "total_pvs": str,
            "output1": [...],
            "output2": {...},
            "raw_balance": {...},
            "raw_output1_count": int,
            "normalized_position_count": int,
            "position_symbols": list[str],
            "balance_parse_status": "OK"|"ERROR",
            "balance_parse_error": str|None,
            "queried_exchanges": list[str],
            "exchange_result_counts": dict,
        }
    """
    result = {
        "positions": [],
        # Backward-compatible holdings market-value alias.  This is NOT broker
        # account equity and must never be used as an account/NAV denominator.
        "total_pvs": "0",
        "total_pvs_source": "none",
        "total_pvs_semantics": "holdings_market_value_usd",
        "holdings_market_value_usd": 0.0,
        "holdings_market_value_source": "none",
        "account_equity_usd": None,
        "account_equity_source": "unavailable_from_current_kis_balance_contract",
        "output1": [],
        "output2": {},
        "raw_balance": raw,
        "raw_output1_count": 0,
        "normalized_position_count": 0,
        "position_symbols": [],
        "balance_parse_status": "OK",
        "balance_parse_error": None,
        "queried_exchanges": raw.get("queried_exchanges", []),
        "exchange_result_counts": raw.get("exchange_result_counts", {}),
        "failed_exchanges": raw.get("failed_exchanges", {}),
        "balance_complete": raw.get("balance_complete", True),
        "balance_authoritative": raw.get("balance_authoritative", True),
    }
    
    # raw validation
    if not isinstance(raw, dict):
        result["balance_parse_status"] = "ERROR"
        result["balance_parse_error"] = "raw_not_dict"
        logger.error("[US_BALANCE][PARSE_ERROR] error=raw_not_dict type=%s", type(raw).__name__)
        return result
    
    # rt_cd check
    rt_cd = raw.get("rt_cd")
    if rt_cd is not None and str(rt_cd) != "0":
        result["balance_parse_status"] = "ERROR"
        result["balance_parse_error"] = f"rt_cd_not_zero rt_cd={rt_cd}"
        logger.error("[US_BALANCE][PARSE_ERROR] error=rt_cd_not_zero rt_cd=%s", rt_cd)
        return result
    
    # output1 normalize
    output1 = raw.get("output1")
    if output1 is None:
        output1 = []
    elif isinstance(output1, dict):
        output1 = [output1]
    elif not isinstance(output1, list):
        output1 = []
    
    # output2 normalize
    output2 = raw.get("output2")
    if output2 is None:
        output2 = {}
    elif isinstance(output2, list):
        output2 = output2[0] if output2 and isinstance(output2[0], dict) else {}
    elif not isinstance(output2, dict):
        output2 = {}
    
    result["output1"] = output1
    result["output2"] = output2
    result["raw_output1_count"] = len(output1)
    
    # Log raw structure
    logger.info(
        "[US_BALANCE][RAW] output1_count=%d output2_type=%s keys=%s",
        len(output1),
        type(output2).__name__,
        sorted(output2.keys()) if isinstance(output2, dict) else [],
    )
    
    # output1 → positions 변환
    positions = []
    for row in output1:
        if not isinstance(row, dict):
            continue
        
        # symbol
        symbol_candidates = ("ovrs_pdno", "pdno", "PDNO", "symbol", "item_cd", "prdt_code")
        symbol = _get_first_valid(row, symbol_candidates)
        if not symbol:
            continue
        symbol = str(symbol).strip().upper()
        if not symbol:
            continue
        
        # name
        name_candidates = ("ovrs_item_name", "prdt_name", "item_name", "hts_kor_isnm", "name")
        name = _get_first_valid(row, name_candidates, symbol)
        
        # exchange (raw → normalized)
        exchange_candidates = ("ovrs_excg_cd", "tr_mket_name", "exchange", "excd")
        raw_exchange = _get_first_valid(row, exchange_candidates, "NASD")
        raw_exchange_str = str(raw_exchange)
        
        # Normalize exchange to standard format (NASD → NASDAQ, etc.)
        from trader.us.symbols import normalize_us_exchange
        try:
            exchange = normalize_us_exchange(raw_exchange_str)
        except ValueError as exc:
            logger.warning(
                "[US_BALANCE][EXCHANGE_NORMALIZE_FAILED] symbol=%s raw_exchange=%s error=%s, defaulting to NASDAQ",
                symbol, raw_exchange_str, exc
            )
            exchange = "NASDAQ"
        
        # qty
        qty_candidates = ("ovrs_cblc_qty", "cblc_qty", "hldg_qty", "qty", "ord_psbl_qty")
        qty_raw = _get_first_valid(row, qty_candidates, "0")
        qty = _safe_int(qty_raw, 0)
        
        # qty <= 0 제외
        if qty <= 0:
            continue
        
        # orderable_qty
        orderable_qty_candidates = ("ord_psbl_qty", "sll_psbl_qty", "orderable_qty", "ovrs_cblc_qty")
        orderable_qty_raw = _get_first_valid(row, orderable_qty_candidates, str(qty))
        orderable_qty = _safe_int(orderable_qty_raw, qty)
        
        # avg_price_usd
        avg_price_candidates = ("pchs_avg_pric", "pchs_avg_price", "avg_price", "avg_price_usd")
        avg_price_raw = _get_first_valid(row, avg_price_candidates, "0")
        avg_price_usd = _safe_float(avg_price_raw, 0.0)
        
        # current_price_usd
        current_price_candidates = ("now_pric2", "ovrs_now_pric", "bass_pric", "last", "current_price")
        current_price_raw = _get_first_valid(row, current_price_candidates, "0")
        current_price_usd = _safe_float(current_price_raw, 0.0)
        
        # market_value_usd
        market_value_candidates = ("ovrs_stck_evlu_amt", "frcr_evlu_amt2", "evlu_amt", "market_value_usd")
        market_value_raw = _get_first_valid(row, market_value_candidates, "0")
        market_value_usd = _safe_float(market_value_raw, 0.0)
        
        # buy_amount_usd
        buy_amount_candidates = ("frcr_pchs_amt1", "pchs_amt", "buy_amount_usd")
        buy_amount_raw = _get_first_valid(row, buy_amount_candidates, "0")
        buy_amount_usd = _safe_float(buy_amount_raw, 0.0)
        
        # pnl_usd
        pnl_candidates = ("frcr_evlu_pfls_amt", "evlu_pfls_amt", "ovrs_stck_evlu_pfls_amt", "pnl_usd")
        pnl_raw = _get_first_valid(row, pnl_candidates, "0")
        pnl_usd = _safe_float(pnl_raw, 0.0)
        
        # pnl_rate
        pnl_rate_candidates = ("evlu_pfls_rt", "pnl_rate", "prls_rt")
        pnl_rate_raw = _get_first_valid(row, pnl_rate_candidates, "0")
        pnl_rate = _safe_float(pnl_rate_raw, 0.0)

        # exit contract 강화: entry_price alias
        # avg_price_usd가 0이면 buy_amount_usd / qty로 보완
        _resolved_avg_price = avg_price_usd
        _entry_price_source: str | None = None
        if _resolved_avg_price > 0:
            _entry_price_source = "kis_avg_price_usd"
        elif buy_amount_usd > 0 and qty > 0:
            _resolved_avg_price = buy_amount_usd / qty
            _entry_price_source = "kis_buy_amount_usd"

        # orderable_qty fallback 로그
        orderable_source = "kis_ord_psbl_qty"
        if orderable_qty == qty and not _get_first_valid(
            row,
            ("ord_psbl_qty", "sll_psbl_qty", "sellable_qty", "orderable_qty"),
        ):
            orderable_source = "qty_fallback"

        logger.info(
            "[US_BALANCE][POSITION] symbol=%s qty=%s orderable_qty=%s"
            " avg_price=%.4f current=%.4f source=%s",
            symbol,
            qty,
            orderable_qty,
            avg_price_usd,
            current_price_usd,
            orderable_source,
        )

        snapshot_asof = datetime.now(timezone.utc).isoformat()
        lifecycle_id = str(row.get("position_lifecycle_id") or row.get("lifecycle_id") or "").strip()
        positions.append({
            "symbol": symbol,
            "name": str(name),
            "exchange": exchange,  # Normalized (NASDAQ, NYSE, AMEX)
            "raw_exchange": raw_exchange_str,  # Preserve original KIS code
            "qty": qty,
            # KIS 매도가능수량 계열 — SELL qty guard 가 사용
            "holding_qty": qty,
            "orderable_qty": orderable_qty,
            "sellable_qty": orderable_qty,
            "avg_price_usd": avg_price_usd,
            "broker_avg_price": _resolved_avg_price if _resolved_avg_price > 0 else None,
            "broker_avg_price_source": "kis_pchs_avg_pric" if avg_price_usd > 0 else "kis_buy_amount_div_qty" if _resolved_avg_price > 0 else None,
            "broker_avg_price_currency": "USD",
            "broker_avg_price_asof": snapshot_asof,
            "authoritative_positions": True,
            "position_lifecycle_id": lifecycle_id or None,
            "current_price_usd": current_price_usd,
            "market_value_usd": market_value_usd,
            "buy_amount_usd": buy_amount_usd,
            "pnl_usd": pnl_usd,
            "pnl_rate": pnl_rate,
            # exit contract aliases
            "entry_price": _resolved_avg_price if _resolved_avg_price > 0 else None,
            "avg_cost": _resolved_avg_price if _resolved_avg_price > 0 else None,
            "current_px": current_price_usd if current_price_usd > 0 else None,
            "unrealized_pnl_usd": pnl_usd,
            "entry_price_source": _entry_price_source,
            "balance_source": "kis_balance_authoritative",
            "raw": row,
        })

    # Holdings market value only.  KIS overseas inquire-balance output2 fields
    # available in this production contract are PnL/return aggregates, not a
    # proven cash+securities account-equity field.  Keep the legacy total_pvs
    # alias for compatibility but make its semantics explicit.
    if positions:
        holdings_market_value = sum(p["market_value_usd"] for p in positions)
        result["total_pvs"] = str(holdings_market_value)
        result["total_pvs_source"] = "positions_market_value_sum"
        result["holdings_market_value_usd"] = holdings_market_value
        result["holdings_market_value_source"] = "positions_market_value_sum"
        logger.info(
            "[US_BALANCE][SUMMARY] total_pvs_source=%s total_pvs=%.2f semantics=holdings_market_value_usd positions=%d",
            result["total_pvs_source"],
            holdings_market_value,
            len(positions),
        )
    else:
        result["total_pvs"] = "0"
        result["total_pvs_source"] = "zero_no_positions"
        result["holdings_market_value_usd"] = 0.0
        result["holdings_market_value_source"] = "zero_no_positions"
        logger.info("[US_BALANCE][SUMMARY] total_pvs_source=zero_no_positions semantics=holdings_market_value_usd")
    
    # pnl_usd 별도 추출
    pnl_candidates = (
        "tot_evlu_pfls_amt",    # 총평가손익금액
        "frcr_evlu_pfls_amt",   # 외화평가손익금액
        "tot_pfls_amt",         # 총손익금액
    )
    pnl_val = _get_first_valid(output2, pnl_candidates, "0")
    result["pnl_usd"] = str(_safe_float(pnl_val, 0.0))
    
    result["positions"] = positions
    result["normalized_position_count"] = len(positions)
    result["position_symbols"] = [p["symbol"] for p in positions]
    
    # Log normalized result
    if positions:
        logger.info(
            "[US_BALANCE][NORMALIZED] positions=%d symbols=%s",
            len(positions),
            ",".join(result["position_symbols"]),
        )
    else:
        logger.info("[US_BALANCE][NORMALIZED] positions=0")
    
    # Contract error: raw_output1_count > 0 but normalized_position_count == 0
    if result["raw_output1_count"] > 0 and result["normalized_position_count"] == 0:
        result["balance_parse_status"] = "CONTRACT_ERROR"
        result["balance_parse_error"] = "raw_output1_nonzero_positions_zero"
        logger.error(
            "[US_BALANCE][CONTRACT_ERROR] raw_output1_count=%d normalized_position_count=0",
            result["raw_output1_count"],
        )
    
    return result

def normalize_us_order_status_row(row: dict) -> dict:
    """Normalize KIS US order/fill status fields for timeout replay."""
    order_no = str(_get_first_valid(row, ("order_no", "odno", "ODNO"), "") or "").strip()
    symbol = str(_get_first_valid(row, ("symbol", "pdno", "PDNO"), "") or "").strip().upper()
    side_raw = str(_get_first_valid(row, ("side", "sll_buy_dvsn_cd", "SLL_BUY_DVSN_CD"), "") or "").upper()
    side = "BUY" if side_raw in {"BUY", "02", "B"} else "SELL" if side_raw in {"SELL", "01", "S"} else side_raw
    requested_raw = _get_first_valid(
        row, ("requested_qty", "qty", "ord_qty", "ft_ord_qty", "ORD_QTY"), None
    )
    fill_qty_keys = ("filled_qty", "ft_ccld_qty", "ccld_qty", "tot_ccld_qty")
    filled_qty_raw_present = any(
        key in row and row.get(key) not in (None, "")
        for key in fill_qty_keys
    )
    filled_raw = _get_first_valid(row, fill_qty_keys, None)
    filled_qty_present = bool(
        filled_qty_raw_present
        and _is_valid_nonnegative_integral_qty(filled_raw)
    )
    remaining_raw = _get_first_valid(
        row, ("remaining_qty", "nccs_qty", "rmn_qty"), None
    )
    remaining_qty_present = bool(
        remaining_raw is not None
        and _is_valid_nonnegative_integral_qty(remaining_raw)
    )
    quantity_error = None
    for label, raw_value in (
        ("requested_qty", requested_raw),
        ("filled_qty", filled_raw),
        ("remaining_qty", remaining_raw),
    ):
        if raw_value is not None and not _is_valid_nonnegative_integral_qty(raw_value):
            quantity_error = f"invalid_{label}"
            break

    requested = _safe_int(requested_raw, 0)
    filled = _safe_int(filled_raw, 0) if filled_qty_present else None
    filled_for_status = int(filled or 0)
    remaining = (
        _safe_int(remaining_raw, 0)
        if remaining_raw is not None
        else max(0, requested - filled_for_status)
    )
    raw_status = str(_get_first_valid(row, ("status", "ord_dvsn_name", "ord_sttus", "rjct_rson"), "") or "").upper()
    if "REJECT" in raw_status or "거부" in raw_status:
        status = "REJECTED"
    elif "CANCEL" in raw_status or "취소" in raw_status:
        status = "CANCELLED"
    elif requested and filled_for_status >= requested:
        status = "FILLED"
    elif filled_for_status > 0:
        status = "PARTIALLY_FILLED"
    elif requested > 0 and remaining > 0:
        status = "OPEN"
    elif order_no:
        status = "ACK_PENDING"
    else:
        status = "UNKNOWN"
    trade_date_raw = str(_get_first_valid(row, ("trade_date", "ord_dt", "ORD_DT"), "") or "")
    order_time_raw = str(_get_first_valid(row, ("ord_tmd", "ORD_TMD"), "") or "")
    submitted_at_utc = _get_first_valid(
        row, ("submitted_at_utc", "order_timestamp"), None,
    )
    time_error = None
    if not submitted_at_utc and trade_date_raw and order_time_raw:
        try:
            from zoneinfo import ZoneInfo
            from trader.us.utils.kis_order_time import resolve_kis_us_order_datetime
            local = resolve_kis_us_order_datetime(
                trade_date_raw, order_time_raw,
                domestic_order_date=_get_first_valid(row, ("dmst_ord_dt", "DMST_ORD_DT"), None),
            )
            submitted_at_utc = local.astimezone(timezone.utc).isoformat()
        except Exception:
            time_error = "invalid_kis_order_datetime"
    us_trade_date = None
    if submitted_at_utc:
        try:
            parsed_order_timestamp = datetime.fromisoformat(
                str(submitted_at_utc).replace("Z", "+00:00")
            )
            if parsed_order_timestamp.tzinfo is None:
                parsed_order_timestamp = parsed_order_timestamp.replace(tzinfo=timezone.utc)
            from zoneinfo import ZoneInfo
            us_trade_date = parsed_order_timestamp.astimezone(
                ZoneInfo("America/New_York")
            ).date().isoformat()
        except Exception:
            time_error = time_error or "invalid_provider_order_timestamp"
    normalization_result = (
        "normalized"
        if order_no
        and symbol
        and side in {"BUY", "SELL"}
        and requested > 0
        and not time_error
        and not quantity_error
        else "quarantined"
    )
    filter_reason = (
        None
        if normalization_result == "normalized"
        else time_error or quantity_error or "required_order_schema_missing"
    )
    original_order_no = str(
        _get_first_valid(row, ("orgn_odno", "ORGN_ODNO", "original_order_no"), "") or ""
    )
    operation_code = str(
        _get_first_valid(row, (
            "rvse_cncl_dvsn_cd", "RVSE_CNCL_DVSN_CD",
            "rvse_cncl_dvsn", "RVSE_CNCL_DVSN",
        ), "") or ""
    ).strip().upper()
    # KIS may return a *cancellation request* in the same inquiry-ccnl feed
    # as executable BUY/SELL orders.  Its side is inherited from the original
    # order but the cancellation ODNO is not a new execution attempt.
    # Explicit broker operation + original identity are required; do not
    # infer cancellation merely from a zero-fill/zero-open row.
    broker_operation = (
        "CANCEL" if operation_code in {"02", "CANCEL", "CANCELLED"}
        and original_order_no
        and normalize_us_order_no(original_order_no) != normalize_us_order_no(order_no)
        else "ORDER"
    )
    return {
        "order_no": order_no, "raw_order_no": order_no,
        "canonical_order_no": normalize_us_order_no(order_no), "symbol": symbol, "side": side,
        "broker_operation": broker_operation,
        "broker_operation_code": operation_code,
        "requested_qty": requested,
        "requested_qty_present": bool(
            requested_raw is not None
            and _is_valid_nonnegative_integral_qty(requested_raw)
        ),
        "filled_qty": filled,
        "filled_qty_raw_present": bool(filled_qty_raw_present),
        "filled_qty_present": bool(filled_qty_present),
        "remaining_qty": remaining,
        "remaining_qty_present": remaining_qty_present,
        "broker_open_qty": (
            _safe_int(remaining_raw, 0) if remaining_qty_present else None
        ),
        "broker_open_qty_present": remaining_qty_present,
        "status": status,
        "trade_date": trade_date_raw,
        "us_trade_date": us_trade_date,
        "order_timestamp_source": (
            "KIS_INQUIRE_CCNL_ORD_DT_ORD_TMD"
            if trade_date_raw and order_time_raw else "PROVIDER_SUPPLIED_TIMESTAMP"
        ),
        "order_timestamp_source_timezone": (
            "Asia/Seoul" if trade_date_raw and order_time_raw else None
        ),
        "source_timestamp_date": trade_date_raw,
        "source_timestamp_time": order_time_raw,
        # KIS ord_dt is the US trading session day, not necessarily the KST
        # calendar date of ord_tmd. Keep the raw values for broker auditing.
        "order_timestamp_date_basis": (
            "US_TRADE_SESSION_DATE_KST_CLOCK" if trade_date_raw and order_time_raw else None
        ),
        "exchange": str(_get_first_valid(row, ("exchange", "ovrs_excg_cd", "OVRS_EXCG_CD"), "") or ""),
        "limit_price": _safe_float(_get_first_valid(row, ("limit_price", "ft_ord_unpr3", "ord_unpr"), 0.0)),
        "submitted_at_utc": submitted_at_utc,
        "original_order_no": original_order_no,
        "raw_row_id": row.get("raw_row_id"), "page_index": row.get("page_index", 0),
        "normalization_result": normalization_result, "filter_reason": filter_reason,
        "avg_price": _safe_float(_get_first_valid(row, ("avg_price", "ft_ccld_unpr3", "avg_prvs"), 0.0)),
        "raw": row,
    }


class USDataProvider:
    """미국주식 데이터 제공자.

    Args:
        offline: True이면 stub 데이터만 반환 (HTTP 호출 없음)
        cache_enabled: True이면 prep run 내에서 daily/price 캐시 사용
    """

    def __init__(self, offline: bool = False, cache_enabled: bool = False, env: str = "practice") -> None:
        try:
            from trader.us.execution.kis_us_client import kis_http_block_enabled
            offline = bool(offline or kis_http_block_enabled())
        except Exception:
            offline = bool(offline)
        self._offline = offline
        self._cache_enabled = cache_enabled
        self._env = str(env or "practice").strip().lower()
        self._client = None
        self._daily_cache: dict = {}
        self._price_cache: dict = {}
        self._tick_context = None
        self._stage_cancel_event = None
        self.stats = {
            "daily_hit": 0,
            "daily_miss": 0,
            "daily_ok_symbols": set(),
            "daily_fail_symbols": set(),
            "price_hit": 0,
            "price_miss": 0,
            "price_ok_symbols": set(),
            "price_fail_symbols": set(),
            "fail_reasons": {},
            "daily_http_call_count": 0,
        }

    def bind_tick_context(self, context: Any) -> "USDataProvider":
        self._tick_context = context
        if self._client is not None and hasattr(self._client, "bind_tick_context"):
            self._client.bind_tick_context(context)
        return self

    def _get_client(self):
        if self._client is None:
            from trader.us.execution.kis_us_client import KisUSClient
            self._client = KisUSClient(env=self._env, offline=self._offline)
        if self._tick_context is not None and hasattr(self._client, "bind_tick_context"):
            self._client.bind_tick_context(self._tick_context)
        return self._client

    def _stage_cancelled(self) -> bool:
        token = self._stage_cancel_event
        return bool(token is not None and hasattr(token, "is_set") and token.is_set())

    def fork_for_stage(self, *, stage_deadline: float, cancel_event: Any | None = None) -> "USDataProvider":
        """Create a stage-isolated provider sharing tick caches but not the KIS client.

        A timed-out entry worker must not keep extending the main provider's KIS
        request budget or interfere with later broker routing.
        """
        fork = USDataProvider(
            offline=self._offline,
            cache_enabled=self._cache_enabled,
            env=self._env,
        )
        fork._daily_cache = self._daily_cache
        fork._price_cache = self._price_cache
        fork._tick_context = self._tick_context
        fork._stage_cancel_event = cancel_event
        client = fork._get_client()
        client._stage_deadline = float(stage_deadline)
        client._stage_max_attempts = 1
        return fork

    def refresh_native_exit_quote(self, original: dict, symbol: str, exchange: str,
                                  *, monotonic_deadline: float) -> tuple[dict, dict | None]:
        """WS-only, native-event verified quote refresh. Existing fallback is untouched.

        Return the chosen policy quote and its independently usable native proof
        (or None). A collector generation change cannot carry an old proof
        into a new observation. No KIS client, REST, cache or risk writes.
        """
        import time as _time
        from trader.marketdata.us_native_trade_clock import proven_native_us_collector_quote
        if (not isinstance(original, dict) or self._offline or self._env != "practice"
                or original.get("source") != "KIS_WEBSOCKET_COLLECTOR"):
            return original,None
        raw = {
            **{k: original.get(k) for k in (
                "source","quality","stale","suspect","last","bid","ask",
                "collector_generation","ws_connection_generation",
                "native_exchange_epoch","native_exchange_time_source",
                "native_local_date","native_local_time","native_kst_date","native_kst_time")},
            "market":"US","symbol":original.get("native_quote_symbol"),
            "exchange":original.get("native_quote_exchange"),
            "source_identity":original.get("native_quote_source_identity"),
            "received_at":original.get("asof_epoch"),
        }
        def proven(q, now):
            return proven_native_us_collector_quote(q, symbol=symbol, exchange=exchange,
                expected_collector_generation=raw["collector_generation"],
                expected_connection_generation=raw["ws_connection_generation"],
                now_epoch=now)
        now = _time.time()
        if not proven(raw,raw["received_at"]):
            return original,None
        if proven(raw,now):
            return original,raw
        try:
            if float(raw["received_at"]) > now:
                return original,None
            remaining = monotonic_deadline-_time.monotonic()
            if remaining < .01:
                return original,None
            from trader.marketdata.us_ws_collector import get_quote
            refreshed = get_quote(symbol,exchange,env=self._env,max_age_sec=5.0,
                                  timeout_sec=min(.05,remaining),total_budget=True)
            now = _time.time()
            if (_time.monotonic() > monotonic_deadline or not proven(refreshed,now)
                    or refreshed["native_exchange_epoch"] <= raw["native_exchange_epoch"]):
                return original,None
            # Keep receipt timestamp distinct from native exchange clock,
            # updating the actual price inputs used by the existing policy.
            chosen = dict(original,last=str(refreshed["last"]),bid=refreshed["bid"],
                          ask=refreshed["ask"],asof_epoch=refreshed["received_at"],
                          age_sec=now-refreshed["received_at"])
            for field in ("native_exchange_epoch","native_exchange_time_source",
                          "native_local_date","native_local_time","native_kst_date","native_kst_time"):
                chosen[field]=refreshed[field]
            return chosen,refreshed
        except (OSError,RuntimeError,ValueError,TypeError,KeyError,OverflowError):
            return original,None

    def get_isolated_exit_quote(
        self, symbol: str, exchange: str, *, stage_deadline: float,
        max_quote_age_sec: float | None = None,
    ) -> dict:
        """Price-only I/O for concurrent protective-exit snapshot preparation.

        Every call creates a separate USDataProvider and KIS client. Neither
        the session Tick cache nor its broker HTTP submitter can be touched
        from an exit-quote thread. KIS read requests are constrained by the
        shared monotonic deadline; stale fallback remains marked stale.
        Owner/risk decisions still run in the main Tick thread.
        """
        import time as _time
        from trader.us.execution.kis_us_client import KisUSTemporaryError
        if self._env != "practice" or _time.monotonic() >= stage_deadline:
            raise KisUSTemporaryError("isolated exit quote deadline or env blocked")
        # Concurrent KIS clients each keep a local endpoint clock. Do not
        # permit them to burst the same broker account until the cross-PID
        # limiter serializes every native HTTP call.
        if os.getenv("US_SHARED_KIS_LIMITER_ENABLED", "0") != "1":
            raise KisUSTemporaryError("isolated exit quote requires account rate limiter")
        isolate = USDataProvider(
            offline=self._offline, cache_enabled=False, env=self._env,
        )
        # Do not bind the parent Tick context: its caches, counters and
        # transport must not be concurrently mutated by worker threads.
        client = isolate._get_client()
        client._stage_deadline = float(stage_deadline)
        client._stage_max_attempts = 1
        if max_quote_age_sec is None:
            return isolate.get_current_price(symbol, exchange)
        return isolate.get_current_price(symbol, exchange, max_quote_age_sec=max_quote_age_sec)

    def get_isolated_tp_quote(self, symbol: str, exchange: str, *, stage_deadline: float) -> dict:
        from trader.us.execution.tp_signal_quote_refresh import SOURCE_TTL_SEC
        return self.get_isolated_exit_quote(
            symbol, exchange, stage_deadline=stage_deadline,
            max_quote_age_sec=SOURCE_TTL_SEC,
        )

    def _load_daily_prices_from_db(
        self, symbol: str, market: str = "US", days: int = 120
    ) -> list[dict]:
        """DB price_daily에서 일봉 조회 (fallback 용)."""
        try:
            engine = _get_engine()
            if engine is None:
                return []
            
            with engine.begin() as conn:
                cutoff_date = date.today() - timedelta(days=days)
                query = text(
                    """
                    SELECT date, open, high, low, close, volume
                    FROM price_daily
                    WHERE market = :market AND code = :code AND date >= :cutoff
                    ORDER BY date ASC
                    """
                )
                rows = conn.execute(
                    query, {"market": market, "code": symbol, "cutoff": cutoff_date}
                ).fetchall()
                
                result = []
                for row in rows:
                    result.append({
                        "xymd": row[0].strftime("%Y%m%d"),
                        "clos": str(row[4]) if row[4] else "0",
                        "open": str(row[1]) if row[1] else "0",
                        "high": str(row[2]) if row[2] else "0",
                        "low": str(row[3]) if row[3] else "0",
                        "tvol": str(row[5]) if row[5] else "0",
                        "symbol": symbol,
                    })
                return result
        except Exception as exc:
            logger.warning(
                "[US_DATA][FALLBACK_DB_FAIL] symbol=%s error=%s", symbol, exc
            )
            return []

    def _load_latest_price_from_db(
        self, symbol: str, market: str = "US", max_age_days: int = 3
    ) -> dict | None:
        """DB price_daily에서 최근 가격 조회 (stale fallback 용)."""
        try:
            engine = _get_engine()
            if engine is None:
                return None
            
            with engine.begin() as conn:
                cutoff_date = date.today() - timedelta(days=max_age_days)
                query = text(
                    """
                    SELECT date, open, high, low, close, volume
                    FROM price_daily
                    WHERE market = :market AND code = :code AND date >= :cutoff
                    ORDER BY date DESC
                    LIMIT 1
                    """
                )
                row = conn.execute(
                    query, {"market": market, "code": symbol, "cutoff": cutoff_date}
                ).fetchone()
                
                if not row:
                    return None
                
                return {
                    "last": str(row[4]) if row[4] else "0",
                    "open": str(row[1]) if row[1] else "0",
                    "high": str(row[2]) if row[2] else "0",
                    "low": str(row[3]) if row[3] else "0",
                    "tvol": str(row[5]) if row[5] else "0",
                    "symbol": symbol,
                    "_stale_date": row[0].strftime("%Y-%m-%d"),
                    "stale": True,
                    "quality": "stale",
                    "source": "DB_STALE",
                    "asof": row[0].strftime("%Y-%m-%d"),
                }
        except Exception as exc:
            logger.warning(
                "[US_DATA][FALLBACK_STALE_FAIL] symbol=%s error=%s", symbol, exc
            )
            return None

    def get_current_price(self, symbol: str, exchange: str, *, max_quote_age_sec: float | None = None) -> dict:
        """현재가 조회 (KIS → DB stale fallback)."""
        if self._stage_cancelled():
            from trader.us.execution.kis_us_client import KisUSTemporaryError
            raise KisUSTemporaryError("entry stage cancelled before current-price lookup")
        cache_key = (symbol.upper(), exchange.upper())
        ctx = self._tick_context
        def _strict_cache_usable(row):
            if max_quote_age_sec is None:
                return True
            try:
                age = __import__("time").time() - float(row.get("asof_epoch"))
                return (0 <= age <= float(max_quote_age_sec)
                        and not (row.get("stale") or row.get("suspect") or row.get("_stale_date"))
                        and str(row.get("quality") or "").upper() in {"FRESH", "FRESH_CACHE"})
            except (AttributeError, TypeError, ValueError, OverflowError):
                return False
        if ctx is not None:
            ctx.count("quote_logical_calls")
            if cache_key in ctx.price_cache and not _strict_cache_usable(ctx.price_cache[cache_key]):
                ctx.price_cache.pop(cache_key, None)
            if cache_key in ctx.price_cache:
                cached = ctx.price_cache[cache_key]
                # A quote that was fresh at tick start may become stale before
                # an order decision; never renew freshness by returning a cache hit.
                if "WEBSOCKET" in str(cached.get("source") or "").upper():
                    received = float(cached.get("asof_epoch") or 0)
                    freshness = float(os.getenv("KIS_WS_FRESH_MAX_AGE_SEC_US", "15") or 15)
                    if max_quote_age_sec is not None:
                        freshness = min(freshness, float(max_quote_age_sec))
                    if received <= 0 or __import__("time").time() - received > freshness:
                        ctx.price_cache.pop(cache_key, None)
                    elif str(cached.get("source") or "") == "KIS_WEBSOCKET_COLLECTOR":
                        # A new collector generation invalidates all inherited
                        # tick quote snapshots even if their age is still < TTL.
                        # Recheck the actual latest price, not just the prior age.
                        try:
                            from trader.marketdata.us_ws_collector import get_quote as _collector_quote
                            _fresh_now = _collector_quote(
                                symbol, exchange, env=self._env, max_age_sec=freshness
                            )
                        except Exception:
                            _fresh_now = None
                        if (
                            _fresh_now is None
                            or str(_fresh_now.get("collector_generation") or "")
                                != str(cached.get("collector_generation") or "")
                            or float(_fresh_now.get("last") or 0)
                                != float(cached.get("last") or 0)
                            or float(_fresh_now.get("received_at") or 0) != received
                        ):
                            ctx.price_cache.pop(cache_key, None)
                        else:
                            ctx.count("quote_cache_hits")
                            return cached
                    else:
                        ctx.count("quote_cache_hits")
                        return cached
                else:
                    ctx.count("quote_cache_hits")
                    return cached
        started = __import__("time").monotonic()
        ws_age_limit = float(os.getenv("KIS_WS_FRESH_MAX_AGE_SEC_US", "15") or 15)
        if max_quote_age_sec is not None:
            ws_age_limit = min(ws_age_limit, max(0.0, float(max_quote_age_sec)))

        def _ws_fresh_enough(quote):
            if not quote:
                return False
            if max_quote_age_sec is None:
                return True
            try:
                age = __import__("time").time() - float(quote.get("received_at") or 0)
                return 0 <= age <= ws_age_limit
            except (TypeError, ValueError, OverflowError):
                return False

        # Opt-in session-owned collector avoids forking an active WS thread.
        # The collector has no trading/order capability. Its socket may be
        # missing or stale; failures fall through to the existing REST path.
        if not self._offline:
            collector_enabled = str(
                os.getenv("US_WS_COLLECTOR_ENABLED", "0")
            ).strip().lower() in {"1", "true", "on", "yes"}
        else:
            collector_enabled = False
        if collector_enabled:
            try:
                from trader.marketdata.us_ws_collector import get_quote
                ws_diagnostics = {}
                fresh = get_quote(
                    symbol, exchange, env=self._env,
                    max_age_sec=ws_age_limit, diagnostics=ws_diagnostics,
                )
                if _ws_fresh_enough(fresh):
                    data = {
                        "last": str(fresh.get("last") or "0"),
                        "open": "0", "high": "0", "low": "0", "tvol": "0",
                        "symbol": symbol, "stale": False, "quality": "fresh",
                        "source": "KIS_WEBSOCKET_COLLECTOR",
                        "asof_epoch": fresh.get("received_at"),
                        "age_sec": fresh.get("age_sec"),
                        "collector_generation": fresh.get("collector_generation"),
                        "bid": fresh.get("bid"), "ask": fresh.get("ask"),
                    }
                    # Preserve native source-clock proof independently of
                    # receipt age. Existing asof_epoch/fallback contract and
                    # decision price semantics are intentionally unchanged.
                    for field in ("native_exchange_epoch","native_exchange_time_source",
                                  "native_local_date","native_local_time",
                                  "native_kst_date","native_kst_time",
                                  "ws_connection_generation"):
                        if fresh.get(field) is not None:
                            data[field]=fresh[field]
                    if fresh.get("native_exchange_epoch") is not None:
                        data["native_quote_symbol"]=fresh.get("symbol")
                        data["native_quote_exchange"]=fresh.get("exchange")
                        data["native_quote_source_identity"]=fresh.get("source_identity")
                    if ctx is not None:
                        ctx.price_cache[cache_key] = data
                        ctx.count("quote_ws_hits")
                    logger.info(
                        "[US_KIS][WS_COLLECTOR_HIT] symbol=%s exchange=%s "
                        "generation=%s age_sec=%s",
                        symbol, exchange, fresh.get("collector_generation"),
                        fresh.get("age_sec"),
                    )
                    return data
                # A collector HIT can expire between IPC response and this
                # caller's stricter max_age check; report that separately.
                miss_reason = (
                    "QUOTE_REVALIDATION_FAILED" if fresh
                    else ws_diagnostics.get("reason", "COLLECTOR_REPLY_UNVERIFIED")
                )
                logger.info("[US_KIS][WS_COLLECTOR_FALLBACK] symbol=%s exchange=%s reason=%s",
                            symbol, exchange, miss_reason)
            except Exception as exc:
                logger.warning("[US_KIS][WS_COLLECTOR_FALLBACK] symbol=%s exchange=%s reason=COLLECTOR_ERROR type=%s",
                               symbol, exchange, type(exc).__name__)

        # Legacy in-process WS remains the default and remains disabled when
        # collector mode is explicitly selected (no duplicate subscriptions).
        if not self._offline and not collector_enabled:
            try:
                from trader.marketdata.kis_ws_price import get_kis_ws_price_service
                ws_service = get_kis_ws_price_service()
                ws_service.subscribe_us(symbol, exchange)
                ws_max_age = ws_age_limit
                ws_wait = float(os.getenv("KIS_WS_INITIAL_WAIT_SEC", "0.35") or 0.35)
                ws_quote = ws_service.get_fresh_quote("US", symbol, max_age_sec=ws_max_age)
                if ws_quote is None and ws_wait > 0:
                    ws_quote = ws_service.wait_for_fresh_quote(
                        "US", symbol, max_age_sec=ws_max_age, wait_sec=ws_wait
                    )
                if _ws_fresh_enough(ws_quote):
                    if self._stage_cancelled():
                        from trader.us.execution.kis_us_client import KisUSTemporaryError
                        raise KisUSTemporaryError("entry stage cancelled after websocket quote")
                    data = {
                        "last": str(ws_quote.get("last") or "0"),
                        "open": "0",
                        "high": "0",
                        "low": "0",
                        "tvol": "0",
                        "symbol": symbol,
                        "stale": False,
                        "quality": "fresh",
                        "source": "KIS_WEBSOCKET",
                        "asof_epoch": ws_quote.get("received_at"),
                        "age_sec": ws_quote.get("age_sec"),
                        "bid": ws_quote.get("bid"),
                        "ask": ws_quote.get("ask"),
                    }
                    if ctx is not None:
                        ctx.price_cache[cache_key] = data
                        ctx.count("quote_ws_hits")
                    logger.debug(
                        "[US_KIS][WS_PRICE_HIT] symbol=%s exchange=%s age_sec=%.3f",
                        symbol, exchange, float(ws_quote.get("age_sec") or 0.0),
                    )
                    return data
            except Exception as exc:
                logger.warning("[US_KIS][WS_PRICE_FALLBACK] symbol=%s err=%s", symbol, exc)

        if self._stage_cancelled():
            from trader.us.execution.kis_us_client import KisUSTemporaryError
            raise KisUSTemporaryError("entry stage cancelled after websocket price lookup")

        # Cache hit
        if self._cache_enabled and cache_key in self._price_cache and not _strict_cache_usable(self._price_cache[cache_key]):
            self._price_cache.pop(cache_key, None)
        if self._cache_enabled and cache_key in self._price_cache:
            self.stats["price_hit"] += 1
            logger.debug("[US_DATA][CACHE_HIT] type=price symbol=%s", symbol)
            return self._price_cache[cache_key]
        
        # Cache miss
        if self._cache_enabled:
            self.stats["price_miss"] += 1
            logger.debug("[US_DATA][CACHE_MISS] type=price symbol=%s", symbol)
        
        if self._offline:
            logger.debug("[US_DATA][OFFLINE] current_price symbol=%s", symbol)
            result = _make_stub_price(symbol)
            if self._cache_enabled:
                self._price_cache[cache_key] = result
                self.stats["price_ok_symbols"].add(symbol.upper())
            if ctx is not None:
                ctx.price_cache[cache_key] = result
            return result
        
        try:
            if ctx is not None:
                ctx.count("quote_http_calls")
            if self._cache_enabled and max_quote_age_sec is None:
                from trader.marketdata.us_rest_shared import read_price
                shared_status, result = read_price(self._get_client(), symbol, exchange)
                logger.info("[US_DATA][REST_SHARED] symbol=%s status=%s", symbol, shared_status)
            else:
                # Explicit freshness/protective paths do not join a shared
                # canonical price request or wait for its producer.
                client = self._get_client()
                from trader.us.execution.kis_us_client import KisUSClient
                if max_quote_age_sec is not None and isinstance(client, KisUSClient):
                    result = client.get_us_price(symbol, exchange, max_quote_age_sec=max_quote_age_sec)
                else:
                    result = client.get_us_price(symbol, exchange)
            if self._stage_cancelled():
                from trader.us.execution.kis_us_client import KisUSTemporaryError
                raise KisUSTemporaryError("entry stage cancelled after KIS price lookup")
            output = result.get("output", {})
            quote_quality = str(result.get("_quote_quality") or "FRESH").upper()
            data = {
                "last": output.get("last", "0"),
                "open": output.get("open", "0"),
                "high": output.get("high", "0"),
                "low": output.get("low", "0"),
                "tvol": output.get("tvol", "0"),
                "symbol": symbol,
                "stale": quote_quality in {"STALE", "DEGRADED", "SUSPECT"},
                "quality": quote_quality.lower(),
                "source": str(result.get("_quote_source") or "KIS_LIVE"),
                "asof_epoch": result.get("_quote_asof_epoch"),
                "age_sec": result.get("_quote_age_sec"),
            }
            if self._cache_enabled:
                self._price_cache[cache_key] = data
                self.stats["price_ok_symbols"].add(symbol.upper())
            if ctx is not None:
                ctx.price_cache[cache_key] = data
            return data
        except Exception as exc:
            from trader.us.execution.kis_us_client import KisUSTemporaryError
            
            if isinstance(exc, KisUSTemporaryError):
                if self._stage_cancelled():
                    raise
                logger.warning(
                    "[US_DATA][FALLBACK_STALE] symbol=%s KIS failed, trying DB: %s",
                    symbol, exc
                )
                stale_data = self._load_latest_price_from_db(symbol, market="US", max_age_days=3)
                if stale_data:
                    logger.info(
                        "[US_DATA][FALLBACK_STALE_OK] symbol=%s date=%s",
                        symbol, stale_data.get("_stale_date", "unknown")
                    )
                    if self._cache_enabled:
                        self._price_cache[cache_key] = stale_data
                        self.stats["price_ok_symbols"].add(symbol.upper())
                    return stale_data
                else:
                    logger.error(
                        "[US_DATA][FALLBACK_STALE_EMPTY] symbol=%s no DB data", symbol
                    )
                    if self._cache_enabled:
                        self.stats["price_fail_symbols"].add(symbol.upper())
                        self.stats["fail_reasons"][symbol.upper()] = "KIS_TEMP_ERROR_NO_DB_FALLBACK"
            else:
                # Non-temporary error
                if self._cache_enabled:
                    self.stats["price_fail_symbols"].add(symbol.upper())
                    self.stats["fail_reasons"][symbol.upper()] = str(type(exc).__name__)
            # Re-raise original exception if not temporary or no DB fallback
            if ctx is not None:
                ctx.count("quote_retry_calls")
            raise
        finally:
            if ctx is not None:
                ctx.metrics["price_fetch_ms"] = float(ctx.metrics.get("price_fetch_ms", 0.0)) + (__import__("time").monotonic() - started) * 1000.0


    def get_current_price_with_volume(self, symbol: str, exchange: str) -> dict:
        """Fetch broker-verified intraday volume for a confirmed VCP only.

        The US websocket carries reliable LAST but our current parser provides
        no accumulated volume. Do not treat its tvol=0 placeholder, a daily
        candle or a stale DB price as current breakout-volume evidence. The
        caller imposes a strict per-tick REST budget and fail-closed gate.
        """
        if self._stage_cancelled():
            from trader.us.execution.kis_us_client import KisUSTemporaryError
            raise KisUSTemporaryError("VCP quote stage cancelled")
        if self._offline:
            # Never imply the test stub is real observed broker volume.
            return {"last": "0", "tvol": "0", "quality": "offline",
                    "stale": True, "source": "OFFLINE_NO_BROKER_VOLUME"}
        ctx = self._tick_context
        if ctx is not None:
            ctx.count("quote_http_calls")
        result = self._get_client().get_us_price(symbol, exchange)
        if self._stage_cancelled():
            from trader.us.execution.kis_us_client import KisUSTemporaryError
            raise KisUSTemporaryError("VCP quote stage cancelled after REST")
        output = result.get("output") if isinstance(result, dict) else {}
        if not isinstance(output, dict):
            output = {}
        quality = str(result.get("_quote_quality") or "UNKNOWN").upper()
        return {
            "last": output.get("last"),
            "tvol": output.get("tvol"),
            "quality": quality.lower(),
            "stale": quality in {"STALE", "SUSPECT", "DEGRADED", "UNKNOWN"},
            "source": str(result.get("_quote_source") or "UNKNOWN"),
            "asof_epoch": result.get("_quote_asof_epoch"),
            "age_sec": result.get("_quote_age_sec"),
            "symbol": symbol,
        }

    def get_completed_daily_prices_result(
        self, symbol: str, exchange: str, *, trade_date: str,
        required_bars: int = 260, allow_http_sync: bool,
    ) -> dict:
        # Completed bars are immutable for this tick's trade date. Live quotes,
        # balances, claims and pre-HTTP SELL checks never use this cache.
        ctx = self._tick_context
        if ctx is None or self._stage_cancelled():
            return self._get_completed_daily_prices_result_uncached(
                symbol, exchange, trade_date=trade_date,
                required_bars=required_bars, allow_http_sync=allow_http_sync)
        cache = getattr(ctx, "completed_daily_cache", None)
        if cache is None:
            cache = {}
            ctx.completed_daily_cache = cache
        key = (str(symbol).upper(), str(exchange).upper(), str(trade_date), int(required_bars))
        if key in cache:
            ctx.count("completed_daily_cache_hits")
            return _copy_completed_daily_result(cache[key])
        result = self._get_completed_daily_prices_result_uncached(
            symbol, exchange, trade_date=trade_date,
            required_bars=required_bars, allow_http_sync=allow_http_sync)
        if result.get("quality") == "OK" and not self._stage_cancelled():
            cache[key] = _copy_completed_daily_result(result)
        return result

    def _get_completed_daily_prices_result_uncached(
        self,
        symbol: str,
        exchange: str,
        *,
        trade_date: str,
        required_bars: int = 260,
        allow_http_sync: bool,
    ) -> dict:
        """DB-first completed US daily bars with structured quality metadata."""
        if self._stage_cancelled():
            return {"rows": [], "quality": "CANCELLED", "valid_bar_count": 0,
                    "db_latest": None, "expected_latest": None, "invalid_close_count": 0,
                    "duplicate_count": 0, "http_sync_attempted": False,
                    "http_sync_succeeded": False}
        from trader.us.db.price_daily_repo import (
            audit_us_daily_history,
            get_latest_us_daily_date,
            load_recent_us_daily_bars,
            upsert_us_daily_bars,
        )
        from trader.us.market_calendar import previous_completed_us_session
        required = int(required_bars or int(os.getenv("US_DAILY_REQUIRED_BARS", "260")))
        try:
            rows = load_recent_us_daily_bars(symbol=symbol, before_date=trade_date, limit=required)
            if self._stage_cancelled():
                return {"rows": [], "quality": "CANCELLED", "valid_bar_count": 0,
                        "db_latest": None, "expected_latest": None, "invalid_close_count": 0,
                        "duplicate_count": 0, "http_sync_attempted": False,
                        "http_sync_succeeded": False}
            audit = audit_us_daily_history(symbol=symbol, before_date=trade_date, required_bars=required, rows=rows)
            if self._stage_cancelled():
                return {"rows": [], "quality": "CANCELLED", "valid_bar_count": 0,
                        "db_latest": None, "expected_latest": None, "invalid_close_count": 0,
                        "duplicate_count": 0, "http_sync_attempted": False,
                        "http_sync_succeeded": False}
        except Exception as exc:
            logger.error("[US_OHLCV][DB_ERROR] symbol=%s code=US_DAILY_DB_UNAVAILABLE err=%s", symbol, exc)
            return {"rows": [], "quality": "DB_ERROR", "valid_bar_count": 0, "db_latest": None, "expected_latest": None, "invalid_close_count": 0, "duplicate_count": 0, "http_sync_attempted": False, "http_sync_succeeded": False}
        from trader.us.dates import canonical_us_bar_date
        expected_latest = previous_completed_us_session(trade_date)
        db_latest = canonical_us_bar_date(max((str(r.get("date") or "") for r in rows), default=""))
        from trader.us.dates import canonical_us_bar_date
        audit_last_date = canonical_us_bar_date(audit.get("last_date"))
        invalid_close_count = int(audit.get("invalid_close_count") or 0)
        duplicate_count = int(audit.get("duplicate_count") or 0)
        if len(rows) >= required and audit_last_date == expected_latest and invalid_close_count == 0 and duplicate_count == 0:
            logger.info("[US_OHLCV][DB_HIT] symbol=%s required=%d loaded=%d latest=%s expected=%s kis_calls=0", symbol, required, len(rows), audit.get("last_date"), expected_latest)
            return {"rows": normalize_daily_rows(symbol, rows), "quality": "OK", "valid_bar_count": len(rows), "db_latest": db_latest.isoformat() if db_latest else None, "expected_latest": expected_latest.isoformat(), "invalid_close_count": invalid_close_count, "duplicate_count": duplicate_count, "http_sync_attempted": False, "http_sync_succeeded": False}
        if not allow_http_sync or os.getenv("US_DAILY_SYNC_ENABLED", "1") in {"0", "false", "False", "no"}:
            logger.info("[US_OHLCV][DB_HIT] symbol=%s required=%d loaded=%d latest=%s expected=%s kis_calls=0 quality=INSUFFICIENT_OR_STALE", symbol, required, len(rows), audit.get("last_date"), expected_latest)
            return {"rows": normalize_daily_rows(symbol, rows), "quality": ("STALE" if audit_last_date != expected_latest else "INSUFFICIENT_HISTORY"), "valid_bar_count": len(rows), "db_latest": db_latest.isoformat() if db_latest else None, "expected_latest": expected_latest.isoformat(), "invalid_close_count": invalid_close_count, "duplicate_count": duplicate_count, "http_sync_attempted": False, "http_sync_succeeded": False}
        max_pages = int(os.getenv("US_DAILY_BACKFILL_MAX_PAGES", "6") or 6)
        client = None if self._offline else self._get_client()

        http_attempts = 0

        def _fetch_history(*, as_of: str, need: int, stop_at: str | None, direction: str) -> list[dict]:
            nonlocal http_attempts
            if self._offline:
                return _make_stub_daily(symbol, max(required + 5, need + 5))
            http_attempts += 1
            if hasattr(client, "get_us_daily_price_history"):
                self.stats["daily_http_call_count"] += 1
                return client.get_us_daily_price_history(symbol, exchange, as_of_date=as_of, required_bars=need, stop_at_date=stop_at, max_pages=max_pages)
            self.stats["daily_http_call_count"] += 1
            return client.get_us_daily_price(symbol, exchange, need, as_of_date=as_of)

        total_fetched = 0
        total_upserted = 0
        if db_latest is None or db_latest < expected_latest:
            logger.info("[US_OHLCV][SYNC_GAP] symbol=%s direction=forward db_latest=%s expected_latest=%s", symbol, db_latest, expected_latest)
            # A trade-day request during PREP can return today's incomplete
            # bar or an empty response. Request the last completed NY session.
            fetched = _fetch_history(as_of=expected_latest.strftime("%Y%m%d"), need=required,
                                     stop_at=(db_latest.isoformat() if db_latest else None), direction="forward")
            fetched = [row for row in (fetched or []) if isinstance(row, dict)
                       and (day := canonical_us_bar_date(row.get("date") or row.get("xymd") or row.get("stck_bsop_date"))) is not None
                       and day <= expected_latest]
            total_fetched += len(fetched or [])
            total_upserted += upsert_us_daily_bars(symbol=symbol, bars=fetched, source="KIS_US_DAILY")
            rows = load_recent_us_daily_bars(symbol=symbol, before_date=trade_date, limit=required)
            db_latest = canonical_us_bar_date(max((str(r.get("date") or "") for r in rows), default=""))

        if db_latest == expected_latest and len(rows) < required:
            from trader.us.dates import canonical_us_bar_date
            from datetime import timedelta as _td
            oldest = canonical_us_bar_date((rows[0] or {}).get("date") or (rows[0] or {}).get("xymd")) if rows else expected_latest
            as_of_back = (oldest - _td(days=1)).strftime("%Y%m%d") if oldest else str(trade_date)
            missing = max(required - len(rows), 1)
            logger.info("[US_OHLCV][SYNC_GAP] symbol=%s direction=backward oldest=%s missing=%d", symbol, oldest, missing)
            fetched = _fetch_history(as_of=as_of_back, need=max(missing, required), stop_at=None, direction="backward")
            total_fetched += len(fetched or [])
            total_upserted += upsert_us_daily_bars(symbol=symbol, bars=fetched, source="KIS_US_DAILY")

        pages = getattr(client, "last_daily_pages", None) if client is not None else None
        logger.info("[US_OHLCV][BACKFILL] symbol=%s before_count=%d target=%d fetched=%d pages=%s", symbol, len(rows), required, total_fetched, pages)
        logger.info("[US_OHLCV][UPSERT] symbol=%s fetched=%d upserted=%d", symbol, total_fetched, total_upserted)
        rows = load_recent_us_daily_bars(symbol=symbol, before_date=trade_date, limit=required)
        audit = audit_us_daily_history(symbol=symbol, before_date=trade_date, required_bars=required, rows=rows)
        db_latest = canonical_us_bar_date(max((str(r.get("date") or "") for r in rows), default=""))
        audit_last_date = canonical_us_bar_date(audit.get("last_date"))
        invalid_close_count = int(audit.get("invalid_close_count") or 0)
        duplicate_count = int(audit.get("duplicate_count") or 0)
        quality = "OK" if len(rows) >= required and audit_last_date == expected_latest and invalid_close_count == 0 and duplicate_count == 0 else ("STALE" if audit_last_date != expected_latest else "INSUFFICIENT_HISTORY")
        logger.info("[US_OHLCV][VERIFY] symbol=%s quality=%s valid_bar_count=%d latest=%s expected=%s invalid_close_count=%s duplicate_count=%s", symbol, quality, len(rows), db_latest, expected_latest, audit.get("invalid_close_count"), audit.get("duplicate_count"))
        return {"rows": normalize_daily_rows(symbol, rows), "quality": quality, "valid_bar_count": len(rows), "db_latest": db_latest.isoformat() if db_latest else None, "expected_latest": expected_latest.isoformat(), "invalid_close_count": invalid_close_count, "duplicate_count": duplicate_count, "http_sync_attempted": http_attempts > 0, "http_sync_succeeded": http_attempts > 0 and quality == "OK", "http_sync_call_count": http_attempts, "http_rows_fetched": total_fetched if http_attempts else 0, "rows_upserted": total_upserted}

    def get_completed_daily_prices(
        self,
        symbol: str,
        exchange: str,
        *,
        trade_date: str,
        required_bars: int = 260,
        allow_http_sync: bool,
    ) -> list[dict]:
        return self.get_completed_daily_prices_result(
            symbol, exchange, trade_date=trade_date, required_bars=required_bars, allow_http_sync=allow_http_sync
        ).get("rows", [])

    def recover_benchmark_previous_close(self, symbol: str, *, trade_date: str) -> dict | None:
        """One bounded native read for a missing/stale SPY/QQQ/SMH close.

        Read-only; no synthetic offline prices, DB write, current-session
        candle, generic fallback or authorization. An ambiguous exact-day
        response is rejected. The live quote is fetched AFTER recovery.
        """
        import math
        import time
        from trader.us.dates import canonical_us_bar_date
        from trader.us.market_calendar import previous_completed_us_session
        from trader.us.symbols import resolve_quote_exchange
        sym = str(symbol).upper()
        ctx = self._tick_context
        if (sym not in {"SPY", "QQQ", "SMH"} or self._offline
                or self._env != "practice" or self._stage_cancelled()
                or ctx is None or not ctx.has_budget(15.0)):
            return None
        expected = previous_completed_us_session(trade_date)
        key = (sym, expected.isoformat())
        attempts = getattr(ctx, "_benchmark_close_recovery", None)
        if attempts is None:
            attempts = {}
            ctx._benchmark_close_recovery = attempts
        if key in attempts:
            return attempts[key]
        attempts[key] = None  # one attempt per symbol/day/tick, including failure
        try:
            stage = self.fork_for_stage(stage_deadline=time.monotonic()+4.0,
                                        cancel_event=self._stage_cancel_event)
            rows = stage._get_client().get_us_daily_price(
                sym, resolve_quote_exchange(sym), count=10,
                as_of_date=expected.strftime("%Y%m%d"))
            exact = [row for row in rows if isinstance(row, dict)
                     and canonical_us_bar_date(row.get("xymd") or row.get("date")) == expected]
            closes = set()
            for row in exact:
                close = float(row.get("clos") or row.get("close") or row.get("last") or 0)
                if not math.isfinite(close) or close <= 0:
                    return None
                closes.add(close)
            if len(closes) != 1 or self._stage_cancelled() or not ctx.has_budget(1.0):
                return None
            result = {"close": closes.pop(), "date": expected.strftime("%Y%m%d"),
                      "source": "KIS_NATIVE_DAILY_EXACT_COMPLETED"}
            attempts[key] = result
            return result
        except Exception as exc:
            logger.warning("[US_BENCHMARK][CLOSE_RECOVERY_FAILED] symbol=%s type=%s",
                           sym, type(exc).__name__)
            return None

    def get_daily_prices(self, symbol: str, exchange: str, count: int = 120, as_of_date: str | None = None) -> list[dict]:
        """일봉 데이터 조회 (xymd 기준 오름차순 정렬, KIS → DB fallback).

        전략 코드가 closes[-1]을 최신 가격으로 가정하므로 반드시 오름차순 반환.
        as_of_date가 있으면 KIS BYMD에 해당 날짜를 사용한다 (force_now 지원).
        """
        if self._stage_cancelled():
            from trader.us.execution.kis_us_client import KisUSTemporaryError
            raise KisUSTemporaryError("entry stage cancelled before daily-price lookup")
        logger.info(
            "[US_DATA_PROVIDER][GET_DAILY_PRICES] symbol=%s exchange=%s count=%s as_of_date=%s",
            symbol,
            exchange,
            count,
            as_of_date,
        )
        cache_key = (symbol.upper(), exchange.upper(), int(count))
        
        # Cache hit
        if self._cache_enabled and cache_key in self._daily_cache:
            self.stats["daily_hit"] += 1
            logger.debug("[US_DATA][CACHE_HIT] type=daily symbol=%s count=%d", symbol, count)
            return self._daily_cache[cache_key]
        
        # Cache miss
        if self._cache_enabled:
            self.stats["daily_miss"] += 1
            logger.debug("[US_DATA][CACHE_MISS] type=daily symbol=%s count=%d", symbol, count)
        
        if self._offline:
            logger.debug("[US_DATA][OFFLINE] daily_prices symbol=%s count=%d", symbol, count)
            raw_stub = _make_stub_daily(symbol, count)
            result = normalize_daily_rows(symbol, raw_stub)
            if self._cache_enabled:
                self._daily_cache[cache_key] = result
                self.stats["daily_ok_symbols"].add(symbol.upper())
            return result
        
        try:
            rows = self._get_client().get_us_daily_price(symbol, exchange, count, as_of_date=as_of_date)
            normalized = normalize_daily_rows(symbol, rows)
            result = sorted(normalized, key=lambda r: str(r.get("xymd", "") or r.get("date", "")))
            if self._cache_enabled:
                self._daily_cache[cache_key] = result
                self.stats["daily_ok_symbols"].add(symbol.upper())
            return result
        except Exception as exc:
            from trader.us.execution.kis_us_client import KisUSTemporaryError
            
            if isinstance(exc, KisUSTemporaryError):
                if self._stage_cancelled():
                    raise
                logger.warning(
                    "[US_DATA][FALLBACK_DB] symbol=%s KIS failed, trying DB: %s",
                    symbol, exc
                )
                db_rows = self._load_daily_prices_from_db(symbol, market="US", days=count)
                if db_rows:
                    normalized_db = normalize_daily_rows(symbol, db_rows)
                    logger.info(
                        "[US_DATA][FALLBACK_DB_OK] symbol=%s count=%d", symbol, len(normalized_db)
                    )
                    if self._cache_enabled:
                        self._daily_cache[cache_key] = normalized_db
                        self.stats["daily_ok_symbols"].add(symbol.upper())
                    return normalized_db
                else:
                    logger.error(
                        "[US_DATA][FALLBACK_DB_EMPTY] symbol=%s no DB data", symbol
                    )
                    if self._cache_enabled:
                        self.stats["daily_fail_symbols"].add(symbol.upper())
                        self.stats["fail_reasons"][symbol.upper()] = "KIS_TEMP_ERROR_NO_DB_FALLBACK"
            else:
                # Non-temporary error
                if self._cache_enabled:
                    self.stats["daily_fail_symbols"].add(symbol.upper())
                    self.stats["fail_reasons"][symbol.upper()] = str(type(exc).__name__)
            # Re-raise original exception if not temporary or no DB fallback
            raise

    def get_account_summary_observation(self) -> dict:
        """Separate reporting-only KIS account observation from holdings truth."""
        from trader.us.account_summary import parse_practice_present_balance
        if self._offline:
            return {"status": "UNAVAILABLE", "reason": "offline"}
        try:
            raw = self._get_client().get_us_present_balance()
            return parse_practice_present_balance(raw)
        except Exception as exc:
            logger.warning("[US_ACCOUNT_SUMMARY][UNAVAILABLE] type=%s", type(exc).__name__)
            return {"status": "UNAVAILABLE", "reason": type(exc).__name__}

    def _prewarm_verified_us_holdings(self, raw: dict, normalized: dict) -> None:
        """Promote complete broker-backed holdings without another KIS request.

        This is a best-effort collector hint only. Missing/partial evidence,
        cancellation, PREP OFF, or a tight tick budget cannot delay protection
        or confer order/price authority.
        """
        if self._offline or self._env != "practice" or self._stage_cancelled():
            return
        from trader.marketdata.us_ws_collector import enabled, prioritize_holdings
        if not enabled():
            return
        # The normalizer permits legacy defaults on these flags. Do not use
        # those defaults to promote an unverified or targeted/partial sweep.
        if (not isinstance(raw, dict) or raw.get("balance_complete") is not True
                or raw.get("balance_authoritative") is not True
                or raw.get("rt_cd") != "0" or raw.get("failed_exchanges") != {}
                or raw.get("balance_conflicts") != []
                or normalized.get("balance_parse_status") != "OK"):
            return
        venues = raw.get("queried_exchanges")
        counts = raw.get("exchange_result_counts")
        originals = raw.get("raw_by_exchange")
        rows = raw.get("output1")
        if (not isinstance(venues, list) or not venues
                or not isinstance(counts, dict) or not isinstance(originals, dict)
                or not isinstance(rows, list) or set(venues) != set(counts)
                or set(venues) != set(originals)):
            return
        for venue in venues:
            original = originals[venue]
            if (not isinstance(original, dict) or original.get("rt_cd") != "0"
                    or not isinstance(original.get("output1"), list)
                    or counts[venue] != len(original["output1"])):
                return
        from trader.us.symbols import ETF_EXCHANGE_METADATA, normalize_us_exchange
        pairs = {}
        for row in rows:
            if not isinstance(row, dict):
                return
            qty = _get_first_valid(row, ("ovrs_cblc_qty", "cblc_qty", "hldg_qty", "qty"))
            if not _is_valid_nonnegative_integral_qty(qty):
                return
            if Decimal(str(qty).replace(",", "").strip()) == 0:
                continue
            symbol = str(_get_first_valid(row, ("ovrs_pdno", "pdno", "PDNO", "symbol"), "")).strip().upper()
            try:
                exchange = normalize_us_exchange(str(_get_first_valid(
                    row, ("ovrs_excg_cd", "tr_mket_name", "exchange", "excd"), "")))
            except ValueError:
                return
            if not symbol or len(symbol) > 16 or symbol in pairs:
                return
            # A few ETF order/listing venues intentionally differ from their
            # configured KIS quote venue. Use the existing exact registry
            # only when the observed venue is compatible, never guess.
            etf = ETF_EXCHANGE_METADATA.get(symbol)
            if etf:
                if exchange not in {etf["canonical_exchange"], etf["order_exchange"], etf["quote_exchange"]}:
                    return
                exchange = etf["quote_exchange"]
            pairs[symbol] = exchange
        if (len(pairs) != normalized.get("normalized_position_count")
                or set(pairs) != set(normalized.get("position_symbols") or [])):
            return
        # Bounded warmup affects only collector desired priority; no symbol
        # is dropped from the actual trading engine when the hint is skipped.
        if not 1 <= len(pairs) <= 40:
            return
        ctx = self._tick_context
        remaining = getattr(ctx, "remaining_sec", None)
        if callable(remaining) and remaining() < 0.5:
            return
        signature = tuple(sorted(pairs.items()))
        now = __import__("time").monotonic()
        previous = getattr(self, "_ws_holding_priority", None)
        if previous and previous[0] == signature:
            # Retry a missing collector on the next eligible balance; an
            # already accepted priority hint need not repeat during this tick.
            if now - previous[1] < (30.0 if previous[2] else 1.0):
                return
        ok = prioritize_holdings(list(signature), env=self._env, timeout_sec=0.12)
        self._ws_holding_priority = (signature, now, ok)
        logger.info("[US_BALANCE][WS_HOLDING_PRIORITY] holdings=%d accepted=%d order_authority=0",
                    len(signature), int(ok))

    def get_balance(self, force_refresh: bool = False) -> dict:
        """잔고 조회."""
        ctx = self._tick_context
        if ctx is not None:
            ctx.count("balance_logical_calls")
            if not force_refresh and ctx.balance_snapshot_at is not None and ctx.balance_snapshot:
                ctx.count("balance_cache_hits")
                return ctx.balance_snapshot
            if force_refresh:
                # A failed explicit refresh must not resurrect an older cached balance.
                ctx.balance_snapshot = {}
                ctx.balance_snapshot_at = None
        started = __import__("time").monotonic()
        if self._offline:
            return {
                "total_pvs": "10000.00",
                "frcr_pchs_amt1": "5000.00",
                "ovrs_tot_pfls": "500.00",
                "positions": [],
                "output1": [],
                "output2": {},
                "raw_balance": {},
                "raw_output1_count": 0,
                "normalized_position_count": 0,
                "position_symbols": [],
                "balance_parse_status": "OK",
                "balance_parse_error": None,
                "queried_exchanges": [],
                "exchange_result_counts": {},
            }
        try:
            if ctx is not None:
                ctx.count("balance_http_calls")
            raw = self._get_client().get_us_balance(force_refresh=force_refresh)
            result = normalize_us_balance(raw)
            if (ctx is not None and result.get("balance_complete", True)
                    and result.get("balance_authoritative", True)
                    and result.get("balance_parse_status") == "OK"):
                ctx.balance_snapshot = result
                ctx.balance_snapshot_at = __import__("time").monotonic()
            try:
                self._prewarm_verified_us_holdings(raw, result)
            except Exception as exc:
                # The read-only collector is not a dependency of balance
                # reconciliation or protective-order authority.
                logger.debug("[US_BALANCE][WS_HOLDING_PRIORITY_UNAVAILABLE] type=%s",
                             type(exc).__name__)
            return result
        except Exception:
            if ctx is not None:
                ctx.count("balance_retry_calls")
            raise
        finally:
            if ctx is not None:
                ctx.metrics["balance_snapshot_ms"] = float(ctx.metrics.get("balance_snapshot_ms", 0.0)) + (__import__("time").monotonic() - started) * 1000.0

    def get_orderable_cash(
        self,
        symbol: str = "AAPL",
        exchange: str = "NASDAQ",
        price: float = 100.0,
    ) -> float:
        """주문 가능 현금 (USD).

        Args:
            symbol:   종목 코드 (KIS 모의투자 필수 파라미터).
            exchange: 거래소. KIS API OVRS_EXCG_CD 로 변환.
            price:    호가 (OVRS_ORD_UNPR). KIS API 필수 파라미터.

        후보 필드 (KIS 환경에 따라 다를 수 있음):
        frcr_ord_psbl_amt1, ord_psbl_cash, ovrs_ord_psbl_amt,
        orderable_cash, cash, psbl_amt
        """
        ctx = self._tick_context
        cache_key = (symbol.upper(), exchange.upper(), round(float(price), 6), "BUY")
        if ctx is not None:
            ctx.count("psamount_logical_calls")
            if cache_key in ctx.psamount_cache:
                ctx.count("psamount_cache_hits")
                return float(ctx.psamount_cache[cache_key])
        started = __import__("time").monotonic()
        if self._offline:
            return 1000.0
        try:
            if ctx is not None:
                ctx.count("psamount_http_calls")
            raw = self._get_client().get_us_orderable_cash(
                symbol=symbol, exchange=exchange, price=price
            )
        except Exception as exc:
            if ctx is not None:
                ctx.count("psamount_retry_calls")
            logger.warning("[US_DATA][WARN] get_orderable_cash API failed: %s", exc)
            return 0.0
        output = raw.get("output", raw)  # output 없으면 raw 자체 시도
        candidates = (
            "frcr_ord_psbl_amt1", "ord_psbl_cash", "ovrs_ord_psbl_amt",
            "orderable_cash", "cash", "psbl_amt",
        )
        for key in candidates:
            val = output.get(key)
            if val is not None:
                try:
                    result = float(val)
                    if ctx is not None:
                        ctx.psamount_cache[cache_key] = result
                        ctx.metrics["psamount_ms"] = float(ctx.metrics.get("psamount_ms", 0.0)) + (__import__("time").monotonic() - started) * 1000.0
                    return result
                except (ValueError, TypeError):
                    logger.warning("[US_DATA][WARN] orderable_cash field %s not numeric: %s", key, val)
        logger.warning("[US_DATA][WARN] orderable_cash not found in response, returning 0.0")
        return 0.0
    

    def get_order_lookup_provenance(self, trade_date: str) -> dict:
        """Authenticated KIS lookup scope; NEVER infer missing identity from a row.

        get_today_orders uses client._build_us_fills_params() scoped by CANO /
        ACNT_PRDT_CD and filters its KST date bridge back to the requested US
        date. Session identity is only available from an explicitly bound tick.
        Original submission session belongs to the local journal, NOT this query.
        """
        if self._offline:
            return {}
        client = self._get_client()
        cano = str(getattr(client, "_cano", "") or "").strip()
        product = str(getattr(client, "_acnt_prdt_cd", "") or "").strip()
        client_env = str(getattr(client, "_env", "") or "").lower()
        if not cano or not product or client_env != self._env:
            return {}
        from trader.account_state import get_account_key
        import hashlib
        ctx = self._tick_context
        broker_account_key = get_account_key(
            env=client_env, cano=cano, product_code=product
        )
        # Match the same local account identity namespace used by the
        # durable execution-claim repository. Disagreement is NOT a hint to
        # weaken the identity check: disable memo reuse and use exact lookup.
        if broker_account_key != get_account_key(env=client_env):
            logger.warning("[US_JOURNAL][SCOPE_MISMATCH] action=NO_ORDER_BOOK_MEMO")
            return {}
        account_fingerprint = hashlib.sha256(broker_account_key.encode("utf-8")).hexdigest()
        return {
            "verified": True, "source": "kis_authenticated_order_book",
            "query_trade_date": str(trade_date), "market": "US",
            "account_id": account_fingerprint, "broker_account_no": cano,
            "account_product_code": product,
            "env": client_env,
            "session": getattr(ctx, "session", "") if ctx is not None else "",
            "session_run_id": getattr(ctx, "session_run_id", "") if ctx is not None else "",
            "session_generation": getattr(ctx, "session_generation", None) if ctx is not None else None,
        }

    def get_original_day_order_snapshot(self, trade_date: str) -> dict:
        """Fresh GET-only historical book with per-query completeness evidence.

        Authentication scope alone cannot prove that a broker query completed.
        Never use an earlier successful query's evidence after an exception.
        """
        from copy import deepcopy
        from trader.us.execution.historical_tp_resolution import digest
        if self._offline:
            return {"status": "UNAVAILABLE", "reason": "OFFLINE_BROKER_PROOF_UNAVAILABLE"}
        client = self._get_client()
        client._last_us_fills_query_evidence = None
        rows = self.get_today_orders(trade_date)
        query = deepcopy(getattr(client, "_last_us_fills_query_evidence", None))
        scope = self.get_order_lookup_provenance(trade_date)
        scope.pop("broker_account_no", None)
        if not isinstance(query, dict) or query.get("complete") is not True:
            return {"status": "UNAVAILABLE", "reason": "ORIGINAL_DAY_QUERY_NOT_COMPLETE"}
        return {"status": "OK", "scope": scope, "query": query, "rows": deepcopy(rows),
                "rows_sha256": digest(rows), "observed_at": datetime.now(timezone.utc).isoformat()}

    def get_historical_ack_current_custody_snapshot(self, trade_date: str) -> dict:
        """Fresh GET-only complete account custody evidence for a boundary audit.

        Never consult the tick balance cache, prewarm WS, or claim that
        today's balance proves whether an older broker order is still live.
        """
        from copy import deepcopy
        from trader.us.execution.historical_tp_resolution import digest
        if self._offline or self._env != "practice" or self._tick_context is not None:
            return {"status": "UNAVAILABLE"}
        client = self._get_client()
        before = self.get_order_lookup_provenance(trade_date)
        if (before.get("verified") is not True or not before.get("account_id")
                or before.get("source") != "kis_authenticated_order_book"
                or not before.get("account_product_code")
                or before.get("env") != "practice" or before.get("market") != "US"
                or before.get("query_trade_date") != trade_date):
            return {"status": "UNAVAILABLE"}
        started = datetime.now(timezone.utc)
        raw = client.get_us_balance(force_refresh=True)
        observed = datetime.now(timezone.utc)
        after = self.get_order_lookup_provenance(trade_date)
        if self._get_client() is not client or before != after or not (
                isinstance(raw, dict) and raw.get("balance_complete") is True
                and raw.get("balance_authoritative") is True):
            return {"status": "UNAVAILABLE"}
        raw = deepcopy(raw)
        return {"status": "OK", "scope": {
                    "verified": True, "source": "kis_authenticated_balance", "env": "practice",
                    "market": "US", "account_id": before["account_id"], "query_trade_date": trade_date,
                }, "raw": raw, "raw_sha256": digest(raw),
                "started_at": started.isoformat(), "observed_at": observed.isoformat()}

    def get_today_orders(self, trade_date: str) -> list[dict]:
        """Return normalized same-day US broker order status rows."""
        if self._offline:
            return []
        client = self._get_client()
        method = getattr(client, "get_us_today_orders", None)
        if not callable(method):
            # KIS order/fill endpoint exposes order status in ccnl rows on many schemas.
            raw = client.get_us_fills_today(trade_date=trade_date)
        else:
            raw = method(trade_date=trade_date)
        normalized = [normalize_us_order_status_row(row) for row in (raw or [])]
        quarantined = sum(row["normalization_result"] == "quarantined" for row in normalized)
        valid = len(normalized) - quarantined
        logger.info("[ORDER_NORMALIZATION] raw_count=%d normalized_count=%d ignored_count=0 quarantined_count=%d", len(raw or []), valid, quarantined)
        for row in normalized:
            logger.info("[ORDER_NORMALIZATION][ROW] raw_row_id=%s page_index=%s raw_order_no=%s canonical_order_no=%s symbol=%s side=%s requested_qty=%s filled_qty=%s remaining_qty=%s normalization_result=%s filter_reason=%s",
                        row.get("raw_row_id"), row.get("page_index"), row.get("raw_order_no"), row.get("canonical_order_no"), row.get("symbol"), row.get("side"), row.get("requested_qty"), row.get("filled_qty"), row.get("remaining_qty"), row.get("normalization_result"), row.get("filter_reason"))
        return normalized

    def get_fills_by_order_no(
        self, order_no: str, symbol: str, trade_date: str,
        *, order_book_snapshot: list[dict] | None = None,
    ) -> dict | None:
        """Normalized broker observation from a fresh, caller-scoped order book.

        The caller may supply a single account/date-verified snapshot shared
        between pending orders in ONE reconciliation. There is no persistent
        cache and callers outside that batch still query the broker directly.
        """
        if self._offline:
            return None
        rows = (order_book_snapshot if order_book_snapshot is not None
                else self.get_today_orders(trade_date))
        wanted = normalize_us_order_no(order_no)
        matches = [r for r in rows if normalize_us_order_no(r.get("order_no")) == wanted and str(r.get("symbol") or "").upper() == str(symbol).upper()]
        if not matches:
            return None
        def _observed(row: dict) -> str:
            return str(
                row.get("observed_at")
                or row.get("updated_at")
                or row.get("order_timestamp")
                or row.get("submitted_at_utc")
                or row.get("order_time")
                or ""
            )

        def _explicit_fill(row: dict) -> int | None:
            # Production-normalized rows explicitly mark invalid schemas as
            # quarantined.  Legacy/test callers may provide already-normalized
            # snapshots without this marker, so only an explicit quarantine
            # disqualifies broker fill evidence.
            if str(row.get("normalization_result") or "").lower() == "quarantined":
                return None
            if row.get("filled_qty_present") is False:
                return None
            for key in ("filled_qty", "cumulative_filled_qty"):
                raw_value = row.get(key)
                if raw_value in (None, ""):
                    continue
                return _safe_int(raw_value, 0)
            return None

        best = matches[0]
        conflict = False
        for row in matches[1:]:
            row_qty = _explicit_fill(row)
            best_qty = _explicit_fill(best)
            if row_qty is not None and best_qty is None:
                best = row
            elif row_qty is not None and best_qty is not None:
                if row_qty > best_qty or (row_qty == best_qty and _observed(row) >= _observed(best)):
                    best = row
                elif _observed(row) > _observed(best) and row_qty < best_qty:
                    conflict = True
            elif row_qty is None and best_qty is None and _observed(row) >= _observed(best):
                best = row

        out = dict(best)
        explicit_filled = _explicit_fill(best)
        out["filled_qty_present"] = explicit_filled is not None
        out["filled_qty"] = explicit_filled
        out["cumulative_filled_qty"] = explicit_filled
        out["avg_price"] = _safe_float(best.get("avg_price") or best.get("avg_price_usd") or 0.0)
        if conflict:
            out["status"] = "EVIDENCE_QUANTITY_REGRESSION"
            out["requires_reconcile"] = True
        return out

    def get_client_stats(self) -> dict:
        """KIS client stats 반환 (retry count 등)."""
        if self._client is None:
            return {}
        return getattr(self._client, "stats", {})
