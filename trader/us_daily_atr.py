"""Shared pure US native ATR calculator; no provider or transport import."""
import logging


def compute_atr_pct(
    daily_rows: list[dict], symbol: str = "UNKNOWN", *, return_status: bool = False, max_bar_tr_pct: float = 0.25, max_atr_pct: float = 0.20, log=None
) -> float | None | tuple[float | None, str]:
    """최근 14일 ATR% 계산 (normalize_daily_rows 정규화 이후 데이터 대응)."""
    logger = log or logging.getLogger(__name__)
    if len(daily_rows) < 15:
        result = (None, "INSUFFICIENT_HISTORY")
        return result if return_status else result[0]
    try:
        trs = []
        rows = sorted(daily_rows, key=lambda r: str(r.get("xymd", "") or r.get("date", "")))
        recent = rows[-15:]
        for i in range(1, len(recent)):
            prev_close = recent[i - 1].get("close") or float(str(recent[i - 1].get("clos", 0) or 0).replace(",", ""))
            high = recent[i].get("high") or float(str(recent[i].get("high", 0) or 0).replace(",", ""))
            low = recent[i].get("low") or float(str(recent[i].get("low", 0) or 0).replace(",", ""))
            c = recent[i].get("close") or float(str(recent[i].get("clos", 0) or 0).replace(",", ""))
            if not isinstance(prev_close, (int, float)):
                prev_close = float(prev_close or 0)
            if not isinstance(high, (int, float)):
                high = float(high or 0)
            if not isinstance(low, (int, float)):
                low = float(low or 0)
            if not isinstance(c, (int, float)):
                c = float(c or 0)
            valid_ohlc = (prev_close > 0 and high > 0 and low > 0 and c > 0
                          and high >= low and low <= c <= high * 1.20)
            if not valid_ohlc:
                logger.debug("[US_ATR][INVALID_OHLC_SKIP] symbol=%s date=%s high=%s low=%s close=%s prev_close=%s", symbol, recent[i].get("xymd") or recent[i].get("date"), high, low, c, prev_close)
                continue
            tr = max(high - low, abs(high - prev_close), abs(low - prev_close))
            if tr / prev_close > max_bar_tr_pct:
                logger.debug("[US_ATR][INVALID_OHLC_SKIP] symbol=%s date=%s high=%s low=%s close=%s prev_close=%s reason=bar_tr_pct", symbol, recent[i].get("xymd") or recent[i].get("date"), high, low, c, prev_close)
                continue
            trs.append(tr)
        if len(trs) < 10:
            result = (None, "INSUFFICIENT_VALID_TR")
            return result if return_status else result[0]
        atr = sum(trs) / len(trs)
        last_close_val = rows[-1].get("close")
        if last_close_val is None:
            last_close_val = float(str(rows[-1].get("clos", 0) or 0).replace(",", ""))
        last_close = float(last_close_val or 0)
        if last_close <= 0:
            result = (None, "INVALID_LAST_CLOSE")
            return result if return_status else result[0]
        atr_pct = round(atr / last_close, 4)
        if atr_pct > max_atr_pct:
            logger.warning("[US_ATR][SANITY_FAIL] symbol=%s atr_pct=%.4f valid_tr_count=%d reason=atr_pct_above_limit", symbol, atr_pct, len(trs))
            result = (None, "ERROR_ATR_SANITY_FAILED")
            return result if return_status else result[0]
        result = (atr_pct, "OK")
        return result if return_status else result[0]
    except Exception:
        result = (None, "CALCULATION_ERROR")
        return result if return_status else result[0]

