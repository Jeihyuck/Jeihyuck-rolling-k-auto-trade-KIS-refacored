"""Pure native KIS trade decoding copied from dual-agent a9abeee4.
Source blob 9558663f9c0d0b15d652aab526865d470647198a. No transport imports.
"""
from typing import Any

class NativeTradeParser:
    @staticmethod
    def _normalize_symbol(market: str, symbol: str) -> str:
        market = str(market or "").upper()
        raw = str(symbol or "").strip().upper()
        if market == "KR":
            return raw.lstrip("A").zfill(6)
        for prefix in ("DNAS", "DNYS", "DAMS"):
            if raw.startswith(prefix) and len(raw) > len(prefix):
                return raw[len(prefix):]
        return raw

    @staticmethod
    def _number(value: Any) -> float | None:
        try:
            val = float(str(value).replace(",", "").strip())
            return val if val > 0 else None
        except Exception:
            return None

    @classmethod
    def parse_kr_trade(cls, raw: str) -> dict[str, Any] | None:
        fields = str(raw or "").split("^")
        if len(fields) < 12:
            return None
        last = cls._number(fields[2])
        if not last:
            return None
        parsed = {
            "market": "KR",
            "symbol": fields[0],
            "last": last,
            "ask": cls._number(fields[10]),
            "bid": cls._number(fields[11]),
        }
        # Official H0STCNT0 KRX feed positions: [1] native exchange time,
        # [6] *native* weighted-average share price, [13] cumulative volume,
        # [33] native trading day. These fields are from the SAME trade record.
        # Short legacy price-only records never synthesize volume/VWAP/date.
        if len(fields) >= 14:
            parsed["stck_cntg_hour"] = str(fields[1])
            parsed["acml_vol"] = cls._number(fields[13])
        if len(fields) >= 34:
            parsed["wghn_avrg_stck_prc"] = cls._number(fields[6])
            native_day = str(fields[33]).strip()
            if len(native_day) == 8 and native_day.isdigit():
                parsed["stck_bsop_date"] = native_day
        return parsed

    @classmethod
    def parse_us_trade(cls, raw: str) -> dict[str, Any] | None:
        fields = str(raw or "").split("^")
        # KIS currently exposes a 25-field helper layout, while legacy/raw
        # samples include one extra leading realtime-code field. Accept both
        # explicitly so LAST/PBID/PASK cannot shift silently.
        second_field = str(fields[1] if len(fields) > 1 else "").strip().upper()
        # Legacy/raw layout has a separate realtime-market code followed by the
        # ticker. Current helper layout starts with the subscription symbol and
        # has numeric ZDIV in field 1. This distinction also prevents a trailing
        # delimiter on a 25-field message from being mistaken for legacy.
        legacy_layout = bool(
            len(fields) >= 26
            and second_field
            and cls._number(second_field) is None
        )
        if legacy_layout:
            # The legacy row can contain two independently encoded native pair
            # identities. Never let the first field supply the venue while a
            # conflicting second field supplies the normalized ticker. This
            # is a rejection-only check; the existing decoding below remains
            # unchanged, including the plain-ticker compatibility layout.
            prefixes = ("DNAS", "DNYS", "DAMS")
            first = fields[0].strip().upper()
            first_prefix, second_prefix = first[:4], second_field[:4]
            if first_prefix in prefixes:
                if len(second_field) > 4 and second_prefix in prefixes and second_prefix != first_prefix:
                    return None
                if len(first) > 4 and cls._normalize_symbol("US", first) != cls._normalize_symbol("US", second_field):
                    return None
            symbol_field = second_field
            last_idx, bid_idx, ask_idx = 11, 15, 16
        elif len(fields) >= 16:
            symbol_field = fields[0]
            last_idx, bid_idx, ask_idx = 10, 14, 15
        else:
            return None
        last = cls._number(fields[last_idx])
        if not last:
            return None
        exchange_probe = fields[0] if str(fields[0]).startswith(("DNAS", "DNYS", "DAMS")) else symbol_field
        exchange = None
        if exchange_probe.startswith("DNAS"):
            exchange = "NASDAQ"
        elif exchange_probe.startswith("DNYS"):
            exchange = "NYSE"
        elif exchange_probe.startswith("DAMS"):
            exchange = "AMEX"
        parsed = {
            "market": "US",
            "symbol": cls._normalize_symbol("US", symbol_field),
            "last": last,
            "bid": cls._number(fields[bid_idx]),
            "ask": cls._number(fields[ask_idx]),
            "exchange": exchange,
        }

        width=26 if legacy_layout else 25
        if len(fields)==width or (len(fields)==width+1 and fields[-1]==""):
            from .us_native_trade_clock import native_us_trade_clock
            offset=4 if legacy_layout else 3
            native=native_us_trade_clock(exchange=exchange,local_day=fields[offset],
                local_time=fields[offset+1],kst_day=fields[offset+2],kst_time=fields[offset+3])
            if native is not None:parsed["us_native_clock"]=native
        return parsed
