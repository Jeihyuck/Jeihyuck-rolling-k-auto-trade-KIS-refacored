# -*- coding: utf-8 -*-
"""KIS WebSocket-first realtime price cache shared by KR and US.

Price streams only. Account fill notices remain on the existing broker/reconcile path.
The service lazily obtains the KIS WebSocket approval key from the existing App Key/
Secret, subscribes symbols on demand, reconnects/re-subscribes after disconnects, and
keeps a process-local freshness-tagged cache. REST callers remain authoritative
fallbacks when no fresh WebSocket quote is available.
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import threading
import time
import uuid
from dataclasses import dataclass
from typing import Any

import requests

logger = logging.getLogger(__name__)


def _env_flag(name: str, default: bool = True) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    return str(raw).strip().lower() in {"1", "true", "yes", "y", "on"}


def _env_float(name: str, default: float) -> float:
    try:
        return float(os.getenv(name, str(default)) or default)
    except (TypeError, ValueError):
        return float(default)


@dataclass(frozen=True)
class RealtimeQuote:
    market: str
    symbol: str
    last: float
    bid: float | None
    ask: float | None
    received_at: float
    source: str = "KIS_WEBSOCKET"
    exchange: str | None = None
    acml_vol: float | None = None
    stck_cntg_hour: str | None = None
    wghn_avrg_stck_prc: float | None = None
    stck_bsop_date: str | None = None
    us_native_clock: dict | None = None

    def as_dict(self) -> dict[str, Any]:
        age = max(0.0, time.time() - self.received_at)
        result = {
            "market": self.market,
            "symbol": self.symbol,
            "last": self.last,
            "prpr": self.last,
            "stck_prpr": self.last if self.market == "KR" else None,
            "bid": self.bid,
            "ask": self.ask,
            "received_at": self.received_at,
            "age_sec": age,
            "stale": False,
            "quality": "fresh",
            "source": self.source,
            # Provenance: self.symbol is parsed from the WS KIS trade frame,
            # not inferred from the caller's requested symbol.
            "source_identity": "KIS_WS_PARSED_SYMBOL",
            "requested_symbol": self.symbol,
            "exchange": self.exchange,
            "raw": {
                "source": self.source,
                "received_at": self.received_at,
                "age_sec": age,
            },
        }
        if self.market == "US" and self.us_native_clock:
            result.update(self.us_native_clock)
        if self.market == "KR":
            if self.acml_vol is not None:
                result["acml_vol"] = self.acml_vol
            if self.stck_cntg_hour:
                result["stck_cntg_hour"] = self.stck_cntg_hour
            if self.wghn_avrg_stck_prc is not None:
                result["wghn_avrg_stck_prc"] = self.wghn_avrg_stck_prc
            if self.stck_bsop_date:
                result["stck_bsop_date"] = self.stck_bsop_date
        return result


class KisWebSocketPriceService:
    KR_TR_ID = "H0STCNT0"
    US_TR_ID = "HDFSCNT0"
    _US_PREFIX = {
        "NASD": "DNAS",
        "NASDAQ": "DNAS",
        "NAS": "DNAS",
        "NYSE": "DNYS",
        "NYS": "DNYS",
        "AMEX": "DAMS",
        "AMS": "DAMS",
    }

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._quotes: dict[tuple[str, str], RealtimeQuote] = {}
        self._desired: dict[tuple[str, str], tuple[str, str]] = {}
        self._thread: threading.Thread | None = None
        self._stop = threading.Event()
        self._connected = threading.Event()
        self._last_error: str | None = None
        self._connection_count = 0
        self._connection_generation: str | None = None
        self._kr_generation_sent: set[tuple[str, str]] = set()
        self._kr_generation_seen: set[str] = set()
        self._kr_lookup_status: dict[str, str] = {}
        self._reconnect_count = 0
        self._approval_obtained = False
        self._broker_subscriptions_acked: set[tuple[str, str]] = set()
        self._retry_subscriptions: set[tuple[str, str]] = set()
        self._subscription_retry_after: dict[tuple[str, str], float] = {}
        self._subscription_retry_attempts: dict[tuple[str, str], int] = {}
        self._pending_unsubscribes: set[tuple[str, str]] = set()
        # One broker-level appkey contention affects all subscription IDs;
        # individual 1..15sec retries otherwise hammer KIS for each symbol.
        self._appkey_busy_until: float = 0.0
        self._appkey_busy_events: int = 0

    def enabled(self) -> bool:
        if os.getenv("US_PREP_SCAN_NO_WS") == "1":
            return False
        if os.getenv("PYTEST_CURRENT_TEST") and not _env_flag("KIS_WS_PRICE_TEST_ENABLE", False):
            return False
        return _env_flag("KIS_WS_PRICE_ENABLED", True)

    def network_allowed(self, market: str) -> bool:
        """Respect existing no-network contracts before approval-key HTTP/socket startup."""
        if not self.enabled():
            return False
        if _env_flag("KIS_WS_PRICE_FORCE_ENABLE", False):
            return True
        if _env_flag("KIS_EXPLICIT_OFFLINE", False):
            return False
        if str(os.getenv("DIAG_KIS_CALLS_ENABLED") or "").strip() == "0":
            return False
        force_http = str(os.getenv("FORCE_HTTP") or "0").strip() == "1"
        if _env_flag("MINERVINI_ONLY", False) and not force_http:
            return False
        market_u = str(market or "").upper()
        raw = (
            os.getenv("US_KIS_HTTP_ENABLED")
            if market_u == "US" and os.getenv("US_KIS_HTTP_ENABLED") is not None
            else os.getenv("KIS_HTTP_ENABLED", "AUTO")
        )
        http_policy = str(raw or "AUTO").strip().upper()
        if http_policy in {"0", "FALSE", "NO", "OFF"}:
            return force_http
        if http_policy == "AUTO":
            strategy_mode = str(os.getenv("STRATEGY_MODE") or "").strip().upper()
            if market_u == "US":
                # The independently spawned collector is a *read-only* market
                # data worker, not a trading strategy. It has no order client
                # and must not require STRATEGY_MODE=LIVE to subscribe under
                # HTTP=AUTO. Explicit offline/HTTP=OFF/diagnostic-stop policy
                # above still denies all network access.
                collector_read_only = (
                    str(os.getenv("US_WS_COLLECTOR_ROLE") or "") == "READ_ONLY"
                    and _env_flag("US_WS_COLLECTOR_ENABLED", False)
                )
                return collector_read_only or strategy_mode in {"LIVE", "INTENT_ONLY"} or force_http
            return strategy_mode == "LIVE" or force_http
        return True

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

    @classmethod
    def us_subscription_key(cls, symbol: str, exchange: str) -> str:
        prefix = cls._US_PREFIX.get(str(exchange or "").strip().upper(), "DNAS")
        return f"{prefix}{cls._normalize_symbol('US', symbol)}"

    def subscribe_kr(self, symbol: str) -> None:
        if not self.network_allowed("KR"):
            return
        symbol = self._normalize_symbol("KR", symbol)
        if not symbol:
            return
        with self._lock:
            self._desired[("KR", symbol)] = (self.KR_TR_ID, symbol)
        self._ensure_started()

    def prioritize_kr_symbols(
        self,
        *,
        holdings: list[str],
        unresolved_orders: list[str],
        final30: list[str],
    ) -> dict[str, int]:
        """Reserve scarce WS slots for KR owner-held and open-order symbols.

        Does not change strategy signals or REST fallback. Excess symbols
        continue through the ordinary freshness-checked REST quote path.
        """
        if not self.network_allowed("KR"):
            return {"priority": 0, "desired": 0, "overflow": 0}
        ordered: list[str] = []
        for group in (holdings, unresolved_orders, final30):
            for raw in group or []:
                normalized = self._normalize_symbol("KR", raw)
                if normalized.isdigit() and len(normalized) == 6 and normalized != "000000" and normalized not in ordered:
                    ordered.append(normalized)
        with self._lock:
            old = dict(self._desired)
            arranged: dict[tuple[str, str], tuple[str, str]] = {
                ("KR", sym): (self.KR_TR_ID, sym) for sym in ordered
            }
            arranged.update({key: value for key, value in old.items() if key not in arranged})
            self._desired = arranged
            max_count = max(1, int(float(os.getenv("KIS_WS_MAX_SUBSCRIPTIONS", "40") or 40)))
            total = len(arranged)
        self._ensure_started()
        logger.info(
            "[KR_WS][OWNER_PRIORITY] holdings=%s unresolved=%s final30=%s priority=%s desired=%s slots=%s overflow=%s",
            len(holdings or []), len(unresolved_orders or []), len(final30 or []),
            len(ordered), total, max_count, max(0, total - max_count),
        )
        return {"priority": len(ordered), "desired": total, "overflow": max(0, total - max_count)}

    def subscribe_us(self, symbol: str, exchange: str) -> bool:
        if not self.network_allowed("US"):
            return False
        symbol = self._normalize_symbol("US", symbol)
        if not symbol:
            return False
        key = self.us_subscription_key(symbol, exchange)
        with self._lock:
            self._desired[("US", symbol)] = (self.US_TR_ID, key)
        self._ensure_started()
        return True

    def prioritize_us_holdings(self, pairs: list[tuple[str, str]]) -> bool:
        """Promote verified holdings ahead of unsent candidate subscriptions.

        Preserve existing subscription identities and broker slots. In
        particular, no unsubscribe, reconnect or capacity increase is implied
        by this method; a full socket still uses the existing REST fallback.
        """
        if not self.network_allowed("US") or not 1 <= len(pairs) <= 40:
            return False
        priority = {}
        for raw_symbol, raw_exchange in pairs:
            symbol = self._normalize_symbol("US", raw_symbol)
            prefix = self._US_PREFIX.get(str(raw_exchange or "").strip().upper())
            logical_key = ("US", symbol)
            if (not symbol or len(symbol) > 16 or prefix is None
                    or logical_key in priority):
                return False
            priority[logical_key] = (self.US_TR_ID, prefix + symbol)
        with self._lock:
            old = self._desired
            # Never silently change a live subscription's exchange identity.
            if any(key in old and old[key] != value for key, value in priority.items()):
                return False
            arranged = {**priority, **{key: value for key, value in old.items()
                                      if key not in priority}}
            changed = list(old.items()) != list(arranged.items())
            added = len(arranged) - len(old)
            if changed:
                self._desired = arranged
        if changed:
            self._ensure_started()
            logger.info("[US_WS][HOLDING_PRIORITY] holdings=%d new=%d desired=%d action=READ_ONLY_NO_EVICTION",
                        len(priority), added, len(arranged))
        return True

    def _log_kr_lookup_locked(self, symbol: str, status: str, age: float | None) -> None:
        # Log transitions, not every hot-path lookup. A WS cache MISS does not
        # itself prove REST was attempted or supplied a usable execution quote.
        generation = self._connection_generation
        if not generation or self._kr_lookup_status.get(symbol) == status:
            return
        self._kr_lookup_status[symbol] = status
        logger.info(
            "[KR_WS_LIFECYCLE][LOOKUP] generation=%s symbol=%s status=%s age_sec=%s",
            generation, symbol, status, round(age, 3) if age is not None else None,
        )

    def get_fresh_quote(self, market: str, symbol: str, *, max_age_sec: float) -> dict[str, Any] | None:
        if not self.network_allowed(market):
            return None
        key = (str(market or "").upper(), self._normalize_symbol(market, symbol))
        with self._lock:
            # Keep lookup and generation invalidation serialized.
            if time.monotonic() < self._appkey_busy_until:
                if key[0] == "KR":
                    self._log_kr_lookup_locked(key[1], "APPKEY_BUSY", None)
                return None
            quote = self._quotes.get(key)
            if not quote:
                if key[0] == "KR":
                    self._log_kr_lookup_locked(key[1], "NO_TRADE", None)
                return None
            age = max(0.0, time.time() - quote.received_at)
            if age > max(0.05, float(max_age_sec)):
                if key[0] == "KR":
                    self._log_kr_lookup_locked(key[1], "STALE_TRADE", age)
                return None
            out = quote.as_dict()
            out["age_sec"] = age
            if key[0] == "KR":
                self._log_kr_lookup_locked(key[1], "FRESH_TRADE", age)
                if self._connection_generation:
                    out["ws_collector_generation"] = self._connection_generation
            return out

    def get_us_quote_with_status(
        self, symbol: str, exchange: str, *, max_age_sec: float,
    ) -> tuple[dict[str, Any] | None, str]:
        """Read one exact US pair and classify misses from the same locked snapshot.

        No subscription, HTTP request, retry, or cache lifetime change here.
        A requested/ACKed subscription is not evidence that a trade arrived.
        """
        if not self.network_allowed("US"):
            return None, "SUBSCRIPTION_DISABLED"
        symbol = self._normalize_symbol("US", symbol)
        logical_key = ("US", symbol)
        prefix = self._US_PREFIX.get(str(exchange or "").strip().upper())
        if not symbol or prefix is None:
            return None, "EXCHANGE_UNVERIFIED"
        subscription = (self.US_TR_ID, prefix + symbol)
        with self._lock:
            if time.monotonic() < self._appkey_busy_until:
                return None, "APPKEY_BUSY"
            if not self._connected.is_set():
                return None, "COLLECTOR_DISCONNECTED"
            desired = self._desired.get(logical_key)
            # A different requested exchange is never a usable quote for
            # this request, even if it has a fresh timestamp.
            if desired is None:
                return None, "NOT_SUBSCRIBED"
            if desired != subscription:
                return None, "EXCHANGE_MISMATCH"
            quote = self._quotes.get(logical_key)
            if quote is None:
                reason = (
                    "NO_FIRST_QUOTE" if subscription in self._broker_subscriptions_acked
                    else "SUBSCRIBE_PENDING"
                )
                return None, reason
            quote_prefix = self._US_PREFIX.get(str(quote.exchange or "").strip().upper())
            if quote_prefix is not None and quote_prefix != prefix:
                return None, "EXCHANGE_MISMATCH"
            age = time.time() - quote.received_at
            if age < 0:
                return None, "QUOTE_CLOCK_INVALID"
            if age > max(0.05, float(max_age_sec)):
                return None, "QUOTE_STALE"
            out = quote.as_dict()
            out["age_sec"] = age
            # Connection identity comes from this exact locked read, not
            # the collector process lifetime (which can survive reconnect).
            if self._connection_generation:
                out["ws_connection_generation"] = self._connection_generation
            return out, "OK"

    def wait_for_fresh_quote(
        self,
        market: str,
        symbol: str,
        *,
        max_age_sec: float,
        wait_sec: float,
    ) -> dict[str, Any] | None:
        if not self.enabled():
            return None
        deadline = time.monotonic() + max(0.0, float(wait_sec))
        while True:
            quote = self.get_fresh_quote(market, symbol, max_age_sec=max_age_sec)
            if quote:
                return quote
            if time.monotonic() >= deadline:
                return None
            time.sleep(0.02)

    def put_quote(
        self,
        *,
        market: str,
        symbol: str,
        last: float,
        bid: float | None = None,
        ask: float | None = None,
        exchange: str | None = None,
        received_at: float | None = None,
        acml_vol: float | None = None,
        stck_cntg_hour: str | None = None,
        wghn_avrg_stck_prc: float | None = None,
        stck_bsop_date: str | None = None,
        us_native_clock: dict | None = None,
    ) -> None:
        if not last or float(last) <= 0:
            return
        normalized = self._normalize_symbol(market, symbol)
        verified_native_clock = None
        if str(market).upper()=="US" and isinstance(us_native_clock,dict):
            from trader.marketdata.us_native_trade_clock import native_us_trade_clock
            verified_native_clock=native_us_trade_clock(
                exchange=exchange, local_day=us_native_clock.get("native_local_date"),
                local_time=us_native_clock.get("native_local_time"),
                kst_day=us_native_clock.get("native_kst_date"),
                kst_time=us_native_clock.get("native_kst_time"))
        quote = RealtimeQuote(
            market=str(market).upper(),
            symbol=normalized,
            last=float(last),
            bid=float(bid) if bid not in (None, "") and float(bid) > 0 else None,
            ask=float(ask) if ask not in (None, "") and float(ask) > 0 else None,
            received_at=float(received_at or time.time()),
            exchange=exchange,
            acml_vol=float(acml_vol) if acml_vol is not None and float(acml_vol) > 0 else None,
            stck_cntg_hour=str(stck_cntg_hour) if stck_cntg_hour else None,
            wghn_avrg_stck_prc=(
                float(wghn_avrg_stck_prc)
                if wghn_avrg_stck_prc is not None and float(wghn_avrg_stck_prc) > 0 else None
            ),
            stck_bsop_date=(
                str(stck_bsop_date)
                if stck_bsop_date and len(str(stck_bsop_date)) == 8
                and str(stck_bsop_date).isdigit() else None
            ),
            us_native_clock=verified_native_clock,
        )
        with self._lock:
            self._quotes[(quote.market, quote.symbol)] = quote
            if (quote.market == "KR" and self._connection_generation
                    and quote.symbol not in self._kr_generation_seen):
                self._kr_generation_seen.add(quote.symbol)
                subscription = (self.KR_TR_ID, quote.symbol)
                logger.info(
                    "[KR_WS_LIFECYCLE][FIRST_TRADE] generation=%s symbol=%s "
                    "request_seen=%d ack_seen=%d bid_ask_valid=%d native_clock=%d cumulative=%d",
                    self._connection_generation, quote.symbol,
                    int(subscription in self._kr_generation_sent),
                    int(subscription in self._broker_subscriptions_acked),
                    int(quote.bid is not None and quote.ask is not None and quote.ask >= quote.bid),
                    int(bool(quote.stck_bsop_date and quote.stck_cntg_hour)),
                    int(quote.acml_vol is not None),
                )

    def stats(self) -> dict[str, Any]:
        with self._lock:
            desired = len(self._desired)
            quotes = len(self._quotes)
            latest_received_at = max(
                (float(q.received_at) for q in self._quotes.values()), default=0.0
            )
            acked_subscriptions = len(self._broker_subscriptions_acked)
            approval_obtained = self._approval_obtained
        connected = self._connected.is_set()
        return {
            "enabled": self.enabled(),
            "connected": connected,
            "subscriptions": desired,  # requested, not broker-ACKed subscriptions
            "broker_subscription_acks": acked_subscriptions,
            "approval_obtained": approval_obtained,
            "quotes": quotes,
            "quotes_received": quotes > 0,
            "last_received_age_sec": (
                max(0.0, time.time() - latest_received_at)
                if latest_received_at > 0 else None
            ),
            "connections": self._connection_count,
            "reconnects": self._reconnect_count,
            "last_error": self._last_error,
            "appkey_busy_events": self._appkey_busy_events,
            "appkey_busy": time.monotonic() < self._appkey_busy_until,
        }

    def _ensure_started(self) -> None:
        if not self.enabled():
            return
        with self._lock:
            if self._thread and self._thread.is_alive():
                return
            self._stop.clear()
            self._thread = threading.Thread(
                target=self._thread_main,
                name="kis-ws-price",
                daemon=True,
            )
            self._thread.start()

    def _thread_main(self) -> None:
        try:
            asyncio.run(self._run_forever())
        except Exception as exc:  # pragma: no cover - defensive outer boundary
            self._last_error = f"{type(exc).__name__}: {exc}"
            logger.exception("[KIS_WS][FATAL] err=%s", exc)

    @staticmethod
    def _us_process() -> bool:
        scope = str(
            os.getenv("MARKET_SCOPE")
            or os.getenv("TRADING_MARKET")
            or os.getenv("TRADING_REGION")
            or ""
        ).strip().upper()
        return scope == "US"

    def _credentials(self) -> tuple[str, str]:
        if self._us_process():
            key = str(os.getenv("KIS_US_APP_KEY") or os.getenv("KIS_APP_KEY") or "").strip()
            secret = str(os.getenv("KIS_US_APP_SECRET") or os.getenv("KIS_APP_SECRET") or "").strip()
        else:
            key = str(os.getenv("KIS_APP_KEY") or os.getenv("KIS_US_APP_KEY") or "").strip()
            secret = str(os.getenv("KIS_APP_SECRET") or os.getenv("KIS_US_APP_SECRET") or "").strip()
        return key, secret

    def _rest_base(self) -> str:
        if self._us_process():
            explicit = str(
                os.getenv("KIS_US_REST_URL")
                or os.getenv("KIS_REST_URL")
                or os.getenv("API_BASE_URL")
                or ""
            ).strip().rstrip("/")
        else:
            explicit = str(
                os.getenv("KIS_REST_URL")
                or os.getenv("API_BASE_URL")
                or ""
            ).strip().rstrip("/")
        if explicit:
            return explicit
        env = str(os.getenv("KIS_ENV") or "practice").strip().lower()
        return "https://openapi.koreainvestment.com:9443" if env == "real" else "https://openapivts.koreainvestment.com:29443"

    def _ws_url(self) -> str:
        explicit = str(os.getenv("KIS_WS_URL") or "").strip()
        if explicit:
            return explicit
        env = str(os.getenv("KIS_ENV") or "practice").strip().lower()
        base = "ws://ops.koreainvestment.com:21000" if env == "real" else "ws://ops.koreainvestment.com:31000"
        return f"{base}/tryitout"

    def _acquire_owner_lock(self):
        """Exclusive cross-process KIS WS appkey owner within the WSL host.

        A competing KR/US session sharing the same *credential* must use the
        REST fallback, not open another WebSocket and flood 'appkey in use'.
        This is an OS flock lifetime lease: abnormal process exit releases
        the lock automatically. No credential is ever persisted or logged.
        """
        import fcntl
        import hashlib
        import tempfile
        from pathlib import Path

        appkey, secret = self._credentials()
        if not appkey or not secret:
            raise RuntimeError("KIS_WS_OWNER_MISSING_CREDENTIALS")
        identity = (str(os.getenv("KIS_ENV") or "practice").lower()
                    + "\0" + appkey).encode("utf-8")
        digest = hashlib.sha256(identity).hexdigest()
        lock_dir = Path(os.getenv("KIS_WS_OWNER_LOCK_DIR") or
                        str(Path(tempfile.gettempdir()) / "nullim-kis-ws-owner"))
        lock_dir.mkdir(parents=True, exist_ok=True)
        path = lock_dir / (digest + ".lock")
        stream = path.open("a+b")
        try:
            fcntl.flock(stream.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            # The advisory lock, not PID metadata, is the owner authority.
            stream.seek(0)
            stream.truncate()
            stream.write(("pid=%s\n" % os.getpid()).encode("ascii"))
            stream.flush()
            return stream
        except BlockingIOError:
            stream.close()
            return None
        except Exception:
            stream.close()
            raise

    @staticmethod
    def _release_owner_lock(stream) -> None:
        if stream is None:
            return
        try:
            import fcntl
            fcntl.flock(stream.fileno(), fcntl.LOCK_UN)
        finally:
            stream.close()

    def _approval_key(self) -> str:
        app_key, app_secret = self._credentials()
        if not app_key or not app_secret:
            raise RuntimeError("KIS WebSocket credentials missing")
        url = f"{self._rest_base()}/oauth2/Approval"
        response = requests.post(
            url,
            headers={"content-type": "application/json"},
            json={
                "grant_type": "client_credentials",
                "appkey": app_key,
                "secretkey": app_secret,
            },
            timeout=(3.0, 7.0),
        )
        response.raise_for_status()
        data = response.json()
        approval = str(data.get("approval_key") or "").strip()
        if not approval:
            raise RuntimeError(f"KIS approval_key missing rt={data.get('rt_cd')} msg={data.get('msg1')}")
        return approval

    def _schedule_appkey_contention(self, *, now_mono: float | None = None) -> float:
        """Broker-wide anonymous appkey collision: hold ALL subscriptions.

        The real KIS error contains tr_id=(null), tr_key empty. It is not a
        per-symbol rejection; reconnecting instantly just floods the broker.
        Pause globally and requeue every previously sent symbol for a future
        verified ACK. REST remains the existing freshness-checked fallback.
        """
        now_value = time.monotonic() if now_mono is None else float(now_mono)
        with self._lock:
            self._appkey_busy_events += 1
            base = max(30.0, _env_float("KIS_WS_APPKEY_BUSY_BASE_SEC", 60.0))
            cap = max(base, _env_float("KIS_WS_APPKEY_BUSY_MAX_SEC", 300.0))
            delay = min(cap, base * (2 ** min(self._appkey_busy_events - 1, 5)))
            self._appkey_busy_until = max(self._appkey_busy_until, now_value + delay)
            for subscription in self._desired.values():
                self._retry_subscriptions.add(subscription)
                self._subscription_retry_after[subscription] = max(
                    self._subscription_retry_after.get(subscription, 0.0),
                    self._appkey_busy_until,
                )
            self._broker_subscriptions_acked.clear()
            # No stale websocket price may pass as executable KIS market data
            # while ownership is contested. REST can be used independently.
            self._quotes.clear()
            self._last_error = "KIS_WS_APPKEY_ALREADY_IN_USE"
        return delay

    def _schedule_subscription_retry(
        self,
        subscription: tuple[str, str],
        *,
        now_mono: float | None = None,
        appkey_conflict: bool = False,
    ) -> float:
        """Bound retries; appkey ownership errors pause every subscription."""
        now_value = time.monotonic() if now_mono is None else float(now_mono)
        base = max(0.1, _env_float("KIS_WS_SUBSCRIBE_RETRY_BASE_SEC", 1.0))
        max_delay = max(base, _env_float("KIS_WS_SUBSCRIBE_RETRY_MAX_SEC", 15.0))
        with self._lock:
            attempt = int(self._subscription_retry_attempts.get(subscription, 0) or 0) + 1
            self._subscription_retry_attempts[subscription] = attempt
            delay = min(max_delay, base * (2 ** max(0, attempt - 1)))
            if appkey_conflict:
                self._appkey_busy_events += 1
                busy_base = max(30.0, _env_float(
                    "KIS_WS_APPKEY_BUSY_BASE_SEC", 60.0,
                ))
                busy_max = max(busy_base, _env_float(
                    "KIS_WS_APPKEY_BUSY_MAX_SEC", 300.0,
                ))
                cooldown = min(
                    busy_max,
                    busy_base * (2 ** min(self._appkey_busy_events - 1, 5)),
                )
                self._appkey_busy_until = max(
                    self._appkey_busy_until, now_value + cooldown,
                )
                delay = max(delay, cooldown)
                self._last_error = "KIS_WS_APPKEY_ALREADY_IN_USE"
            self._subscription_retry_after[subscription] = now_value + delay
            self._retry_subscriptions.add(subscription)
            self._broker_subscriptions_acked.discard(subscription)
        return delay

    def _clear_subscription_retry(self, subscription: tuple[str, str]) -> None:
        with self._lock:
            self._subscription_retry_after.pop(subscription, None)
            self._subscription_retry_attempts.pop(subscription, None)
            self._retry_subscriptions.discard(subscription)

    def _next_pending_subscription(
        self,
        desired: dict[tuple[str, str], tuple[str, str]],
        sent: set[tuple[str, str]],
        *,
        max_subscriptions: int,
        now_mono: float,
    ) -> tuple[tuple[str, str], tuple[str, str]] | None:
        """Pick a ready symbol fairly; rejected symbols wait for their backoff."""
        with self._lock:
            if self._appkey_busy_until > now_mono:
                return None  # REST remains the freshness-checked fallback.
            retry_after = dict(self._subscription_retry_after)
        for logical_key, subscription in list(desired.items())[:max_subscriptions]:
            if logical_key in sent:
                continue
            if float(retry_after.get(subscription, 0.0) or 0.0) > float(now_mono):
                continue
            return logical_key, subscription
        return None

    def _invalidate_connection(self) -> None:
        # Every exit (including cancellation/graceful stop and failed owner
        # IPC startup) invalidates native cache and broker ACK evidence.
        with self._lock:
            generation = self._connection_generation
            self._connected.clear()
            self._quotes.clear()
            self._broker_subscriptions_acked.clear()
            self._pending_unsubscribes.clear()
            self._approval_obtained = False
            self._connection_generation = None
            self._kr_generation_sent.clear()
            self._kr_generation_seen.clear()
            self._kr_lookup_status.clear()
        if generation:
            logger.info("[KIS_WS][GENERATION_END] generation=%s", generation)

    async def _run_forever(self) -> None:
        try:
            import websockets
        except ImportError as exc:  # pragma: no cover
            self._last_error = "websockets dependency missing"
            logger.error("[KIS_WS][DISABLED] reason=dependency_missing")
            return

        from trader.marketdata import kr_ws_shared
        backoff = 1.0
        while not self._stop.is_set():
            owner_stream = None
            shared_server = None
            try:
                owner_stream = await asyncio.to_thread(self._acquire_owner_lock)
                if owner_stream is None:
                    self._last_error = "KIS_WS_APPKEY_OWNER_BUSY"
                    logger.warning(
                        "[KIS_WS][OWNER_BUSY] action=REST_FALLBACK "
                        "retry_after_sec=15 owner=OTHER_WSL_PROCESS "
                        "owner_pid_unverified=1",
                    )
                    await asyncio.sleep(15.0)
                    continue
                approval = await asyncio.to_thread(self._approval_key)
                with self._lock:
                    self._approval_obtained = bool(approval)
                async with websockets.connect(
                    self._ws_url(),
                    ping_interval=None,
                    close_timeout=2,
                    open_timeout=_env_float("KIS_WS_CONNECT_TIMEOUT_SEC", 7.0),
                    max_size=2**20,
                ) as ws:
                    with self._lock:
                        self._connection_count += 1
                        if self._connection_count > 1:
                            self._reconnect_count += 1
                        self._connection_generation = uuid.uuid4().hex
                        self._connected.set()
                    self._last_error = None
                    logger.info("[KIS_WS][CONNECTED] url=%s connection=%d generation=%s",
                                self._ws_url(), self._connection_count, self._connection_generation)
                    if kr_ws_shared.enabled() and not self._us_process() and self.network_allowed("KR"):
                        try:
                            shared_server = await kr_ws_shared.start_owner_server(self)
                            logger.info("[KR_WS_SHARED][OWNER_READY] pid=%d generation=%s",
                                        os.getpid(), shared_server[3])
                        except (OSError, ValueError, RuntimeError) as exc:
                            # Local native WS and existing REST remain usable.
                            logger.warning("[KR_WS_SHARED][OWNER_START_FAIL] type=%s", type(exc).__name__)
                    sent: set[tuple[str, str]] = set()
                    backoff = 1.0
                    last_subscribe_at = 0.0
                    pending_unsubscribe = None
                    unsubscribe_started = 0.0
                    while not self._stop.is_set():
                        with self._lock:
                            desired = dict(self._desired)
                            retry_subscriptions = set(self._retry_subscriptions)
                            self._retry_subscriptions.clear()
                        if retry_subscriptions:
                            for logical_key, subscription in desired.items():
                                if subscription in retry_subscriptions:
                                    sent.discard(logical_key)
                            logger.info(
                                "[KIS_WS][RESUBSCRIBE_QUEUED] count=%d action=BACKOFF_AND_CONTINUE_OTHERS",
                                len(retry_subscriptions),
                            )
                        max_subscriptions = int(float(os.getenv("KIS_WS_MAX_SUBSCRIPTIONS", "40") or 40))
                        if len(desired) > max_subscriptions:
                            logger.error(
                                "[KIS_WS][SUBSCRIPTION_LIMIT] desired=%d max=%d action=REST_FALLBACK_FOR_EXCESS",
                                len(desired), max_subscriptions,
                            )

                        # Rebalance already-sent KR subscriptions when owner
                        # priorities change after the connection started. An
                        # unsent/out-of-cap symbol must not occupy a slot at the
                        # expense of an active held position. KIS unsubscribe is
                        # tr_type=2; never increase the configured slot limit.
                        # Already active US slots remain owned by US. KR may
                        # rebalance only the remaining capacity on this socket.
                        other_sent = [key for key in sent if key[0] != "KR"]
                        target_keys = set(other_sent + [
                            key for key in desired if key not in other_sent
                        ][:max(0, max_subscriptions - len(other_sent))])
                        if pending_unsubscribe is not None:
                            old_key, subscription = pending_unsubscribe
                            with self._lock:
                                waiting = subscription in self._pending_unsubscribes
                            if not waiting:
                                sent.discard(old_key)
                                pending_unsubscribe = None
                            elif time.monotonic() - unsubscribe_started >= _env_float("KIS_WS_UNSUBSCRIBE_ACK_TIMEOUT_SEC", 3.0):
                                # A send is not a broker ACK. Reconnect to drop
                                # the old socket's slots before any replacement.
                                raise RuntimeError("KR_WS_UNSUBSCRIBE_ACK_TIMEOUT")
                        stale_kr = [
                            key for key in sent
                            if key[0] == "KR" and key not in target_keys
                        ]
                        if stale_kr and pending_unsubscribe is None and (time.monotonic() - last_subscribe_at >= _env_float("KIS_WS_SUBSCRIBE_INTERVAL_SEC", 0.5)):
                            old_key = stale_kr[0]
                            tr_id, tr_key = desired.get(old_key, (self.KR_TR_ID, old_key[1]))
                            subscription = (tr_id, tr_key)
                            with self._lock:
                                if subscription not in self._broker_subscriptions_acked:
                                    raise RuntimeError("KR_WS_REBALANCE_UNACKED_SUBSCRIPTION")
                                self._pending_unsubscribes.add(subscription)
                            pending_unsubscribe = (old_key, subscription)
                            unsubscribe_started = time.monotonic()
                            await ws.send(json.dumps({
                                "header": {
                                    "approval_key": approval, "custtype": "P",
                                    "tr_type": "2", "content-type": "utf-8",
                                },
                                "body": {"input": {"tr_id": tr_id, "tr_key": tr_key}},
                            }, ensure_ascii=False))
                            last_subscribe_at = time.monotonic()
                            logger.info("[KR_WS][REBALANCE_UNSUBSCRIBE] symbol=%s action=WAIT_BROKER_ACK", tr_key)

                        # Interleave subscribe and receive work. A rejected
                        # symbol is held behind its own retry deadline so it
                        # cannot starve later Final30/US subscriptions.
                        subscribe_interval = _env_float("KIS_WS_SUBSCRIBE_INTERVAL_SEC", 0.5)
                        now_mono = time.monotonic()
                        pending_item = self._next_pending_subscription(
                            {key: value for key, value in desired.items() if key in target_keys},
                            sent,
                            max_subscriptions=max_subscriptions,
                            now_mono=now_mono,
                        )
                        if pending_item and pending_unsubscribe is None and len(sent) < max_subscriptions and (now_mono - last_subscribe_at >= subscribe_interval):
                            logical_key, subscription = pending_item
                            tr_id, tr_key = subscription
                            payload = {
                                "header": {
                                    "approval_key": approval,
                                    "custtype": "P",
                                    "tr_type": "1",
                                    "content-type": "utf-8",
                                },
                                "body": {"input": {"tr_id": tr_id, "tr_key": tr_key}},
                            }
                            await ws.send(json.dumps(payload, ensure_ascii=False))
                            sent.add(logical_key)
                            last_subscribe_at = time.monotonic()
                            if logical_key[0] == "KR":
                                with self._lock:
                                    self._kr_generation_sent.add(subscription)
                                    logger.info(
                                        "[KR_WS_LIFECYCLE][REQUEST] generation=%s symbol=%s tr_id=%s",
                                        self._connection_generation, logical_key[1], tr_id,
                                    )
                            logger.info(
                                "[KIS_WS][SUBSCRIBE] market=%s symbol=%s tr_id=%s tr_key=%s",
                                logical_key[0], logical_key[1], tr_id, tr_key,
                            )

                        try:
                            message = await asyncio.wait_for(ws.recv(), timeout=0.20)
                        except asyncio.TimeoutError:
                            # Short cooperative sleep keeps the loop from spinning
                            # while preserving subscription pacing.
                            await asyncio.sleep(0.02)
                            continue
                        await self._handle_message(ws, message)
            except Exception as exc:
                self._invalidate_connection()
                self._last_error = f"{type(exc).__name__}: {exc}"
                logger.warning("[KIS_WS][DISCONNECTED] err=%s retry_sec=%.1f", self._last_error, backoff)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2.0, _env_float("KIS_WS_RECONNECT_MAX_SEC", 15.0))
            finally:
                self._invalidate_connection()
                try:
                    # The owner socket is closed before releasing the existing
                    # credential flock. A dead generation must not serve quotes.
                    if shared_server is not None:
                        await kr_ws_shared.close_owner_server(shared_server)
                finally:
                    self._release_owner_lock(owner_stream)

    async def _handle_message(self, ws: Any, message: Any) -> None:
        if isinstance(message, bytes):
            message = message.decode("utf-8", errors="ignore")
        text = str(message or "")
        if not text:
            return
        if text.startswith("{"):
            try:
                payload = json.loads(text)
            except Exception:
                return
            tr_id = str((payload.get("header") or {}).get("tr_id") or "")
            tr_key = str((payload.get("header") or {}).get("tr_key") or "")
            subscription = (tr_id, tr_key)
            with self._lock:
                unsubscribe_pending = subscription in self._pending_unsubscribes
            if unsubscribe_pending:
                if str((payload.get("body") or {}).get("rt_cd")) != "0":
                    raise RuntimeError("KR_WS_UNSUBSCRIBE_REJECTED")
                with self._lock:
                    self._pending_unsubscribes.discard(subscription)
                    self._broker_subscriptions_acked.discard(subscription)
                    self._quotes.pop(("KR", self._normalize_symbol("KR", tr_key)), None)
                self._clear_subscription_retry(subscription)
                return
            if tr_id == "PINGPONG":
                try:
                    await ws.pong(text.encode("utf-8"))
                except Exception:
                    pass
            elif str((payload.get("body") or {}).get("rt_cd") or "0") != "0":
                tr_key = str((payload.get("header") or {}).get("tr_key") or "")
                logger.warning(
                    "[KIS_WS][SUBSCRIBE_FAIL] tr_id=%s tr_key=%s msg=%s action=RETRY",
                    tr_id, tr_key, (payload.get("body") or {}).get("msg1"),
                )
                msg = str((payload.get("body") or {}).get("msg1") or "").upper()
                appkey_conflict = "ALREADY IN USE" in msg and "APPKEY" in msg
                if appkey_conflict:
                    # KIS's observed 2026-11-16 reply carried no usable
                    # subscription identity. Do NOT throw/reconnect in a loop.
                    delay = self._schedule_appkey_contention()
                    logger.warning(
                        "[KIS_WS][APPKEY_CONTENTION] identity_missing=%d "
                        "retry_all_after_sec=%.1f owner_unverified=1",
                        int(not (tr_id and tr_key)), delay,
                    )
                    return
                if tr_id and tr_key:
                    delay = self._schedule_subscription_retry((tr_id, tr_key))
                    logger.warning(
                        "[KIS_WS][SUBSCRIBE_RETRY_BACKOFF] tr_id=%s tr_key=%s delay_sec=%.2f",
                        tr_id, tr_key, delay,
                    )
                else:
                    # Unknown non-appkey rejection cannot identify a safe
                    # retry target, so reconnect with existing outer backoff.
                    raise RuntimeError(f"KIS WebSocket subscription rejected tr_id={tr_id or 'unknown'}")
            else:
                tr_key = str((payload.get("header") or {}).get("tr_key") or "")
                # KR lifecycle diagnostics require an explicit broker ACK.
                # Preserve the existing US/non-KR acknowledgement semantics.
                if (tr_id and tr_key and (tr_id != self.KR_TR_ID
                        or str((payload.get("body") or {}).get("rt_cd")) == "0")):
                    self._clear_subscription_retry((tr_id, tr_key))
                    with self._lock:
                        self._broker_subscriptions_acked.add((tr_id, tr_key))
                        if tr_id == self.KR_TR_ID and subscription in self._kr_generation_sent:
                            logger.info(
                                "[KR_WS_LIFECYCLE][ACK] generation=%s symbol=%s tr_id=%s",
                                self._connection_generation, tr_key, tr_id,
                            )
            return

        parts = text.split("|", 3)
        if len(parts) < 4:
            return
        tr_id = parts[1]
        try:
            record_count = max(1, int(parts[2] or 1))
        except (TypeError, ValueError):
            record_count = 1
        raw = parts[3]
        if tr_id == self.KR_TR_ID:
            # KIS added MARKET_CLS_CODE to the historic 46-field trade wire.
            # Multiple bundled records may now have width 47; a hard-coded
            # 46 silently shifts the next symbol and destroys source proof.
            total_fields = len(str(raw or "").split("^"))
            width = 46
            if record_count > 1 and total_fields % record_count == 0:
                candidate = total_fields // record_count
                if candidate in {46, 47}:
                    width = candidate
            self._handle_trade_records(raw, record_count, fields_per_record=width, parser=self.parse_kr_trade)
        elif tr_id == self.US_TR_ID:
            total_fields = len(str(raw or "").split("^"))
            fields_per_record = 25
            if record_count > 0 and total_fields % record_count == 0:
                candidate_width = total_fields // record_count
                if candidate_width in {25, 26}:
                    fields_per_record = candidate_width
            self._handle_trade_records(
                raw,
                record_count,
                fields_per_record=fields_per_record,
                parser=self.parse_us_trade,
            )

    def _handle_trade_records(
        self,
        raw: str,
        record_count: int,
        *,
        fields_per_record: int,
        parser: Any,
    ) -> None:
        fields = str(raw or "").split("^")
        if record_count <= 1:
            parsed = parser(raw)
            if parsed:
                self.put_quote(**parsed)
            return
        for index in range(record_count):
            start = index * fields_per_record
            chunk = fields[start:start + fields_per_record]
            if len(chunk) < fields_per_record:
                break
            parsed = parser("^".join(chunk))
            if parsed:
                self.put_quote(**parsed)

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
        # Only a complete known native layout may supply an exchange event
        # clock. Price-only compatibility frames still work as before, but
        # receipt timestamps never become an invented exchange timestamp.
        expected_width = 26 if legacy_layout else 25
        exact_fields = (len(fields)==expected_width
                        or (len(fields)==expected_width+1 and fields[-1]==""))
        if exact_fields:
            from trader.marketdata.us_native_trade_clock import native_us_trade_clock
            offset=4 if legacy_layout else 3
            native=native_us_trade_clock(
                exchange=exchange,
                local_day=fields[offset],local_time=fields[offset+1],
                kst_day=fields[offset+2],kst_time=fields[offset+3],
            )
            if native is not None:
                parsed["us_native_clock"]=native
        return parsed


_service = KisWebSocketPriceService()


def get_kis_ws_price_service() -> KisWebSocketPriceService:
    return _service
