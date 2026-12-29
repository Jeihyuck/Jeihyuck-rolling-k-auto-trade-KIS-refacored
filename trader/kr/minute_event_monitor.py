"""Read-only KR416 minute evaluation monitor, independent of long PB1 ticks.

Consumes only validated native completed-bar events. This never creates an
order, a BUY authorization, an independent writer, or a KIS API request.
Canonical PB1 SELL/risk/broker/DB gates remain the only execution path.
"""
from __future__ import annotations

from collections import deque
from trader.kr.regular_opening_clock import opening_clock
from datetime import datetime, time as dtime, timedelta
import logging
import threading
import time
from typing import Callable

from trader.kr.locked_minute_events import read_new_verified_events
from trader.kr.opening_bar_contract import KST

LOG = logging.getLogger(__name__)


def coalesce_fresh_notifications(events, *, now: datetime, date: str) -> list[dict]:
    """Keep the latest verified observation per symbol at a serial boundary.

    Does not authorize an order or carry a previous candidate decision.
    Retain capture time for queue-delay measurement. Older observations and
    evidence outside the current trading session cannot be attributed to a BUY.
    """
    if (now.tzinfo is None or now.astimezone(KST).date().isoformat() != date
            or not opening_clock(now.astimezone(KST).date(), 30) <= now.astimezone(KST).time() < dtime(15, 5)):
        return []
    latest = {}
    for event in events:
        try:
            if (not isinstance(event, dict)
                    or event.get("is_order_authorization") is not False
                    or event.get("tier") not in {"HOT", "WARM"}):
                continue
            code = event["code"]
            if not isinstance(code, str) or len(code) != 6 or not code.isascii() or not code.isdigit() or code == "122630":
                continue
            bar = datetime.fromisoformat(event["bar_ts"])
            if (bar.tzinfo is None or bar.astimezone(KST).date().isoformat() != date
                    or not 60 <= (now - bar).total_seconds() <= 180):
                continue
            if (code not in latest or bar > latest[code][0]
                    or (bar == latest[code][0]
                        and (event.get("proof_sha256") !=
                             latest[code][1].get("proof_sha256"))
                        and float(event.get("captured_monotonic") or 0) >=
                            float(latest[code][1].get("captured_monotonic") or 0))):
                latest[code] = (bar, dict(event))
        except (KeyError, TypeError, ValueError, OverflowError):
            continue
    return [entry[1] for entry in sorted(latest.values(),
            key=lambda entry: (entry[0], entry[1]["code"]))]


class LockedMinuteMonitor:
    """Verify every observable native minute while the serial writer is busy.

    A bounded in-memory notification queue is not a broker order queue.
    A same-symbol later native minute replaces no previously observed
    measurement; stale observations are discarded instead of traded.
    """

    def __init__(self, *, date: str, account_scope: str,
                 clock: Callable[[], datetime] | None = None,
                 reader: Callable | None = None,
                 interval_seconds: float = 1.0, max_events: int = 512):
        if not date or not account_scope:
            raise ValueError("KR_MINUTE_MONITOR_SCOPE_REQUIRED")
        self.date = date
        self.account_scope = account_scope
        self.clock = clock or (lambda: datetime.now(KST))
        self.reader = reader or read_new_verified_events
        self.interval = max(0.25, min(2.0, float(interval_seconds)))
        self._pending: deque[dict] = deque(maxlen=max(10, min(int(max_events), 4096)))
        self._seen: dict[str, str] = {}
        self._seen_proof: dict[str, str] = {}
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._worker: threading.Thread | None = None
        self._verified = 0
        self._delivered = 0
        self._duplicate_notifications = 0
        self._out_of_order_notifications = 0
        self._revised_native_proofs = 0
        self._expired = 0
        self._expired_superseded = 0
        self._expired_latest = 0
        self._delivery_ms_total = 0
        self._delivery_ms_max = 0
        self._delivery_measured = 0
        # Bounded distribution of actual verified-event -> serial-delivery
        # queue lag. This is NOT event -> final entry decision latency.
        self._delivery_ms_samples: deque[int] = deque(maxlen=2048)
        # Upper-bound delay from native completed-bar close until this monitor
        # observed its independently verified proof. This is not broker
        # event-to-order latency and does not measure source WS delivery.
        self._bar_close_to_monitor_ms_samples: deque[int] = deque(maxlen=2048)
        self._dropped = 0
        self._errors = 0

    def observe_once(self, at: datetime | None = None) -> int:
        now = at or self.clock()
        if (now.tzinfo is None or now.astimezone(KST).date().isoformat() != self.date
                or not opening_clock(now.astimezone(KST).date(), 30) <= now.astimezone(KST).time() < dtime(15, 5)):
            return 0
        with self._lock:
            seen = {
                code: stamp + "|" + self._seen_proof[code]
                if code in self._seen_proof else stamp
                for code, stamp in self._seen.items()
            }
        try:
            events = self.reader(date=self.date, account_scope=self.account_scope,
                                 now=now, seen=seen)
        except Exception as exc:
            with self._lock:
                self._errors += 1
            LOG.warning("[KR_MINUTE_MONITOR] state=DATA_WAIT error=%s action=NO_ORDER",
                        type(exc).__name__)
            return 0
        accepted = 0
        with self._lock:
            for event in events:
                if not isinstance(event, dict) or event.get("is_order_authorization") is not False:
                    continue
                symbol, stamp = event.get("code"), event.get("bar_ts")
                if (not isinstance(symbol, str) or len(symbol) != 6
                        or not symbol.isascii() or not symbol.isdigit()
                        or symbol == "122630" or event.get("tier") not in {"HOT", "WARM"}
                        or not isinstance(stamp, str)):
                    continue
                try:
                    parsed = datetime.fromisoformat(stamp)
                except ValueError:
                    continue
                if parsed.tzinfo is None or not 60 <= (now - parsed).total_seconds() <= 180:
                    continue
                previous = self._seen.get(symbol)
                if previous is not None:
                    try:
                        previous_dt = datetime.fromisoformat(previous)
                        if previous_dt.tzinfo is not None and parsed <= previous_dt:
                            if parsed == previous_dt:
                                prior_proof = self._seen_proof.get(symbol)
                                current_proof = event.get("proof_sha256")
                                if (not isinstance(prior_proof, str)
                                        or not isinstance(current_proof, str)
                                        or prior_proof == current_proof):
                                    self._duplicate_notifications += 1
                                    continue
                                # A new authenticated proof at the same
                                # completed bar is a revision, not a new bar.
                                self._revised_native_proofs += 1
                            else:
                                self._out_of_order_notifications += 1
                                continue
                    except (TypeError, ValueError, OverflowError):
                        # An untrusted cursor must not introduce a BUY permit.
                        # The usual native reader revalidates the evidence.
                        continue
                if len(self._pending) == self._pending.maxlen:
                    self._dropped += 1
                self._seen[symbol] = stamp
                self._seen_proof[symbol] = str(event.get("proof_sha256") or "")
                # Count the first observation of each native completed bar,
                # not a correction/revision of the same bar, so repairs never
                # inflate the close-to-observer distribution.
                if previous is None or parsed > previous_dt:
                    bar_close = parsed + timedelta(minutes=1)
                    close_lag_ms = int(max(0.0, (now - bar_close).total_seconds()) * 1000)
                    self._bar_close_to_monitor_ms_samples.append(close_lag_ms)
                    LOG.info(
                        "[KR_LATENCY][BAR_CLOSE_TO_MONITOR] code=%s bar_ts=%s "
                        "delay_ms=%s source=NATIVE_VERIFIED_PROOF "
                        "usable_snapshot_sla=UNVERIFIED order_authorization=0",
                        symbol, stamp, close_lag_ms,
                    )
                self._pending.append({**event, "captured_monotonic": time.monotonic(),
                                      "captured_at": now.isoformat()})
                self._verified += 1
                accepted += 1
                LOG.info("[KR_MINUTE_EVALUATION] code=%s tier=%s bar_ts=%s "
                         "state=NATIVE_VERIFIED_READY_FOR_CANONICAL "
                         "independent_of_running_tick=1 order_authorization=0",
                         symbol, event.get("tier"), stamp)
        return accepted

    def peek_fresh(self, at: datetime | None = None) -> list[dict]:
        """Non-consuming snapshot for safe pre-submit cooperative yield only."""
        now = at or self.clock()
        with self._lock:
            pending = list(self._pending)
        return coalesce_fresh_notifications(pending, now=now, date=self.date)

    def take_fresh(self, at: datetime | None = None) -> list[dict]:
        """Transfer notifications to the *single* canonical writer.

        Must be invoked only by the serial PB1 loop. No BUY authorization.
        """
        now = at or self.clock()
        if (now.tzinfo is None or now.astimezone(KST).date().isoformat() != self.date
                or not opening_clock(now.astimezone(KST).date(), 30) <= now.astimezone(KST).time() < dtime(15, 5)):
            return []
        result = []
        with self._lock:
            while self._pending:
                event = self._pending.popleft()
                try:
                    stamp = datetime.fromisoformat(event["bar_ts"])
                    age = (now - stamp).total_seconds()
                    if stamp.tzinfo is None or age < 60 or age > 180:
                        self._expired += 1
                        # Preserve the legacy total while distinguishing a
                        # newer observation of the same symbol from a latest
                        # observation that actually missed the serial boundary.
                        try:
                            newest = datetime.fromisoformat(self._seen.get(event["code"], ""))
                            superseded = newest.tzinfo is not None and newest > stamp
                        except (ValueError, KeyError, TypeError):
                            superseded = False
                        if superseded:
                            self._expired_superseded += 1
                        else:
                            self._expired_latest += 1
                        continue
                except (ValueError, KeyError, TypeError):
                    self._expired += 1
                    self._expired_latest += 1
                    continue
                result.append(event)
                try:
                    captured = datetime.fromisoformat(event["captured_at"])
                    wait_ms = int(max(0.0, (now - captured).total_seconds()) * 1000)
                    self._delivery_ms_total += wait_ms
                    self._delivery_ms_max = max(self._delivery_ms_max, wait_ms)
                    self._delivery_measured += 1
                    self._delivery_ms_samples.append(wait_ms)
                    LOG.info("[KR_MINUTE_MONITOR][DELIVERY] code=%s bar_ts=%s queue_ms=%s order_authorization=0",
                             event["code"], event["bar_ts"], wait_ms)
                except (ValueError, KeyError, TypeError):
                    pass
            self._delivered += len(result)
        return result

    def snapshot(self) -> dict[str, int | None]:
        with self._lock:
            _latencies = sorted(self._delivery_ms_samples)
            _bar_lags = sorted(self._bar_close_to_monitor_ms_samples)
            def _nearest_rank(samples: list[int], q: float) -> int | None:
                if not samples:
                    return None
                from math import ceil
                return samples[max(0, ceil(q * len(samples)) - 1)]
            return {"verified": self._verified, "delivered": self._delivered,
                    "duplicate_notifications": self._duplicate_notifications,
                    "out_of_order_notifications": self._out_of_order_notifications,
                    "revised_native_proofs": self._revised_native_proofs,
                    "expired": self._expired, "expired_superseded": self._expired_superseded,
                    "expired_latest": self._expired_latest, "dropped": self._dropped,
                    "delivery_measured": self._delivery_measured,
                    "delivery_sample_count": len(_latencies),
                    "delivery_p50_ms": _nearest_rank(_latencies, 0.50),
                    "delivery_p95_ms": _nearest_rank(_latencies, 0.95),
                    "delivery_p99_ms": _nearest_rank(_latencies, 0.99),
                    "bar_close_to_monitor_count": len(_bar_lags),
                    "bar_close_to_monitor_p50_ms": _nearest_rank(_bar_lags, 0.50),
                    "bar_close_to_monitor_p95_ms": _nearest_rank(_bar_lags, 0.95),
                    "bar_close_to_monitor_p99_ms": _nearest_rank(_bar_lags, 0.99),
                    "delivery_ms_total": self._delivery_ms_total,
                    "delivery_ms_max": self._delivery_ms_max,
                    "errors": self._errors, "pending": len(self._pending)}

    def _run(self) -> None:
        while not self._stop.wait(self.interval):
            self.observe_once()

    def start(self) -> None:
        if self._worker is not None:
            return
        self.observe_once()
        self._worker = threading.Thread(target=self._run, name="kr416-minute-readonly",
                                        daemon=True)
        self._worker.start()

    def stop(self) -> None:
        self._stop.set()
        if self._worker is not None:
            self._worker.join(timeout=3)
        LOG.info("[KR_MINUTE_MONITOR][FINAL] metrics=%s order_authorization=0",
                 self.snapshot())


class LockedMinutePreSubmitYield:
    """One cooperative restart before any broker submit, never a BUY permit.

    Only a normal tick without a boundary wake may defer. A tick already
    servicing a wake must finish its canonical gates, even if newer minutes
    arrive, to avoid endless restart starvation. Latch the first observation
    until the caller finalizes; do not drain the serial boundary queue.
    """

    def __init__(self, monitor: LockedMinuteMonitor, *, already_woken: bool):
        self.monitor = monitor
        self.enabled = not already_woken
        self.hit = None

    def check(self, *, now: datetime):
        if not self.enabled:
            return None
        if self.hit is not None:
            return self.hit
        events = self.monitor.peek_fresh(now)
        if events:
            self.hit = {**events[0], "is_order_authorization": False}
        return self.hit
