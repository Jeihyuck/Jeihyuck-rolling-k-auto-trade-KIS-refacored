"""Read-only KR416 minute evaluation monitor, independent of long PB1 ticks.

Consumes only validated native completed-bar events. This never creates an
order, a BUY authorization, an independent writer, or a KIS API request.
Canonical PB1 SELL/risk/broker/DB gates remain the only execution path.
"""
from __future__ import annotations

from collections import deque
from datetime import datetime, time as dtime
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
            or not dtime(9, 30) <= now.astimezone(KST).time() < dtime(15, 5)):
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
            if code not in latest or bar > latest[code][0]:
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
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._worker: threading.Thread | None = None
        self._verified = 0
        self._delivered = 0
        self._expired = 0
        self._dropped = 0
        self._errors = 0

    def observe_once(self, at: datetime | None = None) -> int:
        now = at or self.clock()
        if (now.tzinfo is None or now.astimezone(KST).date().isoformat() != self.date
                or not dtime(9, 30) <= now.astimezone(KST).time() < dtime(15, 5)):
            return 0
        with self._lock:
            seen = dict(self._seen)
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
                if not isinstance(symbol, str) or not isinstance(stamp, str):
                    continue
                try:
                    parsed = datetime.fromisoformat(stamp)
                except ValueError:
                    continue
                if parsed.tzinfo is None or not 60 <= (now - parsed).total_seconds() <= 180:
                    continue
                if self._seen.get(symbol) == stamp:
                    continue
                if len(self._pending) == self._pending.maxlen:
                    self._dropped += 1
                self._seen[symbol] = stamp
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
                or not dtime(9, 30) <= now.astimezone(KST).time() < dtime(15, 5)):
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
                        continue
                except (ValueError, KeyError, TypeError):
                    self._expired += 1
                    continue
                result.append(event)
            self._delivered += len(result)
        return result

    def snapshot(self) -> dict[str, int]:
        with self._lock:
            return {"verified": self._verified, "delivered": self._delivered,
                    "expired": self._expired, "dropped": self._dropped,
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
