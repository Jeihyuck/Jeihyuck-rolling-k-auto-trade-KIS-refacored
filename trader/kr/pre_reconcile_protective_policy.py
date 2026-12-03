"""Read-only KR PB1 SWING -3/-6 protective policy evaluation DURING reconcile.

Runs the EXISTING frozen stop policy on an immutable cycle/epoch-matched
position snapshot and validated current shared WebSocket marks. It does NOT
open a DB connection, submit an order, mutate soft-stop counters, write
claims, change reconciliation, authorize sells, or bypass any KIS gate.

The single normal PB1 writer remains the only policy/order execution owner.
This independent evaluation is diagnostic evidence (not broker latency SLA).
"""
from __future__ import annotations

from collections import deque
from datetime import datetime, time as dtime
from decimal import Decimal, InvalidOperation
import logging
from threading import BoundedSemaphore, Event, Lock, Thread
import time
from typing import Any, Callable

from trader.kr.opening_bar_contract import KST
from trader.kr.paper_stop36_policy import evaluate_kr_pb1_paper_stop36

LOG = logging.getLogger(__name__)
_SLOT = BoundedSemaphore(1)


def _native_positive_qty(value: Any) -> int | None:
    try:
        value = Decimal(str(value))
        if not value.is_finite() or value <= 0 or value != value.to_integral_value():
            return None
        return int(value)
    except (InvalidOperation, TypeError, ValueError, OverflowError):
        return None


def owned_stop36_snapshot(
    *, positions: list[dict], broker_holdings: list[dict],
    active_trading_epoch: str, active_portfolio_epochs: set[str],
) -> list[dict]:
    """Fail closed on duplicate holdings, foreign epochs or unmatched qty.

    Only independently reconciled-looking evidence is allowed as a *hint*
    input. It never authorizes a broker action or replaces mandatory reconcile.
    """
    if not active_trading_epoch or not active_portfolio_epochs or not isinstance(positions, list):
        return []
    broker = {}
    duplicates = set()
    for row in broker_holdings or []:
        if not isinstance(row, dict):
            continue
        code = str(row.get("pdno") or row.get("stck_shrn_iscd") or "").removeprefix("A")
        qty = _native_positive_qty(row.get("hldg_qty"))
        if len(code) != 6 or not code.isascii() or not code.isdigit() or qty is None:
            continue
        if code in broker:
            duplicates.add(code)
        broker[code] = qty
    seen = set()
    selected = []
    if len(positions) > 100:
        return []  # fail closed on unexpectedly huge or corrupted input
    for position in positions:
        if not isinstance(position, dict):
            continue
        code = str(position.get("code") or "").removeprefix("A")
        if (len(code) != 6 or not code.isascii() or not code.isdigit()
                or code == "122630" or code in seen or code in duplicates
                or str(position.get("strategy") or "") != "pb1_pullback_close"
                or str(position.get("status") or "") != "OPEN"
                or str(position.get("exit_policy_family") or "") != "SWING_STAGED_EXIT"
                or str(position.get("trading_epoch_id") or "") != active_trading_epoch
                or str(position.get("portfolio_epoch_id") or "") not in active_portfolio_epochs
                or not str(position.get("position_cycle_id") or "")
                or not str(position.get("entry_exit_plan_json") or "")):
            continue
        qty = _native_positive_qty(position.get("qty"))
        if qty is None or broker.get(code) != qty:
            continue
        seen.add(code)
        selected.append(dict(position))
    # POLICY_MISSING and other families do not consume a SWING observer slot.
    # If more than 10 qualifying SWING cycles remain, omit the observer
    # rather than silently evaluate only a prefix.
    return selected if len(selected) <= 10 else []


def _shared_ws_quote(code: str) -> dict | None:
    from trader.marketdata.kis_ws_price import get_kis_ws_price_service
    service = get_kis_ws_price_service()
    # No HTTP REST, no second KIS subscription, no order-side effects.
    return service.get_fresh_quote("KR", code, max_age_sec=5)


def read_only_policy_signal(
    position: dict, *, now: datetime, tick_id: str,
    read_quote: Callable[[str], dict | None] = _shared_ws_quote,
) -> dict | None:
    """Use *the same* frozen PB1 paper policy; never compute an order intent."""
    code = str(position.get("code") or "")
    if (now.tzinfo is None or not dtime(9, 0) <= now.astimezone(KST).time() < dtime(15, 5)
            or len(code) != 6 or not code.isascii() or not code.isdigit()
            or code == "122630"
            or str(position.get("strategy") or "") != "pb1_pullback_close"
            or str(position.get("exit_policy_family") or "") != "SWING_STAGED_EXIT"
            or not position.get("trading_epoch_id")):
        return None
    try:
        quote = read_quote(code)
        from trader.kr.executable_quote import verified_price
        if (not isinstance(quote, dict)
                or quote.get("source") != "KIS_WEBSOCKET"
                or not verified_price(quote, code, now=now.timestamp())):
            return None
        mark = quote.get("last") or quote.get("prpr") or quote.get("stck_prpr")
        decision = evaluate_kr_pb1_paper_stop36(
            position, mark=float(mark), env="practice",
            strategy_owner="pb1_pullback_close", tick_id=tick_id,
        )
        if not decision.eligible or not (decision.hard_touched or decision.soft_confirmed):
            return None
        # Values are diagnostics ONLY; a SELL request must rederive all fields
        # from the final authoritative current broker/cycle/policy checks.
        return {
            "code": code, "kind": "PRE_RECONCILE_PAPER_STOP36_SIGNAL",
            "reason": decision.reason, "hard": decision.hard_touched,
            "soft": decision.soft_confirmed,
            "cycle": str(position["position_cycle_id"]),
            "epoch": str(position["trading_epoch_id"]),
            "observed_at": now.isoformat(),
            "is_order_authorization": False,
        }
    except (TypeError, ValueError, KeyError, OverflowError):
        return None


class PreReconcileProtectiveObserver:
    """One bounded read-only worker; never overlap detached old workers."""
    def __init__(self, positions: list[dict], *, tick_id: str,
                 read_quote: Callable | None = None,
                 interval: float = .5, max_seconds: float = 180):
        self.positions = tuple(dict(p) for p in positions[:10])
        self.tick_id = str(tick_id)
        self.read_quote = read_quote or _shared_ws_quote
        self.interval = max(.1, min(5., float(interval)))
        self.max_seconds = max(.5, min(180., float(max_seconds)))
        self._stop = Event()
        self._lock = Lock()
        self._signals: dict[str, dict] = {}
        self._samples = 0
        self._worker = None
        self.started = False

    def start(self):
        if not self.positions or not self.tick_id or self._worker is not None:
            return self
        if not _SLOT.acquire(blocking=False):
            LOG.warning("[KR_P0][PRE_RECONCILE_POLICY] state=BUSY action=NO_EXTRA_WORKER")
            return self
        try:
            self._worker = Thread(target=self._loop_guarded, daemon=True,
                                  name="kr-pb1-readonly-reconcile-protection")
            self._worker.start()
            self.started = True
        except BaseException:
            _SLOT.release()
            raise
        return self

    def _loop_guarded(self):
        try:
            started = time.monotonic()
            while not self._stop.is_set() and time.monotonic()-started < self.max_seconds:
                now = datetime.now(KST)
                if not dtime(9, 0) <= now.time() < dtime(15, 5):
                    break
                for pos in self.positions:
                    if self._stop.is_set():
                        break
                    try:
                        hit = read_only_policy_signal(
                            pos, now=now, tick_id=self.tick_id, read_quote=self.read_quote,
                        )
                        with self._lock:
                            self._samples += 1
                            if hit and not self._stop.is_set():
                                self._signals[hit["code"]] = hit
                    except Exception as exc:
                        LOG.warning("[KR_P0][PRE_RECONCILE_POLICY] err_type=%s action=NO_ORDER",
                                    type(exc).__name__)
                self._stop.wait(self.interval)
        finally:
            self.started = False
            _SLOT.release()

    def snapshot(self, *, now: datetime) -> dict:
        with self._lock:
            all_hints = list(self._signals.values())
            samples = self._samples
        fresh = []
        for hint in all_hints:
            try:
                ts = datetime.fromisoformat(hint["observed_at"])
                if (ts.tzinfo is not None and ts.astimezone(KST).date() == now.astimezone(KST).date()
                        and 0 <= (now-ts).total_seconds() <= 10):
                    fresh.append(dict(hint))
            except (ValueError, TypeError, KeyError, OverflowError):
                continue
        return {
            "sample_count": samples, "eligible_positions": len(self.positions),
            "hints": sorted(fresh, key=lambda x: x["code"]),
            "is_order_authorization": False,
        }

    def close(self):
        self._stop.set()
        worker = self._worker
        if worker is not None and worker.is_alive():
            worker.join(timeout=.05)
