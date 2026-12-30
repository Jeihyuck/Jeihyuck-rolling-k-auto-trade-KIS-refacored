"""Bounded, read-only wake hints for the existing serial KR PB1 loop.

No independent order writer, no KIS REST requests, no carried-forward BUY
authorization. The normal next tick recomputes all original gates.
"""
from __future__ import annotations

from collections import OrderedDict
from trader.kr.regular_opening_clock import opening_clock
from datetime import datetime, time
from math import isfinite

from trader.kr.opening_bar_contract import KST, evaluate_proof_for_candidate
from trader.kr.entry_opportunity_v2 import validate_live_quote
from trader.kr.executable_quote import verified_price, complete_book

_REASONS = {
    "ADAPTIVE_V3_PRICE_OUTSIDE_INTERVAL", "ORDER_PRICE_ABOVE_CONFIRMED_CAP",
    "V2_ASK_ABOVE_PLANNED_LIMIT", "STRUCTURAL_STOP_DISTANCE_TOO_FAR",
    "PULLBACK_NO_ROOM_VS_STOP", "INSUFFICIENT_ROOM_VS_STOP",
}


def _positive(value):
    try:
        v = float(value)
        return v if isfinite(v) and v > 0 else None
    except (TypeError, ValueError, OverflowError):
        return None


def make_wait_target(*, code, style, setup_ok, trigger_ok, pivot, timing, now, account_scope):
    if (not setup_ok or timing.get("entry_policy") != "US_ALIGNED_V2"
            or timing.get("state") != "WAIT" or timing.get("reason") not in _REASONS
            or len(code) != 6 or not code.isascii() or not code.isdigit()
            or code == "122630" or not str(account_scope).startswith("practice:")
            or now.tzinfo is None):
        return None
    cap = _positive(timing.get("diagnostic_entry_ceiling") or timing.get("max_entry_price"))
    stop = _positive(timing.get("structural_stop_reference"))
    floor = _positive(timing.get("diagnostic_entry_floor"))
    if not cap or not stop or not stop < cap:
        return None
    if floor and not stop < floor <= cap:
        return None
    try:
        stamp = datetime.fromisoformat(timing["latest_bar_ts"])
        if stamp.tzinfo is None or not 0 <= (now-stamp).total_seconds() <= 180:
            return None
    except (KeyError, TypeError, ValueError):
        return None
    return {"code": code, "style": style, "setup_ok": True, "trigger_ok": bool(trigger_ok),
            "pivot": _positive(pivot), "account_scope": account_scope,
            "cap": cap, "stop": stop, "floor": floor, "latest_bar_ts": stamp.isoformat(),
            "created_at": now.isoformat(), "is_order_authorization": False}


def remember_wait_target(targets, target, *, locked: bool):
    """Retain all frozen HOT/WARM WAITs, but preserve legacy capacity of three.

    Admission/membership was checked by canonical pre-submit; this is only
    non-authorizing wake metadata. Each actual poll still visits at most three.
    """
    if target is None or target.get("is_order_authorization") is not False:
        return
    code = target["code"]
    if code in targets or len(targets) < (10 if locked else 3):
        targets[code] = target


class QuoteWakeState:
    def __init__(self):
        self.seen = OrderedDict()
        self.locked_minute_monitor = None
        self._active_cursor = 0
        self._idle_cursor = 0

    def select_targets(self, targets, *, lane):
        """Bound each probe to three, but do not starve later locked WAITs.

        Only enabled in the locked practice loop; legacy policy unchanged.
        This selects existing canonical PRICE_WAIT targets, not new symbols
        or BUY permits. Every result must pass the original fresh READY test.
        """
        targets = list(targets)
        if self.locked_minute_monitor is None:
            return targets[:3]
        candidates = targets[:10]
        if not candidates:
            return []
        attr = "_active_cursor" if lane == "active" else "_idle_cursor"
        start = getattr(self, attr) % len(candidates)
        ordered = candidates[start:] + candidates[:start]
        setattr(self, attr, (start + min(3, len(candidates))) % len(candidates))
        return ordered[:3]

    def accept(self, target, bar):
        # A single completed minute must dedupe even if its ISO offset differs.
        try:
            stamp = datetime.fromisoformat(bar)
            if stamp.tzinfo is None:
                return False
            canonical_bar = stamp.astimezone(KST).isoformat()
        except (TypeError, ValueError, OverflowError):
            return False
        key = (target["account_scope"], target["code"], canonical_bar)
        if key in self.seen:
            return False
        self.seen[key] = None
        while len(self.seen) > 512:
            self.seen.popitem(last=False)
        return True


def _local_quote(code):
    from trader.marketdata.kis_ws_price import get_kis_ws_price_service
    from trader.marketdata.kr_ws_shared import read_owner_quote
    service = get_kis_ws_price_service()
    q = service.get_fresh_quote("KR", code, max_age_sec=5)
    # A fresh trade-only frame is not an executable book. Consult the
    # existing bounded shared WS owner rather than hiding its complete quote.
    if not verified_price(q, code, now=datetime.now(KST).timestamp()) or not complete_book(q):
        _, q = read_owner_quote(service, code, max_age_sec=5, timeout_sec=.10,
                                required_fields=("last", "bid", "ask"))
    return q


def probe_wait_target(target, now, *, read_quote=_local_quote):
    if (target.get("is_order_authorization") is not False
            or now.tzinfo is None or not opening_clock(now.astimezone(KST).date(), 30) <= now.astimezone(KST).time() <= time(15,5)):
        return None
    try:
        created = datetime.fromisoformat(target["created_at"])
        if created.date() != now.astimezone(KST).date() or not 0 <= (now-created).total_seconds() <= 180:
            return None
        q = read_quote(target["code"])
        if not verified_price(q, target["code"], now=now.timestamp()) or not complete_book(q):
            return None
        ask = _positive(q["ask"])
        if not ask or not target["stop"] < ask <= target["cap"] or (target["floor"] and ask < target["floor"]):
            return None
        # The previous diagnostic cap only filters work. Evaluate native
        # current bars and actual quote again, never turn a cap into approval.
        timing = evaluate_proof_for_candidate(
            env="practice", account_scope=target["account_scope"], code=target["code"],
            now=now, style=target["style"], setup_ok=target["setup_ok"],
            trigger_ok=target["trigger_ok"], pivot=target["pivot"], order_price=ask,
        )
        check = validate_live_quote(code=target["code"], timing=timing, quote=q,
                                    now=now, order_price=ask)
        if check["state"] != "READY":
            return None
        return {"code": target["code"], "latest_bar_ts": timing["latest_bar_ts"],
                "is_order_authorization": False}
    except (KeyError, ValueError, TypeError, OSError, OverflowError):
        return None


def make_protective_target(evaluation, now):
    """Existing routed PB1 SWING hard stop only; hint, never a SELL decision."""
    try:
        code = evaluation["code"]
        facts = evaluation["condition_details"]["paper_stop36"]
        stop = _positive(facts.get("effective_hard_stop"))
        mark = _positive(evaluation.get("current_price"))
        if (now.tzinfo is None or not isinstance(code, str)
                or len(code) != 6 or not code.isascii() or not code.isdigit()
                or code == "122630" or facts.get("eligible") is not True
                or evaluation.get("exit_policy_family") != "SWING_STAGED_EXIT"
                or evaluation.get("exit_ok") is not False
                or evaluation.get("signal_hit") or evaluation.get("submit_attempted")
                or evaluation.get("order_skip_reasons")
                or not _positive(evaluation.get("orderable_qty"))
                or not stop or not mark or mark <= stop):
            return None
        return {"code": code, "stop": stop, "created_at": now.isoformat(),
                "is_order_authorization": False}
    except (KeyError, TypeError, ValueError, AttributeError):
        return None


def _protective_quote(code):
    from trader.marketdata.kis_ws_price import get_kis_ws_price_service
    from trader.marketdata.kr_ws_shared import read_owner_quote
    service = get_kis_ws_price_service()
    q = service.get_fresh_quote("KR", code, max_age_sec=5)
    if not verified_price(q, code, now=datetime.now(KST).timestamp()):
        _, q = read_owner_quote(service, code, max_age_sec=5, timeout_sec=.10,
                                required_fields=("last",))
    return q


def probe_protective_targets(targets, now, *, read_quote=_protective_quote):
    """Fresh same-day WS marks only, bounded to ten existing holdings."""
    if now.tzinfo is None or not time(9, 0) <= now.astimezone(KST).time() <= time(15, 5):
        return None
    for target in targets[:10]:
        try:
            stamp = datetime.fromisoformat(target["created_at"])
            if (target.get("is_order_authorization") is not False
                    or stamp.tzinfo is None or stamp.astimezone(KST).date() != now.astimezone(KST).date()
                    or not 0 <= (now-stamp).total_seconds() <= 180
                    or target["code"] == "122630"):
                continue
            q = read_quote(target["code"])
            if (not verified_price(q, target["code"], now=now.timestamp())
                    or q.get("source") != "KIS_WEBSOCKET"):
                continue
            mark = _positive(q.get("last") or q.get("prpr") or q.get("stck_prpr"))
            stop = _positive(target["stop"])
            if mark and stop and mark <= stop:
                return {"code":target["code"], "kind":"PROTECTIVE_HARD_STOP_HINT",
                        "is_order_authorization":False}
        except (KeyError, ValueError, TypeError, OSError, AttributeError, OverflowError):
            continue
    return None


def _valid_entry_wake(target, result, before, after):
    """Idle and active wakes share the same read-only, fresh-minute contract."""
    try:
        if (not isinstance(result, dict) or result.get("code") != target["code"]
                or target.get("is_order_authorization") is not False
                or result.get("is_order_authorization") is not False
                or before.tzinfo is None or after.tzinfo is None
                or not opening_clock(after.astimezone(KST).date(), 30) <= after.astimezone(KST).time() < time(15,5)
                or before.astimezone(KST).date() != after.astimezone(KST).date()):
            return False
        bar = datetime.fromisoformat(result["latest_bar_ts"])
        return (bar.tzinfo is not None
                and bar.astimezone(KST).date() == after.astimezone(KST).date()
                and 0 <= (after-bar).total_seconds() <= 180)
    except (KeyError, TypeError, ValueError, OverflowError, AttributeError):
        return False


def wait_for_quote_wake(*, targets, state, seconds, session_end, now, monotonic, sleep,
                        probe=probe_wait_target, protective_targets=(),
                        protective_probe=probe_protective_targets,
                        minute_probe=None, fill_probe=None, stop_requested=None):
    from trader.kr.session_stop import stopped
    deadline = monotonic() + max(0.0, float(seconds))
    while True:
        if stopped(stop_requested):
            return None
        remaining = min(deadline-monotonic(), (session_end-now()).total_seconds())
        if remaining <= 0:
            return None
        # Protection takes priority over entry hints. A hint wakes the same
        # serial owner for fresh holdings, broker and policy evaluation.
        if protective_targets:
            try:
                result = protective_probe(protective_targets, now())
                if stopped(stop_requested) or monotonic() >= deadline or now() >= session_end:
                    return None
                if (isinstance(result, dict)
                        and result.get("kind") == "PROTECTIVE_HARD_STOP_HINT"
                        and result.get("is_order_authorization") is False
                        and result.get("code") in {t["code"] for t in protective_targets[:10]}):
                    return result
            except Exception:
                pass
        # Native fill evidence wakes the same serial writer, including when
        # BUY is reconciliation-fenced. It does not clear a risk/claim fence.
        if stopped(stop_requested):
            return None
        if fill_probe is not None:
            try:
                hit=fill_probe()
                if stopped(stop_requested):
                    return None
                if (isinstance(hit,dict) and hit.get("kind")=="KR_FILL_EVIDENCE_PENDING"
                        and hit.get("is_order_authorization") is False
                        and monotonic()<deadline and now()<session_end):
                    return hit
            except Exception:
                pass
        # The locked observer's verified completed-minute bus is non-authorizing.
        # Keep protective checks first; a signal only wakes the SERIAL runner,
        # which must rerun every original broker/owner/risk/order check.
        if stopped(stop_requested):
            return None
        if minute_probe is not None:
            try:
                before = now()
                wake = minute_probe()
                after = now()
                if stopped(stop_requested) or monotonic() >= deadline or after >= session_end:
                    return None
                if (isinstance(wake, dict)
                        and wake.get("kind") == "LOCKED_COMPLETED_MINUTE"
                        and wake.get("is_order_authorization") is False
                        and before.tzinfo is not None and after.tzinfo is not None
                        and before.astimezone(KST).date() == after.astimezone(KST).date()
                        and opening_clock(after.astimezone(KST).date(), 30) <= after.astimezone(KST).time() < time(15, 5)):
                    return wake
            except Exception:
                # An event bus fault cannot change the canonical BUY/SELL path.
                pass
        # At most three selected symbols, no new subscription or REST I/O.
        for target in state.select_targets(targets, lane="idle"):
            if stopped(stop_requested) or monotonic() >= deadline or now() >= session_end:
                return None
            try:
                before = now()
                result = probe(target, before)
                # Native proof evaluation can consume the remainder of the idle
                # interval. Never accept or consume dedupe for a late wake.
                after = now()
                if stopped(stop_requested) or monotonic() >= deadline or after >= session_end:
                    return None
                if (_valid_entry_wake(target, result, before, after)
                        and state.accept(target, result["latest_bar_ts"])):
                    return result
            except Exception:
                # Optional wake must never interrupt normal safe schedule.
                continue
        remaining = min(deadline-monotonic(), (session_end-now()).total_seconds())
        if stopped(stop_requested):
            return None
        if remaining > 0:
            sleep(min(1.0, remaining))


class ProtectiveYield:
    """Cooperative read-only checkpoint; never interrupt an in-flight order.

    The single writer abandons only the not-yet-submitted entry computation,
    settles the tick normally, then runs a fresh authoritative tick.
    """
    def __init__(self, targets, *, probe=probe_protective_targets, interval=1.0):
        self.targets = tuple(targets[:10])
        self.probe = probe
        self.interval = max(1.0, float(interval))
        self.next_poll = float("-inf")
        self.hit = None

    def check(self, *, now, monotonic):
        if self.hit is not None:
            return self.hit
        if not self.targets or monotonic < self.next_poll:
            return None
        self.next_poll = monotonic + self.interval
        try:
            hit = self.probe(self.targets, now)
            if (isinstance(hit, dict)
                    and hit.get("kind") == "PROTECTIVE_HARD_STOP_HINT"
                    and hit.get("is_order_authorization") is False
                    and hit.get("code") in {t["code"] for t in self.targets}):
                self.hit = hit
        except Exception:
            # Optional WS hints cannot break the normal broker/entry flow.
            pass
        return self.hit


# Only the optional daily-price bulk SELECT may use this lane. One outstanding
# detached read per process; it cannot submit orders or mutate engine state.
from threading import BoundedSemaphore
_PRICE_READ_SLOT = BoundedSemaphore(1)
# At most one concurrent read-only protective watcher per process. An old
# blocked observer must release its slot before another may be launched.
_PROTECTIVE_WS_WATCH_SLOT = BoundedSemaphore(1)


def protective_daily_read(loader, *, checkpoint, poll_sec=.25):
    """Return (completed, result), polling protection while a pure SELECT waits.

    The caller must supply a private, disposable DB engine inside loader,
    not a shared account/order repository. If a stop hint arrives, discard
    the read result and let the sole writer finalize the zero-order tick.
    Without a hint the original read completes/errors normally. No second
    worker is launched while an abandoned read is still outstanding.
    """
    import queue
    import threading

    interval = max(.01, min(.5, float(poll_sec)))
    if checkpoint():
        return False, None
    if not _PRICE_READ_SLOT.acquire(blocking=False):
        # Optional preload may be missed; never launch overlapping workers.
        return False, None
    output = queue.Queue(maxsize=1)

    def read():
        try:
            result = (True, loader())
        except BaseException as exc:
            result = (False, exc)
        finally:
            _PRICE_READ_SLOT.release()
        # The SELECT and disposal have finished before any later caller
        # can see this result. A detached result has no cache write path.
        output.put(result)

    try:
        threading.Thread(target=read, name="kr-pb1-price-daily-read", daemon=True).start()
    except BaseException:
        _PRICE_READ_SLOT.release()
        raise
    while True:
        if checkpoint():
            return False, None
        try:
            ok, result = output.get(timeout=interval)
        except queue.Empty:
            continue
        if checkpoint():
            return False, None
        if not ok:
            raise result
        return True, result


class ActiveEntryYield:
    """One read-only READY hint per account/symbol/bar, shared with idle wakes.

    A hint may defer untouched candidates only. It never carries a price,
    position, quantity or order permission into the next canonical tick.
    """
    def __init__(self, state, *, probe=probe_wait_target, interval=1.0):
        self.state = state
        self.probe = probe
        self.interval = max(1.0, float(interval))
        self.next_poll = float("-inf")

    def check(self, targets, *, now, monotonic):
        started = monotonic()
        if started < self.next_poll:
            return None
        self.next_poll = started + self.interval
        for target in self.state.select_targets(targets, lane="active"):
            try:
                before = now()
                if before.tzinfo is None or not opening_clock(before.astimezone(KST).date(), 30) <= before.astimezone(KST).time() < time(15,5):
                    return None
                result = self.probe(target, before)
                after = now()
                if monotonic() - started > 1.0 or not opening_clock(after.astimezone(KST).date(), 30) <= after.astimezone(KST).time() < time(15,5):
                    return None
                if not _valid_entry_wake(target, result, before, after):
                    continue
                if self.state.accept(target, result["latest_bar_ts"]):
                    return result
            except Exception:
                # Missing proof/IPC must leave normal submission policy intact.
                continue
        return None


def probe_protective_targets_all(targets, now, *, probe=probe_protective_targets):
    """Bounded read-only scan: preserve separate hard-stop hints for each holding.

    The previous single-hit probe always returned the first breached symbol,
    starving later breached symbols while the first breach remained active.
    This reads at most ten already-authorized shared WS targets; it never
    creates a decision, risk permit or broker request.
    """
    hits = []
    seen = set()
    for target in tuple(targets)[:10]:
        code = target.get("code") if isinstance(target, dict) else None
        if (not isinstance(code, str) or len(code) != 6
                or not code.isascii() or not code.isdigit()
                or code == "122630" or code in seen):
            continue
        seen.add(code)
        try:
            hit = probe((target,), now)
        except Exception:
            # Price observation cannot cancel a prior protective hint or
            # change the canonical SELL policy.
            continue
        if (isinstance(hit, dict)
                and hit.get("kind") == "PROTECTIVE_HARD_STOP_HINT"
                and hit.get("is_order_authorization") is False
                and hit.get("code") == code):
            hits.append(hit)
    return hits



class ConcurrentProtectiveYield:
    """One read-only WS watcher independent of the single PB1 order writer.

    The watcher cannot query the database, calculate or submit an order, or
    carry a SELL decision. It only latches a same-day hard-stop observation;
    the serial writer must re-evaluate holdings, risk, broker and reconciliation
    after its current safe boundary. This cannot guarantee broker execution
    latency during a blocked writer/order request.
    """

    def __init__(self, targets, *, probe=probe_protective_targets_all,
                 interval=5.0, max_runtime_sec=180.0):
        import threading
        self.targets = tuple(targets[:10])
        self.probe = probe
        self._lock = threading.Lock()
        self._signals_by_code = {}
        self._observations = 0
        self.started = False
        self.interval = max(0.05, min(10.0, float(interval)))
        # Cover the measured long entry ticks, but never outlive the
        # original 180-second owner-stop hint validity.
        self.max_runtime_sec = max(0.1, min(180.0, float(max_runtime_sec)))
        self._stop = threading.Event()
        self._ready = threading.Event()
        self._thread = None
        self.hit = None

    def start(self):
        import threading
        if self.targets and self._thread is None and not self._stop.is_set():
            if not _PROTECTIVE_WS_WATCH_SLOT.acquire(blocking=False):
                # Caller will use the existing serial checkpoint; never
                # launch an unbounded second polling thread.
                return self
            try:
                self._thread = threading.Thread(
                    target=self._run_guarded,
                    name="kr-pb1-readonly-stop-watch", daemon=True,
                )
                self._thread.start()
                self.started = True
            except BaseException:
                _PROTECTIVE_WS_WATCH_SLOT.release()
                raise
        return self

    def _run_guarded(self):
        try:
            self._run()
        finally:
            self.started = False
            _PROTECTIVE_WS_WATCH_SLOT.release()

    def _run(self):
        import time as clock
        started = clock.monotonic()
        while (not self._stop.is_set()
               and clock.monotonic() - started < self.max_runtime_sec):
            observed = datetime.now(KST)
            if not time(9, 0) <= observed.time() <= time(15, 5):
                return
            try:
                signal = self.probe(self.targets, observed)
                finished = datetime.now(KST)
                if (clock.monotonic() - started >= self.max_runtime_sec
                        or finished.date() != observed.date()
                        or not time(9, 0) <= finished.time() <= time(15, 5)):
                    return
                signals = signal if isinstance(signal, list) else (
                    [signal] if isinstance(signal, dict) else []
                )
                allowed = {t["code"] for t in self.targets}
                with self._lock:
                    for item in signals[:10]:
                        if (not isinstance(item, dict)
                                or item.get("kind") != "PROTECTIVE_HARD_STOP_HINT"
                                or item.get("is_order_authorization") is not False
                                or item.get("code") not in allowed
                                or item.get("code") == "122630"
                                or self._stop.is_set()):
                            continue
                        # Keep one latest proof per existing position rather
                        # than overwriting one symbol with another. The
                        # canonical SELL-first pass revalidates all positions.
                        hint = {
                            "code": item["code"], "kind": "PROTECTIVE_HARD_STOP_HINT",
                            "is_order_authorization": False,
                            "observed_at": observed.isoformat(),
                        }
                        self._signals_by_code[item["code"]] = hint
                        self._observations += 1
                        self.hit = hint  # legacy read-only diagnostic
                        self._ready.set()
            except Exception:
                # Optional transport observation must not affect SELL/BUY lanes.
                pass
            remaining = self.max_runtime_sec - (clock.monotonic() - started)
            if remaining <= 0:
                return
            self._stop.wait(min(self.interval, remaining))

    def check(self, *, now, monotonic):
        if not self._ready.is_set() or self._stop.is_set():
            return None
        if now.tzinfo is None or not time(9, 0) <= now.astimezone(KST).time() <= time(15, 5):
            return None
        with self._lock:
            snapshots = list(self._signals_by_code.values())
        for hint in sorted(snapshots, key=lambda item: (item["observed_at"], item["code"])):
            try:
                observed = datetime.fromisoformat(hint["observed_at"])
                if (observed.tzinfo is not None
                        and now.astimezone(KST).date() == observed.astimezone(KST).date()
                        and 0 <= (now - observed).total_seconds() <= 10):
                    return dict(hint)
            except (TypeError, ValueError, KeyError, AttributeError):
                continue
        return None

    def close(self):
        self._stop.set()
        worker = self._thread
        if worker is not None and worker.is_alive():
            worker.join(timeout=0.05)

