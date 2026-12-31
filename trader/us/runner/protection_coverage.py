"""Observational proof of US protective evaluation, never order authorization.

The producer must use the same broker-account scope as the canonical
evaluator, source-clocked price evidence and an actual completed decision.
A heartbeat, quote arrival, skipped evaluation or empty response is not proof.
"""
from __future__ import annotations

import math
import hashlib
from datetime import datetime
from typing import Any, Iterable


def _positive(value):
    if isinstance(value, bool):
        return None
    try:
        n = float(value)
        return n if math.isfinite(n) and n > 0 else None
    except (TypeError, ValueError, OverflowError):
        return None


def _key(position):
    # Do not infer identity from a ticker, or substitute a cycle for lifecycle.
    fields = ("env", "account_id", "trading_epoch_id", "portfolio_epoch_id",
              "strategy_owner", "symbol", "position_lifecycle_id")
    values = [str(position.get(k) or "").strip() for k in fields]
    if (not all(values) or values[0] not in {"practice", "real"}
            or values[4] != "US_STANDARD" or values[5].upper() == "TQQQ"):
        return None
    values[1] = hashlib.sha256(values[1].encode()).hexdigest()
    values[5] = values[5].upper()
    return tuple(values)


def _source_epoch(value):
    x = _positive(value)
    if x is not None:
        return x
    try:
        stamp = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        if stamp.tzinfo is not None:
            return stamp.timestamp()
    except (ValueError, TypeError, OverflowError):
        pass
    return None


class ProtectionCoverageEvidence:
    """One child Tick's roster and completed safety decisions (pure data)."""
    def __init__(self, positions: Iterable[dict], *, authoritative: bool, observed_mono: float, env: str, order_state: str = "UNVERIFIED", full_roster: bool = False):
        self.observed_mono = float(observed_mono)
        self.authoritative = bool(authoritative)
        self.env = str(env)
        self.order_state = order_state
        self.full_roster = full_roster is True
        self.expected = []
        self.unknown_count = 0
        self.decisions = []
        self._quantities = {}
        for position in positions or []:
            # Dedicated TQQQ has separate policy; this tracker covers PB1 and
            # explicitly reports that dedicated protection is NOT assessed.
            if str(position.get("symbol") or "").upper() == "TQQQ":
                continue
            qty = _positive(position.get("qty"))
            key = _key(position)
            if qty is None or key is None or key[0] != self.env:
                self.unknown_count += 1
                continue
            if key in self._quantities:
                self.unknown_count += 1
                self._quantities[key] = None
                continue
            self.expected.append(list(key))
            self._quantities[key] = qty

    def evaluated(self, position: dict, *, outcome: str, completed_mono: float,
                  now_epoch: float, order_state: str | None = None):
        """Called only after actual safety strategy evaluation completes."""
        key = _key(position)
        qty = _positive(position.get("qty"))
        evidence = position.get("exit_quote_evidence")
        evidence = evidence if isinstance(evidence, dict) else {}
        source = str(evidence.get("source") or "").upper()
        quality = str(evidence.get("quality") or "").upper()
        at = _source_epoch(evidence.get("asof_epoch") or evidence.get("asof"))
        price = _positive(position.get("resolved_current_price"))
        quote_price = _positive(evidence.get("price"))
        quote_valid = (
            price is not None and quote_price == price and at is not None
            and math.isfinite(now_epoch) and 0 <= now_epoch-at <= 5
            and quality in {"FRESH", "FRESH_CACHE"}
            and source in {"KIS_LIVE", "KIS_CACHE", "KIS_WEBSOCKET", "KIS_WEBSOCKET_COLLECTOR"}
        )
        if evidence.get("native_clock_required") is True:
            # Native clock proof is optional for legacy paths, but never
            # count a retained receipt-only quote as fresh native coverage.
            from trader.marketdata.us_native_trade_clock import proven_native_us_collector_quote
            from trader.us.symbols import normalize_us_exchange
            native=evidence.get("native_clock_proof")
            try:
                exchange=normalize_us_exchange(position.get("exchange"))
                quote_valid=(quote_valid and isinstance(native,dict)
                    and _positive(native.get("last"))==price
                    and proven_native_us_collector_quote(native,
                        symbol=str(position.get("symbol") or ""),exchange=exchange,
                        expected_collector_generation=native.get("collector_generation"),
                        expected_connection_generation=native.get("ws_connection_generation"),
                        now_epoch=now_epoch))
            except (ValueError,TypeError):
                quote_valid=False
        if key is None or self._quantities.get(key) != qty:
            return
        valid = (
            self.authoritative and qty is not None and quote_valid
            and outcome in {"HOLD", "SELL"}
            and _positive(position.get("resolved_entry_price") or position.get("entry_price")) is not None
            and not position.get("exit_resolution_failed")
            and not position.get("epoch_visibility_status") == "STALE_EPOCH_VISIBLE_PROTECTIVE"
            and math.isfinite(completed_mono) and 0 <= completed_mono-self.observed_mono <= 60
        )
        self.decisions.append({"key": list(key), "evaluated_mono": float(completed_mono),
            "status": "VALID_EVALUATION" if valid else "UNKNOWN_INPUT",
            "decision": outcome, "order_state": order_state or self.order_state,
            "reason": "COMPLETED" if valid else ("BALANCE_UNVERIFIED" if not self.authoritative else "QUOTE_OR_LIFECYCLE_UNVERIFIED")})

    def result(self):
        return {"version": 1, "scope": "US_STANDARD_ONLY", "dedicated_protection": "NOT_ASSESSED",
            "env": self.env, "order_state": self.order_state, "roster_observed_mono": self.observed_mono,
            "roster_authoritative": self.authoritative, "roster_full_snapshot": self.full_roster,
            "roster": self.expected, "roster_unknown_count": self.unknown_count,
            "evaluations": self.decisions}


class ProtectionCoverageTracker:
    """Parent observer. No broker submissions, DB writes or strategy decisions."""
    def __init__(self, start_mono: float, *, threshold: float = 60.0):
        self.started = float(start_mono)
        self.threshold = float(threshold)
        self.last_observation = self.started
        self._last = {}  # key => (watch start, last valid decision)
        self._active = set()
        self._unverified = True
        self._had_roster = False
        self._unknown_since = self.started
        self._unknown_gap = None
        self._order_state = "UNVERIFIED"
        self._open_gaps = {}
        self.history = []
        self.max_gap_sec = 0.0
        self.max_confirmed_gap_sec = 0.0

    def observe_tick(self, result: dict, now: float):
        payload = result.get("protection_coverage") if isinstance(result, dict) else None
        if not isinstance(payload, dict) or payload.get("version") != 1:
            self._unverified = True
            return self.snapshot(now)
        at = payload.get("roster_observed_mono")
        if not isinstance(at, (int, float)) or not math.isfinite(at) or not self.started <= at <= now:
            self._unverified = True
            return self.snapshot(now)
        usable = payload.get("roster_authoritative") is True and payload.get("roster_unknown_count") == 0
        self._order_state = str(payload.get("order_state") or "UNVERIFIED")
        roster = set()
        for raw in payload.get("roster") or []:
            if not isinstance(raw, list) or len(raw) != 7 or not all(isinstance(x, str) and x for x in raw):
                usable = False
                continue
            roster.add(tuple(raw))
        # A blank response never closes a previously held position. Only a
        # nonempty authoritative replacement, with no unknown identities,
        # permits roster succession; even then retain and close old gaps.
        full = payload.get("roster_full_snapshot") is True
        if usable and roster and full:
            for key in self._active - roster:
                self._measure(key, at, closing=True, reason="AUTHORITATIVE_ROSTER_CHANGED")
            self._active = roster
            for key in roster:
                self._last.setdefault(key, (self.started if not self._had_roster else at, None))
            self._had_roster = True
            self._unverified = False
        elif usable and roster:
            # Targeted child snapshots can prove their own evaluation, never
            # absence/closure of the other holdings.
            self._active.update(roster)
            for key in roster:
                self._last.setdefault(key, (at, None))
            self._unverified = not self._had_roster
        elif usable and full and not roster and not self._active:
            self._had_roster = True
            self._unverified = False
        else:
            self._unverified = True
        invalid_keys = set()
        valid_keys = set()
        for row in payload.get("evaluations") or []:
            if not isinstance(row, dict):
                continue
            if row.get("status") != "VALID_EVALUATION":
                raw = row.get("key")
                if isinstance(raw, list) and all(isinstance(x,str) for x in raw):
                    invalid_keys.add(tuple(raw))
                continue
            raw = row.get("key")
            key = tuple(raw) if isinstance(raw, list) and all(isinstance(x, str) for x in raw) else ()
            ev = row.get("evaluated_mono")
            if (not usable or key not in roster or not isinstance(ev, (int, float))
                    or not math.isfinite(ev) or not at <= ev <= now
                    or row.get("decision") not in {"HOLD", "SELL"}):
                continue
            started, previous = self._last[key]
            if previous is not None and ev <= previous:
                continue
            self._measure(key, ev, closing=True, reason="VALID_EVALUATION_RESUMED")
            self._last[key] = started, ev
            valid_keys.add(key)
        if (invalid_keys - valid_keys) or any(self._last[key][1] is None for key in self._active):
            self._unverified = True
        return self.snapshot(now)

    def _measure(self, key, now, *, closing=False, reason="NO_VALID_EVALUATION"):
        started, previous = self._last[key]
        begin = started if previous is None else previous
        gap = max(0.0, float(now)-begin)
        self.max_gap_sec = max(self.max_gap_sec, gap)
        if gap > self.threshold:
            if key not in self._open_gaps:
                self._open_gaps[key] = {"key": list(key), "start_mono": begin,
                    "threshold_sec": self.threshold, "first_detected_mono": float(now)}
            event = self._open_gaps[key]
            event["max_gap_sec"] = max(float(event.get("max_gap_sec") or 0), gap)
        if closing and reason == "VALID_EVALUATION_RESUMED":
            self.max_confirmed_gap_sec = max(self.max_confirmed_gap_sec, gap)
        if closing and key in self._open_gaps:
            event = self._open_gaps.pop(key)
            event.update(end_mono=float(now), reason=reason)
            if reason == "VALID_EVALUATION_RESUMED":
                event["confirmed_gap_sec"] = gap
                event["gap_classification"] = ("EVALUATION_GAP_CONFIRMED" if gap > self.threshold
                    else "RESULT_EVIDENCE_DELAY")
            self.history.append(event)
        return gap

    def snapshot(self, now: float):
        now = float(now)
        if not math.isfinite(now) or now < self.last_observation:
            self._unverified = True
            return {"status":"UNKNOWN_CLOCK", "entry_blocked":True, "max_gap_sec":self.max_gap_sec,
                    "history":list(self.history)}
        self.last_observation = now
        if self._unverified:
            if self._unknown_since is None:
                self._unknown_since = now
            gap = now-self._unknown_since
            if gap > self.threshold:
                if self._unknown_gap is None:
                    self._unknown_gap = {"key":None,"start_mono":self._unknown_since,
                        "first_detected_mono":now,"threshold_sec":self.threshold}
                self._unknown_gap["max_gap_sec"] = gap
        elif self._unknown_since is not None:
            if self._unknown_gap is not None:
                self._unknown_gap.update(end_mono=now,reason="INPUT_PROOF_RESUMED")
                self.history.append(self._unknown_gap)
            self._unknown_gap = None
            self._unknown_since = None
        current = {key:self._measure(key,now) for key in self._active}
        initial_unknown = (not self._had_roster or self._unverified) and now-self.started > self.threshold
        breached = bool(any(gap > self.threshold for gap in current.values()))
        return {"status": "VIOLATION" if breached else "UNKNOWN_INPUT" if self._unverified else "OK" if self._active else "NO_STANDARD_HOLDINGS",
                "entry_blocked": bool(breached or initial_unknown or self._unverified),
                "max_gap_sec": self.max_gap_sec,
                "max_confirmed_gap_sec": self.max_confirmed_gap_sec,
                "active_count":len(self._active), "scope":"US_STANDARD_ONLY", "dedicated_protection":"NOT_ASSESSED",
                "order_state": self._order_state, "unknown_input_gap_sec": (now-self._unknown_since if self._unknown_since is not None else 0.0),
                "active_violations":[dict(v) for v in self._open_gaps.values()] + ([dict(self._unknown_gap)] if self._unknown_gap else []),
                "history":[dict(v) for v in self.history]}

    def close(self, now: float):
        answer = self.snapshot(now)
        for key in self._active:
            self._measure(key, now, closing=True, reason="SESSION_BOUNDARY")
        if self._unknown_gap:
            self._unknown_gap.update(end_mono=float(now),reason="SESSION_BOUNDARY")
            self.history.append(self._unknown_gap)
            self._unknown_gap = None
        return {**answer, "history":[dict(v) for v in self.history],
                "historical_violation_count":len(self.history)}

    def export_state(self):
        """Parent may atomically persist this between AM/PM on same boot."""
        return {"v":1,"started":self.started,"threshold":self.threshold,
                "last_observation":self.last_observation,
                "last":[[list(k),v[0],v[1]] for k,v in self._last.items()],
                "active":[list(k) for k in self._active],
                "unverified":self._unverified,"had_roster":self._had_roster,
                "unknown_since":self._unknown_since,"unknown_gap":self._unknown_gap,
                "order_state":self._order_state,
                "open_gaps":[[list(k),dict(v)] for k,v in self._open_gaps.items()],
                "history":[dict(v) for v in self.history],"max_gap_sec":self.max_gap_sec,
                "max_confirmed_gap_sec":self.max_confirmed_gap_sec}

    @classmethod
    def restore(cls, state, now: float):
        """Reject corrupt/stale clock state, never convert it into proof."""
        fresh = cls(now)
        try:
            if (state.get("v") != 1 or state.get("threshold") != 60.0
                    or not 0 <= state["started"] <= state["last_observation"] <= now):
                return fresh
            tracker=cls(state["started"], threshold=state["threshold"])
            tracker.last_observation=state["last_observation"]
            def key(value):
                if not (isinstance(value,list) and len(value)==7
                        and all(isinstance(x,str) and x for x in value)):
                    raise ValueError("invalid coverage identity")
                return tuple(value)
            for k, started, last in state["last"]:
                if not 0 <= started <= now or (last is not None and not started <= last <= now):
                    return fresh
                tracker._last[key(k)]=(started,last)
            tracker._active={key(k) for k in state["active"]}
            if not tracker._active.issubset(tracker._last):
                return fresh
            tracker._unverified=True  # no inherited current authority
            tracker._had_roster=bool(state["had_roster"])
            tracker._unknown_since=state["unknown_since"] if state["unknown_since"] is not None else state["last_observation"]
            tracker._unknown_gap=state["unknown_gap"]
            tracker._open_gaps={key(k):dict(v) for k,v in state["open_gaps"]}
            tracker.history=[dict(v) for v in state["history"]]
            tracker.max_gap_sec=float(state["max_gap_sec"])
            tracker.max_confirmed_gap_sec=float(state.get("max_confirmed_gap_sec",0.0))
            return tracker
        except (KeyError, TypeError, ValueError, OverflowError, AttributeError):
            return fresh
