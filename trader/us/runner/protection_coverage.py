"""Observational proof of US protective evaluation, never order authorization.

The producer must use the same broker-account scope as the canonical
evaluator, source-clocked price evidence and an actual completed decision.
A heartbeat, quote arrival, skipped evaluation or empty response is not proof.
"""
from __future__ import annotations

import math
import hashlib
from datetime import datetime, date
from typing import Any, Iterable


def _positive(value):
    if isinstance(value, bool):
        return None
    try:
        n = float(value)
        return n if math.isfinite(n) and n > 0 else None
    except (TypeError, ValueError, OverflowError):
        return None


# Only an observation namespace; never a portfolio ID nor any order scope.
_LEGACY_OBSERVER_PREFIX = "COVERAGE_LEGACY_ORIGINAL_V2:"


def _legacy_observation_namespace(position, values):
    """Accept only the exact current in-memory original proof from the V2 bridge.

    The historical original genuinely has no portfolio/cycle. Do not invent
    one or reuse its prospective SELL authority. Loss/conflict of any proof,
    including changed native holding quantity, leaves coverage unverified.
    """
    env, account, epoch, portfolio, owner, symbol, lifecycle = values
    if (env != "practice" or portfolio or position.get("position_cycle_id")
            or position.get("legacy_nine_decision_only_provisional") is not True
            or position.get("lifecycle_identity_status") != "VERIFIED_LEGACY_ORIGINAL"):
        return None
    original = position.get("_verified_legacy_runtime_lifecycle")
    proof = position.get("_legacy_nine_db_original_provenance")
    meta = position.get("meta")
    if not all(isinstance(x, dict) for x in (original, proof, meta)):
        return None
    contract = meta.get("entry_exit_contract")
    digest = proof.get("v2_sha")
    source_day = proof.get("source_buy_day")
    try:
        valid_day = date.fromisoformat(source_day).isoformat() == source_day
    except (ValueError, TypeError):
        valid_day = False
    if (not valid_day or not isinstance(digest, str) or len(digest) != 64
            or any(c not in "0123456789abcdef" for c in digest)
            or not isinstance(contract, dict) or contract.get("sha256") != digest
            or meta.get("entry_exit_contract_sha256") != digest
            or meta.get("position_lifecycle_id") != lifecycle
            or meta.get("portfolio_epoch_id") or meta.get("position_cycle_id")
            or position.get("entry_exit_contract_sha256") not in (None, "", digest)
            or original.get("is_open") is not True
            or original.get("portfolio_epoch_id") or original.get("position_cycle_id")
            or any(original.get(k) != v for k,v in (
                ("env",env),("account_id",account),("trading_epoch_id",epoch),
                ("strategy_owner",owner),("lifecycle_id",lifecycle),
                ("opened_trade_date", source_day)))
            or proof.get("symbol") != symbol or proof.get("epoch") != epoch
            or proof.get("account_hash") != hashlib.sha256(account.encode()).hexdigest()
            or proof.get("original_cycle") != lifecycle
            or _positive(proof.get("verified_holding_qty")) is None
            or _positive(proof.get("verified_holding_qty")) != _positive(position.get("qty"))):
        return None
    # The prefix is reserved in the observer key only. Include immutable
    # signed contract hash and BUY day so a changed original is not continuity.
    return _LEGACY_OBSERVER_PREFIX + hashlib.sha256(
        (digest + "|" + source_day).encode()).hexdigest()


def _key(position):
    # Do not infer identity from a ticker, or substitute a cycle for lifecycle.
    fields = ("env", "account_id", "trading_epoch_id", "portfolio_epoch_id",
              "strategy_owner", "symbol", "position_lifecycle_id")
    values = [str(position.get(k) or "").strip() for k in fields]
    if (not all(v for i,v in enumerate(values) if i != 3)
            or values[0] not in {"practice", "real"}
            or values[4] != "US_STANDARD" or values[5].upper() == "TQQQ"):
        return None
    values[5] = values[5].upper()
    if values[3]:
        # Never allow a real portfolio key to alias the legacy namespace.
        if (values[3].startswith(_LEGACY_OBSERVER_PREFIX)
                or position.get("legacy_nine_decision_only_provisional") is True):
            return None
    else:
        namespace = _legacy_observation_namespace(position, values)
        if namespace is None:
            return None
        values[3] = namespace
    values[1] = hashlib.sha256(values[1].encode()).hexdigest()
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
    def __init__(self, positions: Iterable[dict], *, authoritative: bool, observed_mono: float, env: str, order_state: str = "UNVERIFIED", full_roster: bool = False, native_proof=None, balance_status: str = "LEGACY", reused: bool = False):
        self.observed_mono = float(observed_mono)
        self.authoritative = bool(authoritative)
        self.env = str(env)
        self.order_state = order_state
        self.full_roster = full_roster is True
        self.native_proof = native_proof
        self.balance_status = balance_status
        self.reused = reused
        self.expected = []
        self.unknown_count = 0
        self.unmatched_evaluations = 0
        self.decisions = []
        self._quantities = {}
        seen_symbols = {}
        for position in positions or []:
            # Dedicated TQQQ has separate policy; this tracker covers PB1 and
            # explicitly reports that dedicated protection is NOT assessed.
            if str(position.get("symbol") or "").upper() == "TQQQ":
                continue
            qty = _positive(position.get("qty"))
            key = _key(position)
            scope = (self.native_proof or {}).get("scope")
            if (qty is None or key is None or key[0] != self.env
                    or (scope is not None and (key[1] != scope.get("account_digest")
                                               or key[2] != scope.get("epoch")))):
                self.unknown_count += 1
                continue
            if key[5] in seen_symbols:
                # Even different lifecycle/portfolio IDs for the same native
                # held symbol are ambiguous; never count either as valid.
                self.unknown_count += 1
                self._quantities[seen_symbols[key[5]]] = None
                continue
            seen_symbols[key[5]] = key
            self.expected.append(list(key))
            self._quantities[key] = qty

    def evaluated(self, position: dict, *, outcome: str, completed_mono: float,
                  now_epoch: float, order_state: str | None = None):
        """Called only after actual safety strategy evaluation completes."""
        if str(position.get("symbol") or "").upper() == "TQQQ":
            return  # Dedicated strategy never counts as an unmatched PB1 decision.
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
            self.unmatched_evaluations += 1
            return
        collector_generation = str(evidence.get("collector_generation") or "")
        connection_generation = str(evidence.get("ws_connection_generation") or "")
        generation_valid = (not self.reused or (bool(collector_generation and connection_generation)
            and collector_generation == (self.native_proof or {}).get("collector_generation")
            and connection_generation == (self.native_proof or {}).get("ws_connection_generation")))
        valid = (
            self.authoritative and qty is not None and quote_valid and generation_valid
            and outcome in {"HOLD", "SELL"}
            and _positive(position.get("resolved_entry_price") or position.get("entry_price")) is not None
            and not position.get("exit_resolution_failed")
            and not position.get("epoch_visibility_status") == "STALE_EPOCH_VISIBLE_PROTECTIVE"
            and math.isfinite(completed_mono) and 0 <= completed_mono-self.observed_mono <= 60
        )
        reason = ("COMPLETED" if valid else "BALANCE_UNVERIFIED" if not self.authoritative
                  else "CONTRACT_OR_DECISION_UNVERIFIED" if outcome not in {"HOLD", "SELL"}
                  else "QUOTE_GENERATION_CHANGED" if not generation_valid
                  else "QUOTE_UNVERIFIED" if not quote_valid
                  else "BALANCE_OBSERVATION_EXPIRED" if not 0 <= completed_mono-self.observed_mono <= 60
                  else "LIFECYCLE_UNVERIFIED")
        self.decisions.append({"key": list(key), "evaluated_mono": float(completed_mono),
            "status": "VALID_EVALUATION" if valid else "UNKNOWN_INPUT",
            "decision": outcome, "order_state": order_state or self.order_state,
            "collector_generation": collector_generation,
            "ws_connection_generation": connection_generation,
            "reason": reason})

    def current_ok(self, now: float):
        """Entry fence proof only. Never grants a strategy/order permission."""
        latest = {}
        for row in self.decisions:
            key = tuple(row["key"])
            if key not in latest or row["evaluated_mono"] >= latest[key]["evaluated_mono"]:
                latest[key] = row
        return bool(self.native_proof is not None and self.authoritative and self.full_roster
                    and self.unknown_count == 0 and self.unmatched_evaluations == 0
                    and self.order_state == "PRECHECK_AVAILABLE"
                    and math.isfinite(now) and 0 <= now-self.observed_mono <= 60
                    and all(tuple(k) in latest and latest[tuple(k)]["status"] == "VALID_EVALUATION"
                            and 0 <= now-latest[tuple(k)]["evaluated_mono"] <= 60
                            for k in self.expected))

    def result(self):
        return {"version": 1, "scope": "US_STANDARD_ONLY", "dedicated_protection": "NOT_ASSESSED",
            "env": self.env, "order_state": self.order_state, "roster_observed_mono": self.observed_mono,
            "roster_authoritative": self.authoritative, "roster_full_snapshot": self.full_roster,
            "roster": self.expected, "roster_unknown_count": self.unknown_count,
            "balance_status": self.balance_status,
            "unmatched_evaluations": self.unmatched_evaluations,
            "native_empty_confirmed": bool(self.native_proof is not None and not self.expected
                                           and self.unknown_count == 0 and self.authoritative),
            "native_balance_received_mono": (self.native_proof or {}).get("received_mono"),
            "evaluations": self.decisions}

    def reusable_native_proof(self, now: float):
        # Reconnection/unknown quote generation prevents reusing the prior
        # balance proof. Each fresh source is still independently usable.
        if not self.current_ok(now):
            return None
        generations = {(row.get("collector_generation"),row.get("ws_connection_generation"))
                       for row in self.decisions if row["status"] == "VALID_EVALUATION"}
        if len(generations) != 1:
            return None
        collector, connection = next(iter(generations))
        if not collector or not connection:
            return None
        return {**self.native_proof, "collector_generation": collector,
                "ws_connection_generation": connection}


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
        self._latest_native_roster_mono = None
        self._native_balance_observed_mono = None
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
        usable = payload.get("roster_authoritative") is True
        complete_identity = (payload.get("roster_unknown_count") == 0
                             and payload.get("unmatched_evaluations",0) == 0)
        # A final/duplicate child result must never supersede a newer native
        # roster after a progress event. Same-source partial decision updates
        # are allowed and retain their actual completion clocks.
        received = payload.get("native_balance_received_mono")
        if received is not None:
            if (not isinstance(received, (int,float)) or not math.isfinite(received)
                    or not at <= received <= now):
                self._unverified = True
                return self.snapshot(now)
            if self._latest_native_roster_mono is not None and received < self._latest_native_roster_mono:
                return self.snapshot(now)
            self._latest_native_roster_mono = received
            self._native_balance_observed_mono = at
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
        native_empty = (payload.get("native_empty_confirmed") is True and received is not None)
        if usable and complete_identity and full and (roster or native_empty):
            for key in self._active - roster:
                self._measure(key, at, closing=True, reason="AUTHORITATIVE_ROSTER_CHANGED")
            self._active = roster
            for key in roster:
                # A newly proven lifecycle was not proven held at session
                # start. Preserve the prior unknown-input interval separately;
                # never backdate a confirmed per-symbol coverage gap.
                self._last.setdefault(key, (at, None))
            self._had_roster = True
            self._unverified = False
        elif usable and roster:
            # Targeted child snapshots can prove their own evaluation, never
            # absence/closure of the other holdings.
            self._active.update(roster)
            for key in roster:
                self._last.setdefault(key, (at, None))
            self._unverified = not self._had_roster or not complete_identity
        elif usable and complete_identity and full and not roster and not self._active:
            self._had_roster = True
            self._unverified = False
        else:
            self._unverified = True
        invalid_keys = set()
        valid_keys = set()
        latest_rows = {}
        for row in payload.get("evaluations") or []:
            if not isinstance(row, dict):
                continue
            raw = row.get("key")
            key = tuple(raw) if isinstance(raw, list) and all(isinstance(x, str) for x in raw) else ()
            ev = row.get("evaluated_mono")
            if (not isinstance(ev, (int,float)) or not math.isfinite(ev) or ev > now):
                continue
            if key not in latest_rows or ev >= latest_rows[key]["evaluated_mono"]:
                latest_rows[key] = row
        for key, row in latest_rows.items():
            ev = row["evaluated_mono"]
            if row.get("status") != "VALID_EVALUATION":
                previous = self._last.get(key, (None, None))[1]
                if previous is None or ev >= previous:
                    invalid_keys.add(key)
                continue
            if (not usable or key not in roster or not isinstance(ev, (int, float))
                    or not math.isfinite(ev) or not at <= ev <= now or ev-at > self.threshold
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
        if (self._native_balance_observed_mono is not None
                and now-self._native_balance_observed_mono > self.threshold):
            self._unverified = True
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
                "current_max_gap_sec": max(current.values(),default=0.0),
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
                "latest_native_roster_mono": self._latest_native_roster_mono,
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
            # Across process/session restoration the next native proof must
            # be acquired again; do not inherit its authority or cached time.
            tracker.history=[dict(v) for v in state["history"]]
            tracker.max_gap_sec=float(state["max_gap_sec"])
            tracker.max_confirmed_gap_sec=float(state.get("max_confirmed_gap_sec",0.0))
            return tracker
        except (KeyError, TypeError, ValueError, OverflowError, AttributeError):
            return fresh
