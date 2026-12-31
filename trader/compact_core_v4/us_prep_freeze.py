"""Canonical US PREP lock restart proof. No broker or persistence I/O here.

Expected digests are independently retained source/lock commitments, not
authentication. A recovered snapshot is advisory evidence, never dispatch authority.
"""
from dataclasses import dataclass
from datetime import date
from hashlib import sha256
import json
from trader.us_daily_atr import compute_atr_pct
from .decision_events import Scope
from .decision_payload import _dump, _scope, _unique_object
from .prep_workset import PrepLockEvidence, build_workset
from .us_atr_daily_source import DailyATRSource, freeze_daily_source
from .us_atr_evidence import USATRSelection, build_us_atr_pool, _symbol, _value

MAX_PAYLOAD = 2_000_000
_EXPECTED_UNSET=object()


def _hash(payload):
    return sha256(payload.encode()).hexdigest()


def _parse(payload):
    if type(payload) is not str or len(payload) > MAX_PAYLOAD:
        raise ValueError("invalid PREP payload")
    data = json.loads(payload, object_pairs_hook=_unique_object,
                      parse_constant=lambda _: (_ for _ in ()).throw(ValueError("nonfinite JSON")))
    if _dump(data) != payload:
        raise ValueError("noncanonical PREP payload")
    return data


@dataclass(frozen=True)
class FrozenUSPrep:
    selection: USATRSelection
    payload: str
    digest: str
    ranked_source_digest: str | None = None
    native_score_rows: tuple = ()
    native_market_regime: str | None = None


def freeze_us_prep(source, ranked_symbols, daily_by_symbol, final_symbols, native_lock):
    pool, daily_payload = freeze_daily_source(source, ranked_symbols, daily_by_symbol)
    selection = USATRSelection(pool, final_symbols, native_lock)
    _validate_lock(native_lock)
    payload = _dump(["US_PREP_FREEZE_V1", _parse(daily_payload),
                     final_symbols, native_lock.hot, native_lock.warm,
                     sorted(native_lock.entry_candidates), native_lock.native_lock_digest])
    if len(payload) > MAX_PAYLOAD:
        raise ValueError("PREP payload too large")
    return FrozenUSPrep(selection, payload, _hash(payload))


def _validate_lock(lock):
    r = build_workset(scope=lock.scope, pb1_holdings=frozenset(), infinite_holdings=frozenset(),
                      verified_position_ownership=True, prep=lock)
    if r.prep_state not in ("PREP_VERIFIED", "PREP_OBSERVATION_ONLY"):
        raise ValueError("invalid frozen native HOT/WARM lock")


def restore_us_prep(payload, *, expected_scope, expected_generation, expected_digest,
                    expected_source_digest, expected_native_lock_digest,
                    expected_ranked_source_digest=_EXPECTED_UNSET,expected_original_daily_digest=_EXPECTED_UNSET):
    """Recalculate native ATR from the recorded completed daily bars once at restart.

    All three commitments must come from the expected PREP generation, not
    merely from the same payload that is being verified.
    """
    if type(payload) is not str or len(payload) > MAX_PAYLOAD or _hash(payload) != expected_digest:
        raise ValueError("PREP envelope digest mismatch")
    try:
        body=_parse(payload)
        if type(body) is list and body and body[0]=="US_SCOPED_PREP_FREEZE_V2":
            if expected_ranked_source_digest is _EXPECTED_UNSET or expected_original_daily_digest is _EXPECTED_UNSET:
                raise ValueError("both scoped PREP source commitments required")
            from .scoped_us_prep_producer import restore_scoped_us_prep
            return restore_scoped_us_prep(payload,body,expected_scope=expected_scope,
                expected_generation=expected_generation,expected_digest=expected_digest,
                expected_source_digest=expected_source_digest,expected_native_lock_digest=expected_native_lock_digest,
                expected_ranked_source_digest=expected_ranked_source_digest,
                expected_original_daily_digest=expected_original_daily_digest)
        if expected_ranked_source_digest is not _EXPECTED_UNSET or expected_original_daily_digest is not _EXPECTED_UNSET:
            raise ValueError("scoped PREP commitment cannot restore legacy envelope")
        version, daily, final, hot, warm, entry, lock_digest = body
        if version != "US_PREP_FREEZE_V1" or lock_digest != expected_native_lock_digest:
            raise ValueError("PREP lock identity mismatch")
        dv, scope_fields, generation, dates, native_source, max_tr, max_atr, evidence = daily
        if (dv != "US_DAILY_ATR_SOURCE_V1" or scope_fields != _scope(expected_scope)
                or generation != expected_generation or _hash(_dump(daily)) != expected_source_digest):
            raise ValueError("PREP daily source mismatch")
        source = DailyATRSource(expected_scope, generation, tuple(date.fromisoformat(d) for d in dates),
                                native_source, True, max_tr, max_atr)
        expected_dates = [d.isoformat() for d in source.completed_sessions]
        rows = []
        for symbol, bars, value, status in evidence:
            if not _symbol(symbol) or not isinstance(bars,list):
                raise ValueError("invalid ATR evidence row")
            actual_dates = []
            for bar in bars:
                if not isinstance(bar,dict) or set(bar) != {"date","open","high","low","close"}:
                    raise ValueError("invalid ATR bar")
                actual_dates.append(bar["date"])
                if any(bar[k] is not None and (type(bar[k]) is not float or _value(bar[k]) != bar[k])
                       for k in ("open","high","low","close")):
                    raise ValueError("invalid normalized price")
            if actual_dates != sorted(set(actual_dates)) or not set(actual_dates) <= set(expected_dates):
                raise ValueError("invalid completed dates")
            if status == "INVALID_DAILY_SOURCE":
                computed, result_status = None, status
            elif actual_dates != expected_dates:
                computed, result_status = None, "INCOMPLETE_COMPLETED_SESSIONS"
            else:
                computed, result_status = compute_atr_pct(bars, symbol, return_status=True,
                    max_bar_tr_pct=source.max_bar_tr_pct, max_atr_pct=source.max_atr_pct)
            if (value is not None and type(value) is not float) or value != computed or status != result_status:
                raise ValueError("ATR replay disagrees with stored result")
            rows.append(dict(symbol=symbol, atr_pct=computed, atr_status=result_status))
        if any(type(x) is not list for x in (final,hot,warm,entry)) or entry != sorted(set(entry)):
            raise ValueError("invalid PREP membership")
        lock = PrepLockEvidence(expected_scope,tuple(hot),tuple(warm),frozenset(entry),lock_digest,True)
        _validate_lock(lock)
        pool = build_us_atr_pool(expected_scope,rows,source_digest=expected_source_digest,verified_source=True)
        return FrozenUSPrep(USATRSelection(pool,tuple(final),lock),payload,expected_digest)
    except (TypeError, KeyError, AttributeError, ArithmeticError, IndexError,RecursionError) as exc:
        raise ValueError("invalid PREP envelope") from exc
