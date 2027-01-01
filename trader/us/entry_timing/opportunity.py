"""US_STANDARD price-aware timing: verified 1-minute KIS bars, never tick pseudo-bars.

The entry candidate stays independent of the clock gate. Trial thresholds are
parameters, not assumed profitable values. A READY decision is never broker
permission unless the existing risk router also allows an order.
"""
from __future__ import annotations

import hashlib
import json
import math
from datetime import datetime, timedelta
from decimal import Decimal, InvalidOperation, ROUND_FLOOR, localcontext
from typing import Any
from zoneinfo import ZoneInfo

NY = ZoneInfo("America/New_York")
# Maximum lifetime of an approved, immutable US_STANDARD entry decision.
MAX_BUY_SIGNAL_AGE_SEC = 180.0


def opportunity_observation_time(tick_now: datetime | None, *, live_clock: bool) -> datetime:
    """Current observation for live BUYs; preserve injected replay time."""
    if live_clock:
        return datetime.now(NY)
    return tick_now if tick_now is not None else datetime.now(NY)
BAR_SOURCE = "KIS_OVERSEAS_1M"
FAMILIES = {"ENTRY_PULLBACK", "ENTRY_MOMENTUM", "ENTRY_BREAKOUT"}
CONFIG_VERSION = "US_OPPORTUNITY_TRIAL_V1"


def finite(value: Any) -> float | None:
    try:
        result = float(value)
        return result if math.isfinite(result) else None
    except (ValueError, TypeError, OverflowError):
        return None


def _exact_breakout_chase(pivot: Any, max_chase: Any) -> tuple[Decimal, Decimal] | None:
    """The existing normalized breakout pivot and configured chase threshold.

    Both operands already belong to the original price policy. Their exact
    decimal product must constrain the certified final executable price;
    never round the pivot to displayed cents or increase the threshold.
    """
    if (type(pivot) not in (str, int, float) or (type(pivot) is str and len(pivot) > 40)
            or type(max_chase) not in (int, float)):
        return None
    p, chase = finite(pivot), finite(max_chase)
    if p is None or p <= 0 or chase is None or not 0 < chase <= 0.05:
        return None
    try:
        with localcontext() as ctx:
            # Finite normalized binary floats can span subnormal exponent
            # -324 through +308. Preserve the exact sum 1+chase and product,
            # including permitted tiny positive thresholds, independent of
            # ambient Decimal precision.
            ctx.prec = 768
            exact_pivot = Decimal(str(p))
            ceiling = exact_pivot * (Decimal(1) + Decimal(str(chase)))
        return (exact_pivot, ceiling) if ceiling.is_finite() and ceiling > 0 else None
    except (InvalidOperation, ValueError, ArithmeticError):
        return None


def _raw_breakout_price(value: Any) -> Decimal | None:
    """Retain exact accepted numeric/string price, never float-round over chase.

    Original native prices are int/float, decimal text, or a Decimal adapter
    value. Bound malformed input, reject bool/nonfinite/unknown representations.
    """
    if type(value) not in (int, float, str, Decimal):
        return None
    try:
        text = str(value)
        if not text or len(text) > 80 or text != text.strip() or "_" in text:
            return None
        d = Decimal(text)
        return d if d.is_finite() and d > 0 else None
    except (InvalidOperation, ValueError, ArithmeticError):
        return None


def normalize_bars(rows: list[dict], *, trade_date: str, now_et: datetime) -> list[dict]:
    """Only complete native KIS 1m bars; never synthesize from quote snapshots.

    KIS overseas minute response: xymd/xhms, open/high/low/last,
    evol (minute volume), eamt (minute turnover). Missing volume is unknown.
    """
    now_et = now_et.astimezone(NY)
    cleaned: dict[str, dict] = {}
    for raw in rows or []:
        if not isinstance(raw, dict):
            continue
        xymd = str(raw.get("xymd") or "").replace("-", "").strip()
        hhmmss = str(raw.get("xhms") or "").replace(":", "").strip().zfill(6)
        if xymd != trade_date.replace("-", "") or len(hhmmss) != 6 or not hhmmss.isdigit():
            continue
        try:
            at = datetime.strptime(xymd + hhmmss, "%Y%m%d%H%M%S").replace(tzinfo=NY)
        except ValueError:
            continue
        # Explicitly require the minute to finish before using it.
        if at + timedelta(minutes=1) > now_et:
            continue
        if not (at.replace(hour=9, minute=30, second=0) <= at <
                at.replace(hour=16, minute=0, second=0)):
            continue
        o, h, l, c = (finite(raw.get(k)) for k in ("open", "high", "low", "last"))
        v = finite(raw.get("evol"))
        turnover = finite(raw.get("eamt"))
        if any(x is None for x in (o, h, l, c, v)):
            continue
        if l <= 0 or v < 0 or not (l <= min(o, c) <= max(o, c) <= h):
            continue
        cleaned[at.isoformat()] = {
            "time_et": at.isoformat(),
            "open": o, "high": h, "low": l, "close": c,
            "volume": v, "turnover": turnover if turnover is not None and turnover >= 0 else None,
        }
    return [cleaned[key] for key in sorted(cleaned)]


def opening_coverage(bars: list[dict], trade_date: str) -> dict:
    opening = [b for b in bars if
               b["time_et"][:10] == trade_date and
               "T09:30:00" <= b["time_et"][10:19] < "T10:00:00"]
    minutes = {b["time_et"][11:16] for b in opening}
    return {
        "observed_1m": len(minutes),
        "missing_1m": max(0, 30 - len(minutes)),
        "first_bar": opening[0]["time_et"] if opening else None,
        "last_bar": opening[-1]["time_et"] if opening else None,
        "opening_high": max((b["high"] for b in opening), default=None),
        "opening_low": min((b["low"] for b in opening), default=None),
    }


def _opening_static_features(open_bars: list[dict], trade_date: str, min_opening_bars: int):
    """Exact original opening geometry and native VWAP calculation."""
    coverage = opening_coverage(open_bars, trade_date)
    if coverage["observed_1m"] < min_opening_bars:
        return coverage, None
    volume = sum(b["volume"] for b in open_bars)
    have_amount = (len(open_bars) >= min_opening_bars
                   and all(b.get("turnover") is not None for b in open_bars))
    vwap = (sum(b["turnover"] for b in open_bars) / volume
            if have_amount and volume > 0 else None)
    mid = sum(b["close"] for b in open_bars) / len(open_bars) if open_bars else None
    if vwap is not None and mid is not None and not (0.75 <= vwap / mid <= 1.25):
        vwap = None
    return coverage, vwap


def _strict_opening_append(row, trade_date, previous):
    """Only canonical, strictly ordered, unique completed native minutes."""
    if not isinstance(row, dict):
        return False
    stamp = row.get("time_et")
    if not isinstance(stamp, str) or stamp[:10] != trade_date:
        return False
    try:
        at = datetime.fromisoformat(stamp)
        if (at.tzinfo is None or at.isoformat() != at.astimezone(NY).isoformat()
                or at.second or at.microsecond or not "T09:30:00" <= stamp[10:19] < "T10:00:00"
                or (previous and stamp <= previous)):
            return False
        for key in ("high", "low", "close", "volume"):
            if type(row.get(key)) not in (int, float) or not math.isfinite(row[key]):
                return False
        turnover = row.get("turnover")
        return turnover is None or (type(turnover) in (int,float) and math.isfinite(turnover))
    except (ValueError,TypeError,OverflowError):
        return False


def _opening_append_state(prior, rows, prefix_count, trade_date, min_opening_bars):
    # The shared cache verifies the hash of the entire old prefix before
    # invoking this callback. Never advance corrections or missing history.
    if not isinstance(prior, dict) or prior.get("strict") is not True or prior.get("count") != prefix_count:
        return None
    if not 0 < prefix_count < len(rows) <= 30:
        return None
    coverage = dict(prior["result"][0])
    if coverage.get("observed_1m") != prefix_count or coverage.get("last_bar") != rows[prefix_count-1]["time_et"]:
        return None
    volumes, amounts, closes = (list(prior[k]) for k in ("volumes","amounts","closes"))
    if any(len(v) != prefix_count for v in (volumes,amounts,closes)):
        return None
    for row in rows[prefix_count:]:
        if not _strict_opening_append(row,trade_date,coverage["last_bar"]):
            return None
        coverage["last_bar"] = row["time_et"]
        coverage["opening_high"] = max(coverage["opening_high"],row["high"])
        coverage["opening_low"] = min(coverage["opening_low"],row["low"])
        volumes.append(row["volume"])
        amounts.append(row.get("turnover"))
        closes.append(row["close"])
    count=len(rows)
    coverage.update(observed_1m=count,missing_1m=max(0,30-count))
    vwap=None
    if count >= min_opening_bars:
        # Keep the original Python sum order on every runtime (including
        # versions with compensated float sum); never substitute subtract/add.
        volume=sum(volumes)
        if all(a is not None for a in amounts) and volume>0:
            vwap=sum(amounts)/volume
            mid=sum(closes)/count
            if not 0.75 <= vwap/mid <= 1.25:
                vwap=None
    return {"strict":True,"count":count,"result":[coverage,vwap],
            "volumes":volumes,"amounts":amounts,"closes":closes}


def opening_static_features(bars, trade_date, min_opening_bars, *, feature_scope=None):
    opening = [b for b in bars if "T09:30:00" <= b["time_et"][10:19] < "T10:00:00"]
    if not feature_scope:
        return _opening_static_features(opening, trade_date, min_opening_bars)
    def build(rows):
        result=list(_opening_static_features(rows,trade_date,min_opening_bars))
        previous=None
        strict=0 < len(rows) <= 30
        for row in rows:
            if not _strict_opening_append(row,trade_date,previous):
                strict=False
                break
            previous=row["time_et"]
        return {"strict":strict,"count":len(rows),"result":result,
                "volumes":[r["volume"] for r in rows] if strict else [],
                "amounts":[r.get("turnover") for r in rows] if strict else [],
                "closes":[r["close"] for r in rows] if strict else []}
    result = _reuse_us_static_features(
        scope=feature_scope, trade_date=trade_date,
        settings=("US_OPENING_STATIC_APPEND_V2", min_opening_bars), rows=opening,
        compute=build,
        advance=lambda prior,rows,n: _opening_append_state(prior,rows,n,trade_date,min_opening_bars),
    )
    return tuple(result["result"])


def _reuse_us_static_features(*, scope, trade_date, settings, rows, compute, advance=None, slide=None):
    import os
    from trader.marketdata.feature_reuse import cached_native_features, shared_native_features
    def shared_or_compute(operands):
        if (os.getenv("US_SHARED_NATIVE_FEATURES_ENABLED", "1") == "1"
                and os.getenv("WSL_RUN_MARKET", "").upper() == "US"
                and os.getenv("KIS_ENV", "practice").lower() == "practice"
                and len(scope) == 4 and scope[3] == "US_STANDARD"):
            return shared_native_features(
                market="US", scope=scope, trade_date=trade_date,
                settings=settings, rows=operands, compute=compute, advance=advance, slide=slide,
                base="runtime/private/native-features")
        return compute(operands)
    return cached_native_features(
        market="US", scope=scope, trade_date=trade_date, settings=settings,
        rows=rows, compute=shared_or_compute)


def _recent_tail_features(tail):
    return {
        "recent_volume": sum(b["volume"] for b in tail[-2:]),
        "prior_volume": sum(b["volume"] for b in tail[:2]),
        "rising_closes": tail[-1]["close"] > tail[-2]["close"] > tail[-3]["close"],
        "higher_lows": tail[-1]["low"] >= tail[-2]["low"] >= tail[-3]["low"],
        "stop": min(b["low"] for b in tail[-3:]),
    }


def _recent_static_features(rows):
    return {**_recent_tail_features(rows[-4:]), "local_trough": min(b["low"] for b in rows)}


def _extend_rolling_lows(prior, incoming, first_stamp):
    from collections import deque

    lows = deque(pair for pair in prior if pair[0] >= first_stamp)
    for row in incoming:
        low = row["low"]
        # Keep equal lows in arrival order, as Python's min does.
        while lows and lows[-1][1] > low:
            lows.pop()
        lows.append([row["time_et"], low])
    return list(lows)


def _build_recent_static_state(rows):
    return {"features": _recent_static_features(rows),
            "lows": _extend_rolling_lows([], rows, rows[0]["time_et"])}


def _slide_recent_static(prior, previous, rows, shift):
    """Advance the exact rolling trough even when the previous trough expires."""
    if not isinstance(prior,dict) or len(rows)!=15 or len(previous)!=15 or not 1<=shift<15:
        return None
    # Duplicate or out-of-order timestamps could produce ambiguous overlap.
    stamps=[r["time_et"] for r in previous]
    next_stamps=[r["time_et"] for r in rows]
    if (not all(a<b for a,b in zip(stamps,stamps[1:]))
            or not all(a<b for a,b in zip(next_stamps,next_stamps[1:]))
            or next_stamps[-1]<=stamps[-1]):
        return None
    lows = _extend_rolling_lows(prior["lows"], rows[-shift:], next_stamps[0])
    return {"features": {**_recent_tail_features(rows[-4:]), "local_trough": lows[0][1]},
            "lows": lows}


def recent_static_features(bars, trade_date, *, feature_scope=None):
    # Only a completed native bar entering/leaving the rolling 15-bar window,
    # or a correction within it, invalidates these exact operands.
    rows = bars[-15:]
    if not feature_scope:
        return _recent_static_features(rows)
    state = _reuse_us_static_features(
        scope=feature_scope, trade_date=trade_date,
        settings=("US_RECENT_STATIC_WINDOW_V3", 15, 4, 3),
        rows=rows, compute=_build_recent_static_state, slide=_slide_recent_static)
    return state["features"]


def _decision(state: str, reason: str, *, style: str, facts: dict,
              price: float | None = None, max_entry_price: float | None = None,
              stop_reference: float | None = None, target_reference: float | None = None,
              rr: float | None = None) -> dict:
    result = {
        "schema": CONFIG_VERSION, "strategy_owner": "US_STANDARD",
        "entry_family": style, "state": state, "reason": reason,
        "facts": facts, "decision_price": price, "max_entry_price": max_entry_price,
        "structural_stop_reference": stop_reference,
        "structural_target_reference": target_reference,
        "risk_reward_reference": rr,
        "risk_reference_is_live_stop_order": False,
        "broker_authorized": False,
    }
    encoded = json.dumps(result, sort_keys=True, separators=(",", ":"), allow_nan=False)
    result["evidence_sha256"] = hashlib.sha256(encoded.encode()).hexdigest()
    return result


def evaluate_price_opportunity(
    *, style: str, trade_date: str, now_et: datetime,
    verified_bars: list[dict], quote: dict,
    prep: dict | None = None, min_opening_bars: int = 30,
    min_rr: float = 1.5, max_stop_distance: float = 0.025,
    max_spread: float = 0.003, max_chase: float = 0.008,
    feature_scope: tuple[str, ...] | None = None,
) -> dict:
    """Evaluate whether the *current entry price* deserves a BUY candidate.

    This is a trial signal, NOT an alteration of a frozen position's exit
    policy, nor proof of future profits. Incomplete or stale evidence => WAIT.
    """
    style = str(style or "").upper()
    prep = prep or {}
    facts: dict = {"trade_date": trade_date, "bar_source": BAR_SOURCE,
                   "bar_count": len(verified_bars), "thresholds": {
                       "min_opening_bars": min_opening_bars, "min_rr": min_rr,
                       "max_stop_distance": max_stop_distance,
                       "max_spread": max_spread, "max_chase": max_chase,
                   }}
    if style not in FAMILIES:
        return _decision("NOT_APPLICABLE", "non_standard_or_vcp", style=style, facts=facts)
    if not (
        isinstance(min_opening_bars, int) and min_opening_bars == 30
        and all(math.isfinite(v) for v in (min_rr, max_stop_distance, max_spread, max_chase))
        and min_rr >= 1.0
        and 0 < max_stop_distance <= 0.10
        and 0 < max_spread <= 0.03
        and 0 < max_chase <= 0.05
    ):
        return _decision("WAIT", "trial_policy_parameters_invalid", style=style, facts=facts)
    if now_et.tzinfo is None:
        return _decision("WAIT", "timezone_missing", style=style, facts=facts)
    now_et = now_et.astimezone(NY)
    # The observation sidecar may have advanced while the Tick was working.
    # Ignore bars that did not exist at the Tick's own decision timestamp.
    _asof_bars = []
    for _bar in verified_bars:
        try:
            _bar_at = datetime.fromisoformat(str(_bar["time_et"])).astimezone(NY)
        except (KeyError, ValueError, TypeError):
            continue
        if _bar_at.date().isoformat() == trade_date and _bar_at + timedelta(minutes=1) <= now_et:
            _asof_bars.append(_bar)
    verified_bars = sorted(_asof_bars, key=lambda b: b["time_et"])
    facts["bar_count"] = len(verified_bars)
    # Evidence only. Record the latest *completed* native minute and its
    # observation age even when the entry is deliberately held for missing
    # opening coverage or stale data. Do not change the strategy threshold.
    if verified_bars:
        latest_completed = datetime.fromisoformat(verified_bars[-1]["time_et"]).astimezone(NY)
        facts["last_completed_bar"] = latest_completed.isoformat()
        facts["last_completed_bar_age_sec"] = round(
            (now_et - latest_completed).total_seconds(), 3,
        )
    else:
        facts["last_completed_bar"] = None
        facts["last_completed_bar_age_sec"] = None
    if now_et.date().isoformat() != trade_date:
        return _decision("WAIT", "trade_date_mismatch", style=style, facts=facts)
    if (now_et.hour, now_et.minute) < (10, 0):
        return _decision("WATCH", "opening_window_collecting", style=style, facts=facts)

    coverage, _vwap = opening_static_features(
        verified_bars, trade_date, min_opening_bars, feature_scope=feature_scope)
    facts["opening"] = coverage
    facts["reference_path"] = "OPENING_RANGE"
    if coverage["observed_1m"] < min_opening_bars:
        return _decision("WAIT", "opening_minute_bars_insufficient", style=style, facts=facts)
    facts["opening_vwap"] = round(_vwap, 6) if _vwap is not None else None
    facts["vwap_provenance"] = "KIS_NATIVE_MINUTE_AMOUNT_AND_VOLUME" if _vwap is not None else "UNKNOWN"

    fresh_price = finite(quote.get("last"))
    age = finite(quote.get("age_sec"))
    source = str(quote.get("source") or "").upper()
    if (fresh_price is None or fresh_price <= 0 or age is None
            or age < 0 or age > 15
            or source not in {"KIS_LIVE", "KIS_CACHE", "KIS_WEBSOCKET",
                              "KIS_WEBSOCKET_COLLECTOR"}):
        return _decision("WAIT", "fresh_broker_quote_missing", style=style, facts=facts)
    # A fresh last price alone does not establish valid intraday volume or VWAP.
    facts["quote_age_sec"] = age
    bid, ask = finite(quote.get("bid")), finite(quote.get("ask"))
    if bid is None or ask is None or bid <= 0 or ask < bid:
        return _decision("WAIT", "executable_bid_ask_missing", style=style, facts=facts,
                         price=fresh_price)
    spread = (ask - bid) / ((ask + bid) / 2)
    facts["spread_pct"] = round(spread * 100, 4)
    if spread > max_spread:
        return _decision("WAIT", "spread_exceeds_limit", style=style, facts=facts,
                         price=fresh_price)

    if not verified_bars:
        return _decision("WAIT", "recent_minute_bars_missing", style=style, facts=facts)
    tail = verified_bars[-4:]
    if len(tail) < 4:
        return _decision("WAIT", "recent_minute_bars_insufficient", style=style, facts=facts)
    parsed_times = [datetime.fromisoformat(b["time_et"]) for b in tail]
    if (now_et - parsed_times[-1]).total_seconds() > 180:
        return _decision("WAIT", "recent_minute_bars_stale", style=style, facts=facts)
    if any((b - a).total_seconds() != 60 for a, b in zip(parsed_times, parsed_times[1:])):
        return _decision("WAIT", "recent_minute_bars_not_contiguous", style=style, facts=facts)
    facts["last_completed_bar"] = tail[-1]["time_et"]
    facts["recent_closes"] = [b["close"] for b in tail]
    facts["recent_lows"] = [b["low"] for b in tail]
    # Cache only native completed-bar geometry, never price or decision age.
    _static_recent = recent_static_features(verified_bars, trade_date, feature_scope=feature_scope)
    recent_volume = _static_recent["recent_volume"]
    prior_volume = _static_recent["prior_volume"]
    facts["recent_2m_volume"] = recent_volume
    facts["prior_2m_volume"] = prior_volume
    last_close = tail[-1]["close"]
    if abs(fresh_price / last_close - 1) > 0.01:
        return _decision("WAIT", "live_price_far_from_completed_bar", style=style,
                         facts=facts, price=fresh_price)

    rising_closes = _static_recent["rising_closes"]
    higher_lows = _static_recent["higher_lows"]
    volume_confirmed = recent_volume > 0 and prior_volume > 0 and recent_volume >= 0.8 * prior_volume
    facts.update(rising_closes=rising_closes, higher_lows=higher_lows,
                 volume_confirmed=volume_confirmed)
    opening_high = coverage["opening_high"]
    opening_low = coverage["opening_low"]
    # The high/low are from actual broker bars; NOT tick-sample extrema.
    local_trough = _static_recent["local_trough"]
    facts["local_trough"] = local_trough

    breakout_bound = None
    if style == "ENTRY_BREAKOUT":
        raw_pivot = prep.get("breakout_pivot_price") or prep.get("pivot_price")
        pivot = finite(raw_pivot)
        if _raw_breakout_price(raw_pivot) is None or pivot is None or pivot <= 0:
            return _decision("WAIT", "prep_pivot_missing", style=style, facts=facts, price=fresh_price)
        confirmed = last_close >= pivot * 1.0005 and tail[-2]["close"] >= pivot
        if not confirmed or not volume_confirmed:
            return _decision("WAIT", "breakout_not_confirmed", style=style, facts=facts, price=fresh_price)
        breakout_bound = _exact_breakout_chase(pivot, max_chase)
        if breakout_bound is None:
            return _decision("WAIT", "prep_pivot_missing", style=style, facts=facts, price=fresh_price)
        exact_ask = _raw_breakout_price(quote.get("ask"))
        if exact_ask is None:
            return _decision("WAIT", "executable_bid_ask_missing", style=style, facts=facts, price=fresh_price)
        if (ask > pivot * (1 + max_chase) or exact_ask > breakout_bound[1]):
            return _decision("WAIT", "breakout_chase_too_large", style=style, facts=facts, price=fresh_price)
        target = finite(prep.get("timing_target_reference"))
    else:
        # Momentum may use either the pullback-reclaim or separately validated
        # pivot path. No daily PB1 signal is silently converted into day-trade.
        recovered = rising_closes and higher_lows and volume_confirmed
        pullback_depth = (opening_high - local_trough) / opening_high if opening_high else 0
        facts["intraday_pullback_depth"] = round(pullback_depth, 5)
        if not recovered or pullback_depth < 0.005:
            # Distinguish a watched setup from an actual completed-bar
            # confirmation; a falling knife never becomes READY.
            facts["phase"] = "PULLBACK" if pullback_depth >= 0.005 else "WATCH"
            return _decision("WAIT", "reversal_not_confirmed", style=style, facts=facts, price=fresh_price)
        if style == "ENTRY_MOMENTUM":
            facts["momentum_subtype"] = "PULLBACK_RECLAIM"
        facts["phase"] = "CONFIRM"
        target = opening_high

    stop = _static_recent["stop"]
    entry = ask
    if entry <= stop:
        return _decision("WAIT", "stop_geometry_invalid", style=style, facts=facts, price=fresh_price)
    risk = (entry - stop) / entry
    reward = (target - entry) / entry if target is not None else None
    rr = reward / risk if reward is not None and risk > 0 else None
    facts.update(stop_distance_pct=round(risk * 100, 4),
                 reward_distance_pct=round(reward * 100, 4) if reward is not None else None)
    if risk > max_stop_distance:
        return _decision("WAIT", "stop_reference_too_far", style=style, facts=facts, price=fresh_price,
                         stop_reference=stop, target_reference=target, rr=rr)
    if rr is None or rr < min_rr:
        return _decision("WAIT", "unfavorable_reference_reward_risk", style=style, facts=facts,
                         price=fresh_price, stop_reference=stop, target_reference=target, rr=rr)
    # Solve the price ceiling using the FINAL executable limit, not today's
    # ask: (target - limit)/(limit - stop) >= required reference R:R.
    # Also re-evaluate structural distance at the final order limit.
    rr_ceiling = (target + min_rr * stop) / (1.0 + min_rr)
    risk_ceiling = stop / (1.0 - max_stop_distance)
    ceiling = min(ask * (1 + 0.001), rr_ceiling, risk_ceiling)
    # Conservative tick-independent 4dp floor: rounding UP could violate R:R.
    import math as _math
    ceiling = _math.floor(ceiling * 10000.0) / 10000.0
    if breakout_bound is not None:
        # Clamp the original four-decimal RR/stop/spread ceiling to the same
        # PREP pivot chase threshold used by the initial ask check. Quantize
        # downward independently, including an exactly representable cent.
        try:
            with localcontext() as ctx:
                ctx.prec = max(64, breakout_bound[1].adjusted() + 8)
                chase_floor = breakout_bound[1].quantize(Decimal("0.0001"), rounding=ROUND_FLOOR)
            ceiling = min(ceiling, float(chase_floor))
            if Decimal(str(ceiling)) > breakout_bound[1]:
                raise InvalidOperation("breakout cap rounded above exact ceiling")
        except (InvalidOperation, ValueError, ArithmeticError):
            return _decision("WAIT", "entry_ceiling_below_ask", style=style, facts=facts, price=fresh_price,
                             stop_reference=stop, target_reference=target, rr=rr)
    facts["rr_price_ceiling"] = round(rr_ceiling, 6)
    facts["max_risk_price_ceiling"] = round(risk_ceiling, 6)
    if ceiling < ask:
        return _decision("WAIT", "entry_ceiling_below_ask", style=style, facts=facts,
                         price=fresh_price, stop_reference=stop, target_reference=target, rr=rr)
    facts["phase"] = "READY"
    if breakout_bound is not None:
        # Add exact operands only to newly issued READY BREAKOUT signatures.
        # Existing historical evidence/hash readers remain unchanged.
        facts["breakout_pivot_exact"] = str(breakout_bound[0])
        facts["breakout_chase_ceiling_exact"] = str(breakout_bound[1])
    return _decision("READY", "confirmed_rebound_or_breakout_with_price_room",
                     style=style, facts=facts, price=fresh_price,
                     max_entry_price=ceiling,
                     stop_reference=stop, target_reference=target, rr=rr)



def select_us_executable_buy_price(
    *, requested_limit: Any, raw_cap: Any, fresh_ask: Any,
    stop_reference: Any, target_reference: Any, min_rr: Any,
    max_stop_distance: Any,
) -> tuple[float | None, str]:
    """Choose a native-cent limit *below* every signed strategy ceiling.

    This is only a price/geometry calculation, NOT a timing signal or order
    permission. Never round a 4dp cap upward, expand a ceiling, or synthesize
    a missing ask. US overseas stock limit submissions currently use cents;
    adapter/native grid changes require a separately verified venue rule.
    """
    from decimal import Decimal, InvalidOperation, ROUND_FLOOR

    def decimal(value: Any) -> Decimal:
        result = Decimal(str(value))
        if not result.is_finite():
            raise ValueError("non_finite")
        return result

    try:
        requested = decimal(requested_limit)
        cap = decimal(raw_cap)
        ask = decimal(fresh_ask)
        stop = decimal(stop_reference)
        target = decimal(target_reference)
        rr_floor = decimal(min_rr)
        max_risk = decimal(max_stop_distance)
    except (InvalidOperation, ValueError, TypeError):
        return None, "EXECUTABLE_PRICE_EVIDENCE_INVALID"
    if (min(requested, cap, ask, stop, target) <= 0
            or not (0 < max_risk < 1) or rr_floor < 1):
        return None, "EXECUTABLE_PRICE_EVIDENCE_INVALID"
    tick = Decimal("0.01")
    candidate = (min(requested, cap) / tick).to_integral_value(
        rounding=ROUND_FLOOR,
    ) * tick
    if candidate <= 0 or candidate < ask:
        return None, "ASK_ABOVE_EXECUTABLE_LIMIT"
    if not stop < candidate < target:
        return None, "EXECUTABLE_PRICE_GEOMETRY_INVALID"
    risk = (candidate - stop) / candidate
    rr = (target - candidate) / (candidate - stop)
    if risk > max_risk or rr < rr_floor:
        return None, "EXECUTABLE_PRICE_RISK_INVALID"
    return float(candidate), "EXECUTABLE_PRICE_VALID"


def effective_mode(environ: dict | None = None) -> str:
    """Policy approval and practice guard before any BUY permission change."""
    import os
    env = environ if environ is not None else os.environ
    requested = str(env.get("US_ENTRY_OPPORTUNITY_MODE", "SHADOW")).upper()
    if requested == "OFF":
        return "OFF"
    if requested != "ENFORCE":
        return "SHADOW"
    if (str(env.get("KIS_ENV", "practice")).lower() != "practice"
            or str(env.get("US_ENTRY_OPPORTUNITY_APPROVED", "0")) != "1"):
        return "ENFORCE_NOT_APPROVED"
    return "ENFORCE"


def _submission_binding(intent: dict, proof: dict) -> str:
    """Bind age, approval mode, side, symbol, and order identity to the signal.

    A decision's content hash alone cannot prevent a stale timestamp being
    manually refreshed in intent metadata before the native HTTP boundary.
    """
    fields = {
        "signal_sha256": proof.get("evidence_sha256"),
        "mode": proof.get("mode"),
        "decision_epoch": proof.get("decision_epoch"),
        "max_age_sec": proof.get("max_age_sec"),
        "symbol": intent.get("symbol"),
        "side": intent.get("side"),
        "strategy_owner": intent.get("strategy_owner"),
        "position_action": intent.get("position_action"),
        "client_order_key": intent.get("client_order_key"),
        "position_lifecycle_id": intent.get("position_lifecycle_id"),
    }
    # V1 stays readable for historic intents; the router upgrades a VERIFIED
    # producer placeholder to V2 only after the original DB scope is resolved.
    if proof.get("submission_binding_version") == 2:
        fields.update({
            "env": intent.get("env"),
            "broker_account_hash": intent.get("broker_account_hash"),
            "trading_epoch_id": intent.get("trading_epoch_id"),
            "portfolio_epoch_id": intent.get("portfolio_epoch_id"),
            "position_cycle_id": intent.get("position_cycle_id"),
            "submit_attempt_id": intent.get("submit_attempt_id"),
        })
    raw = json.dumps(fields, sort_keys=True, separators=(",", ":"), allow_nan=False)
    return hashlib.sha256(raw.encode()).hexdigest()


def _verify_timing_signal_and_binding(intent: dict, proof: dict) -> bool:
    """Validate ORIGINAL signed signal and its current immutable binding.

    No clock refresh, cap change, or silent resigning of legacy records.
    """
    if proof.get("submission_binding_version") not in (None, 2):
        return False
    try:
        if proof.get("submission_binding_sha256") != _submission_binding(intent, proof):
            return False
        signed = {k: v for k, v in proof.items()
                  if k not in {"mode", "decision_epoch", "max_age_sec",
                               "evidence_sha256", "submission_binding_sha256",
                               "submission_binding_version"}}
        digest = hashlib.sha256(json.dumps(
            signed, sort_keys=True, separators=(",", ":"), allow_nan=False,
        ).encode()).hexdigest()
        age = finite(proof.get("max_age_sec"))
        epoch = finite(proof.get("decision_epoch"))
        return (digest == proof.get("evidence_sha256")
                and age is not None and 0 < age <= MAX_BUY_SIGNAL_AGE_SEC
                and epoch is not None)
    except (ValueError, TypeError, OverflowError):
        return False


def finalize_verified_buy_scope_binding(
    intent: dict, *, original: dict, placeholder: str,
) -> None:
    """Upgrade ONLY an authentic PB1 placeholder to final scoped V2 proof.

    Called before the first intent/Claim/journal persistence. A V2 binding
    includes the broker account hash, both epochs, cycle, key and attempt id.
    """
    original_meta = original.get("meta") if isinstance(original.get("meta"), dict) else {}
    proof = original_meta.get("us_entry_opportunity_v1")
    if not isinstance(proof, dict) or not _verify_timing_signal_and_binding(original, proof):
        raise ValueError("US_ENTRY_TIMING_ORIGINAL_PROOF_UNVERIFIED")
    if (proof.get("submission_binding_version") is not None
            or original.get("position_lifecycle_id") != placeholder
            or str(intent.get("position_lifecycle_id") or "") == placeholder):
        raise ValueError("US_ENTRY_TIMING_SCOPE_TRANSITION_FORBIDDEN")
    for field in ("symbol", "side", "strategy_owner", "position_action",
                  "client_order_key", "submit_attempt_id", "trade_date"):
        if original.get(field) != intent.get(field):
            raise ValueError("US_ENTRY_TIMING_ORIGINAL_IDENTITY_CHANGED")
    if not all(str(intent.get(field) or "").strip() for field in (
        "env", "broker_account_hash", "trading_epoch_id", "portfolio_epoch_id",
        "position_cycle_id", "client_order_key", "submit_attempt_id",
    )):
        raise ValueError("US_ENTRY_TIMING_FINAL_SCOPE_MISSING")
    if intent.get("position_lifecycle_id") != intent.get("position_cycle_id"):
        raise ValueError("US_ENTRY_TIMING_FINAL_CYCLE_CONFLICT")
    updated = dict(proof)
    updated["submission_binding_version"] = 2
    updated["submission_binding_sha256"] = _submission_binding(intent, updated)
    if not _verify_timing_signal_and_binding(intent, updated):
        raise ValueError("US_ENTRY_TIMING_FINAL_BINDING_INVALID")
    intent["meta"]["us_entry_opportunity_v1"] = updated


def attach_opportunity_proof(intent: dict, decision: dict, *, mode: str,
                             decision_epoch: float) -> None:
    """Freeze both original decision and submission-bound timing identity."""
    if not isinstance(intent.get("meta"), dict):
        intent["meta"] = {}
    proof = {
        **decision, "mode": mode, "decision_epoch": float(decision_epoch),
        "max_age_sec": MAX_BUY_SIGNAL_AGE_SEC,
    }
    proof["submission_binding_sha256"] = _submission_binding(intent, proof)
    intent["meta"]["us_entry_opportunity_v1"] = proof


def pre_submit_timing_check(intent: dict, *, now_epoch: float, fresh_ws_quote: dict | None,
                            max_quote_age: float = 5.0) -> tuple[bool, str]:
    """Pure BUY-only native HTTP-boundary check; no broker I/O here.

    Caller gets a fresh WS snapshot via bounded read-only collector IPC.
    The full entry/risk router remains authoritative for order permission.
    """
    if (str(intent.get("side") or "").upper() != "BUY"
            or str(intent.get("symbol") or "").strip().upper() == "TQQQ"
            or str(intent.get("position_action") or "") != "NEW_POSITION_BUY"
            or str(intent.get("strategy_owner") or "US_STANDARD").upper() != "US_STANDARD"):
        return True, "NOT_APPLICABLE"
    meta = intent.get("meta") if isinstance(intent.get("meta"), dict) else {}
    proof = meta.get("us_entry_opportunity_v1")
    if not isinstance(proof, dict) or proof.get("mode") != "ENFORCE":
        return False, "TIMING_PROOF_MISSING"
    if not _verify_timing_signal_and_binding(intent, proof):
        # Distinguish an intact order-identity binding with a tampered/invalid
        # signal payload from an altered order-identity binding. Both fail
        # closed; retain the established reason-code contract for diagnostics.
        try:
            if proof.get("submission_binding_sha256") == _submission_binding(intent, proof):
                return False, "TIMING_PROOF_INVALID"
        except (ValueError, TypeError, OverflowError):
            pass
        return False, "TIMING_BINDING_INVALID"
    if proof.get("state") != "READY":
        return False, "TIMING_PROOF_INVALID"
    observed = finite(proof.get("decision_epoch"))
    proof_age_limit = finite(proof.get("max_age_sec"))
    # Keep older signed 120s decisions at their original lifetime. Never let
    # an unsigned/overlong TTL become broker permission after deployment.
    if proof_age_limit is None or not (0 < proof_age_limit <= MAX_BUY_SIGNAL_AGE_SEC):
        return False, "TIMING_PROOF_INVALID"
    if observed is None or not (0 <= now_epoch - observed <= proof_age_limit):
        return False, "TIMING_SIGNAL_EXPIRED"
    cap = finite(proof.get("max_entry_price"))
    price = finite(intent.get("limit_price"))
    if cap is None or cap <= 0 or price is None or price <= 0 or price > cap + 1e-6:
        return False, "TIMING_PRICE_CAP_VIOLATED"
    # A signed intent must already contain the exact broker-executable price.
    # No HALF_UP or hidden broker conversion after the timing/size binding.
    breakout_bound = None
    if proof.get("entry_family") == "ENTRY_BREAKOUT":
        # Older signed BREAKOUT proofs are still valid historical evidence,
        # but they never signed a pivot/chase ceiling. Do not reconstruct or
        # re-sign an existing pending order; require a freshly evaluated proof.
        facts = proof.get("facts")
        thresholds = facts.get("thresholds") if type(facts) is dict else None
        pivot_text = facts.get("breakout_pivot_exact") if type(facts) is dict else None
        chase_text = facts.get("breakout_chase_ceiling_exact") if type(facts) is dict else None
        if (type(thresholds) is not dict or type(pivot_text) is not str
                or type(chase_text) is not str or len(chase_text) > 768):
            return False, "TIMING_PROOF_INVALID"
        bound = _exact_breakout_chase(pivot_text, thresholds.get("max_chase"))
        if bound is None or pivot_text != str(bound[0]) or chase_text != str(bound[1]):
            return False, "TIMING_PROOF_INVALID"
        breakout_bound = bound[1]
        exact_cap = _raw_breakout_price(proof.get("max_entry_price"))
        submitted_price = _raw_breakout_price(intent.get("limit_price"))
        if (exact_cap is None or submitted_price is None or exact_cap > breakout_bound
                or submitted_price > breakout_bound or submitted_price > exact_cap):
            return False, "TIMING_PRICE_CAP_VIOLATED"
        try:
            if submitted_price != submitted_price.quantize(Decimal("0.01")):
                return False, "TIMING_PRICE_CAP_VIOLATED"
        except ArithmeticError:
            return False, "TIMING_PRICE_CAP_VIOLATED"
    else:
        # Exact original non-BREAKOUT price and cent behavior.
        submitted_price = Decimal(str(price))
        if (submitted_price != submitted_price.quantize(Decimal("0.01"))
                or submitted_price > Decimal(str(cap))):
            return False, "TIMING_PRICE_CAP_VIOLATED"
    if not isinstance(fresh_ws_quote, dict):
        return False, "TIMING_WS_QUOTE_MISSING"
    received = finite(fresh_ws_quote.get("received_at"))
    last = finite(fresh_ws_quote.get("last"))
    ask = finite(fresh_ws_quote.get("ask"))
    bid = finite(fresh_ws_quote.get("bid"))
    if (received is None or last is None or ask is None or bid is None or
            received > now_epoch + 1 or now_epoch - received > max_quote_age or
            last <= 0 or ask < bid or bid <= 0):
        return False, "TIMING_WS_QUOTE_STALE"
    if breakout_bound is not None:
        exact_ask = _raw_breakout_price(fresh_ws_quote.get("ask"))
        if exact_ask is None:
            return False, "TIMING_WS_QUOTE_STALE"
        if exact_ask > breakout_bound or exact_ask > exact_cap or exact_ask > submitted_price:
            return False, "TIMING_BROKER_PRICE_MOVED"
    if (ask > cap + 1e-6 or ask > price + 1e-9
            or (ask - bid) / ((ask + bid) / 2) > 0.003):
        return False, "TIMING_BROKER_PRICE_MOVED"
    decision_price = finite(proof.get("decision_price"))
    stop_ref = finite(proof.get("structural_stop_reference"))
    if (decision_price is None or decision_price <= 0
            or abs(last / decision_price - 1.0) > 0.004
            or (stop_ref is not None and last <= stop_ref)):
        # A new sharp downswing invalidates a previously valid rebound,
        # even when the ask still fits the old maximum entry price.
        return False, "TIMING_REBOUND_INVALIDATED"
    return True, "TIMING_FRESH_PRICE_CONFIRMED"
