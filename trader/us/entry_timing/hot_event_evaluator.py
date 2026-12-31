"""Bounded HOT/WARM price opportunity evaluation: no broker routing or authority."""
from __future__ import annotations
from datetime import datetime, timedelta
import hashlib
import json
import logging
import math
import os

LOG = logging.getLogger(__name__)


def _execution_hot_pairs(payload):
    """Only strategy-owned execution HOT/WARM members can produce nonauthorizing hints."""
    inputs = payload["hot_event_inputs"]
    if not isinstance(inputs, dict):
        raise ValueError("invalid HOT inputs")
    symbols, hot = set(), set()
    for lane, cap in (("hot", 4), ("warm", 4), ("cold", 30)):
        entries = payload[lane]
        if not isinstance(entries, list) or len(entries) > cap:
            raise ValueError("invalid execution lane")
        for item in entries:
            symbol, exchange = item["symbol"], item["exchange"]
            if (not isinstance(symbol, str) or not symbol or symbol in symbols
                    or exchange not in {"NASDAQ", "NYSE", "AMEX"}):
                raise ValueError("invalid execution symbol")
            symbols.add(symbol)
            if lane in {"hot", "warm"} and symbol != "TQQQ" and isinstance(inputs.get(symbol), dict):
                hot.add((symbol, exchange))
    if len(symbols) > 30:
        raise ValueError("execution shortlist exceeds Final30")
    return hot


class CollectionRankState:
    """Thread-safe, advisory collection promotion; never edits execution manifests.

    Only a verified price-specific WAIT incumbent can yield one collection
    slot to a WARM challenger with two distinct fresh READY observations.
    Missing/stale data is never a reason to demote the incumbent.
    """
    def __init__(self):
        from threading import Lock
        self._lock=Lock()
        self._generation=None
        self._signature=None
        self._previous={}
        self._swap=None
        self._expires=0.0

    @staticmethod
    def _key(lanes):
        return tuple(tuple(lanes.get(tier,())) for tier in ("HOT","WARM","COLD"))

    def update(self, lanes, generation, observations, now_epoch):
        with self._lock:
            key=self._key(lanes)
            if self._generation!=generation or self._signature!=key:
                self._previous={}
                self._swap=None
            self._generation,self._signature=generation,key
            current={}
            for pair,obs in observations.items():
                if not isinstance(obs,dict):
                    continue
                try:
                    received=float(obs["received"])
                    if (not 0<=now_epoch-received<=5 or not obs.get("receipt_id")
                            or obs["state"] not in {"READY","PRICE_WAIT"}):
                        continue
                    current[pair]=obs
                except (ValueError,TypeError,KeyError):
                    continue
            warm=[p for p in lanes.get("WARM",()) if current.get(p,{}).get("state")=="READY"]
            weak=[p for p in reversed(lanes.get("HOT",())) if current.get(p,{}).get("state")=="PRICE_WAIT"]
            chosen=None
            if weak:
                for candidate in warm:
                    prior=self._previous.get(candidate,{})
                    obs=current[candidate]
                    if (prior.get("state")=="READY" and prior.get("receipt_id")!=obs["receipt_id"]
                            and 0 < obs["received"]-prior.get("received",float("inf")) <= 15):
                        chosen=(weak[0],candidate)
                        break
                    if (self._swap==(weak[0],candidate) and now_epoch<=self._expires):
                        chosen=self._swap
                        break
            self._previous=current
            self._swap=chosen
            self._expires=min((current[p]["received"]+5 for p in chosen),default=0.0) if chosen else 0.0
            return chosen

    def apply(self, lanes, generation, now_epoch):
        with self._lock:
            if (not self._swap or generation!=self._generation
                    or self._key(lanes)!=self._signature or now_epoch>self._expires):
                return lanes
            incumbent,challenger=self._swap
            result={tier:list(lanes[tier]) for tier in ("HOT","WARM","COLD")}
            i=result["HOT"].index(incumbent)
            j=result["WARM"].index(challenger)
            result["HOT"][i],result["WARM"][j]=challenger,incumbent
            return result


def collection_manifest(*,env,scope,trade_date,now_epoch,base="runtime/private"):
    """Read the existing canonical identity; do not renew or authorize it."""
    from trader.us.entry_timing.opening_observer import priority_manifest_path
    try:
        path=priority_manifest_path(env=env,scope=scope,trade_date=trade_date,base=base)
        if path.stat().st_size>65536:
            return None
        p=json.loads(path.read_text(encoding="utf-8"))
        created,expires=float(p["created_epoch"]),float(p["expires_epoch"])
        if (env!="practice" or not scope or p.get("schema")!="US_PREMINUTE_PRIORITY_V1"
                or p.get("env")!=env or p.get("owner")!="US_STANDARD" or p.get("trade_date")!=trade_date
                or p.get("is_order_authorization") is not False
                or p.get("scope_sha256")!=hashlib.sha256((env+":"+scope).encode()).hexdigest()
                or not isinstance(p.get("generation"),str) or not p["generation"]
                or not all(map(math.isfinite,(created,expires,now_epoch)))
                or not created<=now_epoch<=expires<=created+180.00001):
            return None
        _execution_hot_pairs(p)
        return p
    except (OSError,ValueError,TypeError,KeyError,AttributeError,OverflowError):
        return None


def refresh_collection_rank(db, *, rank, lanes, env, scope, trade_date, now_et,
                            quote_many, base="runtime/private", live_clock=None, monotonic_clock=None):
    """One bounded collector IPC batch, pure strategy evaluation, no order output."""
    from trader.us.entry_timing.opening_observer import load_bars
    from trader.us.entry_timing.opportunity import evaluate_price_opportunity,effective_mode
    import time
    from trader.us.market_calendar import is_us_trading_day, regular_close_time_for_date
    from zoneinfo import ZoneInfo
    now=now_et.astimezone(ZoneInfo("America/New_York")) if now_et.tzinfo else None
    if (now is None or now.date().isoformat()!=trade_date or not is_us_trading_day(now.date())
            or (now.hour,now.minute)<(10,0) or now.time()>=regular_close_time_for_date(now.date())
            or effective_mode()!="ENFORCE"):
        return None
    p=collection_manifest(env=env,scope=scope,trade_date=trade_date,now_epoch=now.timestamp(),base=base)
    if not p:
        return None
    allowed={(x["symbol"],x["exchange"]) for lane in ("hot","warm") for x in p[lane]}
    pairs=[pair for pair in lanes["HOT"]+lanes["WARM"]
           if pair in allowed and pair[0]!="TQQQ" and isinstance(p["hot_event_inputs"].get(pair[0]),dict)]
    if not pairs or len(pairs)>12:
        return None
    monotonic_clock = monotonic_clock or time.monotonic
    deadline=monotonic_clock()+.8
    quotes=quote_many(pairs) or {}
    if monotonic_clock()>=deadline:
        return None
    observations={}
    price_wait={"spread_exceeds_limit","live_price_far_from_completed_bar",
                "breakout_chase_too_large","reversal_not_confirmed","breakout_not_confirmed",
                "stop_geometry_invalid","stop_reference_too_far",
                "unfavorable_reference_reward_risk","entry_ceiling_below_ask"}
    for symbol,exchange in pairs:
        if monotonic_clock()>=deadline:
            break
        at=live_clock() if live_clock else now
        try:
            q=quotes.get((symbol,exchange)) or {}
            received=float(q["received_at"])
            bid,ask,last=(float(q[k]) for k in ("bid","ask","last"))
            if (q.get("source")!="KIS_WEBSOCKET_COLLECTOR" or not q.get("collector_generation")
                    or q.get("stale") or q.get("suspect") or not all(map(math.isfinite,(received,bid,ask,last)))
                    or not 0<=at.timestamp()-received<=5 or not 0<bid<=ask or last<=0):
                continue
            c=p["hot_event_inputs"][symbol]
            bars=load_bars(db,trade_date=trade_date,symbol=symbol,owner="US_STANDARD")
            # A slow native-bar read must not start an evaluation after the budget.
            if monotonic_clock()>=deadline:
                break
            decision=evaluate_price_opportunity(
                style=c["family"],trade_date=trade_date,now_et=at,
                verified_bars=bars,
                quote={"source":q["source"],"last":last,"bid":bid,"ask":ask,"age_sec":at.timestamp()-received},
                prep=c["prep"],feature_scope=(scope,symbol,exchange,"US_STANDARD"),
                min_rr=float(os.getenv("US_OPPORTUNITY_MIN_REFERENCE_RR","1.5")),
                max_stop_distance=float(os.getenv("US_OPPORTUNITY_MAX_STOP_DISTANCE","0.025")))
            # Keep already completed observations, never use a late result to promote.
            if monotonic_clock()>=deadline:
                break
            state="READY" if decision["state"]=="READY" else "PRICE_WAIT" if decision.get("reason") in price_wait else None
            if state:
                observations[(symbol,exchange)]={"state":state,"received":received,
                        "receipt_id":(q["collector_generation"],received)}
        except (ValueError,TypeError,KeyError,AttributeError,OSError,OverflowError):
            continue
    at=live_clock() if live_clock else now
    if at.date()!=now.date() or at.time()>=regular_close_time_for_date(now.date()):
        return None
    current=collection_manifest(env=env,scope=scope,trade_date=trade_date,now_epoch=at.timestamp(),base=base)
    if not current or current["generation"]!=p["generation"]:
        return None
    return rank.update(lanes,p["generation"],observations,at.timestamp())


def poll_hot_events(db, *, env, scope, trade_date, hot_pairs, now_et,
                    quote_reader, seen, base="runtime/private", live_clock=None):
    from trader.us.entry_timing.opening_observer import priority_manifest_path, load_bars
    from trader.us.entry_timing.opportunity import evaluate_price_opportunity, effective_mode
    from trader.us.market_calendar import regular_close_time_for_date, is_us_trading_day
    from datetime import date
    from zoneinfo import ZoneInfo
    ny=ZoneInfo("America/New_York")
    if env != "practice" or not scope or len(hot_pairs)>8 or now_et.tzinfo is None:
        return []
    now_et=now_et.astimezone(ny)
    day=date.fromisoformat(trade_date)
    if (now_et.date()!=day or not is_us_trading_day(day)
            or (now_et.hour,now_et.minute)<(10,0)
            or now_et.time()>=regular_close_time_for_date(day)
            or effective_mode()!="ENFORCE"):
        return []
    path=priority_manifest_path(env=env,scope=scope,trade_date=trade_date,base=base)
    try:
        if path.stat().st_size>65536:
            return []
        payload=json.loads(path.read_text(encoding="utf-8"))
        created,expires=float(payload["created_epoch"]),float(payload["expires_epoch"])
        if (payload.get("schema")!="US_PREMINUTE_PRIORITY_V1"
                or payload.get("env")!=env or payload.get("owner")!="US_STANDARD"
                or payload.get("trade_date")!=trade_date
                or payload.get("is_order_authorization") is not False
                or payload.get("scope_sha256")!=hashlib.sha256((env+":"+scope).encode()).hexdigest()
                or not (math.isfinite(created) and math.isfinite(expires))
                or not created<=now_et.timestamp()<=expires<=created+180.00001):
            return []
        inputs=payload["hot_event_inputs"]
        generation=payload["generation"]
        if not isinstance(generation,str) or not generation:
            return []
        listed=_execution_hot_pairs(payload)
    except (OSError,ValueError,TypeError,KeyError,AttributeError):
        return []
    eligible={pair for pair in hot_pairs if pair in listed and pair[0]!="TQQQ"}
    for key in list(seen):
        if key not in eligible:
            seen.pop(key,None)
    results=[]
    def revoke_hint(symbol, exchange, at):
        # Invalid native evidence must not leave a previously READY hint live.
        # Never delete a newer observation or a different manifest generation.
        db.execute("""DELETE FROM hot_retry_events WHERE trade_date=? AND symbol=?
            AND exchange=? AND manifest_generation=? AND observed_epoch<=?""",
            (trade_date,symbol,exchange,generation,at.timestamp()))
        db.commit()
        seen.pop((symbol,exchange),None)
    for symbol,exchange in sorted(eligible):
        candidate=inputs.get(symbol)
        if not isinstance(candidate,dict):
            continue
        at=now_et
        try:
            q=quote_reader(symbol,exchange) or {}
            at=live_clock().astimezone(ny) if live_clock else now_et
            if at.date()!=day or at.time()>=regular_close_time_for_date(day) or at.timestamp()>expires:
                break
            received=float(q["received_at"])
            age=at.timestamp()-received
            bid,ask,last=(float(q[k]) for k in ("bid","ask","last"))
            if (q.get("source")!="KIS_WEBSOCKET_COLLECTOR"
                    or not q.get("collector_generation") or not all(map(math.isfinite,(received,bid,ask,last)))
                    or not 0<=age<=5 or not 0<bid<=ask or last<=0
                    or q.get("stale") or q.get("suspect")):
                revoke_hint(symbol,exchange,at)
                continue
            bars=load_bars(db,trade_date=trade_date,symbol=symbol,owner="US_STANDARD")
            min_rr=float(os.getenv("US_OPPORTUNITY_MIN_REFERENCE_RR","1.5"))
            max_stop=float(os.getenv("US_OPPORTUNITY_MAX_STOP_DISTANCE","0.025"))
            signature=hashlib.sha256(json.dumps(
                [generation,candidate,bars,bid,ask,last,received,q["collector_generation"],min_rr,max_stop],
                sort_keys=True,separators=(",",":"),allow_nan=False).encode()).hexdigest()
            key=(symbol,exchange)
            if seen.get(key)==signature:
                continue
            decision=evaluate_price_opportunity(
                style=candidate["family"],trade_date=trade_date,now_et=at,
                verified_bars=bars,quote={"source":q["source"],"last":last,
                                          "bid":bid,"ask":ask,"age_sec":age},
                prep=candidate["prep"],feature_scope=(scope,symbol,exchange,"US_STANDARD"),
                min_rr=min_rr,max_stop_distance=max_stop,
            )
            finished = live_clock().astimezone(ny) if live_clock else at
            quote_latency = finished.timestamp() - received
            latest_bar = decision.get("facts", {}).get("last_completed_bar")
            close_latency = None
            if latest_bar:
                bar_open = datetime.fromisoformat(latest_bar)
                if bar_open.tzinfo is not None:
                    close_latency = (finished - (bar_open + timedelta(minutes=1))).total_seconds()
            LOG.info(
                "[US_HOT_EVENT][LATENCY] symbol=%s generation=%s state=%s "
                "received_to_evaluated_sec=%.3f bar_close_to_evaluated_sec=%s",
                symbol, generation, decision["state"], quote_latency, close_latency,
            )
            if (finished < at or finished.date() != day or finished.time() >= regular_close_time_for_date(day)
                    or finished.timestamp() > expires or not 0 <= quote_latency <= 5):
                revoke_hint(symbol, exchange, finished)
                continue
            at = finished
            # A local latest-state hint, not an order, does not carry a price
            # or executable decision. The canonical engine must independently
            # recalculate the strategy, size, risk and router permissions.
            db.execute("""INSERT INTO hot_retry_events
                (trade_date,symbol,exchange,manifest_generation,event_id,observed_epoch,quote_received_epoch,state)
                VALUES (?,?,?,?,?,?,?,?)
                ON CONFLICT(trade_date,symbol,exchange) DO UPDATE SET
                    manifest_generation=excluded.manifest_generation,event_id=excluded.event_id,
                    observed_epoch=excluded.observed_epoch,quote_received_epoch=excluded.quote_received_epoch,
                    state=excluded.state
                WHERE excluded.observed_epoch>=hot_retry_events.observed_epoch
                """,(trade_date,symbol,exchange,generation,signature,at.timestamp(),received,decision["state"]))
            db.commit()
            seen[key]=signature
            event={"symbol":symbol,"exchange":exchange,"observed_at_epoch":at.timestamp(),
                   "quote_received_epoch":received,"decision":decision,"is_order_authorization":False}
            results.append(event)
            LOG.info("[US_HOT_EVENT][EVALUATED] symbol=%s state=%s reason=%s quote_age_sec=%.3f latest_completed=%s action=NO_ORDER",
                     symbol,decision["state"],decision["reason"],age,
                     decision.get("facts",{}).get("last_completed_bar"))
        except (ValueError,TypeError,KeyError,AttributeError,OSError):
            revoke_hint(symbol,exchange,at)
            continue
    return results


def read_hot_retry_hints(*, env, scope, trade_date, generation, waiting,
                         now_epoch, base="runtime/private"):
    """Bounded read-only hints for a currently eligible, previously WAIT symbol."""
    import sqlite3
    from contextlib import closing
    from trader.us.entry_timing.opening_observer import store_path, priority_manifest_path
    if env!="practice" or not scope or not generation or not waiting or len(waiting)>30:
        return set()

    def eligible_pairs():
        # The canonical publisher may replace the shortlist while a Tick is
        # running. Do not consume orphaned hints from an old generation even
        # if their individual quote timestamp is still within five seconds.
        manifest=priority_manifest_path(env=env,scope=scope,trade_date=trade_date,base=base)
        if manifest.stat().st_size>65536:
            return set()
        payload=json.loads(manifest.read_text(encoding="utf-8"))
        created,expires=float(payload["created_epoch"]),float(payload["expires_epoch"])
        if (payload.get("schema")!="US_PREMINUTE_PRIORITY_V1"
                or payload.get("env")!=env or payload.get("owner")!="US_STANDARD"
                or payload.get("trade_date")!=trade_date
                or payload.get("is_order_authorization") is not False
                or payload.get("scope_sha256")!=hashlib.sha256((env+":"+scope).encode()).hexdigest()
                or payload.get("generation")!=generation
                or not all(map(math.isfinite,(created,expires,now_epoch)))
                or not created<=now_epoch<=expires<=created+180.00001):
            return set()
        inputs=payload["hot_event_inputs"]
        if not isinstance(inputs,dict):
            return set()
        return _execution_hot_pairs(payload) & set(waiting)

    try:
        path=store_path(env=env,account_scope=scope,trade_date=trade_date,base=base)
        if not path.is_file():
            return set()
        pairs=sorted(eligible_pairs())
        if not pairs:
            return set()
        # Apply eligibility before LIMIT, otherwise newer unrelated hints can
        # starve a canonical WAIT candidate. The input is bounded to Final30.
        pair_filter=" OR ".join("(symbol=? AND exchange=?)" for _ in pairs)
        params=[part for pair in pairs for part in pair]
        with closing(sqlite3.connect("file:"+str(path.resolve())+"?mode=ro",uri=True,timeout=.025)) as db:
            rows=db.execute("""SELECT symbol,exchange,observed_epoch,quote_received_epoch,event_id
                FROM hot_retry_events WHERE trade_date=? AND manifest_generation=? AND state='READY'
                AND observed_epoch BETWEEN ? AND ? AND quote_received_epoch BETWEEN ? AND ?
                AND observed_epoch>=quote_received_epoch AND observed_epoch-quote_received_epoch<=5
                AND length(event_id)>0 AND ("""+pair_filter+""")
                ORDER BY observed_epoch DESC,symbol,exchange LIMIT 8""",
                (trade_date,generation,now_epoch-5,now_epoch,now_epoch-5,now_epoch,*params)).fetchall()
        still_eligible=eligible_pairs()
        return {(symbol,exchange) for symbol,exchange,at,received,event_id in rows
                if (symbol,exchange) in still_eligible
                and event_id and 0<=now_epoch-at<=5 and 0<=at-received<=5
                and 0<=now_epoch-received<=5}
    except (OSError,ValueError,TypeError,KeyError,AttributeError,OverflowError,sqlite3.Error):
        return set()


def candidate_pair(candidate):
    from trader.us.symbols import normalize_us_exchange
    try:
        return (str(candidate[1]).strip().upper(),normalize_us_exchange(candidate[2]))
    except (ValueError,TypeError,IndexError):
        return None


def iter_candidates_with_hot_retries(candidates, *, waiting, ready_reader):
    """Re-evaluate only a previously WAIT eligible candidate, once per tick.

    Normal ranking and rank_final30 never change; no new symbols are injected.
    No sleeps and no second engine or submitter. Existing per-tick cash,
    candidate caps, cancellation and canonical order gates still apply.
    """
    ranked=list(enumerate(candidates))
    retried=set()
    def ready_retries():
        if not waiting or len(retried)>=4:
            return []
        hints=ready_reader(set(waiting)-retried)
        selected=[]
        for rank,candidate in ranked:
            key=candidate_pair(candidate)
            if key in hints and key in waiting and key not in retried:
                retried.add(key)
                waiting.discard(key)
                selected.append((rank,candidate))
                if len(retried)>=4:
                    break
        return selected
    for rank,candidate in ranked:
        yield from ready_retries()
        yield rank,candidate
    yield from ready_retries()



def make_locked_minute_slot_poll(*, env, scope, trade_date,
                                 not_before_monotonic=0,
                                 base="runtime/private", clock=None,
                                 monotonic=None, consumed=None):
    """Read-only, one-shot-per-completed-native-minute canonical BUY wakeup.

    No BUY decision or broker action happens in this poll. A trusted PREP lock,
    a completed KIS native minute and the same session/account/epoch are
    necessary. A minute remains IN_FLIGHT until canonical Tick acknowledgment. The existing serial session child
    will re-evaluate strategy, cash, risk, reservation, price and broker gates.
    """
    import sqlite3
    import time
    from contextlib import closing
    from datetime import datetime, timedelta
    from trader.us.market_calendar import now_ny, is_us_regular_market_open
    from trader.us.entry_timing.opening_observer import (
        locked_prep_entry_pairs, priority_manifest_path, store_path, open_store,
    )
    from trader.us.entry_timing.opportunity import effective_mode
    if env != "practice" or not scope or not trade_date:
        return None
    if consumed is None:
        consumed = {}
    elif not isinstance(consumed, dict):
        return None
    epoch_clock = clock or time.time
    mono = monotonic or time.monotonic

    def poll():
        if mono() < not_before_monotonic or effective_mode() != "ENFORCE":
            return None
        at = now_ny()
        if (at.tzinfo is None or at.date().isoformat() != trade_date
                or (at.hour, at.minute) < (10, 0)
                or not is_us_regular_market_open(at)):
            return None
        now_epoch = epoch_clock()
        try:
            frozen = locked_prep_entry_pairs(
                env=env, scope=scope, trade_date=trade_date,
                base=base, now_epoch=now_epoch)
            if not frozen or len(frozen) > 8:
                return None
            # A completed KIS native minute is itself a read-only evaluation
            # wakeup. It must NOT depend on a previous 5-second WS READY hint,
            # nor on a transient V1 manifest created by a 3-minute Tick.
            # The strict PREP V2 lock is day-long and immutable.
            manifest_path = priority_manifest_path(
                env=env, scope=scope, trade_date=trade_date,
                base=base,
            ).with_suffix(".prep.json")
            if manifest_path.stat().st_size > 65536:
                return None
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
            if (manifest.get("schema") != "US_PREP_COLLECTION_PRIORITY_V2"
                    or not isinstance(manifest.get("generation"), str)
                    or not manifest["generation"]
                    or manifest.get("is_order_authorization") is not False):
                return None
            expected = {
                (row["symbol"], row["exchange"])
                for tier in ("hot", "warm") for row in manifest[tier]
            }
            if expected != frozen:
                return None
            path = store_path(env=env, account_scope=scope,
                              trade_date=trade_date, base=base)
            if not path.is_file():
                return None
            fresh_pairs = []
            # Native bars and dispatch bookkeeping share one WAL store.
            # A distinct order/claim ledger remains the ONLY order authority.
            with closing(open_store(path)) as db:
                for symbol, exchange in sorted(frozen):
                    row = db.execute("""
                        SELECT b.minute_et FROM verified_bars b
                        WHERE b.trade_date=? AND b.symbol=? AND b.owner='US_STANDARD'
                          AND b.source='KIS_OVERSEAS_1M'
                          AND NOT EXISTS (
                             SELECT 1 FROM bar_conflicts c
                             WHERE c.trade_date=b.trade_date AND c.symbol=b.symbol
                               AND c.owner=b.owner AND c.minute_et=b.minute_et
                               AND c.source=b.source AND c.status='UNRESOLVED')
                        ORDER BY b.minute_et DESC LIMIT 1
                    """, (trade_date, symbol)).fetchone()
                    if not row:
                        continue
                    minute_et = datetime.fromisoformat(row[0])
                    prior = consumed.get((symbol, exchange))
                    if (minute_et.tzinfo is None or minute_et.date() != at.date()
                            or not timedelta(0) <= at - (minute_et + timedelta(minutes=1))
                            <= timedelta(seconds=180)
                            or (isinstance(prior, dict)
                                and prior.get("minute") == row[0])
                            or prior == row[0]):
                        continue
                    fresh_pairs.append((symbol, exchange, row[0]))
                # Durable idempotence: a crash leaves IN_FLIGHT uncertain,
                # but that exact bar will NOT be retried on restart.
                reserved = []
                with db:
                    for symbol, exchange, minute in fresh_pairs:
                        created = db.execute("""
                            INSERT OR IGNORE INTO minute_analysis_ledger
                            (trade_date,generation,symbol,exchange,minute_et,state,dispatched_at_utc)
                            VALUES (?,?,?,?,?,'IN_FLIGHT',?)
                        """, (trade_date, manifest["generation"], symbol, exchange,
                              minute, datetime.now(__import__("datetime").timezone.utc).isoformat()))
                        if created.rowcount == 1:
                            reserved.append((symbol, exchange, minute))
            fresh_pairs = reserved
            if not fresh_pairs:
                return None
            # State tracks the most recently focused minute per member only.
            # An old UNKNOWN bars order replay, but NOT the next minute's
            # independent strategy analysis. Canonical DB/Claim fences still
            # decide if a further broker submit is legal.
            for symbol, exchange, minute in fresh_pairs:
                consumed[(symbol, exchange)] = {"minute": minute, "state": "IN_FLIGHT"}
            LOG.info("[US_1M][MINUTE_EVALUATION] count=%d generation=%s "
                     "action=SERIAL_CANONICAL_RECHECK",
                     len(fresh_pairs), manifest["generation"])
            return {"kind": "minute_slot", "generation": manifest["generation"],
                    "pairs": [[symbol, exchange, minute]
                              for symbol, exchange, minute in fresh_pairs]}
        except (OSError, ValueError, TypeError, KeyError, AttributeError,
                OverflowError, sqlite3.Error) as exc:
            LOG.debug("[US_1M][MINUTE_POLL_WAIT] error_type=%s", type(exc).__name__)
            return None
    return poll





def minute_guard_skip_proof(focus, *, trade_date, session_run_id, tick_id,
                            session_generation, reason, entry_guard_taken,
                            entry_engine_called, ordinary_route_count):
    """Attest an actual ordinary-BUY pre-evaluation branch, not order safety.

    This proof can close only an analysis reservation; it grants no route,
    replay, or broker claim authority. A protective SELL is independent.
    """
    if (entry_guard_taken is not True or entry_engine_called is not False
            or ordinary_route_count != 0
            or reason != "PROTECTION_COVERAGE_UNVERIFIED"
            or not isinstance(focus, dict) or focus.get("kind") != "minute_slot"
            or not all(isinstance(x, str) and x for x in
                       (trade_date, session_run_id, tick_id, focus.get("generation")))
            or type(session_generation) is not int or session_generation < 1):
        return None
    pairs = focus.get("pairs")
    if (not isinstance(pairs, list) or not pairs
            or any(not isinstance(p, list) or len(p) != 3
                   or not all(isinstance(x, str) and x for x in p) for p in pairs)
            or len({tuple(p) for p in pairs}) != len(pairs)):
        return None
    return {"schema": "US_MINUTE_ENTRY_GUARD_SKIP_V1",
            "trade_date": trade_date, "generation": focus["generation"],
            "session_run_id": session_run_id, "tick_id": tick_id,
            "session_generation": session_generation, "reason": reason,
            "pairs": [list(p) for p in pairs]}


def _verified_guard_skip(focus, child_result, *, trade_date, session_run_id,
                         tick_id, session_generation):
    if not isinstance(child_result, dict):
        return None
    proof = child_result.get("minute_focus_guard_skip_proof")
    expected = minute_guard_skip_proof(
        focus, trade_date=trade_date, session_run_id=session_run_id, tick_id=tick_id,
        session_generation=session_generation, reason="PROTECTION_COVERAGE_UNVERIFIED",
        entry_guard_taken=True, entry_engine_called=False, ordinary_route_count=0)
    # Explicit producer evidence is mandatory. Empty order summaries alone
    # cannot prove a skip. Unexpected BUY or unknown-side result stays fenced.
    orders = child_result.get("orders")
    def known_sell(order):
        if not isinstance(order, dict):
            return False
        intent = order.get("intent")
        if intent is not None and not isinstance(intent, dict):
            return False
        sides = [value for value in
                 (order.get("side"), (intent or {}).get("side")) if value is not None]
        return bool(sides) and all(isinstance(value, str) and value.upper() == "SELL"
                                   for value in sides)
    if (not expected or not isinstance(proof, dict)
            or type(proof.get("session_generation")) is not int or proof != expected
            or type(child_result.get("entry_intents")) is not int
            or child_result["entry_intents"] != 0 or not isinstance(orders, list)
            or any(not known_sell(o) for o in orders)):
        return None
    return expected



MINUTE_ACK_CLASSES = (
    "STRATEGY_EVALUATED", "PRE_SEND_BLOCKED", "PRE_SEND_DEFERRED",
    "COLLECTED_ONLY", "SKIPPED_GUARD", "SUBMIT_UNCERTAIN",
)


def minute_result_scope_proof(focus, *, trade_date, session_run_id, tick_id,
                              session_generation, entry_engine_called,
                              entry_engine_completed, ordinary_route_count,
                              attempted_buy_symbols):
    """Bind actual completed-child analysis evidence to one parent dispatch.

    Neither this receipt nor the analysis ledger authorizes an order.
    """
    if (not isinstance(focus, dict) or focus.get("kind") != "minute_slot"
            or not all(isinstance(x, str) and x for x in (
                trade_date, session_run_id, tick_id, focus.get("generation")))
            or type(session_generation) is not int or session_generation < 1
            or type(entry_engine_called) is not bool
            or type(entry_engine_completed) is not bool
            or (entry_engine_completed and not entry_engine_called)
            or type(ordinary_route_count) is not int or ordinary_route_count < 0
            or not isinstance(attempted_buy_symbols, list)
            or len(attempted_buy_symbols) != ordinary_route_count
            or not all(isinstance(x, str) and x and x == x.upper().strip()
                       for x in attempted_buy_symbols)):
        return None
    pairs = focus.get("pairs")
    if (not isinstance(pairs, list) or not 1 <= len(pairs) <= 8
            or any(not isinstance(p, list) or len(p) != 3
                   or not all(isinstance(x, str) and x for x in p) for p in pairs)
            or len({tuple(p) for p in pairs}) != len(pairs)
            or len({p[0] for p in pairs}) != len(pairs)
            or not set(attempted_buy_symbols).issubset({p[0] for p in pairs})):
        return None
    return {
        "schema": "US_MINUTE_RESULT_SCOPE_V1", "trade_date": trade_date,
        "generation": focus["generation"], "session_run_id": session_run_id,
        "tick_id": tick_id, "session_generation": session_generation,
        "pairs": [list(p) for p in pairs], "entry_engine_called": entry_engine_called,
        "entry_engine_completed": entry_engine_completed,
        "ordinary_route_count": ordinary_route_count,
        "attempted_buy_symbols": list(attempted_buy_symbols),
    }


def _verified_minute_result_scope(focus, child_result, *, trade_date,
                                  session_run_id, tick_id, session_generation):
    if not isinstance(child_result, dict):
        return None
    proof = child_result.get("minute_focus_result_scope")
    if not isinstance(proof, dict):
        return None
    expected = minute_result_scope_proof(
        focus, trade_date=trade_date, session_run_id=session_run_id,
        tick_id=tick_id, session_generation=session_generation,
        entry_engine_called=proof.get("entry_engine_called"),
        entry_engine_completed=proof.get("entry_engine_completed"),
        ordinary_route_count=proof.get("ordinary_route_count"),
        attempted_buy_symbols=proof.get("attempted_buy_symbols"))
    if (expected and proof == expected and type(proof.get("session_generation")) is int
            and type(child_result.get("entry_intents")) is int
            and child_result["entry_intents"] >= expected["ordinary_route_count"]
            and (expected["entry_engine_called"] or child_result["entry_intents"] == 0)):
        return expected
    return None


def _minute_buy_results(child_result):
    """Return symbol-scoped BUY outcomes; an unknown/contradictory side fails closed."""
    orders = child_result.get("orders")
    if not isinstance(orders, list):
        return None
    buys = {}
    for order in orders:
        if not isinstance(order, dict):
            return None
        intent = order.get("intent")
        if intent is not None and not isinstance(intent, dict):
            return None
        sides = [x for x in (order.get("side"), (intent or {}).get("side")) if x is not None]
        if (not sides or any(not isinstance(x, str) for x in sides)
                or len({x.upper() for x in sides}) != 1):
            return None
        side = sides[0].upper()
        if side == "SELL":
            continue
        if side != "BUY":
            return None
        symbols = [x for x in (order.get("symbol"), (intent or {}).get("symbol")) if x is not None]
        if (not symbols or any(not isinstance(x, str) or not x.strip() for x in symbols)
                or len({x.upper().strip() for x in symbols}) != 1):
            return None
        buys.setdefault(symbols[0].upper().strip(), []).append(order)
    return buys


def _partition_scoped_minute(status, symbol, proof, buys):
    """Return terminal analysis state and one mutually exclusive report class."""
    if proof is None or buys is None:
        return "UNCERTAIN", "SUBMIT_UNCERTAIN"
    symbol = symbol.upper()
    orders = buys.get(symbol, [])
    # This counter records ordinary loop membership, NOT a broker or router
    # invocation. A same-tick protective expiry can block locally after the
    # engine returned and before route_order. Only the exact local certificate
    # is accepted; generic BLOCKED, missing/ambiguous side, or ACK do not qualify.
    attempts = proof["attempted_buy_symbols"].count(symbol)
    if (status in {"NOT_EVALUATED", "EVALUATED_READY"}
            and proof["entry_engine_called"] and attempts == 1 and len(orders) == 1):
        order = orders[0]
        intent = order.get("intent")
        if (order.get("minute_local_pre_route_guard") is True
                and order.get("status") == "BLOCKED"
                and order.get("reason") == "PROTECTION_COVERAGE_UNVERIFIED"
                and order.get("side") == "BUY"
                and order.get("symbol") == symbol
                and isinstance(intent, dict)
                and str(intent.get("side") or "").upper() == "BUY"
                and str(intent.get("symbol") or "").upper().strip() == symbol
                and order.get("broker_submit") is False
                and order.get("kis_ack") is False
                and order.get("requires_reconcile") is False):
            return "PRE_SEND_BLOCKED", "PRE_SEND_BLOCKED"
    if (status == "EVALUATED_WAIT" and proof["entry_engine_completed"]
            and attempts == 0 and not orders):
        return "DONE", "STRATEGY_EVALUATED"
    if status == "EVALUATED_BLOCKED" and attempts == 0 and not orders:
        return "PRE_SEND_BLOCKED", "PRE_SEND_BLOCKED"
    if (status == "EVALUATED_READY" and proof["entry_engine_completed"]
            and attempts == 1 and len(orders) == 1):
        row = orders[0]
        route_status = row.get("status")
        if isinstance(route_status, str) and row.get("requires_reconcile") is False:
            if (route_status == "ACK" and row.get("kis_ack") is True
                    and row.get("ack_db_saved") is True and row.get("order_no")):
                return "DONE", "STRATEGY_EVALUATED"
            if route_status == "REJECT" and row.get("kis_ack") is False:
                return "DONE", "STRATEGY_EVALUATED"
            if (route_status in {"BLOCKED", "ORDER_DISABLED", "INVALID_ORDER_IDENTITY"}
                    and row.get("broker_submit") is False and row.get("kis_ack") is False):
                return "PRE_SEND_BLOCKED", "PRE_SEND_BLOCKED"
    # When child proves no ordinary entry or route, data collection alone is
    # not strategy success. Ambiguous BUY outcomes and interrupted child stay uncertain.
    if (status in {"DATA_UNVERIFIED", "NOT_EVALUATED"}
            and not proof["entry_engine_called"] and proof["ordinary_route_count"] == 0
            and not buys):
        return "COLLECTED_ONLY", "COLLECTED_ONLY"
    return "UNCERTAIN", "SUBMIT_UNCERTAIN"


class MinuteSessionAudit:
    """Report attempted member dispatches (not orders or unique minutes).

    One real dispatch is recorded before child execution. An absent, lost,
    malformed or unpersisted acknowledgement is counted as uncertain.
    Same-minute pre-send retry is a new attempt, never a new unique member.
    """
    def __init__(self):
        self._attempts = {}

    def dispatch(self, tick_id, focus):
        if (not isinstance(focus, dict) or focus.get("kind") != "minute_slot"
                or not isinstance(tick_id, str) or not tick_id):
            return
        pairs = focus.get("pairs")
        if (not isinstance(pairs, list)
                or not all(isinstance(p, list) and len(p) == 3
                           and all(isinstance(x, str) for x in p) for p in pairs)):
            return
        members = tuple((focus.get("generation"), *p) for p in pairs)
        if tick_id not in self._attempts:
            self._attempts[tick_id] = (members, None)

    def acknowledge(self, tick_id, focus, classes):
        self.dispatch(tick_id, focus)
        if tick_id not in self._attempts:
            return
        members, prior = self._attempts[tick_id]
        expected = tuple((focus.get("generation"), *p) for p in focus["pairs"])
        if (prior is None and members == expected and len(classes) == len(members)
                and all(x in MINUTE_ACK_CLASSES for x in classes)):
            self._attempts[tick_id] = (members, tuple(classes))

    def report(self):
        counts = dict.fromkeys(MINUTE_ACK_CLASSES, 0)
        members = set()
        missing = 0
        for pairs, classes in self._attempts.values():
            members.update(pairs)
            if classes is None:
                classes = ("SUBMIT_UNCERTAIN",) * len(pairs)
                missing += len(pairs)
            for key in classes:
                counts[key] += 1
        return {"schema": "US_MINUTE_SESSION_PARTITION_V1",
                "unit": "MEMBER_DISPATCH_ATTEMPT_NOT_ORDER",
                "attempted_bundles": len(self._attempts),
                "input_members": sum(counts.values()),
                "distinct_members": len(members),
                "missing_ack_members": missing, "counts": counts}


def acknowledge_locked_minute_slot(
    focus, consumed, child_result=None, *, env=None, scope=None,
    trade_date=None, base="runtime/private", session_run_id=None,
    tick_id=None, session_generation=None, audit=None,
):
    """Per-symbol canonical decision ACK; never infer evaluation from event type.

    Original order uncertainty remains in the durable Claim/Attempt ledger.
    This independent SQLite analysis ledger prevents same-minute replays
    after crashes, while a new native minute remains independently evaluable.
    """
    if not isinstance(focus, dict) or focus.get("kind") != "minute_slot":
        return "NOT_MINUTE_SLOT"
    if not isinstance(consumed, dict):
        return "INVALID_STATE"
    pairs = focus.get("pairs")
    if not isinstance(pairs, list) or not pairs:
        return "INVALID_FOCUS"
    valid = {"EVALUATED_WAIT", "EVALUATED_READY", "EVALUATED_BLOCKED"}
    strict_scope = any(x is not None for x in (session_run_id, tick_id, session_generation))
    scoped_result = (_verified_minute_result_scope(
        focus, child_result, trade_date=trade_date, session_run_id=session_run_id,
        tick_id=tick_id, session_generation=session_generation) if strict_scope else None)
    scoped_buys = _minute_buy_results(child_result) if scoped_result else None
    mapped = {}
    malformed = False
    if isinstance(child_result, dict):
        raw = child_result.get("minute_focus_symbol_results")
        if isinstance(raw, list):
            for row in raw:
                if (not isinstance(row, dict)
                        or not all(isinstance(row.get(k), str)
                                   for k in ("symbol", "exchange", "minute", "status"))):
                    malformed = True
                    break
                key = (row["symbol"], row["exchange"], row["minute"])
                if key in mapped:
                    malformed = True
                    break
                mapped[key] = row["status"]
    if malformed or (strict_scope and set(mapped) - {tuple(p) for p in pairs
                                                       if isinstance(p, list)
                                                       and len(p) == 3
                                                       and all(isinstance(x, str) for x in p)}):
        if not strict_scope:
            return "INVALID_CHILD_OUTCOMES"
        mapped = {}
        scoped_result = None
        scoped_buys = None
    guard_skip = (_verified_guard_skip(
        focus, child_result, trade_date=trade_date, session_run_id=session_run_id,
        tick_id=tick_id, session_generation=session_generation)
        if env == "practice" and scope and trade_date else None)
    # A full guard-attested bundle must have every exact member, no extras or
    # mixed evaluation claims. Never promote a partial/malformed proof.
    if guard_skip and (mapped != {tuple(p): "SKIPPED_GUARD" for p in pairs}):
        guard_skip = None
    updates = []
    for pair in pairs:
        if (not isinstance(pair, list) or len(pair) != 3
                or not all(isinstance(v, str) for v in pair)):
            return "INVALID_FOCUS"
        key = (pair[0], pair[1])
        record = consumed.get(key)
        if (not isinstance(record, dict)
                or record.get("minute") != pair[2]
                or record.get("state") != "IN_FLIGHT"):
            return "IDENTITY_MISMATCH"
        status = mapped.get(tuple(pair), "SUBMIT_UNCERTAIN")
        if strict_scope:
            outcome, classification = _partition_scoped_minute(
                status, pair[0], scoped_result, scoped_buys)
        else:
            # Compatibility for unscoped diagnostic callers only. Real parent
            # always passes its run/tick/generation independently.
            outcome = "DONE" if status in valid else "UNCERTAIN"
            classification = ("STRATEGY_EVALUATED" if outcome == "DONE"
                              else "SUBMIT_UNCERTAIN")
        if status == "SKIPPED_GUARD" and guard_skip:
            outcome, classification = "SKIPPED_GUARD", "SKIPPED_GUARD"
        if status == "SAFE_RETRY":
            proof = child_result.get("minute_focus_pre_router_proof")
            # Explicit child-generated pre-routing attestation, not simply
            # an empty orders array or a spoofed boolean in the poll.
            if (proof == "NO_ENTRY_ENGINE_CALL_NO_ROUTER"
                    and not child_result.get("orders")
                    and not child_result.get("entry_intents")
                    and not child_result.get("exit_intents")
                    and not child_result.get("orders_sent")
                    and not child_result.get("orders_ack")
                    and child_result.get("routing_intents_total", 0) == 0
                    and child_result.get("exit_route_reconcile_required") is False
                    and (not strict_scope or (
                        scoped_result and scoped_buys == {}
                        and scoped_result["entry_engine_called"] is False
                        and scoped_result["ordinary_route_count"] == 0
                        and all(type(child_result.get(k)) is int and child_result[k] == 0
                                for k in ("entry_intents", "exit_intents", "orders_sent",
                                          "orders_ack", "routing_intents_total"))))):
                outcome, classification = "SAFE_RETRY", "PRE_SEND_DEFERRED"
        updates.append((key, pair[2], status, outcome, classification))
    if env or scope or trade_date:
        if not (env == "practice" and scope and trade_date):
            return "INVALID_DURABLE_SCOPE"
        from trader.us.entry_timing.opening_observer import store_path, open_store
        from contextlib import closing
        from datetime import datetime, timezone
        try:
            path = store_path(env=env, account_scope=scope, trade_date=trade_date,
                              base=base)
            if not path.is_file():
                return "DURABLE_STORE_MISSING"
            with closing(open_store(path)) as db:
                with db:
                    for (symbol, exchange), minute, status, outcome, classification in updates:
                        args = (trade_date, focus.get("generation"),
                                symbol, exchange, minute)
                        proof = db.execute("""
                            SELECT state FROM minute_analysis_ledger
                            WHERE trade_date=? AND generation=? AND symbol=?
                              AND exchange=? AND minute_et=?
                        """, args).fetchone()
                        if not proof or proof[0] != "IN_FLIGHT":
                            raise ValueError("ANALYSIS_ACK_IDENTITY_OR_STATE_MISMATCH")
                        if strict_scope and all(
                            isinstance(x, str) and x for x in (session_run_id, tick_id)
                        ) and type(session_generation) is int and session_generation >= 1:
                            # Analysis-only append, including the uncertain case.
                            # Distinct tick identities allow proven current-minute
                            # retry without double-counting unique members.
                            db.execute("""
                                INSERT INTO minute_analysis_outcomes
                                (trade_date,generation,symbol,exchange,minute_et,
                                 session_run_id,tick_id,session_generation,classification)
                                VALUES (?,?,?,?,?,?,?,?,?)
                            """, (*args, session_run_id, tick_id, session_generation,
                                   classification))
                        if outcome == "SAFE_RETRY":
                            db.execute("""
                                DELETE FROM minute_analysis_ledger
                                WHERE trade_date=? AND generation=? AND symbol=?
                                  AND exchange=? AND minute_et=? AND state='IN_FLIGHT'
                            """, args)
                        else:
                            if outcome == "SKIPPED_GUARD":
                                db.execute("""
                                    INSERT INTO minute_analysis_guard_skips
                                    (trade_date,generation,symbol,exchange,minute_et,
                                     session_run_id,tick_id,session_generation,reason)
                                    VALUES (?,?,?,?,?,?,?,?,?)
                                """, (*args, guard_skip["session_run_id"],
                                      guard_skip["tick_id"], guard_skip["session_generation"],
                                      guard_skip["reason"]))
                            db.execute("""
                                UPDATE minute_analysis_ledger
                                   SET state=?, acknowledged_at_utc=?
                                 WHERE trade_date=? AND generation=? AND symbol=?
                                   AND exchange=? AND minute_et=? AND state='IN_FLIGHT'
                            """, (outcome, datetime.now(timezone.utc).isoformat(), *args))
        except (OSError, ValueError, __import__("sqlite3").Error) as exc:
            LOG.error("[US_1M][ACK_PERSIST_FAILED] type=%s no_replay=1",
                      type(exc).__name__)
            return "PERSIST_FAILED"
    for (symbol, exchange), minute, status, outcome, classification in updates:
        if outcome == "SAFE_RETRY":
            consumed.pop((symbol, exchange), None)
        else:
            consumed[(symbol, exchange)] = {"minute": minute, "state": outcome}
    counts = {k: sum(outcome == k for _, _, _, outcome, _ in updates)
              for k in ("DONE", "SAFE_RETRY", "UNCERTAIN", "SKIPPED_GUARD",
                        "PRE_SEND_BLOCKED", "COLLECTED_ONLY")}
    classes = [classification for _, _, _, _, classification in updates]
    partition = {k: classes.count(k) for k in MINUTE_ACK_CLASSES}
    LOG.info("[US_1M][MINUTE_ACK] outcomes=%s", counts)
    LOG.info("[US_1M][MINUTE_ACK_PARTITION] input_members=%d classes=%s",
             len(updates), partition)
    if audit is not None and strict_scope:
        audit.acknowledge(tick_id, focus, classes)
    if counts["DONE"] == len(updates):
        return "COMPLETED"
    if counts["SAFE_RETRY"] == len(updates):
        return "SAFE_RETRY"
    if counts["SKIPPED_GUARD"] == len(updates):
        return "SKIPPED_GUARD"
    if counts["UNCERTAIN"] == len(updates):
        return "UNCERTAIN"
    if counts["PRE_SEND_BLOCKED"] == len(updates):
        return "PRE_SEND_BLOCKED"
    if counts["COLLECTED_ONLY"] == len(updates):
        return "COLLECTED_ONLY"
    return "PARTIAL"


def classify_locked_minute_symbol_results(
    focus, *, eligible_rows=(), blocked_rows=(), entry_intents=(),
    evaluated_symbols=(), engine_completed=False, pre_router_failure=False,
    opportunity_rows=(),
):
    """Report actual per-member evaluation, never infer it from a wakeup.

    EVALUATED_WAIT means this verified member was passed into the canonical
    strategy evaluator which RETURNED normally with no BUY signal. A typed
    native no-confirmation WAIT is distinct from a permission/risk/data
    blocker and must prove the same completed minute, not merely a reason.
    Preblocked members are explicit EVALUATED_BLOCKED, never false READY.
    NOT_EVALUATED/DATA_UNVERIFIED do not authorize BUY or a same-minute
    unsafe retry. Every identity must be a member of the original frozen
    focus; order execution remains governed by native claim/broker fences.
    """
    if not isinstance(focus, dict) or focus.get("kind") != "minute_slot":
        return []
    pairs = focus.get("pairs")
    if not isinstance(pairs, list):
        return []
    def symbols(items):
        result = set()
        for item in items or []:
            if isinstance(item, dict):
                symbol = str(item.get("symbol") or item.get("code") or "").upper()
                if symbol:
                    result.add(symbol)
        return result
    eligible = symbols(eligible_rows)
    blocked = symbols(blocked_rows)
    ready = symbols(entry_intents)
    evaluated = {
        str(symbol or "").strip().upper()
        for symbol in (evaluated_symbols or ())
        if isinstance(symbol, str) and str(symbol).strip()
    }
    # Only known terminal strategy no-confirmation outcomes qualify. A
    # generic WAIT includes stale/missing/native quote, data and risk blocks.
    # The actual strategy track_skip includes state, reason and block_stage;
    # require exactly one matching record rather than trusting a label alone.
    normal_wait_families = {
        "reversal_not_confirmed": {"ENTRY_PULLBACK", "ENTRY_MOMENTUM"},
        "breakout_not_confirmed": {"ENTRY_BREAKOUT"},
    }
    def records_for(items, symbol):
        if not isinstance(items, (list, tuple)):
            return []
        return [r for r in items if isinstance(r, dict)
                and str(r.get("symbol") or r.get("code") or "").upper() == symbol]

    def exact_normal_wait(symbol, minute, member_blocks, member_opportunities):
        import math
        from datetime import datetime
        if (not engine_completed or symbol not in eligible or symbol not in evaluated
                or symbol in ready or len(member_blocks) != 1
                or len(member_opportunities) != 1):
            return False
        b, o = member_blocks[0], member_opportunities[0]
        reason = o.get("reason")
        if (not isinstance(reason, str) or reason not in normal_wait_families
                or not isinstance(o.get("family"), str)
                or o.get("family") not in normal_wait_families[reason]
                or o.get("state") != "WAIT"
                or b.get("state") != "WAIT" or b.get("reason") != reason
                or b.get("block_stage") != "intent_generation"
                or type(o.get("verified_bars")) is not int or o["verified_bars"] < 30):
            return False
        opening = o.get("opening_coverage")
        age = o.get("last_completed_bar_age_sec")
        if (not isinstance(opening, dict)
                or type(opening.get("observed_1m")) is not int or opening["observed_1m"] < 30
                or type(age) not in (int, float) or not math.isfinite(age)
                or not 60 <= age <= 180):
            return False
        try:
            from zoneinfo import ZoneInfo
            expected = datetime.fromisoformat(minute)
            observed = datetime.fromisoformat(o["last_completed_bar_et"])
            evaluated_at = datetime.fromisoformat(o["observed_at_et"])
            if (expected.utcoffset() is None or observed.utcoffset() is None
                    or evaluated_at.utcoffset() is None or expected != observed):
                return False
            ny = ZoneInfo("America/New_York")
            # Require an internally consistent decision timestamp on this
            # exact native trade date, not a free-standing freshness number.
            computed_age = (evaluated_at - observed).total_seconds()
            return (expected.astimezone(ny).date() == evaluated_at.astimezone(ny).date()
                    and 60 <= computed_age <= 180
                    and abs(computed_age - age) <= 0.001)
        except (KeyError, TypeError, ValueError, OverflowError):
            return False

    outcomes = []
    for pair in pairs:
        if (not isinstance(pair, list) or len(pair) != 3
                or not all(isinstance(x, str) for x in pair)):
            return []
        symbol, exchange, minute = pair
        member_blocks = records_for(blocked_rows, symbol)
        member_opportunities = records_for(opportunity_rows, symbol)
        def claims_wait(row):
            reason = row.get("reason")
            return isinstance(reason, str) and reason in normal_wait_families
        normal_wait_claimed = any(claims_wait(r) for r in member_blocks + member_opportunities)
        if normal_wait_claimed:
            if exact_normal_wait(symbol, minute, member_blocks, member_opportunities):
                status = "EVALUATED_WAIT"
            elif member_blocks and any(isinstance(r.get("reason"), str) and r.get("reason") not in normal_wait_families for r in member_blocks):
                # An actual distinct pre-send blocker is not overridden by
                # a simultaneous observed strategy WAIT.
                status = "EVALUATED_BLOCKED"
            else:
                # A claimed normal WAIT without exact matching completed
                # member proof is not a terminal strategy result.
                status = "NOT_EVALUATED"
        elif symbol in blocked:
            status = "EVALUATED_BLOCKED"
        elif symbol not in eligible:
            status = "DATA_UNVERIFIED"
        elif engine_completed and symbol in evaluated:
            status = "EVALUATED_READY" if symbol in ready else "EVALUATED_WAIT"
        elif pre_router_failure:
            status = "SAFE_RETRY"
        else:
            status = "NOT_EVALUATED"
        outcomes.append({
            "symbol": symbol, "exchange": exchange, "minute": minute,
            "status": status,
        })
    return outcomes


def select_focused_minute_rows(rows, focus, *, env, scope, trade_date,
                               now_epoch, base="runtime/private"):
    """Read-only bounded minute focus; canonical Tick still owns all BUY gates.

    Reopen the same immutable PREP lock and the exact native minute consumed
    by the parent. A forged event, stale row, new universe, conflicted bar,
    prior-session timestamp, or COLD/TQQQ symbol returns no candidates.
    """
    import sqlite3
    from contextlib import closing
    from zoneinfo import ZoneInfo
    from trader.us.market_calendar import is_us_regular_market_open
    from trader.us.entry_timing.opportunity import effective_mode
    from trader.us.entry_timing.opening_observer import (
        locked_prep_entry_pairs, priority_manifest_path, store_path,
    )
    from trader.us.symbols import normalize_us_exchange
    if (env != "practice" or not scope or effective_mode() != "ENFORCE"
            or not isinstance(focus, dict)
            or set(focus) != {"kind", "generation", "pairs"}
            or focus.get("kind") != "minute_slot"
            or not isinstance(focus.get("generation"), str)
            or not focus["generation"] or not isinstance(focus.get("pairs"), list)
            or not 1 <= len(focus["pairs"]) <= 8):
        return []
    try:
        now = datetime.fromtimestamp(float(now_epoch), ZoneInfo("America/New_York"))
        if (now.date().isoformat() != trade_date or (now.hour, now.minute) < (10, 0)
                or not is_us_regular_market_open(now)):
            return []
        frozen = locked_prep_entry_pairs(
            env=env, scope=scope, trade_date=trade_date,
            base=base, now_epoch=now_epoch,
        )
        path = priority_manifest_path(
            env=env, scope=scope, trade_date=trade_date, base=base,
        ).with_suffix(".prep.json")
        if path.stat().st_size > 65536:
            return []
        manifest = json.loads(path.read_text(encoding="utf-8"))
        if (manifest.get("schema") != "US_PREP_COLLECTION_PRIORITY_V2"
                or manifest.get("generation") != focus["generation"]
                or manifest.get("is_order_authorization") is not False):
            return []
        requested = {}
        for raw in focus["pairs"]:
            if (not isinstance(raw, (list, tuple)) or len(raw) != 3
                    or not all(isinstance(item, str) for item in raw)):
                return []
            symbol, exchange, minute_raw = raw
            pair = (symbol, exchange)
            if symbol == "TQQQ" or pair not in frozen or pair in requested:
                return []
            minute = datetime.fromisoformat(minute_raw)
            if (minute.tzinfo is None or minute.date() != now.date()
                    or not timedelta(0) <= now - (minute + timedelta(minutes=1))
                    <= timedelta(seconds=180)):
                return []
            requested[pair] = minute_raw
        store = store_path(env=env, account_scope=scope,
                           trade_date=trade_date, base=base)
        if not store.is_file():
            return []
        with closing(sqlite3.connect(
                "file:" + str(store.resolve()) + "?mode=ro",
                uri=True, timeout=0.025)) as db:
            for (symbol, exchange), minute in requested.items():
                proof = db.execute("""
                    SELECT 1 FROM verified_bars b
                    WHERE b.trade_date=? AND b.symbol=? AND b.owner='US_STANDARD'
                      AND b.minute_et=? AND b.source='KIS_OVERSEAS_1M'
                      AND NOT EXISTS (
                          SELECT 1 FROM bar_conflicts c
                          WHERE c.trade_date=b.trade_date AND c.symbol=b.symbol
                            AND c.owner=b.owner AND c.minute_et=b.minute_et
                            AND c.source=b.source AND c.status='UNRESOLVED')
                    LIMIT 1
                """, (trade_date, symbol, minute)).fetchone()
                if not proof:
                    return []
        selected = []
        for row in rows or []:
            try:
                symbol = str(row["symbol"]).strip().upper()
                exchange = normalize_us_exchange(row["exchange"])
                rank = row.get("rank_final30") or row.get("rank")
                meta = row.get("meta") if isinstance(row.get("meta"), dict) else {}
                owner = str(row.get("strategy_owner") or meta.get("strategy_owner")
                            or "US_STANDARD").upper()
                if ((symbol, exchange) in requested and owner == "US_STANDARD"
                        and type(rank) is int and 1 <= rank <= 30):
                    selected.append(row)
            except (KeyError, ValueError, TypeError, AttributeError):
                continue
        # The canonical market/cluster/trend prefilters may reject a member.
        # Do not suppress other independently verified frozen members merely
        # because one original candidate has already failed its own risk gate.
        if len({row["symbol"] for row in selected}) != len(selected):
            return []
        return selected
    except (OSError, ValueError, TypeError, KeyError, OverflowError,
            AttributeError, sqlite3.Error):
        return []


def make_hot_slot_poll(waiting, *, env, scope, trade_date, not_before_monotonic=0,
                       base="runtime/private", epoch_clock=None, monotonic=None):
    """A fresh prior-WAIT hint may advance ONE existing normal session slot.

    No order or engine runs here. The caller owns the slot and protective
    priority; a subsequent normal child must re-evaluate all canonical gates.
    """
    import time
    from trader.us.entry_timing.opportunity import effective_mode
    from trader.us.market_calendar import now_ny,is_us_regular_market_open
    if (env!="practice" or not scope or not isinstance(waiting,dict)
            or set(waiting)!={"generation","pairs"} or not isinstance(waiting["generation"],str)
            or not waiting["generation"] or not isinstance(waiting["pairs"],list)
            or not 1<=len(waiting["pairs"])<=8):
        return None
    pairs=set()
    for item in waiting["pairs"]:
        if (not isinstance(item,(tuple,list)) or len(item)!=2
                or not isinstance(item[0],str) or not item[0] or item[0]=="TQQQ"
                or item[1] not in ("NASDAQ","NYSE","AMEX")):
            return None
        pairs.add(tuple(item))
    if len(pairs)!=len(waiting["pairs"]):
        return None
    generation=waiting["generation"]
    clock=epoch_clock or time.time
    mono=monotonic or time.monotonic
    consumed=False
    def poll():
        nonlocal consumed
        if consumed or mono()<not_before_monotonic or effective_mode()!="ENFORCE":
            return None
        now=now_ny()
        if (now.date().isoformat()!=trade_date or (now.hour,now.minute)<(10,0)
                or not is_us_regular_market_open(now)):
            return None
        hints=read_hot_retry_hints(env=env,scope=scope,trade_date=trade_date,
            generation=generation,waiting=pairs,now_epoch=clock(),base=base)
        if not hints:
            return None
        consumed=True
        return {"kind":"hot_slot","generation":generation,"pairs":[list(p) for p in sorted(hints)]}
    return poll


def combine_idle_polls(protective,hot):
    """Always service protective SELL alerts first; no parallel writer."""
    if protective is None:
        return hot
    if hot is None:
        return protective
    def poll():
        result=protective()
        return result if result is not None else hot()
    return poll


def select_focused_hot_rows(rows, focus, *, env, scope, trade_date, now_epoch,
                            base="runtime/private"):
    """Revalidate idle advice after canonical account and portfolio filters.

    Missing/expired/replaced advice means no focused BUY evaluation. Preserve
    the original locked row and rank, never synthesize a new candidate.
    """
    from trader.us.entry_timing.opportunity import effective_mode
    from trader.us.symbols import normalize_us_exchange
    if (env!="practice" or not scope or effective_mode()!="ENFORCE"
            or not isinstance(focus,dict) or set(focus)!={"kind","generation","pairs"}
            or focus["kind"]!="hot_slot" or not isinstance(focus["generation"],str)
            or not focus["generation"] or not isinstance(focus["pairs"],list)
            or not 1<=len(focus["pairs"])<=8):
        return []
    pairs=set()
    for item in focus["pairs"]:
        if (not isinstance(item,(list,tuple)) or len(item)!=2
                or not isinstance(item[0],str) or not item[0] or item[0]=="TQQQ"
                or item[1] not in ("NYSE","NASDAQ","AMEX")):
            return []
        pairs.add(tuple(item))
    if len(pairs)!=len(focus["pairs"]):
        return []
    hints=read_hot_retry_hints(env=env,scope=scope,trade_date=trade_date,
        generation=focus["generation"],waiting=pairs,now_epoch=now_epoch,base=base)
    selected=[]
    for row in rows or []:
        try:
            symbol=str(row["symbol"]).upper().strip()
            exchange=normalize_us_exchange(row["exchange"])
            rank=row.get("rank_final30") or row.get("rank")
            if (symbol,exchange) in hints and type(rank) is int and 1<=rank<=30:
                selected.append(row)
        except (KeyError,ValueError,TypeError,AttributeError):
            continue
    return selected if len(selected)==len({str(row["symbol"]).upper().strip() for row in selected}) else []
