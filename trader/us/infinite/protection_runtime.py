"""Bounded recovery-only TQQQ observer; never an order-capable child."""
from __future__ import annotations
from datetime import date
import logging
import math
import multiprocessing
import os
import time
from .protection_evidence import observe_tqqq_protection, read_native_cycle, _unknown, _qty, _decimal

logger=logging.getLogger(__name__)


def _one_native_balance(raw, scope):
    """Require explicit native sellable quantity, not normalization fallback."""
    if (not isinstance(raw,dict) or raw.get("balance_authoritative") is not True
            or raw.get("balance_complete") is not True or str(raw.get("rt_cd"))!="0"
            or not isinstance(raw.get("output1"),list)):
        return None
    rows=raw["output1"]
    if any(not isinstance(row,dict) for row in rows):
        return None
    matches=[r for r in rows if str(r.get("ovrs_pdno") or r.get("pdno") or r.get("symbol") or "").upper()=="TQQQ"]
    if len(matches)!=1:
        return None
    row=matches[0]
    def field(keys):
        values=[row[k] for k in keys if k in row and row[k] not in (None,"")]
        if not values:
            raise ValueError("native field missing")
        nums=[_decimal(x) for x in values]
        if len(set(nums))!=1:
            raise ValueError("native fields conflict")
        return nums[0]
    try:
        qty=_qty(field(("ovrs_cblc_qty","cblc_qty","hldg_qty","qty")))
        sellable=_qty(field(("ord_psbl_qty","sll_psbl_qty","orderable_qty")))
        avg=field(("pchs_avg_pric","pchs_avg_price","avg_price","avg_price_usd"))
        exchange=str(row.get("ovrs_excg_cd") or row.get("exchange") or "").upper()
        if not (qty>0 and 0<=sellable<=qty and avg>0 and exchange in {"NASD","NASDAQ"}):
            return None
    except (TypeError,ValueError,ArithmeticError):
        return None
    return {"authenticated_scope":dict(scope),"balance_authoritative":True,
            "balance_complete":True,"balance_parse_status":"OK",
            "positions":[{"symbol":"TQQQ","qty":qty,"orderable_qty":sellable,
                          "avg_price_usd":float(avg),"exchange":"NASDAQ"}]}


def _runtime_observe(trade_date, admitted_scope):
    # Practice-only, shared limiter mandatory. No order router imported.
    if (os.getenv("KIS_ENV","").strip().lower()!="practice"
            or os.getenv("WSL_RUN_MARKET","").upper()!="US"
            or os.getenv("US_SHARED_KIS_LIMITER_ENABLED","0")!="1"):
        return _unknown("RECOVERY_READ_ONLY_ENV_UNVERIFIED")
    from trader.us.utils.session_guard import _child_fence_scope
    from trader.us.db.repos import _us_execution_claim_scope, _get_engine_or_none
    from trader.us.market_calendar import now_ny, is_us_regular_market_open
    from trader.us.data_provider import USDataProvider
    from trader.marketdata.us_ws_collector import get_quotes_many
    if _child_fence_scope("practice")!=admitted_scope:
        return _unknown("SESSION_ACCOUNT_SCOPE_CHANGED")
    scope=_us_execution_claim_scope()
    if (scope.get("env")!="practice" or scope.get("market")!="US"
            or scope.get("account_id")!=admitted_scope.get("account_digest")
            or not scope.get("trading_epoch_id")):
        return _unknown("CLAIM_SCOPE_CHANGED")
    now=now_ny()
    if now.date().isoformat()!=str(trade_date) or not is_us_regular_market_open(now):
        return _unknown("OUTSIDE_CURRENT_REGULAR_SESSION")
    engine=_get_engine_or_none()
    if engine is None:
        return _unknown("READ_ONLY_DB_UNAVAILABLE")
    # Both dedicated and ordinary hard-stop observers share exactly one
    # native complete fresh balance. No independent PB1 broker request.
    from trader.account_state import get_account_key
    from trader.us.runner.recovery_pb1_hard_stop import (
        native_standard_holdings, read_pb1_native_roster, observe_pb1_hard_stop,
    )
    from trader.us.stop_policy_revision import load_approved_revisions
    client=USDataProvider(offline=False)._get_client()
    observed=time.monotonic()  # conservative age includes all-venue read
    raw=client.get_us_balance(force_refresh=True)
    balance_received=time.monotonic()
    from trader.us.data_provider import normalize_us_balance
    from trader.us.runner.protection_balance_observation import native_quantities
    # A configured subset is NOT a full current account observation.
    quantities=native_quantities(normalize_us_balance(raw))
    if quantities is None:
        return _unknown("RECOVERY_NATIVE_ALL_VENUES_UNVERIFIED")
    balance=_one_native_balance(raw,scope)
    roster=native_standard_holdings(raw)
    pb1_proof=None
    tqqq_proof=None
    try:
        if roster is not None:
            pb1_proof=read_pb1_native_roster(engine,scope,trade_date)
    except Exception:
        pass
    try:
        if balance is not None:
            tqqq_proof=read_native_cycle(engine,scope)
    except Exception:
        pass
    if _child_fence_scope("practice")!=admitted_scope:
        return _unknown("SESSION_ACCOUNT_SCOPE_CHANGED")
    pair=("TQQQ","NASDAQ")
    pairs=[pair] if balance is not None else []
    if roster is not None:
        pairs.extend((p["symbol"],p["exchange"]) for p in roster[0].values())
    quotes={}
    # Bounded collector IPC, no REST quote or additional broker call.
    try:
        from trader.marketdata.us_native_trade_clock import proven_native_us_collector_quote
        strict_native=True
    except ImportError:
        return _unknown("RECOVERY_NATIVE_CLOCK_DEPENDENCY_UNAVAILABLE")
    native_pair=None
    collected=False
    def collect_current():
        nonlocal quotes,native_pair,collected
        if collected:return quotes,native_pair
        collected=True
        if _child_fence_scope("practice")!=admitted_scope:return {},None
        for i in range(0,min(len(pairs),32),16):
            quotes.update(get_quotes_many(pairs[i:i+16],env="practice",max_age_sec=5,timeout_sec=.2,require_native_clock=True))
        generations={(q.get("collector_generation"),q.get("ws_connection_generation")) for q in quotes.values()}
        if len(generations)!=1 or any(not all(g) for g in generations) or _child_fence_scope("practice")!=admitted_scope:
            quotes={}
        else:native_pair=next(iter(generations))
        return quotes,native_pair
    pb1={"scope":"PB1_HARD_STOP_ONLY","full_protection":"NOT_ASSESSED",
         "status":"UNKNOWN_INPUT","rows":[],"order_authorized":False,"wake_requested":False}
    if pb1_proof is not None:
        try:
            # Revision query is existing read-only batch. Resolve it before
            # timestamping the evidence so quote expiry includes DB delay.
            from trader.us.execution.us_legacy_nine_active_sell import enrich_legacy_nine_v2_decision_position
            pb1=observe_pb1_hard_stop(proof=pb1_proof,native_roster=roster,
                scope=scope,raw_account=get_account_key(env="practice"),quotes=quotes,
                balance_observed_mono=observed,now_mono=time.monotonic(),now_epoch=time.time(),
                revision_reader=lambda positions:load_approved_revisions(positions,env="practice"),
                monotonic=time.monotonic,epoch_clock=time.time,native_quote_reader=collect_current,
                legacy_reader=lambda p:enrich_legacy_nine_v2_decision_position(p,trade_date=trade_date))
        except Exception:
            pass
    quotes,native_pair=collect_current()
    quote=quotes.get(pair)
    tqqq_epoch=time.time();tqqq_mono=time.monotonic()
    result=_unknown("TQQQ_NATIVE_OR_QUOTE_UNAVAILABLE")
    if tqqq_proof is not None and isinstance(quote,dict) and quote.get("collector_generation") and (not strict_native or (native_pair is not None and proven_native_us_collector_quote(quote,symbol=pair[0],exchange=pair[1],expected_collector_generation=native_pair[0],expected_connection_generation=native_pair[1],now_epoch=tqqq_epoch))):
        native={**quote,"symbol":pair[0],"exchange":pair[1],
                "asof_epoch":quote.get("received_at"),"quality":"FRESH"}
        result=observe_tqqq_protection(scope=scope,proof=tqqq_proof,balance=balance,
            balance_observed_mono=observed,quote=native,overlay={},
            trading_date=date.fromisoformat(str(trade_date)),
            now_mono=tqqq_mono,now_epoch=tqqq_epoch)
    return {**result,"pb1_protection":pb1,"native_all_venues_complete":True,
            "native_balance_observed_mono":observed,"native_balance_received_mono":balance_received,
            "native_tqqq_held":quantities.get("TQQQ",0)>0,
            "native_standard_held_count":len(set(quantities)-{"TQQQ"}),
            "native_standard_empty_and_db_empty":bool(not (set(quantities)-{"TQQQ"})
                and pb1_proof is not None and not pb1_proof.get("positions"))}


def _worker(sender, trade_date, admitted_scope):
    try:
        result=_runtime_observe(trade_date, admitted_scope)
    except BaseException:
        result=_unknown("RECOVERY_READ_ONLY_SOURCE_FAILED")
    try:sender.send(result)
    finally:sender.close()


class TqqqRecoveryWatch:
    """Non-blocking parent poll, one bounded read-only subprocess."""
    def __init__(self, *, trade_date, admitted_scope, context=None,
                 clock=time.monotonic, interval=45.0, timeout=20.0):
        self.trade_date=str(trade_date);self.scope=dict(admitted_scope)
        self.ctx=context or multiprocessing.get_context("spawn")
        self.clock=clock;self.interval=max(30.,float(interval));self.timeout=min(20.,max(1.,float(timeout)))
        self._base_interval=self.interval;self._base_timeout=self.timeout
        self.last_attempt=None
        self.child=None;self.receiver=None;self.started=None;self.next_due=clock()
        self.last_valid=None;self.first=clock();self.last_result=None
        self.max_gap=0.;self.violations=[];self.open_gap=None;self.starts=0
        self.unknown=True
        self.active=False
        self.pb1_last=None
        self.pb1_valid={}
        self.pb1_started={}
        self.pb1_retired=set()
        self.pb1_previous_roster=None
        self.pb1_history=[]
        self.pb1_open={}
        self.pb1_max_gap=0.0
        self.pb1_max_confirmed_gap=0.0

    def configure_gap_mode(self,enabled):
        """Tighten even an existing worker without extending a live deadline."""
        if enabled:
            self.interval=min(self.interval,35.)
            self.timeout=min(self.timeout,15.)
            if self.active and self.last_attempt is not None:
                self.next_due=min(self.next_due,self.last_attempt+self.interval)
        elif not self.active and self.child is None:
            self.interval=self._base_interval;self.timeout=self._base_timeout

    def _measure_pb1(self,now):
        for symbol,start in self.pb1_started.items():
            event=self.pb1_valid.get(symbol)
            begin=event[1] if event else start
            gap=max(0.,now-begin)
            self.pb1_max_gap=max(self.pb1_max_gap,gap)
            if gap>60:
                item=self.pb1_open.setdefault(symbol,{"symbol":symbol,"start_mono":begin,"first_detected_mono":now})
                item["max_observed_gap_sec"]=max(gap,item.get("max_observed_gap_sec",0.0))

    def _observe_pb1(self,pb1,now):
        roster=pb1.get("roster_symbols")
        rows=pb1.get("rows",[])
        unknown=pb1.get("unknown_symbols",[])
        # The observer's authoritative roster is the union of current native
        # holdings, DB-only holdings and all unknown native symbols. Absence
        # from this *complete* union proves closure for tracking purposes;
        # absence from a failed/partial observation never does.
        authoritative=(pb1.get("roster_authoritative") is True and isinstance(roster,list)
                and all(isinstance(symbol,str) and symbol for symbol in roster)
                and isinstance(unknown,list)
                and all(isinstance(symbol,str) and symbol in roster for symbol in unknown)
                and all(isinstance(row,dict) and row.get("symbol") in roster for row in rows))
        previous_roster=self.pb1_previous_roster
        if authoritative:
            tracked=set(self.pb1_started)
            for symbol in tracked-set(roster):
                if symbol in self.pb1_open:
                    event=self.pb1_open.pop(symbol)
                    event.update(end_mono=now,
                                 classification="HOLDING_CLOSED_CONFIRMED_PRIOR_GAP_UNVERIFIED")
                    self.pb1_history.append(event)
                self.pb1_started.pop(symbol,None)
                self.pb1_valid.pop(symbol,None)
                self.pb1_retired.add(symbol)
        for symbol in roster or []:
            if isinstance(symbol,str) and symbol:
                if (symbol in self.pb1_retired
                        or (previous_roster is not None and symbol not in previous_roster)):
                    # A later entry (including a never-before-seen symbol) is
                    # a new observation interval after proved absence, not a
                    # continuation of recovery's original holdings.
                    observed=[row["evaluated_mono"] for row in rows
                              if row.get("symbol")==symbol
                              and isinstance(row.get("evaluated_mono"),(float,int))
                              and row["evaluated_mono"]<=now]
                    self.pb1_started.setdefault(symbol,min(observed,default=now))
                    self.pb1_retired.discard(symbol)
                else:
                    self.pb1_started.setdefault(symbol,self.first)
        if authoritative:
            self.pb1_previous_roster=set(roster)
        for row in rows:
            symbol=row.get("symbol");life=row.get("lifecycle");at=row.get("evaluated_mono")
            if not symbol or not life:continue
            self.pb1_started.setdefault(symbol,self.first)
            previous=self.pb1_valid.get(symbol)
            if previous and at<=previous[1]:continue
            if previous and previous[0]!=life:
                # New provenance is not evidence of a past lifecycle's
                # evaluation. End the old interval as unknown.
                if symbol in self.pb1_open:
                    event=self.pb1_open.pop(symbol)
                    event.update(end_mono=at,classification="LIFECYCLE_CHANGED_UNVERIFIED")
                    self.pb1_history.append(event)
                self.pb1_started[symbol]=at
                previous=None
            begin=previous[1] if previous else self.pb1_started[symbol]
            confirmed=max(0.,at-begin)
            self.pb1_max_confirmed_gap=max(self.pb1_max_confirmed_gap,confirmed)
            self.pb1_max_gap=max(self.pb1_max_gap,confirmed)
            if confirmed>60 and symbol not in self.pb1_open:
                self.pb1_open[symbol]={"symbol":symbol,"start_mono":begin,"first_detected_mono":now,
                                       "max_observed_gap_sec":confirmed}
            if symbol in self.pb1_open:
                event=self.pb1_open.pop(symbol)
                event.update(end_mono=at,confirmed_gap_sec=confirmed,
                    classification="HARD_EVALUATION_GAP" if confirmed>60 else "RESULT_EVIDENCE_DELAY")
                self.pb1_history.append(event)
            self.pb1_valid[symbol]=(life,at)
        self._measure_pb1(now)

    def _reap(self,terminate=False):
        if self.child is None:return True
        if terminate and self.child.is_alive():
            self.child.terminate();self.child.join(0.05)
            if self.child.is_alive():self.child.kill()
        self.child.join(0.05)
        if self.child.is_alive():return False
        self.child=None
        if self.receiver is not None:
            self.receiver.close();self.receiver=None
        return True

    def _measure(self,now,*,valid_at=None):
        begin=self.first if self.last_valid is None else self.last_valid
        gap=max(0.,(valid_at if valid_at is not None else now)-begin)
        self.max_gap=max(self.max_gap,gap)
        if gap>60 and self.open_gap is None:
            self.open_gap={"start_mono":begin,"first_detected_mono":now}
        if self.open_gap is not None:
            self.open_gap["max_observed_gap_sec"]=max(gap,self.open_gap.get("max_observed_gap_sec",0.))
            if valid_at is not None:
                self.open_gap.update(end_mono=valid_at,confirmed_gap_sec=gap,
                    classification="EVALUATION_GAP_CONFIRMED" if gap>60 else "RESULT_EVIDENCE_DELAY")
                self.violations.append(self.open_gap);self.open_gap=None

    def _observe(self,result,now):
        self.last_result=result;self.unknown=True
        pb1=result.get("pb1_protection") if isinstance(result,dict) else None
        pb1_valid=None
        if (isinstance(pb1,dict) and pb1.get("scope")=="PB1_HARD_STOP_ONLY"
                and pb1.get("order_authorized") is False
                and all(isinstance(row,dict) and row.get("order_authorized") is False
                    and row.get("decision") in {"HARD_STOP_SIGNAL","NO_HARD_STOP_SIGNAL"}
                    and isinstance(row.get("evaluated_mono"),(int,float))
                    and self.started<=row["evaluated_mono"]<=now
                    for row in pb1.get("rows",[]))):
            self.pb1_last=pb1
            self._observe_pb1(pb1,now)
            pb1_valid=pb1
            logger.info("[PB1_PROTECTION][RECOVERY_HARD_ONLY] status=%s assessed=%d unknown=%d wake=%s order_authorized=0",
                pb1.get("status"), len(pb1.get("rows",[])),len(pb1.get("unknown_symbols",[])),int(pb1.get("wake_requested") is True))
        if isinstance(result,dict) and result.get("status")=="VALID_EVALUATION":
            observed=result.get("evaluated_mono")
            if (isinstance(observed,(int,float)) and math.isfinite(observed)
                    and self.started<=observed<=now
                    and (self.last_valid is None or self.last_valid<observed)
                    and result.get("order_authorized") is False
                    and result.get("strategy_owner")=="TQQQ_INFINITE"
                    and result.get("decision") in {"HOLD","SELL_SIGNAL"}):
                self._measure(now,valid_at=observed)
                self.last_valid=observed;self.unknown=False
                logger.info("[TQQQ_PROTECTION][READ_ONLY_EVALUATED] decision=%s wake=%s qty=%s order_authorized=0",
                    result["decision"],int(result.get("wake_requested") is True),result.get("proposed_qty"))
                return result
        logger.warning("[TQQQ_PROTECTION][READ_ONLY_UNKNOWN] reason=%s order_authorized=0",
                       result.get("reason","UNKNOWN") if isinstance(result,dict) else "UNKNOWN")
        # Valid PB1 hard-stop observation is separate from TQQQ UNKNOWN.
        return {"pb1_protection":pb1_valid} if pb1_valid is not None else None

    def poll(self, *, enabled=True):
        now=self.clock();result=None
        if enabled and not self.active:
            self.active=True;self.first=now;self.last_valid=None
            self.pb1_started={};self.pb1_valid={};self.pb1_retired=set()
            self.pb1_previous_roster=None
            self.next_due=now;self.unknown=True
        elif not enabled and self.active:
            self._measure(now)
            if self.open_gap is not None:
                self.open_gap.update(end_mono=now,classification="RECOVERY_ENDED_UNVERIFIED")
                self.violations.append(self.open_gap);self.open_gap=None
            self._measure_pb1(now)
            for symbol,event in self.pb1_open.items():
                event.update(end_mono=now,classification="RECOVERY_ENDED_UNVERIFIED")
                self.pb1_history.append(event)
            self.pb1_open={}
            self.active=False
        if self.child is not None:
            if not enabled:self._reap(terminate=True)
            elif now-self.started>=self.timeout:
                self._observe(_unknown("READ_ONLY_DEADLINE_OR_EXIT"),now)
                self._reap(terminate=True)
            elif self.receiver is not None and self.receiver.poll(0):
                try:result=self._observe(self.receiver.recv(),now)
                except (EOFError,OSError,ValueError):
                    self._observe(_unknown("READ_ONLY_IPC_FAILED"),now)
                self._reap(terminate=True)
            elif not self.child.is_alive():
                self._observe(_unknown("READ_ONLY_DEADLINE_OR_EXIT"),now)
                self._reap(terminate=True)
        if enabled and self.child is None and now>=self.next_due:
            self.last_attempt=now
            self.next_due=now+self.interval
            receiver,sender=self.ctx.Pipe(duplex=False)
            child=self.ctx.Process(target=_worker,args=(sender,self.trade_date,self.scope),daemon=True)
            try:
                child.start();self.child=child;self.receiver=receiver;self.started=now;self.starts+=1
            except Exception:
                receiver.close();self._observe(_unknown("READ_ONLY_WORKER_START_FAILED"),now)
            finally:sender.close()
        if self.active:
            self._measure(now)
            self._measure_pb1(now)
        return result

    def report(self):
        now=self.clock()
        if self.active:
            self._measure(now)
            self._measure_pb1(now)
        return {"scope":"TQQQ_RECOVERY_ONLY","status":"VIOLATION" if self.open_gap else
                "INACTIVE" if not self.active else "UNKNOWN_INPUT" if self.unknown else "VALID_EVALUATION",
                "input_unknown":self.unknown,
                "last_valid_mono":self.last_valid,"max_observed_gap_sec":self.max_gap,
                "active_violation":self.open_gap,"history":list(self.violations),"read_attempts":self.starts,
                "order_authorized":False,"normal_market_coverage":"NOT_ASSESSED",
                "pb1_hard_stop_recovery":{**(self.pb1_last or {"scope":"PB1_HARD_STOP_ONLY","status":"NOT_ASSESSED","full_protection":"NOT_ASSESSED"}),
                    "max_observed_gap_sec":self.pb1_max_gap,"max_confirmed_gap_sec":self.pb1_max_confirmed_gap,"active_violations":list(self.pb1_open.values()),
                    "history":list(self.pb1_history),"last_valid_lifecycle":dict(self.pb1_valid)}}

    def close(self):
        self.poll(enabled=False)
        if not self._reap(terminate=True):self.unknown=True
        return self.report()
