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
    # One fresh account balance. Force-refresh the native client, not a
    # Tick/provider cache. Parent deadline bounds all I/O.
    client=USDataProvider(offline=False)._get_client()
    balance=_one_native_balance(client.get_us_balance(force_refresh=True),scope)
    observed=time.monotonic()
    if balance is None:
        return _unknown("NATIVE_BALANCE_OR_SELLABLE_UNVERIFIED")
    proof=read_native_cycle(engine,scope)
    if _child_fence_scope("practice")!=admitted_scope:
        return _unknown("SESSION_ACCOUNT_SCOPE_CHANGED")
    pair=("TQQQ","NASDAQ")
    quotes=get_quotes_many([pair],env="practice",max_age_sec=5,timeout_sec=.2)
    quote=quotes.get(pair)
    if not isinstance(quote,dict) or not quote.get("collector_generation"):
        return _unknown("COLLECTOR_QUOTE_UNAVAILABLE")
    native={**quote,"symbol":pair[0],"exchange":pair[1],
            "asof_epoch":quote.get("received_at"),"quality":"FRESH"}
    # Fixed TP2 can be assessed without structural overlay; other stages
    # stay UNKNOWN until a fresh verified completed context is available.
    return observe_tqqq_protection(scope=scope,proof=proof,balance=balance,
        balance_observed_mono=observed,quote=native,overlay={},
        trading_date=date.fromisoformat(str(trade_date)),
        now_mono=time.monotonic(),now_epoch=time.time())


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
        self.child=None;self.receiver=None;self.started=None;self.next_due=clock()
        self.last_valid=None;self.first=clock();self.last_result=None
        self.max_gap=0.;self.violations=[];self.open_gap=None;self.starts=0
        self.unknown=True
        self.active=False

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
        return None

    def poll(self, *, enabled=True):
        now=self.clock();result=None
        if enabled and not self.active:
            self.active=True;self.first=now;self.last_valid=None
            self.next_due=now;self.unknown=True
        elif not enabled and self.active:
            self._measure(now)
            if self.open_gap is not None:
                self.open_gap.update(end_mono=now,classification="RECOVERY_ENDED_UNVERIFIED")
                self.violations.append(self.open_gap);self.open_gap=None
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
            self.next_due=now+self.interval
            receiver,sender=self.ctx.Pipe(duplex=False)
            child=self.ctx.Process(target=_worker,args=(sender,self.trade_date,self.scope),daemon=True)
            try:
                child.start();self.child=child;self.receiver=receiver;self.started=now;self.starts+=1
            except Exception:
                receiver.close();self._observe(_unknown("READ_ONLY_WORKER_START_FAILED"),now)
            finally:sender.close()
        if self.active:self._measure(now)
        return result

    def report(self):
        now=self.clock()
        if self.active:self._measure(now)
        return {"scope":"TQQQ_RECOVERY_ONLY","status":"VIOLATION" if self.open_gap else
                "INACTIVE" if not self.active else "UNKNOWN_INPUT" if self.unknown else "VALID_EVALUATION",
                "input_unknown":self.unknown,
                "last_valid_mono":self.last_valid,"max_observed_gap_sec":self.max_gap,
                "active_violation":self.open_gap,"history":list(self.violations),"read_attempts":self.starts,
                "order_authorized":False,"normal_market_coverage":"NOT_ASSESSED"}

    def close(self):
        self.poll(enabled=False)
        if not self._reap(terminate=True):self.unknown=True
        return self.report()
