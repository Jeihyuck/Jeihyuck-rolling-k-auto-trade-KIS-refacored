"""Owned, isolated missing-only US V2 hard-stop observation.

This lane cannot claim, reserve, arm or dispatch. A history/book callback
does not read balance: it consumes the exact full native balance already
obtained by the shared owned physical account cadence. The current durable
generation is independently verified before and after history retrieval.
"""
from dataclasses import dataclass
from datetime import datetime,timedelta
from hashlib import sha256
import json
from math import isfinite
from threading import Lock,current_thread
from time import monotonic
import sqlalchemy as sa

from .balance_custody_evidence import account_source_digest
from .decision_events import Lane,ClockSource
from .holding_ownership import HoldingProof
from .owned_native_balance_cadence import IsolatedOwnedNativeBalanceCadence
from .recovery_sources import OriginalBalance
from .us_legacy_v2_observation import LegacyV2History,LegacyHardStopObservation,MAX_AGE,MAX_QUOTE_AGE
from .us_prepared_session import IsolatedPreparedUSSessionRuntime

_BALANCE_AGE=timedelta(seconds=30)

@dataclass(frozen=True)
class LegacyOriginalHistoryBooks:
    history: LegacyV2History
    books: tuple

class IsolatedOwnedLegacyV2Observer:
    """Explicit same-runtime US-only worker, diagnostic observations only."""
    def __init__(self,*,runtime,balance_cadence,read_history_books,interval=5.,clock=monotonic):
        if (type(runtime) is not IsolatedPreparedUSSessionRuntime
                or runtime._gateway.engine.dialect.name!="postgresql"
                or type(balance_cadence) is not IsolatedOwnedNativeBalanceCadence
                or balance_cadence._rt is not runtime or not callable(read_history_books)
                or not callable(clock) or type(interval) not in (int,float)
                or not isfinite(interval) or not 5<=interval<=15):
            raise ValueError("exact isolated US native original evidence source required")
        self._rt=runtime;self._balance=balance_cadence;self._read=read_history_books
        self._interval=float(interval);self._clock=clock;self._guard=Lock()
        self._owner=None;self._due={};self._last={};self._cursor=""
        self._calls=0;self._active_symbol=None;self._completed={}

    def _bind(self,owner):
        with self._guard:
            if self._owner is not None or owner._rt is not self._rt or owner._balance_cadence is not self._balance:
                return False
            if not self._balance._register_legacy_observer(self,owner):return False
            self._owner=owner;return True

    def _active_at(self,owner,*,started):
        # Exact active thread and local owner snapshot. One source clock read
        # before local locks; include actual elapsed in final expiry checks.
        if owner is not self._owner or owner._threads.get("legacy_v2_observer") is not current_thread():return None
        try:now=owner._source_clock()
        except Exception:return None
        if not isinstance(now,datetime) or now.tzinfo is None:return None
        with owner._guard:
            token=owner._driver_token
            active=(owner._state=="ACTIVE_THREADS" and token is not None and not owner._stop.is_set()
                and owner._threads.get("legacy_v2_observer") is current_thread())
        if not active:return None
        with owner._coordinator._lock:
            active=(token is owner._coordinator._driver_token and owner._coordinator.bridge is owner._bridge
                and owner._coordinator.supervisor is owner._bridge._supervisor)
        if not active:return None
        sup=owner._bridge._supervisor
        if not sup.gate.is_current(sup.owner) or owner._stop.is_set():return None
        finish=monotonic()
        try:
            effective=now+timedelta(seconds=max(0.,finish-started))
            if not self._rt._protection_gate.window.allows(self._rt._scope,Lane.PB1_PROTECTION,effective):return None
            return effective
        except (ValueError,TypeError,ArithmeticError):return None

    def _missing_only(self,symbol):
        h=self._rt.verified_workset.holding_proof
        return (type(h) is HoldingProof and h.scope==self._rt._scope and h.account_proven is True
            and symbol in h.legacy_unbound_symbols and symbol not in h.pb1_symbols and symbol not in h.infinite_symbols
            and "*" not in dict(h.blocked) and tuple(r for s,r in h.blocked if s==symbol)==("OWNER_OR_LIFECYCLE_UNPROVEN",))

    def _balance_current(self,owner,shared,symbol):
        if shared is None or self._balance._legacy_observation_source(self,owner) is not shared:return False
        token,balance=shared
        rt=self._rt;g=rt._gateway;scope=rt._scope;term=rt._writer_term
        if type(balance) is not OriginalBalance:return False
        account=sha256(scope.account.encode()).hexdigest()
        key=dict(market="US",account=account);p=g.balance_poll_state;w=g.writer;b=g.binding
        try:
            digest=account_source_digest(scope,term,token,balance.observed_at.isoformat(),balance.rows_sha256)
            roster=dict(observed=balance.observed_at.isoformat(),rows_sha256=balance.rows_sha256,
                rows=[[r.symbol,r.holding,r.orderable] for r in balance.rows])
            with g.engine.connect() as db:
                current=db.execute(sa.select(p,sa.exists(sa.select(b.c.symbol).where(g._where(b,{**key,"epoch":scope.epoch,"symbol":symbol}))).label("legacy_binding_present")).select_from(p.join(w,sa.and_(p.c.market==w.c.market,p.c.account==w.c.account)))
                    .where(g._where(p,key),w.c.epoch==scope.epoch,w.c.term==term)).mappings().one_or_none()
            if current is None:return False
            if (current["legacy_binding_present"] is not False or current["verified_token"]!=token or current["verified_source_digest"]!=digest
                    or current["failures"]!=0 or current["next_ms"]!=0
                    or any(current[k] is not None for k in ("active_token","lease_until_ms","physical_token",
                        "physical_epoch","physical_term","physical_kind","physical_process_owner"))
                    or json.dumps(current["verified_roster"],sort_keys=True,allow_nan=False)!=json.dumps(roster,sort_keys=True,allow_nan=False)):
                return False
            if self._balance._legacy_observation_source(self,owner) is not shared:return False
            now=self._active_at(owner,started=monotonic())
            return (now is not None and balance.observed_at<=now<balance.observed_at+_BALANCE_AGE
                and balance.verified(market="US",account_scope=account,epoch=scope.epoch,trade_date=scope.trading_date,
                    started=now-_BALANCE_AGE,ended=now))
        except (ValueError,TypeError,AttributeError,ArithmeticError,KeyError,sa.exc.SQLAlchemyError):return False

    def _quote(self,owner,symbol,now):
        if now is None:return None
        rt=self._rt;sup=owner._bridge._supervisor
        q=rt._native_quote_fence.read_bound_observation(sup.gate,sup.owner,symbol,now=now,
            max_source_age=MAX_QUOTE_AGE,max_observed_age=MAX_QUOTE_AGE,require_two_sided=False)
        return q if q is not None and q.event.clock_source==ClockSource.NATIVE_EXCHANGE else None

    def _record(self,symbol,status,observation=None):
        with self._guard:
            self._last[symbol]=(status,observation,monotonic())
        return status

    def step(self,owner):
        if self._active_at(owner,started=monotonic()) is None:return "LEGACY_OWNER_FENCED"
        h=self._rt.verified_workset.holding_proof
        names=sorted(s for s in h.legacy_unbound_symbols if self._missing_only(s))
        if not names:return "NO_MISSING_ONLY_LEGACY"
        now_mono=self._clock()
        if type(now_mono) not in (int,float) or not isfinite(now_mono):return "LEGACY_CADENCE_CLOCK_UNPROVEN"
        with self._guard:
            names=sorted(names,key=lambda s:(s<=self._cursor,s))
            symbol=next((s for s in names if now_mono>=self._due.get(s,0.)),None)
            if symbol is None:return "LEGACY_NOT_DUE"
            self._cursor=symbol;self._due[symbol]=now_mono+self._interval
        if symbol not in owner._symbols:return self._record(symbol,"LEGACY_SUBSCRIPTION_MISSING")
        shared=self._balance._legacy_observation_source(self,owner)
        if not self._balance_current(owner,shared,symbol):return self._record(symbol,"LEGACY_BALANCE_UNPROVEN")
        source_now=self._active_at(owner,started=monotonic())
        quoted=self._quote(owner,symbol,source_now)
        if quoted is None:return self._record(symbol,"LEGACY_NATIVE_QUOTE_UNPROVEN")
        route=(quoted.event.generation,quoted.event.sequence,shared[0])
        with self._guard:
            if self._completed.get(symbol)==route:return "LEGACY_SAME_NATIVE_EVENT"
            self._active_symbol=symbol;self._calls+=1
        try:
            # Only original history and dated book pages. No estimate,
            # account source, economic mutation or delegated order callback.
            evidence=self._read(self._rt._scope,symbol)
            if type(evidence) is not LegacyOriginalHistoryBooks:return self._record(symbol,"LEGACY_HISTORY_BOOK_UNPROVEN")
            if not self._missing_only(symbol) or not self._balance_current(owner,shared,symbol):
                return self._record(symbol,"LEGACY_SOURCE_SUPERSEDED")
            sup=owner._bridge._supervisor
            before_eval=self._quote(owner,symbol,self._active_at(owner,started=monotonic()))
            if before_eval is None:return self._record(symbol,"LEGACY_NATIVE_QUOTE_UNPROVEN")
            result=self._rt.observe_legacy_pb1_hard_stop(symbol=symbol,history=evidence.history,books=evidence.books,
                balance=shared[1],gate=sup.gate,owner=sup.owner,native_price_field="bid",max_quote_age=MAX_QUOTE_AGE)
            if (type(result) is not LegacyHardStopObservation or result.full_protection_assessed or result.order_authorized
                    or not self._missing_only(symbol) or not self._balance_current(owner,shared,symbol)):
                return self._record(symbol,"LEGACY_SOURCE_SUPERSEDED")
            final_started=monotonic()
            now=self._active_at(owner,started=final_started)
            q=self._quote(owner,symbol,now)
            if (result.status=="HARD_STOP_OBSERVED" and (q is None or q!=before_eval or result.quote_clock!="NATIVE_EXCHANGE"
                    or result.quote_source_at!=q.event.source_at or result.quote_observed_at!=q.event.observed_at
                    or owner._stop.is_set() or not sup.gate.is_event_current(sup.owner,q.event))):
                return self._record(symbol,"LEGACY_NATIVE_QUOTE_SUPERSEDED")
            if result.status=="HARD_STOP_OBSERVED":
                return self._publish_historical(owner,symbol,shared,q,result,now,evidence,final_started)
            return self._record(symbol,result.status)
        except Exception:
            return self._record(symbol,"LEGACY_HISTORY_BOOK_UNPROVEN")
        finally:
            end=self._clock()
            with self._guard:
                self._active_symbol=None
                self._due[symbol]=max(self._due[symbol],end+self._interval) if type(end) in (int,float) and isfinite(end) else float("inf")

    def _publish_historical(self,owner,symbol,shared,q,result,now,evidence,final_started):
        # The durable account check just completed is a last-confirmed read
        # snapshot, not a cross-process atomic authority. Serialize only
        # local stop/owner, exact publisher event and cached raw source
        # publication; no external clock, DB, network or callback under locks.
        sup=owner._bridge._supervisor;gate=sup.gate
        with owner._guard:
            token=owner._driver_token
            if (owner._state!="ACTIVE_THREADS" or token is None or owner._stop.is_set()
                    or owner._threads.get("legacy_v2_observer") is not current_thread()):
                return self._record(symbol,"LEGACY_SOURCE_SUPERSEDED")
            with owner._coordinator._lock:
                if (token is not owner._coordinator._driver_token or owner._coordinator.bridge is not owner._bridge
                        or owner._coordinator.supervisor is not sup):
                    return self._record(symbol,"LEGACY_SOURCE_SUPERSEDED")
                with gate._lock:
                    if not gate.is_event_current(sup.owner,q.event):return self._record(symbol,"LEGACY_NATIVE_QUOTE_SUPERSEDED")
                    with self._balance._guard:
                        if self._balance._legacy_balance is not shared:return self._record(symbol,"LEGACY_SOURCE_SUPERSEDED")
                        with self._guard:
                            def denied(status):
                                self._last[symbol]=(status,None,monotonic());return status
                            final=now+timedelta(seconds=max(0.,monotonic()-final_started))
                            if (owner._stop.is_set() or not self._rt._protection_gate.window.allows(self._rt._scope,Lane.PB1_PROTECTION,final)
                                    or not self._missing_only(symbol) or not shared[1].observed_at<=final<shared[1].observed_at+_BALANCE_AGE
                                    or not q.event.source_at<=q.event.observed_at<=final
                                    or any(not stamp<=final<=stamp+MAX_AGE for stamp in (evidence.history.captured_at,*(b.observed_at for b in evidence.books)))
                                    or final-q.event.source_at>MAX_QUOTE_AGE or final-q.event.observed_at>MAX_QUOTE_AGE):
                                return denied("LEGACY_SOURCE_SUPERSEDED")
                            latest=gate.read(self._rt._scope,symbol,now=final,max_source_age=MAX_QUOTE_AGE,
                                max_observed_age=MAX_QUOTE_AGE,require_two_sided=False)
                            if latest!=q:return denied("LEGACY_NATIVE_QUOTE_SUPERSEDED")
                            self._completed[symbol]=(q.event.generation,q.event.sequence,shared[0])
                            self._last[symbol]=(result.status,result,monotonic())
        return result.status

    def health(self):
        # Historical observations only; no I/O, source age or authority
        # assertion from this monitoring read.
        with self._guard:
            data={s:dict(status=status,hard_stop_touched=(o.hard_stop_touched if o else None),
                source_at=(o.quote_source_at.isoformat() if o else None),age_ms=(monotonic()-at)*1000)
                for s,(status,o,at) in self._last.items()}
            return dict(history_callbacks=self._calls,active_symbol=self._active_symbol,observations=data,
                full_protection_assessed=False,order_authorized=False,notice="historical last-confirmed DB/source snapshots; no current coverage or order authority")
