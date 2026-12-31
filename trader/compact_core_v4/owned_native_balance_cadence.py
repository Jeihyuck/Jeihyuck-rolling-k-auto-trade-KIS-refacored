"""Owned periodic native account balance refresh, isolated source only.

No new broker adapter, order authority or fabricated timestamp. One ordinary
account source callback is independently scheduled from protection, receipt
and boundary workers. The durable physical arbiter in IsolatedBalancePoll
is also shared by Stage4; an old blocked callback is never replaced by TTL.
"""
from datetime import datetime,timedelta
from math import isfinite
from threading import Lock,current_thread
from time import monotonic

from .kr_session_runtime import IsolatedKRSessionRuntime
from .us_prepared_session import IsolatedPreparedUSSessionRuntime
from .balance_poll import AccountCustodyRefreshResult,IsolatedBalancePoll
from .recovery_sources import OriginalBalance

_MIN_INTERVAL=5.
_MAX_INTERVAL=15.
_TTL=timedelta(seconds=30)


class IsolatedOwnedNativeBalanceCadence:
    """Explicit same-runtime source, bound to exactly one owned driver.

    Hints are never current custody authorization: a receipt, revision,
    writer or newer balance generation may invalidate them before use.
    The existing runtime/gateway/pre-I/O checks remain sole authority.
    """
    def __init__(self,*,runtime,read_balance,interval=10.,initial_delay=1.,clock=monotonic,initial_pb1_capacity_per_symbol=None,read_sell_book=None,read_sell_cash=None,zero_source_enabled=False):
        if (type(runtime) not in (IsolatedKRSessionRuntime,IsolatedPreparedUSSessionRuntime)
                or runtime._gateway.engine.dialect.name!="postgresql" or not callable(read_balance) or not callable(clock)
                or type(interval) not in (int,float) or not isfinite(interval) or not _MIN_INTERVAL<=interval<=_MAX_INTERVAL
                or type(initial_delay) not in (int,float) or not isfinite(initial_delay) or not 0<=initial_delay<=5
                or type(zero_source_enabled) is not bool
                or zero_source_enabled and (runtime._scope.market!="US" or not callable(read_sell_book))
                or read_sell_cash is not None and (runtime._scope.market!="US" or not callable(read_sell_book) or not callable(read_sell_cash))
                or read_sell_book is not None and not (zero_source_enabled or read_sell_cash is not None)
                or initial_pb1_capacity_per_symbol is not None and (type(initial_pb1_capacity_per_symbol) is not int or not 1<=initial_pb1_capacity_per_symbol<=2_147_483_647)):
            raise ValueError("exact isolated native balance source and bounded cadence required")
        self._rt=runtime;self._source=read_balance;self._clock=clock;self._interval=float(interval)
        self._initial_delay=float(initial_delay)
        self._owner=None;self._active=Lock();self._guard=Lock()
        self._next=None;self._last_end=None;self._notice=0
        self._last_success=False;self._last_status="NOT_STARTED"
        self._observed=None;self._token=None;self._hints={};self._calls=0
        self._elapsed_ms=None;self._admissions=();self._admission_thread=None
        self._initial_pb1_capacity_per_symbol=initial_pb1_capacity_per_symbol
        self._legacy_observer=None;self._legacy_balance=None
        self._sell_book_source=read_sell_book;self._sell_cash_source=read_sell_cash
        self._sell_cash_status="DISABLED" if read_sell_cash is None else "NOT_STARTED"
        self._sell_cash_calls=0;self._sell_book_calls=0;self._sell_book_status="DISABLED" if read_sell_book is None else "NOT_STARTED"
        self._sell_book_due=None;self._sell_book_last=None;self._sell_book_ready=None;self._sell_account_active=False
        self._zero_source_enabled=zero_source_enabled;self._zero_status="NOT_STARTED" if zero_source_enabled else "DISABLED"

    def _bind(self,owner):
        with self._guard:
            if self._owner is not None or owner._rt is not self._rt:return False
            self._owner=owner
            return True

    def _register_legacy_observer(self,observer,owner):
        from .owned_legacy_v2_observer import IsolatedOwnedLegacyV2Observer
        with self._guard:
            if (type(observer) is not IsolatedOwnedLegacyV2Observer or self._legacy_observer is not None
                    or owner is not self._owner or self._rt._scope.market!="US" or observer._rt is not self._rt):
                return False
            self._legacy_observer=observer;return True

    def _legacy_observation_source(self,observer,owner):
        # Immutable original source from this exact account callback.
        # No timestamp reset, new GET, or custody authority.
        with self._guard:
            if observer is not self._legacy_observer or owner is not self._owner:return None
            return self._legacy_balance

    def _source_clock(self):
        return (self._rt._protection.clock() if self._rt._scope.market=="KR" else self._rt._gate.clock())

    @staticmethod
    def _finite(v):return type(v) in (int,float) and isfinite(v)

    def note_current_receipt(self,owner):
        """Coalesce applied receipts; gateway revision fences stale hints now.

        Advancing a healthy next poll never bypasses minimum interval or
        a failed/active source retry horizon. No source/DB call here.
        """
        with self._guard:
            if owner is not self._owner:return
            self._notice+=1
            self._legacy_balance=None
            self._sell_book_ready=None
            if self._sell_book_last is not None and self._sell_book_due is not None and self._sell_book_status in ("NO_ELIGIBLE_TERMINAL_SELL","SELL_BOOK_READY"):
                self._sell_book_due=min(self._sell_book_due,self._sell_book_last+_MIN_INTERVAL)
            if self._last_success and self._last_end is not None and self._next is not None:
                self._next=min(self._next,self._last_end+_MIN_INTERVAL)

    @property
    def sell_book_enabled(self):return self._sell_book_source is not None

    def _book_owner(self,owner):
        return (self._sell_book_source is not None and owner is self._owner and owner._rt is self._rt
            and owner._threads.get("native_sell_cash_book") is current_thread() and owner._owned_balance_active())

    def _book_durable_owner(self,owner):
        # This query happens only on independent book lane, never while
        # taking the physical account balance lease. No registry lock is
        # held across original source I/O.
        if not self._book_owner(owner):return False
        try:
            r=owner._coordinator.registry;sup=owner._bridge._supervisor
            return r.is_current(sup.owner,credential_fingerprint=owner._coordinator.fingerprint) and self._book_owner(owner)
        except Exception:return False

    def step_sell_book(self,owner):
        """Only exact spawned source lane; never holds the balance lease."""
        if not self._book_owner(owner):return "SELL_BOOK_SESSION_FENCED"
        start=self._clock()
        if not self._finite(start):return "SELL_BOOK_CLOCK_UNPROVEN"
        with self._guard:
            if self._sell_book_due is None:self._sell_book_due=start+self._initial_delay
            if self._sell_account_active:return "SELL_BOOK_ACCOUNT_IN_PROGRESS"
            if start<self._sell_book_due:return "SELL_BOOK_NOT_DUE"
            notice=self._notice;old=self._sell_book_ready
        from .owned_intraday_sell_cash import discover,_book_valid,_ReadyBook
        status="NO_ELIGIBLE_TERMINAL_SELL";ready=None
        try:
            if old is not None and old.receipt_notice==notice and self._source_clock()<old.book.observed_at+_TTL:
                ready=old;status="SELL_BOOK_READY"
            else:
                candidate=None
                if self._zero_source_enabled:
                    from .us_owned_zero_custody import discover_zero
                    candidate=discover_zero(self._rt)
                    if candidate is not None:status="TERMINAL_ZERO_BOOK_DUE"
                if candidate is None and self._sell_cash_source is not None:candidate,status=discover(self._rt)
                if candidate is not None:
                    if not self._book_durable_owner(owner):status="SELL_BOOK_DURABLE_OWNER_UNPROVEN"
                    else:
                        with self._guard:
                            if self._notice!=notice or self._sell_account_active:return "SELL_BOOK_RECHECK"
                            self._sell_book_calls+=1
                        begun=self._source_clock();book=self._sell_book_source(self._rt._scope);ended=self._source_clock()
                        if self._book_durable_owner(owner) and _book_valid(self._rt,candidate,book,begun,ended):
                            ready=_ReadyBook(candidate,book,begun,ended,notice);status="SELL_BOOK_READY"
                        else:status="SELL_BOOK_SOURCE_UNPROVEN"
        except Exception:status="SELL_BOOK_SOURCE_UNPROVEN"
        finish=self._clock();owned=self._book_owner(owner)
        with self._guard:
            if not self._finite(finish) or finish<start:self._sell_book_due=float("inf");ready=None
            else:self._sell_book_last=finish;self._sell_book_due=finish+self._interval
            if (not owned or self._notice!=notice or self._sell_account_active
                    or old is not None and ready is old and self._sell_book_ready is not old):
                ready=None;status="SELL_BOOK_OWNER_OR_RECEIPT_FENCED"
            self._sell_book_ready=ready;self._sell_book_status=status
            # Healthy balance cadence may use its next normal due slot,
            # never start a second account callback or shorten failure pacing.
            if ready is not None and self._last_success and self._last_end is not None and self._next is not None:
                self._next=min(self._next,self._last_end+_MIN_INTERVAL)
        return status

    def _take_sell_book(self,owner):
        with self._guard:ready=self._sell_book_ready;notice=self._notice
        if ready is None:return None
        # No DB discovery under the physical account lease. The book
        # lane already captured exact candidate; receipt notice invalidates
        # the ready book and the final writer-locked cash kernel repeats the
        # complete candidate/terminal/source proof before any cash update.
        now=self._source_clock()
        with self._guard:
            if (ready is not self._sell_book_ready or notice!=self._notice or self._sell_account_active):return None
            self._sell_book_ready=None
            if (ready.receipt_notice!=notice or not ready.book.observed_at<=now<ready.book.observed_at+_TTL):
                self._sell_book_status="SELL_BOOK_STALE_OR_RECEIPT_CHANGED";return None
            self._sell_account_active=True
        if not owner._owned_balance_active():
            with self._guard:self._sell_account_active=False
            return None
        return ready

    def step(self,owner):
        if owner is not self._owner or not owner._owned_balance_active():return "BALANCE_SESSION_FENCED"
        if self._rt._scope.market=="US" and owner._threads.get("native_balance") is not current_thread():
            return "BALANCE_SESSION_FENCED"
        if not self._active.acquire(blocking=False):return "BALANCE_CADENCE_BUSY"
        try:
            start=self._clock()
            if not self._finite(start):return "BALANCE_CADENCE_CLOCK_UNPROVEN"
            with self._guard:
                if self._next is None:self._next=start+self._initial_delay
                if start<self._next:return "BALANCE_CADENCE_NOT_DUE"
                notice=self._notice;before=self._calls
            if not owner._owned_balance_active():return "BALANCE_SESSION_FENCED"
            raw=[];sell_capture=[];zero_capture=[];sell_status=["DISABLED" if self._sell_cash_source is None else "NOT_ELIGIBLE"]
            def read(scope):
                if scope!=self._rt._scope or not owner._owned_balance_active():return None
                with self._guard:self._calls+=1
                # This is the only native source invocation, guarded by
                # existing durable original account physical ownership.
                ready=self._take_sell_book(owner) if self._sell_book_source is not None else None
                if ready is None:
                    if self._sell_cash_source is not None:
                        with self._guard:sell_status[0]=self._sell_book_status
                    value=self._source(scope)
                    if self._zero_source_enabled:
                        from .us_owned_zero_custody import OwnedUSZeroBalance
                        # External adapter cannot inject an internal ready
                        # zero bundle; only this owned worker may construct it.
                        if type(value) is OwnedUSZeroBalance:return None
                else:
                    from .us_owned_zero_custody import _ZeroCandidate,OwnedUSZeroBalance
                    if type(ready.candidate) is _ZeroCandidate:
                        if not self._zero_source_enabled or not owner._owned_balance_active():return None
                        begun=self._source_clock();account=self._source(scope);ended=self._source_clock()
                        if type(account) is not OriginalBalance:return None
                        value=OwnedUSZeroBalance(account,ready.book,ready,begun,ended)
                        zero_capture.append(ready)
                    else:
                        # One alternate ACCOUNT callback only, after independently
                        # captured original book. No physical lease during book.
                        if self._sell_cash_source is None or not owner._owned_balance_active():return None
                        from .owned_intraday_sell_cash import OwnedIntradaySellCashAccount,OwnedIntradaySellCashSource
                        begun=self._source_clock()
                        with self._guard:self._sell_cash_calls+=1
                        sell_status[0]="SELL_CASH_ORIGINAL_SOURCE_UNPROVEN"
                        pair=self._sell_cash_source(scope)
                        ended=self._source_clock()
                        if type(pair) is not OwnedIntradaySellCashAccount:return None
                        sell_capture.append((ready,OwnedIntradaySellCashSource(ready.book,pair.balance,pair.broker),begun,ended))
                        value=pair.balance
                if not owner._owned_balance_active():return None
                with self._guard:
                    if self._legacy_observer is not None:
                        if self._zero_source_enabled and zero_capture:raw.append(value.account)
                        else:raw.append(value)
                return value
            self._admission_thread=current_thread()
            try:
                if self._rt._scope.market=="US":
                    result=self._rt.refresh_pb1_balance_source(read_balance=read,_owned_admission=(self,owner))
                    # Zero ordinary holdings never calls the original source
                    # in the existing custody handoff. A registered missing-
                    # only read-only observer uses that SAME physical poll
                    # once, with no per-symbol custody installation.
                    with self._guard:legacy=self._legacy_observer
                    if (type(result) is AccountCustodyRefreshResult and result.source_status=="BALANCE_NO_ORDINARY_HOLDINGS"
                            and not raw and legacy is not None and owner._owned_balance_active()
                            and any(legacy._missing_only(s) for s in self._rt.verified_workset.holding_proof.legacy_unbound_symbols)):
                        polled=IsolatedBalancePoll(self._rt._gateway,self._rt._gate.clock).poll(
                            scope=self._rt._scope,writer_term=self._rt._writer_term,read_balance=read)
                        result=AccountCustodyRefreshResult(polled.status,retry_after_seconds=polled.retry_after_seconds,
                            new_holding_admissions=result.new_holding_admissions,source_observed_at=(polled.balance.observed_at if polled.balance is not None else None),
                            source_token=polled.source_token)
                else:
                    result=self._rt.refresh_pb1_balance_source(read_balance=read)
            except Exception:
                result=AccountCustodyRefreshResult("BALANCE_CADENCE_SOURCE_UNPROVEN",retry_after_seconds=_MIN_INTERVAL)
            if type(result) is not AccountCustodyRefreshResult:
                result=AccountCustodyRefreshResult("BALANCE_CADENCE_SOURCE_UNPROVEN",retry_after_seconds=_MIN_INTERVAL)
            if len(sell_capture)==1:
                from .owned_intraday_sell_cash import commit
                if owner._owned_balance_active():
                    sell_status[0]=commit(self,owner,result,*sell_capture[0])
                else:sell_status[0]="SELL_CASH_OWNER_FENCED"
            end=self._clock()
            try:now=self._source_clock()
            except Exception:now=None
            valid_clock=self._finite(end) and end>=start
            owner_current=owner._owned_balance_active()
            try:valid_source=(owner_current and type(result) is AccountCustodyRefreshResult and result.source_status=="BALANCE_SOURCE_VERIFIED"
                and isinstance(result.source_observed_at,datetime) and isinstance(now,datetime)
                and result.source_observed_at.tzinfo is not None and now.tzinfo is not None
                and result.source_observed_at<=now<result.source_observed_at+_TTL
                and isinstance(result.source_token,str) and len(result.source_token)==32
                and all(x in "0123456789abcdef" for x in result.source_token))
            except (ValueError,TypeError,AttributeError,ArithmeticError):valid_source=False
            with self._guard:
                if self._zero_source_enabled:
                    self._zero_status=(dict(result.outcomes).get(zero_capture[0].candidate.symbol,result.source_status)
                        if zero_capture and owner_current else "ZERO_OWNER_FENCED" if not owner_current else "NO_READY_ZERO_BOOK")
                if self._sell_cash_source is not None:
                    self._sell_cash_status=("SELL_CASH_COMMITTED_OWNER_FENCED" if sell_status[0]=="SELL_CASH_REFRESHED_NO_ORDER_AUTHORITY"
                        and not owner_current else sell_status[0])
                self._last_status=("BALANCE_OWNER_FENCED_AFTER_RETURN" if not owner_current else
                    "BALANCE_SOURCE_VERIFIED_BUT_EXPIRED" if result.source_status=="BALANCE_SOURCE_VERIFIED" and not valid_source else result.source_status)
                self._elapsed_ms=(end-start)*1000 if valid_clock else None
                self._last_end=end if valid_clock else None
                self._admissions=result.new_holding_admissions if owner_current else ()
                # A newer complete source replaces hints, even when a held
                # symbol is missing. Failed actual reads never refresh age.
                if valid_source:
                    self._hints=dict(result.snapshots);self._observed=result.source_observed_at;self._token=result.source_token
                    self._legacy_balance=((result.source_token,raw[0]) if self._notice==notice and len(raw)==1
                        and type(raw[0]) is OriginalBalance and raw[0].observed_at==result.source_observed_at else None)
                elif not owner_current or result.source_status not in ("BALANCE_READ_ACTIVE","BALANCE_RETRY_DEFERRED") or self._calls!=before:
                    self._hints={};self._observed=None;self._token=None;self._legacy_balance=None
                self._last_success=owner_current and (valid_source or result.source_status=="BALANCE_NO_ORDINARY_HOLDINGS")
                if not valid_clock:self._next=float("inf")
                elif self._last_success:
                    self._next=end+(_MIN_INTERVAL if self._notice!=notice else self._interval)
                else:
                    retry=result.retry_after_seconds
                    delay=max(1.,float(retry)) if self._finite(retry) and retry>0 else _MIN_INTERVAL
                    # A physical callback has no known finish horizon. A
                    # paced denial-only recheck never starts overlapping I/O.
                    # True failure/circuit retry horizons are never shortened.
                    if result.source_status=="BALANCE_READ_ACTIVE":delay=min(_MIN_INTERVAL,delay)
                    self._next=end+delay
                return self._last_status
        finally:
            self._admission_thread=None
            with self._guard:
                self._sell_account_active=False
            self._active.release()

    def snapshot_hint(self,symbol):
        """Read candidate ID only if its original source timestamp is alive.

        No DB, no new source call, no order authority, no stale timestamp
        reset. A fill/term/owner/source change still requires final gateway
        checks; a hint cannot substitute for exact fresh custody.
        """
        with self._guard:
            owner=self._owner;observed=self._observed;hint=self._hints.get(symbol)
        if owner is None or hint is None or observed is None or not owner._owned_balance_active():return None
        try:
            now=self._source_clock()
            if not observed<=now<observed+_TTL:return None
        except (ValueError,TypeError,AttributeError,ArithmeticError):return None
        return hint

    def health(self):
        with self._guard:
            owner=self._owner;observed=self._observed;symbols=tuple(sorted(self._hints))
            result=dict(status=self._last_status,native_callbacks=self._calls,
                original_observed_at=observed.isoformat() if observed is not None else None,
                snapshot_hint_symbols=symbols,elapsed_ms=self._elapsed_ms,new_holding_admissions=self._admissions,
                next_due_monotonic=self._next if self._finite(self._next) else None,receipt_notice=self._notice,
                sell_cash_status=self._sell_cash_status,sell_cash_source_callbacks=self._sell_cash_calls,
                sell_book_status=self._sell_book_status,sell_book_source_callbacks=self._sell_book_calls,
                sell_book_due_monotonic=self._sell_book_due if self._finite(self._sell_book_due) else None,
                zero_custody_status=self._zero_status,
                note="historical candidate snapshot hints only; final account/quote/order fences remain authoritative")
        try:
            current=(owner is not None and owner._owned_balance_active() and observed is not None
                and observed<=self._source_clock()<observed+_TTL)
        except (ValueError,TypeError,AttributeError,ArithmeticError):current=False
        result["hint_scope_current"]=current
        result["usable_hint_symbols"]=symbols if current else ()
        return result
