"""Explicit isolated official CLOSE owner, no broker/strategy/order authority.

One monitor/source worker and one independent current-receipt worker. The
already-owned trading driver is stopped at official market close, not the
entry cutoff, last-start reserve or AM/PM boundary. A blocked old source
prevents new external CLOSE reads until exact stop/retirement. A synchronous
admitted CLOSE operation may finish while stop waits; no successor may share
its handle. Positive custody/BUY/dedicated debt is not inferred.
"""
from dataclasses import dataclass
from datetime import datetime,timedelta
from hashlib import sha256
from math import isfinite
from threading import Event,Lock,Thread,current_thread
from time import monotonic
from uuid import uuid4
from zoneinfo import ZoneInfo
import sqlalchemy as sa

from .owned_close_zero_custody import refresh_owned_close_zero,_CloseSourceOwner,_stopped,_retired,_current
from .balance_poll import IsolatedBalancePoll
from .balance_custody_evidence import account_source_digest
from .boundary_recovery import IsolatedBoundaryRecovery,RecoverySourceUnavailable
from .recovery_cadence import IsolatedRecoveryCadence
from .recovery_sources import OriginalBalance,OriginalBook
from .close_review import FinalBrokerSnapshot,_proof_valid
from .close_order_review import FinalOrder,FinalOrderSnapshot,_valid
from .us_sell_cash_refresh import USSellCashProof,KRSellCashProof
from .settlement_inbox import _digest


@dataclass(frozen=True)
class OriginalCloseAccount:
    """One original account callback: complete custody and original native cash.

    The explicit spendable is supplied by the adapter, never calculated from
    balances or local fills. The paired fixture digest binds the same original
    rows and cash fields; this is not live broker authentication.
    """
    balance:OriginalBalance
    broker:FinalBrokerSnapshot

    def verified(self,scope,cutoff,started,ended):
        b=self.balance;p=self.broker;account=sha256(scope.account.encode()).hexdigest()
        if (type(b) is not OriginalBalance or type(p) is not FinalBrokerSnapshot
                or not b.verified(market=scope.market,account_scope=account,epoch=scope.epoch,
                    trade_date=scope.trading_date,started=started,ended=ended)
                or not _proof_valid(p,cutoff,ended,scope) or p.observed_at!=b.observed_at
                or tuple((r.symbol,r.holding,r.orderable) for r in p.holdings)!=tuple((r.symbol,r.holding,r.orderable) for r in b.rows)):
            return False
        expected=sha256((b.rows_sha256+"|"+p.currency+"|"+str(p.spendable)).encode()).hexdigest()
        return p.source_digest==expected


def _orders(scope,book):
    return FinalOrderSnapshot(scope,book.observed_at,book.rows_sha256,True,
        tuple(FinalOrder(r.symbol,r.exchange,r.order_no,r.side,r.requested,r.filled,r.cancelled,r.open_qty,
            r.notional,r.cancel_order_no) for r in book.rows))


@dataclass(frozen=True)
class _CloseCashContext:
    controller:object
    pair:OriginalCloseAccount
    book:OriginalBook
    token:str
    book_started:datetime
    book_ended:datetime
    account_started:datetime
    account_ended:datetime

    def current(self,proof):
        c=self.controller;d=c._driver;started=monotonic()
        now=_current(d,self.book,self.pair.balance)
        if now is None or not c._source_actor():return False
        end=monotonic();effective=now+timedelta(seconds=max(0.,end-started))
        cutoff=d._protection_gate().window.market_close
        return (effective.astimezone(cutoff.tzinfo).date()==d._rt._scope.trading_date
            and self.pair.balance.observed_at<=effective<self.pair.balance.observed_at+timedelta(seconds=30)
            and self.book.observed_at<=effective<self.book.observed_at+timedelta(seconds=30)
            and proof.broker_snapshot==self.pair.broker and proof.original_orders==_orders(d._rt._scope,self.book))

    def locked(self,conn,*,gateway,cash,scope,writer_term,proof):
        if type(self.controller) is not IsolatedOwnedCloseController:return False
        c=self.controller;d=c._driver;rt=d._rt
        if (rt._gateway is not gateway or rt._cash_gate is not cash or rt._scope!=scope
                or rt._writer_term!=writer_term or not self.current(proof)
                or not _CloseSourceOwner(d).locked(conn,gateway=gateway,scope=scope,writer_term=writer_term,account=self.pair.balance)):
            return False
        cutoff=d._protection_gate().window.market_close
        if (not cutoff<=self.book_started<=self.book_ended<=self.account_started<=self.account_ended
                or not cutoff<=self.account_started<=self.account_ended
                or not self.pair.verified(scope,cutoff,self.account_started,self.account_ended)
                or not self.book.verified(market=scope.market,account_scope=sha256(scope.account.encode()).hexdigest(),
                    query_date=scope.trading_date,started=self.book_started,ended=self.book_ended)):
            return False
        key=dict(market=scope.market,account=sha256(scope.account.encode()).hexdigest());tbl=gateway.balance_poll_state
        row=conn.execute(sa.select(tbl).where(gateway._where(tbl,key))).mappings().one_or_none()
        b=self.pair.balance
        digest=account_source_digest(scope,writer_term,self.token,b.observed_at.isoformat(),b.rows_sha256)
        if (row is None or row["verified_token"]!=self.token or row["verified_source_digest"]!=digest
                or row["failures"]!=0 or any(row[n] is not None for n in ("active_token","lease_until_ms","physical_token",
                    "physical_process_owner","physical_epoch","physical_term","physical_kind"))):return False
        if scope.market=="US":
            roster=dict(observed=b.observed_at.isoformat(),rows_sha256=b.rows_sha256,
                rows=[[r.symbol,r.holding,r.orderable] for r in b.rows])
            if _digest(row["verified_roster"])!=_digest(roster):return False
        return self.current(proof)


class IsolatedOwnedCloseController:
    """Explicit isolated lifecycle owner. No process restart ownership guess."""
    def __init__(self,*,driver,read_account,read_original,day_exit_symbols,
                 interval=.05,source_interval=5.,stop_slice=.2):
        from .isolated_us_session_driver import IsolatedUSSessionDriver
        from .isolated_kr_session_driver import IsolatedKRSessionDriver
        if (type(driver) not in (IsolatedUSSessionDriver,IsolatedKRSessionDriver)
                or not callable(read_account) or not callable(read_original)
                or not isinstance(day_exit_symbols,frozenset)
                or any(not isinstance(s,str) or not s for s in day_exit_symbols)
                or type(interval) not in (int,float) or not isfinite(interval) or not .01<=interval<=1.
                or type(source_interval) not in (int,float) or not isfinite(source_interval) or not 5<=source_interval<=60
                or type(stop_slice) not in (int,float) or not isfinite(stop_slice) or not .05<=stop_slice<=2):
            raise ValueError("explicit isolated owned close source and bounded pacing required")
        self._driver=driver;self._read_account=read_account;self._read_original=read_original
        self._day_exits=day_exit_symbols;self._interval=interval;self._source_interval=source_interval;self._stop_slice=stop_slice
        self._guard=Lock();self._lifecycle=Lock();self._stop=Event()
        self._monitor=None;self._receipts=None;self._token=None;self._admitted=False;self._recovery=None
        self._version=1;self._completed_version=0;self._next_at=0.
        self._state="NEW";self._review=None;self._source_status=None;self._cash_status=None
        self._source_observed=None;self._receipt_applied=0;self._external_rounds=0;self._error=None

    def _clock(self):return self._driver._protection_gate().clock()

    def _close_window(self):
        d=self._driver;scope=d._rt._scope;now=self._clock();cutoff=d._protection_gate().window.market_close
        zone=ZoneInfo("Asia/Seoul" if scope.market=="KR" else "America/New_York")
        if not isinstance(now,datetime) or now.tzinfo is None or now.utcoffset() is None:return "UNPROVEN"
        if now.astimezone(zone).date()!=scope.trading_date:return "UNPROVEN"
        return "CLOSE" if now>=cutoff else "WAIT"

    def _owns(self):
        d=self._driver
        with d._guard:return (d._close_controller_owner is self and self._token is not None
            and d._driver_token is self._token)
    def _same_generation(self):
        d=self._driver;r=d._coordinator.registry;s=d._bridge._supervisor
        with r.engine.connect() as conn:
            row=conn.execute(sa.select(r.owners).where(r.owners.c.key==r.key(s.owner.scope))).mappings().one_or_none()
        return (row is not None and row["term"]==s.owner.term and row["token"]==r.token(s.owner)
            and row["credential_fingerprint"]==d._coordinator.fingerprint)

    def _source_actor(self):
        return (current_thread() is self._monitor and self._admitted and self._owns() and _stopped(self._driver))

    def _retired_now(self):
        d=self._driver
        if not self._owns() or not _stopped(d) or _current(d) is None:return False
        with d._rt._gateway.engine.connect() as db:return _retired(db,d,lock=False)

    def _source_allowed(self):
        return self._source_actor() and self._retired_now()

    def start(self):
        if not self._lifecycle.acquire(blocking=False):return False
        try:
            d=self._driver
            if self._state!="NEW" or self._close_window()=="UNPROVEN" or not self._same_generation():return False
            with d._guard:
                if (d._state not in ("ACTIVE_THREADS","STOPPED") or d._driver_token is None
                        or d._close_controller_owner is not None):return False
                self._token=d._driver_token;d._close_controller_owner=self
            if d._state=="STOPPED" and not self._retired_now():
                with d._guard:
                    if d._close_controller_owner is self:d._close_controller_owner=None
                self._token=None;return False
            self._monitor=Thread(target=self._run,name="cc-v4-owned-close-source",daemon=True)
            self._receipts=Thread(target=self._receipt_loop,name="cc-v4-owned-close-receipt",daemon=True)
            with self._guard:self._state="WAIT_OFFICIAL_CUTOFF"
            try:self._receipts.start();self._monitor.start()
            except Exception:
                self._stop.set()
                with self._guard:self._state="START_PENDING"
                return False
            return True
        finally:self._lifecycle.release()

    def stop(self,*,timeout=5.):
        if type(timeout) not in (int,float) or not isfinite(timeout) or not 0<=timeout<=30:raise ValueError("bounded close stop")
        if not self._lifecycle.acquire(blocking=False):return "STOP_IN_PROGRESS"
        try:
            if self._token is None:return "NOT_STARTED" if self._state=="NEW" else "STOPPED"
            self._stop.set();deadline=monotonic()+timeout
            for t in (self._monitor,self._receipts):
                if t is not None and t.ident is not None and t is not current_thread():t.join(max(0.,deadline-monotonic()))
            if any(t is not None and t.is_alive() for t in (self._monitor,self._receipts)):
                return "STOP_PENDING"
            if self._recovery is not None and self._recovery._pending_completion is not None:return "STOP_BOOKKEEPING_PENDING"
            d=self._driver
            with d._guard:
                if d._close_controller_owner is not self or d._driver_token is not self._token:return "STOP_OWNER_UNPROVEN"
                d._close_controller_owner=None
            with self._guard:self._state="STOPPED"
            self._token=None
            return "STOPPED"
        finally:self._lifecycle.release()

    def health(self):
        with self._guard:return dict(state=self._state,review=self._review,source_status=self._source_status,
            cash_status=self._cash_status,source_observed_at=self._source_observed,receipt_applied=self._receipt_applied,
            external_rounds=self._external_rounds,last_error=self._error,review_is_snapshot=True)
    def _set(self,state,**values):
        with self._guard:
            self._state=state
            for name,val in values.items():setattr(self,"_"+name,val)

    def _receipt_loop(self):
        while not self._stop.is_set():
            try:
                # Existing account-scoped authoritative current receipt
                # lane, independently locked; old worker can finish its
                # already admitted page during stop. No external GET here.
                if self._close_window()=="CLOSE" and self._owns() and self._same_generation():
                    outcome=self._driver._recovery.run_current()
                    count=sum(getattr(a,"status",None)=="APPLIED" for a in getattr(outcome.result,"attempts",()))
                    if count:
                        with self._guard:self._receipt_applied+=count;self._version+=1
            except Exception as exc:
                with self._guard:self._error="RECEIPT_"+type(exc).__name__
            if self._stop.wait(self._interval):break

    def _account(self,scope):
        if not self._source_allowed() or scope!=self._driver._rt._scope:raise RecoverySourceUnavailable("close account owner unproven")
        started=self._clock();pair=self._read_account(scope);ended=self._clock()
        if (not self._source_allowed() or type(pair) is not OriginalCloseAccount
                or not pair.verified(scope,self._driver._protection_gate().window.market_close,started,ended)):
            raise RecoverySourceUnavailable("close account evidence unproven")
        return pair,started,ended

    def _book(self,scope,query_date):
        if not self._source_allowed() or scope!=self._driver._rt._scope:raise RecoverySourceUnavailable("close original owner unproven")
        started=self._clock();book=self._read_original(scope,query_date=query_date);ended=self._clock()
        if (not self._source_allowed() or type(book) is not OriginalBook or not book.verified(
            market=scope.market,account_scope=sha256(scope.account.encode()).hexdigest(),query_date=query_date,
            started=started,ended=ended)):
            raise RecoverySourceUnavailable("close original evidence unproven")
        return book,started,ended

    def _new_recovery(self):
        d=self._driver;rt=d._rt
        def balance(**kw):
            scope=rt._scope
            if (kw["market"],kw["account_scope"],kw["epoch"],kw["trade_date"])!=(scope.market,sha256(scope.account.encode()).hexdigest(),
                    scope.epoch,scope.trading_date):raise RecoverySourceUnavailable("close recovery scope unproven")
            return self._account(scope)[0].balance
        def original(**kw):
            scope=rt._scope
            if (kw["market"],kw["account_scope"])!=(scope.market,sha256(scope.account.encode()).hexdigest()):
                raise RecoverySourceUnavailable("close book scope unproven")
            return self._book(scope,kw["query_date"])[0]
        worker=IsolatedBoundaryRecovery(rt._gateway,read_balance=balance,read_original=original,now=self._clock)
        return IsolatedRecoveryCadence(receipt_runtime=rt.receipts,boundary_worker=worker,
            owner_generation="owned-close-"+uuid4().hex,phase="CLOSE",current_interval=self._interval,
            audit_interval=self._source_interval,boundary_interval=self._source_interval)

    def _review_from(self,broker,orders):
        d=self._driver;rt=d._rt
        expected=rt._workset.pb1_holdings|rt._workset.infinite_holdings
        if not self._day_exits<=expected:raise ValueError("frozen day-exit policy not in current workset")
        return rt.review_close(expected_holdings=expected,day_exit_symbols=self._day_exits,
            broker_snapshot=broker,original_orders=orders)

    def _round(self):
        d=self._driver;rt=d._rt;g=rt._gateway;scope=rt._scope
        # Audit/boundary own existing read-only/cancel reconciliation policies;
        # no external source concurrency with the final pair below.
        if self._recovery is None:self._recovery=self._new_recovery()
        self._recovery.run_audit()
        with self._guard:
            version=self._version;dirty=version!=self._completed_version
        # Final original pair and boundary native lookup are on the SAME
        # worker and never launched in the same round. Exact pending
        # metadata always takes precedence; otherwise a fresh final proof is
        # not starved behind a forever-unresolved original order.
        if self._recovery._pending_completion is not None or not dirty:
            old=self._recovery.run_boundary()
            if self._recovery._pending_completion is not None:
                self._set("CLOSE_BOOKKEEPING_PENDING");return
            if old.status=="RAN" and getattr(old.result,"batch",None) is not None:
                if any(outcome in ("CANCEL_PROVEN_RESERVATION_TERMINAL_REFRESH_REQUIRED","CANCEL_ALREADY_APPLIED")
                        for outcome in getattr(old.result,"outcomes",())):
                    with self._guard:self._version+=1
            return
        if not self._source_allowed():return
        key=dict(market=scope.market,account=sha256(scope.account.encode()).hexdigest())
        with g.engine.connect() as db:
            cash=db.execute(sa.select(rt._cash_gate.cash).where(g._where(rt._cash_gate.cash,key))).mappings().one_or_none()
        # Capture original cash revision BEFORE source callbacks; receipt/cash
        # mutation during the source round cannot be silently refreshed.
        captured={}
        def original(s):
            if captured.get("book_attempted"):return captured.get("book")
            captured["book_attempted"]=True
            try:
                book,start,end=self._book(s,s.trading_date);captured.update(book=book,book_started=start,book_ended=end)
                return book
            except RecoverySourceUnavailable:return None
        def balance(s):
            if not captured.get("book_attempted"):original(s)
            pair,start,end=self._account(s);captured.update(pair=pair,account_started=start,account_ended=end)
            return pair.balance
        with self._guard:self._external_rounds+=1
        result=refresh_owned_close_zero(d,read_balance=balance,read_original=original)
        if result.source_status=="CLOSE_NO_ZERO_CANDIDATES":
            poll=IsolatedBalancePoll(g,self._clock).poll(scope=scope,writer_term=rt._writer_term,read_balance=balance,
                _close_owner=_CloseSourceOwner(d))
            status,token=poll.status,poll.source_token
        else:status,token=result.source_status,result.source_token
        pair=captured.get("pair");book=captured.get("book")
        if status!="BALANCE_SOURCE_VERIFIED" or pair is None or book is None or not self._source_allowed():
            review=self._review_from(None,None)
            self._set("REVIEW_REQUIRED",review=review,source_status="CLOSE_ORIGINAL_SOURCE_UNPROVEN" if status=="BALANCE_SOURCE_VERIFIED" and book is None else status,
                cash_status="CLOSE_CASH_NOT_PROVEN",source_observed=None)
            return
        orders=_orders(scope,book);cash_status="CLOSE_CASH_ALREADY_CURRENT"
        if cash is None:cash_status="CLOSE_CASH_MISSING"
        elif cash["uncertain"]:
            cls=KRSellCashProof if scope.market=="KR" else USSellCashProof
            proof=cls(scope,cash["snapshot_id"],"close-cash-"+uuid4().hex,cash["revision"],rt._writer_term,orders,pair.broker)
            context=_CloseCashContext(self,pair,book,token,captured["book_started"],captured["book_ended"],
                captured["account_started"],captured["account_ended"])
            cash_status=rt._sell_cash_refresh.refresh(scope=scope,writer_term=rt._writer_term,now=self._clock,proof=proof,_close_context=context)
        if not self._source_allowed():
            self._set("REVIEW_REQUIRED",review=self._review_from(None,None),source_status="CLOSE_OWNER_UNPROVEN",cash_status=cash_status)
            return
        review=self._review_from(pair.broker,orders)
        self._set(review.state,review=review,source_status=status,cash_status=cash_status,source_observed=pair.balance.observed_at)
        # Retry only failed source or stale local capture; unresolved correct
        # review is historical until a real receipt/boundary change, not a
        # forced every-interval full GET.
        retry=cash_status in ("SELL_CASH_REVISION_STALE","SELL_CASH_ORIGINAL_EVIDENCE_UNPROVEN","SELL_CASH_CLOSE_OWNER_UNPROVEN")
        if not retry:
            with self._guard:self._completed_version=version

    def _run(self):
        while True:
            if self._stop.is_set():
                # A controller cancellation before official close leaves
                # the trading driver alone. Once exact driver stop began,
                # retain its handle until actual old closure is proved.
                d=self._driver
                if d._state in ("STOP_PENDING","STOP_UNPROVEN") and self._owns():
                    try:done=d.stop(timeout=self._stop_slice).status=="STOPPED"
                    except Exception:done=False
                    if not done:
                        Event().wait(self._interval);continue
                if self._recovery is not None and self._recovery._pending_completion is not None:
                    try:self._recovery.run_boundary() # exact retained metadata only, no source callbacks
                    except Exception:pass
                    if self._recovery._pending_completion is not None:
                        Event().wait(self._interval);continue
                break
            try:
                state=self._close_window()
                if state=="UNPROVEN":
                    self._set("CLOSE_WINDOW_UNPROVEN",review=None);self._stop.set();continue
                if state=="CLOSE":
                    d=self._driver
                    if not _stopped(d):
                        stop=d.stop(timeout=self._stop_slice)
                        self._set("CLOSE_STOP_PENDING" if stop.status!="STOPPED" else "CLOSE_STOPPED")
                    if _stopped(d):
                        if not self._retired_now():
                            self._set("CLOSE_OWNER_UNPROVEN",review=None);self._stop.set();continue
                        if monotonic()>=self._next_at:
                            self._admitted=True
                            try:self._round()
                            finally:self._admitted=False;self._next_at=monotonic()+self._source_interval
            except Exception as exc:
                self._set("REVIEW_REQUIRED",error="CLOSE_"+type(exc).__name__)
            if self._stop.wait(self._interval):continue
