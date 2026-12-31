"""Close-only ordinary zero custody, no order/position/economic authority.

The retired owned driver's original book and one account balance callback
are explicit isolated source contracts. Never infer a missing holding as zero.
The intraday positive-only refresh and dedicated Infinite lanes stay unchanged.
"""
from dataclasses import dataclass, replace
from datetime import datetime,timedelta
from hashlib import sha256
from time import monotonic
from uuid import uuid4
from decimal import Decimal
from zoneinfo import ZoneInfo
import sqlalchemy as sa

from trader.settlement.core import SettlementConflict, canonical_settlement_key, _evidence_id
from trader.settlement.schema import applications, evidence
from .balance_poll import AccountCustodyRefreshResult, IsolatedBalancePoll
from .recovery_sources import OriginalBook, OriginalBalance
from .close_order_review import FinalOrderSnapshot, FinalOrder, compare_orders
from .settlement_inbox import _decode_sell_receipt, _digest
from .kr_sell_native_amount import verify_native_kr_book_proof
from .original_ack_identity import receipt_order_identity


def _owner(market):
    return "PB1" if market=="KR" else "US_STANDARD"


def _stopped(driver):
    from .isolated_us_session_driver import IsolatedUSSessionDriver
    from .isolated_kr_session_driver import IsolatedKRSessionDriver
    if type(driver) not in (IsolatedUSSessionDriver,IsolatedKRSessionDriver):return False
    rt=driver._rt;supervisor=driver._bridge._supervisor
    with driver._guard:
        if (driver._state!="STOPPED" or not driver._stop.is_set()
                or driver._driver_token is None or not driver._recovery.stop_requested
                or driver._stop_bookkeeping_status!="STOP_BOOKKEEPING_CLEAR"
                or any(t.is_alive() for t in driver._threads.values())
                or driver._stop_bookkeeping_thread is not None and driver._stop_bookkeeping_thread.is_alive()):
            return False
    # The durable row will be checked under lock too. Never acquire the
    # coordinator lock while holding that DB row (reconnect lock ordering).
    return (driver._coordinator.runtime is rt and supervisor.owner.scope==rt._scope
            and supervisor._terminated is True and supervisor._claimed is False
            and driver._term==rt._writer_term)


def _retired(conn,driver,*,lock):
    r=driver._coordinator.registry;s=driver._bridge._supervisor
    q=sa.select(r.owners).where(r.owners.c.key==r.key(s.owner.scope))
    if lock:q=q.with_for_update()
    row=conn.execute(q).mappings().one_or_none()
    return (row is not None and row["active"] is False and row["term"]==s.owner.term
            and row["token"]==r.token(s.owner)
            and row["credential_fingerprint"]==driver._coordinator.fingerprint)


def _current(driver,book=None,account=None):
    rt=driver._rt;gate=driver._protection_gate();cutoff=gate.window.market_close
    started=monotonic();now=gate.clock()
    if not _stopped(driver):return None
    end=monotonic()
    # Conservatively include local ownership observation time. No caller
    # clock after final effective time before the bounded local check.
    if not isinstance(now,datetime) or now.tzinfo is None or now.utcoffset() is None:return None
    effective=now+timedelta(seconds=max(0,end-started))
    zone=ZoneInfo("Asia/Seoul" if rt._scope.market=="KR" else "America/New_York")
    if not cutoff<=now<=effective or effective.astimezone(zone).date()!=rt._scope.trading_date:return None
    def fresh(obs):
        return isinstance(obs,datetime) and obs.tzinfo is not None and obs.utcoffset() is not None and cutoff<=obs<=now and effective-obs<timedelta(seconds=30)
    if book is not None and (type(book) is not OriginalBook or not fresh(book.observed_at)):return None
    if account is not None and (type(account) is not OriginalBalance or not fresh(account.observed_at)):return None
    return effective


@dataclass(frozen=True)
class _CloseSourceOwner:
    driver:object
    def current(self,account):
        return _stopped(self.driver) and _current(self.driver,account=account) is not None
    def locked(self,conn,*,gateway,scope,writer_term,account=None):
        d=self.driver
        if not _stopped(d):return False
        rt=d._rt
        if rt._gateway is not gateway or rt._scope!=scope or rt._writer_term!=writer_term:return False
        if not _retired(conn,d,lock=True):return False
        return _current(d,account=account) is not None


def _physical(g,scope,symbol):
    return dict(market=scope.market,account=sha256(scope.account.encode()).hexdigest(),symbol=symbol)


@dataclass(frozen=True)
class _BeforeZero:
    symbol:str
    revision:int
    snapshot_id:str
    owner:str
    lifecycle:str
    reason:str


@dataclass(frozen=True)
class _CloseZeroProof:
    driver:object
    before:_BeforeZero
    account:OriginalBalance
    book:OriginalBook
    source_token:str
    book_started:datetime
    book_ended:datetime

    def current(self):
        return (_stopped(self.driver) and type(self.before) is _BeforeZero
                and type(self.book) is OriginalBook and type(self.account) is OriginalBalance
                and _current(self.driver,self.book,self.account) is not None)

    def locked(self,conn,*,g,cash,scope,writer_term,row,orderable,balance_fence):
        d=self.driver;b=self.before
        if (not _stopped(d) or type(b) is not _BeforeZero or type(self.book) is not OriginalBook
                or type(self.account) is not OriginalBalance):return False
        rt=d._rt;now=_current(d,self.book,self.account)
        if (now is None or rt._gateway is not g or rt._cash_gate is not cash or rt._scope!=scope
                or rt._writer_term!=writer_term or row["symbol"]!=b.symbol or row["revision"]!=b.revision
                or row["snapshot_id"]!=b.snapshot_id or row["holding"]!=0 or row["orderable"]!=0
                or not row["uncertain"] or row["uncertain_reason"]!=b.reason or orderable!=0
                or b.owner!=_owner(scope.market) or b.symbol not in rt._workset.pb1_holdings
                or b.symbol in rt._workset.infinite_holdings or b.symbol in ("TQQQ","122630")):
            return False
        if balance_fence[1:]!=(self.account.observed_at,b.owner,b.lifecycle,self.source_token,self.account.rows_sha256):
            return False
        physical=_physical(g,scope,b.symbol);key={k:v for k,v in physical.items() if k!="symbol"}
        cutoff=d._protection_gate().window.market_close
        if (type(self.account) is not OriginalBalance or type(self.book) is not OriginalBook
                or not self.account.verified(market=scope.market,account_scope=key["account"],epoch=scope.epoch,
                    trade_date=scope.trading_date,started=cutoff,ended=now)
                or not self.book.verified(market=scope.market,account_scope=key["account"],query_date=scope.trading_date,
                    started=self.book_started,ended=self.book_ended)
                or not cutoff<=self.book_started<=self.book_ended<=now
                or not any(r.symbol==b.symbol and r.holding==r.orderable==0 for r in self.account.rows)
                or not _retired(conn,d,lock=True)):
            return False
        poll=g.balance_poll_state
        current_source=conn.execute(sa.select(poll).where(g._where(poll,key))).mappings().one_or_none()
        if current_source is None or any(current_source[name] is not None for name in (
                "active_token","lease_until_ms","physical_token","physical_process_owner","physical_epoch","physical_term","physical_kind")):
            return False
        if scope.market=="US":
            roster=dict(observed=self.account.observed_at.isoformat(),rows_sha256=self.account.rows_sha256,
                rows=[[r.symbol,r.holding,r.orderable] for r in self.account.rows])
            if _digest(current_source["verified_roster"])!=_digest(roster):return False
        # Existing writer/custody locks serialize assignments and settlement.
        # A complete original book is checked against original ACK, attempts,
        # quantity, priced native ledger and historical economic conflicts.
        final=FinalOrderSnapshot(scope,self.book.observed_at,self.book.rows_sha256,True,
            tuple(FinalOrder(r.symbol,r.exchange,r.order_no,r.side,r.requested,r.filled,r.cancelled,r.open_qty,r.notional,
                r.cancel_order_no) for r in self.book.rows))
        global_reasons=set();problems=set()
        compare_orders(g,conn,cash,scope,key,final,cutoff,now,global_reasons,
            lambda symbol,reason:problems.add((symbol,reason)))
        if global_reasons or any(s==b.symbol for s,_ in problems):return False
        a,r,t,k,rr=g.actions,g.reservations,g.attempts,g.ack_bindings,g.receipts
        # Unknown action from any binding of this physical symbol (including
        # stale owner/cycle) cannot be retired by a zero-custody observation.
        binds=g.binding
        active=sa.select(a.c.action_key).select_from(a.join(binds,sa.and_(
            a.c.market==binds.c.market,a.c.account_id==binds.c.account,
            a.c.trading_epoch_id==binds.c.epoch,a.c.strategy_owner==binds.c.owner,
            a.c.lifecycle_id==binds.c.lifecycle))).where(g._where(binds,physical),
                a.c.env=="practice",sa.or_(a.c.active_attempt_id.is_not(None),a.c.action_state=="UNCERTAIN"))
        if conn.execute(active.limit(1)).first():return False
        # Do not let an orphan receipt/ACK from this symbol escape the normal
        # reservation-based S10 comparison (even from an older date).
        def paired(table):
            buy=cash.reserved
            return sa.or_(sa.exists(sa.select(r.c.attempt_id).where(r.c.attempt_id==table.c.attempt_id,
                g._where(r,physical))),sa.exists(sa.select(buy.c.attempt_id).where(buy.c.attempt_id==table.c.attempt_id,
                g._where(buy,physical))))
        for table in (rr,k):
            if conn.execute(sa.select(table.c.attempt_id).where(g._where(table,physical),~paired(table)).limit(1)).first():
                return False
        candidates=conn.execute(sa.select(r,a.c.lifecycle_id,a.c.strategy_owner,k.c.broker_order_no,
                k.c.exchange,k.c.proof_digest.label("ack_digest")).select_from(r.join(a,r.c.action_key==a.c.action_key)
                .join(t,t.c.attempt_id==r.c.attempt_id).join(k,k.c.attempt_id==r.c.attempt_id))
            .where(g._where(r,physical),r.c.terminal.is_(True),r.c.filled==r.c.requested,
                a.c.env=="practice",a.c.market==scope.market,a.c.account_id==key["account"],
                a.c.trading_epoch_id==scope.epoch,a.c.strategy_owner==b.owner,a.c.lifecycle_id==b.lifecycle,
                a.c.trade_date==scope.trading_date,a.c.active_attempt_id.is_(None),a.c.action_state=="SATISFIED",
                a.c.target_qty==r.c.requested,a.c.cumulative_filled_qty==r.c.filled,a.c.remaining_target_qty==0,
                t.c.action_key==r.c.action_key,t.c.authoritative.is_(True),t.c.attempt_state=="FILLED",
                g._where(k,physical),k.c.side=="SELL",k.c.trade_date==scope.trading_date,
                k.c.client_key==r.c.client_key)).mappings().all()
        # Narrow first contract: exactly one proven full terminal ordinary
        # SELL for this current cycle. Ambiguous/multiple terminal histories
        # stay unresolved rather than inferring which event made custody flat.
        if len(candidates)!=1:return False
        x=candidates[0]
        # Existing ACK binding treats this proof ID as opaque; it is not a
        # digest of fetched broker pages. Exact raw ACK/receipt/original order
        # and priced economic linkage below supply the stronger evidence.
        if not isinstance(x["ack_digest"],str) or not x["ack_digest"]:return False
        exact=[o for o in self.book.rows if o.symbol==b.symbol and o.side=="SELL" and o.exchange==x["exchange"]
            and receipt_order_identity(scope.market,b.owner,o.order_no)==receipt_order_identity(scope.market,b.owner,x["broker_order_no"])
            and o.requested==o.filled==x["requested"] and not o.cancelled and not o.open_qty]
        if len(exact)!=1:return False
        original=exact[0];full=[]
        rows=conn.execute(sa.select(rr).where(g._where(rr,physical),rr.c.attempt_id==x["attempt_id"])).mappings().all()
        try:
            for rec in rows:
                body,ident,obs,attempt,_=_decode_sell_receipt(rec,rec["digest"])
                if (rec["state"]!="APPLIED" or ident.env!="practice" or ident.market!=scope.market
                        or ident.account_id!=key["account"] or ident.action_key!=x["action_key"] or ident.lifecycle_id!=b.lifecycle
                        or ident.strategy_owner!=b.owner or ident.trading_epoch_id!=scope.epoch
                        or ident.trade_date!=scope.trading_date or obs.client_order_key!=x["client_key"]
                        or obs.env!=ident.env or obs.market!=ident.market or obs.account_scope!=ident.account_id
                        or obs.trading_epoch_id!=ident.trading_epoch_id or obs.strategy_owner!=ident.strategy_owner
                        or obs.position_cycle_id!=ident.lifecycle_id or obs.broker_trade_date!=ident.trade_date
                        or obs.side!="SELL" or obs.currency!=("KRW" if scope.market=="KR" else "USD")
                        or obs.broker_order_no!=x["broker_order_no"] or obs.exchange!=x["exchange"]
                        or type(obs.requested_qty) is not int or obs.requested_qty!=x["requested"]
                        or obs.evidence_type!="KIS_ORDER_CUMULATIVE_ACTUAL"
                        or type(obs.cumulative_qty) is not int or not 0<obs.cumulative_qty<=obs.requested_qty):
                    return False
                if scope.market=="KR":
                    if not verify_native_kr_book_proof(rec["native_kr_book_proof"],body=body):return False
                elif rec["native_kr_book_proof"] is not None or obs.execution_qty is not None:return False
                if obs.cumulative_qty==x["requested"]:full.append(obs)
            if len(full)!=1:return False
            obs=full[0]
            amount=obs.cumulative_notional if scope.market=="KR" else obs.execution_price*Decimal(obs.cumulative_qty)
            if amount!=original.notional:return False
            econ=canonical_settlement_key(obs);eid=_evidence_id(obs)
            fields=("env","market","account_scope","trading_epoch_id","strategy_owner","position_cycle_id",
                "client_order_key","broker_trade_date","exchange","side","currency")
            economic_predicates=[applications.c.settlement_key==econ,applications.c.last_evidence_id==eid,
                applications.c.requested_qty==obs.requested_qty,applications.c.applied_qty==obs.cumulative_qty,
                applications.c.priced_qty==obs.cumulative_qty,applications.c.applied_notional==amount,
                applications.c.price_status=="CONFIRMED",applications.c.settlement_status=="SETTLED",
                evidence.c.evidence_id==eid,evidence.c.settlement_key==econ,
                evidence.c.broker_order_no==obs.broker_order_no,evidence.c.confirmed_cumulative_qty==obs.cumulative_qty,
                evidence.c.evidence_type=="KIS_ORDER_CUMULATIVE_ACTUAL",
                *(applications.c[f]==getattr(obs,f) for f in fields),*(evidence.c[f]==getattr(obs,f) for f in fields)]
            # Match the existing exact native replay contract: US cumulative
            # stored evidence price/digest/qty are exact. KR raw retained book
            # and cumulative original notional remain authoritative (no
            # synthetic average-price equality for rounded KR display).
            if scope.market=="US":
                economic_predicates.extend([evidence.c.evidence_digest==obs.evidence_digest,
                    evidence.c.execution_price==obs.execution_price,evidence.c.execution_qty.is_(None)])
            app=conn.execute(sa.select(applications.c.settlement_key).select_from(applications.join(
                evidence,evidence.c.evidence_id==applications.c.last_evidence_id)).where(
                *economic_predicates)).scalar_one_or_none()
            if app is None:return False
        except (SettlementConflict,ValueError,TypeError,KeyError,AttributeError,ArithmeticError):return False
        return self.current()


class _CloseZeroLost(RuntimeError):
    """Rollback the exact zero-only update when late proof is lost."""


def refresh_owned_close_zero(driver,*,read_balance,read_original):
    """Explicit CLOSE-only primitive; not a scheduler or a native adapter."""
    if not callable(read_balance) or not callable(read_original) or not _stopped(driver):
        return AccountCustodyRefreshResult("CLOSE_OWNER_UNPROVEN")
    rt=driver._rt;g=rt._gateway;scope=rt._scope;gate=driver._protection_gate()
    if _current(driver) is None:return AccountCustodyRefreshResult("CLOSE_WINDOW_UNPROVEN")
    with g.engine.connect() as db:
        if not _retired(db,driver,lock=False):return AccountCustodyRefreshResult("CLOSE_OWNER_UNPROVEN")
    candidates={};captured={}
    key={k:v for k,v in _physical(g,scope,"").items() if k!="symbol"}
    c,b=g.custody,g.binding
    symbols=rt._workset.pb1_holdings-rt._workset.infinite_holdings-{"TQQQ","122630"}
    def pending_zero(db):
        return db.execute(sa.select(c.c.symbol,c.c.revision,c.c.snapshot_id,c.c.uncertain_reason,b.c.owner,b.c.lifecycle)
            .select_from(c.join(b,sa.and_(c.c.market==b.c.market,c.c.account==b.c.account,c.c.symbol==b.c.symbol)))
            .where(g._where(c,key),b.c.epoch==scope.epoch,c.c.symbol.in_(symbols),c.c.holding==0,c.c.orderable==0,
                c.c.uncertain.is_(True),c.c.uncertain_reason.in_(("FILL_REQUIRES_FRESH_CUSTODY","TERMINAL_REQUIRES_FRESH_CUSTODY")))).all()
    with g.engine.connect() as db:
        if not pending_zero(db):return AccountCustodyRefreshResult("CLOSE_NO_ZERO_CANDIDATES")
    def owner_current():
        if _current(driver) is None:return False
        with g.engine.connect() as db:return _retired(db,driver,lock=False)
    def original(read_scope):
        if read_scope!=scope or not owner_current():raise ValueError("retired close scope lost")
        # Revisions are captured within the actual one-account poll lease,
        # BEFORE source callbacks. This close-only primitive never touches
        # positive sibling custody; the existing intraday route is unchanged.
        with g.engine.connect() as db:
            rows=pending_zero(db)
        for r in rows:candidates.setdefault(r.symbol,[]).append(_BeforeZero(r.symbol,r.revision,r.snapshot_id,r.owner,r.lifecycle,r.uncertain_reason))
        if not owner_current():raise ValueError("retired close ownership lost")
        if candidates:
            captured["book_started"]=gate.clock()
            try:captured["book"]=read_original(read_scope)
            except Exception:captured["book"]=None
            captured["book_ended"]=gate.clock()
        if not owner_current():raise ValueError("retired close ownership lost")
        account=read_balance(read_scope);captured["account"]=account
        return account
    polled=IsolatedBalancePoll(g,gate.clock).poll(scope=scope,writer_term=rt._writer_term,read_balance=original,
        _close_owner=_CloseSourceOwner(driver))
    result=AccountCustodyRefreshResult(polled.status,retry_after_seconds=polled.retry_after_seconds,
        source_observed_at=polled.balance.observed_at if polled.balance is not None else None,source_token=polled.source_token)
    if result.source_status!="BALANCE_SOURCE_VERIFIED":return result
    outcomes={};snapshots=[]
    book=captured.get("book");account=captured.get("account")
    for symbol,rows in sorted(candidates.items()):
        outcomes[symbol]="CLOSE_ZERO_PROOF_UNPROVEN"
        if (len(rows)!=1 or rows[0].owner!=_owner(scope.market)
                or type(book) is not OriginalBook or type(account) is not OriginalBalance):continue
        before=rows[0];proof=_CloseZeroProof(driver,before,account,book,result.source_token,captured["book_started"],captured["book_ended"])
        if not proof.current():continue
        snapshot="account-close-zero-"+uuid4().hex
        try:
            status=rt._custody_refresh.refresh(scope=scope,symbol=symbol,writer_term=rt._writer_term,
                expected_revision=before.revision,previous_snapshot_id=before.snapshot_id,new_snapshot_id=snapshot,
                broker_holding=0,broker_orderable=0,verified_fresh_custody=True,
                _balance_fence=(gate.clock,account.observed_at,before.owner,before.lifecycle,result.source_token,account.rows_sha256),
                _close_zero=proof)
        except _CloseZeroLost:status="CLOSE_ZERO_PROOF_UNPROVEN"
        outcomes[symbol]=status
        if status=="CUSTODY_REFRESHED_NO_ORDER_AUTHORITY":snapshots.append((symbol,snapshot))
    return replace(result,outcomes=tuple(sorted(outcomes.items())),snapshots=tuple(snapshots))
