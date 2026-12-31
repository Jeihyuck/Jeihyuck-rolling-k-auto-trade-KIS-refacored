"""Owned ordinary and optional dedicated terminal BUY cash (isolated only).

Original order/fee read is independent of protective/receipt work. The
complete account read uses the SAME physical account balance ownership as
periodic custody and boundary recovery. No inferred fee, partial release,
new strategy, or order authority. Dedicated TQQQ uses distinct original raw-ID proof; KODEX unchanged.
"""
from dataclasses import dataclass
from datetime import date,datetime,timedelta
from decimal import Decimal
from copy import deepcopy
from math import isfinite
from time import monotonic
from threading import Lock,current_thread
import sqlalchemy as sa

from trader.execution_state import SemanticActionIdentity
from trader.settlement.core import SettlementConflict
from .decision_events import Scope,Lane
from .kr_session_runtime import IsolatedKRSessionRuntime
from .us_prepared_session import IsolatedPreparedUSSessionRuntime
from .kr_buy_native_amount import NativeKRBuyBook,native_kr_buy_observation
from .kr_buy_cash_source import KRBuyCashSource,KRBuyFeeWitness,kr_buy_cash_source_digest
from .us_buy_cash_source import USBuyCashSource,USTQQQBuyCashSource,USBuyFeeWitness,us_buy_cash_source_digest,source_clock_current
from .decision_payload import _dump
from hashlib import sha256
from .recovery_sources import OriginalBook
from .close_review import FinalBrokerSnapshot,_proof_valid
from .buy_cash_refresh import TerminalBuyCashProof
from .buy_cash_gate import _micros
from .original_ack_identity import original_ack_aliases
from .balance_poll import IsolatedBalancePoll
from .recovery_budget import BoundaryRecoveryBudget,RecoveryBudgetExpired
from .settlement_inbox import _digest

_AGE=timedelta(seconds=30)


@dataclass(frozen=True)
class TerminalCashCandidate:
    identity:SemanticActionIdentity
    symbol:str
    attempt_id:str
    client_key:str
    qty:int
    debit:Decimal
    fee_cap_micros:int
    exchange:str
    broker_order_no:str
    previous_snapshot_id:str
    revision:int
    writer_term:int
    receipt_digest:str


@dataclass(frozen=True)
class OriginalTerminalBookFee:
    """Original adapter receipt timestamp, never fabricated at worker return."""
    scope:Scope
    observed_at:datetime
    book:object
    fee:object


def _clock(v):return isinstance(v,datetime) and v.tzinfo is not None and v.utcoffset() is not None


def _sha(v):return isinstance(v,str) and len(v)==64 and all(c in "0123456789abcdef" for c in v)


def _discover(rt,*,dedicated_tqqq=False,dedicated_kodex=False):
    """One bounded exact full-BUY join, plus current cash revision. No source I/O."""
    g=rt._gateway;b=rt._cash_gate;r=b.reserved;a=g.actions;t=g.attempts;k=g.ack_bindings;rr=g.receipts
    scope=rt._scope;account=rt.receipts.account;owner="PB1" if scope.market=="KR" else "US_STANDARD"
    action="BUY_ENTRY:ENTRY" if scope.market=="KR" else "ENTRY"
    if dedicated_tqqq and dedicated_kodex:return ()
    if dedicated_tqqq:
        if scope.market!="US":return ()
        # Original same-day dedicated attempt/cycle is the settlement
        # authority even if its initial fill is not yet in the protection roster.
        owner="TQQQ_INFINITE";action="TQQQ_INFINITE_BUY";candidates={"TQQQ"}
    elif dedicated_kodex:
        if scope.market!="KR":return ()
        owner="KR_INFINITE";action="BUY:KR_INFINITE:UNIT:";candidates={"122630"}
    else:
        candidates=set(rt._workset.entry_candidates)-{"122630" if scope.market=="KR" else "TQQQ"}
    if not candidates or len(candidates)>10:return ()
    key=dict(market=scope.market,account=account)
    src=r.join(a,r.c.action_key==a.c.action_key).join(t,t.c.attempt_id==r.c.attempt_id).join(
        k,k.c.attempt_id==r.c.attempt_id).join(rr,sa.and_(rr.c.attempt_id==r.c.attempt_id,
            rr.c.market==r.c.market,rr.c.account==r.c.account,rr.c.symbol==r.c.symbol,rr.c.state=="APPLIED",
            rr.c.body["observation"]["side"].as_string()=="BUY",
            sa.cast(rr.c.body["observation"]["cumulative_qty"].as_string(),sa.Text)==sa.cast(r.c.qty,sa.Text)))
    columns=[r.c.attempt_id,r.c.symbol,r.c.client_key,r.c.qty,r.c.filled_cost_micros,r.c.fee_micros,
        r.c.action_key,k.c.exchange,k.c.broker_order_no,rr.c.digest,rr.c.body]
    if dedicated_tqqq:columns.append(r.c.native_tqqq_buy_proof)
    if dedicated_kodex:columns.extend((r.c.native_infinite_buy_proof,r.c.filled_qty))
    q=sa.select(*columns).select_from(src).where(
        g._where(r,key),r.c.epoch==scope.epoch,r.c.symbol.in_(sorted(candidates)),
        r.c.native_kr_order_required.is_(scope.market=="KR"),
        r.c.infinite_trade_date==scope.trading_date if (dedicated_tqqq or dedicated_kodex) else r.c.infinite_trade_date.is_(None),
        r.c.terminal.is_(False),r.c.qty==r.c.filled_qty,r.c.filled_cost_micros>0,
        a.c.env=="practice",a.c.market==scope.market,a.c.account_id==account,
        a.c.trading_epoch_id==scope.epoch,a.c.trade_date==scope.trading_date,a.c.strategy_owner==owner,
        a.c.action.like(action+"%") if dedicated_kodex else a.c.action==action,
        a.c.action_instance==scope.trading_date.isoformat() if dedicated_tqqq else a.c.action_instance.is_(None),
        a.c.action_state=="SATISFIED",a.c.active_attempt_id.is_(None),
        a.c.target_qty==r.c.qty,a.c.cumulative_filled_qty==r.c.qty,a.c.remaining_target_qty==0,
        t.c.action_key==a.c.action_key,t.c.attempt_state=="FILLED",t.c.authoritative.is_(True),
        t.c.client_order_key==r.c.client_key,t.c.requested_qty==r.c.qty,t.c.cumulative_filled_qty==r.c.qty,
        k.c.market==scope.market,k.c.account==account,k.c.symbol==r.c.symbol,k.c.side=="BUY",
        k.c.trade_date==scope.trading_date,k.c.client_key==r.c.client_key).order_by(r.c.symbol,r.c.attempt_id,rr.c.digest).limit(41)
    with g.engine.connect() as db:
        w=db.execute(sa.select(g.writer.c.term,g.writer.c.epoch).where(g._where(g.writer,key))).one_or_none()
        if w is None or (w.term,w.epoch)!=(rt._writer_term,scope.epoch):return ()
        cash=db.execute(sa.select(b.cash.c.snapshot_id,b.cash.c.revision,b.cash.c.currency).where(g._where(b.cash,key))).one_or_none()
        if cash is None or not cash.snapshot_id or cash.currency!=("KRW" if scope.market=="KR" else "USD"):return ()
        # Do not acquire original sources only to be denied by a known current
        # account receipt or uncertain economic boundary. Locked kernel repeats.
        if db.execute(sa.select(rr.c.digest).where(g._where(rr,key),rr.c.state.in_(("PENDING","CONFLICT"))).limit(1)).first():return ()
        rows=db.execute(q).mappings().all()
        cycles=[]
        if dedicated_tqqq and rows:
            tqqq=b.tqqq_cycle_state
            cycles=db.execute(sa.select(tqqq).where(g._where(tqqq,{**key,"epoch":scope.epoch}),
                tqqq.c.attempt_id.in_(tuple(row["attempt_id"] for row in rows))).limit(41)).mappings().all()
    if len(rows)>40 or len(cycles)>40:
        if dedicated_kodex:raise SettlementConflict("KR_INF_TERMINAL_CANDIDATE_AMBIGUOUS")
        return ()
    out=[];seen={}
    for row in rows:seen[row["symbol"]]=seen.get(row["symbol"],0)+1
    for row in rows:
        try:
            if seen[row["symbol"]]!=1 or _digest(row["body"])!=row["digest"]:continue
            ident=dict(row["body"]["identity"]);ident["trade_date"]=date.fromisoformat(ident["trade_date"])
            identity=SemanticActionIdentity(**ident);obs=row["body"]["observation"]
            if (identity.action_key!=row["action_key"] or (not identity.action.startswith(action) if dedicated_kodex else identity.action!=action)
                    or identity.strategy_owner!=owner
                    or identity.market!=scope.market or identity.account_id!=account or identity.trading_epoch_id!=scope.epoch
                    or identity.trade_date!=scope.trading_date or identity.env!="practice"
                    or row["body"]["symbol"]!=row["symbol"] or row["body"]["attempt_id"]!=row["attempt_id"]
                    or type(obs["requested_qty"]) is not int or type(obs["cumulative_qty"]) is not int
                    or (obs["requested_qty"],obs["cumulative_qty"])!=(row["qty"],row["qty"])
                    or obs["evidence_type"]!="KIS_ORDER_CUMULATIVE_ACTUAL" or obs["client_order_key"]!=row["client_key"]
                    or not isinstance(row["broker_order_no"],str) or not row["broker_order_no"]):continue
            if dedicated_tqqq:
                from .tqqq_cycle_settlement import state_digest
                matching=[x for x in cycles if x["attempt_id"]==row["attempt_id"]]
                native=row["native_tqqq_buy_proof"]
                if (identity.action_instance!=scope.trading_date.isoformat() or row["symbol"]!="TQQQ"
                        or obs["broker_order_no"]!=row["broker_order_no"]
                        or obs["strategy_owner"]!="TQQQ_INFINITE" or obs["position_cycle_id"]!=identity.lifecycle_id
                        or len(matching)!=1 or type(native) is not dict or set(native)!={"kind","data","digest"}
                        or native["kind"]!="TQQQ_NATIVE_BUY_V1" or sha256(_dump(native["data"]).encode()).hexdigest()!=native["digest"]):
                    continue
                p=native["data"];cycle=matching[0]
                if (cycle["cycle"]!=identity.lifecycle_id or cycle["state_digest"]!=state_digest(cycle)
                        or cycle["reservation_proof_digest"]!=native["digest"] or cycle["fill_complete"] is not True
                        or p["symbol"]!="TQQQ" or type(p["qty"]) is not int or p["qty"]!=row["qty"] or type(p["holding"]) is not int
                        or any(type(cycle[k]) is not int for k in ("filled_qty","filled_cost_micros","holding"))
                        or (cycle["filled_qty"],cycle["filled_cost_micros"],cycle["holding"])!=(
                            row["qty"],row["filled_cost_micros"],p["holding"]+row["qty"])
                        or cycle["state"]["cycle_id"]!=identity.lifecycle_id or p["identity"]["lifecycle_id"]!=identity.lifecycle_id
                        or p["identity"]["action_instance"]!=identity.action_instance):continue
                rt.receipts._linked(side="BUY",identity=identity,symbol="TQQQ",attempt_id=row["attempt_id"],
                    client_key=row["client_key"],_expected_qty=row["qty"])
            if dedicated_kodex:
                # The existing exact native linkage freezes the original
                # action, KODEX unit, event and possible-send journal. The
                # same terminal-unit verifier used by cash release is a
                # read-only prefilter here; the locked kernel repeats it.
                if (identity.action_instance is not None or row["symbol"]!="122630"
                        or obs["broker_order_no"]!=row["broker_order_no"]
                        or obs["strategy_owner"]!="KR_INFINITE" or obs["position_cycle_id"]!=identity.lifecycle_id):
                    continue
                rt.receipts._linked_buy(identity=identity,symbol="122630",attempt_id=row["attempt_id"],
                    client_key=row["client_key"])
                from .kr_infinite_unit_state import verified_terminal_unit
                with g.engine.connect() as db:
                    if not verified_terminal_unit(db,b,identity,row,(rt._sell.outcomes,rt._inbox.events),lock=False):
                        continue
            out.append(TerminalCashCandidate(identity,row["symbol"],row["attempt_id"],row["client_key"],
                row["qty"],Decimal(row["filled_cost_micros"])/1_000_000,row["fee_micros"],row["exchange"],
                row["broker_order_no"],cash.snapshot_id,cash.revision,rt._writer_term,row["digest"]))
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,SettlementConflict):continue
    if dedicated_kodex and rows and not out:
        # Existing full row was found but its exact native lineage failed.
        # Do not misreport this as absence of a terminal candidate.
        raise SettlementConflict("KR_INF_TERMINAL_CANDIDATE_UNPROVEN")
    return tuple(out)


def _book_fee_current(native,c,scope,now):
    try:
        if (type(native) is not OriginalTerminalBookFee or native.scope!=scope or not _clock(native.observed_at)
                or not _clock(now) or not now-_AGE<=native.observed_at<=now):return False
        book,fee=native.book,native.fee
        if (not isinstance(fee.fee,Decimal) or not fee.fee.is_finite() or fee.fee<0
                or _micros(fee.fee,"KRW" if scope.market=="KR" else "USD")>c.fee_cap_micros
                or fee.authoritative is not True or not _sha(fee.source_digest)):return False
        if scope.market=="KR":
            if (type(book) is not NativeKRBuyBook or type(fee) is not KRBuyFeeWitness
                    or fee.account_scope!=c.identity.account_id or fee.trading_epoch_id!=scope.epoch
                    or fee.trade_date!=scope.trading_date or fee.broker_order_no!=c.broker_order_no):return False
            obs=native_kr_buy_observation(identity=c.identity,symbol=c.symbol,attempt_id=c.attempt_id,
                client_key=c.client_key,broker_order_no=c.broker_order_no,requested_qty=c.qty,book=book)
            return obs.cumulative_qty==c.qty and obs.cumulative_notional==c.debit
        if (type(book) is not OriginalBook or type(fee) is not USBuyFeeWitness
                or fee.account_scope!=c.identity.account_id or fee.epoch!=scope.epoch
                or fee.trading_date!=scope.trading_date or fee.exchange!=c.exchange
                or fee.source!="kis_authenticated_order_fee" or not _clock(fee.observed_at)
                or not now-_AGE<=fee.observed_at<=native.observed_at
                or not book.verified(market="US",account_scope=c.identity.account_id,query_date=scope.trading_date,
                    started=now-_AGE,ended=native.observed_at)):return False
        aliases=(c.broker_order_no,) if c.identity.strategy_owner=="TQQQ_INFINITE" else original_ack_aliases("US",c.broker_order_no)
        rows=[r for r in book.rows if r.exchange==c.exchange and r.order_no in aliases]
        return (fee.broker_order_no in aliases and len(rows)==1 and rows[0].symbol==c.symbol and rows[0].side=="BUY"
            and (rows[0].requested,rows[0].filled,rows[0].cancelled,rows[0].open_qty)==(c.qty,c.qty,0,0)
            and rows[0].notional==c.debit)
    except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,SettlementConflict):return False


class OwnedTerminalCashSourceFenced(RuntimeError):
    pass


@dataclass(frozen=True)
class OwnedTerminalCashCommitContext:
    """Exact source instance and executing worker, never a generic allow callable."""
    worker:object
    owner:object
    candidate:TerminalCashCandidate
    native:OriginalTerminalBookFee
    source:object
    proof:TerminalBuyCashProof

    def current(self,*,identity,symbol,attempt_id,proof,source):
        try:
            w=self.worker;c=self.candidate
            if (type(w) is not IsolatedOwnedTerminalBuyCashCadence
                    or self.owner._rt is not w._rt or type(c) is not TerminalCashCandidate
                    or w._dedicated_tqqq!=(c.symbol=="TQQQ" and c.identity.strategy_owner=="TQQQ_INFINITE")
                    or w._dedicated_tqqq and type(source) is not USTQQQBuyCashSource
                    or w._dedicated_kodex!=(c.symbol=="122630" and c.identity.strategy_owner=="KR_INFINITE")
                    or w._dedicated_kodex and type(source) is not KRBuyCashSource
                    or source is not self.source or proof is not self.proof
                    or identity!=c.identity or symbol!=c.symbol or attempt_id!=c.attempt_id
                    or proof.writer_term!=w._rt._writer_term or self.native.scope!=w._rt._scope
                    or source.book is not self.native.book or source.fee is not self.native.fee):
                return False
            now=w._capture_current_time(self.owner)
            if now is None:return False
            # The complete native source body was copied before its original
            # verification. Recheck original physical clocks and exact live
            # ownership after locks and after writes; never use callback return
            # time or extend the original 30s window.
            return (_clock(now) and _clock(self.native.observed_at)
                and type(source.broker) is FinalBrokerSnapshot
                and _clock(source.broker.observed_at)
                and now-_AGE<=self.native.observed_at<=source.broker.observed_at<=now
                and (self.native.scope.market!="US" or source_clock_current(source,self.native.scope,now))
                and not self.owner._stop.is_set())
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):return False


class IsolatedOwnedTerminalBuyCashCadence:
    """One locally started driver, one synchronous book+fee and account source.

    Optional market-exclusive TQQQ/KODEX uses its own actual worker thread and source. Source failures are paced, never infer
    terminal state. Other protection/receipt lanes do not wait for this worker.
    """
    def __init__(self,*,runtime,read_book_fee,read_cash_account,interval=10.,initial_delay=1.,clock=monotonic,dedicated_tqqq=False,dedicated_kodex=False):
        if (type(runtime) not in (IsolatedKRSessionRuntime,IsolatedPreparedUSSessionRuntime)
                or runtime._gateway.engine.dialect.name!="postgresql"
                or type(dedicated_tqqq) is not bool or dedicated_tqqq and runtime._scope.market!="US"
                or type(dedicated_kodex) is not bool or dedicated_kodex and runtime._scope.market!="KR"
                or dedicated_tqqq and dedicated_kodex
                or not all(callable(f) for f in (read_book_fee,read_cash_account,clock))
                or type(interval) not in (int,float) or not isfinite(interval) or not 5<=interval<=15
                or type(initial_delay) not in (int,float) or not isfinite(initial_delay) or not 0<=initial_delay<=5):
            raise ValueError("exact isolated ordinary terminal cash source cadence")
        self._rt=runtime;self._book=read_book_fee;self._cash=read_cash_account;self._clock=clock
        self._dedicated_tqqq=dedicated_tqqq;self._dedicated_kodex=dedicated_kodex
        self._interval=float(interval);self._initial_delay=float(initial_delay)
        self._owner=None;self._guard=Lock();self._busy=Lock();self._due=None;self._last=None
        self._notice=0;self._cursor="";self._retry_after=0.;self._book_calls=0;self._cash_calls=0;self._success=0;self._status="NOT_STARTED"

    def _bind(self,owner):
        with self._guard:
            if self._owner is not None or owner._rt is not self._rt:return False
            self._owner=owner
            return True

    def _owns_worker(self,owner):
        if (owner is not self._owner or owner._rt is not self._rt
                or (owner._tqqq_terminal_cash_cadence if self._dedicated_tqqq else owner._kodex_terminal_cash_cadence if self._dedicated_kodex else owner._terminal_cash_cadence) is not self):return False
        # Only the exact spawned source worker, started driver and exact
        # coordinator bridge token. No caller-supplied clock under these locks.
        with owner._guard:
            thread=owner._threads.get("native_tqqq_terminal_cash" if self._dedicated_tqqq else "native_kodex_terminal_cash" if self._dedicated_kodex else "native_terminal_cash");token=owner._driver_token
            active=owner._state=="ACTIVE_THREADS" and token is not None and not owner._stop.is_set()
        if not active or thread is not current_thread():return False
        with owner._coordinator._lock:
            exact=(token is owner._coordinator._driver_token and owner._coordinator.bridge is owner._bridge
                and owner._coordinator.supervisor is owner._bridge._supervisor)
        supervisor=owner._bridge._supervisor
        return exact and supervisor.gate.is_current(supervisor.owner) and not owner._stop.is_set()

    def _capture_current_time(self,owner):
        if not self._owns_worker(owner):return None
        try:
            start=monotonic();stamp=owner._source_clock()
            # Exact local owner/generation snapshot can itself wait on a
            # short local lock. Include ALL elapsed after the captured clock
            # before the pure session/age decision. No caller clock or further
            # lock acquisition after the final timestamp.
            exact=self._owns_worker(owner);end=monotonic()
            elapsed=end-start
            if not exact or not _clock(stamp) or not isfinite(elapsed) or elapsed<0:return None
            now=stamp+timedelta(seconds=elapsed)
            return now if (owner._protection_gate().window.allows(
                self._rt._scope,Lane.INFINITE_PROTECTION if self._dedicated_tqqq or self._dedicated_kodex else Lane.PB1_PROTECTION,now)
                and not owner._stop.is_set()) else None
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):return None

    def _active(self,owner):return self._capture_current_time(owner) is not None

    def note_current_receipt(self,owner):
        with self._guard:
            if owner is not self._owner:return
            self._notice+=1
            # On empty/success, allow a current receipt to wake at the same
            # minimum interval; never shorten failed source/physical retry.
            if self._last is not None and self._due is not None and self._status in ("NO_TERMINAL_BUY","CASH_REFRESHED"):
                self._due=min(self._due,self._last+5)

    def _run(self,owner):
        rt=self._rt;scope=rt._scope;now=owner._source_clock
        rows=_discover(rt,dedicated_tqqq=self._dedicated_tqqq,dedicated_kodex=self._dedicated_kodex)
        if not rows:return "NO_TERMINAL_BUY"
        if not self._active(owner):return "TERMINAL_CASH_OWNER_FENCED"
        poll=IsolatedBalancePoll(rt._gateway,now)
        _,_,_,denied=poll._preview_read(scope,rt._writer_term)
        if denied is not None:
            value=denied.retry_after_seconds
            if type(value) in (int,float) and isfinite(value) and value>0:
                self._retry_after=float(value)
            return denied.status
        with self._guard:
            c=next((r for r in rows if r.symbol>self._cursor),rows[0]);self._cursor=c.symbol
            self._book_calls+=1
        native=deepcopy(self._book(scope,c))
        if not self._active(owner) or not _book_fee_current(native,c,scope,now()):
            return "TERMINAL_BOOK_FEE_UNPROVEN"
        # A local candidate or cash revision may change while its original
        # order/fee source waits. Do not spend an account GET on stale work.
        if c not in _discover(rt,dedicated_tqqq=self._dedicated_tqqq,dedicated_kodex=self._dedicated_kodex):return "TERMINAL_CASH_CANDIDATE_CHANGED"
        def read():
            if not self._active(owner):return None
            with self._guard:self._cash_calls+=1
            value=self._cash(scope,c)
            return value if self._active(owner) else None
        status,broker=poll.run_boundary_balance(
            scope=scope,writer_term=rt._writer_term,budget=BoundaryRecoveryBudget(monotonic()+1.),read=read)
        if status!="BALANCE_PHYSICAL_READ_RETURNED":
            _,_,_,denied=poll._preview_read(scope,rt._writer_term)
            if denied is not None and type(denied.retry_after_seconds) in (int,float) and isfinite(denied.retry_after_seconds):
                self._retry_after=max(0.,denied.retry_after_seconds)
            return status
        check=now()
        if (not self._active(owner) or not _book_fee_current(native,c,scope,check)
                or type(broker) is not FinalBrokerSnapshot or not _proof_valid(broker,broker.observed_at,check,scope)
                or not check-_AGE<=native.observed_at<=broker.observed_at<=check):
            return "TERMINAL_CASH_ACCOUNT_UNPROVEN"
        source=(KRBuyCashSource(broker,native.book,native.fee) if scope.market=="KR"
            else USTQQQBuyCashSource(broker,native.book,native.fee) if self._dedicated_tqqq
            else USBuyCashSource(broker,native.book,native.fee))
        dg=kr_buy_cash_source_digest(source) if scope.market=="KR" else us_buy_cash_source_digest(source)
        # Physical original snapshot identity, not per-order, never derived
        # from local cash revision or a guessed current time.
        snapshot="native-cash:"+_digest(dict(account=c.identity.account_id,epoch=scope.epoch,
            date=scope.trading_date.isoformat(),source=broker.source_digest,observed=broker.observed_at.isoformat()))
        proof=TerminalBuyCashProof(c.previous_snapshot_id,snapshot,c.revision,c.writer_term,
            c.broker_order_no,c.exchange,broker.currency,c.debit,native.fee.fee,broker.spendable,dg,True,True)
        if not self._active(owner):return "TERMINAL_CASH_OWNER_FENCED"
        method=(rt.refresh_buy_cash if scope.market=="KR" else rt.refresh_native_tqqq_buy_cash
            if self._dedicated_tqqq else rt.refresh_native_buy_cash)
        context=OwnedTerminalCashCommitContext(self,owner,c,native,source,proof)
        result=method(identity=c.identity,symbol=c.symbol,attempt_id=c.attempt_id,client_key=c.client_key,
            proof=proof,source=source,_owned_context=context)
        if result=="CASH_REFRESHED_FULL_BUY_NO_ORDER_AUTHORITY":
            with self._guard:self._success+=1
            if not self._active(owner):return "CASH_COMMITTED_OWNER_FENCED_AFTER_RETURN"
            if owner._balance_cadence is not None:owner._balance_cadence.note_current_receipt(owner)
            return "CASH_REFRESHED"
        return result

    def step(self,owner):
        if not self._active(owner):return "TERMINAL_CASH_OWNER_FENCED"
        if not self._busy.acquire(blocking=False):return "TERMINAL_CASH_BUSY"
        try:
            start=self._clock()
            if type(start) not in (int,float) or not isfinite(start):return "TERMINAL_CASH_CLOCK_UNPROVEN"
            with self._guard:
                if self._due is None:self._due=start+self._initial_delay
                if start<self._due:return "TERMINAL_CASH_NOT_DUE"
                notice=self._notice
            self._retry_after=0.
            try:status=self._run(owner)
            except Exception:
                status="TERMINAL_CASH_SOURCE_UNPROVEN"
            end=self._clock()
            with self._guard:
                self._status=status
                if type(end) not in (int,float) or not isfinite(end) or end<start:
                    self._due=float("inf");self._last=None
                else:
                    self._last=end
                    self._due=end+max(self._retry_after,5 if status in ("NO_TERMINAL_BUY","CASH_REFRESHED") and notice!=self._notice else self._interval)
            return status
        finally:self._busy.release()

    def health(self):
        with self._guard:
            return dict(status=self._status,book_callbacks=self._book_calls,cash_callbacks=self._cash_calls,
                terminal_cash_commits=self._success,receipt_notice=self._notice,
                next_due_monotonic=self._due if self._due is not None and isfinite(self._due) else None,
                note=("dedicated TQQQ" if self._dedicated_tqqq else "dedicated KODEX" if self._dedicated_kodex else "ordinary PB1")+" only; historical result, not current order or custody authority")
