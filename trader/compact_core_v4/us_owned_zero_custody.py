"""Opt-in owned US original zero custody and same-cycle historical tombstone.

No original book callback inside physical account lease. The shared owned
book lane captures exact current terminal zero target first; only the next
ordinary original account callback may attach that ready book internally.
Plain OriginalBalance retains previous positive behavior. Historical
tombstone stays attached to exact zero revision and later complete native
account reads must still explicitly include zero.
"""
from dataclasses import asdict,dataclass,replace
from datetime import date,datetime,timedelta
from decimal import Decimal
from hashlib import sha256
from time import monotonic
from math import isfinite
import sqlalchemy as sa
from .recovery_sources import OriginalBalance,OriginalBook,OriginalOrder
from .decision_events import Lane
from .decision_payload import _dump
from .balance_custody_evidence import account_source_digest
from .us_new_holding_admission import NativeAdmissionContext
from .us_prepared_quantity_rebind import _verify,_Unproven
from trader.settlement.core import SettlementConflict


@dataclass(frozen=True)
class OwnedUSZeroBalance:
    account:OriginalBalance
    book:OriginalBook
    ready:object
    account_started:datetime
    account_ended:datetime


@dataclass(frozen=True)
class _ZeroCandidate:
    attempt:str
    broker_order_no:str
    exchange:str
    qty:int
    notional:Decimal
    symbol:str
    cycle:str
    revision:int
    snapshot:str


def discover_zero(rt):
    """Exact current original hard-stop terminal zero candidate, read-only."""
    scope=rt._scope;g=rt._gateway;key=dict(market="US",account=rt.receipts.account);c=g.custody
    try:
        with g.engine.connect() as db:
            w=db.execute(sa.select(g.writer).where(g._where(g.writer,key))).mappings().one_or_none()
            if w is None or w["term"]!=rt._writer_term or w["epoch"]!=scope.epoch:return None
            rows=db.execute(sa.select(c).where(g._where(c,key),c.c.symbol.in_(tuple(rt._workset.pb1_holdings-{"TQQQ"})),
                c.c.holding==0,c.c.orderable==0,c.c.uncertain.is_(True),
                c.c.uncertain_reason.in_(("FILL_REQUIRES_FRESH_CUSTODY","TERMINAL_REQUIRES_FRESH_CUSTODY"))).limit(2)).mappings().all()
            if len(rows)!=1:return None
            row=rows[0];before=_before(rt,row["symbol"])
            if before is None or not _no_pending(db,rt,before.symbol,before.cycle_id):return None
            after=replace(before,quantity=0,orderable=0)
            proof=_verify(db,rt,before,after,row,None,None,rt._gate.clock(),terminal_only=True,zero_discovery=True)
            if not isinstance(proof,tuple) or len(proof)!=5:return None
            return _ZeroCandidate(*proof,before.symbol,before.cycle_id,row["revision"],row["snapshot_id"])
    except (_Unproven,SettlementConflict,ValueError,TypeError,KeyError,AttributeError,ArithmeticError,sa.exc.SQLAlchemyError):
        return None


class _ZeroLost(RuntimeError):pass


def _digest(value):return sha256(_dump(value).encode()).hexdigest()

def _book_body(book):
    raw=asdict(book)
    raw["query_date"]=book.query_date.isoformat();raw["observed_at"]=book.observed_at.isoformat()
    raw["rows"]=[dict(asdict(row),notional=str(row.notional)) for row in book.rows]
    return raw

def _read_book(raw):
    data=dict(raw)
    if not isinstance(data.get("rows"),list) or len(data["rows"])>64:raise ValueError("bounded historical book required")
    data["query_date"]=date.fromisoformat(data["query_date"]);data["observed_at"]=datetime.fromisoformat(data["observed_at"])
    data["rows"]=tuple(OriginalOrder(**dict(row,notional=Decimal(row["notional"]))) for row in data["rows"])
    b=OriginalBook(**data)
    if _book_body(b)!=raw:raise ValueError("unproven book")
    return b

def _before(rt,symbol):
    rows=[p for p in rt.verified_workset.holding_proof.proven if p.symbol==symbol]
    if len(rows)!=1:return None
    p=rows[0]
    return p if p.owner=="US_STANDARD" and symbol!="TQQQ" and p.quantity>0 and p.orderable==p.quantity else None

def _idle(source):
    return (source is not None and source["failures"]==0 and source["next_ms"]==0 and all(source[k] is None for k in
        ("active_token","lease_until_ms","physical_token","physical_process_owner","physical_epoch","physical_term","physical_kind")))

def _no_pending(db,rt,symbol,cycle):
    g=rt._gateway;scope=rt._scope;account=rt.receipts.account
    phys=dict(market="US",account=account,symbol=symbol)
    binding=g.binding
    rows=db.execute(sa.select(binding).where(g._where(binding,phys))).mappings().all()
    if len(rows)!=1 or (rows[0]["epoch"],rows[0]["owner"],rows[0]["lifecycle"])!=(scope.epoch,"US_STANDARD",cycle):return False
    for t in (g.reservations,rt._cash_gate.reserved):
        if db.execute(sa.select(t.c.attempt_id).where(g._where(t,phys),t.c.terminal.is_(False)).limit(1)).first():return False
    r=g.receipts
    if db.execute(sa.select(r.c.digest).where(g._where(r,phys),r.c.state.in_(("PENDING","CONFLICT"))).limit(1)).first():return False
    a=g.actions
    if db.execute(sa.select(a.c.action_key).where(a.c.env=="practice",a.c.market=="US",a.c.account_id==account,
            a.c.strategy_owner=="US_STANDARD",a.c.lifecycle_id==cycle,
            sa.or_(a.c.active_attempt_id.is_not(None),a.c.action_state.in_(("IN_FLIGHT","UNCERTAIN")))).limit(1)).first():return False
    # Unknown physical ACK/receipt cannot be hidden by the chosen lineage.
    for table in (g.ack_bindings,r):
        paired=sa.or_(*(sa.exists(sa.select(t.c.attempt_id).where(t.c.attempt_id==table.c.attempt_id,g._where(t,phys)))
            for t in (g.reservations,rt._cash_gate.reserved)))
        if db.execute(sa.select(table.c.attempt_id).where(g._where(table,phys),~paired).limit(1)).first():return False
    from .us_prepared_protection import _active_protection
    e=rt._inbox.events
    return db.execute(sa.select(e.c.id).where(e.c.lane_key==rt._inbox.key(scope,Lane.PB1_PROTECTION),
        e.c.symbol==symbol,_active_protection(e)).limit(1)).first() is None

def _lineage(db,rt,row,before,marker,book):
    after=replace(before,quantity=0,orderable=0)
    observed=datetime.fromisoformat(marker["source_observed"])
    source_body=dict(holding=0,revision=marker["revision"],source_token=marker["source_token"],
        source_observed=marker["source_observed"],lane_term=marker["lane_term"])
    if not _no_pending(db,rt,before.symbol,before.cycle_id):return False
    actual=_verify(db,rt,before,after,row,source_body,None,observed,zero_book=book)
    return (isinstance(actual,tuple) and actual==(marker["terminal_attempt"],marker["terminal_broker"],marker["terminal_exchange"],
        marker["terminal_qty"],Decimal(marker["terminal_notional"])))

@dataclass(frozen=True)
class _OwnedZeroProof:
    ctx:NativeAdmissionContext
    pair:OwnedUSZeroBalance
    before_row:object
    started:datetime
    ended:datetime
    def _current_time(self):
        try:
            from .owned_intraday_sell_cash import _ReadyBook
            if (type(self.pair) is not OwnedUSZeroBalance or type(self.pair.book) is not OriginalBook
                    or type(self.pair.account) is not OriginalBalance or type(self.pair.ready) is not _ReadyBook
                    or type(self.pair.ready.candidate) is not _ZeroCandidate or self.pair.ready.book is not self.pair.book
                    or not self.ctx._local_current()):return False
            begin=monotonic();sample=self.ctx.owner._source_clock()
            exact=self.ctx._local_current()
            with self.ctx.cadence._guard:
                exact=exact and self.ctx.cadence._sell_account_active and self.ctx.cadence._notice==self.pair.ready.receipt_notice
            elapsed=monotonic()-begin
            if not exact or not isfinite(elapsed) or elapsed<0:return False
            effective=sample+timedelta(seconds=elapsed)
            book=self.pair.book.observed_at;acct=self.pair.account.observed_at
            return (effective,monotonic()) if (self.pair.ready.started<=book<=self.pair.ready.ended<=self.pair.account_started<=acct<=self.pair.account_ended
                and self.started<=self.pair.account_started<=self.pair.account_ended<=self.ended<=sample<=effective<book+timedelta(seconds=30)
                and self.ctx.owner._protection_gate().window.allows(self.ctx.rt._scope,Lane.PB1_PROTECTION,effective)
                and not self.ctx.owner._stop.is_set()) else None
        except (ValueError,TypeError,AttributeError,ArithmeticError):return None
    def current(self):return bool(self._current_time())
    def current_locked(self,db):
        # Last local owner/clock check before taking durable owner row.
        # No coordinator/gate lock or external clock after that DB lock.
        sampled=self._current_time()
        if not sampled:return False
        effective,start=sampled;d=self.ctx.owner;r=d._coordinator.registry;s=d._bridge._supervisor
        exact=r.locked_current(db,s.owner,credential_fingerprint=d._coordinator.fingerprint)
        elapsed=monotonic()-start
        if not isfinite(elapsed) or elapsed<0:return False
        end=effective+timedelta(seconds=elapsed)
        return (exact and end<self.pair.book.observed_at+timedelta(seconds=30)
            and d._protection_gate().window.allows(self.ctx.rt._scope,Lane.PB1_PROTECTION,end) and not d._stop.is_set())
    def locked(self,db,*,g,cash,scope,writer_term,row,orderable,balance_fence):
        rt=self.ctx.rt;before=_before(rt,row["symbol"])
        if (not self.current() or rt._gateway is not g or rt._cash_gate is not cash or scope!=rt._scope
                or writer_term!=rt._writer_term or before is None or orderable!=0 or row["holding"]!=0 or row["orderable"]!=0
                or row["uncertain"] is not True or row["uncertain_reason"] not in ("FILL_REQUIRES_FRESH_CUSTODY","TERMINAL_REQUIRES_FRESH_CUSTODY")
                or (row["symbol"],row["snapshot_id"],row["revision"])!=(self.before_row.symbol,self.before_row.snapshot_id,self.before_row.revision)
                or self.before_row.owner!="US_STANDARD" or self.before_row.lifecycle!=before.cycle_id
                or (self.pair.ready.candidate.symbol,self.pair.ready.candidate.cycle,self.pair.ready.candidate.revision,self.pair.ready.candidate.snapshot)!=
                    (before.symbol,before.cycle_id,row["revision"],row["snapshot_id"])):return None
        book=self.pair.book;account=self.pair.account;key=dict(market="US",account=rt.receipts.account)
        try:
            if (balance_fence[1:]!=(account.observed_at,before.owner,before.cycle_id,self.ctx.token,account.rows_sha256)
                    or account.observed_at!=self.ctx.observed or not book.observed_at<=account.observed_at
                    or len(book.rows)>64
                    or not book.verified(market="US",account_scope=key["account"],query_date=scope.trading_date,
                        started=self.pair.ready.started,ended=self.pair.ready.ended)
                    or not account.verified(market="US",account_scope=key["account"],epoch=scope.epoch,
                        trade_date=scope.trading_date,started=self.pair.account_started,ended=self.pair.account_ended)
                    or not any(r.symbol==before.symbol and r.holding==r.orderable==0 for r in account.rows)):
                return None
            p=g.balance_poll_state
            source=db.execute(sa.select(p).where(g._where(p,key))).mappings().one_or_none()
            roster=dict(observed=account.observed_at.isoformat(),rows_sha256=account.rows_sha256,
                rows=[[r.symbol,r.holding,r.orderable] for r in account.rows])
            if (not _idle(source) or source["verified_token"]!=self.ctx.token or source["verified_roster"]!=roster
                    or source["verified_source_digest"]!=account_source_digest(scope,writer_term,self.ctx.token,
                        roster["observed"],roster["rows_sha256"])):return None
            lane_key=rt._inbox.key(scope,Lane.PB1_PROTECTION)
            lane=db.execute(sa.select(rt._inbox.lanes.c.term).where(rt._inbox.lanes.c.key==lane_key)).scalar_one_or_none()
            if type(lane) is not int or lane<1:return None
            marker=dict(kind="US_CLOSED_MEMBER_V1",symbol=before.symbol,cycle=before.cycle_id,
                market="US",account=key["account"],epoch=scope.epoch,date=scope.trading_date.isoformat(),term=writer_term,
                revision=row["revision"]+1,initial_qty=before.quantity,lane_term=lane,source_token=self.ctx.token,
                source_observed=account.observed_at.isoformat(),balance_rows_sha256=account.rows_sha256,
                terminal_attempt=self.pair.ready.candidate.attempt,terminal_broker=self.pair.ready.candidate.broker_order_no,
                terminal_exchange=self.pair.ready.candidate.exchange,terminal_qty=self.pair.ready.candidate.qty,
                terminal_notional=str(self.pair.ready.candidate.notional),book=_book_body(book))
            from .us_closed_member_native_route import symbol_guard
            # Existing writer is already held. A simultaneous native offer
            # either wins the shared per-symbol try-lock and installs first
            # (zero proof then remains unproven), or defers its exact FIFO
            # head until the zero transaction is committed.
            if db.dialect.name=="postgresql" and not symbol_guard(db,scope,before.symbol):return None
            if not _lineage(db,rt,row,before,marker,book) or not self.current():return None
            return marker
        except (_Unproven,SettlementConflict,ValueError,TypeError,KeyError,AttributeError,ArithmeticError,sa.exc.SQLAlchemyError):return None

def verify_closed_member(db,rt,before,source,native):
    """Exact historical terminal proof plus newest explicit zero account row.

    Does not mutate frozen membership or authorize entry of the old symbol.
    Original book is historical; latest complete current roster is mandatory.
    """
    if before.owner!="US_STANDARD" or before.symbol=="TQQQ" or before.quantity<=0:return False
    scope=rt._scope;g=rt._gateway;term=rt._writer_term
    physical=dict(market="US",account=rt.receipts.account,symbol=before.symbol)
    try:
        if not _idle(source) or len([r for r in native if r.symbol==before.symbol and r.holding==r.orderable==0])!=1:return False
        row=db.execute(sa.select(g.custody).where(g._where(g.custody,physical))).mappings().one_or_none()
        if row is None or row["holding"]!=0 or row["orderable"]!=0 or row["uncertain"] is not False:return False
        proof=row["account_source_proof"]
        if not isinstance(proof,dict) or not isinstance(proof.get("closed_member"),dict):return False
        marker=proof["closed_member"]
        if (_digest(marker)!=proof.get("closed_member_digest") or set(marker)!={"kind","symbol","cycle","market","account","epoch",
                "date","term","revision","initial_qty","lane_term","source_token","source_observed","balance_rows_sha256","book",
                "terminal_attempt","terminal_broker","terminal_exchange","terminal_qty","terminal_notional"}
                or any(type(marker[k]) is not int for k in ("term","revision","initial_qty","lane_term","terminal_qty"))
                or any(not isinstance(marker[k],str) or not marker[k] for k in ("terminal_attempt","terminal_broker","terminal_exchange","terminal_notional"))
                or marker["terminal_qty"]!=before.quantity
                or not Decimal(marker["terminal_notional"]).is_finite() or Decimal(marker["terminal_notional"])<=0
                or (marker["kind"],marker["symbol"],marker["cycle"],marker["market"],marker["account"],marker["epoch"],marker["date"],
                    marker["term"],marker["revision"],marker["initial_qty"])!=("US_CLOSED_MEMBER_V1",before.symbol,before.cycle_id,
                    "US",physical["account"],scope.epoch,scope.trading_date.isoformat(),term,row["revision"],before.quantity)
                or set(proof)!={"snapshot","market","account","symbol","owner","lifecycle","epoch","date","term","revision",
                    "holding","orderable","observed","source_token","source_digest","rows_sha256","closed_member","closed_member_digest"}
                or any(type(proof[k]) is not int for k in ("term","revision","holding","orderable"))
                or (proof["market"],proof["account"],proof["symbol"],proof["owner"],proof["lifecycle"],proof["epoch"],
                    proof["date"],proof["term"])!=("US",physical["account"],before.symbol,before.owner,before.cycle_id,
                    scope.epoch,scope.trading_date.isoformat(),term)
                or (proof.get("snapshot"),proof.get("revision"),proof.get("holding"),proof.get("orderable"),proof.get("source_token"),
                    proof.get("observed"),proof.get("rows_sha256"))!=(row["snapshot_id"],row["revision"],0,0,marker["source_token"],
                    marker["source_observed"],marker["balance_rows_sha256"])
                or proof.get("source_digest")!=account_source_digest(scope,term,marker["source_token"],marker["source_observed"],marker["balance_rows_sha256"])):
            return False
        book=_read_book(marker["book"]);initial=datetime.fromisoformat(marker["source_observed"])
        if not timedelta(0)<=initial-book.observed_at<timedelta(seconds=30):return False
        if not book.verified(market="US",account_scope=physical["account"],query_date=scope.trading_date,
                started=book.observed_at,ended=initial):return False
        if not initial<=datetime.fromisoformat(source["verified_roster"]["observed"]):return False
        return _lineage(db,rt,row,before,marker,book)
    except (_Unproven,SettlementConflict,ValueError,TypeError,KeyError,AttributeError,ArithmeticError,sa.exc.SQLAlchemyError):return False
