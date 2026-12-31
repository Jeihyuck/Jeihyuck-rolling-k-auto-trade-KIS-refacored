"""Owned US ordinary terminal SELL account cash, explicit source only.

The independent read-only book lane never owns the physical balance lease.
Only a ready exact original book may select one alternate native account
callback replacing ONE normal GET under its existing durable physical lease.
The account callback supplies independently verified spendable and balance;
no calculated proceeds, fee, inferred zero, dedicated trigger, repeat account
GET or new order privilege. Cash commits after ordinary custody handoff.
"""
from dataclasses import dataclass
from datetime import datetime,timedelta
from decimal import Decimal
from hashlib import sha256
from math import isfinite
from time import monotonic
from uuid import uuid4
import sqlalchemy as sa

from trader.settlement.core import SettlementConflict
from .decision_events import Lane
from .recovery_sources import OriginalBalance,OriginalBook
from .close_review import FinalBrokerSnapshot,_proof_valid
from .close_order_review import FinalOrderSnapshot,FinalOrder
from .balance_custody_evidence import account_source_digest
from .us_new_holding_admission import NativeAdmissionContext
from .original_ack_identity import original_ack_aliases
from .settlement_inbox import _decode_sell_receipt
from .us_sell_cash_refresh import USSellCashProof


@dataclass(frozen=True)
class OwnedIntradaySellCashSource:
    book:OriginalBook
    balance:OriginalBalance
    broker:FinalBrokerSnapshot


@dataclass(frozen=True)
class OwnedIntradaySellCashAccount:
    balance:OriginalBalance
    broker:FinalBrokerSnapshot


@dataclass(frozen=True)
class _TerminalSell:
    attempt:str
    action:str
    symbol:str
    client:str
    receipt_digest:str
    qty:int
    notional:Decimal
    broker_order_no:str
    exchange:str
    cash_snapshot:str
    cash_revision:int


def _candidate(db,rt):
    """Exact bounded prior terminal ordinary soft stop; read-only prefilter.

    All economic and account-wide original book predicates remain in the
    existing locked cash kernel. Dedicated/unknown/unlinked are not triggers.
    """
    g=rt._gateway;b=rt._cash_gate;scope=rt._scope;key=dict(market="US",account=rt.receipts.account)
    w=db.execute(sa.select(g.writer).where(g._where(g.writer,key))).mappings().one_or_none()
    cash=db.execute(sa.select(b.cash).where(g._where(b.cash,key))).mappings().one_or_none()
    if (w is None or w["term"]!=rt._writer_term or w["epoch"]!=scope.epoch or cash is None or cash["uncertain"] is not True
            or cash["currency"]!="USD" or cash["epoch"]!=scope.epoch or not isinstance(cash["snapshot_id"],str)
            or not cash["snapshot_id"] or type(cash["revision"]) is not int):return None
    for t in (g.reservations,b.reserved):
        if db.execute(sa.select(t.c.attempt_id).where(g._where(t,key),t.c.terminal.is_(False)).limit(1)).first():return None
    r,a,t,k,rr,j=g.reservations,g.actions,g.attempts,g.ack_bindings,g.receipts,g.dispatch_journal
    # Account-wide cash refresh cannot distinguish an earlier full-zero
    # liquidation already included in an explicit manual journal: that
    # journal retains a digest, not the original proof body per order.
    # Do not let this positive-only worker indirectly automate that zero.
    hard_scope=sa.and_(a.c.env=="practice",a.c.market=="US",a.c.account_id==key["account"],
        a.c.trading_epoch_id==scope.epoch,a.c.trade_date==scope.trading_date,a.c.strategy_owner=="US_STANDARD",
        a.c.action=="SELL:HARD_STOP_FULL_EXIT")
    zero_terminal=sa.exists(sa.select(r.c.attempt_id).where(r.c.action_key==a.c.action_key,g._where(r,key),
        r.c.terminal.is_(True),r.c.filled>0,r.c.filled==r.c.requested))
    if db.execute(sa.select(a.c.action_key).where(hard_scope,
            sa.or_(a.c.cumulative_filled_qty>0,a.c.action_state=="SATISFIED",zero_terminal)).limit(1)).first():return None
    # Neither an edited claim state nor an orphaned action row can make a
    # retained native full-exit receipt / zero marker ordinary auto cash.
    if db.execute(sa.select(rr.c.digest).where(g._where(rr,key),
            rr.c.body["identity"]["action"].as_string()=="SELL:HARD_STOP_FULL_EXIT",
            rr.c.body["identity"]["strategy_owner"].as_string()=="US_STANDARD",
            rr.c.body["identity"]["trade_date"].as_string()==scope.trading_date.isoformat(),
            rr.c.body["observation"]["cumulative_qty"].as_integer()>0).limit(1)).first():return None
    if db.execute(sa.select(g.custody.c.symbol).where(g._where(g.custody,key),
            g.custody.c.account_source_proof["closed_member"]["date"].as_string()==scope.trading_date.isoformat()).limit(1)).first():return None
    if db.execute(sa.select(rr.c.digest).where(g._where(rr,key),rr.c.state.in_(("PENDING","CONFLICT"))).limit(1)).first():return None
    if db.execute(sa.select(a.c.action_key).where(a.c.env=="practice",a.c.market=="US",a.c.account_id==key["account"],
            sa.or_(a.c.active_attempt_id.is_not(None),a.c.action_state.in_(("IN_FLIGHT","UNCERTAIN")))).limit(1)).first():return None
    c=g.custody
    src=r.join(a,r.c.action_key==a.c.action_key).join(t,r.c.attempt_id==t.c.attempt_id).join(k,r.c.attempt_id==k.c.attempt_id).join(j,
        r.c.attempt_id==j.c.attempt_id).join(rr,rr.c.attempt_id==r.c.attempt_id).join(c,sa.and_(c.c.market==r.c.market,c.c.account==r.c.account,c.c.symbol==r.c.symbol))
    rows=db.execute(sa.select(r.c.attempt_id,r.c.action_key,r.c.symbol,r.c.client_key,r.c.requested,k.c.broker_order_no,k.c.exchange,
        rr.c.digest,rr.c.body,rr.c.state,rr.c.native_kr_book_proof,rr.c.market,rr.c.account,rr.c.symbol.label("receipt_symbol")
        ).select_from(src).where(g._where(r,key),r.c.symbol.in_(tuple(rt._workset.pb1_holdings-{"TQQQ"})),r.c.terminal.is_(True),
        r.c.requested==r.c.filled,r.c.writer_term==rt._writer_term,r.c.native_economics_mode.is_(None),c.c.holding>0,
        a.c.env=="practice",a.c.market=="US",a.c.account_id==key["account"],a.c.trading_epoch_id==scope.epoch,
        a.c.strategy_owner=="US_STANDARD",a.c.trade_date==scope.trading_date,a.c.action=="SELL:SOFT_STOP_LOSS",
        a.c.action_instance.is_(None),a.c.action_state=="SATISFIED",a.c.active_attempt_id.is_(None),
        a.c.target_qty==r.c.requested,a.c.cumulative_filled_qty==r.c.filled,a.c.remaining_target_qty==0,
        t.c.action_key==r.c.action_key,t.c.client_order_key==r.c.client_key,t.c.authoritative.is_(True),
        t.c.attempt_no==1,t.c.attempt_state=="FILLED",t.c.requested_qty==r.c.requested,t.c.cumulative_filled_qty==r.c.filled,
        k.c.market=="US",k.c.account==key["account"],k.c.symbol==r.c.symbol,k.c.side=="SELL",k.c.client_key==r.c.client_key,
        k.c.trade_date==scope.trading_date,j.c.action_key==r.c.action_key,j.c.writer_term==rt._writer_term,
        j.c.status.in_(("POSSIBLE_SEND","FAKE_ACK_LOST","FAKE_ACK_OBSERVED")),rr.c.state=="APPLIED",
        rr.c.market=="US",rr.c.account==key["account"],rr.c.symbol==r.c.symbol,
        rr.c.body["observation"]["side"].as_string()=="SELL",
        sa.cast(rr.c.body["observation"]["cumulative_qty"].as_string(),sa.Text)==sa.cast(r.c.requested,sa.Text)).limit(2)).mappings().all()
    if len(rows)!=1:return None
    x=rows[0]
    # Decode the original retained row using existing strict body/digest
    # verifier. Scope fields from the join are not a substitute.
    receipt=db.execute(sa.select(rr).where(rr.c.digest==x["digest"])).mappings().one()
    body,ident,obs,attempt,physical=_decode_sell_receipt(receipt,receipt["digest"])
    if (ident.action_key!=x["action_key"] or ident.market!="US" or ident.account_id!=key["account"]
            or ident.env!="practice" or ident.trading_epoch_id!=scope.epoch or ident.trade_date!=scope.trading_date or ident.strategy_owner!="US_STANDARD"
            or (obs.env,obs.market,obs.account_scope,obs.trading_epoch_id,obs.strategy_owner,obs.position_cycle_id,obs.broker_trade_date)!=
                (ident.env,ident.market,ident.account_id,ident.trading_epoch_id,ident.strategy_owner,ident.lifecycle_id,ident.trade_date)
            or attempt!=x["attempt_id"] or physical!={**key,"symbol":x["symbol"]}
            or receipt["native_kr_book_proof"] is not None or obs.execution_qty is not None
            or obs.side!="SELL" or obs.currency!="USD" or obs.client_order_key!=x["client_key"]
            or obs.exchange!=x["exchange"] or obs.broker_order_no not in original_ack_aliases("US",x["broker_order_no"])
            or obs.evidence_type!="KIS_ORDER_CUMULATIVE_ACTUAL" or obs.requested_qty!=x["requested"] or obs.cumulative_qty!=x["requested"]
            or not isinstance(obs.execution_price,Decimal) or not obs.execution_price.is_finite() or obs.execution_price<=0):return None
    from .us_prepared_quantity_rebind import verify_cash_terminal
    if not verify_cash_terminal(db,rt,x["symbol"]):return None
    return _TerminalSell(attempt,ident.action_key,x["symbol"],x["client_key"],receipt["digest"],x["requested"],
        obs.execution_price*Decimal(x["requested"]),x["broker_order_no"],x["exchange"],cash["snapshot_id"],cash["revision"])


def discover(rt):
    try:
        with rt._gateway.engine.connect() as db:candidate=_candidate(db,rt)
        return candidate,"NO_ELIGIBLE_TERMINAL_SELL" if candidate is None else "TERMINAL_SELL_SOURCE_DUE"
    except (SettlementConflict,ValueError,TypeError,KeyError,AttributeError,ArithmeticError,sa.exc.SQLAlchemyError):
        return None,"TERMINAL_SELL_DISCOVERY_UNPROVEN"


def _orders(scope,book):
    return FinalOrderSnapshot(scope,book.observed_at,book.rows_sha256,True,
        tuple(FinalOrder(r.symbol,r.exchange,r.order_no,r.side,r.requested,r.filled,r.cancelled,r.open_qty,
            r.notional,r.cancel_order_no) for r in book.rows))


def _book_valid(rt,candidate,b,started,ended):
    try:
        if (type(b) is not OriginalBook or not started<=b.observed_at<=ended
                or ended-b.observed_at>=timedelta(seconds=30)
                or not b.verified(market="US",account_scope=rt.receipts.account,query_date=rt._scope.trading_date,
                    started=started,ended=ended)):return False
        alias=original_ack_aliases("US",candidate.broker_order_no)
        rows=[r for r in b.rows if r.exchange==candidate.exchange and r.order_no in alias]
        return (len(rows)==1 and rows[0].symbol==candidate.symbol and rows[0].side=="SELL"
            and rows[0].requested==rows[0].filled==candidate.qty and rows[0].open_qty==rows[0].cancelled==0
            and rows[0].notional==candidate.notional)
    except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):return False


@dataclass(frozen=True)
class _ReadyBook:
    candidate:_TerminalSell
    book:OriginalBook
    started:datetime
    ended:datetime
    receipt_notice:int


def _source_valid(rt,candidate,source,book_started,book_ended,account_started,account_ended):
    scope=rt._scope;account=rt.receipts.account
    try:
        if (type(source) is not OwnedIntradaySellCashSource or type(source.book) is not OriginalBook
                or type(source.balance) is not OriginalBalance or type(source.broker) is not FinalBrokerSnapshot):return False
        b=source.book;a=source.balance;p=source.broker
        if (not book_started<=b.observed_at<=book_ended<=account_started<=a.observed_at<=account_ended
                or account_ended-b.observed_at>=timedelta(seconds=30)
                or not _book_valid(rt,candidate,b,book_started,book_ended)
                or not a.verified(market="US",account_scope=account,epoch=scope.epoch,trade_date=scope.trading_date,started=account_started,ended=account_ended)
                or not _proof_valid(p,b.observed_at,account_ended,scope) or p.observed_at!=a.observed_at or p.currency!="USD"
                or tuple((r.symbol,r.holding,r.orderable) for r in p.holdings)!=tuple((r.symbol,r.holding,r.orderable) for r in a.rows)
                or p.source_digest!=sha256((a.rows_sha256+"|"+p.currency+"|"+str(p.spendable)).encode()).hexdigest()):return False
        alias=original_ack_aliases("US",candidate.broker_order_no)
        rows=[r for r in b.rows if r.exchange==candidate.exchange and r.order_no in alias]
        return (len(rows)==1 and rows[0].symbol==candidate.symbol and rows[0].side=="SELL"
            and rows[0].requested==rows[0].filled==candidate.qty and rows[0].open_qty==rows[0].cancelled==0
            and rows[0].notional==candidate.notional)
    except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):return False


@dataclass(frozen=True)
class _OwnedSellCashContext:
    ctx:NativeAdmissionContext
    candidate:_TerminalSell
    source:OwnedIntradaySellCashSource
    book_started:datetime
    book_ended:datetime
    account_started:datetime
    account_ended:datetime
    receipt_notice:int
    proof:USSellCashProof
    def _sample(self):
        try:
            if not self.ctx._local_current():return None
            start=monotonic();now=self.ctx.owner._source_clock()
            exact=self.ctx._local_current()
            with self.ctx.cadence._guard:
                exact=exact and self.ctx.cadence._sell_account_active and self.ctx.cadence._notice==self.receipt_notice
            elapsed=monotonic()-start
            if not exact or not isfinite(elapsed) or elapsed<0:return None
            effective=now+timedelta(seconds=elapsed);b=self.source.book.observed_at;a=self.source.balance.observed_at
            if not (self.book_started<=b<=self.book_ended<=self.account_started<=a<=self.account_ended<=now<=effective<b+timedelta(seconds=30)
                    and self.ctx.owner._protection_gate().window.allows(self.ctx.rt._scope,Lane.PB1_PROTECTION,effective)
                    and not self.ctx.owner._stop.is_set()):return None
            return effective,monotonic()
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):return None

    def locked(self,db,*,gateway,cash,scope,writer_term,proof):
        rt=self.ctx.rt
        if (proof is not self.proof or rt._gateway is not gateway or rt._cash_gate is not cash or rt._scope!=scope
                or rt._writer_term!=writer_term or proof.original_orders!=_orders(scope,self.source.book)
                or proof.broker_snapshot is not self.source.broker or not self._sample()
                or not _source_valid(rt,self.candidate,self.source,self.book_started,self.book_ended,self.account_started,self.account_ended)):return False
        account=self.source.balance;tbl=gateway.balance_poll_state;key=dict(market="US",account=rt.receipts.account)
        row=db.execute(sa.select(tbl).where(gateway._where(tbl,key))).mappings().one_or_none()
        roster=dict(observed=account.observed_at.isoformat(),rows_sha256=account.rows_sha256,
            rows=[[r.symbol,r.holding,r.orderable] for r in account.rows])
        if (row is None or row["verified_token"]!=self.ctx.token or row["verified_roster"]!=roster
                or row["failures"]!=0 or row["next_ms"]!=0 or any(row[n] is not None for n in ("active_token","lease_until_ms",
                    "physical_token","physical_process_owner","physical_epoch","physical_term","physical_kind"))
                or row["verified_source_digest"]!=account_source_digest(scope,writer_term,self.ctx.token,
                    roster["observed"],roster["rows_sha256"]) or account.observed_at!=self.ctx.observed):return False
        return _candidate(db,rt)==self.candidate and bool(self._sample())

    def current_locked(self,db,proof):
        if proof is not self.proof:return False
        sample=self._sample()
        if sample is None:return False
        effective,start=sample;d=self.ctx.owner;r=d._coordinator.registry;s=d._bridge._supervisor
        exact=r.locked_current(db,s.owner,credential_fingerprint=d._coordinator.fingerprint)
        elapsed=monotonic()-start
        if not isfinite(elapsed) or elapsed<0:return False
        end=effective+timedelta(seconds=elapsed)
        return (exact and end<self.source.book.observed_at+timedelta(seconds=30)
            and d._protection_gate().window.allows(self.ctx.rt._scope,Lane.PB1_PROTECTION,end) and not d._stop.is_set())


def commit(cadence,owner,result,ready,source,started,ended):
    candidate=ready.candidate
    rt=cadence._rt
    if (result.source_status!="BALANCE_SOURCE_VERIFIED" or result.source_observed_at is None
            or not _source_valid(rt,candidate,source,ready.started,ready.ended,started,ended)
            or source.balance.observed_at!=result.source_observed_at):return "SELL_CASH_ORIGINAL_SOURCE_UNPROVEN"
    if dict(result.outcomes).get(candidate.symbol)!="CUSTODY_REFRESHED_NO_ORDER_AUTHORITY":return "SELL_CASH_CUSTODY_UNVERIFIED"
    proof=USSellCashProof(rt._scope,candidate.cash_snapshot,"owned-sell-cash-"+uuid4().hex,candidate.cash_revision,
        rt._writer_term,_orders(rt._scope,source.book),source.broker)
    ctx=_OwnedSellCashContext(NativeAdmissionContext(result.source_token,result.source_observed_at,rt,cadence,owner),
        candidate,source,ready.started,ready.ended,started,ended,ready.receipt_notice,proof)
    try:return rt._sell_cash_refresh.refresh(scope=rt._scope,writer_term=rt._writer_term,now=rt._gate.clock,
        proof=proof,_owned_context=ctx)
    except (SettlementConflict,ValueError,TypeError,KeyError,AttributeError,ArithmeticError,sa.exc.SQLAlchemyError):
        return "SELL_CASH_OWNED_PROOF_UNPROVEN"
