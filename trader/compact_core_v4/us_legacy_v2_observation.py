"""Read-only original V2 carry hard-stop observation, never an order scope.

Original DB history completeness/authentication is supplied by a native adapter.
The isolated consumer compares its exact original order facts with complete KIS
books and current physical custody; it never invents portfolio/cycle identity.
"""
from dataclasses import dataclass,asdict
from datetime import date,datetime,timedelta
from decimal import Decimal
from hashlib import sha256
import json
from math import isfinite
import re

from trader.us.entry_exit_contract import (US_ENTRY_EXIT_CONTRACT_VERSION,
    verify_us_entry_exit_contract)
from .decision_events import Scope,Lane
from .decision_payload import _dump,_scope
from .recovery_sources import OriginalOrder,OriginalBook,OriginalBalance,original_book_number
from .holding_ownership import HoldingProof
from .ws_owner import ScopedWSOwner,WSOwner

NAMESPACE="LEGACY_V2_HARD_STOP_OBSERVATION:"
MAX_AGE=timedelta(seconds=60)
MAX_QUOTE_AGE=timedelta(seconds=5)


@dataclass(frozen=True)
class LegacyV2Order:
    # Scope of a verified historical query, not a reconstructed order scope.
    scope: Scope
    trade_date: date
    order: OriginalOrder
    owner: str
    lifecycle_ref: str
    contract_sha: str
    status: str
    portfolio_epoch: str|None=None
    position_cycle: str|None=None


@dataclass(frozen=True)
class LegacyV2Lifecycle:
    env: str
    account: str
    trading_epoch: str
    owner: str
    lifecycle_id: str
    opened_trade_date: date
    is_open: bool
    portfolio_epoch: str|None=None
    position_cycle: str|None=None


@dataclass(frozen=True)
class LegacyV2History:
    scope: Scope
    symbol: str
    exchange: str
    original_lifecycle: str
    opened: date
    captured_at: datetime
    contract_json: str
    # Native original position's independently verified cost; no invented
    # current-price fallback or arbitrary adjusted entry basis.
    verified_entry_price: Decimal
    orders: tuple[LegacyV2Order,...]
    complete_scoped_history: bool
    verified_no_stop_revision: bool
    original_lifecycle_proof: LegacyV2Lifecycle
    digest: str

    def evidence_digest(self):
        rows=[]
        for row in self.orders:
            data=asdict(row.order);data["notional"]=str(row.order.notional)
            rows.append([_scope(row.scope),row.trade_date.isoformat(),data,row.owner,
                row.lifecycle_ref,row.contract_sha,row.status,row.portfolio_epoch,row.position_cycle])
        life=asdict(self.original_lifecycle_proof)
        life["opened_trade_date"]=self.original_lifecycle_proof.opened_trade_date.isoformat()
        return sha256(_dump(["US_LEGACY_V2_ORIGINAL_HISTORY_V1",_scope(self.scope),
            self.symbol,self.exchange,self.original_lifecycle,self.opened.isoformat(),
            self.captured_at.isoformat(),self.contract_json,str(self.verified_entry_price),
            rows,self.complete_scoped_history,
            self.verified_no_stop_revision,life]).encode()).hexdigest()


@dataclass(frozen=True)
class LegacyHardStopObservation:
    status: str
    reason: str
    symbol: str
    observation_key: str|None=None
    observed_at: datetime|None=None
    quote_source_at: datetime|None=None
    quote_clock: str|None=None
    quote_observed_at: datetime|None=None
    hard_stop_touched: bool|None=None
    # No orderable qty, order identity, portfolio or cycle in this result.
    full_protection_assessed: bool=False
    order_authorized: bool=False


def _valid_age(now,stamp,age):
    return (isinstance(stamp,datetime) and stamp.tzinfo is not None
            and stamp.utcoffset() is not None and timedelta(0)<=now-stamp<=age)


def _order_key(day,row):
    return day,row.exchange,original_book_number("US",row.order_no)


def _order_facts(order):
    raw=asdict(order)
    raw["order_no"]=original_book_number("US",order.order_no)
    return raw


def _verified_original(history,books,balance,scope,now):
    """Exact single original BUY and fully settled reductions; no inferred rows."""
    if (type(history) is not LegacyV2History or history.scope!=scope or scope.market!="US"
            or not history.symbol or history.symbol=="TQQQ"
            or not history.exchange or not isinstance(history.original_lifecycle,str)
            or len(history.original_lifecycle)<20 or history.original_lifecycle.startswith(NAMESPACE)
            or type(history.opened) is not date or history.opened>=scope.trading_date
            or not _valid_age(now,history.captured_at,MAX_AGE)
            or history.complete_scoped_history is not True
            or history.verified_no_stop_revision is not True
            or type(history.original_lifecycle_proof) is not LegacyV2Lifecycle
            or history.original_lifecycle_proof.is_open is not True
            or type(history.original_lifecycle_proof.opened_trade_date) is not date
            or history.original_lifecycle_proof!=LegacyV2Lifecycle("practice",scope.account,scope.epoch,
                "US_STANDARD",history.original_lifecycle,history.opened,True)
            or not isinstance(history.orders,tuple) or not 1<=len(history.orders)<=100
            or not all(type(r) is LegacyV2Order for r in history.orders)
            or not isinstance(history.contract_json,str) or len(history.contract_json)>200_000
            or history.digest!=history.evidence_digest()):
        return None
    contract=json.loads(history.contract_json)
    if (not verify_us_entry_exit_contract(contract) or contract["version"]!=US_ENTRY_EXIT_CONTRACT_VERSION
            or contract.get("strategy_owner")!="US_STANDARD"
            or contract["management"].get("book")!="SWING_BOOK"
            or contract["management"].get("horizon")!="SWING_CARRY"):
        return None
    # No active revision is an explicitly supplied scoped query fact, not a
    # missing in-memory field. Active/unresolved revision is UNKNOWN here.
    threshold=contract["management"]["swing"].get("hard_stop")
    if type(threshold) not in (int,float) or not isfinite(threshold) or not 0<threshold<1:
        return None
    expected={};buys=[];sold=0
    for r in history.orders:
        o=r.order
        if (r.scope!=scope or r.owner!="US_STANDARD" or r.contract_sha!=contract["sha256"]
                or r.portfolio_epoch is not None or r.position_cycle is not None
                or type(r.trade_date) is not date or not history.opened<=r.trade_date<=scope.trading_date
                or type(o) is not OriginalOrder or not o.valid()
                or o.symbol!=history.symbol or o.exchange!=history.exchange
                or not isinstance(o.order_no,str)
                or re.fullmatch(r"[0-9]{1,20}",o.order_no) is None or not int(o.order_no)
                or r.status not in ("FILLED","RECONCILED")
                or o.open_qty or o.cancelled or o.filled!=o.requested):
            return None
        key=_order_key(r.trade_date,o)
        if key in expected:return None
        expected[key]=_order_facts(o)
        if o.side=="BUY":
            if r.trade_date!=history.opened or r.lifecycle_ref!="ENTRY:US_STANDARD:"+history.symbol:return None
            buys.append(o)
        else:
            # With no native intraday order clock in this narrow original
            # witness, same-day reduction chronology remains unproven.
            if r.trade_date<=history.opened or r.lifecycle_ref!=history.original_lifecycle:return None
            sold+=o.filled
    if len(buys)!=1 or buys[0].filled<=sold:return None
    # A full current-day book is mandatory in addition to independently
    # attested complete historical DB order dates. Exact native rows including
    # unknown/extra original orders must agree; no missing row inference.
    account=sha256(scope.account.encode()).hexdigest()
    days={r.trade_date for r in history.orders}|{scope.trading_date}
    if (not isinstance(books,tuple) or len(books)!=len(days)
            or any(type(b) is not OriginalBook for b in books)
            or {b.query_date for b in books}!=days
            or len({b.query_id for b in books})!=len(books)):
        return None
    actual={}
    for b in books:
        if len(b.rows)>10000 or not b.verified(market="US",account_scope=account,
                query_date=b.query_date,started=now-MAX_AGE,ended=now):return None
        for o in b.rows:
            if o.symbol!=history.symbol:continue
            key=_order_key(b.query_date,o)
            if key in actual:return None
            actual[key]=_order_facts(o)
    if actual!=expected:return None
    if (type(balance) is not OriginalBalance or not balance.verified(market="US",
            account_scope=account,epoch=scope.epoch,trade_date=scope.trading_date,
            started=now-MAX_AGE,ended=now)):
        return None
    rows=[r for r in balance.rows if r.symbol==history.symbol]
    # Do not infer executable qty from physical shares. Zero orderable can
    # still be observed only as a touched price threshold, not SELL or HOLD.
    if len(rows)!=1 or rows[0].holding!=buys[0].filled-sold:return None
    price=history.verified_entry_price
    derived=buys[0].notional/Decimal(buys[0].filled)
    # Original position may use the exact native numeric result or its
    # deterministic legacy float projection. No tolerance or price guess.
    if (type(price) is not Decimal or not price.is_finite() or price<=0
            or price not in (derived,Decimal(str(float(derived))))):
        return None
    return float(price),float(threshold),contract["sha256"]


def observe_legacy_hard_stop(runtime,*,symbol,history,books,balance,gate,owner,
                             native_price_field,max_quote_age):
    """Evaluate actual existing V2 hard-stop math through the shared native feed.

    No claims, SQL, reservations, order I/O or full-coverage advancement. The
    original order/holding proof is revalidated across restart.
    """
    unknown=lambda reason:LegacyHardStopObservation("UNKNOWN_INPUT",reason,symbol)
    try:
        scope=runtime._scope;now=runtime._protection_gate.clock()
        h=runtime.verified_workset.holding_proof
        if (type(h) is not HoldingProof or h.scope!=scope or h.account_proven is not True
                or not scope.account.startswith("practice:")
                or symbol!=history.symbol or symbol=="TQQQ"
                or "*" in dict(h.blocked)
                or symbol in h.pb1_symbols or symbol in h.infinite_symbols
                or symbol not in h.legacy_unbound_symbols
                or tuple(reason for s,reason in h.blocked if s==symbol)!=("OWNER_OR_LIFECYCLE_UNPROVEN",)
                or type(gate) is not ScopedWSOwner or type(owner) is not WSOwner or owner.scope!=scope
                or not gate.is_current(owner)
                or native_price_field not in ("bid","last")
                or not isinstance(max_quote_age,timedelta) or not timedelta(0)<max_quote_age<=MAX_QUOTE_AGE
                or not runtime._protection_gate.window.allows(scope,Lane.PB1_PROTECTION,now)):
            return unknown("LEGACY_SCOPE_OR_NATIVE_SOURCE_UNPROVEN")
        verified=_verified_original(history,books,balance,scope,now)
        if verified is None:return unknown("LEGACY_ORIGINAL_OR_CUSTODY_UNPROVEN")
        entry,threshold,contract_sha=verified
        if not isfinite(entry) or entry<=0:return unknown("LEGACY_ENTRY_COST_UNPROVEN")
        current=runtime._protection_gate.clock()
        if current<now or not runtime._protection_gate.window.allows(scope,Lane.PB1_PROTECTION,current):
            return unknown("LEGACY_SESSION_OR_CLOCK_UNPROVEN")
        if any(not _valid_age(current,t,MAX_AGE) for t in (
                history.captured_at,balance.observed_at,*(b.observed_at for b in books))):
            return unknown("LEGACY_SOURCE_EXPIRED")
        q=runtime._native_quote_fence.read_bound_observation(gate,owner,symbol,
                    now=current,max_source_age=max_quote_age,max_observed_age=max_quote_age,
                    require_two_sided=False)
        if q is None or not runtime._native_quote_fence.current(q.event):
            return unknown("LEGACY_NATIVE_QUOTE_UNPROVEN")
        if not runtime._protection_gate.window.start<=q.event.source_at<=q.event.observed_at<=current:
            return unknown("LEGACY_NATIVE_QUOTE_UNPROVEN")
        mark=getattr(q,native_price_field)
        if mark is None or not isfinite(float(mark)) or float(mark)<=0:return unknown("LEGACY_NATIVE_MARK_UNPROVEN")
        # Exact legacy evaluate_exit arithmetic; deliberately not a general HOLD.
        touched=(float(mark)-entry)/entry<=-threshold
        key=NAMESPACE+sha256(_dump([_scope(scope),symbol,history.original_lifecycle,
                    history.opened.isoformat(),contract_sha]).encode()).hexdigest()
        final=runtime._protection_gate.clock()
        if final<current or not runtime._protection_gate.window.allows(scope,Lane.PB1_PROTECTION,final):
            return unknown("LEGACY_SESSION_OR_CLOCK_UNPROVEN")
        if any(not _valid_age(final,t,MAX_AGE) for t in (
                history.captured_at,balance.observed_at,*(b.observed_at for b in books))):
            return unknown("LEGACY_SOURCE_EXPIRED")
        if runtime._native_quote_fence.read_bound_observation(gate,owner,symbol,now=final,
              max_source_age=max_quote_age,max_observed_age=max_quote_age,require_two_sided=False)!=q:
            return unknown("LEGACY_NATIVE_QUOTE_UNPROVEN")
        return LegacyHardStopObservation("HARD_STOP_OBSERVED",
            "HARD_STOP_TOUCHED" if touched else "HARD_STOP_NOT_TOUCHED",symbol,key,
            final,q.event.source_at,q.event.clock_source.value,q.event.observed_at,touched)
    except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,OverflowError):
        return unknown("LEGACY_ORIGINAL_OR_CUSTODY_UNPROVEN")
