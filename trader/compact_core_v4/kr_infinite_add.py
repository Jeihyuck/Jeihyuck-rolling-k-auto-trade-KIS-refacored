"""Native KODEX existing-cycle ADD/RECOVERY BUY cash reservation proof.

No broker or real transport. Original native cadence, price and capital policy
remain unchanged; an exact ETF tick-normalized affordable quantity is required.
New cycles, unit fill accounting and order send remain independent boundaries.
"""
from dataclasses import asdict,dataclass,replace
from datetime import date,datetime,timedelta
from decimal import Decimal,ROUND_FLOOR
from functools import lru_cache
from hashlib import sha256
import math

from trader.execution_state import SemanticActionIdentity
from trader.kr.infinite.config import InfiniteConfig
from trader.kr.infinite.models import Action,BrokerPosition,State,Status
from trader.kr.infinite.strategy import evaluate
from trader.kr_price_utils import normalize_kr_etf_order_price
from trader.time_utils import resolve_krx_trading_day_strict
from .decision_events import Scope,Lane
from .decision_inputs import BoundDecisionInput
from .decision_payload import encode,event_identity
from .holding_ownership import HoldingProof
from .kr_infinite_protection import KRInfiniteCycleWitness,cycle_witness_digest,_json,SYMBOL
from .kr_pb1_native_proposal import kr_proof_digest
from .buy_cash_gate import _micros

ADD_PREFIX="BUY:KR_INFINITE:UNIT:"


@dataclass(frozen=True)
class KRInfiniteCashWitness:
    scope:Scope
    symbol:str
    cash_snapshot_id:str
    source:str
    selected_key:str
    raw_value:str
    orderable_cash:Decimal
    order_price:Decimal
    observed_at:datetime
    source_digest:str
    authoritative:bool


def cash_witness_digest(w):
    return kr_proof_digest(_json(dict(scope=asdict(w.scope),symbol=w.symbol,cash_snapshot_id=w.cash_snapshot_id,
        source=w.source,selected_key=w.selected_key,raw_value=w.raw_value,orderable_cash=w.orderable_cash,
        order_price=w.order_price,observed_at=w.observed_at)))


@lru_cache(maxsize=4096)
def _strict_day(day):
    state,source=resolve_krx_trading_day_strict(day)
    if state=="OPEN" and source=="KRX_HOLIDAY_CONFIG_FALLBACK":return 1
    if state=="CLOSED" and source in ("WEEKEND","KRX_HOLIDAY_CONFIG"):return 0
    raise ValueError("unknown KR trading day")


@lru_cache(maxsize=512)
def strict_trading_gap(start,end):
    if type(start) is not date or type(end) is not date or not 0<=(end-start).days<=3660:
        raise ValueError("native buy cadence dates required")
    return sum(_strict_day(start+timedelta(days=i)) for i in range(1,(end-start).days+1))


@dataclass(frozen=True)
class KRInfiniteAddProof:
    scope:Scope
    identity:SemanticActionIdentity
    symbol:str
    event_id:str
    event_digest:str
    cycle_digest:str
    cash_digest:str
    holding:int
    orderable:int
    unit_no:int
    qty:int
    price_micros:int
    fee_micros:int
    available_micros:int
    # The native cash quantity and one-unit capital limit both apply.
    unit_budget_micros:int
    remaining_capital_micros:int
    trade_date:date
    cash_snapshot_id:str
    custody_snapshot_id:str
    portfolio_epoch_id:str
    quote_deadline:str
    cash_deadline:str
    policy_digest:str
    native_reason:str

    def payload(self):
        data=_json(asdict(self))
        return dict(kind="KR_INFINITE_NATIVE_ADD_V1",data=data,digest=kr_proof_digest(data))


@dataclass(frozen=True)
class KRInfiniteAddProposal:
    status:str
    proof:KRInfiniteAddProof|None=None


def propose_kr_infinite_add(item,*,holdings,witness,cash_witness,config,market_state,
        native_price_field,now,max_quote_age,max_cash_age,verified_quote_owner,
        cash_snapshot_id,custody_snapshot_id,fee_buffer):
    block=lambda reason:KRInfiniteAddProposal(reason)
    try:
        if (not isinstance(item,BoundDecisionInput) or item.lane is not Lane.INFINITE_PROTECTION
                or item.event.symbol!=SYMBOL or item.event.scope.market!="KR" or item.quote is None
                or not item.quote.has_two_sided_quote or verified_quote_owner is not True
                or not isinstance(witness,KRInfiniteCycleWitness) or witness.scope!=item.event.scope
                or witness.authoritative is not True or witness.source!="KIS_NATIVE_CYCLE_RECONCILED"
                or cycle_witness_digest(witness)!=witness.source_digest
                or not isinstance(witness.state,State) or not isinstance(witness.position,BrokerPosition)
                or not isinstance(witness.portfolio_epoch_id,str) or not witness.portfolio_epoch_id
                or not isinstance(config,InfiniteConfig) or config.symbol!=SYMBOL
                or not isinstance(holdings,HoldingProof) or not holdings.account_proven or holdings.scope!=witness.scope
                or native_price_field not in ("last","ask") or not all(isinstance(v,timedelta) and v>timedelta(0) for v in (max_quote_age,max_cash_age))):
            return block("KR_INF_ADD_NATIVE_PROOF_UNPROVEN")
        scope=item.event.scope;s=witness.state;p=witness.position;e=item.event
        if not (timedelta(0)<=now-e.source_at<=max_quote_age and timedelta(0)<=now-e.observed_at<=max_quote_age):
            return block("KR_INF_ADD_QUOTE_UNPROVEN")
        if Decimal(str(p.current_price))!=getattr(item.quote,native_price_field) or not math.isfinite(p.average_price) or p.average_price<=0:
            return block("KR_INF_ADD_QUOTE_UNPROVEN")
        matches=[h for h in holdings.proven if h.symbol==SYMBOL and h.owner=="KR_INFINITE"]
        if len(matches)!=1:return block("KR_INF_ADD_OWNERSHIP_UNPROVEN")
        h=matches[0]
        if (s.strategy_id!="KR_INFINITE_V1" or s.symbol!=SYMBOL or s.status is not Status.ACTIVE
                or s.cycle_id!=h.cycle_id or not s.cycle_start_date or s.cycle_start_date>scope.trading_date
                or type(s.units_used) is not int or not 0<s.units_used<40 or type(s.version) is not int or s.version<1
                or type(p.qty) is not int or type(p.orderable_qty) is not int or not 0<=p.orderable_qty<=p.qty or p.qty<=0
                or (p.qty,p.orderable_qty)!=(h.quantity,h.orderable)
                or not isinstance(s.metadata,dict) or s.metadata.get("ownership_source")=="KR_INF_EXIT_ONLY_BROKER_ADOPTION"
                or s.metadata.get("pending_profit_stage") or s.metadata.get("fill_balance_pending")
                or str(s.metadata.get("profit_stage") or "NONE").upper()!="NONE"
                or type(witness.pending_buy) is not bool or type(witness.pending_sell) is not bool
                or witness.pending_buy or witness.pending_sell):
            return block("KR_INF_ADD_NATIVE_CYCLE_UNPROVEN")
        if (not isinstance(cash_witness,KRInfiniteCashWitness) or cash_witness.scope!=scope or cash_witness.symbol!=SYMBOL
                or cash_witness.cash_snapshot_id!=cash_snapshot_id or cash_witness.authoritative is not True
                or cash_witness.source!="psbl_order" or cash_witness.selected_key not in ("ord_psbl_cash","ord_psbl_amt")
                or not isinstance(cash_witness.raw_value,str) or Decimal(cash_witness.raw_value)!=cash_witness.orderable_cash
                or cash_witness.source_digest!=cash_witness_digest(cash_witness)
                or not timedelta(0)<=now-cash_witness.observed_at<=max_cash_age):
            return block("KR_INF_ADD_NATIVE_CASH_UNPROVEN")
        cash=_micros(cash_witness.orderable_cash,"KRW")
        gap=strict_trading_gap(s.last_buy_date,scope.trading_date)
        # PG numeric fields can mix Decimal and legacy float. Keep all
        # monetary state operands exact Decimal; native price comparison
        # still receives its original finite floating-point reference.
        money={name:Decimal(str(getattr(s,name))) for name in
            ("allocated_capital_krw","unit_krw","core_filled_notional","reserve_filled_notional")}
        for name,value in money.items():
            # Frozen allocation/unit budgets may have fractional won; actual
            # fill economics must be integer KRW. Floor only the spend cap,
            # never round the exact native decision or broker amount up.
            if not value.is_finite() or value<0:return block("KR_INF_ADD_NATIVE_CYCLE_UNPROVEN")
            _micros(value.to_integral_value(rounding=ROUND_FLOOR) if name in
                ("allocated_capital_krw","unit_krw") else value,"KRW")
        if s.last_buy_price is not None:
            if not math.isfinite(float(s.last_buy_price)) or float(s.last_buy_price)<=0:return block("KR_INF_ADD_NATIVE_CYCLE_UNPROVEN")
            money["last_buy_price"]=float(s.last_buy_price)
        s=replace(s,**money)
        result=evaluate(config=config,state=s,position=p,trade_date=scope.trading_date,
            market_state=market_state,trading_days_since_last_buy=gap,orderable_cash=float(cash_witness.orderable_cash),
            pending_buy=False,pending_sell=False,allow_entry=True,best_ask=float(item.quote.ask),quote_stale=False)
        if result.action not in (Action.BUY,Action.RECOVERY):return block("KR_INF_ADD_NATIVE_"+result.action.value)
        if (result.reason not in ("ADAPTIVE_ADD_BUY","RECOVERY_PROBE") or type(result.qty) is not int or result.qty<=0
                or not isinstance(result.idempotency_key,str) or not result.idempotency_key):
            return block("KR_INF_ADD_NATIVE_INTENT_UNPROVEN")
        submit_price,_=normalize_kr_etf_order_price(float(result.notional)/result.qty,side="BUY")
        price=_micros(Decimal(str(submit_price)),"KRW")
        fee=_micros(fee_buffer,"KRW")
        if _micros(cash_witness.order_price,"KRW")!=price:return block("KR_INF_ADD_NATIVE_CASH_PRICE_MISMATCH")
        budget=_micros(Decimal(str(s.unit_krw)).to_integral_value(rounding=ROUND_FLOOR),"KRW")
        remaining=_micros((Decimal(str(s.allocated_capital_krw))-Decimal(str(s.filled_notional))).to_integral_value(rounding=ROUND_FLOOR),"KRW")
        if result.qty*price>min(budget,remaining) or result.qty*price+fee>cash:
            return block("KR_INF_ADD_NATIVE_CAPITAL_LIMIT")
        unit=s.units_used+1
        ident=SemanticActionIdentity("practice",sha256(scope.account.encode()).hexdigest(),"KR",scope.epoch,
             "KR_INFINITE",s.cycle_id,ADD_PREFIX+str(unit),scope.trading_date)
        _,digest=encode(item)
        pd=kr_proof_digest(_json(dict(config=asdict(config),regime=market_state,native=asdict(result),gap=gap,
             native_field=native_price_field,mark=str(p.current_price),cycle=witness.source_digest,cash=cash_witness.source_digest)))
        return KRInfiniteAddProposal("KR_INF_ADD_NATIVE_PROPOSED",KRInfiniteAddProof(scope,ident,SYMBOL,event_identity(item),
            digest,witness.source_digest,cash_witness.source_digest,h.quantity,h.orderable,unit,result.qty,price,fee,
            cash,budget,remaining,scope.trading_date,cash_snapshot_id,custody_snapshot_id,witness.portfolio_epoch_id,
            (min(e.source_at,e.observed_at)+max_quote_age).isoformat(),
            (cash_witness.observed_at+max_cash_age).isoformat(),pd,result.reason))
    except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,AssertionError):
        return block("KR_INF_ADD_NATIVE_PROOF_UNPROVEN")
