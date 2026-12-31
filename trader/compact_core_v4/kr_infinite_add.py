"""Native KODEX existing-cycle ADD/RECOVERY BUY cash reservation proof.

No broker or real transport. Original native cadence, price and capital policy
remain unchanged; an exact ETF tick-normalized affordable quantity is required.
New cycles, unit fill accounting and order send remain independent boundaries.
"""
from dataclasses import asdict,dataclass,replace
from datetime import date,datetime,timedelta
from trader.kr.infinite.risk_adapter import permits_dedicated_new_cycle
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
from .kr_infinite_restart_policy import KRCompletedCycleWitness,propose_kr_restart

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
class KRInfiniteNewCycleWitness:
    scope:Scope
    cycle_id:str
    portfolio_epoch_id:str
    broker_snapshot:object
    equity:Decimal
    equity_field:str
    raw_equity:str
    source:str
    no_prior_active_cycle:bool
    original_orders_clear:bool
    source_digest:str
    authoritative:bool
    completed_cycle:KRCompletedCycleWitness|None=None
    previous_state:State|None=None


def new_cycle_digest(w):
    values=dict(scope=asdict(w.scope),cycle=w.cycle_id,portfolio=w.portfolio_epoch_id,
        balance=asdict(w.broker_snapshot),equity=w.equity,equity_field=w.equity_field,
        raw_equity=w.raw_equity,source=w.source,no_prior=w.no_prior_active_cycle,orders_clear=w.original_orders_clear)
    if w.completed_cycle is not None:values["completed_cycle"]=asdict(w.completed_cycle)
    if w.previous_state is not None:values["previous_state"]=asdict(w.previous_state)
    return kr_proof_digest(_json(values))


def _valid_new_cycle(w,scope,state,portfolio,config,market_state,now):
    from .close_review import FinalBrokerSnapshot,_proof_valid
    import re
    if (not isinstance(w,KRInfiniteNewCycleWitness) or w.scope!=scope or w.cycle_id!=state.cycle_id
            or w.portfolio_epoch_id!=portfolio or w.source!="KIS_ORIGINAL_BALANCE"
            or w.authoritative is not True or w.no_prior_active_cycle is not True or w.original_orders_clear is not True
            or not isinstance(w.broker_snapshot,FinalBrokerSnapshot)
            or not _proof_valid(w.broker_snapshot,w.broker_snapshot.observed_at,now,scope)
            or any(h.symbol==SYMBOL and (h.holding or h.orderable) for h in w.broker_snapshot.holdings)
            or w.equity_field not in ("tot_evlu_amt","tot_asst_icdc_amt","nass_amt")
            or not isinstance(w.raw_equity,str) or Decimal(w.raw_equity)!=w.equity or w.equity<=0
            or w.source_digest!=new_cycle_digest(w)
            or not re.fullmatch(r"KRINF-"+scope.trading_date.strftime("%Y%m%d")+r"-[0-9a-f]{8}",state.cycle_id or "")
            or not permits_dedicated_new_cycle(market_state,symbol=SYMBOL)):
        return False
    if w.completed_cycle is not None:
        if type(w.completed_cycle) is not KRCompletedCycleWitness or w.completed_cycle.portfolio_epoch!=portfolio:return False
        proposed=propose_kr_restart(scope=scope,previous=w.previous_state,state_proof=w.completed_cycle,next_cycle=state.cycle_id,
            equity=w.equity,config=config,market_state=market_state,regime_quality="OK",holding=0,orderable=0,
            pending_buy=False,pending_sell=False,allow_entry=True)
        return proposed is not None and state==proposed
    if w.previous_state is not None:return False
    allocated=w.equity*Decimal(str(config.account_exposure_pct))
    return (state.cycle_start_date==scope.trading_date and state.status is Status.READY
            and state.units_used==state.core_units_used==state.reserve_units_used==0
            and Decimal(str(state.allocated_capital_krw))==allocated
            and Decimal(str(state.unit_krw))==allocated/Decimal(config.total_units)
            and Decimal(str(state.core_filled_notional))==Decimal(str(state.reserve_filled_notional))==0
            and state.last_buy_date is None and state.last_exit_date is None and not state.reserve_unlocked)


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
    native_state:dict|None=None
    prior_unit_digest:str|None=None
    new_cycle_digest:str|None=None
    completed_cycle:KRCompletedCycleWitness|None=None

    def payload(self):
        data=_json(asdict(self))
        if self.native_state is None:data.pop("native_state")
        if self.prior_unit_digest is None:data.pop("prior_unit_digest")
        if self.new_cycle_digest is None:data.pop("new_cycle_digest")
        if self.completed_cycle is None:data.pop("completed_cycle")
        return dict(kind="KR_INFINITE_NATIVE_ADD_V1" if self.native_state is None else "KR_INFINITE_NATIVE_ADD_V2",
                    data=data,digest=kr_proof_digest(data))


@dataclass(frozen=True)
class KRInfiniteAddProposal:
    status:str
    proof:KRInfiniteAddProof|None=None
    native_reason:str|None=None


def propose_kr_infinite_add(item,*,holdings,witness,cash_witness,config,market_state,
        native_price_field,now,max_quote_age,max_cash_age,verified_quote_owner,
        cash_snapshot_id,custody_snapshot_id,fee_buffer,new_cycle=None,session_open=None):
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
        if Decimal(str(p.current_price))!=getattr(item.quote,native_price_field) or not math.isfinite(p.average_price) or p.average_price<0:
            return block("KR_INF_ADD_QUOTE_UNPROVEN")
        matches=[h for h in holdings.proven if h.symbol==SYMBOL and h.owner=="KR_INFINITE"]
        new=p.qty==0
        if new:
            if (matches or any(x[0]==SYMBOL for x in holdings.blocked)
                    or not _valid_new_cycle(new_cycle,scope,s,witness.portfolio_epoch_id,config,market_state,now)
                    or p.orderable_qty!=0 or p.average_price!=0 or not isinstance(session_open,datetime)
                    or session_open.tzinfo is None or now<session_open):
                return block("KR_INF_NEW_CYCLE_UNPROVEN")
            quantity,orderable=0,0
        else:
            if new_cycle is not None or len(matches)!=1 or p.average_price<=0:return block("KR_INF_ADD_OWNERSHIP_UNPROVEN")
            h=matches[0];quantity,orderable=h.quantity,h.orderable
            if s.cycle_id!=h.cycle_id or s.status is not Status.ACTIVE or not 0<s.units_used<40:
                return block("KR_INF_ADD_NATIVE_CYCLE_UNPROVEN")
        if (s.strategy_id!="KR_INFINITE_V1" or s.symbol!=SYMBOL
                or not s.cycle_start_date or s.cycle_start_date>scope.trading_date
                or type(s.units_used) is not int or not 0<=s.units_used<40 or type(s.version) is not int or s.version<1
                or type(p.qty) is not int or type(p.orderable_qty) is not int or not 0<=p.orderable_qty<=p.qty
                or (p.qty,p.orderable_qty)!=(quantity,orderable)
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
        gap=10000 if new else strict_trading_gap(s.last_buy_date,scope.trading_date)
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
            pending_buy=False,pending_sell=False,allow_entry=True,best_ask=float(item.quote.ask),quote_stale=False,
            minutes_since_open=(now-session_open).total_seconds()/60 if new else None)
        if result.action not in (Action.BUY,Action.RECOVERY):
            return KRInfiniteAddProposal("KR_INF_ADD_NATIVE_"+result.action.value,native_reason=result.reason if result.qty==0 else None)
        if (result.reason not in (("NEW_CYCLE_BUY","RECOVERY_PROBE") if new else ("ADAPTIVE_ADD_BUY","RECOVERY_PROBE")) or type(result.qty) is not int or result.qty<=0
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
            digest,witness.source_digest,cash_witness.source_digest,quantity,orderable,unit,result.qty,price,fee,
            cash,budget,remaining,scope.trading_date,cash_snapshot_id,custody_snapshot_id,witness.portfolio_epoch_id,
            (min(e.source_at,e.observed_at)+max_quote_age).isoformat(),
            (cash_witness.observed_at+max_cash_age).isoformat(),pd,result.reason,_json(asdict(s)),new_cycle_digest=new_cycle.source_digest if new else None,
            completed_cycle=new_cycle.completed_cycle if new else None))
    except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,AssertionError):
        return block("KR_INF_ADD_NATIVE_PROOF_UNPROVEN")


def freeze_infinite_buy_intent(payload,*,identity,symbol,attempt_id,client_key,requested_qty,submitted_at):
    """Freeze the original dedicated LIMIT BUY from its durable unit witness."""
    from dataclasses import fields
    from zoneinfo import ZoneInfo
    from .kr_ack_evidence import _clock
    data=payload["data"]
    expected_fields={f.name for f in fields(KRInfiniteAddProof)}
    if "completed_cycle" not in data:expected_fields.remove("completed_cycle")
    else:
        w=data["completed_cycle"]
        if (not isinstance(w,dict) or set(w)!={"scope","cycle","exit_day","portfolio_epoch","close_digest"}
            or w["scope"]!=data["scope"] or w["cycle"]==identity.lifecycle_id
            or w["portfolio_epoch"]!=data["portfolio_epoch_id"] or data["unit_no"]!=1
            or data["holding"]!=0 or data["orderable"]!=0
            or date.fromisoformat(w["exit_day"])>=identity.trade_date
            or not isinstance(w["close_digest"],str) or len(w["close_digest"])!=64
            or any(ch not in "0123456789abcdef" for ch in w["close_digest"])):
            raise ValueError("KODEX successor proof shape")
    if payload["kind"]=="KR_INFINITE_NATIVE_ADD_V1":expected_fields.remove("native_state")
    if "new_cycle_digest" not in data:expected_fields.remove("new_cycle_digest")
    elif (not isinstance(data["new_cycle_digest"],str) or len(data["new_cycle_digest"])!=64):
        raise ValueError("new cycle digest required")
    if "prior_unit_digest" not in data:expected_fields.remove("prior_unit_digest")
    elif (not isinstance(data["prior_unit_digest"],str) or len(data["prior_unit_digest"])!=64
          or any(ch not in "0123456789abcdef" for ch in data["prior_unit_digest"])):
        raise ValueError("prior unit digest required")
    if (set(payload)!={"kind","data","digest"} or payload["kind"] not in ("KR_INFINITE_NATIVE_ADD_V1","KR_INFINITE_NATIVE_ADD_V2")
            or set(data)!=expected_fields
            or kr_proof_digest(data)!=payload["digest"] or data["identity"]!=_json(asdict(identity))
            or data["scope"]["market"]!="KR" or sha256(data["scope"]["account"].encode()).hexdigest()!=identity.account_id
            or data["scope"]["epoch"]!=identity.trading_epoch_id
            or data["scope"]["trading_date"]!=identity.trade_date.isoformat()
            or data["symbol"]!=symbol or data["qty"]!=requested_qty):
        raise ValueError("durable original KODEX BUY proof mismatch")
    intent=dict(kind="KR_INFINITE_BUY_INTENT_V1",env="practice",market="KR",side="BUY",strategy_owner="KR_INFINITE",
        account_scope=identity.account_id,trading_epoch_id=identity.trading_epoch_id,portfolio_epoch_id=data["portfolio_epoch_id"],
        position_cycle_id=identity.lifecycle_id,action_key=identity.action_key,attempt_id=attempt_id,client_key=client_key,
        symbol=symbol,requested_qty=requested_qty,trade_date=identity.trade_date.isoformat(),order_type="LIMIT",
        price_micros=data["price_micros"],evidence=payload["digest"],event_id=data["event_id"],
        event_digest=data["event_digest"],cash_snapshot_id=data["cash_snapshot_id"],custody_snapshot_id=data["custody_snapshot_id"],
        quote_deadline=data["quote_deadline"],cash_deadline=data["cash_deadline"],unit_no=data["unit_no"],
        prior_holding=data["holding"],prior_orderable=data["orderable"],submitted_at=_clock(submitted_at),
        native_reason=data["native_reason"])
    return validate_infinite_buy_intent(intent,identity=identity,symbol=symbol,attempt_id=attempt_id,client_key=client_key)


def validate_infinite_buy_intent(intent,*,identity,symbol,attempt_id,client_key):
    """Strict original receipt shape; the inbox also compares locked journal."""
    from zoneinfo import ZoneInfo
    from .kr_ack_evidence import _clock
    keys={"kind","env","market","side","strategy_owner","account_scope","trading_epoch_id","portfolio_epoch_id",
        "position_cycle_id","action_key","attempt_id","client_key","symbol","requested_qty","trade_date","order_type",
        "price_micros","evidence","event_id","event_digest","cash_snapshot_id","custody_snapshot_id","quote_deadline",
        "cash_deadline","unit_no","prior_holding","prior_orderable","submitted_at","native_reason"}
    if not isinstance(intent,dict) or set(intent)!=keys:raise ValueError("native KODEX BUY intent shape")
    expected=dict(kind="KR_INFINITE_BUY_INTENT_V1",env="practice",market="KR",side="BUY",strategy_owner="KR_INFINITE",
        account_scope=identity.account_id,trading_epoch_id=identity.trading_epoch_id,position_cycle_id=identity.lifecycle_id,
        action_key=identity.action_key,attempt_id=attempt_id,client_key=client_key,symbol="122630",
        trade_date=identity.trade_date.isoformat(),order_type="LIMIT")
    unit=intent["unit_no"];submitted=datetime.fromisoformat(intent["submitted_at"])
    if (identity.env!="practice" or identity.market!="KR" or identity.strategy_owner!="KR_INFINITE"
            or identity.action_instance is not None or symbol!="122630" or type(unit) is not int or not 1<=unit<=40
            or identity.action!=ADD_PREFIX+str(unit) or any(intent[k]!=v for k,v in expected.items())
            or type(intent["requested_qty"]) is not int or not 0<intent["requested_qty"]<=2**31-1
            or type(intent["price_micros"]) is not int or intent["price_micros"]<=0 or intent["price_micros"]%1_000_000
            or type(intent["prior_holding"]) is not int or type(intent["prior_orderable"]) is not int
            or not 0<=intent["prior_orderable"]<=intent["prior_holding"]
            or (unit==1 and intent["prior_holding"]!=0) or (unit>1 and intent["prior_holding"]<=0)
            or intent["native_reason"] not in (("NEW_CYCLE_BUY","RECOVERY_PROBE") if unit==1 else ("ADAPTIVE_ADD_BUY","RECOVERY_PROBE"))
            or any(not isinstance(intent[k],str) or not intent[k] for k in ("portfolio_epoch_id","attempt_id","client_key","cash_snapshot_id","custody_snapshot_id"))
            or any(not isinstance(intent[k],str) or len(intent[k])!=64 or any(c not in "0123456789abcdef" for c in intent[k])
                   for k in ("evidence","event_id","event_digest"))
            or intent["submitted_at"]!=_clock(submitted) or submitted.astimezone(ZoneInfo("Asia/Seoul")).date()!=identity.trade_date
            or any(submitted>datetime.fromisoformat(intent[k]) for k in ("quote_deadline","cash_deadline"))):
        raise ValueError("native KODEX BUY identity or deadline unproven")
    return dict(intent)
