"""V4 isolated TQQQ BUY proposal from the existing native infinite policy.

No new strategy, no DB, no order authorization. Native decision size and
explicit fast-dip/first-buy exceptions are preserved. Full original holding,
cycle, cash and runtime evidence are explicit fixture inputs. Previous-cycle
restart requires a separate original terminal settlement proof.
"""
from copy import deepcopy
from dataclasses import asdict,dataclass,replace
from datetime import date,datetime,timedelta,time
from decimal import Decimal
from hashlib import sha256
from math import isfinite,isclose
from uuid import UUID
from zoneinfo import ZoneInfo

from trader.execution_state import SemanticActionIdentity
from trader.us.infinite.config import InfiniteConfig
from trader.us.infinite.models import Action,InfiniteState,PositionSnapshot,Status
from trader.us.infinite.policy_state import reserve_new_cycle
from trader.us.infinite.risk_adapter import effective_regime
from trader.us.infinite.strategy import evaluate
from trader.us.market_calendar import is_us_trading_day,regular_close_time_for_date,us_calendar_load_error,us_calendar_supported_years
from .decision_events import Scope,Lane
from .decision_inputs import BoundDecisionInput
from .decision_payload import _dump,_scope,encode,event_identity
from .holding_ownership import HoldingProof

NY=ZoneInfo("America/New_York")


def _micros(value,currency):
    # Pure USD exact arithmetic; the later common cash gate independently
    # enforces the same micro-dollar integer boundary.
    if currency!="USD" or not isinstance(value,Decimal) or not value.is_finite() or value<0:
        raise ValueError("exact USD amount required")
    n,d=value.as_integer_ratio();result,remainder=divmod(n*1_000_000,d)
    if remainder or result>2**62-1:raise ValueError("USD amount outside exact range")
    return result


def _canonical(value):
    if isinstance(value,(date,datetime)):return value.isoformat()
    if isinstance(value,Decimal):return str(value)
    if isinstance(value,dict):return {str(k):_canonical(v) for k,v in value.items()}
    if isinstance(value,(tuple,list)):return [_canonical(v) for v in value]
    if isinstance(value,(set,frozenset)):return sorted(_canonical(v) for v in value)
    return value


@dataclass(frozen=True)
class TQQQBuyWitness:
    scope:Scope
    config:InfiniteConfig
    state:InfiniteState
    position:PositionSnapshot
    overlay:dict
    pending_buy:bool
    pending_sell:bool
    daily_filled:Decimal
    pending_buy_notional:Decimal
    orderable_cash:Decimal
    cash_snapshot_id:str
    custody_snapshot_id:str
    observed_at:datetime
    native_source_digest:str
    complete_original_state:bool
    # Isolated default mirrors native router default; live adapter must bind
    # the actual configured broker safety buffer into the original witness.
    broker_cash_buffer:Decimal=Decimal("1.01")


def witness_digest(w):
    return sha256(_dump(_canonical([_scope(w.scope),asdict(w.config),asdict(w.state),asdict(w.position),
        w.overlay,w.pending_buy,w.pending_sell,w.daily_filled,w.pending_buy_notional,w.orderable_cash,
        w.cash_snapshot_id,w.custody_snapshot_id,w.observed_at,w.complete_original_state,w.broker_cash_buffer])).encode()).hexdigest()


@dataclass(frozen=True)
class TQQQCompletedCycleWitness:
    """Pure typed previous-cycle evidence; must be proven under the DB writer."""
    scope:Scope
    cycle:str
    exit_day:date
    close_digest:str


@dataclass(frozen=True)
class TQQQBuyProof:
    scope:Scope
    identity:SemanticActionIdentity
    symbol:str
    event_id:str
    event_digest:str
    witness_digest:str
    reason:str
    qty:int
    price_micros:int
    fee_micros:int
    available_micros:int
    daily_committed_micros:int
    cycle_committed_micros:int
    daily_cap_micros:int
    cycle_cap_micros:int
    core_cap_micros:int
    core_before_micros:int
    reserve_before_micros:int
    holding:int
    orderable:int
    cash_snapshot_id:str
    custody_snapshot_id:str
    quote_deadline:str
    cash_deadline:str
    regime:str
    native_metadata:dict
    cycle_after:InfiniteState
    broker_average_price_exact:str
    prior_state_digest:str|None=None
    completed_cycle:TQQQCompletedCycleWitness|None=None
    broker_cash_buffer:str="1.01"

    def payload(self):
        data=_canonical(asdict(self));data["scope"]=_scope(self.scope)
        return {"kind":"TQQQ_NATIVE_BUY_V1","data":data,"digest":sha256(_dump(data).encode()).hexdigest()}


def defensive_micro_budget_valid(data):
    """Native #345 pre-HTTP limit, exact arithmetic and actual reserved fee.

    The native strategy's price buffer and broker cash buffer are independent.
    Do not treat a strategy notional under $125 as sufficient order authority.
    """
    if data.get("reason")!="DEFENSIVE_MICRO_FIRST_BUY":return True
    try:
        m=data["native_metadata"];px=data["price_micros"];qty=data["qty"];fee=data["fee_micros"]
        cap=Decimal(str(m["defensive_micro_first_buy_max_usd"]))*1_000_000
        policy=Decimal(str(m["defensive_micro_first_buy_cost_buffer_pct"]))
        broker=Decimal(data["broker_cash_buffer"])
        if (type(px) is not int or type(qty) is not int or type(fee) is not int or min(px,qty)<=0 or fee<0
            or not all(x.is_finite() for x in (cap,policy,broker)) or not 0<cap<=125_000_000
            or not Decimal(0)<=policy<=Decimal(".03") or broker<1):return False
        gross=Decimal(qty*px)*max(Decimal(1)+policy,broker)
        return gross<=cap and qty*px+fee<=cap
    except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):return False


@dataclass(frozen=True)
class TQQQBuyProposal:
    status:str
    proof:TQQQBuyProof|None=None
    native_action:str|None=None
    native_reason:str|None=None
    native_qty:int|None=None


def propose_tqqq_native_buy(item,*,scope,now,holdings,witness,fee_buffer,max_quote_age,max_cash_age,
                            native_price_field,verified_quote_owner,new_cycle_id=None,completed_cycle=None):
    out=lambda status,d=None:TQQQBuyProposal(status,None,d.action.value if d else None,d.reason if d else None,d.qty if d else None)
    if (not isinstance(scope,Scope) or scope.market!="US" or not isinstance(item,BoundDecisionInput)
        or item.lane is not Lane.INFINITE_PROTECTION or item.event.scope!=scope or item.event.symbol!="TQQQ"
        or item.quote is None or not item.quote.has_two_sided_quote or verified_quote_owner is not True
        or not isinstance(witness,TQQQBuyWitness) or witness.scope!=scope or witness.complete_original_state is not True
        or not isinstance(holdings,HoldingProof) or holdings.scope!=scope or holdings.account_proven is not True
        or any(s in ("*","TQQQ") for s,_ in holdings.blocked)
        or not isinstance(witness.config,InfiniteConfig) or witness.config.symbol!="TQQQ"
        or not isinstance(witness.state,InfiniteState) or witness.state.symbol!="TQQQ"
        or not isinstance(witness.position,PositionSnapshot) or not isinstance(witness.overlay,dict)
        or not isinstance(witness.broker_cash_buffer,Decimal) or not witness.broker_cash_buffer.is_finite() or witness.broker_cash_buffer<1
        or any(type(x) is not bool for x in (witness.pending_buy,witness.pending_sell))
        or any(not isinstance(x,str) or not x for x in (witness.cash_snapshot_id,witness.custody_snapshot_id))
        or not isinstance(now,datetime) or now.tzinfo is None or now.utcoffset() is None
        or not isinstance(witness.observed_at,datetime) or witness.observed_at.tzinfo is None or witness.observed_at.utcoffset() is None
        or not isinstance(max_quote_age,timedelta) or not isinstance(max_cash_age,timedelta) or min(max_quote_age,max_cash_age)<=timedelta(0)):
        return out("TQQQ_NATIVE_BUY_EVIDENCE_UNPROVEN")
    try:
        if witness_digest(witness)!=witness.native_source_digest:return out("TQQQ_NATIVE_BUY_EVIDENCE_UNPROVEN")
        st,p,c=witness.state,witness.position,witness.config
        c.validate();st.validate(c.max_total_capital_usd)
        if (type(p.qty) is not int or type(p.orderable_qty) is not int or not 0<=p.orderable_qty<=p.qty
            or p.exchange!="NASDAQ" or not isfinite(p.average_price) or p.average_price<0
            or not isfinite(p.price) or p.price<=0 or p.qty>0 and p.average_price<=0
            or native_price_field not in ("last","bid","ask")
            or getattr(item.quote,native_price_field)!=Decimal(str(p.price))):
            return out("TQQQ_NATIVE_PRICE_OR_CUSTODY_UNPROVEN")
        matches=[r for r in holdings.proven if r.symbol=="TQQQ"]
        if p.qty>0:
            if (len(matches)!=1 or matches[0].owner!="TQQQ_INFINITE" or matches[0].cycle_id!=st.cycle_id
                or (matches[0].quantity,matches[0].orderable)!=(p.qty,p.orderable_qty) or not st.cycle_id):
                return out("TQQQ_NATIVE_PRICE_OR_CUSTODY_UNPROVEN")
        elif matches or st.total_filled_notional>0 and st.status is not Status.COMPLETE:
            return out("TQQQ_NATIVE_ZERO_CUSTODY_UNPROVEN")
        local=now.astimezone(NY);day=scope.trading_date
        if us_calendar_load_error() or day.year not in us_calendar_supported_years() or not is_us_trading_day(day) or local.date()!=day:
            return out("TQQQ_NATIVE_CALENDAR_UNPROVEN")
        if not (time(10)<=local.time()<regular_close_time_for_date(day)) or witness.overlay.get("opening_buy_blocked") is True:
            return out("OPENING_OR_CLOSE_BUY_FENCED")
        if not (timedelta(0)<=now-item.event.source_at<=max_quote_age and timedelta(0)<=now-item.event.observed_at<=max_quote_age
                and timedelta(0)<=now-witness.observed_at<=max_cash_age):
            return out("TQQQ_NATIVE_QUOTE_OR_CASH_STALE")
        overlay=deepcopy(witness.overlay)
        if any(overlay.get(k) is True for k in ("hard_system_failure","reconcile_entry_block","tqqq_quote_stale","tqqq_quote_suspect","tqqq_quote_degraded")):
            return out("TQQQ_NATIVE_RUNTIME_SAFETY_BLOCK")
        regime,mult,reserve,entry,_=effective_regime(overlay)
        d=evaluate(config=c,state=deepcopy(st),position=p,trading_date=day,pending_buy=witness.pending_buy,
            pending_sell=witness.pending_sell,daily_filled_buy_notional=float(witness.daily_filled),
            overlay=overlay,entry_allowed=entry,buy_multiplier=mult,regime_reserve_permission=reserve,effective_regime_name=regime)
        if d.action is not Action.BUY:return out("TQQQ_NATIVE_"+d.action.value,d)
        if not c.real_order:return out("TQQQ_NATIVE_SHADOW",d)
        if overlay.get("entry_can_proceed") is not True:return out("SESSION_SAFE_DEGRADED",d)
        restarting=st.status is Status.COMPLETE
        if restarting:
            if (type(completed_cycle) is not TQQQCompletedCycleWitness or completed_cycle.scope!=scope
                    or not st.cycle_id or completed_cycle.cycle!=st.cycle_id or p.qty!=0 or p.orderable_qty!=0
                    or type(completed_cycle.exit_day) is not date or completed_cycle.exit_day>=day
                    or completed_cycle.exit_day!=st.last_exit_date or completed_cycle.exit_day!=st.cycle_complete_date
                    or not isinstance(completed_cycle.close_digest,str) or len(completed_cycle.close_digest)!=64
                    or any(ch not in "0123456789abcdef" for ch in completed_cycle.close_digest)):
                return out("TQQQ_COMPLETED_CYCLE_PROOF_REQUIRED",d)
        elif completed_cycle is not None:return out("TQQQ_COMPLETED_CYCLE_PROOF_REQUIRED",d)
        if type(d.qty) is not int or d.qty<=0 or not isclose(d.notional,d.qty*p.price,rel_tol=1e-12,abs_tol=1e-9):
            return out("TQQQ_NATIVE_SIZE_UNPROVEN",d)
        price=_micros(Decimal(str(p.price)),"USD");fee=_micros(fee_buffer,"USD")
        daily=_micros(witness.daily_filled+witness.pending_buy_notional,"USD")
        # Preserve native evaluate() above; only the new-cycle reservation
        # accounting resets the previous closed cycle's attributed cost.
        core=0 if restarting else _micros(Decimal(str(st.core_filled_notional)),"USD")
        reserve_before=0 if restarting else _micros(Decimal(str(st.reserve_filled_notional)),"USD")
        cycle=core+reserve_before+_micros(witness.pending_buy_notional,"USD")
        available=_micros(witness.orderable_cash,"USD")
        daily_cap=_micros(Decimal(str(c.max_daily_buy_usd)),"USD");cycle_cap=_micros(Decimal(str(c.max_total_capital_usd)),"USD")
        if (d.qty*price+fee>available or daily+d.qty*price>daily_cap or cycle+d.qty*price>cycle_cap
            or witness.pending_buy_notional!=0):
            return out("TQQQ_NATIVE_CAPITAL_OR_CASH_BLOCK",d)
        next_state=replace(st,status=d.next_status or st.status,metadata={**st.metadata,**dict(d.metadata)})
        if not st.cycle_id or restarting:
            if not isinstance(new_cycle_id,str) or str(UUID(new_cycle_id))!=new_cycle_id or new_cycle_id==st.cycle_id:return out("TQQQ_NEW_CYCLE_ID_UNPROVEN",d)
            next_state=reserve_new_cycle(st,day,cycle_id=new_cycle_id)
            if d.reason=="CONFLICT_STRONG_RISK_ON_FIRST_BUY":
                next_state=replace(next_state,metadata={"conflict_first_buy_confirmed_dates":list(d.metadata["conflict_first_buy_confirmed_dates"]),
                    "conflict_first_buy_last_signal":"STRONG_RISK_ON+DEFENSIVE","conflict_first_buy_reserved_cycle":True})
            elif d.reason=="DEFENSIVE_MICRO_FIRST_BUY":
                next_state=replace(next_state,metadata={"defensive_micro_first_buy_reserved_cycle":True,
                    "defensive_micro_first_buy_trade_date":day.isoformat(),"defensive_micro_first_buy_origin":dict(d.metadata)})
        elif new_cycle_id is not None:
            return out("TQQQ_NATIVE_CYCLE_ID_UNPROVEN",d)
        ident=SemanticActionIdentity("practice",sha256(scope.account.encode()).hexdigest(),"US",scope.epoch,"TQQQ_INFINITE",
            next_state.cycle_id,"TQQQ_INFINITE_BUY",day,action_instance=day.isoformat())
        proof=TQQQBuyProof(scope,ident,"TQQQ",event_identity(item),encode(item)[1],witness.native_source_digest,d.reason,d.qty,price,fee,
            available,daily,cycle,daily_cap,cycle_cap,_micros(Decimal(str(c.core_capital_usd)),"USD"),core,reserve_before,p.qty,p.orderable_qty,witness.cash_snapshot_id,witness.custody_snapshot_id,
            (min(item.event.source_at,item.event.observed_at)+max_quote_age).isoformat(),(witness.observed_at+max_cash_age).isoformat(),
            regime,deepcopy(d.metadata),next_state,str(Decimal(str(p.average_price))),completed_cycle=completed_cycle,broker_cash_buffer=str(witness.broker_cash_buffer))
        payload=proof.payload() # canonical exact integrity; no authority
        if not defensive_micro_budget_valid(payload["data"]):return out("TQQQ_DEFENSIVE_MICRO_BUDGET_EXCEEDED",d)
        return TQQQBuyProposal("TQQQ_NATIVE_BUY_PROPOSED_NOT_AUTHORIZED",proof,d.action.value,d.reason,d.qty)
    except (TypeError,ValueError,AttributeError,ArithmeticError,KeyError):
        return out("TQQQ_NATIVE_BUY_EVIDENCE_UNPROVEN")
