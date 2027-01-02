"""US TP1 and STR-05 isolated research only; not a reserve/dispatch authority.

The separate experimental envelope binds the unchanged original signed BUY
contract. Native use requires an independently proven new-BUY commitment and
the common first-target/receipt journal. No current contract or default is
changed here, and current holdings must never be backfilled with this version.
"""
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from decimal import Decimal
from hashlib import sha256
import json
import re
from zoneinfo import ZoneInfo
from trader.us.entry_exit_contract import verify_us_entry_exit_contract
from trader.us.market_state_overlay import resolve_profit_capture_stage_quantity

VERSION="US_TP1_POLICY_REVIEW_V1"
MODES=("BASELINE","FULL","SELECTIVE")
STYLES={"entry_pullback":"PULLBACK","pb1_pullback":"PULLBACK",
        "entry_momentum":"MOMENTUM","pb1_momentum":"MOMENTUM"}
NY=ZoneInfo("America/New_York")
STAGES=(("tp1_done","TAKE_PROFIT_TP1",Decimal(".03"),Decimal(".25")),
        ("tp2_done","TAKE_PROFIT_TP2",Decimal(".05"),Decimal(".25")),
        ("tp3_done","TAKE_PROFIT_TP3",Decimal(".08"),Decimal(".20")))

def _body(x):return json.dumps(x,sort_keys=True,separators=(",",":"),ensure_ascii=False,allow_nan=False)
def _hash(x):return sha256(x.encode("utf-8")).hexdigest()
def _digest(x):return type(x) is str and re.fullmatch("[0-9a-f]{64}",x) is not None
def _ident(x):return type(x) is str and bool(x) and x==x.strip() and x.upper() not in ("NULL","NONE","NA","UNKNOWN")
def _qty(x):return type(x) is int and x>=0 and x<=10**9
def _dec(x):return (type(x) is Decimal and x.is_finite() and len(x.as_tuple().digits)<=20
                    and -8<=x.as_tuple().exponent<=8 and abs(x)<=Decimal("1000000000000"))
def _dt(x):return isinstance(x,datetime) and x.tzinfo is not None and x.utcoffset() is not None

def _valid_base(base):
    try:
        if type(base) is not dict or not verify_us_entry_exit_contract(base):return False
        m=base["management"];pc=m["profit_capture"]
        stages=tuple((x["flag"],x["reason"],Decimal(str(x["threshold_fraction"])),Decimal(str(x["sell_fraction"]))) for x in pc["stages"])
        return (base["strategy_owner"]=="US_STANDARD" and base["sleeve_id"]=="US_STANDARD"
                and m["book"]=="SWING_BOOK" and m["horizon"]=="SWING_CARRY"
                and pc["enabled"] is True and pc["partial_exit_allowed"] is True
                and Decimal(str(pc["runner_min_remain_pct"]))==Decimal(".40") and stages==STAGES)
    except (KeyError,TypeError,ValueError,ArithmeticError,AttributeError):return False

def _style(base):
    detail=base.get("entry_strategy_detail");provenance=base.get("entry_provenance")
    a=detail.get("selected_style") if type(detail) is dict else None
    b=provenance.get("entry_style_selected") if type(provenance) is dict else None
    aa=STYLES.get(a) if type(a) is str else None
    bb=STYLES.get(b) if type(b) is str else None
    if a is not None and b is not None and (aa is None or aa!=bb):return "UNKNOWN"
    return aa or bb or "UNKNOWN"

@dataclass(frozen=True)
class ReviewScope:
    account:str
    epoch:str
    symbol:str
    cycle:str
    lifecycle:str
    market:str="US"
    owner:str="US_STANDARD"
    def valid(self):
        return (self.market=="US" and self.owner=="US_STANDARD"
                and all(_ident(x) for x in (self.account,self.epoch,self.cycle,self.lifecycle))
                and type(self.symbol) is str and self.symbol!="TQQQ"
                and re.fullmatch("[A-Z0-9][A-Z0-9.-]{0,15}",self.symbol) is not None)
    def payload(self):return dict(vars(self))

@dataclass(frozen=True)
class ReviewContract:
    body:str
    digest:str

def freeze_new_cycle_review(*,base_contract,scope,new_position_action,mode,giveback_enabled=False):
    """Pure research envelope. Caller cannot confer native BUY permission."""
    if (type(scope) is not ReviewScope or not scope.valid() or new_position_action!="NEW_POSITION_BUY"
            or mode not in MODES or type(giveback_enabled) is not bool or not _valid_base(base_contract)):
        raise ValueError("US TP1 review contract unproven")
    p=dict(version=VERSION,base_sha=base_contract["sha256"],scope=scope.payload(),tp1_mode=mode,
           giveback_enabled=giveback_enabled,tp1_floor_exception=mode!="BASELINE",
           small_qty="FULL_CAN_CLOSE_ONE_SELECTED_KEEP_ONE",
           after_tp1="ACTUAL_RESIDUAL_ORIGINAL_TP2_TP3_AND_RUNNER",
           flat="NO_NEXT_TP_OR_RUNNER")
    body=_body(p);return ReviewContract(body,_hash(body))

def verify_review(review,*,base_contract,scope):
    if type(review) is not ReviewContract or type(review.body) is not str or not _digest(review.digest) or _hash(review.body)!=review.digest:return None
    try:
        d=json.loads(review.body)
        expected=freeze_new_cycle_review(base_contract=base_contract,scope=scope,new_position_action="NEW_POSITION_BUY",
                                         mode=d["tp1_mode"],giveback_enabled=d["giveback_enabled"])
        return d if expected==review else None
    except (KeyError,TypeError,ValueError,ArithmeticError):return None

@dataclass(frozen=True)
class PriorDaily:
    symbol:str
    trade_date:date
    high:Decimal
    low:Decimal
    close:Decimal
    source:str
    completed:bool
    basis:str
    evidence_digest:str
    known_at:datetime

@dataclass(frozen=True)
class FirstObservation:
    scope:ReviewScope
    candidate_contract_sha:str
    event_id:str
    event_digest:str
    decision_at:datetime
    source_at:datetime
    observed_at:datetime
    mark:Decimal
    entry:Decimal
    holding:int
    orderable:int
    basis:str
    expected_previous_session:date|None
    expected_previous_close:datetime|None
    max_age:timedelta
    stage_state:str
    existing_exit_state:str
    ownership_proven:bool
    cost_proven:bool
    quote_proven:bool

@dataclass(frozen=True)
class ReviewContext:
    scope:ReviewScope
    contract_sha:str
    holding:int
    orderable:int
    mark:Decimal
    decision_at:datetime
    source_at:datetime
    observed_at:datetime
    event_id:str
    event_digest:str
    basis:str

@dataclass(frozen=True)
class Advisory:
    status:str
    target_qty:int=0
    evidence_body:str|None=None
    evidence_digest:str|None=None
    context:ReviewContext|None=None

def _first_safe(o,r):
    return (o.candidate_contract_sha==r.digest and o.ownership_proven is True and o.cost_proven is True
            and o.quote_proven is True and _ident(o.event_id) and _digest(o.event_digest)
            and all(_dt(t) for t in (o.decision_at,o.source_at,o.observed_at))
            and isinstance(o.max_age,timedelta) and timedelta(0)<o.max_age<=timedelta(seconds=5)
            and o.source_at<=o.observed_at<=o.decision_at
            and o.decision_at-o.source_at<=o.max_age
            and _dec(o.mark) and o.mark>0 and _dec(o.entry) and o.entry>0
            and _qty(o.holding) and _qty(o.orderable) and o.orderable<=o.holding and _ident(o.basis))

def _daily(bar,o):
    if (type(bar) is not PriorDaily or bar.symbol!=o.scope.symbol or type(bar.trade_date) is not date
            or type(o.expected_previous_session) is not date or bar.trade_date!=o.expected_previous_session
            or bar.trade_date>=o.decision_at.astimezone(NY).date()
            or not _dt(o.expected_previous_close) or o.expected_previous_close.astimezone(NY).date()!=bar.trade_date
            or not _dt(bar.known_at) or not o.expected_previous_close<=bar.known_at<=o.decision_at
            or bar.completed is not True or bar.source!="KIS_US_DAILY" or bar.basis!=o.basis
            or not _digest(bar.evidence_digest) or not all(_dec(x) for x in (bar.low,bar.high,bar.close))
            or not 0<bar.low<=bar.close<=bar.high or bar.high<=bar.low):
        return None
    return dict(trade_date=bar.trade_date.isoformat(),high=str(bar.high),low=str(bar.low),close=str(bar.close),
                source=bar.source,basis=bar.basis,evidence_digest=bar.evidence_digest,
                known_at=bar.known_at.isoformat(),expected_close=o.expected_previous_close.isoformat())

def first_tp_review(*,review,base_contract,observation,prior_daily=None):
    """Only an advisory first target, never the permitted dispatch quantity."""
    if type(observation) is not FirstObservation:return Advisory("TP1_SAFETY_UNPROVEN")
    o=observation;p=verify_review(review,base_contract=base_contract,scope=o.scope)
    if p is None or not _first_safe(o,review):return Advisory("TP1_SAFETY_UNPROVEN")
    ctx=ReviewContext(o.scope,review.digest,o.holding,o.orderable,o.mark,o.decision_at,o.source_at,o.observed_at,o.event_id,o.event_digest,o.basis)
    if o.existing_exit_state!="CLEAR":return Advisory("TP1_STAGE_OR_EXIT_BLOCKED",context=ctx)
    if o.holding==0:return Advisory("TP1_NO_HOLDING",context=ctx)
    if o.stage_state=="DONE_CONFIRMED":return Advisory("TP1_DONE_CONFIRMED",context=ctx)
    if o.stage_state!="NOT_TRIGGERED":return Advisory("TP1_STAGE_OR_EXIT_BLOCKED",context=ctx)
    if 100*(o.mark-o.entry)<3*o.entry:return Advisory("TP1_BELOW_THRESHOLD",context=ctx)
    mode=p["tp1_mode"];style=_style(base_contract);daily=_daily(prior_daily,o)
    old=resolve_profit_capture_stage_quantity(holding_qty=o.holding,sell_fraction=.25,runner_min_remain_pct=.40)
    selected=False
    if mode=="BASELINE":q,reason=old,"BASELINE_FROZEN_25"
    elif style=="UNKNOWN":q,reason=old,"CLASSIFICATION_UNPROVEN_BASELINE"
    elif mode=="FULL":q,reason=o.holding,"FULL_EXPERIMENT"
    elif style=="MOMENTUM":q,reason=o.holding,"CONFIRMED_MOMENTUM_FULL"
    elif style!="PULLBACK" or daily is None:q,reason=old,"CLASSIFICATION_UNPROVEN_BASELINE"
    elif 4*(prior_daily.close-prior_daily.low)>=3*(prior_daily.high-prior_daily.low) and 25*(o.mark-o.entry)<o.entry:
        q,reason,selected=(0 if o.holding==1 else max(1,3*o.holding//4)),"PULLBACK_TOP_QUARTILE_BELOW_4",True
    else:q,reason=o.holding,"PULLBACK_NOT_SELECTED_FULL"
    out=dict(schema=VERSION,purpose="REVIEW_ONLY_NOT_ORDER_AUTHORITY",candidate_contract_sha=review.digest,
        scope=o.scope.payload(),stage="TP1",target_qty=q,holding_qty=o.holding,orderable_at_decision=o.orderable,
        first_decision_price=str(o.mark),entry_price=str(o.entry),first_decision_at=o.decision_at.isoformat(),
        source_at=o.source_at.isoformat(),observed_at=o.observed_at.isoformat(),
        first_event_id=o.event_id,first_event_digest=o.event_digest,price_basis=o.basis,selected_style=style,
        previous_session=daily,expected_session=(o.expected_previous_session.isoformat() if type(o.expected_previous_session) is date else None),
        mode=mode,selected=selected,reason=reason)
    body=_body(out);return Advisory("TP1_REVIEW_TARGET" if q else "TP1_REVIEW_NO_QUANTITY",q,body,_hash(body),ctx)

@dataclass(frozen=True)
class GivebackObservation:
    scope:ReviewScope
    candidate_contract_sha:str
    decision_at:datetime
    completed_minute_end:datetime
    completed_close:Decimal
    fresh_mark:Decimal
    source_at:datetime
    observed_at:datetime
    peak_observed_at:datetime
    peak_cycle_profit:Decimal
    initial_cost:Decimal
    remaining_cost:Decimal
    realized_pnl:Decimal
    holding:int
    orderable:int
    shared_remaining:int
    single_initial_buy_proven:bool
    economics_proven:bool
    minute_proven:bool
    quote_proven:bool
    stage_state:str
    existing_exit_state:str
    basis:str
    event_id:str
    event_digest:str
    minute_digest:str
    peak_digest:str

def giveback_review(*,review,base_contract,observation):
    if type(observation) is not GivebackObservation:return Advisory("STR05_SAFETY_UNPROVEN")
    o=observation;p=verify_review(review,base_contract=base_contract,scope=o.scope)
    if p is None or o.candidate_contract_sha!=review.digest:return Advisory("STR05_SAFETY_UNPROVEN")
    if p["giveback_enabled"] is not True:return Advisory("STR05_DISABLED")
    if (not all(x is True for x in (o.single_initial_buy_proven,o.economics_proven,o.minute_proven,o.quote_proven))
            or not _ident(o.basis) or not _ident(o.event_id)
            or not all(_digest(x) for x in (o.event_digest,o.minute_digest,o.peak_digest))
            or not all(_dt(x) for x in (o.decision_at,o.completed_minute_end,o.source_at,o.observed_at,o.peak_observed_at))
            or not o.peak_observed_at<o.completed_minute_end<=o.source_at<=o.observed_at<=o.decision_at
            or o.completed_minute_end.second or o.completed_minute_end.microsecond
            or o.decision_at-o.source_at>timedelta(seconds=5) or o.decision_at-o.completed_minute_end>=timedelta(minutes=1)
            or not all(_dec(x) for x in (o.completed_close,o.fresh_mark,o.peak_cycle_profit,o.initial_cost,o.remaining_cost,o.realized_pnl))
            or o.completed_close<=0 or o.fresh_mark<=0 or not 0<=o.remaining_cost<=o.initial_cost or o.initial_cost<=0
            or not all(_qty(x) for x in (o.holding,o.orderable,o.shared_remaining))
            or o.orderable>o.holding or o.shared_remaining>o.holding):
        return Advisory("STR05_SAFETY_UNPROVEN")
    ctx=ReviewContext(o.scope,review.digest,o.holding,o.orderable,o.fresh_mark,o.decision_at,o.source_at,o.observed_at,o.event_id,o.event_digest,o.basis)
    if o.stage_state!="NOT_TRIGGERED" or o.existing_exit_state!="CLEAR":return Advisory("STR05_STAGE_OR_EXIT_BLOCKED",context=ctx)
    if o.holding<2:return Advisory("STR05_NO_PARTIAL_QUANTITY",context=ctx)
    close_profit=o.realized_pnl+o.holding*o.completed_close-o.remaining_cost
    fresh_profit=o.realized_pnl+o.holding*o.fresh_mark-o.remaining_cost
    if 100*o.peak_cycle_profit<3*o.initial_cost or 100*close_profit>o.initial_cost or 100*fresh_profit>o.initial_cost:
        return Advisory("STR05_NOT_TRIGGERED_OR_RECOVERED",context=ctx)
    # No exception to the original shared/Runner budget for STR-05.
    q=min(o.holding//2,o.holding-1,o.orderable,o.shared_remaining,o.holding-(2*o.holding//5))
    if not q:return Advisory("STR05_SHARED_CAPACITY_BLOCKED",context=ctx)
    body=_body(dict(schema=VERSION,purpose="REVIEW_ONLY_NOT_ORDER_AUTHORITY",candidate_contract_sha=review.digest,
        scope=o.scope.payload(),stage="STR05_B",target_qty=q,initial_cost=str(o.initial_cost),
        realized_pnl=str(o.realized_pnl),remaining_cost=str(o.remaining_cost),peak_cycle_profit=str(o.peak_cycle_profit),
        completed_profit=str(close_profit),fresh_profit=str(fresh_profit),completed_minute_end=o.completed_minute_end.isoformat(),
        peak_observed_at=o.peak_observed_at.isoformat(),minute_digest=o.minute_digest,peak_digest=o.peak_digest,
        holding_qty=o.holding,orderable_at_decision=o.orderable,shared_remaining=o.shared_remaining,
        first_decision_at=o.decision_at.isoformat(),first_decision_price=str(o.fresh_mark),
        first_event_id=o.event_id,first_event_digest=o.event_digest,price_basis=o.basis,
        source_at=o.source_at.isoformat(),observed_at=o.observed_at.isoformat()))
    return Advisory("STR05_REVIEW_TARGET",q,body,_hash(body),ctx)

def choose_review(*,original_exit_active,original_exit_state,tp1,giveback):
    """Other original protective/Runner/forced proposals win; no addition."""
    if type(original_exit_active) is not bool or original_exit_state!="CLEAR":return Advisory("US_REVIEW_EXISTING_EXIT_UNPROVEN")
    if original_exit_active:return Advisory("US_REVIEW_ORIGINAL_EXIT_PRIORITY")
    if type(tp1) is not Advisory or type(giveback) is not Advisory:return Advisory("US_REVIEW_INPUT_UNPROVEN")
    def target_valid(x,stage):
        if type(x.context) is not ReviewContext or not _qty(x.target_qty) or not 0<x.target_qty<=x.context.holding or type(x.evidence_body) is not str or not _digest(x.evidence_digest) or _hash(x.evidence_body)!=x.evidence_digest:return False
        try:
            p=json.loads(x.evidence_body);c=x.context
            return (p["schema"]==VERSION and p["purpose"]=="REVIEW_ONLY_NOT_ORDER_AUTHORITY"
                    and p["stage"]==stage and type(p["target_qty"]) is int and p["target_qty"]==x.target_qty
                    and p["scope"]==c.scope.payload() and p["candidate_contract_sha"]==c.contract_sha
                    and p["holding_qty"]==c.holding and p["orderable_at_decision"]==c.orderable
                    and p["first_decision_price"]==str(c.mark) and p["first_decision_at"]==c.decision_at.isoformat()
                    and p["first_event_id"]==c.event_id and p["first_event_digest"]==c.event_digest
                    and p["price_basis"]==c.basis and p["source_at"]==c.source_at.isoformat()
                    and p["observed_at"]==c.observed_at.isoformat())
        except (KeyError,TypeError,ValueError,AttributeError):return False
    if tp1.status=="TP1_REVIEW_TARGET":
        return tp1 if target_valid(tp1,"TP1") else Advisory("US_REVIEW_INPUT_UNPROVEN")
    if tp1.status=="TP1_NO_HOLDING":return Advisory("US_REVIEW_NO_NEW_TARGET")
    if tp1.status not in ("TP1_BELOW_THRESHOLD","TP1_REVIEW_NO_QUANTITY","TP1_DONE_CONFIRMED"):
        return Advisory("US_REVIEW_TP1_STATE_BLOCKED")
    if giveback.status!="STR05_REVIEW_TARGET":return Advisory("US_REVIEW_NO_NEW_TARGET")
    if tp1.context!=giveback.context or not target_valid(giveback,"STR05_B"):
        return Advisory("US_REVIEW_INPUT_UNPROVEN")
    return giveback
