"""Native KODEX independent first-exit proposal, never a PB1 trade.

A current reconciled strategy cycle is required. Only the first adaptive
exit is admitted in this slice. All market-regime variants share one cycle
economic claim, so a regime flip cannot commission an additional first exit.
The original order/fill and second-stage producers are separate.
"""
from dataclasses import asdict,dataclass
from datetime import timedelta
from decimal import Decimal
from hashlib import sha256
import math

from trader.execution_state import SemanticActionIdentity
from trader.kr.infinite.config import InfiniteConfig
from trader.kr.infinite.models import Action,BrokerPosition,State,Status
from trader.kr.infinite.strategy import evaluate
from .decision_events import Scope,Lane
from .decision_inputs import BoundDecisionInput
from .decision_payload import encode,event_identity
from .holding_ownership import HoldingProof
from .kr_pb1_native_proposal import KRProtectionProof,KRProtectionProposal,kr_proof_digest

SYMBOL="122630"
ACTION="SELL:KR_INFINITE:INITIAL_EXIT"
REASONS=frozenset({"TAKE_PROFIT_TP1","TAKE_PROFIT_TP1_DEFENSE",
    "TAKE_PROFIT_TP1_REBOUND_PENDING","TAKE_PROFIT_TP1_REBOUND_CONFIRMED","TAKE_PROFIT_CAPITAL_RECOVERY"})


def _json(value):
    if isinstance(value,dict):return {k:_json(v) for k,v in value.items()}
    if isinstance(value,(tuple,list)):return [_json(v) for v in value]
    if isinstance(value,Decimal):return str(value)
    if hasattr(value,"isoformat"):return value.isoformat()
    return value


@dataclass(frozen=True)
class KRInfiniteCycleWitness:
    scope:Scope
    state:State
    position:BrokerPosition
    portfolio_epoch_id:str
    source:str
    source_digest:str
    pending_buy:bool
    pending_sell:bool
    authoritative:bool


def cycle_witness_digest(w):
    return kr_proof_digest(dict(scope=_json(asdict(w.scope)),state=_json(asdict(w.state)),
        position=_json(asdict(w.position)),portfolio=w.portfolio_epoch_id,source=w.source,
        pending_buy=w.pending_buy,pending_sell=w.pending_sell))


@dataclass(frozen=True)
class KRInfiniteProtectionProof(KRProtectionProof):
    def payload(self):
        return dict(super().payload(),kind="KR_INFINITE_NATIVE_PROTECTION_V1")


def propose_kr_infinite_first_exit(item,*,holdings,witness,config,market_state,
        native_price_field,now,max_quote_age,verified_quote_owner):
    blocked=lambda reason:KRProtectionProposal(reason)
    try:
        if (not isinstance(item,BoundDecisionInput) or item.lane is not Lane.INFINITE_PROTECTION
                or item.event.scope.market!="KR" or item.event.symbol!=SYMBOL or item.quote is None
                or not isinstance(witness,KRInfiniteCycleWitness) or witness.scope!=item.event.scope
                or witness.source!="KIS_NATIVE_CYCLE_RECONCILED" or witness.authoritative is not True
                or type(witness.pending_buy) is not bool or type(witness.pending_sell) is not bool
                or not isinstance(witness.portfolio_epoch_id,str) or not witness.portfolio_epoch_id
                or not isinstance(witness.state,State) or not isinstance(witness.position,BrokerPosition)
                or not isinstance(config,InfiniteConfig) or config.symbol!=SYMBOL
                or cycle_witness_digest(witness)!=witness.source_digest
                or not isinstance(holdings,HoldingProof) or not holdings.account_proven or holdings.scope!=witness.scope
                or verified_quote_owner is not True or native_price_field not in ("last","bid")
                or not isinstance(max_quote_age,timedelta) or max_quote_age<=timedelta(0)):
            return blocked("KR_INF_NATIVE_PROOF_UNPROVEN")
        s=witness.state;p=witness.position;e=item.event;scope=e.scope
        if not (timedelta(0)<=now-e.source_at<=max_quote_age and timedelta(0)<=now-e.observed_at<=max_quote_age):
            return blocked("KR_INF_QUOTE_UNPROVEN")
        price=getattr(item.quote,native_price_field)
        if price is None or Decimal(str(p.current_price))!=price or not math.isfinite(p.average_price) or p.average_price<=0:
            return blocked("KR_INF_QUOTE_UNPROVEN")
        matches=[h for h in holdings.proven if h.symbol==SYMBOL and h.owner=="KR_INFINITE"]
        if len(matches)!=1:return blocked("KR_INF_OWNERSHIP_UNPROVEN")
        h=matches[0]
        if (s.strategy_id!="KR_INFINITE_V1" or s.symbol!=SYMBOL or s.status is not Status.ACTIVE
                or s.cycle_id!=h.cycle_id or not s.cycle_id or not s.cycle_start_date
                or s.cycle_start_date>scope.trading_date or type(s.version) is not int or s.version<1
                or type(p.qty) is not int or type(p.orderable_qty) is not int
                or (p.qty,p.orderable_qty)!=(h.quantity,h.orderable) or not 0<p.orderable_qty<=p.qty
                or not isinstance(s.metadata,dict) or s.metadata.get("ownership_source")=="KR_INF_EXIT_ONLY_BROKER_ADOPTION"
                or s.metadata.get("pending_profit_stage") or s.metadata.get("fill_balance_pending")
                or str(s.metadata.get("profit_stage") or "NONE").upper()!="NONE"):
            return blocked("KR_INF_NATIVE_CYCLE_UNPROVEN")
        if witness.pending_buy or witness.pending_sell:return blocked("KR_INF_NATIVE_ORDER_PENDING")
        result=evaluate(config=config,state=s,position=p,trade_date=scope.trading_date,
            market_state=market_state,pending_buy=witness.pending_buy,pending_sell=witness.pending_sell,allow_entry=False)
        if result.action not in (Action.SELL_ALL,Action.SELL_PARTIAL):return blocked("KR_INF_NATIVE_PROTECTION_NOT_TRIGGERED")
        if (result.reason not in REASONS or type(result.qty) is not int or not 0<result.qty<=p.orderable_qty
                or not isinstance(result.idempotency_key,str) or not result.idempotency_key):
            return blocked("KR_INF_NATIVE_INITIAL_STAGE_UNPROVEN")
        ident=SemanticActionIdentity("practice",sha256(scope.account.encode()).hexdigest(),"KR",
            scope.epoch,"KR_INFINITE",s.cycle_id,ACTION,scope.trading_date)
        _,digest=encode(item)
        pd=kr_proof_digest(_json(dict(cycle=witness.source_digest,config=asdict(config),regime=market_state,
            native=asdict(result),native_price_field=native_price_field,mark=str(price))))
        return KRProtectionProposal("KR_INF_NATIVE_PROTECTION_PROPOSED",KRInfiniteProtectionProof(
            ident,SYMBOL,event_identity(item),digest,s.cycle_id,witness.portfolio_epoch_id,
            h.quantity,h.orderable,result.qty,result.reason,"KR_INFINITE_INITIAL_EXIT","MARKET",
            (min(e.source_at,e.observed_at)+max_quote_age).isoformat(),pd))
    except (ValueError,TypeError,ArithmeticError,KeyError,AttributeError,AssertionError):
        return blocked("KR_INF_NATIVE_PROOF_UNPROVEN")
