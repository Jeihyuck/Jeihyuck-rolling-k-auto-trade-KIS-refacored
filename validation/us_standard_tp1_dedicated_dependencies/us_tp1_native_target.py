"""Single first-TP1 target classification from typed new-BUY fixture evidence.

No gateway/reservation/stage completion. Common owns the atomic target record.
Original hard/soft/Runner read-only evaluations retain priority. Proven
terminal BUY applied quantity/notional must come from common exact original
receipt/application lineage; this fixture cannot verify broker economics.
No old holding, generic router or first signal inferred from a later quote.
"""
from dataclasses import dataclass
from datetime import datetime,timedelta
from decimal import Decimal
from hashlib import sha256
import json
from trader.compact_core_v4.decision_events import ClockSource,EventKind,Lane
from trader.compact_core_v4.decision_payload import encode,event_identity,_dump
from trader.compact_core_v4.holding_ownership import HoldingProof
from trader.compact_core_v4.us_hard_stop_protection import evaluate_us_hard_stop
from trader.compact_core_v4.us_soft_stop_protection import evaluate_us_soft_stop
from trader.compact_core_v4.us_runner_protection import evaluate_us_runner_protection
from .us_tp1_policy_review import ReviewScope,ReviewContract,FirstObservation,first_tp_review,verify_review
from .us_tp1_prior_daily import read_prior_feature

@dataclass(frozen=True)
class AppliedBuyFixture:
    qty:int
    notional:Decimal
    receipt_digest:str
    account:str
    symbol:str
    cycle:str
    cost_basis:str
    proof_kind:str="ACTUAL_BUY_FILL_NOTIONAL_BEFORE_FEE"
    def verified(self,scope):
        if (self.proof_kind!="ACTUAL_BUY_FILL_NOTIONAL_BEFORE_FEE"
            or type(self.qty) is not int or self.qty<=0 or type(self.notional) is not Decimal
            or not self.notional.is_finite() or self.notional<=0
            or type(self.receipt_digest) is not str or len(self.receipt_digest)!=64
            or any(c not in "0123456789abcdef" for c in self.receipt_digest)
            or (self.account,self.symbol,self.cycle)!=(scope.account,scope.symbol,scope.cycle)
            or type(self.cost_basis) is not str or not self.cost_basis):return None
        unit=self.notional/self.qty
        # No silent rounding of the actual average fill.
        return unit if unit*self.qty==self.notional and -8<=unit.as_tuple().exponent<=8 else None

@dataclass(frozen=True)
class PriorFeatureFixture:
    feature:object
    exchange:str
    owner_digest:str
    expected_digest:str
    basis_identity:str

def _original_clear(item,holdings,position,evidence,risk,runner,now,age,entry,scope,portfolio,base):
    # Same exact original paths as native complete_pb1_hold but without
    # completing/consuming the quote, changing confirmations or any DML.
    if (position.get("entry_exit_contract")!=base or position.get("position_lifecycle_id")!=scope.lifecycle
        or position.get("portfolio_epoch_id")!=portfolio or Decimal(str(position.get("entry_price")))!=entry
        or evidence.get("contract_sha")!=base["sha256"] or
        risk.get("verified_native_risk_row") is not True or risk.get("scope")!=item.event.scope
        or risk.get("symbol")!=item.event.symbol or risk.get("contract_sha")!=base["sha256"]
        or type(risk.get("pilot_enabled")) is not bool or runner.get("high_verified") is not True
        or runner.get("trend_verified") is not True or runner.get("trend_state") not in ("HEALTHY","WARNING","TRIM","EXIT")
        or runner.get("partial_stage_status")!="NOT_TRIGGERED" or runner.get("final_stage_status")!="NOT_TRIGGERED"):
        return False
    kw=dict(holdings=holdings,position=position,evidence=evidence,now=now,max_quote_age=age,native_price_field="bid")
    hard=evaluate_us_hard_stop(item,**kw)
    if hard.sell_qty or hard.action!="HOLD":return False
    soft=evaluate_us_soft_stop(item,**kw,risk_witness=risk)
    if soft.sell_qty or soft.action!="HOLD":return False
    run=evaluate_us_runner_protection(item,holdings=holdings,position=position,evidence=runner,
                  native_mark=float(item.quote.bid),native_price_field="bid")
    return run.get("action")=="HOLD" and run.get("reason") in ("V3_RUNNER_HOLD","ONE_SHARE_RUNNER")

def derive_first_target(binding,*,item,holdings,now,applied_buy,prior,position,evidence,risk,runner,
                        stage_clear,current_native_quote_proven):
    """Pure target shape, exact common/market context required; no order authority.

    stage_clear is validation fixture only, must come from common locked no
    prior SELL/second BUY lineage check. current_native_quote_proven comes
    from current runtime bound source, not a stored boolean for live use.
    Retained audit can separately reconstruct original fixture context at
    the original decision timestamp, never confer present authority.
    """
    try:
        p=binding["candidate_payload"];base=binding["base_payload"]
        scope=ReviewScope(**p["scope"])
        review=ReviewContract(json.dumps(p,sort_keys=True,separators=(",",":"),ensure_ascii=False,allow_nan=False),binding["candidate_sha"])
        if (verify_review(review,base_contract=base,scope=scope) is None
            or binding["legacy_sha"]!=base["sha256"] or binding["candidate_lifecycle_id"]!=scope.lifecycle
            or binding["lifecycle_provenance"]!="EXPLICIT_NEW_FIXTURE_V4"
            or not isinstance(now,datetime) or now.tzinfo is None or now.utcoffset() is None
            or type(applied_buy) is not AppliedBuyFixture or type(holdings) is not HoldingProof
            or holdings.account_proven is not True or holdings.scope!=item.event.scope or item.lane is not Lane.PB1_PROTECTION
            or item.event.kind is not EventKind.QUOTE or item.event.clock_source is not ClockSource.NATIVE_EXCHANGE
            or item.event.source_id!="US_WS_COLLECTOR" or item.event.symbol!=scope.symbol
            or sha256(item.event.scope.account.encode()).hexdigest()!=scope.account or item.event.scope.epoch!=scope.epoch
            or item.quote is None or item.quote.bid is None or item.quote.ask is None
            or not 0<item.quote.bid<=item.quote.ask or current_native_quote_proven is not True
            or stage_clear is not True or any(x[0] in (scope.symbol,"*") for x in holdings.blocked)):return None
        entry=applied_buy.verified(scope)
        matched=[h for h in holdings.proven if h.symbol==scope.symbol]
        # Narrow first-target before any prior native SELL, no additions,
        # using original first settled BUY exactly. This is not a retrofit.
        if (entry is None or len(matched)!=1 or matched[0].owner!="US_STANDARD"
            or matched[0].cycle_id!=scope.cycle or matched[0].quantity!=applied_buy.qty
            or not 0<=matched[0].orderable<=matched[0].quantity):return None
        h=matched[0];age=timedelta(seconds=5)
        if not _original_clear(item,holdings,position,evidence,risk,runner,now,age,entry,scope,
                binding["candidate_portfolio_epoch_id"],base):return None
        daily,prior_close=None,None
        if type(prior) is PriorFeatureFixture and prior.basis_identity==applied_buy.cost_basis:
            raw=read_prior_feature(feature=prior.feature,scope=item.event.scope,symbol=scope.symbol,exchange=prior.exchange,
                expected_owner_digest=prior.owner_digest,expected_feature_digest=prior.expected_digest,
                expected_basis_identity=prior.basis_identity,now=now)
            if raw is not None:daily,prior_close=raw
        o=FirstObservation(scope,review.digest,event_identity(item),encode(item)[1],now,
             item.event.source_at,item.event.observed_at,item.quote.bid,entry,h.quantity,h.orderable,
             applied_buy.cost_basis,daily.trade_date if daily else None,prior_close,age,"NOT_TRIGGERED","CLEAR",
             True,True,True)
        advisory=first_tp_review(review=review,base_contract=base,observation=o,prior_daily=daily)
        if advisory.status not in ("TP1_REVIEW_TARGET","TP1_REVIEW_NO_QUANTITY"):return None
        result=json.loads(advisory.evidence_body)
        classification=("SELECTIVE75" if result["selected"] else "FALLBACK" if "BASELINE" in result["reason"] else "FULL")
        if classification=="FULL" and advisory.target_qty!=h.quantity:return None
        return dict(contract_sha=review.digest,target_qty=advisory.target_qty,decision_price=item.quote.bid,price_field="bid",
             classification=classification,reason=result["reason"],classifier_evidence=advisory.evidence_body,
             classifier_digest=advisory.evidence_digest)
    except (ValueError,TypeError,KeyError,ArithmeticError,AttributeError):return None
