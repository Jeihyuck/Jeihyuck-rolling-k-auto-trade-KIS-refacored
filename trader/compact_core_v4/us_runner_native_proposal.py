"""Native US_STANDARD V3 Runner proof, no dispatch authority.

Preserve native hard/soft precedence, original BUY contract, lifecycle HWM,
current-session trend, optional native ATR and one-time stage economics. The
stage witness is supplied by the isolated durable reader before use in the
gateway; this pure proposal alone cannot prove absence of historical orders.
"""
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime,timedelta
from hashlib import sha256
from math import isfinite
from trader.execution_state import SemanticActionIdentity
from trader.us.pb1.swing_runner_exit_v3 import V3_PARTIAL,V3_FINAL
from .decision_events import Scope,Lane
from .decision_payload import _dump,_scope,event_identity,encode
from .us_hard_stop_protection import evaluate_us_hard_stop
from .us_runner_protection import evaluate_us_runner_protection
from .us_runner_daily import USRunnerDailyFeature

STAGES=(V3_PARTIAL,V3_FINAL)
STATES=("NOT_TRIGGERED","DONE","ACTIVE_ORDER","BLOCKED","UNKNOWN")


def digest(value):
    return sha256(_dump(value).encode()).hexdigest()


def _sha(value):
    return isinstance(value,str) and len(value)==64 and all(c in "0123456789abcdef" for c in value)


def runner_identity(scope,cycle,contract_sha,stage):
    if (not isinstance(scope,Scope) or scope.market!="US" or not isinstance(cycle,str) or not cycle
            or not _sha(contract_sha) or stage not in STAGES):
        raise ValueError("US runner identity unproven")
    return SemanticActionIdentity("practice",sha256(scope.account.encode()).hexdigest(),"US",scope.epoch,
        "US_STANDARD",cycle,"SELL:"+stage,scope.trading_date,action_instance=contract_sha)


def runner_client_key(identity):
    """Stable internal one-time stage client identity across trading dates."""
    return f"V4_US_RUNNER:{identity.lifecycle_id}:{identity.action_instance}:{identity.action.removeprefix('SELL:')}"


@dataclass(frozen=True)
class USRunnerStageSnapshot:
    scope: Scope
    symbol: str
    cycle: str
    native_lifecycle: str
    portfolio_epoch: str
    contract_sha: str
    partial: str
    final: str
    source_digest: str

    @property
    def digest(self):
        return digest([_scope(self.scope),self.symbol,self.cycle,self.native_lifecycle,self.portfolio_epoch,
                       self.contract_sha,self.partial,self.final,self.source_digest])


@dataclass(frozen=True)
class USRunnerProof:
    scope: Scope
    identity: SemanticActionIdentity
    symbol: str
    native_lifecycle: str
    portfolio_epoch: str
    contract_sha: str
    event_id: str
    event_digest: str
    stage: str
    qty: int
    holding: int
    orderable: int
    reason: str
    quote_deadline: str
    stage_digest: str
    source_digest: str
    policy_digest: str

    def payload(self):
        data=dict(kind="US_NATIVE_V3_RUNNER_V1",scope=_scope(self.scope),action_key=self.identity.action_key,
            symbol=self.symbol,cycle=self.identity.lifecycle_id,native_lifecycle=self.native_lifecycle,
            portfolio_epoch=self.portfolio_epoch,contract_sha=self.contract_sha,event_id=self.event_id,
            event_digest=self.event_digest,stage=self.stage,qty=self.qty,holding=self.holding,
            orderable=self.orderable,reason=self.reason,quote_deadline=self.quote_deadline,
            stage_digest=self.stage_digest,source_digest=self.source_digest,policy_digest=self.policy_digest)
        return {"data":data,"digest":digest(data)}


@dataclass(frozen=True)
class USRunnerProposal:
    status: str
    proof: USRunnerProof|None=None


def _native_hwm_trend(position,scope,now):
    """Mirror native latest matching HWM and exact-session trend selection."""
    lid=position["position_lifecycle_id"];life=position["risk_state"]["state"]["lifecycle"]
    expected=dict(is_open=True,account_id=scope.account,strategy_owner="US_STANDARD",trading_epoch_id=scope.epoch,
        portfolio_epoch_id=position["portfolio_epoch_id"],position_cycle_id=position["position_cycle_id"],lifecycle_id=lid)
    if not isinstance(life,Mapping) or any(life.get(k)!=v for k,v in expected.items()):
        raise ValueError("US runner risk source scope mismatch")
    def high(candidate):
        try:
            if (str(candidate.get("lifecycle_id") or candidate.get("high_watermark_lifecycle_id") or "")!=lid
                    or candidate.get("high_watermark_source")!="us_position_risk_state"):return None
            value=float(candidate["high_watermark"])
            at=datetime.fromisoformat(str(candidate["high_watermark_at"]).replace("Z","+00:00"))
            if isinstance(candidate["high_watermark"],bool) or not isfinite(value) or value<=0 or at.tzinfo is None or at.utcoffset() is None or at>now:
                return None
            return at,value
        except (TypeError,ValueError,KeyError,ArithmeticError):return None
    candidates=[x for x in (high(life),high(position)) if x is not None]
    best=max(candidates,key=lambda x:x[0]) if candidates else None
    def trend_valid(candidate):
        return bool(isinstance(candidate,Mapping) and candidate.get("lifecycle_id")==lid
            and candidate.get("last_daily_update_trade_date")==scope.trading_date.isoformat()
            and candidate.get("trend_data_quality")=="ok"
            and candidate.get("daily_history_quality") in ("OK","DEGRADED_NO_MA200")
            and candidate.get("trend_state") in ("HEALTHY","WARNING","TRIM","EXIT"))
    top=position.get("trend")
    persisted=position["risk_state"]["state"].get("trend",{})
    trend=top if trend_valid(top) else persisted if isinstance(persisted,Mapping) else {}
    if best is None:raise ValueError("native HWM unproven")
    return best,trend,trend_valid(trend)


def propose_us_runner(item,*,holdings,position,evidence,stage,now,max_quote_age,native_price_field,daily=None):
    blocked=lambda status:USRunnerProposal(status)
    try:
        hard=evaluate_us_hard_stop(item,holdings=holdings,position=position,evidence=evidence,
            now=now,max_quote_age=max_quote_age,native_price_field=native_price_field)
        if hard.sell_qty:return blocked("US_RUNNER_HARD_STOP_PRECEDENCE")
        scope=item.event.scope;symbol=item.event.symbol;contract=position["entry_exit_contract"]
        if (item.lane is not Lane.PB1_PROTECTION or scope.market!="US" or position["orderable_qty"]<=0
                or evidence.get("verified_native_runner_risk_snapshot") is not True
                or not isinstance(position.get("exchange"),str) or not position["exchange"]):
            return blocked("US_RUNNER_SOURCE_UNPROVEN")
        # Native V3 evaluate_exit returns either a soft order or a soft HOLD
        # before reaching Runner on *any* breach. Never use the Runner to
        # jump around confirmation, open-vol guard or pending partial state.
        soft=.03 if position.get("_verified_pb1_stop_revision") is not None else contract["management"]["swing"]["soft_stop"]
        if type(soft) not in (int,float) or not isfinite(soft) or not 0<soft<hard.hard_stop:
            return blocked("US_RUNNER_SOURCE_UNPROVEN")
        if hard.pnl_pct<=-soft:return blocked("US_RUNNER_SOFT_STOP_PRECEDENCE")
        if (not isinstance(stage,USRunnerStageSnapshot) or stage.scope!=scope or stage.symbol!=symbol
                or stage.cycle!=position["position_cycle_id"] or stage.native_lifecycle!=position["position_lifecycle_id"]
                or stage.portfolio_epoch!=position["portfolio_epoch_id"] or stage.contract_sha!=hard.contract_sha
                or stage.partial not in STATES or stage.final not in STATES or not _sha(stage.source_digest)):
            return blocked("US_RUNNER_STAGE_UNPROVEN")
        best,trend,trend_ok=_native_hwm_trend(position,scope,now)
        if stage.partial=="NOT_TRIGGERED" and any(trend.get(f"{name}_{state}") is True
                for name in ("trend_trim","time_stop_trim") for state in ("pending","done")):
            # Native legacy trims consume the same partial budget; the V4
            # exact prior legacy receipt must be imported before acting.
            return blocked("US_RUNNER_LEGACY_PARTIAL_REQUIRES_REVIEW")
        atr={"valid":False,"reason":"KIS_COMPLETED_CACHE_MISSING_OR_STALE"}
        if isinstance(daily,USRunnerDailyFeature):
            atr=daily.evidence(scope,symbol,position["exchange"],hard.contract_sha,now)
        elif daily is not None:return blocked("US_RUNNER_DAILY_SOURCE_UNPROVEN")
        runner_evidence=dict(evidence)|dict(verified_high=best[1],high_verified=True,
            trend_state=trend.get("trend_state") if trend_ok else "UNKNOWN",trend_verified=trend_ok,
            partial_stage_status=stage.partial,final_stage_status=stage.final,atr_evidence=atr)
        mark=float(getattr(item.quote,native_price_field))
        d=evaluate_us_runner_protection(item,holdings=holdings,position=position,evidence=runner_evidence,
                                        native_mark=mark,native_price_field=native_price_field)
        if d.get("action")!="SELL":return blocked(str(d.get("reason") or "US_RUNNER_HOLD_UNPROVEN"))
        native_stage=d["stage"];qty=d["qty"]
        if (native_stage not in STAGES or type(qty) is not int or not 0<qty<=position["orderable_qty"]
                or native_stage==V3_FINAL and qty!=position["qty"]):
            return blocked("US_RUNNER_QUANTITY_UNPROVEN")
        identity=runner_identity(scope,stage.cycle,stage.contract_sha,native_stage)
        source=digest(dict(hwm=best[1],hwm_at=best[0].isoformat(),trend=runner_evidence["trend_state"],
            trend_verified=trend_ok,atr=atr,daily_digest=daily.feature_digest if isinstance(daily,USRunnerDailyFeature) else None,
            price_field=native_price_field,entry=position["entry_price"],soft=soft,hard=hard.hard_stop))
        proof=USRunnerProof(scope,identity,symbol,stage.native_lifecycle,stage.portfolio_epoch,stage.contract_sha,
            event_identity(item),encode(item)[1],native_stage,qty,position["qty"],position["orderable_qty"],d["reason"],
            (min(item.event.source_at,item.event.observed_at)+max_quote_age).isoformat(),stage.digest,source,digest(d))
        return USRunnerProposal("US_RUNNER_PROPOSED",proof)
    except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,OverflowError):
        return blocked("US_RUNNER_SOURCE_UNPROVEN")
