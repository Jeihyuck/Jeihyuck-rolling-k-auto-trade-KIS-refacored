"""Experimental KR PB1 SWING selective TP1 decision, no runtime activation.

This is a pure POLICY REVIEW contract layered over an unchanged, verified V2
TP contract. It cannot attest that caller-supplied source witnesses are native
or durable, reserve, dispatch, retry, mutate a stage, or amend existing BUYs.
Only an independently frozen NEW BUY wrapper can opt into the candidate.
The original TP threshold/calculator is the sole threshold source.
"""
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from decimal import Decimal
from hashlib import sha256
from typing import Mapping
from zoneinfo import ZoneInfo
import json

from trader.kr.us_standard_profit_parity import StageDecision, verified_contract
from .decision_events import ClockSource, Lane, Scope
from .decision_inputs import BoundDecisionInput
from .decision_payload import encode, event_identity
from .kr_tp_protection import evaluate_kr_tp_protection

VERSION = "kr_pb1_swing_selective_tp1_review_v1"
STYLES = frozenset(("ENTRY_PULLBACK", "ENTRY_MOMENTUM_SWING"))
_RULE = "same_cycle_proven_partial_stop_full_else_bid_strictly_above_prior_completed_high_keep25_else_full_unknown_legacy"
_STAGES = ("TP1", "TP2", "TP3", "PROFIT_DEFENSE_PARTIAL", "RUNNER_FINAL")


def _digest(data):
    return sha256(json.dumps(data, sort_keys=True, separators=(",", ":"),
                             ensure_ascii=False, allow_nan=False).encode("utf-8")).hexdigest()


def _sha(value):
    return isinstance(value, str) and len(value) == 64 and all(c in "0123456789abcdef" for c in value)


def _clock(value):
    return isinstance(value, datetime) and value.tzinfo is not None and value.utcoffset() is not None


def _positive(value):
    return isinstance(value, Decimal) and value.is_finite() and value > 0


def _scope_payload(scope):
    return dict(market=scope.market, account_sha256=sha256(scope.account.encode()).hexdigest(),
                trading_epoch_id=scope.epoch, trading_date=scope.trading_date.isoformat())


def _base_valid(base, scope, cycle, symbol):
    return (verified_contract(base) and scope.market == "KR"
            and isinstance(symbol,str) and len(symbol)==6 and symbol.isascii() and symbol.isdecimal()
            and symbol!="122630"
            and base.get("position_action") == "NEW_POSITION_BUY"
            and base.get("runner_min_remain_pct") == 0.40
            and base.get("account_sha256") == sha256(scope.account.encode()).hexdigest()
            and base.get("trading_epoch_id") == scope.epoch
            and base.get("position_cycle_id") == cycle and base.get("code") == symbol)


@dataclass(frozen=True)
class KRSelectiveTP1Contract:
    buy_scope: Scope
    environment: str
    symbol: str
    cycle: str
    style: str
    legacy_contract_sha: str
    original_buy_event_digest: str
    original_buy_event_at: datetime
    sha256: str

    def payload(self):
        return dict(version=VERSION, rule=_RULE, **_scope_payload(self.buy_scope),
                    environment=self.environment,
                    strategy_owner="PB1", exit_policy_family="SWING_STAGED_EXIT",
                    trade_horizon="SWING", position_action="NEW_POSITION_BUY",
                    symbol=self.symbol, cycle=self.cycle, entry_style=self.style,
                    original_buy_event_digest=self.original_buy_event_digest,
                    original_buy_event_at=self.original_buy_event_at.isoformat(),
                    legacy_contract_sha=self.legacy_contract_sha)

    def valid(self, *, base, current_scope, cycle, symbol):
        try:
            return (isinstance(self.buy_scope, Scope) and isinstance(current_scope, Scope)
                    and self.buy_scope.market == current_scope.market == "KR"
                    and self.environment=="practice" and _clock(self.original_buy_event_at)
                    and self.original_buy_event_at.astimezone(ZoneInfo("Asia/Seoul")).date()==self.buy_scope.trading_date
                    and self.buy_scope.account == current_scope.account
                    and self.buy_scope.epoch == current_scope.epoch
                    and self.buy_scope.trading_date <= current_scope.trading_date
                    and self.symbol == symbol and self.cycle == cycle
                    and self.style in STYLES and _sha(self.original_buy_event_digest)
                    and _base_valid(base, self.buy_scope, cycle, symbol)
                    and self.legacy_contract_sha == base["sha256"]
                    and self.sha256 == _digest(self.payload()))
        except (TypeError, ValueError, KeyError, AttributeError, ArithmeticError):
            return False


def freeze_new_kr_selective_tp1_review(*, base, buy_scope, environment, symbol, cycle, entry_style,
                                        original_buy_event_digest, original_buy_event_at, explicitly_selected, existing=None):
    """Construct a candidate wrapper for a NEW BUY only, never a migration.

    Caller must still prove immutable original BUY ownership, event provenance
    and same candidate version retention through the order and fill boundary.
    A valid wrapper hash alone proves none of those facts.
    """
    if explicitly_selected is not True:
        return None
    if existing is not None:
        raise ValueError("KR_SELECTIVE_TP1_EXISTING_BUY_CONTRACT")
    if (not isinstance(buy_scope, Scope) or not _base_valid(base, buy_scope, cycle, symbol)
            or environment!="practice" or entry_style not in STYLES or not _sha(original_buy_event_digest)
            or not _clock(original_buy_event_at)
            or original_buy_event_at.astimezone(ZoneInfo("Asia/Seoul")).date()!=buy_scope.trading_date):
        raise ValueError("KR_SELECTIVE_TP1_NEW_SWING_BUY_UNPROVEN")
    provisional = KRSelectiveTP1Contract(buy_scope, environment, symbol, cycle, entry_style,
                                         base["sha256"], original_buy_event_digest, original_buy_event_at, "")
    return KRSelectiveTP1Contract(buy_scope, environment, symbol, cycle, entry_style,
                                  base["sha256"], original_buy_event_digest, original_buy_event_at, _digest(provisional.payload()))


@dataclass(frozen=True)
class KRPartialStopFill:
    """Exact externally proven native partial stop, not a submitted order.

    settled_observed_at is when native cumulative fill evidence was durably
    observed, not an inferred trade execution timestamp. Same BUY-day stop
    requires its separately proven native ORDER clock after the BUY event.
    """
    scope: Scope
    symbol: str
    cycle: str
    native_order_ref: str
    native_fill_digest: str
    settled_observed_at: datetime
    holding_before: int
    requested_qty: int
    filled_qty: int
    reason: str = "KR_PB1_SOFT_STOP_3PCT"
    native_order_at: datetime | None = None

    def valid(self, *, scope, cycle, symbol, buy_date, buy_event_at, decision_at):
        return (isinstance(self.scope, Scope) and self.scope.market == scope.market == "KR"
                and self.scope.account == scope.account and self.scope.epoch == scope.epoch
                and buy_date <= self.scope.trading_date <= scope.trading_date
                and self.symbol == symbol and self.cycle == cycle
                and isinstance(self.native_order_ref, str) and self.native_order_ref.isascii()
                and self.native_order_ref.isdecimal() and int(self.native_order_ref)>0
                and _sha(self.native_fill_digest) and _clock(self.settled_observed_at)
                and _clock(buy_event_at) and buy_event_at < self.settled_observed_at < decision_at
                and self.scope.trading_date <= self.settled_observed_at.astimezone(ZoneInfo("Asia/Seoul")).date() <= scope.trading_date
                and (self.scope.trading_date > buy_date or self.native_order_at is not None)
                and (self.native_order_at is None or (_clock(self.native_order_at)
                    and self.native_order_at.astimezone(ZoneInfo("Asia/Seoul")).date()==self.scope.trading_date
                    and buy_event_at < self.native_order_at <= self.settled_observed_at))
                and self.reason == "KR_PB1_SOFT_STOP_3PCT"
                and all(type(x) is int for x in (self.holding_before,self.requested_qty,self.filled_qty))
                and 0 < self.filled_qty <= self.requested_qty < self.holding_before)

    def payload(self):
        return dict(**_scope_payload(self.scope), symbol=self.symbol, cycle=self.cycle,
                    native_order_ref=self.native_order_ref, native_fill_digest=self.native_fill_digest,
                    settled_observed_at=self.settled_observed_at.isoformat(),
                    native_order_at=self.native_order_at.isoformat() if self.native_order_at is not None else None,
                    holding_before=self.holding_before,
                    requested_qty=self.requested_qty, filled_qty=self.filled_qty, reason=self.reason)


@dataclass(frozen=True)
class KRPreTP1StopHistory:
    scope: Scope
    symbol: str
    cycle: str
    observed_at: datetime
    complete: bool
    original_history_digest: str
    verified_native_fills: bool
    fills: tuple[KRPartialStopFill, ...]

    def classify(self, *, scope, cycle, symbol, buy_date, buy_event_at, decision_at):
        if (self.scope != scope or self.symbol != symbol or self.cycle != cycle
                or not _clock(self.observed_at) or self.observed_at > decision_at
                or type(self.complete) is not bool or self.verified_native_fills is not True
                or not _sha(self.original_history_digest) or type(self.fills) is not tuple
                or len(self.fills) > 32
                or any(not isinstance(f, KRPartialStopFill) or not f.valid(
                    scope=scope,cycle=cycle,symbol=symbol,buy_date=buy_date,buy_event_at=buy_event_at,decision_at=decision_at)
                       for f in self.fills) or any(f.settled_observed_at > self.observed_at for f in self.fills)):
            return "UNKNOWN", None
        keys = [(f.scope.trading_date, int(f.native_order_ref)) for f in self.fills]
        if len(keys) != len(set(keys)):
            return "UNKNOWN", None
        # Positive exact settled evidence suffices for a prior stop; absence
        # is meaningful only with complete current snapshot as-of first decision.
        # The native owner must produce this exact cutoff and writer guard.
        state = "YES" if self.fills else "NO" if self.complete and self.observed_at==decision_at else "UNKNOWN"
        return state, _digest(dict(**_scope_payload(self.scope), symbol=symbol, cycle=cycle,
                                    observed_at=self.observed_at.isoformat(), complete=self.complete,
                                    original_history_digest=self.original_history_digest,
                                    verified_native_fills=True, fills=[f.payload() for f in self.fills]))


@dataclass(frozen=True)
class KRPriorDailyHigh:
    """Externally proven previous completed KIS daily bar + price/calendar basis."""
    scope: Scope
    symbol: str
    prior_trade_date: date
    completed_session_close_at: datetime
    observed_at: datetime
    high: Decimal
    source: str
    complete: bool
    original_bar_digest: str
    calendar_digest: str
    price_basis_digest: str

    def proof_digest(self, *, scope, symbol, expected_prior_date, decision_at, current_price_basis_digest):
        if (self.scope != scope or self.symbol != symbol
                or type(self.prior_trade_date) is not date or type(expected_prior_date) is not date
                or self.prior_trade_date != expected_prior_date or self.prior_trade_date >= scope.trading_date
                or not _clock(self.completed_session_close_at) or not _clock(self.observed_at)
                or self.completed_session_close_at.astimezone(ZoneInfo("Asia/Seoul")).date()!=self.prior_trade_date
                or not self.completed_session_close_at <= self.observed_at <= decision_at
                or not _positive(self.high) or self.source != "KIS" or self.complete is not True
                or not all(_sha(x) for x in (self.original_bar_digest,self.calendar_digest,self.price_basis_digest))
                or self.price_basis_digest != current_price_basis_digest):
            return None
        return _digest(dict(**_scope_payload(scope),symbol=symbol,prior_trade_date=self.prior_trade_date.isoformat(),
                            completed_session_close_at=self.completed_session_close_at.isoformat(),
                            observed_at=self.observed_at.isoformat(), high=str(self.high), source=self.source,
                            complete=True,original_bar_digest=self.original_bar_digest,
                            calendar_digest=self.calendar_digest,price_basis_digest=self.price_basis_digest))


@dataclass(frozen=True)
class KRSelectiveTP1Review:
    """Immutable proposed *target*, not executable quantity or order authority."""
    legacy_decision: StageDecision
    classification: str
    reason: str
    target_qty: int
    target_payload_json: str | None = None
    target_digest: str | None = None

    @property
    def order_authorized(self):
        return False


def review_kr_selective_tp1(item: BoundDecisionInput, *, scope: Scope, position_cycle_id,
                           contract, candidate, stage_states, authoritative_position,
                           holding_qty, orderable_qty, verified_entry_price, native_decision_price,
                           native_price_field, unresolved_sell, priority_clear, verified_stage_state,
                           verified_quote_owner, now, max_quote_age, stop_history=None, prior_daily=None,
                           expected_prior_date=None, current_price_basis_digest=None):
    """Run unchanged native threshold first, then an optional candidate target.

    Legacy HOLD on one remaining share can become an explicit FULL candidate
    only after its original threshold was met. Missing classification evidence
    returns the legacy target. Unverified order inputs or previous-stage debt
    produce no candidate target even if the classification might otherwise fit.
    No persistence/retry: integration must freeze the payload once and recheck
    current authority rather than recalculate it on a later quote.
    """
    block = lambda reason: KRSelectiveTP1Review(StageDecision("BLOCK",reason=reason),"NO_CANDIDATE",reason,0)
    try:
        if (not isinstance(item, BoundDecisionInput) or item.lane is not Lane.PB1_PROTECTION
                or item.event.scope != scope or item.quote is None or scope.market != "KR"
                or authoritative_position is not True or verified_stage_state is not True
                or verified_quote_owner is not True or priority_clear is not True
                or type(unresolved_sell) is not bool or unresolved_sell
                or type(holding_qty) is not int or type(orderable_qty) is not int
                or not 0 <= orderable_qty <= holding_qty or holding_qty <= 0
                or not _clock(now) or not isinstance(max_quote_age,timedelta) or max_quote_age <= timedelta(0)
                or not (timedelta(0) <= now-item.event.source_at <= max_quote_age
                        and timedelta(0) <= now-item.event.observed_at <= max_quote_age)):
            return block("KR_SELECTIVE_TP1_SAFETY_CONTEXT_UNPROVEN")
        legacy = evaluate_kr_tp_protection(item,scope=scope,position_cycle_id=position_cycle_id,
            contract=contract,stage_states=stage_states,authoritative_position=True,
            holding_qty=holding_qty,orderable_qty=orderable_qty,verified_entry_price=verified_entry_price,
            native_decision_price=native_decision_price,native_price_field=native_price_field,
            unresolved_sell=False)
        unchanged = lambda reason: KRSelectiveTP1Review(legacy,"LEGACY_UNCHANGED",reason,legacy.target_qty)
        # A separate authentic retained NEW BUY contract is required. Caller
        # may report a candidate but cannot retrofit existing V2 holdings.
        if not isinstance(candidate,KRSelectiveTP1Contract) or not candidate.valid(
                base=contract,current_scope=scope,cycle=position_cycle_id,symbol=item.event.symbol) or not candidate.original_buy_event_at<now:
            return unchanged("KR_SELECTIVE_TP1_CONTRACT_NOT_SELECTED")
        if not isinstance(stage_states, Mapping):
            return unchanged("KR_SELECTIVE_TP1_STAGE_NOT_PRISTINE")
        for stage in _STAGES:
            state=stage_states.get(stage,{})
            if (not isinstance(state,Mapping) or str(state.get("status","NOT_TRIGGERED")).upper()!="NOT_TRIGGERED"
                    or any(v is not None and (type(v) is not int or v!=0) for v in
                           (state.get("target_qty"),state.get("filled_qty"),state.get("cumulative_filled_qty")))
                    or state.get("cancelled_attempts") or state.get("broker_fill_proven")):
                return unchanged("KR_SELECTIVE_TP1_STAGE_NOT_PRISTINE")
        ordinary = (legacy.stage=="TP1" and legacy.action in ("ACTIVE_TP","SHADOW_TP")
                    and legacy.reason=="REQUIRES_KR_DURABLE_BROKER_STAGE_GATE")
        one_share = (holding_qty==orderable_qty==1 and legacy.action=="HOLD" and legacy.stage=="TP1"
                     and legacy.reason=="NOT_ENOUGH_ORDERABLE_OR_RUNNER")
        if not (ordinary or one_share):
            return unchanged("KR_SELECTIVE_TP1_ORIGINAL_THRESHOLD_OR_STAGE_NOT_REACHED")
        # Do not mint a new target while actual availability is smaller than
        # the holding; native/order lineage may still require reconciliation.
        if holding_qty != orderable_qty:
            return KRSelectiveTP1Review(legacy,"NO_CANDIDATE","KR_SELECTIVE_TP1_CUSTODY_RECHECK_REQUIRED",0)
        event=item.event
        # Only a native actual quote may establish the classification bid.
        # LAST can still be the original policy's trigger; it cannot stand in
        # for BID here. The caller must separately validate the submit quote.
        bid = item.quote.bid if event.clock_source is ClockSource.NATIVE_EXCHANGE and event.source_id=="KR_WS_SHARED" else None
        state, stop_digest = ("UNKNOWN",None)
        if isinstance(stop_history,KRPreTP1StopHistory):
            state,stop_digest=stop_history.classify(scope=scope,cycle=position_cycle_id,
                symbol=event.symbol,buy_date=candidate.buy_scope.trading_date,
                buy_event_at=candidate.original_buy_event_at,decision_at=now)
        daily_digest=None
        if state=="YES":
            mode,reason,target="FULL","SAME_CYCLE_PRIOR_PARTIAL_STOP_FILLED",holding_qty
        elif state=="NO" and _positive(bid) and isinstance(prior_daily,KRPriorDailyHigh):
            daily_digest=prior_daily.proof_digest(scope=scope,symbol=event.symbol,expected_prior_date=expected_prior_date,
                  decision_at=now,current_price_basis_digest=current_price_basis_digest)
            if daily_digest is not None:
                mode,reason,target=("KEEP25","STRICT_PRIOR_HIGH_BREAKOUT",legacy.target_qty) if bid>prior_daily.high else (
                    "FULL","BID_AT_OR_BELOW_PRIOR_HIGH",holding_qty)
            else:
                mode,reason,target="FALLBACK","PREVIOUS_DAILY_PRICE_BASIS_UNPROVEN",legacy.target_qty
        else:
            mode,reason,target="FALLBACK","PRIOR_STOP_OR_NATIVE_BID_UNPROVEN",legacy.target_qty
        if target<=0:
            return KRSelectiveTP1Review(legacy,mode,reason,0)
        # A full candidate must never be frozen on an invalid order quote,
        # including the positive-stop path with only LAST/no actual BID.
        if not _positive(bid):
            return KRSelectiveTP1Review(legacy,"FALLBACK","NATIVE_ORDER_BID_UNPROVEN",legacy.target_qty)
        _,event_digest=encode(item)
        payload=dict(version=VERSION, **_scope_payload(scope), environment=candidate.environment,
                     symbol=event.symbol, cycle=position_cycle_id,
                     strategy_owner="PB1", stage="TP1", new_buy_trade_date=candidate.buy_scope.trading_date.isoformat(),
                     entry_style=candidate.style, candidate_contract_sha=candidate.sha256,
                     original_buy_event_digest=candidate.original_buy_event_digest,
                     original_buy_event_at=candidate.original_buy_event_at.isoformat(),
                     legacy_contract_sha=contract["sha256"], event_id=event_identity(item),event_digest=event_digest,
                     decision_at=now.isoformat(), trigger_field=native_price_field,
                     trigger_price=str(Decimal(str(native_decision_price))), decision_bid=str(bid),
                     holding_qty=holding_qty, orderable_qty=orderable_qty, target_qty=target,
                     classification=mode, reason=reason, stop_state=state, stop_history_digest=stop_digest,
                     prior_high=str(prior_daily.high) if daily_digest else None, prior_daily_digest=daily_digest,
                     quote_deadline=(min(event.source_at,event.observed_at)+max_quote_age).isoformat())
        encoded=json.dumps(payload,sort_keys=True,separators=(",",":"),ensure_ascii=False,allow_nan=False)
        return KRSelectiveTP1Review(legacy,mode,reason,target,encoded,sha256(encoded.encode("utf-8")).hexdigest())
    except (ValueError,TypeError,ArithmeticError,KeyError,AttributeError):
        return block("KR_SELECTIVE_TP1_INPUT_UNPROVEN")
