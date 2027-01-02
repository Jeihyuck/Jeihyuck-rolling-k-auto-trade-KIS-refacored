"""Mandatory isolated US session entry point; no live transport or scheduler.

Compose the native policy adapters and existing durable queues/order fences
rather than implement a second strategy or sender. Fixture-only lower-level
APIs remain available for their existing regression tests, never as a live
fallback. Real clock, scheduler, source authentication and process ownership
must still be wired before practice deployment.
"""
from dataclasses import dataclass
from datetime import timedelta
import sqlalchemy as sa
from .native_quote_generation_fence import NativeQuoteGenerationFence
from .us_pb1_quote_expiry import retire_expired_pb1_quote, REASON as PB1_EXPIRED_QUOTE

from .decision_events import Lane, DecisionWorkset, route_event
from .durable_decision_inbox import IsolatedDurableDecisionInbox, DurableDecisionClaim
from .reservation_gateway import IsolatedReservationGateway
from .buy_cash_gate import IsolatedBuyCashGate
from .decision_reservation_handoff import IsolatedDecisionReservationHandoff, HandoffResult
from .buy_decision_handoff import IsolatedBuyDecisionHandoff
from .preio_fence import IsolatedPreIOFence
from .buy_preio_fence import IsolatedBuyPreIOFence
from .us_session_gate import IsolatedUSSessionGate, USSessionWindow
from .us_receipt_runtime import IsolatedUSReceiptRuntime
from .buy_cash_refresh import IsolatedBuyCashRefresh, TerminalBuyCashProof
from .custody_refresh import IsolatedCustodyRefresh
from .close_review import inspect_final_order_close
from .us_sell_cash_refresh import IsolatedUSSellCashRefresh


@dataclass(frozen=True)
class ClaimOutcome:
    status: str
    claim: DurableDecisionClaim | None = None


@dataclass(frozen=True)
class TQQQExitOutcome:
    status:str
    attempt_id:str
    identity:object|None=None
    qty:int=0


@dataclass(frozen=True)
class USRunnerOutcome:
    status:str
    attempt_id:str
    identity:object|None=None
    qty:int=0


@dataclass(frozen=True)
class USStandardTP1Outcome:
    status:str
    attempt_id:str
    identity:object|None=None
    qty:int=0


class IsolatedUSSessionRuntime:
    def __init__(self, *, gateway, cash_gate, window, workset, clock, writer_term,
                 protection_window=None):
        if (not isinstance(gateway, IsolatedReservationGateway)
                or not isinstance(cash_gate, IsolatedBuyCashGate) or cash_gate.g is not gateway
                or not isinstance(window, USSessionWindow) or not isinstance(workset, DecisionWorkset)
                or window.scope != workset.scope or type(writer_term) is not int or writer_term<1
                or protection_window is not None and (
                    not isinstance(protection_window, USSessionWindow)
                    or protection_window.owner != "protection_day"
                    or protection_window.scope != window.scope
                    or protection_window.market_close != window.market_close
                    or window.owner not in ("am", "afternoon"))):
            raise ValueError("one isolated US account/session and writer term required")
        self._scope, self._workset, self._writer_term = window.scope, workset, writer_term
        # Entry keeps its validated AM/PM owner and existing dedicated TQQQ
        # BUY fence. An explicitly supplied protection-day owner is independent
        # of entry sleep, caps and handoffs; both share the same account writer.
        # Omitting it preserves the previous isolated single-window fixtures.
        self._gate=IsolatedUSSessionGate(window,clock)
        self._protection_gate=IsolatedUSSessionGate(protection_window or window,clock)
        self._native_quote_fence=NativeQuoteGenerationFence(self._scope)
        self._inbox=IsolatedDurableDecisionInbox(gateway.engine)
        self._sell=IsolatedDecisionReservationHandoff(self._inbox,gateway,us_session_gate=self._protection_gate,native_quote_fence=self._native_quote_fence)
        self._buy=IsolatedBuyDecisionHandoff(self._inbox,cash_gate,us_session_gate=self._gate,native_quote_fence=self._native_quote_fence)
        self._sell_fence=IsolatedPreIOFence(gateway,us_session_gate=self._protection_gate,native_quote_fence=self._native_quote_fence,
            native_outcomes=self._sell.outcomes,native_events=self._inbox.events)
        self._buy_fence=IsolatedBuyPreIOFence(cash_gate,us_session_gate=self._gate,native_quote_fence=self._native_quote_fence,us_buy_handoff=self._buy,tqqq_sell_handoff=self._sell)
        self._gateway,self._cash_gate=gateway,cash_gate
        self._cash_refresh=IsolatedBuyCashRefresh(cash_gate)
        self._sell_cash_refresh=IsolatedUSSellCashRefresh(cash_gate)
        self._custody_refresh=IsolatedCustodyRefresh(gateway,cash_gate=cash_gate)
        self.receipts=IsolatedUSReceiptRuntime(scope=self._scope,gateway=gateway,cash_gate=cash_gate,
            sell_outcomes=self._sell.outcomes,buy_outcomes=self._buy.outcomes,native_events=self._inbox.events)
        from .receipt_recovery_lanes import IsolatedReceiptRecoveryLanes
        self.receipt_recovery=IsolatedReceiptRecoveryLanes(self.receipts)

    @property
    def metadata(self):
        """Only existing isolated test schema; never creates tables itself."""
        return self._inbox.metadata

    def offer_quote(self, quote):
        return tuple(self._inbox.offer(i) for i in self._protection_gate.quote(quote,self._workset))

    def offer_bars(self, bars):
        # Already available concurrent minute results, never wait for a batch.
        if not isinstance(bars, (tuple,list)) or len(bars)>30:
            raise ValueError("bounded entry batch required")
        items=tuple(i for b,w in bars for i in self._gate.bar(b,w,self._workset))
        return self._inbox.offer_completed_entries(items)

    def _lane_gate(self,lane):
        return self._gate if lane is Lane.ENTRY else self._protection_gate

    def claim_next(self,lane,*,term):
        gate=self._lane_gate(lane)
        if not gate.window.allows(self._scope,lane,gate.clock()):
            return ClaimOutcome("SESSION_FENCED")
        claim=(self._inbox.claim_next_pb1_symbol(self._scope,term=term)
               if lane is Lane.PB1_PROTECTION else self._inbox.claim_next(self._scope,lane,term=term))
        if claim is None:return ClaimOutcome("EMPTY_OR_BUSY")
        if gate.prior_session_item(claim.item):
            retired=self._inbox.expire_prior_us_session(claim,gate)
            return ClaimOutcome("PRIOR_SESSION_EXPIRED" if retired else "STALE_CLAIM")
        if not self._valid_claim(claim):
            # Do not silently mark uncertain work as handled.
            self._inbox.finish(claim,retry=True)
            return ClaimOutcome("SESSION_OR_WORKSET_FENCED")
        return ClaimOutcome("CLAIMED",claim)

    def claim_urgent_hard_stop(self,quote,*,term,holdings,position,evidence,max_quote_age,native_price_field):
        """Isolated explicit priority, preserving all older unlinked advisory work."""
        from .decision_inputs import bind_quote
        try:
            items=bind_quote(quote,self._workset)
            if len(items)!=1 or items[0].lane is not Lane.PB1_PROTECTION or term!=self._writer_term:
                return ClaimOutcome("US_URGENT_SCOPE_FENCED")
            claim=self._inbox.claim_us_urgent_hard_stop(items[0],term=term,holdings=holdings,position=position,
                evidence=evidence,max_quote_age=max_quote_age,native_price_field=native_price_field,
                gate=self._protection_gate,native_fence=self._native_quote_fence,outcomes=self._sell.outcomes)
            if claim is None:return ClaimOutcome("US_URGENT_NOT_PROVEN_OR_BUSY")
            return ClaimOutcome("CLAIMED_URGENT_HARD_STOP",claim)
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,sa.exc.SQLAlchemyError):
            return ClaimOutcome("US_URGENT_EVIDENCE_UNPROVEN")

    def takeover_lane(self,lane,*,prior_term,new_term,isolated_owner_stopped):
        # Only the durable advisory owner rotates. The account order writer
        # remains independently fenced; no implicit clock-based takeover.
        gate=self._lane_gate(lane)
        if not gate.window.allows(self._scope,lane,gate.clock()):
            return False
        return self._inbox.takeover(self._scope,lane,prior_term=prior_term,new_term=new_term,
            isolated_owner_stopped=isolated_owner_stopped)

    def _valid_claim(self,claim):
        return (isinstance(claim,DurableDecisionClaim) and claim.scope==self._scope
                and self._lane_gate(claim.lane).allows_item(claim.item)
                and any(w.lane is claim.lane for w in route_event(claim.item.event,self._workset)))

    def _valid_reservation(self,claim,reservation):
        return self._valid_claim(claim) and reservation.get("writer_term")==self._writer_term

    def _expire_pb1_quote(self,claim,inputs):
        return retire_expired_pb1_quote(self,claim,holdings=inputs.get("holdings"),
            position=inputs.get("position"),evidence=inputs.get("evidence"),
            max_quote_age=inputs.get("max_quote_age"),native_price_field=inputs.get("native_price_field"),
            writer_term=inputs.get("writer_term"))

    def reserve_hard_stop(self,claim,**inputs):
        if not self._valid_reservation(claim,inputs) or "now" in inputs:
            return HandoffResult("US_RUNTIME_FENCED",inputs.get("attempt_id"))
        if self._expire_pb1_quote(claim,inputs):
            return HandoffResult(PB1_EXPIRED_QUOTE,inputs.get("attempt_id"))
        return self._sell.reserve_us_hard_stop(claim,now=self._gate.clock(),**inputs)

    def reserve_soft_stop(self,claim,**inputs):
        if not self._valid_reservation(claim,inputs) or "now" in inputs:
            return HandoffResult("US_RUNTIME_FENCED",inputs.get("attempt_id"))
        if self._expire_pb1_quote(claim,inputs):
            return HandoffResult(PB1_EXPIRED_QUOTE,inputs.get("attempt_id"))
        return self._sell.reserve_us_soft_stop(claim,now=self._gate.clock(),**inputs)

    def complete_pb1_hold(self,claim,*,holdings,position,evidence,risk_witness,runner_evidence,
                          max_quote_age,native_price_field,custody_snapshot_id=None):
        """Release a no-signal quote only after all native PB1 paths agree.

        Evaluating only hard stop is NOT enough: soft stop or the native
        runner may still require a SELL. A verified HOLD never changes
        confirmations, positions, orders, cash or reservations. The next
        exact price can be claimed without waiting for an unrelated Tick.
        """
        from collections.abc import Mapping
        from .us_hard_stop_protection import evaluate_us_hard_stop
        from .us_soft_stop_protection import evaluate_us_soft_stop
        from .us_runner_protection import evaluate_us_runner_protection
        if (not self._valid_claim(claim) or claim.lane is not Lane.PB1_PROTECTION
                or not self._native_quote_fence.current(claim.item.event)):
            return "US_RUNTIME_FENCED"
        now=self._gate.clock()
        if retire_expired_pb1_quote(self,claim,holdings=holdings,position=position,evidence=evidence,
                max_quote_age=max_quote_age,native_price_field=native_price_field,writer_term=self._writer_term):
            return PB1_EXPIRED_QUOTE
        try:
            native=dict(holdings=holdings,position=position,evidence=evidence,now=now,
                        max_quote_age=max_quote_age,native_price_field=native_price_field)
            hard=evaluate_us_hard_stop(claim.item,**native)
            if hard.sell_qty:return "US_HARD_STOP_REQUIRES_ORDER"
            if (not isinstance(risk_witness,Mapping) or risk_witness.get("verified_native_risk_row") is not True
                    or risk_witness.get("scope")!=self._scope or risk_witness.get("symbol")!=claim.item.event.symbol
                    or risk_witness.get("contract_sha")!=hard.contract_sha
                    or type(risk_witness.get("pilot_enabled")) is not bool):
                return "US_SOFT_STOP_EVIDENCE_UNPROVEN"
            soft=evaluate_us_soft_stop(claim.item,**native,risk_witness=risk_witness)
            if soft.sell_qty:return "US_SOFT_STOP_REQUIRES_ORDER"
            if (not isinstance(runner_evidence,Mapping) or runner_evidence.get("high_verified") is not True
                    or runner_evidence.get("trend_verified") is not True
                    or runner_evidence.get("trend_state") not in ("HEALTHY","WARNING","TRIM","EXIT")
                    or runner_evidence.get("partial_stage_status") not in ("NOT_TRIGGERED","DONE")
                    or runner_evidence.get("final_stage_status")!="NOT_TRIGGERED"):
                return "US_RUNNER_EVIDENCE_UNPROVEN"
            mark=getattr(claim.item.quote,native_price_field)
            runner=evaluate_us_runner_protection(claim.item,holdings=holdings,position=position,
                evidence=runner_evidence,native_mark=float(mark),native_price_field=native_price_field)
            if runner.get("action")=="SELL":return "US_RUNNER_REQUIRES_ORDER"
            allowed_reason=("PARTIAL_STAGE_ALREADY_ACTIVE_OR_UNVERIFIED",) if runner_evidence["partial_stage_status"]=="DONE" else ("V3_RUNNER_HOLD","ONE_SHARE_RUNNER")
            if runner.get("action")!="HOLD" or runner.get("reason") not in allowed_reason:
                return "US_RUNNER_HOLD_UNPROVEN"
            reason="US_NATIVE_PROTECTION_ONE_SHARE" if runner["reason"]=="ONE_SHARE_RUNNER" else "US_NATIVE_PROTECTION_HOLD"
            if not self._native_quote_fence.current(claim.item.event):return "US_RUNTIME_FENCED"
            from .us_pb1_hold_completion import complete_verified_hold
            return complete_verified_hold(self,claim,holdings=holdings,position=position,
                runner_evidence=runner_evidence,max_quote_age=max_quote_age,reason=reason,
                custody_snapshot_id=custody_snapshot_id)
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,sa.exc.SQLAlchemyError):
            return "US_PROTECTION_HOLD_UNPROVEN"

    def configure_standard_tp1_fixture(self,authority):
        """Explicit isolated validation mode; default remains without TP1 route authority."""
        from .us_standard_tp1_native_fixture import USStandardTP1FixtureRoute
        if (type(authority) is not USStandardTP1FixtureRoute or authority.runtime is not self
                or self._gateway._us_standard_tp1_fixture not in (None,authority)):
            return False
        self._gateway._us_standard_tp1_fixture=authority
        return True

    def reserve_native_standard_tp1(self,claim,*,holdings,position,evidence,risk_witness,runner_evidence,prior,
                attempt_id,writer_term,custody_snapshot_id,verified_fresh_custody):
        """Dedicated isolated typed first TP1 stage; no user-selectable live policy."""
        from .us_standard_tp1_native_fixture import USStandardTP1FixtureRoute
        authority=self._gateway._us_standard_tp1_fixture
        blocked=lambda status:USStandardTP1Outcome(status,attempt_id)
        if (type(authority) is not USStandardTP1FixtureRoute or authority.runtime is not self
                or not self._valid_claim(claim) or claim.lane is not Lane.PB1_PROTECTION
                or writer_term!=self._writer_term or not self._native_quote_fence.current(claim.item.event)):
            return blocked("US_STANDARD_TP1_FIXTURE_UNPROVEN")
        try:
            proof=authority.prepare(claim,holdings=holdings,position=position,evidence=evidence,
                risk_witness=risk_witness,runner_evidence=runner_evidence,prior=prior,attempt_id=attempt_id,
                writer_term=writer_term,custody_snapshot_id=custody_snapshot_id,verified_fresh_custody=verified_fresh_custody)
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,sa.exc.SQLAlchemyError):
            return blocked("US_STANDARD_TP1_TARGET_UNPROVEN")
        result=self._sell.reserve_then_complete(claim,identity=proof.identity,attempt_id=attempt_id,
            client_order_key=proof.client_key,qty=proof.qty,writer_term=writer_term,
            custody_snapshot_id=custody_snapshot_id,verified_fresh_custody=verified_fresh_custody,
            _us_standard_tp1_proof=proof)
        return USStandardTP1Outcome(result.status,attempt_id,proof.identity,proof.qty)

    def reserve_native_standard_tp1_second(self,claim,*,holdings,position,evidence,risk_witness,runner_evidence,prior,
                attempt_id,writer_term,custody_snapshot_id,verified_fresh_custody):
        """Explicit isolated ordinal2 only; no generic retry or live policy."""
        from .us_standard_tp1_native_fixture import USStandardTP1FixtureRoute
        from .us_standard_tp1_second_fixture import USStandardTP1SecondFixture
        authority=self._gateway._us_standard_tp1_fixture
        blocked=lambda status:USStandardTP1Outcome(status,attempt_id)
        if (type(authority) is not USStandardTP1FixtureRoute or authority.runtime is not self
                or type(authority.second) is not USStandardTP1SecondFixture or authority.second.parent is not authority
                or not self._valid_claim(claim) or claim.lane is not Lane.PB1_PROTECTION
                or writer_term!=self._writer_term or not self._native_quote_fence.current(claim.item.event)):
            return blocked("US_STANDARD_TP1_SECOND_FIXTURE_UNPROVEN")
        try:
            proof=authority.second.prepare(claim,holdings=holdings,position=position,evidence=evidence,
                risk_witness=risk_witness,runner_evidence=runner_evidence,prior=prior,attempt_id=attempt_id,
                writer_term=writer_term,custody_snapshot_id=custody_snapshot_id,verified_fresh_custody=verified_fresh_custody)
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,sa.exc.SQLAlchemyError):
            return blocked("US_STANDARD_TP1_SECOND_TARGET_UNPROVEN")
        result=self._sell.reserve_then_complete(claim,identity=proof.identity,attempt_id=attempt_id,
            client_order_key=proof.client_key,qty=proof.qty,writer_term=writer_term,custody_snapshot_id=custody_snapshot_id,
            verified_fresh_custody=verified_fresh_custody,_us_standard_tp1_proof=proof)
        return USStandardTP1Outcome(result.status,attempt_id,proof.identity,proof.qty)

    def reserve_native_standard_tp1_third(self,claim,*,holdings,position,evidence,risk_witness,runner_evidence,prior,
                attempt_id,writer_term,custody_snapshot_id,verified_fresh_custody):
        """Explicit isolated ordinal3 only; no generic retry or live policy."""
        from .us_standard_tp1_native_fixture import USStandardTP1FixtureRoute
        from .us_standard_tp1_third_fixture import USStandardTP1ThirdFixture
        authority=self._gateway._us_standard_tp1_fixture
        blocked=lambda status:USStandardTP1Outcome(status,attempt_id)
        if (type(authority) is not USStandardTP1FixtureRoute or authority.runtime is not self
                or type(authority.third) is not USStandardTP1ThirdFixture or authority.third.parent is not authority
                or not self._valid_claim(claim) or claim.lane is not Lane.PB1_PROTECTION
                or writer_term!=self._writer_term or not self._native_quote_fence.current(claim.item.event)):
            return blocked("US_STANDARD_TP1_THIRD_FIXTURE_UNPROVEN")
        try:
            proof=authority.third.prepare(claim,holdings=holdings,position=position,evidence=evidence,
                risk_witness=risk_witness,runner_evidence=runner_evidence,prior=prior,attempt_id=attempt_id,
                writer_term=writer_term,custody_snapshot_id=custody_snapshot_id,verified_fresh_custody=verified_fresh_custody)
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,sa.exc.SQLAlchemyError):
            return blocked("US_STANDARD_TP1_THIRD_TARGET_UNPROVEN")
        result=self._sell.reserve_then_complete(claim,identity=proof.identity,attempt_id=attempt_id,
            client_order_key=proof.client_key,qty=proof.qty,writer_term=writer_term,custody_snapshot_id=custody_snapshot_id,
            verified_fresh_custody=verified_fresh_custody,_us_standard_tp1_proof=proof)
        return USStandardTP1Outcome(result.status,attempt_id,proof.identity,proof.qty)

    def reserve_native_runner(self,claim,*,holdings,position,evidence,max_quote_age,native_price_field,
                          daily=None,attempt_id,writer_term,custody_snapshot_id,verified_fresh_custody):
        """Scoped native V3 Runner -> exact stage reader -> atomic gateway.

        The stage and requested quantity are never caller supplied. Original
        lifecycle proof is rechecked under the same account lock at reservation
        and at both pre-I/O checks. This route is fixture transport only.
        """
        from .us_runner_native_proposal import propose_us_runner,runner_client_key
        from .us_runner_stage_ledger import read_runner_stages
        from .us_hard_stop_protection import evaluate_us_hard_stop
        out=lambda reason:USRunnerOutcome(reason,attempt_id)
        if (not self._valid_claim(claim) or claim.lane is not Lane.PB1_PROTECTION
                or writer_term!=self._writer_term or not self._native_quote_fence.current(claim.item.event)):
            return out("US_RUNTIME_FENCED")
        if retire_expired_pb1_quote(self,claim,holdings=holdings,position=position,evidence=evidence,
                max_quote_age=max_quote_age,native_price_field=native_price_field,writer_term=writer_term):
            return out(PB1_EXPIRED_QUOTE)
        try:
            now=self._gate.clock()
            hard=evaluate_us_hard_stop(claim.item,holdings=holdings,position=position,evidence=evidence,
                now=now,max_quote_age=max_quote_age,native_price_field=native_price_field)
            if hard.sell_qty:return out("US_RUNNER_HARD_STOP_PRECEDENCE")
            soft=.03 if position.get("_verified_pb1_stop_revision") is not None else position["entry_exit_contract"]["management"]["swing"]["soft_stop"]
            if hard.pnl_pct<=-soft:return out("US_RUNNER_SOFT_STOP_PRECEDENCE")
            with self._inbox.engine.connect() as db:
                stage=read_runner_stages(db,self._gateway,scope=self._scope,symbol=claim.item.event.symbol,
                    cycle=position["position_cycle_id"],native_lifecycle=position["position_lifecycle_id"],
                    portfolio_epoch=position["portfolio_epoch_id"],contract_sha=hard.contract_sha,
                    outcomes=self._sell.outcomes,events=self._inbox.events)
            proposed=propose_us_runner(claim.item,holdings=holdings,position=position,evidence=evidence,
                stage=stage,now=self._gate.clock(),max_quote_age=max_quote_age,native_price_field=native_price_field,daily=daily)
            p=proposed.proof
            if p is None:return out(proposed.status)
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,sa.exc.SQLAlchemyError):
            return out("US_RUNNER_EVIDENCE_UNPROVEN")
        result=self._sell.reserve_then_complete(claim,identity=p.identity,attempt_id=attempt_id,
            client_order_key=runner_client_key(p.identity),qty=p.qty,writer_term=writer_term,
            custody_snapshot_id=custody_snapshot_id,verified_fresh_custody=verified_fresh_custody,
            _us_runner_proof=p)
        return USRunnerOutcome(result.status,attempt_id,p.identity,p.qty)

    def refresh_unarmed_runner(self,claim,**inputs):
        """Re-evaluate an expired *unarmed* Runner from a new native claim."""
        from .us_runner_quote_refresh import refresh_unarmed_runner
        return refresh_unarmed_runner(self,claim,**inputs)

    def reserve_tqqq_tp(self,claim,*,native,verified_quote_owner,max_quote_age,**reservation):
        from trader.execution_state import SemanticActionIdentity
        from .tqqq_protection import evaluate_tqqq_protection
        out=lambda reason:HandoffResult(reason,reservation.get("attempt_id"))
        if isinstance(claim,DurableDecisionClaim) and claim.item.event.source_id=="US_WS_COLLECTOR":return out("TQQQ_NATIVE_STAGE_ROUTE_REQUIRED")
        if (not self._valid_reservation(claim,reservation) or claim.lane is not Lane.INFINITE_PROTECTION
                or not isinstance(native,dict) or "scope" in native or "qty" in reservation
                or verified_quote_owner is not True or not isinstance(max_quote_age,timedelta)
                or max_quote_age<=timedelta(0)):
            return out("US_RUNTIME_FENCED")
        now=self._gate.clock();event=claim.item.event
        if not (timedelta(0)<=now-event.source_at<=max_quote_age
                and timedelta(0)<=now-event.observed_at<=max_quote_age):
            return out("TQQQ_QUOTE_UNPROVEN")
        try:
            decision=evaluate_tqqq_protection(claim.item,scope=self._scope,**native)
            if decision.advisory_sell_qty<=0:return out("TQQQ_PROTECTION_NOT_TRIGGERED")
            identity=reservation.get("identity")
            if (not decision.native_reason.startswith("TAKE_PROFIT_")
                    or not isinstance(identity,SemanticActionIdentity)
                    or identity.action!="TAKE_PROFIT_TQQQ_INFINITE"
                    or identity.action_instance is not None
                    or identity.lifecycle_id!=native["state"].cycle_id):
                return out("TQQQ_ACTION_MISMATCH")
        except (ValueError,TypeError,AttributeError,KeyError,ArithmeticError):
            return out("TQQQ_EVIDENCE_UNPROVEN")
        return self._sell.reserve_then_complete(claim,qty=decision.advisory_sell_qty,
            _native_quote_deadline=min(event.source_at,event.observed_at)+max_quote_age,**reservation)

    def reserve_tqqq_native_tp(self,claim,*,native,holdings,verified_quote_owner,max_quote_age,attempt_id,writer_term,
                               custody_snapshot_id,verified_fresh_custody,buy_witness=None,max_cash_age=None):
        from trader.execution_state import SemanticActionIdentity
        from trader.us.infinite.models import InfiniteState,PositionSnapshot,Status
        from .tqqq_protection import evaluate_tqqq_protection
        from .tqqq_exit_ledger import TQQQExitProof,first_exit,verified_post_tp1_holding,zero_stage_cancellation,partial_final_exit,ACTION,INITIAL_STAGES
        from .holding_ownership import HoldingProof
        from .decision_payload import encode
        from dataclasses import replace
        from hashlib import sha256
        out=lambda reason:TQQQExitOutcome(reason,attempt_id)
        if (not self._valid_claim(claim) or claim.lane is not Lane.INFINITE_PROTECTION or claim.item.event.source_id!="US_WS_COLLECTOR"
            or writer_term!=self._writer_term or verified_quote_owner is not True or verified_fresh_custody is not True
            or not isinstance(native,dict) or "scope" in native or not isinstance(max_quote_age,timedelta) or max_quote_age<=timedelta(0)
            or not isinstance(holdings,HoldingProof) or holdings.scope!=self._scope or not holdings.account_proven
            or any(s in ("*","TQQQ") for s,_ in holdings.blocked)):return out("TQQQ_NATIVE_EXIT_PROOF_UNPROVEN")
        try:
            state=native["state"];position=native["position"];event=claim.item.event;now=self._gate.clock()
            if not isinstance(state,InfiniteState) or not state.cycle_id or not isinstance(position,PositionSnapshot):
                return out("TQQQ_NATIVE_EXIT_PROOF_UNPROVEN")
            owned=[h for h in holdings.proven if h.symbol=="TQQQ"]
            if len(owned)!=1 or (owned[0].owner,owned[0].cycle_id,owned[0].quantity,owned[0].orderable)!=("TQQQ_INFINITE",state.cycle_id,position.qty,position.orderable_qty):
                return out("TQQQ_NATIVE_EXIT_CUSTODY_UNPROVEN")
            if not (timedelta(0)<=now-event.source_at<=max_quote_age and timedelta(0)<=now-event.observed_at<=max_quote_age):
                # A genuinely expired native observation can block this
                # dedicated lane after a long pause. It is not a HOLD and
                # cannot retire any linked or uncertain order.
                from .tqqq_quote_expiry import retire_expired_tqqq_protection_claim
                if retire_expired_tqqq_protection_claim(self,claim,native=native,state=state,position=position,
                        custody_snapshot_id=custody_snapshot_id,max_quote_age=max_quote_age,writer_term=writer_term):
                    return out("TQQQ_NATIVE_QUOTE_EXPIRED_NOT_EVALUATED")
                return out("TQQQ_NATIVE_EXIT_PROOF_UNPROVEN")
            expanded=None;retry=None;partial=None;predecision=None
            with self._inbox.engine.connect() as db:
                prior=first_exit(db,self._gateway,scope=self._scope,cycle=state.cycle_id,outcomes=self._sell.outcomes,events=self._inbox.events)
                if prior.status=="TQQQ_FIRST_EXIT_VERIFIED":
                    # No historic terminal-stage query for a no-signal event.
                    candidate_state=replace(state,status=Status.ACTIVE,metadata={**state.metadata,
                        "profit_stage":prior.stage+"_FILLED","pending_profit_stage":None,"tp1_sold_qty":prior.qty})
                    predecision=evaluate_tqqq_protection(claim.item,scope=self._scope,**(native|{"state":candidate_state}))
                    if predecision.advisory_sell_qty>0:
                        partial=partial_final_exit(db,self._gateway,scope=self._scope,cycle=state.cycle_id,group="TP2",
                            outcomes=self._sell.outcomes,events=self._inbox.events)
                elif prior.status!="TQQQ_FIRST_EXIT_ABSENT":
                    partial=partial_final_exit(db,self._gateway,scope=self._scope,cycle=state.cycle_id,group="CAPITAL_RECOVERY",
                        outcomes=self._sell.outcomes,events=self._inbox.events)
                if prior.status not in ("TQQQ_FIRST_EXIT_VERIFIED","TQQQ_FIRST_EXIT_ABSENT") and (
                        partial is None or partial.status!="TQQQ_FINAL_PARTIAL_CANCEL_VERIFIED"):
                    candidates=[zero_stage_cancellation(db,self._gateway,scope=self._scope,cycle=state.cycle_id,group=g,
                        outcomes=self._sell.outcomes,events=self._inbox.events) for g in ("TP1","CAPITAL_RECOVERY")]
                    matches=[r for r in candidates if r.status=="TQQQ_ZERO_STAGE_CANCEL_VERIFIED"]
                    if len(matches)==1:retry=matches[0]
            if partial is not None and partial.status=="TQQQ_FINAL_PARTIAL_CANCEL_VERIFIED":
                from .tqqq_partial_final_policy import propose_partial_final
                candidate=propose_partial_final(claim.item,scope=self._scope,native=native,partial=partial,
                    first=prior if partial.stage=="TP2" else None,now=now,max_quote_age=max_quote_age)
                if candidate is None:return out("TQQQ_FINAL_PARTIAL_REVALIDATION_REQUIRED")
                identity=SemanticActionIdentity("practice",sha256(self._scope.account.encode()).hexdigest(),"US",self._scope.epoch,
                    "TQQQ_INFINITE",state.cycle_id,ACTION,self._scope.trading_date,action_instance=candidate.group)
                client=f"TQQQ_INF_V3:{state.cycle_id}:{self._scope.trading_date.isoformat()}:{candidate.group}:P:"+sha256(candidate.parent_attempt.encode()).hexdigest()[:16]
                proof=TQQQExitProof(self._scope,identity,candidate.group,candidate.group,candidate.qty,position.qty,position.orderable_qty,
                    claim.identity,encode(claim.item)[1],prior.digest if candidate.group=="TP2" else None,
                    partial.post_tp1_state_digest,partial_parent=candidate.parent_attempt,partial_digest=candidate.parent_digest)
                result=self._sell.reserve_then_complete(claim,identity=identity,attempt_id=attempt_id,client_order_key=client,
                    qty=proof.qty,writer_term=writer_term,custody_snapshot_id=custody_snapshot_id,verified_fresh_custody=verified_fresh_custody,
                    _tqqq_exit_proof=proof,_native_quote_deadline=min(event.source_at,event.observed_at)+max_quote_age)
                return TQQQExitOutcome(result.status,attempt_id,identity,proof.qty)
            if prior.status=="TQQQ_FIRST_EXIT_VERIFIED":
                state=replace(state,status=Status.ACTIVE,metadata={**state.metadata,"profit_stage":prior.stage+"_FILLED",
                    "pending_profit_stage":None,"tp1_sold_qty":prior.qty})
            elif prior.status=="TQQQ_FIRST_EXIT_ABSENT":
                if str(state.metadata.get("profit_stage") or "NONE").upper() not in ("NONE","TP1_PENDING") or state.metadata.get("pending_profit_stage"):
                    return out("TQQQ_NATIVE_PRIOR_STAGE_REQUIRED")
            elif retry is not None:
                state=replace(state,status=Status.ACTIVE,metadata={**state.metadata,"profit_stage":"NONE","pending_profit_stage":None})
            else:return out(prior.status)
            d=predecision if predecision is not None else evaluate_tqqq_protection(claim.item,scope=self._scope,**(native|{"state":state}))
            if d.advisory_sell_qty<=0:
                # Protection-only retains the existing #774 proof. During
                # dedicated BUY hours a separate exact native BUY witness is
                # mandatory to retire a no-action quote on the shared lane.
                from .tqqq_hold_completion import complete_protection_only_hold
                if complete_protection_only_hold(self,claim,native=native,state=state,position=position,
                        prior=prior,decision=d,custody_snapshot_id=custody_snapshot_id,
                        max_quote_age=max_quote_age,writer_term=writer_term,retry=retry,
                        buy_witness=buy_witness,max_cash_age=max_cash_age,holdings=holdings):
                    return out("TQQQ_NATIVE_JOINT_HOLD_RECORDED" if buy_witness is not None else "TQQQ_NATIVE_PROTECTION_HOLD_RECORDED")
                return out("TQQQ_PROTECTION_NOT_TRIGGERED")
            stage=d.native_reason.removeprefix("TAKE_PROFIT_");group="TP1" if stage.startswith("TP1") else stage
            if (stage not in INITIAL_STAGES|{"TP2"} or (group=="TP2")!=(prior.status=="TQQQ_FIRST_EXIT_VERIFIED")):
                return out("TQQQ_NATIVE_STAGE_MISMATCH")
            # Expanded original BUY evidence is required only for a candidate
            # exit, not for every no-signal price event.
            if group=="TP2" and prior.residual!=position.qty:
                with self._inbox.engine.connect() as db:
                    expanded=verified_post_tp1_holding(db,self._gateway,scope=self._scope,cycle=state.cycle_id,prior=prior,holding=position.qty)
                if expanded is None:return out("TQQQ_NATIVE_STAGE_CUSTODY_MISMATCH")
            if group=="TP2":
                with self._inbox.engine.connect() as db:
                    zr=zero_stage_cancellation(db,self._gateway,scope=self._scope,cycle=state.cycle_id,group="TP2",outcomes=self._sell.outcomes,events=self._inbox.events)
                if zr.status=="TQQQ_ZERO_STAGE_CANCEL_VERIFIED":retry=zr
            if retry is not None and (retry.group!=group or retry.requested!=d.advisory_sell_qty or retry.holding!=position.qty
                or retry.observed_at>=event.observed_at):return out("TQQQ_ZERO_STAGE_RETRY_REVALIDATION_REQUIRED")
            identity=SemanticActionIdentity("practice",sha256(self._scope.account.encode()).hexdigest(),"US",self._scope.epoch,
                "TQQQ_INFINITE",state.cycle_id,ACTION,self._scope.trading_date,action_instance=group)
            client=f"TQQQ_INF_V3:{state.cycle_id}:{self._scope.trading_date.isoformat()}:{stage}"
            if retry is not None:client+=":R:"+sha256(retry.attempt_id.encode()).hexdigest()[:16]
            proof=TQQQExitProof(self._scope,identity,stage,group,d.advisory_sell_qty,position.qty,position.orderable_qty,claim.identity,encode(claim.item)[1],
                prior.digest,expanded,None if retry is None else retry.attempt_id,None if retry is None else retry.digest)
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):return out("TQQQ_NATIVE_EXIT_PROOF_UNPROVEN")
        result=self._sell.reserve_then_complete(claim,identity=identity,attempt_id=attempt_id,client_order_key=client,qty=proof.qty,writer_term=writer_term,
            custody_snapshot_id=custody_snapshot_id,verified_fresh_custody=verified_fresh_custody,_tqqq_exit_proof=proof,
            _native_quote_deadline=min(event.source_at,event.observed_at)+max_quote_age)
        return TQQQExitOutcome(result.status,attempt_id,identity,proof.qty)

    def reserve_tqqq_buy(self,claim,*,attempt_id,writer_term,witness,holdings,fee_buffer,max_quote_age,max_cash_age,
                         native_price_field,verified_quote_owner,new_cycle_id=None):
        from .tqqq_native_buy import propose_tqqq_native_buy
        from decimal import Decimal
        out=lambda reason:HandoffResult(reason,attempt_id)
        if (not self._valid_claim(claim) or claim.lane is not Lane.INFINITE_PROTECTION or writer_term!=self._writer_term
                or not self._gate.allows_buy(self._scope,infinite=True)):
            return out("TQQQ_NATIVE_BUY_RUNTIME_FENCED")
        from trader.us.infinite.models import Status,InfiniteState
        from .tqqq_native_buy import TQQQBuyWitness,TQQQCompletedCycleWitness,witness_digest
        from .tqqq_cycle_close import verified_completed_cycle
        completed=None
        if isinstance(witness,TQQQBuyWitness) and isinstance(witness.state,InfiniteState) and witness.state.status is Status.COMPLETE:
            from hashlib import sha256
            try:
                if witness.scope!=self._scope or witness_digest(witness)!=witness.native_source_digest:return out("TQQQ_NATIVE_BUY_EVIDENCE_UNPROVEN")
            except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):return out("TQQQ_NATIVE_BUY_EVIDENCE_UNPROVEN")
            if witness.state.last_exit_date==self._scope.trading_date:return out("TQQQ_NATIVE_BLOCK")
            key=dict(market="US",account=sha256(self._scope.account.encode()).hexdigest())
            with self._inbox.engine.begin() as db:
                writer=self._gateway._locked(db,self._gateway.writer,key,"term")
                if writer is None or writer["term"]!=writer_term or writer["epoch"]!=self._scope.epoch:return out("WRITER_NOT_CURRENT")
                digest=verified_completed_cycle(db,self._cash_gate,scope=self._scope,cycle=witness.state.cycle_id,exit_day=witness.state.last_exit_date,
                    cash_snapshot_id=witness.cash_snapshot_id,custody_snapshot_id=witness.custody_snapshot_id,outcomes=self._sell.outcomes,events=self._inbox.events)
            if digest is None:return out("TQQQ_COMPLETED_CYCLE_PROOF_REQUIRED")
            completed=TQQQCompletedCycleWitness(self._scope,witness.state.cycle_id,witness.state.last_exit_date,digest)
        proposal=propose_tqqq_native_buy(claim.item,scope=self._scope,now=self._gate.clock(),holdings=holdings,
            witness=witness,fee_buffer=fee_buffer,max_quote_age=max_quote_age,max_cash_age=max_cash_age,
            native_price_field=native_price_field,verified_quote_owner=verified_quote_owner,new_cycle_id=new_cycle_id,completed_cycle=completed)
        p=proposal.proof
        if p is None:return out(proposal.status)
        from .tqqq_cycle_settlement import ready_tqqq_predecessor
        from dataclasses import replace
        table=self._cash_gate.tqqq_cycle_state
        key=dict(market="US",account=p.identity.account_id,epoch=self._scope.epoch,cycle=p.identity.lifecycle_id)
        with self._inbox.engine.begin() as db:
            writer=self._gateway._locked(db,self._gateway.writer,{k:key[k] for k in ("market","account")},"term")
            if writer is None or writer["term"]!=writer_term or writer["epoch"]!=self._scope.epoch:return out("WRITER_NOT_CURRENT")
            if db.execute(sa.select(table.c.attempt_id).where(self._gateway._where(table,key))).first():
                prior=ready_tqqq_predecessor(db,self._cash_gate,proof_data=p.payload()["data"],stage_tables=(self._sell.outcomes,self._inbox.events))
                if prior is None:return out("TQQQ_PREVIOUS_NATIVE_BUY_SETTLEMENT_REQUIRED")
                p=replace(p,prior_state_digest=prior)
        client=f"TQQQ_INF_V3:{p.identity.lifecycle_id}:{self._scope.trading_date.isoformat()}:BUY"
        return self._buy.reserve_then_complete(claim,identity=p.identity,attempt_id=attempt_id,client_order_key=client,qty=p.qty,
            limit_price=Decimal(p.price_micros)/1_000_000,fee_buffer=fee_buffer,currency="USD",writer_term=writer_term,
            cash_snapshot_id=p.cash_snapshot_id,custody_snapshot_id=p.custody_snapshot_id,
            verified_fresh_cash=True,verified_entry_authorized=True,_native_evidence=p.payload()["digest"],_tqqq_buy=p,
            _tqqq_close_tables=(self._sell.outcomes,self._inbox.events))

    def reserve_verified_entry(self,claim,**inputs):
        if not self._valid_reservation(claim,inputs) or "now" in inputs:
            return HandoffResult("US_RUNTIME_FENCED",inputs.get("attempt_id"))
        return self._buy.reserve_us_verified_policy(claim,now=self._gate.clock(),**inputs)

    def _linked(self,table,inputs):
        from trader.execution_state import SemanticActionIdentity
        ident=inputs.get("identity")
        if (not isinstance(ident,SemanticActionIdentity) or inputs.get("writer_term")!=self._writer_term
                or "scope" in inputs or ident.market!="US" or ident.trade_date!=self._scope.trading_date
                or ident.trading_epoch_id!=self._scope.epoch):
            return False
        with self._inbox.engine.connect() as c:
            return c.execute(sa.select(table.c.identity).where(
                table.c.attempt_id==inputs.get("attempt_id"),table.c.action_key==ident.action_key)).first() is not None

    def arm_sell(self,**inputs):
        if not self._linked(self._sell.outcomes,inputs):return None
        return self._sell_fence.arm(scope=self._scope,**inputs)

    def arm_buy(self,**inputs):
        if not self._linked(self._buy.outcomes,inputs):return None
        # The final risk snapshot age must use this session's clock.
        if "risk_now" in inputs:return None
        return self._buy_fence.arm(scope=self._scope,risk_now=self._gate.clock(),**inputs)

    def dispatch_sell_fake(self,permit,transport,**proof):
        return self._sell_fence.dispatch_fake(permit,transport,**proof)

    def dispatch_buy_fake(self,permit,transport,**proof):
        if "risk_now" in proof:return "US_RUNTIME_FENCED"
        return self._buy_fence.dispatch_fake(permit,transport,risk_now=self._gate.clock(),**proof)

    def refresh_buy_cash(self, *, identity, symbol, attempt_id, client_key, proof, cancellation=None):
        # Original order and durable possible-send link survive session close.
        # Cash may be released only by native terminal economics, not a
        # theoretical credit or the order execution cutoff.
        self.receipts._linked(side="BUY",identity=identity,symbol=symbol,
                              attempt_id=attempt_id,client_key=client_key)
        if not isinstance(proof,TerminalBuyCashProof) or proof.writer_term!=self._writer_term:
            return "US_RUNTIME_CASH_PROOF_FENCED"
        return self._cash_refresh.refresh(identity=identity,symbol=symbol,attempt_id=attempt_id,
                                          proof=proof,cancellation=cancellation)

    def refresh_tqqq_custody(self,*,witness,writer_term):
        from .tqqq_custody_activation import TQQQBalanceWitness
        if not isinstance(witness,TQQQBalanceWitness) or witness.scope!=self._scope or writer_term!=self._writer_term:
            return "TQQQ_ORIGINAL_BALANCE_UNPROVEN"
        return self._custody_refresh.refresh(scope=self._scope,symbol="TQQQ",writer_term=writer_term,expected_revision=witness.expected_revision,
            previous_snapshot_id=witness.previous_snapshot_id,new_snapshot_id=witness.new_snapshot_id,broker_holding=witness.holding,
            broker_orderable=witness.orderable,verified_fresh_custody=True,_tqqq_witness=witness,_tqqq_stage_tables=(self._sell.outcomes,self._inbox.events))

    def refresh_custody(self, *, symbol, expected_revision, previous_snapshot_id,
                        new_snapshot_id, broker_holding, broker_orderable, verified_fresh_custody):
        # No current roster/entry window check: a native fill can arrive late.
        # The isolated kernel refuses pending or contradictory receipts,
        # mismatched quantities, unproven revisions and stale account writers.
        return self._custody_refresh.refresh(scope=self._scope,symbol=symbol,writer_term=self._writer_term,
            expected_revision=expected_revision,previous_snapshot_id=previous_snapshot_id,
            new_snapshot_id=new_snapshot_id,broker_holding=broker_holding,
            broker_orderable=broker_orderable,verified_fresh_custody=verified_fresh_custody)

    def poll_balance_source(self, *, read_balance):
        """Independent isolated source read; never reserve or dispatch from this result alone."""
        from .balance_poll import IsolatedBalancePoll
        return IsolatedBalancePoll(self._gateway,self._gate.clock).poll(
            scope=self._scope,writer_term=self._writer_term,read_balance=read_balance)

    def refresh_pb1_balance_source(self, *, read_balance):
        """Independent single account read to revision-fenced ordinary custody."""
        from .balance_poll import refresh_pb1_custody_from_account
        return refresh_pb1_custody_from_account(gateway=self._gateway,custody_refresh=self._custody_refresh,
            workset=self._workset,writer_term=self._writer_term,clock=self._gate.clock,read_balance=read_balance)

    def retire_balance_no_send(self,*,identity,symbol,attempt_id,client_key):
        """Exact isolated no-transport recovery, separate from new decisions."""
        from .local_no_send import IsolatedLocalNoSend
        return IsolatedLocalNoSend(self._gateway).retire_balance_denial(scope=self._scope,
            identity=identity,symbol=symbol,attempt_id=attempt_id,client_key=client_key,writer_term=self._writer_term)

    def review_attempt_activity(self, *, attempt_ids):
        """Independent reporting path; never called from decision or dispatch."""
        from .order_activity_review import inspect_attempt_activity
        return inspect_attempt_activity(self._gateway, self._cash_gate,
            scope=self._scope, attempt_ids=attempt_ids)

    def review_close(self, *, expected_holdings, day_exit_symbols, broker_snapshot, original_orders):
        # The official regular/early close is distinct from the AM boundary
        # or an owner cap. No caller-selected shorter deadline or review clock.
        return inspect_final_order_close(self._gateway,scope=self._scope,
            expected_holdings=expected_holdings,day_exit_symbols=day_exit_symbols,
            buy_gate=self._cash_gate,broker_snapshot=broker_snapshot,original_orders=original_orders,
            close_cutoff=self._protection_gate.window.market_close,reviewed_at=self._gate.clock())

    def recover_tqqq_sell_cancel(self,*,identity,attempt_id,client_key,proof):
        # Original cancellation is terminal only after exact existing SELL
        # attempt/ACK/fill linkage. No cancellation or new send is performed.
        from .cancel_recovery import IsolatedCancelRecovery,TerminalCancellationEvidence
        from trader.settlement.core import SettlementConflict
        from trader.execution_state import SemanticActionIdentity
        if not isinstance(proof,TerminalCancellationEvidence) or not isinstance(identity,SemanticActionIdentity) or identity.strategy_owner!="TQQQ_INFINITE" or identity.action_instance is None:
            return "TQQQ_NATIVE_CANCEL_PROOF_UNVERIFIED"
        try:self.receipts._linked(side="SELL",identity=identity,symbol="TQQQ",attempt_id=attempt_id,client_key=client_key)
        except SettlementConflict:return "TQQQ_NATIVE_CANCEL_PROOF_UNVERIFIED"
        return IsolatedCancelRecovery(self._gateway,tqqq_stage_tables=(self._sell.outcomes,self._inbox.events)).apply(identity=identity,symbol="TQQQ",attempt_id=attempt_id,proof=proof)

    def complete_tqqq_cycle(self,*,cycle,proof,revalidation=None):
        from .tqqq_cycle_close import complete_cycle
        return complete_cycle(self._cash_gate,scope=self._scope,writer_term=self._writer_term,
            now=self._gate.clock,cycle=cycle,proof=proof,outcomes=self._sell.outcomes,events=self._inbox.events,revalidation=revalidation)

    def refresh_sell_cash(self, proof):
        return self._sell_cash_refresh.refresh(scope=self._scope,writer_term=self._writer_term,
            now=self._gate.clock,proof=proof)
