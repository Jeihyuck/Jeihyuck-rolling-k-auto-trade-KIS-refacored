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


class IsolatedUSSessionRuntime:
    def __init__(self, *, gateway, cash_gate, window, workset, clock, writer_term):
        if (not isinstance(gateway, IsolatedReservationGateway)
                or not isinstance(cash_gate, IsolatedBuyCashGate) or cash_gate.g is not gateway
                or not isinstance(window, USSessionWindow) or not isinstance(workset, DecisionWorkset)
                or window.scope != workset.scope or type(writer_term) is not int or writer_term<1):
            raise ValueError("one isolated US account/session and writer term required")
        self._scope, self._workset, self._writer_term = window.scope, workset, writer_term
        self._gate=IsolatedUSSessionGate(window,clock)
        self._native_quote_fence=NativeQuoteGenerationFence(self._scope)
        self._inbox=IsolatedDurableDecisionInbox(gateway.engine)
        self._sell=IsolatedDecisionReservationHandoff(self._inbox,gateway,us_session_gate=self._gate,native_quote_fence=self._native_quote_fence)
        self._buy=IsolatedBuyDecisionHandoff(self._inbox,cash_gate,us_session_gate=self._gate,native_quote_fence=self._native_quote_fence)
        self._sell_fence=IsolatedPreIOFence(gateway,us_session_gate=self._gate,native_quote_fence=self._native_quote_fence,
            native_outcomes=self._sell.outcomes,native_events=self._inbox.events)
        self._buy_fence=IsolatedBuyPreIOFence(cash_gate,us_session_gate=self._gate,native_quote_fence=self._native_quote_fence,us_buy_handoff=self._buy)
        self._gateway,self._cash_gate=gateway,cash_gate
        self._cash_refresh=IsolatedBuyCashRefresh(cash_gate)
        self._sell_cash_refresh=IsolatedUSSellCashRefresh(cash_gate)
        self._custody_refresh=IsolatedCustodyRefresh(gateway,cash_gate=cash_gate)
        self.receipts=IsolatedUSReceiptRuntime(scope=self._scope,gateway=gateway,cash_gate=cash_gate,
            sell_outcomes=self._sell.outcomes,buy_outcomes=self._buy.outcomes)

    @property
    def metadata(self):
        """Only existing isolated test schema; never creates tables itself."""
        return self._inbox.metadata

    def offer_quote(self, quote):
        return tuple(self._inbox.offer(i) for i in self._gate.quote(quote,self._workset))

    def offer_bars(self, bars):
        # Already available concurrent minute results, never wait for a batch.
        if not isinstance(bars, (tuple,list)) or len(bars)>30:
            raise ValueError("bounded entry batch required")
        items=tuple(i for b,w in bars for i in self._gate.bar(b,w,self._workset))
        return self._inbox.offer_completed_entries(items)

    def claim_next(self,lane,*,term):
        if not self._gate.window.allows(self._scope,lane,self._gate.clock()):
            return ClaimOutcome("SESSION_FENCED")
        claim=(self._inbox.claim_next_pb1_symbol(self._scope,term=term)
               if lane is Lane.PB1_PROTECTION else self._inbox.claim_next(self._scope,lane,term=term))
        if claim is None:return ClaimOutcome("EMPTY_OR_BUSY")
        if self._gate.prior_session_item(claim.item):
            retired=self._inbox.expire_prior_us_session(claim,self._gate)
            return ClaimOutcome("PRIOR_SESSION_EXPIRED" if retired else "STALE_CLAIM")
        if not self._valid_claim(claim):
            # Do not silently mark uncertain work as handled.
            self._inbox.finish(claim,retry=True)
            return ClaimOutcome("SESSION_OR_WORKSET_FENCED")
        return ClaimOutcome("CLAIMED",claim)

    def takeover_lane(self,lane,*,prior_term,new_term,isolated_owner_stopped):
        # Only the durable advisory owner rotates. The account order writer
        # remains independently fenced; no implicit clock-based takeover.
        if not self._gate.window.allows(self._scope,lane,self._gate.clock()):
            return False
        return self._inbox.takeover(self._scope,lane,prior_term=prior_term,new_term=new_term,
            isolated_owner_stopped=isolated_owner_stopped)

    def _valid_claim(self,claim):
        return (isinstance(claim,DurableDecisionClaim) and claim.scope==self._scope
                and self._gate.allows_item(claim.item)
                and any(w.lane is claim.lane for w in route_event(claim.item.event,self._workset)))

    def _valid_reservation(self,claim,reservation):
        return self._valid_claim(claim) and reservation.get("writer_term")==self._writer_term

    def reserve_hard_stop(self,claim,**inputs):
        if not self._valid_reservation(claim,inputs) or "now" in inputs:
            return HandoffResult("US_RUNTIME_FENCED",inputs.get("attempt_id"))
        return self._sell.reserve_us_hard_stop(claim,now=self._gate.clock(),**inputs)

    def reserve_soft_stop(self,claim,**inputs):
        if not self._valid_reservation(claim,inputs) or "now" in inputs:
            return HandoffResult("US_RUNTIME_FENCED",inputs.get("attempt_id"))
        return self._sell.reserve_us_soft_stop(claim,now=self._gate.clock(),**inputs)

    def reserve_tqqq_tp(self,claim,*,native,verified_quote_owner,max_quote_age,**reservation):
        from trader.execution_state import SemanticActionIdentity
        from .tqqq_protection import evaluate_tqqq_protection
        out=lambda reason:HandoffResult(reason,reservation.get("attempt_id"))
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

    def reserve_tqqq_buy(self,claim,*,attempt_id,writer_term,witness,holdings,fee_buffer,max_quote_age,max_cash_age,
                         native_price_field,verified_quote_owner,new_cycle_id=None):
        from .tqqq_native_buy import propose_tqqq_native_buy
        from decimal import Decimal
        out=lambda reason:HandoffResult(reason,attempt_id)
        if (not self._valid_claim(claim) or claim.lane is not Lane.INFINITE_PROTECTION or writer_term!=self._writer_term):
            return out("TQQQ_NATIVE_BUY_RUNTIME_FENCED")
        proposal=propose_tqqq_native_buy(claim.item,scope=self._scope,now=self._gate.clock(),holdings=holdings,
            witness=witness,fee_buffer=fee_buffer,max_quote_age=max_quote_age,max_cash_age=max_cash_age,
            native_price_field=native_price_field,verified_quote_owner=verified_quote_owner,new_cycle_id=new_cycle_id)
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
                prior=ready_tqqq_predecessor(db,self._cash_gate,proof_data=p.payload()["data"])
                if prior is None:return out("TQQQ_PREVIOUS_NATIVE_BUY_SETTLEMENT_REQUIRED")
                p=replace(p,prior_state_digest=prior)
        client=f"TQQQ_INF_V3:{p.identity.lifecycle_id}:{self._scope.trading_date.isoformat()}:BUY"
        return self._buy.reserve_then_complete(claim,identity=p.identity,attempt_id=attempt_id,client_order_key=client,qty=p.qty,
            limit_price=Decimal(p.price_micros)/1_000_000,fee_buffer=fee_buffer,currency="USD",writer_term=writer_term,
            cash_snapshot_id=p.cash_snapshot_id,custody_snapshot_id=p.custody_snapshot_id,
            verified_fresh_cash=True,verified_entry_authorized=True,_native_evidence=p.payload()["digest"],_tqqq_buy=p)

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
            broker_orderable=witness.orderable,verified_fresh_custody=True,_tqqq_witness=witness)

    def refresh_custody(self, *, symbol, expected_revision, previous_snapshot_id,
                        new_snapshot_id, broker_holding, broker_orderable, verified_fresh_custody):
        # No current roster/entry window check: a native fill can arrive late.
        # The isolated kernel refuses pending or contradictory receipts,
        # mismatched quantities, unproven revisions and stale account writers.
        return self._custody_refresh.refresh(scope=self._scope,symbol=symbol,writer_term=self._writer_term,
            expected_revision=expected_revision,previous_snapshot_id=previous_snapshot_id,
            new_snapshot_id=new_snapshot_id,broker_holding=broker_holding,
            broker_orderable=broker_orderable,verified_fresh_custody=verified_fresh_custody)

    def review_close(self, *, expected_holdings, day_exit_symbols, broker_snapshot, original_orders):
        # The official regular/early close is distinct from the AM boundary
        # or an owner cap. No caller-selected shorter deadline or review clock.
        return inspect_final_order_close(self._gateway,scope=self._scope,
            expected_holdings=expected_holdings,day_exit_symbols=day_exit_symbols,
            buy_gate=self._cash_gate,broker_snapshot=broker_snapshot,original_orders=original_orders,
            close_cutoff=self._gate.window.market_close,reviewed_at=self._gate.clock())

    def refresh_sell_cash(self, proof):
        return self._sell_cash_refresh.refresh(scope=self._scope,writer_term=self._writer_term,
            now=self._gate.clock(),proof=proof)
