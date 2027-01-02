"""KR independent day-protection and entry-window runtime, isolated fake only.

One shared account writer and durable claims/reservations. PB1 native hard/
soft-stop and exact staged TP1/2/3 are evaluated before the common handoff.
V3 runner uses the native completed-daily policy. Cancelled-stage retry, additional native protective reasons and KODEX ADD BUY need
their exact independent producers. KODEX staged exit is isolated from PB1. This is not a live scheduler or adapter.
"""
from dataclasses import dataclass
from datetime import datetime
from hashlib import sha256
from typing import Mapping
import sqlalchemy as sa
from .native_quote_generation_fence import NativeQuoteGenerationFence

from trader.execution_state import SemanticActionIdentity
from .decision_events import Lane,DecisionWorkset,route_event
from .durable_decision_inbox import IsolatedDurableDecisionInbox,DurableDecisionClaim
from .reservation_gateway import IsolatedReservationGateway
from .buy_cash_gate import IsolatedBuyCashGate
from .decision_reservation_handoff import IsolatedDecisionReservationHandoff,HandoffResult
from .buy_decision_handoff import IsolatedBuyDecisionHandoff
from .kr_session_gate import IsolatedKRSessionGate,KRSessionWindow
from .kr_pb1_native_proposal import propose_pb1_protection,kr_proof_digest,KRProtectionProposal,KRRunnerDailyProof
from .kr_infinite_add import propose_kr_infinite_add
from .kr_infinite_protection import propose_kr_infinite_first_exit,ACTION as KR_INF_ACTION,FINAL_ACTION as KR_INF_FINAL
from .kr_tp_stage_ledger import read_stage_ledger,KRStageGuard,STAGES,RUNNER_STAGES
from trader.kr.us_standard_profit_parity import verified_contract
from .preio_fence import IsolatedPreIOFence
from .buy_preio_fence import IsolatedBuyPreIOFence
from .kr_ack_evidence import KRSubmitIntent, KRBuyOrderWitness, freeze_buy_intent, _digest as kr_buy_digest
from .custody_refresh import IsolatedCustodyRefresh
from .buy_cash_refresh import IsolatedBuyCashRefresh, TerminalBuyCashProof
from .kr_buy_cash_source import KRBuyCashSource
from .us_sell_cash_refresh import IsolatedKRSellCashRefresh
from .close_review import inspect_final_order_close
from .kr_receipt_runtime import IsolatedKRReceiptRuntime


@dataclass(frozen=True)
class KRClaimOutcome:
    status: str
    claim: DurableDecisionClaim | None = None


@dataclass(frozen=True)
class KRProtectionOutcome:
    status: str
    attempt_id: str
    identity: SemanticActionIdentity | None = None
    qty: int = 0


@dataclass(frozen=True)
class KRInfiniteAddOutcome(HandoffResult):
    """Exact linked native BUY reservation, still without transport authority."""
    identity: SemanticActionIdentity|None = None
    qty: int = 0


@dataclass(frozen=True)
class KRInfiniteJointOutcome:
    """One native decision route; linked reservation is not order authority."""
    status: str
    attempt_id: str
    side: str|None = None
    protection: KRProtectionOutcome|None = None
    add: HandoffResult|None = None
    identity: SemanticActionIdentity|None = None
    qty: int = 0


class IsolatedKRSessionRuntime:
    def __init__(self, *, gateway,cash_gate,protection_window,entry_window,workset,clock,writer_term):
        if (not isinstance(gateway,IsolatedReservationGateway)
                or not isinstance(cash_gate,IsolatedBuyCashGate) or cash_gate.g is not gateway
                or not isinstance(protection_window,KRSessionWindow) or protection_window.owner!="protection_day"
                or entry_window is not None and (not isinstance(entry_window,KRSessionWindow)
                    or entry_window.owner not in ("am","afternoon")
                    or entry_window.scope!=protection_window.scope
                    or entry_window.hours!=protection_window.hours)
                or not isinstance(workset,DecisionWorkset) or workset.scope!=protection_window.scope
                or "122630" in workset.pb1_holdings or "122630" in workset.entry_candidates
                or workset.infinite_holdings-frozenset({"122630"}) or workset.infinite_entry_candidates-frozenset({"122630"})
                or type(writer_term) is not int or writer_term<1):
            raise ValueError("one isolated KR account, protection window and verified entry window required")
        self._scope,self._workset,self._writer_term=workset.scope,workset,writer_term
        self._gateway,self._cash_gate=gateway,cash_gate
        from threading import Lock
        self._new_holding_lock=Lock()
        self._protection=IsolatedKRSessionGate(protection_window,clock)
        self._entry=IsolatedKRSessionGate(entry_window or protection_window,clock)
        self._native_quote_fence=NativeQuoteGenerationFence(self._scope)
        self._inbox=IsolatedDurableDecisionInbox(gateway.engine)
        self._sell=IsolatedDecisionReservationHandoff(self._inbox,gateway,kr_session_gate=self._protection,native_quote_fence=self._native_quote_fence)
        self._buy=IsolatedBuyDecisionHandoff(self._inbox,cash_gate,kr_session_gate=self._entry,native_quote_fence=self._native_quote_fence)
        self._custody_refresh=IsolatedCustodyRefresh(gateway,cash_gate=cash_gate)
        self._buy_cash_refresh=IsolatedBuyCashRefresh(cash_gate)
        self._sell_cash_refresh=IsolatedKRSellCashRefresh(cash_gate)
        self._sell_fence=IsolatedPreIOFence(gateway,kr_session_gate=self._protection,native_quote_fence=self._native_quote_fence,
            native_outcomes=self._sell.outcomes,native_events=self._inbox.events)
        self._buy_fence=IsolatedBuyPreIOFence(cash_gate,kr_session_gate=self._entry,kr_buy_handoff=self._buy,native_quote_fence=self._native_quote_fence,kr_sell_handoff=self._sell)
        self.receipts=IsolatedKRReceiptRuntime(scope=self._scope,gateway=gateway,cash_gate=cash_gate,
            decision_inbox=self._inbox,sell_outcomes=self._sell.outcomes,buy_outcomes=self._buy.outcomes)
        from .receipt_recovery_lanes import IsolatedReceiptRecoveryLanes
        self.receipt_recovery=IsolatedReceiptRecoveryLanes(self.receipts)

    @property
    def metadata(self):
        return self._inbox.metadata

    def offer_quote(self,quote):
        return tuple(self._inbox.offer(i) for i in self._protection.quote(quote,self._workset))

    def offer_bars(self,bars):
        if not isinstance(bars,(tuple,list)) or len(bars)>30:raise ValueError("bounded bar batch required")
        items=tuple(i for b,w in bars for i in self._entry.bar(b,w,self._workset))
        return self._inbox.offer_completed_entries(items)

    def _gate(self,lane):
        return self._entry if lane is Lane.ENTRY else self._protection

    def _valid_claim(self,claim):
        return (isinstance(claim,DurableDecisionClaim) and claim.scope==self._scope
                and self._gate(claim.lane).allows_item(claim.item)
                and any(w.lane is claim.lane for w in route_event(claim.item.event,self._workset)))

    def claim_next(self,lane,*,term):
        return self._claim_next(lane,term=term)

    def _claim_next(self,lane,*,term,_native_owner=None):
        if _native_owner is not None:
            from .native_advisory_owner_guard_diagnostic import _NativeAdvisoryOwnerFixture
            if type(_native_owner) is not _NativeAdvisoryOwnerFixture or not _native_owner.verify_runtime(self,lane,term):
                raise ValueError("private ordinary KR native owner fixture")
        gate=self._gate(lane)
        if not gate.window.allows(self._scope,lane,gate.clock()):return KRClaimOutcome("SESSION_FENCED")
        # The independent KODEX lane is intentionally not consumed by PB1.
        if lane is Lane.INFINITE_PROTECTION:return KRClaimOutcome("KR_INFINITE_OWNER_ROUTE_REQUIRED")
        if _native_owner is not None:
            claim=self._inbox._claim(self._scope,lane,term=term,per_symbol=True,_native_owner=_native_owner)
        else:
            claim=(self._inbox.claim_next_pb1_symbol(self._scope,term=term)
                   if lane is Lane.PB1_PROTECTION else self._inbox.claim_next(self._scope,lane,term=term))
        if claim is None:return KRClaimOutcome("EMPTY_OR_BUSY")
        if gate.prior_session_item(claim.item):
            retired=self._inbox.expire_prior_kr_session(claim,gate)
            return KRClaimOutcome("PRIOR_SESSION_EXPIRED" if retired else "STALE_CLAIM")
        if not self._valid_claim(claim):
            if _native_owner is None:self._inbox.finish(claim,retry=True)
            else:self._inbox._finish(claim,retry=True,_native_owner=_native_owner)
            return KRClaimOutcome("SESSION_OR_WORKSET_FENCED")
        return KRClaimOutcome("CLAIMED",claim)

    def claim_urgent_hard_stop(self,quote,*,term,holdings,position,native_tick_id,native_price_field,
                              max_quote_age,verified_quote_owner,verified_native_policy,order_type):
        """KR urgent native hard-stop advisory, preserving ordinary quotes."""
        from .decision_inputs import bind_quote
        try:
            items=bind_quote(quote,self._workset)
            if len(items)!=1 or items[0].lane is not Lane.PB1_PROTECTION or term!=self._writer_term:
                return KRClaimOutcome("KR_URGENT_SCOPE_FENCED")
            claim=self._inbox.claim_kr_urgent_hard_stop(items[0],term=term,holdings=holdings,position=position,
                native_tick_id=native_tick_id,native_price_field=native_price_field,max_quote_age=max_quote_age,
                verified_quote_owner=verified_quote_owner,verified_native_policy=verified_native_policy,order_type=order_type,
                gate=self._protection,native_fence=self._native_quote_fence,outcomes=self._sell.outcomes)
            if claim is None:return KRClaimOutcome("KR_URGENT_NOT_PROVEN_OR_BUSY")
            return KRClaimOutcome("CLAIMED_URGENT_HARD_STOP",claim)
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,sa.exc.SQLAlchemyError):
            return KRClaimOutcome("KR_URGENT_EVIDENCE_UNPROVEN")

    def claim_next_infinite(self,*,term):
        if not self._protection.window.allows(self._scope,Lane.INFINITE_PROTECTION,self._protection.clock()):
            return KRClaimOutcome("SESSION_FENCED")
        claim=self._inbox.claim_next(self._scope,Lane.INFINITE_PROTECTION,term=term)
        if claim is None:return KRClaimOutcome("EMPTY_OR_BUSY")
        if not self._valid_claim(claim) or claim.item.event.symbol!="122630":
            self._inbox.finish(claim,retry=True)
            return KRClaimOutcome("SESSION_OR_WORKSET_FENCED")
        return KRClaimOutcome("CLAIMED",claim)

    def reserve_infinite_joint(self,claim,*,attempt_id,client_order_key,writer_term,
            holdings,witness,config,market_state,max_quote_age,verified_quote_owner,
            custody_snapshot_id,verified_fresh_custody,verified_entry_authorized,
            cash_witness=None,cash_snapshot_id=None,fee_buffer=None,max_cash_age=None,
            verified_fresh_cash=False):
        """Execute the existing native sell-first and then exact ADD handoff.

        A single last-price witness is used for both evaluators. SELL needs
        neither fresh cash nor entry authorization. The caller still uses
        the existing typed arm/dispatch boundary for any linked reservation.
        No incomplete generic WAIT is retired here.
        """
        from copy import deepcopy
        def out(status,side=None,protection=None,add=None):
            linked=protection if side=="SELL" else add if side=="BUY" else None
            return KRInfiniteJointOutcome(status,attempt_id,side,protection,add,
                linked.identity if linked is not None else None,linked.qty if linked is not None else 0)
        if (not self._valid_claim(claim) or claim.lane is not Lane.INFINITE_PROTECTION
                or claim.item.event.symbol!="122630" or writer_term!=self._writer_term
                or verified_quote_owner is not True or not self._native_quote_fence.current(claim.item.event)):
            return out("KR_INF_JOINT_SCOPE_OR_GENERATION_FENCED")
        try:
            common=deepcopy(dict(holdings=holdings,witness=witness,config=config,market_state=market_state,
                native_price_field="last",max_quote_age=max_quote_age,verified_quote_owner=True))
        except (TypeError,ValueError,AttributeError,ArithmeticError):
            return out("KR_INF_JOINT_NATIVE_PROOF_UNPROVEN")
        protection=self.reserve_infinite_protection(claim,attempt_id=attempt_id,client_order_key=client_order_key,
            writer_term=writer_term,custody_snapshot_id=custody_snapshot_id,
            verified_fresh_custody=verified_fresh_custody,**common)
        if protection.status!="KR_INF_NATIVE_ADD_EVALUATION_REQUIRED":
            side="SELL" if (protection.identity is not None and protection.status in
                ("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED","ALREADY_LINKED_NO_DISPATCH")) else None
            return out(protection.status,side,protection)
        if (verified_entry_authorized is not True or verified_fresh_custody is not True
                or verified_fresh_cash is not True or cash_witness is None):
            return out("KR_INF_JOINT_ADD_EVIDENCE_UNPROVEN",protection=protection)
        if not self._entry.allows(self._scope,entry=True) or not self._native_quote_fence.current(claim.item.event):
            return out("KR_INF_JOINT_ADD_FENCED",protection=protection)
        try:
            cash=deepcopy(cash_witness)
        except (TypeError,ValueError,AttributeError,ArithmeticError):
            return out("KR_INF_JOINT_ADD_EVIDENCE_UNPROVEN",protection=protection)
        # The exact current proposal and the common writer still fence the
        # ADD. A generation/cutoff change or a concurrent linked order cannot
        # manufacture a reservation. #792 handles its exact joint price WAIT.
        add=self.reserve_infinite_add(claim,attempt_id=attempt_id,client_order_key=client_order_key,
            writer_term=writer_term,custody_snapshot_id=custody_snapshot_id,cash_snapshot_id=cash_snapshot_id,
            fee_buffer=fee_buffer,verified_fresh_cash=verified_fresh_cash,cash_witness=cash,
            max_cash_age=max_cash_age,**common)
        side="BUY" if (isinstance(add,KRInfiniteAddOutcome) and add.identity is not None and add.status in
            ("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED","ALREADY_LINKED_NO_DISPATCH")) else None
        return out(add.status,side,protection,add)

    def reserve_infinite_protection(self,claim,*,attempt_id,client_order_key,writer_term,
                                    custody_snapshot_id,verified_fresh_custody,**native):
        if (not self._valid_claim(claim) or claim.lane is not Lane.INFINITE_PROTECTION
                or writer_term!=self._writer_term or any(k in native for k in ("now","identity","qty","prior_exit"))):
            return KRProtectionOutcome("KR_RUNTIME_FENCED",attempt_id)
        try:
            from .kr_infinite_exit_ledger import read_kr_infinite_first_exit
            with self._inbox.engine.connect() as db:
                prior=read_kr_infinite_first_exit(db,self._gateway,scope=self._scope,
                    cycle=native["witness"].state.cycle_id,outcomes=self._sell.outcomes,events=self._inbox.events)
            if prior.status=="KR_INF_INITIAL_EXIT_UNRESOLVED":
                proposal=KRProtectionProposal("KR_NATIVE_UNRESOLVED_SELL")
            elif prior.status not in ("KR_INF_INITIAL_EXIT_ABSENT","KR_INF_INITIAL_EXIT_VERIFIED"):
                proposal=KRProtectionProposal(prior.status)
            else:
                proposal=propose_kr_infinite_first_exit(claim.item,now=self._protection.clock(),
                    prior_exit=prior if prior.status=="KR_INF_INITIAL_EXIT_VERIFIED" else None,**native)
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,sa.exc.SQLAlchemyError):
            proposal=KRProtectionProposal("KR_INF_NATIVE_PROOF_UNPROVEN")
        if proposal.proof is None:
            # During the dedicated BUY window a canonical no-SELL on an
            # active initial cycle is not a combined no-order outcome. Keep
            # this exact claim for the existing native ADD evaluator; the
            # latter still proves cash, ownership and SELL-before-BUY policy.
            if (getattr(proposal,"exact_no_sell",False) is True
                    and prior.status=="KR_INF_INITIAL_EXIT_ABSENT"
                    and self._entry.allows(self._scope,entry=True)):
                return KRProtectionOutcome(self._retain_infinite_add_advisory(claim,writer_term,native["max_quote_age"]),attempt_id)
            if not self._inbox.finish_kr_protection_no_order(claim,proposal.status):
                return KRProtectionOutcome("KR_ADVISORY_CLAIM_STALE",attempt_id)
            return KRProtectionOutcome(proposal.status,attempt_id)
        proof=proposal.proof
        result=self._sell.reserve_then_complete(claim,identity=proof.identity,attempt_id=attempt_id,
            client_order_key=client_order_key,qty=proof.qty,writer_term=writer_term,
            custody_snapshot_id=custody_snapshot_id,verified_fresh_custody=verified_fresh_custody,
            _kr_native_proof=proof)
        if result.status not in ("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED","ALREADY_LINKED_NO_DISPATCH"):
            if not self._inbox.finish_kr_protection_no_order(claim,result.status):
                return KRProtectionOutcome("KR_ADVISORY_CLAIM_STALE",attempt_id)
            return KRProtectionOutcome(result.status,attempt_id)
        return KRProtectionOutcome(result.status,attempt_id,proof.identity,proof.qty)

    def _retain_infinite_add_advisory(self,claim,writer_term,max_quote_age):
        """Read the exact current advisory; no order or economic state change."""
        from datetime import timedelta
        from .decision_payload import encode,event_identity
        inbox=self._inbox;g=self._gateway;e=inbox.events;event=claim.item.event
        def current():
            now=self._protection.clock()
            return (self._valid_claim(claim) and self._native_quote_fence.current(event)
                and isinstance(max_quote_age,timedelta) and timedelta(0)<max_quote_age
                and timedelta(0)<=now-event.source_at<=max_quote_age
                and timedelta(0)<=now-event.observed_at<=max_quote_age)
        try:
            if not current() or event_identity(claim.item)!=claim.identity:
                return "KR_ADVISORY_CLAIM_STALE"
            key=inbox.key(claim.scope,claim.lane);payload,digest=encode(claim.item)
            account=dict(market="KR",account=sha256(claim.scope.account.encode()).hexdigest())
            with inbox.engine.begin() as db:
                owner=inbox._lock(db,key)
                if owner is None or owner["term"]!=claim.term:return "KR_ADVISORY_CLAIM_STALE"
                writer=g._locked(db,g.writer,account,"term")
                if writer is None or writer["term"]!=writer_term or writer["epoch"]!=claim.scope.epoch:
                    return "KR_RUNTIME_FENCED"
                row=db.execute(sa.select(e.c.identity).where(e.c.lane_key==key,e.c.identity==claim.identity,
                    e.c.symbol=="122630",e.c.token==claim.token,e.c.term==claim.term,e.c.state=="CLAIMED",
                    e.c.digest==digest,e.c.payload==payload)).one_or_none()
                if row is None or not current():return "KR_ADVISORY_CLAIM_STALE"
                # A cutoff during the check does not extend BUY authority.
                # Re-evaluate the protection claim under the closed window.
                if not self._entry.allows(self._scope,entry=True):
                    return "KR_INF_ADD_SESSION_FENCED"
                return "KR_INF_NATIVE_ADD_EVALUATION_REQUIRED"
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,sa.exc.SQLAlchemyError):
            return "KR_ADVISORY_CLAIM_STALE"

    def reserve_infinite_add(self,claim,*,attempt_id,client_order_key,writer_term,cash_snapshot_id,
                             custody_snapshot_id,fee_buffer,verified_fresh_cash,**native):
        blocked=lambda reason:HandoffResult(reason,attempt_id)
        if (not self._valid_claim(claim) or claim.lane is not Lane.INFINITE_PROTECTION
                or writer_term!=self._writer_term or verified_fresh_cash is not True
                or not self._entry.allows(self._scope,entry=True)
                or any(k in native for k in ("now","identity","qty","session_open"))):
            return blocked("KR_INF_ADD_SESSION_FENCED")
        try:
            proposal=propose_kr_infinite_add(claim.item,now=self._entry.clock(),cash_snapshot_id=cash_snapshot_id,
                custody_snapshot_id=custody_snapshot_id,fee_buffer=fee_buffer,session_open=self._entry.window.market_open,**native)
        except (TypeError,ValueError,KeyError,AttributeError,ArithmeticError):
            return blocked("KR_INF_ADD_NATIVE_PROOF_UNPROVEN")
        p=proposal.proof
        if p is None:
            if (proposal.status,proposal.native_reason)==("KR_INF_ADD_NATIVE_WAIT","PRICE_ABOVE_NORMAL_AVG"):
                from .kr_infinite_wait_completion import complete_price_wait
                if complete_price_wait(self,claim,native=native,attempt_id=attempt_id,client_order_key=client_order_key,
                        writer_term=writer_term,cash_snapshot_id=cash_snapshot_id,custody_snapshot_id=custody_snapshot_id,
                        fee_buffer=fee_buffer):return blocked("KR_INF_NATIVE_PRICE_WAIT_BOTH")
            if (proposal.status,proposal.native_reason)==("KR_INF_ADD_NATIVE_WAIT","DAILY_BUY_LIMIT"):
                from .kr_infinite_wait_completion import complete_daily_buy_limit_wait
                if complete_daily_buy_limit_wait(self,claim,native=native,attempt_id=attempt_id,
                        client_order_key=client_order_key,writer_term=writer_term,cash_snapshot_id=cash_snapshot_id,
                        custody_snapshot_id=custody_snapshot_id,fee_buffer=fee_buffer):
                    return blocked("KR_INF_NATIVE_DAILY_BUY_LIMIT_BOTH")
            return blocked(proposal.status)
        # For a subsequent native unit bind the exact completed predecessor,
        # only when an actual ADD decision exists. Recheck under the order
        # writer at reservation, pre-I/O and first economic fill.
        from .kr_infinite_unit_state import read_ready_prior_unit
        from dataclasses import replace
        key=dict(market="KR",account=p.identity.account_id)
        units=self._cash_gate.kr_infinite_units
        with self._inbox.engine.begin() as db:
            exists=db.execute(sa.select(units.c.unit_no).where(self._gateway._where(units,
                dict(key,epoch=self._scope.epoch,cycle=p.identity.lifecycle_id))).limit(1)).first()
            if exists:
                writer=self._gateway._locked(db,self._gateway.writer,key,"term")
                if writer is None or writer["term"]!=self._writer_term or writer["epoch"]!=self._scope.epoch:
                    return blocked("WRITER_NOT_CURRENT")
                prior=read_ready_prior_unit(db,self._cash_gate,scope=self._scope,cycle=p.identity.lifecycle_id,kr_stage_tables=(self._sell.outcomes,self._inbox.events))
                if prior is None:return blocked("KR_INF_ADD_PRIOR_UNIT_PROOF_REQUIRED")
                p=replace(p,prior_unit_digest=prior["proof_digest"])
        from decimal import Decimal
        result=self._buy.reserve_then_complete(claim,identity=p.identity,attempt_id=attempt_id,client_order_key=client_order_key,
            qty=p.qty,limit_price=Decimal(p.price_micros)/1_000_000,fee_buffer=fee_buffer,currency="KRW",
            writer_term=writer_term,cash_snapshot_id=cash_snapshot_id,custody_snapshot_id=custody_snapshot_id,
            verified_fresh_cash=True,verified_entry_authorized=True,_native_evidence=p.payload()["digest"],_kr_infinite_add=p,
            _kr_close_tables=(self._sell.outcomes,self._inbox.events))
        if result.status in ("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED","ALREADY_LINKED_NO_DISPATCH"):
            return KRInfiniteAddOutcome(result.status,result.attempt_id,p.identity,p.qty)
        return result

    def takeover_lane(self,lane,*,prior_term,new_term,isolated_owner_stopped):
        gate=self._gate(lane)
        if not gate.window.allows(self._scope,lane,gate.clock()):return False
        return self._inbox.takeover(self._scope,lane,prior_term=prior_term,new_term=new_term,
                                   isolated_owner_stopped=isolated_owner_stopped)

    def _retire_unproven_pb1_advisory(self,claim,*,attempt_id,client_order_key,writer_term):
        """Retire a malformed pre-reservation advisory, never a broker/order outcome."""
        from .decision_payload import encode,event_identity
        from .native_quote_generation_fence import NativeGenerationExpired
        if (not self._valid_claim(claim) or claim.lane is not Lane.PB1_PROTECTION
                or writer_term!=self._writer_term
                or not all(isinstance(v,str) and v for v in (attempt_id,client_order_key))):return False
        inbox=self._inbox;g=self._gateway;e=inbox.events;event=claim.item.event
        def current():return self._valid_claim(claim) and self._native_quote_fence.current(event)
        if not current():return False
        try:
            if event_identity(claim.item)!=claim.identity:return False
            key=inbox.key(claim.scope,claim.lane);payload,digest=encode(claim.item)
            account=dict(market="KR",account=sha256(claim.scope.account.encode()).hexdigest())
            physical={**account,"symbol":event.symbol}
            with inbox.engine.begin() as db:
                owner=inbox._lock(db,key)
                if owner is None or owner["term"]!=claim.term:return False
                writer=g._locked(db,g.writer,account,"term")
                if writer is None or writer["epoch"]!=claim.scope.epoch or writer["term"]!=writer_term:return False
                outcome=self._sell.outcomes;r=g.reservations;buy=self._cash_gate.reserved
                a,t,b=g.actions,g.attempts,g.binding
                checks=[sa.exists(sa.select(outcome.c.identity).where(outcome.c.identity==claim.identity)),
                    sa.exists(sa.select(t.c.attempt_id).where(t.c.attempt_id==attempt_id)),
                    sa.exists(sa.select(t.c.attempt_id).select_from(t.join(a,t.c.action_key==a.c.action_key)).where(
                        a.c.env=="practice",a.c.market=="KR",a.c.account_id==account["account"],t.c.client_order_key==client_order_key)),
                    sa.exists(sa.select(a.c.action_key).select_from(a.join(b,sa.and_(
                        a.c.market==b.c.market,a.c.account_id==b.c.account,a.c.trading_epoch_id==b.c.epoch,
                        a.c.strategy_owner==b.c.owner,a.c.lifecycle_id==b.c.lifecycle))).where(
                        g._where(b,physical),a.c.env=="practice",sa.or_(a.c.active_attempt_id.is_not(None),
                            a.c.action_state.in_(("IN_FLIGHT","UNCERTAIN"))))),
                    sa.exists(sa.select(g.receipts.c.digest).where(g._where(g.receipts,physical),
                        g.receipts.c.state.in_(("PENDING","CONFLICT"))))]
                for table in (r,buy):
                    checks.append(sa.exists(sa.select(table.c.attempt_id).where(g._where(table,physical),table.c.terminal.is_(False))))
                for table in (outcome,r,buy,g.dispatch_journal,g.ack_bindings,g.receipts,g.cancel_proofs):
                    checks.append(sa.exists(sa.select(table.c.attempt_id).where(table.c.attempt_id==attempt_id)))
                if db.execute(sa.select(sa.or_(*checks))).scalar_one():return False
                if not current():return False
                updated=db.execute(e.update().where(e.c.lane_key==key,e.c.identity==claim.identity,
                    e.c.symbol==event.symbol,e.c.token==claim.token,e.c.term==claim.term,e.c.state=="CLAIMED",
                    e.c.digest==digest,e.c.payload==payload).values(state="NO_ORDER",no_order_reason="KR_NATIVE_PROTECTION_UNPROVEN",
                    token=None,term=None))
                if not current():raise NativeGenerationExpired()
                return updated.rowcount==1
        except (NativeGenerationExpired,sa.exc.SQLAlchemyError,ValueError,TypeError,ArithmeticError,KeyError,AttributeError):
            return False

    def reserve_pb1_protection(self,claim,*,attempt_id,client_order_key,writer_term,
                               custody_snapshot_id,verified_fresh_custody,prior_balance_denial_attempt_id=None,**native):
        out=lambda status,proof=None:KRProtectionOutcome(status,attempt_id,
            proof.identity if proof is not None else None,proof.qty if proof is not None else 0)
        if (not self._valid_claim(claim) or claim.lane is not Lane.PB1_PROTECTION
                or writer_term!=self._writer_term or "now" in native or "identity" in native or "qty" in native):
            return out("KR_RUNTIME_FENCED")
        def unproven():
            retired=self._retire_unproven_pb1_advisory(claim,attempt_id=attempt_id,
                client_order_key=client_order_key,writer_term=writer_term)
            return out("KR_NATIVE_PROTECTION_UNPROVEN" if retired else "KR_NATIVE_PROTECTION_UNPROVEN_RETAINED")
        guard=None
        try:
            if "stage_ledger_digest" in native or type(native.get("verified_stage_state")) is not bool:
                return unproven()
            # Existing native first-TP calculation is a cheap threshold
            # screen. Hard/soft stop wins before any TP ledger SQL. Verify
            # only possible TP quotes against the exact bounded stage ledger.
            proposal=propose_pb1_protection(claim.item,now=self._protection.clock(),**(native|{"stage_states":{}}))
            contract=native.get("contract")
            runner_mode=isinstance(contract,Mapping) and contract.get("runner_version")=="US_V3"
            if (proposal.status=="KR_NATIVE_EXACT_STAGE_LEDGER_REQUIRED"
                    or runner_mode and proposal.status=="KR_NATIVE_PROTECTION_NOT_TRIGGERED"
                        and isinstance(native.get("runner_daily"),KRRunnerDailyProof)):
                contract=native["contract"];position=native["position"];external=native["stage_states"]
                if not verified_contract(contract) or not isinstance(external,Mapping):
                    proposal=KRProtectionProposal("KR_NATIVE_STAGE_SCOPE_UNPROVEN")
                else:
                    cycle=position["position_cycle_id"];symbol=claim.item.event.symbol
                    try:
                        with self._inbox.engine.connect() as conn:
                            ledger=read_stage_ledger(conn,self._sell.gateway,scope=self._scope,symbol=symbol,cycle=cycle,
                                native_lifecycle=position["position_lifecycle_id"],portfolio_epoch=position["portfolio_epoch_id"],
                                contract_sha=contract["sha256"],outcomes=self._sell.outcomes,events=self._inbox.events,include_runner=runner_mode)
                    except sa.exc.SQLAlchemyError:
                        # Do not let the missing/unavailable TP ledger
                        # suppress another symbol's independent hard stop.
                        from .kr_tp_stage_ledger import KRStageLedger
                        ledger=KRStageLedger("KR_NATIVE_STAGE_LEDGER_UNAVAILABLE",{})
                    if ledger.status!="KR_NATIVE_STAGE_LEDGER_VERIFIED":
                        proposal=KRProtectionProposal(ledger.status)
                    elif any(str((external.get(stage) or {}).get("status") or "").upper()=="FILLED" and
                             stage not in ledger.states for stage in STAGES+RUNNER_STAGES):
                        proposal=KRProtectionProposal("KR_NATIVE_EXACT_STAGE_LEDGER_REQUIRED")
                    else:
                        states=dict(external)|ledger.states
                        proposal=propose_pb1_protection(claim.item,now=self._protection.clock(),
                            **(native|{"stage_states":states,"stage_ledger_digest":ledger.digest}))
                        if proposal.proof is not None and proposal.proof.contract_sha is not None:
                            selected=proposal.proof.stage.removeprefix("KR_US_")
                            if selected!=ledger.next_stage and selected not in ledger.eligible_runner_stages:
                                proposal=KRProtectionProposal("KR_NATIVE_STAGE_SEQUENCE_UNPROVEN")
                            else:
                                guard=KRStageGuard(self._scope,symbol,cycle,position["position_lifecycle_id"],
                                    position["portfolio_epoch_id"],contract["sha256"],ledger.digest,selected,
                                    self._sell.outcomes,self._inbox.events,runner_mode)
        except (ValueError,TypeError,ArithmeticError,KeyError,AttributeError):return unproven()
        if proposal.proof is None:
            # A bounded exact native threshold HOLD may carry historical
            # diagnostic evidence. The former advisory disposition and all
            # strategy/order paths are unchanged if proof is unavailable.
            if proposal.status=="KR_NATIVE_PROTECTION_NOT_TRIGGERED":
                from .kr_native_hold_health import complete_native_threshold_hold
                if complete_native_threshold_hold(self,claim,native=native,writer_term=writer_term,
                        custody_snapshot_id=custody_snapshot_id,verified_fresh_custody=verified_fresh_custody):
                    return out(proposal.status)
            # An exact price event produced no order; do not let an absent TP
            # state prevent the next price's hard-stop evaluation. No economic
            # order is released or completed by this advisory record.
            if not self._inbox.finish_kr_protection_no_order(claim,proposal.status):
                return out("KR_ADVISORY_CLAIM_STALE")
            return out(proposal.status)
        proof=proposal.proof
        result=self._sell.reserve_then_complete(claim,identity=proof.identity,attempt_id=attempt_id,
            client_order_key=client_order_key,qty=proof.qty,writer_term=writer_term,
            custody_snapshot_id=custody_snapshot_id,verified_fresh_custody=verified_fresh_custody,
            _kr_native_proof=proof,_kr_stage_guard=guard,_kr_balance_denial_prior=prior_balance_denial_attempt_id)
        if result.status in ("KR_NATIVE_STAGE_CHANGED","KR_NATIVE_UNRESOLVED_SELL","KR_NATIVE_CUSTODY_CHANGED","CUSTODY_UNPROVEN",
                            "FILL_EVIDENCE_PENDING","SEMANTIC_CLAIM_BLOCKED","INSUFFICIENT_UNRESERVED_CUSTODY","BALANCE_REARM_PROOF_UNPROVEN"):
            # Only the advisory is retired. The pending broker/order proof
            # still fences this symbol and never blocks other symbols.
            if not self._inbox.finish_kr_protection_no_order(claim,result.status):
                return out("KR_ADVISORY_CLAIM_STALE")
        return out(result.status,proof if result.status in
                   ("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED","ALREADY_LINKED_NO_DISPATCH") else None)

    def reserve_verified_entry(self,claim,**inputs):
        if (not self._valid_claim(claim) or claim.lane is not Lane.ENTRY
                or claim.item.event.symbol in self._workset.pb1_holdings|self._workset.infinite_holdings
                or inputs.get("writer_term")!=self._writer_term or "now" in inputs
                or not isinstance(inputs.get("kr_order_witness"),KRBuyOrderWitness)):
            return HandoffResult("KR_RUNTIME_FENCED",inputs.get("attempt_id"))
        return self._buy.reserve_kr_ws_verified_advisory(claim,now=self._entry.clock(),**inputs)

    def _linked(self,table,identity,attempt_id,writer_term,*,infinite=False):
        if (not isinstance(identity,SemanticActionIdentity) or writer_term!=self._writer_term
                or identity.env!="practice" or identity.market!="KR"
                or identity.account_id!=sha256(self._scope.account.encode()).hexdigest()
                or identity.trade_date!=self._scope.trading_date or identity.trading_epoch_id!=self._scope.epoch):
            return None
        e=self._inbox.events
        lane=Lane.INFINITE_PROTECTION if infinite else Lane.PB1_PROTECTION if table is self._sell.outcomes else Lane.ENTRY
        with self._inbox.engine.connect() as c:
            return c.execute(sa.select(table).select_from(table.join(e,e.c.identity==table.c.identity)).where(
                table.c.attempt_id==attempt_id,table.c.action_key==identity.action_key,
                e.c.state=="DONE",e.c.digest==table.c.digest,
                e.c.lane_key==self._inbox.key(self._scope,lane))).mappings().one_or_none()

    def arm_sell(self,*,identity,symbol,attempt_id,writer_term,custody_snapshot_id,verified_fresh_quote):
        row=self._linked(self._sell.outcomes,identity,attempt_id,writer_term)
        if row is None or symbol not in self._workset.pb1_holdings or identity.strategy_owner!="PB1":return None
        proof=row["native_kr_proof"]
        if (not isinstance(proof,dict) or proof.get("kind")!="KR_PB1_NATIVE_PROTECTION_V2"
                or proof.get("action_key")!=identity.action_key or proof.get("symbol")!=symbol
                or proof.get("cycle")!=identity.lifecycle_id or proof.get("event_id")!=row["identity"]
                or proof.get("event_digest")!=row["digest"] or proof.get("qty")!=row["qty"]):
            return None
        try:
            if kr_proof_digest(proof)!=row["native_kr_proof_digest"]:return None
            now=self._protection.clock();deadline=datetime.fromisoformat(proof["quote_deadline"])
            intent=KRSubmitIntent(proof["portfolio_epoch"],proof["order_type"],now)
            return self._sell_fence.arm(scope=self._scope,identity=identity,symbol=symbol,attempt_id=attempt_id,
                writer_term=writer_term,custody_snapshot_id=custody_snapshot_id,
                verified_fresh_quote=verified_fresh_quote,kr_intent=intent,kr_quote_deadline=deadline,
                kr_expected_custody=(proof["holding"],proof["orderable"]))
        except (ValueError,TypeError,KeyError,AttributeError):
            return None

    def arm_infinite_sell(self,*,identity,symbol,attempt_id,writer_term,custody_snapshot_id,verified_fresh_quote):
        row=self._linked(self._sell.outcomes,identity,attempt_id,writer_term,infinite=True)
        if row is None or symbol!="122630" or symbol not in self._workset.infinite_holdings or identity.strategy_owner!="KR_INFINITE" or identity.action not in (KR_INF_ACTION,KR_INF_FINAL):return None
        try:
            proof=row["native_kr_proof"]
            if (proof["kind"]!="KR_INFINITE_NATIVE_PROTECTION_V1" or proof["action_key"]!=identity.action_key
                    or proof["symbol"]!=symbol or proof["cycle"]!=identity.lifecycle_id or proof["native_lifecycle"]!=identity.lifecycle_id
                    or proof["event_id"]!=row["identity"] or proof["event_digest"]!=row["digest"] or proof["qty"]!=row["qty"]
                    or proof["order_type"]!="MARKET" or kr_proof_digest(proof)!=row["native_kr_proof_digest"]
                    or (identity.action==KR_INF_FINAL and (proof.get("stage")!="KR_INFINITE_FINAL_EXIT"
                        or not isinstance(proof.get("prior_exit_digest"),str)))):
                return None
            return self._sell_fence.arm(scope=self._scope,identity=identity,symbol=symbol,attempt_id=attempt_id,
                writer_term=writer_term,custody_snapshot_id=custody_snapshot_id,verified_fresh_quote=verified_fresh_quote,
                kr_intent=KRSubmitIntent(proof["portfolio_epoch"],"MARKET",self._protection.clock()),
                kr_quote_deadline=datetime.fromisoformat(proof["quote_deadline"]),
                kr_expected_custody=(proof["holding"],proof["orderable"]),
                kr_infinite_stage=(proof["prior_exit_digest"],proof["portfolio_epoch"],self._sell.outcomes,self._inbox.events)
                    if identity.action==KR_INF_FINAL else None)
        except (ValueError,TypeError,KeyError,AttributeError):return None

    def arm_infinite_add(self,**inputs):
        if any(k in inputs for k in ("scope","risk_now","kr_native_intent")):return None
        ident=inputs.get("identity");attempt=inputs.get("attempt_id")
        row=self._linked(self._buy.outcomes,ident,attempt,inputs.get("writer_term"),infinite=True)
        if row is None or ident.strategy_owner!="KR_INFINITE" or inputs.get("symbol")!="122630":return None
        r=self._cash_gate.reserved
        with self._inbox.engine.connect() as db:
            payload=db.execute(sa.select(r.c.native_infinite_buy_proof).where(r.c.attempt_id==attempt)).scalar_one_or_none()
        try:
            from .kr_infinite_add import freeze_infinite_buy_intent
            if payload["digest"]!=row["native_evidence"]:return None
            intent=freeze_infinite_buy_intent(payload,identity=ident,symbol="122630",attempt_id=attempt,
                client_key=row["client_key"],requested_qty=row["qty"],submitted_at=self._entry.clock())
        except (ValueError,TypeError,KeyError,AttributeError):return None
        return self._buy_fence.arm(scope=self._scope,kr_native_intent=intent,**inputs)

    def arm_buy(self,**inputs):
        if any(k in inputs for k in ("scope","risk_now","kr_native_intent")):return None
        row=self._linked(self._buy.outcomes,inputs.get("identity"),inputs.get("attempt_id"),inputs.get("writer_term"))
        if row is None or not isinstance(row["native_evidence"],str) or len(row["native_evidence"])!=64 or any(
                c not in "0123456789abcdef" for c in row["native_evidence"]):return None
        try:
            proof=row["native_kr_buy_proof"]
            if kr_buy_digest(proof)!=row["native_kr_buy_digest"]:return None
            intent=freeze_buy_intent(proof,identity=inputs["identity"],symbol=inputs["symbol"],
                attempt_id=inputs["attempt_id"],client_key=row["client_key"],requested_qty=row["qty"],
                submitted_at=self._entry.clock())
        except (ValueError,TypeError,KeyError,AttributeError):return None
        return self._buy_fence.arm(scope=self._scope,kr_native_intent=intent,**inputs)

    def admit_committed_pb1_buy(self, *, digest, read_balance, capacity_per_symbol):
        """Connect terminal native BUY evidence to the independently held lane."""
        from .kr_new_holding_admission import admit_committed_pb1_buy
        return admit_committed_pb1_buy(self,digest=digest,read_balance=read_balance,
            capacity_per_symbol=capacity_per_symbol)

    def refresh_buy_cash(self,*,identity,symbol,attempt_id,client_key,proof,source):
        self.receipts._linked_buy(identity=identity,symbol=symbol,attempt_id=attempt_id,client_key=client_key)
        if not isinstance(proof,TerminalBuyCashProof) or proof.writer_term!=self._writer_term or not isinstance(source,KRBuyCashSource):
            return "KR_BUY_NATIVE_TERMINAL_CASH_REQUIRED"
        return self._buy_cash_refresh.refresh(identity=identity,symbol=symbol,attempt_id=attempt_id,proof=proof,
            _kr_source=source,_kr_scope=self._scope,_kr_clock=self._protection.clock,_kr_stage_tables=(self._sell.outcomes,self._inbox.events))

    def refresh_custody(self,*,symbol,expected_revision,previous_snapshot_id,new_snapshot_id,
                        broker_holding,broker_orderable,verified_fresh_custody):
        return self._custody_refresh.refresh(scope=self._scope,symbol=symbol,writer_term=self._writer_term,
            expected_revision=expected_revision,previous_snapshot_id=previous_snapshot_id,
            new_snapshot_id=new_snapshot_id,broker_holding=broker_holding,broker_orderable=broker_orderable,
            verified_fresh_custody=verified_fresh_custody)

    def complete_infinite_cycle(self,*,cycle,proof,revalidation=None):
        from .infinite_cycle_close import complete_native_cycle
        return complete_native_cycle(self._cash_gate,scope=self._scope,writer_term=self._writer_term,now=self._protection.clock,
            cycle=cycle,proof=proof,outcomes=self._sell.outcomes,events=self._inbox.events,market="KR",revalidation=revalidation)

    def refresh_sell_cash(self,proof):
        return self._sell_cash_refresh.refresh(scope=self._scope,writer_term=self._writer_term,
            now=self._protection.clock,proof=proof)

    def poll_balance_source(self, *, read_balance):
        """Independent isolated source read; never reserve or dispatch from this result alone."""
        from .balance_poll import IsolatedBalancePoll
        return IsolatedBalancePoll(self._gateway,self._protection.clock).poll(
            scope=self._scope,writer_term=self._writer_term,read_balance=read_balance)

    def refresh_pb1_balance_source(self, *, read_balance, new_holding_capacity_per_symbol=None):
        """Single original account read and exact automatic new PB1 holding admission."""
        from .kr_new_holding_admission import refresh_pb1_balance_and_admit
        return refresh_pb1_balance_and_admit(self,read_balance=read_balance,
            capacity_per_symbol=new_holding_capacity_per_symbol)

    def retire_unarmed_pretrade_no_send(self,*,identity,symbol,attempt_id,client_key):
        # Verify the native linked outcome before invoking the existing strict
        # CREATED/no-journal primitive. The primitive rechecks all durable
        # claim, reservation, identity and external evidence under writer lock.
        row=self._linked(self._sell.outcomes,identity,attempt_id,self._writer_term)
        if (row is None or row["client_key"]!=client_key or symbol not in self._workset.pb1_holdings
                or identity.strategy_owner!="PB1" or symbol=="122630"):
            return "LOCAL_NO_SEND_SCOPE_UNPROVEN"
        proof=row["native_kr_proof"]
        try:
            if (not isinstance(proof,dict) or proof["kind"]!="KR_PB1_NATIVE_PROTECTION_V2"
                    or proof["symbol"]!=symbol or proof["action_key"]!=identity.action_key
                    or proof["cycle"]!=identity.lifecycle_id or proof["event_id"]!=row["identity"]
                    or proof["event_digest"]!=row["digest"] or proof["qty"]!=row["qty"]
                    or kr_proof_digest(proof)!=row["native_kr_proof_digest"]):
                return "LOCAL_NO_SEND_SCOPE_UNPROVEN"
        except (KeyError,ValueError,TypeError,AttributeError):
            return "LOCAL_NO_SEND_SCOPE_UNPROVEN"
        from .local_no_send import IsolatedLocalNoSend
        return IsolatedLocalNoSend(self._gateway).deny_pretrade(scope=self._scope,
            identity=identity,symbol=symbol,attempt_id=attempt_id,client_key=client_key,writer_term=self._writer_term)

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

    def review_close(self,*,expected_holdings,day_exit_symbols,broker_snapshot,original_orders):
        return inspect_final_order_close(self._gateway,scope=self._scope,
            expected_holdings=expected_holdings,day_exit_symbols=day_exit_symbols,buy_gate=self._cash_gate,
            broker_snapshot=broker_snapshot,original_orders=original_orders,
            close_cutoff=self._protection.window.market_close,reviewed_at=self._protection.clock())

    def dispatch_sell_fake(self,permit,transport,**proof):
        return self._sell_fence.dispatch_fake(permit,transport,**proof)

    def dispatch_buy_fake(self,permit,transport,**proof):
        return self._buy_fence.dispatch_fake(permit,transport,**proof)
