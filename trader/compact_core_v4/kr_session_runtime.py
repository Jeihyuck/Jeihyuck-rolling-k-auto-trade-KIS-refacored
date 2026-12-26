"""KR independent day-protection and entry-window runtime, isolated fake only.

One shared account writer and durable claims/reservations. PB1 native hard/
soft-stop and first staged TP are evaluated before the common handoff.
Later TP/runner, additional native protective reasons and KODEX policy need
their exact independent producers. This is not a live scheduler or adapter.
"""
from dataclasses import dataclass
from datetime import datetime
from hashlib import sha256
import sqlalchemy as sa

from trader.execution_state import SemanticActionIdentity
from .decision_events import Lane,DecisionWorkset,route_event
from .durable_decision_inbox import IsolatedDurableDecisionInbox,DurableDecisionClaim
from .reservation_gateway import IsolatedReservationGateway
from .buy_cash_gate import IsolatedBuyCashGate
from .decision_reservation_handoff import IsolatedDecisionReservationHandoff,HandoffResult
from .buy_decision_handoff import IsolatedBuyDecisionHandoff
from .kr_session_gate import IsolatedKRSessionGate,KRSessionWindow
from .kr_pb1_native_proposal import propose_pb1_protection,kr_proof_digest
from .preio_fence import IsolatedPreIOFence
from .buy_preio_fence import IsolatedBuyPreIOFence
from .kr_ack_evidence import KRSubmitIntent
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
                or workset.infinite_holdings-frozenset({"122630"})
                or type(writer_term) is not int or writer_term<1):
            raise ValueError("one isolated KR account, protection window and verified entry window required")
        self._scope,self._workset,self._writer_term=workset.scope,workset,writer_term
        self._protection=IsolatedKRSessionGate(protection_window,clock)
        self._entry=IsolatedKRSessionGate(entry_window or protection_window,clock)
        self._inbox=IsolatedDurableDecisionInbox(gateway.engine)
        self._sell=IsolatedDecisionReservationHandoff(self._inbox,gateway,kr_session_gate=self._protection)
        self._buy=IsolatedBuyDecisionHandoff(self._inbox,cash_gate,kr_session_gate=self._entry)
        self._sell_fence=IsolatedPreIOFence(gateway,kr_session_gate=self._protection)
        self._buy_fence=IsolatedBuyPreIOFence(cash_gate,kr_session_gate=self._entry)
        self.receipts=IsolatedKRReceiptRuntime(scope=self._scope,gateway=gateway,cash_gate=cash_gate,
            decision_inbox=self._inbox,sell_outcomes=self._sell.outcomes)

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
        gate=self._gate(lane)
        if not gate.window.allows(self._scope,lane,gate.clock()):return KRClaimOutcome("SESSION_FENCED")
        # The independent KODEX lane is intentionally not consumed by PB1.
        if lane is Lane.INFINITE_PROTECTION:return KRClaimOutcome("KR_INFINITE_OWNER_ROUTE_REQUIRED")
        claim=(self._inbox.claim_next_pb1_symbol(self._scope,term=term)
               if lane is Lane.PB1_PROTECTION else self._inbox.claim_next(self._scope,lane,term=term))
        if claim is None:return KRClaimOutcome("EMPTY_OR_BUSY")
        if gate.prior_session_item(claim.item):
            retired=self._inbox.expire_prior_kr_session(claim,gate)
            return KRClaimOutcome("PRIOR_SESSION_EXPIRED" if retired else "STALE_CLAIM")
        if not self._valid_claim(claim):
            self._inbox.finish(claim,retry=True)
            return KRClaimOutcome("SESSION_OR_WORKSET_FENCED")
        return KRClaimOutcome("CLAIMED",claim)

    def takeover_lane(self,lane,*,prior_term,new_term,isolated_owner_stopped):
        gate=self._gate(lane)
        if not gate.window.allows(self._scope,lane,gate.clock()):return False
        return self._inbox.takeover(self._scope,lane,prior_term=prior_term,new_term=new_term,
                                   isolated_owner_stopped=isolated_owner_stopped)

    def reserve_pb1_protection(self,claim,*,attempt_id,client_order_key,writer_term,
                               custody_snapshot_id,verified_fresh_custody,**native):
        out=lambda status,proof=None:KRProtectionOutcome(status,attempt_id,
            proof.identity if proof is not None else None,proof.qty if proof is not None else 0)
        if (not self._valid_claim(claim) or claim.lane is not Lane.PB1_PROTECTION
                or writer_term!=self._writer_term or "now" in native or "identity" in native or "qty" in native):
            return out("KR_RUNTIME_FENCED")
        try:proposal=propose_pb1_protection(claim.item,now=self._protection.clock(),**native)
        except (ValueError,TypeError,ArithmeticError,KeyError):return out("KR_NATIVE_PROTECTION_UNPROVEN")
        if proposal.proof is None:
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
            _kr_native_proof=proof)
        if result.status in ("KR_NATIVE_UNRESOLVED_SELL","KR_NATIVE_CUSTODY_CHANGED","CUSTODY_UNPROVEN",
                            "FILL_EVIDENCE_PENDING","SEMANTIC_CLAIM_BLOCKED","INSUFFICIENT_UNRESERVED_CUSTODY"):
            # Only the advisory is retired. The pending broker/order proof
            # still fences this symbol and never blocks other symbols.
            if not self._inbox.finish_kr_protection_no_order(claim,result.status):
                return out("KR_ADVISORY_CLAIM_STALE")
        return out(result.status,proof if result.status in
                   ("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED","ALREADY_LINKED_NO_DISPATCH") else None)

    def reserve_verified_entry(self,claim,**inputs):
        if (not self._valid_claim(claim) or claim.lane is not Lane.ENTRY
                or claim.item.event.symbol in self._workset.pb1_holdings|self._workset.infinite_holdings
                or inputs.get("writer_term")!=self._writer_term or "now" in inputs):
            return HandoffResult("KR_RUNTIME_FENCED",inputs.get("attempt_id"))
        return self._buy.reserve_kr_ws_verified_advisory(claim,now=self._entry.clock(),**inputs)

    def _linked(self,table,identity,attempt_id,writer_term):
        if (not isinstance(identity,SemanticActionIdentity) or writer_term!=self._writer_term
                or identity.env!="practice" or identity.market!="KR"
                or identity.account_id!=sha256(self._scope.account.encode()).hexdigest()
                or identity.trade_date!=self._scope.trading_date or identity.trading_epoch_id!=self._scope.epoch):
            return None
        e=self._inbox.events
        lane=Lane.PB1_PROTECTION if table is self._sell.outcomes else Lane.ENTRY
        with self._inbox.engine.connect() as c:
            return c.execute(sa.select(table).select_from(table.join(e,e.c.identity==table.c.identity)).where(
                table.c.attempt_id==attempt_id,table.c.action_key==identity.action_key,
                e.c.state=="DONE",e.c.digest==table.c.digest,
                e.c.lane_key==self._inbox.key(self._scope,lane))).mappings().one_or_none()

    def arm_sell(self,*,identity,symbol,attempt_id,writer_term,custody_snapshot_id,verified_fresh_quote):
        row=self._linked(self._sell.outcomes,identity,attempt_id,writer_term)
        if row is None or symbol not in self._workset.pb1_holdings or identity.strategy_owner!="PB1":return None
        proof=row["native_kr_proof"]
        if (not isinstance(proof,dict) or proof.get("kind")!="KR_PB1_NATIVE_INITIAL_V1"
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

    def arm_buy(self,**inputs):
        if "scope" in inputs or "risk_now" in inputs:return None
        row=self._linked(self._buy.outcomes,inputs.get("identity"),inputs.get("attempt_id"),inputs.get("writer_term"))
        if row is None or not isinstance(row["native_evidence"],str) or len(row["native_evidence"])!=64 or any(
                c not in "0123456789abcdef" for c in row["native_evidence"]):return None
        return self._buy_fence.arm(scope=self._scope,**inputs)

    def dispatch_sell_fake(self,permit,transport,**proof):
        return self._sell_fence.dispatch_fake(permit,transport,**proof)

    def dispatch_buy_fake(self,permit,transport,**proof):
        return self._buy_fence.dispatch_fake(permit,transport,**proof)
