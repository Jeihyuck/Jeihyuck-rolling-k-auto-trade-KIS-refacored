"""Isolated prepared US session boundary: restore, bind, and run existing lanes.

No real source authentication, supervisor or broker transport is added here.
PREP commitments must be retained independently of the stored payload.
"""
import re
import sqlalchemy as sa
from trader.us.pb1.us_explain import normalize_us_entry_style
from dataclasses import replace
from .decision_events import Lane
from .us_session_runtime import ClaimOutcome

from .buy_risk_preio import BuyRiskPreIOProof
from .decision_reservation_handoff import HandoffResult
from .durable_us_prep import IsolatedUSPrepJournal
from .holding_ownership import HoldingProof, build_verified_workset
from .us_entry_policy import evaluate_us_frozen_entry_policy
from .us_session_runtime import IsolatedUSSessionRuntime


class IsolatedPreparedUSSessionRuntime(IsolatedUSSessionRuntime):
    """Versioned PREP eligibility and current ownership, not order authority."""
    def __init__(self, *, gateway,cash_gate,window,holdings,prep_journal,commitments,
                 clock,writer_term,protection_window=None,infinite_entry_candidates=frozenset()):
        if (not isinstance(prep_journal,IsolatedUSPrepJournal)
                or prep_journal.engine is not gateway.engine
                or not isinstance(holdings,HoldingProof) or holdings.scope!=window.scope
                or holdings.account_proven is not True):
            raise ValueError("one isolated US account and verified holding proof required")
        frozen=None
        expected_fields={"expected_scope","expected_generation","expected_digest",
                         "expected_source_digest","expected_native_lock_digest"}
        scoped_fields=expected_fields|{"expected_ranked_source_digest","expected_original_daily_digest"}
        if commitments is not None:
            try:
                if (type(commitments) is not dict or set(commitments) not in (expected_fields,scoped_fields)
                        or commitments["expected_scope"]!=window.scope):
                    raise ValueError("expected PREP commitments required")
                if set(commitments)==scoped_fields and any(type(commitments[k]) is not str
                        or not re.fullmatch(r"[0-9a-f]{64}",commitments[k])
                        for k in ("expected_ranked_source_digest","expected_original_daily_digest")):
                    raise ValueError("both scoped PREP source commitments required")
                frozen=prep_journal.restore(**commitments)
            except (ValueError,TypeError,KeyError,sa.exc.SQLAlchemyError):
                # No inferred entry workset on missing, stale or corrupt PREP.
                # Native verified holdings are independent of this advisory source.
                frozen=None
        self._prepared=frozen
        verified=build_verified_workset(holdings,frozen.selection.entry_lock if frozen else None)
        self._prep_state=(verified.prep_result.prep_state if frozen or commitments is None
                          else "PREP_UNVERIFIED_OBSERVATION_EMPTY")
        verified=replace(verified,prep_result=replace(verified.prep_result,
            workset=replace(verified.prep_result.workset,infinite_entry_candidates=infinite_entry_candidates)))
        self._verified_workset=verified
        super().__init__(gateway=gateway,cash_gate=cash_gate,window=window,
            workset=verified.prep_result.workset,clock=clock,writer_term=writer_term,
            protection_window=protection_window)
        from .us_prepared_protection import IsolatedPreparedUSProtectionGate
        self._prepared_protection=IsolatedPreparedUSProtectionGate(self)
        self._buy._prepared_protection=self._prepared_protection
        self._buy_fence._prepared_protection=self._prepared_protection

    @property
    def prep_state(self):
        return self._prep_state

    @property
    def frozen_prep(self):
        return self._prepared

    @property
    def verified_workset(self):
        return self._verified_workset

    def bind_entry_policy(self,policy):
        """Return a new mapping with the exact journal selection; reject conflict."""
        if self._prepared is None or type(policy) is not dict:
            return None
        selection=self._prepared.selection
        if (("prep_lock" in policy and policy["prep_lock"]!=selection.entry_lock)
                or ("atr_selection" in policy and policy["atr_selection"]!=selection)):
            return None
        if self._prepared.ranked_source_digest is not None:
            # Only the new exact scoped producer binds the actual original
            # rank-score values; explicit legacy V1 paths remain separate.
            candidate=policy.get("candidate")
            contract=policy.get("prep_contract")
            if type(candidate) is not dict or type(contract) is not dict:
                return None
            row=next((r for r in self._prepared.native_score_rows if r[0]==candidate.get("symbol")),None)
            if (row is None or type(candidate.get("score_final")) not in (int,float)
                    or type(candidate.get("trend_score")) not in (int,float)
                    or (candidate.get("score_final"),candidate.get("trend_score"),candidate.get("theme_cluster"))!=row[1:4]
                    or type(candidate.get("entry_style")) is not str
                    or normalize_us_entry_style(candidate["entry_style"])!=row[4]
                    or contract.get("market_regime")!=self._prepared.native_market_regime):
                return None
        return policy|{"prep_lock":selection.entry_lock,"atr_selection":selection}

    def reserve_verified_entry(self,claim,*,policy,**inputs):
        bound=self.bind_entry_policy(policy)
        if bound is None:
            return HandoffResult("US_PREP_JOURNAL_COMMITMENT_UNPROVEN",inputs.get("attempt_id"))
        return super().reserve_verified_entry(claim,policy=bound,**inputs)

    def arm_buy(self,*,prep_policy=None,entry_style=None,**inputs):
        """Require exact journal-bound native risk admission on ordinary BUY.
        
        Re-evaluation is only at an actual candidate's final arm, not on each
        minute or on a held lot's protection. The existing fence still checks
        exact durable admission, cash, custody, generation and single-use permit.
        TQQQ retains its separate existing native BUY contract.
        """
        ident=inputs.get("identity")
        if getattr(ident,"strategy_owner",None)=="US_STANDARD":
            bound=self.bind_entry_policy(prep_policy)
            proof=inputs.get("risk_proof")
            symbol=inputs.get("symbol")
            if (bound is None or not isinstance(proof,BuyRiskPreIOProof)
                    or symbol not in self._workset.entry_candidates):
                return None
            try:
                reason,_,admission=evaluate_us_frozen_entry_policy(scope=self._scope,symbol=symbol,
                    style=entry_style,now=self._gate.clock(),final_qty=proof.qty,**bound)
                if reason!="US_NATIVE_POLICY_ADVISORY_ALLOWED" or admission!=proof.admission:
                    return None
            except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):
                return None
        return super().arm_buy(**inputs)

    def observe_legacy_pb1_hard_stop(self,**inputs):
        """Read-only V2 carry input, separate from executable PB1 roster."""
        from .us_legacy_v2_observation import observe_legacy_hard_stop
        return observe_legacy_hard_stop(self,**inputs)

    def activate_settled_pb1_holding(self,**inputs):
        from .us_prepared_roster import activate_settled_pb1_holding
        return activate_settled_pb1_holding(self,**inputs)

    def claim_next(self,lane,*,term):
        if lane is not Lane.PB1_PROTECTION:
            return super().claim_next(lane,term=term)
        gate=self._protection_gate
        if not gate.window.allows(self._scope,lane,gate.clock()):
            return ClaimOutcome("SESSION_FENCED")
        claim=self._inbox.claim_next_pb1_symbol(self._scope,term=term,
            allowed_symbols=self._workset.pb1_holdings)
        if claim is None:return ClaimOutcome("EMPTY_OR_BUSY")
        if gate.prior_session_item(claim.item):
            retired=self._inbox.expire_prior_us_session(claim,gate)
            return ClaimOutcome("PRIOR_SESSION_EXPIRED" if retired else "STALE_CLAIM")
        if not self._valid_claim(claim):
            self._inbox.finish(claim,retry=True)
            return ClaimOutcome("SESSION_OR_WORKSET_FENCED")
        return ClaimOutcome("CLAIMED",claim)
