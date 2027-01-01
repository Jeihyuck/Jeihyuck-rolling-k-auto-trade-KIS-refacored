"""S06/S08: isolated atomic advisory-to-reservation handoff.

The queue may not acknowledge a sell decision before the native semantic claim
and physical reservation are durable. Transaction rollback preserves the original
advisory. A linked result is still not transport authority or broker ACK.
"""
from dataclasses import dataclass
from datetime import datetime
import sqlalchemy as sa
from .us_session_gate import SessionReservationExpired
from .native_quote_generation_fence import NativeQuoteGenerationFence,NativeGenerationExpired
from .kr_session_gate import IsolatedKRSessionGate,select_isolated_session_gate, advisory_fence_status
from .kr_pb1_native_proposal import KRProtectionProof,kr_proof_digest
from trader.execution_state import SemanticActionIdentity

from .decision_events import Lane
from .decision_payload import encode,event_identity
from .durable_decision_inbox import IsolatedDurableDecisionInbox,DurableDecisionClaim
from .reservation_gateway import IsolatedReservationGateway,WriterAcquisitionDeferred

_INITIAL_US_HARD_WRITER_TRY=object()


@dataclass(frozen=True)
class HandoffResult:
    status: str
    attempt_id: str


class _KRCanonicalHoldCASLost(RuntimeError):
    """A KR advisory may have completed concurrently; verify after rollback."""


class IsolatedDecisionReservationHandoff:
    def __init__(self,inbox,gateway, *, us_session_gate=None, kr_session_gate=None,native_quote_fence=None):
        if (not isinstance(inbox,IsolatedDurableDecisionInbox) or not isinstance(gateway,IsolatedReservationGateway)
                or inbox.engine is not gateway.engine):raise ValueError("same isolated engine required")
        if native_quote_fence is not None and type(native_quote_fence) is not NativeQuoteGenerationFence:
            raise ValueError("exact isolated native fence required")
        self._native_quote_fence=native_quote_fence
        self._session=select_isolated_session_gate(us_session_gate,kr_session_gate)
        self.inbox=inbox;self.gateway=gateway
        self.outcomes=sa.Table("cc_v4_iso_advisory_reservation",inbox.metadata,
          sa.Column("identity",sa.String(64),primary_key=True),
          sa.Column("digest",sa.String(64),nullable=False),
          sa.Column("action_key",sa.String(64),nullable=False),
          sa.Column("attempt_id",sa.String,nullable=False,unique=True),
          sa.Column("client_key",sa.String,nullable=False),
          sa.Column("qty",sa.Integer,nullable=False),
          sa.Column("native_kr_proof",sa.JSON),
          sa.Column("native_kr_proof_digest",sa.String(64)),
          sa.Column("native_quote_deadline",sa.String),
          sa.Column("native_quote_deadline_digest",sa.String(64)))
    def reserve_us_hard_stop(self, claim, *, holdings, position, evidence, now,
                             max_quote_age, native_price_field, prior_balance_denial_attempt_id=None, **reservation):
        """Re-evaluate a scoped hard stop before the atomic SELL handoff.

        The caller cannot supply a different quantity/action. Native order
        dispatch and any pending-sell recovery are still separate.
        """
        from .us_hard_stop_protection import evaluate_us_hard_stop
        blocked=lambda reason:HandoffResult(reason,reservation.get("attempt_id"))
        if not isinstance(claim,DurableDecisionClaim):
            return blocked("US_HARD_STOP_EVIDENCE_UNPROVEN")
        try:
            decision=evaluate_us_hard_stop(claim.item,holdings=holdings,position=position,
                evidence=evidence,now=now,max_quote_age=max_quote_age,native_price_field=native_price_field)
        except (ValueError,TypeError,ArithmeticError):
            return blocked("US_HARD_STOP_EVIDENCE_UNPROVEN")
        if decision.sell_qty<=0:
            return blocked("US_HARD_STOP_NOT_TRIGGERED")
        identity=reservation.get("identity")
        if (not isinstance(identity,SemanticActionIdentity)
                or identity.action!="SELL:HARD_STOP_FULL_EXIT"
                or identity.action_instance is not None
                or identity.lifecycle_id!=position["position_cycle_id"]
                or "qty" in reservation):
            return blocked("US_HARD_STOP_ACTION_MISMATCH")
        deadline=min(claim.item.event.source_at,claim.item.event.observed_at)+max_quote_age
        rearm=None
        if prior_balance_denial_attempt_id is not None:
            from .balance_denial_rearm import NativeHardStopRearm
            rearm=NativeHardStopRearm(prior_balance_denial_attempt_id,claim,self.inbox,self.outcomes,decision,deadline)
        return self.reserve_then_complete(claim,qty=decision.sell_qty,_balance_denial_rearm=rearm,
            _native_quote_deadline=deadline,_us_hard_stop_advisory=decision,_initial_us_hard_writer_try=_INITIAL_US_HARD_WRITER_TRY if rearm is None else None,**reservation)

    def reserve_us_soft_stop(self, claim, *, holdings, position, evidence, now,
                             max_quote_age, native_price_field, risk_witness, **reservation):
        from .us_soft_stop_protection import evaluate_us_soft_stop
        blocked=lambda reason:HandoffResult(reason,reservation.get("attempt_id"))
        if not isinstance(claim,DurableDecisionClaim):
            return blocked("US_SOFT_STOP_EVIDENCE_UNPROVEN")
        try:
            decision=evaluate_us_soft_stop(claim.item,holdings=holdings,position=position,
                evidence=evidence,now=now,max_quote_age=max_quote_age,native_price_field=native_price_field,
                risk_witness=risk_witness)
        except (ValueError,TypeError,ArithmeticError,KeyError):
            return blocked("US_SOFT_STOP_EVIDENCE_UNPROVEN")
        if decision.sell_qty<=0:
            return blocked("US_SOFT_STOP_NOT_TRIGGERED")
        identity=reservation.get("identity")
        if (not isinstance(identity,SemanticActionIdentity)
                or identity.action!="SELL:"+decision.action.upper()
                or identity.action_instance is not None
                or identity.lifecycle_id!=position["position_cycle_id"]
                or "qty" in reservation or "_prior_soft_fill" in reservation):
            return blocked("US_SOFT_STOP_ACTION_MISMATCH")
        prior=(decision.prior_client_key,decision.prior_filled_qty) if decision.prior_client_key else None
        return self.reserve_then_complete(claim,qty=decision.sell_qty,_prior_soft_fill=prior,
            _native_quote_deadline=min(claim.item.event.source_at,claim.item.event.observed_at)+max_quote_age,**reservation)

    def reserve_then_complete(self,claim,*,identity,attempt_id,client_order_key,qty,writer_term,
                              custody_snapshot_id,verified_fresh_custody,_prior_soft_fill=None,_kr_native_proof=None,_kr_stage_guard=None,_native_quote_deadline=None,_tqqq_exit_proof=None,_us_runner_proof=None,_balance_denial_rearm=None,
                              _kr_balance_denial_prior=None,_us_hard_stop_advisory=None,_initial_us_hard_writer_try=None):
        blocked=lambda reason:HandoffResult(reason,attempt_id)
        if (not isinstance(identity,SemanticActionIdentity) or not isinstance(claim,DurableDecisionClaim) or claim.lane not in (Lane.PB1_PROTECTION,Lane.INFINITE_PROTECTION)
                or claim.item.quote is None or claim.scope!=claim.item.event.scope
                or claim.item.lane is not claim.lane or event_identity(claim.item)!=claim.identity):
            return blocked("ADVISORY_IDENTITY_UNPROVEN")
        from .us_runner_stage_ledger import is_runner_action
        native_runner=is_runner_action(identity)
        if native_runner or _us_runner_proof is not None:
            from .us_runner_native_proposal import USRunnerProof,runner_client_key
            from .us_session_gate import IsolatedUSSessionGate
            if (not native_runner or type(_us_runner_proof) is not USRunnerProof
                    or _us_runner_proof.identity!=identity or _us_runner_proof.scope!=claim.scope
                    or _us_runner_proof.symbol!=claim.item.event.symbol or _us_runner_proof.qty!=qty
                    or _us_runner_proof.event_id!=claim.identity or _us_runner_proof.event_digest!=encode(claim.item)[1]
                    or client_order_key!=runner_client_key(identity) or claim.lane is not Lane.PB1_PROTECTION
                    or not isinstance(self._session,IsolatedUSSessionGate)
                    or _tqqq_exit_proof is not None or _kr_native_proof is not None or _prior_soft_fill is not None):
                return blocked("US_RUNNER_NATIVE_PROOF_REQUIRED")
        if _tqqq_exit_proof is not None:
            from .tqqq_exit_ledger import TQQQExitProof
            if (type(_tqqq_exit_proof) is not TQQQExitProof or _tqqq_exit_proof.identity!=identity
                    or _tqqq_exit_proof.scope!=claim.scope or _tqqq_exit_proof.qty!=qty or _tqqq_exit_proof.event_id!=claim.identity
                    or _tqqq_exit_proof.event_digest!=encode(claim.item)[1] or claim.lane is not Lane.INFINITE_PROTECTION
                    or _kr_native_proof is not None or _prior_soft_fill is not None):return blocked("TQQQ_NATIVE_EXIT_PROOF_UNPROVEN")
        # The original account/owner/lifecycle proof stays in native gateway.
        expected_owner=("PB1" if claim.scope.market=="KR" else "US_STANDARD") if claim.lane is Lane.PB1_PROTECTION else ("KR_INFINITE" if claim.scope.market=="KR" else "TQQQ_INFINITE")
        if identity.strategy_owner!=expected_owner:return blocked("ADVISORY_OWNER_MISMATCH")
        k=self.inbox.key(claim.scope,claim.lane);p,digest=encode(claim.item)
        if _kr_native_proof is not None:
            if (not isinstance(self._session,IsolatedKRSessionGate)
                    or not isinstance(_kr_native_proof,KRProtectionProof)
                    or _kr_native_proof.identity!=identity
                    or _kr_native_proof.symbol!=claim.item.event.symbol
                    or _kr_native_proof.event_id!=claim.identity
                    or _kr_native_proof.event_digest!=digest or _kr_native_proof.qty!=qty
                    or _prior_soft_fill is not None):
                return blocked("KR_NATIVE_ADVISORY_PROOF_MISMATCH")
        if _kr_native_proof is not None:
            from .kr_infinite_protection import KRInfiniteProtectionProof, ACTION as KR_INF_ACTION, FINAL_ACTION as KR_INF_FINAL, REASONS as KR_INF_REASONS
            from trader.kr.pb1_stability import normalize_sell_reason_family
            stage=_kr_native_proof.stage
            if isinstance(_kr_native_proof,KRInfiniteProtectionProof):
                if (claim.lane is not Lane.INFINITE_PROTECTION or identity.strategy_owner!="KR_INFINITE"
                        or identity.action not in (KR_INF_ACTION,KR_INF_FINAL) or identity.action_instance is not None
                        or _kr_native_proof.symbol!="122630" or _kr_native_proof.order_type!="MARKET"
                        or _kr_native_proof.contract_sha is not None or _kr_stage_guard is not None
                        or (identity.action==KR_INF_ACTION and (stage!="KR_INFINITE_INITIAL_EXIT"
                            or _kr_native_proof.reason not in KR_INF_REASONS or _kr_native_proof.prior_exit_digest is not None))
                        or (identity.action==KR_INF_FINAL and (stage!="KR_INFINITE_FINAL_EXIT"
                            or _kr_native_proof.reason!="TAKE_PROFIT_TP2"
                            or not isinstance(_kr_native_proof.prior_exit_digest,str)
                            or len(_kr_native_proof.prior_exit_digest)!=64))):
                    return blocked("KR_NATIVE_ADVISORY_PROOF_MISMATCH")
            else:
                if identity.strategy_owner!="PB1" or claim.lane is not Lane.PB1_PROTECTION or _kr_native_proof.symbol=="122630":
                    return blocked("KR_NATIVE_ADVISORY_PROOF_MISMATCH")
                if identity.action!=f"SELL:{normalize_sell_reason_family(_kr_native_proof.reason)}:{stage}":
                    return blocked("KR_NATIVE_ADVISORY_PROOF_MISMATCH")
                is_tp=stage in ("KR_US_TP1","KR_US_TP2","KR_US_TP3","KR_US_PROFIT_DEFENSE_PARTIAL","KR_US_RUNNER_FINAL")
                if (is_tp and (_kr_native_proof.reason!="KR_TAKE_PROFIT_"+stage.removeprefix("KR_US_")
                               or _kr_native_proof.contract_sha is None or _kr_stage_guard is None)
                        or not is_tp and (_kr_native_proof.reason.startswith("KR_TAKE_PROFIT_")
                            or _kr_native_proof.contract_sha is not None or _kr_stage_guard is not None)):
                    return blocked("KR_NATIVE_ADVISORY_PROOF_MISMATCH")
        if _kr_stage_guard is not None or (_kr_native_proof is not None and _kr_native_proof.contract_sha is not None):
            from .kr_tp_stage_ledger import KRStageGuard
            if (not isinstance(_kr_stage_guard,KRStageGuard) or _kr_native_proof is None
                    or _kr_native_proof.contract_sha!=_kr_stage_guard.contract_sha
                    or _kr_native_proof.stage_ledger_digest!=_kr_stage_guard.digest
                    or _kr_native_proof.native_lifecycle_id!=_kr_stage_guard.native_lifecycle
                    or _kr_native_proof.portfolio_epoch_id!=_kr_stage_guard.portfolio_epoch
                    or _kr_native_proof.stage!="KR_US_"+_kr_stage_guard.next_stage
                    or _kr_stage_guard.outcomes is not self.outcomes or _kr_stage_guard.events is not self.inbox.events):
                return blocked("KR_NATIVE_ADVISORY_PROOF_MISMATCH")
        if _kr_balance_denial_prior is not None:
            from .balance_denial_rearm import NativeHardStopRearm,NativeKRTpRearm
            if _balance_denial_rearm is not None or type(_kr_native_proof) is not KRProtectionProof:
                return blocked("BALANCE_REARM_PROOF_UNPROVEN")
            try:
                rearm_type=NativeKRTpRearm if _kr_stage_guard is not None else NativeHardStopRearm
                _balance_denial_rearm=rearm_type(_kr_balance_denial_prior,claim,self.inbox,self.outcomes,
                    _kr_native_proof,datetime.fromisoformat(_kr_native_proof.quote_deadline))
            except (ValueError,TypeError,AttributeError):return blocked("BALANCE_REARM_PROOF_UNPROVEN")
        if _balance_denial_rearm is not None:
            from .balance_denial_rearm import NativeHardStopRearm,NativeKRTpRearm
            if (type(_balance_denial_rearm) not in (NativeHardStopRearm,NativeKRTpRearm)
                    or ((type(_balance_denial_rearm) is NativeKRTpRearm) != (_kr_stage_guard is not None))
                    or _balance_denial_rearm.claim!=claim or _balance_denial_rearm.inbox is not self.inbox
                    or _balance_denial_rearm.outcomes is not self.outcomes or self._session is None
                    or claim.scope.market=="KR" and _balance_denial_rearm.native_proof!=_kr_native_proof
                    or claim.scope.market=="US" and _balance_denial_rearm.quote_deadline!=_native_quote_deadline):
                return blocked("BALANCE_REARM_PROOF_UNPROVEN")
        native_deadline=None
        if _balance_denial_rearm is not None or native_runner or self._native_quote_fence is not None and self._native_quote_fence.applies(claim.item.event):
            try:
                native_deadline=datetime.fromisoformat(_us_runner_proof.quote_deadline) if native_runner else datetime.fromisoformat(_kr_native_proof.quote_deadline) if _kr_native_proof is not None else _native_quote_deadline
                if not isinstance(native_deadline,datetime) or native_deadline.tzinfo is None or native_deadline.utcoffset() is None or self._session is None:
                    return blocked("NATIVE_QUOTE_DEADLINE_UNPROVEN")
            except (ValueError,TypeError,AttributeError):return blocked("NATIVE_QUOTE_DEADLINE_UNPROVEN")
        def native_current():
            if self._native_quote_fence is not None and not self._native_quote_fence.current(claim.item.event):return False
            return native_deadline is None or claim.item.event.observed_at<=self._session.clock()<=native_deadline
        deadline_text=native_deadline.isoformat() if native_deadline is not None else None
        deadline_digest=NativeQuoteGenerationFence.deadline_digest(claim.identity,digest,identity.action_key,attempt_id,deadline_text) if deadline_text is not None else None
        if not native_current():return blocked("NATIVE_QUOTE_GENERATION_FENCED")
        native_payload=_kr_native_proof.payload() if _kr_native_proof is not None else None
        native_digest=kr_proof_digest(native_payload) if native_payload is not None else None
        if self._session is not None and not self._session.allows_item(claim.item):return blocked(advisory_fence_status(self._session))
        try:
            with self.inbox.engine.begin() as c:
                owner=self.inbox._lock(c,k)
                if owner is None or owner["term"]!=claim.term:return blocked("ADVISORY_TERM_STALE")
                e=self.inbox.events
                event=c.execute(sa.select(e).where(e.c.lane_key==k,e.c.identity==claim.identity)).mappings().one_or_none()
                if event is None or event["digest"]!=digest or event["payload"]!=p or event["symbol"]!=claim.item.event.symbol:return blocked("ADVISORY_PAYLOAD_MISMATCH")
                old=c.execute(sa.select(self.outcomes).where(self.outcomes.c.identity==claim.identity)).mappings().one_or_none()
                if old is not None:
                    if event["state"]=="DONE" and all(old[k]==v for k,v in dict(digest=digest,action_key=identity.action_key,attempt_id=attempt_id,client_key=client_order_key,qty=qty,native_kr_proof=native_payload,native_kr_proof_digest=native_digest,native_quote_deadline=deadline_text,native_quote_deadline_digest=deadline_digest).items()):
                        if native_runner:
                            table=self.gateway.us_runner_proofs
                            prior=c.execute(sa.select(table.c.payload).where(table.c.attempt_id==attempt_id)).scalar_one_or_none()
                            if prior!=_us_runner_proof.payload():return blocked("ADVISORY_OUTCOME_CONFLICT")
                        if _tqqq_exit_proof is not None:
                            table=self.gateway.tqqq_exit_proofs
                            prior=c.execute(sa.select(table.c.payload).where(table.c.attempt_id==attempt_id)).scalar_one_or_none()
                            if prior!=_tqqq_exit_proof.payload():return blocked("ADVISORY_OUTCOME_CONFLICT")
                        return blocked("ALREADY_LINKED_NO_DISPATCH")
                    return blocked("ADVISORY_OUTCOME_CONFLICT")
                if event["state"]!="CLAIMED" or event["token"]!=claim.token or event["term"]!=claim.term:
                    return blocked("ADVISORY_CLAIM_STALE")
                if self._session is not None and not self._session.allows_item(claim.item):return blocked(advisory_fence_status(self._session))
                if not native_current():return blocked("NATIVE_QUOTE_GENERATION_FENCED")
                # Exact ordinary initial hard-stop only. Do not wait on
                # account writer while owning the global advisory lane.
                # All dedicated/other strategy and rearm paths stay as before.
                try_writer=(claim.lane is Lane.PB1_PROTECTION and _balance_denial_rearm is None
                    and _kr_balance_denial_prior is None and _prior_soft_fill is None
                    and _kr_stage_guard is None and _tqqq_exit_proof is None and _us_runner_proof is None
                    and ((claim.scope.market=="KR" and identity.strategy_owner=="PB1"
                        and type(_kr_native_proof) is KRProtectionProof
                        and _kr_native_proof.reason=="EXIT_HARD_STOP" and _kr_native_proof.stage=="FULL_EXIT"
                        and identity.action=="SELL:HARD_STOP:FULL_EXIT")
                      or (claim.scope.market=="US" and identity.strategy_owner=="US_STANDARD"
                        and _initial_us_hard_writer_try is _INITIAL_US_HARD_WRITER_TRY
                        and identity.action=="SELL:HARD_STOP_FULL_EXIT")))
                result=self.gateway.reserve_sell(scope=claim.scope,identity=identity,symbol=claim.item.event.symbol,
                    attempt_id=attempt_id,client_order_key=client_order_key,qty=qty,writer_term=writer_term,
                    custody_snapshot_id=custody_snapshot_id,verified_fresh_custody=verified_fresh_custody,_prior_soft_fill=_prior_soft_fill,_conn=c,
                    _kr_expected_custody=(_kr_native_proof.holding,_kr_native_proof.orderable) if _kr_native_proof is not None else None,
                    _kr_stage_guard=_kr_stage_guard,
                    _kr_infinite_proof=_kr_native_proof if _kr_native_proof is not None
                        and identity.strategy_owner=="KR_INFINITE" else None,
                    _kr_infinite_stage_tables=(self.outcomes,self.inbox.events) if _kr_native_proof is not None
                        and identity.strategy_owner=="KR_INFINITE" else None,
                    _tqqq_exit_proof=_tqqq_exit_proof,_tqqq_stage_tables=(self.outcomes,self.inbox.events) if _tqqq_exit_proof is not None else None,
                    _us_runner_proof=_us_runner_proof,_us_runner_stage_tables=(self.outcomes,self.inbox.events) if native_runner else None,
                    _account_balance_clock=self._session.clock if self._session is not None else None,
                    _balance_denial_rearm=_balance_denial_rearm,**({"_try_writer":True} if try_writer else {}))
                if result.status!="RESERVED_NOT_DISPATCH_AUTHORIZED":
                    if (result.status=="CUSTODY_UNPROVEN" and _us_hard_stop_advisory is not None
                            and _balance_denial_rearm is None and _prior_soft_fill is None and _kr_native_proof is None
                            and _tqqq_exit_proof is None and _us_runner_proof is None
                            and self._native_quote_fence is not None and native_deadline is not None
                            and native_current() and self._session.allows_item(claim.item)):
                        from .us_urgent_balance_denial import retire_expired_urgent_advisory
                        if retire_expired_urgent_advisory(c,self,claim,event,identity,attempt_id,client_order_key,qty,
                                writer_term,custody_snapshot_id,_us_hard_stop_advisory):
                            if not native_current():raise NativeGenerationExpired()
                            if not self._session.allows_item(claim.item):raise SessionReservationExpired()
                    return blocked(result.status)
                if not native_current():raise NativeGenerationExpired()
                if self._session is not None and not self._session.allows_item(claim.item):raise SessionReservationExpired()
                c.execute(self.outcomes.insert().values(identity=claim.identity,digest=digest,action_key=identity.action_key,
                    attempt_id=attempt_id,client_key=client_order_key,qty=qty,native_kr_proof=native_payload,native_kr_proof_digest=native_digest,native_quote_deadline=deadline_text,native_quote_deadline_digest=deadline_digest))
                done=c.execute(e.update().where(e.c.id==event["id"],e.c.state=="CLAIMED",e.c.token==claim.token,
                    e.c.term==claim.term).values(state="DONE",token=None,term=None))
                if done.rowcount!=1:
                    if claim.scope.market=="KR" and claim.lane is Lane.PB1_PROTECTION:
                        raise _KRCanonicalHoldCASLost("advisory acknowledgement lost; roll back reservation")
                    raise RuntimeError("advisory acknowledgement lost; roll back reservation")
                if self._session is not None and not self._session.allows_item(claim.item):raise SessionReservationExpired()
                if not native_current():raise NativeGenerationExpired()
                return blocked("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED")
        except WriterAcquisitionDeferred:
            # engine.begin already rolled back; no economic result.
            from .owned_writer_defer import note
            note(self,claim,identity,attempt_id,client_order_key,writer_term,native_deadline)
            return blocked("DEFERRED_WRITER_CONTENTION")
        except _KRCanonicalHoldCASLost:
            # The economic transaction is already rolled back. A lane-free
            # optional KR HOLD may have won this exact event's CAS while the
            # SELL waited for the account writer. Only its immutable native
            # proof and absence of any linked outcome make this a benign
            # stale claim. Contradictory/missing evidence still raises.
            from .kr_native_hold_health import valid_native_threshold_hold
            buy=self.inbox.metadata.tables.get("cc_v4_iso_buy_advisory")
            if buy is None:raise
            with self.inbox.engine.connect() as c:
                final=c.execute(sa.select(e).where(e.c.id==event["id"],e.c.lane_key==k,
                    e.c.identity==claim.identity,e.c.symbol==claim.item.event.symbol,
                    e.c.state=="NO_ORDER",e.c.token.is_(None),e.c.term.is_(None),
                    e.c.urgent_hard.is_(False),e.c.digest==digest,e.c.payload==p,
                    ~sa.exists(sa.select(self.outcomes.c.identity).where(self.outcomes.c.identity==claim.identity)),
                    ~sa.exists(sa.select(buy.c.identity).where(buy.c.identity==claim.identity))
                    )).mappings().one_or_none()
                if final is not None and valid_native_threshold_hold(final["coverage_proof"],final["coverage_digest"],
                        claim,writer_term,final["no_order_reason"],digest):
                    return blocked("ADVISORY_CLAIM_STALE")
            raise
        except NativeGenerationExpired:
            return blocked("NATIVE_QUOTE_GENERATION_FENCED")
        except SessionReservationExpired:
            return blocked(advisory_fence_status(self._session))
