"""Isolated S08: persist entry outcome and native BUY cash claim atomically.

A bound completed-minute event is advisory, not entry policy or dispatch
permission. Caller still supplies verified strategy eligibility and cash proof;
no actual broker, production state or automatic retry is connected.
"""
from datetime import datetime, timedelta
from decimal import Decimal
import hashlib
import sqlalchemy as sa
from .us_session_gate import SessionReservationExpired
from .us_prepared_protection import PreparedProtectionUnproven
from .native_quote_generation_fence import NativeQuoteGenerationFence,NativeGenerationExpired
from .native_minute_source_debt_diagnostic import SourceDebtUnproven,_Witness,scope_mode_present,source_evidence
from contextlib import nullcontext
from .kr_session_gate import select_isolated_session_gate, advisory_fence_status
from trader.execution_state import SemanticActionIdentity
from .buy_cash_gate import IsolatedBuyCashGate, _micros
from .decision_events import Lane
from .decision_payload import encode, event_identity, _dump, _event
from .kr_entry_advisory import evaluate_kr_entry_advisory
from .kr_ws_volume import native_volume_proof
from .kr_ack_evidence import KRBuyOrderWitness, _digest as kr_digest
from .us_entry_advisory import evaluate_us_entry_advisory
from .us_entry_policy import evaluate_us_frozen_entry_policy
from trader.us.entry_timing.opportunity import select_us_executable_buy_price
from .shared_quotes import QuoteSnapshot
from .decision_reservation_handoff import HandoffResult
from .durable_decision_inbox import IsolatedDurableDecisionInbox, DurableDecisionClaim


class IsolatedBuyDecisionHandoff:
    def __init__(self, inbox, cash_gate, *, us_session_gate=None, kr_session_gate=None,native_quote_fence=None):
        if (not isinstance(inbox, IsolatedDurableDecisionInbox)
                or not isinstance(cash_gate, IsolatedBuyCashGate)
                or inbox.engine is not cash_gate.engine):
            raise ValueError("same isolated engine required")
        if native_quote_fence is not None and type(native_quote_fence) is not NativeQuoteGenerationFence:
            raise ValueError("exact isolated native fence required")
        self._native_quote_fence=native_quote_fence
        self._source_debt_fence=None
        self._session=select_isolated_session_gate(us_session_gate,kr_session_gate)
        self.inbox, self.cash_gate = inbox, cash_gate
        self._source_mode=cash_gate._source_mode
        self.outcomes = sa.Table("cc_v4_iso_buy_advisory", inbox.metadata,
            sa.Column("identity", sa.String(64), primary_key=True),
            sa.Column("digest", sa.String(64), nullable=False),
            sa.Column("action_key", sa.String(64), nullable=False),
            sa.Column("attempt_id", sa.String, nullable=False, unique=True),
            sa.Column("client_key", sa.String, nullable=False),
            sa.Column("qty", sa.Integer, nullable=False),
            sa.Column("price_micros", sa.BigInteger, nullable=False),
            sa.Column("fee_micros", sa.BigInteger, nullable=False),
            sa.Column("currency", sa.String, nullable=False),
            sa.Column("native_evidence", sa.String(64), nullable=False),
            sa.Column("native_kr_buy_proof", sa.JSON),
            sa.Column("native_kr_buy_digest", sa.String(64)),
            sa.Column("native_quote_deadline",sa.String),
            sa.Column("native_quote_deadline_digest",sa.String(64)),
            sa.Column("native_source_debt_digest",sa.String(64)),sa.Column("native_source_debt_base_digest",sa.String(64)))

    def reserve_kr_native_advisory(self, claim, *, quote, **inputs):
        """Legacy isolated non-WS evidence route; native WS must use its gate."""
        if isinstance(quote, QuoteSnapshot) and quote.event.source_id == "KR_WS_SHARED":
            return HandoffResult("KR_WS_NATIVE_PROOF_REQUIRED", inputs.get("attempt_id"))
        if any(k in inputs for k in ("_ws_proof","kr_order_witness","_kr_buy_proof")):
            return HandoffResult("KR_NATIVE_ENTRY_EVIDENCE_UNPROVEN", inputs.get("attempt_id"))
        return self._reserve_kr_native_advisory(claim, quote=quote, **inputs)

    def reserve_kr_ws_verified_advisory(self, claim, *, gate, bars, now, style,
                                       max_quote_age, daily_source, verified_daily_source,
                                       pivot, trigger_ok, setup_ok, policy_witness,
                                       trigger_info=None, previous_cumulative=None,
                                       expected_intraday_fraction=None, kr_order_witness=None, **reservation):
        """Use the current owner observation, never a caller-supplied VWAP.

        External authentication of the daily history, existing eligibility and
        strategy trigger inputs is still required. This scratch handoff does
        not dispatch or infer a broker permission from a volume proof.
        """
        out=lambda status:HandoffResult(status,reservation.get("attempt_id"))
        if (not isinstance(claim,DurableDecisionClaim) or claim.scope.market!="KR"
                or claim.lane is not Lane.ENTRY or verified_daily_source is not True
                or not isinstance(daily_source,str) or not daily_source.strip()
                or daily_source.strip().upper()=="UNKNOWN"
                or not isinstance(policy_witness,str) or not policy_witness.strip()
                or not all(type(v) is bool for v in (trigger_ok,setup_ok))
                or any(k in reservation for k in ("quote","vwap","vwap_verified","verified_quote_owner","_ws_proof","_native_evidence","_slot_admission","_kr_buy_proof"))):
            return out("KR_WS_NATIVE_PROOF_UNPROVEN")
        try:
            q,proof=native_volume_proof(gate,claim.scope,claim.item.event.symbol,now=now,
                max_age=max_quote_age,bars=bars,entry_style=style,daily_source=daily_source,
                trigger_ok=trigger_ok,trigger_info=trigger_info,
                previous_cumulative=previous_cumulative,expected_intraday_fraction=expected_intraday_fraction)
            if q is None or q.native_weighted_average is None or not q.has_two_sided_quote:
                return out("KR_WS_NATIVE_PROOF_UNPROVEN")
            if proof.get("confirmation_state")!="VERIFIED":
                return out("KR_WS_VOLUME_PROOF_NOT_VERIFIED")
            # Do not replace the original strategy's trigger or timing policy.
            # Preserve the exact original cumulative quantity and native VWAP
            # beside the legacy numeric proof for restart/conflict comparison.
            native_witness=[str(q.native_cumulative_volume),str(q.native_weighted_average),
                proof, daily_source, None if previous_cumulative is None else str(previous_cumulative),
                None if expected_intraday_fraction is None else str(expected_intraday_fraction)]
            return self._reserve_kr_native_advisory(claim,quote=q,now=now,style=style,
                vwap=float(q.native_weighted_average),vwap_verified=True,pivot=pivot,
                trigger_ok=trigger_ok,setup_ok=setup_ok,verified_quote_owner=True,
                max_quote_age=max_quote_age,policy_witness=policy_witness,_ws_proof=native_witness,kr_order_witness=kr_order_witness,**reservation)
        except (ValueError,TypeError,ArithmeticError,OverflowError):
            return out("KR_WS_NATIVE_PROOF_UNPROVEN")

    def _reserve_kr_native_advisory(self, claim, *, quote, now, style, vwap,
                                   vwap_verified, pivot, trigger_ok, setup_ok,
                                   verified_quote_owner, max_quote_age,
                                   policy_witness, _ws_proof=None, kr_order_witness=None, **reservation):
        """Evaluate exact native timing before isolated cash reservation.

        READY_SHADOW remains advisory: independent existing-policy approval,
        source ownership and cash/custody proofs are mandatory fixture inputs.
        This path never grants dispatch permission or supplies a live policy.
        Persist evidence identity with the reservation, not just a READY bit.
        """
        out = lambda state: HandoffResult(state, reservation.get("attempt_id"))
        if reservation.get("verified_entry_authorized") is not True:
            return out("UNPROVEN_BUY_SCOPE_OR_INPUT")
        if (not isinstance(claim, DurableDecisionClaim) or claim.scope.market != "KR"
                or claim.lane is not Lane.ENTRY or not isinstance(quote, QuoteSnapshot)
                or quote.event.scope != claim.scope or quote.event.symbol != claim.item.event.symbol
                or not quote.has_two_sided_quote or verified_quote_owner is not True
                or not isinstance(now, datetime) or now.tzinfo is None or now.utcoffset() is None
                or not isinstance(max_quote_age, timedelta) or max_quote_age <= timedelta(0)
                or not timedelta(0) <= now-quote.event.source_at <= max_quote_age
                or not timedelta(0) <= now-quote.event.observed_at <= max_quote_age
                or not isinstance(policy_witness, str) or not policy_witness.strip()
                or not isinstance(style, str) or not all(type(v) is bool for v in
                    (vwap_verified, trigger_ok, setup_ok))
                or not isinstance(reservation.get("limit_price"), Decimal)
                or reservation["limit_price"] != quote.ask
                or "_native_evidence" in reservation or "_source_debt_witness" in reservation or "_source_debt_base" in reservation):
            return out("KR_NATIVE_ENTRY_EVIDENCE_UNPROVEN")
        try:
            args = dict(now=now, style=style, vwap=vwap, vwap_verified=vwap_verified,
                        pivot=pivot, trigger_ok=trigger_ok, setup_ok=setup_ok,
                        order_price=float(quote.ask), native_price_field="ask")
            decision = evaluate_kr_entry_advisory(claim.item, quote=quote, **args)
            if decision.get("state") != "READY_SHADOW" or decision.get("not_order_authorization") is not True:
                # Compatibility with pre-admission queued native observations.
                # This is a deterministic structural WAIT only, not arbitrary
                # strategy WAIT, UNKNOWN or a stale/economic order release.
                if _ws_proof is not None and isinstance(kr_order_witness,KRBuyOrderWitness):
                    from .kr_opening_admission import retire_exact_opening_wait
                    if retire_exact_opening_wait(self,claim,reservation=reservation,decision=decision,now=now):
                        return out("KR_NATIVE_OPENING_OBSERVATION_RETIRED")
                return out("KR_NATIVE_ENTRY_NOT_READY")
            _, digest = encode(claim.item)
            proof_data=["KR_NATIVE_TIMING_V1", digest, _event(quote.event),
                        str(quote.last), str(quote.bid), str(quote.ask),
                        now.isoformat(), style, vwap, vwap_verified, pivot,
                        trigger_ok, setup_ok, str(max_quote_age), policy_witness, decision]
            if _ws_proof is not None:
                proof_data[0]="KR_NATIVE_WS_TIMING_V2"
                proof_data.append(_ws_proof)
            source_witness=None;base_evidence=hashlib.sha256(_dump(proof_data).encode()).hexdigest();source_base=None
            if self._source_debt_fence is not None and isinstance(reservation.get("identity"),SemanticActionIdentity) and reservation["identity"].strategy_owner=="PB1":
                source_witness=self._source_debt_fence.snapshot_claim(claim)
                if source_witness is None:
                    cont=self._source_debt_fence._continuation
                    if cont is not None and _ws_proof is not None and isinstance(kr_order_witness,KRBuyOrderWitness):
                        # Pure original order-witness validation before typed
                        # deferral, never a linked or dispatch proof. Source
                        # evidence itself has not been acquired.
                        kr_order_witness.freeze(identity=reservation["identity"],symbol=claim.item.event.symbol,
                            attempt_id=reservation["attempt_id"],client_key=reservation["client_order_key"],requested_qty=reservation["qty"],
                            price_micros=_micros(reservation["limit_price"],"KRW"),evidence=base_evidence,event_id=claim.identity,event_digest=digest,
                            cash_snapshot_id=reservation["cash_snapshot_id"],custody_snapshot_id=reservation["custody_snapshot_id"],
                            quote_deadline=min(quote.event.source_at,quote.event.observed_at)+max_quote_age)
                        cont.note(claim,quote,now,max_quote_age,reservation,policy_witness)
                    return out("KR_NATIVE_SOURCE_DEBT_UNPROVEN")
                source_base=base_evidence
            evidence=source_evidence(source_base,source_witness.digest) if source_witness is not None else base_evidence
            native=None
            if kr_order_witness is not None:
                if _ws_proof is None or not isinstance(kr_order_witness,KRBuyOrderWitness):
                    return out("KR_NATIVE_BUY_ORDER_UNPROVEN")
                deadline=min(quote.event.source_at,quote.event.observed_at)+max_quote_age
                cont=self._source_debt_fence._continuation if source_witness is not None else None
                if cont is not None:
                    deadline=cont.quote_deadline(claim,reservation,policy_witness,deadline)
                    if deadline is None:return out("KR_NATIVE_SOURCE_DEBT_UNPROVEN")
                native=kr_order_witness.freeze(identity=reservation["identity"],symbol=claim.item.event.symbol,
                    attempt_id=reservation["attempt_id"],client_key=reservation["client_order_key"],
                    requested_qty=reservation["qty"],price_micros=_micros(reservation["limit_price"],"KRW"),
                    evidence=evidence,event_id=claim.identity,event_digest=digest,
                    cash_snapshot_id=reservation["cash_snapshot_id"],custody_snapshot_id=reservation["custody_snapshot_id"],
                    quote_deadline=deadline)
        except (ValueError, TypeError, ArithmeticError, OverflowError, KeyError, AttributeError):
            return out("KR_NATIVE_ENTRY_EVIDENCE_UNPROVEN")
        return self.reserve_then_complete(claim, _native_evidence=evidence, _kr_buy_proof=native, _source_debt_witness=source_witness,_source_debt_base=source_base, **reservation)

    def reserve_us_verified_policy(self, claim, *, policy, **reservation):
        """Narrow policy + timing path; no caller-only entry authorization bit.

        External original setup/final projected preflight witnesses still
        required. Slot budget is shared atomically; sector exposure reservation
        and independent snapshot refresh are separate. Isolated cash gate never authorizes actual transport.
        """
        result=lambda state:HandoffResult(state,reservation.get("attempt_id"))
        if (not isinstance(claim,DurableDecisionClaim) or claim.scope.market!="US"
                or not isinstance(policy,dict)
                or any(k in policy for k in ("scope","symbol","style","now","final_qty"))
                or any(k in reservation for k in ("verified_entry_authorized","policy_witness","_native_evidence","_slot_admission","_protection_holdings"))):
            return result("US_POLICY_EVIDENCE_UNPROVEN")
        try:
            reason,digest,admission=evaluate_us_frozen_entry_policy(scope=claim.scope,
                symbol=claim.item.event.symbol,style=reservation["style"],now=reservation["now"],
                final_qty=reservation["qty"],**policy)
        except (KeyError,TypeError,ValueError,ArithmeticError):
            return result("US_POLICY_EVIDENCE_UNPROVEN")
        if digest is None:return result(reason)
        return self.reserve_us_native_advisory(claim,policy_witness=digest,
            verified_entry_authorized=True,_slot_admission=admission,_protection_holdings=policy.get("holdings"),**reservation)

    def reserve_us_native_advisory(self, claim, *, quote, now, style, prep,
                                   thresholds, verified_quote_owner, max_quote_age,
                                   policy_witness, **reservation):
        """Existing US opportunity and native-cent geometry before scratch BUY.

        Risk-Off, original setup, sector limits, owner and cash approval remain
        independent fixture proofs. READY never grants broker authority.
        """
        out = lambda state: HandoffResult(state, reservation.get("attempt_id"))
        if reservation.get("verified_entry_authorized") is not True:
            return out("UNPROVEN_BUY_SCOPE_OR_INPUT")
        if (not isinstance(claim, DurableDecisionClaim) or claim.scope.market != "US"
                or claim.lane is not Lane.ENTRY or not isinstance(policy_witness,str)
                or not policy_witness.strip() or "_native_evidence" in reservation
                or not isinstance(reservation.get("limit_price"), Decimal)):
            return out("US_NATIVE_ENTRY_EVIDENCE_UNPROVEN")
        try:
            d=evaluate_us_entry_advisory(claim.item, quote=quote, now=now, style=style,
                    prep=prep, thresholds=thresholds, verified_quote_owner=verified_quote_owner,
                    max_quote_age=max_quote_age)
            if d["state"] != "READY" or d["broker_authorized"] is not False:
                return out("US_NATIVE_ENTRY_NOT_READY")
            price, reason = select_us_executable_buy_price(
                requested_limit=reservation["limit_price"],raw_cap=d["max_entry_price"],
                fresh_ask=quote.ask,stop_reference=d["structural_stop_reference"],
                target_reference=d["structural_target_reference"],min_rr=thresholds["min_rr"],
                max_stop_distance=thresholds["max_stop_distance"])
            if reason != "EXECUTABLE_PRICE_VALID" or Decimal(str(price)) != reservation["limit_price"]:
                return out("US_NATIVE_ENTRY_PRICE_UNPROVEN")
            _, digest = encode(claim.item)
            proof = _dump(["US_NATIVE_TIMING_V1",digest,_event(quote.event),
                           str(quote.last),str(quote.bid),str(quote.ask),now.isoformat(),
                           style,prep,thresholds,str(max_quote_age),policy_witness,d])
            evidence = hashlib.sha256(proof.encode()).hexdigest()
        except (KeyError, ValueError, TypeError, ArithmeticError, OverflowError):
            return out("US_NATIVE_ENTRY_EVIDENCE_UNPROVEN")
        return self.reserve_then_complete(claim, _native_evidence=evidence, **reservation)

    def reserve_then_complete(self, claim, *, identity, attempt_id, client_order_key,
                              qty, limit_price, fee_buffer, currency, writer_term,
                              cash_snapshot_id, custody_snapshot_id,
                              verified_fresh_cash, verified_entry_authorized, _native_evidence="fixture-only", _slot_admission=None, _kr_buy_proof=None,_kr_infinite_add=None,_tqqq_buy=None,_tqqq_close_tables=None,_kr_close_tables=None,_protection_holdings=None,_source_debt_witness=None,_source_debt_base=None):
        result = lambda status: HandoffResult(status, attempt_id)
        if (not isinstance(claim, DurableDecisionClaim) or claim.scope != claim.item.event.scope
                or event_identity(claim.item) != claim.identity or not isinstance(identity, SemanticActionIdentity)):
            return result("ENTRY_ADVISORY_UNPROVEN")
        source_required=(self._source_debt_fence is not None and claim.scope.market=="KR" and identity.strategy_owner=="PB1" and claim.lane is Lane.ENTRY)
        if (source_required and (type(_source_debt_witness) is not _Witness or _kr_buy_proof is None)
                or not source_required and (_source_debt_witness is not None or _source_debt_base is not None)):return result("KR_NATIVE_SOURCE_DEBT_UNPROVEN")
        if source_required:
            try:
                if source_evidence(_source_debt_base,_source_debt_witness.digest)!=_native_evidence or _kr_buy_proof["evidence"]!=_native_evidence:
                    return result("KR_NATIVE_SOURCE_DEBT_UNPROVEN")
            except (SourceDebtUnproven,KeyError,TypeError):return result("KR_NATIVE_SOURCE_DEBT_UNPROVEN")
        if _kr_infinite_add is not None and _tqqq_buy is not None:return result("ENTRY_ADVISORY_UNPROVEN")
        if _tqqq_buy is not None:
            from .tqqq_native_buy import TQQQBuyProof
            from .us_session_gate import IsolatedUSSessionGate
            if (type(_tqqq_buy) is not TQQQBuyProof or not isinstance(self._session,IsolatedUSSessionGate)
                or claim.lane is not Lane.INFINITE_PROTECTION or claim.item.quote is None or claim.item.event.symbol!="TQQQ"
                or _tqqq_buy.event_id!=claim.identity or _tqqq_buy.identity!=identity or _kr_buy_proof is not None or _slot_admission is not None):
                return result("TQQQ_NATIVE_ADVISORY_PROOF_UNPROVEN")
        elif _kr_infinite_add is not None:
            from .kr_infinite_add import KRInfiniteAddProof
            from .kr_session_gate import IsolatedKRSessionGate
            if (not isinstance(_kr_infinite_add,KRInfiniteAddProof) or not isinstance(self._session,IsolatedKRSessionGate)
                    or claim.lane is not Lane.INFINITE_PROTECTION or claim.item.quote is None or claim.item.event.symbol!="122630"
                    or _kr_infinite_add.event_id!=claim.identity or _kr_infinite_add.identity!=identity
                    or _kr_buy_proof is not None or _slot_admission is not None):
                return result("KR_INF_ADD_NATIVE_PROOF_UNPROVEN")
        elif (claim.lane is not Lane.ENTRY or claim.item.bar is None or claim.item.window is None or claim.item.lane is not Lane.ENTRY):
            return result("ENTRY_ADVISORY_UNPROVEN")
        if (verified_entry_authorized is not True or verified_fresh_cash is not True
                or type(qty) is not int or qty <= 0 or currency != ("KRW" if claim.scope.market == "KR" else "USD")):
            return result("UNPROVEN_BUY_SCOPE_OR_INPUT")
        try:
            price, fee = _micros(limit_price, currency), _micros(fee_buffer, currency)
        except ValueError:
            return result("UNPROVEN_EXACT_CASH_AMOUNT")
        payload, digest = encode(claim.item)
        native_deadline=None
        if self._native_quote_fence is not None and self._native_quote_fence.applies(claim.item.event):
            quote_proof=_kr_infinite_add if _kr_infinite_add is not None else _tqqq_buy
            if quote_proof is None:return result("NATIVE_QUOTE_DEADLINE_UNPROVEN")
            try:
                native_deadline=datetime.fromisoformat(quote_proof.quote_deadline)
                if native_deadline.tzinfo is None or native_deadline.utcoffset() is None:return result("NATIVE_QUOTE_DEADLINE_UNPROVEN")
            except (ValueError,TypeError,AttributeError):return result("NATIVE_QUOTE_DEADLINE_UNPROVEN")
        deadline_text=native_deadline.isoformat() if native_deadline is not None else None
        deadline_digest=NativeQuoteGenerationFence.deadline_digest(claim.identity,digest,identity.action_key,attempt_id,deadline_text) if deadline_text is not None else None
        exact = dict(digest=digest, action_key=identity.action_key, attempt_id=attempt_id,
                     client_key=client_order_key, qty=qty, price_micros=price,
                     fee_micros=fee, currency=currency, native_evidence=_native_evidence,
                     native_kr_buy_proof=_kr_buy_proof,native_kr_buy_digest=kr_digest(_kr_buy_proof) if _kr_buy_proof is not None else None,
                     native_quote_deadline=deadline_text,native_quote_deadline_digest=deadline_digest,
                     native_source_debt_digest=_source_debt_witness.digest if source_required else None,
                     native_source_debt_base_digest=_source_debt_base if source_required else None)
        if _kr_infinite_add is not None and _kr_infinite_add.event_digest!=digest:return result("KR_INF_ADD_NATIVE_PROOF_UNPROVEN")
        if _tqqq_buy is not None and _tqqq_buy.event_digest!=digest:return result("TQQQ_NATIVE_ADVISORY_PROOF_UNPROVEN")
        k = self.inbox.key(claim.scope, claim.lane)
        def allowed_now():
            if self._session is None:return _kr_infinite_add is None and _tqqq_buy is None
            if not self._session.allows_item(claim.item):return False
            if _tqqq_buy is not None:
                now=self._session.clock()
                return (self._session.allows_buy(claim.scope,infinite=True)
                        and now<=datetime.fromisoformat(_tqqq_buy.quote_deadline)
                        and now<=datetime.fromisoformat(_tqqq_buy.cash_deadline))
            if _kr_infinite_add is not None:
                now=self._session.clock()
                return (self._session.allows(claim.scope,entry=True)
                    and self._session.window.allows(claim.scope,Lane.ENTRY,claim.item.event.observed_at)
                    and now<=datetime.fromisoformat(_kr_infinite_add.quote_deadline)
                    and now<=datetime.fromisoformat(_kr_infinite_add.cash_deadline))
            return True
        def native_current():return self._native_quote_fence is None or self._native_quote_fence.current(claim.item.event)
        if not native_current():return result("NATIVE_QUOTE_GENERATION_FENCED")
        if not allowed_now():return result(advisory_fence_status(self._session))
        try:
            with self.inbox.engine.begin() as c:
                owner = self.inbox._lock(c, k)
                if owner is None or owner["term"] != claim.term:
                    return result("ADVISORY_TERM_STALE")
                e = self.inbox.events
                row = c.execute(sa.select(e).where(e.c.lane_key == k, e.c.identity == claim.identity)).mappings().one_or_none()
                if row is None or row["digest"] != digest or row["payload"] != payload or row["symbol"] != claim.item.event.symbol:
                    return result("ADVISORY_PAYLOAD_MISMATCH")
                if (self._source_debt_fence is None and claim.scope.market=="KR" and identity.strategy_owner=="PB1"
                        and claim.lane is Lane.ENTRY and scope_mode_present(c,self._source_mode,k)):
                    return result("KR_NATIVE_SOURCE_DEBT_UNPROVEN")
                old = c.execute(sa.select(self.outcomes).where(self.outcomes.c.identity == claim.identity)).mappings().one_or_none()
                if old is not None:
                    if row["state"] == "DONE" and all(old[key] == val for key,val in exact.items()):
                        return result("ALREADY_LINKED_NO_DISPATCH")
                    return result("ADVISORY_OUTCOME_CONFLICT")
                if row["state"] != "CLAIMED" or row["token"] != claim.token or row["term"] != claim.term:
                    return result("ADVISORY_CLAIM_STALE")
                if not allowed_now():return result(advisory_fence_status(self._session))
                if not native_current():return result("NATIVE_QUOTE_GENERATION_FENCED")
                request=(self._source_debt_fence.cash_request(c,claim,_source_debt_witness,identity,attempt_id,client_order_key,qty,writer_term) if source_required else nullcontext(None))
                with request as source_request:
                    reserve = self.cash_gate.reserve_initial_buy(scope=claim.scope, identity=identity,
                        symbol=claim.item.event.symbol, attempt_id=attempt_id, client_order_key=client_order_key,
                        qty=qty, limit_price=limit_price, fee_buffer=fee_buffer, currency=currency,
                        writer_term=writer_term, cash_snapshot_id=cash_snapshot_id, custody_snapshot_id=custody_snapshot_id,
                        verified_fresh_cash=verified_fresh_cash, verified_entry_authorized=verified_entry_authorized, _conn=c, _slot_admission=_slot_admission,_kr_infinite_add=_kr_infinite_add,_tqqq_buy=_tqqq_buy,_tqqq_close_tables=_tqqq_close_tables,_kr_close_tables=_kr_close_tables,_source_debt_request=source_request)
                if reserve.status != "CASH_RESERVED_NOT_DISPATCH_AUTHORIZED":
                    return result(reserve.status)
                coverage=None
                gate=getattr(self,"_prepared_protection",None)
                if gate is not None and identity.strategy_owner=="US_STANDARD":
                    # reserve_initial_buy already holds the account writer.
                    # Reject with rollback, never commit an unqualified cash
                    # reservation; pre-I/O will independently re-read proof.
                    coverage=gate.current(c,_protection_holdings,writer_term)
                    if coverage is None:raise PreparedProtectionUnproven()
                if not native_current():raise NativeGenerationExpired()
                if not allowed_now():raise SessionReservationExpired()
                if source_required and not self._source_debt_fence.hold_claim(c,claim,_source_debt_witness):raise SourceDebtUnproven()
                if _kr_buy_proof is not None:
                    fields=dict(native_kr_order_required=True)
                    if source_required:fields["native_source_debt_digest"]=_source_debt_witness.digest
                    c.execute(self.cash_gate.reserved.update().where(
                        self.cash_gate.reserved.c.attempt_id==attempt_id).values(**fields))
                c.execute(self.outcomes.insert().values(identity=claim.identity, **exact))
                done = c.execute(e.update().where(e.c.id == row["id"], e.c.state == "CLAIMED",
                    e.c.token == claim.token, e.c.term == claim.term).values(state="DONE", token=None, term=None))
                if done.rowcount != 1:
                    raise RuntimeError("entry acknowledgement lost; roll back native claim and cash")
                if not native_current():raise NativeGenerationExpired()
                if not allowed_now():raise SessionReservationExpired()
                if source_required and not self._source_debt_fence.hold_claim(c,claim,_source_debt_witness):raise SourceDebtUnproven()
                if coverage is not None:
                    if not coverage.live(gate.runtime,c):raise PreparedProtectionUnproven()
                    if not allowed_now():raise SessionReservationExpired()
                return result("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED")
        except SourceDebtUnproven:
            return result("KR_NATIVE_SOURCE_DEBT_UNPROVEN")
        except PreparedProtectionUnproven:
            return result("US_PROTECTION_COVERAGE_UNPROVEN")
        except NativeGenerationExpired:
            return result("NATIVE_QUOTE_GENERATION_FENCED")
        except SessionReservationExpired:
            return result(advisory_fence_status(self._session))
