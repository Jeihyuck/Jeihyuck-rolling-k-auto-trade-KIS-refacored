"""Isolated S08: persist entry outcome and native BUY cash claim atomically.

A bound completed-minute event is advisory, not entry policy or dispatch
permission. Caller still supplies verified strategy eligibility and cash proof;
no actual broker, production state or automatic retry is connected.
"""
from datetime import datetime, timedelta
from decimal import Decimal
import hashlib
import sqlalchemy as sa
from trader.execution_state import SemanticActionIdentity
from .buy_cash_gate import IsolatedBuyCashGate, _micros
from .decision_events import Lane
from .decision_payload import encode, event_identity, _dump, _event
from .kr_entry_advisory import evaluate_kr_entry_advisory
from .us_entry_advisory import evaluate_us_entry_advisory
from .us_entry_policy import evaluate_us_frozen_entry_policy
from trader.us.entry_timing.opportunity import select_us_executable_buy_price
from .shared_quotes import QuoteSnapshot
from .decision_reservation_handoff import HandoffResult
from .durable_decision_inbox import IsolatedDurableDecisionInbox, DurableDecisionClaim


class IsolatedBuyDecisionHandoff:
    def __init__(self, inbox, cash_gate):
        if (not isinstance(inbox, IsolatedDurableDecisionInbox)
                or not isinstance(cash_gate, IsolatedBuyCashGate)
                or inbox.engine is not cash_gate.engine):
            raise ValueError("same isolated engine required")
        self.inbox, self.cash_gate = inbox, cash_gate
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
            sa.Column("native_evidence", sa.String(64), nullable=False))

    def reserve_kr_native_advisory(self, claim, *, quote, now, style, vwap,
                                   vwap_verified, pivot, trigger_ok, setup_ok,
                                   verified_quote_owner, max_quote_age,
                                   policy_witness, **reservation):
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
                or "_native_evidence" in reservation):
            return out("KR_NATIVE_ENTRY_EVIDENCE_UNPROVEN")
        try:
            args = dict(now=now, style=style, vwap=vwap, vwap_verified=vwap_verified,
                        pivot=pivot, trigger_ok=trigger_ok, setup_ok=setup_ok,
                        order_price=float(quote.ask), native_price_field="ask")
            decision = evaluate_kr_entry_advisory(claim.item, quote=quote, **args)
            if decision.get("state") != "READY_SHADOW" or decision.get("not_order_authorization") is not True:
                return out("KR_NATIVE_ENTRY_NOT_READY")
            _, digest = encode(claim.item)
            proof = _dump(["KR_NATIVE_TIMING_V1", digest, _event(quote.event),
                           str(quote.last), str(quote.bid), str(quote.ask),
                           now.isoformat(), style, vwap, vwap_verified, pivot,
                           trigger_ok, setup_ok, str(max_quote_age), policy_witness, decision])
            evidence = hashlib.sha256(proof.encode()).hexdigest()
        except (ValueError, TypeError, ArithmeticError, OverflowError):
            return out("KR_NATIVE_ENTRY_EVIDENCE_UNPROVEN")
        return self.reserve_then_complete(claim, _native_evidence=evidence, **reservation)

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
                or any(k in reservation for k in ("verified_entry_authorized","policy_witness","_native_evidence","_slot_admission"))):
            return result("US_POLICY_EVIDENCE_UNPROVEN")
        try:
            reason,digest,admission=evaluate_us_frozen_entry_policy(scope=claim.scope,
                symbol=claim.item.event.symbol,style=reservation["style"],now=reservation["now"],
                final_qty=reservation["qty"],**policy)
        except (KeyError,TypeError,ValueError,ArithmeticError):
            return result("US_POLICY_EVIDENCE_UNPROVEN")
        if digest is None:return result(reason)
        return self.reserve_us_native_advisory(claim,policy_witness=digest,
            verified_entry_authorized=True,_slot_admission=admission,**reservation)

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
                              verified_fresh_cash, verified_entry_authorized, _native_evidence="fixture-only", _slot_admission=None):
        result = lambda status: HandoffResult(status, attempt_id)
        if (not isinstance(claim, DurableDecisionClaim) or claim.lane is not Lane.ENTRY
                or claim.item.bar is None or claim.item.window is None
                or claim.item.lane is not Lane.ENTRY or claim.scope != claim.item.event.scope
                or event_identity(claim.item) != claim.identity
                or not isinstance(identity, SemanticActionIdentity)):
            return result("ENTRY_ADVISORY_UNPROVEN")
        if (verified_entry_authorized is not True or verified_fresh_cash is not True
                or type(qty) is not int or qty <= 0 or currency != ("KRW" if claim.scope.market == "KR" else "USD")):
            return result("UNPROVEN_BUY_SCOPE_OR_INPUT")
        try:
            price, fee = _micros(limit_price, currency), _micros(fee_buffer, currency)
        except ValueError:
            return result("UNPROVEN_EXACT_CASH_AMOUNT")
        payload, digest = encode(claim.item)
        exact = dict(digest=digest, action_key=identity.action_key, attempt_id=attempt_id,
                     client_key=client_order_key, qty=qty, price_micros=price,
                     fee_micros=fee, currency=currency, native_evidence=_native_evidence)
        k = self.inbox.key(claim.scope, Lane.ENTRY)
        with self.inbox.engine.begin() as c:
            owner = self.inbox._lock(c, k)
            if owner is None or owner["term"] != claim.term:
                return result("ADVISORY_TERM_STALE")
            e = self.inbox.events
            row = c.execute(sa.select(e).where(e.c.lane_key == k, e.c.identity == claim.identity)).mappings().one_or_none()
            if row is None or row["digest"] != digest or row["payload"] != payload or row["symbol"] != claim.item.event.symbol:
                return result("ADVISORY_PAYLOAD_MISMATCH")
            old = c.execute(sa.select(self.outcomes).where(self.outcomes.c.identity == claim.identity)).mappings().one_or_none()
            if old is not None:
                if row["state"] == "DONE" and all(old[key] == val for key,val in exact.items()):
                    return result("ALREADY_LINKED_NO_DISPATCH")
                return result("ADVISORY_OUTCOME_CONFLICT")
            if row["state"] != "CLAIMED" or row["token"] != claim.token or row["term"] != claim.term:
                return result("ADVISORY_CLAIM_STALE")
            reserve = self.cash_gate.reserve_initial_buy(scope=claim.scope, identity=identity,
                symbol=claim.item.event.symbol, attempt_id=attempt_id, client_order_key=client_order_key,
                qty=qty, limit_price=limit_price, fee_buffer=fee_buffer, currency=currency,
                writer_term=writer_term, cash_snapshot_id=cash_snapshot_id, custody_snapshot_id=custody_snapshot_id,
                verified_fresh_cash=verified_fresh_cash, verified_entry_authorized=verified_entry_authorized, _conn=c, _slot_admission=_slot_admission)
            if reserve.status != "CASH_RESERVED_NOT_DISPATCH_AUTHORIZED":
                return result(reserve.status)
            c.execute(self.outcomes.insert().values(identity=claim.identity, **exact))
            done = c.execute(e.update().where(e.c.id == row["id"], e.c.state == "CLAIMED",
                e.c.token == claim.token, e.c.term == claim.term).values(state="DONE", token=None, term=None))
            if done.rowcount != 1:
                raise RuntimeError("entry acknowledgement lost; roll back native claim and cash")
            return result("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED")
