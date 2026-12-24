"""Isolated S08: persist entry outcome and native BUY cash claim atomically.

A bound completed-minute event is advisory, not entry policy or dispatch
permission. Caller still supplies verified strategy eligibility and cash proof;
no actual broker, production state or automatic retry is connected.
"""
import sqlalchemy as sa
from trader.execution_state import SemanticActionIdentity
from .buy_cash_gate import IsolatedBuyCashGate, _micros
from .decision_events import Lane
from .decision_payload import encode, event_identity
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
            sa.Column("currency", sa.String, nullable=False))

    def reserve_then_complete(self, claim, *, identity, attempt_id, client_order_key,
                              qty, limit_price, fee_buffer, currency, writer_term,
                              cash_snapshot_id, custody_snapshot_id,
                              verified_fresh_cash, verified_entry_authorized):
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
                     fee_micros=fee, currency=currency)
        k = self.inbox.key(claim.scope, Lane.ENTRY)
        with self.inbox.engine.begin() as c:
            owner = self.inbox._lock(c, k)
            if owner is None or owner["term"] != claim.term:
                return result("ADVISORY_TERM_STALE")
            e = self.inbox.events
            row = c.execute(sa.select(e).where(e.c.lane_key == k, e.c.identity == claim.identity)).mappings().one_or_none()
            if row is None or row["digest"] != digest or row["payload"] != payload:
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
                verified_fresh_cash=verified_fresh_cash, verified_entry_authorized=verified_entry_authorized, _conn=c)
            if reserve.status != "CASH_RESERVED_NOT_DISPATCH_AUTHORIZED":
                return result(reserve.status)
            c.execute(self.outcomes.insert().values(identity=claim.identity, **exact))
            done = c.execute(e.update().where(e.c.id == row["id"], e.c.state == "CLAIMED",
                e.c.token == claim.token, e.c.term == claim.term).values(state="DONE", token=None, term=None))
            if done.rowcount != 1:
                raise RuntimeError("entry acknowledgement lost; roll back native claim and cash")
            return result("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED")
