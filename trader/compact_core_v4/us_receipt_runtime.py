"""US isolated receipt lane: link only durable attempts produced by session runtime.

Receipt processing is independent of the entry/protection clock. An original
receipt may arrive after close or restart; it never grants new send authority.
The original ACK and cumulative fill witnesses are still fixture inputs, not
a real authenticated broker adapter.
"""
from datetime import date
from contextlib import nullcontext
from hashlib import sha256
import sqlalchemy as sa
from trader.execution_state import SemanticActionIdentity
from trader.settlement.core import SettlementConflict, SettlementObservation
from .settlement_inbox import IsolatedSettlementInbox, _digest
from .buy_settlement_inbox import IsolatedBuySettlementInbox


class IsolatedUSReceiptRuntime:
    def __init__(self, *, scope, gateway, cash_gate, sell_outcomes, buy_outcomes, native_events=None):
        self.scope, self.g, self.engine = scope, gateway, gateway.engine
        self.account = sha256(scope.account.encode()).hexdigest()
        self._terminal_drain_proof = None
        self._cash_gate = cash_gate
        self.sell = IsolatedSettlementInbox(gateway,cash_gate=cash_gate,tqqq_stage_tables=(sell_outcomes,native_events) if native_events is not None else None)
        self.buy = IsolatedBuySettlementInbox(cash_gate,tqqq_stage_tables=(sell_outcomes,native_events) if native_events is not None else None)
        self.routes = {
            "SELL": (self.sell, sell_outcomes, gateway.reservations, gateway.reservations.c.requested),
            "BUY": (self.buy, buy_outcomes, cash_gate.reserved, cash_gate.reserved.c.qty),
        }

    def discover_pending(self, *, cursor=None, attempt_limit=4, receipt_limit=32,
                         current_only=False):
        """Discover durable receipt candidates after restart without send authority."""
        from .receipt_recovery import discover_pending_receipts
        return discover_pending_receipts(self.g, self.scope, cursor=cursor,
            attempt_limit=attempt_limit, receipt_limit=receipt_limit, current_only=current_only)

    def _validate_link_scope(self, *, side, identity, symbol, attempt_id, client_key):
        if (not isinstance(side, str) or side not in self.routes or not isinstance(identity, SemanticActionIdentity)
                or identity.env != "practice" or identity.market != "US"
                or identity.account_id != self.account or identity.trading_epoch_id != self.scope.epoch
                or identity.trade_date != self.scope.trading_date
                or any(not isinstance(v, str) or not v for v in (symbol, attempt_id, client_key))):
            raise SettlementConflict("US_RECEIPT_SCOPE_UNPROVEN")

    def _linked(self, *, side, identity, symbol, attempt_id, client_key, _connection=None, _expected_qty=None):
        self._validate_link_scope(side=side,identity=identity,symbol=symbol,attempt_id=attempt_id,client_key=client_key)
        inbox, outcome, reservation, qty = self.routes[side]
        journal = self.g.dispatch_journal
        # All three identities are durable and immutable across restart.
        # A raw reservation or fake success alone cannot authorize a receipt.
        stmt = sa.select(outcome.c.qty).select_from(
            outcome.join(reservation, outcome.c.attempt_id == reservation.c.attempt_id)
            .join(journal, journal.c.attempt_id == reservation.c.attempt_id)
        ).where(
            outcome.c.attempt_id == attempt_id, outcome.c.action_key == identity.action_key,
            outcome.c.client_key == client_key, reservation.c.action_key == identity.action_key,
            reservation.c.client_key == client_key, reservation.c.market == "US",
            reservation.c.account == self.account, reservation.c.symbol == symbol,
            outcome.c.qty == qty, journal.c.action_key == identity.action_key,
            journal.c.writer_term == reservation.c.writer_term,
            journal.c.status.in_(("POSSIBLE_SEND", "FAKE_ACK_LOST", "FAKE_ACK_OBSERVED")),
        )
        if _expected_qty is not None:
            stmt=stmt.where(qty==_expected_qty)
        with (self.engine.connect() if _connection is None else nullcontext(_connection)) as c:
            if c.execute(stmt).first() is None:
                raise SettlementConflict("US_RECEIPT_LINKED_POSSIBLE_SEND_UNPROVEN")
        return inbox

    def bind_ack(self, *, side, identity, symbol, attempt_id, client_key,
                 broker_order_no, exchange, proof_digest, authoritative_ack):
        inbox = self._linked(side=side, identity=identity, symbol=symbol,
                             attempt_id=attempt_id, client_key=client_key)
        return inbox.bind_ack(identity=identity, symbol=symbol, attempt_id=attempt_id,
                              client_key=client_key, broker_order_no=broker_order_no,
                              exchange=exchange, proof_digest=proof_digest,
                              authoritative_ack=authoritative_ack)

    def receive(self, *, identity, symbol, attempt_id, observation, authoritative_fill):
        if not isinstance(observation, SettlementObservation) or observation.currency != "USD":
            raise SettlementConflict("US_RECEIPT_NATIVE_ECONOMICS_UNPROVEN")
        inbox = self._linked(side=observation.side, identity=identity, symbol=symbol,
                             attempt_id=attempt_id, client_key=observation.client_order_key)
        return inbox.receive(identity=identity, symbol=symbol, attempt_id=attempt_id,
                             observation=observation, authoritative_fill=authoritative_fill)

    def retain_original_order_clock(self, *, receipt_digest, source_account_scope, authoritative_source, row):
        """Record a separately verified native order clock; not execution timing."""
        from .us_order_clock import retain_us_order_clock
        return retain_us_order_clock(self,receipt_digest=receipt_digest,
            source_account_scope=source_account_scope,authoritative_source=authoritative_source,row=row)

    def drain(self, digest, *, lock_timeout_ms=None):
        # Do not dispatch, change clocks, or restrict late receipts by the
        # current eligible symbol roster: already possible sends must settle.
        with self.engine.connect() as c:
            row = c.execute(sa.select(self.g.receipts).where(
                self.g.receipts.c.digest == digest,
                self.g.receipts.c.market == "US",
                self.g.receipts.c.account == self.account)).mappings().one_or_none()
        if row is None:
            raise SettlementConflict("US_RECEIPT_DIGEST_SCOPE_UNPROVEN")
        body = row["body"]
        try:
            ident_data = dict(body["identity"])
            ident_data["trade_date"] = date.fromisoformat(ident_data["trade_date"])
            identity = SemanticActionIdentity(**ident_data)
            obs = body["observation"]
            if (_digest(body) != digest or row["symbol"] != body["symbol"]
                    or row["attempt_id"] != body["attempt_id"] or obs["currency"] != "USD"
                    or obs["side"] not in self.routes or not isinstance(obs["client_order_key"],str)):
                raise ValueError("invalid receipt")
        except (KeyError, TypeError, ValueError, AttributeError) as exc:
            raise SettlementConflict("US_RECEIPT_DIGEST_SCOPE_UNPROVEN") from exc
        if obs["side"]=="SELL" and row["state"]=="APPLIED" and identity.strategy_owner=="US_STANDARD":
            from .settlement_inbox import _decode_sell_receipt
            from .recovery_budget import receipt_lock_config
            self._validate_link_scope(side="SELL",identity=identity,symbol=row["symbol"],
                attempt_id=row["attempt_id"],client_key=obs["client_order_key"])
            receipt_lock_config(lock_timeout_ms)
            decoded,ident,native,attempt,physical=_decode_sell_receipt(row,digest)
            if native.cumulative_qty==native.requested_qty:
                if self._terminal_drain_proof is None:
                    from .us_terminal_drain_exists import ExactTerminalUSDrainExists
                    self._terminal_drain_proof=ExactTerminalUSDrainExists(self.g,self._cash_gate,self.routes["SELL"][1])
                if self._terminal_drain_proof.exact(identity=ident,physical=physical,attempt=attempt,obs=native,body=decoded,digest=digest):
                    return "APPLIED"
        inbox = self._linked(side=obs["side"], identity=identity, symbol=row["symbol"],
                             attempt_id=row["attempt_id"], client_key=obs["client_order_key"])
        return inbox.drain(digest,lock_timeout_ms=lock_timeout_ms)
