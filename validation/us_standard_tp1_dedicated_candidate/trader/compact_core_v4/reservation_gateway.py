"""S08: common isolated account-level reservation before any transport.

Uses native durable semantic claim tables and the same transaction for physical
sell inventory reservation. No broker transport, release, or production DB
configuration. Explicitly limited to temporary SQLite/local dedicated test PG;
production authority and native custody adapters remain separate gates.
"""
from dataclasses import dataclass
from contextlib import nullcontext
from hashlib import sha256
from pathlib import Path
from tempfile import gettempdir

import sqlalchemy as sa
from trader.execution_claims import DurableExecutionClaimRepo, build_execution_claim_tables, ExecutionClaim
from contextvars import ContextVar
from trader.execution_state import SemanticActionIdentity

from .decision_events import Scope


@dataclass(frozen=True)
class ReservationResult:
    status: str
    attempt_id: str
    reserved_qty: int = 0


class _SelectedTypedTP1ClaimRepo(DurableExecutionClaimRepo):
    """Scratch validation lower-bound guard, not a product claim rewrite.
    Actual original acquisition follows only exact private selected proof.
    Other scopes and ordinary no-fresh-validation conflict audit unchanged."""
    def __init__(self,gateway,engine,actions,attempts):
        super().__init__(engine,actions,attempts);self.gateway=gateway
    def acquire(self,identity,*,attempt_id,requested_qty,fresh_validation=False,client_order_key=None,
                retry_action_prefix=None,allow_partial_retry=False,_conn=None):
        g=self.gateway
        if (isinstance(identity,SemanticActionIdentity) and fresh_validation is not False and identity.market.strip().upper()=="US"
                and identity.strategy_owner.strip().upper()=="US_STANDARD" and identity.action.strip().upper()=="SELL:TAKE_PROFIT_TP1" and identity.action_instance is None):
            from .us_standard_tp1_native_fixture import USStandardTP1FixtureRoute
            from .us_standard_tp1_second_fixture import USStandardTP1SecondProof
            from .us_standard_tp1_third_fixture import USStandardTP1ThirdProof
            authority=g._us_standard_tp1_fixture
            buy=getattr(getattr(authority,"registry",None),"buy_identity",None)
            def scoped(x):return (x.env.strip().lower(),x.market.strip().upper(),x.account_id.strip(),x.trading_epoch_id.strip(),
                    x.strategy_owner.strip().upper(),x.lifecycle_id.strip())
            selected=type(authority) is USStandardTP1FixtureRoute and buy is not None and scoped(identity)==scoped(buy)
            if not selected:
                def has_marker(c):
                    return c.execute(sa.select(g.us_standard_tp1_proofs.c.attempt_id).where(
                         g.us_standard_tp1_proofs.c.market=="US",g.us_standard_tp1_proofs.c.account==identity.account_id.strip(),
                         g.us_standard_tp1_proofs.c.cycle==identity.lifecycle_id.strip(),g.us_standard_tp1_proofs.c.stage=="TP1").limit(1)).first() is not None
                if _conn is None:
                    with self.engine.connect() as c:selected=has_marker(c)
                else:selected=has_marker(_conn)
            if selected:
                cap=g._typed_tp1_claim_context.get();p=None if cap is None else cap[1]
                if (fresh_validation is not True or _conn is None or cap is None or cap[0] is not _conn or _conn.engine is not self.engine or not _conn.in_transaction()
                        or type(authority) is not USStandardTP1FixtureRoute or authority._inside.get()!=(_conn,p)
                        or type(p) not in (USStandardTP1SecondProof,USStandardTP1ThirdProof) or not p.valid()
                        or p.identity!=identity or p.attempt_id!=attempt_id or p.client_key!=client_order_key
                        or type(requested_qty) is not int or requested_qty!=p.qty or retry_action_prefix is not None
                        or allow_partial_retry is not False):
                    return ExecutionClaim(False,identity.action_key,reason="typed_tp1_continuation_claim_required")
        return super().acquire(identity,attempt_id=attempt_id,requested_qty=requested_qty,fresh_validation=fresh_validation,
             client_order_key=client_order_key,retry_action_prefix=retry_action_prefix,allow_partial_retry=allow_partial_retry,_conn=_conn)


class IsolatedReservationGateway:
    """Caller seeds isolated authority, inventory and binding evidence.

    Account lock -> physical symbol lock -> native claim lock/reservation. Every
    future settlement path must use this same ordering. Reservation is not
    permission to dispatch and there is deliberately no transport method.
    """
    def __init__(self, engine):
        url = engine.url
        sqlite = url.get_backend_name() == "sqlite" and (url.database == ":memory:" or (url.database and Path(url.database).resolve().is_relative_to(Path(gettempdir()).resolve())))
        pg = url.get_backend_name() == "postgresql" and url.host in {"127.0.0.1", "localhost"} and url.database == "cc_v4_isolated"
        if not (sqlite or pg):
            raise ValueError("isolated test database only")
        self.engine = engine
        self.metadata = sa.MetaData()
        self.actions, self.attempts = build_execution_claim_tables(self.metadata, "cc_v4_iso_claim", "cc_v4_iso_attempt")
        self._typed_tp1_claim_context=ContextVar("selected_tp1_exact_original_acquire",default=None)
        self.claims = _SelectedTypedTP1ClaimRepo(self,engine,self.actions,self.attempts)
        # Runner partial/final is a lifecycle-wide budget, including prior
        # Trading Epochs. Index the bounded stage lookup; no full claim scan.
        sa.Index("ix_cc_v4_iso_runner_lifecycle",self.actions.c.market,self.actions.c.account_id,
            self.actions.c.strategy_owner,self.actions.c.lifecycle_id,self.actions.c.action,self.actions.c.action_instance)
        self.us_runner_proofs=sa.Table("cc_v4_iso_us_runner_proof",self.metadata,
            sa.Column("attempt_id",sa.String,primary_key=True),sa.Column("account",sa.String,nullable=False),
            sa.Column("cycle",sa.String,nullable=False),sa.Column("stage",sa.String,nullable=False),
            sa.Column("payload",sa.JSON,nullable=False),sa.Column("proof_digest",sa.String(64),nullable=False),
            sa.Index("ix_cc_v4_iso_us_runner_proof_cycle","account","cycle","stage"))
        # Validation-only typed US_STANDARD TP1 first claim. No operating schema.
        self.us_standard_tp1_proofs=sa.Table("cc_v4_iso_us_standard_tp1_proof",self.metadata,
            sa.Column("attempt_id",sa.String,primary_key=True),sa.Column("market",sa.String,nullable=False),
            sa.Column("account",sa.String,nullable=False),sa.Column("cycle",sa.String,nullable=False),
            sa.Column("stage",sa.String,nullable=False),sa.Column("payload",sa.Text,nullable=False),
            sa.Column("proof_digest",sa.String(64),nullable=False),
            sa.UniqueConstraint("market","account","cycle","stage"))
        # Validation-only separate ordinal2 proof, first-stage unique root unchanged.
        self.us_standard_tp1_second_proofs=sa.Table("cc_v4_iso_us_standard_tp1_second_proof",self.metadata,
            sa.Column("attempt_id",sa.String,primary_key=True),sa.Column("market",sa.String,nullable=False),
            sa.Column("account",sa.String,nullable=False),sa.Column("cycle",sa.String,nullable=False),
            sa.Column("stage",sa.String,nullable=False),sa.Column("ordinal",sa.Integer,nullable=False),
            sa.Column("prior_chain_digest",sa.String(64),nullable=False),sa.Column("payload",sa.Text,nullable=False),
            sa.Column("proof_digest",sa.String(64),nullable=False),
            sa.UniqueConstraint("market","account","cycle","stage","ordinal"))
        # Validation-only separate ordinal3 proof, first-stage unique root unchanged.
        self.us_standard_tp1_third_proofs=sa.Table("cc_v4_iso_us_standard_tp1_third_proof",self.metadata,
            sa.Column("attempt_id",sa.String,primary_key=True),sa.Column("market",sa.String,nullable=False),
            sa.Column("account",sa.String,nullable=False),sa.Column("cycle",sa.String,nullable=False),
            sa.Column("stage",sa.String,nullable=False),sa.Column("ordinal",sa.Integer,nullable=False),
            sa.Column("prior_chain_digest",sa.String(64),nullable=False),sa.Column("payload",sa.Text,nullable=False),
            sa.Column("proof_digest",sa.String(64),nullable=False),
            sa.UniqueConstraint("market","account","cycle","stage","ordinal"))
        self._us_standard_tp1_fixture=None
        self.us_runner_quote_refresh=sa.Table("cc_v4_iso_us_runner_quote_refresh",self.metadata,
            sa.Column("attempt_id",sa.String,primary_key=True),
            sa.Column("event_id",sa.String(64),unique=True,nullable=False),
            sa.Column("proof",sa.JSON,nullable=False),
            sa.Column("original_digest",sa.String(64),nullable=False))
        self.writer = sa.Table("cc_v4_iso_writer", self.metadata,
            sa.Column("market",sa.String,primary_key=True),sa.Column("account",sa.String,primary_key=True),
            sa.Column("epoch",sa.String,nullable=False),sa.Column("term",sa.Integer,nullable=False))
        self.custody = sa.Table("cc_v4_iso_custody", self.metadata,
            sa.Column("market",sa.String,primary_key=True),sa.Column("account",sa.String,primary_key=True),sa.Column("symbol",sa.String,primary_key=True),
            sa.Column("snapshot_id",sa.String,nullable=False),sa.Column("holding",sa.Integer,nullable=False),sa.Column("orderable",sa.Integer,nullable=False),
            sa.Column("uncertain",sa.Boolean,nullable=False,server_default=sa.false()),sa.Column("uncertain_reason",sa.String),
            sa.Column("revision",sa.Integer,nullable=False,server_default="0"),sa.Column("account_source_proof",sa.JSON),
            sa.CheckConstraint("holding>=0 AND orderable>=0 AND orderable<=holding"))
        self.binding = sa.Table("cc_v4_iso_binding", self.metadata,
            sa.Column("market",sa.String,primary_key=True),sa.Column("account",sa.String,primary_key=True),
            sa.Column("epoch",sa.String,primary_key=True),sa.Column("owner",sa.String,primary_key=True),sa.Column("lifecycle",sa.String,primary_key=True),
            sa.Column("symbol",sa.String,nullable=False))
        self.reservations = sa.Table("cc_v4_iso_reservation", self.metadata,
            sa.Column("attempt_id",sa.String,primary_key=True),sa.Column("market",sa.String,nullable=False),sa.Column("account",sa.String,nullable=False),sa.Column("symbol",sa.String,nullable=False),
            sa.Column("action_key",sa.String(64),nullable=False),sa.Column("writer_term",sa.Integer,nullable=False),sa.Column("client_key",sa.String,nullable=False),
            sa.Column("requested",sa.Integer,nullable=False),sa.Column("filled",sa.Integer,nullable=False,server_default="0"),sa.Column("terminal",sa.Boolean,nullable=False,server_default=sa.false()),
            sa.Column("native_economics_mode",sa.String),
            sa.CheckConstraint("requested>0 AND filled>=0 AND filled<=requested"))

        # Bounded stage and exact-receipt joins never scan unrelated history.
        sa.Index("ix_cc_v4_iso_reservation_action",self.reservations.c.action_key,self.reservations.c.attempt_id)
        # Independent recovery cursor: never locked by the protection lane.
        sa.Index("ix_cc_v4_iso_recovery_pending",self.reservations.c.market,
                 self.reservations.c.account,self.reservations.c.terminal,self.reservations.c.attempt_id)
        self.tqqq_exit_proofs=sa.Table("cc_v4_iso_tqqq_exit_proof",self.metadata,
            sa.Column("attempt_id",sa.String,primary_key=True),sa.Column("market",sa.String,nullable=False),
            sa.Column("account",sa.String,nullable=False),sa.Column("epoch",sa.String,nullable=False),
            sa.Column("cycle",sa.String,nullable=False),sa.Column("stage_group",sa.String,nullable=False),
            sa.Column("payload",sa.JSON,nullable=False),sa.Column("proof_digest",sa.String(64),nullable=False),
            sa.Index("ix_cc_v4_iso_tqqq_stage_group","market","account","epoch","cycle","stage_group"))
        self.recovery_cursor = sa.Table("cc_v4_iso_recovery_cursor",self.metadata,
            sa.Column("market",sa.String,primary_key=True),sa.Column("account",sa.String,primary_key=True),
            sa.Column("last_attempt_id",sa.String),sa.Column("active_token",sa.String),
            sa.Column("owner_generation",sa.String),sa.Column("batch_epoch",sa.String),
            sa.Column("batch_date",sa.Date),sa.Column("active_ids",sa.JSON))

        self.balance_poll_state = sa.Table("cc_v4_iso_balance_poll", self.metadata,
            sa.Column("market",sa.String,primary_key=True),sa.Column("account",sa.String,primary_key=True),
            sa.Column("failures",sa.Integer,nullable=False),sa.Column("next_ms",sa.BigInteger,nullable=False),
            sa.Column("active_token",sa.String),sa.Column("lease_until_ms",sa.BigInteger),
            # Source read generation, never a quantity or order permission.
            # Only successful complete KR/US GETs advance it; old evidence from
            # a same-clock earlier read cannot masquerade as the latest book.
            sa.Column("verified_token",sa.String),sa.Column("verified_source_digest",sa.String(64)),
            # Exact isolated verified full native US source roster; not order authority.
            sa.Column("verified_roster",sa.JSON))

        self.ack_bindings = sa.Table("cc_v4_iso_ack", self.metadata,
            sa.Column("attempt_id",sa.String,primary_key=True),sa.Column("market",sa.String,nullable=False),sa.Column("account",sa.String,nullable=False),
            sa.Column("symbol",sa.String,nullable=False),sa.Column("side",sa.String,nullable=False),
            sa.Column("trade_date",sa.Date,nullable=False),sa.Column("exchange",sa.String,nullable=False),sa.Column("broker_order_no",sa.String,nullable=False),
            sa.Column("client_key",sa.String,nullable=False),sa.Column("proof_digest",sa.String,nullable=False),
            sa.Column("native_receipt_digest",sa.String(64)),
            sa.Column("native_received_at",sa.String),
            sa.UniqueConstraint("market","account","trade_date","exchange","broker_order_no"))
        # Audit-only native order clock, separate from fill/observation time.
        # Created only with this isolated gateway's explicitly seeded schema.
        self.us_order_clocks = sa.Table("cc_v4_iso_us_order_clock", self.metadata,
            sa.Column("attempt_id",sa.String,primary_key=True),
            sa.Column("account",sa.String,nullable=False),
            sa.Column("receipt_digest",sa.String(64),nullable=False),
            sa.Column("order_at_utc",sa.String,nullable=False),
            sa.Column("source_digest",sa.String(64),nullable=False))
        self.receipts = sa.Table("cc_v4_iso_fill_receipt", self.metadata,
            sa.Column("digest",sa.String(64),primary_key=True),sa.Column("market",sa.String,nullable=False),sa.Column("account",sa.String,nullable=False),sa.Column("symbol",sa.String,nullable=False),
            sa.Column("attempt_id",sa.String,nullable=False),sa.Column("body",sa.JSON,nullable=False),sa.Column("state",sa.String,nullable=False),
            sa.Column("native_kr_book_proof",sa.JSON))
        sa.Index("ix_cc_v4_iso_receipt_attempt",self.receipts.c.attempt_id,self.receipts.c.state)
        # Protection, balance refresh and Close look for outstanding
        # receipt debt by physical account/symbol, not by historical attempt.
        # Keep complete APPLIED history and the attempt index; bound these
        # hot-path checks to the market/account plus unresolved state ranges.
        sa.Index("ix_cc_v4_iso_receipt_scope_state",self.receipts.c.market,
                 self.receipts.c.account,self.receipts.c.state,self.receipts.c.symbol)

        self.dispatch_journal = sa.Table("cc_v4_iso_dispatch",self.metadata,
            sa.Column("attempt_id",sa.String,primary_key=True),sa.Column("token_digest",sa.String(64),nullable=False),
            sa.Column("action_key",sa.String(64),nullable=False),sa.Column("writer_term",sa.Integer,nullable=False),
            sa.Column("snapshot_id",sa.String,nullable=False),sa.Column("status",sa.String,nullable=False),
            sa.Column("kr_native_intent",sa.JSON))

        self.local_no_send = sa.Table("cc_v4_iso_local_no_send",self.metadata,
            sa.Column("attempt_id",sa.String,primary_key=True),sa.Column("market",sa.String,nullable=False),
            sa.Column("account",sa.String,nullable=False),sa.Column("symbol",sa.String,nullable=False),
            sa.Column("epoch",sa.String,nullable=False),sa.Column("lifecycle",sa.String,nullable=False),
            sa.Column("action_key",sa.String(64),nullable=False),sa.Column("client_key",sa.String,nullable=False),
            sa.Column("trade_date",sa.Date,nullable=False),sa.Column("writer_term",sa.Integer,nullable=False),
            sa.Column("requested",sa.Integer,nullable=False),sa.Column("reason",sa.String,nullable=False),
            sa.Column("broker_submit",sa.Boolean,nullable=False),sa.Column("order_http_attempted",sa.Boolean,nullable=False))

        self.tqqq_cancel_proofs=sa.Table("cc_v4_iso_tqqq_native_cancel_proof",self.metadata,
            sa.Column("attempt_id",sa.String,primary_key=True),sa.Column("digest",sa.String(64),nullable=False),
            sa.Column("body",sa.JSON,nullable=False))
        self.cancel_proofs = sa.Table("cc_v4_iso_cancel_proof",self.metadata,
            sa.Column("attempt_id",sa.String,primary_key=True),sa.Column("market",sa.String,nullable=False),sa.Column("account",sa.String,nullable=False),
            sa.Column("trade_date",sa.Date,nullable=False),sa.Column("exchange",sa.String,nullable=False),sa.Column("cancel_order_no",sa.String,nullable=False),
            sa.Column("proof_digest",sa.String,nullable=False),sa.Column("filled",sa.Integer,nullable=False),sa.Column("cancelled",sa.Integer,nullable=False),
            sa.UniqueConstraint("market","account","trade_date","exchange","cancel_order_no"))

        self._standard_sell_guards={kr:self._build_standard_sell_guard(kr=kr) for kr in (False,True)}

    @staticmethod
    def _where(table, values):
        return sa.and_(*(table.c[k] == v for k,v in values.items()))

    def _locked(self, conn, table, key, no_op_column):
        where = self._where(table,key)
        if conn.dialect.name == "sqlite":
            conn.execute(table.update().where(where).values({no_op_column:table.c[no_op_column]}))
        return conn.execute(sa.select(table).where(where).with_for_update()).mappings().one_or_none()

    def _build_standard_sell_guard(self,*,kr):
        # Reuse only the immutable parameterized SQL shape; every execution
        # gets fresh physical/account/lifecycle parameters and a fresh DB read.
        binding,reservation,receipt=self.binding,self.reservations,self.receipts
        physical={k:sa.bindparam("guard_"+k) for k in ("market","account","symbol")}
        binding_symbol=sa.select(binding.c.symbol).where(self._where(binding,{
            "market":physical["market"],"account":physical["account"],"epoch":sa.bindparam("guard_epoch"),
            "owner":sa.bindparam("guard_owner"),"lifecycle":sa.bindparam("guard_lifecycle")})).scalar_subquery()
        pending=sa.exists(sa.select(receipt.c.digest).where(self._where(receipt,physical),
            receipt.c.state.in_(("PENDING","CONFLICT"))))
        active=sa.and_(self._where(reservation,physical),reservation.c.terminal.is_(False))
        if kr:
            # Native KR protection rejects ANY prior active sell before using
            # residual quantity. A positive existence proof is sufficient;
            # when none exists the residual is exactly zero. No scan/sum of
            # every active order. US ordinary protects a partial residual.
            totals=sa.select(sa.literal(0).label("residual"),sa.exists(
                sa.select(reservation.c.attempt_id).where(active)).label("active_count")).subquery()
        else:
            totals=sa.select(sa.func.coalesce(sa.func.sum(reservation.c.requested-reservation.c.filled),0).label("residual"),
                sa.literal(0).label("active_count")).where(active).subquery()
        # Project only the exact old attempt before the outer join. Never join
        # stage/action history here or scan unrelated reservations.
        old=sa.select(reservation).where(reservation.c.attempt_id==sa.bindparam("guard_attempt")).subquery("old_sell_attempt")
        query=sa.select(pending.label("pending_receipt"),binding_symbol.label("bound_symbol"),
            totals.c.residual,totals.c.active_count,old).select_from(
                totals.outerjoin(old,sa.true()))
        return query,old

    def _standard_sell_guard_projection(self,conn,physical,identity,attempt_id,*,kr):
        """Fresh ordinary SELL guard under the same writer/custody locks.

        No cached holdings or cross-symbol proof. One statement reads the
        pending receipt, exact lifecycle, replay reservation and physical
        residual. Retry, staged and infinite paths retain their old reads.
        """
        query,old=self._standard_sell_guards[kr]
        params={"guard_"+k:v for k,v in physical.items()}|dict(
            guard_epoch=identity.trading_epoch_id,guard_owner=identity.strategy_owner,
            guard_lifecycle=identity.lifecycle_id,guard_attempt=attempt_id)
        row=conn.execute(query,params).mappings().one()
        return (row["pending_receipt"],row["bound_symbol"],
            {col.name:row[col] for col in old.c} if row[old.c.attempt_id] is not None else None,
            row["residual"],row["active_count"])

    def reserve_sell(self, *, scope: Scope, identity: SemanticActionIdentity,
                     symbol: str, attempt_id: str, client_order_key: str, qty: int,
                     writer_term: int, custody_snapshot_id: str,
                     verified_fresh_custody: bool, _conn=None, _prior_soft_fill=None, _prior_no_send=None, _no_send_fresh_decision=False, _kr_expected_custody=None,_kr_stage_guard=None,_kr_infinite_proof=None,_kr_infinite_stage_tables=None,_tqqq_exit_proof=None,_tqqq_stage_tables=None,_us_runner_proof=None,_us_runner_stage_tables=None,_account_balance_clock=None,_balance_denial_rearm=None,_us_standard_tp1_proof=None) -> ReservationResult:
        """Reserve an initial native claim; uncertain/prior orders never retried.

        All IDs are explicit assertions sourced by the isolated fixture. Native
        broker provenance is not established by `verified_fresh_custody` alone.
        No release API exists yet; outstanding reservation is conservatively
        retained across writer terms and even epochs until separate exact proof.
        """
        def blocked(reason):return ReservationResult(reason,attempt_id)
        if (not isinstance(scope,Scope) or not isinstance(identity,SemanticActionIdentity)
                or identity.env != "practice" or identity.market != scope.market
                or identity.account_id != sha256(scope.account.encode()).hexdigest()
                or identity.trading_epoch_id != scope.epoch or identity.trade_date != scope.trading_date
                or not isinstance(symbol,str) or not symbol or not isinstance(attempt_id,str) or not attempt_id
                or not isinstance(client_order_key,str) or not client_order_key
                or type(qty) is not int or qty <= 0 or type(writer_term) is not int or writer_term < 0
                or not isinstance(custody_snapshot_id,str) or not custody_snapshot_id
                or verified_fresh_custody is not True):
            return blocked("UNPROVEN_SCOPE_OR_INPUT")
        # Only native SELL-family claim actions supplied by a caller; no action
        # key is invented. Explicit TQQQ intent reason follows the native router.
        action=identity.action.upper()
        if not (action.startswith("SELL:") or (identity.strategy_owner == "TQQQ_INFINITE" and action == "TAKE_PROFIT_TQQQ_INFINITE")):
            return blocked("UNPROVEN_SELL_ACTION")
        from .us_standard_tp1_native_fixture import is_standard_tp1_family,USStandardTP1Proof,USStandardTP1FixtureRoute
        from .us_standard_tp1_second_fixture import USStandardTP1SecondProof
        from .us_standard_tp1_third_fixture import USStandardTP1ThirdProof
        native_tp1=is_standard_tp1_family(identity);tp1_authority=self._us_standard_tp1_fixture
        native_second=type(_us_standard_tp1_proof) is USStandardTP1SecondProof
        native_third=type(_us_standard_tp1_proof) is USStandardTP1ThirdProof
        if (type(tp1_authority) is USStandardTP1FixtureRoute and not tp1_authority.selected_action_allowed(identity,symbol)
                and not native_tp1):return blocked("US_STANDARD_TP1_GENERIC_ACTION_UNPROVEN")
        if native_tp1 or _us_standard_tp1_proof is not None:
            p=_us_standard_tp1_proof
            if (not native_tp1 or type(p) not in (USStandardTP1Proof,USStandardTP1SecondProof,USStandardTP1ThirdProof) or not p.valid()
                    or type(tp1_authority) is not USStandardTP1FixtureRoute or tp1_authority.g is not self
                    or p.identity!=identity or p.scope!=scope or p.symbol!=symbol or p.qty!=qty or p.attempt_id!=attempt_id
                    or p.client_key!=client_order_key or _conn is None
                    or any(x is not None for x in (_prior_soft_fill,_prior_no_send,_kr_expected_custody,
                        _kr_stage_guard,_kr_infinite_proof,_tqqq_exit_proof,_us_runner_proof,_balance_denial_rearm))
                    or _no_send_fresh_decision is not False):
                return blocked("US_STANDARD_TP1_NATIVE_PROOF_REQUIRED")
        from .us_runner_stage_ledger import is_runner_action
        native_runner=is_runner_action(identity)
        if native_runner or _us_runner_proof is not None or _us_runner_stage_tables is not None:
            from .us_runner_native_proposal import USRunnerProof,runner_client_key
            if (not native_runner or type(_us_runner_proof) is not USRunnerProof or _us_runner_proof.identity!=identity
                    or _us_runner_proof.scope!=scope or _us_runner_proof.symbol!=symbol or _us_runner_proof.qty!=qty
                    or client_order_key!=runner_client_key(identity) or not isinstance(_us_runner_stage_tables,tuple)
                    or len(_us_runner_stage_tables)!=2 or _prior_soft_fill is not None or _prior_no_send is not None
                    or _tqqq_exit_proof is not None or _kr_expected_custody is not None):
                return blocked("US_RUNNER_NATIVE_PROOF_REQUIRED")
        if _tqqq_exit_proof is not None:
            from .tqqq_exit_ledger import TQQQExitProof,ACTION,INITIAL_STAGES
            p=_tqqq_exit_proof
            if (type(p) is not TQQQExitProof or scope.market!="US" or symbol!="TQQQ" or identity.strategy_owner!="TQQQ_INFINITE"
                    or identity.action!=ACTION or p.identity!=identity or p.scope!=scope or p.qty!=qty or identity.action_instance!=p.group
                    or p.group not in ("TP1","TP2","CAPITAL_RECOVERY")
                    or (p.group=="TP1" and p.native_stage not in INITIAL_STAGES-{"CAPITAL_RECOVERY"})
                    or (p.group!="TP1" and p.native_stage!=p.group)
                    or not isinstance(_tqqq_stage_tables,tuple) or len(_tqqq_stage_tables)!=2
                    or (p.partial_parent is None)!=(p.partial_digest is None)
                    or p.partial_parent is not None and (p.group not in ("TP2","CAPITAL_RECOVERY") or p.retry_parent is not None
                        or not isinstance(p.partial_parent,str) or not p.partial_parent or p.partial_parent==attempt_id
                        or not isinstance(p.partial_digest,str) or len(p.partial_digest)!=64)
                    or (p.retry_parent is None)!=(p.retry_digest is None)
                    or p.retry_parent is not None and (not isinstance(p.retry_parent,str) or not p.retry_parent or p.retry_parent==attempt_id
                        or not isinstance(p.retry_digest,str) or len(p.retry_digest)!=64)):
                return blocked("TQQQ_NATIVE_EXIT_PROOF_UNPROVEN")
            expected=f"TQQQ_INF_V3:{identity.lifecycle_id}:{scope.trading_date.isoformat()}:{p.native_stage}"
            if p.retry_parent is not None:expected+=":R:"+sha256(p.retry_parent.encode()).hexdigest()[:16]
            if p.partial_parent is not None:expected+=":P:"+sha256(p.partial_parent.encode()).hexdigest()[:16]
            if client_order_key!=expected:return blocked("TQQQ_NATIVE_EXIT_PROOF_UNPROVEN")
        elif identity.strategy_owner=="TQQQ_INFINITE" and identity.action_instance is not None:
            return blocked("TQQQ_NATIVE_EXIT_PROOF_REQUIRED")
        native_infinite=identity.strategy_owner=="KR_INFINITE" and identity.action in ("SELL:KR_INFINITE:INITIAL_EXIT","SELL:KR_INFINITE:FINAL_EXIT")
        if native_infinite or _kr_infinite_proof is not None:
            from .kr_infinite_protection import KRInfiniteProtectionProof
            if (not native_infinite or symbol!="122630" or not isinstance(_kr_infinite_proof,KRInfiniteProtectionProof)
                    or _kr_infinite_proof.identity!=identity or _kr_infinite_proof.symbol!=symbol or _kr_infinite_proof.qty!=qty
                    or _kr_expected_custody!=(_kr_infinite_proof.holding,_kr_infinite_proof.orderable)
                    or not isinstance(_kr_infinite_stage_tables,tuple) or len(_kr_infinite_stage_tables)!=2):
                return blocked("KR_INF_NATIVE_CYCLE_UNPROVEN")
        key={"market":scope.market,"account":identity.account_id}
        physical={**key,"symbol":symbol}
        if _conn is not None and (_conn.engine is not self.engine or not _conn.in_transaction()):
            raise ValueError("external reservation transaction must use the same isolated engine")
        with (self.engine.begin() if _conn is None else nullcontext(_conn)) as conn:
            writer=self._locked(conn,self.writer,key,"term")
            if writer is None or writer["epoch"] != scope.epoch or writer["term"] != writer_term:
                return blocked("WRITER_NOT_CURRENT")
            inventory=self._locked(conn,self.custody,physical,"holding")
            if inventory is None or inventory["uncertain"] or inventory["snapshot_id"] != custody_snapshot_id:
                return blocked("CUSTODY_UNPROVEN")
            from .balance_custody_evidence import account_balance_current
            if not account_balance_current(inventory,scope,identity,writer_term,_account_balance_clock,conn=conn,gateway=self):
                return blocked("CUSTODY_UNPROVEN")
            if _kr_expected_custody is not None:
                if (scope.market!="KR" or not ((identity.strategy_owner=="PB1" and symbol!="122630")
                        or (identity.strategy_owner=="KR_INFINITE" and symbol=="122630"
                            and identity.action in ("SELL:KR_INFINITE:INITIAL_EXIT","SELL:KR_INFINITE:FINAL_EXIT")))
                        or not isinstance(_kr_expected_custody,tuple) or len(_kr_expected_custody)!=2
                        or any(type(v) is not int for v in _kr_expected_custody)
                        or _kr_expected_custody!=(inventory["holding"],inventory["orderable"])):
                    return blocked("KR_NATIVE_CUSTODY_CHANGED")
            if identity.strategy_owner=="KR_INFINITE" and symbol=="122630" and identity.action in ("SELL:KR_INFINITE:INITIAL_EXIT","SELL:KR_INFINITE:FINAL_EXIT"):
                buy=self.metadata.tables.get("cc_v4_iso_buy_cash_reservation")
                if buy is None or conn.execute(sa.select(buy.c.attempt_id).where(
                    self._where(buy,physical),buy.c.terminal.is_(False)).limit(1)).first():
                    return blocked("KR_INF_NATIVE_ORDER_PENDING")
            # These ordinary hard/soft protection paths have no intervening
            # mutations between the original four guard reads. The same
            # account writer + custody locks already serialize each writer.
            standard_projection=None
            if ((_kr_expected_custody is not None and scope.market=="KR" and identity.strategy_owner=="PB1" and symbol!="122630"
                    or scope.market=="US" and identity.strategy_owner=="US_STANDARD" and symbol!="TQQQ")
                    and action.strip()!="SELL:PERSISTENT_SOFT_STOP_FULL_EXIT" and not native_runner
                    and all(proof is None for proof in (_prior_soft_fill,_prior_no_send,_balance_denial_rearm,
                        _kr_stage_guard,_kr_infinite_proof,_tqqq_exit_proof,_us_runner_proof,_us_standard_tp1_proof))):
                standard_projection=self._standard_sell_guard_projection(conn,physical,identity,attempt_id,kr=_kr_expected_custody is not None)
            pending=(standard_projection[0] if standard_projection is not None else
                conn.execute(sa.select(self.receipts.c.digest).where(self._where(self.receipts,physical),self.receipts.c.state.in_(("PENDING","CONFLICT"))).limit(1)).scalar_one_or_none() is not None)
            if pending:
                return blocked("FILL_EVIDENCE_PENDING")
            bind=(standard_projection[1] if standard_projection is not None else
                conn.execute(sa.select(self.binding.c.symbol).where(self._where(self.binding,{**key,"epoch":scope.epoch,"owner":identity.strategy_owner,"lifecycle":identity.lifecycle_id}))).scalar_one_or_none())
            if bind != symbol:
                return blocked("LIFECYCLE_SYMBOL_UNPROVEN")
            # The persistent soft-stop reservation must be tied to the exact
            # prior same-cycle first partial and the settled native attempt.
            # This fixture slice permits only a fully settled first-leg order;
            # an active/uncertain/cancelled remainder requires separate recovery.
            if action.strip() == "SELL:PERSISTENT_SOFT_STOP_FULL_EXIT":
                if (scope.market!="US" or identity.strategy_owner!="US_STANDARD" or identity.action_instance is not None
                        or not isinstance(_prior_soft_fill,tuple) or len(_prior_soft_fill)!=2
                        or not isinstance(_prior_soft_fill[0],str) or not _prior_soft_fill[0]
                        or type(_prior_soft_fill[1]) is not int or _prior_soft_fill[1]<=0):
                    return blocked("PRIOR_SOFT_FILL_UNPROVEN")
                prior_key,prior_qty=_prior_soft_fill
                prior=SemanticActionIdentity(identity.env,identity.account_id,identity.market,
                    identity.trading_epoch_id,identity.strategy_owner,identity.lifecycle_id,
                    "SELL:SOFT_STOP_LOSS",identity.trade_date)
                a,t,r,k=self.actions,self.attempts,self.reservations,self.ack_bindings
                found=conn.execute(sa.select(r.c.attempt_id).select_from(
                    r.join(a,r.c.action_key==a.c.action_key).join(t,t.c.attempt_id==r.c.attempt_id)
                     .join(k,k.c.attempt_id==r.c.attempt_id)).where(
                    self._where(r,physical),r.c.action_key==prior.action_key,r.c.client_key==prior_key,
                    r.c.terminal.is_(True),r.c.requested==prior_qty,r.c.filled==prior_qty,
                    a.c.action_state=="SATISFIED",a.c.active_attempt_id.is_(None),
                    a.c.trade_date==scope.trading_date,a.c.cumulative_filled_qty==prior_qty,
                    a.c.action=="SELL:SOFT_STOP_LOSS",a.c.action_instance.is_(None),
                    t.c.action_key==prior.action_key,t.c.attempt_state=="FILLED",t.c.client_order_key==prior_key,
                    t.c.authoritative.is_(True),t.c.cumulative_filled_qty==prior_qty,
                    k.c.side=="SELL",k.c.client_key==prior_key,k.c.trade_date==scope.trading_date,
                    k.c.market==scope.market,k.c.account==identity.account_id,k.c.symbol==symbol
                    )).scalar_one_or_none()
                if found is None:return blocked("PRIOR_SOFT_FILL_UNPROVEN")
            elif _prior_soft_fill is not None:
                return blocked("PRIOR_SOFT_FILL_ACTION_MISMATCH")
            old=(standard_projection[2] if standard_projection is not None else
                conn.execute(sa.select(self.reservations).where(self.reservations.c.attempt_id==attempt_id)).mappings().one_or_none())
            if old is not None:
                exact=(all(old[k]==v for k,v in physical.items()) and old["action_key"]==identity.action_key and old["client_key"]==client_order_key and old["requested"]==qty)
                return blocked("ALREADY_RESERVED" if exact else "ATTEMPT_ID_CONFLICT")
            fresh_no_send=False
            if _prior_no_send is None and _no_send_fresh_decision is not False:
                return blocked("LOCAL_NO_SEND_RETRY_UNPROVEN")
            if _prior_no_send is not None:
                if (_no_send_fresh_decision is not True or scope.market!="KR" or identity.strategy_owner!="PB1" or _prior_soft_fill is not None
                        or not isinstance(_prior_no_send,str) or not _prior_no_send or _prior_no_send==attempt_id):
                    return blocked("LOCAL_NO_SEND_RETRY_UNPROVEN")
                p=self.local_no_send;r=self.reservations;t=self.attempts
                proof=conn.execute(sa.select(p).where(p.c.attempt_id==_prior_no_send)).mappings().one_or_none()
                old_reservation=conn.execute(sa.select(r).where(r.c.attempt_id==_prior_no_send)).mappings().one_or_none()
                latest=conn.execute(sa.select(t).where(t.c.action_key==identity.action_key).order_by(t.c.attempt_no.desc()).limit(1)).mappings().one_or_none()
                if (proof is None or old_reservation is None or latest is None
                        or any(proof[k]!=v for k,v in physical.items()) or proof["epoch"]!=scope.epoch
                        or proof["lifecycle"]!=identity.lifecycle_id or proof["trade_date"]!=scope.trading_date
                        or proof["action_key"]!=identity.action_key or proof["reason"]!="KR_PB1_SELL_PRETRADE_DENIED"
                        or proof["broker_submit"] is not False or proof["order_http_attempted"] is not False
                        or not old_reservation["terminal"] or old_reservation["filled"]!=0
                        or any(old_reservation[k]!=proof[k] for k in ("market","account","symbol","action_key","client_key","requested","writer_term"))
                        or latest["attempt_id"]!=_prior_no_send or latest["attempt_state"]!="ABANDONED_PRE_SUBMIT"
                        or latest["authoritative"] is not True or latest["client_order_key"]!=proof["client_key"]
                        or latest["requested_qty"]!=proof["requested"] or client_order_key==proof["client_key"]):
                    return blocked("LOCAL_NO_SEND_RETRY_UNPROVEN")
                # The recorded proof is not permanent authorization: late
                # original evidence or duplicate identity must still block retry.
                from .local_no_send import pretrade_no_send_conflict
                if pretrade_no_send_conflict(conn,self,identity=identity,
                        attempt_id=_prior_no_send,client_key=proof["client_key"]):
                    return blocked("LOCAL_NO_SEND_RETRY_UNPROVEN")
                fresh_no_send=True
            if _balance_denial_rearm is not None:
                from .balance_denial_rearm import verify_balance_denial_rearm,NativeKRTpRearm
                if (_conn is None or _prior_no_send is not None or _prior_soft_fill is not None
                        or ((type(_balance_denial_rearm) is NativeKRTpRearm) != (_kr_stage_guard is not None))
                        or native_runner or native_infinite or _tqqq_exit_proof is not None
                        or not verify_balance_denial_rearm(conn,self,_balance_denial_rearm,scope=scope,
                            identity=identity,symbol=symbol,attempt_id=attempt_id,client_key=client_order_key,
                            qty=qty,writer_term=writer_term,inventory=inventory,clock=_account_balance_clock)):
                    return blocked("BALANCE_REARM_PROOF_UNPROVEN")
                fresh_no_send=True
            if standard_projection is not None:
                remaining,active_count=standard_projection[3:]
            else:
                active=self._where(self.reservations,physical)
                residual=sa.func.coalesce(sa.func.sum(self.reservations.c.requested-self.reservations.c.filled),0)
                if _kr_expected_custody is not None:
                    remaining,active_count=conn.execute(sa.select(residual,sa.func.count()).where(
                        active,self.reservations.c.terminal.is_(False))).one()
                else:
                    remaining=conn.execute(sa.select(residual).where(active,self.reservations.c.terminal.is_(False))).scalar_one()
                    active_count=0
            if _kr_expected_custody is not None and active_count:return blocked("KR_NATIVE_UNRESOLVED_SELL")
            if qty>min(inventory["holding"],inventory["orderable"])-remaining:
                return blocked("INSUFFICIENT_UNRESERVED_CUSTODY")
            second_verified=False;third_verified=False
            if native_tp1:
                if not tp1_authority.validate_reservation(conn,_us_standard_tp1_proof,inventory):
                    return blocked("US_STANDARD_TP1_TARGET_OR_STAGE_CHANGED")
                second_verified=native_second;third_verified=native_third # exact same-writer typed proof only
            if native_runner:
                from .us_runner_stage_ledger import validate_runner_reservation
                if not validate_runner_reservation(conn,self,_us_runner_proof,scope=scope,identity=identity,
                        symbol=symbol,qty=qty,custody=inventory,outcomes=_us_runner_stage_tables[0],events=_us_runner_stage_tables[1]):
                    return blocked("US_RUNNER_STAGE_OR_CUSTODY_CHANGED")
            if _kr_stage_guard is not None:
                from .kr_tp_stage_ledger import validate_stage_guard
                if _kr_expected_custody is None or not validate_stage_guard(conn,self,_kr_stage_guard,
                        scope=scope,identity=identity,symbol=symbol):
                    return blocked("KR_NATIVE_STAGE_CHANGED")
            if native_infinite:
                from .kr_infinite_exit_ledger import read_kr_infinite_first_exit
                from .kr_infinite_protection import ACTION,FINAL_ACTION
                prior=read_kr_infinite_first_exit(conn,self,scope=scope,cycle=identity.lifecycle_id,
                    outcomes=_kr_infinite_stage_tables[0],events=_kr_infinite_stage_tables[1])
                if (identity.action==ACTION and prior.status!="KR_INF_INITIAL_EXIT_ABSENT"
                        or identity.action==FINAL_ACTION and (prior.status!="KR_INF_INITIAL_EXIT_VERIFIED"
                            or prior.native_reason=="TAKE_PROFIT_CAPITAL_RECOVERY"
                            or prior.digest!=_kr_infinite_proof.prior_exit_digest
                            or prior.portfolio_epoch!=_kr_infinite_proof.portfolio_epoch_id
                            or prior.residual!=inventory["holding"] or qty!=inventory["holding"])):
                    return blocked("KR_INF_INITIAL_EXIT_CHANGED")
            tqqq_retry=False
            if _tqqq_exit_proof is not None:
                from .tqqq_exit_ledger import first_exit,verified_post_tp1_holding,zero_stage_cancellation,partial_final_exit
                from .decision_payload import decode
                p=_tqqq_exit_proof
                if (inventory["holding"],inventory["orderable"])!=(p.holding,p.orderable):return blocked("TQQQ_NATIVE_CUSTODY_CHANGED")
                if remaining:return blocked("TQQQ_NATIVE_EXIT_PENDING")
                prior=first_exit(conn,self,scope=scope,cycle=identity.lifecycle_id,outcomes=_tqqq_stage_tables[0],events=_tqqq_stage_tables[1])
                if p.retry_parent is not None:
                    retry=zero_stage_cancellation(conn,self,scope=scope,cycle=identity.lifecycle_id,group=p.group,outcomes=_tqqq_stage_tables[0],events=_tqqq_stage_tables[1])
                    events=_tqqq_stage_tables[1]
                    ev=conn.execute(sa.select(events).where(events.c.identity==p.event_id,events.c.digest==p.event_digest)).mappings().one_or_none()
                    if (retry.status!="TQQQ_ZERO_STAGE_CANCEL_VERIFIED" or retry.attempt_id!=p.retry_parent or retry.digest!=p.retry_digest
                        or retry.requested!=qty or retry.holding!=inventory["holding"] or ev is None
                        or decode(ev["payload"],ev["digest"]).event.observed_at<=retry.observed_at):return blocked("TQQQ_ZERO_STAGE_RETRY_REVALIDATION_REQUIRED")
                    tqqq_retry=True
                if p.partial_parent is not None:
                    partial=partial_final_exit(conn,self,scope=scope,cycle=identity.lifecycle_id,group=p.group,
                        outcomes=_tqqq_stage_tables[0],events=_tqqq_stage_tables[1])
                    events=_tqqq_stage_tables[1]
                    ev=conn.execute(sa.select(events).where(events.c.identity==p.event_id,events.c.digest==p.event_digest)).mappings().one_or_none()
                    if (partial.status!="TQQQ_FINAL_PARTIAL_CANCEL_VERIFIED" or partial.attempt_id!=p.partial_parent
                        or partial.digest!=p.partial_digest or partial.residual!=qty or qty!=inventory["holding"] or qty!=inventory["orderable"]
                        or partial.post_tp1_state_digest!=p.post_tp1_state_digest or ev is None
                        or decode(ev["payload"],ev["digest"]).event.observed_at<=partial.observed_at
                        or p.group=="TP2" and (prior.status!="TQQQ_FIRST_EXIT_VERIFIED" or prior.digest!=p.prior_digest)
                        or p.group=="CAPITAL_RECOVERY" and p.prior_digest is not None):
                        return blocked("TQQQ_FINAL_PARTIAL_REVALIDATION_REQUIRED")
                    tqqq_retry=True
                elif p.group=="TP2":
                    if prior.status!="TQQQ_FIRST_EXIT_VERIFIED" or prior.digest!=p.prior_digest or qty!=inventory["orderable"]:
                        return blocked("TQQQ_NATIVE_STAGE_CHANGED")
                    if prior.residual!=inventory["holding"]:
                        expanded=verified_post_tp1_holding(conn,self,scope=scope,cycle=identity.lifecycle_id,prior=prior,holding=inventory["holding"])
                        if expanded is None or expanded!=p.post_tp1_state_digest:return blocked("TQQQ_NATIVE_STAGE_CHANGED")
                    elif p.post_tp1_state_digest is not None:return blocked("TQQQ_NATIVE_STAGE_CHANGED")
                elif (prior.status!="TQQQ_FIRST_EXIT_ABSENT" and not tqqq_retry) or p.prior_digest is not None or p.post_tp1_state_digest is not None:
                    return blocked("TQQQ_NATIVE_STAGE_CHANGED")
            # No retry permissions until a separate terminal-evidence path proves them.
            claim_args=dict(attempt_id=attempt_id,requested_qty=qty,client_order_key=client_order_key,
                fresh_validation=fresh_no_send or tqqq_retry or second_verified or third_verified,allow_partial_retry=False,_conn=conn)
            if second_verified or third_verified:
                tok=self._typed_tp1_claim_context.set((conn,_us_standard_tp1_proof))
                try:result=self.claims.acquire(identity,**claim_args)
                finally:self._typed_tp1_claim_context.reset(tok)
            else:result=self.claims.acquire(identity,**claim_args)
            if not result.acquired:
                return blocked("SEMANTIC_CLAIM_BLOCKED")
            conn.execute(self.reservations.insert().values(**physical,attempt_id=attempt_id,action_key=identity.action_key,writer_term=writer_term,client_key=client_order_key,requested=qty))
            if native_tp1:
                p=_us_standard_tp1_proof
                if third_verified:
                    import json
                    conn.execute(self.us_standard_tp1_third_proofs.insert().values(attempt_id=attempt_id,market="US",
                        account=identity.account_id,cycle=identity.lifecycle_id,stage="TP1",ordinal=3,
                        prior_chain_digest=json.loads(p.body)["terminal_chain_digest"],payload=p.body,proof_digest=p.digest))
                elif second_verified:
                    import json
                    conn.execute(self.us_standard_tp1_second_proofs.insert().values(attempt_id=attempt_id,market="US",
                        account=identity.account_id,cycle=identity.lifecycle_id,stage="TP1",ordinal=2,
                        prior_chain_digest=json.loads(p.body)["terminal_chain_digest"],payload=p.body,proof_digest=p.digest))
                else:
                    conn.execute(self.us_standard_tp1_proofs.insert().values(attempt_id=attempt_id,market="US",
                        account=identity.account_id,cycle=identity.lifecycle_id,stage="TP1",payload=p.body,proof_digest=p.digest))
            if native_runner:
                p=_us_runner_proof;payload=p.payload()
                conn.execute(self.us_runner_proofs.insert().values(attempt_id=attempt_id,account=identity.account_id,
                    cycle=identity.lifecycle_id,stage=p.stage,payload=payload,proof_digest=payload["digest"]))
            if _tqqq_exit_proof is not None:
                p=_tqqq_exit_proof;payload=p.payload()
                conn.execute(self.tqqq_exit_proofs.insert().values(attempt_id=attempt_id,market="US",account=identity.account_id,epoch=scope.epoch,cycle=identity.lifecycle_id,stage_group=p.group,payload=payload,proof_digest=payload["digest"]))
        return ReservationResult("RESERVED_NOT_DISPATCH_AUTHORIZED",attempt_id,qty)
