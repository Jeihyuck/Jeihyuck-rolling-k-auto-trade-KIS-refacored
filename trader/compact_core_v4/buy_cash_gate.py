"""S08 isolated initial-BUY cash reservation using the native semantic claim.

No actual submission. Exact integer currency micros avoid float/DB rounding;
fee buffer and fresh broker spendable cash proof are explicit fixture inputs.
Existing risk, sector, frozen PREP, final quote and order gateway still required.
"""
from contextlib import nullcontext
from decimal import Decimal
from dataclasses import dataclass
from hashlib import sha256

import sqlalchemy as sa
from trader.execution_state import SemanticActionIdentity
from .decision_events import Scope
from .reservation_gateway import IsolatedReservationGateway,ReservationResult
from .us_projected_exposure import ProjectedExposure
from .decision_payload import _dump,_scope
from .holding_ownership import HoldingProof

MAX_MICROS=2**62-1


def _micros(value,currency):
    if not isinstance(value,Decimal) or not value.is_finite() or value<0:
        raise ValueError("exact nonnegative decimal required")
    if currency=="KRW" and value!=value.to_integral_value():raise ValueError("fractional KRW")
    # Use exact decimal tuple rather than context-dependent multiplication.
    numerator,denominator=value.as_integer_ratio()
    result,remainder=divmod(numerator*1_000_000,denominator)
    if remainder or result>MAX_MICROS:raise ValueError("currency amount outside isolated exact range")
    return result


@dataclass(frozen=True)
class IsolatedSlotAdmission:
    """One verified native per-Tick capacity snapshot, not a daily cap.

    No implicit reset on terminal status, time, writer takeover or cash refresh.
    A later independently verified new snapshot transition is a separate slice.
    """
    scope: Scope
    digest: str
    capacity: int
    exposure: ProjectedExposure|None=None
    snapshot_at: str|None=None
    holdings_digest: str|None=None


def risk_holdings_digest(proof):
    if not isinstance(proof,HoldingProof) or not proof.account_proven or proof.blocked:
        raise ValueError("verified complete holdings required")
    return sha256(_dump([_scope(proof.scope),[[p.symbol,p.owner,p.cycle_id,p.quantity,p.orderable]
        for p in proof.proven]]).encode()).hexdigest()


class IsolatedBuyCashGate:
    def __init__(self,gateway):
        if not isinstance(gateway,IsolatedReservationGateway):raise ValueError("isolated gateway required")
        self.g=gateway;self.engine=gateway.engine
        md=gateway.metadata
        self.cash=sa.Table("cc_v4_iso_buy_cash",md,
          sa.Column("market",sa.String,primary_key=True),sa.Column("account",sa.String,primary_key=True),
          sa.Column("currency",sa.String,nullable=False),sa.Column("epoch",sa.String,nullable=False),
          sa.Column("snapshot_id",sa.String,nullable=False),sa.Column("spendable_micros",sa.BigInteger,nullable=False),
          sa.Column("uncertain",sa.Boolean,nullable=False),sa.Column("revision",sa.Integer,nullable=False,server_default="0"),sa.CheckConstraint("spendable_micros>=0 AND revision>=0"))
        self.reserved=sa.Table("cc_v4_iso_buy_cash_reservation",md,
          sa.Column("attempt_id",sa.String,primary_key=True),
          sa.Column("market",sa.String,nullable=False),sa.Column("account",sa.String,nullable=False),
          sa.Column("symbol",sa.String,nullable=False),sa.Column("epoch",sa.String,nullable=False),
          sa.Column("action_key",sa.String(64),nullable=False),sa.Column("client_key",sa.String,nullable=False),
          sa.Column("writer_term",sa.Integer,nullable=False),
          sa.Column("qty",sa.Integer,nullable=False),sa.Column("price_micros",sa.BigInteger,nullable=False),
          sa.Column("fee_micros",sa.BigInteger,nullable=False),sa.Column("reserved_micros",sa.BigInteger,nullable=False),
          sa.Column("currency",sa.String,nullable=False),sa.Column("terminal",sa.Boolean,nullable=False),
          sa.Column("filled_qty",sa.Integer,nullable=False,server_default="0"),
          sa.Column("filled_cost_micros",sa.BigInteger,nullable=False,server_default="0"),
          sa.Column("native_economics_mode",sa.String),
          sa.Column("native_kr_order_required",sa.Boolean,nullable=False,server_default=sa.false()),
          sa.Column("native_infinite_buy_proof",sa.JSON),
          sa.Column("native_tqqq_buy_proof",sa.JSON),
          sa.Column("infinite_trade_date",sa.Date),
          sa.UniqueConstraint("market","account","symbol","infinite_trade_date"),
          sa.CheckConstraint("qty>0 AND price_micros>0 AND fee_micros>=0 AND reserved_micros>0 AND filled_qty>=0 AND filled_qty<=qty AND filled_cost_micros>=0 AND filled_cost_micros<=reserved_micros"))
        self.kr_infinite_units=sa.Table("cc_v4_iso_kr_infinite_units",md,
          sa.Column("market",sa.String,primary_key=True),sa.Column("account",sa.String,primary_key=True),
          sa.Column("epoch",sa.String,primary_key=True),sa.Column("cycle",sa.String,primary_key=True),
          sa.Column("portfolio_epoch",sa.String,nullable=False),sa.Column("attempt_id",sa.String,nullable=False),
          sa.Column("unit_no",sa.Integer,nullable=False),sa.Column("filled_qty",sa.Integer,nullable=False),
          sa.Column("filled_cost_micros",sa.BigInteger,nullable=False),sa.Column("terminal",sa.Boolean,nullable=False),
          sa.Column("state",sa.JSON,nullable=False),sa.Column("state_digest",sa.String(64),nullable=False),
          sa.Column("reservation_proof_digest",sa.String(64),nullable=False),
          sa.CheckConstraint("unit_no>=1 AND unit_no<=40 AND filled_qty>0 AND filled_cost_micros>0"))
        self.tqqq_cycle_state=sa.Table("cc_v4_iso_tqqq_cycle_state",md,
          sa.Column("market",sa.String,primary_key=True),sa.Column("account",sa.String,primary_key=True),
          sa.Column("epoch",sa.String,primary_key=True),sa.Column("cycle",sa.String,primary_key=True),
          sa.Column("attempt_id",sa.String,nullable=False),sa.Column("filled_qty",sa.Integer,nullable=False),
          sa.Column("filled_cost_micros",sa.BigInteger,nullable=False),sa.Column("core_micros",sa.BigInteger,nullable=False),
          sa.Column("reserve_micros",sa.BigInteger,nullable=False),sa.Column("holding",sa.Integer,nullable=False),
          sa.Column("fill_complete",sa.Boolean,nullable=False),sa.Column("custody_proven",sa.Boolean,nullable=False),
          sa.Column("state",sa.JSON,nullable=False),sa.Column("state_digest",sa.String(64),nullable=False),
          sa.Column("reservation_proof_digest",sa.String(64),nullable=False),
          sa.CheckConstraint("filled_qty>0 AND filled_cost_micros>0 AND core_micros>=0 AND reserve_micros>=0 AND holding>=0"))
        self.tqqq_cycle_close=sa.Table("cc_v4_iso_tqqq_cycle_close",md,
          sa.Column("market",sa.String,primary_key=True),sa.Column("account",sa.String,primary_key=True),
          sa.Column("epoch",sa.String,primary_key=True),sa.Column("cycle",sa.String,primary_key=True),
          sa.Column("exit_day",sa.Date,nullable=False),sa.Column("exit_attempt",sa.String,nullable=False),
          sa.Column("exit_digest",sa.String(64),nullable=False),sa.Column("cash_snapshot_id",sa.String,nullable=False),
          sa.Column("cash_proof_digest",sa.String(64),nullable=False),sa.Column("custody_snapshot_id",sa.String,nullable=False),
          sa.Column("custody_revision",sa.Integer,nullable=False),sa.Column("close_digest",sa.String(64),nullable=False))
        self.kr_infinite_cycle_close=sa.Table("cc_v4_iso_kr_infinite_cycle_close",md,
          sa.Column("market",sa.String,primary_key=True),sa.Column("account",sa.String,primary_key=True),
          sa.Column("epoch",sa.String,primary_key=True),sa.Column("cycle",sa.String,primary_key=True),
          sa.Column("portfolio_epoch",sa.String,nullable=False),sa.Column("exit_day",sa.Date,nullable=False),
          sa.Column("exit_attempt",sa.String,nullable=False),sa.Column("exit_digest",sa.String(64),nullable=False),
          sa.Column("cash_snapshot_id",sa.String,nullable=False),sa.Column("cash_proof_digest",sa.String(64),nullable=False),
          sa.Column("custody_snapshot_id",sa.String,nullable=False),sa.Column("custody_revision",sa.Integer,nullable=False),
          sa.Column("close_digest",sa.String(64),nullable=False))
        self.infinite_cycle_close_revalidation=sa.Table("cc_v4_iso_infinite_cycle_close_revalidation",md,
          sa.Column("market",sa.String,primary_key=True),sa.Column("account",sa.String,primary_key=True),
          sa.Column("epoch",sa.String,primary_key=True),sa.Column("cycle",sa.String,primary_key=True),
          sa.Column("close_digest",sa.String(64),nullable=False),sa.Column("cash_proof_digest",sa.String(64),nullable=False),
          sa.Column("evidence_digest",sa.String(64),nullable=False),sa.Column("cash_snapshot_id",sa.String,nullable=False),
          sa.Column("cash_revision",sa.Integer,nullable=False),sa.Column("original_order_source",sa.String(64),nullable=False),
          sa.Column("broker_source",sa.String(64),nullable=False),sa.Column("order_observed_at",sa.String,nullable=False),
          sa.Column("broker_observed_at",sa.String,nullable=False))
        self.tqqq_cycle_successor=sa.Table("cc_v4_iso_tqqq_cycle_successor",md,
          sa.Column("market",sa.String,primary_key=True),sa.Column("account",sa.String,primary_key=True),
          sa.Column("epoch",sa.String,primary_key=True),sa.Column("previous_cycle",sa.String,primary_key=True),
          sa.Column("next_cycle",sa.String,nullable=False),sa.Column("attempt_id",sa.String,nullable=False,unique=True),
          sa.Column("close_digest",sa.String(64),nullable=False),
          sa.UniqueConstraint("market","account","epoch","next_cycle"))
        self.kr_infinite_cycle_successor=sa.Table("cc_v4_iso_kr_infinite_cycle_successor",md,
          sa.Column("market",sa.String,primary_key=True),sa.Column("account",sa.String,primary_key=True),
          sa.Column("epoch",sa.String,primary_key=True),sa.Column("previous_cycle",sa.String,primary_key=True),
          sa.Column("next_cycle",sa.String,nullable=False),sa.Column("attempt_id",sa.String,nullable=False,unique=True),
          sa.Column("portfolio_epoch",sa.String,nullable=False),sa.Column("close_digest",sa.String(64),nullable=False),
          sa.UniqueConstraint("market","account","epoch","next_cycle"))
        self.cash_refreshes=sa.Table("cc_v4_iso_buy_cash_refresh",md,
          sa.Column("attempt_id",sa.String,primary_key=True),sa.Column("market",sa.String,nullable=False),
          sa.Column("account",sa.String,nullable=False),sa.Column("snapshot_id",sa.String,nullable=False),
          sa.Column("previous_snapshot_id",sa.String,nullable=False),sa.Column("proof_digest",sa.String(64),nullable=False),
          sa.UniqueConstraint("market","account","snapshot_id"))
        # Explicit isolated original US terminal source lineage. Legacy
        # synthetic fixture cash journals never become owned native proof.
        self.native_us_terminal_cash=sa.Table("cc_v4_iso_native_us_terminal_cash",md,
          sa.Column("attempt_id",sa.String,primary_key=True),
          sa.Column("market",sa.String,nullable=False),sa.Column("account",sa.String,nullable=False),
          sa.Column("epoch",sa.String,nullable=False),sa.Column("symbol",sa.String,nullable=False),
          sa.Column("action_key",sa.String,nullable=False),sa.Column("writer_term",sa.Integer,nullable=False),
          sa.Column("snapshot_id",sa.String,nullable=False),sa.Column("proof_digest",sa.String(64),nullable=False),
          sa.Column("source_digest",sa.String(64),nullable=False),sa.Column("receipt_digest",sa.String(64),nullable=False),
          sa.Column("proof_body",sa.JSON,nullable=False),
          sa.UniqueConstraint("market","account","snapshot_id"))
        self.sell_cash_refreshes=sa.Table("cc_v4_iso_sell_cash_refresh",md,
          sa.Column("market",sa.String,primary_key=True),sa.Column("account",sa.String,primary_key=True),
          sa.Column("snapshot_id",sa.String,primary_key=True),
          sa.Column("previous_snapshot_id",sa.String,nullable=False),
          sa.Column("proof_digest",sa.String(64),nullable=False),
          sa.Column("source_digest",sa.String(64),nullable=False),
          sa.UniqueConstraint("market","account","source_digest"))
        self.slot_budget=sa.Table("cc_v4_iso_entry_slot_budget",md,
          sa.Column("market",sa.String,primary_key=True),sa.Column("account",sa.String,primary_key=True),
          sa.Column("epoch",sa.String,nullable=False),sa.Column("digest",sa.String(64),nullable=False),
          sa.Column("capacity",sa.Integer,nullable=False),sa.Column("exposure_digest",sa.String(64)),sa.Column("snapshot_at",sa.String),sa.Column("holdings_digest",sa.String(64)),sa.CheckConstraint("capacity>0"))
        self.slot_claims=sa.Table("cc_v4_iso_entry_slot_claim",md,
          sa.Column("attempt_id",sa.String,primary_key=True),sa.Column("market",sa.String,nullable=False),
          sa.Column("account",sa.String,nullable=False),sa.Column("epoch",sa.String,nullable=False),
          sa.Column("digest",sa.String(64),nullable=False),sa.Column("cluster",sa.String),sa.Column("notional_micros",sa.BigInteger),sa.Index("ix_cc_v4_iso_slot_account","market","account"))
        self.risk_refreshes=sa.Table("cc_v4_iso_entry_risk_refresh",md,
          sa.Column("market",sa.String,primary_key=True),sa.Column("account",sa.String,primary_key=True),
          sa.Column("previous_digest",sa.String(64),primary_key=True),sa.Column("new_digest",sa.String(64),nullable=False),
          sa.Column("proof_digest",sa.String(64),nullable=False),
          # Canonical original transition proof + prior budget for a strict
          # post-local-retirement rollover chain. Existing replay identity stays.
          sa.Column("transition_payload",sa.Text),sa.Column("transition_digest",sa.String(64)),
          sa.UniqueConstraint("market","account","new_digest"))
    def reserve_initial_buy(self,*,scope,identity,symbol,attempt_id,client_order_key,qty,limit_price,
                            fee_buffer,currency,writer_term,cash_snapshot_id,custody_snapshot_id,
                            verified_fresh_cash,verified_entry_authorized,_conn=None,_slot_admission=None,_kr_infinite_add=None,_tqqq_buy=None,_tqqq_close_tables=None,_kr_close_tables=None,_prepared_us_retry=None):
        blocked=lambda reason:ReservationResult(reason,attempt_id)
        if (not isinstance(scope,Scope) or not isinstance(identity,SemanticActionIdentity)
                or identity.env!="practice" or identity.market!=scope.market
                or identity.account_id!=sha256(scope.account.encode()).hexdigest()
                or identity.trading_epoch_id!=scope.epoch or identity.trade_date!=scope.trading_date
                or currency!=("KRW" if scope.market=="KR" else "USD")
                or type(qty) is not int or not 0<qty<=2**31-1 or type(writer_term) is not int
                or any(not isinstance(v,str) or not v for v in (symbol,attempt_id,client_order_key,cash_snapshot_id,custody_snapshot_id))
                or verified_fresh_cash is not True or verified_entry_authorized is not True):
            return blocked("UNPROVEN_BUY_SCOPE_OR_INPUT")
        if _slot_admission is not None and (not isinstance(_slot_admission,IsolatedSlotAdmission)
                or scope.market!="US" or _slot_admission.scope!=scope
                or type(_slot_admission.capacity) is not int or not 0<_slot_admission.capacity<=2**31-1
                or not isinstance(_slot_admission.digest,str) or len(_slot_admission.digest)!=64
                or any(ch not in "0123456789abcdef" for ch in _slot_admission.digest)):
            return blocked("SLOT_SNAPSHOT_UNPROVEN")
        exposure=None if _slot_admission is None else _slot_admission.exposure
        if exposure is not None and (not isinstance(exposure,ProjectedExposure) or not exposure.valid()):
            return blocked("US_PROJECTED_EXPOSURE_UNPROVEN")
        exposure_digest=None if exposure is None else exposure.digest
        # Initial standard strategy only: dedicated ETF adds/recovery are a
        # separate path and must use their native independent cash policy.
        if _kr_infinite_add is not None and _tqqq_buy is not None:return blocked("UNPROVEN_INITIAL_BUY_ACTION")
        if _tqqq_buy is not None:
            from .tqqq_native_buy import TQQQBuyProof
            allowed=(type(_tqqq_buy) is TQQQBuyProof and scope.market=="US" and symbol=="TQQQ"
                and identity.strategy_owner=="TQQQ_INFINITE" and identity.action=="TQQQ_INFINITE_BUY"
                and identity.action_instance==scope.trading_date.isoformat() and _slot_admission is None
                and _tqqq_buy.identity==identity and _tqqq_buy.scope==scope and _tqqq_buy.symbol==symbol
                and _tqqq_buy.qty==qty and _tqqq_buy.cash_snapshot_id==cash_snapshot_id
                and _tqqq_buy.custody_snapshot_id==custody_snapshot_id
                and client_order_key==f"TQQQ_INF_V3:{identity.lifecycle_id}:{scope.trading_date.isoformat()}:BUY")
        elif _kr_infinite_add is not None:
            from .kr_infinite_add import KRInfiniteAddProof,ADD_PREFIX
            allowed=(isinstance(_kr_infinite_add,KRInfiniteAddProof) and scope.market=="KR"
                and identity.strategy_owner=="KR_INFINITE" and symbol=="122630" and _slot_admission is None
                and _kr_infinite_add.identity==identity and _kr_infinite_add.scope==scope and _kr_infinite_add.symbol==symbol
                and _kr_infinite_add.trade_date==scope.trading_date and identity.action_instance is None
                and identity.action==ADD_PREFIX+str(_kr_infinite_add.unit_no)
                and type(_kr_infinite_add.unit_no) is int and 1<=_kr_infinite_add.unit_no<=40
                and _kr_infinite_add.qty==qty and _kr_infinite_add.cash_snapshot_id==cash_snapshot_id
                and _kr_infinite_add.custody_snapshot_id==custody_snapshot_id
                and ((_kr_infinite_add.unit_no==1 and _kr_infinite_add.holding==0 and isinstance(_kr_infinite_add.new_cycle_digest,str))
                     or (_kr_infinite_add.unit_no>1 and _kr_infinite_add.holding>0 and _kr_infinite_add.new_cycle_digest is None)))
        elif scope.market=="KR":
            allowed=identity.strategy_owner=="PB1" and (identity.action.startswith("BUY_ENTRY:") or identity.action=="BUY_CLOSE_ENTRY:PB1-CLOSE") and symbol!="122630"
        else:
            allowed=identity.strategy_owner=="US_STANDARD" and identity.action=="ENTRY" and symbol!="TQQQ"
        if not allowed:return blocked("UNPROVEN_INITIAL_BUY_ACTION")
        try:
            price,fee=_micros(limit_price,currency),_micros(fee_buffer,currency)
        except ValueError:return blocked("UNPROVEN_EXACT_CASH_AMOUNT")
        required=qty*price+fee
        if price<=0 or required>MAX_MICROS:return blocked("UNPROVEN_EXACT_CASH_AMOUNT")
        if _kr_infinite_add is not None and (price!=_kr_infinite_add.price_micros or fee!=_kr_infinite_add.fee_micros
                or required>_kr_infinite_add.available_micros
                or qty*price>min(_kr_infinite_add.unit_budget_micros,_kr_infinite_add.remaining_capital_micros)):
            return blocked("KR_INF_ADD_NATIVE_CAPITAL_LIMIT")
        if _tqqq_buy is not None:
            from .tqqq_native_buy import defensive_micro_budget_valid
            if not defensive_micro_budget_valid(_tqqq_buy.payload()["data"]):return blocked("TQQQ_DEFENSIVE_MICRO_BUDGET_EXCEEDED")
        if _tqqq_buy is not None and (price!=_tqqq_buy.price_micros or fee!=_tqqq_buy.fee_micros
                or required>_tqqq_buy.available_micros or _tqqq_buy.daily_committed_micros+qty*price>_tqqq_buy.daily_cap_micros
                or _tqqq_buy.cycle_committed_micros+qty*price>_tqqq_buy.cycle_cap_micros):
            return blocked("TQQQ_NATIVE_CAPITAL_OR_CASH_BLOCK")
        key=dict(market=scope.market,account=identity.account_id)
        physical={**key,"symbol":symbol}
        if _conn is not None and (_conn.engine is not self.engine or not _conn.in_transaction()):
            raise ValueError("same isolated active transaction required")
        with (self.engine.begin() if _conn is None else nullcontext(_conn)) as c:
            writer=self.g._locked(c,self.g.writer,key,"term")
            if writer is None or writer["epoch"]!=scope.epoch or writer["term"]!=writer_term:return blocked("WRITER_NOT_CURRENT")
            cash=self.g._locked(c,self.cash,key,"spendable_micros")
            if cash is None or cash["uncertain"] or cash["epoch"]!=scope.epoch or cash["currency"]!=currency or cash["snapshot_id"]!=cash_snapshot_id:return blocked("CASH_UNPROVEN")
            if c.execute(sa.select(self.g.custody.c.symbol).where(self.g._where(self.g.custody,key),self.g.custody.c.uncertain_reason=="CANCEL_IDENTITY_CONFLICT").limit(1)).first():return blocked("ACCOUNT_CANCEL_CONFLICT")
            custody=self.g._locked(c,self.g.custody,physical,"holding")
            if custody is None or custody["uncertain"] or custody["snapshot_id"]!=custody_snapshot_id:return blocked("INITIAL_CUSTODY_UNPROVEN")
            if _tqqq_buy is not None:
                if (custody["holding"],custody["orderable"])!=(_tqqq_buy.holding,_tqqq_buy.orderable):
                    return blocked("TQQQ_NATIVE_CUSTODY_CHANGED")
            elif _kr_infinite_add is None:
                if custody["holding"]!=0:return blocked("INITIAL_CUSTODY_UNPROVEN")
            elif (custody["holding"],custody["orderable"])!=(_kr_infinite_add.holding,_kr_infinite_add.orderable):
                return blocked("KR_INF_ADD_CUSTODY_CHANGED")
            if c.execute(sa.select(self.g.receipts.c.digest).where(self.g._where(self.g.receipts,physical),self.g.receipts.c.state.in_(("PENDING","CONFLICT"))).limit(1)).first() is not None:return blocked("FILL_EVIDENCE_PENDING")
            if c.execute(sa.select(self.g.reservations.c.attempt_id).where(self.g._where(self.g.reservations,physical),self.g.reservations.c.terminal.is_(False)).limit(1)).first() is not None:return blocked("PRIOR_SELL_RESERVATION_PENDING")
            bind=c.execute(sa.select(self.g.binding.c.symbol).where(self.g._where(self.g.binding,{**key,"epoch":scope.epoch,"owner":identity.strategy_owner,"lifecycle":identity.lifecycle_id}))).scalar_one_or_none()
            if bind!=symbol:return blocked("LIFECYCLE_SYMBOL_UNPROVEN")
            budget=c.execute(sa.select(self.slot_budget).where(self.g._where(self.slot_budget,key))).mappings().one_or_none()
            if _tqqq_buy is None and budget is not None and _slot_admission is None:return blocked("SLOT_ADMISSION_REQUIRED")
            if _tqqq_buy is None and budget is not None and (budget["epoch"]!=scope.epoch or budget["digest"]!=_slot_admission.digest
                    or budget["capacity"]!=_slot_admission.capacity):
                return blocked("SLOT_SNAPSHOT_REFRESH_REQUIRED")
            if _tqqq_buy is None and budget is not None and (budget["snapshot_at"]!=_slot_admission.snapshot_at or
                    budget["holdings_digest"]!=_slot_admission.holdings_digest):
                return blocked("SLOT_SNAPSHOT_REFRESH_REQUIRED")
            if _tqqq_buy is None and budget is not None and budget["exposure_digest"]!=exposure_digest:
                return blocked("US_PROJECTED_EXPOSURE_REFRESH_REQUIRED")
            kr_successor=None
            if _kr_infinite_add is not None:
                from .kr_infinite_protection import ACTION,FINAL_ACTION
                a=self.g.actions
                if _kr_infinite_add.unit_no==1:
                    prior_exists=c.execute(sa.select(a.c.action_key).where(a.c.env=="practice",a.c.market=="KR",
                        a.c.account_id==identity.account_id,a.c.strategy_owner=="KR_INFINITE",
                        sa.or_(a.c.lifecycle_id!=identity.lifecycle_id,a.c.trading_epoch_id!=scope.epoch)).limit(1)).first() is not None
                    if _kr_infinite_add.completed_cycle is not None:
                        from .kr_infinite_cycle_close import kr_successor_reservation_values
                        if not isinstance(_kr_close_tables,tuple) or len(_kr_close_tables)!=2:
                            return blocked("KR_INF_NEW_CYCLE_PREDECESSOR_REQUIRED")
                        kr_successor=kr_successor_reservation_values(c,self,scope=scope,proof=_kr_infinite_add,
                            attempt_id=attempt_id,outcomes=_kr_close_tables[0],events=_kr_close_tables[1])
                        if kr_successor is None:return blocked("KR_INF_NEW_CYCLE_PREDECESSOR_REQUIRED")
                    elif prior_exists:return blocked("KR_INF_NEW_CYCLE_PREDECESSOR_REQUIRED")
                elif _kr_infinite_add.completed_cycle is not None:return blocked("KR_INF_NEW_CYCLE_PREDECESSOR_REQUIRED")
                if c.execute(sa.select(a.c.action_key).where(a.c.env=="practice",a.c.market=="KR",
                    a.c.account_id==identity.account_id,a.c.trading_epoch_id==scope.epoch,
                    a.c.lifecycle_id==identity.lifecycle_id,a.c.strategy_owner=="KR_INFINITE",
                    a.c.action.in_((ACTION,FINAL_ACTION))).limit(1)).first():
                    return blocked("KR_INF_ADD_EXIT_STAGE_PRESENT")
            successor=None
            if _tqqq_buy is not None and _tqqq_buy.holding==0:
                from .tqqq_cycle_close import successor_reservation_values
                a=self.g.actions
                prior_exists=c.execute(sa.select(a.c.action_key).where(a.c.env=="practice",a.c.market=="US",a.c.account_id==identity.account_id,
                    a.c.strategy_owner=="TQQQ_INFINITE",a.c.lifecycle_id!=identity.lifecycle_id).limit(1)).first() is not None
                if _tqqq_buy.completed_cycle is not None:
                    if not isinstance(_tqqq_close_tables,tuple) or len(_tqqq_close_tables)!=2:return blocked("TQQQ_NEW_CYCLE_PREDECESSOR_REQUIRED")
                    successor=successor_reservation_values(c,self,scope=scope,proof=_tqqq_buy,attempt_id=attempt_id,
                        outcomes=_tqqq_close_tables[0],events=_tqqq_close_tables[1])
                    if successor is None:return blocked("TQQQ_NEW_CYCLE_PREDECESSOR_REQUIRED")
                elif prior_exists:return blocked("TQQQ_NEW_CYCLE_PREDECESSOR_REQUIRED")
            elif _tqqq_buy is not None and _tqqq_buy.completed_cycle is not None:
                return blocked("TQQQ_NEW_CYCLE_PREDECESSOR_REQUIRED")
            if _slot_admission is not None and budget is None:
                # Unknown preexisting claims cannot silently disappear from a new budget.
                if c.execute(sa.select(self.reserved.c.attempt_id).where(
                        self.g._where(self.reserved,key),self.reserved.c.terminal.is_(False),self.reserved.c.infinite_trade_date.is_(None)).limit(1)).first():
                    return blocked("PRIOR_UNTRACKED_BUY_RESERVATION")
            old=c.execute(sa.select(self.reserved).where(self.reserved.c.attempt_id==attempt_id)).mappings().one_or_none()
            if old is not None:
                exact=all(old[k]==v for k,v in {**physical,"epoch":scope.epoch,"action_key":identity.action_key,"client_key":client_order_key,"qty":qty,"price_micros":price,"fee_micros":fee,"currency":currency}.items())
                if _kr_infinite_add is not None:
                    exact=exact and old["native_infinite_buy_proof"]==_kr_infinite_add.payload()
                elif old["native_infinite_buy_proof"] is not None:exact=False
                if _tqqq_buy is not None:exact=exact and old["native_tqqq_buy_proof"]==_tqqq_buy.payload()
                elif old["native_tqqq_buy_proof"] is not None:exact=False
                if _slot_admission is not None:
                    slot=c.execute(sa.select(self.slot_claims).where(self.slot_claims.c.attempt_id==attempt_id)).mappings().one_or_none()
                    exact=exact and slot is not None and all(slot[k]==v for k,v in {**key,"epoch":scope.epoch,"digest":_slot_admission.digest,"cluster":None if exposure is None else exposure.cluster,"notional_micros":None if exposure is None else qty*price}.items())
                return blocked("ALREADY_RESERVED" if exact else "ATTEMPT_ID_CONFLICT")
            if _kr_infinite_add is not None:
                if c.execute(sa.select(self.reserved.c.attempt_id).where(
                        self.g._where(self.reserved,physical),self.reserved.c.infinite_trade_date==scope.trading_date).limit(1)).first():
                    return blocked("KR_INF_ADD_DAILY_UNIT_RESERVED")
                if c.execute(sa.select(self.reserved.c.attempt_id).select_from(self.reserved.join(
                        self.g.actions,self.g.actions.c.action_key==self.reserved.c.action_key)).where(
                        self.g._where(self.reserved,physical),self.g.actions.c.lifecycle_id==identity.lifecycle_id,
                        self.g.actions.c.strategy_owner=="KR_INFINITE",self.reserved.c.infinite_trade_date.is_not(None)).limit(1)).first():
                    from .kr_infinite_unit_state import verify_next_kr_unit
                    if not verify_next_kr_unit(c,self,scope=scope,proof_payload=_kr_infinite_add.payload(),kr_stage_tables=_kr_close_tables):
                        return blocked("KR_INF_ADD_PRIOR_UNIT_PROOF_REQUIRED")
            if _tqqq_buy is not None:
                if c.execute(sa.select(self.reserved.c.attempt_id).where(self.g._where(self.reserved,physical),
                        self.reserved.c.infinite_trade_date==scope.trading_date).limit(1)).first():
                    return blocked("TQQQ_DAILY_BUY_RESERVED")
                if c.execute(sa.select(self.reserved.c.attempt_id).select_from(self.reserved.join(self.g.actions,
                        self.g.actions.c.action_key==self.reserved.c.action_key)).where(self.g._where(self.reserved,physical),
                        self.g.actions.c.lifecycle_id==identity.lifecycle_id,self.g.actions.c.strategy_owner=="TQQQ_INFINITE",
                        self.reserved.c.infinite_trade_date.is_not(None)).limit(1)).first():
                    from .tqqq_cycle_settlement import ready_tqqq_predecessor
                    prior=ready_tqqq_predecessor(c,self,proof_data=_tqqq_buy.payload()["data"],stage_tables=_tqqq_close_tables)
                    if prior is None or _tqqq_buy.prior_state_digest!=prior:return blocked("TQQQ_PREVIOUS_NATIVE_BUY_SETTLEMENT_REQUIRED")
                elif _tqqq_buy.prior_state_digest is not None:return blocked("TQQQ_PREVIOUS_NATIVE_BUY_SETTLEMENT_REQUIRED")
            if c.execute(sa.select(self.reserved.c.attempt_id).where(self.g._where(self.reserved,physical),self.reserved.c.terminal.is_(False)).limit(1)).first() is not None:return blocked("SYMBOL_BUY_PENDING")
            # All outstanding account reservations, even older epochs, remain
            # charged until exact terminal or independently proven local never-armed recovery.
            reserved=c.execute(sa.select(sa.func.coalesce(sa.func.sum(self.reserved.c.reserved_micros),0)).where(self.g._where(self.reserved,key),self.reserved.c.terminal.is_(False))).scalar_one()
            if required>cash["spendable_micros"]-reserved:return blocked("INSUFFICIENT_UNRESERVED_CASH")
            if _slot_admission is not None:
                if exposure is None:
                    used=c.execute(sa.select(sa.func.count()).select_from(self.slot_claims).where(
                        self.g._where(self.slot_claims,key),self.slot_claims.c.digest==_slot_admission.digest)).scalar_one()
                else:
                    # One grouped query counts admitted slots and adds all
                    # not-yet-reflected projected exposure, including terminal
                    # attempts until a verified next-snapshot transition.
                    rows=c.execute(sa.select(self.slot_claims.c.cluster,sa.func.count(),
                        sa.func.sum(self.slot_claims.c.notional_micros),
                        sa.func.count(self.slot_claims.c.notional_micros)).where(
                        self.g._where(self.slot_claims,key),self.slot_claims.c.digest==_slot_admission.digest).group_by(self.slot_claims.c.cluster)).all()
                    if any(cluster is None or amount is None or n!=known for cluster,n,amount,known in rows):
                        return blocked("US_PROJECTED_EXPOSURE_UNPROVEN")
                    used=sum(n for _,n,_,_ in rows)
                    reason=exposure.block_reason({cluster:int(amount) for cluster,_,amount,_ in rows},qty*price)
                    if reason:return blocked(reason)
                if used>=_slot_admission.capacity:return blocked("US_NEW_POSITION_SLOTS_RESERVED")
            fresh_retry=False
            if _prepared_us_retry is not None:
                from .us_prepared_buy_retirement import authorize_prepared_retry
                if (_conn is None or _slot_admission is None or _kr_infinite_add is not None or _tqqq_buy is not None
                        or not authorize_prepared_retry(c,self,_prepared_us_retry,scope=scope,identity=identity,
                            symbol=symbol,attempt_id=attempt_id,client_key=client_order_key,qty=qty,
                            price_micros=price,fee_micros=fee,currency=currency,writer_term=writer_term,
                            cash_snapshot_id=cash_snapshot_id,custody_snapshot_id=custody_snapshot_id,admission=_slot_admission)):
                    return blocked("US_PREPARED_BUY_NO_SEND_RETRY_UNPROVEN")
                fresh_retry=True
            result=self.g.claims.acquire(identity,attempt_id=attempt_id,requested_qty=qty,client_order_key=client_order_key,fresh_validation=fresh_retry,allow_partial_retry=False,_conn=c)
            if not result.acquired:return blocked("SEMANTIC_CLAIM_BLOCKED")
            if successor is not None:
                c.execute(self.tqqq_cycle_successor.insert().values(**successor))
            if kr_successor is not None:
                c.execute(self.kr_infinite_cycle_successor.insert().values(**kr_successor))
            c.execute(self.reserved.insert().values(**physical,epoch=scope.epoch,attempt_id=attempt_id,action_key=identity.action_key,client_key=client_order_key,qty=qty,price_micros=price,fee_micros=fee,reserved_micros=required,currency=currency,writer_term=writer_term,terminal=False,
                native_kr_order_required=_kr_infinite_add is not None,
                native_infinite_buy_proof=None if _kr_infinite_add is None else _kr_infinite_add.payload(),
                native_tqqq_buy_proof=None if _tqqq_buy is None else _tqqq_buy.payload(),
                infinite_trade_date=scope.trading_date if _kr_infinite_add is not None or _tqqq_buy is not None else None))
            if _slot_admission is not None:
                if budget is None:
                    c.execute(self.slot_budget.insert().values(**key,epoch=scope.epoch,digest=_slot_admission.digest,capacity=_slot_admission.capacity,exposure_digest=exposure_digest,snapshot_at=_slot_admission.snapshot_at,holdings_digest=_slot_admission.holdings_digest))
                c.execute(self.slot_claims.insert().values(**key,epoch=scope.epoch,digest=_slot_admission.digest,attempt_id=attempt_id,cluster=None if exposure is None else exposure.cluster,notional_micros=None if exposure is None else qty*price))
            return ReservationResult("CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",attempt_id,qty)
