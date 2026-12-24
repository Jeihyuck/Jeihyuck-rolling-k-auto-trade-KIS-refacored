"""S08 isolated initial-BUY cash reservation using the native semantic claim.

No actual submission. Exact integer currency micros avoid float/DB rounding;
fee buffer and fresh broker spendable cash proof are explicit fixture inputs.
Existing risk, sector, frozen PREP, final quote and order gateway still required.
"""
from contextlib import nullcontext
from decimal import Decimal
from hashlib import sha256

import sqlalchemy as sa
from trader.execution_state import SemanticActionIdentity
from .decision_events import Scope
from .reservation_gateway import IsolatedReservationGateway,ReservationResult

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
          sa.CheckConstraint("qty>0 AND price_micros>0 AND fee_micros>=0 AND reserved_micros>0 AND filled_qty>=0 AND filled_qty<=qty AND filled_cost_micros>=0 AND filled_cost_micros<=reserved_micros"))
        self.cash_refreshes=sa.Table("cc_v4_iso_buy_cash_refresh",md,
          sa.Column("attempt_id",sa.String,primary_key=True),sa.Column("market",sa.String,nullable=False),
          sa.Column("account",sa.String,nullable=False),sa.Column("snapshot_id",sa.String,nullable=False),
          sa.Column("previous_snapshot_id",sa.String,nullable=False),sa.Column("proof_digest",sa.String(64),nullable=False),
          sa.UniqueConstraint("market","account","snapshot_id"))
    def reserve_initial_buy(self,*,scope,identity,symbol,attempt_id,client_order_key,qty,limit_price,
                            fee_buffer,currency,writer_term,cash_snapshot_id,custody_snapshot_id,
                            verified_fresh_cash,verified_entry_authorized,_conn=None):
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
        # Initial standard strategy only: dedicated ETF adds/recovery are a
        # separate path and must use their native independent cash policy.
        if scope.market=="KR":
            allowed=identity.strategy_owner=="PB1" and (identity.action.startswith("BUY_ENTRY:") or identity.action=="BUY_CLOSE_ENTRY:PB1-CLOSE") and symbol!="122630"
        else:
            allowed=identity.strategy_owner=="US_STANDARD" and identity.action=="ENTRY" and symbol!="TQQQ"
        if not allowed:return blocked("UNPROVEN_INITIAL_BUY_ACTION")
        try:
            price,fee=_micros(limit_price,currency),_micros(fee_buffer,currency)
        except ValueError:return blocked("UNPROVEN_EXACT_CASH_AMOUNT")
        required=qty*price+fee
        if price<=0 or required>MAX_MICROS:return blocked("UNPROVEN_EXACT_CASH_AMOUNT")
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
            if custody is None or custody["uncertain"] or custody["snapshot_id"]!=custody_snapshot_id or custody["holding"]!=0:return blocked("INITIAL_CUSTODY_UNPROVEN")
            if c.execute(sa.select(self.g.receipts.c.digest).where(self.g._where(self.g.receipts,physical),self.g.receipts.c.state.in_(("PENDING","CONFLICT"))).limit(1)).first() is not None:return blocked("FILL_EVIDENCE_PENDING")
            if c.execute(sa.select(self.g.reservations.c.attempt_id).where(self.g._where(self.g.reservations,physical),self.g.reservations.c.terminal.is_(False)).limit(1)).first() is not None:return blocked("PRIOR_SELL_RESERVATION_PENDING")
            bind=c.execute(sa.select(self.g.binding.c.symbol).where(self.g._where(self.g.binding,{**key,"epoch":scope.epoch,"owner":identity.strategy_owner,"lifecycle":identity.lifecycle_id}))).scalar_one_or_none()
            if bind!=symbol:return blocked("LIFECYCLE_SYMBOL_UNPROVEN")
            old=c.execute(sa.select(self.reserved).where(self.reserved.c.attempt_id==attempt_id)).mappings().one_or_none()
            if old is not None:
                exact=all(old[k]==v for k,v in {**physical,"epoch":scope.epoch,"action_key":identity.action_key,"client_key":client_order_key,"qty":qty,"price_micros":price,"fee_micros":fee,"currency":currency}.items())
                return blocked("ALREADY_RESERVED" if exact else "ATTEMPT_ID_CONFLICT")
            if c.execute(sa.select(self.reserved.c.attempt_id).where(self.g._where(self.reserved,physical),self.reserved.c.terminal.is_(False)).limit(1)).first() is not None:return blocked("SYMBOL_BUY_PENDING")
            # All outstanding account reservations, even older epochs, remain
            # charged until exact terminal proof. No release in this PR.
            reserved=c.execute(sa.select(sa.func.coalesce(sa.func.sum(self.reserved.c.reserved_micros),0)).where(self.g._where(self.reserved,key),self.reserved.c.terminal.is_(False))).scalar_one()
            if required>cash["spendable_micros"]-reserved:return blocked("INSUFFICIENT_UNRESERVED_CASH")
            result=self.g.claims.acquire(identity,attempt_id=attempt_id,requested_qty=qty,client_order_key=client_order_key,fresh_validation=False,allow_partial_retry=False,_conn=c)
            if not result.acquired:return blocked("SEMANTIC_CLAIM_BLOCKED")
            c.execute(self.reserved.insert().values(**physical,epoch=scope.epoch,attempt_id=attempt_id,action_key=identity.action_key,client_key=client_order_key,qty=qty,price_micros=price,fee_micros=fee,reserved_micros=required,currency=currency,writer_term=writer_term,terminal=False))
            return ReservationResult("CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",attempt_id,qty)
