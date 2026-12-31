"""Exact current US native terminal BUY cash source; isolated verified adapter only.

Original order pages, account cash/holdings, and the native per-order fee
witness are distinct sources. No fee buffer inference, balance-based fill,
cancellation, order authority or real KIS access.
"""
from dataclasses import dataclass
from datetime import datetime,date,timedelta
from decimal import Decimal
from hashlib import sha256

from trader.execution_state import SemanticActionIdentity
from trader.settlement.core import SettlementObservation,SettlementConflict,canonical_settlement_key,_evidence_id
from .decision_events import Scope
from .close_review import FinalBrokerSnapshot,_proof_valid
from .recovery_sources import OriginalBook
from .settlement_inbox import _digest
from .buy_cash_gate import _micros
from .original_ack_identity import original_ack_aliases

AGE=timedelta(seconds=30)


class USBuyCashSourceExpired(RuntimeError):
    pass


@dataclass(frozen=True)
class USBuyFeeWitness:
    account_scope:str
    epoch:str
    trading_date:date
    exchange:str
    broker_order_no:str
    fee:Decimal
    observed_at:datetime
    source:str
    source_digest:str
    authoritative:bool


@dataclass(frozen=True)
class USBuyCashSource:
    broker:FinalBrokerSnapshot
    book:OriginalBook
    fee:USBuyFeeWitness


@dataclass(frozen=True)
class USTQQQBuyCashSource:
    """Distinct exact dedicated-cycle original order, fee and account source."""
    broker:FinalBrokerSnapshot
    book:OriginalBook
    fee:USBuyFeeWitness


def native_us_cash_domain(source):
    if type(source) is USBuyCashSource:return "US_NATIVE_TERMINAL_BUY_CASH_V1"
    if type(source) is USTQQQBuyCashSource:return "US_NATIVE_TQQQ_TERMINAL_BUY_CASH_V1"
    raise ValueError("unknown US native terminal cash source")


def native_us_cash_aliases(source,broker_order_no):
    # TQQQ existing dedicated order identity is raw exact, not the standard
    # US PB1 zero-padded presentation alias rule.
    return ((broker_order_no,) if type(source) is USTQQQBuyCashSource
        else original_ack_aliases("US",broker_order_no))


def _sha(value):
    return isinstance(value,str) and len(value)==64 and all(x in "0123456789abcdef" for x in value)


def _aware(v):return isinstance(v,datetime) and v.tzinfo is not None and v.utcoffset() is not None


def us_buy_cash_source_digest(source):
    s=source.broker.scope
    return _digest(dict(kind=native_us_cash_domain(source),market=s.market,
        account=sha256(s.account.encode()).hexdigest(),epoch=s.epoch,date=s.trading_date.isoformat(),
        balance_digest=source.broker.source_digest,balance_at=source.broker.observed_at.isoformat(),
        currency=source.broker.currency,spendable=str(source.broker.spendable),
        holdings=[(r.symbol,r.holding,r.orderable) for r in sorted(source.broker.holdings,key=lambda r:r.symbol)],
        book_digest=source.book.rows_sha256,book_query=source.book.query_id,book_at=source.book.observed_at.isoformat(),
        fee_digest=source.fee.source_digest,fee_at=source.fee.observed_at.isoformat(),
        fee=str(source.fee.fee),exchange=source.fee.exchange,order=source.fee.broker_order_no))


def source_clock_current(source,scope,now):
    if type(source) not in (USBuyCashSource,USTQQQBuyCashSource) or type(source.book) is not OriginalBook or type(source.fee) is not USBuyFeeWitness or type(source.broker) is not FinalBrokerSnapshot:
        return False
    try:
        return (_aware(now) and _proof_valid(source.broker,source.broker.observed_at,now,scope)
            and now-AGE<=source.broker.observed_at
            and _aware(source.book.observed_at) and _aware(source.fee.observed_at)
            and now-AGE<=source.book.observed_at<=source.broker.observed_at<=now
            and now-AGE<=source.fee.observed_at<=source.broker.observed_at)
    except (ValueError,TypeError,AttributeError,ArithmeticError):return False


def source_identity_current(source,scope,identity,proof,now):
    if not source_clock_current(source,scope,now):return False
    try:
        acct=sha256(scope.account.encode()).hexdigest()
        dedicated=type(source) is USTQQQBuyCashSource
        owner="TQQQ_INFINITE" if dedicated else "US_STANDARD"
        action="TQQQ_INFINITE_BUY" if dedicated else "ENTRY"
        return (type(scope) is Scope and scope.market=="US" and isinstance(identity,SemanticActionIdentity)
            and identity.market=="US" and identity.env=="practice" and identity.account_id==acct
            and identity.trading_epoch_id==scope.epoch and identity.trade_date==scope.trading_date
            and identity.strategy_owner==owner and identity.action==action
            and (not dedicated or identity.action_instance==scope.trading_date.isoformat())
            and source.book.verified(market="US",account_scope=acct,query_date=scope.trading_date,
                started=now-AGE,ended=now)
            and source.fee.account_scope==acct and source.fee.epoch==scope.epoch
            and source.fee.trading_date==scope.trading_date and type(source.fee.trading_date) is date
            and source.fee.source=="kis_authenticated_order_fee" and source.fee.authoritative is True
            and _sha(source.fee.source_digest) and isinstance(source.fee.fee,Decimal)
            and source.fee.fee.is_finite() and source.fee.fee>=0
            and source.fee.fee==proof.fee and source.fee.exchange==proof.exchange
            and isinstance(source.fee.broker_order_no,str) and source.fee.broker_order_no in native_us_cash_aliases(source,proof.broker_order_no)
            and source.broker.spendable==proof.spendable and proof.currency=="USD"
            and proof.source_digest==us_buy_cash_source_digest(source))
    except (ValueError,TypeError,AttributeError,KeyError,ArithmeticError):return False


def verify_us_terminal_cash_source(source,*,scope,identity,symbol,attempt_id,proof,now,ack,reservation,ledger,economic,receipt):
    if not source_identity_current(source,scope,identity,proof,now):return False
    try:
        dedicated=type(source) is USTQQQBuyCashSource
        owner="TQQQ_INFINITE" if dedicated else "US_STANDARD"
        aliases=native_us_cash_aliases(source,ack["broker_order_no"])
        if (not aliases or proof.broker_order_no not in aliases or source.fee.broker_order_no not in aliases
                or source.fee.exchange!=ack["exchange"] or dedicated!=(symbol=="TQQQ")):return False
        if not isinstance(ack["proof_digest"],str) or not ack["proof_digest"]:return False
        if ack.get("native_received_at") is not None:
            ack_at=datetime.fromisoformat(ack["native_received_at"])
            if not _aware(ack_at) or min(source.book.observed_at,source.fee.observed_at,source.broker.observed_at)<ack_at:return False
        matches=[r for r in source.book.rows if r.exchange==ack["exchange"] and r.order_no in aliases]
        if len(matches)!=1:return False
        order=matches[0];qty=reservation["qty"]
        if (order.symbol!=symbol or order.side!="BUY" or type(qty) is not int or qty<=0
                or (order.requested,order.filled,order.cancelled,order.open_qty)!=(qty,qty,0,0)
                or order.notional!=proof.debit or ledger["applied_qty"]!=qty or ledger["priced_qty"]!=qty
                or ledger["applied_notional"]!=proof.debit or ledger["price_status"]!="CONFIRMED"
                or ledger["settlement_status"]!="SETTLED" or receipt["state"]!="APPLIED"
                or receipt["market"]!="US" or receipt["account"]!=identity.account_id
                or receipt["symbol"]!=symbol or receipt["attempt_id"]!=attempt_id
                or _digest(receipt["body"])!=receipt["digest"]):return False
        body=receipt["body"];ident=dict(body["identity"]);ident["trade_date"]=date.fromisoformat(ident["trade_date"])
        raw=dict(body["observation"]);raw["broker_trade_date"]=date.fromisoformat(raw["broker_trade_date"])
        raw["execution_price"]=Decimal(raw["execution_price"])
        obs=SettlementObservation(**raw)
        if (SemanticActionIdentity(**ident)!=identity or body["symbol"]!=symbol or body["attempt_id"]!=attempt_id
                or (obs.env,obs.market,obs.account_scope,obs.trading_epoch_id,obs.strategy_owner,obs.position_cycle_id,
                    obs.client_order_key,obs.broker_trade_date,obs.exchange,obs.side,obs.currency)!=(
                    "practice","US",identity.account_id,scope.epoch,owner,identity.lifecycle_id,
                    reservation["client_key"],scope.trading_date,ack["exchange"],"BUY","USD")
                or obs.broker_order_no not in aliases or obs.evidence_type!="KIS_ORDER_CUMULATIVE_ACTUAL"
                or (obs.requested_qty,obs.cumulative_qty)!=(qty,qty) or obs.execution_price*Decimal(qty)!=proof.debit
                or canonical_settlement_key(obs)!=ledger["settlement_key"]
                or economic["evidence_id"]!=_evidence_id(obs) or economic["evidence_digest"]!=obs.evidence_digest
                or economic["confirmed_cumulative_qty"]!=qty or economic["broker_order_no"] not in aliases
                or economic["settlement_key"]!=ledger["settlement_key"]
                or any(economic[k]!=getattr(obs,k) for k in (
                    "env","market","account_scope","trading_epoch_id","strategy_owner","position_cycle_id",
                    "client_order_key","broker_trade_date","exchange","side","currency","evidence_type","execution_qty"))
                or economic["execution_price"]!=obs.execution_price
                or type(obs.requested_qty) is not int or type(obs.cumulative_qty) is not int):return False
        return _micros(proof.debit,"USD")==reservation["filled_cost_micros"]
    except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,SettlementConflict):return False
