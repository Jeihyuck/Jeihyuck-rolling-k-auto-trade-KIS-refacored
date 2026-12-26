"""KR native full-BUY cash release proof. No cancellation inference or live I/O."""
from dataclasses import dataclass
from datetime import date,datetime
from trader.settlement.core import SettlementConflict
from decimal import Decimal

from .close_review import FinalBrokerSnapshot,_proof_valid
from .kr_buy_native_amount import NativeKRBuyBook,native_kr_buy_observation,linked_native_buy_book_proof,verify_linked_native_buy_book
from .kr_sell_native_amount import raw_rows_digest
from .settlement_inbox import _digest
from .kr_ack_evidence import _qty


@dataclass(frozen=True)
class KRBuyFeeWitness:
    account_scope:str
    trading_epoch_id:str
    broker_order_no:str
    trade_date:date
    fee:Decimal
    source_digest:str
    authoritative:bool


@dataclass(frozen=True)
class KRBuyCashSource:
    broker:FinalBrokerSnapshot
    book:NativeKRBuyBook
    fee:KRBuyFeeWitness


def kr_buy_cash_source_digest(source):
    """Bind exact independent cash, complete original order pages and fee evidence."""
    return _digest(dict(balance=source.broker.source_digest,book=source.book.rows_sha256,
        fee=source.fee.source_digest,order=source.fee.broker_order_no,
        debit_currency=source.broker.currency,fee_amount=str(source.fee.fee),
        spendable=str(source.broker.spendable),observed_at=source.broker.observed_at.isoformat()))


def verify_kr_terminal_cash_source(source,*,identity,symbol,attempt_id,proof,scope,now,ack,intent,ledger,receipt):
    try:
        if (not isinstance(source,KRBuyCashSource) or not isinstance(source.fee,KRBuyFeeWitness)
                or not isinstance(source.book,NativeKRBuyBook) or source.fee.authoritative is not True
                or source.fee.account_scope!=identity.account_id or source.fee.trading_epoch_id!=identity.trading_epoch_id
                or source.fee.broker_order_no!=ack["broker_order_no"] or source.fee.trade_date!=identity.trade_date
                or source.fee.fee!=proof.fee or not isinstance(source.fee.source_digest,str)
                or len(source.fee.source_digest)!=64 or any(x not in "0123456789abcdef" for x in source.fee.source_digest)
                or not _proof_valid(source.broker,source.broker.observed_at,now,scope)
                or source.broker.observed_at<datetime.fromisoformat(ack["native_received_at"])
                or source.broker.spendable!=proof.spendable or proof.source_digest!=kr_buy_cash_source_digest(source)):
            return False
        obs=native_kr_buy_observation(identity=identity,symbol=symbol,attempt_id=attempt_id,
            client_key=intent["client_key"],broker_order_no=ack["broker_order_no"],requested_qty=intent["requested_qty"],book=source.book)
        native=linked_native_buy_book_proof(identity=identity,symbol=symbol,obs=obs,book=source.book)
        raw=native["data"]["row"]
        if (not verify_linked_native_buy_book(native,identity=identity,symbol=symbol,obs=obs,ack=ack,intent=intent)
                or obs.cumulative_qty!=obs.requested_qty or obs.cumulative_notional!=proof.debit
                or any(_qty(raw[k])!=0 for k in ("rmn_qty","cncl_cfrm_qty","rjct_qty"))
                or ledger["applied_qty"]!=obs.cumulative_qty or ledger["priced_qty"]!=obs.cumulative_qty
                or ledger["applied_notional"]!=obs.cumulative_notional or receipt["state"]!="APPLIED"):
            return False
        # The bound current complete book must describe the same exact
        # economic row already committed by the receipt kernel.
        return (receipt["native_kr_book_proof"]["data"]["stable"]==native["data"]["stable"]
                and receipt["body"]["observation"]["evidence_digest"]==obs.evidence_digest
                and verify_linked_native_buy_book(receipt["native_kr_book_proof"],identity=identity,
                    symbol=symbol,obs=obs,ack=ack,intent=intent))
    except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,SettlementConflict):
        return False
