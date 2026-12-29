"""Normalized original-book and balance witnesses for isolated boundary recovery.

These are adapter contracts, not live KIS authentication. The caller must
establish the native source, account, pagination and query provenance.
"""
from dataclasses import dataclass, asdict
from datetime import date, datetime
from decimal import Decimal
from hashlib import sha256
import json
import re


@dataclass(frozen=True)
class OriginalOrder:
    symbol: str
    exchange: str
    order_no: str
    side: str
    requested: int
    filled: int
    cancelled: int
    open_qty: int
    notional: Decimal
    cancel_order_no: str | None = None

    def valid(self):
        return (all(isinstance(x,str) and x for x in (self.symbol,self.exchange,self.order_no))
                and self.side in ("BUY","SELL")
                and all(type(x) is int and 0<=x<=2**31-1 for x in (self.requested,self.filled,self.cancelled,self.open_qty))
                and self.requested>0 and self.requested==self.filled+self.cancelled+self.open_qty
                and isinstance(self.notional,Decimal) and self.notional.is_finite() and 0<=self.notional<Decimal("1e16") and self.notional.as_tuple().exponent>=-8
                and (self.filled==0)==(self.notional==0)
                and ((self.cancelled>0 and isinstance(self.cancel_order_no,str) and bool(self.cancel_order_no)
                      and self.cancel_order_no!=self.order_no) or (self.cancelled==0 and self.cancel_order_no is None)))


def original_book_number(market, value):
    """Canonical comparison only for positive ASCII US numeric IDs.

    The raw complete-page digest and all stored source strings stay unchanged.
    Opaque fixture IDs and KR original identifiers retain exact matching.
    """
    if market=="US" and isinstance(value,str) and re.fullmatch(r"[0-9]{1,20}",value):
        return value.lstrip("0") or value
    return value


def original_book_number_aliases(market,value):
    number=original_book_number(market,value)
    if market=="US" and isinstance(number,str) and re.fullmatch(r"[1-9][0-9]{0,19}",number):
        return tuple(number.zfill(n) for n in range(len(number),21))
    return (value,)


def order_rows_digest(rows):
    def encode(row):
        return {**asdict(row),"notional":format(row.notional,"f")}
    return sha256(json.dumps([encode(r) for r in rows],sort_keys=True,separators=(",",":")).encode()).hexdigest()


def _within(value, started, ended):
    return (isinstance(value,datetime) and value.tzinfo is not None and value.utcoffset() is not None
            and started<=value<=ended)


@dataclass(frozen=True)
class OriginalBook:
    market: str
    account_scope: str
    query_date: date
    observed_at: datetime
    source: str
    authoritative: bool
    query_id: str
    pages: int
    complete: bool
    all_symbols: bool
    all_sides: bool
    all_statuses: bool
    all_exchanges: bool
    rows: tuple[OriginalOrder,...]
    rows_sha256: str

    def verified(self, *, market, account_scope, query_date, started, ended):
        if not (self.market==market and self.account_scope==account_scope and self.query_date==query_date
                and type(self.query_date) is date and _within(self.observed_at,started,ended)
                and self.source=="kis_authenticated_order_book" and self.authoritative is True
                and isinstance(self.query_id,str) and bool(self.query_id) and type(self.pages) is int and self.pages>0
                and all(x is True for x in (self.complete,self.all_symbols,self.all_sides,self.all_statuses,self.all_exchanges))
                and isinstance(self.rows,tuple) and all(isinstance(r,OriginalOrder) and r.valid() for r in self.rows)):
            return False
        keys=[(r.exchange,original_book_number(market,r.order_no)) for r in self.rows]
        cancels=[(r.exchange,original_book_number(market,r.cancel_order_no)) for r in self.rows if r.cancel_order_no is not None]
        return (len(set(keys))==len(keys) and len(set(cancels))==len(cancels)
                and not set(keys)&set(cancels) and self.rows_sha256==order_rows_digest(self.rows))


@dataclass(frozen=True)
class CustodyRow:
    symbol: str
    holding: int
    orderable: int


def balance_rows_digest(rows):
    return sha256(json.dumps([asdict(r) for r in rows],sort_keys=True,separators=(",",":")).encode()).hexdigest()


@dataclass(frozen=True)
class OriginalBalance:
    market: str
    account_scope: str
    epoch: str
    trade_date: date
    observed_at: datetime
    source: str
    authoritative: bool
    complete: bool
    all_exchanges: bool
    rows: tuple[CustodyRow,...]
    rows_sha256: str

    def verified(self, *, market, account_scope, epoch, trade_date, started, ended):
        return (self.market==market and self.account_scope==account_scope and self.epoch==epoch
                and self.trade_date==trade_date and type(self.trade_date) is date and _within(self.observed_at,started,ended)
                and self.source=="kis_authenticated_balance" and self.authoritative is True and self.complete is True and self.all_exchanges is True
                and isinstance(self.rows,tuple)
                and all(isinstance(r,CustodyRow) and isinstance(r.symbol,str) and bool(r.symbol)
                        and type(r.holding) is int and type(r.orderable) is int
                        and 0<=r.orderable<=r.holding<=2**31-1 for r in self.rows)
                and len({r.symbol for r in self.rows})==len(self.rows) and self.rows_sha256==balance_rows_digest(self.rows))
