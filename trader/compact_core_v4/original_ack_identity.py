"""Bounded numeric original order aliases; do not rewrite retained raw IDs.

US KIS order numbers may be zero-padded. Match aliases only for an ASCII
positive numeric identity, within the same account, date and exchange.
Other opaque fixture strings remain exact. No change to receipt economics.
"""
import re
import sqlalchemy as sa


def original_ack_aliases(market, number):
    if market != "US" or not isinstance(number,str) or not re.fullmatch(r"[0-9]{1,20}", number):
        return (number,)
    canonical = number.lstrip("0")
    if not canonical:
        return (number,)
    return tuple(canonical.zfill(width) for width in range(len(canonical),21))


def original_ack_filter(table, key):
    return sa.and_(*(table.c[k] == v for k,v in key.items() if k!="broker_order_no"),
        table.c.broker_order_no.in_(original_ack_aliases(key["market"],key["broker_order_no"])))


def original_ack_matches(row,key):
    return (all(row[k]==v for k,v in key.items() if k!="broker_order_no")
            and row["broker_order_no"] in original_ack_aliases(key["market"],key["broker_order_no"]))


def original_ack_for_observation(conn,table,attempt_id,obs):
    """One query: return the durable attempt ACK and reject any peer alias."""
    key=dict(market=obs.market,account=obs.account_scope,trade_date=obs.broker_trade_date,
             exchange=obs.exchange,broker_order_no=obs.broker_order_no)
    if len(original_ack_aliases(obs.market,obs.broker_order_no))==1:
        return conn.execute(sa.select(table).where(table.c.attempt_id==attempt_id)).mappings().one_or_none()
    rows=conn.execute(sa.select(table).where(sa.or_(table.c.attempt_id==attempt_id,
        original_ack_filter(table,key)))).mappings().all()
    if any(row["attempt_id"]!=attempt_id and original_ack_matches(row,key) for row in rows):
        from trader.settlement.core import SettlementConflict
        raise SettlementConflict("US_ORIGINAL_ACK_ALIAS_CONFLICT")
    return next((row for row in rows if row["attempt_id"]==attempt_id),None)

def standard_us_numeric_receipt(market, owner, number):
    return market=="US" and owner=="US_STANDARD" and len(original_ack_aliases(market,number))>1


def receipt_order_identity(market, owner, number):
    """Only the ordinary US receipt lane supports numeric presentation aliases."""
    if standard_us_numeric_receipt(market,owner,number):
        return original_ack_aliases(market,number)[0]
    return number


def receipt_ack_matches(row,obs):
    """Match the retained ACK in its original scope; never rewrite evidence."""
    if row is None:
        return False
    if (row["market"]!=obs.market or row["account"]!=obs.account_scope
            or row["trade_date"]!=obs.broker_trade_date or row["exchange"]!=obs.exchange
            or row["client_key"]!=obs.client_order_key):
        return False
    return receipt_order_identity(obs.market,obs.strategy_owner,row["broker_order_no"]) == receipt_order_identity(
        obs.market,obs.strategy_owner,obs.broker_order_no)
