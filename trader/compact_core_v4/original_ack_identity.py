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
    """One query: preserve exact raw linkage while rejecting a peer alias."""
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
