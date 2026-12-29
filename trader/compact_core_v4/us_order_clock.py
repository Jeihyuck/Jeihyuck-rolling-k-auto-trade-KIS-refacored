"""Original US order-clock audit, never a fill or send witness.

The source is an explicit isolated normalized+raw CCNL fixture, not a live
authenticated adapter. Persist only exact order-clock evidence once per ACK;
missing/conflicting clock evidence cannot modify settlement or custody.
"""
from dataclasses import dataclass
from datetime import datetime, timezone
from zoneinfo import ZoneInfo
import re
import sqlalchemy as sa
from trader.settlement.core import SettlementConflict
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from .settlement_inbox import _digest
from .original_ack_identity import original_ack_aliases, receipt_order_identity


@dataclass(frozen=True)
class USOrderClockResult:
    status: str
    broker_order_at: str | None = None
    source_digest: str | None = None


def _raw(raw, key):
    vals=[str(raw[k]).strip() for k in (key,key.upper()) if raw.get(k) not in (None,"")]
    if not vals or len(set(vals))!=1: raise ValueError("missing/conflicting raw field")
    return vals[0]


def _number(value):
    if not isinstance(value,str) or not re.fullmatch(r"[0-9]{1,20}",value):
        raise ValueError("invalid original order number")
    if int(value)==0: raise ValueError("zero original order number")
    return str(int(value))


def _qty(value):
    if isinstance(value,bool) or not re.fullmatch(r"[0-9]{1,10}",str(value)):
        raise ValueError("invalid original quantity")
    return int(value)


def _clock(row, obs, ack, symbol):
    raw=row["raw"]
    number=_number(ack["broker_order_no"])
    if (row["normalization_result"]!="normalized" or row["broker_operation"]!="ORDER"
            or row["order_timestamp_source"]!="KIS_INQUIRE_CCNL_ORD_DT_ORD_TMD"
            or row["order_timestamp_source_timezone"]!="Asia/Seoul"
            or row["order_timestamp_date_basis"]!="US_TRADE_SESSION_DATE_KST_CLOCK"
            or row["us_trade_date"]!=obs["broker_trade_date"]
            or row["symbol"]!=symbol or _raw(raw,"pdno")!=symbol
            or row["side"]!=obs["side"] or _raw(raw,"sll_buy_dvsn_cd")!=("02" if obs["side"]=="BUY" else "01")
            or _raw(raw,"ovrs_excg_cd")!=ack["exchange"]
            or any(_number(n)!=number for n in (row["order_no"],row["canonical_order_no"],_raw(raw,"odno")))
            or row["requested_qty_present"] is not True or row["filled_qty_present"] is not True
            or _qty(row["requested_qty"])!=obs["requested_qty"] or _qty(_raw(raw,"ft_ord_qty"))!=obs["requested_qty"]
            or _qty(row["filled_qty"])!=obs["cumulative_qty"] or _qty(_raw(raw,"ft_ccld_qty"))!=obs["cumulative_qty"]
            or not 0<obs["cumulative_qty"]<=obs["requested_qty"]):
        raise ValueError("original clock identity mismatch")
    date,time,domestic=(_raw(raw,k) for k in ("ord_dt","ord_tmd","dmst_ord_dt"))
    if (not re.fullmatch(r"[0-9]{8}",date) or not re.fullmatch(r"[0-9]{6}",time)
            or not re.fullmatch(r"[0-9]{8}",domestic) or row["source_timestamp_date"]!=date
            or row["source_timestamp_time"]!=time):
        raise ValueError("original clock fields missing")
    local=datetime.strptime(domestic+time,"%Y%m%d%H%M%S").replace(tzinfo=ZoneInfo("Asia/Seoul"))
    utc=local.astimezone(timezone.utc)
    supplied=datetime.fromisoformat(row["submitted_at_utc"].replace("Z","+00:00"))
    if (supplied.tzinfo is None or supplied.utcoffset() is None or supplied!=utc
            or utc.astimezone(ZoneInfo("America/New_York")).date().isoformat()!=obs["broker_trade_date"]
            or datetime.strptime(date,"%Y%m%d").date().isoformat()!=obs["broker_trade_date"]):
        raise ValueError("original clock day/time mismatch")
    return utc.isoformat(),_digest([number,symbol,ack["exchange"],obs["side"],obs["requested_qty"],
        obs["cumulative_qty"],date,time,domestic,utc.isoformat(),obs["evidence_digest"]])


def retain_us_order_clock(runtime, *, receipt_digest, source_account_scope, authoritative_source, row):
    """A separate audit transaction; never changes a receipt or a fill."""
    if (authoritative_source is not True or source_account_scope!=runtime.account
            or not isinstance(receipt_digest,str) or not re.fullmatch(r"[0-9a-f]{64}",receipt_digest)
            or not isinstance(row,dict)):
        return USOrderClockResult("ORIGINAL_CLOCK_UNPROVEN")
    try:
        # Derive the bounded alias set from the native row. _clock below
        # still proves all native and retained identities independently.
        aliases=original_ack_aliases("US",_number(row["order_no"]))
    except (KeyError,TypeError,ValueError):
        return USOrderClockResult("ORIGINAL_CLOCK_UNPROVEN")
    g=runtime.g
    r,k=g.receipts,g.ack_bindings
    peer=k.alias("clock_peer_ack")
    peer_exists=sa.exists(sa.select(1).select_from(peer).where(
        peer.c.attempt_id!=k.c.attempt_id,peer.c.market==k.c.market,
        peer.c.account==k.c.account,peer.c.trade_date==k.c.trade_date,
        peer.c.exchange==k.c.exchange,peer.c.broker_order_no.in_(aliases)).correlate(k))
    with runtime.engine.begin() as c:
        linked=c.execute(sa.select(r.c.body,r.c.symbol.label("receipt_symbol"),r.c.attempt_id.label("receipt_attempt"),k,
            peer_exists.label("numeric_peer_conflict"))
            .select_from(r.join(k,r.c.attempt_id==k.c.attempt_id)).where(
                r.c.digest==receipt_digest,r.c.market=="US",r.c.account==runtime.account,
                r.c.state.in_(("PENDING","APPLIED")),k.c.market=="US",k.c.account==runtime.account,
                k.c.symbol==r.c.symbol,k.c.proof_digest!="")).mappings().one_or_none()
        try:
            if linked is None: raise ValueError("missing exact ACK receipt")
            body=linked["body"];obs=body["observation"];ident=body["identity"]
            from trader.execution_state import SemanticActionIdentity
            from datetime import date
            identity=SemanticActionIdentity(**(ident|{"trade_date":date.fromisoformat(ident["trade_date"])}))
            if (_digest(body)!=receipt_digest or body["attempt_id"]!=linked["receipt_attempt"]
                    or body["symbol"]!=linked["receipt_symbol"] or obs["env"]!="practice" or obs["market"]!="US"
                    or obs["currency"]!="USD" or obs["evidence_type"]!="KIS_ORDER_CUMULATIVE_ACTUAL"
                    or not isinstance(obs["evidence_digest"],str) or not obs["evidence_digest"]
                    or type(obs["requested_qty"]) is not int or type(obs["cumulative_qty"]) is not int
                    or obs["account_scope"]!=runtime.account or obs["trading_epoch_id"]!=identity.trading_epoch_id
                    or obs["strategy_owner"]!=identity.strategy_owner or obs["position_cycle_id"]!=identity.lifecycle_id
                    or obs["side"]!=linked["side"] or obs["client_order_key"]!=linked["client_key"]
                    or obs["exchange"]!=linked["exchange"]
                    or receipt_order_identity("US",identity.strategy_owner,obs["broker_order_no"])!=receipt_order_identity(
                        "US",identity.strategy_owner,linked["broker_order_no"])
                    or (identity.strategy_owner=="US_STANDARD" and linked["numeric_peer_conflict"])
                    or obs["broker_trade_date"]!=linked["trade_date"].isoformat()
                    or linked["trade_date"]!=identity.trade_date):
                raise ValueError("receipt identity conflict")
            # Reuse exact durable session outcome/reservation/journal proof;
            # no current-balance precondition, no new transport.
            runtime._linked(side=obs["side"],identity=identity,symbol=body["symbol"],
                            attempt_id=body["attempt_id"],client_key=obs["client_order_key"],_connection=c,_expected_qty=obs["requested_qty"])
            clock,source_digest=_clock(row,obs,linked,body["symbol"])
        except (KeyError,TypeError,ValueError,AttributeError,OverflowError,SettlementConflict):
            return USOrderClockResult("ORIGINAL_CLOCK_UNPROVEN")
        # One immutable row per original attempt, independent from partial
        # observation count. Concurrent duplicate attempts can only insert once.
        table=g.us_order_clocks
        insert=pg_insert if c.dialect.name=="postgresql" else sqlite_insert
        c.execute(insert(table).values(attempt_id=body["attempt_id"],account=runtime.account,
            receipt_digest=receipt_digest,order_at_utc=clock,source_digest=source_digest)
            .on_conflict_do_nothing(index_elements=[table.c.attempt_id]))
        saved=c.execute(sa.select(table).where(table.c.attempt_id==body["attempt_id"])).mappings().one()
        if saved["account"]!=runtime.account: return USOrderClockResult("ORIGINAL_CLOCK_UNPROVEN")
        return USOrderClockResult("ORIGINAL_CLOCK_RETAINED" if saved["order_at_utc"]==clock else "ORIGINAL_CLOCK_CONFLICT_RETAINED",
                                  saved["order_at_utc"],saved["source_digest"])
