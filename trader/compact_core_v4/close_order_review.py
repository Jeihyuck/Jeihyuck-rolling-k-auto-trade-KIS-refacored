"""Strict isolated S10 original-order comparison. No recovery or transport.

An adapter must construct a complete authoritative fixture snapshot of the
original order/cancel pages. This module compares it to native claim, ACK,
reservation and priced settlement rows; it cannot authenticate a live broker.
"""
from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal, localcontext
from zoneinfo import ZoneInfo
import sqlalchemy as sa
from trader.settlement.schema import applications, evidence
from .decision_events import Scope
from .original_ack_identity import original_ack_aliases, receipt_order_identity, standard_us_numeric_receipt


@dataclass(frozen=True)
class FinalOrder:
    symbol: str
    exchange: str
    broker_order_no: str
    side: str
    requested: int
    filled: int
    cancelled: int
    open_qty: int
    notional: Decimal
    cancel_order_no: str | None = None


@dataclass(frozen=True)
class FinalOrderSnapshot:
    scope: Scope
    observed_at: datetime
    source_digest: str
    complete_original_pages: bool
    orders: tuple[FinalOrder, ...]


@dataclass(frozen=True)
class NativeFilledSide:
    """Gross confirmed fills, counted once at original order watermark."""
    filled_orders: int
    filled_qty: int
    gross_notional: Decimal


@dataclass(frozen=True)
class NativeFilledAmounts:
    """Final current original-book/ledger comparison only, not cash or P&L."""
    market: str
    account_scope: str
    trading_epoch_id: str
    trade_date: str
    currency: str
    observed_at: datetime
    original_source_digest: str
    buy: NativeFilledSide
    sell: NativeFilledSide


def _compared_amounts(snapshot, scope, account, matches):
    """Report-only exact aggregation of already-compared local applications.

    Each positive order must have one compared terminal cumulative ledger
    row. Canceled zero orders add nothing. Do not sum intermediate receipts,
    credit theoretical cash, or certify status/price contradictions.
    """
    currency = "KRW" if scope.market == "KR" else "USD"
    quantum = Decimal("1") if scope.market == "KR" else Decimal("0.00000001")
    try:
        with localcontext() as ctx:
            ctx.prec = 64
            counts = {"BUY": 0, "SELL": 0}
            qty = {"BUY": 0, "SELL": 0}
            totals = {"BUY": Decimal(0), "SELL": Decimal(0)}
            if len(matches) != sum(o.filled > 0 for o in snapshot.orders):
                return None
            for original, ledger in matches:
                expected = "SETTLED" if original.filled == original.requested else "PARTIALLY_SETTLED"
                price = ledger["ev_price"]
                amount = ledger["applied_notional"]
                if (ledger["settlement_status"] != expected or ledger["price_status"] != "CONFIRMED"
                        or ledger["ev_execution_qty"] is not None
                        or not isinstance(ledger["ev_digest"], str) or not ledger["ev_digest"]
                        or not isinstance(price, Decimal) or not price.is_finite() or price <= 0
                        or not isinstance(amount, Decimal) or not amount.is_finite() or amount <= 0):
                    return None
                exact = amount.quantize(quantum)
                if exact != amount or exact != original.notional:
                    return None
                # Exact KR native observations derive their compatible
                # evidence price from original cumulative gross / qty, not
                # the broker's rounded avg_prvs. The evidence column is
                # Numeric(24,8); allow only half of its final decimal unit
                # per share. Never derive/replace the original gross amount.
                price_difference = abs(price * Decimal(original.filled) - amount)
                if ((scope.market == "US" and price_difference != 0)
                        or (scope.market == "KR" and price_difference >
                            Decimal("0.000000005") * Decimal(original.filled))):
                    return None
                side = original.side
                counts[side] += 1
                qty[side] += original.filled
                totals[side] += exact
            buy = NativeFilledSide(counts["BUY"], qty["BUY"], totals["BUY"])
            sell = NativeFilledSide(counts["SELL"], qty["SELL"], totals["SELL"])
    except (ValueError, TypeError, ArithmeticError, KeyError, AttributeError):
        return None
    return NativeFilledAmounts(scope.market, account, scope.epoch,
        scope.trading_date.isoformat(), currency, snapshot.observed_at,
        snapshot.source_digest, buy, sell)


def _original_key(market, exchange, number):
    # Treat numeric aliases as one identity for collision detection only.
    # Actual acceptance below is limited to ordinary US receipts.
    return exchange,original_ack_aliases(market,number)[0]


def _valid(snapshot, scope, cutoff, now):
    def clock(v):return isinstance(v,datetime) and v.tzinfo is not None and v.utcoffset() is not None
    if (not isinstance(snapshot,FinalOrderSnapshot) or snapshot.scope!=scope
            or snapshot.complete_original_pages is not True
            or not isinstance(snapshot.source_digest,str) or len(snapshot.source_digest)!=64
            or any(x not in "0123456789abcdef" for x in snapshot.source_digest)
            or not all(clock(v) for v in (cutoff,now,snapshot.observed_at))
            or not cutoff<=snapshot.observed_at<=now
            or now-snapshot.observed_at>timedelta(minutes=2) or not isinstance(snapshot.orders,tuple)):
        return False
    zone=ZoneInfo("Asia/Seoul" if scope.market=="KR" else "America/New_York")
    if snapshot.observed_at.astimezone(zone).date()!=scope.trading_date or cutoff.astimezone(zone).date()!=scope.trading_date:return False
    keys=set();cancel_keys=set()
    for o in snapshot.orders:
        if (not isinstance(o,FinalOrder) or any(not isinstance(v,str) or not v for v in (o.symbol,o.exchange,o.broker_order_no))
                or o.side not in ("BUY","SELL") or any(type(v) is not int or not 0<=v<=2**31-1 for v in (o.requested,o.filled,o.cancelled,o.open_qty))
                or not o.requested or o.requested!=o.filled+o.cancelled+o.open_qty
                or not isinstance(o.notional,Decimal) or not o.notional.is_finite() or o.notional<0
                or (o.filled==0)!=(o.notional==0)
                or (scope.market=="KR" and o.notional!=o.notional.to_integral_value())
                or (o.cancelled>0 and (not isinstance(o.cancel_order_no,str) or not o.cancel_order_no or o.cancel_order_no==o.broker_order_no))
                or (o.cancelled==0 and o.cancel_order_no is not None)):
            return False
        k=_original_key(scope.market,o.exchange,o.broker_order_no)
        if k in keys:return False
        keys.add(k)
        if o.cancel_order_no is not None:
            ck=_original_key(scope.market,o.exchange,o.cancel_order_no)
            if ck in cancel_keys:return False
            cancel_keys.add(ck)
    return not bool(keys & cancel_keys)


def valid_local_no_send(r, scope, account, *, ledger_conflict):
    """Check the exact local terminal proof, independently of broker pages.

    The caller must also compare original broker orders and retain any
    conflicting receipts/custody evidence. This is not order authority.
    """
    symbol=r["symbol"]
    balance_denial=r["no_send_reason"]=="BALANCE_PRE_TRANSPORT_DENIED"
    legacy=r["no_send_reason"]=="KR_PB1_SELL_PRETRADE_DENIED"
    kr_ordinary=(scope.market=="KR" and r["strategy_owner"]=="PB1"
        and isinstance(symbol,str) and len(symbol)==6 and symbol.isascii()
        and symbol.isdecimal() and symbol!="122630")
    us_ordinary=(scope.market=="US" and r["strategy_owner"]=="US_STANDARD"
        and isinstance(symbol,str) and bool(symbol) and symbol!="TQQQ")
    # The balance denial is a different durable proof from an unarmed
    # CREATED denial: a consumed permit's exact no-transport journal
    # must survive. Never accept POSSIBLE_SEND or a missing journal.
    digest=r["dispatch_token"];snapshot_id=r["dispatch_snapshot"]
    journal_valid=(r["dispatch_attempt"]==r["no_send_attempt_id"]
        and r["dispatch_status"]=="PROVEN_NO_TRANSPORT_BALANCE"
        and r["dispatch_action"]==r["action_key"]
        and r["dispatch_term"]==r["reservation_term"]
        and isinstance(snapshot_id,str) and snapshot_id.startswith("account-balance-")
        and len(snapshot_id)==len("account-balance-")+32
        and all(x in "abcdef0123456789" for x in snapshot_id.removeprefix("account-balance-"))
        and isinstance(digest,str) and len(digest)==64
        and all(x in "abcdef0123456789" for x in digest)
        and r["attempt_no"]==1 and not r["has_economic_evidence"]
        and not r["has_economic_application"])
    specific=(legacy and kr_ordinary and r["dispatch_attempt"] is None
        or balance_denial and (kr_ordinary or us_ordinary) and journal_valid)
    expected=dict(market=scope.market,account=account,symbol=symbol,
        epoch=scope.epoch,lifecycle=r["lifecycle_id"],action_key=r["action_key"],
        client_key=r["client_key"],trade_date=scope.trading_date,
        writer_term=r["reservation_term"],requested=r["requested"])
    return (specific and r["side"]=="SELL" and r["env"]=="practice"
        and r["claim_market"]==scope.market and r["account_id"]==account
        and r["trade_date"]==scope.trading_date and r["trading_epoch_id"]==scope.epoch
        and isinstance(r["action"],str) and r["action"].upper().startswith("SELL:")
        and r["has_binding"] is True
        and all(r["no_send_"+k]==v for k,v in expected.items())
        and r["no_send_broker_submit"] is False and r["no_send_order_http_attempted"] is False
        and r["terminal"] is True and r["filled"]==0 and r["native_economics_mode"] is None
        and r["attempt_action_key"]==r["action_key"] and r["requested_qty"]==r["requested"]
        and r["client_order_key"]==r["client_key"] and r["cumulative_filled_qty"] is None
        and r["attempt_state"]=="ABANDONED_PRE_SUBMIT" and r["authoritative"] is True
        and r["active_attempt_id"]!=r["attempt_id"] and not r["has_receipt"]
        and r["ack_market"] is None and r["cancel_market"] is None and not ledger_conflict)


def compare_orders(g, conn, buy_gate, scope, key, snapshot, cutoff, now, global_reasons, mark, *, collect_amounts=False):
    if not _valid(snapshot,scope,cutoff,now):
        global_reasons.add("FINAL_ORIGINAL_ORDER_SNAPSHOT_UNPROVEN");return
    # Capture comparison-local failures without changing the original
    # reason collector or any existing authorization/close semantics.
    original_mark = mark
    comparison_failed = False
    report_unproven = False
    matches = []
    if collect_amounts:
        def mark(symbol, reason):
            nonlocal comparison_failed
            comparison_failed = True
            original_mark(symbol, reason)
    originals={(o.exchange,o.broker_order_no):o for o in snapshot.orders}
    # _valid has already rejected duplicate canonical keys in the source.
    alias_originals={_original_key(scope.market,o.exchange,o.broker_order_no):o for o in snapshot.orders}
    a,t,k,c=g.actions,g.attempts,g.ack_bindings,g.cancel_proofs
    peer=k.alias("close_peer_ack")
    n=g.local_no_send;binding=g.binding;j=g.dispatch_journal
    # Two reservation projections, one account-scoped SQL round trip. Keep
    # attempt-level quantities, not action-wide cumulatives across attempts.
    def project(r, side, requested, filled):
        attempt_day=sa.func.coalesce(k.c.trade_date,n.c.trade_date,a.c.trade_date)
        return (sa.select(r.c.attempt_id,r.c.symbol,r.c.client_key,r.c.action_key,r.c.terminal,
            requested.label("requested"),filled.label("filled"),sa.literal(side).label("side"),
            a.c.env,a.c.market.label("claim_market"),a.c.account_id,a.c.trading_epoch_id,
            a.c.strategy_owner,a.c.lifecycle_id,attempt_day.label("trade_date"),a.c.active_attempt_id,a.c.action,
            r.c.writer_term.label("reservation_term"),
            (r.c.native_economics_mode if side=="SELL" else sa.null()).label("native_economics_mode"),
            *(col.label("no_send_"+col.name) for col in n.c),
            j.c.attempt_id.label("dispatch_attempt"),j.c.status.label("dispatch_status"),
            j.c.action_key.label("dispatch_action"),j.c.writer_term.label("dispatch_term"),
            j.c.snapshot_id.label("dispatch_snapshot"),j.c.token_digest.label("dispatch_token"),
            *(sa.case((n.c.reason=="BALANCE_PRE_TRANSPORT_DENIED",
                sa.exists(sa.select(table.c.settlement_key).where(
                    table.c.env==a.c.env,table.c.market==r.c.market,
                    table.c.account_scope==r.c.account,table.c.client_order_key==r.c.client_key))),
                else_=False).label("has_"+label) for table,label in
                ((evidence,"economic_evidence"),(applications,"economic_application"))),
            sa.exists(sa.select(g.receipts.c.attempt_id).where(g.receipts.c.attempt_id==r.c.attempt_id)).label("has_receipt"),
            sa.exists(sa.select(binding.c.symbol).where(binding.c.market==r.c.market,binding.c.account==r.c.account,
                binding.c.epoch==a.c.trading_epoch_id,binding.c.owner==a.c.strategy_owner,
                binding.c.lifecycle==a.c.lifecycle_id,binding.c.symbol==r.c.symbol)).label("has_binding"),
            t.c.action_key.label("attempt_action_key"),t.c.attempt_no,t.c.requested_qty,t.c.client_order_key,
            t.c.cumulative_filled_qty,t.c.attempt_state,t.c.authoritative,
            k.c.market.label("ack_market"),k.c.account.label("ack_account"),k.c.symbol.label("ack_symbol"),
            k.c.side.label("ack_side"),k.c.client_key.label("ack_client"),
            k.c.trade_date.label("ack_date"),k.c.exchange,k.c.broker_order_no,k.c.proof_digest.label("ack_digest"),
            (sa.exists(sa.select(1).select_from(peer).where(
                peer.c.attempt_id!=r.c.attempt_id,peer.c.market==k.c.market,peer.c.account==k.c.account,
                peer.c.trade_date==k.c.trade_date,peer.c.exchange==k.c.exchange,
                sa.func.length(peer.c.broker_order_no)<=20,
                sa.func.ltrim(peer.c.broker_order_no,"0")==sa.func.ltrim(k.c.broker_order_no,"0")
                )).correlate(k,r) if scope.market=="US" else sa.literal(False)).label("numeric_peer_conflict"),
            c.c.market.label("cancel_market"),c.c.account.label("cancel_account"),
            c.c.trade_date.label("cancel_date"),c.c.exchange.label("cancel_exchange"),
            c.c.cancel_order_no,c.c.filled.label("cancel_filled"),c.c.cancelled,c.c.proof_digest.label("cancel_digest"))
            .select_from(r.outerjoin(a,r.c.action_key==a.c.action_key)
                .outerjoin(t,r.c.attempt_id==t.c.attempt_id).outerjoin(k,r.c.attempt_id==k.c.attempt_id)
                .outerjoin(c,r.c.attempt_id==c.c.attempt_id).outerjoin(n,r.c.attempt_id==n.c.attempt_id)
                .outerjoin(j,r.c.attempt_id==j.c.attempt_id))
            .where(g._where(r,key),sa.or_(k.c.trade_date==scope.trading_date,n.c.trade_date==scope.trading_date,
                    sa.and_(k.c.trade_date.is_(None),n.c.trade_date.is_(None),
                        sa.or_(a.c.trade_date==scope.trading_date,a.c.trade_date.is_(None))))))
    rows=conn.execute(sa.union_all(project(g.reservations,"SELL",g.reservations.c.requested,g.reservations.c.filled),
        project(buy_gate.reserved,"BUY",buy_gate.reserved.c.qty,buy_gate.reserved.c.filled_qty))).mappings().all()
    # One ledger query with last ORIGINAL evidence, not N queries per order.
    q=sa.select(applications,evidence.c.broker_order_no,evidence.c.confirmed_cumulative_qty,
        evidence.c.evidence_type,evidence.c.settlement_key.label("ev_settlement_key"),
        evidence.c.env.label("ev_env"),evidence.c.market.label("ev_market"),
        evidence.c.account_scope.label("ev_account"),evidence.c.trading_epoch_id.label("ev_epoch"),
        evidence.c.strategy_owner.label("ev_owner"),evidence.c.position_cycle_id.label("ev_cycle"),
        evidence.c.client_order_key.label("ev_client"),evidence.c.broker_trade_date.label("ev_date"),
        evidence.c.exchange.label("ev_exchange"),evidence.c.side.label("ev_side"),evidence.c.currency.label("ev_currency")
        ).select_from(applications.outerjoin(evidence,applications.c.last_evidence_id==evidence.c.evidence_id)).where(
        applications.c.env=="practice",applications.c.market==scope.market,
        applications.c.account_scope==key["account"],applications.c.broker_trade_date==scope.trading_date)
    if collect_amounts:
        q=q.add_columns(evidence.c.evidence_digest.label("ev_digest"),
            evidence.c.execution_price.label("ev_price"),evidence.c.execution_qty.label("ev_execution_qty"))
    # Last-evidence projection alone misses orphan evidence and conflicting
    # earlier observations even if all current broker orders/holdings match.
    # Preserve the single ledger SELECT and return only bounded reason markers,
    # never transfer entire historical evidence chains to Python. A valid prior
    # partial may be less than the application watermark, not greater.
    ev=evidence.alias("close_all_evidence");app=applications.alias("close_evidence_application")
    def scoped(table):
        return sa.and_(table.c.env=="practice",table.c.market==scope.market,
            table.c.account_scope==key["account"],table.c.broker_trade_date==scope.trading_date)
    orphan=sa.exists(sa.select(1).select_from(ev).where(scoped(ev),
        ~sa.exists(sa.select(1).select_from(app).where(app.c.settlement_key==ev.c.settlement_key))))
    fields=("env","market","account_scope","trading_epoch_id","strategy_owner","position_cycle_id",
            "client_order_key","broker_trade_date","exchange","side","currency")
    mismatch=sa.or_(*(ev.c[field]!=app.c[field] for field in fields),
        ev.c.confirmed_cumulative_qty<0,ev.c.confirmed_cumulative_qty>app.c.applied_qty)
    # Independently scope both sides of the join. A corrupt foreign evidence
    # row may use an own-account key, or an own-account observation may point
    # to foreign application. Neither side may hide that linkage conflict.
    def linked_conflict(table):
        return sa.exists(sa.select(1).select_from(ev.join(app,ev.c.settlement_key==app.c.settlement_key))
            .where(scoped(table),mismatch))
    conflict=sa.or_(linked_conflict(ev),linked_conflict(app))
    def marker(reason,condition):
        return sa.select(*(sa.cast(sa.null(),col.type).label(col.key) for col in q.selected_columns),
            sa.literal(reason).label("evidence_review_reason")).where(condition)
    ledger_with_review=sa.union_all(q.add_columns(sa.cast(sa.null(),sa.Text).label("evidence_review_reason")),
        marker("FINAL_NATIVE_EVIDENCE_WITHOUT_APPLICATION",orphan),
        marker("FINAL_NATIVE_EVIDENCE_APPLICATION_CONFLICT",conflict))
    by_ledger={};ledger_clients=set()
    for l in conn.execute(ledger_with_review).mappings():
        if l["evidence_review_reason"] is not None:
            global_reasons.add(l["evidence_review_reason"]);continue
        lk=(l["trading_epoch_id"],l["strategy_owner"],l["position_cycle_id"],l["client_order_key"],l["exchange"],l["side"])
        by_ledger.setdefault(lk,[]).append(l)
        ledger_clients.add((*lk[:4],lk[5]))
    matched_orders=set();matched_ledger=set()
    currency="KRW" if scope.market=="KR" else "USD"
    for r in rows:
        symbol=r["symbol"];okey=(r["exchange"],r["broker_order_no"])
        o=originals.get(okey)
        if r["no_send_attempt_id"] is not None:
            # An exact terminal CREATED denial has no broker order to match.
            # Never infer this from a missing ACK, a terminal flag or an
            # EXPIRED record. All contradictory evidence remains visible.
            client=(r["trading_epoch_id"],r["strategy_owner"],r["lifecycle_id"],r["client_key"],r["side"])
            valid=valid_local_no_send(r,scope,key["account"],ledger_conflict=client in ledger_clients)
            if not valid:mark(symbol,"FINAL_LOCAL_NO_SEND_UNPROVEN")
            # Do not consume any broker original or native ledger entry.
            # A later distinct attempt is reviewed normally in its own row.
            continue
        ordinary_alias=standard_us_numeric_receipt(scope.market,r["strategy_owner"],r["broker_order_no"])
        if ordinary_alias:
            # A matching row is not proof if another durable ACK claims
            # the same original numeric identity, even an orphan ACK.
            if r["numeric_peer_conflict"]:
                mark(symbol,"FINAL_ORIGINAL_ACK_ALIAS_CONFLICT");continue
            o=alias_originals.get(_original_key(scope.market,*okey))
            if o is not None:okey=(o.exchange,o.broker_order_no)
        if (r["env"]!="practice" or r["claim_market"]!=scope.market or r["account_id"]!=key["account"]
                or r["trading_epoch_id"]!=scope.epoch or r["trade_date"]!=scope.trading_date
                or r["ack_market"]!=scope.market or r["ack_account"]!=key["account"]
                or r["ack_symbol"]!=symbol or r["ack_side"]!=r["side"] or r["ack_client"]!=r["client_key"]
                or r["ack_date"]!=scope.trading_date or not r["ack_digest"] or o is None):
            mark(symbol,"FINAL_ORIGINAL_ACK_UNPROVEN");continue
        if okey in matched_orders:mark(symbol,"FINAL_ORIGINAL_ORDER_DUPLICATE_BINDING");continue
        matched_orders.add(okey)
        if (o.symbol!=symbol or o.side!=r["side"] or o.requested!=r["requested"] or o.filled!=r["filled"]):
            mark(symbol,"FINAL_ORIGINAL_ORDER_QUANTITY_OR_SIDE_MISMATCH")
        if (not r["terminal"] or o.open_qty or r["active_attempt_id"]==r["attempt_id"]
                or r["attempt_action_key"]!=r["action_key"] or r["requested_qty"]!=r["requested"]
                or r["client_order_key"]!=r["client_key"] or r["cumulative_filled_qty"]!=r["filled"]
                or r["authoritative"] is not True or r["attempt_state"]!=(("CANCELLED_PARTIAL_FILL" if o.filled else "CANCELLED_ZERO_FILL") if o.cancelled else "FILLED")):
            mark(symbol,"FINAL_ORIGINAL_TERMINAL_STATE_UNPROVEN")
        if o.cancelled:
            if (r["cancel_market"]!=scope.market or r["cancel_account"]!=key["account"]
                    or r["cancel_date"]!=scope.trading_date or r["cancel_exchange"]!=o.exchange
                    or r["cancel_order_no"]!=o.cancel_order_no or r["cancel_filled"]!=o.filled or r["cancelled"]!=o.cancelled or not r["cancel_digest"]):
                mark(symbol,"FINAL_ORIGINAL_CANCEL_MISMATCH")
        elif r["cancel_order_no"] is not None:mark(symbol,"FINAL_ORIGINAL_CANCEL_MISMATCH")
        lk=(r["trading_epoch_id"],r["strategy_owner"],r["lifecycle_id"],r["client_key"],r["exchange"],r["side"])
        ls=by_ledger.get(lk,[])
        if lk in matched_ledger:mark(symbol,"FINAL_NATIVE_LEDGER_DUPLICATE_BINDING")
        matched_ledger.add(lk)
        if o.filled==0 and not ls:continue
        if len(ls)!=1:
            mark(symbol,"FINAL_NATIVE_PRICED_LEDGER_UNPROVEN");continue
        l=ls[0]
        if (l["requested_qty"]!=o.requested or l["applied_qty"]!=o.filled or l["priced_qty"]!=o.filled
                or l["applied_notional"]!=o.notional or l["currency"]!=currency
                or (o.filled>0 and (l["price_status"]!="CONFIRMED" or receipt_order_identity(scope.market,r["strategy_owner"],l["broker_order_no"])!=receipt_order_identity(
                        scope.market,r["strategy_owner"],o.broker_order_no)
                    or l["confirmed_cumulative_qty"]!=o.filled or l["evidence_type"]!="KIS_ORDER_CUMULATIVE_ACTUAL"
                    or l["ev_settlement_key"]!=l["settlement_key"] or l["ev_env"]!="practice"
                    or l["ev_market"]!=scope.market or l["ev_account"]!=key["account"]
                    or l["ev_epoch"]!=lk[0] or l["ev_owner"]!=lk[1] or l["ev_cycle"]!=lk[2]
                    or l["ev_client"]!=lk[3] or l["ev_date"]!=scope.trading_date
                    or l["ev_exchange"]!=lk[4] or l["ev_side"]!=lk[5] or l["ev_currency"]!=currency))):
            mark(symbol,"FINAL_NATIVE_PRICED_LEDGER_UNPROVEN")
        elif collect_amounts:
            if o.filled > 0:
                matches.append((o,l))
            else:
                # The legacy CLOSE comparison deliberately does not verify
                # last-evidence identity for zero applications. Do not certify
                # a zero (or a sibling total) from such a retained application.
                # Genuine verified zero-cancels without any application are
                # handled above; the existing CLOSE verdict is unchanged.
                report_unproven = True
    for k,o in originals.items():
        if k not in matched_orders:mark(o.symbol,"FINAL_ORIGINAL_ORDER_NOT_LINKED_LOCALLY")
    if set(by_ledger)-matched_ledger:global_reasons.add("FINAL_NATIVE_LEDGER_WITHOUT_ORDER")
    # Existing callers may ignore the optional report-only result. A failed
    # or conflicting comparison cannot expose a partial sum or inferred zero.
    if not collect_amounts or comparison_failed or report_unproven or global_reasons:
        return None
    return _compared_amounts(snapshot,scope,key["account"],matches)
