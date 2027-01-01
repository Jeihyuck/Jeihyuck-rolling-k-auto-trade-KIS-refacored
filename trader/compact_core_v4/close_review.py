"""S10: isolated end-session completeness review, no writes or liquidation.

Swing holdings may remain. A caller must supply same-scope validated expected
holdings and frozen DAY exit obligations. Historical unresolved reservations
are never silently cleared; per-symbol debt is distinct from unknown accounts.
"""
from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal
from zoneinfo import ZoneInfo
from hashlib import sha256
import sqlalchemy as sa

from .decision_events import Scope
from .reservation_gateway import IsolatedReservationGateway
from .buy_cash_gate import IsolatedBuyCashGate, _micros
from .close_order_review import compare_orders, NativeFilledAmounts


@dataclass(frozen=True)
class SymbolReview:
    symbol: str
    reasons: tuple[str,...]


@dataclass(frozen=True)
class CloseReview:
    state: str
    global_reasons: tuple[str,...]
    symbols: tuple[SymbolReview,...]
    # KR final comparison only. Counts are prior local evidence records,
    # not today's orders/fills or verified complete historical broker books.
    current_order_comparison_clear: bool | None = None
    prior_sell_debt: tuple[tuple[str,int],...] | None = None
    # None means unavailable, never an inferred zero. A full final original
    # order/balance/ledger CLEAR may supply this read-only gross amount.
    native_filled_amounts: NativeFilledAmounts | None = None


@dataclass(frozen=True)
class FinalBrokerHolding:
    symbol: str
    holding: int
    orderable: int


@dataclass(frozen=True)
class FinalBrokerSnapshot:
    """Immutable isolated adapter input, not a live broker authentication proof.

    Adapter must attest a complete same-account set of original pages and the
    same spendable-cash semantics as the local cash table. No price or balance
    correction, order authority, or terminal-order inference follows from this.
    """
    scope: Scope
    observed_at: datetime
    source_digest: str
    complete_pages: bool
    spendable_before_local_reserves: bool
    currency: str
    spendable: Decimal
    holdings: tuple[FinalBrokerHolding, ...]


def inspect_final_close(gateway, *, scope, expected_holdings, day_exit_symbols,
                        buy_gate, broker_snapshot, close_cutoff, reviewed_at):
    """Compare isolated end-session broker evidence in the same DB snapshot.

    The caller supplies the calendar-derived cutoff (including early closes).
    Missing, stale or incomplete evidence never becomes a successful comparison.
    """
    return inspect_close(gateway, scope=scope, expected_holdings=expected_holdings,
        day_exit_symbols=day_exit_symbols, buy_gate=buy_gate,
        _final=(broker_snapshot, close_cutoff, reviewed_at))


def inspect_final_order_close(gateway, *, scope, expected_holdings, day_exit_symbols,
                              buy_gate, broker_snapshot, original_orders, close_cutoff, reviewed_at):
    """Compare balances AND complete original orders in one read-only snapshot."""
    return inspect_close(gateway, scope=scope, expected_holdings=expected_holdings,
        day_exit_symbols=day_exit_symbols, buy_gate=buy_gate,
        _final=(broker_snapshot, close_cutoff, reviewed_at),
        _orders=(original_orders, close_cutoff, reviewed_at))


def _proof_valid(proof, cutoff, now, scope):
    def clock(v):
        return isinstance(v, datetime) and v.tzinfo is not None and v.utcoffset() is not None
    if (not isinstance(proof, FinalBrokerSnapshot) or proof.scope != scope
            or proof.complete_pages is not True or proof.spendable_before_local_reserves is not True
            or proof.currency != ("KRW" if scope.market == "KR" else "USD")
            or not isinstance(proof.source_digest, str) or len(proof.source_digest) != 64
            or any(x not in "0123456789abcdef" for x in proof.source_digest)
            or not all(clock(v) for v in (cutoff, now, proof.observed_at))
            or not cutoff <= proof.observed_at <= now
            or now - proof.observed_at > timedelta(minutes=2)
            or not isinstance(proof.holdings, tuple)):
        return False
    zone = ZoneInfo("Asia/Seoul" if scope.market == "KR" else "America/New_York")
    if cutoff.astimezone(zone).date() != scope.trading_date or proof.observed_at.astimezone(zone).date() != scope.trading_date:
        return False
    symbols = set()
    for row in proof.holdings:
        if (not isinstance(row, FinalBrokerHolding) or not isinstance(row.symbol, str) or not row.symbol
                or row.symbol in symbols or type(row.holding) is not int or type(row.orderable) is not int
                or not 0 <= row.orderable <= row.holding <= 2**31-1):
            return False
        symbols.add(row.symbol)
    try:
        _micros(proof.spendable, proof.currency)
    except ValueError:
        return False
    return True


def _compare_final(proof, cutoff, now, scope, by_symbol, cash, global_reasons, mark):
    if not _proof_valid(proof, cutoff, now, scope):
        global_reasons.add("FINAL_BROKER_SNAPSHOT_UNPROVEN")
        return
    if cash is None or cash["spendable_micros"] != _micros(proof.spendable, proof.currency):
        global_reasons.add("FINAL_BROKER_CASH_MISMATCH")
    original = {row.symbol: row for row in proof.holdings}
    for symbol in sorted(set(by_symbol) | set(original)):
        local, broker = by_symbol.get(symbol), original.get(symbol)
        # Complete original pages may omit flat symbols. They may not omit
        # positive holdings or invent a physical balance absent from custody.
        if local is None:
            if broker.holding: mark(symbol, "FINAL_BROKER_HOLDING_MISSING_LOCALLY")
        elif broker is None:
            if local["holding"]: mark(symbol, "FINAL_BROKER_HOLDING_MISSING")
        else:
            if local["holding"] != broker.holding: mark(symbol, "FINAL_BROKER_HOLDING_MISMATCH")
            if local["orderable"] != broker.orderable: mark(symbol, "FINAL_BROKER_ORDERABLE_MISMATCH")


def inspect_close(gateway:IsolatedReservationGateway,*,scope:Scope,
                  expected_holdings:frozenset[str],day_exit_symbols:frozenset[str],buy_gate=None,_final=None,_orders=None) -> CloseReview:
    """Bounded consistent snapshot, advisory close evidence only.

    The legacy no-buy-gate path reviews sell reservations only. The combined
    caller must pass the same isolated buy gate, including after restart.
    Cash reservation readiness is not a final broker account cash audit.
    """
    if (not isinstance(gateway,IsolatedReservationGateway) or not isinstance(scope,Scope)
            or not isinstance(expected_holdings,frozenset) or not isinstance(day_exit_symbols,frozenset)
            or not day_exit_symbols<=expected_holdings or any(not isinstance(s,str) or not s for s in expected_holdings)):
        raise ValueError("explicit validated close workset required")
    if buy_gate is not None and (not isinstance(buy_gate,IsolatedBuyCashGate) or buy_gate.g is not gateway):
        raise ValueError("same isolated BUY/SELL gateway required")
    if _orders is not None and _final is None:
        raise ValueError("original order comparison requires final balance evidence")
    if _final is not None and buy_gate is None:
        raise ValueError("final broker comparison requires combined cash gate")
    # Once the combined gateway was constructed, never allow accidentally
    # running the legacy SELL-only review against that gateway.
    if buy_gate is None and "cc_v4_iso_buy_cash" in gateway.metadata.tables:
        raise ValueError("combined close requires BUY cash gate")
    g=gateway;account=sha256(scope.account.encode()).hexdigest();key=dict(market=scope.market,account=account)
    # A consistent read transaction, no FOR UPDATE or economic mutation. On PG
    # read-only repeatable-read prevents a mixture of pre/post-settlement rows.
    with g.engine.connect() as conn:
        if conn.dialect.name=="postgresql":
            conn=conn.execution_options(isolation_level="REPEATABLE READ")
            with conn.begin():
                conn.exec_driver_sql("SET TRANSACTION READ ONLY")
                return _review(g,conn,scope,key,expected_holdings,day_exit_symbols,buy_gate,_final,_orders)
        if conn.dialect.name=="sqlite":
            conn.exec_driver_sql("BEGIN")
            try:return _review(g,conn,scope,key,expected_holdings,day_exit_symbols,buy_gate,_final,_orders)
            finally:conn.rollback()
        raise ValueError("unsupported isolated review database")


def _review(g,conn,scope,key,expected,day_exits,buy_gate,final,orders):
    global_reasons=set();reasons={}
    def mark(symbol,reason):reasons.setdefault(symbol,set()).add(reason)
    writer=conn.execute(sa.select(g.writer).where(g._where(g.writer,key))).mappings().one_or_none()
    if writer is None or writer["epoch"]!=scope.epoch:global_reasons.add("CURRENT_ACCOUNT_EPOCH_UNPROVEN")
    custody=conn.execute(sa.select(g.custody).where(g._where(g.custody,key))).mappings().all()
    by_symbol={r["symbol"]:r for r in custody}
    for symbol in expected:
        if symbol not in by_symbol:mark(symbol,"CUSTODY_MISSING")
    # A physical holding outside the supplied frozen workset is not inferred
    # to be a day position; report it for independent ownership verification.
    for symbol,row in by_symbol.items():
        if row["holding"]>0 and symbol not in expected:mark(symbol,"HOLDING_OUTSIDE_WORKSET")
        if row["uncertain"]:mark(symbol,"CUSTODY_UNVERIFIED")
        if symbol in day_exits and row["holding"]>0:mark(symbol,"DAY_EXIT_REMAINDER")
    receipts=conn.execute(sa.select(g.receipts.c.symbol,g.receipts.c.state).where(g._where(g.receipts,key),g.receipts.c.state.in_(("PENDING","CONFLICT")))).all()
    for symbol,state in receipts:mark(symbol,"FILL_RECEIPT_"+state)
    reservations=g.reservations;actions=g.actions;dispatch=g.dispatch_journal
    # Review every scoped row in SQL, but return only rows that can produce
    # a reason below. Do not discard historical debt or infer settlement.
    # Custody is checked in the same repeatable-read snapshot as by_symbol.
    def missing_custody(table):
        return ~sa.exists(sa.select(g.custody.c.symbol).where(
            g._where(g.custody,key),g.custody.c.symbol==table.c.symbol))
    # A key match alone cannot establish reservation ownership. Historical
    # SELL reservations carry no epoch; BUY stores the originating epoch.
    # Keep prior epochs in review, but never use a foreign or non-practice
    # claim to clear a local reservation (or vice versa).
    def claim_matches(table):
        return sa.and_(table.c.action_key==actions.c.action_key,
            actions.c.env=="practice", actions.c.market==table.c.market,
            actions.c.account_id==table.c.account)
    missing_claim=sa.or_(actions.c.action_key.is_(None),actions.c.action_key=="")
    joined=sa.select(reservations.c.symbol,reservations.c.attempt_id,reservations.c.terminal,reservations.c.requested,reservations.c.filled,
                     actions.c.action_state,actions.c.active_attempt_id,actions.c.action_key.label("claim_key"),dispatch.c.status.label("dispatch_status"))\
        .select_from(reservations.outerjoin(actions,claim_matches(reservations)).outerjoin(dispatch,reservations.c.attempt_id==dispatch.c.attempt_id)).where(g._where(reservations,key),
            sa.or_(missing_claim,reservations.c.terminal.is_(False),
                actions.c.active_attempt_id==reservations.c.attempt_id,missing_custody(reservations)))
    for r in conn.execute(joined).mappings():
        symbol=r["symbol"]
        if not r["claim_key"]:mark(symbol,"RESERVATION_CLAIM_MISSING")
        if not r["terminal"]:
            mark(symbol,"UNRESOLVED_RESERVATION")
            if r["dispatch_status"] in {"POSSIBLE_SEND","FAKE_ACK_LOST"}:mark(symbol,"DISPATCH_OUTCOME_UNPROVEN")
        elif r["active_attempt_id"]==r["attempt_id"]:mark(symbol,"TERMINAL_RESERVATION_ACTIVE_CLAIM")
        if symbol not in by_symbol:mark(symbol,"RESERVATION_CUSTODY_MISSING")
    if buy_gate is not None:
        cash=conn.execute(sa.select(buy_gate.cash).where(g._where(buy_gate.cash,key))).mappings().one_or_none()
        if cash is None or cash["epoch"]!=scope.epoch or cash["currency"]!=("KRW" if scope.market=="KR" else "USD") or cash["uncertain"]:
            global_reasons.add("BUY_CASH_SNAPSHOT_UNVERIFIED")
        buy=buy_gate.reserved;refresh=buy_gate.cash_refreshes
        buy_joined=sa.select(buy.c.symbol,buy.c.attempt_id,buy.c.terminal,buy.c.qty,buy.c.filled_qty,
            actions.c.action_key.label("claim_key"),actions.c.action_state,actions.c.active_attempt_id,
            dispatch.c.status.label("dispatch_status"),refresh.c.attempt_id.label("refresh_attempt"),
            refresh.c.market.label("refresh_market"),refresh.c.account.label("refresh_account"))\
            .select_from(buy.outerjoin(actions,sa.and_(claim_matches(buy),buy.c.epoch==actions.c.trading_epoch_id))
                         .outerjoin(dispatch,buy.c.attempt_id==dispatch.c.attempt_id)
                         .outerjoin(refresh,buy.c.attempt_id==refresh.c.attempt_id)).where(g._where(buy,key),
                sa.or_(missing_claim,buy.c.terminal.is_(False),
                    actions.c.active_attempt_id==buy.c.attempt_id,missing_custody(buy),
                    refresh.c.attempt_id.is_(None),refresh.c.market!=key["market"],
                    refresh.c.account!=key["account"]))
        for r in conn.execute(buy_joined).mappings():
            symbol=r["symbol"]
            if not r["claim_key"]:mark(symbol,"BUY_RESERVATION_CLAIM_MISSING")
            if not r["terminal"]:
                mark(symbol,"UNRESOLVED_BUY_CASH_RESERVATION")
                if r["dispatch_status"] in {"POSSIBLE_SEND","FAKE_ACK_LOST"}:mark(symbol,"BUY_DISPATCH_OUTCOME_UNPROVEN")
            else:
                if r["active_attempt_id"]==r["attempt_id"]:mark(symbol,"TERMINAL_BUY_ACTIVE_CLAIM")
                if (r["refresh_attempt"] is None or r["refresh_market"]!=key["market"] or r["refresh_account"]!=key["account"]):
                    mark(symbol,"BUY_TERMINAL_CASH_PROOF_MISSING")
            if symbol not in by_symbol:mark(symbol,"BUY_RESERVATION_CUSTODY_MISSING")
    # Catch native claims that escaped the reservation table entirely. No
    # symbol is inferred from arbitrary lifecycle text; only exact binding.
    binding=g.binding
    unreserved=sa.select(binding.c.symbol).select_from(actions.outerjoin(reservations,sa.and_(claim_matches(reservations),reservations.c.attempt_id==actions.c.active_attempt_id)).outerjoin(binding,sa.and_(binding.c.market==actions.c.market,binding.c.account==actions.c.account_id,binding.c.epoch==actions.c.trading_epoch_id,binding.c.owner==actions.c.strategy_owner,binding.c.lifecycle==actions.c.lifecycle_id))).where(actions.c.env=="practice",actions.c.market==key["market"],actions.c.account_id==key["account"],sa.or_(actions.c.active_attempt_id.is_not(None),actions.c.action_state=="UNCERTAIN"),reservations.c.attempt_id.is_(None))
    if buy_gate is not None:
        buy=buy_gate.reserved
        # An active claim is not orphaned if the exact BUY reservation owns
        # its attempt. An inactive UNCERTAIN claim is still reported.
        unreserved=unreserved.where(~sa.exists(sa.select(buy.c.attempt_id).where(
            claim_matches(buy),buy.c.attempt_id==actions.c.active_attempt_id,
            buy.c.epoch==actions.c.trading_epoch_id)))
    for symbol, in conn.execute(unreserved):
        if symbol is None:global_reasons.add("UNBOUND_NATIVE_CLAIM_WITHOUT_RESERVATION")
        else:mark(symbol,"NATIVE_CLAIM_WITHOUT_RESERVATION")
    if final is not None:
        _compare_final(*final,scope,by_symbol,cash,global_reasons,mark)
    current_order_comparison_clear=None;prior_debt=None;compared_amounts=None
    if orders is not None:
        if scope.market=="KR":
            # The current original-order comparison and the prior local
            # economic debt inventory answer different questions. Do not
            # let a successful current book imply historical completeness.
            current_reasons=set();current_symbols={}
            def current_mark(symbol,reason):current_symbols.setdefault(symbol,set()).add(reason)
            compared_amounts=compare_orders(g,conn,buy_gate,scope,key,*orders,current_reasons,current_mark,collect_amounts=True)
            current_order_comparison_clear=not (current_reasons or current_symbols)
            global_reasons.update(current_reasons)
            for symbol,items in current_symbols.items():
                for reason in items:mark(symbol,reason)
            from .kr_historical_sell_debt import prior_sell_debt
            prior_debt=prior_sell_debt(g,conn,scope=scope,key=key)
            if prior_debt:global_reasons.add("PRIOR_SELL_SETTLEMENT_DEBT_UNRESOLVED")
        else:
            compared_amounts=compare_orders(g,conn,buy_gate,scope,key,*orders,global_reasons,mark,collect_amounts=True)
    result=tuple(SymbolReview(s,tuple(sorted(r))) for s,r in sorted(reasons.items()))
    state=("REVIEW_REQUIRED" if global_reasons or result else
        ("ISOLATED_FULL_CLOSE_COMPARISON_CLEAR" if orders is not None else
         "ISOLATED_BROKER_COMPARISON_CLEAR" if final is not None else "ISOLATED_REVIEW_CLEAR"))
    # Even an independently compared current book cannot turn an unresolved
    # overall close into an amount certificate. No further query/source call.
    amounts=compared_amounts if state=="ISOLATED_FULL_CLOSE_COMPARISON_CLEAR" else None
    return CloseReview(state,tuple(sorted(global_reasons)),result,current_order_comparison_clear,prior_debt,amounts)
