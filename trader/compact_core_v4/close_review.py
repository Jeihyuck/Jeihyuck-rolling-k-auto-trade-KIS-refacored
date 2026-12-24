"""S10: isolated end-session completeness review, no writes or liquidation.

Swing holdings may remain. A caller must supply same-scope validated expected
holdings and frozen DAY exit obligations. Historical unresolved reservations
are never silently cleared; per-symbol debt is distinct from unknown accounts.
"""
from dataclasses import dataclass
from hashlib import sha256
import sqlalchemy as sa

from .decision_events import Scope
from .reservation_gateway import IsolatedReservationGateway
from .buy_cash_gate import IsolatedBuyCashGate


@dataclass(frozen=True)
class SymbolReview:
    symbol: str
    reasons: tuple[str,...]


@dataclass(frozen=True)
class CloseReview:
    state: str
    global_reasons: tuple[str,...]
    symbols: tuple[SymbolReview,...]


def inspect_close(gateway:IsolatedReservationGateway,*,scope:Scope,
                  expected_holdings:frozenset[str],day_exit_symbols:frozenset[str],buy_gate=None) -> CloseReview:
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
                return _review(g,conn,scope,key,expected_holdings,day_exit_symbols,buy_gate)
        if conn.dialect.name=="sqlite":
            conn.exec_driver_sql("BEGIN")
            try:return _review(g,conn,scope,key,expected_holdings,day_exit_symbols,buy_gate)
            finally:conn.rollback()
        raise ValueError("unsupported isolated review database")


def _review(g,conn,scope,key,expected,day_exits,buy_gate):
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
    joined=sa.select(reservations.c.symbol,reservations.c.attempt_id,reservations.c.terminal,reservations.c.requested,reservations.c.filled,
                     actions.c.action_state,actions.c.active_attempt_id,actions.c.action_key.label("claim_key"),dispatch.c.status.label("dispatch_status"))\
        .select_from(reservations.outerjoin(actions,reservations.c.action_key==actions.c.action_key).outerjoin(dispatch,reservations.c.attempt_id==dispatch.c.attempt_id)).where(g._where(reservations,key))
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
            .select_from(buy.outerjoin(actions,buy.c.action_key==actions.c.action_key)
                         .outerjoin(dispatch,buy.c.attempt_id==dispatch.c.attempt_id)
                         .outerjoin(refresh,buy.c.attempt_id==refresh.c.attempt_id)).where(g._where(buy,key))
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
    unreserved=sa.select(binding.c.symbol).select_from(actions.outerjoin(reservations,sa.and_(reservations.c.action_key==actions.c.action_key,reservations.c.attempt_id==actions.c.active_attempt_id)).outerjoin(binding,sa.and_(binding.c.market==actions.c.market,binding.c.account==actions.c.account_id,binding.c.epoch==actions.c.trading_epoch_id,binding.c.owner==actions.c.strategy_owner,binding.c.lifecycle==actions.c.lifecycle_id))).where(actions.c.env=="practice",actions.c.market==key["market"],actions.c.account_id==key["account"],sa.or_(actions.c.active_attempt_id.is_not(None),actions.c.action_state=="UNCERTAIN"),reservations.c.attempt_id.is_(None))
    if buy_gate is not None:
        buy=buy_gate.reserved
        # An active claim is not orphaned if the exact BUY reservation owns
        # its attempt. An inactive UNCERTAIN claim is still reported.
        unreserved=unreserved.where(~sa.exists(sa.select(buy.c.attempt_id).where(
            buy.c.action_key==actions.c.action_key,buy.c.attempt_id==actions.c.active_attempt_id,
            buy.c.market==key["market"],buy.c.account==key["account"])))
    for symbol, in conn.execute(unreserved):
        if symbol is None:global_reasons.add("UNBOUND_NATIVE_CLAIM_WITHOUT_RESERVATION")
        else:mark(symbol,"NATIVE_CLAIM_WITHOUT_RESERVATION")
    result=tuple(SymbolReview(s,tuple(sorted(r))) for s,r in sorted(reasons.items()))
    return CloseReview("REVIEW_REQUIRED" if global_reasons or result else "ISOLATED_REVIEW_CLEAR",tuple(sorted(global_reasons)),result)
