"""Isolated Stage4 source-to-cancellation boundary.

Reads normalized *fixture* evidence through injected read-only adapters. No
network, credential, broker dispatch or live data source is constructed here.
One account balance and one complete original book per original trading date
are shared by a bounded batch. Only the existing atomic cancellation path may
change isolated settlement state; a late/missing source never implies terminal.
"""
from dataclasses import dataclass
from datetime import date, datetime, timezone
from hashlib import sha256
from zoneinfo import ZoneInfo

import sqlalchemy as sa
from trader.execution_state import SemanticActionIdentity
from .decision_events import Scope
from .reservation_gateway import IsolatedReservationGateway
from .cancel_recovery import (IsolatedCancelRecovery, TerminalCancellationEvidence,
                              CancellationCustodyWitness)
from .recovery_budget import BoundaryRecoveryBudget, RecoveryBudgetExpired
from .boundary_budget_errors import is_native_budget_timeout
from .recovery_sources import OriginalBook, OriginalBalance, order_rows_digest


@dataclass(frozen=True)
class RecoveryTarget:
    identity: SemanticActionIdentity
    symbol: str
    attempt_id: str


class RecoverySourceUnavailable(RuntimeError):
    """The isolated adapter could not obtain a complete authenticated source."""


def _utc_now():
    """Original aware realtime clock; module-level for spawn workers."""
    return datetime.now(timezone.utc)


class IsolatedBoundaryRecovery:
    def __init__(self, gateway, *, read_balance, read_original, now=_utc_now, capture_original_ack_supplements=False):
        if not isinstance(gateway,IsolatedReservationGateway) or not all(callable(x) for x in (read_balance,read_original,now)):
            raise ValueError("isolated gateway and read adapters required")
        if type(capture_original_ack_supplements) is not bool:
            raise ValueError("explicit read-only supplemental capture flag required")
        self.capture_original_ack_supplements=capture_original_ack_supplements
        self.g=gateway
        self.read_balance=read_balance
        self.read_original=read_original
        self.now=now
        self.cancel=IsolatedCancelRecovery(gateway)

    def _preflight(self, scope, account, targets, budget):
        """One read-only scoped projection; no locks survive external I/O."""
        g=self.g;r,k,c,w=g.reservations,g.ack_bindings,g.custody,g.writer
        q=(sa.select(r,k.c.market.label("ack_market"),k.c.account.label("ack_account"),
                    k.c.symbol.label("ack_symbol"),k.c.side,k.c.trade_date,k.c.exchange,
                    k.c.broker_order_no,k.c.client_key.label("ack_client"),k.c.proof_digest,
                    c.c.snapshot_id,c.c.holding,c.c.revision,w.c.epoch,w.c.term,
                    sa.exists(sa.select(g.receipts.c.digest).where(
                        g.receipts.c.market==r.c.market,g.receipts.c.account==r.c.account,
                        g.receipts.c.symbol==r.c.symbol,g.receipts.c.state.in_(("PENDING","CONFLICT")))).label("pending")
                   ).select_from(r.join(k,r.c.attempt_id==k.c.attempt_id)
                       .join(c,sa.and_(c.c.market==r.c.market,c.c.account==r.c.account,c.c.symbol==r.c.symbol))
                       .join(w,sa.and_(w.c.market==r.c.market,w.c.account==r.c.account)))
           .where(r.c.market==scope.market,r.c.account==account,r.c.attempt_id.in_([t.attempt_id for t in targets])))
        budget.require("preflight_connection")
        with g.engine.connect() as conn:
            budget.prepare(conn,"preflight_original_ack")
            rows=conn.execute(q).mappings().all()
            budget.require("preflight_original_ack_done")
        return {row["attempt_id"]:row for row in rows}

    def _read(self, callback, stage, budget, **kwargs):
        budget.require(stage)
        started=self.now()
        try:
            value=callback(**kwargs,deadline_monotonic=budget.deadline)
        except RecoverySourceUnavailable:
            value=None
        budget.require(stage+"_received")
        return value,started,self.now()

    def recover_with_supplements(self, *, batch, budget):
        """One existing boundary recovery invocation plus an optional report.

        A report never changes the already-authorized cancellation kernel.
        No additional source lookup is launched, even when its evidence is
        missing. Only the scheduler's explicit synchronous opt-in uses this.
        """
        from .original_ack_supplement import BoundaryOriginalAckCapture,OriginalAckSupplement
        from .recovery_scheduler import RecoveryBatch
        if (type(batch) is not RecoveryBatch or self.capture_original_ack_supplements is not True
                or batch.scope.market!="US"):
            raise ValueError("explicit US synchronous owned supplemental capture required")
        scope,targets=batch.scope,batch.targets
        def incomplete():
            return tuple(OriginalAckSupplement(t.attempt_id,"READONLY_EVIDENCE_INCOMPLETE") for t in targets)
        try:capture=BoundaryOriginalAckCapture(self.g,scope,targets,budget,self.now,batch)
        except Exception:capture=None
        outcomes=self.recover(scope=scope,targets=targets,budget=budget,_readonly_capture=capture)
        try:reports=capture.finish() if capture is not None else incomplete()
        except Exception:reports=incomplete()
        return outcomes,reports

    def recover(self, *, scope: Scope, targets: tuple[RecoveryTarget,...], budget: BoundaryRecoveryBudget,
                _readonly_capture=None):
        if (not isinstance(scope,Scope) or not isinstance(budget,BoundaryRecoveryBudget)
                or not isinstance(targets,tuple) or len(targets)>4):
            raise ValueError("isolated bounded targets required")
        account=sha256(scope.account.encode()).hexdigest()
        if (not all(isinstance(t,RecoveryTarget) and isinstance(t.identity,SemanticActionIdentity)
                    and t.identity.env=="practice" and t.identity.market==scope.market and t.identity.account_id==account
                    and t.identity.trading_epoch_id==scope.epoch and type(t.identity.trade_date) is date
                    and t.identity.trade_date<=scope.trading_date and isinstance(t.symbol,str) and bool(t.symbol)
                    and isinstance(t.attempt_id,str) and bool(t.attempt_id) for t in targets)
                or len({t.attempt_id for t in targets})!=len(targets)):
            raise ValueError("exact recovery target identity required")
        if not targets:return ()
        zone=ZoneInfo("Asia/Seoul" if scope.market=="KR" else "America/New_York")
        now=self.now()
        if not isinstance(now,datetime) or now.tzinfo is None or now.utcoffset() is None or now.astimezone(zone).date()!=scope.trading_date:
            raise ValueError("boundary clock must match current session date")
        results=["ORIGINAL_ACK_UNPROVEN"]*len(targets)
        try:
            rows=self._preflight(scope,account,targets,budget)
        except RecoveryBudgetExpired:
            return ("DEFERRED_BUDGET",)+("NOT_ATTEMPTED_BUDGET",)*(len(targets)-1)
        except sa.exc.DBAPIError as exc:
            if is_native_budget_timeout(exc):
                return ("DEFERRED_BUDGET",)+("NOT_ATTEMPTED_BUDGET",)*(len(targets)-1)
            raise
        eligible=[]
        for i,t in enumerate(targets):
            r=rows.get(t.attempt_id);ident=t.identity
            if not r or (r["action_key"]!=ident.action_key or r["symbol"]!=t.symbol
                    or r["ack_market"]!=scope.market or r["ack_account"]!=account or r["ack_symbol"]!=t.symbol
                    or r["side"]!="SELL" or r["trade_date"]!=ident.trade_date or r["client_key"]!=r["ack_client"]
                    or not r["exchange"] or not r["broker_order_no"] or not r["proof_digest"]
                    or r["epoch"]!=scope.epoch or r["writer_term"]!=r["term"]):
                continue
            if r["terminal"]:
                results[i]="ALREADY_TERMINAL_REVIEW_REQUIRED";continue
            if r["pending"]:
                results[i]="FILL_EVIDENCE_PENDING";continue
            eligible.append((i,t,r));results[i]="NOT_ATTEMPTED_BUDGET"
        if not eligible:return tuple(results)
        try:
            bal,start,end=self._read(self.read_balance,"balance",budget,market=scope.market,account_scope=account,
                                     epoch=scope.epoch,trade_date=scope.trading_date)
        except RecoveryBudgetExpired:
            results[eligible[0][0]]="DEFERRED_BUDGET";return tuple(results)
        if _readonly_capture is not None:_readonly_capture.note_balance(bal,start,end)
        if not isinstance(bal,OriginalBalance) or not bal.verified(market=scope.market,account_scope=account,
                epoch=scope.epoch,trade_date=scope.trading_date,started=start,ended=end):
            for i,_,_ in eligible:results[i]="BALANCE_SOURCE_UNPROVEN"
            return tuple(results)
        holdings={r.symbol:r for r in bal.rows}
        books={}
        for i,t,r in eligible:
            holding=holdings.get(t.symbol)
            # Explicit presence required: omission is not a proven zero balance.
            if holding is None or holding.holding!=r["holding"]:
                results[i]="BROKER_LEDGER_HOLDING_UNPROVEN";continue
            day=t.identity.trade_date
            try:
                budget.require("original_day_lookup")
                if day not in books:
                    book,start,end=self._read(self.read_original,"original_book",budget,market=scope.market,
                                             account_scope=account,query_date=day)
                    if _readonly_capture is not None:_readonly_capture.note_book(day,book,start,end)
                    books[day]=( {(o.exchange,o.order_no):o for o in book.rows}
                                 if isinstance(book,OriginalBook) and book.verified(market=scope.market,account_scope=account,
                                     query_date=day,started=start,ended=end) else None )
                originals=books[day]
                if originals is None:
                    results[i]="ORIGINAL_BOOK_UNPROVEN";continue
                o=originals.get((r["exchange"],r["broker_order_no"]))
                if (o is None or o.symbol!=t.symbol or o.side!="SELL" or o.requested!=r["requested"]
                        or o.filled!=r["filled"] or not o.cancelled or o.open_qty
                        or (scope.market=="KR" and o.notional!=o.notional.to_integral_value())):
                    results[i]="ORIGINAL_TERMINAL_ECONOMICS_UNPROVEN";continue
                witness=CancellationCustodyWitness(r["term"],r["revision"],r["snapshot_id"],holding.holding,o.notional,r["proof_digest"])
                proof=TerminalCancellationEvidence(o.order_no,o.cancel_order_no,r["client_key"],day,o.exchange,
                        o.requested,o.filled,o.cancelled,o.open_qty,order_rows_digest((o,)),True,witness)
                results[i]=self.cancel.apply(identity=t.identity,symbol=t.symbol,attempt_id=t.attempt_id,proof=proof,budget=budget)
                if results[i]=="DEFERRED_BUDGET":break
            except RecoveryBudgetExpired:
                results[i]="DEFERRED_BUDGET";break
        return tuple(results)
