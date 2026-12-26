"""Read-only KODEX predecessor proof; neither reservation nor order authority."""
from datetime import date
from hashlib import sha256
import sqlalchemy as sa
from .decision_events import Scope
from .decision_payload import _dump
from .kr_infinite_exit_ledger import read_kr_infinite_terminal_exit


def verified_kr_close_history(db,buy,*,scope,cycle,exit_day,portfolio_epoch,outcomes,events):
    """Return the exact prior-day terminal journal digest, never infer from qty."""
    if (not isinstance(scope,Scope) or scope.market!="KR" or type(exit_day) is not date
        or exit_day>=scope.trading_date or not isinstance(cycle,str) or not cycle
        or not isinstance(portfolio_epoch,str) or not portfolio_epoch):
        return None
    key=dict(market="KR",account=sha256(scope.account.encode()).hexdigest())
    g=buy.g;t=buy.kr_infinite_cycle_close;k={**key,"epoch":scope.epoch,"cycle":cycle}
    row=db.execute(sa.select(t).where(g._where(t,k))).mappings().one_or_none()
    if row is None or row["exit_day"]!=exit_day or row["portfolio_epoch"]!=portfolio_epoch:return None
    values={n:row[n] for n in ("exit_day","exit_attempt","exit_digest","cash_snapshot_id","cash_proof_digest",
        "custody_snapshot_id","custody_revision","portfolio_epoch")}
    digest=sha256(_dump({**k,**values,"exit_day":exit_day.isoformat()}).encode()).hexdigest()
    if digest!=row["close_digest"]:return None
    cash_journal=db.execute(sa.select(buy.sell_cash_refreshes.c.proof_digest).where(g._where(buy.sell_cash_refreshes,key),
        buy.sell_cash_refreshes.c.snapshot_id==row["cash_snapshot_id"])).scalar_one_or_none()
    if cash_journal!=row["cash_proof_digest"]:return None
    final=read_kr_infinite_terminal_exit(db,g,scope=scope,cycle=cycle,outcomes=outcomes,events=events)
    if (final.status!="KR_INF_TERMINAL_EXIT_VERIFIED" or final.day!=exit_day
        or final.portfolio_epoch!=portfolio_epoch or final.attempt_id!=row["exit_attempt"]
        or final.digest!=row["exit_digest"]):return None
    return digest


def verified_kr_completed_cycle(db,buy,*,scope,cycle,exit_day,portfolio_epoch,
        cash_snapshot_id,custody_snapshot_id,outcomes,events,own_attempt_id=None):
    """Call under account writer; later complete zero custody and cash required."""
    digest=verified_kr_close_history(db,buy,scope=scope,cycle=cycle,exit_day=exit_day,
        portfolio_epoch=portfolio_epoch,outcomes=outcomes,events=events)
    if digest is None:return None
    key=dict(market="KR",account=sha256(scope.account.encode()).hexdigest());g=buy.g
    cash=g._locked(db,buy.cash,key,"spendable_micros")
    physical={**key,"symbol":"122630"};custody=g._locked(db,g.custody,physical,"holding")
    if (cash is None or cash["epoch"]!=scope.epoch or cash["currency"]!="KRW" or cash["uncertain"]
        or cash["snapshot_id"]!=cash_snapshot_id or custody is None or custody["uncertain"]
        or custody["holding"]!=0 or custody["orderable"]!=0 or custody["snapshot_id"]!=custody_snapshot_id):
        return None
    for table in (g.reservations,buy.reserved):
        if db.execute(sa.select(table.c.attempt_id).where(g._where(table,physical),table.c.terminal.is_(False),
            table.c.attempt_id!=own_attempt_id if own_attempt_id is not None else sa.true()).limit(1)).first():return None
    if db.execute(sa.select(g.receipts.c.digest).where(g._where(g.receipts,physical),
        g.receipts.c.state.in_(("PENDING","CONFLICT"))).limit(1)).first():return None
    return digest
