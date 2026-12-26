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


def kr_successor_reservation_values(db,buy,*,scope,proof,attempt_id,outcomes,events):
    """Consume one exact prior KODEX cycle under the account writer."""
    from .kr_infinite_restart_policy import KRCompletedCycleWitness
    w=proof.completed_cycle
    if (type(w) is not KRCompletedCycleWitness or w.scope!=scope
        or w.portfolio_epoch!=proof.portfolio_epoch_id or w.cycle==proof.identity.lifecycle_id
        or proof.unit_no!=1 or proof.holding or proof.orderable):return None
    digest=verified_kr_completed_cycle(db,buy,scope=scope,cycle=w.cycle,exit_day=w.exit_day,
        portfolio_epoch=w.portfolio_epoch,cash_snapshot_id=proof.cash_snapshot_id,
        custody_snapshot_id=proof.custody_snapshot_id,outcomes=outcomes,events=events)
    if digest is None or digest!=w.close_digest:return None
    key=dict(market="KR",account=proof.identity.account_id,epoch=scope.epoch)
    t=buy.kr_infinite_cycle_successor;g=buy.g;a=g.actions
    if db.execute(sa.select(t.c.attempt_id).where(g._where(t,key),
        sa.or_(t.c.previous_cycle==w.cycle,t.c.next_cycle==proof.identity.lifecycle_id))).first():return None
    # Reject other active/historically unresolved lifecycles and foreign epochs.
    other=db.execute(sa.select(a.c.action_key).select_from(a.outerjoin(t,sa.and_(
        t.c.market==a.c.market,t.c.account==a.c.account_id,t.c.epoch==a.c.trading_epoch_id,t.c.previous_cycle==a.c.lifecycle_id))).where(
        a.c.env=="practice",a.c.market=="KR",a.c.account_id==proof.identity.account_id,a.c.strategy_owner=="KR_INFINITE",
        sa.or_(a.c.trading_epoch_id!=scope.epoch,sa.and_(a.c.lifecycle_id!=w.cycle,t.c.attempt_id.is_(None)))).limit(1)).first()
    if other:return None
    return dict(**key,previous_cycle=w.cycle,next_cycle=proof.identity.lifecycle_id,attempt_id=attempt_id,
        portfolio_epoch=w.portfolio_epoch,close_digest=digest)


def linked_kr_successor_history(db,buy,*,scope,identity,attempt_id,data,outcomes,events):
    """Historical link is immutable even after subsequent partial fills."""
    try:
        w=data["completed_cycle"]
        if (not isinstance(w,dict) or w["scope"]!={"market":"KR","account":scope.account,
            "epoch":scope.epoch,"trading_date":scope.trading_date.isoformat()}
            or w["cycle"]==identity.lifecycle_id or w["portfolio_epoch"]!=data["portfolio_epoch_id"]
            or data["unit_no"]!=1 or data["holding"]!=0 or data["orderable"]!=0):return False
        t=buy.kr_infinite_cycle_successor
        key=dict(market="KR",account=identity.account_id,epoch=scope.epoch,previous_cycle=w["cycle"])
        row=db.execute(sa.select(t).where(buy.g._where(t,key))).mappings().one_or_none()
        if (row is None or row["next_cycle"]!=identity.lifecycle_id or row["attempt_id"]!=attempt_id
            or row["portfolio_epoch"]!=w["portfolio_epoch"] or row["close_digest"]!=w["close_digest"]):return False
        digest=verified_kr_close_history(db,buy,scope=scope,cycle=w["cycle"],exit_day=date.fromisoformat(w["exit_day"]),
            portfolio_epoch=w["portfolio_epoch"],outcomes=outcomes,events=events)
        return digest is not None and digest==w["close_digest"]
    except (KeyError,ValueError,TypeError,AttributeError,ArithmeticError):return False


def linked_kr_successor_current(db,buy,*,scope,identity,attempt_id,data,outcomes,events):
    if not linked_kr_successor_history(db,buy,scope=scope,identity=identity,attempt_id=attempt_id,
        data=data,outcomes=outcomes,events=events):return False
    key=dict(market="KR",account=identity.account_id);g=buy.g
    cash=g._locked(db,buy.cash,key,"spendable_micros");physical={**key,"symbol":"122630"}
    custody=g._locked(db,g.custody,physical,"holding")
    if (cash is None or cash["epoch"]!=scope.epoch or cash["currency"]!="KRW" or cash["uncertain"]
        or cash["snapshot_id"]!=data["cash_snapshot_id"] or custody is None or custody["uncertain"]
        or custody["holding"]!=0 or custody["orderable"]!=0 or custody["snapshot_id"]!=data["custody_snapshot_id"]):return False
    for table in (g.reservations,buy.reserved):
        if db.execute(sa.select(table.c.attempt_id).where(g._where(table,physical),table.c.terminal.is_(False),
            table.c.attempt_id!=attempt_id).limit(1)).first():return False
    return db.execute(sa.select(g.receipts.c.digest).where(g._where(g.receipts,physical),
        g.receipts.c.state.in_(("PENDING","CONFLICT"))).limit(1)).first() is None
