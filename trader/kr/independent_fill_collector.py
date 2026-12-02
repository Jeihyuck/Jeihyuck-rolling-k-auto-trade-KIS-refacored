"""Independent day-scoped KR PB1 practice native fill GET reader."""
from __future__ import annotations
import argparse
from contextlib import closing
from datetime import date, datetime, time as clock_time, timedelta
import fcntl
import logging
import os
import subprocess
import sys
import time

from trader.kr.fill_evidence_inbox import KST, connect, enqueue, inbox_path, native_identity, scope_key

LOG = logging.getLogger(__name__)


def read_target_page(engine, scope, day, *, after=None):
    """Bounded stable keyset scan; invalid rows still advance the cursor."""
    import sqlalchemy as sa
    from trader.db.schema import schema_for_engine
    schema = schema_for_engine(engine)
    o,p = schema.orders,schema.portfolio_epochs
    original_at=sa.func.coalesce(o.c.submitted_at,o.c.acked_at,o.c.created_at)
    start=datetime.combine(day,clock_time.min,tzinfo=KST)
    query=sa.select(o).join(p,o.c.portfolio_epoch_id==p.c.portfolio_epoch_id).where(
        o.c.env=="practice",o.c.strategy=="pb1_pullback_close",o.c.code!="122630",
        o.c.trading_epoch_id==scope.trading_epoch_id,p.c.trading_epoch_id==scope.trading_epoch_id,
        p.c.env=="practice",p.c.account_id==scope.account_key,p.c.strategy=="pb1_pullback_close",
        p.c.status=="ACTIVE",o.c.kis_odno.is_not(None),
        original_at>=start,original_at<start+timedelta(days=1),
        o.c.status.in_(("SUBMITTED","ACKED","ACCEPTED","PARTIAL_FILLED","RECONCILE_PENDING","UNRESOLVED_ACK"))
    )
    if after is not None:
        query=query.where(o.c.order_id>after)
    with engine.connect() as conn:
        rows=conn.execute(query.order_by(o.c.order_id).limit(32)).mappings().all()
    return rows


def next_target(engine, scope, day, *, after=None, read_page=read_target_page):
    """Return one exact target and the next cursor; wrap only at end of scan.

    No per-loop GET budget increase. No offset drift when orders are filled,
    added or removed. An entirely invalid page advances rather than starving
    eligible orders in later pages.
    """
    rows=read_page(engine,scope,day,after=after)
    if not rows and after is not None:
        after=None
        rows=read_page(engine,scope,day,after=None)
    for row in rows:
        after=str(row["order_id"])
        try:
            return native_identity(row,scope,day),after
        except (ValueError,TypeError,KeyError):
            continue
    return None,after


def run(day, expected, revision):
    if (os.getenv("KR_FILL_EVIDENCE_READER_ONLY")!="1" or os.getenv("WSL_RUN_MARKET")!="KR"
            or os.getenv("KIS_ENV")!="practice" or os.getenv("KR_SHARED_HTTP_BUDGET_ENABLED")!="1"):
        raise RuntimeError("KR_FILL_READER_UNAUTHORIZED")
    from trader.db.engine import get_engine
    from trader.kis_wrapper import KisAPI
    from trader.kr.recovery_scope_20261104 import resolve_kr_recovery_scope
    from trader.runtime_paths import repo_root
    def verify_revision():
        if subprocess.check_output(["git","rev-parse","HEAD"],cwd=repo_root(),text=True,timeout=3).strip()!=revision:
            raise RuntimeError("KR_FILL_READER_CODE_CHANGED")
    verify_revision()
    engine=get_engine()
    scope=resolve_kr_recovery_scope(engine=engine,env="practice")
    if scope is None or scope_key(scope,day)!=expected:
        raise RuntimeError("KR_FILL_READER_SCOPE_CHANGED")
    path=inbox_path(scope,day)
    path.parent.mkdir(mode=0o700,parents=True,exist_ok=True)
    fd=os.open(path.with_suffix(".lock"),os.O_CREAT|os.O_RDWR|os.O_NOFOLLOW,0o600)
    try:
        try:
            fcntl.flock(fd,fcntl.LOCK_EX|fcntl.LOCK_NB)
        except BlockingIOError:
            return
        kis=KisAPI(kis_env="practice")
        with closing(connect(path)) as db:
            cursor=None
            while True:
                now=datetime.now(KST)
                if now.date()!=day or now.time()>=clock_time(15,31):
                    return
                if now.time()<clock_time(9,0):
                    time.sleep(5); continue
                try:
                    verify_revision()
                    current=resolve_kr_recovery_scope(engine=engine,env="practice",kis=kis)
                    if current!=scope:
                        raise RuntimeError("KR_FILL_READER_SCOPE_CHANGED")
                    target,cursor=next_target(engine,scope,day,after=cursor)
                    if target is not None:
                        response=kis.inquire_daily_ccld(start_date=day.strftime("%Y%m%d"),
                            end_date=day.strftime("%Y%m%d"),exact_symbol=target["code"],
                            exact_order_no=target["odno"].zfill(10))
                        inserted=enqueue(db,identity=target,response=response)
                        if inserted:
                            LOG.info("[KR_FILL_INBOX][DURABLE] code=%s count=%s order_writer=0",target["code"],inserted)
                except Exception as exc:
                    if str(exc) in {"KR_FILL_READER_CODE_CHANGED","KR_FILL_READER_SCOPE_CHANGED"}:
                        raise
                    LOG.warning("[KR_FILL_INBOX][DEFER] type=%s",type(exc).__name__)
                time.sleep(3)
    finally:
        os.close(fd)


def start(*,engine,env,day):
    if (env!="practice" or os.getenv("WSL_RUN_MARKET")!="KR"
            or os.getenv("KR_SHARED_HTTP_BUDGET_ENABLED")!="1"
            or os.getenv("KR_FILL_EVIDENCE_COLLECTOR_ENABLED","1")!="1"):
        return
    from trader.kr.recovery_scope_20261104 import resolve_kr_recovery_scope
    from trader.runtime_paths import repo_root
    scope=resolve_kr_recovery_scope(engine=engine,env=env)
    if scope is None:
        return
    root=repo_root()
    revision=subprocess.check_output(["git","rev-parse","HEAD"],cwd=root,text=True,timeout=3).strip()
    path=inbox_path(scope,day)
    path.parent.mkdir(mode=0o700,parents=True,exist_ok=True)
    fd=os.open(path.with_suffix(".log"),os.O_CREAT|os.O_WRONLY|os.O_APPEND|os.O_NOFOLLOW,0o600)
    with os.fdopen(fd,"a") as output:
        subprocess.Popen([sys.executable,"-m","trader.kr.independent_fill_collector",
            "--day",day.isoformat(),"--scope",scope_key(scope,day),"--revision",revision],
            cwd=root,env={**os.environ,"KR_FILL_EVIDENCE_READER_ONLY":"1","KIS_ENV":"practice",
                          "DRY_RUN":"1","NO_TRADE":"1","LIVE_TRADING_ENABLED":"0",
                          "ALLOW_REAL_ORDER":"0"},stdin=subprocess.DEVNULL,stdout=output,
            stderr=output,close_fds=True,start_new_session=True)


if __name__=="__main__":
    logging.basicConfig(level=logging.INFO)
    parser=argparse.ArgumentParser()
    for arg in ("day","scope","revision"):
        parser.add_argument("--"+arg,required=True)
    args=parser.parse_args()
    run(date.fromisoformat(args.day),args.scope,args.revision)
