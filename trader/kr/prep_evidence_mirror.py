"""Independent diagnostic-only mirror of verified KR PREP/minute files.

No KIS requests, no orders, no positions or trading policy writes.
Local canonical evidence remains authoritative; DB mirror is never a BUY gate.
"""
from __future__ import annotations

from datetime import datetime, time as clock, timedelta
import hashlib
import json
import logging
import os
from pathlib import Path
import tempfile
import threading

from trader.kr.opening_bar_contract import KST, load_opening_proof, inspect_completed_bar_coverage
from trader.kr.entry_priority_queue import load_prep_collection, _scope_digest
from trader.runtime_paths import repo_root

LOG=logging.getLogger(__name__)


def _digest(payload):
    return hashlib.sha256(json.dumps(payload,sort_keys=True,ensure_ascii=False,
                                     separators=(",",":"),allow_nan=False).encode()).hexdigest()


def build_snapshot(*, priority, account_scope, observed_at, phase, load=load_opening_proof):
    if (observed_at.tzinfo is None or priority.get("state")!="PREP_COLLECTION_ACTIVE"
            or priority.get("is_order_authorization") is not False
            or not all(priority.get(k) for k in ("epoch","prep_run_id","universe_hash","final30_digest","code_sha"))):
        raise ValueError("KR_PREP_MIRROR_SCOPE_UNVERIFIED")
    at=observed_at.astimezone(KST)
    hot,warm,cold=(list(priority[k]) for k in ("hot","warm","cold"))
    if (len(hot)>5 or len(warm)>5 or len(hot+warm+cold)!=30
            or len(set(hot+warm+cold))!=30 or "122630" in hot+warm):
        raise ValueError("KR_PREP_MIRROR_MEMBERSHIP_INVALID")
    records=[]
    for code in hot+warm:
        proof=load(env="practice",account_scope=account_scope,code=code,
                   now=at,max_age_seconds=None)
        conflicts=(proof or {}).get("source_conflicts") or []
        coverage=inspect_completed_bar_coverage(rows=(proof or {}).get("bars") or [],
                                                now=at,source_conflicts=conflicts)
        records.append({"code":code,"tier":"HOT" if code in hot else "WARM",
                        "proof_state":"VERIFIED_LOCAL_FILE" if proof else "MISSING_OR_INVALID",
                        "coverage":coverage,"proof":proof})
    membership={k:priority[k] for k in ("epoch","prep_run_id","universe_hash",
                   "final30_digest","code_sha","hot","warm","cold","selected_records")}
    return {"version":"kr_prep_evidence_mirror_v1","env":"practice","market":"KR","owner":"PB1",
            "account_scope_hash":_scope_digest(account_scope),"trade_date":at.date().isoformat(),
            "observed_at":at.isoformat(),"phase":phase,"membership":membership,
            "expected_opening":30*len(records),
            "actual_opening":sum(r["coverage"]["opening_count"] for r in records),
            "complete_symbols":sum(bool(r["coverage"]["opening_range_ready"]) for r in records),
            "symbol_evidence":records,"is_order_authorization":False}


def spool(root, snapshot):
    """Fsync atomic audit snapshot; replay even after a DB interruption."""
    root=Path(root)
    root.mkdir(mode=0o700,parents=True,exist_ok=True)
    payload={**snapshot,"snapshot_sha256":_digest(snapshot)}
    key=snapshot["phase"]
    if key not in {"PREOPEN","OPENING_FIRST","OPENING_GRACE","LATEST","CLOSE"}:
        raise ValueError("KR_PREP_MIRROR_PHASE")
    path=root/(key+".json")
    # Milestones are immutable. LATEST retains the most recent verified
    # local file state; never relabel a later backfill as the 09:30 snapshot.
    if path.exists() and key!="LATEST":
        return path
    tmp=None
    try:
        with tempfile.NamedTemporaryFile(mode="w",encoding="utf-8",dir=root,delete=False) as f:
            tmp=f.name
            json.dump(payload,f,sort_keys=True,ensure_ascii=False,allow_nan=False)
            f.flush(); os.fsync(f.fileno())
        os.replace(tmp,path)
        fd=os.open(root,os.O_RDONLY)
        try: os.fsync(fd)
        finally: os.close(fd)
    finally:
        if tmp and os.path.exists(tmp): os.unlink(tmp)
    return path


def read_spool(path):
    body=json.loads(Path(path).read_text(encoding="utf-8"))
    digest=body.pop("snapshot_sha256")
    if digest!=_digest(body) or body.get("is_order_authorization") is not False:
        raise ValueError("KR_PREP_MIRROR_DIGEST")
    return {**body,"snapshot_sha256":digest}


def persist(engine,payload):
    """Only job_checkpoints; immutable membership and nonregressing audit data."""
    import sqlalchemy as sa
    from trader.db.schema import schema_for_engine
    table=schema_for_engine(engine).job_checkpoints
    scope=payload["account_scope_hash"]
    prefix="kr-prep-evidence-v1:"+payload["trade_date"]+":"+scope+":"+str(payload["membership"]["epoch"])
    mkey=prefix+":MEMBERSHIP"
    key=prefix+":"+payload["phase"]
    stamp=datetime.fromisoformat(payload["observed_at"])
    membership=payload["membership"]
    with engine.begin() as conn:
        if conn.dialect.name=="postgresql":
            conn.execute(sa.text("SET LOCAL lock_timeout='1000ms'"))
            conn.execute(sa.text("SET LOCAL statement_timeout='3000ms'"))
            from sqlalchemy.dialects.postgresql import insert
        elif conn.dialect.name=="sqlite":
            from sqlalchemy.dialects.sqlite import insert
        else:
            raise RuntimeError("KR_PREP_MIRROR_UNSUPPORTED_DB")
        conn.execute(insert(table).values(job_key=mkey,updated_ts=stamp,payload=membership)
                     .on_conflict_do_nothing(index_elements=["job_key"]))
        original=conn.execute(sa.select(table.c.payload).where(table.c.job_key==mkey)).scalar_one()
        if original!=membership:
            raise RuntimeError("KR_PREP_MIRROR_IMMUTABLE_MEMBERSHIP_CONFLICT")
        stmt=insert(table).values(job_key=key,updated_ts=stamp,payload=payload)
        if payload["phase"]=="LATEST":
            stmt=stmt.on_conflict_do_update(index_elements=["job_key"],
                   set_={"updated_ts":stamp,"payload":payload},
                   where=table.c.updated_ts<stamp)
        else:
            stmt=stmt.on_conflict_do_nothing(index_elements=["job_key"])
        conn.execute(stmt)


def _phase_at(now, root):
    t=now.astimezone(KST).time()
    if t<clock(9,0): return "PREOPEN"
    if t>=clock(15,30): return "CLOSE"
    if t>=clock(9,30) and t<clock(9,32) and not (root/"OPENING_FIRST.json").exists():
        return "OPENING_FIRST"
    if t>=clock(9,32) and t<clock(9,35) and not (root/"OPENING_GRACE.json").exists():
        return "OPENING_GRACE"
    return "LATEST"


def _capture_loop(*, stop, base, day, account_scope, final30_file,
                  now_fn=lambda: datetime.now(KST), load_priority=load_prep_collection,
                  build=build_snapshot):
    """Local evidence must not depend on DB connection or replay latency."""
    while not stop.is_set():
        now=now_fn()
        if now.date().isoformat()!=day or now.time()>clock(15,32):
            return
        try:
            priority=load_priority(date=day,account_scope=account_scope,
                                   now=now,final30_file=final30_file)
            if priority:
                candidate=str(priority.get("epoch") or "")
                if not candidate or Path(candidate).name!=candidate or candidate in {".",".."}:
                    raise ValueError("KR_PREP_MIRROR_EPOCH_PATH")
                root=base/candidate
                phase=_phase_at(now,root)
                if phase=="LATEST" or not (root/(phase+".json")).exists():
                    spool(root,build(priority=priority,account_scope=account_scope,
                                     observed_at=now,phase=phase))
        except Exception as exc:
            LOG.warning("[KR_PREP_MIRROR][LOCAL_DEFER] type=%s",type(exc).__name__)
        stop.wait(15 if clock(9,29)<=now.time()<clock(9,35) or now.time()>=clock(15,29) else 45)


def start(*,day,account_scope,final30_file=None):
    """Single diagnostic worker; DB work never delays broker collection."""
    if os.getenv("KR_PREP_EVIDENCE_MIRROR_ENABLED","1")!="1":
        return None
    from trader.db.engine import make_engine
    stop=threading.Event()
    def worker():
        import fcntl
        from trader.db.trading_epoch import active_trading_epoch_id
        base=repo_root()/"runtime"/"kr"/"prep-evidence-mirror"/day/_scope_digest(account_scope)
        base.mkdir(mode=0o700,parents=True,exist_ok=True)
        with (base/"worker.lock").open("a+b") as lock:
            try: fcntl.flock(lock.fileno(),fcntl.LOCK_EX|fcntl.LOCK_NB)
            except BlockingIOError: return
            engine=None
            mirrored={}
            capture_thread=threading.Thread(target=_capture_loop,
                kwargs=dict(stop=stop,base=base,day=day,account_scope=account_scope,
                            final30_file=final30_file),
                name="kr-prep-evidence-local-capture",daemon=True)
            capture_thread.start()
            try:
                while not stop.is_set():
                    now=datetime.now(KST)
                    if now.date().isoformat()!=day or now.time()>clock(15,32): break
                    try:
                        # Own a diagnostic pool; do not dispose the shared engine.
                        if engine is None: engine=make_engine()
                        epoch=active_trading_epoch_id(engine,env="practice",
                                      account_id=account_scope,required=True)
                        root=base/str(epoch)
                        # After the lock expires, mirror existing spooled
                        # evidence without relabelling later backfills.
                        for file in sorted(root.glob("*.json")):
                            payload=read_spool(file)
                            if (payload["membership"]["epoch"]!=str(epoch) or payload["trade_date"]!=day
                                    or payload["account_scope_hash"]!=_scope_digest(account_scope)):
                                raise RuntimeError("KR_PREP_MIRROR_SCOPE_CHANGED")
                            digest=payload["snapshot_sha256"]
                            if mirrored.get(file)==digest: continue
                            persist(engine,payload)
                            mirrored[file]=digest
                            LOG.info("[KR_PREP_MIRROR][DB_COMMIT] phase=%s actual=%s expected=%s complete=%s observed=%s",
                                     payload["phase"],payload["actual_opening"],payload["expected_opening"],
                                     payload["complete_symbols"],payload["observed_at"])
                    except Exception as exc:
                        LOG.warning("[KR_PREP_MIRROR][DEFER] type=%s local_evidence_retained=1",type(exc).__name__)
                    stop.wait(15 if clock(9,29)<=now.time()<clock(9,35) or now.time()>=clock(15,29) else 45)
            finally:
                stop.set()
                # Retain the process lock until the local writer exits.
                capture_thread.join()
                if engine is not None: engine.dispose()
    thread=threading.Thread(target=worker,name="kr-prep-evidence-mirror",daemon=True)
    thread.start()
    return stop,thread
