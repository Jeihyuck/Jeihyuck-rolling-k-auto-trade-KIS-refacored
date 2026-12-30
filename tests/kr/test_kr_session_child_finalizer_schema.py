"""Real legacy TEXT and JSONB run-ledger fixtures; no KIS or operating DB."""
from datetime import datetime,timezone
from contextlib import contextmanager
import json
import os
from uuid import uuid4
import pytest
import sqlalchemy as sa
from trader.db.schema import schema_for_engine
from trader.kr.session_child_identity import WrapperOwner
from scripts.kr_session_child_run_finalizer import close_returned_child_runs

PG_ENABLED=os.getenv("KR_CHILD_FINALIZER_ISOLATED_PG")=="1"
PG_URL="postgresql+psycopg://postgres:postgres@127.0.0.1:5432/kr_child_finalizer_isolated"

@contextmanager
def _ledger(kind):
    engine=sa.create_engine("sqlite:///:memory:" if kind=="sqlite" else PG_URL)
    # The test never reads DATABASE_URL or PBCORE_DB_URL.
    table=schema_for_engine(engine).runs
    table.create(engine)
    try:
        with engine.begin() as db:
            if kind!="sqlite":
                db.exec_driver_sql(f"ALTER TABLE runs ALTER COLUMN config_json TYPE {kind} USING config_json::{kind}")
            db.exec_driver_sql("CREATE TABLE orders (order_id TEXT PRIMARY KEY, status TEXT NOT NULL)")
            db.exec_driver_sql("INSERT INTO orders VALUES ('pending-fixture','PENDING')")
        yield engine,table,kind
    finally:
        with engine.begin() as db:
            db.exec_driver_sql("DROP TABLE IF EXISTS orders")
        table.drop(engine)
        engine.dispose()

# Broad no-skip KR regression collects SQLite only. The dedicated hosted
# service explicitly enables physical PostgreSQL cases; never substitute
# ordinary DATABASE_URL or skip a collected actual-PG test.
@pytest.fixture(params=("sqlite","TEXT","JSONB") if PG_ENABLED else ("sqlite",))
def ledger(request):
    with _ledger(request.param) as instance:
        yield instance

def scope():
    start=datetime(2026,12,30,1,tzinfo=timezone.utc)
    ns=int(start.timestamp())*10**9
    owner=WrapperOwner("a"*64,"am","2026-12-30",123)
    marker=dict(owner_sha=owner.digest,session=owner.session,trade_date=owner.day,
        wrapper_pid=owner.pid,start_realtime_ns=ns,state="STARTED")
    return start,owner,dict(owner=owner,start_ns=ns,end_ns=ns+10**9,child_rc=124,marker=marker)

def insert(ledger,start,raw,*,env="practice",strategy="pb1_pullback_close",status="STARTED",phase="trade"):
    engine,table,kind=ledger
    run_id=str(uuid4())
    with engine.begin() as db:
        if kind=="sqlite":
            db.execute(table.insert().values(run_id=run_id,env=env,strategy=strategy,status=status,
                started_at=start,phase=phase,run_window="fixture",config_json={}))
            db.execute(sa.text("UPDATE runs SET config_json=:raw WHERE run_id=:id"),dict(id=run_id,raw=raw))
        else:
            val="CAST(:raw AS JSONB)" if kind=="JSONB" else ":raw"
            db.execute(sa.text("INSERT INTO runs(run_id,env,strategy,status,started_at,phase,run_window,config_json) "
                f"VALUES(:id,:env,:strategy,:st,:started,:phase,'fixture',{val})"),
                dict(id=run_id,env=env,strategy=strategy,st=status,started=start,phase=phase,raw=raw))
    return run_id

def rows(ledger):
    engine,table,_=ledger
    with engine.connect() as db:
        return {r.run_id:(r.status,r.finished_at,r.aborted_reason) for r in db.execute(sa.select(
            table.c.run_id,table.c.status,table.c.finished_at,table.c.aborted_reason))}

def assert_order_untouched(ledger):
    with ledger[0].connect() as db:
        assert db.exec_driver_sql("SELECT * FROM orders").all()==[("pending-fixture","PENDING")]

def test_legacy_schema_exact_owner_and_idempotency(ledger):
    engine,table,kind=ledger
    started,owner,kw=scope();d=owner.fields()
    exact=insert(ledger,started,json.dumps(d))
    untouched=[
        insert(ledger,started,json.dumps(d|{"kr_wrapper_owner_sha":"foreign"})),
        insert(ledger,started,json.dumps(d|{"kr_wrapper_session":"afternoon"})),
        insert(ledger,started,json.dumps(d|{"kr_wrapper_trade_date":"2026-12-29"})),
        insert(ledger,started,json.dumps({k:v for k,v in d.items() if k!="kr_wrapper_session"})),
        insert(ledger,started,json.dumps([d])),
        insert(ledger,started,json.dumps(d),env="real"),
        insert(ledger,started,json.dumps(d),strategy="pb1_pm_session_guard"),
    ]
    already=insert(ledger,started,json.dumps(d),status="OK")
    if kind!="JSONB":
        untouched.extend([insert(ledger,started,"{"),insert(ledger,started,
            '{"kr_wrapper_owner_sha":"foreign",'+json.dumps(d)[1:])])
    if kind=="TEXT":
        # Actual original SQL comparator against the physical PostgreSQL TEXT
        # schema reproduces the production UndefinedFunction (42883).
        with pytest.raises(sa.exc.ProgrammingError) as error:
            with engine.begin() as db:
                db.execute(sa.select(table.c.run_id).where(table.c.config_json["kr_wrapper_session"].as_string()==owner.session))
        assert error.value.orig.sqlstate=="42883"
    before=rows(ledger)
    result=close_returned_child_runs(engine,**kw)
    assert result["updated_count"]==1
    assert result["updated_runs"][0]["run_id"]==exact
    assert result["execution_truth"]=="UNVERIFIED" and result["broker_orders_touched"]==0
    after=rows(ledger)
    assert after[exact][0]=="SESSION_CHILD_EXIT_UNVERIFIED" and after[exact][1] is not None
    assert after[exact][2]=="WRAPPER_CHILD_RC_124_RUN_NOT_TERMINAL"
    assert all(after[i]==before[i] for i in untouched+[already])
    assert close_returned_child_runs(engine,**kw)["updated_count"]==0
    assert rows(ledger)==after
    assert_order_untouched(ledger)

if PG_ENABLED:
    @pytest.fixture(params=("TEXT","JSONB"))
    def pg_ledger(request):
        with _ledger(request.param) as instance:
            yield instance

    @pytest.mark.parametrize("change",("config","status","phase"))
    def test_concurrent_candidate_change_before_exact_lock_is_preserved(pg_ledger,change):
        ledger=pg_ledger
        engine,table,kind=ledger
        started,owner,kw=scope();run_id=insert(ledger,started,json.dumps(owner.fields()))
        changed=False
        def mutate_at_lock(conn,cursor,statement,params,context,many):
            nonlocal changed
            if changed or not statement.lstrip().upper().startswith("SELECT") or "FOR UPDATE" not in statement.upper():
                return
            changed=True
            with engine.begin() as peer:
                if change=="config":
                    raw=json.dumps(owner.fields()|{"kr_wrapper_owner_sha":"other"})
                    value="CAST(:raw AS JSONB)" if kind=="JSONB" else ":raw"
                    peer.execute(sa.text(f"UPDATE runs SET config_json={value} WHERE run_id=:id"),dict(raw=raw,id=run_id))
                else:
                    peer.execute(table.update().where(table.c.run_id==run_id).values(
                        **({"status":"OK"} if change=="status" else {"phase":"changed"})))
        sa.event.listen(engine,"before_cursor_execute",mutate_at_lock)
        try:
            assert close_returned_child_runs(engine,**kw)["updated_count"]==0
        finally:
            sa.event.remove(engine,"before_cursor_execute",mutate_at_lock)
        assert changed
        assert rows(ledger)[run_id]==("OK" if change=="status" else "STARTED",None,None)
        assert_order_untouched(ledger)

def test_batch_failure_rolls_back_all_exact_rows(ledger):
    engine,table,kind=ledger;started,owner,kw=scope()
    ids=[insert(ledger,started,json.dumps(owner.fields())) for _ in range(2)]
    updates=0
    def fail_second(conn,cursor,statement,params,context,many):
        nonlocal updates
        if statement.lstrip().upper().startswith("UPDATE RUNS"):
            updates+=1
            if updates==2:raise RuntimeError("fixture atomicity failure")
    sa.event.listen(engine,"before_cursor_execute",fail_second)
    try:
        with pytest.raises(RuntimeError,match="fixture atomicity failure"):
            close_returned_child_runs(engine,**kw)
    finally:
        sa.event.remove(engine,"before_cursor_execute",fail_second)
    assert updates==2
    assert all(rows(ledger)[i]==("STARTED",None,None) for i in ids)
    assert_order_untouched(ledger)
