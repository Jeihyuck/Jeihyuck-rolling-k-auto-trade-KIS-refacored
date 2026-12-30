"""Real legacy TEXT and JSONB run-ledger fixtures; no KIS or operating DB."""
from datetime import datetime,timezone,timedelta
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

# Frozen exact e41721b8 original projection, test-only; reproduce the
# production old-function call against the actual legacy TEXT schema.
_ORIGINAL_E41721B8 = "def _datetime_ns(ns):\n    return datetime(1970,1,1,tzinfo=timezone.utc)+timedelta(microseconds=ns//1000)\n\ndef close_returned_child_runs(engine, *, owner, start_ns, end_ns, child_rc, marker):\n    if (not isinstance(owner,WrapperOwner) or owner.session not in {\"am\",\"afternoon\"}\n            or type(child_rc) is not int or not 0<=child_rc<=255\n            or type(start_ns) is not int or type(end_ns) is not int\n            or not 0<start_ns<=end_ns or end_ns-start_ns>20_000_000_000_000):\n        raise ValueError(\"KR_CHILD_RETURN_WINDOW_INVALID\")\n    # Marker is reverified by the wrapper entry point; this pure isolated\n    # projection also rejects foreign/unproven marker identities.\n    if (not isinstance(marker,dict) or marker.get(\"owner_sha\")!=owner.digest or marker.get(\"session\")!=owner.session\n            or marker.get(\"trade_date\")!=owner.day or marker.get(\"wrapper_pid\")!=owner.pid\n            or type(marker.get(\"start_realtime_ns\")) is not int\n            or not start_ns<=marker[\"start_realtime_ns\"]<=end_ns\n            or marker.get(\"state\") not in {\"STARTED\",\"RETURNED\"}):\n        raise RuntimeError(\"KR_CHILD_RETURN_SCOPE_UNVERIFIED\")\n    from trader.db.schema import schema_for_engine\n    table=schema_for_engine(engine).runs\n    guard=\"pb1_am_session_guard\" if owner.session==\"am\" else \"pb1_pm_session_guard\"\n    status=\"SESSION_CHILD_EXIT_UNVERIFIED\" if child_rc else \"SESSION_CHILD_RETURNED_OPEN_RUN\"\n    reason=f\"WRAPPER_CHILD_RC_{child_rc}_RUN_NOT_TERMINAL\"\n    rows=[]\n    with engine.begin() as conn:\n        query=sa.select(table.c.run_id,table.c.strategy,table.c.status).where(\n            table.c.env==\"practice\",table.c.strategy.in_((guard,\"pb1_pullback_close\")),\n            table.c.started_at>=_datetime_ns(start_ns),table.c.started_at<=_datetime_ns(end_ns),\n            table.c.finished_at.is_(None),table.c.status.in_((\"STARTED\",\"SESSION_GUARD_STARTED\",\"SESSION_GUARD_RUNNING\")),\n            *(table.c.config_json[key].as_string()==value for key,value in owner.fields().items()),\n        ).limit(1001)\n        if engine.dialect.name==\"postgresql\":\n            query=query.with_for_update()\n        pending=conn.execute(query).mappings().all()\n        if len(pending)>1000:\n            raise RuntimeError(\"KR_CHILD_RETURN_CANDIDATE_BOUND_EXCEEDED\")\n        for candidate in pending:\n            result=conn.execute(sa.update(table).where(\n                table.c.run_id==candidate[\"run_id\"],table.c.finished_at.is_(None),\n                table.c.status==candidate[\"status\"],\n                *(table.c.config_json[key].as_string()==value for key,value in owner.fields().items()),\n            ).values(status=status,aborted_reason=reason,finished_at=sa.func.now(),\n                     heartbeat_at=sa.func.now(),updated_at=sa.func.now()))\n            if result.rowcount==1:\n                rows.append({\"run_id\":str(candidate[\"run_id\"]),\"strategy\":candidate[\"strategy\"],\n                             \"previous_status\":candidate[\"status\"],\"new_status\":status})\n    return {\"status\":\"RUN_LEDGER_TERMINALIZED_AFTER_CHILD_RETURN\",\"session\":owner.session,\n            \"child_rc\":child_rc,\"updated_count\":len(rows),\"updated_runs\":rows,\n            \"execution_truth\":\"UNVERIFIED\",\"broker_orders_touched\":0}\n\n"

def old_finalizer():
    namespace=dict(datetime=datetime,timezone=timezone,timedelta=timedelta,
        WrapperOwner=WrapperOwner,sa=sa)
    exec(compile(_ORIGINAL_E41721B8,"e41721b8_kr_session_child_run_finalizer.py","exec"),namespace)
    return namespace["close_returned_child_runs"]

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
                # Legacy deployments can contain NULL even though the ORM
                # model is stricter. This is a dedicated test database only.
                db.exec_driver_sql("ALTER TABLE runs ALTER COLUMN config_json DROP NOT NULL")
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

def scope(session="am",rc=124):
    start=datetime(2026,12,30,1,tzinfo=timezone.utc)
    ns=int(start.timestamp())*10**9
    owner=WrapperOwner(("a" if session=="am" else "b")*64,session,"2026-12-30",123)
    marker=dict(owner_sha=owner.digest,session=owner.session,trade_date=owner.day,
        wrapper_pid=owner.pid,start_realtime_ns=ns,state="STARTED")
    return start,owner,dict(owner=owner,start_ns=ns,end_ns=ns+10**9,child_rc=rc,marker=marker)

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
        insert(ledger,started,json.dumps(d|{"kr_wrapper_owner_sha":"other-account-owner","account_scope":"foreign-fixture"})),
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
    if kind!="sqlite":
        untouched.append(insert(ledger,started,None))
    if kind=="TEXT":
        # Actual frozen old function, not just a standalone SQL comparator.
        before_old=rows(ledger)
        with pytest.raises(sa.exc.ProgrammingError) as error:
            old_finalizer()(engine,**kw)
        assert error.value.orig.sqlstate=="42883"
        assert rows(ledger)==before_old
    before=rows(ledger)
    result=close_returned_child_runs(engine,**kw)
    assert result["updated_count"]==1
    assert result["updated_runs"][0]["run_id"]==exact
    assert result["execution_truth"]=="UNVERIFIED" and result["broker_orders_touched"]==0
    reasons={"CONFIG_FOREIGN_OWNER_SCOPE":4,"CONFIG_OWNER_FIELDS_UNPROVEN":1,"CONFIG_NOT_OBJECT":1}
    if kind!="JSONB":reasons["CONFIG_MALFORMED"]=2
    if kind!="sqlite":reasons["CONFIG_NULL"]=1
    assert result["skipped_reasons"]==reasons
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
            result=close_returned_child_runs(engine,**kw)
            assert result["updated_count"]==0
            assert result["skipped_reasons"]=={"CANDIDATE_CHANGED_BEFORE_LOCK":1}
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

@pytest.mark.parametrize("session",("am","afternoon"))
@pytest.mark.parametrize("rc",(0,124,137))
def test_rc_and_session_identity_preserved_with_zero_target(ledger,session,rc):
    engine,table,kind=ledger;started,owner,kw=scope(session,rc)
    result=close_returned_child_runs(engine,**kw)
    assert result["updated_count"]==0 and result["skipped_reasons"]=={} and result["child_rc"]==rc
    guard="pb1_am_session_guard" if session=="am" else "pb1_pm_session_guard"
    other="pb1_pm_session_guard" if session=="am" else "pb1_am_session_guard"
    exact=insert(ledger,started,json.dumps(owner.fields()),strategy=guard,status="SESSION_GUARD_STARTED")
    foreign=insert(ledger,started,json.dumps(owner.fields()),strategy=other,status="SESSION_GUARD_STARTED")
    result=close_returned_child_runs(engine,**kw)
    assert result["updated_count"]==1 and result["session"]==session and result["child_rc"]==rc
    assert result["updated_runs"][0]["run_id"]==exact
    expected="SESSION_CHILD_RETURNED_OPEN_RUN" if rc==0 else "SESSION_CHILD_EXIT_UNVERIFIED"
    row=rows(ledger)
    assert row[exact][0]==expected and row[exact][2]==f"WRAPPER_CHILD_RC_{rc}_RUN_NOT_TERMINAL"
    assert row[foreign]==("SESSION_GUARD_STARTED",None,None)
    assert close_returned_child_runs(engine,**kw)["updated_count"]==0
    assert_order_untouched(ledger)

def test_update_rowcount_mismatch_rolls_back_prior_exact_row(ledger):
    engine,table,kind=ledger;started,owner,kw=scope()
    ids=[insert(ledger,started,json.dumps(owner.fields())) for _ in range(2)]
    updates=0
    def miss_second(conn,cursor,statement,params,context,many):
        nonlocal updates
        if statement.lstrip().upper().startswith("UPDATE RUNS"):
            updates+=1
            if updates==2:return statement+" AND 1=0",params
        return statement,params
    sa.event.listen(engine,"before_cursor_execute",miss_second,retval=True)
    try:
        with pytest.raises(RuntimeError,match="KR_CHILD_RETURN_CANDIDATE_CHANGED_AFTER_LOCK"):
            close_returned_child_runs(engine,**kw)
    finally:
        sa.event.remove(engine,"before_cursor_execute",miss_second)
    assert updates==2
    assert all(rows(ledger)[i]==("STARTED",None,None) for i in ids)
    assert_order_untouched(ledger)
