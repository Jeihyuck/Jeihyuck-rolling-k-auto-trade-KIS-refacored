"""Exact LedgerEventsRepo append path, SQLAlchemy SQLite transport fixture.
PostgreSQL conditional INSERT is deliberately compiled/exercised separately;
no broker, production DB or credentials involved.
"""
from __future__ import annotations

import ast
import copy
from datetime import datetime, timezone
import logging
import os
from pathlib import Path
import time
from types import SimpleNamespace
import uuid
from unittest.mock import patch

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import (OperationalError, ProgrammingError, DBAPIError,
    TimeoutError as SATimeoutError, StatementError, IntegrityError)

SOURCE = Path(__file__).resolve().parents[2] / "trader/db/repos.py"


def load_repo(schema):
    t = ast.parse(SOURCE.read_text())
    nodes = [n for n in t.body if isinstance(n,(ast.FunctionDef,ast.ClassDef))
             and n.name in {"ensure_run","LedgerEventsRepo"}]
    ns = {"sa":sa,"select":sa.select,"func":sa.func,"datetime":datetime,
          "pg_insert":pg_insert,"os":os,"time":time,"logger":logging.getLogger("fixture"),
          "schema_for_engine":lambda e:schema,"_coerce_uuid":lambda v,**kw:v or str(uuid.uuid4()),
          "uuid_value_for_url":lambda u,v:v,"json_sanitize":copy.deepcopy,
          "OperationalError":OperationalError,"ProgrammingError":ProgrammingError,"DBAPIError":DBAPIError,
          "SATimeoutError":SATimeoutError,"StatementError":StatementError,"IntegrityError":IntegrityError,
          "dispose_engine_safely":lambda *a,**k:None,"_is_in_failed_transaction_error":lambda e:False}
    mod=ast.Module(body=[ast.ImportFrom(module="__future__",names=[ast.alias(name="annotations")],level=0),*nodes],type_ignores=[])
    exec(compile(ast.fix_missing_locations(mod),str(SOURCE),"exec"),ns)
    return ns["LedgerEventsRepo"]


class Facade:
    """Production dialect guard, but isolated real underlying SQLite SQL."""
    def __init__(self,e):self.e=e;self.dialect=SimpleNamespace(name="postgresql");self.url=e.url
    def begin(self):return self.e.begin()


def fixture(postgres_url=None):
    if postgres_url:
        eng=sa.create_engine(postgres_url)
        schema_name="ledger_ci_"+uuid.uuid4().hex[:12]
        with eng.begin() as c:c.execute(sa.schema.CreateSchema(schema_name))
        md=sa.MetaData(schema=schema_name)
    else:
        eng=sa.create_engine("sqlite://")
        md=sa.MetaData()
    payload_type=postgresql.JSONB if postgres_url else sa.JSON
    runs=sa.Table("runs",md,sa.Column("run_id",sa.String,primary_key=True),
        sa.Column("env",sa.String),sa.Column("strategy",sa.String),sa.Column("status",sa.String),
        sa.Column("run_window",sa.String),sa.Column("phase",sa.String),sa.Column("event_name",sa.String),
        sa.Column("dry_run",sa.Boolean),sa.Column("config_json",sa.JSON),sa.Column("started_at",sa.DateTime))
    ledger=sa.Table("ledger_events",md,sa.Column("ledger_event_id",sa.String,primary_key=True),
        sa.Column("env",sa.String),sa.Column("run_id",sa.String,sa.ForeignKey("runs.run_id")),
        sa.Column("event_type",sa.String),sa.Column("ts",sa.DateTime),
        sa.Column("code",sa.String),sa.Column("market",sa.String),sa.Column("sid",sa.Integer),
        sa.Column("mode",sa.Integer),sa.Column("side",sa.String),sa.Column("qty",sa.Integer),
        sa.Column("price",sa.Float),sa.Column("kis_odno",sa.String),sa.Column("client_order_key",sa.String),
        sa.Column("ok",sa.Boolean),sa.Column("reasons",sa.JSON),sa.Column("stage",sa.String),
        sa.Column("payload_json",payload_type))
    md.create_all(eng)
    schema=SimpleNamespace(runs=runs,ledger_events=ledger,uses_native_uuid=False)
    repo=load_repo(schema)(eng if postgres_url else Facade(eng))
    return eng,schema,repo


def args(rid,**kw):
    return dict(env="practice",run_id=rid,strategy="pb1_pullback_close",
        event_type="ORDER_SKIP",ts=datetime(2026,12,28,0,0,tzinfo=timezone.utc),
        code="000000",market="KOSPI",sid=1,mode=1,side="BUY",qty=5,price=100,
        client_order_key="fixture",ok=False,reasons=["existing_holding"],stage="entry",
        payload_json={"features":{"x":1}})|kw


def run_batch(flag,postgres_url=None):
    eng,sch,repo=fixture(postgres_url);rid=str(uuid.uuid4())
    with eng.begin() as c:c.execute(sch.runs.insert().values(run_id=rid,env="practice",strategy="pb1_pullback_close",status="STARTED"))
    sql=[];begins=[]
    sa.event.listen(eng,"before_cursor_execute",lambda c,cu,st,p,ctx,m:sql.append(st))
    sa.event.listen(eng,"begin",lambda c:begins.append(1))
    with patch.dict(os.environ,{"KR_PB1_ORDER_SKIP_LEDGER_FASTPATH":flag}):
        ids=[repo.append_event(**args(rid,client_order_key=f"fixture-{i}")) for i in range(30)]
    assert all(ids) and len(set(ids))==30
    before=(len(sql),len(begins))
    with eng.connect() as c:
        events=[dict(x) for x in c.execute(sa.select(sch.ledger_events).order_by(sch.ledger_events.c.client_order_key)).mappings()]
        parent=c.execute(sa.select(sch.runs)).mappings().one()
    assert parent["status"]=="STARTED"
    for row in events:row.pop("ledger_event_id");row.pop("run_id")
    if postgres_url:
        with eng.begin() as c:c.execute(sa.schema.DropSchema(sch.runs.schema,cascade=True))
    eng.dispose()
    return before,events


def test_existing_scoped_parent_one_statement_and_one_transaction_per_event():
    baseline,old=run_batch("0")
    updated,new=run_batch("1")
    assert baseline==(90,60)
    assert updated==(30,30)
    assert old==new


def test_missing_or_mismatched_parent_uses_old_path_and_keeps_event():
    for status in ("missing","mismatched"):
        eng,sch,repo=fixture();rid=str(uuid.uuid4())
        if status=="mismatched":
            with eng.begin() as c:c.execute(sch.runs.insert().values(run_id=rid,env="different",strategy="other",status="STARTED"))
        with patch.dict(os.environ,{"KR_PB1_ORDER_SKIP_LEDGER_FASTPATH":"1"}):
            assert repo.append_event(**args(rid))
        with eng.connect() as c:
            assert c.execute(sa.select(sa.func.count()).select_from(sch.ledger_events)).scalar_one()==1
            parent=c.execute(sa.select(sch.runs)).mappings().one()
            assert parent["env"]==("different" if status=="mismatched" else "unknown")
        eng.dispose()


def test_other_event_and_scope_still_use_legacy_parent_checks():
    for change in ({"env":"real"},{"strategy":"other"},{"event_type":"ORDER_INTENT"},{"side":"SELL"},{"ok":True}):
        eng,sch,repo=fixture();rid=str(uuid.uuid4())
        with eng.begin() as c:c.execute(sch.runs.insert().values(run_id=rid,env="practice",strategy="pb1_pullback_close"))
        sql=[]
        sa.event.listen(eng,"before_cursor_execute",lambda c,cu,st,p,ctx,m:sql.append(st))
        with patch.dict(os.environ,{"KR_PB1_ORDER_SKIP_LEDGER_FASTPATH":"1"}):
            assert repo.append_event(**args(rid,**change))
        assert len(sql)==3
        eng.dispose()


def test_atomic_parent_insert_postgres_sql_and_no_plaintext_values():
    eng,sch,repo=fixture();rid=str(uuid.uuid4())
    payload={k:v for k,v in args(rid).items() if k!="strategy"}
    payload["ledger_event_id"]=str(uuid.uuid4())
    stmt=repo._existing_scoped_run_event_insert(payload,"pb1_pullback_close")
    compiled=str(stmt.compile(dialect=postgresql.dialect()))
    assert "INSERT INTO ledger_events" in compiled and "SELECT" in compiled and "EXISTS" in compiled and "RETURNING" in compiled
    assert "runs.env" in compiled and "runs.strategy" in compiled and "runs.run_id" in compiled
    assert rid not in compiled and "existing_holding" not in compiled
    eng.dispose()


def test_transient_statement_failure_retries_same_event_once():
    eng,sch,repo=fixture();rid=str(uuid.uuid4())
    with eng.begin() as c:c.execute(sch.runs.insert().values(run_id=rid,env="practice",strategy="pb1_pullback_close"))
    attempts=[]
    def fail_once(conn,cursor,statement,params,ctx,many):
        if "INSERT INTO ledger_events" in statement and "EXISTS" in statement:
            attempts.append(statement)
            if len(attempts)==1:
                raise OperationalError(statement,params,RuntimeError("fixture transient failure"))
    sa.event.listen(eng,"before_cursor_execute",fail_once)
    with patch.dict(os.environ,{"KR_PB1_ORDER_SKIP_LEDGER_FASTPATH":"1","DB_WRITE_BACKOFF_SEC":"0"}):
        assert repo.append_event(**args(rid))
    assert len(attempts)==2
    with eng.connect() as c:
        assert c.execute(sa.select(sa.func.count()).select_from(sch.ledger_events)).scalar_one()==1
    eng.dispose()


# The general no-skip KR suites have a different database service. The
# dedicated workflow selects this exact test node explicitly, so a missing
# service selector is a failure there rather than a silently skipped test.
PG_TEST_URL="postgresql+psycopg2://postgres:postgres@localhost:5432/kr_ledger_ci"
if (os.environ.get("KR_LEDGER_TEST_POSTGRES_URL")==PG_TEST_URL
        and os.environ.get("GITHUB_ACTIONS")=="true"):
    def test_postgres_isolated_service_exact_rows_and_statement_counts():
        before,old=run_batch("0",PG_TEST_URL)
        after,new=run_batch("1",PG_TEST_URL)
        assert before==(90,60) and after==(30,30)
        assert old==new
