"""Exact source regression; actual SQLite rows, no external DB/KIS traffic.

The small adapter translates only PostgreSQL ANY array bind syntax; all
selection, ambiguity and fallback logic is from production source. Simulated
per-roundtrip delay is measured with a real monotonic stopwatch.
"""
import ast
import contextlib
import copy
from contextvars import ContextVar
from decimal import Decimal, InvalidOperation
import hashlib
import json
import logging
import os
from pathlib import Path
import re
import sqlite3
import statistics
import sys
import time
from types import ModuleType
from typing import Any
import unittest
from unittest.mock import patch

ROOT=Path(__file__).resolve().parents[2]
TD="2026-12-29"
ACCOUNT="fixture-account"
HASH=hashlib.sha256(ACCOUNT.encode()).hexdigest()
SCOPE={"env":"practice","market":"US","account_id":HASH,"trading_epoch_id":"epoch-a"}


def exact_functions(path, names, ns):
    tree=ast.parse(path.read_text())
    nodes=[n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name in names
           or isinstance(n,ast.Assign) and any(isinstance(t,ast.Name) and t.id in names
                                                for t in n.targets)]
    exec(compile(ast.Module(body=nodes,type_ignores=[]),str(path),"exec"),ns)


def fill(i, *, side="BUY", qty=3, key=True):
    return {"symbol":f"FIX{i}", "side":side,"exchange":"NASD",
            "order_no":str(100000+i),"order_no_raw":str(100000+i),
            "client_order_key":f"key{i}" if key else None,
            "fill_evidence_type":"KIS_ORDER_CUMULATIVE_ACTUAL",
            "requested_qty":qty,"cumulative_filled_qty":qty,"qty":qty,
            "remaining_qty":0,"avg_price_usd":12.5,
            "order_timestamp_utc":"2026-12-29T15:00:00+00:00",
            "meta":{"source_endpoint":"KIS_INQUIRE_CCNL","is_synthetic":False}}


class MappingResult:
    def __init__(self,rows):self.rows=rows
    def mappings(self):return self
    def all(self):return self.rows


class DB:
    def __init__(self):
        self.db=sqlite3.connect(":memory:")
        self.db.row_factory=sqlite3.Row
        self.db.execute("""CREATE TABLE us_orders(
            trade_date TEXT, client_order_key TEXT, symbol TEXT, exchange TEXT,
            side TEXT, qty_requested INTEGER, qty_filled INTEGER, avg_price_usd NUMERIC,
            order_no TEXT, status TEXT, trading_epoch_id TEXT, meta TEXT, env TEXT, account_id TEXT,
            updated_at TEXT, created_at TEXT)""")
        self.db.execute("CREATE TABLE epoch (value TEXT)")
        self.db.execute("INSERT INTO epoch VALUES ('epoch-a')")
        self.delay=0.0;self.reads=0;self.fail_projection=False
    def insert(self,i, *, side="BUY", qty=3, symbol=None, order_no=None,
               key=None, status="FILLED", epoch="epoch-a", env="practice", meta=None):
        self.db.execute("INSERT INTO us_orders VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                        (TD,key or f"key{i}",symbol or f"FIX{i}","NASD",side,qty,qty,12.5,
                         order_no or str(100000+i),status,epoch,json.dumps(meta or {}),env,HASH,"",""))
    @contextlib.contextmanager
    def begin(self):
        yield self
    def execute(self, query, params=None):
        self.reads+=1
        if self.delay:time.sleep(self.delay)
        q=str(query);p=dict(params or {})
        if self.fail_projection and "ANY(:symbols)" in q:
            raise RuntimeError("isolated projection read error")
        # Translate only ANY array binding to sqlite named binds.
        for name in ("symbols","order_nos","client_keys"):
            marker="ANY(:"+name+")"
            if marker in q:
                vals=p.pop(name)
                binds=[]
                for i,val in enumerate(vals):
                    k=f"{name}_{i}";p[k]=val;binds.append(":"+k)
                q=re.sub(r"=\s*"+re.escape(marker)," IN ("+(",".join(binds) or "NULL")+")",q)
        return MappingResult([dict(r) for r in self.db.execute(q,p).fetchall()])
    def epoch(self, conn, **kwargs):
        return conn.execute("SELECT value FROM epoch").all()[0]["value"]


class Fixture:
    def __init__(self,root=ROOT):
        self.db=DB();self.writes=[];self.risk={}
        self.repo=ModuleType("trader.us.db.repos")
        self.repo.__dict__.update({
            "Any":Any,"ContextVar":ContextVar,"contextmanager":contextlib.contextmanager,
            "deepcopy":copy.deepcopy,"Decimal":Decimal,"InvalidOperation":InvalidOperation,
            "hashlib":hashlib,"json":json,"logger":logging.getLogger("stage4_fixture"),
            "text":str,"_get_engine_or_none":lambda:self.db,
            "_active_us_epoch":self.db.epoch,
        })
        exact_functions(root/"trader/us/utils/order_no.py",{"canonical_order_no","normalize_us_order_no"},self.repo.__dict__)
        exact_functions(root/"trader/us/db/repos.py",{
            "load_us_order_for_fill","_parse_json_meta","_STAGE4_FILL_ORDER_PROJECTION",
            "_stage4_fill_lookup_key","_stage4_exact_terminal_fill_candidate",
            "_stage4_project_current_fill_orders","stage4_current_fill_order_projection"
        },self.repo.__dict__)
        self.repo.mark_us_position_exit_stage=lambda *a, **kw: self.writes.append(("trend",a,kw))
        self.repo.load_us_position_risk_state=lambda symbol,td:self.risk.get(symbol,{})
        def save(symbol,td,*,lifecycle,execution):
            self.writes.append(("soft",symbol,copy.deepcopy(execution)));return True
        self.repo.save_us_soft_stop_execution=save
        self.runner={"Any":Any,"logger":logging.getLogger("stage4_fixture")}
        exact_functions(root/"trader/us/runner/trade_tick_runner.py",
                        {"_mark_trend_stages_from_records","_mark_soft_stop_stages_from_records"},self.runner)
        self.account=ModuleType("trader.account_state")
        self.account.get_account_key=lambda **k:ACCOUNT
        self.account.resolve_env_name=lambda:"practice"
    @contextlib.contextmanager
    def imports(self):
        with patch.dict(sys.modules,{"trader.account_state":self.account,
                                     "trader.us.db.repos":self.repo}):
            yield
    def run(self,records,*,fast,scope=SCOPE):
        self.writes=[];self.db.reads=0
        with self.imports():
            start=time.perf_counter()
            ctx=(self.repo.stage4_current_fill_order_projection(records,trade_date=TD,scope=scope)
                 if fast else contextlib.nullcontext())
            with ctx:
                self.runner["_mark_trend_stages_from_records"](records,trade_date=TD,status="FILLED")
                self.runner["_mark_soft_stop_stages_from_records"](records,trade_date=TD,status="FILLED")
            elapsed=time.perf_counter()-start
        return self.db.reads,copy.deepcopy(self.writes),elapsed
    def lookup(self,rec):
        return self.repo.load_us_order_for_fill(order_no=rec["order_no"],
            client_order_key=rec.get("client_order_key"),symbol=rec["symbol"],trade_date=TD)
    def seed(self,n):
        records=[]
        for i in range(n):
            side="SELL" if i<2 else "BUY"
            meta=({"trend_stage":"trend_trim","position_lifecycle_id":"life"} if i==0 else
                  {"exit_type":"SOFT_STOP","position_lifecycle_id":"life","strategy_owner":"US_STANDARD"}
                  if i==1 else {})
            meta["broker_account_hash"]=HASH
            self.db.insert(i,side=side,meta=meta)
            self.risk[f"FIX{i}"]={"state":{"lifecycle":{"is_open":True,
                "strategy_owner":"US_STANDARD","lifecycle_id":"life",
                "env":"practice","trading_epoch_id":"epoch-a","account_id":ACCOUNT,
                "opened_at":"2026-12-29T14:30:00+00:00"}}}
            records.append(fill(i,side=side,key=i%2==0))
        return records


class ProjectionTests(unittest.TestCase):
    def test_full_stage_path_same_output_and_roundtrips(self):
        for n in (5,10,15):
            f=Fixture();rows=f.seed(n)
            old=f.run(rows,fast=False);new=f.run(rows,fast=True)
            self.assertEqual(old[1],new[1]);self.assertEqual(len(new[1]),2)
            self.assertEqual(old[0],n*4)
            self.assertEqual(new[0],2)
            # Scope cleared immediately; later ACK or new broker observation
            # must query again rather than using saved stage metadata.
            f.db.reads=0
            with f.imports():self.assertTrue(f.lookup(rows[0]))
            self.assertEqual(f.db.reads,2)

    def test_partial_cancel_alias_conflict_and_wrong_metadata_fallback(self):
        f=Fixture();rows=f.seed(6)
        # Remaining quantity/negative or contradictory proof, native alias,
        # and colliding exact OR matches stay on old lookup path.
        rows[0]["remaining_qty"]=1
        rows[1]["status"]="CANCELLED"
        rows[2]["order_no"]="0"+rows[2]["order_no"]
        rows[2]["order_no_raw"]=rows[2]["order_no"]
        f.db.insert(33,symbol="FIX3",order_no=rows[3]["order_no"],key="different")
        f.db.execute("UPDATE us_orders SET meta=:meta WHERE symbol='FIX4'",{"meta":json.dumps({"broker_account_hash":"wrong"})})
        with f.imports():
            with f.repo.stage4_current_fill_order_projection(rows,trade_date=TD,scope=SCOPE):
                proj=f.repo._STAGE4_FILL_ORDER_PROJECTION.get()
                self.assertEqual({k[1] for k in proj},{"FIX5"})
                self.assertEqual(f.lookup(rows[3]),{})
        self.assertEqual(f.run(rows,fast=False)[1],f.run(rows,fast=True)[1])

    def test_wrong_epoch_env_account_and_projection_query_failure(self):
        f=Fixture();rows=f.seed(5)
        for scope in (SCOPE|{"account_id":"wrong"},SCOPE|{"trading_epoch_id":"wrong"},
                      SCOPE|{"env":"real"}):
            with f.imports():
                with f.repo.stage4_current_fill_order_projection(rows,trade_date=TD,scope=scope):
                    self.assertEqual(f.repo._STAGE4_FILL_ORDER_PROJECTION.get(),{})
        old=f.run(rows,fast=False);f.db.fail_projection=True
        self.assertEqual(f.run(rows,fast=True)[1],old[1])

    def test_same_order_conflicting_observation_and_restart(self):
        f=Fixture();rows=f.seed(5)
        late=copy.deepcopy(rows[0]);late["client_order_key"]=None;late["remaining_qty"]=2
        with f.imports():
            with f.repo.stage4_current_fill_order_projection(rows+[late],trade_date=TD,scope=SCOPE):
                self.assertFalse(any(k[1]=="FIX0" for k in f.repo._STAGE4_FILL_ORDER_PROJECTION.get()))
            with f.repo.stage4_current_fill_order_projection(rows,trade_date=TD,scope=SCOPE):
                orig=f.lookup(rows[0]);orig["meta"]="mutated"
                self.assertNotEqual(f.lookup(rows[0])["meta"],"mutated")
            f.db.execute("UPDATE us_orders SET status='PARTIALLY_FILLED' WHERE symbol='FIX0'")
            with f.repo.stage4_current_fill_order_projection(rows,trade_date=TD,scope=SCOPE):
                self.assertEqual(f.lookup(rows[0])["status"],"PARTIALLY_FILLED")

    def test_stage4_only_integration_scope(self):
        source=(ROOT/"trader/us/execution/authoritative_reconcile_worker.py").read_text()
        tree=ast.parse(source)
        func=next(n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name=="run_reconcile_once")
        scopes=[n for n in ast.walk(func) if isinstance(n,ast.With) and any(
            isinstance(i.context_expr,ast.Call) and getattr(i.context_expr.func,"id",None)
            =="stage4_current_fill_order_projection" for i in n.items)]
        self.assertEqual(len(scopes),1)
        calls=[getattr(n.func,"id",None) for n in ast.walk(scopes[0]) if isinstance(n,ast.Call)]
        self.assertIn("_mark_trend_stages_from_records",calls)
        self.assertIn("_mark_soft_stop_stages_from_records",calls)
        self.assertNotIn("replay_order_journal",calls)
        self.assertNotIn("reconcile_ack_orders_with_balance",calls)


@unittest.skipUnless(os.getenv("PBCORE_TEST_POSTGRES_URL"), "isolated PostgreSQL not configured")
class NativePostgresTests(unittest.TestCase):
    def test_exact_native_pg_projection_and_legacy_lookup(self):
        import sqlalchemy as sa
        from urllib.parse import urlparse
        from trader.us.db import repos
        url=os.environ["PBCORE_TEST_POSTGRES_URL"]
        parsed=urlparse(url)
        self.assertIn(parsed.hostname, {"localhost", "127.0.0.1", "::1"})
        db=sa.create_engine(url)
        # One session-local temporary table; no migrations, external schema,
        # production state, or KIS credentials involved.
        with db.connect() as conn:
            tx=conn.begin()
            try:
                conn.exec_driver_sql("""CREATE TEMP TABLE us_orders(
                    trade_date date, client_order_key text, symbol text, exchange text,
                    side text, qty_requested integer, qty_filled integer, avg_price_usd numeric,
                    order_no text, status text, trading_epoch_id text, meta jsonb, env text, account_id text,
                    updated_at timestamp, created_at timestamp) ON COMMIT DROP""")
                records=[fill(i,key=False) for i in range(5)]
                for i,r in enumerate(records):
                    conn.execute(sa.text("""
                        INSERT INTO us_orders VALUES
                        (CAST(:td AS date),:key,:sym,'NASD','BUY',3,3,12.5,:on,'FILLED',
                         'epoch-a',CAST(:meta AS jsonb),'practice',:account,now(),now()),
                        (CAST(:td AS date),:key,:sym,'NASD','BUY',3,3,12.5,:on,'FILLED',
                         'foreign',CAST(:meta AS jsonb),'practice',:account,now(),now())
                    """),{"td":TD,"key":f"key{i}","sym":r["symbol"],"on":r["order_no"],
                          "account":HASH,"meta":json.dumps({"broker_account_hash":HASH})})
                @contextlib.contextmanager
                def begin():
                    yield conn
                e=type("TestConnection",(),{"begin":staticmethod(begin)})()
                account=ModuleType("trader.account_state")
                account.get_account_key=lambda **k:ACCOUNT
                account.resolve_env_name=lambda:"practice"
                def lookup(r):
                    return repos.load_us_order_for_fill(order_no=r["order_no"],client_order_key=None,
                                                        symbol=r["symbol"],trade_date=TD)
                with patch.dict(sys.modules,{"trader.account_state":account}), patch.object(
                    repos,"_get_engine_or_none",lambda:e
                ),patch.object(repos,"_active_us_epoch",lambda *a,**k:"epoch-a"):
                    old=[lookup(r) for r in records]
                    self.assertTrue(all(r["trading_epoch_id"]=="epoch-a" for r in old))
                    with repos.stage4_current_fill_order_projection(records,trade_date=TD,scope=SCOPE):
                        self.assertEqual(len(repos._STAGE4_FILL_ORDER_PROJECTION.get()),5)
                        self.assertEqual([lookup(r) for r in records],old)
                self.assertEqual(conn.execute(sa.text("SELECT count(*) FROM us_orders")).scalar_one(),10)
            finally:
                tx.rollback()
        db.dispose()


def benchmark():
    """Five repeated timing pairs after one same-input warmup."""
    for n in (5,10,15):
        fixture=Fixture();records=fixture.seed(n);fixture.db.delay=0.01
        fixture.run(records,fast=False);fixture.run(records,fast=True)
        a=[];b=[]
        for i in range(5):
            if i%2:
                new=fixture.run(records,fast=True);old=fixture.run(records,fast=False)
            else:
                old=fixture.run(records,fast=False);new=fixture.run(records,fast=True)
            assert old[1]==new[1]
            a.append(old[2]);b.append(new[2])
        for label,v in (("baseline",a),("projected",b)):
            print(n,label,"n=",len(v),"mean/p50/p95/max ms",
                  *(round(x*1000,3) for x in (statistics.mean(v),statistics.median(v),max(v),max(v))))
        print("roundtrips",old[0],new[0],"stage_writes",len(new[1]))


if __name__=="__main__":
    if "--benchmark" in sys.argv:benchmark()
    else:unittest.main()
