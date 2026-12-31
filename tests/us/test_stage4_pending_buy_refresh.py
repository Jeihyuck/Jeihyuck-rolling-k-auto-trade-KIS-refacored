"""Same-input scheduled balance skip, exact production original-BUY proof.

Native evidence is supplied only as a fixture. SQL uses session-local SQLite
equivalent tables; no actual KIS or production DB. The runner branch and proof
functions are the exact source, with only provider/connection I/O substituted.
"""
import ast
import contextlib
import copy
import hashlib
import json
import logging
import os
from pathlib import Path
import sqlite3
import statistics
import sys
import time
from types import ModuleType, SimpleNamespace
from typing import Any
import unittest
from unittest.mock import patch

ROOT=Path(__file__).resolve().parents[2]
TD="2026-12-29"
ACCOUNT="fixture-raw-practice-account"
ACCOUNT_HASH=hashlib.sha256(ACCOUNT.encode()).hexdigest()
EPOCH="fixture-epoch"
LIFE="fixture-life"
PORTFOLIO="fixture-portfolio"


def pending_position(symbol="PANW"):
    return {"symbol":symbol,"qty":3,"as_of":TD,"trading_epoch_id":EPOCH,
            "meta":{"lineage_identity_status":"ORIGINAL_BUY_SCOPE_UNVERIFIED",
                    "entry_policy_source":"confirmed_buy_order",
                    "balance_source":"kis_balance_authoritative"}}


class Result:
    def __init__(self,rows):self.rows=rows
    def mappings(self):return self
    def all(self):return self.rows


class UnexpectedEarlyReturn(BaseException):
    """Test-only escaped early result must bypass runtime except Exception."""


def compile_runner_branch(root):
    tree=ast.parse((root/"trader/us/runner/trade_tick_runner.py").read_text())
    fn=next(n for n in ast.walk(tree) if isinstance(n,ast.FunctionDef) and any(
        isinstance(c,ast.Assign) and any(isinstance(t,ast.Name) and t.id=="should_reconcile_balance"
                                        for t in c.targets) for c in n.body))
    idx=next(i for i,c in enumerate(fn.body) if isinstance(c,ast.Assign) and any(
        isinstance(t,ast.Name) and t.id=="should_reconcile_balance" for t in c.targets))
    end=next(i for i in range(idx,len(fn.body)) if isinstance(fn.body[i],ast.Try))
    # The real bounded native acquisition can return a typed no-submit
    # failure from the function. This older unguarded pending-BUY fixture
    # executes the original branch as a module, not a function; retain all
    # branch predicates but make any unexpected early return fail the test.
    class RejectUnexpectedReturn(ast.NodeTransformer):
        def visit_Return(self,node):
            return ast.copy_location(ast.Raise(
                exc=ast.Call(func=ast.Name(id="UnexpectedEarlyReturn",ctx=ast.Load()),
                    args=[ast.Constant("unexpected early return in original pending-BUY path"),
                          node.value or ast.Constant(None)],keywords=[]),cause=None),node)
    module=RejectUnexpectedReturn().visit(ast.Module(body=fn.body[idx:end+1],type_ignores=[]))
    return compile(ast.fix_missing_locations(module),"exact_runner_reconcile","exec")


class DB:
    def __init__(self):
        self.db=sqlite3.connect(":memory:")
        self.db.row_factory=sqlite3.Row
        self.reads=0;self.connects=0;self.delay=0;self.fail=False
        self.db.executescript("""
          CREATE TABLE trading_epochs(trading_epoch_id TEXT, env TEXT, status TEXT, account_id TEXT);
          CREATE TABLE us_orders(trade_date TEXT, symbol TEXT, side TEXT, trading_epoch_id TEXT,
            account_id TEXT, portfolio_epoch_id TEXT, position_cycle_id TEXT, order_no TEXT,
            client_order_key TEXT, qty_requested INTEGER, qty_filled INTEGER, status TEXT,
            dry_run BOOLEAN, meta TEXT);
          CREATE TABLE us_order_intents(trade_date TEXT, symbol TEXT, client_order_key TEXT,
            trading_epoch_id TEXT, account_id TEXT, portfolio_epoch_id TEXT, position_cycle_id TEXT,
            qty INTEGER, meta TEXT);
          CREATE TABLE us_fills(trade_date TEXT, symbol TEXT, side TEXT, order_no TEXT,
            client_order_key TEXT, trading_epoch_id TEXT, account_id TEXT, portfolio_epoch_id TEXT,
            position_cycle_id TEXT, qty INTEGER, filled_at TEXT, meta TEXT);
        """)
        self.db.execute("INSERT INTO trading_epochs VALUES (?, 'practice','ACTIVE',?)",(EPOCH,ACCOUNT))
    @contextlib.contextmanager
    def connect(self):
        self.connects+=1
        yield self
    def active_epoch(self,conn,**kw):
        return self.execute("SELECT trading_epoch_id FROM trading_epochs WHERE account_id=:account",
                            {"account":ACCOUNT}).all()[0]["trading_epoch_id"]
    def execute(self,q,params=None):
        self.reads+=1
        if self.delay:time.sleep(self.delay)
        if self.fail:raise RuntimeError("isolated DB outage")
        records=[]
        for r in self.db.execute(str(q),params or {}).fetchall():
            row=dict(r)
            for k in ("order_meta","intent_meta","fill_meta"):
                if k in row:row[k]=json.loads(row[k])
            records.append(row)
        return Result(records)


class Fixture:
    def __init__(self,root=ROOT):
        self.root=root;self.db=DB();self.rows=[pending_position()]
        self.calls=0;self.current_qty=3;self.fail_balance=False
        self.recon_delay=0;self.ready_event=False
        self.lineage=ModuleType("trader.us.original_buy_lineage")
        exec(compile((root/"trader/us/original_buy_lineage.py").read_text(),"exact_lineage","exec"),
             self.lineage.__dict__)
        self.contract=ModuleType("trader.us.entry_exit_contract")
        exec(compile((root/"trader/us/entry_exit_contract.py").read_text(),"exact_contract","exec"),
             self.contract.__dict__)
        self.repo=ModuleType("trader.us.db.repos")
        self.repo._active_us_epoch=self.db.active_epoch
        self.repo._get_engine_or_none=lambda:self.db
        self.repo.load_positions=lambda *a,**k:copy.deepcopy(self.rows)
        self.account=ModuleType("trader.account_state")
        self.account.resolve_env_name=lambda:"practice"
        self.owner=ModuleType("trader.us.strategy_ownership")
        self.owner.STANDARD_OWNER="US_STANDARD"
        self.owner.owner_for_symbol=lambda s:"TQQQ_INFINITE" if s=="TQQQ" else "US_STANDARD"
        self.sqlalchemy=ModuleType("sqlalchemy");self.sqlalchemy.text=str
        self.reconcile=ModuleType("trader.us.execution.reconcile")
        self.reconcile.reconcile_positions=self.fresh_reconcile
        self.branch=compile_runner_branch(root)

        payload={"version":"us_entry_exit_contract_v2","strategy_owner":"US_STANDARD",
                 "management":{"book":"SWING_BOOK","horizon":"SWING_CARRY","exit_policy":"US_SWING_DEFAULT"},
                 "entry_provenance":{"fixture":"native-order"}}
        payload["sha256"]=self.contract._sha(payload)
        self.order_meta={"strategy_owner":"US_STANDARD","broker_account_hash":ACCOUNT_HASH,
                         "position_lifecycle_id":LIFE,"position_cycle_id":LIFE,
                         "portfolio_epoch_id":PORTFOLIO,"entry_exit_contract":payload,
                         "entry_exit_contract_sha256":payload["sha256"],"pre_order_holding_qty":0}
        self.db.db.execute("INSERT INTO us_orders VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (TD,"PANW","BUY",EPOCH,ACCOUNT_HASH,PORTFOLIO,LIFE,"123","key",3,0,"ACK",False,
             json.dumps(self.order_meta)))
        self.db.db.execute("INSERT INTO us_order_intents VALUES (?,?,?,?,?,?,?,?,?)",
            (TD,"PANW","key",EPOCH,ACCOUNT_HASH,PORTFOLIO,LIFE,3,json.dumps(self.order_meta)))

    @contextlib.contextmanager
    def imports(self):
        modules={m.__name__:m for m in (
            self.lineage,self.contract,self.repo,self.account,self.owner,self.sqlalchemy,self.reconcile)}
        with patch.dict(sys.modules,modules),patch.dict(os.environ,{"WSL_RUN_MARKET":"US",
                                                                  "US_RECONCILE_WORKER_MODE":"WORKER"}):
            yield

    def commit(self,*,qty=3,requested=3,status="FILLED",bad_scope=False):
        # This is isolated SQL fixture commit, not a broker order or
        # production DB mutation. Mirrors original native cumulative proof.
        meta={**self.order_meta,"fill_evidence_type":"KIS_ORDER_CUMULATIVE_ACTUAL",
              "is_synthetic":False,"cumulative_filled_qty":qty,
              "broker_execution_time_status":"UNKNOWN_KIS_ORDER_CUMULATIVE",
              "broker_observed_at":"2026-12-29T18:42:51+00:00"}
        if bad_scope:meta["broker_account_hash"]="wrong"
        self.db.db.execute("UPDATE us_orders SET qty_requested=?,qty_filled=?,status=?",
                           (requested,qty,status))
        self.db.db.execute("UPDATE us_order_intents SET qty=?",(requested,))
        self.db.db.execute("INSERT INTO us_fills VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
            (TD,"PANW","BUY","123","key",EPOCH,ACCOUNT_HASH,PORTFOLIO,LIFE,qty,None,json.dumps(meta)))
        self.db.db.commit()

    def fresh_reconcile(self,*,provider,trade_date):
        self.calls+=1
        if self.recon_delay:time.sleep(self.recon_delay)
        if self.fail_balance:return {"status":"TEMP_ERROR","preserve_previous_positions":True,
                                    "authoritative_positions":False,"block_new_entry":True,"positions":[]}
        # New authoritative fixture quantity; re-run the actual immutable
        # proof exactly as save_position_snapshot would, not the cached hint.
        fresh={"symbol":"PANW","qty":self.current_qty,"as_of":TD,
               "trading_epoch_id":EPOCH,"meta":{}}
        proof=self.lineage.verified_new_buy_snapshot_identity(
             conn=self.db,trade_date=TD,position=fresh,trading_epoch_id=EPOCH,
        )
        if proof:
            fresh.update(proof);fresh["meta"]=copy.deepcopy(proof)
            self.ready_event=True
            self.rows=[fresh]
        return {"status":"OK","preserve_previous_positions":False,"authoritative_positions":True,
                "block_new_entry":False,"positions":[fresh],"position_count":1}

    def run(self,index,*,env="practice",offline=False,worker="WORKER"):
        ns={"reconcile_only_until_clean":False,"require_protection_coverage":False,"UnexpectedEarlyReturn":UnexpectedEarlyReturn,"session":"afternoon","tick_index":index,
            "balance_reconcile_interval":3,"provider":object(),"trade_date":TD,
            "env":env,"offline":offline,"os":os,"time":time,
            "logger":logging.getLogger("pending_buy_fixture"),"tick_context":SimpleNamespace(metrics={})}
        with self.imports(),patch.dict(os.environ,{"US_RECONCILE_WORKER_MODE":worker}):
            exec(self.branch,ns)
        return ns["should_reconcile_balance"],ns["recon"]


class PendingBuyTests(unittest.TestCase):
    def test_exact_commit_advances_next_skipped_tick(self):
        f=Fixture()
        # PANW: original full native fill had not committed at tick28 start.
        should,result=f.run(28)
        self.assertFalse(should);self.assertEqual(result["status"],"SKIPPED_BALANCE_RECONCILE")
        self.assertEqual(f.calls,0)
        f.commit()
        should,result=f.run(29)
        self.assertTrue(should);self.assertEqual(f.calls,1)
        self.assertTrue(result["authoritative_positions"])
        self.assertEqual(result["positions"][0]["position_lifecycle_id"],LIFE)
        self.assertTrue(f.ready_event)
        # Already linked position, no needed extra balance query on a later
        # scheduled skip. No independent lifecycle writer or order submit.
        f.run(31);self.assertEqual(f.calls,1)

    def test_hint_never_authorizes_stale_qty_or_failed_fresh_balance(self):
        for failure in (True,False):
            f=Fixture();f.commit()
            f.fail_balance=failure
            f.current_qty=2
            should,result=f.run(29)
            self.assertTrue(should);self.assertEqual(f.calls,1)
            self.assertFalse(f.ready_event)
            if failure:self.assertTrue(result["block_new_entry"])
            else:
                self.assertEqual(result["positions"][0]["qty"],2)
                self.assertNotIn("position_lifecycle_id",result["positions"][0])

    def test_bad_scope_no_proof_and_duplicate_rows_remain_fenced(self):
        for mode in ("bad_proof","foreign_epoch","duplicate","foreign_owner","no_pending",
                     "tqqq","db_error","real","offline","nonworker"):
            f=Fixture();f.commit(bad_scope=mode=="bad_proof")
            row=f.rows[0]
            if mode=="foreign_epoch":row["trading_epoch_id"]="other"
            if mode=="duplicate":f.rows.append(copy.deepcopy(row))
            if mode=="foreign_owner":row["strategy_owner"]="TQQQ_INFINITE"
            if mode=="no_pending":row["meta"]["lineage_identity_status"]="VERIFIED_ORIGINAL_KIS_BUY"
            if mode=="tqqq":row["symbol"]="TQQQ"
            if mode=="db_error":f.db.fail=True
            should,result=f.run(29,env="real" if mode=="real" else "practice",
                                offline=mode=="offline",worker="LEGACY" if mode=="nonworker" else "WORKER")
            self.assertFalse(should,mode);self.assertEqual(f.calls,0,mode)
            self.assertEqual(result["status"],"SKIPPED_BALANCE_RECONCILE",mode)
            if mode in ("duplicate","no_pending","tqqq","real","offline","nonworker"):
                self.assertEqual(f.db.connects,0,mode)

    def test_partial_actual_proof_keeps_original_canonical_semantics(self):
        f=Fixture();f.commit(qty=3,requested=5,status="PARTIALLY_FILLED")
        should,result=f.run(29)
        self.assertTrue(should)
        self.assertEqual(result["positions"][0]["position_lifecycle_id"],LIFE)
        self.assertEqual(result["positions"][0]["qty"],3)
        # Missing/inconsistent original cumulative fill still cannot trigger.
        bad=Fixture();bad.commit(qty=2,requested=5,status="PARTIALLY_FILLED")
        self.assertFalse(bad.run(29)[0])

    def test_regular_interval_unchanged_and_hint_only_runs_on_skip(self):
        f=Fixture();f.commit()
        self.assertTrue(f.run(30)[0]);self.assertEqual(f.calls,1)
        self.assertEqual(f.db.connects,0)


@unittest.skipUnless(os.getenv("PBCORE_TEST_POSTGRES_URL"), "isolated PostgreSQL not configured")
class NativePostgresTests(unittest.TestCase):
    def test_exact_pending_original_join_on_native_temp_tables(self):
        import sqlalchemy as sa
        from urllib.parse import urlparse
        from trader.us import original_buy_lineage as lineage
        from trader.us.db import repos
        conf=os.environ["PBCORE_TEST_POSTGRES_URL"]
        self.assertIn(urlparse(conf).hostname,{"localhost","127.0.0.1","::1"})
        e=sa.create_engine(conf)
        f=Fixture()
        # Use the existing exact SQL against PostgreSQL temporary tables in
        # a single disposable transaction, with no permanent table writes.
        with e.connect() as conn:
            tx=conn.begin()
            try:
                conn.exec_driver_sql("""
                    CREATE TEMP TABLE trading_epochs(trading_epoch_id text, env text,
                           status text, account_id text) ON COMMIT DROP;
                    CREATE TEMP TABLE us_orders(trade_date date, symbol text, side text,
                        trading_epoch_id text, account_id text, portfolio_epoch_id text,
                        position_cycle_id text, order_no text, client_order_key text,
                        qty_requested integer, qty_filled integer, status text,
                        dry_run boolean, meta jsonb) ON COMMIT DROP;
                    CREATE TEMP TABLE us_order_intents(trade_date date, symbol text,
                        client_order_key text, trading_epoch_id text, account_id text,
                        portfolio_epoch_id text, position_cycle_id text, qty integer,
                        meta jsonb) ON COMMIT DROP;
                    CREATE TEMP TABLE us_fills(trade_date date, symbol text, side text,
                        order_no text, client_order_key text, trading_epoch_id text,
                        account_id text, portfolio_epoch_id text, position_cycle_id text,
                        qty integer, filled_at timestamptz, meta jsonb) ON COMMIT DROP;
                """)
                conn.execute(sa.text("""
                    INSERT INTO trading_epochs VALUES (:ep,'practice','ACTIVE',:account)
                """),{"ep":EPOCH,"account":ACCOUNT})
                params={"td":TD,"ep":EPOCH,"hash":ACCOUNT_HASH,"portfolio":PORTFOLIO,
                        "life":LIFE,"meta":json.dumps(f.order_meta)}
                conn.execute(sa.text("""
                    INSERT INTO us_orders VALUES
                        (CAST(:td AS date),'PANW','BUY',:ep,:hash,:portfolio,:life,'123',
                         'key',3,0,'ACK',false,CAST(:meta AS jsonb))
                """),params)
                conn.execute(sa.text("""
                    INSERT INTO us_order_intents VALUES
                        (CAST(:td AS date),'PANW','key',:ep,:hash,:portfolio,:life,3,CAST(:meta AS jsonb))
                """),params)
                @contextlib.contextmanager
                def connect():
                    yield conn
                wrapped=type("TestConnection",(),{"connect":staticmethod(connect)})()
                with patch.dict(sys.modules,{"trader.account_state":f.account}),patch.object(
                    repos,"_get_engine_or_none",lambda:wrapped
                ),patch.object(repos,"_active_us_epoch",lambda *a,**k:EPOCH):
                    prev=[pending_position()]
                    self.assertEqual(lineage.stage4_pending_buy_refresh_symbols(
                        positions=prev,trade_date=TD,env="practice"),())
                    conn.execute(sa.text("UPDATE us_orders SET status='FILLED',qty_filled=3"))
                    params["meta"]=json.dumps({**f.order_meta,"fill_evidence_type":"KIS_ORDER_CUMULATIVE_ACTUAL",
                        "is_synthetic":False,"cumulative_filled_qty":3,
                        "broker_execution_time_status":"UNKNOWN_KIS_ORDER_CUMULATIVE",
                        "broker_observed_at":"2026-12-29T18:42:51+00:00"})
                    conn.execute(sa.text("""
                        INSERT INTO us_fills VALUES
                            (CAST(:td AS date),'PANW','BUY','123','key',:ep,:hash,:portfolio,:life,
                             3,NULL,CAST(:meta AS jsonb))
                    """),params)
                    self.assertEqual(lineage.stage4_pending_buy_refresh_symbols(
                        positions=prev,trade_date=TD,env="practice"),("PANW",))
                    self.assertEqual(prev,[pending_position()])
                self.assertEqual(conn.execute(sa.text("SELECT count(*) FROM us_fills")).scalar_one(),1)
            finally:
                tx.rollback()
        e.dispose()


def replay_benchmark():
    """Real elapsed with test-only intertick gap/provider delay; not live KIS."""
    base=ROOT.parent/"base"
    for delay in (0.0,0.01):
        base_t=[];new_t=[]
        for i in range(6):
            pair=[]
            for root in (base,ROOT):
                f=Fixture(root);f.db.delay=delay;f.recon_delay=.02
                # Captured sequence tick28 starts before original commit,
                # commit thereafter; next skipped tick29 versus scheduled30.
                t=time.perf_counter();f.run(28);f.commit()
                for tick in (29,30):
                    time.sleep(.1);f.run(tick)
                    if f.ready_event:break
                assert f.ready_event and f.calls==1
                pair.append((time.perf_counter()-t)*1000)
            if i:base_t.append(pair[0]);new_t.append(pair[1])
        for name,values in (("original",base_t),("changed",new_t)):
            print("DB delay",delay,name,"n=",len(values),"mean/p50/p95/max ms",
                  *(round(x,3) for x in (statistics.mean(values),statistics.median(values),max(values),max(values))))


if __name__=="__main__":
    if "--benchmark" in sys.argv:replay_benchmark()
    else:unittest.main()
