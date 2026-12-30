"""Isolate exact runner wait and real durable inbox, never call KIS or live DB."""
from __future__ import annotations

import ast
from contextlib import closing
from datetime import date, datetime, timedelta, timezone
import importlib.util
import os
from pathlib import Path
import sqlite3
import sys
import tempfile
from types import SimpleNamespace, ModuleType
import unittest
from unittest.mock import patch
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[2]


def load_source(name, relative):
    spec = importlib.util.spec_from_file_location(name, ROOT / relative)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


pump = load_source("isolated_balance_receipts", "trader/kr/balance_deferred_receipts.py")
inbox = load_source("isolated_fill_inbox", "trader/kr/fill_evidence_inbox.py")
TREE = ast.parse((ROOT / "trader/pb1_runner.py").read_text())
WAIT = next(n for n in TREE.body if isinstance(n, ast.FunctionDef) and n.name == "_wait_kr_balance_retry")
ns = {}
exec(compile(ast.Module(body=[WAIT], type_ignores=[]), "wait-source", "exec"), ns)
wait = ns[WAIT.name]

KST = ZoneInfo("Asia/Seoul")
DAY = date(2026, 1, 5)


class FixtureClock(datetime):
    at = datetime(2026, 1, 5, 9, 5, tzinfo=KST)

    @classmethod
    def now(cls, tz=None):
        wall = cls.at.astimezone(tz) if tz is not None else cls.at.replace(tzinfo=None)
        return cls.fromisoformat(wall.isoformat())


class NoNetworkBroker:
    env = "practice"
    CANO = "99999999"
    ACNT_PRDT_CD = "01"
    token = "fixture-no-auth"

    def __getattr__(self, name):
        raise AssertionError("unexpected broker method: " + name)


class DeferredReceiptTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.base = Path(self.temp.name) / "private"
        self.ledger_path = Path(self.temp.name) / "economic.sqlite3"
        self.scope = SimpleNamespace(env="practice", account_key="practice:99999999:01",
                                     trading_epoch_id="fixture-epoch")
        self.path = inbox.inbox_path(self.scope, DAY, self.base)
        self.key = inbox.scope_key(self.scope, DAY)
        self.seen = {}
        self.t = 0.0
        self.stop = False
        self.open_until = 56.0
        self.session_end = FixtureClock.at + timedelta(seconds=120)
        self.calls = []
        self.budgets = []
        self.fail_after_commit = False
        self.owner = True
        self.current_scope = self.scope
        self.initial = datetime(2026, 1, 5, 9, 5, tzinfo=KST)
        self.set_time(0)
        self.witness = pump.DeferredReceiptWitness.capture(
            kis=NoNetworkBroker(), env="practice", failed_run_id="failed-tick", day=DAY)
        self.assertIsNotNone(self.witness)
        for capability in ("token", "inquire_balance_all", "inquire_daily_ccld", "order"):
            self.assertFalse(hasattr(self.witness.account, capability))
        self.identity = {
            "order_id": "fixture-order", "client_order_key": "fixture-client",
            "position_cycle_id": "fixture-cycle", "portfolio_epoch_id": "fixture-portfolio",
            "trading_epoch_id": self.scope.trading_epoch_id, "scope": self.key,
            "code": "005930", "side": "SELL", "day": DAY.isoformat(),
            "odno": "42", "requested": 3,
        }
        settings = patch.dict(os.environ, {
            "WSL_RUN_MARKET":"KR", "KIS_ENV":"practice", "KR_SHARED_HTTP_BUDGET_ENABLED":"1",
            "KR_FILL_EVIDENCE_COLLECTOR_ENABLED":"1", "KR_BALANCE_DEFERRED_RECEIPTS_ENABLED":"1",
        }, clear=False)
        settings.start(); self.addCleanup(settings.stop)
        clock = patch.object(inbox, "datetime", FixtureClock)
        clock.start(); self.addCleanup(clock.stop)
        # Simulated cumulative economic writer in another durable SQLite DB.
        # Actual native inbox validation/readback/replay runs unmodified.
        with closing(sqlite3.connect(self.ledger_path)) as db, db:
            db.execute("CREATE TABLE ledger (order_key TEXT PRIMARY KEY, qty INTEGER, amount INTEGER)")
            db.execute("CREATE TABLE changes (delta_qty INTEGER, delta_amount INTEGER)")
        fake_module = ModuleType("trader.reconcile_kis")
        fake_module.reconcile_today = self.reconcile
        module_patch = patch.dict(sys.modules, {"trader.reconcile_kis":fake_module})
        module_patch.start(); self.addCleanup(module_patch.stop)
        readback = patch.object(inbox, "durable_applied", self.readback)
        readback.start(); self.addCleanup(readback.stop)

    def set_time(self, seconds):
        self.t = float(seconds)
        FixtureClock.at = self.initial + timedelta(seconds=self.t)

    def circuit(self):
        return max(0.0, self.open_until-self.t)

    def enqueue(self, cumulative):
        raw = {"pdno":"005930","ord_dt":DAY.strftime("%Y%m%d"),"sll_buy_dvsn_cd":"01",
               "odno":"0000000042","ord_qty":"3","tot_ccld_qty":str(cumulative),
               "tot_ccld_amt":str(cumulative*1000),"avg_prvs":"1000"}
        with closing(inbox.connect(self.path)) as db:
            return inbox.enqueue(db, identity=self.identity, response={"rt_cd":"0","output1":[raw]},
                                 received=FixtureClock.now(timezone.utc))

    def get_totals(self):
        with closing(sqlite3.connect(self.ledger_path)) as db:
            return db.execute("SELECT count(*), COALESCE(sum(delta_qty),0),"
                              " COALESCE(sum(delta_amount),0) FROM changes").fetchone()

    def readback(self, engine, scope, day, identity, raw):
        self.assertEqual((engine, scope, day, identity), ("fake_db", self.scope, DAY, self.identity))
        with closing(sqlite3.connect(self.ledger_path)) as db:
            found = db.execute("SELECT qty,amount FROM ledger WHERE order_key=?",
                               (identity["client_order_key"],)).fetchone()
        return bool(found and found[0] >= int(raw["tot_ccld_qty"])
                    and found[1] >= int(raw["tot_ccld_amt"]))

    def reconcile(self, *, engine, kis, ctx, trade_date, target_ack, _inbox_evidence):
        self.assertEqual(engine,"fake_db")
        self.assertEqual((kis.env, kis.CANO, kis.ACNT_PRDT_CD),("practice","99999999","01"))
        self.assertEqual((ctx.env, ctx.strategy, ctx.run_id),("practice","pb1_pullback_close","active-guard"))
        self.assertEqual(trade_date,DAY)
        self.assertEqual(target_ack,("005930","SELL","0000000042","fixture-client"))
        self.assertGreater(self.circuit(),0)
        ident, raw = _inbox_evidence
        self.assertEqual(ident,self.identity)
        self.assertIsNotNone(inbox.native_economics(raw, ident))
        qty, amount = int(raw["tot_ccld_qty"]), int(raw["tot_ccld_amt"])
        self.calls.append(self.t)
        with closing(sqlite3.connect(self.ledger_path)) as db, db:
            old = db.execute("SELECT qty,amount FROM ledger WHERE order_key=?",
                             (ident["client_order_key"],)).fetchone() or (0,0)
            if qty > old[0]:
                db.execute("INSERT OR REPLACE INTO ledger VALUES(?,?,?)",
                           (ident["client_order_key"], qty, amount))
                db.execute("INSERT INTO changes VALUES(?,?)",(qty-old[0],amount-old[1]))
        if self.fail_after_commit:
            self.fail_after_commit = False
            raise RuntimeError("fixture-lost-readback")
        return {"ok":True}

    def budget_call(self, timeout_sec, call):
        self.assertLessEqual(timeout_sec, self.circuit())
        self.assertLessEqual(timeout_sec, (self.session_end-FixtureClock.at).total_seconds()-15)
        self.budgets.append(timeout_sec)
        return call()

    def pump(self, **changes):
        kwargs = dict(witness=self.witness, current_failed_run_id="failed-tick", guard_id="active-guard",
            scope=self.scope, day=DAY, path=self.path, key=self.key, seen=self.seen,
            engine="fake_db", stopped=lambda:self.stop, now=lambda:FixtureClock.at,
            monotonic=lambda:self.t, circuit_remaining=self.circuit, session_end=self.session_end,
            exit_grace_sec=15, tick_budget_sec=600, run_with_timeout=self.budget_call,
            owner_check=lambda:self.owner, resolve_scope=lambda **kw:self.current_scope,
            context_factory=lambda run_id:SimpleNamespace(
                env="practice",strategy="pb1_pullback_close",run_id=run_id),
            probe=inbox.pending_wake, drain=inbox.drain,
            expected_path=lambda scope,day:inbox.inbox_path(scope,day,self.base),
            expected_key=inbox.scope_key)
        return pump.pump_one_deferred_receipt(**(kwargs|changes))

    def pending(self):
        with closing(inbox.connect(self.path)) as db:
            return inbox.pending(db,self.key)

    def test_56s_storm_settles_partial_final_while_wait_never_wakes_tick(self):
        arrived=[]
        def sleep(seconds):
            self.set_time(self.t+seconds)
            arrived.append(self.t)
            # independent data/receipt producers continue without a full tick
            for when, qty in ((2,2),(20,3)):
                if self.t==when:
                    self.assertEqual(1,self.enqueue(qty))
                    self.assertEqual(0,self.enqueue(qty))
        result=wait(delay_sec=5,session_end_dt=self.session_end,stop_requested=lambda:self.stop,
            now=lambda:FixtureClock.at,monotonic=lambda:self.t,sleep=sleep,
            circuit_remaining=self.circuit,receipt_step=self.pump)
        self.assertEqual(("ready",56.0),(result,self.t))
        self.assertEqual([2.0,20.0],self.calls)
        self.assertEqual((2,3,3000),self.get_totals())
        self.assertEqual([],self.pending())
        self.assertEqual(56,len(arrived))

    def test_no_receipt_lane_baseline_preserves_pending_economics(self):
        # Production baseline #660 has no receipt_step argument and waits to
        # the same release; disabled lane is equivalent without re-entering
        # trading. This must not lose the received evidence.
        def sleep(seconds):
            self.set_time(self.t+seconds)
            if self.t in (2,20):
                self.assertEqual(1,self.enqueue(2 if self.t==2 else 3))
        result=wait(delay_sec=5,session_end_dt=self.session_end,stop_requested=lambda:self.stop,
            now=lambda:FixtureClock.at,monotonic=lambda:self.t,sleep=sleep,
            circuit_remaining=self.circuit)
        self.assertEqual(("ready",56.0),(result,self.t))
        self.assertEqual([],self.calls)
        self.assertEqual((0,0,0),self.get_totals())
        self.assertEqual(2,len(self.pending()))

    def test_commit_then_exception_keeps_pending_restart_reads_back_once(self):
        self.assertEqual(1,self.enqueue(2))
        self.fail_after_commit=True
        self.assertEqual("attempted", self.pump())
        self.assertEqual(1,len(self.pending()))
        self.assertEqual((1,2,2000),self.get_totals())
        # New process observed durable receipt and economic state.
        self.set_time(5); self.seen={}
        self.assertEqual("attempted", self.pump())
        self.assertEqual([],self.pending())
        self.assertEqual((1,2,2000), self.get_totals())
        self.assertEqual([0.0],self.calls)

    def test_ownership_identity_stop_session_budget_gate(self):
        self.assertEqual(1,self.enqueue(2))
        # A stale/foreign/wrong run context never commits.
        for changes in ({"current_failed_run_id":"other"},{"guard_id":None},
                        {"key":"other"},{"context_factory":lambda _:SimpleNamespace(env="practice",
                            strategy="other",run_id="active-guard")},
                        {"context_factory":lambda _:SimpleNamespace(env="practice",
                            strategy="pb1_pullback_close",run_id="failed-tick")}):
            self.seen={}
            self.assertEqual("noop",self.pump(**changes))
        self.seen={};self.owner=False
        self.assertEqual("writer_lost",self.pump())
        self.seen={};self.owner=None
        self.assertEqual("noop",self.pump())
        self.seen={};self.owner=True
        self.current_scope=SimpleNamespace(**vars(self.scope)|{"trading_epoch_id":"other"})
        self.assertEqual("noop",self.pump())
        self.current_scope=self.scope;self.seen={};self.stop=True
        self.assertEqual("noop",self.pump())
        self.stop=False;self.set_time(45);self.seen={}
        self.assertEqual("noop",self.pump()) # insufficient time to admit a receipt
        self.set_time(0);self.session_end=FixtureClock.at+timedelta(seconds=20)
        self.assertEqual("noop",self.pump()) # leaves normal grace
        self.assertEqual([],self.calls)
        self.assertEqual((0,0,0),self.get_totals())
        self.assertEqual(1,len(self.pending()))

    def test_current_inbox_due_retry_and_canonical_observation(self):
        # Latest inbox now re-arms read-only wake hints at durable retry
        # deadlines, with independent seen maps. One already collected
        # receipt must not start a full tick or bypass the current owner.
        self.assertEqual(1,self.enqueue(2))
        with closing(inbox.connect(self.path)) as db:
            pending=inbox.pending(db,self.key)
            self.assertEqual(1,len(pending))
            inbox.defer_replay(db,pending[0][0],self.key,now=FixtureClock.now(timezone.utc))
            stats=inbox.pending_backlog_summary(db,self.key,FixtureClock.now(timezone.utc))
            self.assertEqual((1,1),(stats["pending"],stats["retry_wait"]))
            self.assertEqual(0,stats["retry_clock_invalid"])
        self.assertEqual("noop",self.pump())
        self.assertEqual([],self.calls)
        self.set_time(16)
        self.assertEqual("attempted",self.pump())
        self.assertEqual((1,2,2000),self.get_totals())
        self.assertEqual([],self.pending())
        self.assertEqual("noop",self.pump())
        self.assertEqual([16.0],self.calls)

    def test_capture_has_no_fallback_account_or_token(self):
        for invalid in (SimpleNamespace(env="practice", CANO="", ACNT_PRDT_CD="01",token="fixture"),
                        SimpleNamespace(env="practice", CANO="99999999",ACNT_PRDT_CD="01",token=""),
                        SimpleNamespace(env="real", CANO="99999999",ACNT_PRDT_CD="01",token="fixture")):
            self.assertIsNone(pump.DeferredReceiptWitness.capture(
                kis=invalid,env="practice",failed_run_id="failed-tick",day=DAY))


class WriterAndIntegrationTest(unittest.TestCase):
    def test_exact_existing_lock_query_and_guard_identity(self):
        class Lock:
            closed=False
            invalidated=False
            dialect=SimpleNamespace(name="postgresql")
            held=True
            queries=[]
            def in_transaction(self): return True
            def execute(self,text,params):
                self.queries.append((str(text),params))
                return SimpleNamespace(scalar=lambda:self.held)
        conn=Lock()
        guard=SimpleNamespace(find_active_session_today=lambda **kw:{"run_id":"active-guard","finished_at":None})
        sql=ModuleType("sqlalchemy");sql.text=lambda x:x
        locks=ModuleType("trader.db.locks");locks.LOCK_KEY=912345678
        with patch.dict(sys.modules,{"sqlalchemy":sql,"trader.db.locks":locks}):
            def check():
                return pump.canonical_writer_current(lock_conn=conn,runs_repo=guard,
                    guard_id="active-guard",guard_spec={"strategy":"pb1_am_session_guard","run_window":"morning","phase":"entry"})
            self.assertIs(check(),True)
            self.assertIn("pg_backend_pid()",conn.queries[0][0])
            self.assertNotIn("pg_try_advisory",conn.queries[0][0])
            self.assertEqual({"classid":0,"objid":912345678},conn.queries[0][1])
            guard.find_active_session_today=lambda **kw:{"run_id":"old","finished_at":None}
            self.assertIs(check(),False)
            conn.held=False
            self.assertIs(check(),False)
            conn.invalidated=True
            before=len(conn.queries)
            self.assertIs(check(),False)
            self.assertEqual(before,len(conn.queries))

    def test_runner_exact_failure_handoff_and_wait_branch(self):
        run_once=next(n for n in TREE.body if isinstance(n,ast.FunctionDef) and n.name=="run_once")
        self.assertIn("balance_retry_receipt_context",[n.arg for n in run_once.args.kwonlyargs])
        capture=next(n for n in ast.walk(run_once) if isinstance(n,ast.If) and
            "balance_retry_receipt_context is not None" in ast.unparse(n.test))
        cond=ast.unparse(capture.test)
        for term in ("loop_mode","not runs_ledger_fail_open","trading_day","mode == 'LIVE'",
                     "intended_live","not dry_run","DEGRADED_BALANCE_UNKNOWN","trade_date == now.date()"):
            self.assertIn(term,cond)
        # NONTRADING_EVAL_MODE marks order_allowed=0, so checking this here
        # would lose precisely the degraded-balance live-practice case.
        self.assertNotIn("not nontrading_eval_mode",cond)
        branch=next(n for n in ast.walk(TREE) if isinstance(n,ast.If)
            and ast.unparse(n.test)=="balance_retry_delay is not None")
        calls=[ast.unparse(n.func) for n in ast.walk(branch) if isinstance(n,ast.Call)]
        self.assertIn("_wait_kr_balance_retry",calls)
        self.assertIn("pump_one_deferred_receipt",calls)
        self.assertIn("RunContext",calls)
        self.assertNotIn("KisAPI",calls)
        self.assertFalse(any("run_once"==x or "submit" in x.lower() for x in calls))
        self.assertIsInstance(branch.body[-1],ast.Continue)


if __name__=="__main__":
    unittest.main()
