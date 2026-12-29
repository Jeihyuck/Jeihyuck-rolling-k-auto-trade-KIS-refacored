"""Actual durable_applied SQL against isolated synthetic SQLite/loopback PG.

No trading credentials, broker connection, external DB URL, or order API.
"""
from collections import Counter
from contextlib import closing
from datetime import date, datetime, timezone, timedelta
from hashlib import sha256
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from types import ModuleType, SimpleNamespace
from unittest.mock import patch
from time import perf_counter, sleep
import os
import statistics
import sys
import unittest

import sqlalchemy as sa

from trader.kr import fill_evidence_inbox as inbox
from trader.kr import day_trade_cancel, day_trade_v2

DAY = date(2026, 12, 28)
SCOPE = SimpleNamespace(env="practice", account_key="practice:fixture:01", trading_epoch_id="e1")
AT = datetime(2026,12,28,1,15,tzinfo=timezone.utc)
ORDER = dict(order_id="o1", env="practice", strategy="pb1_pullback_close",
    code="123456", side="SELL", market="KOSDAQ", mode=1, stage="PB1-AM", status="FILLED",
    position_cycle_id="c1", portfolio_epoch_id="p1", trading_epoch_id="e1",
    client_order_key="k1", kis_odno="0000000042", qty=7,
    request_json={"position_lifecycle_id":"sell-life"},
    response_json={"confirmed_fill_qty":7,"confirmed_fill_notional":700},
    created_at=AT.isoformat(), submitted_at=AT.isoformat(), acked_at=None)
RAW = {"pdno":"123456","ord_dt":"20261228","ord_tmd":"101500",
    "sll_buy_dvsn_cd":"01","odno":"0000000042","ord_qty":"7",
    "tot_ccld_qty":"7","tot_ccld_amt":"700","avg_prvs":"100"}
COMMON = {k:ORDER[k] for k in ("order_id","env","code","side","kis_odno",
           "position_cycle_id","portfolio_epoch_id","trading_epoch_id")}


def engine_for_test():
    if os.getenv("KR_INBOX_READBACK_TEST_PG") == "1":
        # Fixed isolated CI service only; never use KIS or external DB env.
        return sa.create_engine("postgresql+psycopg://postgres:postgres@127.0.0.1:5432/kr_inbox_readback")
    return sa.create_engine("sqlite:///:memory:")


def fixture(*, side="SELL", zero_cancel=False, native_qty=7):
    engine = engine_for_test()
    meta = sa.MetaData()
    def table(name, strings=(), nums=(), ints=(), jsons=(), bools=(), dates=()):
        # The schema is strictly synthetic and permits duplicate position and
        # attempt rows to exercise the original ambiguity checks.
        json_type = sa.JSON()
        from sqlalchemy.dialects.postgresql import JSONB
        json_type = json_type.with_variant(JSONB(), "postgresql")
        return sa.Table("kr_inbox_rb_fixture_" + name, meta,
            *[sa.Column(k, typ) for fields,typ in (
                (strings,sa.String()),(nums,sa.Numeric(20,8)),(ints,sa.Integer()),
                (jsons,json_type),(bools,sa.Boolean()),(dates,sa.Date()))
              for k in fields])
    o = table("orders",
        strings=("order_id","env","strategy","code","side","market","stage","status",
                 "position_cycle_id","portfolio_epoch_id","trading_epoch_id","client_order_key",
                 "kis_odno","created_at","submitted_at","acked_at"),
        ints=("qty","mode"), jsons=("request_json","response_json"))
    e = table("portfolio_epochs", strings=("portfolio_epoch_id","env","account_id","trading_epoch_id","strategy","status"))
    f = table("fills", strings=tuple(COMMON)+("broker_fill_id","trade_id"),
        ints=("qty",),nums=("price",),jsons=("fill_meta_json",))
    p = table("positions", strings=("env","strategy","position_cycle_id","portfolio_epoch_id",
        "trading_epoch_id","code","status"),jsons=("entry_meta_json","position_meta"))
    a = table("execution_attempts", strings=("action_key","client_order_key","attempt_state"),
        bools=("authoritative",),ints=("requested_qty","cumulative_filled_qty"))
    c = table("execution_claims", strings=("action_key","env","market","account_id",
        "trading_epoch_id","strategy_owner","lifecycle_id"),dates=("trade_date",))
    schema=SimpleNamespace(orders=o, portfolio_epochs=e, fills=f, positions=p,
                           execution_attempts=a, execution_claims=c, metadata=meta)
    meta.create_all(engine)
    order = dict(ORDER,side=side,status="FILLED" if native_qty==7 else "PARTIAL_FILLED",
        response_json={"confirmed_fill_qty":native_qty,"confirmed_fill_notional":native_qty*100})
    raw = dict(RAW,sll_buy_dvsn_cd="02" if side=="BUY" else "01",
               tot_ccld_qty=str(native_qty),tot_ccld_amt=str(native_qty*100))
    if side == "BUY":
        order["request_json"]={"entry_meta":{"position_lifecycle_id":"buy-life"}}
    if zero_cancel:
        order.update(status="CANCELLED",request_json={"strategy_owner":"PB1",
            "entry_exit_plan":day_trade_v2.freeze_plan({"trade_horizon":"DAY_TRADE"})})
        raw.update(tot_ccld_qty="0",tot_ccld_amt="0",avg_prvs="0",cncl_yn="N",
                   cncl_cfrm_qty="7",rjct_qty="0",rmn_qty="0")
        native_qty=0
        proof=day_trade_cancel.exact_cancel_proof(raw,order=order,trade_date=DAY)
        assert proof is not None
        order["response_json"]={"confirmed_fill_qty":0,"confirmed_fill_notional":0,
            "day_v2_cancellation_row":raw,"day_v2_terminal_cancellation_proof":proof}
    identity=inbox.native_identity(order,SCOPE,DAY)
    with engine.begin() as conn:
        conn.execute(o.insert().values(**order))
        conn.execute(e.insert().values(portfolio_epoch_id="p1", env="practice",
          account_id=SCOPE.account_key,trading_epoch_id="e1",strategy=ORDER["strategy"],status="ACTIVE"))
        if native_qty:
            conn.execute(f.insert().values(**(COMMON|{"side":side}),broker_fill_id="native",qty=native_qty,price=100,
                fill_meta_json={"fill_source":"daily_ccld_order_cumulative"}))
        conn.execute(p.insert().values(**{k:ORDER[k] for k in
            ("env","strategy","position_cycle_id","portfolio_epoch_id","trading_epoch_id","code")},status="OPEN",
            entry_meta_json={"broker_truth_buy_applied_orders":{"o1":{"qty":native_qty,"notional":native_qty*100}}},
            position_meta={"sell_execution_reconcile":{"o1":{"qty_accounted":native_qty,
                "pnl_accounted_qty":native_qty,"pnl_accounted_notional":native_qty*100}}}))
        conn.execute(a.insert().values(action_key="action",client_order_key="k1",
            attempt_state="CANCELLED" if zero_cancel else "FILLED" if native_qty==7 else "PARTIALLY_FILLED",
            authoritative=True,requested_qty=7,cumulative_filled_qty=native_qty))
        conn.execute(c.insert().values(action_key="action",env="practice",market="KR",
            account_id=sha256(SCOPE.account_key.encode()).hexdigest(),trading_epoch_id="e1",
            strategy_owner="PB1",lifecycle_id=inbox.claim_lifecycle(order),trade_date=DAY))
    return engine,schema,identity,raw


class InboxReadback(unittest.TestCase):
    def setUp(self): self.resources=[]
    def tearDown(self):
        for engine,schema in self.resources[::-1]:
            schema.metadata.drop_all(engine);engine.dispose()
    def db(self,**kwargs):
        result=fixture(**kwargs);self.resources.append(result[:2]);return result
    def verify(self,e,s,i,r):
        with patch("trader.db.schema.schema_for_engine",return_value=s):
            return inbox.durable_applied(e,SCOPE,DAY,i,r)
    def test_exact_positive_projections_reduce_roundtrips(self):
        for kwargs in ({},{"side":"BUY"},{"native_qty":4},{"side":"BUY","native_qty":4},{"zero_cancel":True}):
            with self.subTest(kwargs=kwargs):
                e,s,i,r=self.db(**kwargs)
                counts=Counter()
                @sa.event.listens_for(e,"before_cursor_execute")
                def record(conn,cur,sql,params,ctx,many):
                    counts[sql.split()[0].upper()]+=1
                self.assertTrue(self.verify(e,s,i,r))
                self.assertEqual(counts,{"SELECT":3})
                sa.event.remove(e,"before_cursor_execute",record)
                newer = kwargs.get("native_qty",7)
                if not kwargs.get("zero_cancel"):
                    self.assertTrue(self.verify(e,s,i,{**r,"tot_ccld_qty":str(newer-1),
                        "tot_ccld_amt":str((newer-1)*100)}))
                # PostgreSQL uses one dedicated fixture schema per case.
                self.resources.pop();s.metadata.drop_all(e);e.dispose()
    def test_scope_invalid_remains_changed_original(self):
        for changes in ({"account_id":"practice:other:01"},{"status":"CLOSED"},
                        {"trading_epoch_id":"foreign"},{"strategy":"KR_INFINITE"}):
            e,s,i,r=self.db()
            with e.begin() as c:c.execute(s.portfolio_epochs.update().values(**changes))
            with self.assertRaisesRegex(RuntimeError,"KR_INBOX_ORIGINAL_ORDER_CHANGED"):
                self.verify(e,s,i,r)
            self.resources.pop();s.metadata.drop_all(e);e.dispose()
    def test_exact_raw_and_economic_conflicts_are_not_consumed(self):
        cases=(
          ("fills",{"price":101}),("fills",{"env":"real"}),("fills",{"code":"123457"}),
          ("fills",{"fill_meta_json":{"fill_source":"kis_holdings"}}),
          ("positions",{"position_meta":{}}),("positions",{"status":"STALE"}),
          ("execution_attempts",{"authoritative":False}),("execution_attempts",{"cumulative_filled_qty":6}),
          ("execution_attempts",{"attempt_state":"UNRESOLVED"}),
          ("execution_claims",{"account_id":"foreign"}),("execution_claims",{"strategy_owner":"KR_INFINITE"}),
          ("execution_claims",{"lifecycle_id":"wrong"}),("execution_claims",{"trade_date":DAY-timedelta(days=1)}),
        )
        for table,changes in cases:
            e,s,i,r=self.db()
            with self.subTest(table=table,changes=changes):
                with e.begin() as c:c.execute(getattr(s,table).update().values(**changes))
                self.assertFalse(self.verify(e,s,i,r))
            self.resources.pop();s.metadata.drop_all(e);e.dispose()
        e,s,i,r=self.db()
        for change in ({"pdno":"123457"},{"ord_dt":"20261227"},{"odno":"43"},
                       {"tot_ccld_qty":"8"},{"tot_ccld_amt":"701"},{"synthetic":True},
                       {"avg_prvs":"150"}):
            with self.subTest(change=change):
                self.assertFalse(self.verify(e,s,i,{**r,**change}))
        with e.begin() as c:c.execute(s.fills.insert().from_select(s.fills.c.keys(),sa.select(s.fills)))
        self.assertFalse(self.verify(e,s,i,r))
    def test_duplicate_and_absent_position_attempt_not_hidden(self):
        for table in ("positions","execution_attempts","execution_claims"):
            e,s,i,r=self.db()
            with e.begin() as c:
                t=getattr(s,table);c.execute(t.insert().from_select(t.c.keys(),sa.select(t)))
            with self.assertRaises(sa.exc.MultipleResultsFound):self.verify(e,s,i,r)
            with e.begin() as c:c.execute(t.delete())
            self.assertFalse(self.verify(e,s,i,r))
            self.resources.pop();s.metadata.drop_all(e);e.dispose()
    def test_cancel_wait_remains_pending_without_durable_zero_fill_proof(self):
        e,s,i,r=self.db(zero_cancel=True)
        self.assertTrue(self.verify(e,s,i,r))
        with e.begin() as c:
            c.execute(s.execution_attempts.update().values(attempt_state="FILLED"))
        self.assertFalse(self.verify(e,s,i,r))
        with e.begin() as c:
            c.execute(s.execution_attempts.update().values(attempt_state="CANCELLED"))
            c.execute(s.orders.update().values(response_json={"confirmed_fill_qty":0,"confirmed_fill_notional":0}))
        self.assertFalse(self.verify(e,s,i,r))
    def test_real_inbox_drain_commits_only_exact_durable_evidence_post_restart(self):
        e,s,i,r=self.db()
        with TemporaryDirectory() as tmp:
            base=Path(tmp)/"private";path=inbox.inbox_path(SCOPE,DAY,base)
            with closing(inbox.connect(path)) as db:
                self.assertEqual(inbox.enqueue(db,identity=i,response={"rt_cd":"0","output1":[r]}),1)
            stub=ModuleType("trader.reconcile_kis")
            from unittest.mock import Mock
            stub.reconcile_today=Mock(return_value={"ok":False})
            # Missing claim proof: no false commit or order authorization.
            with e.begin() as c:c.execute(s.execution_attempts.update().values(authoritative=False))
            ctx=SimpleNamespace(run_id="fixture")
            with patch.dict(sys.modules,{"trader.reconcile_kis":stub}),patch("trader.db.schema.schema_for_engine",return_value=s):
                self.assertEqual(inbox.drain(engine=e,kis=None,ctx=ctx,scope=SCOPE,day=DAY,base=base),0)
            self.assertEqual(stub.reconcile_today.call_count,1)
            with closing(inbox.connect(path)) as db:
                self.assertEqual(db.execute("SELECT state FROM evidence").fetchone()[0],"PENDING")
                db.execute("DELETE FROM replay_retry");db.commit()  # fixture clock advances to release
            with e.begin() as c:c.execute(s.execution_attempts.update().values(authoritative=True))
            # Re-open independent inbox connection; canonical writer isn't called.
            with patch.dict(sys.modules,{"trader.reconcile_kis":stub}),patch("trader.db.schema.schema_for_engine",return_value=s):
                self.assertEqual(inbox.drain(engine=e,kis=None,ctx=ctx,scope=SCOPE,day=DAY,base=base),1)
                self.assertEqual(inbox.drain(engine=e,kis=None,ctx=ctx,scope=SCOPE,day=DAY,base=base),0)
            self.assertEqual(stub.reconcile_today.call_count,1)
            with closing(inbox.connect(path)) as db:
                self.assertEqual(db.execute("SELECT state FROM evidence").fetchone()[0],"COMMITTED")

    def test_readback_latency_attribution_pre_and_post_without_raw_identifiers(self):
        e,s,i,r=self.db()
        with TemporaryDirectory() as tmp:
            base=Path(tmp)/"private";path=inbox.inbox_path(SCOPE,DAY,base)
            with closing(inbox.connect(path)) as db:
                inbox.enqueue(db,identity=i,response={"rt_cd":"0","output1":[r]})
            # Fake canonical readback has not proved the attempt yet.
            with e.begin() as c:c.execute(s.execution_attempts.update().values(authoritative=False))
            stub=ModuleType("trader.reconcile_kis")
            from unittest.mock import Mock
            stub.reconcile_today=Mock(return_value={"ok":True})
            run_id="cafefeed-1234-4567-8901-123456789abc"
            with patch.dict(sys.modules,{"trader.reconcile_kis":stub}),patch("trader.db.schema.schema_for_engine",return_value=s),self.assertLogs(inbox.__name__,level="INFO") as cap:
                self.assertEqual(inbox.drain(engine=e,kis=None,ctx=SimpleNamespace(run_id=run_id),
                    scope=SCOPE,day=DAY,base=base),0)
            markers=[x for x in cap.output if "[CCLD_DURABLE_READBACK]" in x]
            self.assertEqual(len(markers),2)
            for phase,line in zip(("BEFORE_REPLAY","AFTER_REPLAY"),markers):
                self.assertIn("run_id="+run_id,line);self.assertIn("phase="+phase,line)
                self.assertIn("outcome=UNPROVEN",line);self.assertIn("elapsed_ms=",line)
                for private in (i["client_order_key"],r["odno"],SCOPE.account_key):
                    self.assertNotIn(private,line)
            self.assertEqual(stub.reconcile_today.call_count,1)
            with closing(inbox.connect(path)) as db:
                self.assertEqual(db.execute("SELECT state FROM evidence").fetchone()[0],"PENDING")

    def test_same_input_latency_and_exact_query_count(self):
        e,s,i,r=self.db()
        counts=Counter();samples=[]
        @sa.event.listens_for(e,"before_cursor_execute")
        def record(conn,cur,sql,params,ctx,many):
            counts[sql.split()[0].upper()]+=1
            sleep(.003)  # explicitly synthetic 3ms per DB cursor roundtrip
        for _ in range(24):
            started=perf_counter()
            self.assertTrue(self.verify(e,s,i,r))
            samples.append(1000*(perf_counter()-started))
        print(f"KR_INBOX_READBACK_SYNTHETIC repeats=24 sql={dict(counts)} "
              f"mean_ms={statistics.mean(samples):.3f} p50_ms={statistics.median(samples):.3f} "
              f"p95_ms={sorted(samples)[22]:.3f} max_ms={max(samples):.3f}")
        self.assertEqual(counts,{"SELECT":72})
        sa.event.remove(e,"before_cursor_execute",record)


if __name__=="__main__":
    unittest.main()
