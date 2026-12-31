from concurrent.futures import ThreadPoolExecutor
from datetime import date
from hashlib import sha256
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

import sqlalchemy as sa
from trader.execution_state import SemanticActionIdentity
from trader.compact_core_v4.decision_events import Scope
from trader.compact_core_v4.reservation_gateway import IsolatedReservationGateway


class ReservationGatewayContract(unittest.TestCase):
    def setUp(self):
        self.tmp=TemporaryDirectory()
        # CI service is an explicitly isolated loopback database; never use PBCORE/DATABASE_URL.
        if os.getenv("CC_V4_ISOLATED_PG") == "1":
            self.engine=sa.create_engine("postgresql+psycopg2://postgres:postgres@127.0.0.1:5432/cc_v4_isolated")
        else:
            self.engine=sa.create_engine(f"sqlite:///{Path(self.tmp.name)/'gateway.sqlite'}",connect_args={"timeout":10})
        self.g=IsolatedReservationGateway(self.engine)
        self.g.metadata.drop_all(self.engine);self.g.metadata.create_all(self.engine)
        self.scope=Scope("KR","practice:fake:01",date(2026,12,24),"epoch")
        self.account=sha256(self.scope.account.encode()).hexdigest()
        with self.engine.begin() as c:
            for market in ("KR","US"):
                c.execute(self.g.writer.insert().values(market=market,account=self.account,epoch="epoch",term=1))
                for symbol in ("A","B"):
                    c.execute(self.g.custody.insert().values(market=market,account=self.account,symbol=symbol,snapshot_id="snap",holding=10,orderable=10,uncertain=False))
                for owner,life,symbol in (("PB1","life1","A"),("KR_INFINITE","life2","A"),("PB1","life3","B"),("TQQQ_INFINITE","life4","A")):
                    c.execute(self.g.binding.insert().values(market=market,account=self.account,epoch="epoch",owner=owner,lifecycle=life,symbol=symbol))

    def tearDown(self):
        self.g.metadata.drop_all(self.engine);self.engine.dispose();self.tmp.cleanup()

    def identity(self, owner="PB1", life="life1", action="SELL:TP1", scope=None):
        s=scope or self.scope
        return SemanticActionIdentity("practice",self.account,s.market,s.epoch,owner,life,action,s.trading_date)

    def reserve(self, attempt, *, ident=None, scope=None, **changes):
        args=dict(scope=scope or self.scope,identity=ident or self.identity(),symbol="A",attempt_id=attempt,client_order_key="key-"+attempt,qty=10,writer_term=1,custody_snapshot_id="snap",verified_fresh_custody=True)|changes
        return self.g.reserve_sell(**args).status

    def count(self, table):
        with self.engine.connect() as c:return c.execute(sa.select(sa.func.count()).select_from(table)).scalar_one()

    def test_two_native_owners_compete_for_same_physical_inventory(self):
        with ThreadPoolExecutor(max_workers=2) as pool:
            a=pool.submit(self.reserve,"a",ident=self.identity())
            b=pool.submit(self.reserve,"b",ident=self.identity("KR_INFINITE","life2","SELL:TP1"))
            statuses=[a.result(),b.result()]
        self.assertCountEqual(["RESERVED_NOT_DISPATCH_AUTHORIZED","INSUFFICIENT_UNRESERVED_CUSTODY"],statuses)
        self.assertEqual(1,self.count(self.g.reservations))
        self.assertEqual(1,self.count(self.g.actions))
        self.assertEqual("RESERVED_NOT_DISPATCH_AUTHORIZED", self.reserve("c",ident=self.identity(life="life3"),symbol="B"))

    def test_partial_capacity_and_exact_attempt_replay(self):
        self.assertEqual("RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve("a",qty=4))
        self.assertEqual("ALREADY_RESERVED",self.reserve("a",qty=4))
        self.assertEqual("ATTEMPT_ID_CONFLICT",self.reserve("a",qty=5))
        self.assertEqual("SEMANTIC_CLAIM_BLOCKED",self.reserve("other",qty=4))
        self.assertEqual("RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve("b",ident=self.identity("KR_INFINITE","life2"),qty=6))
        self.assertEqual(2,self.count(self.g.reservations))

    def test_wrong_writer_snapshot_binding_and_scope(self):
        self.assertEqual("WRITER_NOT_CURRENT",self.reserve("a",writer_term=2))
        self.assertEqual("CUSTODY_UNPROVEN",self.reserve("a",custody_snapshot_id="stale"))
        self.assertEqual("LIFECYCLE_SYMBOL_UNPROVEN",self.reserve("a",ident=self.identity(life="life3")))
        self.assertEqual("UNPROVEN_SCOPE_OR_INPUT",self.reserve("a",verified_fresh_custody=False))
        self.assertEqual("UNPROVEN_SELL_ACTION",self.reserve("a",ident=self.identity(action="BUY")))
        self.assertEqual(0,self.count(self.g.reservations))

    def test_writer_rotation_does_not_release_reservation(self):
        self.assertEqual("RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve("a",qty=10))
        with self.engine.begin() as c:c.execute(self.g.writer.update().where(self.g.writer.c.market=="KR").values(term=2))
        self.assertEqual("WRITER_NOT_CURRENT",self.reserve("b",ident=self.identity("KR_INFINITE","life2")))
        self.assertEqual("INSUFFICIENT_UNRESERVED_CUSTODY",self.reserve("b",ident=self.identity("KR_INFINITE","life2"),writer_term=2))

    def test_native_claim_and_reservation_roll_back_together(self):
        @sa.event.listens_for(self.engine,"before_cursor_execute")
        def fail_insert(conn,cursor,statement,parameters,context,executemany):
            if statement.startswith("INSERT INTO cc_v4_iso_reservation"):
                raise RuntimeError("injected reservation write failure")
        try:
            with self.assertRaises(RuntimeError):self.reserve("a",qty=4)
        finally:sa.event.remove(self.engine,"before_cursor_execute",fail_insert)
        self.assertEqual(0,self.count(self.g.reservations));self.assertEqual(0,self.count(self.g.actions));self.assertEqual(0,self.count(self.g.attempts))
        self.assertEqual("RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve("a",qty=4))

    def test_pending_receipt_scope_index_avoids_accumulated_history_and_preserves_fences(self):
        # Synthetic history only. Existing APPLIED receipts stay durable;
        # account/symbol and cross-market PENDING/CONFLICT checks stay exact.
        table=self.g.receipts
        index="ix_cc_v4_iso_receipt_scope_state"
        def row(i,market,account,symbol,state):
            return dict(digest=f"{i:064x}",market=market,account=account,symbol=symbol,
                        attempt_id=f"historic-{i}",body={"isolated_fixture":True},state=state)
        states=("PENDING","CONFLICT")
        with self.engine.begin() as c:
            c.execute(table.insert(),[
                row(4000,"KR",self.account,"A","PENDING"),
                row(4001,"US",self.account,"A","CONFLICT"),
                row(4002,"KR","other-account","B","CONFLICT"),
                row(4003,"US","other-account","B","PENDING")])
        for start,end in ((0,30),(30,3900)):
            with self.engine.begin() as c:
                c.execute(table.insert(),[row(i,"KR" if i%2==0 else "US",
                    self.account,"A" if i%4<2 else "B","APPLIED") for i in range(start,end)])
                c.exec_driver_sql("ANALYZE cc_v4_iso_fill_receipt")
            with self.engine.connect() as c:
                for m,expected in (("KR","PENDING"),("US","CONFLICT")):
                    key=dict(market=m,account=self.account)
                    account=sa.select(table.c.symbol,table.c.state).where(self.g._where(table,key),table.c.state.in_(states))
                    guard=sa.select(table.c.digest).where(self.g._where(table,{**key,"symbol":"B"}),table.c.state.in_(states)).limit(1)
                    self.assertEqual([("A",expected)],c.execute(account).all())
                    self.assertIsNone(c.execute(guard).scalar_one_or_none())
                    for name,query in (("account",account),("symbol",guard)):
                        sql=str(query.compile(dialect=c.dialect,compile_kwargs={"literal_binds":True}))
                        explain=("EXPLAIN QUERY PLAN " if c.dialect.name=="sqlite" else "EXPLAIN (ANALYZE, BUFFERS) ")
                        plan=" ".join(str(r) for r in c.exec_driver_sql(explain+sql))
                        print(f"RECEIPT_SCOPE_PLAN market={m} history={end} query={name} {plan}")
                        if end==3900:self.assertIn(index,plan)
        # Compare identical rows and SQL after removing only this index on the
        # isolated fixture, then restore it before any gateway validation.
        scope_index=next(i for i in table.indexes if i.name==index)
        with self.engine.begin() as c:
            scope_index.drop(c)
            try:
                for m in ("KR","US"):
                    key=dict(market=m,account=self.account)
                    for name,query in (
                        ("account",sa.select(table.c.symbol,table.c.state).where(self.g._where(table,key),table.c.state.in_(states))),
                        ("symbol",sa.select(table.c.digest).where(self.g._where(table,{**key,"symbol":"B"}),table.c.state.in_(states)).limit(1))):
                        sql=str(query.compile(dialect=c.dialect,compile_kwargs={"literal_binds":True}))
                        explain=("EXPLAIN QUERY PLAN " if c.dialect.name=="sqlite" else "EXPLAIN (ANALYZE, BUFFERS) ")
                        # A distinct SQL text avoids sqlite3's cached EXPLAIN
                        # query plan from before the DDL.
                        plan=" ".join(str(r) for r in c.exec_driver_sql(explain+sql+" /* isolated baseline */"))
                        print(f"RECEIPT_SCOPE_BASELINE market={m} history=3900 query={name} {plan}")
                        self.assertNotIn(index,plan)
                        self.assertIn("SCAN cc_v4_iso_fill_receipt" if c.dialect.name=="sqlite" else "Seq Scan on cc_v4_iso_fill_receipt",plan)
            finally:scope_index.create(c)
        self.assertEqual("FILL_EVIDENCE_PENDING",self.reserve("kr-block"))
        us=Scope("US",self.scope.account,self.scope.trading_date,self.scope.epoch)
        self.assertEqual("FILL_EVIDENCE_PENDING",self.reserve("us-block",scope=us,ident=self.identity(scope=us)))
        self.assertEqual("RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve("kr-safe",symbol="B",ident=self.identity(life="life3")))
        self.assertEqual("RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve("us-safe",scope=us,symbol="B",ident=self.identity(life="life3",scope=us)))
        self.assertEqual(3904,self.count(table));self.assertEqual(2,self.count(self.g.reservations))

    def test_us_native_TQQQ_action_and_kr_market_inventory_isolated(self):
        s=Scope("US",self.scope.account,self.scope.trading_date,self.scope.epoch)
        ident=self.identity("TQQQ_INFINITE","life4","TAKE_PROFIT_TQQQ_INFINITE",scope=s)
        self.assertEqual("RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve("kr"))
        self.assertEqual("RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve("us",ident=ident,scope=s))
        self.assertEqual(2,self.count(self.g.reservations))

if __name__ == "__main__":
    unittest.main()
