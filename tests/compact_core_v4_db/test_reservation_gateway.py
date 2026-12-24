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

    def test_us_native_TQQQ_action_and_kr_market_inventory_isolated(self):
        s=Scope("US",self.scope.account,self.scope.trading_date,self.scope.epoch)
        ident=self.identity("TQQQ_INFINITE","life4","TAKE_PROFIT_TQQQ_INFINITE",scope=s)
        self.assertEqual("RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve("kr"))
        self.assertEqual("RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve("us",ident=ident,scope=s))
        self.assertEqual(2,self.count(self.g.reservations))

if __name__ == "__main__":
    unittest.main()
