from dataclasses import replace
from decimal import Decimal
import sqlalchemy as sa
import unittest

from trader.compact_core_v4.settlement_inbox import IsolatedSettlementInbox
from trader.compact_core_v4.reservation_gateway import IsolatedReservationGateway
from trader.compact_core_v4.decision_events import Scope
from trader.settlement.core import SettlementConflict, SettlementObservation
from trader.settlement.schema import metadata as settlement_md, applications, evidence
import test_reservation_gateway as fixturemod


class SettlementInboxContract(unittest.TestCase):
    setUp=fixturemod.ReservationGatewayContract.setUp
    identity=fixturemod.ReservationGatewayContract.identity
    reserve=fixturemod.ReservationGatewayContract.reserve
    count=fixturemod.ReservationGatewayContract.count

    def tearDown(self):
        settlement_md.drop_all(self.engine)
        fixturemod.ReservationGatewayContract.tearDown(self)

    def ready(self):
        settlement_md.drop_all(self.engine);settlement_md.create_all(self.engine)
        self.inbox=IsolatedSettlementInbox(self.g)
        self.ident=self.identity()
        self.assertEqual("RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve("a",qty=10))
        self.assertEqual("ACK_BOUND_NO_DISPATCH",self.inbox.bind_ack(identity=self.ident,symbol="A",attempt_id="a",client_key="key-a",broker_order_no="synthetic-order",exchange="KRX",proof_digest="ack-proof",authoritative_ack=True))

    def observation(self, total):
        return SettlementObservation("practice","KR",self.account,"epoch","PB1","life1","key-a",self.scope.trading_date,"KRX","synthetic-order","SELL",10,total,"KIS_ORDER_CUMULATIVE_ACTUAL",f"native-{total}","KRW",Decimal(110))

    def receive(self,total,**kw):
        return self.inbox.receive(**(dict(identity=self.ident,symbol="A",attempt_id="a",observation=self.observation(total),authoritative_fill=True)|kw))

    def holding(self):
        with self.engine.connect() as c:return c.execute(sa.select(self.g.custody.c.holding).where(self.g.custody.c.market=="KR",self.g.custody.c.symbol=="A")).scalar_one()

    def test_partial_then_full_and_replay_atomic(self):
        self.ready()
        p=self.receive(4)
        self.assertEqual("FILL_EVIDENCE_PENDING",self.reserve("b",ident=self.identity("KR_INFINITE","life2"),qty=1))
        self.assertEqual("APPLIED",self.inbox.drain(p));self.assertEqual(6,self.holding())
        self.assertEqual("APPLIED",self.inbox.drain(p));self.assertEqual(6,self.holding())
        f=self.receive(10);self.assertEqual("APPLIED",self.inbox.drain(f));self.assertEqual(0,self.holding())
        self.assertEqual("APPLIED",self.inbox.drain(f));self.assertEqual(0,self.holding())
        with self.engine.connect() as c:
            r=c.execute(sa.select(self.g.reservations)).mappings().one();a=c.execute(sa.select(applications)).mappings().one()
        self.assertTrue(r["terminal"]);self.assertEqual(10,r["filled"]);self.assertEqual(10,a["applied_qty"]);self.assertEqual(Decimal(1100),a["applied_notional"])
        self.assertEqual(2,self.count(evidence))

    def test_receipt_pending_survives_economic_failure_and_other_symbol_independent(self):
        self.ready();p=self.receive(4)
        @sa.event.listens_for(self.engine,"before_cursor_execute")
        def fail_write(conn,cursor,statement,parameters,context,executemany):
            if statement.startswith("UPDATE cc_v4_iso_reservation"):
                raise RuntimeError("injected apply fail")
        try:
            with self.assertRaises(RuntimeError):self.inbox.drain(p)
        finally:sa.event.remove(self.engine,"before_cursor_execute",fail_write)
        self.assertEqual(10,self.holding());self.assertEqual(0,self.count(applications));self.assertEqual(0,self.count(evidence))
        self.assertEqual("FILL_EVIDENCE_PENDING",self.reserve("b",ident=self.identity("KR_INFINITE","life2"),qty=1))
        self.assertEqual("RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve("c",ident=self.identity(life="life3"),symbol="B"))
        self.assertEqual("APPLIED",self.inbox.drain(p));self.assertEqual(6,self.holding())
        self.assertEqual("CUSTODY_UNPROVEN",self.reserve("b",ident=self.identity("KR_INFINITE","life2"),qty=1))

    def test_receipt_ack_failure_rolls_back_entire_sell_and_legacy_pending_replays(self):
        self.ready();p=self.receive(4)
        @sa.event.listens_for(self.engine,"before_cursor_execute")
        def fail_ack(conn,cursor,statement,parameters,context,executemany):
            if statement.startswith("UPDATE cc_v4_iso_fill_receipt"):
                raise RuntimeError("simulated crash before receipt ack")
        try:
            with self.assertRaises(RuntimeError):self.inbox.drain(p)
        finally:sa.event.remove(self.engine,"before_cursor_execute",fail_ack)
        with self.engine.connect() as c:
            self.assertEqual("PENDING",c.execute(sa.select(self.g.receipts.c.state)).scalar_one())
        self.assertEqual(10,self.holding());self.assertEqual(0,self.count(evidence));self.assertEqual(0,self.count(applications))
        commits=[]
        def commit(conn):commits.append(1)
        sa.event.listen(self.engine,"commit",commit)
        try:self.assertEqual("APPLIED",self.inbox.drain(p))
        finally:sa.event.remove(self.engine,"commit",commit)
        print(f"V4_SELL_RECEIPT_SETTLEMENT_COMMITS={len(commits)}")
        self.assertEqual(1,len(commits))
        self.assertEqual(6,self.holding());self.assertEqual(1,self.count(evidence))
        # Model a durable PENDING receipt from the former split commit path
        # after economics already committed. Restart must not apply it twice.
        with self.engine.begin() as c:
            c.execute(self.g.receipts.update().where(self.g.receipts.c.digest==p).values(state="PENDING"))
        self.engine.dispose();self.g=IsolatedReservationGateway(self.engine);self.inbox=IsolatedSettlementInbox(self.g)
        self.assertEqual("APPLIED",self.inbox.drain(p));self.assertEqual(6,self.holding());self.assertEqual(1,self.count(evidence))

    def test_receipt_state_conflict_during_sell_settlement_rolls_back(self):
        self.ready();p=self.receive(4)
        def interfere(conn,cursor,statement,parameters,context,executemany):
            if statement.startswith("UPDATE settlement_applications"):
                conn.execute(self.g.receipts.update().where(self.g.receipts.c.digest==p).values(state="CONFLICT"))
        sa.event.listen(self.engine,"after_cursor_execute",interfere)
        try:
            with self.assertRaisesRegex(SettlementConflict,"RECEIPT_FINALIZATION_CONFLICT"):
                self.inbox.drain(p)
        finally:sa.event.remove(self.engine,"after_cursor_execute",interfere)
        self.assertEqual(10,self.holding());self.assertEqual(0,self.count(evidence));self.assertEqual(0,self.count(applications))
        with self.engine.connect() as c:
            self.assertEqual("PENDING",c.execute(sa.select(self.g.receipts.c.state)).scalar_one())
        self.assertEqual("APPLIED",self.inbox.drain(p));self.assertEqual(6,self.holding())

    def test_restart_uses_durable_receipt(self):
        self.ready();digest=self.receive(4)
        url=self.engine.url;self.engine.dispose()
        self.engine=sa.create_engine(url)
        self.g=IsolatedReservationGateway(self.engine);self.inbox=IsolatedSettlementInbox(self.g)
        self.assertEqual("APPLIED",self.inbox.drain(digest));self.assertEqual(6,self.holding())
        self.assertEqual("APPLIED",self.inbox.drain(digest));self.assertEqual(6,self.holding())

    def test_us_infinite_native_claim_uses_same_settlement_kernel(self):
        settlement_md.drop_all(self.engine);settlement_md.create_all(self.engine)
        inbox=IsolatedSettlementInbox(self.g)
        scope=Scope("US",self.scope.account,self.scope.trading_date,self.scope.epoch)
        ident=self.identity("TQQQ_INFINITE","life4","TAKE_PROFIT_TQQQ_INFINITE",scope=scope)
        self.assertEqual("RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve("u",ident=ident,scope=scope))
        self.assertEqual("ACK_BOUND_NO_DISPATCH",inbox.bind_ack(identity=ident,symbol="A",attempt_id="u",client_key="key-u",broker_order_no="synthetic-us-order",exchange="NASD",proof_digest="fake-us-ack",authoritative_ack=True))
        for total in (4,10):
            obs=SettlementObservation("practice","US",self.account,"epoch","TQQQ_INFINITE","life4","key-u",scope.trading_date,"NASD","synthetic-us-order","SELL",10,total,"KIS_ORDER_CUMULATIVE_ACTUAL",f"fake-us-{total}","USD",Decimal("53.24"))
            digest=inbox.receive(identity=ident,symbol="A",attempt_id="u",observation=obs,authoritative_fill=True)
            if total==4:
                def fail(c,cursor,statement,params,context,many):
                    if statement.startswith("UPDATE cc_v4_iso_fill_receipt"):
                        raise RuntimeError("injected US receipt finalization failure")
                sa.event.listen(self.engine,"before_cursor_execute",fail)
                try:
                    with self.assertRaisesRegex(RuntimeError,"injected US"):
                        inbox.drain(digest)
                finally:sa.event.remove(self.engine,"before_cursor_execute",fail)
                self.assertEqual(0,self.count(evidence));self.assertEqual(0,self.count(applications))
                with self.engine.connect() as c:
                    self.assertEqual(10,c.execute(sa.select(self.g.custody.c.holding).where(
                        self.g.custody.c.market=="US",self.g.custody.c.symbol=="A")).scalar_one())
                    self.assertEqual("PENDING",c.execute(sa.select(self.g.receipts.c.state)).scalar_one())
            self.assertEqual("APPLIED",inbox.drain(digest))
        with self.engine.connect() as c:
            holding=c.execute(sa.select(self.g.custody.c.holding).where(self.g.custody.c.market=="US",self.g.custody.c.symbol=="A")).scalar_one()
            a=c.execute(sa.select(applications)).mappings().one()
        self.assertEqual(0,holding);self.assertEqual(10,a["applied_qty"]);self.assertEqual(Decimal("532.40"),a["applied_notional"])

    def test_original_broker_order_collision_fences_both_symbols(self):
        self.ready()
        other=self.identity(life="life3")
        self.assertEqual("RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve("b",ident=other,symbol="B"))
        result=self.inbox.bind_ack(identity=other,symbol="B",attempt_id="b",client_key="key-b",broker_order_no="synthetic-order",exchange="KRX",proof_digest="conflict",authoritative_ack=True)
        self.assertEqual("ACK_ORDER_ALREADY_BOUND_FENCED", result)
        self.assertEqual(1,self.count(self.g.ack_bindings))
        with self.engine.connect() as c:
            rows=c.execute(sa.select(self.g.custody.c.symbol,self.g.custody.c.uncertain).where(self.g.custody.c.market=="KR")).all()
        self.assertEqual({"A":True,"B":True},dict(rows))

    def test_exact_ack_replay_one_identity_read_across_kr_and_us(self):
        self.ready()
        us=Scope("US",self.scope.account,self.scope.trading_date,self.scope.epoch)
        us_ident=self.identity(scope=us)
        self.assertEqual("RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve("u",ident=us_ident,scope=us))
        for ident,attempt,exchange,order,proof in (
                (self.ident,"a","KRX","synthetic-order","ack-proof"),
                (us_ident,"u","NASD","synthetic-us-order","ack-us-proof")):
            with self.subTest(market=ident.market):
                args=dict(identity=ident,symbol="A",attempt_id=attempt,client_key="key-"+attempt,
                    broker_order_no=order,exchange=exchange,proof_digest=proof,authoritative_ack=True)
                inbox=IsolatedSettlementInbox(self.g)
                self.assertEqual("ACK_ALREADY_BOUND" if attempt=="a" else "ACK_BOUND_NO_DISPATCH",inbox.bind_ack(**args))
                statements=[]
                def record(conn,cursor,statement,parameters,context,executemany):
                    statements.append(statement)
                sa.event.listen(self.engine,"before_cursor_execute",record)
                try:
                    for _ in range(100):
                        self.assertEqual("ACK_ALREADY_BOUND",inbox.bind_ack(**args))
                finally:
                    sa.event.remove(self.engine,"before_cursor_execute",record)
                identity_reads=sum("FROM cc_v4_iso_ack" in x and x.lstrip().upper().startswith("SELECT") for x in statements)
                print(f"ACK_REPLAY {ident.market}: identity_reads={identity_reads}, total_sql={len(statements)}")
                self.assertEqual(100,identity_reads)
                self.assertFalse(any(x.lstrip().upper().startswith(("INSERT","DELETE","UPDATE")) and "cc_v4_iso_ack" in x for x in statements))
        self.assertEqual(2,self.count(self.g.ack_bindings))
        self.assertEqual(0,self.count(applications))
        self.assertEqual(0,self.count(evidence))

    def test_attempt_conflict_precedes_peer_conflict(self):
        # Preserve the existing priority when two separate rows match: an
        # already-bound attempt must not be rebound to another broker number.
        self.ready()
        other=self.identity(life="life3")
        self.assertEqual("RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve("b",ident=other,symbol="B"))
        self.assertEqual("ACK_BOUND_NO_DISPATCH",self.inbox.bind_ack(identity=other,symbol="B",attempt_id="b",
            client_key="key-b",broker_order_no="other-order",exchange="KRX",proof_digest="proof-b",authoritative_ack=True))
        self.assertEqual("ACK_IDENTITY_CONFLICT_FENCED",self.inbox.bind_ack(identity=self.ident,symbol="A",attempt_id="a",
            client_key="key-a",broker_order_no="other-order",exchange="KRX",proof_digest="ack-proof",authoritative_ack=True))
        with self.engine.connect() as c:
            rows=c.execute(sa.select(self.g.ack_bindings.c.attempt_id,self.g.ack_bindings.c.broker_order_no)).all()
            custody=c.execute(sa.select(self.g.custody.c.symbol,self.g.custody.c.uncertain).where(self.g.custody.c.market=="KR")).all()
        self.assertEqual({"a":"synthetic-order","b":"other-order"},dict(rows))
        self.assertEqual({"A":True,"B":False},dict(custody))

    def test_missing_ack_or_wrong_original_order_not_applied(self):
        self.ready()
        for bad in (replace(self.observation(4),broker_order_no="different"),replace(self.observation(4),account_scope="foreign"),replace(self.observation(4),client_order_key="wrong")):
            with self.subTest(bad=bad),self.assertRaises(SettlementConflict):self.receive(4,observation=bad)
        self.assertEqual(0,self.count(self.g.receipts));self.assertEqual(10,self.holding())

if __name__ == "__main__":
    unittest.main()
