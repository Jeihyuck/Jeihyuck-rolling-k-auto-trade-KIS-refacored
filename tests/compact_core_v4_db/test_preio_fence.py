from concurrent.futures import ThreadPoolExecutor, TimeoutError
from threading import Event
import unittest
import sqlalchemy as sa

import test_reservation_gateway as fixturemod
from trader.compact_core_v4.preio_fence import IsolatedPreIOFence, FakeTransport


class PreIOFenceContract(unittest.TestCase):
    setUp=fixturemod.ReservationGatewayContract.setUp
    tearDown=fixturemod.ReservationGatewayContract.tearDown
    identity=fixturemod.ReservationGatewayContract.identity
    reserve=fixturemod.ReservationGatewayContract.reserve
    count=fixturemod.ReservationGatewayContract.count

    def arm(self,fence,**changes):
        return fence.arm(**(dict(scope=self.scope,identity=self.identity(),symbol="A",attempt_id="a",writer_term=1,custody_snapshot_id="snap",verified_fresh_quote=True)|changes))

    def ready(self):
        self.assertEqual("RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve("a"))
        return IsolatedPreIOFence(self.g)

    def test_duplicate_process_local_permit_only_one_request(self):
        f=self.ready();p=self.arm(f);self.assertIsNotNone(p)
        transport=FakeTransport()
        with ThreadPoolExecutor(max_workers=2) as pool:
            results=list(pool.map(lambda _:f.dispatch_fake(p,transport,verified_fresh_quote=True),range(2)))
        self.assertCountEqual(["FAKE_ACK_OBSERVED","PERMIT_INVALID_OR_SPENT"],results)
        self.assertEqual(["a"],transport.requests)
        self.assertIsNone(self.arm(f))

    def test_old_writer_after_arm_cannot_send(self):
        f=self.ready();p=self.arm(f);self.assertIsNotNone(p)
        with self.engine.begin() as c:c.execute(self.g.writer.update().where(self.g.writer.c.market=="KR").values(term=2))
        transport=FakeTransport()
        self.assertEqual("FINAL_PREIO_FENCED",f.dispatch_fake(p,transport,verified_fresh_quote=True))
        self.assertEqual([],transport.requests)
        self.assertIsNone(self.arm(IsolatedPreIOFence(self.g),writer_term=2))

    def test_lost_ack_never_resends_after_new_process(self):
        f=self.ready();p=self.arm(f);transport=FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",f.dispatch_fake(p,transport,verified_fresh_quote=True));self.assertEqual(["a"],transport.requests)
        new=IsolatedPreIOFence(self.g)
        self.assertEqual("PERMIT_INVALID_OR_SPENT",new.dispatch_fake(p,transport,verified_fresh_quote=True))
        self.assertIsNone(self.arm(new));self.assertEqual(["a"],transport.requests)

    def test_crash_after_fake_request_leaves_durable_possible_send(self):
        f=self.ready();p=self.arm(f);transport=FakeTransport("after_send")
        with self.assertRaises(RuntimeError):f.dispatch_fake(p,transport,verified_fresh_quote=True)
        self.assertEqual(["a"],transport.requests)
        with self.engine.connect() as c:status=c.execute(sa.select(self.g.dispatch_journal.c.status)).scalar_one()
        self.assertEqual("POSSIBLE_SEND",status)
        self.assertIsNone(self.arm(IsolatedPreIOFence(self.g)))
        self.assertEqual("PERMIT_INVALID_OR_SPENT",f.dispatch_fake(p,transport,verified_fresh_quote=True))

    def test_crash_before_fake_request_no_resend_without_proof(self):
        f=self.ready();p=self.arm(f);transport=FakeTransport("before_send")
        with self.assertRaises(RuntimeError):f.dispatch_fake(p,transport,verified_fresh_quote=True)
        self.assertEqual([],transport.requests)
        self.assertIsNone(self.arm(IsolatedPreIOFence(self.g)))
        with self.engine.connect() as c:state=c.execute(sa.select(self.g.attempts.c.attempt_state)).scalar_one()
        self.assertEqual("UNRESOLVED",state)

    def test_new_custody_uncertainty_after_arm_fences(self):
        f=self.ready();p=self.arm(f)
        with self.engine.begin() as c:c.execute(self.g.custody.update().where(self.g.custody.c.market=="KR",self.g.custody.c.symbol=="A").values(uncertain=True))
        transport=FakeTransport();self.assertEqual("FINAL_PREIO_FENCED",f.dispatch_fake(p,transport,verified_fresh_quote=True));self.assertEqual([],transport.requests)

    def test_final_quote_evidence_missing_fences(self):
        f=self.ready();p=self.arm(f);transport=FakeTransport()
        self.assertEqual("FINAL_QUOTE_UNPROVEN",f.dispatch_fake(p,transport,verified_fresh_quote=False))
        self.assertEqual([],transport.requests);self.assertIsNone(self.arm(f))

    def test_writer_rotation_waits_for_inflight_fake_transport(self):
        f=self.ready();permit=self.arm(f)
        entered,release,rotating=Event(),Event(),Event()
        transport=FakeTransport(entered=entered,release=release)
        def rotate():
            rotating.set()
            with self.engine.begin() as c:c.execute(self.g.writer.update().where(self.g.writer.c.market=="KR").values(term=2))
            return "ROTATED"
        with ThreadPoolExecutor(max_workers=2) as pool:
            send=pool.submit(f.dispatch_fake,permit,transport,verified_fresh_quote=True)
            try:
                self.assertTrue(entered.wait(2));rotate_task=pool.submit(rotate);self.assertTrue(rotating.wait(2))
                with self.assertRaises(TimeoutError):rotate_task.result(timeout=0.15)
            finally:release.set()
            self.assertEqual("FAKE_ACK_OBSERVED",send.result(timeout=3))
            self.assertEqual("ROTATED",rotate_task.result(timeout=3))
        self.assertEqual(["a"],transport.requests)

    def test_arm_failure_native_claim_rollback(self):
        f=self.ready()
        @sa.event.listens_for(self.engine,"before_cursor_execute")
        def fail(conn,cursor,statement,parameters,context,executemany):
            if statement.startswith("INSERT INTO cc_v4_iso_dispatch"):raise RuntimeError("injected marker failure")
        try:
            with self.assertRaises(RuntimeError):self.arm(f)
        finally:sa.event.remove(self.engine,"before_cursor_execute",fail)
        self.assertEqual(0,self.count(self.g.dispatch_journal))
        with self.engine.connect() as c:state=c.execute(sa.select(self.g.attempts.c.attempt_state)).scalar_one()
        self.assertEqual("CREATED",state);self.assertIsNotNone(self.arm(f))

    def test_fresh_sell_arm_and_final_guard_sql_for_thirty_holdings(self):
        from trader.compact_core_v4.decision_events import Scope
        counts=[]
        for market in ("KR","US"):
            scope=Scope(market,self.scope.account,self.scope.trading_date,self.scope.epoch)
            owner="PB1" if market=="KR" else "US_STANDARD"
            with self.engine.begin() as c:
                for i in range(30):
                    symbol=f"S{i:02d}"
                    c.execute(self.g.custody.insert().values(market=market,account=self.account,symbol=symbol,
                        snapshot_id="snap",holding=10,orderable=10,uncertain=False))
                    c.execute(self.g.binding.insert().values(market=market,account=self.account,epoch=scope.epoch,
                        owner=owner,lifecycle=f"cycle-{i}",symbol=symbol))
            fence=IsolatedPreIOFence(self.g);transport=FakeTransport()
            # Count the exact guard, not the independent durable observation
            # transaction, and count all SQL in arm + dispatch separately.
            guard_sql=[];total_sql=[];checking=[False];original=fence._check
            def capture(*args,**kwargs):
                checking[0]=True
                try:return original(*args,**kwargs)
                finally:checking[0]=False
            fence._check=capture
            def count(conn,cursor,statement,parameters,context,executemany):
                total_sql.append(statement)
                if checking[0] and statement.lstrip().upper().startswith("SELECT"):
                    if any(table in statement for table in ("cc_v4_iso_fill_receipt","cc_v4_iso_reservation","cc_v4_iso_claim","cc_v4_iso_attempt")):
                        guard_sql.append(statement)
            for i in range(30):
                symbol=f"S{i:02d}";attempt=f"{market}-sell-{i}";ident=self.identity(owner,f"cycle-{i}",scope=scope)
                self.assertEqual("RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(attempt,ident=ident,scope=scope,symbol=symbol))
                sa.event.listen(self.engine,"before_cursor_execute",count)
                try:
                    permit=fence.arm(scope=scope,identity=ident,symbol=symbol,attempt_id=attempt,writer_term=1,
                        custody_snapshot_id="snap",verified_fresh_quote=True)
                    self.assertIsNotNone(permit)
                    self.assertEqual("FAKE_ACK_OBSERVED",fence.dispatch_fake(permit,transport,verified_fresh_quote=True))
                    self.assertEqual("PERMIT_INVALID_OR_SPENT",fence.dispatch_fake(permit,transport,verified_fresh_quote=True))
                finally:sa.event.remove(self.engine,"before_cursor_execute",count)
            self.assertEqual([f"{market}-sell-{i}" for i in range(30)],transport.requests)
            print(f"PREIO_PROOF {market} orders=30 guard_selects={len(guard_sql)} total_sql={len(total_sql)} duplicate_sends=0")
            counts.append(len(guard_sql))
        self.assertEqual([120,120],counts)

    def test_pending_receipt_after_arm_fences_and_other_symbol_is_independent(self):
        f=self.ready();p=self.arm(f);self.assertIsNotNone(p)
        with self.engine.begin() as c:
            c.execute(self.g.receipts.insert().values(market="KR",account=self.account,symbol="A",attempt_id="unresolved",
                digest="fake-pending",body={},state="PENDING"))
        transport=FakeTransport()
        self.assertEqual("FINAL_PREIO_FENCED",f.dispatch_fake(p,transport,verified_fresh_quote=True))
        self.assertEqual([],transport.requests)
        self.assertEqual("RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve("b",ident=self.identity(life="life3"),symbol="B"))
        pb=self.arm(f,identity=self.identity(life="life3"),symbol="B",attempt_id="b")
        self.assertIsNotNone(pb)
        self.assertEqual("FAKE_ACK_OBSERVED",f.dispatch_fake(pb,transport,verified_fresh_quote=True))
        self.assertEqual(["b"],transport.requests)

    def test_reservation_or_active_attempt_mismatch_fences_final_send(self):
        f=self.ready();p=self.arm(f);self.assertIsNotNone(p)
        with self.engine.begin() as c:
            c.execute(self.g.actions.update().where(self.g.actions.c.action_key==self.identity().action_key).values(active_attempt_id=None))
        transport=FakeTransport()
        self.assertEqual("FINAL_PREIO_FENCED",f.dispatch_fake(p,transport,verified_fresh_quote=True))
        self.assertEqual([],transport.requests)

if __name__ == "__main__":
    unittest.main()
