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

if __name__ == "__main__":
    unittest.main()
