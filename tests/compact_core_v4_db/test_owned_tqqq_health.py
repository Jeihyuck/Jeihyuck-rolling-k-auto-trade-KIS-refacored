"""Actual owned TQQQ native lifecycle and durable diagnostic proof parity."""
from datetime import timedelta
from decimal import Decimal
from threading import Event
from time import monotonic,sleep
import os
import unittest
import sqlalchemy as sa

from trader.compact_core_v4.decision_events import Lane,ClockSource
from trader.compact_core_v4.durable_us_prep import IsolatedUSPrepJournal
from trader.compact_core_v4.us_prepared_session import IsolatedPreparedUSSessionRuntime
from trader.compact_core_v4.holding_ownership import BrokerHolding,OwnershipWitness,verify_holdings
from trader.compact_core_v4.native_ws_ingress import NativeSubscription
from trader.compact_core_v4.isolated_us_session_driver import IsolatedUSSessionDriver
from trader.compact_core_v4.boundary_recovery import IsolatedBoundaryRecovery
from trader.compact_core_v4.recovery_cadence import IsolatedRecoveryCadence
from trader.compact_core_v4.preio_fence import FakeTransport
import test_us_prepared_lifecycle as prepared_fixture
import test_owned_us_session_driver as owned_fixture
import test_tqqq_protection_hold_runtime as hold_fixture
import test_tqqq_native_buy_runtime as buy_fixture
import test_us_session_runtime as us

BASELINE=os.getenv("CC_V4_TQQQ_HEALTH_BASELINE")=="1"

class OwnedTQQQHealth(unittest.TestCase):
    def setUp(self):
        if os.getenv("CC_V4_ISOLATED_PG")!="1":self.skipTest("owned driver requires isolated PG")

    def open(self,t):
        old=t.runtime
        if not hasattr(t,"health_journal"):
            t.health_journal=IsolatedUSPrepJournal(t.engine)
            t.health_journal.metadata.drop_all(t.engine);t.health_journal.metadata.create_all(t.engine)
        hp=verify_holdings(scope=t.us,
            broker_rows=(BrokerHolding(t.us,"A",10,10),BrokerHolding(t.us,"TQQQ",29,29)),
            ledger_rows=(OwnershipWitness(t.us,"A","US_STANDARD","cycle",10),
                OwnershipWitness(t.us,"TQQQ","TQQQ_INFINITE","tqqq-life",29)),
            broker_snapshot_complete=True,ledger_scope_verified=True)
        return IsolatedPreparedUSSessionRuntime(gateway=t.g,cash_gate=t.buy,window=old._gate.window,
            protection_window=old._protection_gate.window if old._protection_gate.window.owner=="protection_day" else None,
            holdings=hp,prep_journal=t.health_journal,commitments=None,clock=lambda:t.now,writer_term=1)

    def launch(self,t,evaluate):
        t.wire_end();t.runtime=self.open(t)
        self.addCleanup(t.health_journal.metadata.drop_all,t.engine)
        w=owned_fixture.OwnedDriverTest("test_owned_native_workers_with_blocked_stage4")
        w.engine=t.engine;w.now=t.now
        w.wire_start(t.runtime,[NativeSubscription(s,"NASDAQ") for s in ("A","TQQQ")],acknowledge=False)
        self.addCleanup(w.wire_end)
        entered=Event();release=Event()
        def source(**kw):
            entered.set()
            if not release.wait(30):raise RuntimeError("fixture blocked source")
            return None
        worker=IsolatedBoundaryRecovery(t.g,read_balance=source,read_original=lambda **kw:None,now=lambda:t.now)
        cadence=IsolatedRecoveryCadence(receipt_runtime=t.runtime.receipts,boundary_worker=worker,
            owner_generation="dedicated-health",phase="AM_START",current_interval=.05,audit_interval=.2,boundary_interval=60)
        claims=[];outcomes=[]
        def callback(claim):
            self.assertEqual("TQQQ",claim.item.event.symbol)
            self.assertEqual(ClockSource.NATIVE_EXCHANGE,claim.item.event.clock_source)
            self.assertEqual(1,(claim.item.event.observed_at-claim.item.event.source_at).total_seconds())
            claims.append(claim);outcomes.append(evaluate(claim))
        w.driver=IsolatedUSSessionDriver(coordinator=w.coordinator,bridge=w.bridge,recovery=cadence,
            evaluate=callback,urgent_inputs=lambda symbol:None,term=1)
        self.addCleanup(lambda:w.driver.stop(timeout=10));self.addCleanup(release.set)
        # No preexisting unresolved order in this dedicated fixture. The
        # boundary source may legitimately be idle; no blocked-stage claim.
        self.assertTrue(w.driver.start())
        w.auto_ack(w.driver,("A","TQQQ"))
        return w,release,claims,outcomes

    def push(self,w,t,price):
        w.socket.incoming.append(prepared_fixture.PreparedLifecycle.native_packet("TQQQ",t.now-timedelta(seconds=1),price,
            bid=Decimal(price)-Decimal(".005"),ask=Decimal(price)+Decimal(".005")))

    def native_claim(self,t,price):
        p=Decimal(price)
        packet=prepared_fixture.PreparedLifecycle.native_packet("TQQQ",t.now-timedelta(seconds=1),p,
            bid=p-Decimal(".005"),ask=p+Decimal(".005"))
        self.assertEqual(1,t.receive(packet).queued);self.assertEqual("QUEUED",t.bridge.dispatch_one("TQQQ"))
        claim=t.bridge.claim_protection(Lane.INFINITE_PROTECTION,term=1).claim
        self.assertIsNotNone(claim)
        self.assertEqual(ClockSource.NATIVE_EXCHANGE,claim.item.event.clock_source)
        self.assertEqual(1,(claim.item.event.observed_at-claim.item.event.source_at).total_seconds())
        return claim

    def wait_status(self,w,expected):
        def reached():
            h=w.driver.health()
            return (h["protection"].get("TQQQ",{}).get("last_status")==expected
                    or h["symbol_faults"].get("TQQQ")==expected)
        w.until(reached)
        return w.driver.health()

    def test_owned_gap_hold_evidence_restart_tamper_then_true_sell(self):
        t=hold_fixture.TQQQProtectionHold("test_gap_hold_releases_exact_claim_next_quote_sells_once")
        t.setUp();self.addCleanup(t.doCleanups);self.addCleanup(t.tearDown);t.init()
        def evaluate(c):
            price=str(c.item.quote.last)
            out=t.reserve(c,price,attempt="hold" if Decimal(price)<53 else "sell")
            if out.qty:
                self.assertEqual(20,out.qty);t.dispatch(out)
            return out
        w,release,claims,outcomes=self.launch(t,evaluate)
        self.push(w,t,"50.70")
        expect="DEDICATED_NO_ORDER_HEALTH_UNVERIFIED" if BASELINE else "CANONICAL_DEDICATED_HOLD_RECORDED"
        h=self.wait_status(w,expect)
        self.assertEqual("TQQQ_NATIVE_PROTECTION_HOLD_RECORDED",outcomes[0].status)
        self.assertEqual("NO_ORDER",t.event(claims[0])["state"])
        self.assertEqual(0,t.count(t.g.reservations))
        if BASELINE:
            self.assertNotIn("TQQQ",h["protection"])
            self.assertIsNone(t.event(claims[0])["coverage_proof"])
        else:
            self.assertEqual(1,h["protection"]["TQQQ"]["count"])
            event=t.event(claims[0]);proof=event["coverage_proof"]
            self.assertEqual(("US_TQQQ_HOLD_HEALTH_V1",29), (proof["kind"],proof["holding"]))
            e=t.runtime._inbox.events
            with t.engine.begin() as db:
                db.execute(e.update().where(e.c.identity==claims[0].identity).values(coverage_digest="0"*64))
            self.assertEqual("DEDICATED_NO_ORDER_HEALTH_UNVERIFIED",w.driver._exact_completion(claims[0]))
            from trader.compact_core_v4.tqqq_health_evidence import _digest
            for delta in (dict(epoch="other"),dict(prior_residual=1),dict(native_qty=False),
                          dict(orderable=True),dict(max_age_s=-1),dict(lane_term=True)):
                malformed=proof|delta
                with t.engine.begin() as db:
                    db.execute(e.update().where(e.c.identity==claims[0].identity).values(
                        coverage_proof=malformed,coverage_digest=_digest(malformed)))
                self.assertEqual("DEDICATED_NO_ORDER_HEALTH_UNVERIFIED",w.driver._exact_completion(claims[0]))
            with t.engine.begin() as db:
                db.execute(e.update().where(e.c.identity==claims[0].identity).values(
                    coverage_proof=proof,coverage_digest=event["coverage_digest"]))
        t.now+=timedelta(seconds=1)
        self.push(w,t,"53.245")
        h=self.wait_status(w,"EXACT_SELL_RESERVATION_LINK")
        self.assertEqual(1,t.count(t.g.reservations));self.assertEqual(1,t.count(t.g.dispatch_journal))
        self.assertEqual(1 if BASELINE else 2,h["protection"]["TQQQ"]["count"])
        self.assertEqual(20,outcomes[-1].qty)
        release.set();self.assertEqual("STOPPED",w.driver.stop(timeout=10).status)
        reopened=self.open(t)
        # Historical diagnostic verification, not re-authorization or new
        # owner health. Existing terminal event remains immutable.
        if not BASELINE:
            from trader.compact_core_v4.tqqq_health_evidence import dedicated_completion
            self.assertEqual(expect,dedicated_completion(reopened,claims[0],1))
        self.assertEqual(1,t.count(t.g.dispatch_journal))
        print("TQQQ_OWNED_HOLD_HEALTH",dict(baseline=BASELINE,status=expect,sells=1,duplicate=0),flush=True)

    def test_owned_buy_native_reservation_health_and_real_partial_full_replay(self):
        t=buy_fixture.TQQQRuntime("test_existing_tqqq_partial_final_atomic_cycle_and_replay")
        t.setUp();self.addCleanup(t.doCleanups);self.addCleanup(t.tearDown);t.init()
        fake=FakeTransport("lost_ack")
        def evaluate(c):
            out=t.reserve(c)
            self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",out.status)
            permit=t.runtime.arm_buy(**t.arm_inputs());self.assertIsNotNone(permit)
            self.assertEqual("FAKE_ACK_LOST",t.runtime.dispatch_buy_fake(permit,fake,verified_fresh_quote=True,
                verified_entry_authorized=True,verified_fresh_cash=True))
            return out
        w,release,claims,outcomes=self.launch(t,evaluate)
        self.push(w,t,"53")
        expect="DEDICATED_BUY_OR_OTHER_HEALTH_UNVERIFIED" if BASELINE else "EXACT_DEDICATED_BUY_RESERVATION_LINK"
        h=self.wait_status(w,expect)
        self.assertEqual(["tq"],fake.requests)
        self.assertEqual(1,t.count(t.buy.reserved))
        if BASELINE:self.assertNotIn("TQQQ",h["protection"])
        else:
            self.assertEqual(1,h["protection"]["TQQQ"]["count"])
            r=t.buy.reserved
            with t.engine.begin() as db:
                old=db.execute(sa.select(r.c.native_tqqq_buy_proof).where(r.c.attempt_id=="tq")).scalar_one()
                db.execute(r.update().where(r.c.attempt_id=="tq").values(native_tqqq_buy_proof=old|{"digest":"0"*64}))
            self.assertEqual("DEDICATED_BUY_OR_OTHER_HEALTH_UNVERIFIED",w.driver._exact_completion(claims[0]))
            with t.engine.begin() as db:
                db.execute(r.update().where(r.c.attempt_id=="tq").values(native_tqqq_buy_proof=old))
            a=t.g.actions;attempt=t.g.attempts
            with t.engine.begin() as db:
                ar=db.execute(sa.select(attempt).where(attempt.c.attempt_id=="tq")).mappings().one()
                ar=dict(ar);act=db.execute(sa.select(a).where(a.c.action_key==ar["action_key"])).mappings().one();act=dict(act)
            for table,key,delta in ((attempt,attempt.c.attempt_id=="tq",dict(client_order_key="wrong")),
                                    (attempt,attempt.c.attempt_id=="tq",dict(requested_qty=5)),
                                    (a,a.c.action_key==ar["action_key"],dict(lifecycle_id="other-cycle"))):
                with t.engine.begin() as db:db.execute(table.update().where(key).values(**delta))
                self.assertEqual("DEDICATED_BUY_OR_OTHER_HEALTH_UNVERIFIED",w.driver._exact_completion(claims[0]))
                original=ar if table is attempt else act
                with t.engine.begin() as db:db.execute(table.update().where(key).values(**{k:original[k] for k in delta}))
            with t.engine.begin() as db:db.execute(attempt.delete().where(attempt.c.attempt_id=="tq"))
            self.assertEqual("DEDICATED_BUY_OR_OTHER_HEALTH_UNVERIFIED",w.driver._exact_completion(claims[0]))
            with t.engine.begin() as db:db.execute(attempt.insert().values(**ar))
            self.assertEqual(expect,w.driver._exact_completion(claims[0]))
        arm=t.arm_inputs();ident=arm["identity"];client="TQQQ_INF_V3:tqqq-life:2026-12-23:BUY";broker="000123"
        self.assertEqual("BUY_ACK_BOUND_NO_DISPATCH",us.ack(t.runtime,ident,"TQQQ","tq",client,broker,"BUY"))
        digests=[]
        for qty,price in ((2,"52.9"),(4,"52.95")):
            d=t.runtime.receipts.receive(identity=ident,symbol="TQQQ",attempt_id="tq",
                observation=us.receipt(ident,client,broker,"BUY",4,qty,price),authoritative_fill=True)
            digests.append(d)
            def settled():
                with t.engine.connect() as db:
                    return db.execute(sa.select(t.buy.reserved.c.filled_qty).where(t.buy.reserved.c.attempt_id=="tq")).scalar_one()==qty
            w.until(settled)
        release.set();self.assertEqual("STOPPED",w.driver.stop(timeout=10).status)
        t.runtime=t.reopen()
        for d in digests:self.assertEqual("APPLIED",t.runtime.receipts.drain(d))
        with t.engine.connect() as db:
            row=db.execute(sa.select(t.buy.tqqq_cycle_state)).mappings().one()
            self.assertEqual((4,211800000,33,True),(row["filled_qty"],row["filled_cost_micros"],row["holding"],row["fill_complete"]))
        if not BASELINE:
            from trader.compact_core_v4.tqqq_health_evidence import dedicated_completion
            self.assertEqual(expect,dedicated_completion(t.runtime,claims[0],1))
        self.assertEqual(["tq"],fake.requests);self.assertEqual(1,t.count(t.g.dispatch_journal))
        print("TQQQ_OWNED_BUY_HEALTH",dict(baseline=BASELINE,status=expect,buys=1,filled_qty=4,duplicate=0),flush=True)

    def test_actual_joint_native_wait_proof_distinct_from_buy_signal(self):
        from test_tqqq_joint_hold_runtime import JointHold
        t=JointHold("test_joint_wait_releases_claim_and_later_native_tp14_once_after_restart")
        t.setUp();self.addCleanup(t.doCleanups);self.addCleanup(t.tearDown)
        # Older direct fixture hardcodes KST trade date; this test requires actual dual-clock native evidence.
        t.quote=lambda p:self.native_claim(t,p)
        c=t.prepare();w=t.witness("50.70")
        self.assertEqual("TQQQ_PROTECTION_NOT_TRIGGERED",t.joint(c,"50.70").status)
        self.assertEqual("CLAIMED",t.event(c)["state"])
        self.assertEqual("TQQQ_NATIVE_JOINT_HOLD_RECORDED",t.joint(c,"50.70",w).status)
        row=t.event(c)
        self.assertEqual("US_TQQQ_NATIVE_PRICE_WAIT_BOTH",row["no_order_reason"])
        if BASELINE:self.assertIsNone(row["coverage_proof"])
        else:
            from trader.compact_core_v4.tqqq_health_evidence import dedicated_completion
            self.assertEqual(w.native_source_digest,row["coverage_proof"]["joint_buy_witness"])
            self.assertEqual("CANONICAL_DEDICATED_HOLD_RECORDED",dedicated_completion(t.runtime,c,1))
        self.assertEqual((0,0),(t.count(t.g.reservations),t.count(t.buy.reserved)))
        print("TQQQ_JOINT_WAIT_HEALTH",dict(baseline=BASELINE,zero_orders=True),flush=True)

    def test_same_input_native_hold_writer_critical_timing(self):
        """Diagnostic only: full canonical HOLD and writer lock→precommit."""
        from statistics import mean,median
        from math import ceil
        t=hold_fixture.TQQQProtectionHold("test_gap_hold_releases_exact_claim_next_quote_sells_once")
        t.setUp();self.addCleanup(t.doCleanups);self.addCleanup(t.tearDown);t.init()
        current={};samples=[]
        def after(conn,cursor,stmt,params,ctx,many):
            if not current:return
            current["sql"]+=1
            sql=stmt.upper()
            if "CC_V4_ISO_WRITER" in sql and "FOR UPDATE" in sql:
                self.assertNotIn("lock",current)
                current["lock"]=monotonic()
        def commit(conn):
            if "lock" in current:
                current["critical_ms"]=(monotonic()-current["lock"])*1000
        sa.event.listen(t.engine,"after_cursor_execute",after)
        sa.event.listen(t.engine,"commit",commit)
        try:
            for i in range(21):
                t.now+=timedelta(seconds=1)
                c=self.native_claim(t,"50.70")
                current["sql"]=0;start=monotonic()
                self.assertEqual("TQQQ_NATIVE_PROTECTION_HOLD_RECORDED",t.reserve(c,"50.70",attempt=f"timed-{i}").status)
                elapsed=(monotonic()-start)*1000
                self.assertIn("critical_ms",current)
                if i:samples.append(dict(total_ms=elapsed,critical_ms=current["critical_ms"],sql=current["sql"]))
                current.clear()
                if not BASELINE:
                    self.assertIsNotNone(t.event(c)["coverage_proof"])
        finally:
            sa.event.remove(t.engine,"after_cursor_execute",after)
            sa.event.remove(t.engine,"commit",commit)
        self.assertEqual(0,t.count(t.g.reservations))
        def stats(key):
            xs=sorted(row[key] for row in samples)
            return [mean(xs),median(xs),xs[ceil(.95*len(xs))-1],xs[-1]]
        print("TQQQ_SAME_INPUT_HOLD_TIMING",dict(baseline=BASELINE,samples=samples,
            total_ms=stats("total_ms"),writer_lock_to_precommit_ms=stats("critical_ms")),flush=True)

    def test_unverified_legacy_receipt_proxy_hold_never_proves_native_health(self):
        t=hold_fixture.TQQQProtectionHold("test_gap_hold_releases_exact_claim_next_quote_sells_once")
        t.setUp();self.addCleanup(t.doCleanups);self.addCleanup(t.tearDown);t.init()
        # The legacy fixture's uncorrected Korean date intentionally
        # demonstrates receipt-proxy compatibility, not native exchange time.
        c=t.quote("50.70")
        self.assertEqual(ClockSource.LOCAL_RECEIPT_PROXY,c.item.event.clock_source)
        self.assertEqual("TQQQ_NATIVE_PROTECTION_HOLD_RECORDED",t.reserve(c,"50.70").status)
        self.assertEqual("NO_ORDER",t.event(c)["state"])
        self.assertIsNone(t.event(c)["coverage_proof"])
        self.assertEqual(0,t.count(t.g.reservations))
