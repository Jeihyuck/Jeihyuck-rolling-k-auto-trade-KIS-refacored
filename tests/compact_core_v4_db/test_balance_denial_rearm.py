"""Exact first hard stop rearm after locally proven balance denial (isolated)."""
from dataclasses import replace
from datetime import timedelta
import unittest
import sqlalchemy as sa

from trader.compact_core_v4.preio_fence import FakeTransport
from trader.compact_core_v4.reservation_gateway import IsolatedReservationGateway
from trader.compact_core_v4.buy_cash_gate import IsolatedBuyCashGate
from trader.compact_core_v4.decision_events import Lane,ClockSource
from trader.compact_core_v4.recovery_sources import OriginalBalance,CustodyRow,balance_rows_digest
import test_kr_session_runtime as kr
import test_us_session_runtime as us


def witness(scope,account,now,rows):
    return OriginalBalance(scope.market,account,scope.epoch,scope.trading_date,now,
        "kis_authenticated_balance",True,True,True,rows,balance_rows_digest(rows))


class KRBalanceDenialRearm(unittest.TestCase):
    setUp=kr.KRRuntimeProtection.setUp
    tearDown=kr.KRRuntimeProtection.tearDown
    connect=kr.KRRuntimeProtection.connect
    restart=kr.KRRuntimeProtection.restart
    count=kr.KRRuntimeProtection.count
    position=kr.KRRuntimeProtection.position
    contract=kr.KRRuntimeProtection.contract
    claim=kr.KRRuntimeProtection.claim
    reserve=kr.KRRuntimeProtection.reserve

    def refresh(self):
        result=self.rt.refresh_pb1_balance_source(read_balance=lambda s:witness(s,self.account,self.now,
            (CustodyRow("005930",10,10),CustodyRow("086280",10,10))))
        return dict(result.snapshots)["005930"]

    def retire(self):
        snap=self.refresh()
        self.now+=timedelta(seconds=29)
        old=self.reserve(self.claim("005930",94),"old",custody_snapshot_id=snap)
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",old.status)
        permit=self.rt.arm_sell(identity=old.identity,symbol="005930",attempt_id=old.attempt_id,
            writer_term=1,custody_snapshot_id=snap,verified_fresh_quote=True)
        fake=FakeTransport()
        self.assertIsNotNone(permit)
        self.now+=timedelta(seconds=1)
        self.assertEqual("FINAL_BALANCE_NO_TRANSPORT_RECORDED",self.rt.dispatch_sell_fake(permit,fake,verified_fresh_quote=True))
        self.assertEqual([],fake.requests)
        self.restart()
        self.assertEqual("BALANCE_NO_SEND_RETIRED_NEEDS_REFRESH",self.rt.retire_balance_no_send(
            identity=old.identity,symbol="005930",attempt_id="old",client_key="client-old"))
        self.old=old;self.old_snap=snap
        self.fresh=self.refresh()
        self.restart()

    def rearm(self,claim=None,**changes):
        if claim is None:
            self.now+=timedelta(seconds=1)
            claim=self.claim("005930",94,seq=2)
        return self.reserve(claim,"new",**(dict(custody_snapshot_id=self.fresh,native_tick_id="native-tick-2",
            prior_balance_denial_attempt_id="old")|changes))

    def test_full_stop_fresh_rearm_restart_exact_one_fake_send(self):
        self.retire()
        out=self.rearm()
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",out.status)
        self.assertEqual(self.old.identity,out.identity)
        self.restart()
        p=self.rt.arm_sell(identity=out.identity,symbol="005930",attempt_id="new",
            writer_term=1,custody_snapshot_id=self.fresh,verified_fresh_quote=True)
        self.assertIsNotNone(p)
        fake=FakeTransport()
        self.assertEqual("FAKE_ACK_OBSERVED",self.rt.dispatch_sell_fake(p,fake,verified_fresh_quote=True))
        self.assertEqual("PERMIT_INVALID_OR_SPENT",self.rt.dispatch_sell_fake(p,fake,verified_fresh_quote=True))
        self.assertEqual(["new"],fake.requests)
        with self.engine.connect() as c:
            rows=c.execute(sa.select(self.g.attempts.c.attempt_id,self.g.attempts.c.attempt_no).order_by(self.g.attempts.c.attempt_no)).all()
            self.assertEqual([("old",1),("new",2)],rows)
            self.assertEqual("PROVEN_NO_TRANSPORT_BALANCE",c.execute(sa.select(self.g.dispatch_journal.c.status).where(
                self.g.dispatch_journal.c.attempt_id=="old")).scalar_one())

    def test_corrupt_journal_and_same_client_fail_closed(self):
        self.retire()
        with self.engine.begin() as c:
            c.execute(self.g.dispatch_journal.update().where(self.g.dispatch_journal.c.attempt_id=="old").values(status="POSSIBLE_SEND"))
        self.assertEqual("BALANCE_REARM_PROOF_UNPROVEN",self.rearm().status)
        with self.engine.begin() as c:
            c.execute(self.g.dispatch_journal.update().where(self.g.dispatch_journal.c.attempt_id=="old").values(status="PROVEN_NO_TRANSPORT_BALANCE"))
        self.now+=timedelta(seconds=1)
        self.assertEqual("BALANCE_REARM_PROOF_UNPROVEN",self.rearm(self.claim("005930",94,seq=3),client_order_key="client-old").status)
        self.assertEqual(1,self.count(self.g.reservations))

    def test_late_ack_cannot_rearm(self):
        self.retire()
        # Confirmed contradictory original ACK may not be waved away.
        with self.engine.begin() as c:
            c.execute(self.g.ack_bindings.insert().values(attempt_id="old",market="KR",account=self.account,
                symbol="005930",side="SELL",trade_date=self.scope.trading_date,exchange="KRX",
                broker_order_no="late-fixture",client_key="client-old",proof_digest="fixture"))
        self.assertEqual("BALANCE_REARM_PROOF_UNPROVEN",self.rearm().status)
        self.assertEqual(1,self.count(self.g.reservations))

    def test_late_ack_after_rearm_is_fenced_before_transport(self):
        self.retire()
        out=self.rearm()
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",out.status)
        from trader.compact_core_v4.settlement_inbox import IsolatedSettlementInbox
        self.assertEqual("LOCAL_NO_SEND_ACK_CONFLICT_FENCED",IsolatedSettlementInbox(self.g).bind_ack(
            identity=self.old.identity,symbol="005930",attempt_id="old",client_key="client-old",
            broker_order_no="late-fixture",exchange="KRX",proof_digest="fixture",authoritative_ack=True))
        self.assertIsNone(self.rt.arm_sell(identity=out.identity,symbol="005930",attempt_id="new",
            writer_term=1,custody_snapshot_id=self.fresh,verified_fresh_quote=True))
        self.assertEqual(0,self.count(self.g.ack_bindings))

    def test_native_event_before_refreshed_balance_not_eligible(self):
        self.retire()
        observed=self.now
        self.now-=timedelta(seconds=1)
        c=self.claim("005930",94,seq=2)
        self.now=observed
        self.assertEqual("BALANCE_REARM_PROOF_UNPROVEN",self.rearm(c).status)
        self.assertEqual(1,self.count(self.g.reservations))

    def test_receipt_proxy_not_native_quote(self):
        self.retire()
        from test_kr_session_gate import quote
        self.now+=timedelta(seconds=1)
        q=quote(self.scope,"005930",self.now,94,2)
        e=replace(q.event,clock_source=ClockSource.LOCAL_RECEIPT_PROXY)
        self.assertEqual(("QUEUED",),self.rt.offer_quote(replace(q,event=e)))
        c=self.rt.claim_next(Lane.PB1_PROTECTION,term=1).claim
        self.assertEqual("BALANCE_REARM_PROOF_UNPROVEN",self.rearm(c).status)
        self.assertEqual(1,self.count(self.g.reservations))

    def test_tp_cannot_use_hard_stop_rearm(self):
        self.retire()
        self.now+=timedelta(seconds=1)
        c=self.claim("005930",108,seq=2)
        self.assertEqual("BALANCE_REARM_PROOF_UNPROVEN",self.rearm(c).status)
        self.assertEqual(1,self.count(self.g.reservations))


class USBalanceDenialRearm(unittest.TestCase):
    setUp=us.MandatoryProtectionRuntime.setUp
    tearDown=us.MandatoryProtectionRuntime.tearDown
    start=us.MandatoryProtectionRuntime.start
    reopen=us.MandatoryProtectionRuntime.reopen
    put_hard=us.MandatoryProtectionRuntime.put_hard
    count=us.MandatoryProtectionRuntime.count

    def refresh(self):
        o=self.runtime.refresh_pb1_balance_source(read_balance=lambda s:witness(s,self.account,self.now,
            (CustodyRow("A",10,10),CustodyRow("TQQQ",29,29))))
        return dict(o.snapshots)["A"]

    def retire(self):
        self.start()
        with self.engine.begin() as c:
            c.execute(self.g.binding.delete().where(self.g.binding.c.market=="US",
                self.g.binding.c.symbol=="A",self.g.binding.c.lifecycle!="cycle"))
        snap=self.refresh();self.now+=timedelta(seconds=29)
        claim,args,r=self.put_hard()
        r["custody_snapshot_id"]=snap
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",self.runtime.reserve_hard_stop(claim,**args,**r).status)
        p=self.runtime.arm_sell(identity=r["identity"],symbol="A",attempt_id=r["attempt_id"],writer_term=1,
            custody_snapshot_id=snap,verified_fresh_quote=True)
        self.assertIsNotNone(p)
        self.now+=timedelta(seconds=1)
        f=FakeTransport()
        self.assertEqual("FINAL_BALANCE_NO_TRANSPORT_RECORDED",self.runtime.dispatch_sell_fake(p,f,verified_fresh_quote=True))
        self.assertEqual([],f.requests)
        self.assertEqual("BALANCE_NO_SEND_RETIRED_NEEDS_REFRESH",self.runtime.retire_balance_no_send(
            identity=r["identity"],symbol="A",attempt_id=r["attempt_id"],client_key=r["client_order_key"]))
        self.fresh=self.refresh();self.r=r
        self.engine.dispose();self.g=IsolatedReservationGateway(self.engine);self.buy=IsolatedBuyCashGate(self.g)
        self.runtime=self.reopen()

    def rearm(self):
        self.now+=timedelta(seconds=1)
        item,args=us.hard_fixture(self.us,93,symbol="A")
        e=replace(item.event,source_at=self.now,observed_at=self.now,sequence=item.event.sequence+1)
        self.assertEqual(("QUEUED",),self.runtime.offer_quote(replace(item.quote,event=e)))
        claim=self.runtime.claim_next(Lane.PB1_PROTECTION,term=1).claim
        args.pop("now")
        r=self.r|dict(custody_snapshot_id=self.fresh,attempt_id="retry",client_order_key="retry-key",
            prior_balance_denial_attempt_id="hard")
        return self.runtime.reserve_hard_stop(claim,**args,**r)

    def test_full_stop_fresh_rearm_once(self):
        self.retire()
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",self.rearm().status)
        p=self.runtime.arm_sell(identity=self.r["identity"],symbol="A",attempt_id="retry",writer_term=1,
            custody_snapshot_id=self.fresh,verified_fresh_quote=True)
        self.assertIsNotNone(p)
        f=FakeTransport()
        self.assertEqual("FAKE_ACK_OBSERVED",self.runtime.dispatch_sell_fake(p,f,verified_fresh_quote=True))
        self.assertEqual("PERMIT_INVALID_OR_SPENT",self.runtime.dispatch_sell_fake(p,f,verified_fresh_quote=True))
        self.assertEqual(["retry"],f.requests)

    def test_us_expired_new_quote_cannot_arm_even_with_fresh_balance(self):
        self.retire()
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",self.rearm().status)
        self.now+=timedelta(seconds=10)
        self.assertIsNone(self.runtime.arm_sell(identity=self.r["identity"],symbol="A",attempt_id="retry",writer_term=1,
            custody_snapshot_id=self.fresh,verified_fresh_quote=True))
