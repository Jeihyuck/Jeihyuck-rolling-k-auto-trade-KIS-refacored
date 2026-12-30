"""Exact original Runner prior-stage evidence before runtime wiring."""
from dataclasses import replace
from datetime import date
from decimal import Decimal
import unittest
import sqlalchemy as sa
from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.us_runner_native_proposal import propose_us_runner,runner_identity,runner_client_key
from trader.compact_core_v4.us_runner_stage_ledger import read_runner_stages
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.settlement.schema import applications
from tests.compact_core_v4.test_us_runner_native_proposal import runner_inputs
import test_us_pb1_hold_runtime as fixture
import test_us_session_runtime as receipts


class USRunnerStageLedger(unittest.TestCase):
    def setUp(self):
        fixture.USPB1HoldRuntime.setup_case(self,3)
        self.sym=self.symbols[0]
        self.item,self.args=runner_inputs(self.s,symbol=self.sym,cycle="cycle-"+self.sym)
        self.stage=self.args["stage"]
    def tearDown(self):fixture.USPB1HoldRuntime.cleanup_case(self)
    def ledger(self,**changes):
        a=dict(scope=self.s,symbol=self.sym,cycle=self.stage.cycle,native_lifecycle=self.stage.native_lifecycle,
            portfolio_epoch=self.stage.portfolio_epoch,contract_sha=self.stage.contract_sha,
            outcomes=self.rt._sell.outcomes,events=self.rt._inbox.events)|changes
        with self.engine.connect() as c:return read_runner_stages(c,self.g,**a)
    def reserve_fixture(self,proof=True):
        stage=self.ledger()
        e=replace(self.item.event,source_at=self.now,observed_at=self.now)
        q=replace(self.item.quote,event=e)
        self.assertEqual(("QUEUED",),self.rt.offer_quote(q))
        c=self.rt.claim_next(Lane.PB1_PROTECTION,term=1).claim
        a=self.args|dict(stage=stage,holdings=self.hp,now=self.now)
        d=propose_us_runner(c.item,**a)
        self.assertEqual("US_RUNNER_PROPOSED",d.status);p=d.proof
        if not proof:
            raw=self.rt._sell.reserve_then_complete(c,identity=p.identity,attempt_id="runner-part",
                client_order_key=runner_client_key(p.identity),qty=p.qty,writer_term=1,custody_snapshot_id="snap",
                verified_fresh_custody=True)
            self.assertEqual("US_RUNNER_NATIVE_PROOF_REQUIRED",raw.status)
            # An imported bare claim is not evidence of the historical stage.
            self.assertTrue(self.g.claims.acquire(p.identity,attempt_id="legacy",requested_qty=p.qty,
                client_order_key=runner_client_key(p.identity)).acquired)
            return p
        a.pop("stage");a.pop("now")
        out=self.rt.reserve_native_runner(c,**a,attempt_id="runner-part",writer_term=1,
            custody_snapshot_id="snap",verified_fresh_custody=True)
        self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",p.identity,p.qty),(out.status,out.identity,out.qty))
        return p
    def settle(self,p,broker="us-runner-order",native_broker=None):
        permit=self.rt.arm_sell(identity=p.identity,symbol=self.sym,attempt_id="runner-part",writer_term=1,
              custody_snapshot_id="snap",verified_fresh_quote=True)
        self.assertIsNotNone(permit)
        self.assertEqual("FAKE_ACK_OBSERVED",self.rt.dispatch_sell_fake(permit,FakeTransport(),verified_fresh_quote=True))
        self.assertEqual("ACK_BOUND_NO_DISPATCH",receipts.ack(self.rt,p.identity,self.sym,"runner-part",
            runner_client_key(p.identity),broker,"SELL"))
        obs=receipts.receipt(p.identity,runner_client_key(p.identity),native_broker or broker,"SELL",5,5,"104.50")
        d=self.rt.receipts.receive(identity=p.identity,symbol=self.sym,attempt_id="runner-part",observation=obs,authoritative_fill=True)
        self.assertEqual("APPLIED",self.rt.receipts.drain(d))
        return d
    def test_absent_active_done_across_day_epoch_and_wrong_original_economics(self):
        self.assertEqual(("NOT_TRIGGERED","NOT_TRIGGERED"),(self.ledger().partial,self.ledger().final))
        p=self.reserve_fixture();self.assertEqual("ACTIVE_ORDER",self.ledger().partial)
        receipt=self.settle(p)
        done=self.ledger()
        self.assertEqual(("DONE","NOT_TRIGGERED"),(done.partial,done.final))
        tomorrow=replace(self.s,trading_date=date(2026,12,28),epoch="next")
        self.assertEqual("DONE",self.ledger(scope=tomorrow).partial)
        self.assertEqual("BLOCKED",self.ledger(scope=tomorrow,portfolio_epoch="different").partial)
        self.assertEqual("BLOCKED",self.ledger(scope=tomorrow,contract_sha="f"*64).partial)
        self.assertEqual("NOT_TRIGGERED",self.ledger(scope=tomorrow,cycle="new-cycle").partial)
        with self.engine.begin() as db:db.execute(applications.update().values(applied_notional=Decimal("522.49")))
        self.assertEqual("BLOCKED",self.ledger(scope=tomorrow).partial)
        with self.engine.begin() as db:
            db.execute(applications.update().values(applied_notional=Decimal("522.50")))
            db.execute(self.g.receipts.update().where(self.g.receipts.c.digest==receipt).values(state="PENDING"))
        self.assertEqual("BLOCKED",self.ledger().partial)

    def test_numeric_receipt_alias_and_same_evidence_replay_prove_exact_runner_stage(self):
        p=self.reserve_fixture()
        primary=self.settle(p,broker="0000000123",native_broker="123")
        first=self.ledger()
        self.assertEqual("DONE",first.partial)
        # Same original economic evidence represented with another padding.
        obs=receipts.receipt(p.identity,runner_client_key(p.identity),"000123","SELL",5,5,"104.50")
        d=self.rt.receipts.receive(identity=p.identity,symbol=self.sym,attempt_id="runner-part",observation=obs,authoritative_fill=True)
        self.assertEqual("APPLIED",self.rt.receipts.drain(d))
        self.assertEqual(first,self.ledger())
        # Alternate raw witness cannot replace the exact persisted evidence.
        with self.engine.begin() as db:
            db.execute(self.g.receipts.update().where(self.g.receipts.c.digest==primary).values(state="PENDING"))
        self.assertEqual("BLOCKED",self.ledger().partial)
        with self.engine.begin() as db:
            db.execute(self.g.receipts.update().where(self.g.receipts.c.digest==primary).values(state="APPLIED"))
        from trader.compact_core_v4.settlement_inbox import _digest
        with self.engine.begin() as db:
            saved=dict(db.execute(sa.select(self.g.receipts).where(self.g.receipts.c.digest==d)).mappings().one())
            wrong=saved["body"]|{"observation":saved["body"]["observation"]|{"broker_order_no":"999"}}
            invalid=_digest(wrong)
            db.execute(self.g.receipts.insert().values(**(saved|{"body":wrong,"digest":invalid})))
        self.assertEqual("BLOCKED",self.ledger().partial)
        with self.engine.begin() as db:
            db.execute(self.g.receipts.delete().where(self.g.receipts.c.digest==invalid))
        self.assertEqual(first,self.ledger())
        with self.engine.begin() as db:
            ack=dict(db.execute(sa.select(self.g.ack_bindings)).mappings().one())
            db.execute(self.g.ack_bindings.insert().values(**(ack|dict(attempt_id="foreign-exchange",
                broker_order_no="000123",exchange="NYSE",client_key="other",symbol="OTHER"))))
        self.assertEqual("DONE",self.ledger().partial)
        # Imported ambiguous legacy mapping in the same original account/day/
        # exchange must fence the prior-stage proof even after settlement.
        with self.engine.begin() as db:
            db.execute(self.g.ack_bindings.insert().values(**(ack|dict(attempt_id="bad-peer",
                broker_order_no="000123",client_key="bad",symbol="OTHER"))))
        self.assertEqual("BLOCKED",self.ledger().partial)
        with self.engine.connect() as db:
            self.assertEqual((5,Decimal("522.50")),tuple(db.execute(sa.select(applications.c.applied_qty,applications.c.applied_notional)).one()))

    def test_raw_runner_action_without_native_proof_never_becomes_done(self):
        self.reserve_fixture(proof=False)
        self.assertEqual("BLOCKED",self.ledger().partial)

    def test_exact_partial_then_next_day_final_replay_no_double_sell(self):
        from trader.compact_core_v4.us_session_runtime import IsolatedUSSessionRuntime
        from trader.compact_core_v4.reservation_gateway import IsolatedReservationGateway
        from trader.compact_core_v4.buy_cash_gate import IsolatedBuyCashGate
        from trader.compact_core_v4.holding_ownership import BrokerHolding,OwnershipWitness,verify_holdings
        from trader.compact_core_v4.decision_events import DecisionWorkset
        from test_us_session_gate import at,plan
        from copy import deepcopy
        from datetime import timedelta
        p=self.reserve_fixture();first=self.settle(p,broker="0000000123",native_broker="123")
        # Exactly 5 shares settled, broker re-observation authorizes remaining
        # inventory but never resurrects the already satisfied first stage.
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",self.rt.refresh_custody(symbol=self.sym,
            expected_revision=1,previous_snapshot_id="snap",new_snapshot_id="after-partial",
            broker_holding=5,broker_orderable=5,verified_fresh_custody=True))
        self.assertEqual("APPLIED",self.rt.receipts.drain(first))
        self.engine.dispose();self.g=IsolatedReservationGateway(self.engine);self.buy=IsolatedBuyCashGate(self.g)
        new=replace(self.s,trading_date=date(2026,12,28))
        self.now=at(11,10,day=new.trading_date)
        work=DecisionWorkset(new,frozenset({self.sym}),frozenset(),frozenset(),frozenset())
        self.rt=IsolatedUSSessionRuntime(gateway=self.g,cash_gate=self.buy,window=plan(new),
            workset=work,clock=lambda:self.now,writer_term=1)
        self.rt._inbox.initialize_pb1_symbols(work,capacity_per_symbol=3,term=1)
        self.s=new
        hp=verify_holdings(scope=new,broker_rows=(BrokerHolding(new,self.sym,5,5),),
            ledger_rows=(OwnershipWitness(new,self.sym,"US_STANDARD",p.identity.lifecycle_id,5),),
            broker_snapshot_complete=True,ledger_scope_verified=True)
        position=deepcopy(self.args["position"]);position.update(qty=5,orderable_qty=5)
        life=position["risk_state"]["state"]["lifecycle"];life.update(high_watermark=120,
            high_watermark_at=(self.now-timedelta(seconds=1)).isoformat())
        trend=position["risk_state"]["state"]["trend"];trend.update(last_daily_update_trade_date=new.trading_date.isoformat(),
            trend_state="EXIT")
        evidence=self.args["evidence"]|{"scope":new}
        e=replace(self.item.event,scope=new,source_at=self.now,observed_at=self.now,sequence=2)
        q=replace(self.item.quote,event=e,last=Decimal(105),bid=Decimal(105),ask=Decimal("105.01"))
        self.assertEqual(("QUEUED",),self.rt.offer_quote(q))
        c=self.rt.claim_next(Lane.PB1_PROTECTION,term=1).claim
        out=self.rt.reserve_native_runner(c,holdings=hp,position=position,evidence=evidence,
            max_quote_age=timedelta(seconds=5),native_price_field="bid",attempt_id="runner-final",
            writer_term=1,custody_snapshot_id="after-partial",verified_fresh_custody=True)
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",out.status)
        self.assertEqual((5,"SELL:RUNNER_FINAL"),(out.qty,out.identity.action))
        permit=self.rt.arm_sell(identity=out.identity,symbol=self.sym,attempt_id="runner-final",writer_term=1,
            custody_snapshot_id="after-partial",verified_fresh_quote=True)
        self.assertIsNotNone(permit)
        transport=FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",self.rt.dispatch_sell_fake(permit,transport,verified_fresh_quote=True))
        self.assertEqual("PERMIT_INVALID_OR_SPENT",self.rt.dispatch_sell_fake(permit,transport,verified_fresh_quote=True))
        client=runner_client_key(out.identity)
        self.assertEqual("ACK_BOUND_NO_DISPATCH",receipts.ack(self.rt,out.identity,self.sym,"runner-final",client,
            "0000000124","SELL"))
        obs=receipts.receipt(out.identity,client,"124","SELL",5,5,"105.00")
        d=self.rt.receipts.receive(identity=out.identity,symbol=self.sym,attempt_id="runner-final",
            observation=obs,authoritative_fill=True)
        for _ in range(3):self.assertEqual("APPLIED",self.rt.receipts.drain(d))
        self.assertEqual(["runner-final"],transport.requests)
        self.assertEqual(("DONE","DONE"),(self.ledger().partial,self.ledger().final))
        with self.engine.connect() as db:
            self.assertEqual(0,db.execute(sa.select(self.g.custody.c.holding).where(
                self.g.custody.c.market=="US",self.g.custody.c.symbol==self.sym)).scalar_one())
            self.assertCountEqual([(5,Decimal("522.50")),(5,Decimal("525.00"))],
                db.execute(sa.select(applications.c.applied_qty,applications.c.applied_notional)).all())

    def test_tampered_proof_and_stale_final_permit_never_dispatch(self):
        from datetime import timedelta
        p=self.reserve_fixture()
        with self.engine.begin() as db:
            raw=db.execute(sa.select(self.g.us_runner_proofs.c.payload)).scalar_one()
            db.execute(self.g.us_runner_proofs.update().values(payload=raw|{"data":raw["data"]|{"holding":11}}))
        a=dict(identity=p.identity,symbol=self.sym,attempt_id="runner-part",writer_term=1,
               custody_snapshot_id="snap",verified_fresh_quote=True)
        self.assertIsNone(self.rt.arm_sell(**a))
        with self.engine.begin() as db:db.execute(self.g.us_runner_proofs.update().values(payload=raw))
        permit=self.rt.arm_sell(**a);self.assertIsNotNone(permit)
        self.now+=timedelta(seconds=6)
        fake=FakeTransport()
        self.assertEqual("FINAL_PREIO_FENCED",self.rt.dispatch_sell_fake(permit,fake,verified_fresh_quote=True))
        self.assertEqual([],fake.requests)
        self.assertEqual("ACTIVE_ORDER",self.ledger().partial)
        self.assertIsNone(self.rt.arm_sell(**a))


    def test_native_postpartial_hold_releases_quote_and_next_final_while_entry_claimed(self):
        from trader.compact_core_v4.us_session_runtime import IsolatedUSSessionRuntime
        from trader.compact_core_v4.reservation_gateway import IsolatedReservationGateway
        from trader.compact_core_v4.buy_cash_gate import IsolatedBuyCashGate
        from trader.compact_core_v4.holding_ownership import BrokerHolding,OwnershipWitness,verify_holdings
        from trader.compact_core_v4.decision_events import DecisionWorkset,DecisionEvent,EventKind
        from trader.compact_core_v4.completed_bars import CompletedBar,IncrementalBarWindow
        from test_us_session_gate import plan
        from datetime import timedelta
        p=self.reserve_fixture();d=self.settle(p)
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",self.rt.refresh_custody(symbol=self.sym,
            expected_revision=1,previous_snapshot_id="snap",new_snapshot_id="after-partial",
            broker_holding=5,broker_orderable=5,verified_fresh_custody=True))
        self.assertEqual("APPLIED",self.rt.receipts.drain(d))
        self.engine.dispose();self.g=IsolatedReservationGateway(self.engine);self.buy=IsolatedBuyCashGate(self.g)
        work=DecisionWorkset(self.s,frozenset({self.sym}),frozenset(),frozenset({"ENTRY"}),frozenset({"ENTRY"}))
        self.rt=IsolatedUSSessionRuntime(gateway=self.g,cash_gate=self.buy,window=plan(self.s),
            workset=work,clock=lambda:self.now,writer_term=1)
        self.now+=timedelta(seconds=1)
        # An unrelated BUY evaluation holds the common account's entry advisory.
        e=DecisionEvent(self.s,"ENTRY",EventKind.MINUTE_COMPLETED,"bars","g",1,self.now,self.now)
        bar=CompletedBar(e,self.now.replace(second=0,microsecond=0)-timedelta(minutes=1),Decimal(100),Decimal(101),Decimal(99),Decimal(100),100)
        w=IncrementalBarWindow(self.s,"ENTRY","bars","g",session_open=bar.start);w.add(bar)
        self.assertEqual(("QUEUED",),self.rt.offer_bars(((bar,w.snapshot()),)))
        entry=self.rt.claim_next(Lane.ENTRY,term=1).claim
        self.assertIsNotNone(entry)
        item,a=runner_inputs(self.s,mark=110,high=110,partial="DONE",qty=5,orderable=5,
            symbol=self.sym,cycle=p.identity.lifecycle_id)
        event=replace(item.event,source_at=self.now,observed_at=self.now,sequence=2)
        quote=replace(item.quote,event=event)
        self.assertEqual(("QUEUED",),self.rt.offer_quote(quote))
        c=self.rt.claim_next(Lane.PB1_PROTECTION,term=1).claim
        self.assertIsNotNone(c)
        a.pop("stage");a.pop("now")
        a["position"]["risk_state"]["state"]["lifecycle"]["high_watermark_at"]=(self.now-timedelta(seconds=1)).isoformat()
        risk=dict(scope=self.s,symbol=self.sym,contract_sha=a["evidence"]["contract_sha"],
            verified_native_risk_row=True,pilot_enabled=False)
        runner=a["evidence"]|dict(verified_high=110.0,high_verified=True,trend_state="HEALTHY",
            trend_verified=True,partial_stage_status="DONE",final_stage_status="NOT_TRIGGERED",
            atr_evidence={"valid":True,"atr14":1.0,"two_completed_below_stop":False,"stop":90.0})
        def hold(snapshot='after-partial',**changes):
            return self.rt.complete_pb1_hold(c,**a,risk_witness=risk,runner_evidence=runner|changes,
                custody_snapshot_id=snapshot)
        # A corrupt original receipt and contradictory witness must never finish the claim.
        with self.engine.begin() as db:db.execute(applications.update().values(applied_notional=Decimal("522.49")))
        self.assertNotEqual("US_NATIVE_PROTECTION_HOLD_RECORDED",hold())
        with self.engine.begin() as db:db.execute(applications.update().values(applied_notional=Decimal("522.50")))
        self.assertNotEqual("US_NATIVE_PROTECTION_HOLD_RECORDED",hold(trend_state="EXIT"))
        self.assertNotEqual("US_NATIVE_PROTECTION_HOLD_RECORDED",hold(snapshot="snap"))
        self.assertEqual("US_RUNNER_EVIDENCE_UNPROVEN",hold(partial_stage_status="NOT_TRIGGERED"))
        with self.engine.begin() as db:
            db.execute(self.g.custody.update().where(self.g.custody.c.market=="US",self.g.custody.c.symbol==self.sym).values(uncertain=True))
        self.assertNotEqual("US_NATIVE_PROTECTION_HOLD_RECORDED",hold())
        with self.engine.begin() as db:
            db.execute(self.g.custody.update().where(self.g.custody.c.market=="US",self.g.custody.c.symbol==self.sym).values(uncertain=False))
        self.assertEqual("US_NATIVE_PROTECTION_HOLD_RECORDED",hold())
        self.assertNotEqual("US_NATIVE_PROTECTION_HOLD_RECORDED",hold())
        self.assertEqual(("DUPLICATE",),self.rt.offer_quote(quote))
        self.now+=timedelta(seconds=1)
        next_event=replace(event,sequence=3,source_at=self.now,observed_at=self.now)
        self.assertEqual(("QUEUED",),self.rt.offer_quote(replace(quote,event=next_event)))
        final=self.rt.claim_next(Lane.PB1_PROTECTION,term=1).claim
        a["position"]["risk_state"]["state"]["trend"]["trend_state"]="EXIT"
        a["position"]["risk_state"]["state"]["lifecycle"]["high_watermark_at"]=(self.now-timedelta(seconds=1)).isoformat()
        out=self.rt.reserve_native_runner(final,**a,attempt_id="runner-final",writer_term=1,
            custody_snapshot_id="after-partial",verified_fresh_custody=True)
        self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",5,"SELL:RUNNER_FINAL"),
            (out.status,out.qty,out.identity.action))
        permit=self.rt.arm_sell(identity=out.identity,symbol=self.sym,attempt_id="runner-final",writer_term=1,
            custody_snapshot_id="after-partial",verified_fresh_quote=True)
        transport=FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",self.rt.dispatch_sell_fake(permit,transport,verified_fresh_quote=True))
        self.assertEqual("PERMIT_INVALID_OR_SPENT",self.rt.dispatch_sell_fake(permit,transport,verified_fresh_quote=True))
        self.assertEqual(["runner-final"],transport.requests)
        client=runner_client_key(out.identity)
        self.assertEqual("ACK_BOUND_NO_DISPATCH",receipts.ack(self.rt,out.identity,self.sym,"runner-final",client,"999","SELL"))
        obs=receipts.receipt(out.identity,client,"999","SELL",5,5,"110.00")
        digest=self.rt.receipts.receive(identity=out.identity,symbol=self.sym,attempt_id="runner-final",observation=obs,authoritative_fill=True)
        for _ in range(3):self.assertEqual("APPLIED",self.rt.receipts.drain(digest))
        with self.engine.connect() as db:
            self.assertEqual("CLAIMED",db.execute(sa.select(self.rt._inbox.events.c.state).where(
                self.rt._inbox.events.c.identity==entry.identity)).scalar_one())
            self.assertEqual("NO_ORDER",db.execute(sa.select(self.rt._inbox.events.c.state).where(
                self.rt._inbox.events.c.identity==c.identity)).scalar_one())
            self.assertEqual(0,db.execute(sa.select(self.g.custody.c.holding).where(
                self.g.custody.c.market=="US",self.g.custody.c.symbol==self.sym)).scalar_one())
            self.assertCountEqual([(5,Decimal("522.50")),(5,Decimal("550.00"))],
                db.execute(sa.select(applications.c.applied_qty,applications.c.applied_notional)).all())
