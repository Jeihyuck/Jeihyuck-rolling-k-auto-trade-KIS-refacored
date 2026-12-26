"""Compose original native decisions, durable lanes and mandatory session fence."""
from dataclasses import replace
from datetime import date, timedelta
from decimal import Decimal
from unittest.mock import patch
import unittest
import sqlalchemy as sa
from trader.execution_state import SemanticActionIdentity
from trader.settlement.core import SettlementObservation, SettlementConflict
from trader.settlement.schema import metadata as settlement_md, applications
from trader.compact_core_v4.decision_events import Scope,Lane,DecisionEvent,DecisionWorkset,EventKind
from trader.compact_core_v4.completed_bars import CompletedBar,IncrementalBarWindow
from trader.compact_core_v4.shared_quotes import QuoteSnapshot
from trader.compact_core_v4.us_session_runtime import IsolatedUSSessionRuntime
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.compact_core_v4.reservation_gateway import IsolatedReservationGateway
from trader.compact_core_v4.buy_cash_gate import IsolatedBuyCashGate
from trader.us.infinite.config import InfiniteConfig
from trader.us.infinite.models import InfiniteState,PositionSnapshot,Status
from tests.compact_core_v4.test_us_hard_stop_protection import fixture as hard_fixture
import test_buy_cash_gate as cash_fixture
import test_us_verified_entry_policy as entry_fixture
import test_us_session_gate as session_fixture

at,plan=session_fixture.at,session_fixture.plan

def receipt(identity, client, broker, side, requested, total, price):
    return SettlementObservation("practice","US",identity.account_id,identity.trading_epoch_id,
        identity.strategy_owner,identity.lifecycle_id,client,identity.trade_date,"NASD",broker,
        side,requested,total,"KIS_ORDER_CUMULATIVE_ACTUAL",f"native-{side}-{total}","USD",Decimal(price))

def ack(runtime, identity, symbol, attempt, client, broker, side, authoritative=True):
    return runtime.receipts.bind_ack(side=side,identity=identity,symbol=symbol,attempt_id=attempt,
        client_key=client,broker_order_no=broker,exchange="NASD",proof_digest="original-"+broker,
        authoritative_ack=authoritative)


class MandatoryProtectionRuntime(unittest.TestCase):
    setUp=cash_fixture.BuyCashGateTest.setUp
    count=cash_fixture.BuyCashGateTest.count
    def tearDown(self):
        settlement_md.drop_all(self.engine)
        if hasattr(self,"runtime"):self.runtime.metadata.drop_all(self.engine)
        cash_fixture.BuyCashGateTest.tearDown(self)
    def start(self,day=date(2026,12,24)):
        self.us=Scope("US",self.scope.account,day,self.scope.epoch)
        with self.engine.begin() as c:
            c.execute(self.g.custody.update().where(self.g.custody.c.market=="US",self.g.custody.c.symbol=="A").values(holding=10,orderable=10))
            c.execute(self.g.binding.insert().values(market="US",account=self.account,epoch=self.us.epoch,owner="US_STANDARD",lifecycle="cycle",symbol="A"))
            c.execute(self.g.custody.insert().values(market="US",account=self.account,symbol="TQQQ",snapshot_id="snap",holding=29,orderable=29,uncertain=False))
            c.execute(self.g.binding.insert().values(market="US",account=self.account,epoch=self.us.epoch,owner="TQQQ_INFINITE",lifecycle="tqqq-life",symbol="TQQQ"))
        self.work=DecisionWorkset(self.us,frozenset({"A"}),frozenset({"TQQQ"}),frozenset({"B"}),frozenset({"B"}))
        self.now=at(12,19,day=day)
        self.runtime=self.reopen()
        self.runtime.metadata.create_all(self.engine)
        settlement_md.drop_all(self.engine);settlement_md.create_all(self.engine)
        self.runtime._inbox.initialize_pb1_symbols(self.work,capacity_per_symbol=4,term=1)
        for lane in (Lane.ENTRY,Lane.INFINITE_PROTECTION):self.runtime._inbox.initialize(self.us,lane,capacity=4,term=1)
    def reopen(self,owner="am"):
        return IsolatedUSSessionRuntime(gateway=self.g,cash_gate=self.buy,
            window=plan(self.us,owner,cutoff=at(15,40,day=self.us.trading_date) if owner=="afternoon" else None),
            workset=self.work,clock=lambda:self.now,writer_term=1)
    def put_hard(self):
        item,args=hard_fixture(self.us,93,symbol="A")
        # Original fixture has 10 ET observation; replay same signal at the
        # 12:55 tail with a fresh observation, no change in economics.
        e=replace(item.event,source_at=self.now,observed_at=self.now)
        self.assertEqual(("QUEUED",),self.runtime.offer_quote(replace(item.quote,event=e)))
        claim=self.runtime.claim_next(Lane.PB1_PROTECTION,term=1).claim
        args.pop("now")
        ident=SemanticActionIdentity("practice",self.account,"US",self.us.epoch,"US_STANDARD","cycle","SELL:HARD_STOP_FULL_EXIT",self.us.trading_date)
        res=dict(identity=ident,attempt_id="hard",client_order_key="hard-key",writer_term=1,
            custody_snapshot_id="snap",verified_fresh_custody=True)
        return claim,args,res
    def test_two_protective_native_decisions_during_held_entry_and_restart(self):
        self.start(); e=DecisionEvent(self.us,"B",EventKind.MINUTE_COMPLETED,"bars","g",1,self.now,self.now)
        b=CompletedBar(e,self.now-timedelta(minutes=1),Decimal(100),Decimal(101),Decimal(99),Decimal(100),10)
        w=IncrementalBarWindow(self.us,"B","bars","g",session_open=b.start);w.add(b)
        self.assertEqual(("QUEUED",),self.runtime.offer_bars([(b,w.snapshot())]))
        entry=self.runtime.claim_next(Lane.ENTRY,term=1);self.assertEqual("CLAIMED",entry.status)
        self.now=at(12,55);self.assertEqual("SESSION_FENCED",self.runtime.claim_next(Lane.ENTRY,term=1).status)
        self.assertEqual((),self.runtime.offer_bars([(b,w.snapshot())]))
        claim,args,r=self.put_hard()
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",self.runtime.reserve_hard_stop(claim,**args,**r).status)
        e=DecisionEvent(self.us,"TQQQ",EventKind.QUOTE,"ws","g",1,self.now,self.now)
        q=QuoteSnapshot(e,Decimal("53.245"),Decimal("53.24"),Decimal("53.25"))
        self.assertEqual(("QUEUED",),self.runtime.offer_quote(q))
        tq=self.runtime.claim_next(Lane.INFINITE_PROTECTION,term=1).claim
        native=dict(config=InfiniteConfig(),state=InfiniteState(cycle_id="tqqq-life",status=Status.ACTIVE,anchor_price=59.355,
            core_filled_notional=1470.045,cycle_age_trading_days=29,metadata={"units_used":6,"strategy_owner":"TQQQ_INFINITE","sleeve_id":"TQQQ_INFINITE"}),
            position=PositionSnapshot(qty=29,orderable_qty=29,average_price=50.691,price=53.245),authoritative_position=True,
            pending_buy=False,pending_sell=False,daily_filled_buy_notional=0.0,overlay={"market_state":"RISK_OFF","tqqq_context_quality":"ok"},
            trading_sessions=frozenset({self.us.trading_date}),entry_allowed=False,buy_multiplier=1.0,
            regime_reserve_permission=False,effective_regime_name="RISK_OFF",native_price_field="last")
        tid=SemanticActionIdentity("practice",self.account,"US",self.us.epoch,"TQQQ_INFINITE","tqqq-life","TAKE_PROFIT_TQQQ_INFINITE",self.us.trading_date)
        targs=dict(identity=tid,attempt_id="tq",client_order_key="tq-key",writer_term=1,custody_snapshot_id="snap",verified_fresh_custody=True)
        got=self.runtime.reserve_tqqq_tp(tq,native=native,verified_quote_owner=True,max_quote_age=timedelta(seconds=5),**targs)
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",got.status)
        self.engine.dispose();self.g=IsolatedReservationGateway(self.engine);self.buy=IsolatedBuyCashGate(self.g);self.runtime=self.reopen()
        with self.engine.connect() as c:
            rows=c.execute(sa.select(self.g.reservations.c.attempt_id,self.g.reservations.c.requested)).all()
        self.assertEqual({"hard":10,"tq":20},dict(rows))
        fake=FakeTransport("lost_ack")
        for a,sym in ((r,"A"),(targs,"TQQQ")):
            with self.assertRaises(SettlementConflict):
                ack(self.runtime,a["identity"],sym,a["attempt_id"],a["client_order_key"],sym+"-broker","SELL")
            p=self.runtime.arm_sell(identity=a["identity"],symbol=sym,attempt_id=a["attempt_id"],writer_term=1,custody_snapshot_id="snap",verified_fresh_quote=True)
            self.assertIsNotNone(p)
            self.assertEqual("FAKE_ACK_LOST",self.runtime.dispatch_sell_fake(p,fake,verified_fresh_quote=True))
            self.assertEqual("PERMIT_INVALID_OR_SPENT",self.runtime.dispatch_sell_fake(p,fake,verified_fresh_quote=True))
        self.assertEqual(["hard","tq"],fake.requests)
        self.now=at(13,0);self.assertEqual("SESSION_FENCED",self.runtime.claim_next(Lane.PB1_PROTECTION,term=1).status)
        # Lost ACK is not a fill; only an explicit original witness links it.
        for a,sym,qty,price in ((r,"A",10,"93"),(targs,"TQQQ",20,"53.24")):
            ident,attempt,client=a["identity"],a["attempt_id"],a["client_order_key"]
            broker=sym+"-broker"
            observation=receipt(ident,client,broker,"SELL",qty,1,price)
            with self.assertRaises(SettlementConflict):
                self.runtime.receipts.receive(identity=ident,symbol=sym,attempt_id=attempt,observation=observation,authoritative_fill=True)
            with self.assertRaises(SettlementConflict):
                ack(self.runtime,ident,sym,attempt,client,broker,"SELL",False)
            with self.assertRaises(SettlementConflict):
                ack(self.runtime,ident,sym,attempt,"different-client",broker,"SELL")
            with self.assertRaises(SettlementConflict):
                ack(self.runtime,ident,"B",attempt,client,broker,"SELL")
            self.assertEqual("ACK_BOUND_NO_DISPATCH",ack(self.runtime,ident,sym,attempt,client,broker,"SELL"))
            self.assertEqual("ACK_ALREADY_BOUND",ack(self.runtime,ident,sym,attempt,client,broker,"SELL"))
            # Pending partial then restart, exact replay, final cumulative.
            for n in (1,qty):
                obs=receipt(ident,client,broker,"SELL",qty,n,price)
                digest=self.runtime.receipts.receive(identity=ident,symbol=sym,attempt_id=attempt,observation=obs,authoritative_fill=True)
                self.engine.dispose();self.g=IsolatedReservationGateway(self.engine);self.buy=IsolatedBuyCashGate(self.g);self.runtime=self.reopen()
                self.assertEqual("APPLIED",self.runtime.receipts.drain(digest))
                self.assertEqual("APPLIED",self.runtime.receipts.drain(digest))
                self.assertEqual(digest,self.runtime.receipts.receive(identity=ident,symbol=sym,attempt_id=attempt,observation=obs,authoritative_fill=True))
        with self.engine.connect() as c:
            rows=c.execute(sa.select(self.g.custody.c.symbol,self.g.custody.c.holding).where(
                self.g.custody.c.market=="US",self.g.custody.c.symbol.in_(("A","TQQQ")))).all()
            self.assertEqual({"A":0,"TQQQ":9},dict(rows))
            self.assertCountEqual([(10,Decimal(930)),(20,Decimal("1064.8"))],c.execute(
                sa.select(applications.c.applied_qty,applications.c.applied_notional)).all())
        self.assertEqual(["hard","tq"],fake.requests)

    def test_close_during_semantic_reservation_rolls_back(self):
        self.start();self.now=at(12,55);claim,args,r=self.put_hard()
        original=self.g.reserve_sell
        def delay(*a,**kw):
            result=original(*a,**kw);self.now=at(13,0);return result
        with patch.object(self.g,"reserve_sell",side_effect=delay):
            self.assertEqual("US_SESSION_ADVISORY_FENCED",self.runtime.reserve_hard_stop(claim,**args,**r).status)
        self.assertEqual(0,self.count(self.g.reservations));self.assertEqual(0,self.count(self.g.actions))
        self.assertEqual(0,self.count(self.runtime._sell.outcomes))
        with self.engine.connect() as c:self.assertEqual("CLAIMED",c.execute(sa.select(self.runtime._inbox.events.c.state)).scalar_one())

    def test_unlinked_reservation_cannot_use_runtime_fence(self):
        self.start();identity=SemanticActionIdentity("practice",self.account,"US",self.us.epoch,"US_STANDARD","cycle","SELL:HARD_STOP_FULL_EXIT",self.us.trading_date)
        r=self.g.reserve_sell(scope=self.us,identity=identity,symbol="A",attempt_id="raw",client_order_key="raw",qty=1,writer_term=1,custody_snapshot_id="snap",verified_fresh_custody=True)
        self.assertEqual("RESERVED_NOT_DISPATCH_AUTHORIZED",r.status)
        self.assertIsNone(self.runtime.arm_sell(identity=identity,symbol="A",attempt_id="raw",writer_term=1,custody_snapshot_id="snap",verified_fresh_quote=True))
        self.assertEqual(0,self.count(self.g.dispatch_journal))
        with self.assertRaises(SettlementConflict):
            ack(self.runtime,identity,"A","raw","raw","raw-broker","SELL")
        self.assertEqual(0,self.count(self.g.ack_bindings))
        with self.assertRaises(SettlementConflict):self.runtime.receipts.drain("not-an-existing-receipt")

    def test_pm_retires_am_event_without_order_then_fresh_event(self):
        d=date(2026,12,23);self.start(d);self.now=at(12,55,day=d)
        e=DecisionEvent(self.us,"A",EventKind.QUOTE,"ws","g",1,self.now,self.now)
        q=QuoteSnapshot(e,Decimal(93),Decimal(93),Decimal("93.01"))
        self.assertEqual(("QUEUED",),self.runtime.offer_quote(q))
        old=self.runtime.claim_next(Lane.PB1_PROTECTION,term=1)
        self.assertEqual("CLAIMED",old.status)
        self.now=at(13,1,day=d);self.runtime=self.reopen("afternoon")
        self.assertFalse(self.runtime.takeover_lane(Lane.PB1_PROTECTION,prior_term=1,new_term=2,isolated_owner_stopped=False))
        self.assertTrue(self.runtime.takeover_lane(Lane.PB1_PROTECTION,prior_term=1,new_term=2,isolated_owner_stopped=True))
        self.assertEqual("PRIOR_SESSION_EXPIRED",self.runtime.claim_next(Lane.PB1_PROTECTION,term=2).status)
        self.assertFalse(self.runtime._inbox.finish(old.claim))
        with self.engine.connect() as c:self.assertEqual("SESSION_EXPIRED",c.execute(sa.select(self.runtime._inbox.events.c.state)).scalar_one())
        fresh=replace(q,event=replace(e,sequence=2,source_at=self.now,observed_at=self.now))
        self.assertEqual(("QUEUED",),self.runtime.offer_quote(fresh))
        self.assertEqual("CLAIMED",self.runtime.claim_next(Lane.PB1_PROTECTION,term=2).status)
        self.assertEqual(0,self.count(self.g.actions))

class MandatoryEntryRuntime(unittest.TestCase):
    setUp=entry_fixture.VerifiedPolicyEntry.setUp
    def tearDown(self):
        settlement_md.drop_all(self.engine)
        entry_fixture.VerifiedPolicyEntry.tearDown(self)
    make=entry_fixture.VerifiedPolicyEntry.make
    count=entry_fixture.VerifiedPolicyEntry.count
    def setup_runtime(self):
        self.make()
        work=DecisionWorkset(self.us,frozenset(),frozenset(),frozenset({self.symbol}),frozenset({self.symbol}))
        self.runtime=IsolatedUSSessionRuntime(gateway=self.g,cash_gate=self.buy,window=plan(self.us),
            workset=work,clock=lambda:self.now,writer_term=1)
        self.runtime.metadata.create_all(self.engine)
        settlement_md.drop_all(self.engine);settlement_md.create_all(self.engine)
        # Fixture created a claimed item; preserve exact replay, go through
        # the mandatory facade's claim route rather than use that claim.
        self.assertTrue(self.inbox.finish(self.claim,retry=True))
        self.claim=self.runtime.claim_next(Lane.ENTRY,term=1).claim
        self.inbox=self.runtime._inbox
        from tests.compact_core_v4.test_us_entry_advisory import PREP,THRESHOLDS
        self.inputs=dict(identity=SemanticActionIdentity("practice",self.account,"US",self.us.epoch,"US_STANDARD","newAMGN","ENTRY",self.us.trading_date),
            attempt_id="a",client_order_key="a",qty=2,limit_price=self.quote.ask,fee_buffer=Decimal(1),currency="USD",writer_term=1,
            cash_snapshot_id="cash",custody_snapshot_id="snap",verified_fresh_cash=True,quote=self.quote,style="ENTRY_PULLBACK",
            prep=PREP,thresholds=THRESHOLDS,verified_quote_owner=True,max_quote_age=timedelta(seconds=15))
    def test_native_policy_and_late_reservation_rollback(self):
        self.setup_runtime();original=self.buy.reserve_initial_buy
        self.assertEqual("US_RUNTIME_FENCED",self.runtime.reserve_verified_entry(self.claim,policy=self.policy,now=self.now,**self.inputs).status)
        self.assertEqual("US_PREP_ATR_EVIDENCE_UNPROVEN",self.runtime.reserve_verified_entry(self.claim,policy=self.policy|{"atr_selection":None},**self.inputs).status)
        start=self.now
        def delay(*a,**kw):
            result=original(*a,**kw);self.now=at(12,20);return result
        with patch.object(self.buy,"reserve_initial_buy",side_effect=delay):
            self.assertEqual("US_SESSION_ADVISORY_FENCED",self.runtime.reserve_verified_entry(self.claim,policy=self.policy,**self.inputs).status)
        self.assertEqual(0,self.count(self.buy.reserved));self.assertEqual(0,self.count(self.buy.slot_claims));self.assertEqual(0,self.count(self.g.actions))
        self.now=start
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.runtime.reserve_verified_entry(self.claim,policy=self.policy,**self.inputs).status)
        self.assertEqual(1,self.count(self.buy.reserved))

        from trader.compact_core_v4.us_entry_policy import evaluate_us_frozen_entry_policy
        from trader.compact_core_v4.buy_risk_preio import BuyRiskPreIOProof
        from trader.compact_core_v4.buy_cash_gate import _micros
        _,_,admission=evaluate_us_frozen_entry_policy(scope=self.us,symbol=self.symbol,
            style=self.inputs["style"],now=self.now,final_qty=self.inputs["qty"],**self.policy)
        with self.engine.connect() as c:
            rows=c.execute(sa.select(self.g.custody.c.symbol,self.g.custody.c.snapshot_id,
                self.g.custody.c.revision,self.g.custody.c.holding,self.g.custody.c.orderable).where(
                self.g.custody.c.market=="US",self.g.custody.c.account==self.account)).all()
            rev=c.execute(sa.select(self.buy.cash.c.revision).where(self.buy.cash.c.market=="US")).scalar_one()
        proof=BuyRiskPreIOProof(admission,rev,self.policy["holdings"],tuple(sorted(tuple(r) for r in rows)),
            2,_micros(self.inputs["limit_price"],"USD"),True,"fixture-final-policy",timedelta(seconds=15))
        args=dict(identity=self.inputs["identity"],symbol=self.symbol,attempt_id="a",writer_term=1,
            custody_snapshot_id="snap",cash_snapshot_id="cash",verified_fresh_quote=True,
            verified_entry_authorized=True,verified_fresh_cash=True,risk_proof=proof)
        self.assertIsNone(self.runtime.arm_buy(**args,risk_now=self.now))
        permit=self.runtime.arm_buy(**args);self.assertIsNotNone(permit)
        fake=FakeTransport()
        verified=dict(verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True,risk_proof=proof)
        self.assertEqual("FAKE_ACK_OBSERVED",self.runtime.dispatch_buy_fake(permit,fake,**verified))
        self.assertEqual("PERMIT_INVALID_OR_SPENT",self.runtime.dispatch_buy_fake(permit,fake,**verified))
        self.assertEqual(["a"],fake.requests)
        self.now=at(13,0)
        ident=self.inputs["identity"]
        with self.assertRaises(SettlementConflict):
            ack(self.runtime,ident,self.symbol,"a","a","buy-broker","SELL")
        with self.assertRaises(SettlementConflict):
            ack(self.runtime,replace(ident,trade_date=date(2026,12,23)),self.symbol,"a","a","buy-broker","BUY")
        self.assertEqual("BUY_ACK_BOUND_NO_DISPATCH",ack(self.runtime,ident,self.symbol,"a","a","buy-broker","BUY"))
        self.assertEqual("BUY_ACK_ALREADY_BOUND",ack(self.runtime,ident,self.symbol,"a","a","buy-broker","BUY"))
        for n in (1,2):
            obs=receipt(ident,"a","buy-broker","BUY",2,n,str(self.inputs["limit_price"]))
            d=self.runtime.receipts.receive(identity=ident,symbol=self.symbol,attempt_id="a",observation=obs,authoritative_fill=True)
            self.assertEqual("APPLIED",self.runtime.receipts.drain(d))
            self.assertEqual("APPLIED",self.runtime.receipts.drain(d))
        with self.engine.connect() as c:
            row=c.execute(sa.select(self.g.custody).where(self.g.custody.c.market=="US",self.g.custody.c.symbol==self.symbol)).mappings().one()
            self.assertEqual(2,row["holding"]);self.assertEqual(0,row["orderable"]);self.assertTrue(row["uncertain"])
            cash=c.execute(sa.select(self.buy.cash).where(self.buy.cash.c.market=="US")).mappings().one()
            self.assertTrue(cash["uncertain"])
        self.assertEqual(["a"],fake.requests)
