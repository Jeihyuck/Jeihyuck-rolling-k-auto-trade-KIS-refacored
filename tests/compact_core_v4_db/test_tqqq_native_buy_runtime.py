"""Existing TQQQ BUY proposal -> independent common account cash reserve."""
from dataclasses import replace
from datetime import date,timedelta
from decimal import Decimal
import unittest
from unittest.mock import patch
import sqlalchemy as sa
from trader.execution_state import SemanticActionIdentity
from trader.us.infinite.config import InfiniteConfig
from trader.us.infinite.models import InfiniteState,PositionSnapshot,Status
from trader.compact_core_v4.decision_events import Lane,DecisionWorkset
from trader.compact_core_v4.holding_ownership import verify_holdings,BrokerHolding,OwnershipWitness
from trader.compact_core_v4.native_ws_ingress import NativeSubscription
from trader.compact_core_v4.tqqq_native_buy import TQQQBuyWitness,witness_digest
from trader.compact_core_v4.buy_cash_gate import IsolatedSlotAdmission
from trader.compact_core_v4.buy_preio_fence import IsolatedBuyPreIOFence
from trader.compact_core_v4.preio_fence import FakeTransport
import test_us_session_runtime as us
import test_native_quote_runtime_bridge as source
import test_isolated_ws_supervisor as wire


class TQQQRuntime(source.BridgeFixture,unittest.TestCase):
    count=us.MandatoryProtectionRuntime.count
    def setUp(self):
        calendar=patch('trader.compact_core_v4.tqqq_native_buy.us_calendar_load_error',return_value=None)
        calendar.start();self.addCleanup(calendar.stop)
        us.MandatoryProtectionRuntime.setUp(self)
    start=us.MandatoryProtectionRuntime.start
    reopen=us.MandatoryProtectionRuntime.reopen
    def tearDown(self):
        self.wire_end();us.MandatoryProtectionRuntime.tearDown(self)

    def init(self,*,held=True,available="250",slot=False,hour=10,minute=15):
        self.start(day=date(2026,12,23));self.now=us.at(hour,minute,1,day=self.us.trading_date)
        self.newid="11111111-1111-4111-8111-111111111111"
        with self.engine.begin() as db:
            db.execute(self.buy.cash.update().where(self.buy.cash.c.market=="US").values(spendable_micros=int(Decimal(available)*1_000_000)))
            if not held:
                db.execute(self.g.custody.update().where(self.g.custody.c.market=="US",self.g.custody.c.symbol=="TQQQ").values(holding=0,orderable=0))
                db.execute(self.g.binding.delete().where(self.g.binding.c.market=="US",self.g.binding.c.owner=="TQQQ_INFINITE"))
                db.execute(self.g.binding.insert().values(market="US",account=self.account,epoch=self.us.epoch,owner="TQQQ_INFINITE",lifecycle=self.newid,symbol="TQQQ"))
            if slot:
                db.execute(self.buy.slot_budget.insert().values(market="US",account=self.account,epoch=self.us.epoch,digest="a"*64,capacity=1))
                db.execute(self.buy.slot_claims.insert().values(attempt_id="existing-pb1",market="US",account=self.account,epoch=self.us.epoch,digest="a"*64))
        if not held:
            self.work=DecisionWorkset(self.us,frozenset({"A"}),frozenset(),frozenset({"B"}),frozenset({"B"}),frozenset({"TQQQ"}))
            self.runtime=self.reopen()
        state=InfiniteState(cycle_id="tqqq-life",cycle_start_date=date(2026,12,1),status=Status.ACTIVE,
            core_filled_notional=1566,last_buy_date=date(2026,12,18),anchor_price=54,
            metadata={"last_buy_fill_price":54,"long_trend":"BULL"}) if held else InfiniteState()
        position=PositionSnapshot(29 if held else 0,29 if held else 0,54 if held else 0,53,"NASDAQ")
        overlay=dict(market_state="RISK_OFF" if held else "NORMAL",market_regime="DEFENSIVE" if held else "NORMAL",
            entry_can_proceed=True,exit_can_proceed=True,allow_new_buy=True,allow_add_to_existing=True,opening_buy_blocked=False,
            tqqq_context_quality="ok",qqq_completed_close=450,qqq_ma50=440,qqq_ma200=420,qqq_ma200_slope=.01,
            qqq_20d_return=.02,qqq_drawdown_252=-.05,qqq_realized_vol_20d=.2,qqq_trend_efficiency_20d=.6)
        self.w=TQQQBuyWitness(self.us,InfiniteConfig(),state,position,overlay,False,False,Decimal(0),Decimal(0),Decimal(available),
            "cash","snap",self.now,"",True)
        self.w=replace(self.w,native_source_digest=witness_digest(self.w))
        self.h=verify_holdings(scope=self.us,broker_rows=(BrokerHolding(self.us,"TQQQ",29,29),) if held else (),
            ledger_rows=(OwnershipWitness(self.us,"TQQQ","TQQQ_INFINITE","tqqq-life",29),) if held else (),
            broker_snapshot_complete=True,ledger_scope_verified=True)
        self.wire_start(self.runtime,[NativeSubscription("TQQQ","NASDAQ")])

    def claim(self,price="53"):
        frame=wire.trade(("HDFSCNT0","DNASTQQQ")).replace("203.5",price).replace("203.4",str(Decimal(price)-Decimal(".01"))).replace("203.6",str(Decimal(price)+Decimal(".01")))
        self.assertEqual(1,self.receive(frame).queued);self.assertEqual("QUEUED",self.bridge.dispatch_one("TQQQ"))
        c=self.bridge.claim_protection(Lane.INFINITE_PROTECTION,term=1)
        self.assertEqual("CLAIMED",c.status);return c.claim

    def reserve(self,c,attempt="tq"):
        return self.runtime.reserve_tqqq_buy(c,attempt_id=attempt,writer_term=1,witness=self.w,holdings=self.h,fee_buffer=Decimal(".10"),
            max_quote_age=timedelta(seconds=5),max_cash_age=timedelta(seconds=20),native_price_field="last",verified_quote_owner=True,
            new_cycle_id=self.newid if self.w.state.cycle_id is None else None)

    def test_protection_day_tqqq_buy_fenced_at_reserve_arm_and_final_send(self):
        from trader.compact_core_v4.us_session_runtime import IsolatedUSSessionRuntime
        from trader.compact_core_v4.tqqq_native_buy import propose_tqqq_native_buy
        from test_us_protection_day import protection_window
        self.init(slot=True)
        legacy=self.runtime
        protection=IsolatedUSSessionRuntime(gateway=self.g,cash_gate=self.buy,
            window=protection_window(self.us),workset=self.work,clock=lambda:self.now,writer_term=1)
        c=self.claim()
        self.runtime=protection
        self.assertEqual("TQQQ_NATIVE_BUY_RUNTIME_FENCED",self.reserve(c).status)
        # Verified native proposal cannot bypass the lower durable handoff.
        proposal=propose_tqqq_native_buy(c.item,scope=self.us,now=self.now,holdings=self.h,
            witness=self.w,fee_buffer=Decimal(".10"),max_quote_age=timedelta(seconds=5),
            max_cash_age=timedelta(seconds=20),native_price_field="last",verified_quote_owner=True)
        p=proposal.proof; self.assertIsNotNone(p)
        with patch.object(protection._native_quote_fence,"current",return_value=True):
            got=protection._buy.reserve_then_complete(c,identity=p.identity,attempt_id="blocked",
                client_order_key="blocked",qty=p.qty,limit_price=Decimal(p.price_micros)/1_000_000,
                fee_buffer=Decimal(".10"),currency="USD",writer_term=1,
                cash_snapshot_id=p.cash_snapshot_id,custody_snapshot_id=p.custody_snapshot_id,
                verified_fresh_cash=True,verified_entry_authorized=True,_native_evidence=p.payload()["digest"],_tqqq_buy=p)
        self.assertEqual("US_SESSION_ADVISORY_FENCED",got.status)
        self.assertEqual(0,self.count(self.buy.reserved))
        self.runtime=legacy
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(c).status)
        ident=p.identity
        arm=dict(identity=ident,symbol="TQQQ",attempt_id="tq",writer_term=1,cash_snapshot_id="cash",
            custody_snapshot_id="snap",verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True)
        self.assertIsNone(protection.arm_buy(**arm))
        self.assertEqual(0,self.count(self.g.dispatch_journal))
        permit=legacy.arm_buy(**arm);self.assertIsNotNone(permit)
        fake=FakeTransport()
        # Simulate a stale permit presented at a protection-only boundary;
        # final guard must not rely on the earlier BUY grant.
        with patch.object(legacy._buy_fence,"_session",protection._gate):
            status=legacy.dispatch_buy_fake(permit,fake,verified_fresh_quote=True,
                      verified_entry_authorized=True,verified_fresh_cash=True)
        self.assertEqual("FINAL_US_SESSION_FENCED",status)
        self.assertEqual([],fake.requests)
        self.assertEqual("PERMIT_INVALID_OR_SPENT",legacy.dispatch_buy_fake(permit,fake,
            verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True))

    def test_existing_cycle_fast_dip_shared_cash_daily_unique_and_no_pb1_slot(self):
        self.init(slot=True)
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(self.claim()).status)
        with self.engine.connect() as db:
            r=db.execute(sa.select(self.buy.reserved).where(self.buy.reserved.c.attempt_id=="tq")).mappings().one()
            self.assertEqual((4,212100000,"TQQQ_INF_V3:tqqq-life:2026-12-23:BUY"),(r["qty"],r["reserved_micros"],r["client_key"]))
            self.assertEqual("FAST_DIP_ADD_BUY",r["native_tqqq_buy_proof"]["data"]["reason"])
            self.assertEqual(self.us.trading_date,r["infinite_trade_date"])
        self.assertEqual(1,self.count(self.buy.slot_claims))
        self.assertEqual("TQQQ_DAILY_BUY_RESERVED",self.reserve(self.claim(),"duplicate").status)
        self.assertEqual(1,self.count(self.buy.reserved))
        ident=SemanticActionIdentity("practice",self.account,"US",self.us.epoch,"TQQQ_INFINITE","tqqq-life","TQQQ_INFINITE_BUY",self.us.trading_date,action_instance=self.us.trading_date.isoformat())
        arm=dict(identity=ident,symbol="TQQQ",attempt_id="tq",writer_term=1,cash_snapshot_id="cash",
            custody_snapshot_id="snap",verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True)
        self.assertIsNone(IsolatedBuyPreIOFence(self.buy).arm(scope=self.us,**arm))
        permit=self.runtime.arm_buy(**arm);self.assertIsNotNone(permit)
        fake=FakeTransport();self.assertEqual("FAKE_ACK_OBSERVED",self.runtime.dispatch_buy_fake(permit,fake,verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True))
        self.assertEqual(["tq"],fake.requests)

    def test_initial_cycle_zero_custody_uses_same_cash_once_and_fake_send(self):
        self.init(held=False)
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(self.claim()).status)
        with self.engine.connect() as db:
            r=db.execute(sa.select(self.buy.reserved).where(self.buy.reserved.c.attempt_id=="tq")).mappings().one()
        self.assertEqual((3,159100000),(r["qty"],r["reserved_micros"]))
        self.assertEqual(self.newid,r["native_tqqq_buy_proof"]["data"]["cycle_after"]["cycle_id"])
        ident=SemanticActionIdentity("practice",self.account,"US",self.us.epoch,"TQQQ_INFINITE",self.newid,"TQQQ_INFINITE_BUY",self.us.trading_date,action_instance=self.us.trading_date.isoformat())
        arm=dict(identity=ident,symbol="TQQQ",attempt_id="tq",writer_term=1,cash_snapshot_id="cash",
            custody_snapshot_id="snap",verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True)
        self.assertIsNone(IsolatedBuyPreIOFence(self.buy).arm(scope=self.us,**arm))
        p=self.runtime.arm_buy(**arm);self.assertIsNotNone(p)
        fake=FakeTransport("lost_ack");self.assertEqual("FAKE_ACK_LOST",self.runtime.dispatch_buy_fake(p,fake,verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True))
        self.assertEqual(["tq"],fake.requests);self.assertIsNone(self.runtime.arm_buy(**arm))
        self.assertEqual(1,self.count(self.g.dispatch_journal))

    def arm_inputs(self,attempt="tq"):
        ident=SemanticActionIdentity("practice",self.account,"US",self.us.epoch,"TQQQ_INFINITE","tqqq-life","TQQQ_INFINITE_BUY",self.us.trading_date,action_instance=self.us.trading_date.isoformat())
        return dict(identity=ident,symbol="TQQQ",attempt_id=attempt,writer_term=1,cash_snapshot_id="cash",
            custody_snapshot_id="snap",verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True)

    def test_tqqq_final_native_generation_disconnected_no_fake_request(self):
        self.init();self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(self.claim()).status)
        p=self.runtime.arm_buy(**self.arm_inputs());self.assertIsNotNone(p)
        self.s.gate.quarantine(self.s.owner);fake=FakeTransport()
        self.assertEqual("FINAL_PREIO_FENCED",self.runtime.dispatch_buy_fake(p,fake,verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True))
        self.assertEqual([],fake.requests)

    def test_existing_tqqq_partial_final_atomic_cycle_and_replay(self):
        from trader.compact_core_v4 import tqqq_cycle_settlement as st
        self.init();self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(self.claim()).status)
        arm=self.arm_inputs();ident=arm["identity"];permit=self.runtime.arm_buy(**arm);self.assertIsNotNone(permit)
        fake=FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",self.runtime.dispatch_buy_fake(permit,fake,verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True))
        client="TQQQ_INF_V3:tqqq-life:2026-12-23:BUY";broker="000123"
        self.assertEqual("BUY_ACK_BOUND_NO_DISPATCH",us.ack(self.runtime,ident,"TQQQ","tq",client,broker,"BUY"))
        partial=us.receipt(ident,client,broker,"BUY",4,2,"52.9")
        d1=self.runtime.receipts.receive(identity=ident,symbol="TQQQ",attempt_id="tq",observation=partial,authoritative_fill=True)
        real=st.advance_tqqq_cycle
        def fail(*args,**kw):real(*args,**kw);raise RuntimeError("fixture atomic rollback")
        with patch.object(st,"advance_tqqq_cycle",side_effect=fail):
            with self.assertRaises(RuntimeError):self.runtime.receipts.drain(d1)
        self.assertEqual(0,self.count(self.buy.tqqq_cycle_state))
        with self.engine.connect() as db:
            r=db.execute(sa.select(self.buy.reserved).where(self.buy.reserved.c.attempt_id=="tq")).mappings().one()
            self.assertEqual(0,r["filled_qty"])
        self.assertEqual("APPLIED",self.runtime.receipts.drain(d1))
        with self.engine.connect() as db:
            r=db.execute(sa.select(self.buy.tqqq_cycle_state)).mappings().one()
            self.assertEqual((2,105800000,1671800000,31),(r["filled_qty"],r["filled_cost_micros"],r["core_micros"],r["holding"]))
        self.runtime=self.reopen()
        final=us.receipt(ident,client,broker,"BUY",4,4,"52.95")
        d2=self.runtime.receipts.receive(identity=ident,symbol="TQQQ",attempt_id="tq",observation=final,authoritative_fill=True)
        self.assertEqual("APPLIED",self.runtime.receipts.drain(d2))
        for _ in range(3):self.assertEqual("APPLIED",self.runtime.receipts.drain(d2))
        with self.engine.connect() as db:
            r=db.execute(sa.select(self.buy.tqqq_cycle_state)).mappings().one()
            self.assertEqual((4,211800000,1777800000,0,33,True,False),(r["filled_qty"],r["filled_cost_micros"],r["core_micros"],r["reserve_micros"],r["holding"],r["fill_complete"],r["custody_proven"]))
            self.assertEqual([106000000,2],r["state"]["metadata"]["last_buy_attributed_delta_ratio"])
            self.assertEqual(53.0,r["state"]["metadata"]["last_buy_fill_price"])
            self.assertEqual("UNKNOWN_KIS_ORDER_CUMULATIVE",r["state"]["metadata"]["broker_execution_time_status"])
            self.assertEqual(r["state_digest"],st.state_digest(r))

    def test_next_native_tqqq_buy_requires_exact_prior_balance_cash_and_state(self):
        from trader.compact_core_v4.tqqq_custody_activation import TQQQBalanceWitness,balance_digest
        from trader.compact_core_v4.buy_cash_refresh import TerminalBuyCashProof
        self.init(available="1000");self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(self.claim()).status)
        arm=self.arm_inputs();ident=arm["identity"];p=self.runtime.arm_buy(**arm);self.assertIsNotNone(p)
        self.assertEqual("FAKE_ACK_OBSERVED",self.runtime.dispatch_buy_fake(p,FakeTransport(),verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True))
        client="TQQQ_INF_V3:tqqq-life:2026-12-23:BUY";broker="000123"
        self.assertEqual("BUY_ACK_BOUND_NO_DISPATCH",us.ack(self.runtime,ident,"TQQQ","tq",client,broker,"BUY"))
        obs=us.receipt(ident,client,broker,"BUY",4,4,"52.95")
        d=self.runtime.receipts.receive(identity=ident,symbol="TQQQ",attempt_id="tq",observation=obs,authoritative_fill=True)
        self.assertEqual("APPLIED",self.runtime.receipts.drain(d))
        with self.engine.connect() as db:
            cash=db.execute(sa.select(self.buy.cash).where(self.buy.cash.c.market=="US")).mappings().one()
            custody=db.execute(sa.select(self.g.custody).where(self.g.custody.c.market=="US",self.g.custody.c.symbol=="TQQQ")).mappings().one()
        balance=TQQQBalanceWitness(self.us,"tqqq-life","snap","snap2",custody["revision"],33,33,Decimal("53.87"),"",True)
        balance=replace(balance,source_digest=balance_digest(balance))
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",self.runtime.refresh_tqqq_custody(witness=balance,writer_term=1))
        cashproof=TerminalBuyCashProof("cash","cash2",cash["revision"],1,broker,"NASD","USD",Decimal("211.8"),Decimal(".05"),Decimal("788.15"),"fixture-native-cash",True,True)
        self.assertEqual("CASH_REFRESHED_FULL_BUY_NO_ORDER_AUTHORITY",self.runtime.refresh_buy_cash(identity=ident,symbol="TQQQ",attempt_id="tq",client_key=client,proof=cashproof))
        with self.engine.connect() as db:row=db.execute(sa.select(self.buy.tqqq_cycle_state)).mappings().one()
        prior_digest=row["state_digest"];old_state=row["state"]
        self.assertTrue(self.s.stop())
        from trader.compact_core_v4.decision_events import Scope
        self.us=Scope("US",self.us.account,date(2026,12,24),self.us.epoch);self.now=us.at(10,15,1,day=self.us.trading_date)
        self.work=DecisionWorkset(self.us,frozenset({"A"}),frozenset({"TQQQ"}),frozenset({"B"}),frozenset({"B"}))
        self.runtime=self.reopen();self.runtime._inbox.initialize_pb1_symbols(self.work,capacity_per_symbol=4,term=1)
        for lane in (Lane.ENTRY,Lane.INFINITE_PROTECTION):self.runtime._inbox.initialize(self.us,lane,capacity=4,term=1)
        state=InfiniteState(cycle_id="tqqq-life",cycle_start_date=date(2026,12,1),status=Status.ACTIVE,
            core_filled_notional=float(old_state["core_filled_notional"]),reserve_filled_notional=float(old_state["reserve_filled_notional"]),
            last_buy_date=date.fromisoformat(old_state["last_buy_date"]),anchor_price=old_state["anchor_price"],metadata=old_state["metadata"])
        self.w=TQQQBuyWitness(self.us,InfiniteConfig(),state,PositionSnapshot(33,33,53.87,52,"NASDAQ"),self.w.overlay,False,False,
            Decimal(0),Decimal(0),Decimal("788.15"),"cash2","snap2",self.now,"",True)
        self.w=replace(self.w,native_source_digest=witness_digest(self.w));self.h=verify_holdings(scope=self.us,
            broker_rows=(BrokerHolding(self.us,"TQQQ",33,33),),ledger_rows=(OwnershipWitness(self.us,"TQQQ","TQQQ_INFINITE","tqqq-life",33),),
            broker_snapshot_complete=True,ledger_scope_verified=True)
        self.wire_start(self.runtime,[NativeSubscription("TQQQ","NASDAQ")],term=2)
        claim=self.claim("52");good=self.w
        self.w=replace(good,state=replace(good.state,metadata={**good.state.metadata,"last_buy_fill_price":60}))
        self.w=replace(self.w,native_source_digest=witness_digest(self.w))
        self.assertEqual("TQQQ_PREVIOUS_NATIVE_BUY_SETTLEMENT_REQUIRED",self.reserve(claim,"tq2").status)
        self.w=good;self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(claim,"tq2").status)
        with self.engine.connect() as db:r=db.execute(sa.select(self.buy.reserved).where(self.buy.reserved.c.attempt_id=="tq2")).mappings().one()
        self.assertEqual(prior_digest,r["native_tqqq_buy_proof"]["data"]["prior_state_digest"])
        arm=self.arm_inputs("tq2")|dict(cash_snapshot_id="cash2",custody_snapshot_id="snap2")
        p=self.runtime.arm_buy(**arm);self.assertIsNotNone(p)
        self.assertEqual("FAKE_ACK_OBSERVED",self.runtime.dispatch_buy_fake(p,FakeTransport(),verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True))
        client2="TQQQ_INF_V3:tqqq-life:2026-12-24:BUY";broker2="000125";ident2=arm["identity"]
        self.assertEqual("BUY_ACK_BOUND_NO_DISPATCH",us.ack(self.runtime,ident2,"TQQQ","tq2",client2,broker2,"BUY"))
        obs2=us.receipt(ident2,client2,broker2,"BUY",4,4,"51.9")
        d2=self.runtime.receipts.receive(identity=ident2,symbol="TQQQ",attempt_id="tq2",observation=obs2,authoritative_fill=True)
        self.assertEqual("APPLIED",self.runtime.receipts.drain(d2))
        with self.engine.connect() as db:row2=db.execute(sa.select(self.buy.tqqq_cycle_state)).mappings().one()
        self.assertEqual(("tq2",37,1985400000),(row2["attempt_id"],row2["holding"],row2["core_micros"]))

    def test_new_tqqq_cycle_activates_only_on_original_balance_and_exact_cash_release(self):
        self.init(held=False);self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(self.claim()).status)
        ident=SemanticActionIdentity("practice",self.account,"US",self.us.epoch,"TQQQ_INFINITE",self.newid,"TQQQ_INFINITE_BUY",self.us.trading_date,action_instance=self.us.trading_date.isoformat())
        arm=self.arm_inputs();arm["identity"]=ident;p=self.runtime.arm_buy(**arm);self.assertIsNotNone(p)
        self.assertEqual("FAKE_ACK_OBSERVED",self.runtime.dispatch_buy_fake(p,FakeTransport(),verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True))
        client=f"TQQQ_INF_V3:{self.newid}:2026-12-23:BUY";broker="000124"
        self.assertEqual("BUY_ACK_BOUND_NO_DISPATCH",us.ack(self.runtime,ident,"TQQQ","tq",client,broker,"BUY"))
        partial=us.receipt(ident,client,broker,"BUY",3,1,"52.8")
        final=us.receipt(ident,client,broker,"BUY",3,3,"52.9")
        for obs in (partial,final):
            digest=self.runtime.receipts.receive(identity=ident,symbol="TQQQ",attempt_id="tq",observation=obs,authoritative_fill=True)
            self.assertEqual("APPLIED",self.runtime.receipts.drain(digest))
        with self.engine.connect() as db:
            r=db.execute(sa.select(self.buy.tqqq_cycle_state)).mappings().one()
            self.assertEqual((3,158700000,3,"READY",False),(r["filled_qty"],r["core_micros"],r["holding"],r["state"]["status"],r["custody_proven"]))
            self.assertEqual(52.8,r["state"]["anchor_price"])
            self.assertTrue(r["state"]["metadata"]["ready_activation_pending_broker_balance"])
            cash=db.execute(sa.select(self.buy.cash).where(self.buy.cash.c.market=="US")).mappings().one()
            custody=db.execute(sa.select(self.g.custody).where(self.g.custody.c.market=="US",self.g.custody.c.symbol=="TQQQ")).mappings().one()
        from trader.compact_core_v4.tqqq_custody_activation import TQQQBalanceWitness,balance_digest
        from trader.compact_core_v4.buy_cash_refresh import TerminalBuyCashProof
        witness=TQQQBalanceWitness(self.us,self.newid,"snap","fresh-custody",custody["revision"],3,3,Decimal("52.9"),"",True)
        witness=replace(witness,source_digest=balance_digest(witness))
        self.assertEqual("TQQQ_ORIGINAL_BALANCE_UNPROVEN",self.runtime.refresh_tqqq_custody(witness=replace(witness,source_digest="wrong"),writer_term=1))
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",self.runtime.refresh_tqqq_custody(witness=witness,writer_term=1))
        proof=TerminalBuyCashProof("cash","cash-fresh",cash["revision"],1,broker,"NASD","USD",Decimal("158.7"),Decimal(".05"),Decimal("91.25"),"fixture-native-cash",True,True)
        with self.engine.begin() as db:
            t=self.buy.tqqq_cycle_state;good=db.execute(sa.select(t.c.state_digest)).scalar_one()
            db.execute(t.update().values(state_digest="bad"))
        self.assertEqual("TQQQ_CYCLE_FILL_ACCOUNTING_UNPROVEN",self.runtime.refresh_buy_cash(identity=ident,symbol="TQQQ",attempt_id="tq",client_key=client,proof=proof))
        with self.engine.begin() as db:db.execute(t.update().values(state_digest=good))
        self.assertEqual("CASH_REFRESHED_FULL_BUY_NO_ORDER_AUTHORITY",self.runtime.refresh_buy_cash(identity=ident,symbol="TQQQ",attempt_id="tq",client_key=client,proof=proof))
        with self.engine.connect() as db:
            r=db.execute(sa.select(self.buy.tqqq_cycle_state)).mappings().one()
            cash=db.execute(sa.select(self.buy.cash).where(self.buy.cash.c.market=="US")).mappings().one()
            reserved=db.execute(sa.select(self.buy.reserved).where(self.buy.reserved.c.attempt_id=="tq")).mappings().one()
        self.assertEqual(("ACTIVE",True,"CURRENT_CYCLE_KIS_ACTUAL_FILL_AND_BROKER_BALANCE"),(r["state"]["status"],r["custody_proven"],r["state"]["metadata"]["ready_activation_proof"]))
        self.assertEqual((91250000,True),(cash["spendable_micros"],reserved["terminal"]))

    def test_tqqq_dedicated_native_buy_not_blocked_by_pb1_cutoff(self):
        self.init(hour=12,minute=30)
        self.assertEqual("SESSION_FENCED",self.runtime.claim_next(Lane.ENTRY,term=1).status)
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(self.claim()).status)
        p=self.runtime.arm_buy(**self.arm_inputs());self.assertIsNotNone(p)
        fake=FakeTransport()
        self.assertEqual("FAKE_ACK_OBSERVED",self.runtime.dispatch_buy_fake(p,fake,verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True))
        self.assertEqual(["tq"],fake.requests)

    def test_tqqq_cash_change_after_arm_blocks_final(self):
        self.init();self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(self.claim()).status)
        p=self.runtime.arm_buy(**self.arm_inputs());self.assertIsNotNone(p)
        with self.engine.begin() as db:db.execute(self.buy.cash.update().where(self.buy.cash.c.market=="US").values(snapshot_id="changed"))
        fake=FakeTransport()
        self.assertEqual("FINAL_PREIO_FENCED",self.runtime.dispatch_buy_fake(p,fake,verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True))
        self.assertEqual([],fake.requests)

    def test_tqqq_native_proof_tamper_blocks_arm(self):
        self.init();self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(self.claim()).status)
        with self.engine.begin() as db:
            r=db.execute(sa.select(self.buy.reserved).where(self.buy.reserved.c.attempt_id=="tq")).mappings().one()
            proof=r["native_tqqq_buy_proof"];proof["data"]["qty"]=100
            db.execute(self.buy.reserved.update().where(self.buy.reserved.c.attempt_id=="tq").values(native_tqqq_buy_proof=proof))
        self.assertIsNone(self.runtime.arm_buy(**self.arm_inputs()))
        self.assertEqual(0,self.count(self.g.dispatch_journal))

    def test_tqqq_reservation_does_not_prevent_initial_pb1_slot_budget(self):
        self.init(available="1000")
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(self.claim()).status)
        ident=SemanticActionIdentity("practice",self.account,"US",self.us.epoch,"US_STANDARD","newB","ENTRY",self.us.trading_date)
        self.assertEqual("CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.buy.reserve_initial_buy(scope=self.us,identity=ident,symbol="B",
            attempt_id="pb1",client_order_key="pb1-key",qty=3,limit_price=Decimal("20"),fee_buffer=Decimal(0),currency="USD",
            writer_term=1,cash_snapshot_id="cash",custody_snapshot_id="snap",verified_fresh_cash=True,verified_entry_authorized=True,
            _slot_admission=IsolatedSlotAdmission(self.us,"a"*64,1)).status)
        self.assertEqual((2,1),(self.count(self.buy.reserved),self.count(self.buy.slot_claims)))

    def test_tqqq_generation_loss_during_cash_reservation_rolls_back(self):
        self.init();claim=self.claim();original=self.buy.reserve_initial_buy
        def after_reservation(**kw):
            result=original(**kw);self.assertEqual("CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",result.status)
            self.s.gate.quarantine(self.s.owner);return result
        with patch.object(self.buy,"reserve_initial_buy",side_effect=after_reservation):
            self.assertEqual("NATIVE_QUOTE_GENERATION_FENCED",self.reserve(claim).status)
        self.assertEqual((0,0),(self.count(self.buy.reserved),self.count(self.runtime._buy.outcomes)))

    def test_shared_cash_standard_buy_cannot_spend_tqqq_reserved_money(self):
        self.init()
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(self.claim()).status)
        ident=SemanticActionIdentity("practice",self.account,"US",self.us.epoch,"US_STANDARD","newB","ENTRY",self.us.trading_date)
        self.assertEqual("INSUFFICIENT_UNRESERVED_CASH",self.buy.reserve_initial_buy(scope=self.us,identity=ident,symbol="B",
            attempt_id="pb1",client_order_key="pb1-key",qty=3,limit_price=Decimal("20"),fee_buffer=Decimal(0),currency="USD",
            writer_term=1,cash_snapshot_id="cash",custody_snapshot_id="snap",verified_fresh_cash=True,verified_entry_authorized=True).status)
        self.assertEqual(1,self.count(self.buy.reserved))

    def test_post_tp1_native_balance_refresh_preserves_buy_cost_and_stage(self):
        from trader.compact_core_v4.tqqq_custody_activation import TQQQBalanceWitness,balance_digest
        from trader.compact_core_v4.buy_cash_refresh import TerminalBuyCashProof
        from trader.compact_core_v4.tqqq_cycle_settlement import state_digest
        self.init(available="1000");self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(self.claim()).status)
        arm=self.arm_inputs();ident=arm["identity"];p=self.runtime.arm_buy(**arm);self.assertIsNotNone(p)
        self.assertEqual("FAKE_ACK_OBSERVED",self.runtime.dispatch_buy_fake(p,FakeTransport(),verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True))
        client="TQQQ_INF_V3:tqqq-life:2026-12-23:BUY";broker="000562"
        self.assertEqual("BUY_ACK_BOUND_NO_DISPATCH",us.ack(self.runtime,ident,"TQQQ","tq",client,broker,"BUY"))
        obs=us.receipt(ident,client,broker,"BUY",4,4,"52.95")
        d=self.runtime.receipts.receive(identity=ident,symbol="TQQQ",attempt_id="tq",observation=obs,authoritative_fill=True)
        self.assertEqual("APPLIED",self.runtime.receipts.drain(d))
        with self.engine.connect() as db:
            cash=db.execute(sa.select(self.buy.cash).where(self.buy.cash.c.market=="US")).mappings().one()
            custody=db.execute(sa.select(self.g.custody).where(self.g.custody.c.market=="US",self.g.custody.c.symbol=="TQQQ")).mappings().one()
        bal=TQQQBalanceWitness(self.us,"tqqq-life","snap","snap2",custody["revision"],33,33,Decimal("53.87"),"",True)
        bal=replace(bal,source_digest=balance_digest(bal))
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",self.runtime.refresh_tqqq_custody(witness=bal,writer_term=1))
        cashproof=TerminalBuyCashProof("cash","cash2",cash["revision"],1,broker,"NASD","USD",Decimal("211.8"),Decimal(".05"),Decimal("788.15"),"fixture-native-cash",True,True)
        self.assertEqual("CASH_REFRESHED_FULL_BUY_NO_ORDER_AUTHORITY",self.runtime.refresh_buy_cash(identity=ident,symbol="TQQQ",attempt_id="tq",client_key=client,proof=cashproof))
        with self.engine.connect() as db:before=db.execute(sa.select(self.buy.tqqq_cycle_state)).mappings().one()
        st=InfiniteState(cycle_id="tqqq-life",cycle_start_date=date(2026,12,1),status=Status.ACTIVE,core_filled_notional=float(before["state"]["core_filled_notional"]),
            last_buy_date=self.us.trading_date,anchor_price=before["state"]["anchor_price"],cycle_age_trading_days=29,metadata={**before["state"]["metadata"],"units_used":6})
        self.now+=timedelta(seconds=1)
        h=verify_holdings(scope=self.us,broker_rows=(BrokerHolding(self.us,"TQQQ",33,33),),
            ledger_rows=(OwnershipWitness(self.us,"TQQQ","TQQQ_INFINITE","tqqq-life",33),),broker_snapshot_complete=True,ledger_scope_verified=True)
        native=dict(config=InfiniteConfig(),state=st,position=PositionSnapshot(33,33,53.87,58),authoritative_position=True,
            pending_buy=False,pending_sell=False,daily_filled_buy_notional=211.8,overlay={"market_state":"RISK_OFF","tqqq_context_quality":"ok"},
            trading_sessions=frozenset({self.us.trading_date}),entry_allowed=False,buy_multiplier=1.,regime_reserve_permission=False,
            effective_regime_name="RISK_OFF",native_price_field="last")
        out=self.runtime.reserve_tqqq_native_tp(self.claim("58"),native=native,holdings=h,verified_quote_owner=True,
            max_quote_age=timedelta(seconds=5),attempt_id="post-tp1",writer_term=1,custody_snapshot_id="snap2",verified_fresh_custody=True)
        self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",23),(out.status,out.qty))
        arm=self.runtime.arm_sell(identity=out.identity,symbol="TQQQ",attempt_id="post-tp1",writer_term=1,custody_snapshot_id="snap2",verified_fresh_quote=True)
        self.assertIsNotNone(arm);self.assertEqual("FAKE_ACK_LOST",self.runtime.dispatch_sell_fake(arm,FakeTransport("lost_ack"),verified_fresh_quote=True))
        sell_client="TQQQ_INF_V3:tqqq-life:2026-12-23:TP1_DEFENSE";sell_broker="000563"
        self.assertEqual("ACK_BOUND_NO_DISPATCH",us.ack(self.runtime,out.identity,"TQQQ","post-tp1",sell_client,sell_broker,"SELL"))
        d=self.runtime.receipts.receive(identity=out.identity,symbol="TQQQ",attempt_id="post-tp1",
            observation=us.receipt(out.identity,sell_client,sell_broker,"SELL",23,23,"57.99"),authoritative_fill=True)
        self.assertEqual("APPLIED",self.runtime.receipts.drain(d))
        with self.engine.connect() as db:
            custody=db.execute(sa.select(self.g.custody).where(self.g.custody.c.market=="US",self.g.custody.c.symbol=="TQQQ")).mappings().one()
        bal=TQQQBalanceWitness(self.us,"tqqq-life","snap2","snap3",custody["revision"],10,10,Decimal("53.87"),"",True)
        bal=replace(bal,source_digest=balance_digest(bal))
        stage=self.g.tqqq_exit_proofs
        with self.engine.begin() as db:
            old=db.execute(sa.select(stage.c.proof_digest).where(stage.c.attempt_id=="post-tp1")).scalar_one()
            db.execute(stage.update().where(stage.c.attempt_id=="post-tp1").values(proof_digest="0"*64))
        self.assertEqual("TQQQ_ATTRIBUTED_FILL_CUSTODY_UNPROVEN",self.runtime.refresh_tqqq_custody(witness=bal,writer_term=1))
        with self.engine.begin() as db:db.execute(stage.update().where(stage.c.attempt_id=="post-tp1").values(proof_digest=old))
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",self.runtime.refresh_tqqq_custody(witness=bal,writer_term=1))
        with self.engine.connect() as db:after=db.execute(sa.select(self.buy.tqqq_cycle_state)).mappings().one()
        self.assertEqual((10,4,211800000,before["core_micros"],"TP1_DEFENSE_FILLED"),(after["holding"],after["filled_qty"],
            after["filled_cost_micros"],after["core_micros"],after["state"]["metadata"]["profit_stage"]))
        self.assertEqual(after["state_digest"],state_digest(after));self.assertEqual("snap3",after["state"]["metadata"]["broker_balance_snapshot_id"])
        self.assertEqual(23,after["state"]["metadata"]["tp1_sold_qty"])
        from trader.compact_core_v4.us_sell_cash_refresh import USSellCashProof
        from trader.compact_core_v4.close_review import FinalBrokerSnapshot,FinalBrokerHolding
        from trader.compact_core_v4.close_order_review import FinalOrderSnapshot,FinalOrder
        from trader.compact_core_v4.decision_events import Scope
        with self.engine.connect() as db:cash=db.execute(sa.select(self.buy.cash).where(self.buy.cash.c.market=="US")).mappings().one()
        b=FinalBrokerSnapshot(self.us,self.now,"a"*64,True,True,"USD",Decimal("2121.70"),(FinalBrokerHolding("A",10,10),FinalBrokerHolding("TQQQ",10,10)))
        orders=FinalOrderSnapshot(self.us,self.now,"c"*64,True,(
            FinalOrder("TQQQ","NASD",broker,"BUY",4,4,0,0,Decimal("211.8")),
            FinalOrder("TQQQ","NASD",sell_broker,"SELL",23,23,0,0,Decimal("1333.77"))))
        cp=USSellCashProof(self.us,"cash2","sell-cash",cash["revision"],1,orders,b)
        self.assertEqual("SELL_CASH_REFRESHED_NO_ORDER_AUTHORITY",self.runtime.refresh_sell_cash(cp))
        self.assertTrue(self.s.stop())
        self.us=Scope("US",self.us.account,date(2026,12,24),self.us.epoch);self.now=us.at(10,15,1,day=self.us.trading_date)
        self.work=DecisionWorkset(self.us,frozenset({"A"}),frozenset({"TQQQ"}),frozenset({"B"}),frozenset({"B"}))
        self.runtime=self.reopen();self.runtime._inbox.initialize_pb1_symbols(self.work,capacity_per_symbol=4,term=1)
        for lane in (Lane.ENTRY,Lane.INFINITE_PROTECTION):self.runtime._inbox.initialize(self.us,lane,capacity=4,term=1)
        st=InfiniteState(cycle_id="tqqq-life",cycle_start_date=date(2026,12,1),status=Status.ACTIVE,
            core_filled_notional=float(after["state"]["core_filled_notional"]),reserve_filled_notional=float(after["state"]["reserve_filled_notional"]),
            last_buy_date=date.fromisoformat(after["state"]["last_buy_date"]),anchor_price=after["state"]["anchor_price"],metadata=after["state"]["metadata"])
        self.w=TQQQBuyWitness(self.us,InfiniteConfig(),st,PositionSnapshot(10,10,53.87,52,"NASDAQ"),self.w.overlay,False,False,
            Decimal(0),Decimal(0),Decimal("2121.70"),"sell-cash","snap3",self.now,"",True)
        self.w=replace(self.w,native_source_digest=witness_digest(self.w));self.h=verify_holdings(scope=self.us,broker_rows=(BrokerHolding(self.us,"TQQQ",10,10),),
            ledger_rows=(OwnershipWitness(self.us,"TQQQ","TQQQ_INFINITE","tqqq-life",10),),broker_snapshot_complete=True,ledger_scope_verified=True)
        self.wire_start(self.runtime,[NativeSubscription("TQQQ","NASDAQ")],term=2)
        claim=self.claim("52")
        with self.engine.begin() as db:db.execute(stage.update().where(stage.c.attempt_id=="post-tp1").values(proof_digest="0"*64))
        self.assertEqual("TQQQ_PREVIOUS_NATIVE_BUY_SETTLEMENT_REQUIRED",self.reserve(claim,"post-tp-buy").status)
        with self.engine.begin() as db:db.execute(stage.update().where(stage.c.attempt_id=="post-tp1").values(proof_digest=old))
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(claim,"post-tp-buy").status)
        arm=self.arm_inputs("post-tp-buy")|dict(cash_snapshot_id="sell-cash",custody_snapshot_id="snap3")
        p=self.runtime.arm_buy(**arm);self.assertIsNotNone(p)
        self.assertEqual("FAKE_ACK_LOST",self.runtime.dispatch_buy_fake(p,FakeTransport("lost_ack"),verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True))
        client2="TQQQ_INF_V3:tqqq-life:2026-12-24:BUY";broker2="000564";ident2=arm["identity"]
        self.assertEqual("BUY_ACK_BOUND_NO_DISPATCH",us.ack(self.runtime,ident2,"TQQQ","post-tp-buy",client2,broker2,"BUY"))
        obs2=us.receipt(ident2,client2,broker2,"BUY",4,4,"51.95")
        d2=self.runtime.receipts.receive(identity=ident2,symbol="TQQQ",attempt_id="post-tp-buy",observation=obs2,authoritative_fill=True)
        self.assertEqual("APPLIED",self.runtime.receipts.drain(d2))
        with self.engine.connect() as db:nextrow=db.execute(sa.select(self.buy.tqqq_cycle_state)).mappings().one()
        self.assertEqual((14,1985600000,"TP1_DEFENSE_FILLED"),(nextrow["holding"],nextrow["core_micros"],nextrow["state"]["metadata"]["profit_stage"]))
        with self.engine.connect() as db:
            cash=db.execute(sa.select(self.buy.cash).where(self.buy.cash.c.market=="US")).mappings().one()
            custody=db.execute(sa.select(self.g.custody).where(self.g.custody.c.market=="US",self.g.custody.c.symbol=="TQQQ")).mappings().one()
        bal=TQQQBalanceWitness(self.us,"tqqq-life","snap3","snap4",custody["revision"],14,14,Decimal("53.32"),"",True)
        bal=replace(bal,source_digest=balance_digest(bal))
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",self.runtime.refresh_tqqq_custody(witness=bal,writer_term=1))
        cp=TerminalBuyCashProof("sell-cash","cash3",cash["revision"],1,broker2,"NASD","USD",Decimal("207.8"),Decimal(".05"),Decimal("1913.85"),"fixture-native-cash-2",True,True)
        with self.engine.connect() as db:nextrow=db.execute(sa.select(self.buy.tqqq_cycle_state)).mappings().one()
        st=InfiniteState(cycle_id="tqqq-life",cycle_start_date=date(2026,12,1),status=Status.ACTIVE,core_filled_notional=float(nextrow["state"]["core_filled_notional"]),
            last_buy_date=self.us.trading_date,anchor_price=nextrow["state"]["anchor_price"],metadata=nextrow["state"]["metadata"])
        self.now+=timedelta(seconds=1)
        h=verify_holdings(scope=self.us,broker_rows=(BrokerHolding(self.us,"TQQQ",14,14),),
            ledger_rows=(OwnershipWitness(self.us,"TQQQ","TQQQ_INFINITE","tqqq-life",14),),broker_snapshot_complete=True,ledger_scope_verified=True)
        native=dict(config=InfiniteConfig(),state=st,position=PositionSnapshot(14,14,53.32,60),authoritative_position=True,
            pending_buy=False,pending_sell=False,daily_filled_buy_notional=207.8,overlay={"market_state":"RISK_OFF","tqqq_context_quality":"ok"},
            trading_sessions=frozenset({self.us.trading_date}),entry_allowed=False,buy_multiplier=1.,regime_reserve_permission=False,
            effective_regime_name="RISK_OFF",native_price_field="last")
        claim=self.claim("60")
        def final_reserve():
            return self.runtime.reserve_tqqq_native_tp(claim,native=native,holdings=h,verified_quote_owner=True,
                max_quote_age=timedelta(seconds=5),attempt_id="expanded-tp2",writer_term=1,custody_snapshot_id="snap4",verified_fresh_custody=True)
        with self.engine.begin() as db:db.execute(self.buy.tqqq_cycle_state.update().values(state_digest="0"*64))
        self.assertEqual("TQQQ_NATIVE_STAGE_CUSTODY_MISMATCH",final_reserve().status)
        with self.engine.begin() as db:db.execute(self.buy.tqqq_cycle_state.update().values(state_digest=nextrow["state_digest"]))
        out=final_reserve();self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED","TP2",14),(out.status,out.identity.action_instance,out.qty))
        arm=self.runtime.arm_sell(identity=out.identity,symbol="TQQQ",attempt_id="expanded-tp2",writer_term=1,custody_snapshot_id="snap4",verified_fresh_quote=True)
        self.assertIsNotNone(arm)
        # SELL does not wait for cash-release completion and the independent
        # cash refresh between ARM and final I/O does not invalidate custody.
        self.assertEqual("CASH_REFRESHED_FULL_BUY_NO_ORDER_AUTHORITY",self.runtime.refresh_buy_cash(identity=ident2,symbol="TQQQ",attempt_id="post-tp-buy",client_key=client2,proof=cp))
        self.assertEqual("FAKE_ACK_LOST",self.runtime.dispatch_sell_fake(arm,FakeTransport("lost_ack"),verified_fresh_quote=True))
        cl="TQQQ_INF_V3:tqqq-life:2026-12-24:TP2";bk="000565"
        self.assertEqual("ACK_BOUND_NO_DISPATCH",us.ack(self.runtime,out.identity,"TQQQ","expanded-tp2",cl,bk,"SELL"))
        d=self.runtime.receipts.receive(identity=out.identity,symbol="TQQQ",attempt_id="expanded-tp2",
            observation=us.receipt(out.identity,cl,bk,"SELL",14,14,"59.99"),authoritative_fill=True)
        self.assertEqual("APPLIED",self.runtime.receipts.drain(d))
        from trader.compact_core_v4.tqqq_exit_ledger import terminal_exit
        with self.engine.connect() as db:
            done=terminal_exit(db,self.g,scope=self.us,cycle="tqqq-life",outcomes=self.runtime._sell.outcomes,events=self.runtime._inbox.events)
            self.assertEqual(("TQQQ_TERMINAL_EXIT_VERIFIED",14,0),(done.status,done.qty,done.residual))

    def test_defensive_micro_broker_all_in_limit_at_shared_reserve(self):
        self.init(held=False,available="1000")
        self.w=replace(self.w,overlay={**self.w.overlay,"market_state":"DEFENSE_CAUTION","market_regime":"DEFENSIVE"},
            broker_cash_buffer=Decimal("1.20"))
        self.w=replace(self.w,native_source_digest=witness_digest(self.w))
        c=self.claim()
        self.assertEqual("TQQQ_DEFENSIVE_MICRO_BUDGET_EXCEEDED",self.reserve(c).status)
        self.assertEqual(0,self.count(self.buy.reserved))
        self.w=replace(self.w,broker_cash_buffer=Decimal("1.01"))
        self.w=replace(self.w,native_source_digest=witness_digest(self.w))
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(c).status)
        ident=SemanticActionIdentity("practice",self.account,"US",self.us.epoch,"TQQQ_INFINITE",self.newid,"TQQQ_INFINITE_BUY",self.us.trading_date,action_instance=self.us.trading_date.isoformat())
        arm=self.arm_inputs();arm["identity"]=ident;p=self.runtime.arm_buy(**arm);self.assertIsNotNone(p)
        self.assertEqual("FAKE_ACK_LOST",self.runtime.dispatch_buy_fake(p,FakeTransport("lost_ack"),verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True))
        with self.engine.connect() as db:r=db.execute(sa.select(self.buy.reserved)).mappings().one()
        self.assertEqual((2,106100000),(r["qty"],r["reserved_micros"]))
