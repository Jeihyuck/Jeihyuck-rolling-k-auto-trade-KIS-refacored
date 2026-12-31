"""Native TQQQ first partial exit and final TP2 are separate durable stages."""
from datetime import date,timedelta
from decimal import Decimal
import unittest
import sqlalchemy as sa
from trader.us.infinite.config import InfiniteConfig
from trader.us.infinite.models import InfiniteState,PositionSnapshot,Status
from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.holding_ownership import verify_holdings,BrokerHolding,OwnershipWitness
from trader.compact_core_v4.native_ws_ingress import NativeSubscription
from trader.compact_core_v4.preio_fence import FakeTransport
import test_us_session_runtime as us
import test_native_quote_runtime_bridge as source
import test_isolated_ws_supervisor as wire


class NativeTQQQExit(source.BridgeFixture,unittest.TestCase):
    count=us.MandatoryProtectionRuntime.count
    setUp=us.MandatoryProtectionRuntime.setUp
    start=us.MandatoryProtectionRuntime.start
    reopen=us.MandatoryProtectionRuntime.reopen
    def tearDown(self):
        self.wire_end();us.MandatoryProtectionRuntime.tearDown(self)

    def init(self):
        self.start(day=date(2026,12,23));self.now=us.at(10,15,1,day=self.us.trading_date)
        self.wire_start(self.runtime,[NativeSubscription("TQQQ","NASDAQ")])
        self.state=InfiniteState(cycle_id="tqqq-life",status=Status.ACTIVE,anchor_price=59.355,
            core_filled_notional=1470.045,cycle_age_trading_days=29,metadata={"units_used":6,"strategy_owner":"TQQQ_INFINITE","sleeve_id":"TQQQ_INFINITE"})

    def quote(self,price):
        price=Decimal(price)
        frame=wire.trade(("HDFSCNT0","DNASTQQQ")).replace("203.5",str(price)).replace("203.4",str(price-Decimal(".005"))).replace("203.6",str(price+Decimal(".005")))
        self.assertEqual(1,self.receive(frame).queued);self.assertEqual("QUEUED",self.bridge.dispatch_one("TQQQ"))
        c=self.bridge.claim_protection(Lane.INFINITE_PROTECTION,term=1);self.assertEqual("CLAIMED",c.status);return c.claim

    def reserve(self,claim,attempt,qty,price,snapshot="snap",state=None):
        native=dict(config=InfiniteConfig(),state=state or self.state,position=PositionSnapshot(qty,qty,50.691,float(price)),
            authoritative_position=True,pending_buy=False,pending_sell=False,daily_filled_buy_notional=0.0,
            overlay={"market_state":"RISK_OFF","tqqq_context_quality":"ok"},trading_sessions=frozenset({self.us.trading_date}),
            entry_allowed=False,buy_multiplier=1.,regime_reserve_permission=False,effective_regime_name="RISK_OFF",native_price_field="last")
        h=verify_holdings(scope=self.us,broker_rows=(BrokerHolding(self.us,"TQQQ",qty,qty),),
            ledger_rows=(OwnershipWitness(self.us,"TQQQ","TQQQ_INFINITE","tqqq-life",qty),),
            broker_snapshot_complete=True,ledger_scope_verified=True)
        return self.runtime.reserve_tqqq_native_tp(claim,native=native,holdings=h,verified_quote_owner=True,max_quote_age=timedelta(seconds=5),
            attempt_id=attempt,writer_term=1,custody_snapshot_id=snapshot,verified_fresh_custody=True)

    def dispatch(self,out,snapshot="snap"):
        p=self.runtime.arm_sell(identity=out.identity,symbol="TQQQ",attempt_id=out.attempt_id,writer_term=1,
            custody_snapshot_id=snapshot,verified_fresh_quote=True);self.assertIsNotNone(p)
        fake=FakeTransport("lost_ack");self.assertEqual("FAKE_ACK_LOST",self.runtime.dispatch_sell_fake(p,fake,verified_fresh_quote=True))
        self.assertEqual([out.attempt_id],fake.requests)

    def fill(self,out,client,broker,cumulative,price):
        obs=us.receipt(out.identity,client,broker,"SELL",out.qty,cumulative,price)
        d=self.runtime.receipts.receive(identity=out.identity,symbol="TQQQ",attempt_id=out.attempt_id,observation=obs,authoritative_fill=True)
        self.assertEqual("APPLIED",self.runtime.receipts.drain(d))

    def test_defensive_twenty_share_then_final_nine_same_cycle_distinct_stage(self):
        self.init();first=self.reserve(self.quote("53.245"),"tp1",29,"53.245")
        self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED","TP1",20),(first.status,first.identity.action_instance,first.qty))
        self.dispatch(first);client="TQQQ_INF_V3:tqqq-life:2026-12-23:TP1_DEFENSE";broker="000555"
        self.assertEqual("ACK_BOUND_NO_DISPATCH",us.ack(self.runtime,first.identity,"TQQQ","tp1",client,broker,"SELL"))
        self.fill(first,client,broker,10,"53.24")
        self.now+=timedelta(seconds=1)
        blocked_claim=self.quote("56")
        self.assertEqual("TQQQ_FIRST_EXIT_UNRESOLVED",self.reserve(blocked_claim,"early",19,"56").status)
        self.assertTrue(self.runtime._inbox.finish(blocked_claim))
        self.fill(first,client,broker,20,"53.24")
        with self.engine.connect() as db:
            row=db.execute(sa.select(self.g.custody).where(self.g.custody.c.market=="US",self.g.custody.c.symbol=="TQQQ")).mappings().one()
            self.assertEqual(9,row["holding"])
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",self.runtime.refresh_custody(symbol="TQQQ",
            expected_revision=row["revision"],previous_snapshot_id="snap",new_snapshot_id="snap2",broker_holding=9,broker_orderable=9,verified_fresh_custody=True))
        self.now+=timedelta(seconds=1)
        final=self.reserve(self.quote("56"),"tp2",9,"56","snap2")
        self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED","TP2",9),(final.status,final.identity.action_instance,final.qty))
        self.assertNotEqual(first.identity.action_key,final.identity.action_key)
        # A reservation is not authorization: the original prior-stage witness
        # must be unchanged again at the final arm / send fence.
        proof_table=self.g.tqqq_exit_proofs
        with self.engine.begin() as db:
            original=db.execute(sa.select(proof_table.c.proof_digest).where(proof_table.c.attempt_id=="tp1")).scalar_one()
            db.execute(proof_table.update().where(proof_table.c.attempt_id=="tp1").values(proof_digest="0"*64))
        self.assertIsNone(self.runtime.arm_sell(identity=final.identity,symbol="TQQQ",attempt_id="tp2",writer_term=1,
            custody_snapshot_id="snap2",verified_fresh_quote=True))
        with self.engine.begin() as db:
            db.execute(proof_table.update().where(proof_table.c.attempt_id=="tp1").values(proof_digest=original))
        self.dispatch(final,"snap2")
        client2="TQQQ_INF_V3:tqqq-life:2026-12-23:TP2";broker2="000556"
        self.assertEqual("ACK_BOUND_NO_DISPATCH",us.ack(self.runtime,final.identity,"TQQQ","tp2",client2,broker2,"SELL"))
        self.assertEqual("TQQQ_TERMINAL_EXIT_UNPROVEN",self.terminal().status)
        self.fill(final,client2,broker2,9,"55.99")
        done=self.terminal()
        self.assertEqual(("TQQQ_TERMINAL_EXIT_VERIFIED","TP2",9,0,broker2),(done.status,done.stage,done.qty,done.residual,done.broker_order_no))
        self.assertEqual(2,self.count(self.g.tqqq_exit_proofs))
        with self.engine.connect() as db:self.assertEqual(0,db.execute(sa.select(self.g.custody.c.holding).where(self.g.custody.c.market=="US",self.g.custody.c.symbol=="TQQQ")).scalar_one())

    def terminal(self):
        from trader.compact_core_v4.tqqq_exit_ledger import terminal_exit
        with self.engine.connect() as db:
            return terminal_exit(db,self.g,scope=self.us,cycle="tqqq-life",outcomes=self.runtime._sell.outcomes,events=self.runtime._inbox.events)

    def test_capital_recovery_requires_original_full_exit_receipt(self):
        from dataclasses import replace
        self.init();self.state=replace(self.state,cycle_age_trading_days=30)
        out=self.reserve(self.quote("53.245"),"recovery",29,"53.245")
        self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED","CAPITAL_RECOVERY",29),(out.status,out.identity.action_instance,out.qty))
        self.assertEqual("TQQQ_TERMINAL_EXIT_UNPROVEN",self.terminal().status)
        self.dispatch(out)
        client="TQQQ_INF_V3:tqqq-life:2026-12-23:CAPITAL_RECOVERY";broker="000557"
        self.assertEqual("ACK_BOUND_NO_DISPATCH",us.ack(self.runtime,out.identity,"TQQQ","recovery",client,broker,"SELL"))
        self.fill(out,client,broker,10,"53.24")
        self.assertEqual("TQQQ_TERMINAL_EXIT_UNPROVEN",self.terminal().status)
        self.fill(out,client,broker,29,"53.24")
        done=self.terminal()
        self.assertEqual(("TQQQ_TERMINAL_EXIT_VERIFIED","CAPITAL_RECOVERY",29,0,broker),(done.status,done.stage,done.qty,done.residual,done.broker_order_no))
        self.assertEqual(done,self.terminal())
        from trader.compact_core_v4.us_sell_cash_refresh import USSellCashProof
        from trader.compact_core_v4.close_review import FinalBrokerSnapshot,FinalBrokerHolding
        from trader.compact_core_v4.close_order_review import FinalOrderSnapshot,FinalOrder
        with self.engine.connect() as db:
            c=db.execute(sa.select(self.g.custody).where(self.g.custody.c.market=="US",self.g.custody.c.symbol=="TQQQ")).mappings().one()
            cash=db.execute(sa.select(self.buy.cash).where(self.buy.cash.c.market=="US")).mappings().one()
        broker_snapshot=FinalBrokerSnapshot(self.us,self.now,"a"*64,True,True,"USD",Decimal("1643.20"),(FinalBrokerHolding("A",10,10),))
        original=FinalOrderSnapshot(self.us,self.now,"b"*64,True,(FinalOrder("TQQQ","NASD",broker,"SELL",29,29,0,0,Decimal("1543.96")),))
        proof=USSellCashProof(self.us,cash["snapshot_id"],"sell-cash",cash["revision"],1,original,broker_snapshot)
        self.assertEqual("TQQQ_CLOSE_CASH_OR_CUSTODY_UNPROVEN",self.runtime.complete_tqqq_cycle(cycle="tqqq-life",proof=proof))
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",self.runtime.refresh_custody(symbol="TQQQ",
            expected_revision=c["revision"],previous_snapshot_id=c["snapshot_id"],new_snapshot_id="zero",broker_holding=0,broker_orderable=0,verified_fresh_custody=True))
        self.assertEqual("TQQQ_CLOSE_CASH_OR_CUSTODY_UNPROVEN",self.runtime.complete_tqqq_cycle(cycle="tqqq-life",proof=proof))
        self.assertEqual("SELL_CASH_REFRESHED_NO_ORDER_AUTHORITY",self.runtime.refresh_sell_cash(proof))
        self.assertEqual("TQQQ_CYCLE_COMPLETE_NO_ORDER_AUTHORITY",self.runtime.complete_tqqq_cycle(cycle="tqqq-life",proof=proof))
        self.assertEqual("TQQQ_CYCLE_CLOSE_ALREADY_PROVEN",self.runtime.complete_tqqq_cycle(cycle="tqqq-life",proof=proof))
        self.assertEqual(1,self.count(self.buy.tqqq_cycle_close))
        from trader.compact_core_v4.tqqq_cycle_close import verified_completed_cycle
        from trader.compact_core_v4.decision_events import Scope
        following=Scope("US",self.us.account,date(2026,12,24),self.us.epoch)
        def restart_proof(scope):
            with self.engine.begin() as db:
                return verified_completed_cycle(db,self.buy,scope=scope,cycle="tqqq-life",exit_day=self.us.trading_date,
                    cash_snapshot_id="sell-cash",custody_snapshot_id="zero",outcomes=self.runtime._sell.outcomes,events=self.runtime._inbox.events)
        self.assertIsNone(restart_proof(self.us))
        self.assertIsNotNone(restart_proof(following))
        with self.engine.begin() as db:
            db.execute(self.buy.tqqq_cycle_close.update().values(custody_revision=999))
        self.assertEqual("TQQQ_CYCLE_CLOSE_CONFLICT",self.runtime.complete_tqqq_cycle(cycle="tqqq-life",proof=proof))
        self.assertIsNone(restart_proof(following))
        # Original brokerage trade date remains the 23rd after a new session.
        # A reviewer on the 24th sees the same immutable terminal evidence.
        from trader.compact_core_v4.tqqq_exit_ledger import terminal_exit
        from trader.compact_core_v4.decision_events import Scope
        following=Scope("US",self.us.account,date(2026,12,24),self.us.epoch)
        with self.engine.connect() as db:
            self.assertEqual(done,terminal_exit(db,self.g,scope=following,cycle="tqqq-life",outcomes=self.runtime._sell.outcomes,events=self.runtime._inbox.events))
        with self.engine.begin() as db:
            db.execute(self.g.tqqq_exit_proofs.update().where(self.g.tqqq_exit_proofs.c.attempt_id=="recovery").values(proof_digest="0"*64))
        self.assertEqual("TQQQ_TERMINAL_EXIT_UNPROVEN",self.terminal().status)

    def _completed_cycle_successor(self,*,tamper_after_arm):
        from dataclasses import replace
        from unittest.mock import patch
        from trader.compact_core_v4.decision_events import Scope,DecisionWorkset
        from trader.compact_core_v4.us_sell_cash_refresh import USSellCashProof
        from trader.compact_core_v4.close_review import FinalBrokerSnapshot,FinalBrokerHolding
        from trader.compact_core_v4.close_order_review import FinalOrderSnapshot,FinalOrder
        from trader.compact_core_v4.tqqq_native_buy import TQQQBuyWitness,witness_digest
        from trader.execution_state import SemanticActionIdentity
        self.init();self.state=replace(self.state,cycle_age_trading_days=30)
        out=self.reserve(self.quote("53.245"),"recovery",29,"53.245");self.dispatch(out)
        client="TQQQ_INF_V3:tqqq-life:2026-12-23:CAPITAL_RECOVERY";broker="000558"
        self.assertEqual("ACK_BOUND_NO_DISPATCH",us.ack(self.runtime,out.identity,"TQQQ","recovery",client,broker,"SELL"))
        self.fill(out,client,broker,29,"53.24")
        with self.engine.connect() as db:
            c=db.execute(sa.select(self.g.custody).where(self.g.custody.c.market=="US",self.g.custody.c.symbol=="TQQQ")).mappings().one()
            cash=db.execute(sa.select(self.buy.cash).where(self.buy.cash.c.market=="US")).mappings().one()
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",self.runtime.refresh_custody(symbol="TQQQ",
            expected_revision=c["revision"],previous_snapshot_id=c["snapshot_id"],new_snapshot_id="zero",broker_holding=0,broker_orderable=0,verified_fresh_custody=True))
        b=FinalBrokerSnapshot(self.us,self.now,"a"*64,True,True,"USD",Decimal("1643.20"),(FinalBrokerHolding("A",10,10),))
        o=FinalOrderSnapshot(self.us,self.now,"b"*64,True,(FinalOrder("TQQQ","NASD",broker,"SELL",29,29,0,0,Decimal("1543.96")),))
        pr=USSellCashProof(self.us,cash["snapshot_id"],"sell-cash",cash["revision"],1,o,b)
        self.assertEqual("SELL_CASH_REFRESHED_NO_ORDER_AUTHORITY",self.runtime.refresh_sell_cash(pr))
        self.assertEqual("TQQQ_CYCLE_COMPLETE_NO_ORDER_AUTHORITY",self.runtime.complete_tqqq_cycle(cycle="tqqq-life",proof=pr))
        oldday=self.us.trading_date;self.assertTrue(self.s.stop())
        self.us=Scope("US",self.us.account,date(2026,12,24),self.us.epoch)
        self.now=us.at(10,15,1,day=self.us.trading_date)
        self.work=DecisionWorkset(self.us,frozenset({"A"}),frozenset(),frozenset({"B"}),frozenset({"B"}),frozenset({"TQQQ"}))
        self.runtime=self.reopen();self.runtime._inbox.initialize_pb1_symbols(self.work,capacity_per_symbol=4,term=1)
        for lane in (Lane.ENTRY,Lane.INFINITE_PROTECTION):self.runtime._inbox.initialize(self.us,lane,capacity=4,term=1)
        self.wire_start(self.runtime,[NativeSubscription("TQQQ","NASDAQ")],term=2)
        new="11111111-1111-4111-8111-111111111111";other="22222222-2222-4222-8222-222222222222"
        with self.engine.begin() as db:
            for cycle in (new,other):db.execute(self.g.binding.insert().values(market="US",account=self.account,epoch=self.us.epoch,owner="TQQQ_INFINITE",lifecycle=cycle,symbol="TQQQ"))
        state=replace(self.state,status=Status.COMPLETE,cycle_complete_date=oldday,last_exit_date=oldday,cycle_age_trading_days=0)
        overlay=dict(market_state="NORMAL",market_regime="NORMAL",entry_can_proceed=True,exit_can_proceed=True,allow_new_buy=True,
            allow_add_to_existing=True,opening_buy_blocked=False,tqqq_context_quality="ok",qqq_completed_close=450,qqq_ma50=440,
            qqq_ma200=420,qqq_ma200_slope=.01,qqq_20d_return=.02,qqq_drawdown_252=-.05,qqq_realized_vol_20d=.2,qqq_trend_efficiency_20d=.6)
        w=TQQQBuyWitness(self.us,InfiniteConfig(),state,PositionSnapshot(0,0,0,53,"NASDAQ"),overlay,False,False,Decimal(0),Decimal(0),
            Decimal("1643.20"),"sell-cash","zero",self.now,"",True)
        w=replace(w,native_source_digest=witness_digest(w))
        h=verify_holdings(scope=self.us,broker_rows=(),ledger_rows=(),broker_snapshot_complete=True,ledger_scope_verified=True)
        claim=self.quote("53")
        def reserve_new(c,attempt,cycle):
            with patch("trader.compact_core_v4.tqqq_native_buy.us_calendar_load_error",return_value=None):
                return self.runtime.reserve_tqqq_buy(c,attempt_id=attempt,writer_term=1,witness=w,holdings=h,fee_buffer=Decimal(".10"),
                    max_quote_age=timedelta(seconds=5),max_cash_age=timedelta(seconds=20),native_price_field="last",verified_quote_owner=True,new_cycle_id=cycle)
        with self.engine.begin() as db:
            close=self.buy.tqqq_cycle_close
            digest=db.execute(sa.select(close.c.close_digest)).scalar_one()
            db.execute(close.update().values(close_digest="0"*64))
        self.assertEqual("TQQQ_COMPLETED_CYCLE_PROOF_REQUIRED",reserve_new(claim,"next",new).status)
        with self.engine.begin() as db:db.execute(close.update().values(close_digest=digest))
        with patch.object(self.runtime._buy.outcomes,"insert",side_effect=RuntimeError("fixture rollback")):
            with self.assertRaises(RuntimeError):reserve_new(claim,"next",new)
        self.assertEqual(0,self.count(self.buy.tqqq_cycle_successor))
        self.assertEqual(0,self.count(self.buy.reserved))
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",reserve_new(claim,"next",new).status)
        self.assertEqual(1,self.count(self.buy.tqqq_cycle_successor))
        with self.engine.connect() as db:
            row=db.execute(sa.select(self.buy.tqqq_cycle_successor)).mappings().one()
            self.assertEqual(("tqqq-life",new,digest),(row["previous_cycle"],row["next_cycle"],row["close_digest"]))
        ident=SemanticActionIdentity("practice",self.account,"US",self.us.epoch,"TQQQ_INFINITE",new,"TQQQ_INFINITE_BUY",self.us.trading_date,action_instance=self.us.trading_date.isoformat())
        arm=dict(identity=ident,symbol="TQQQ",attempt_id="next",writer_term=1,
            cash_snapshot_id="sell-cash",custody_snapshot_id="zero",verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True)
        with self.engine.begin() as db:db.execute(close.update().values(close_digest="0"*64))
        self.assertIsNone(self.runtime.arm_buy(**arm))
        with self.engine.begin() as db:db.execute(close.update().values(close_digest=digest))
        permit=self.runtime.arm_buy(**arm);self.assertIsNotNone(permit)
        # Mutation after ARM must also prevent the fake HTTP call.
        if tamper_after_arm:
            with self.engine.begin() as db:db.execute(close.update().values(close_digest="0"*64))
        fake=FakeTransport("lost_ack")
        expected="FINAL_PREIO_FENCED" if tamper_after_arm else "FAKE_ACK_LOST"
        self.assertEqual(expected,self.runtime.dispatch_buy_fake(permit,fake,verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True))
        self.assertEqual([] if tamper_after_arm else ["next"],fake.requests)
        self.assertIsNone(self.runtime.arm_buy(**arm))
        self.assertNotEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",reserve_new(self.quote("53"),"other",other).status)
        self.assertEqual(1,self.count(self.buy.tqqq_cycle_successor))
        if not tamper_after_arm:
            from trader.settlement.core import SettlementConflict
            client2=f"TQQQ_INF_V3:{new}:2026-12-24:BUY";broker2="000559"
            self.assertEqual("BUY_ACK_BOUND_NO_DISPATCH",us.ack(self.runtime,ident,"TQQQ","next",client2,broker2,"BUY"))
            with self.engine.connect() as db:
                r=db.execute(sa.select(self.buy.reserved).where(self.buy.reserved.c.attempt_id=="next")).mappings().one()
            self.assertEqual(3,r["qty"])
            obs=us.receipt(ident,client2,broker2,"BUY",3,1,"52.8")
            receipt=self.runtime.receipts.receive(identity=ident,symbol="TQQQ",attempt_id="next",observation=obs,authoritative_fill=True)
            # Actual received fill remains durable pending on contradiction;
            # no partial ledger write and no second send occur.
            with self.engine.begin() as db:db.execute(self.buy.tqqq_cycle_successor.update().values(close_digest="0"*64))
            with self.assertRaises(SettlementConflict):self.runtime.receipts.drain(receipt)
            self.assertEqual(0,self.count(self.buy.tqqq_cycle_state))
            with self.engine.begin() as db:
                db.execute(self.buy.tqqq_cycle_successor.update().values(close_digest=digest))
                self.assertEqual("PENDING",db.execute(sa.select(self.g.receipts.c.state).where(self.g.receipts.c.digest==receipt)).scalar_one())
            self.assertEqual("APPLIED",self.runtime.receipts.drain(receipt))
            obs2=us.receipt(ident,client2,broker2,"BUY",3,3,"52.9")
            final=self.runtime.receipts.receive(identity=ident,symbol="TQQQ",attempt_id="next",observation=obs2,authoritative_fill=True)
            self.runtime=self.reopen()
            self.assertEqual("APPLIED",self.runtime.receipts.drain(final))
            self.assertEqual("APPLIED",self.runtime.receipts.drain(final))
            with self.engine.connect() as db:
                state_row=db.execute(sa.select(self.buy.tqqq_cycle_state)).mappings().one()
                self.assertEqual((new,3,158700000,0,"READY"),(state_row["cycle"],state_row["holding"],state_row["core_micros"],state_row["reserve_micros"],state_row["state"]["status"]))
            self.assertEqual(1,self.count(self.buy.tqqq_cycle_close))

    def test_completed_cycle_successor_rechecks_final_proof(self):
        self._completed_cycle_successor(tamper_after_arm=True)

    def test_completed_cycle_successor_fake_send_once(self):
        self._completed_cycle_successor(tamper_after_arm=False)

    def test_native_partial_cancel_requires_linked_original_custody_and_receipt(self):
        from dataclasses import replace
        from trader.compact_core_v4.cancel_recovery import TerminalCancellationEvidence,CancellationCustodyWitness,tqqq_cancel_digest
        self.init();first=self.reserve(self.quote("53.245"),"cancel-tp1",29,"53.245");self.dispatch(first)
        client="TQQQ_INF_V3:tqqq-life:2026-12-23:TP1_DEFENSE";broker="000560"
        self.assertEqual("ACK_BOUND_NO_DISPATCH",us.ack(self.runtime,first.identity,"TQQQ","cancel-tp1",client,broker,"SELL"))
        self.fill(first,client,broker,10,"53.24")
        with self.engine.connect() as db:
            c=db.execute(sa.select(self.g.custody).where(self.g.custody.c.market=="US",self.g.custody.c.symbol=="TQQQ")).mappings().one()
        witness=CancellationCustodyWitness(1,c["revision"],c["snapshot_id"],19,Decimal("532.40"),"original-"+broker)
        proof=TerminalCancellationEvidence(broker,"cancel-560",client,self.us.trading_date,"NASD",20,10,10,0,"bad",True,witness)
        def apply(p):
            return self.runtime.recover_tqqq_sell_cancel(identity=first.identity,attempt_id="cancel-tp1",client_key=client,proof=p)
        self.assertEqual("TQQQ_NATIVE_CANCEL_PROOF_UNVERIFIED",apply(proof))
        wrong=replace(proof,custody_witness=replace(witness,notional=Decimal("532.39")))
        wrong=replace(wrong,proof_digest=tqqq_cancel_digest(first.identity,"cancel-tp1",wrong))
        self.assertEqual("CANCEL_PARTIAL_SETTLEMENT_UNPROVEN",apply(wrong))
        proof=replace(proof,proof_digest=tqqq_cancel_digest(first.identity,"cancel-tp1",proof))
        self.assertEqual("CANCEL_PROVEN_RESERVATION_TERMINAL_REFRESH_REQUIRED",apply(proof))
        self.assertEqual("CANCEL_ALREADY_APPLIED",apply(proof))
        self.assertEqual(1,self.count(self.g.tqqq_cancel_proofs))
        with self.engine.connect() as db:
            row=db.execute(sa.select(self.g.reservations).where(self.g.reservations.c.attempt_id=="cancel-tp1")).mappings().one()
            self.assertEqual((True,10),(row["terminal"],row["filled"]))
            c=db.execute(sa.select(self.g.custody).where(self.g.custody.c.market=="US",self.g.custody.c.symbol=="TQQQ")).mappings().one()
            self.assertEqual((True,19),(c["uncertain"],c["holding"]))
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",self.runtime.refresh_custody(symbol="TQQQ",
            expected_revision=c["revision"],previous_snapshot_id=c["snapshot_id"],new_snapshot_id="cancel-fresh",broker_holding=19,broker_orderable=19,verified_fresh_custody=True))
        self.assertEqual("CANCEL_ALREADY_APPLIED",apply(proof))
        # Only the actual 10 shares were executed. The existing native TP2
        # logic must evaluate the remaining 19, not use the requested 20.
        self.now+=timedelta(seconds=1)
        claim=self.quote("56")
        with self.engine.begin() as db:db.execute(self.g.tqqq_cancel_proofs.update().values(digest="0"*64))
        self.assertEqual("TQQQ_FIRST_EXIT_CANCEL_UNPROVEN",self.reserve(claim,"partial-tp2",19,"56","cancel-fresh").status)
        with self.engine.begin() as db:db.execute(self.g.tqqq_cancel_proofs.update().values(digest=proof.proof_digest))
        final=self.reserve(claim,"partial-tp2",19,"56","cancel-fresh")
        self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED","TP2",19),(final.status,final.identity.action_instance,final.qty))
        self.dispatch(final,"cancel-fresh")
        client2="TQQQ_INF_V3:tqqq-life:2026-12-23:TP2";broker2="000561"
        self.assertEqual("ACK_BOUND_NO_DISPATCH",us.ack(self.runtime,final.identity,"TQQQ","partial-tp2",client2,broker2,"SELL"))
        self.fill(final,client2,broker2,19,"55.99")
        self.assertEqual(("TQQQ_TERMINAL_EXIT_VERIFIED",0,19),(self.terminal().status,self.terminal().residual,self.terminal().qty))

    def test_exact_zero_cancel_is_evidence_not_retry_authority(self):
        from dataclasses import replace
        from trader.compact_core_v4.cancel_recovery import TerminalCancellationEvidence,CancellationCustodyWitness,tqqq_cancel_digest
        from trader.compact_core_v4.tqqq_exit_ledger import zero_stage_cancellation
        self.init();first=self.reserve(self.quote("53.245"),"zero-tp1",29,"53.245");self.dispatch(first)
        client="TQQQ_INF_V3:tqqq-life:2026-12-23:TP1_DEFENSE";broker="000566"
        self.assertEqual("ACK_BOUND_NO_DISPATCH",us.ack(self.runtime,first.identity,"TQQQ","zero-tp1",client,broker,"SELL"))
        def result():
            with self.engine.connect() as db:
                return zero_stage_cancellation(db,self.g,scope=self.us,cycle="tqqq-life",group="TP1",outcomes=self.runtime._sell.outcomes,events=self.runtime._inbox.events)
        self.assertEqual("TQQQ_ZERO_STAGE_UNPROVEN",result().status)
        with self.engine.connect() as db:c=db.execute(sa.select(self.g.custody).where(self.g.custody.c.market=="US",self.g.custody.c.symbol=="TQQQ")).mappings().one()
        proof=TerminalCancellationEvidence(broker,"cancel-566",client,self.us.trading_date,"NASD",20,0,20,0,"",True,
            CancellationCustodyWitness(1,c["revision"],c["snapshot_id"],29,Decimal("0"),"original-"+broker))
        proof=replace(proof,proof_digest=tqqq_cancel_digest(first.identity,"zero-tp1",proof))
        self.assertEqual("CANCEL_PROVEN_RESERVATION_TERMINAL_REFRESH_REQUIRED",self.runtime.recover_tqqq_sell_cancel(
            identity=first.identity,attempt_id="zero-tp1",client_key=client,proof=proof))
        done=result()
        self.assertEqual(("TQQQ_ZERO_STAGE_CANCEL_VERIFIED",20,29),(done.status,done.requested,done.holding))
        with self.engine.begin() as db:db.execute(self.g.tqqq_cancel_proofs.update().values(digest="0"*64))
        self.assertEqual("TQQQ_ZERO_STAGE_UNPROVEN",result().status)
        with self.engine.begin() as db:db.execute(self.g.tqqq_cancel_proofs.update().values(digest=proof.proof_digest))
        self.assertEqual(done,result())
        from hashlib import sha256
        with self.engine.connect() as db:c=db.execute(sa.select(self.g.custody).where(self.g.custody.c.market=="US",self.g.custody.c.symbol=="TQQQ")).mappings().one()
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",self.runtime.refresh_custody(symbol="TQQQ",
            expected_revision=c["revision"],previous_snapshot_id=c["snapshot_id"],new_snapshot_id="zero-fresh",broker_holding=29,broker_orderable=29,verified_fresh_custody=True))
        self.now+=timedelta(seconds=1)
        claim=self.quote("53.245")
        with self.engine.begin() as db:db.execute(self.g.tqqq_cancel_proofs.update().values(digest="0"*64))
        self.assertNotEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(claim,"retry-tp1",29,"53.245","zero-fresh").status)
        with self.engine.begin() as db:db.execute(self.g.tqqq_cancel_proofs.update().values(digest=proof.proof_digest))
        retry=self.reserve(claim,"retry-tp1",29,"53.245","zero-fresh")
        self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",first.identity.action_key,20),(retry.status,retry.identity.action_key,retry.qty))
        client2=client+":R:"+sha256(b"zero-tp1").hexdigest()[:16];broker2="000567"
        with self.engine.begin() as db:
            db.execute(self.g.tqqq_cancel_proofs.update().values(digest="0"*64))
        self.assertIsNone(self.runtime.arm_sell(identity=retry.identity,symbol="TQQQ",attempt_id="retry-tp1",writer_term=1,custody_snapshot_id="zero-fresh",verified_fresh_quote=True))
        with self.engine.begin() as db:db.execute(self.g.tqqq_cancel_proofs.update().values(digest=proof.proof_digest))
        self.dispatch(retry,"zero-fresh")
        self.assertEqual("ACK_BOUND_NO_DISPATCH",us.ack(self.runtime,retry.identity,"TQQQ","retry-tp1",client2,broker2,"SELL"))
        self.fill(retry,client2,broker2,20,"53.24")
        from trader.compact_core_v4.tqqq_exit_ledger import first_exit
        with self.engine.connect() as db:
            done=first_exit(db,self.g,scope=self.us,cycle="tqqq-life",outcomes=self.runtime._sell.outcomes,events=self.runtime._inbox.events)
            self.assertEqual(("TQQQ_FIRST_EXIT_VERIFIED",20,9),(done.status,done.qty,done.residual))
            c=db.execute(sa.select(self.g.custody).where(self.g.custody.c.market=="US",self.g.custody.c.symbol=="TQQQ")).mappings().one()
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",self.runtime.refresh_custody(symbol="TQQQ",
            expected_revision=c["revision"],previous_snapshot_id=c["snapshot_id"],new_snapshot_id="retry-fill",broker_holding=9,broker_orderable=9,verified_fresh_custody=True))
        self.now+=timedelta(seconds=1)
        final=self.reserve(self.quote("56"),"retry-tp2",9,"56","retry-fill")
        self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED","TP2",9),(final.status,final.identity.action_instance,final.qty))
        self.dispatch(final,"retry-fill")
        client3="TQQQ_INF_V3:tqqq-life:2026-12-23:TP2";broker3="000568"
        self.assertEqual("ACK_BOUND_NO_DISPATCH",us.ack(self.runtime,final.identity,"TQQQ","retry-tp2",client3,broker3,"SELL"))
        with self.engine.connect() as db:c=db.execute(sa.select(self.g.custody).where(self.g.custody.c.market=="US",self.g.custody.c.symbol=="TQQQ")).mappings().one()
        proof2=TerminalCancellationEvidence(broker3,"cancel-568",client3,self.us.trading_date,"NASD",9,0,9,0,"",True,
            CancellationCustodyWitness(1,c["revision"],c["snapshot_id"],9,Decimal("0"),"original-"+broker3))
        proof2=replace(proof2,proof_digest=tqqq_cancel_digest(final.identity,"retry-tp2",proof2))
        self.assertEqual("CANCEL_PROVEN_RESERVATION_TERMINAL_REFRESH_REQUIRED",self.runtime.recover_tqqq_sell_cancel(
            identity=final.identity,attempt_id="retry-tp2",client_key=client3,proof=proof2))
        with self.engine.connect() as db:c=db.execute(sa.select(self.g.custody).where(self.g.custody.c.market=="US",self.g.custody.c.symbol=="TQQQ")).mappings().one()
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",self.runtime.refresh_custody(symbol="TQQQ",
            expected_revision=c["revision"],previous_snapshot_id=c["snapshot_id"],new_snapshot_id="final-zero-fresh",broker_holding=9,broker_orderable=9,verified_fresh_custody=True))
        self.now+=timedelta(seconds=1)
        r2=self.reserve(self.quote("56"),"retry-tp2-again",9,"56","final-zero-fresh")
        self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",final.identity.action_key,9),(r2.status,r2.identity.action_key,r2.qty))
        self.dispatch(r2,"final-zero-fresh")
        c4=client3+":R:"+sha256(b"retry-tp2").hexdigest()[:16];b4="000569"
        self.assertEqual("ACK_BOUND_NO_DISPATCH",us.ack(self.runtime,r2.identity,"TQQQ","retry-tp2-again",c4,b4,"SELL"))
        self.fill(r2,c4,b4,9,"55.99")
        self.assertEqual(("TQQQ_TERMINAL_EXIT_VERIFIED",9,0),(self.terminal().status,self.terminal().qty,self.terminal().residual))

    def test_caller_tp1_filled_without_original_proof_is_fenced(self):
        from dataclasses import replace
        self.init();state=replace(self.state,metadata={**self.state.metadata,"profit_stage":"TP1_DEFENSE_FILLED"})
        result=self.reserve(self.quote("56"),"bad",29,"56",state=state)
        self.assertEqual("TQQQ_NATIVE_PRIOR_STAGE_REQUIRED",result.status)
        self.assertEqual(0,self.count(self.g.reservations))

    def _partial_final_original(self,capital,after_arm_tamper=False,multi_partial=False,zero_after_partial=False,next_day=False):
        from dataclasses import replace
        from trader.compact_core_v4.cancel_recovery import TerminalCancellationEvidence,CancellationCustodyWitness,tqqq_cancel_digest
        from trader.compact_core_v4.tqqq_exit_ledger import partial_final_exit
        self.init()
        def read(group):
            with self.engine.connect() as db:
                return partial_final_exit(db,self.g,scope=self.us,cycle="tqqq-life",group=group,
                    outcomes=self.runtime._sell.outcomes,events=self.runtime._inbox.events)
        def current():
            with self.engine.connect() as db:return db.execute(sa.select(self.g.custody).where(
                self.g.custody.c.market=="US",self.g.custody.c.symbol=="TQQQ")).mappings().one()
        def refresh(rem,new):
            c=current()
            self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",self.runtime.refresh_custody(symbol="TQQQ",
                expected_revision=c["revision"],previous_snapshot_id=c["snapshot_id"],new_snapshot_id=new,
                broker_holding=rem,broker_orderable=rem,verified_fresh_custody=True))
        if capital:
            self.state=replace(self.state,cycle_age_trading_days=30)
            group="CAPITAL_RECOVERY";holding=29;partial=10;price="53.24";snapshot="snap"
            out=self.reserve(self.quote("53.245"),"final-partial",holding,"53.245")
        else:
            first=self.reserve(self.quote("53.245"),"tp1",29,"53.245");self.dispatch(first)
            c1="TQQQ_INF_V3:tqqq-life:2026-12-23:TP1_DEFENSE";b1="000591"
            self.assertEqual("ACK_BOUND_NO_DISPATCH",us.ack(self.runtime,first.identity,"TQQQ","tp1",c1,b1,"SELL"))
            self.fill(first,c1,b1,20,"53.24");refresh(9,"first-fresh")
            self.now+=timedelta(seconds=1)
            group="TP2";holding=9;partial=4;price="55.99";snapshot="first-fresh"
            out=self.reserve(self.quote("56"),"final-partial",holding,"56",snapshot)
        self.assertEqual((group,holding),(out.identity.action_instance,out.qty));self.dispatch(out,snapshot)
        client=f"TQQQ_INF_V3:tqqq-life:2026-12-23:{group}";broker="000592"
        self.assertEqual("ACK_BOUND_NO_DISPATCH",us.ack(self.runtime,out.identity,"TQQQ","final-partial",client,broker,"SELL"))
        self.fill(out,client,broker,partial,price)
        self.assertEqual("TQQQ_FINAL_PARTIAL_CANCEL_UNPROVEN",read(group).status)
        c=current();remaining=holding-partial
        proof=TerminalCancellationEvidence(broker,"cancel-final-592",client,self.us.trading_date,"NASD",holding,partial,remaining,0,"",True,
            CancellationCustodyWitness(1,c["revision"],c["snapshot_id"],remaining,Decimal(price)*partial,"original-"+broker))
        proof=replace(proof,proof_digest=tqqq_cancel_digest(out.identity,"final-partial",proof))
        self.assertEqual("CANCEL_PROVEN_RESERVATION_TERMINAL_REFRESH_REQUIRED",self.runtime.recover_tqqq_sell_cancel(
            identity=out.identity,attempt_id="final-partial",client_key=client,proof=proof))
        got=read(group)
        self.assertEqual(("TQQQ_FINAL_PARTIAL_CANCEL_VERIFIED",partial,remaining,group),(got.status,got.qty,got.residual,got.stage))
        self.assertEqual("TQQQ_TERMINAL_EXIT_UNPROVEN",self.terminal().status)
        refresh(remaining,"final-cancel-fresh")
        self.assertEqual(got,read(group))
        with self.engine.begin() as db:
            db.execute(self.g.tqqq_cancel_proofs.update().where(self.g.tqqq_cancel_proofs.c.attempt_id=="final-partial").values(digest="0"*64))
        self.assertEqual("TQQQ_FINAL_PARTIAL_CANCEL_UNPROVEN",read(group).status)
        with self.engine.begin() as db:
            db.execute(self.g.tqqq_cancel_proofs.update().where(self.g.tqqq_cancel_proofs.c.attempt_id=="final-partial").values(digest=proof.proof_digest))
        self.assertEqual(got,read(group))
        self.assertEqual("TQQQ_TERMINAL_EXIT_UNPROVEN",self.terminal().status)
        self.assertEqual(1 if capital else 2,self.count(self.g.tqqq_exit_proofs))
        from trader.compact_core_v4.tqqq_exit_ledger import first_exit
        from trader.compact_core_v4.tqqq_partial_final_policy import propose_partial_final
        with self.engine.connect() as db:
            first=None if capital else first_exit(db,self.g,scope=self.us,cycle="tqqq-life",outcomes=self.runtime._sell.outcomes,events=self.runtime._inbox.events)
        stage_state=replace(self.state,status=Status.EXIT_PENDING,metadata={**self.state.metadata,"profit_stage":group+"_FILLED"})
        self.now+=timedelta(seconds=1)
        claim=self.quote("56")
        native=dict(config=InfiniteConfig(),state=stage_state,position=PositionSnapshot(remaining,remaining,50.691,56.0),
            authoritative_position=True,pending_buy=False,pending_sell=False,daily_filled_buy_notional=0.0,
            overlay={"market_state":"RISK_OFF","tqqq_context_quality":"ok"},trading_sessions=frozenset({self.us.trading_date}),
            entry_allowed=False,buy_multiplier=1.,regime_reserve_permission=False,effective_regime_name="RISK_OFF",native_price_field="last")
        inputs=dict(scope=self.us,native=native,partial=got,first=first,now=self.now,max_quote_age=timedelta(seconds=5))
        proposed=propose_partial_final(claim.item,**inputs)
        self.assertEqual((group,remaining,got.attempt_id,got.digest),(proposed.group,proposed.qty,proposed.parent_attempt,proposed.parent_digest))
        for changes in (dict(native=native|{"pending_buy":True}),dict(native=native|{"pending_sell":True}),
            dict(native=native|{"position":PositionSnapshot(remaining+1,remaining,50.691,56.0)}),
            dict(now=self.now+timedelta(seconds=6))):
            self.assertIsNone(propose_partial_final(claim.item,**(inputs|changes)))
        self.assertTrue(self.runtime._inbox.finish(claim))
        self.now+=timedelta(seconds=1);low=self.quote("50")
        self.assertIsNone(propose_partial_final(low.item,**(inputs|dict(now=self.now,
            native=native|{"position":PositionSnapshot(remaining,remaining,50.691,50.0)}))))
        self.assertEqual(1 if capital else 2,self.count(self.g.tqqq_exit_proofs))
        self.assertTrue(self.runtime._inbox.finish(low))
        if next_day:
            from trader.compact_core_v4.decision_events import DecisionWorkset
            self.assertTrue(self.s.stop());self.us=replace(self.us,trading_date=date(2026,12,24))
            self.work=DecisionWorkset(self.us,self.work.pb1_holdings,self.work.infinite_holdings,
                self.work.observation_candidates,self.work.entry_candidates)
            self.now=us.at(10,15,1,day=self.us.trading_date);self.runtime=self.reopen()
            self.runtime._inbox.initialize(self.us,Lane.INFINITE_PROTECTION,capacity=4,term=1)
            self.wire_start(self.runtime,[NativeSubscription("TQQQ","NASDAQ")],term=2)
        self.now+=timedelta(seconds=1);res_claim=self.quote("56")
        continuation=self.reserve(res_claim,"final-residual",remaining,"56","final-cancel-fresh",state=stage_state)
        self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",group,remaining),
            (continuation.status,continuation.identity.action_instance,continuation.qty))
        self.assertEqual(out.identity.action_key,continuation.identity.action_key)
        with self.engine.connect() as db:
            row=db.execute(sa.select(self.g.actions).where(self.g.actions.c.action_key==out.identity.action_key)).mappings().one()
            self.assertEqual((holding,partial,None,None),(row["target_qty"],row["filled_qty_before_attempt"],row["cumulative_filled_qty"],row["remaining_target_qty"]))
        with self.engine.begin() as db:
            db.execute(self.g.tqqq_cancel_proofs.update().where(self.g.tqqq_cancel_proofs.c.attempt_id=="final-partial").values(digest="0"*64))
        self.assertIsNone(self.runtime.arm_sell(identity=continuation.identity,symbol="TQQQ",attempt_id="final-residual",writer_term=1,
            custody_snapshot_id="final-cancel-fresh",verified_fresh_quote=True))
        with self.engine.begin() as db:
            db.execute(self.g.tqqq_cancel_proofs.update().where(self.g.tqqq_cancel_proofs.c.attempt_id=="final-partial").values(digest=proof.proof_digest))
        if after_arm_tamper:
            permit=self.runtime.arm_sell(identity=continuation.identity,symbol="TQQQ",attempt_id="final-residual",
                writer_term=1,custody_snapshot_id="final-cancel-fresh",verified_fresh_quote=True)
            self.assertIsNotNone(permit)
            with self.engine.begin() as db:
                db.execute(self.g.tqqq_cancel_proofs.update().where(self.g.tqqq_cancel_proofs.c.attempt_id=="final-partial").values(digest="0"*64))
            fake=FakeTransport()
            self.assertEqual("FINAL_PREIO_FENCED",self.runtime.dispatch_sell_fake(permit,fake,verified_fresh_quote=True))
            self.assertEqual([],fake.requests)
            return
        self.dispatch(continuation,"final-cancel-fresh")
        from hashlib import sha256
        client3=f"TQQQ_INF_V3:tqqq-life:{self.us.trading_date.isoformat()}:{group}:P:"+sha256("final-partial".encode()).hexdigest()[:16]
        broker3="000593"
        self.assertEqual("ACK_BOUND_NO_DISPATCH",us.ack(self.runtime,continuation.identity,"TQQQ","final-residual",client3,broker3,"SELL"))
        if multi_partial:
            second_partial=0 if zero_after_partial else 2;last_remaining=remaining-second_partial
            if second_partial:self.fill(continuation,client3,broker3,second_partial,"55.99")
            c=current()
            cut=TerminalCancellationEvidence(broker3,"cancel-final-593",client3,self.us.trading_date,"NASD",
                remaining,second_partial,last_remaining,0,"",True,
                CancellationCustodyWitness(1,c["revision"],c["snapshot_id"],last_remaining,Decimal("55.99")*second_partial,"original-"+broker3))
            cut=replace(cut,proof_digest=tqqq_cancel_digest(continuation.identity,"final-residual",cut))
            with self.engine.begin() as db:
                db.execute(self.g.tqqq_cancel_proofs.update().where(self.g.tqqq_cancel_proofs.c.attempt_id=="final-partial").values(digest="0"*64))
            self.assertEqual("TQQQ_PARTIAL_EXIT_LINEAGE_UNPROVEN",self.runtime.recover_tqqq_sell_cancel(
                identity=continuation.identity,attempt_id="final-residual",client_key=client3,proof=cut))
            with self.engine.begin() as db:
                db.execute(self.g.tqqq_cancel_proofs.update().where(self.g.tqqq_cancel_proofs.c.attempt_id=="final-partial").values(digest=proof.proof_digest))
            self.assertEqual("CANCEL_PROVEN_RESERVATION_TERMINAL_REFRESH_REQUIRED",self.runtime.recover_tqqq_sell_cancel(
                identity=continuation.identity,attempt_id="final-residual",client_key=client3,proof=cut))
            second=read(group)
            self.assertEqual((partial if zero_after_partial else second_partial,last_remaining,holding),(second.qty,second.residual,second.stage_target))
            refresh(last_remaining,"third-fresh")
            self.now+=timedelta(seconds=1)
            third=self.reserve(self.quote("56"),"third",last_remaining,"56","third-fresh",state=stage_state)
            self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",last_remaining),(third.status,third.qty))
            self.dispatch(third,"third-fresh")
            client4=f"TQQQ_INF_V3:tqqq-life:2026-12-23:{group}:P:"+sha256("final-residual".encode()).hexdigest()[:16]
            broker4="000594"
            self.assertEqual("ACK_BOUND_NO_DISPATCH",us.ack(self.runtime,third.identity,"TQQQ","third",client4,broker4,"SELL"))
            self.fill(third,client4,broker4,last_remaining,"55.99")
            done=self.terminal()
            self.assertEqual(("TQQQ_TERMINAL_EXIT_VERIFIED",last_remaining,0,holding),(done.status,done.qty,done.residual,done.stage_target))
            self.assertEqual(0,current()["holding"])
            return
        obs=us.receipt(continuation.identity,client3,broker3,"SELL",remaining,remaining,"55.99")
        r=self.runtime.receipts.receive(identity=continuation.identity,symbol="TQQQ",attempt_id="final-residual",
            observation=obs,authoritative_fill=True)
        from trader.settlement.core import SettlementConflict
        with self.engine.begin() as db:
            db.execute(self.g.tqqq_cancel_proofs.update().where(self.g.tqqq_cancel_proofs.c.attempt_id=="final-partial").values(digest="0"*64))
        with self.assertRaises(SettlementConflict):self.runtime.receipts.drain(r)
        self.assertEqual(remaining,current()["holding"])
        with self.engine.begin() as db:
            db.execute(self.g.tqqq_cancel_proofs.update().where(self.g.tqqq_cancel_proofs.c.attempt_id=="final-partial").values(digest=proof.proof_digest))
        self.assertEqual("APPLIED",self.runtime.receipts.drain(r));self.assertEqual("APPLIED",self.runtime.receipts.drain(r))
        done=self.terminal()
        self.assertEqual(("TQQQ_TERMINAL_EXIT_VERIFIED",remaining,0,holding),(done.status,done.qty,done.residual,done.stage_target))
        self.assertEqual(0,current()["holding"])
        if next_day:
            from trader.compact_core_v4.us_sell_cash_refresh import USSellCashProof
            from trader.compact_core_v4.close_review import FinalBrokerSnapshot,FinalBrokerHolding
            from trader.compact_core_v4.close_order_review import FinalOrderSnapshot,FinalOrder
            refresh(0,"second-day-zero")
            with self.engine.connect() as db:
                cash=db.execute(sa.select(self.buy.cash).where(self.buy.cash.c.market=="US")).mappings().one()
            originals=FinalOrderSnapshot(self.us,self.now,"b"*64,True,(FinalOrder("TQQQ","NASD",broker3,"SELL",
                remaining,remaining,0,0,Decimal("55.99")*remaining),))
            broker_balance=FinalBrokerSnapshot(self.us,self.now,"a"*64,True,True,"USD",Decimal("1643.20"),
                (FinalBrokerHolding("A",10,10),))
            cash_proof=USSellCashProof(self.us,cash["snapshot_id"],"second-day-cash",cash["revision"],1,originals,broker_balance)
            self.assertEqual("SELL_CASH_REFRESHED_NO_ORDER_AUTHORITY",self.runtime.refresh_sell_cash(cash_proof))
            self.assertEqual("TQQQ_CYCLE_COMPLETE_NO_ORDER_AUTHORITY",self.runtime.complete_tqqq_cycle(cycle="tqqq-life",proof=cash_proof))

    def test_partial_final_tp2_cancel_proves_only_residual(self):
        self._partial_final_original(False)

    def test_partial_final_capital_cancel_proves_only_residual(self):
        self._partial_final_original(True)

    def test_partial_final_after_arm_tamper_fenced(self):
        self._partial_final_original(False,after_arm_tamper=True)

    def test_partial_final_two_terminal_cancellations_exact_residual(self):
        self._partial_final_original(False,multi_partial=True)

    def test_partial_final_then_zero_cancel_retries_remaining_exactly(self):
        self._partial_final_original(False,multi_partial=True,zero_after_partial=True)

    def test_partial_final_next_day_close_uses_original_attempt_dates(self):
        self._partial_final_original(False,next_day=True)
