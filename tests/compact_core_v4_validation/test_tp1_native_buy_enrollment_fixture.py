"""Validation only: actual original native-shaped BUY and atomic candidate capture."""
from datetime import timedelta
from decimal import Decimal
import json
import unittest
from zoneinfo import ZoneInfo
import sqlalchemy as sa

import test_kr_session_runtime as kr_fixture
import test_us_session_runtime as us_fixture
from tp1_native_buy_enrollment_probe import FixtureEnrollmentProbe
from trader.compact_core_v4.kr_session_runtime import IsolatedKRSessionRuntime
from trader.compact_core_v4.us_session_runtime import IsolatedUSSessionRuntime
from trader.compact_core_v4.reservation_gateway import IsolatedReservationGateway
from trader.compact_core_v4.buy_cash_gate import IsolatedBuyCashGate, _micros
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.compact_core_v4.kr_ack_evidence import RetainedKRAck
from trader.compact_core_v4.kr_buy_native_amount import NativeKRBuyBook
from trader.compact_core_v4.kr_sell_native_amount import raw_rows_digest
from trader.compact_core_v4.buy_cash_refresh import TerminalBuyCashProof
from trader.compact_core_v4.close_review import FinalBrokerSnapshot,FinalBrokerHolding
from trader.compact_core_v4.kr_buy_cash_source import KRBuyCashSource,KRBuyFeeWitness,kr_buy_cash_source_digest
from trader.settlement.schema import metadata as settlement_md,applications,evidence
from test_kr_session_gate import at as kr_at,window


class AtomicFixtureChecks:
    def original_snapshot(self,runtime):
        tables=(self.g.writer,self.g.custody,self.g.binding,self.buy.cash,self.buy.slot_budget,self.buy.slot_claims,
                self.g.actions,self.g.attempts,self.buy.reserved,runtime._buy.outcomes,runtime._inbox.events,
                self.g.dispatch_journal,self.g.ack_bindings,self.g.receipts)
        with self.engine.connect() as c:
            return tuple((tab.name,sorted((dict(row) for row in c.execute(sa.select(tab)).mappings()),key=repr)) for tab in tables)

    def assert_replay_without_enrollment(self,probe,runtime,call):
        before=self.original_snapshot(runtime)
        with probe.capture():replayed=call()
        self.assertNotEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",replayed.status)
        self.assertEqual(0,probe.insert_count);self.assertEqual(0,self.count(probe.table))
        self.assertEqual(("NO_ENROLLMENT",None,False),probe.audit(runtime))
        self.assertEqual(before,self.original_snapshot(runtime))
        self.assertEqual(1,self.count(self.buy.reserved));self.assertEqual(1,self.count(runtime._buy.outcomes))
        self.assertEqual(0,self.count(self.g.dispatch_journal))
        print("COMMON_NATIVE_BUY_NO_RETROFIT",json.dumps({"market":probe.ident.market,"replay_status":replayed.status,
            "existing_original_buy":1,"enrollment_created":0,"fake_posts":0,"exact_original_state_unchanged":True},sort_keys=True))

    def no_claim_or_enrollment(self,probe,runtime):
        for table in (probe.table,self.g.actions,self.g.attempts,self.buy.reserved,runtime._buy.outcomes,self.g.dispatch_journal,self.g.ack_bindings,self.g.receipts):
            self.assertEqual(0,self.count(table),table.name)
        self.assertEqual(("NO_ENROLLMENT",None,False),probe.audit(runtime))

    def inject_outcome_failure(self,probe,runtime,call):
        seen=[]
        @sa.event.listens_for(self.engine,"before_cursor_execute")
        def fault(c,cursor,stmt,params,ctx,many):
            if stmt.lstrip().startswith("INSERT INTO cc_v4_iso_buy_advisory"):
                seen.append(stmt)
                raise RuntimeError("original outcome write fault after enrollment")
        try:
            with self.assertRaisesRegex(RuntimeError,"original outcome write fault after enrollment"):
                with probe.capture():call()
        finally:sa.event.remove(self.engine,"before_cursor_execute",fault)
        self.assertEqual(1,len(seen))
        self.no_claim_or_enrollment(probe,runtime)

    def confirm_enrollment(self,probe,runtime):
        status,dg,authority=probe.audit(runtime)
        self.assertEqual(("BUY_ENROLLMENT_LINKED_AUDIT_ONLY",False),(status,authority))
        self.assertIsNotNone(dg)
        self.assertEqual(1,self.count(probe.table))
        self.assertEqual(1,self.count(self.g.actions));self.assertEqual(1,self.count(self.g.attempts))
        self.assertEqual(1,self.count(self.buy.reserved));self.assertEqual(1,self.count(runtime._buy.outcomes))
        self.assertEqual(0,self.count(self.g.dispatch_journal));self.assertEqual(0,self.count(self.g.ack_bindings))
        return dg

    def confirm_partial(self,probe,rt,receipt,expected_dg):
        self.assertEqual(("BUY_PARTIAL_NOT_TERMINAL_AUDIT_ONLY",expected_dg,False),probe.audit(rt,receipt_digest=receipt))
        self.assertEqual(1,self.count(probe.table))

    def confirm_full_unreleased(self,probe,rt,receipt,expected_dg):
        self.assertEqual(("BUY_FULL_RECEIPT_CASH_NOT_TERMINAL_AUDIT_ONLY",expected_dg,False),probe.audit(rt,receipt_digest=receipt))

    def confirm_terminal(self,probe,rt,receipt,expected_dg,notional):
        self.assertEqual(("BUY_TERMINAL_ENROLLMENT_AUDIT_ONLY",expected_dg,False),probe.audit(rt,receipt_digest=receipt))
        self.assertEqual(1,self.count(probe.table));self.assertEqual(1,self.count(self.g.actions))
        self.assertEqual(1,self.count(self.g.attempts));self.assertEqual(1,self.count(self.buy.reserved))
        self.assertEqual(0,self.count(self.g.reservations));self.assertEqual(1,self.count(self.g.dispatch_journal))
        self.assertEqual(2,self.count(self.g.receipts));self.assertEqual(1,self.count(self.g.ack_bindings));self.assertEqual(2,self.count(evidence))
        with self.engine.connect() as c:
            app=c.execute(sa.select(applications)).mappings().one()
            body=json.loads(c.execute(sa.select(probe.table.c.body)).scalar_one())
        self.assertEqual((2,notional),(app["applied_qty"],app["applied_notional"]))
        self.assertNotEqual("",body["buy_quote_source_at"])
        self.assertEqual(probe.contract_sha,body["contract_sha"])
        # Do not expose raw body/account; clocks are synthetic original evaluator input, not execution times.
        print("COMMON_NATIVE_BUY_ENROLLMENT_FIXTURE",json.dumps({"market":probe.ident.market,
            "fault_insert_count_before_commit":probe.insert_count-1,"actual_enrollment_rows":1,
            "native_fake_buy_posts":1,"sell_posts":0,"filled_qty":2,"notional":str(notional),
            "original_native_input_clock":body["buy_quote_clock"],"entry_bar_clock":body["bar_source_at"],
            "buy_quote_clock":body["buy_quote_source_at"],"decision_clock":body["buy_decision_at"],
            "authoritative_candidate":False,"production_authority":False,"fixture_only":True},sort_keys=True))


class KRAtomicEnrollment(AtomicFixtureChecks,unittest.TestCase):
    setUp=kr_fixture.KRRuntimeBuy.setUp
    count=kr_fixture.KRRuntimeBuy.count
    make=kr_fixture.KRRuntimeBuy.make
    ws_trade=kr_fixture.KRRuntimeBuy.ws_trade
    setup_native_buy=kr_fixture.KRRuntimeBuy.setup_native_buy
    def make_ws(self):
        # Exact original native fixture except narrower prospective binding
        # remap BEFORE WS acquisition. Other original synthetic A aliases are
        # left intact; never delete or restamp durable live owners.
        from trader.compact_core_v4.native_ws_ingress import NativeWSIngress,NativeSubscription
        from trader.compact_core_v4.ws_owner import ScopedWSOwner,WSOwner,WSPhase
        from tests.compact_core_v4.test_native_ws_ingress import ack
        from tests.compact_core_v4.test_kr_ws_volume import DailyFixture
        self.make(symbol="005930")
        with self.engine.begin() as c:
            self.assertEqual(1,c.execute(self.g.custody.update().where(self.g.custody.c.market=="KR",
                self.g.custody.c.account==self.account,self.g.custody.c.symbol=="A").values(symbol="005930")).rowcount)
            self.assertEqual(1,c.execute(self.g.binding.update().where(self.g.binding.c.market=="KR",self.g.binding.c.account==self.account,
                self.g.binding.c.epoch==self.scope.epoch,self.g.binding.c.owner=="PB1",self.g.binding.c.lifecycle=="newA",
                self.g.binding.c.symbol=="A").values(symbol="005930")).rowcount)
            rows=c.execute(sa.select(self.g.binding.c.owner,self.g.binding.c.lifecycle).where(
                self.g.binding.c.market=="KR",self.g.binding.c.account==self.account,self.g.binding.c.epoch==self.scope.epoch,self.g.binding.c.symbol=="005930")).all()
            self.assertEqual([("PB1","newA")],rows)
        self.ws_gate=ScopedWSOwner()
        self.ws_owner=WSOwner(self.scope,"fixture","ws1",1)
        self.assertTrue(self.ws_gate.acquire(self.ws_owner,phase=WSPhase.TRADE_AM,
            subscriber_enabled=True,native_network_allowed=True,verified_owner=True))
        self.ws_ingress=NativeWSIngress(self.ws_gate,self.ws_owner,[NativeSubscription("005930")])
        self.ws_ingress.record_sent(self.ws_owner,"H0STCNT0","005930")
        self.ws_ingress.ingest(self.ws_owner,ack("H0STCNT0","005930"),received_at=self.now)
        self.daily=DailyFixture([dict(date=self.scope.trading_date-timedelta(days=i),volume=10000+i) for i in range(1,51)])
        self.ws_trade()

    def tearDown(self):
        if hasattr(self,"probe"):self.probe.metadata.drop_all(self.engine)
        kr_fixture.KRRuntimeBuy.tearDown(self)

    def test_kr_actual_new_buy_atomic_enrollment_rollback_replay(self):
        rt,ident,args,arm=self.setup_native_buy()
        settlement_md.drop_all(self.engine);settlement_md.create_all(self.engine);self._settlement_created=True
        probe=self.probe=FixtureEnrollmentProbe(rt,ident=ident,symbol="005930",claim=self.claim,style=args["style"])
        probe.metadata.drop_all(self.engine);probe.metadata.create_all(self.engine)
        start=self.now;before=self.original_snapshot(rt)
        reserve=lambda:rt.reserve_verified_entry(self.claim,**args)
        with probe.capture(after_insert=lambda:setattr(self,"now",kr_at(15,40))):
            denied=reserve()
        self.assertNotEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",denied.status)
        self.assertEqual(1,probe.insert_count)
        self.no_claim_or_enrollment(probe,rt);self.assertEqual(before,self.original_snapshot(rt))
        self.now=start
        self.inject_outcome_failure(probe,rt,reserve)
        self.assertEqual(before,self.original_snapshot(rt))
        self.assertEqual(2,probe.insert_count)
        with probe.capture():self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",reserve().status)
        dg=self.confirm_enrollment(probe,rt)
        self.assertEqual(3,probe.insert_count)
        permit=rt.arm_buy(**arm);self.assertIsNotNone(permit)
        transport=FakeTransport();checks=dict(verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True)
        self.assertEqual("FAKE_ACK_OBSERVED",rt.dispatch_buy_fake(permit,transport,**checks))
        self.assertEqual("PERMIT_INVALID_OR_SPENT",rt.dispatch_buy_fake(permit,transport,**checks))
        with self.engine.connect() as c:j=c.execute(sa.select(self.g.dispatch_journal).where(self.g.dispatch_journal.c.attempt_id=="a")).mappings().one()
        bound=dict(identity=ident,symbol="005930",attempt_id="a",client_key="key-a")
        ack=RetainedKRAck("ORIGINAL_SUBMIT_RECEIPT",True,j["kr_native_intent"],j["token_digest"],self.now+timedelta(milliseconds=500),
                            {"rt_cd":"0","output":{"ODNO":"123"}})
        self.assertEqual("BUY_ACK_BOUND_NO_DISPATCH",rt.receipts.bind_buy_ack(**bound,receipt=ack))
        self.assertEqual(("BUY_ENROLLMENT_LINKED_AUDIT_ONLY",dg,False),probe.audit(rt))
        row=dict(pdno="005930",ord_dt=self.scope.trading_date.strftime("%Y%m%d"),
            sll_buy_dvsn_cd="02",ord_qty="2",tot_ccld_qty="1",tot_ccld_amt="24",avg_prvs="24",odno="0000000123",
            ord_tmd=self.now.astimezone(ZoneInfo("Asia/Seoul")).strftime("%H%M%S"),market="J",ord_dvsn_cd="00",ord_unpr="25",rmn_qty="1",cncl_cfrm_qty="0",rjct_qty="0")
        def book(**changes):
            rr=row|changes
            return NativeKRBuyBook(self.account,self.scope.epoch,self.scope.trading_date,"kis_authenticated_order_book",
                True,True,"fixture-original-query",1,(rr,),raw_rows_digest((rr,)))
        partial=book();full=book(tot_ccld_qty="2",tot_ccld_amt="49",avg_prvs="24",rmn_qty="0")
        p=rt.receipts.receive_buy(**bound,broker_order_no="0000000123",book=partial)
        self.assertEqual("APPLIED",rt.receipts.drain_buy(p))
        self.assertEqual("APPLIED",rt.receipts.drain_buy(p))
        self.confirm_partial(probe,rt,p,dg)
        self.now=kr_at(15,40)
        self.engine.dispose();self.g=IsolatedReservationGateway(self.engine);self.buy=IsolatedBuyCashGate(self.g)
        rt=IsolatedKRSessionRuntime(gateway=self.g,cash_gate=self.buy,protection_window=window(self.scope,"protection_day"),
            entry_window=None,workset=rt._workset,clock=lambda:self.now,writer_term=1)
        self.confirm_partial(probe,rt,p,dg)
        f=rt.receipts.receive_buy(**bound,broker_order_no="0000000123",book=full)
        self.assertEqual("APPLIED",rt.receipts.drain_buy(f))
        self.confirm_full_unreleased(probe,rt,f,dg)
        with self.engine.connect() as c:
            cash=c.execute(sa.select(self.buy.cash).where(self.buy.cash.c.market=="KR",self.buy.cash.c.account==self.account)).mappings().one()
        broker=FinalBrokerSnapshot(self.scope,self.now,"b"*64,True,True,"KRW",Decimal(49),(FinalBrokerHolding("005930",2,2),))
        source=KRBuyCashSource(broker,full,KRBuyFeeWitness(self.account,self.scope.epoch,"0000000123",self.scope.trading_date,Decimal(1),"f"*64,True))
        proof=TerminalBuyCashProof("cash","cash-new",cash["revision"],1,"0000000123","KRX","KRW",
            Decimal(49),Decimal(1),Decimal(49),kr_buy_cash_source_digest(source),True,True)
        self.assertEqual("CASH_REFRESHED_FULL_BUY_NO_ORDER_AUTHORITY",rt.refresh_buy_cash(**bound,proof=proof,source=source))
        with self.engine.connect() as c:h=c.execute(sa.select(self.g.custody).where(self.g.custody.c.market=="KR",self.g.custody.c.account==self.account,
            self.g.custody.c.symbol=="005930")).mappings().one()
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",rt.refresh_custody(symbol="005930",expected_revision=h["revision"],
            previous_snapshot_id=h["snapshot_id"],new_snapshot_id="fresh",broker_holding=2,broker_orderable=2,verified_fresh_custody=True))
        self.assertEqual(f,rt.receipts.receive_buy(**bound,broker_order_no="0000000123",book=full))
        self.assertEqual("APPLIED",rt.receipts.drain_buy(f));self.assertEqual(["a"],transport.requests)
        self.confirm_terminal(probe,rt,f,dg,Decimal(49))



    def test_kr_existing_original_buy_cannot_retrofit_enrollment(self):
        rt,ident,args,arm=self.setup_native_buy()
        settlement_md.drop_all(self.engine);settlement_md.create_all(self.engine);self._settlement_created=True
        call=lambda:rt.reserve_verified_entry(self.claim,**args)
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",call().status)
        probe=self.probe=FixtureEnrollmentProbe(rt,ident=ident,symbol="005930",claim=self.claim,style=args["style"])
        probe.metadata.drop_all(self.engine);probe.metadata.create_all(self.engine)
        self.assert_replay_without_enrollment(probe,rt,call)


class USAtomicEnrollment(AtomicFixtureChecks,unittest.TestCase):
    setUp=us_fixture.MandatoryEntryRuntime.setUp
    setup_runtime=us_fixture.MandatoryEntryRuntime.setup_runtime
    make=us_fixture.MandatoryEntryRuntime.make
    count=us_fixture.MandatoryEntryRuntime.count

    def tearDown(self):
        if hasattr(self,"probe"):self.probe.metadata.drop_all(self.engine)
        us_fixture.MandatoryEntryRuntime.tearDown(self)

    def test_us_actual_new_buy_atomic_enrollment_rollback_replay(self):
        self.setup_runtime();rt=self.runtime;ident=self.inputs["identity"]
        probe=self.probe=FixtureEnrollmentProbe(rt,ident=ident,symbol=self.symbol,claim=self.claim,style=self.inputs["style"])
        probe.metadata.drop_all(self.engine);probe.metadata.create_all(self.engine)
        start=self.now;before=self.original_snapshot(rt)
        call=lambda:rt.reserve_verified_entry(self.claim,policy=self.policy,**self.inputs)
        with probe.capture(after_insert=lambda:setattr(self,"now",us_fixture.at(12,20))):
            denied=call()
        self.assertEqual("US_SESSION_ADVISORY_FENCED",denied.status)
        self.assertEqual(1,probe.insert_count)
        self.no_claim_or_enrollment(probe,rt);self.assertEqual(0,self.count(self.buy.slot_claims));self.assertEqual(before,self.original_snapshot(rt))
        self.now=start
        self.inject_outcome_failure(probe,rt,call);self.assertEqual(0,self.count(self.buy.slot_claims));self.assertEqual(before,self.original_snapshot(rt))
        self.assertEqual(2,probe.insert_count)
        with probe.capture():self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",call().status)
        dg=self.confirm_enrollment(probe,rt);self.assertEqual(3,probe.insert_count)
        from trader.compact_core_v4.us_entry_policy import evaluate_us_frozen_entry_policy
        from trader.compact_core_v4.buy_risk_preio import BuyRiskPreIOProof
        _,_,admission=evaluate_us_frozen_entry_policy(scope=self.us,symbol=self.symbol,style=self.inputs["style"],
            now=self.now,final_qty=self.inputs["qty"],**self.policy)
        with self.engine.connect() as c:
            rows=c.execute(sa.select(self.g.custody.c.symbol,self.g.custody.c.snapshot_id,self.g.custody.c.revision,self.g.custody.c.holding,
                self.g.custody.c.orderable).where(self.g.custody.c.market=="US",self.g.custody.c.account==self.account)).all()
            rev=c.execute(sa.select(self.buy.cash.c.revision).where(self.buy.cash.c.market=="US")).scalar_one()
        proof=BuyRiskPreIOProof(admission,rev,self.policy["holdings"],tuple(sorted(tuple(r) for r in rows)),
            2,_micros(self.inputs["limit_price"],"USD"),True,"fixture-final-policy",timedelta(seconds=15))
        arm=dict(identity=ident,symbol=self.symbol,attempt_id="a",writer_term=1,custody_snapshot_id="snap",cash_snapshot_id="cash",
            verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True,risk_proof=proof)
        permit=rt.arm_buy(**arm);self.assertIsNotNone(permit)
        fake=FakeTransport();verified=dict(verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True,risk_proof=proof)
        self.assertEqual("FAKE_ACK_OBSERVED",rt.dispatch_buy_fake(permit,fake,**verified))
        self.assertEqual("PERMIT_INVALID_OR_SPENT",rt.dispatch_buy_fake(permit,fake,**verified))
        self.now=us_fixture.at(13,0)
        self.assertEqual("BUY_ACK_BOUND_NO_DISPATCH",us_fixture.ack(rt,ident,self.symbol,"a","a","000092","BUY"))
        self.assertEqual(("BUY_ENROLLMENT_LINKED_AUDIT_ONLY",dg,False),probe.audit(rt))
        partial=us_fixture.receipt(ident,"a","92","BUY",2,1,str(self.inputs["limit_price"]))
        p=rt.receipts.receive(identity=ident,symbol=self.symbol,attempt_id="a",observation=partial,authoritative_fill=True)
        self.assertEqual("APPLIED",rt.receipts.drain(p));self.confirm_partial(probe,rt,p,dg)
        self.engine.dispose();self.g=IsolatedReservationGateway(self.engine);self.buy=IsolatedBuyCashGate(self.g)
        rt=self.runtime=IsolatedUSSessionRuntime(gateway=self.g,cash_gate=self.buy,window=us_fixture.plan(self.us),
            workset=rt._workset,clock=lambda:self.now,writer_term=1)
        self.inbox=rt._inbox
        self.confirm_partial(probe,rt,p,dg)
        full=us_fixture.receipt(ident,"a","000092","BUY",2,2,str(self.inputs["limit_price"]))
        f=rt.receipts.receive(identity=ident,symbol=self.symbol,attempt_id="a",observation=full,authoritative_fill=True)
        self.assertEqual("APPLIED",rt.receipts.drain(f));self.confirm_full_unreleased(probe,rt,f,dg)
        cost=self.inputs["limit_price"]*2
        cashproof=TerminalBuyCashProof("cash","buy-cash2",2,1,"000092","NASD","USD",
            cost,Decimal("0.25"),Decimal(500)-cost-Decimal("0.25"),"original-cash-proof",True,True)
        self.assertEqual("CASH_REFRESHED_FULL_BUY_NO_ORDER_AUTHORITY",rt.refresh_buy_cash(identity=ident,symbol=self.symbol,attempt_id="a",client_key="a",proof=cashproof))
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",rt.refresh_custody(symbol=self.symbol,expected_revision=2,
            previous_snapshot_id="snap",new_snapshot_id="buy-holding2",broker_holding=2,broker_orderable=1,verified_fresh_custody=True))
        self.assertEqual(f,rt.receipts.receive(identity=ident,symbol=self.symbol,attempt_id="a",observation=full,authoritative_fill=True))
        self.assertEqual("APPLIED",rt.receipts.drain(f));self.assertEqual(["a"],fake.requests)
        self.confirm_terminal(probe,rt,f,dg,cost)



    def test_us_existing_original_buy_cannot_retrofit_enrollment(self):
        self.setup_runtime();rt=self.runtime;ident=self.inputs["identity"]
        call=lambda:rt.reserve_verified_entry(self.claim,policy=self.policy,**self.inputs)
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",call().status)
        probe=self.probe=FixtureEnrollmentProbe(rt,ident=ident,symbol=self.symbol,claim=self.claim,style=self.inputs["style"])
        probe.metadata.drop_all(self.engine);probe.metadata.create_all(self.engine)
        self.assert_replay_without_enrollment(probe,rt,call)


if __name__=="__main__":
    unittest.main(verbosity=2)
