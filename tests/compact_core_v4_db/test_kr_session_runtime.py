"""PB1 native policy -> independent day lane -> durable proof -> fake send."""
from datetime import timedelta
from decimal import Decimal
from unittest.mock import patch
import os
import unittest

import sqlalchemy as sa

from trader.compact_core_v4.kr_session_runtime import IsolatedKRSessionRuntime
from trader.compact_core_v4.kr_ack_evidence import KRBuyOrderWitness,RetainedKRAck
from trader.settlement.core import SettlementConflict
from trader.compact_core_v4.decision_events import Lane,DecisionWorkset
from trader.compact_core_v4.holding_ownership import BrokerHolding,OwnershipWitness,verify_holdings
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.compact_core_v4.reservation_gateway import IsolatedReservationGateway
from trader.compact_core_v4.buy_cash_gate import IsolatedBuyCashGate
from trader.execution_state import SemanticActionIdentity
from trader.settlement.schema import metadata as settlement_metadata
from trader.kr.us_standard_profit_parity import build_new_swing_parity_contract
from trader.kr.paper_stop36_policy import evaluate_kr_pb1_paper_stop36
from test_kr_session_gate import at,window,quote,bars
import test_buy_cash_gate as fixture
import test_kr_native_buy_handoff as native_buy_fixture


class KRRuntimeProtection(unittest.TestCase):
    count=fixture.BuyCashGateTest.count
    def setUp(self):
        fixture.BuyCashGateTest.setUp(self)
        settlement_metadata.drop_all(self.engine);settlement_metadata.create_all(self.engine)
        self.now=at(12,54)
        self.work=DecisionWorkset(self.scope,frozenset({"005930","086280"}),
            frozenset({"122630"}),frozenset({"000660"}),frozenset({"000660"}))
        self.rt=self.connect()
        self.rt.metadata.drop_all(self.engine);self.rt.metadata.create_all(self.engine)
        self.rt._inbox.initialize_pb1_symbols(self.work,capacity_per_symbol=4,term=1)
        for lane in (Lane.INFINITE_PROTECTION,Lane.ENTRY):self.rt._inbox.initialize(self.scope,lane,capacity=4,term=1)
        with self.engine.begin() as c:
            for symbol,cycle,owner,qty in (("005930","c1","PB1",10),("086280","c2","PB1",10),("122630","c3","KR_INFINITE",66),("000660","new","PB1",0)):
                c.execute(self.g.custody.insert().values(market="KR",account=self.account,symbol=symbol,snapshot_id="snap",holding=qty,orderable=qty,uncertain=False))
                c.execute(self.g.binding.insert().values(market="KR",account=self.account,epoch=self.scope.epoch,owner=owner,lifecycle=cycle,symbol=symbol))
        self.hp=verify_holdings(scope=self.scope,
            broker_rows=tuple(BrokerHolding(self.scope,s,q,q) for s,q in (("005930",10),("086280",10),("122630",66))),
            ledger_rows=tuple(OwnershipWitness(self.scope,s,o,l,q) for s,o,l,q in (
                ("005930","PB1","c1",10),("086280","PB1","c2",10),("122630","KR_INFINITE","c3",66))),
            broker_snapshot_complete=True,ledger_scope_verified=True)
    def connect(self,owner="am"):
        return IsolatedKRSessionRuntime(gateway=self.g,cash_gate=self.buy,
            protection_window=window(self.scope,"protection_day"),entry_window=window(self.scope,owner),
            workset=self.work,clock=lambda:self.now,writer_term=1)
    def tearDown(self):
        self.rt.metadata.drop_all(self.engine)
        settlement_metadata.drop_all(self.engine)
        fixture.BuyCashGateTest.tearDown(self)
    def restart(self,owner="am"):
        self.engine.dispose();self.g=IsolatedReservationGateway(self.engine);self.buy=IsolatedBuyCashGate(self.g)
        self.rt=self.connect(owner)
    def position(self,symbol):
        cycle={"005930":"c1","086280":"c2"}[symbol]
        return dict(env="practice",strategy="pb1_pullback_close",status="OPEN",position_origin="SYSTEM",position_book="SWING_BOOK",
            exit_policy_family="SWING_STAGED_EXIT",code=symbol,position_cycle_id=cycle,
            position_lifecycle_id="native-life-"+cycle,portfolio_epoch_id="portfolio",
            trading_epoch_id=self.scope.epoch,avg_buy_price=100.0,stop_price_at_entry=92.0,
            qty=10,orderable_qty=10,position_meta={},
            entry_exit_plan_json={"exit_policy_family":"SWING_STAGED_EXIT","risk_plan":{"risk_R":8.0,"initial_stop":92.0}})
    def contract(self,symbol):
        p=self.position(symbol)
        with patch.dict(os.environ,{"KR_SWING_US_PROFIT_MODE":"ACTIVE_PRACTICE","KIS_ENV":"practice"}):
            return build_new_swing_parity_contract(strategy_owner="PB1",exit_policy_family="SWING_STAGED_EXIT",
                trade_horizon="SWING",position_action="NEW_POSITION_BUY",account_id=self.scope.account,
                trading_epoch_id=self.scope.epoch,position_cycle_id=p["position_cycle_id"],runner_version="US_V2",code=symbol)
    def claim(self,symbol,mark,seq=1,term=1):
        self.assertEqual(("QUEUED",),self.rt.offer_quote(quote(self.scope,symbol,self.now,mark,seq)))
        c=self.rt.claim_next(Lane.PB1_PROTECTION,term=term)
        self.assertEqual("CLAIMED",c.status);self.assertEqual(symbol,c.claim.item.event.symbol)
        return c.claim
    def reserve(self,c,attempt,**changes):
        symbol=c.item.event.symbol
        inputs=dict(holdings=self.hp,position=self.position(symbol),contract=self.contract(symbol),stage_states={},
            native_tick_id="native-tick-1",native_mark=float(c.item.quote.bid),native_price_field="bid",
            max_quote_age=timedelta(seconds=30),verified_quote_owner=True,verified_native_policy=True,
            verified_stage_state=True,unresolved_sell=False,other_safety_exit=False,order_type="MARKET",
            attempt_id=attempt,client_order_key="client-"+attempt,writer_term=1,
            custody_snapshot_id="snap",verified_fresh_custody=True)|changes
        return self.rt.reserve_pb1_protection(c,**inputs)
    def arm(self,out,symbol,**changes):
        return self.rt.arm_sell(**(dict(identity=out.identity,symbol=symbol,attempt_id=out.attempt_id,
            writer_term=1,custody_snapshot_id="snap",verified_fresh_quote=True)|changes))
    def test_pb1_native_tp_and_hard_stop_independent_of_held_entry_and_ack(self):
        b,w=bars(self.scope,"000660",at(9),234)
        self.assertEqual(("QUEUED",),self.rt.offer_bars(((b,w),)))
        self.assertEqual("CLAIMED",self.rt.claim_next(Lane.ENTRY,term=1).status)
        self.now=at(12,57) # AM entry expired; new independent protection day remains.
        self.assertEqual("SESSION_FENCED",self.rt.claim_next(Lane.ENTRY,term=1).status)
        c=self.claim("005930",108)
        out=self.reserve(c,"tp")
        self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",2,"SELL:KR_TAKE_PROFIT_TP1:KR_US_TP1"),
             (out.status,out.qty,out.identity.action))
        self.assertEqual("c1",out.identity.lifecycle_id)
        self.restart()
        token=self.arm(out,"005930");self.assertIsNotNone(token)
        t=FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",self.rt.dispatch_sell_fake(token,t,verified_fresh_quote=True))
        self.restart()
        self.assertIsNone(self.arm(out,"005930"))
        self.assertEqual("PERMIT_INVALID_OR_SPENT",self.rt.dispatch_sell_fake(token,t,verified_fresh_quote=True))
        # Same physical symbol remains blocked despite a hard stop and an
        # optimistic caller-only unresolved=False. A second healthy symbol
        # retains its independent protective path.
        self.now+=timedelta(seconds=1)
        c=self.claim("005930",94,2)
        self.assertEqual("KR_NATIVE_UNRESOLVED_SELL",self.reserve(c,"blocked").status)
        c=self.claim("086280",94)
        stop=self.reserve(c,"stop",contract=None,verified_stage_state=False)
        self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",10,"SELL:HARD_STOP:FULL_EXIT"),
            (stop.status,stop.qty,stop.identity.action))
        t2=FakeTransport();self.assertEqual("FAKE_ACK_OBSERVED",self.rt.dispatch_sell_fake(self.arm(stop,"086280"),t2,verified_fresh_quote=True))
        self.assertEqual(("QUEUED",),self.rt.offer_quote(quote(self.scope,"122630",self.now,108)))
        self.assertEqual("KR_INFINITE_OWNER_ROUTE_REQUIRED",self.rt.claim_next(Lane.INFINITE_PROTECTION,term=1).status)
        self.assertEqual(["tp"],t.requests);self.assertEqual(["stop"],t2.requests)
        with self.engine.connect() as c:
            proof=c.execute(sa.select(self.rt._sell.outcomes.c.native_kr_proof).where(self.rt._sell.outcomes.c.attempt_id=="tp")).scalar_one()
            stamp=c.execute(sa.select(self.g.dispatch_journal.c.kr_native_intent).where(self.g.dispatch_journal.c.attempt_id=="tp")).scalar_one()
        self.assertEqual(("c1","native-life-c1","portfolio"),(proof["cycle"],proof["native_lifecycle"],proof["portfolio_epoch"]))
        self.assertEqual((2,"c1","portfolio"),(stamp["requested_qty"],stamp["position_cycle_id"],stamp["portfolio_epoch_id"]))

    def test_missing_tp_evidence_does_not_block_next_price_hard_stop(self):
        c=self.claim("005930",107)
        self.assertEqual("KR_NATIVE_TP_STAGE_UNPROVEN",self.reserve(c,"no-tp",verified_stage_state=False).status)
        self.assertEqual(0,self.count(self.g.reservations))
        self.now+=timedelta(seconds=1)
        c=self.claim("005930",94,2)
        out=self.reserve(c,"stop",contract=None,verified_stage_state=False)
        self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",10),(out.status,out.qty))
        with self.engine.connect() as db:
            rows=db.execute(sa.select(self.rt._inbox.events.c.state,self.rt._inbox.events.c.no_order_reason).order_by(self.rt._inbox.events.c.id)).all()
        self.assertEqual([("NO_ORDER","KR_NATIVE_TP_STAGE_UNPROVEN"),("DONE",None)],rows)

    def test_native_soft_confirmation_not_counted_from_each_ws_event(self):
        p=self.position("005930")
        native=evaluate_kr_pb1_paper_stop36(p,mark=97,env="practice",strategy_owner="pb1_pullback_close",tick_id="native-tick-1")
        self.assertEqual(0,native.sell_qty)
        p["position_meta"]=native.update_meta
        c=self.claim("005930",97)
        self.assertEqual("KR_NATIVE_PROTECTION_NOT_TRIGGERED",self.reserve(c,"same",position=p).status)
        self.now+=timedelta(seconds=1)
        c=self.claim("005930",97,2)
        out=self.reserve(c,"soft",position=p,native_tick_id="native-tick-2")
        self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",5,"SELL:SWING_STAGED_EXIT:KR_PAPER_SOFT_STOP_PARTIAL_1"),
            (out.status,out.qty,out.identity.action))

    def test_prior_stage_flags_and_wrong_position_identity_never_arm(self):
        c=self.claim("005930",108)
        out=self.reserve(c,"tp2",stage_states={"TP1":{"status":"FILLED","broker_fill_proven":True}})
        self.assertEqual("KR_NATIVE_EXACT_STAGE_LEDGER_REQUIRED",out.status)
        self.now+=timedelta(seconds=1)
        c=self.claim("005930",94,2)
        p=self.position("005930");p["position_lifecycle_id"]="PB1_POSITION_FALLBACK:005930"
        self.assertEqual("KR_NATIVE_POSITION_IDENTITY_UNPROVEN",self.reserve(c,"bad",position=p).status)
        self.assertEqual(0,self.count(self.g.reservations))
        self.assertEqual(0,self.count(self.g.dispatch_journal))

    def test_wrong_raw_attempt_or_tampered_proof_cannot_arm(self):
        ident=SemanticActionIdentity("practice",self.account,"KR",self.scope.epoch,"PB1","c1","SELL:TP1",self.scope.trading_date)
        self.assertEqual("RESERVED_NOT_DISPATCH_AUTHORIZED",self.g.reserve_sell(scope=self.scope,identity=ident,symbol="005930",
            attempt_id="raw",client_order_key="raw",qty=1,writer_term=1,custody_snapshot_id="snap",verified_fresh_custody=True).status)
        self.assertIsNone(self.rt.arm_sell(identity=ident,symbol="005930",attempt_id="raw",writer_term=1,custody_snapshot_id="snap",verified_fresh_quote=True))
        c=self.claim("086280",108);out=self.reserve(c,"tp")
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",out.status)
        with self.engine.begin() as db:
            row=db.execute(sa.select(self.rt._sell.outcomes.c.native_kr_proof).where(self.rt._sell.outcomes.c.attempt_id=="tp")).scalar_one()
            db.execute(self.rt._sell.outcomes.update().where(self.rt._sell.outcomes.c.attempt_id=="tp").values(native_kr_proof=row|{"portfolio_epoch":"changed"}))
        self.assertIsNone(self.arm(out,"086280"))
        self.assertEqual(0,self.count(self.g.dispatch_journal))

    def test_raw_linked_advisory_without_native_policy_proof_not_armed(self):
        c=self.claim("005930",108)
        other=SemanticActionIdentity("practice",self.account,"KR",self.scope.epoch,"PB1","c1","SELL:TP2",self.scope.trading_date)
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",self.rt._sell.reserve_then_complete(c,identity=other,
            attempt_id="raw-linked",client_order_key="raw-linked",qty=1,writer_term=1,custody_snapshot_id="snap",verified_fresh_custody=True).status)
        self.assertIsNone(self.rt.arm_sell(identity=other,symbol="005930",attempt_id="raw-linked",writer_term=1,custody_snapshot_id="snap",verified_fresh_quote=True))

    def test_custody_revision_and_final_quote_deadline_checked_after_lock(self):
        c=self.claim("005930",108);out=self.reserve(c,"tp")
        with self.engine.begin() as db:
            db.execute(self.g.custody.update().where(self.g.custody.c.market=="KR",self.g.custody.c.symbol=="005930").values(orderable=8))
        self.assertIsNone(self.arm(out,"005930"))
        with self.engine.begin() as db:
            db.execute(self.g.custody.update().where(self.g.custody.c.market=="KR",self.g.custody.c.symbol=="005930").values(orderable=10))
        token=self.arm(out,"005930");self.assertIsNotNone(token)
        origin=self.rt._sell_fence._check
        def slow(*a):
            result=origin(*a);self.now+=timedelta(seconds=31);return result
        t=FakeTransport()
        with patch.object(self.rt._sell_fence,"_check",side_effect=slow):
            self.assertEqual("FINAL_KR_QUOTE_FENCED",self.rt.dispatch_sell_fake(token,t,verified_fresh_quote=True))
        self.assertEqual([],t.requests)
        self.assertIsNone(self.arm(out,"005930"))
        with self.engine.connect() as db:self.assertEqual("POSSIBLE_SEND",db.execute(sa.select(self.g.dispatch_journal.c.status)).scalar_one())

    def test_afternoon_retires_previous_am_advisory_only(self):
        b,w=bars(self.scope,"000660",at(9),234)
        self.assertEqual(("QUEUED",),self.rt.offer_bars(((b,w),)))
        old=self.rt.claim_next(Lane.ENTRY,term=1)
        self.assertEqual("CLAIMED",old.status)
        self.now=at(13,1)
        self.restart("afternoon")
        self.assertFalse(self.rt.takeover_lane(Lane.ENTRY,prior_term=1,new_term=2,isolated_owner_stopped=False))
        self.assertTrue(self.rt.takeover_lane(Lane.ENTRY,prior_term=1,new_term=2,isolated_owner_stopped=True))
        self.assertEqual("PRIOR_SESSION_EXPIRED",self.rt.claim_next(Lane.ENTRY,term=2).status)
        b,w=bars(self.scope,"000660",at(9),241)
        self.assertEqual(("QUEUED",),self.rt.offer_bars(((b,w),)))
        self.assertEqual("CLAIMED",self.rt.claim_next(Lane.ENTRY,term=2).status)
        self.assertEqual(0,self.count(self.buy.reserved))
        self.assertEqual(0,self.count(self.g.reservations))

class KRRuntimeBuy(unittest.TestCase):
    setUp=native_buy_fixture.NativeKRBuyHandoff.setUp
    def tearDown(self):
        if getattr(self,"_settlement_created",False):
            settlement_metadata.drop_all(self.engine)
        native_buy_fixture.NativeKRBuyHandoff.tearDown(self)
    count=native_buy_fixture.NativeKRBuyHandoff.count
    make=native_buy_fixture.NativeKRBuyHandoff.make
    make_ws=native_buy_fixture.NativeKRBuyHandoff.make_ws
    ws_trade=native_buy_fixture.NativeKRBuyHandoff.ws_trade
    def setup_native_buy(self):
        self.make_ws()
        work=DecisionWorkset(self.scope,frozenset(),frozenset(),frozenset({"005930"}),frozenset({"005930"}))
        rt=IsolatedKRSessionRuntime(gateway=self.g,cash_gate=self.buy,protection_window=window(self.scope,"protection_day"),
            entry_window=window(self.scope),workset=work,clock=lambda:self.now,writer_term=1)
        rt.metadata.create_all(self.engine)
        ident=SemanticActionIdentity("practice",self.account,"KR",self.scope.epoch,"PB1","newA","BUY_ENTRY:ENTRY",self.scope.trading_date)
        args=dict(identity=ident,attempt_id="a",client_order_key="key-a",qty=2,limit_price=Decimal(25),
            fee_buffer=Decimal(1),currency="KRW",writer_term=1,cash_snapshot_id="cash",
            custody_snapshot_id="snap",verified_fresh_cash=True,verified_entry_authorized=True,
            gate=self.ws_gate,bars=self.daily,style="ENTRY_PULLBACK",daily_source="fixture-native-prior",
            verified_daily_source=True,pivot=40.0,trigger_ok=True,setup_ok=True,max_quote_age=timedelta(seconds=3),
            policy_witness="fixture-policy-v1",kr_order_witness=KRBuyOrderWitness("portfolio-A","LIMIT",True))
        arm=dict(identity=ident,symbol="005930",attempt_id="a",writer_term=1,custody_snapshot_id="snap",
            cash_snapshot_id="cash",verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True)
        return rt,ident,args,arm

    def test_native_buy_requires_witness_and_exact_fresh_linked_preio(self):
        from trader.compact_core_v4.buy_preio_fence import IsolatedBuyPreIOFence
        rt,ident,args,arm=self.setup_native_buy()
        self.assertEqual("KR_RUNTIME_FENCED",rt.reserve_verified_entry(self.claim,**{k:v for k,v in args.items() if k!="kr_order_witness"}).status)
        self.assertEqual("KR_NATIVE_ENTRY_EVIDENCE_UNPROVEN",rt.reserve_verified_entry(self.claim,**(args|{"kr_order_witness":KRBuyOrderWitness("portfolio-A","MARKET",True)})).status)
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",rt.reserve_verified_entry(self.claim,**args).status)
        self.assertIsNone(IsolatedBuyPreIOFence(self.buy).arm(scope=self.scope,**arm))
        self.assertIsNone(rt.arm_buy(**(arm|{"symbol":"000660"})))
        p=rt.arm_buy(**arm);self.assertIsNotNone(p)
        self.now+=timedelta(seconds=4)
        t=FakeTransport()
        self.assertEqual("FINAL_PREIO_FENCED",rt.dispatch_buy_fake(p,t,verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True))
        self.assertEqual([],t.requests)
        self.assertIsNone(rt.arm_buy(**arm))

    def test_native_buy_partial_final_receipt_after_close_and_restart(self):
        from dataclasses import replace
        from trader.compact_core_v4.kr_buy_native_amount import NativeKRBuyBook
        from trader.compact_core_v4.kr_sell_native_amount import raw_rows_digest
        from trader.settlement.schema import applications,evidence
        rt,ident,args,arm=self.setup_native_buy()
        settlement_metadata.drop_all(self.engine);settlement_metadata.create_all(self.engine)
        self._settlement_created=True
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",rt.reserve_verified_entry(self.claim,**args).status)
        p=rt.arm_buy(**arm);t=FakeTransport()
        self.assertEqual("FAKE_ACK_OBSERVED",rt.dispatch_buy_fake(p,t,verified_fresh_quote=True,
                                                        verified_entry_authorized=True,verified_fresh_cash=True))
        with self.engine.connect() as c:
            j=c.execute(sa.select(self.g.dispatch_journal).where(self.g.dispatch_journal.c.attempt_id=="a")).mappings().one()
        bound=dict(identity=ident,symbol="005930",attempt_id="a",client_key="key-a")
        receipt=RetainedKRAck("ORIGINAL_SUBMIT_RECEIPT",True,j["kr_native_intent"],j["token_digest"],
            self.now+timedelta(milliseconds=500),{"rt_cd":"0","output":{"ODNO":"123"}})
        self.assertEqual("BUY_ACK_BOUND_NO_DISPATCH",rt.receipts.bind_buy_ack(**bound,receipt=receipt))
        from zoneinfo import ZoneInfo
        row=dict(pdno="005930",ord_dt=self.scope.trading_date.strftime("%Y%m%d"),
                 sll_buy_dvsn_cd="02",ord_qty="2",tot_ccld_qty="1",tot_ccld_amt="24",avg_prvs="24",
                 odno="0000000123",ord_tmd=self.now.astimezone(ZoneInfo("Asia/Seoul")).strftime("%H%M%S"),
                 market="J",ord_dvsn_cd="00",ord_unpr="25",rmn_qty="1",cncl_cfrm_qty="0",rjct_qty="0")
        def book(**changes):
            r=row|changes
            return NativeKRBuyBook(self.account,self.scope.epoch,self.scope.trading_date,
                "kis_authenticated_order_book",True,True,"query",1,(r,),raw_rows_digest((r,)))
        def receive(b):return rt.receipts.receive_buy(**bound,broker_order_no="0000000123",book=b)
        for b in (book(ord_unpr="26"),book(ord_tmd="130000"),book(rmn_qty="0"),book(ord_dvsn_cd="01"),
                  replace(book(),complete=False)):
            with self.assertRaises(SettlementConflict):receive(b)
        self.assertEqual(0,self.count(self.g.receipts));self.assertEqual(0,self.count(applications))
        d=receive(book())
        with self.engine.begin() as c:
            saved=c.execute(sa.select(self.g.receipts.c.native_kr_book_proof).where(self.g.receipts.c.digest==d)).scalar_one()
            c.execute(self.g.receipts.update().where(self.g.receipts.c.digest==d).values(native_kr_book_proof=dict(saved,digest="bad")))
        with self.assertRaises(SettlementConflict):rt.receipts.drain_buy(d)
        self.assertEqual(0,self.count(applications))
        with self.engine.begin() as c:
            c.execute(self.g.receipts.update().where(self.g.receipts.c.digest==d).values(native_kr_book_proof=saved))
        self.now=at(15,40);self.engine.dispose()
        self.g=IsolatedReservationGateway(self.engine);self.buy=IsolatedBuyCashGate(self.g)
        rt=IsolatedKRSessionRuntime(gateway=self.g,cash_gate=self.buy,protection_window=window(self.scope,"protection_day"),
                                 entry_window=None,workset=rt._workset,clock=lambda:self.now,writer_term=1)
        recovered=rt.receipts.discover_pending().attempts
        self.assertEqual(1,len(recovered))
        self.assertEqual("READY_FOR_REVALIDATION",recovered[0].status)
        self.assertEqual((("BUY",d),),tuple((r.side,r.digest) for r in recovered[0].receipts))
        from trader.compact_core_v4.receipt_recovery import drain_pending_receipts
        recovered=drain_pending_receipts(rt.receipts)
        self.assertEqual(((d,"APPLIED"),),recovered.attempts[0].results)
        self.assertFalse(recovered.limit_reached)
        self.assertEqual(d,receive(replace(book(),query_id="later-query")))
        self.assertEqual("APPLIED",rt.receipts.drain_buy(d))
        final=book(tot_ccld_qty="2",tot_ccld_amt="49",avg_prvs="24",rmn_qty="0")
        f=receive(final)
        self.assertEqual("APPLIED",rt.receipts.drain_buy(f))
        self.assertEqual(f,receive(final))
        self.assertEqual("APPLIED",rt.receipts.drain_buy(f))
        with self.engine.connect() as c:
            a=c.execute(sa.select(applications)).mappings().one()
            r=c.execute(sa.select(self.buy.reserved).where(self.buy.reserved.c.attempt_id=="a")).mappings().one()
            h=c.execute(sa.select(self.g.custody).where(self.g.custody.c.symbol=="005930")).mappings().one()
            cash=c.execute(sa.select(self.buy.cash).where(self.buy.cash.c.market=="KR",self.buy.cash.c.account==self.account)).mappings().one()
        self.assertEqual((2,Decimal(49)),(a["applied_qty"],a["applied_notional"]))
        self.assertEqual((2,49_000_000,False),(r["filled_qty"],r["filled_cost_micros"],r["terminal"]))
        self.assertEqual((2,True),(h["holding"],h["uncertain"]))
        self.assertTrue(cash["uncertain"]);self.assertEqual(2,self.count(evidence));self.assertEqual(["a"],t.requests)
        from trader.compact_core_v4.buy_cash_refresh import TerminalBuyCashProof,IsolatedBuyCashRefresh
        from trader.compact_core_v4.close_review import FinalBrokerSnapshot,FinalBrokerHolding
        from trader.compact_core_v4.kr_buy_cash_source import KRBuyCashSource,KRBuyFeeWitness,kr_buy_cash_source_digest
        broker=FinalBrokerSnapshot(self.scope,self.now,"b"*64,True,True,"KRW",Decimal(49),
            (FinalBrokerHolding("005930",2,2),))
        source=KRBuyCashSource(broker,final,KRBuyFeeWitness(self.account,self.scope.epoch,
            "0000000123",self.scope.trading_date,Decimal(1),"f"*64,True))
        proof=TerminalBuyCashProof("cash","cash-new",cash["revision"],1,"0000000123","KRX","KRW",
            Decimal(49),Decimal(1),Decimal(49),kr_buy_cash_source_digest(source),True,True)
        self.assertEqual("KR_BUY_NATIVE_TERMINAL_CASH_REQUIRED",IsolatedBuyCashRefresh(self.buy).refresh(
            identity=ident,symbol="005930",attempt_id="a",proof=proof))
        for bad in (replace(source,book=book()),replace(source,fee=replace(source.fee,authoritative=False)),
                    replace(source,broker=replace(broker,holdings=(FinalBrokerHolding("005930",3,3),))),
                    replace(source,broker=replace(broker,observed_at=self.now-timedelta(minutes=3)))):
            bp=replace(proof,source_digest=kr_buy_cash_source_digest(bad))
            self.assertIn(rt.refresh_buy_cash(**bound,proof=bp,source=bad),
                ("KR_BUY_NATIVE_TERMINAL_CASH_REQUIRED","KR_BUY_NATIVE_CASH_CUSTODY_MISMATCH"))
        self.assertEqual("CASH_REFRESHED_FULL_BUY_NO_ORDER_AUTHORITY",rt.refresh_buy_cash(**bound,proof=proof,source=source))
        self.assertEqual("CASH_REFRESH_ALREADY_APPLIED",rt.refresh_buy_cash(**bound,proof=proof,source=source))
        with self.engine.connect() as c:
            r=c.execute(sa.select(self.buy.reserved).where(self.buy.reserved.c.attempt_id=="a")).mappings().one()
            cash=c.execute(sa.select(self.buy.cash).where(self.buy.cash.c.market=="KR",self.buy.cash.c.account==self.account)).mappings().one()
            h=c.execute(sa.select(self.g.custody).where(self.g.custody.c.symbol=="005930")).mappings().one()
        self.assertTrue(r["terminal"]);self.assertEqual(49_000_000,cash["spendable_micros"]);self.assertFalse(cash["uncertain"])
        self.assertTrue(h["uncertain"])
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",rt.refresh_custody(symbol="005930",
            expected_revision=h["revision"],previous_snapshot_id=h["snapshot_id"],new_snapshot_id="fresh",
            broker_holding=2,broker_orderable=2,verified_fresh_custody=True))

        # Same complete original after terminal cash/holding refresh, including
        # restart: measure exact receive+drain DB statements with fast path on/off.
        from unittest.mock import patch
        from trader.compact_core_v4.buy_settlement_inbox import IsolatedBuySettlementInbox
        self.engine.dispose()
        self.g=IsolatedReservationGateway(self.engine);self.buy=IsolatedBuyCashGate(self.g)
        rt=IsolatedKRSessionRuntime(gateway=self.g,cash_gate=self.buy,protection_window=window(self.scope,"protection_day"),
                                 entry_window=None,workset=rt._workset,clock=lambda:self.now,writer_term=1)
        def replay():
            for _ in range(10):
                self.assertEqual(f,receive(replace(final,query_id="fresh-complete-original")))
                self.assertEqual("APPLIED",rt.receipts.drain_buy(f))
        def count_replay():
            statements=[]
            def record(c,cursor,s,params,context,many):statements.append(s)
            sa.event.listen(self.engine,"before_cursor_execute",record)
            try:replay()
            finally:sa.event.remove(self.engine,"before_cursor_execute",record)
            writes=sum(q.lstrip().upper().startswith(("INSERT","UPDATE","DELETE")) for q in statements)
            return len(statements),sum("FOR UPDATE" in q.upper() for q in statements),writes
        with patch.object(IsolatedBuySettlementInbox,"_exact_closed_pb1_replay",return_value=False):
            baseline=count_replay()
        optimized=count_replay()
        print(f"NATIVE_TERMINAL_PB1_BUY_REPLAY baseline={baseline} optimized={optimized}")
        self.assertLess(optimized[0],baseline[0])
        self.assertEqual(0,optimized[1])
        self.assertEqual(0,optimized[2])
        self.assertEqual(2,self.count(evidence));self.assertEqual(2,self.count(self.g.receipts))
        self.assertEqual(["a"],t.requests)
        # Partial and contradictory/new original economics still take full
        # path. A corrupted durable proof must not be accepted as a cache hit.
        self.assertEqual(d,receive(book()))
        self.assertEqual("APPLIED",rt.receipts.drain_buy(d))
        with self.engine.begin() as c:
            saved=c.execute(sa.select(self.g.receipts.c.native_kr_book_proof).where(self.g.receipts.c.digest==f)).scalar_one()
            c.execute(self.g.receipts.update().where(self.g.receipts.c.digest==f).values(native_kr_book_proof=dict(saved,digest="corrupt")))
        with self.assertRaises(SettlementConflict):receive(final)
        with self.assertRaises(SettlementConflict):rt.receipts.drain_buy(f)
        with self.engine.begin() as c:
            c.execute(self.g.receipts.update().where(self.g.receipts.c.digest==f).values(native_kr_book_proof=saved))
        with self.assertRaises(SettlementConflict):receive(replace(final,complete=False))
        changed=book(tot_ccld_qty="2",tot_ccld_amt="48",avg_prvs="24",rmn_qty="0")
        conflict=receive(changed)
        self.assertNotEqual(f,conflict)
        self.assertEqual("CONFLICT",rt.receipts.drain_buy(conflict))
        with self.engine.connect() as c:
            a=c.execute(sa.select(applications)).mappings().one()
            r=c.execute(sa.select(self.buy.reserved).where(self.buy.reserved.c.attempt_id=="a")).mappings().one()
        self.assertEqual((2,Decimal(49)),(a["applied_qty"],a["applied_notional"]))
        self.assertEqual((2,49_000_000,True),(r["filled_qty"],r["filled_cost_micros"],r["terminal"]))

    def test_native_ws_bar_to_runtime_buy_and_fake_dispatch(self):
        rt,ident,args,arm=self.setup_native_buy()
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",rt.reserve_verified_entry(self.claim,**args).status)
        p=rt.arm_buy(**arm);self.assertIsNotNone(p)
        t=FakeTransport()
        self.assertEqual("FAKE_ACK_OBSERVED",rt.dispatch_buy_fake(p,t,verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True))
        self.assertEqual(["a"],t.requests)
        self.assertIsNone(rt.arm_buy(**arm))
        with self.engine.connect() as c:
            j=c.execute(sa.select(self.g.dispatch_journal).where(self.g.dispatch_journal.c.attempt_id=="a")).mappings().one()
        self.assertEqual("BUY",j["kr_native_intent"]["side"])
        self.assertEqual(25_000_000,j["kr_native_intent"]["price_micros"])
        self.assertEqual("portfolio-A",j["kr_native_intent"]["portfolio_epoch_id"])
        bound=dict(identity=ident,symbol="005930",attempt_id="a",client_key="key-a")
        receipt=RetainedKRAck("ORIGINAL_SUBMIT_RECEIPT",True,j["kr_native_intent"],j["token_digest"],
            self.now+timedelta(milliseconds=500),{"rt_cd":"0","output":{"ODNO":"123"}})
        from dataclasses import replace
        for bad in (replace(receipt,source="GUESSED"),replace(receipt,dispatch_token_digest="a"*64),
                    replace(receipt,intent=dict(receipt.intent,requested_qty=3)),
                    replace(receipt,response={"rt_cd":"0","output":{"ODNO":"123","_stub":True}})):
            with self.assertRaises(SettlementConflict):rt.receipts.bind_buy_ack(**bound,receipt=bad)
        with self.assertRaises(SettlementConflict):
            rt.receipts.buy.bind_ack(**bound,broker_order_no="0000000123",exchange="KRX",proof_digest="raw",authoritative_ack=True)
        self.assertEqual("BUY_ACK_BOUND_NO_DISPATCH",rt.receipts.bind_buy_ack(**bound,receipt=receipt))
        from trader.compact_core_v4.buy_settlement_inbox import IsolatedBuySettlementInbox
        from trader.settlement.core import SettlementObservation
        obs=SettlementObservation("practice","KR",self.account,self.scope.epoch,"PB1","newA","key-a",
                self.scope.trading_date,"KRX","0000000123","BUY",2,1,"KIS_ORDER_CUMULATIVE_ACTUAL","raw","KRW",execution_price=Decimal(25))
        with self.assertRaisesRegex(SettlementConflict,"KR_BUY_LINKED_ORIGINAL_BOOK_REQUIRED"):
            IsolatedBuySettlementInbox(self.buy).receive(identity=ident,symbol="005930",attempt_id="a",observation=obs,authoritative_fill=True)
        self.assertEqual(0,self.count(self.g.receipts))
        self.engine.dispose()
        self.assertEqual("BUY_ACK_ALREADY_BOUND",rt.receipts.bind_buy_ack(**bound,receipt=receipt))
        with self.assertRaises(SettlementConflict):
            rt.receipts.buy.bind_ack(**bound,broker_order_no="0000000123",exchange="KRX",proof_digest="raw",authoritative_ack=True)
        self.assertEqual("BUY_ACK_IDENTITY_CONFLICT_FENCED",rt.receipts.bind_buy_ack(**bound,
            receipt=replace(receipt,response={"rt_cd":"0","output":{"ODNO":"124"}})))
        rt.metadata.drop_all(self.engine)
