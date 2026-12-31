"""Actual isolated KR candidate BUY -> native fill -> independent PB1 protection."""
from dataclasses import replace
from decimal import Decimal
from datetime import timedelta
from unittest.mock import patch
import unittest
import sqlalchemy as sa
import os

import test_kr_session_runtime as fixture
from trader.compact_core_v4.decision_events import DecisionWorkset,Lane
from trader.compact_core_v4.prep_workset import PrepLockEvidence,build_workset
from trader.compact_core_v4.kr_session_runtime import IsolatedKRSessionRuntime
from trader.compact_core_v4.kr_ack_evidence import RetainedKRAck
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.compact_core_v4.kr_buy_native_amount import NativeKRBuyBook
from trader.compact_core_v4.kr_sell_native_amount import raw_rows_digest
from trader.compact_core_v4.close_review import FinalBrokerSnapshot,FinalBrokerHolding
from trader.compact_core_v4.kr_buy_cash_source import KRBuyCashSource,KRBuyFeeWitness,kr_buy_cash_source_digest
from trader.compact_core_v4.buy_cash_refresh import TerminalBuyCashProof
from trader.compact_core_v4.recovery_sources import OriginalBalance,CustodyRow,balance_rows_digest
from trader.compact_core_v4.holding_ownership import BrokerHolding,OwnershipWitness,verify_holdings
from trader.compact_core_v4.reservation_gateway import IsolatedReservationGateway
from trader.compact_core_v4.buy_cash_gate import IsolatedBuyCashGate
from trader.settlement.schema import metadata as settlement_metadata,applications
from trader.kr.us_standard_profit_parity import build_new_swing_parity_contract
from test_kr_session_gate import at,window,quote

class KRBuyProtectionBridge(unittest.TestCase):
    setUp=fixture.KRRuntimeBuy.setUp
    tearDown=fixture.KRRuntimeBuy.tearDown
    count=fixture.KRRuntimeBuy.count
    make=fixture.KRRuntimeBuy.make
    make_ws=fixture.KRRuntimeBuy.make_ws
    ws_trade=fixture.KRRuntimeBuy.ws_trade
    setup_native_buy=fixture.KRRuntimeBuy.setup_native_buy

    def init(self,*,both_eligible=False):
        self.rt,self.ident,args,arm=self.setup_native_buy()
        settlement_metadata.drop_all(self.engine);settlement_metadata.create_all(self.engine)
        self._settlement_created=True
        with self.engine.begin() as c:
            c.execute(self.g.binding.delete().where(self.g.binding.c.market=="KR",self.g.binding.c.symbol=="005930",
                self.g.binding.c.lifecycle!="newA"))
            for sym,owner,life,qty in (("086280","PB1","manual-hold",4),("122630","KR_INFINITE","kode",66)):
                c.execute(self.g.custody.insert().values(market="KR",account=self.account,symbol=sym,snapshot_id="old",
                    holding=qty,orderable=qty,uncertain=False))
                c.execute(self.g.binding.insert().values(market="KR",account=self.account,epoch=self.scope.epoch,
                    owner=owner,lifecycle=life,symbol=sym))
        prep=PrepLockEvidence(self.scope,("005930",),("000660",),frozenset({"005930","000660"} if both_eligible else {"005930"}),"a"*64,True)
        self.prep=build_workset(scope=self.scope,pb1_holdings=frozenset({"086280"}),infinite_holdings=frozenset({"122630"}),
            verified_position_ownership=True,prep=prep).workset
        self.rt=self.connect()
        self.rt._inbox.initialize_pb1_symbols(self.prep,capacity_per_symbol=4,term=1)
        self.rt._inbox.initialize(self.scope,Lane.INFINITE_PROTECTION,capacity=4,term=1)
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.rt.reserve_verified_entry(self.claim,**args).status)
        buy_permit=self.rt.arm_buy(**arm);self.t=FakeTransport()
        self.assertEqual("FAKE_ACK_OBSERVED",self.rt.dispatch_buy_fake(buy_permit,self.t,
            verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True))
        with self.engine.connect() as db:
            j=db.execute(sa.select(self.g.dispatch_journal).where(self.g.dispatch_journal.c.attempt_id=="a")).mappings().one()
        self.bound=dict(identity=self.ident,symbol="005930",attempt_id="a",client_key="key-a")
        receipt=RetainedKRAck("ORIGINAL_SUBMIT_RECEIPT",True,j["kr_native_intent"],j["token_digest"],
            self.now+timedelta(milliseconds=500),{"rt_cd":"0","output":{"ODNO":"123"}})
        self.assertEqual("BUY_ACK_BOUND_NO_DISPATCH",self.rt.receipts.bind_buy_ack(**self.bound,receipt=receipt))
        from zoneinfo import ZoneInfo
        self.original=dict(pdno="005930",ord_dt=self.scope.trading_date.strftime("%Y%m%d"),sll_buy_dvsn_cd="02",ord_qty="2",
            tot_ccld_qty="1",tot_ccld_amt="24",avg_prvs="24",odno="0000000123",
            ord_tmd=self.now.astimezone(ZoneInfo("Asia/Seoul")).strftime("%H%M%S"),market="J",ord_dvsn_cd="00",
            ord_unpr="25",rmn_qty="1",cncl_cfrm_qty="0",rjct_qty="0")
        self.calls=0

    def connect(self):
        return IsolatedKRSessionRuntime(gateway=self.g,cash_gate=self.buy,protection_window=window(self.scope,"protection_day"),
            entry_window=window(self.scope),workset=self.prep,clock=lambda:self.now,writer_term=1)

    def receipt(self,final=False):
        r=self.original|({"tot_ccld_qty":"2","tot_ccld_amt":"49","rmn_qty":"0"} if final else {})
        book=NativeKRBuyBook(self.account,self.scope.epoch,self.scope.trading_date,
            "kis_authenticated_order_book",True,True,"query",1,(r,),raw_rows_digest((r,)))
        digest=self.rt.receipts.receive_buy(**self.bound,broker_order_no="0000000123",book=book)
        self.assertEqual("APPLIED",self.rt.receipts.drain_buy(digest))
        return digest,book

    def cash_refresh(self,book):
        self.now+=timedelta(seconds=1)
        with self.engine.connect() as db:
            c=db.execute(sa.select(self.buy.cash).where(self.buy.cash.c.market=="KR",self.buy.cash.c.account==self.account)).mappings().one()
        broker=FinalBrokerSnapshot(self.scope,self.now,"b"*64,True,True,"KRW",Decimal(49),
            (FinalBrokerHolding("005930",2,2),FinalBrokerHolding("086280",4,4),FinalBrokerHolding("122630",66,66)))
        source=KRBuyCashSource(broker,book,KRBuyFeeWitness(self.account,self.scope.epoch,"0000000123",
            self.scope.trading_date,Decimal(1),"f"*64,True))
        proof=TerminalBuyCashProof("cash","cash-new",c["revision"],1,"0000000123","KRX","KRW",
            Decimal(49),Decimal(1),Decimal(49),kr_buy_cash_source_digest(source),True,True)
        self.assertEqual("CASH_REFRESHED_FULL_BUY_NO_ORDER_AUTHORITY",self.rt.refresh_buy_cash(**self.bound,proof=proof,source=source))

    def balance(self,scope,*,qty=2,complete=True,missing=False):
        self.calls+=1
        rows=(CustodyRow("086280",4,4),CustodyRow("122630",66,66))+( () if missing else (CustodyRow("005930",qty,qty),))
        return OriginalBalance(scope.market,self.account,scope.epoch,scope.trading_date,self.now,
            "kis_authenticated_balance",True,complete,True,rows,balance_rows_digest(rows))

    def admit(self,digest,**changes):
        args=dict(digest=digest,read_balance=self.balance,capacity_per_symbol=4)|changes
        return self.rt.admit_committed_pb1_buy(**args)

    def test_actual_filled_candidate_protection_reopen_and_single_sell(self):
        self.init()
        part,_=self.receipt()
        self.assertEqual("KR_NEW_HOLDING_EVIDENCE_UNPROVEN",self.admit(part))
        self.assertEqual(0,self.calls)
        final,book=self.receipt(True)
        self.assertEqual("KR_NEW_HOLDING_EVIDENCE_UNPROVEN",self.admit(final))
        self.assertEqual(0,self.calls)
        self.cash_refresh(book)
        self.assertEqual("KR_NEW_HOLDING_PROTECTION_ADMITTED",self.admit(final))
        self.assertEqual(1,self.calls)
        self.assertEqual(self.prep.entry_candidates,self.rt._workset.entry_candidates)
        self.assertEqual(self.prep.observation_candidates,self.rt._workset.observation_candidates)
        self.assertEqual(frozenset({"086280","005930"}),self.rt._workset.pb1_holdings)
        self.assertEqual(frozenset({"122630"}),self.rt._workset.infinite_holdings)
        self.engine.dispose();self.g=IsolatedReservationGateway(self.engine);self.buy=IsolatedBuyCashGate(self.g);self.rt=self.connect()
        self.assertEqual("KR_NEW_HOLDING_PROTECTION_ADMITTED",self.admit(final))
        self.exercise_admitted_sell_close()
        self.assertEqual("KR_NEW_HOLDING_SESSION_FENCED",self.admit(final))

    def exercise_admitted_sell_close(self):
        # Durable membership is restored exactly once, no extra capacity.
        with self.engine.connect() as db:
            k=self.rt._inbox.key(self.scope,Lane.PB1_PROTECTION)
            self.assertEqual(8,db.execute(sa.select(self.rt._inbox.lanes.c.capacity).where(self.rt._inbox.lanes.c.key==k)).scalar_one())
            self.assertEqual({"005930","086280"},set(db.execute(sa.select(self.rt._inbox.symbols.c.symbol).where(
                self.rt._inbox.symbols.c.lane_key==k)).scalars()))
            snapshot=db.execute(sa.select(self.g.custody.c.snapshot_id).where(self.g.custody.c.symbol=="005930")).scalar_one()
        q=quote(self.scope,"005930",self.now,20,1)
        self.assertEqual(("QUEUED",),self.rt.offer_quote(q))
        claim=self.rt.claim_next(Lane.PB1_PROTECTION,term=1).claim
        self.assertEqual("005930",claim.item.event.symbol)
        hp=verify_holdings(scope=self.scope,broker_rows=(BrokerHolding(self.scope,"005930",2,2),),
            ledger_rows=(OwnershipWitness(self.scope,"005930","PB1","newA",2),),
            broker_snapshot_complete=True,ledger_scope_verified=True)
        pos=dict(env="practice",strategy="pb1_pullback_close",status="OPEN",position_origin="SYSTEM",position_book="SWING_BOOK",
            exit_policy_family="SWING_STAGED_EXIT",code="005930",position_cycle_id="newA",position_lifecycle_id="native-life-newA",
            portfolio_epoch_id="portfolio-A",trading_epoch_id=self.scope.epoch,avg_buy_price=24.5,stop_price_at_entry=23.0,
            qty=2,orderable_qty=2,position_meta={},entry_exit_plan_json={"exit_policy_family":"SWING_STAGED_EXIT",
                "risk_plan":{"risk_R":1.5,"initial_stop":23.0}})
        with patch.dict(os.environ,{"KR_SWING_US_PROFIT_MODE":"ACTIVE_PRACTICE","KIS_ENV":"practice"}):
            contract=build_new_swing_parity_contract(strategy_owner="PB1",exit_policy_family="SWING_STAGED_EXIT",
                trade_horizon="SWING",position_action="NEW_POSITION_BUY",account_id=self.scope.account,
                trading_epoch_id=self.scope.epoch,position_cycle_id="newA",runner_version="US_V2",code="005930")
        result=self.rt.reserve_pb1_protection(claim,holdings=hp,position=pos,contract=contract,stage_states={},
            native_tick_id="tick-1",native_mark=float(q.bid),native_price_field="bid",max_quote_age=timedelta(seconds=30),
            verified_quote_owner=True,verified_native_policy=True,verified_stage_state=True,unresolved_sell=False,other_safety_exit=False,
            order_type="MARKET",attempt_id="sell",client_order_key="client-sell",writer_term=1,custody_snapshot_id=snapshot,
            verified_fresh_custody=True)
        self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",2),(result.status,result.qty))
        permit=self.rt.arm_sell(identity=result.identity,symbol="005930",attempt_id="sell",writer_term=1,
            custody_snapshot_id=snapshot,verified_fresh_quote=True)
        self.assertIsNotNone(permit)
        self.assertEqual("FAKE_ACK_OBSERVED",self.rt.dispatch_sell_fake(permit,self.t,verified_fresh_quote=True))
        self.assertEqual("PERMIT_INVALID_OR_SPENT",self.rt.dispatch_sell_fake(permit,self.t,verified_fresh_quote=True))
        self.assertEqual(["a","sell"],self.t.requests)
        self.assertEqual(1,self.count(self.g.reservations))
        # Native original SELL partial/full evidence, not a synthetic
        # position overwrite, reaches the existing Close comparator.
        from zoneinfo import ZoneInfo
        from trader.compact_core_v4.kr_sell_native_amount import NativeKRSellBook
        from trader.compact_core_v4.close_order_review import FinalOrderSnapshot,FinalOrder
        from trader.compact_core_v4.us_sell_cash_refresh import KRSellCashProof
        with self.engine.connect() as db:
            j=db.execute(sa.select(self.g.dispatch_journal).where(self.g.dispatch_journal.c.attempt_id=="sell")).mappings().one()
        sell_args=dict(identity=result.identity,symbol="005930",attempt_id="sell",client_key="client-sell")
        sell_ack=RetainedKRAck("ORIGINAL_SUBMIT_RECEIPT",True,j["kr_native_intent"],j["token_digest"],
            self.now+timedelta(seconds=1),{"rt_cd":"0","output":{"ODNO":"321"}})
        self.assertEqual("ACK_BOUND_NO_DISPATCH",self.rt.receipts.bind_sell_ack(**sell_args,receipt=sell_ack))
        raw=dict(pdno="005930",ord_dt=self.scope.trading_date.strftime("%Y%m%d"),sll_buy_dvsn_cd="01",ord_dvsn_cd="01",
            ord_qty="2",tot_ccld_qty="1",tot_ccld_amt="20",avg_prvs="20",odno="0000000321",
            ord_tmd=self.now.astimezone(ZoneInfo("Asia/Seoul")).strftime("%H%M%S"),market="J",rmn_qty="1",
            cncl_cfrm_qty="0",rjct_qty="0")
        for final_row in (raw,raw|dict(tot_ccld_qty="2",tot_ccld_amt="39",avg_prvs="19",rmn_qty="0")):
            sell_book=NativeKRSellBook(self.account,self.scope.epoch,self.scope.trading_date,
                "kis_authenticated_order_book",True,True,"sell-query",1,(final_row,),raw_rows_digest((final_row,)))
            d=self.rt.receipts.receive_sell(**sell_args,broker_order_no="0000000321",book=sell_book)
            self.assertEqual("APPLIED",self.rt.receipts.drain_sell(d))
            self.assertEqual("APPLIED",self.rt.receipts.drain_sell(d))
        self.now=at(15,31)
        self.engine.dispose();self.g=IsolatedReservationGateway(self.engine);self.buy=IsolatedBuyCashGate(self.g);self.rt=self.connect()
        with self.engine.connect() as db:
            h=db.execute(sa.select(self.g.custody).where(self.g.custody.c.symbol=="005930")).mappings().one()
            c=db.execute(sa.select(self.buy.cash).where(self.buy.cash.c.market=="KR")).mappings().one()
            records=db.execute(sa.select(applications.c.side,applications.c.applied_qty,applications.c.applied_notional)).all()
        self.assertEqual([("BUY",2,Decimal(49)),("SELL",2,Decimal(39))],sorted(records))
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",self.rt.refresh_custody(symbol="005930",
            expected_revision=h["revision"],previous_snapshot_id=h["snapshot_id"],new_snapshot_id="post-sell",
            broker_holding=0,broker_orderable=0,verified_fresh_custody=True))
        broker=FinalBrokerSnapshot(self.scope,self.now,"b"*64,True,True,"KRW",Decimal(87),
            (FinalBrokerHolding("086280",4,4),FinalBrokerHolding("122630",66,66)))
        orders=FinalOrderSnapshot(self.scope,self.now,"c"*64,True,(
            FinalOrder("005930","KRX","0000000123","BUY",2,2,0,0,Decimal(49)),
            FinalOrder("005930","KRX","0000000321","SELL",2,2,0,0,Decimal(39))))
        cash_proof=KRSellCashProof(self.scope,c["snapshot_id"],"sell-cash",c["revision"],1,orders,broker)
        self.assertEqual("SELL_CASH_REFRESHED_NO_ORDER_AUTHORITY",self.rt.refresh_sell_cash(cash_proof))
        reviewed=self.rt.review_close(expected_holdings=frozenset({"086280","122630"}),day_exit_symbols=frozenset(),
            broker_snapshot=broker,original_orders=orders)
        self.assertEqual("ISOLATED_FULL_CLOSE_COMPARISON_CLEAR",reviewed.state,reviewed)

    def test_incomplete_missing_quantity_and_owner_are_not_admission(self):
        self.init();self.receipt();digest,book=self.receipt(True);self.cash_refresh(book)
        with self.engine.begin() as db:
            db.execute(self.g.binding.insert().values(market="KR",account=self.account,epoch=self.scope.epoch,
                owner="PB1",lifecycle="competing",symbol="005930"))
        self.assertEqual("KR_NEW_HOLDING_BALANCE_OWNER_UNPROVEN",self.admit(digest))
        # Synthetic fixture returns to exact established original owner.
        with self.engine.begin() as db:
            db.execute(self.g.binding.delete().where(self.g.binding.c.lifecycle=="competing"))
        self.assertEqual("KR_NEW_HOLDING_BALANCE_SOURCE_UNVERIFIED",self.admit(digest,
            read_balance=lambda s:self.balance(s,complete=False)))
        self.now+=timedelta(seconds=5)
        self.assertEqual("KR_NEW_HOLDING_BALANCE_SYMBOL_MISSING",self.admit(digest,
            read_balance=lambda s:self.balance(s,missing=True)))
        self.assertEqual("KR_NEW_HOLDING_BROKER_LEDGER_HOLDING_MISMATCH",self.admit(digest,
            read_balance=lambda s:self.balance(s,qty=3)))
        self.assertEqual((),self.rt.offer_quote(quote(self.scope,"005930",self.now,20,1)))
        self.assertEqual(frozenset({"086280"}),self.rt._workset.pb1_holdings)
        self.assertEqual(0,self.count(self.g.reservations))


    def test_first_holding_creates_lane_and_wrong_scope_cannot_expand(self):
        self.init()
        # Real initial empty PB1 roster fixture: dedicated holdings alone
        # cannot create the ordinary lane. No production records.
        with self.engine.begin() as db:
            k=self.rt._inbox.key(self.scope,Lane.PB1_PROTECTION)
            db.execute(self.rt._inbox.symbols.delete().where(self.rt._inbox.symbols.c.lane_key==k))
            db.execute(self.rt._inbox.lanes.delete().where(self.rt._inbox.lanes.c.key==k))
        self.prep=replace(self.prep,pb1_holdings=frozenset())
        self.rt=self.connect()
        self.receipt();digest,book=self.receipt(True);self.cash_refresh(book)
        self.assertEqual("KR_NEW_HOLDING_EVIDENCE_UNPROVEN",self.admit("a"*64))
        self.assertEqual(0,self.calls)
        self.assertEqual("KR_NEW_HOLDING_PROTECTION_ADMITTED",self.admit(digest))
        self.assertEqual(frozenset({"005930"}),self.rt._workset.pb1_holdings)
        with self.engine.connect() as db:
            self.assertEqual(4,db.execute(sa.select(self.rt._inbox.lanes.c.capacity).where(self.rt._inbox.lanes.c.key==k)).scalar_one())
            self.assertEqual(["005930"],list(db.execute(sa.select(self.rt._inbox.symbols.c.symbol).where(
                self.rt._inbox.symbols.c.lane_key==k)).scalars()))
        self.assertEqual(("QUEUED",),self.rt.offer_quote(quote(self.scope,"005930",self.now,20,1)))
        self.assertEqual(("QUEUED",),self.rt.offer_quote(quote(self.scope,"122630",self.now,20,1)))
        self.assertEqual("KR_INFINITE_OWNER_ROUTE_REQUIRED",self.rt.claim_next(Lane.INFINITE_PROTECTION,term=1).status)
