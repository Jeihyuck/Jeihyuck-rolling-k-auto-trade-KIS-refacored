"""KR isolated original typed BUY -> actual native soft-stop -> exact TP1 review.
The original legacy SELL route is exercised with FakeTransport; experimental
TP1 never reserves/arms/sends. Predeclared synthetic position lifecycle is not
presented as an authenticated original BUY field.
"""
from dataclasses import replace
from datetime import datetime,time,timedelta
from decimal import Decimal
from hashlib import sha256
import json,os,unittest
from zoneinfo import ZoneInfo
import sqlalchemy as sa
from test_kr_tp1_actual_typed_union_fixture import KRActualTypedUnion
from kr_tp1_prior_stop_fixture_proof import FixtureObservedStop,verify_original_partial_stop_fixture,read_same_day_history_fixture
from trader.compact_core_v4.kr_selective_tp1_review import freeze_new_kr_selective_tp1_review,review_kr_selective_tp1,KRPriorDailyHigh
from trader.compact_core_v4.kr_tp_stage_ledger import read_stage_ledger
from trader.compact_core_v4.kr_ack_evidence import RetainedKRAck
from trader.compact_core_v4.kr_buy_native_amount import NativeKRBuyBook
from trader.compact_core_v4.kr_sell_native_amount import NativeKRSellBook,raw_rows_digest
from trader.compact_core_v4.buy_cash_refresh import TerminalBuyCashProof
from trader.compact_core_v4.close_review import FinalBrokerSnapshot,FinalBrokerHolding
from trader.compact_core_v4.close_order_review import FinalOrderSnapshot,FinalOrder
from trader.compact_core_v4.us_sell_cash_refresh import KRSellCashProof
from trader.compact_core_v4.kr_buy_cash_source import KRBuyCashSource,KRBuyFeeWitness,kr_buy_cash_source_digest
from trader.compact_core_v4.recovery_sources import OriginalBalance,CustodyRow,balance_rows_digest
from trader.compact_core_v4.holding_ownership import BrokerHolding,OwnershipWitness,verify_holdings
from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.decision_payload import encode
from trader.kr.paper_stop36_policy import evaluate_kr_pb1_paper_stop36
from trader.execution_state import SemanticActionIdentity
from trader.settlement.schema import applications


class KRActualPriorStopFixture(unittest.TestCase):
    setUp=KRActualTypedUnion.setUp
    make=KRActualTypedUnion.make
    make_ws=KRActualTypedUnion.make_ws
    ws_trade=KRActualTypedUnion.ws_trade
    count=KRActualTypedUnion.count
    setup_typed=KRActualTypedUnion.setup_typed
    audit=KRActualTypedUnion.audit
    symbol="005930"
    # Known synthetic position source in this test BEFORE native BUY, not
    # inferred from the BUY's actual cycle/portfolio witness.
    fixture_native_lifecycle="fixture-native-life-newA"

    def tearDown(self):KRActualTypedUnion.tearDown(self)

    def setup_native_buy(self):
        rt,ident,args,arm=KRActualTypedUnion.setup_native_buy(self)
        with self.engine.begin() as c:
            self.assertEqual(1,c.execute(self.buy.cash.update().where(self.buy.cash.c.market=="KR",
                self.buy.cash.c.account==self.account).values(spendable_micros=1_000_000_000)).rowcount)
        return rt,ident,args|{"qty":10},arm

    def buy_book(self,full):
        row=self.raw|dict(ord_qty="10",tot_ccld_qty="10" if full else "4",
            tot_ccld_amt="250" if full else "100",avg_prvs="25",rmn_qty="0" if full else "6")
        book=NativeKRBuyBook(self.account,self.scope.epoch,self.scope.trading_date,"kis_authenticated_order_book",
            True,True,"fixture-buy-full" if full else "fixture-buy-partial",1,(row,),raw_rows_digest((row,)))
        receipt=self.rt.receipts.receive_buy(**self.bound,broker_order_no="0000000123",book=book)
        self.assertEqual("APPLIED",self.rt.receipts.drain_buy(receipt));return receipt,book

    def buy_terminal(self):
        self.setup_typed()
        part,_=self.buy_book(False)
        self.assertNotEqual("TYPED_TERMINAL_BUY_COMMITMENT_AUDIT_ONLY",self.audit(part).status)
        full,book=self.buy_book(True)
        self.assertNotEqual("TYPED_TERMINAL_BUY_COMMITMENT_AUDIT_ONLY",self.audit(full).status)
        self.now+=timedelta(seconds=1)
        with self.engine.connect() as c:cash=c.execute(sa.select(self.buy.cash).where(self.buy.cash.c.market=="KR",self.buy.cash.c.account==self.account)).mappings().one()
        broker=FinalBrokerSnapshot(self.scope,self.now,"b"*64,True,True,"KRW",Decimal(749),(FinalBrokerHolding(self.symbol,10,10),))
        source=KRBuyCashSource(broker,book,KRBuyFeeWitness(self.account,self.scope.epoch,"0000000123",self.scope.trading_date,Decimal(1),"f"*64,True))
        proof=TerminalBuyCashProof("cash","cash-new",cash["revision"],1,"0000000123","KRX","KRW",Decimal(250),Decimal(1),Decimal(749),kr_buy_cash_source_digest(source),True,True)
        self.assertEqual("CASH_REFRESHED_FULL_BUY_NO_ORDER_AUTHORITY",self.rt.refresh_buy_cash(**self.bound,proof=proof,source=source))
        self.original_buy=self.audit(full)
        self.assertEqual(("TYPED_TERMINAL_BUY_COMMITMENT_AUDIT_ONLY",10,Decimal(250)),
            (self.original_buy.status,self.original_buy.verified_applied_qty,self.original_buy.verified_applied_notional))
        self.assertEqual("KR_NEW_HOLDING_PROTECTION_ADMITTED",
            self.rt.admit_committed_pb1_buy(digest=full,read_balance=lambda s:self.balance(s,10),capacity_per_symbol=4))
        self.buy_native_book=book
        self.assertIsNone(json.loads(self.original_buy.binding_json)["candidate_lifecycle_id"])
        self.assertEqual("portfolio-A",self.original_buy.context.native_kr_buy_proof["portfolio_epoch_id"])

    def balance(self,scope,qty):
        rows=(CustodyRow(self.symbol,qty,qty),)
        return OriginalBalance(scope.market,self.account,scope.epoch,scope.trading_date,self.now,
            "kis_authenticated_balance",True,True,True,rows,balance_rows_digest(rows))

    def position(self,qty,meta=None):
        return dict(env="practice",strategy="pb1_pullback_close",status="OPEN",position_origin="SYSTEM",position_book="SWING_BOOK",
            exit_policy_family="SWING_STAGED_EXIT",code=self.symbol,position_cycle_id=self.ident.lifecycle_id,
            position_lifecycle_id=self.fixture_native_lifecycle,portfolio_epoch_id="portfolio-A",trading_epoch_id=self.scope.epoch,
            avg_buy_price=25.,stop_price_at_entry=23.,qty=qty,orderable_qty=qty,position_meta=meta or {},
            entry_exit_plan_json={"exit_policy_family":"SWING_STAGED_EXIT","risk_plan":{"risk_R":2.,"initial_stop":23.}})

    def current_price(self,bid,ask,volume,qty):
        self.now+=timedelta(seconds=1)
        q=self.ws_trade(bid=str(bid),ask=str(ask),volume=str(volume))
        self.assertTrue(self.ws_gate.is_event_current(self.ws_owner,q.event))
        self.assertEqual(("QUEUED",),self.rt.offer_quote(q))
        out=self.rt.claim_next(Lane.PB1_PROTECTION,term=1)
        self.assertEqual("CLAIMED",out.status)
        self.assertEqual(q,out.claim.item.quote)
        hp=verify_holdings(scope=self.scope,broker_rows=(BrokerHolding(self.scope,self.symbol,qty,qty),),
            ledger_rows=(OwnershipWitness(self.scope,self.symbol,"PB1",self.ident.lifecycle_id,qty),),
            broker_snapshot_complete=True,ledger_scope_verified=True)
        with self.engine.connect() as c:h=c.execute(sa.select(self.g.custody).where(self.g.custody.c.market=="KR",
            self.g.custody.c.account==self.account,self.g.custody.c.symbol==self.symbol)).mappings().one()
        self.assertEqual((qty,qty,False),(h["holding"],h["orderable"],h["uncertain"]))
        return out.claim,hp,h["snapshot_id"]

    def reserve_original_stop(self,claim,hp,snapshot,pos,tick,attempt):
        return self.rt.reserve_pb1_protection(claim,holdings=hp,position=pos,contract=self.base,stage_states={},
            native_tick_id=tick,native_mark=float(claim.item.quote.bid),native_price_field="bid",
            max_quote_age=timedelta(seconds=5),verified_quote_owner=True,verified_native_policy=True,
            verified_stage_state=True,unresolved_sell=False,other_safety_exit=False,order_type="MARKET",
            attempt_id=attempt,client_order_key="key-"+attempt,writer_term=1,custody_snapshot_id=snapshot,
            verified_fresh_custody=True)

    def cutoff_history(self,book,observed=None,*,at=None,buy=None):
        # Separate explicit fake original full-book read at the decision
        # cutoff. Never relabel the earlier receipt source as a current read.
        # Values are the deterministic mock broker book, not a live KIS call.
        def read_fixture_native_book():
            rows=tuple(dict(row) for row in book.rows)
            self.current_book_reads=getattr(self,"current_book_reads",0)+1
            return replace(book,query_id="fixture-cutoff-"+str(self.current_book_reads),rows=rows,rows_sha256=raw_rows_digest(rows)),self.now
        current,captured_at=read_fixture_native_book()
        self.last_book_capture=(current,at if at is not None else captured_at,observed)
        with self.engine.connect() as c:return read_same_day_history_fixture(c,runtime=self.rt,buy=buy or self.original_buy,
            scope=self.scope,symbol=self.symbol,decision_at=self.now,current_book=current,current_book_observed_at=at if at is not None else captured_at,observed=observed)

    def state(self,history):
        return history.classify(scope=self.scope,symbol=self.symbol,cycle=self.ident.lifecycle_id,
            buy_date=self.scope.trading_date,buy_event_at=self.original_buy.context.decision_at,decision_at=self.now)[0]

    def policy(self,claim,hp,history,*,unresolved=False):
        n=hp.proven[0].quantity;b=json.loads(self.original_buy.binding_json)
        candidate=freeze_new_kr_selective_tp1_review(base=b["base_payload"],buy_scope=self.scope,environment="practice",
            symbol=self.symbol,cycle=self.ident.lifecycle_id,entry_style=self.original_buy.context.style,
            original_buy_event_digest=self.original_buy.context.bar_event_digest,original_buy_event_at=self.original_buy.context.decision_at,
            explicitly_selected=True)
        self.assertEqual(self.original_buy.candidate_sha,candidate.sha256)
        with self.engine.connect() as c:ledger=read_stage_ledger(c,self.g,scope=self.scope,symbol=self.symbol,cycle=self.ident.lifecycle_id,
            native_lifecycle=self.fixture_native_lifecycle,portfolio_epoch="portfolio-A",contract_sha=self.base["sha256"],
            outcomes=self.rt._sell.outcomes,events=self.rt._inbox.events,include_runner=True)
        self.assertEqual(("KR_NATIVE_STAGE_LEDGER_VERIFIED","TP1",{}),(ledger.status,ledger.next_stage,ledger.states))
        prev=self.scope.trading_date-timedelta(days=1)
        daily=KRPriorDailyHigh(self.scope,self.symbol,prev,datetime.combine(prev,time(15,30),ZoneInfo("Asia/Seoul")),
            self.original_buy.context.decision_at,Decimal(25),"KIS",True,"b"*64,"c"*64,"d"*64)
        stop=evaluate_kr_pb1_paper_stop36(self.position(n),mark=float(claim.item.quote.bid),env="practice",
            strategy_owner="pb1_pullback_close",tick_id="current-final-review")
        priority=stop.eligible and not stop.hard_touched and not stop.soft_confirmed
        review=review_kr_selective_tp1(claim.item,scope=self.scope,position_cycle_id=self.ident.lifecycle_id,
            contract=self.base,candidate=candidate,stage_states=ledger.states,authoritative_position=True,holding_qty=n,orderable_qty=n,
            verified_entry_price=float(self.original_buy.verified_applied_notional/self.original_buy.verified_applied_qty),
            native_decision_price=float(claim.item.quote.bid),native_price_field="bid",unresolved_sell=unresolved,priority_clear=priority,
            verified_stage_state=True,verified_quote_owner=True,now=self.now,max_quote_age=timedelta(seconds=5),
            stop_history=history,prior_daily=daily,expected_prior_date=prev,current_price_basis_digest="d"*64)
        self.assertFalse(review.order_authorized);return review

    def test_complete_native_fixture_absence_vs_unknown(self):
        self.buy_terminal()
        claim,hp,_=self.current_price(26,27,12346,10)
        history,stop=self.cutoff_history(self.buy_native_book)
        self.assertIsNone(stop);self.assertEqual("NO",self.state(history))
        keep=self.policy(claim,hp,history)
        self.assertEqual(("KEEP25",2,2),(keep.classification,keep.target_qty,keep.legacy_decision.target_qty))
        for bad,at in ((replace(self.buy_native_book,complete=False),self.now),(self.buy_native_book,self.now-timedelta(seconds=1))):
            h,_=self.cutoff_history(bad,at=at)
            self.assertEqual("UNKNOWN",self.state(h));fallback=self.policy(claim,hp,h)
            self.assertEqual(("FALLBACK",2),(fallback.classification,fallback.target_qty))
        self.assertEqual(1,self.count(self.g.actions));self.assertEqual(0,self.count(self.g.reservations));self.assertEqual(["a"],self.transport.requests)
        print("KR_PRIOR_STOP_ABSENCE_FIXTURE",json.dumps(dict(complete_fixture_native_book="NO",incomplete_or_stale="UNKNOWN",
            actual_buy_qty=10,legacy_tp1_qty=2,breakout_keep_qty=2,unknown_fallback_qty=2,experimental_sell_posts=0,
            independently_authenticated=False,current_fake_full_book_reads=self.current_book_reads),sort_keys=True))

    def test_actual_native_soft_stop_fill_same_cycle_overrides_breakout(self):
        self.buy_terminal()
        first,hp,snapshot=self.current_price(24,25,12346,10)
        pos=self.position(10)
        decision=evaluate_kr_pb1_paper_stop36(pos,mark=24.,env="practice",strategy_owner="pb1_pullback_close",tick_id="native-tick-1")
        self.assertEqual(0,decision.sell_qty)
        self.assertEqual("KR_NATIVE_PROTECTION_NOT_TRIGGERED",self.reserve_original_stop(first,hp,snapshot,pos,"native-tick-1","wait").status)
        second,hp,snapshot=self.current_price(24,25,12347,10)
        pos["position_meta"]=decision.update_meta
        # The actual native quote lane must be bound to this verified local
        # owner. BUY uses the minute BAR claim, so BUY completion alone does
        # not bind the separate protection quote generation. Reproduce the
        # original unbound fence and then bind the genuine fixture owner.
        self.assertFalse(self.rt._native_quote_fence.current(second.item.event))
        denied=self.reserve_original_stop(second,hp,snapshot,pos,"native-tick-2","stop")
        self.assertEqual("NATIVE_QUOTE_GENERATION_FENCED",denied.status)
        self.assertEqual(0,self.count(self.g.reservations));self.assertEqual(1,self.count(self.g.actions))
        self.assertEqual(0,self.count(self.rt._sell.outcomes));self.assertEqual(["a"],self.transport.requests)
        with self.engine.connect() as c:
            ev=c.execute(sa.select(self.rt._inbox.events).where(self.rt._inbox.events.c.identity==second.identity)).mappings().one()
            self.assertEqual(("CLAIMED",second.token,second.term,encode(second.item)[1]),(ev["state"],ev["token"],ev["term"],ev["digest"]))
        self.assertTrue(self.rt._native_quote_fence.bind(self.ws_gate,self.ws_owner))
        self.assertTrue(self.rt._native_quote_fence.current(second.item.event))
        out=self.reserve_original_stop(second,hp,snapshot,pos,"native-tick-2","stop")
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",out.status)
        self.assertIsNotNone(out.identity)
        self.assertEqual((5,"SELL:SWING_STAGED_EXIT:KR_PAPER_SOFT_STOP_PARTIAL_1"),(out.qty,out.identity.action))
        attempted,_=self.cutoff_history(self.buy_native_book)
        self.assertEqual("UNKNOWN",self.state(attempted))
        blocked=self.policy(second,hp,attempted,unresolved=True)
        self.assertEqual(("NO_CANDIDATE",0),(blocked.classification,blocked.target_qty))
        permit=self.rt.arm_sell(identity=out.identity,symbol=self.symbol,attempt_id="stop",writer_term=1,
            custody_snapshot_id=snapshot,verified_fresh_quote=True)
        self.assertIsNotNone(permit)
        self.assertEqual("FAKE_ACK_OBSERVED",self.rt.dispatch_sell_fake(permit,self.transport,verified_fresh_quote=True))
        self.assertEqual("PERMIT_INVALID_OR_SPENT",self.rt.dispatch_sell_fake(permit,self.transport,verified_fresh_quote=True))
        with self.engine.connect() as c:j=c.execute(sa.select(self.g.dispatch_journal).where(self.g.dispatch_journal.c.attempt_id=="stop")).mappings().one()
        ack=RetainedKRAck("ORIGINAL_SUBMIT_RECEIPT",True,j["kr_native_intent"],j["token_digest"],self.now+timedelta(milliseconds=500),{"rt_cd":"0","output":{"ODNO":"321"}})
        sell_args=dict(identity=out.identity,symbol=self.symbol,attempt_id="stop",client_key="key-stop")
        self.assertEqual("ACK_BOUND_NO_DISPATCH",self.rt.receipts.bind_sell_ack(**sell_args,receipt=ack))
        raw=dict(pdno=self.symbol,ord_dt=self.scope.trading_date.strftime("%Y%m%d"),sll_buy_dvsn_cd="01",ord_dvsn_cd="01",
            ord_qty="5",tot_ccld_qty="2",tot_ccld_amt="48",avg_prvs="24",odno="0000000321",
            ord_tmd=self.now.astimezone(ZoneInfo("Asia/Seoul")).strftime("%H%M%S"),market="J",rmn_qty="3",cncl_cfrm_qty="0",rjct_qty="0")
        def receipt(row,query):
            rows=self.buy_native_book.rows+(row,)
            book=NativeKRSellBook(self.account,self.scope.epoch,self.scope.trading_date,"kis_authenticated_order_book",
                True,True,query,1,rows,raw_rows_digest(rows))
            d=self.rt.receipts.receive_sell(**sell_args,broker_order_no="0000000321",book=book)
            self.assertEqual("APPLIED",self.rt.receipts.drain_sell(d))
            self.now+=timedelta(seconds=1)  # fixture virtual observation sampled AFTER actual apply
            return FixtureObservedStop(d,book,ack,self.now,self.fixture_native_lifecycle)
        partial=receipt(raw,"fixture-soft-partial")
        self.now+=timedelta(seconds=1)
        h,_=self.cutoff_history(partial.original_book,partial)
        self.assertEqual("UNKNOWN",self.state(h))
        full=receipt(raw|dict(tot_ccld_qty="5",tot_ccld_amt="120",rmn_qty="0"),"fixture-soft-full")
        self.assertEqual("APPLIED",self.rt.receipts.drain_sell(full.receipt_digest))
        self.now+=timedelta(seconds=1)
        fresh=self.rt.refresh_pb1_balance_source(read_balance=lambda s:self.balance(s,5))
        self.assertEqual("BALANCE_SOURCE_VERIFIED",fresh.source_status)
        with self.engine.connect() as c:cash=c.execute(sa.select(self.buy.cash).where(self.buy.cash.c.market=="KR",self.buy.cash.c.account==self.account)).mappings().one()
        broker=FinalBrokerSnapshot(self.scope,self.now,"b"*64,True,True,"KRW",Decimal(869),(FinalBrokerHolding(self.symbol,5,5),))
        orders=FinalOrderSnapshot(self.scope,self.now,"c"*64,True,(
            FinalOrder(self.symbol,"KRX","0000000123","BUY",10,10,0,0,Decimal(250)),
            FinalOrder(self.symbol,"KRX","0000000321","SELL",5,5,0,0,Decimal(120))))
        self.assertEqual("SELL_CASH_REFRESHED_NO_ORDER_AUTHORITY",self.rt.refresh_sell_cash(
            KRSellCashProof(self.scope,cash["snapshot_id"],"sell-cash",cash["revision"],1,orders,broker)))
        tp,hp,_=self.current_price(26,27,12348,5)
        history,stop=self.cutoff_history(full.original_book,full)
        self.assertEqual("YES",self.state(history));self.assertIsNotNone(stop)
        self.assertEqual("FIXTURE_ORIGINAL_SETTLED_SOFT_STOP_PROVEN",stop.status)
        delta=json.loads(stop.delta_json)
        self.assertEqual((5,5,Decimal(120)),(delta["requested_qty"],delta["filled_qty"],Decimal(delta["cumulative_notional"])))
        self.assertEqual(self.ident.lifecycle_id,stop.fill.cycle)
        self.assertFalse(stop.order_authorized)
        candidate=self.policy(tp,hp,history)
        self.assertEqual(("FULL","SAME_CYCLE_PRIOR_PARTIAL_STOP_FILLED",5,1),
            (candidate.classification,candidate.reason,candidate.target_qty,candidate.legacy_decision.target_qty))
        for bad_book,bad_obs in ((full.original_book,None),(full.original_book,replace(full,settled_observed_at=self.now)),
                                  (replace(full.original_book,complete=False),full),
                                  (full.original_book,replace(full,fixture_native_lifecycle="fixture-native-life-old"))):
            missing,_=self.cutoff_history(bad_book,bad_obs)
            self.assertEqual("UNKNOWN",self.state(missing))
            fallback=self.policy(tp,hp,missing)
            self.assertEqual(("FALLBACK",1),(fallback.classification,fallback.target_qty))
        # Original same-cycle exact source cannot be relabelled as a different BUY cycle.
        old=replace(self.original_buy.context.identity,lifecycle_id="old-cycle")
        old_buy=replace(self.original_buy,context=replace(self.original_buy.context,identity=old))
        wrong,_=self.cutoff_history(full.original_book,full,buy=old_buy)
        self.assertFalse(wrong.complete)
        with self.engine.connect() as c:
            rows=c.execute(sa.select(applications.c.side,applications.c.applied_qty,applications.c.applied_notional)).all()
        self.assertEqual([("BUY",10,Decimal(250)),("SELL",5,Decimal(120))],sorted(rows))
        self.assertEqual(["a","stop"],self.transport.requests)
        self.assertEqual(2,self.count(self.g.actions));self.assertEqual(2,self.count(self.g.attempts))
        self.assertEqual(1,self.count(self.g.reservations))
        print("KR_ACTUAL_PRIOR_STOP_TP1_FIXTURE",json.dumps(dict(buy_qty=10,buy_notional="250",actual_original_soft_stop_qty=5,
            actual_original_soft_stop_notional="120",remaining_holding=5,legacy_tp1_qty=1,candidate_target_qty=5,breakout_override=True,
            attempted_only="UNKNOWN",partial_fill_not_terminal="UNKNOWN",missing_wrong_old_source="UNKNOWN",native_quote_unbound_fenced=True,
            native_fake_buy_posts=1,native_fake_legacy_sell_posts=1,experimental_sell_posts=0,independently_authenticated=False,
            fixture_lifecycle_only=True,fixture_after_drain_clock=True,current_fake_full_book_reads=self.current_book_reads),sort_keys=True))
