"""Canonical native observation minutes never consume the product BUY inbox."""
from dataclasses import replace
from datetime import date,timedelta
from decimal import Decimal
import unittest
import sqlalchemy as sa

from trader.execution_state import SemanticActionIdentity
from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.prep_workset import PrepLockEvidence,build_workset
from trader.compact_core_v4.native_bar_adapter import adapt_verified_bar
from trader.compact_core_v4.completed_bars import IncrementalBarWindow
from trader.compact_core_v4.kr_session_runtime import IsolatedKRSessionRuntime
from trader.compact_core_v4.kr_ack_evidence import KRBuyOrderWitness,RetainedKRAck
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.compact_core_v4.native_ws_ingress import NativeWSIngress,NativeSubscription
from trader.compact_core_v4.ws_owner import ScopedWSOwner,WSOwner,WSPhase
from trader.compact_core_v4.kr_buy_native_amount import NativeKRBuyBook
from trader.compact_core_v4.kr_sell_native_amount import raw_rows_digest
from trader.settlement.schema import metadata as settlement_metadata,applications
from tests.compact_core_v4.test_native_ws_ingress import ack,kr_trade
from tests.compact_core_v4.test_kr_ws_volume import DailyFixture
from test_kr_session_gate import window,at,quote
import test_buy_cash_gate as fixture

class NativeOpeningAdmission(unittest.TestCase):
    setUp=fixture.BuyCashGateTest.setUp
    count=fixture.BuyCashGateTest.count

    def tearDown(self):
        if hasattr(self,"rt"):self.rt.metadata.drop_all(self.engine)
        settlement_metadata.drop_all(self.engine)
        fixture.BuyCashGateTest.tearDown(self)

    def init(self,day=date(2027,1,4)):
        self.scope=replace(self.scope,trading_date=day)
        self.symbol="005930";self.warm="000660"
        self.opening=at(10 if day==date(2027,1,4) else 9,day=day)
        self.now=self.opening+timedelta(seconds=5)
        prep=PrepLockEvidence(self.scope,(self.symbol,),(self.warm,),frozenset({self.symbol,self.warm}),"a"*64,True)
        result=build_workset(scope=self.scope,pb1_holdings=frozenset({"086280"}),
            infinite_holdings=frozenset({"122630"}),verified_position_ownership=True,prep=prep)
        self.assertEqual("PREP_VERIFIED",result.prep_state);self.work=result.workset
        self.rt=self.reopen()
        self.rt.metadata.drop_all(self.engine);self.rt.metadata.create_all(self.engine)
        settlement_metadata.drop_all(self.engine);settlement_metadata.create_all(self.engine)
        self.rt._inbox.initialize(self.scope,Lane.ENTRY,capacity=4,term=1)
        self.rt._inbox.initialize_pb1_symbols(self.work,capacity_per_symbol=4,term=1)
        self.rt._inbox.initialize(self.scope,Lane.INFINITE_PROTECTION,capacity=4,term=1)
        with self.engine.begin() as c:
            c.execute(self.g.custody.update().where(self.g.custody.c.market=="KR",self.g.custody.c.symbol=="A").values(symbol=self.symbol))
            c.execute(self.g.binding.delete().where(self.g.binding.c.market=="KR",self.g.binding.c.symbol=="A",
                self.g.binding.c.lifecycle!="newA"))
            c.execute(self.g.binding.update().where(self.g.binding.c.market=="KR",self.g.binding.c.symbol=="A").values(symbol=self.symbol))
        self.window=IncrementalBarWindow(self.scope,self.symbol,"KIS_FHKST03010200","minutes",
            session_open=self.opening)
        self.warm_window=IncrementalBarWindow(self.scope,self.warm,"KIS_FHKST03010200","minutes",
            session_open=self.opening)

    def reopen(self):
        return IsolatedKRSessionRuntime(gateway=self.g,cash_gate=self.buy,
          protection_window=window(self.scope,"protection_day"),entry_window=window(self.scope),
          workset=self.work,clock=lambda:self.now,writer_term=1)

    def minute(self,i,*,warm=False,offer=True,aliases=None,lag=0,invalid=False):
        sym=self.warm if warm else self.symbol;w=self.warm_window if warm else self.window
        start=self.opening+timedelta(minutes=i);self.now=start+timedelta(minutes=1,seconds=lag)
        px=Decimal(40 if i<35 else 20+i%8)
        row=dict(timestamp=start.isoformat(),open=str(px),high=str(px+Decimal(".1")),low=str(px-1),close=str(px),
                 volume=100 if i<30 else 180)
        if aliases is not None:row.update(date=start.date().isoformat(),time=start.strftime("%H%M%S"));row.update(aliases)
        bar=adapt_verified_bar(row,scope=self.scope,symbol=sym,source="KIS_FHKST03010200",generation="minutes",
            local_sequence=i,observed_at=self.now,session_open=self.opening,session_close=at(15,30,day=self.scope.trading_date),
            verified_native_scope=True)
        if invalid:
            self.assertIsNone(bar)
            return None
        self.assertIsNotNone(bar)
        self.assertEqual("ADDED",w.add(bar))
        if offer:return self.rt.offer_bars(((bar,w.snapshot()),))
        return bar,w.snapshot()

    def native_quote(self):
        g=ScopedWSOwner();owner=WSOwner(self.scope,"fixture","ws",1)
        self.assertTrue(g.acquire(owner,phase=WSPhase.TRADE_AM,subscriber_enabled=True,
            native_network_allowed=True,verified_owner=True))
        ingress=NativeWSIngress(g,owner,[NativeSubscription(self.symbol)])
        ingress.record_sent(owner,"H0STCNT0",self.symbol)
        ingress.ingest(owner,ack("H0STCNT0",self.symbol),received_at=self.now)
        fields=kr_trade(self.symbol).split("^")
        fields[1]=self.now.strftime("%H%M%S");fields[2]="25";fields[6]="19";fields[10]="25";fields[11]="24";fields[13]="12345"
        fields[33]=self.scope.trading_date.strftime("%Y%m%d")
        q,=ingress.ingest(owner,"0|H0STCNT0|1|"+"^".join(fields),received_at=self.now).quotes
        self.assertEqual(Decimal(25),q.ask)
        daily=DailyFixture([dict(date=self.scope.trading_date-timedelta(days=i),volume=10000+i) for i in range(1,51)])
        return g,daily

    def args(self):
        gate,daily=self.native_quote()
        ident=SemanticActionIdentity("practice",self.account,"KR",self.scope.epoch,"PB1","newA","BUY_ENTRY:ENTRY",self.scope.trading_date)
        args=dict(identity=ident,attempt_id="new",client_order_key="key-new",qty=2,limit_price=Decimal(25),
              fee_buffer=Decimal(1),currency="KRW",writer_term=1,cash_snapshot_id="cash",
              custody_snapshot_id="snap",verified_fresh_cash=True,verified_entry_authorized=True,
              gate=gate,bars=daily,style="ENTRY_PULLBACK",daily_source="fixture-native-prior",
              verified_daily_source=True,pivot=40.0,trigger_ok=True,setup_ok=True,max_quote_age=timedelta(seconds=3),
              policy_witness="fixture-policy-v1",kr_order_witness=KRBuyOrderWitness("portfolio-A","LIMIT",True))
        return ident,args

    def test_full_opening_observation_no_queue_both_hot_warm_and_three_post(self):
        for day in (date(2027,1,4),date(2026,12,24)):
            with self.subTest(day=day):
                if hasattr(self,"rt"):
                    self.rt.metadata.drop_all(self.engine);settlement_metadata.drop_all(self.engine)
                    fixture.BuyCashGateTest.tearDown(self);fixture.BuyCashGateTest.setUp(self)
                self.init(day)
                for i in range(30):
                    self.assertEqual((),self.minute(i))
                    self.assertEqual((),self.minute(i,warm=True))
                self.assertEqual((30,3000,True),(self.window.snapshot().count,self.window.snapshot().volume,self.window.snapshot().opening_complete))
                self.assertEqual("EMPTY_OR_BUSY",self.rt.claim_next(Lane.ENTRY,term=1).status)
                for i in (30,31):self.assertEqual((),self.minute(i))
                self.assertEqual(("QUEUED",),self.minute(32))
                self.assertEqual("CLAIMED",self.rt.claim_next(Lane.ENTRY,term=1).status)
                self.assertEqual(1,self.count(self.rt._inbox.events))

    def test_jan4_incomplete_opening_native_eight_to_actual_fake_buy_fill(self):
        self.init()
        # Missing leading 6 and last opening minute retains an incomplete
        # opening reference, not fabricated bars; the native 5+3 fallback
        # only has enough independent post-opening evidence at 10:38.
        for i in range(6,29):self.assertEqual((),self.minute(i))
        self.assertEqual((23,False),(self.window.snapshot().count,self.window.snapshot().opening_complete))
        # The actual native protection lanes remain independent while BUY
        # observation is waiting; dedicated KODEX remains separate.
        self.assertEqual(("QUEUED",),self.rt.offer_quote(quote(self.scope,"086280",self.now)))
        self.assertEqual("CLAIMED",self.rt.claim_next(Lane.PB1_PROTECTION,term=1).status)
        self.assertEqual(("QUEUED",),self.rt.offer_quote(quote(self.scope,"122630",self.now)))
        self.assertEqual("KR_INFINITE_OWNER_ROUTE_REQUIRED",self.rt.claim_next(Lane.INFINITE_PROTECTION,term=1).status)
        for i in range(30,37):self.assertEqual((),self.minute(i))
        self.assertEqual("EMPTY_OR_BUSY",self.rt.claim_next(Lane.ENTRY,term=1).status)
        self.assertEqual(("QUEUED",),self.minute(37))
        self.assertEqual(at(10,38,day=self.scope.trading_date),self.now)
        claim=self.rt.claim_next(Lane.ENTRY,term=1).claim
        ident,args=self.args()
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.rt.reserve_verified_entry(claim,**args).status)
        arm=dict(identity=ident,symbol=self.symbol,attempt_id="new",writer_term=1,
            custody_snapshot_id="snap",cash_snapshot_id="cash",verified_fresh_quote=True,
            verified_entry_authorized=True,verified_fresh_cash=True)
        permit=self.rt.arm_buy(**arm);self.assertIsNotNone(permit)
        t=FakeTransport();self.assertEqual("FAKE_ACK_OBSERVED",self.rt.dispatch_buy_fake(permit,t,
            verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True))
        self.assertEqual("PERMIT_INVALID_OR_SPENT",self.rt.dispatch_buy_fake(permit,t,
            verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True))
        self.assertEqual(["new"],t.requests)
        with self.engine.connect() as c:
            j=c.execute(sa.select(self.g.dispatch_journal).where(self.g.dispatch_journal.c.attempt_id=="new")).mappings().one()
        bound=dict(identity=ident,symbol=self.symbol,attempt_id="new",client_key="key-new")
        receipt=RetainedKRAck("ORIGINAL_SUBMIT_RECEIPT",True,j["kr_native_intent"],j["token_digest"],
            self.now+timedelta(milliseconds=500),{"rt_cd":"0","output":{"ODNO":"123"}})
        self.assertEqual("BUY_ACK_BOUND_NO_DISPATCH",self.rt.receipts.bind_buy_ack(**bound,receipt=receipt))
        row=dict(pdno=self.symbol,ord_dt=self.scope.trading_date.strftime("%Y%m%d"),
            sll_buy_dvsn_cd="02",ord_qty="2",tot_ccld_qty="2",tot_ccld_amt="49",avg_prvs="24",
            odno="0000000123",ord_tmd="103800",market="J",ord_dvsn_cd="00",
            ord_unpr="25",rmn_qty="0",cncl_cfrm_qty="0",rjct_qty="0")
        book=NativeKRBuyBook(self.account,self.scope.epoch,self.scope.trading_date,
            "kis_authenticated_order_book",True,True,"query",1,(row,),raw_rows_digest((row,)))
        result=self.rt.receipts.receive_buy(**bound,broker_order_no="0000000123",book=book)
        self.assertEqual("APPLIED",self.rt.receipts.drain_buy(result))
        self.engine.dispose()
        from trader.compact_core_v4.reservation_gateway import IsolatedReservationGateway
        from trader.compact_core_v4.buy_cash_gate import IsolatedBuyCashGate
        self.g=IsolatedReservationGateway(self.engine);self.buy=IsolatedBuyCashGate(self.g);self.rt=self.reopen()
        self.assertEqual(result,self.rt.receipts.receive_buy(**bound,broker_order_no="0000000123",book=book))
        with self.engine.connect() as db:
            a=db.execute(sa.select(applications)).mappings().one()
            hold=db.execute(sa.select(self.g.custody.c.holding).where(self.g.custody.c.symbol==self.symbol)).scalar_one()
        self.assertEqual((2,Decimal(49),2),(a["applied_qty"],a["applied_notional"],hold))
        self.assertEqual(1,self.count(self.buy.reserved));self.assertIsNone(self.rt.arm_buy(**arm))

    def test_unknown_post_open_gap_not_silently_dropped(self):
        self.init()
        for i in range(30):self.minute(i,offer=False)
        self.minute(30,offer=False);self.minute(31,offer=False)
        # Last three include a missing minute, so UNKNOWN—not an exact
        # observation WAIT. It must remain available to original evaluator.
        self.assertEqual(("QUEUED",),self.minute(33))

    def test_contradictory_native_clock_does_not_complete_delayed_window(self):
        self.init()
        # Actual Jan4 open, incomplete opening takes the original 5+3 path.
        for i in range(6,29):
            self.assertEqual((),self.minute(i,aliases={}))
            self.assertEqual((),self.minute(i,warm=True,aliases={}))
        self.assertEqual(at(10,29,day=self.scope.trading_date),self.now)
        self.assertEqual("EMPTY_OR_BUSY",self.rt.claim_next(Lane.ENTRY,term=1).status)
        for i in range(30,37):
            self.assertEqual((),self.minute(i,aliases={}))
            self.assertEqual((),self.minute(i,warm=True,aliases={}))
        # Prior native date or contradictory open clock cannot be repaired
        # by the same-day ISO field, even at the eligible 10:38 boundary.
        self.assertIsNone(self.minute(37,warm=True,aliases={"time":"093700"},invalid=True))
        self.assertIsNone(self.minute(37,aliases={"date":"2026-12-30"},invalid=True))
        self.assertEqual("EMPTY_OR_BUSY",self.rt.claim_next(Lane.ENTRY,term=1).status)
        self.assertEqual(0,self.count(self.buy.reserved))
        self.assertEqual(0,self.count(self.rt._inbox.events))
        # Existing held protection and dedicated KODEX lane remain independent.
        self.assertEqual(("QUEUED",),self.rt.offer_quote(quote(self.scope,"086280",self.now)))
        self.assertEqual("CLAIMED",self.rt.claim_next(Lane.PB1_PROTECTION,term=1).status)
        self.assertEqual(("QUEUED",),self.rt.offer_quote(quote(self.scope,"122630",self.now)))
        # Late receipt of the actual minute is admitted without changing its
        # native completion timestamp. No fabricated missing previous minute.
        bar,w=self.minute(37,aliases={},lag=10,offer=False)
        self.assertEqual(at(10,38,day=self.scope.trading_date),bar.event.source_at)
        self.assertEqual(at(10,38,10,day=self.scope.trading_date),bar.event.observed_at)
        self.assertEqual(("QUEUED",),self.rt.offer_bars(((bar,w),)))
        self.assertEqual(("DUPLICATE",),self.rt.offer_bars(((bar,w),)))
        claim=self.rt.claim_next(Lane.ENTRY,term=1).claim
        ident,args=self.args()
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.rt.reserve_verified_entry(claim,**args).status)
        self.engine.dispose()
        from trader.compact_core_v4.reservation_gateway import IsolatedReservationGateway
        from trader.compact_core_v4.buy_cash_gate import IsolatedBuyCashGate
        self.g=IsolatedReservationGateway(self.engine);self.buy=IsolatedBuyCashGate(self.g);self.rt=self.reopen()
        self.assertEqual(("DUPLICATE",),self.rt.offer_bars(((bar,w),)))
        self.assertEqual(1,self.count(self.buy.reserved))
        self.assertEqual("EMPTY_OR_BUSY",self.rt.claim_next(Lane.ENTRY,term=1).status)
        self.assertEqual(("QUEUED",),self.minute(37,warm=True,aliases={},lag=11))
        self.assertEqual("CLAIMED",self.rt.claim_next(Lane.ENTRY,term=1).status)

    def test_retire_legacy_observation_wait_only_exact_and_no_linked_receipt(self):
        from trader.compact_core_v4.decision_inputs import bind_completed_bar
        self.init()
        for i in range(20):bar,w=self.minute(i,offer=False)
        # Recreate one exact packet written by the original gate.
        item,=bind_completed_bar(bar,w,self.work)
        self.assertEqual("QUEUED",self.rt._inbox.offer(item))
        old=self.rt.claim_next(Lane.ENTRY,term=1).claim
        _,args=self.args()
        self.assertNotEqual("KR_NATIVE_OPENING_OBSERVATION_RETIRED",
            self.rt.reserve_verified_entry(replace(old,token="bad"),**args).status)
        with self.engine.begin() as db:
            db.execute(self.g.receipts.insert().values(market="KR",account=self.account,symbol=self.symbol,
                attempt_id="legacy",digest="e"*64,body={},state="PENDING"))
        self.assertEqual("KR_NATIVE_ENTRY_NOT_READY",self.rt.reserve_verified_entry(old,**args).status)
        with self.engine.connect() as db:
            e=self.rt._inbox.events
            self.assertEqual("CLAIMED",db.execute(sa.select(e.c.state).where(e.c.identity==old.identity)).scalar_one())
        self.assertEqual(0,self.count(self.buy.reserved));self.assertEqual(1,self.count(self.g.receipts))
        # Synthetic control: independently proven no pending receipt. No code
        # mutation of the live/economic record is exercised by this fixture.
        with self.engine.begin() as db:db.execute(self.g.receipts.delete())
        self.assertEqual("KR_NATIVE_OPENING_OBSERVATION_RETIRED",self.rt.reserve_verified_entry(old,**args).status)
        with self.engine.connect() as db:
            self.assertEqual(("NO_ORDER","KR_NATIVE_OPENING_OBSERVATION_RETIRED"),db.execute(
                sa.select(e.c.state,e.c.no_order_reason).where(e.c.identity==old.identity)).one())
        self.assertEqual("EMPTY_OR_BUSY",self.rt.claim_next(Lane.ENTRY,term=1).status)
        self.assertEqual(0,self.count(self.buy.reserved));self.assertEqual(0,self.count(self.g.actions))
