"""KR owned native session driver, isolated exact source and policy paths."""
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
from threading import Event,Lock
from time import monotonic,sleep
from zoneinfo import ZoneInfo
from concurrent.futures import ThreadPoolExecutor
import os
import unittest
import sqlalchemy as sa

from trader.compact_core_v4.decision_events import Lane,ClockSource
from trader.compact_core_v4.native_ws_ingress import NativeSubscription
from trader.compact_core_v4.ws_owner import WSPhase
from trader.compact_core_v4.holding_ownership import BrokerHolding,OwnershipWitness,verify_holdings
from trader.compact_core_v4.recovery_sources import CustodyRow
from trader.compact_core_v4.boundary_recovery import IsolatedBoundaryRecovery
from trader.compact_core_v4.recovery_cadence import IsolatedRecoveryCadence
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.compact_core_v4.kr_ack_evidence import RetainedKRAck
from trader.compact_core_v4.kr_buy_native_amount import NativeKRBuyBook
from trader.compact_core_v4.kr_sell_native_amount import NativeKRSellBook,raw_rows_digest
from trader.compact_core_v4.kr_session_runtime import IsolatedKRSessionRuntime
from trader.settlement.schema import metadata,applications
from test_kr_session_gate import at,window
import test_balance_poll as balance_fixture
import test_kr_session_runtime as lifecycle
import test_kr_pb1_full_protection_scaling as scaling
import test_native_quote_runtime_bridge as wire
import test_owned_us_session_driver as owned
import test_kr_infinite_joint_route as kodex_fixture

BASELINE=os.getenv("CC_V4_KR_DRIVER_BASELINE")=="1"

def packet(scope,symbol,source_at,mark,*,bid=None,ask=None,vwap=None,volume=12345):
    raw=wire.kr_trade(symbol,str(mark)).split("|")[-1].split("^")
    kst=source_at.astimezone(ZoneInfo("Asia/Seoul"))
    raw[1]=kst.strftime("%H%M%S");raw[33]=kst.strftime("%Y%m%d")
    raw[2]=str(mark);raw[6]=str(mark if vwap is None else vwap)
    raw[10]=str(int(mark)+1 if ask is None else ask);raw[11]=str(mark if bid is None else bid);raw[13]=str(volume)
    return "0|H0STCNT0|1|"+"^".join(raw)


class OwnedKRDriver(unittest.TestCase):
    native=scaling.KRFullProtectionScaling.native
    def setUp(self):
        if os.getenv("CC_V4_ISOLATED_PG")!="1":self.skipTest("owned KR driver isolated PG only")

    def prepare(self,n):
        t=lifecycle.KRRuntimeBuy("test_native_ws_bar_to_runtime_buy_and_fake_dispatch")
        t.setUp();self.addCleanup(t.doCleanups);self.addCleanup(t.tearDown)
        self.rt,self.buy_ident,self.buy_args,self.buy_arm=t.setup_native_buy();self.t=t
        t._settlement_created=True;metadata.drop_all(t.engine);metadata.create_all(t.engine)
        self.engine=t.engine;self.g=t.g;self.buy=t.buy;self.scope=t.scope;self.account=t.account
        self.symbols=tuple(str(100000+i) for i in range(n));self.candidate="005930"
        with self.engine.begin() as db:
            for symbol in self.symbols:
                db.execute(self.g.custody.insert().values(market="KR",account=self.account,symbol=symbol,
                    snapshot_id="snap",holding=10,orderable=10,uncertain=False))
                db.execute(self.g.binding.insert().values(market="KR",account=self.account,epoch=self.scope.epoch,
                    owner="PB1",lifecycle="cycle-"+symbol,symbol=symbol))
        self.hp=verify_holdings(scope=self.scope,
            broker_rows=tuple(BrokerHolding(self.scope,s,10,10) for s in self.symbols),
            ledger_rows=tuple(OwnershipWitness(self.scope,s,"PB1","cycle-"+s,10) for s in self.symbols),
            broker_snapshot_complete=True,ledger_scope_verified=True)
        self.work=replace(self.rt._workset,pb1_holdings=frozenset(self.symbols))
        self.rt._workset=self.work
        self.rt._inbox.initialize_pb1_symbols(self.work,capacity_per_symbol=4,term=1)
        self.rt._inbox.initialize(self.scope,Lane.INFINITE_PROTECTION,capacity=4,term=1)
        self.witnesses={s:self.native(s,100,1) for s in self.symbols}
        result=self.rt.refresh_pb1_balance_source(read_balance=lambda scope:balance_fixture.witness(scope,self.account,t.now,
            tuple(CustodyRow(s,10,10) for s in self.symbols)))
        self.assertEqual("BALANCE_SOURCE_VERIFIED",result.source_status)
        self.snaps=dict(result.snapshots)
        self.w=owned.OwnedDriverTest("test_owned_native_workers_with_blocked_stage4")
        self.w.engine=t.engine;self.w.now=t.now
        self.w.wire_start(self.rt,[NativeSubscription(s) for s in self.symbols+(self.candidate,)],cap=4)
        self.addCleanup(self.w.wire_end)
        self.fake=FakeTransport("lost_ack");self.buy_fake=FakeTransport("lost_ack")
        self.lock=Lock();self.results=[];self.starts={};self.ended={};self.signal_ms=[];self.wave=1

    def push(self,symbol,mark,**kw):
        self.starts[symbol]=monotonic()
        self.w.socket.incoming.append(packet(self.scope,symbol,self.t.now-timedelta(seconds=1),mark,**kw))

    def count(self,table):
        with self.engine.connect() as db:return db.execute(sa.select(sa.func.count()).select_from(table)).scalar_one()

    def event_row(self,c):
        e=self.rt._inbox.events
        with self.engine.connect() as db:return db.execute(sa.select(e).where(e.c.identity==c.identity)).mappings().one()

    def until(self,condition,seconds=10):
        deadline=monotonic()+seconds
        while monotonic()<deadline:
            if condition():return
            sleep(.01)
        self.fail("KR autonomous worker progress timeout: "+str(self.driver.health() if hasattr(self,"driver") else ""))

    def evaluate(self,c):
        event=c.item.event;symbol=event.symbol
        self.assertEqual(ClockSource.NATIVE_EXCHANGE,event.clock_source)
        self.assertEqual(1,(event.observed_at-event.source_at).total_seconds())
        self.assertEqual("KR",event.scope.market)
        mark=c.item.quote.bid;wave=self.wave
        # External native assessment tick ID, not every websocket sequence.
        attempt=f"kr-{wave}-{symbol}"
        args=self.witnesses[symbol]|dict(native_mark=float(mark),native_tick_id=f"native-round-{wave}",
            attempt_id=attempt,client_order_key="client-"+attempt,custody_snapshot_id=self.snaps[symbol])
        out=self.rt.reserve_pb1_protection(c,**args)
        if out.status=="LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED":
            permit=self.rt.arm_sell(identity=out.identity,symbol=symbol,attempt_id=attempt,writer_term=1,
                custody_snapshot_id=self.snaps[symbol],verified_fresh_quote=True)
            self.assertIsNotNone(permit)
            self.assertEqual("FAKE_ACK_LOST",self.rt.dispatch_sell_fake(permit,self.fake,verified_fresh_quote=True))
            self.assertEqual("PERMIT_INVALID_OR_SPENT",self.rt.dispatch_sell_fake(permit,self.fake,verified_fresh_quote=True))
            if wave>0:
                with self.lock:self.signal_ms.append((monotonic()-self.starts[symbol])*1000)
        with self.lock:
            self.results.append((wave,symbol,c,out));self.ended[(wave,symbol)]=monotonic()
        return out

    def manual_native(self,symbol,mark):
        self.push(symbol,mark)
        self.w.t+=.1
        self.assertEqual(1,self.w.bridge.receive_step(received_at=self.t.now,now_mono=self.w.t).queued)
        self.assertEqual("QUEUED",self.w.bridge.dispatch_one(symbol))
        claim=self.w.bridge.claim_protection(Lane.PB1_PROTECTION,term=1).claim
        self.assertIsNotNone(claim);return claim

    def test_exact_kr_predecessor_no_autonomous_source_invocation(self):
        if not BASELINE:self.skipTest("predecessor only")
        self.prepare(5)
        before=self.count(self.rt._inbox.events)
        symbol=self.symbols[0]
        self.push(symbol,100)
        sleep(.15)
        self.assertEqual(before,self.count(self.rt._inbox.events))
        self.assertEqual([],self.fake.requests);self.assertEqual(1,len(self.w.socket.incoming))
        with self.assertRaises(ModuleNotFoundError):
            from trader.compact_core_v4.isolated_kr_session_driver import IsolatedKRSessionDriver
        # Exactly the same genuine KRX input works when manually invoked.
        self.w.t+=.1
        self.assertEqual(1,self.w.bridge.receive_step(received_at=self.t.now,now_mono=self.w.t).queued)
        self.assertEqual("QUEUED",self.w.bridge.dispatch_one(symbol))
        c=self.w.bridge.claim_protection(Lane.PB1_PROTECTION,term=1).claim
        self.assertEqual("KR_NATIVE_PROTECTION_NOT_TRIGGERED",self.evaluate(c).status)
        self.assertEqual("NO_ORDER",self.event_row(c)["state"])
        print("KR_PREDECESSOR_AUTONOMOUS_DRIVER_ABSENT",dict(native_manual_decision=True,orders=0),flush=True)

    def ack(self,ident,symbol,attempt,broker,*,buy=False):
        with self.engine.connect() as db:
            j=db.execute(sa.select(self.g.dispatch_journal).where(self.g.dispatch_journal.c.attempt_id==attempt)).mappings().one()
        proof=RetainedKRAck("ORIGINAL_SUBMIT_RECEIPT",True,j["kr_native_intent"],j["token_digest"],
            self.t.now+timedelta(milliseconds=500),{"rt_cd":"0","output":{"ODNO":broker}})
        fn=self.rt.receipts.bind_buy_ack if buy else self.rt.receipts.bind_sell_ack
        client="key-a" if buy and attempt=="a" else "client-"+attempt
        self.assertEqual("BUY_ACK_BOUND_NO_DISPATCH" if buy else "ACK_BOUND_NO_DISPATCH",fn(
            identity=ident,symbol=symbol,attempt_id=attempt,client_key=client,receipt=proof))
        return client

    def native_book(self,symbol,broker,requested,qty,amount,average,*,buy=False,limit_price=None,submit_time=None):
        row=dict(pdno=symbol,ord_dt=self.scope.trading_date.strftime("%Y%m%d"),
            sll_buy_dvsn_cd="02" if buy else "01",ord_dvsn_cd="00" if buy else "01",
            ord_qty=str(requested),tot_ccld_qty=str(qty),tot_ccld_amt=str(amount),avg_prvs=str(average),
            odno=broker,ord_tmd=(submit_time or self.t.now).astimezone(ZoneInfo("Asia/Seoul")).strftime("%H%M%S"),
            market="J",rmn_qty=str(requested-qty),cncl_cfrm_qty="0",rjct_qty="0")
        if buy:row["ord_unpr"]=str(limit_price)
        cls=NativeKRBuyBook if buy else NativeKRSellBook
        return cls(self.account,self.scope.epoch,self.scope.trading_date,"kis_authenticated_order_book",
            True,True,"fixture-native-page",1,(row,),raw_rows_digest((row,)))

    def create_driver(self,evaluate,*,blocked):
        from trader.compact_core_v4.isolated_kr_session_driver import IsolatedKRSessionDriver
        self.boundary_entered=Event();self.boundary_release=Event()
        def source(**kw):
            self.boundary_entered.set()
            if blocked and not self.boundary_release.wait(30):raise RuntimeError("fixture boundary timeout")
            return None
        boundary=IsolatedBoundaryRecovery(self.g,read_balance=source,read_original=lambda **kw:None,now=lambda:self.t.now)
        cadence=IsolatedRecoveryCadence(receipt_runtime=self.rt.receipts,boundary_worker=boundary,owner_generation="kr-owned",
            phase="AM_START",current_interval=.05,audit_interval=.2,boundary_interval=60)
        def urgent(symbol):
            if symbol not in self.witnesses:return None
            p=self.witnesses[symbol]
            return dict(holdings=p["holdings"],position=p["position"],native_tick_id=f"native-round-{self.wave}",
                native_price_field="bid",max_quote_age=p["max_quote_age"],
                verified_quote_owner=True,verified_native_policy=True,order_type="MARKET")
        self.driver=IsolatedKRSessionDriver(coordinator=self.w.coordinator,bridge=self.w.bridge,recovery=cadence,
            evaluate=evaluate,urgent_inputs=urgent,term=1,interval=.05,protection_workers=2)
        self.w.driver=self.driver
        self.addCleanup(lambda:self.driver.stop(timeout=10));self.addCleanup(self.boundary_release.set)
        return self.driver

    def test_owned_kr_native_protection_parallel_buy_and_blocked_recovery(self):
        if BASELINE:self.skipTest("candidate only")
        from unittest.mock import patch
        n=int(os.environ.get("CC_V4_KR_DRIVER_LOAD","5"));self.prepare(n)
        self.wave=0
        old=[self.evaluate(self.manual_native(s,94)) for s in self.symbols[:2]]
        self.assertEqual([10,10],[r.qty for r in old])
        self.ack(old[0].identity,self.symbols[0],old[0].attempt_id,"0000000401")
        healthy=self.symbols[2:]
        self.wave=1
        driver=self.create_driver(self.evaluate,blocked=True)
        self.assertTrue(driver.start());self.assertTrue(self.boundary_entered.wait(5))
        for symbol in healthy:self.push(symbol,100)
        def held(wave):
            with self.lock:return {s for k,s,c,o in self.results if k==wave and o.status=="KR_NATIVE_PROTECTION_NOT_TRIGGERED"}
        self.until(lambda:held(1)==set(healthy))
        self.until(lambda:all(driver.health()["symbol_faults"].get(s)=="KR_NO_ORDER_HEALTH_UNVERIFIED:KR_NATIVE_PROTECTION_NOT_TRIGGERED" for s in healthy))
        self.assertTrue(all(s not in driver.health()["protection"] for s in healthy))
        self.t.now+=timedelta(seconds=2);self.wave=2
        for symbol in healthy:self.push(symbol,100)
        self.until(lambda:held(2)==set(healthy))
        gaps=[(self.ended[(2,s)]-self.ended[(1,s)])*1000 for s in healthy]
        self.assertTrue(all(0<gap<10000 for gap in gaps))
        self.assertTrue(driver.health()["lanes"]["boundary"]["active"])
        # Active original completed-minute BUY uses the same owned receiver
        # quote source but independent entry lane. Delay its source read,
        # not the account writer, and prove protection makes progress while
        # entry is pending. Then execute the genuine unchanged BUY.
        self.t.now+=timedelta(seconds=2);self.wave=3
        self.push(self.candidate,25,bid=24,ask=25,vwap=19)
        self.until(lambda:self.w.gate.read(self.scope,self.candidate,now=self.t.now,
            max_source_age=timedelta(seconds=3),max_observed_age=timedelta(seconds=3),require_two_sided=True) is not None)
        source=self.w.gate.read;entry_entered=Event();entry_release=Event()
        from threading import current_thread
        def slow_entry(scope,symbol,**kw):
            if current_thread().name.startswith("kr-entry") and symbol==self.candidate and not entry_release.is_set():
                entry_entered.set();self.assertTrue(entry_release.wait(15))
            return source(scope,symbol,**kw)
        def entry():
            got=self.rt.reserve_verified_entry(self.t.claim,**(self.buy_args|{"gate":self.w.gate}))
            self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",got.status)
            permit=self.rt.arm_buy(**self.buy_arm);self.assertIsNotNone(permit)
            self.assertEqual("FAKE_ACK_LOST",self.rt.dispatch_buy_fake(permit,self.buy_fake,
                verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True))
        with patch.object(self.w.gate,"read",side_effect=slow_entry),ThreadPoolExecutor(max_workers=1,thread_name_prefix="kr-entry") as pool:
            future=pool.submit(entry)
            try:
                self.assertTrue(entry_entered.wait(5))
                for symbol in healthy:self.push(symbol,94)
                self.until(lambda:len(self.fake.requests)>2,seconds=15)
                self.assertFalse(future.done())
            finally:entry_release.set()
            future.result(timeout=15)
        self.until(lambda:len(self.fake.requests)==n,seconds=20)
        self.until(lambda:all(driver.health()["protection"].get(s,{}).get("last_status")=="EXACT_SELL_RESERVATION_LINK" for s in healthy),seconds=15)
        self.assertEqual(n,len(set(self.fake.requests)));self.assertEqual(["a"],self.buy_fake.requests)
        self.assertTrue(driver.health()["lanes"]["boundary"]["active"])
        # Native exact original partial/full BUY and SELL receipts are
        # consumed by the independently owned current recovery worker.
        selected_claim,selected=next((c,o) for k,s,c,o in self.results if k==3 and s==healthy[0] and o.qty==10)
        # Coherent altered proof+digest is still not exact native health.
        from trader.compact_core_v4.kr_pb1_native_proposal import kr_proof_digest
        out_table=self.rt._sell.outcomes
        with self.engine.connect() as db:
            original=db.execute(sa.select(out_table.c.native_kr_proof,out_table.c.native_kr_proof_digest)
                .where(out_table.c.identity==selected_claim.identity)).one()
        for change in (dict(holding=False),dict(orderable=0),dict(stage="KR_US_TP1"),
                       dict(reason="KR_PB1_SOFT_STOP_3PCT"),dict(contract_sha="a"*64)):
            p=original[0]|change
            try:
                with self.engine.begin() as db:db.execute(out_table.update().where(out_table.c.identity==selected_claim.identity)
                    .values(native_kr_proof=p,native_kr_proof_digest=kr_proof_digest(p)))
                self.assertEqual("KR_DONE_WITHOUT_EXACT_NATIVE_LINK",driver._exact_completion(selected_claim))
            finally:
                with self.engine.begin() as db:db.execute(out_table.update().where(out_table.c.identity==selected_claim.identity)
                    .values(native_kr_proof=original[0],native_kr_proof_digest=original[1]))
        self.assertEqual("EXACT_SELL_RESERVATION_LINK",driver._exact_completion(selected_claim))
        seller=self.ack(selected.identity,healthy[0],selected.attempt_id,"0000000411")
        buyer=self.ack(self.buy_ident,self.candidate,"a","0000000412",buy=True)
        digests=[]
        for qty,amount,avg in ((4,376,94),(10,940,94)):
            book=self.native_book(healthy[0],"0000000411",10,qty,amount,avg)
            d=self.rt.receipts.receive_sell(identity=selected.identity,symbol=healthy[0],attempt_id=selected.attempt_id,
                client_key=seller,broker_order_no="0000000411",book=book);digests.append(("SELL",d))
            def settled_sell():
                with self.engine.connect() as db:return db.execute(sa.select(self.g.reservations.c.filled).where(
                    self.g.reservations.c.attempt_id==selected.attempt_id)).scalar_one()==qty
            self.until(settled_sell,seconds=15)
        for qty,amount,avg in ((1,24,24),(2,49,24)):
            book=self.native_book(self.candidate,"0000000412",2,qty,amount,avg,buy=True,limit_price=25)
            d=self.rt.receipts.receive_buy(identity=self.buy_ident,symbol=self.candidate,attempt_id="a",
                client_key=buyer,broker_order_no="0000000412",book=book);digests.append(("BUY",d))
            def settled_buy():
                with self.engine.connect() as db:return db.execute(sa.select(self.buy.reserved.c.filled_qty).where(
                    self.buy.reserved.c.attempt_id=="a")).scalar_one()==qty
            self.until(settled_buy,seconds=15)
        self.assertTrue(driver.health()["lanes"]["boundary"]["active"])
        with self.engine.connect() as db:
            self.assertCountEqual([("SELL",10,Decimal(940)),("BUY",2,Decimal(49))],
                db.execute(sa.select(applications.c.side,applications.c.applied_qty,applications.c.applied_notional)).all())
        stopped=driver.stop(timeout=.05);self.assertEqual("STOP_PENDING",stopped.status);self.assertIn("boundary",stopped.pending)
        self.boundary_release.set();self.assertEqual("STOPPED",driver.stop(timeout=10).status)
        self.assertFalse(driver.start())
        # Actual PM session owner, retains old unknown and terminal receipts.
        self.t.now=at(13,0);self.w.now=self.t.now
        remaining=frozenset(s for s in self.symbols if s!=healthy[0])
        self.work=replace(self.work,pb1_holdings=remaining)
        self.rt=IsolatedKRSessionRuntime(gateway=self.g,cash_gate=self.buy,
            protection_window=window(self.scope,"protection_day"),entry_window=window(self.scope,"afternoon"),
            workset=self.work,clock=lambda:self.t.now,writer_term=1)
        for side,d in digests:
            self.assertEqual("APPLIED",(self.rt.receipts.drain_buy if side=="BUY" else self.rt.receipts.drain_sell)(d))
        self.w.wire_start(self.rt,[NativeSubscription(s) for s in (*sorted(remaining),self.candidate)],term=2)
        self.assertEqual("ACTIVE_REUSED",self.w.coordinator.step(phase=WSPhase.TRADE_PM,subscriber_enabled=True,
            native_network_allowed=True,verified_owner=True,now_mono=monotonic()))
        second=self.create_driver(lambda c:self.fail("no new native claim after PM restart"),blocked=False)
        self.assertTrue(second.start())
        self.t.now=at(15,31)
        self.assertFalse(second._native_active())
        self.assertEqual("STOPPED",second.stop(timeout=10).status)
        self.assertFalse(second.start())
        with self.engine.connect() as db:
            old_state=db.execute(sa.select(self.g.reservations.c.filled,self.g.reservations.c.terminal).where(
                self.g.reservations.c.attempt_id.in_([o.attempt_id for o in old]))).all()
            self.assertEqual([(0,False),(0,False)],old_state)
        self.assertEqual(n+1,self.count(self.g.dispatch_journal))
        self.assertEqual(n,len(self.fake.requests));self.assertEqual(["a"],self.buy_fake.requests)
        print("OWNED_KR_NATIVE_DRIVER",dict(load=n,healthy=n-2,actual_hold_callbacks=2*(n-2),
            max_hold_callback_gap_ms=max(gaps),max_signal_submit_ms=max(self.signal_ms),fake_sells=n,
            fake_buys=1,settled_sell=10,settled_buy=2,duplicates=0,unresolved_old=2,clean_pm_restart=True),flush=True)

    def test_owned_kr_dedicated_kodex_lane_hold_and_sell_or_add(self):
        if BASELINE:self.skipTest("candidate only")
        from trader.compact_core_v4.isolated_kr_session_driver import IsolatedKRSessionDriver
        for buy_mode in (False,True):
            with self.subTest(buy=buy_mode):
                t=kodex_fixture.KRInfiniteJointRoute("test_native_wire_add14_linked_then_file_reopen_fake_once")
                t.setUp()
                w=owned.OwnedDriverTest("test_owned_native_workers_with_blocked_stage4")
                w.engine=t.engine;w.now=t.now
                try:
                    w.wire_start(t.rt,[NativeSubscription("122630"),NativeSubscription("005930"),NativeSubscription("086280")])
                    t.bridge=w.bridge
                    source=IsolatedBoundaryRecovery(t.g,read_balance=lambda **kw:None,read_original=lambda **kw:None,now=lambda:t.now)
                    cadence=IsolatedRecoveryCadence(receipt_runtime=t.rt.receipts,boundary_worker=source,
                        owner_generation="kr-kodex",phase="AM_START",current_interval=.05,audit_interval=.2,boundary_interval=60)
                    out=[];fake=FakeTransport("lost_ack")
                    def evaluator(c):
                        self.assertIs(Lane.INFINITE_PROTECTION,c.lane)
                        self.assertEqual("122630",c.item.event.symbol)
                        self.assertIs(ClockSource.NATIVE_EXCHANGE,c.item.event.clock_source)
                        mark=int(c.item.quote.last);ww,cash=t.witnesses(mark)
                        r=t.route(c,ww,cash,("add" if buy_mode else "profit") if mark!=55000 else "wait")
                        if r.side=="BUY":
                            permit=t.rt.arm_infinite_add(**(t.buy_arm("add")|{"identity":r.identity}))
                            self.assertIsNotNone(permit);self.assertEqual("FAKE_ACK_LOST",t.rt.dispatch_buy_fake(permit,fake,
                                verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True))
                        elif r.side=="SELL":
                            permit=t.rt.arm_infinite_sell(identity=r.protection.identity,symbol="122630",attempt_id="profit",
                                writer_term=1,custody_snapshot_id="snap",verified_fresh_quote=True)
                            self.assertIsNotNone(permit);self.assertEqual("FAKE_ACK_LOST",t.rt.dispatch_sell_fake(permit,fake,verified_fresh_quote=True))
                        out.append((c,r))
                    driver=IsolatedKRSessionDriver(coordinator=w.coordinator,bridge=w.bridge,recovery=cadence,
                        evaluate=evaluator,urgent_inputs=lambda symbol:None,term=1)
                    w.driver=driver
                    self.assertTrue(driver.start())
                    w.socket.incoming.append(packet(t.scope,"122630",t.now-timedelta(seconds=1),55000))
                    w.until(lambda:len(out)==1)
                    self.assertEqual("KR_INF_NATIVE_PRICE_WAIT_BOTH",out[0][1].status)
                    w.until(lambda:driver.health()["symbol_faults"].get("122630")=="KR_NO_ORDER_HEALTH_UNVERIFIED:KR_INF_NATIVE_PRICE_WAIT_BOTH")
                    self.assertNotIn("122630",driver.health()["protection"])
                    t.now+=timedelta(seconds=1)
                    w.socket.incoming.append(packet(t.scope,"122630",t.now-timedelta(seconds=1),52000 if buy_mode else 58000))
                    w.until(lambda:len(out)==2)
                    expected="EXACT_DEDICATED_BUY_RESERVATION_LINK" if buy_mode else "EXACT_SELL_RESERVATION_LINK"
                    w.until(lambda:driver.health()["protection"].get("122630",{}).get("last_status")==expected)
                    self.assertEqual(14 if buy_mode else 33,out[-1][1].qty)
                    self.assertEqual(["add" if buy_mode else "profit"],fake.requests)
                    result=out[-1][1];claim=out[-1][0];attempt="add" if buy_mode else "profit";ident=result.identity if buy_mode else result.protection.identity
                    from trader.compact_core_v4.kr_pb1_native_proposal import kr_proof_digest
                    if buy_mode:
                        br=t.buy.reserved;b=t.rt._buy.outcomes
                        with t.engine.connect() as db:
                            original=dict(db.execute(sa.select(br).where(br.c.attempt_id==attempt)).mappings().one())
                            original_out=dict(db.execute(sa.select(b).where(b.c.identity==claim.identity)).mappings().one())
                        p=original["native_infinite_buy_proof"]
                        for delta in (dict(holding=False),dict(native_reason="OTHER"),dict(price_micros=52_010_000_000)):
                            data=p["data"]|delta;bad=p|{"data":data,"digest":kr_proof_digest(data)}
                            # Price tamper remains coherent in original outcome,
                            # reservation and native hash, but not native quote.
                            fields={"native_infinite_buy_proof":bad}
                            outcome={"native_evidence":bad["digest"]}
                            if "price_micros" in delta:
                                fields|=dict(price_micros=data["price_micros"],reserved_micros=data["price_micros"]*data["qty"]+data["fee_micros"])
                                outcome["price_micros"]=data["price_micros"]
                            try:
                                with t.engine.begin() as db:
                                    db.execute(br.update().where(br.c.attempt_id==attempt).values(**fields))
                                    db.execute(b.update().where(b.c.identity==claim.identity).values(**outcome))
                                self.assertEqual("KR_DONE_WITHOUT_EXACT_NATIVE_LINK",driver._exact_completion(claim))
                            finally:
                                with t.engine.begin() as db:
                                    db.execute(br.update().where(br.c.attempt_id==attempt).values(**{a:original[a] for a in fields}))
                                    db.execute(b.update().where(b.c.identity==claim.identity).values(**{a:original_out[a] for a in outcome}))
                    else:
                        st=t.rt._sell.outcomes
                        with t.engine.connect() as db:
                            original=db.execute(sa.select(st.c.native_kr_proof,st.c.native_kr_proof_digest).where(st.c.identity==claim.identity)).one()
                        for delta in (dict(orderable=0),dict(stage="KR_INFINITE_FINAL_EXIT"),dict(reason="TAKE_PROFIT_TP2")):
                            p=original[0]|delta
                            try:
                                with t.engine.begin() as db:db.execute(st.update().where(st.c.identity==claim.identity)
                                    .values(native_kr_proof=p,native_kr_proof_digest=kr_proof_digest(p)))
                                self.assertEqual("KR_DONE_WITHOUT_EXACT_NATIVE_LINK",driver._exact_completion(claim))
                            finally:
                                with t.engine.begin() as db:db.execute(st.update().where(st.c.identity==claim.identity)
                                    .values(native_kr_proof=original[0],native_kr_proof_digest=original[1]))
                    self.assertEqual(expected,driver._exact_completion(claim))
                    broker="0000000987" if buy_mode else "0000000998";client="client-"+attempt
                    with t.engine.connect() as db:
                        j=db.execute(sa.select(t.g.dispatch_journal).where(t.g.dispatch_journal.c.attempt_id==attempt)).mappings().one()
                    ack=RetainedKRAck("ORIGINAL_SUBMIT_RECEIPT",True,j["kr_native_intent"],j["token_digest"],
                        t.now+timedelta(seconds=1),{"rt_cd":"0","output":{"ODNO":broker}})
                    kwargs=dict(identity=ident,symbol="122630",attempt_id=attempt,client_key=client)
                    bind=t.rt.receipts.bind_buy_ack if buy_mode else t.rt.receipts.bind_sell_ack
                    self.assertEqual("BUY_ACK_BOUND_NO_DISPATCH" if buy_mode else "ACK_BOUND_NO_DISPATCH",bind(**kwargs,receipt=ack))
                    qtys=(5,14) if buy_mode else (10,33);price=52000 if buy_mode else 58000
                    digests=[]
                    for qty in qtys:
                        amount=qty*price
                        row=dict(pdno="122630",ord_dt=t.scope.trading_date.strftime("%Y%m%d"),
                            sll_buy_dvsn_cd="02" if buy_mode else "01",ord_dvsn_cd="00" if buy_mode else "01",
                            ord_qty=str(qtys[-1]),tot_ccld_qty=str(qty),tot_ccld_amt=str(amount),avg_prvs=str(price),
                            odno=broker,ord_tmd=t.now.astimezone(ZoneInfo("Asia/Seoul")).strftime("%H%M%S"),
                            market="J",rmn_qty=str(qtys[-1]-qty),cncl_cfrm_qty="0",rjct_qty="0")
                        if buy_mode:row["ord_unpr"]=str(price)
                        cls=NativeKRBuyBook if buy_mode else NativeKRSellBook
                        book=cls(t.account,t.scope.epoch,t.scope.trading_date,"kis_authenticated_order_book",True,True,
                            "fixture-native-page",1,(row,),raw_rows_digest((row,)))
                        receive=t.rt.receipts.receive_buy if buy_mode else t.rt.receipts.receive_sell
                        d=receive(**kwargs,broker_order_no=broker,book=book);digests.append(d)
                        table=t.buy.reserved if buy_mode else t.g.reservations
                        filled=table.c.filled_qty if buy_mode else table.c.filled
                        def applied():
                            with t.engine.connect() as db:return db.execute(sa.select(filled).where(table.c.attempt_id==attempt)).scalar_one()==qty
                        w.until(applied,seconds=15)
                    self.assertEqual("STOPPED",driver.stop(timeout=10).status)
                    t.restart()
                    for d in digests:
                        self.assertEqual("APPLIED",(t.rt.receipts.drain_buy if buy_mode else t.rt.receipts.drain_sell)(d))
                    with t.engine.connect() as db:
                        self.assertEqual(0,db.execute(sa.select(sa.func.count()).select_from(t.g.actions).where(t.g.actions.c.strategy_owner=="PB1")).scalar_one())
                        app=db.execute(sa.select(applications).where(applications.c.strategy_owner=="KR_INFINITE")).mappings().one()
                        self.assertEqual((qtys[-1],Decimal(qtys[-1]*price)),(app["applied_qty"],app["applied_notional"]))
                        custody=db.execute(sa.select(t.g.custody.c.holding).where(t.g.custody.c.market=="KR",t.g.custody.c.symbol=="122630")).scalar_one()
                        self.assertEqual(80 if buy_mode else 33,custody)
                        if buy_mode:
                            unit=db.execute(sa.select(t.buy.kr_infinite_units)).mappings().one()
                            self.assertEqual((6,14,True),(unit["state"]["units_used"],unit["filled_qty"],unit["terminal"]))
                    self.assertEqual(1,t.count(t.g.dispatch_journal))
                    print("OWNED_KR_KODEX_EXCLUSIVE_NATIVE",dict(side="BUY" if buy_mode else "SELL",qty=out[-1][1].qty,partial=qtys[0],
                        final=qtys[-1],holding=80 if buy_mode else 33,duplicate=0,pb1_orders=0,restart_replay=True),flush=True)
                finally:
                    if hasattr(w,"driver"):w.driver.stop(timeout=10)
                    w.wire_end();t.tearDown();t.doCleanups()
