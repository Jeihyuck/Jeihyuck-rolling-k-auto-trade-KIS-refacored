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
