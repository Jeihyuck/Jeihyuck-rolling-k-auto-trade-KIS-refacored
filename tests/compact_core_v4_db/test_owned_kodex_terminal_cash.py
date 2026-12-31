"""Actual KODEX native ADD partial/full receipt and owned cash cadence gap."""
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
from threading import Event,Lock
from time import monotonic,sleep
from hashlib import sha256
from math import ceil
import os
import unittest
import sqlalchemy as sa
import test_kr_same_day_daily_buy_limit as kodex
import test_kr_session_runtime as lifecycle
import test_kr_pb1_full_protection_scaling as scaling
import test_owned_kr_session_driver as ownedkr
import test_owned_us_session_driver as owned
from trader.compact_core_v4.decision_events import Lane,ClockSource
from trader.compact_core_v4.holding_ownership import verify_holdings,BrokerHolding,OwnershipWitness
from trader.compact_core_v4.native_ws_ingress import NativeSubscription
from trader.compact_core_v4.owned_terminal_buy_cash import IsolatedOwnedTerminalBuyCashCadence,OriginalTerminalBookFee,_discover
from trader.compact_core_v4.isolated_kr_session_driver import IsolatedKRSessionDriver
from trader.compact_core_v4.boundary_recovery import IsolatedBoundaryRecovery
from trader.compact_core_v4.recovery_cadence import IsolatedRecoveryCadence
from trader.compact_core_v4.recovery_sources import CustodyRow
from trader.compact_core_v4.close_review import FinalBrokerSnapshot,FinalBrokerHolding
from trader.compact_core_v4.kr_buy_cash_source import KRBuyFeeWitness
from trader.settlement.schema import applications
from test_balance_poll import witness

BASELINE=os.getenv("CC_V4_OWNED_KODEX_CASH_BASELINE")=="1"

class OwnedKODEXCash(unittest.TestCase):
    def setUp(self):
        if os.getenv("CC_V4_ISOLATED_PG")!="1":self.skipTest("actual isolated PG")
        self.load=int(os.getenv("CC_V4_KODEX_CASH_LOAD","5"));self.clock=[0.]
        self.lock=Lock();self.results=[];self.ordinary_reads=0
        self.t=kodex.KRSameDayDailyBuyLimit("test_native_same_day_terminal_wait_then_next_tp_after_reopen")
        self.t.setUp()
        self.addCleanup(self.t.doCleanups);self.addCleanup(self.t.tearDown)
        t=self.t;self.engine=t.engine;self.scope=t.scope;self.account=t.account
        self.extra=tuple(str(100000+i) for i in range(self.load-3))
        self.symbols=("005930","086280")+self.extra
        self.cycles={"005930":"c1","086280":"c2",**{s:"cycle-"+s for s in self.extra}}
        work=replace(t.work,pb1_holdings=frozenset(self.symbols));t.work=work;t.rt._workset=work
        inbox=t.rt._inbox;key=inbox.key(t.scope,Lane.PB1_PROTECTION)
        with self.engine.begin() as db:
            for symbol in self.extra:
                db.execute(t.g.custody.insert().values(market="KR",account=self.account,symbol=symbol,
                    snapshot_id="snap",holding=10,orderable=10,uncertain=False))
                db.execute(t.g.binding.insert().values(market="KR",account=self.account,epoch=self.scope.epoch,
                    owner="PB1",lifecycle=self.cycles[symbol],symbol=symbol))
                db.execute(inbox.symbols.insert().values(lane_key=key,symbol=symbol))
            db.execute(inbox.lanes.update().where(inbox.lanes.c.key==key).values(capacity=4*len(self.symbols)))
        self.holdings(66)
        t.begin_order();part=t.apply(t.book());self.digests=[part]
        self.assertEqual((5,False),(t.unit()["filled_qty"],t.unit()["terminal"]))
        self.assertTrue(t.s.stop());t.wire_end();t.restart()
        self.w=owned.OwnedDriverTest("test_owned_native_workers_with_blocked_stage4")
        self.w.engine=self.engine;self.w.now=t.now
        self.w.wire_start(t.rt,[NativeSubscription(s) for s in self.symbols+("122630",)],cap=4)
        self.addCleanup(self.w.wire_end)
        self.ordinary=IsolatedOwnedTerminalBuyCashCadence(runtime=t.rt,read_book_fee=self.unexpected,
            read_cash_account=self.unexpected,interval=10,initial_delay=1,clock=lambda:self.clock[0])
        recovery=IsolatedRecoveryCadence(receipt_runtime=t.rt.receipts,
            boundary_worker=IsolatedBoundaryRecovery(t.g,read_balance=lambda **kw:None,
                read_original=lambda **kw:None,now=lambda:t.now),owner_generation="owned-kodex-terminal",
            phase="AM_START",current_interval=.05,audit_interval=.2,boundary_interval=60)
        self.driver=IsolatedKRSessionDriver(coordinator=self.w.coordinator,bridge=self.w.bridge,recovery=recovery,
            evaluate=self.evaluate,urgent_inputs=lambda s:None,term=1,interval=.05,protection_workers=2,
            terminal_cash_cadence=self.ordinary)
        self.addCleanup(lambda:self.driver.stop(timeout=10));self.assertTrue(self.driver.start())
        self.until(lambda:self.ordinary.health()["next_due_monotonic"] is not None)

    def holdings(self,qty):
        t=self.t
        rows=tuple((s,"PB1",self.cycles[s],10) for s in self.symbols)+(("122630","KR_INFINITE","c3",qty),)
        self.hp=t.hp=verify_holdings(scope=self.scope,broker_rows=tuple(BrokerHolding(self.scope,s,q,q) for s,_,_,q in rows),
            ledger_rows=tuple(OwnershipWitness(self.scope,s,o,c,q) for s,o,c,q in rows),
            broker_snapshot_complete=True,ledger_scope_verified=True)

    def unexpected(self,*args):
        self.ordinary_reads+=1
        raise AssertionError("ordinary PB1 source must not consume dedicated KODEX terminal BUY")

    def until(self,fn,seconds=15):
        deadline=monotonic()+seconds
        while monotonic()<deadline:
            if fn():return
            sleep(.01)
        self.fail("owned KODEX source timeout: "+str(self.driver.health() if hasattr(self,"driver") else ""))

    def due(self,worker):
        due=worker.health()["next_due_monotonic"];self.assertIsNotNone(due)
        self.clock[0]=max(self.clock[0]+1,float(ceil(due)))
        self.until(lambda:worker.health()["next_due_monotonic"] is not None
            and worker.health()["next_due_monotonic"]>self.clock[0])

    def cash_state(self):
        t=self.t
        with t.engine.connect() as db:
            r=db.execute(sa.select(t.buy.reserved).where(t.buy.reserved.c.attempt_id=="add")).mappings().one()
            ca=db.execute(sa.select(t.buy.cash).where(t.buy.cash.c.market=="KR")).mappings().one()
            j=db.execute(sa.select(sa.func.count()).select_from(t.buy.cash_refreshes)).scalar_one()
            h=db.execute(sa.select(t.g.custody).where(t.g.custody.c.market=="KR",t.g.custody.c.symbol=="122630")).mappings().one()
            unit=db.execute(sa.select(t.buy.kr_infinite_units)).mappings().one()
            return dict(filled=r["filled_qty"],terminal=r["terminal"],revision=ca["revision"],snapshot=ca["snapshot_id"],
                spendable=ca["spendable_micros"],journal=j,holding=h["holding"],uncertain=h["uncertain"],
                unit=dict(unit))

    def full_receipt(self):
        t=self.t;t.now+=timedelta(seconds=1)
        t.final=t.book(tot_ccld_qty="14",tot_ccld_amt="727999",avg_prvs="51999",rmn_qty="0")
        d=t.rt.receipts.receive_buy(**t.bound,broker_order_no="0000000987",book=t.final);self.digests.append(d)
        self.until(lambda:self.cash_state()["filled"]==14)
        state=self.cash_state();self.assertEqual((14,False,80,0),(state["filled"],state["terminal"],state["holding"],state["journal"]))
        self.assertTrue(state["unit"]["terminal"]);self.assertTrue(state["uncertain"])
        self.assertEqual(727999000000,state["unit"]["filled_cost_micros"])
        self.holdings(80);return state

    def evaluate(self,c):
        t=self.t;s=c.item.event.symbol
        self.assertIn(s,self.symbols);self.assertIs(c.lane,Lane.PB1_PROTECTION)
        self.assertIs(c.item.event.clock_source,ClockSource.NATIVE_EXCHANGE)
        self.assertEqual(1,(c.item.event.observed_at-c.item.event.source_at).total_seconds())
        if s in self.extra:
            args=scaling.KRFullProtectionScaling.native(self,s,100,1)
            args["custody_snapshot_id"]=self.snaps[s]
            out=t.rt.reserve_pb1_protection(c,**args)
        else:
            t.position=lambda symbol:lifecycle.KRRuntimeProtection.position(t,symbol)
            t.contract=lambda symbol:lifecycle.KRRuntimeProtection.contract(t,symbol)
            out=lifecycle.KRRuntimeProtection.reserve(t,c,"native-hold-"+s,custody_snapshot_id=self.snaps[s])
        with self.lock:self.results.append((s,out.status))
        return out

    def prove_siblings(self):
        t=self.t;t.now+=timedelta(seconds=1)
        result=t.rt.refresh_pb1_balance_source(read_balance=lambda scope:witness(scope,self.account,t.now,
            tuple(CustodyRow(p.symbol,p.quantity,p.orderable) for p in self.hp.proven)))
        self.assertEqual("BALANCE_SOURCE_VERIFIED",result.source_status)
        self.snaps=dict(result.snapshots)
        for s in self.symbols:self.w.socket.incoming.append(ownedkr.packet(self.scope,s,t.now-timedelta(seconds=1),100))
        self.until(lambda:len(self.results)==len(self.symbols),seconds=30)
        self.assertEqual(set(self.symbols),{s for s,_ in self.results})
        self.until(lambda:all(self.driver.health()["protection"].get(s,{}).get("last_status")
            =="CANONICAL_KR_PB1_THRESHOLD_HOLD_RECORDED" for s in self.symbols),seconds=30)

    def test_native_full_kodex_predecessor_no_owned_read(self):
        if not BASELINE:self.skipTest("detached exact #854 predecessor")
        self.due(self.ordinary)
        self.assertEqual("NO_TERMINAL_BUY",self.ordinary.health()["status"])
        self.assertEqual(0,self.ordinary_reads)
        self.full_receipt();self.due(self.ordinary)
        self.assertEqual(("NO_TERMINAL_BUY",0,0), (self.ordinary.health()["status"],self.ordinary_reads,
            self.ordinary.health()["book_callbacks"]))
        self.assertEqual((),_discover(self.t.rt))
        self.prove_siblings()
        state=self.cash_state();self.assertEqual((14,False,80,0),(state["filled"],state["terminal"],state["holding"],state["journal"]))
        with self.engine.connect() as db:
            self.assertEqual(0,db.execute(sa.select(sa.func.count()).select_from(self.t.g.actions).where(self.t.g.actions.c.strategy_owner=="PB1")).scalar_one())
            app=db.execute(sa.select(applications).where(applications.c.strategy_owner=="KR_INFINITE")).mappings().one()
            self.assertEqual((14,Decimal(727999)),(app["applied_qty"],app["applied_notional"]))
        self.assertEqual(["add"],self.t.transport.requests)
        print("OWNED_KODEX_CASH_PREDECESSOR",dict(load=self.load,pb1_native_holds=len(self.symbols),partial_full=True,
            full_native_cash_reserved=True,owned_book=0,owned_account=0,holding=80,duplicate=0),flush=True)
