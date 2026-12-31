"""Actual KODEX native ADD partial/full receipt and owned cash cadence gap."""
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
from threading import Event,Lock,current_thread
from unittest.mock import patch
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
from trader.compact_core_v4.owned_native_balance_cadence import IsolatedOwnedNativeBalanceCadence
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
        self.lock=Lock();self.results=[];self.ordinary_reads=0;self.balance_clock=[0.]
        self.book_reads=0;self.cash_reads=0;self.balance_reads=0;self.physical=0;self.max_physical=0
        self.block_book=False;self.block_cash=False;self.block_balance=False;self.bad_book=False
        self.book_entered=Event();self.book_release=Event();self.cash_entered=Event();self.cash_release=Event()
        self.balance_entered=Event();self.balance_release=Event()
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
        self.addCleanup(self.w.wire_end)
        self.addCleanup(lambda:self.driver.stop(timeout=10) if hasattr(self,"driver") else None)
        self.addCleanup(self.release_sources)
        self.launch()

    def release_sources(self):
        self.book_release.set();self.cash_release.set();self.balance_release.set()

    def launch(self,term=1):
        t=self.t;self.w.now=t.now
        self.w.wire_start(t.rt,[NativeSubscription(s) for s in self.symbols+("122630",)],cap=4,term=term)
        self.ordinary=IsolatedOwnedTerminalBuyCashCadence(runtime=t.rt,read_book_fee=self.unexpected,
            read_cash_account=self.unexpected,interval=10,initial_delay=1,clock=lambda:self.clock[0])
        recovery=IsolatedRecoveryCadence(receipt_runtime=t.rt.receipts,
            boundary_worker=IsolatedBoundaryRecovery(t.g,read_balance=lambda **kw:None,
                read_original=lambda **kw:None,now=lambda:t.now),owner_generation="owned-kodex-terminal",
            phase="AM_START",current_interval=.05,audit_interval=.2,boundary_interval=60)
        self.dedicated=None;self.balance=None;options={}
        if not BASELINE:
            self.dedicated=IsolatedOwnedTerminalBuyCashCadence(runtime=t.rt,read_book_fee=self.original_book,
                read_cash_account=self.original_cash,interval=10,initial_delay=1,clock=lambda:self.clock[0],dedicated_kodex=True)
            self.balance=IsolatedOwnedNativeBalanceCadence(runtime=t.rt,read_balance=self.ordinary_balance,
                interval=10,initial_delay=1,clock=lambda:self.balance_clock[0])
            options=dict(kodex_terminal_cash_cadence=self.dedicated,balance_cadence=self.balance)
        self.driver=IsolatedKRSessionDriver(coordinator=self.w.coordinator,bridge=self.w.bridge,recovery=recovery,
            evaluate=self.evaluate,urgent_inputs=lambda s:None,term=1,interval=.05,protection_workers=2,
            terminal_cash_cadence=self.ordinary,**options)
        self.assertTrue(self.driver.start())
        self.until(lambda:self.ordinary.health()["next_due_monotonic"] is not None)
        if self.dedicated is not None:
            self.until(lambda:self.dedicated.health()["next_due_monotonic"] is not None)
            self.until(lambda:self.balance.health()["next_due_monotonic"] is not None)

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

    def advance(self,worker,*,wait=True):
        due=worker.health()["next_due_monotonic"];self.assertIsNotNone(due)
        clock=self.balance_clock if worker is self.balance else self.clock
        clock[0]=max(clock[0]+1,float(ceil(due)))
        if wait:self.until(lambda:worker.health()["next_due_monotonic"] is not None
            and worker.health()["next_due_monotonic"]>clock[0])
    def due(self,worker):self.advance(worker)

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

    def prove_siblings(self,refresh=True):
        t=self.t;t.now+=timedelta(seconds=1);self.results=[]
        if refresh:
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

    def physical_enter(self):
        with self.lock:self.physical+=1;self.max_physical=max(self.max_physical,self.physical)
    def physical_leave(self):
        with self.lock:self.physical-=1
    def ordinary_balance(self,scope):
        self.physical_enter()
        try:
            self.balance_reads+=1
            if self.block_balance:
                self.balance_entered.set();self.assertTrue(self.balance_release.wait(30))
            t=self.t
            return witness(scope,self.account,t.now,tuple(CustodyRow(p.symbol,p.quantity,p.orderable) for p in self.hp.proven))
        finally:self.physical_leave()
    def original_book(self,scope,c):
        self.assertEqual((self.scope,"122630","add","0000000987",self.t.identity),
            (scope,c.symbol,c.attempt_id,c.broker_order_no,c.identity))
        self.assertEqual((14,Decimal(727999)),(c.qty,c.debit))
        self.book_reads+=1
        if self.block_book:
            self.book_entered.set();self.assertTrue(self.book_release.wait(30))
        t=self.t;fee=KRBuyFeeWitness(self.account,self.scope.epoch,
            "0000000999" if self.bad_book else "0000000987",self.scope.trading_date,Decimal(100),"f"*64,True)
        return OriginalTerminalBookFee(scope,t.now,t.final,fee)
    def original_cash(self,scope,c):
        self.physical_enter()
        try:
            self.cash_reads+=1
            if self.block_cash:
                self.cash_entered.set();self.assertTrue(self.cash_release.wait(30))
            t=self.t
            return FinalBrokerSnapshot(scope,t.now,"b"*64,True,True,"KRW",Decimal(271901),
                tuple(FinalBrokerHolding(p.symbol,p.quantity,p.orderable) for p in self.hp.proven))
        finally:self.physical_leave()

    def partial_no_source(self):
        self.due(self.dedicated)
        self.assertEqual("NO_TERMINAL_BUY",self.dedicated.health()["status"])
        self.assertEqual((0,0),(self.book_reads,self.cash_reads))
    def verify_terminal(self,before):
        self.until(lambda:self.dedicated.health()["status"]=="CASH_REFRESHED")
        state=self.cash_state()
        self.assertEqual((14,True,80,1,271901000000),
            (state["filled"],state["terminal"],state["holding"],state["journal"],state["spendable"]))
        self.assertEqual(before["revision"]+1,state["revision"]);self.assertNotEqual(before["snapshot"],state["snapshot"])
        self.assertEqual(before["unit"],state["unit"]);self.assertTrue(state["uncertain"])
        self.assertEqual(1,self.dedicated.health()["terminal_cash_commits"])
        self.assertEqual(0,self.ordinary_reads);return state

    def restart_owned(self):
        self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        self.t.restart();self.launch(term=2)

    def test_owned_kodex_cash_partial_full_physical_and_restart(self):
        if BASELINE:self.skipTest("candidate only")
        self.partial_no_source();before=self.full_receipt()
        self.assertEqual((),_discover(self.t.rt));self.assertEqual(1,len(_discover(self.t.rt,dedicated_kodex=True)))
        self.block_balance=True;self.advance(self.balance,wait=False);self.assertTrue(self.balance_entered.wait(10))
        self.due(self.dedicated);self.assertEqual("BALANCE_READ_ACTIVE",self.dedicated.health()["status"])
        self.assertEqual((0,0),(self.book_reads,self.cash_reads));self.assertEqual(before,self.cash_state())
        self.block_balance=False;self.balance_release.set()
        self.until(lambda:self.balance.health()["original_observed_at"]==self.t.now.isoformat())
        self.bad_book=True;self.due(self.dedicated)
        self.assertEqual("TERMINAL_BOOK_FEE_UNPROVEN",self.dedicated.health()["status"])
        self.assertEqual((1,0),(self.book_reads,self.cash_reads));self.assertEqual(before,self.cash_state())
        self.bad_book=False;self.block_book=True;self.advance(self.dedicated,wait=False);self.assertTrue(self.book_entered.wait(10))
        self.assertEqual("TERMINAL_CASH_OWNER_FENCED",self.dedicated.step(self.driver))
        self.prove_siblings();self.assertEqual(before,self.cash_state());self.assertEqual((2,0),(self.book_reads,self.cash_reads))
        self.block_cash=True;self.book_release.set();self.assertTrue(self.cash_entered.wait(10))
        reads=self.balance_reads;self.due(self.balance)
        self.assertEqual("BALANCE_READ_ACTIVE",self.balance.health()["status"]);self.assertEqual(reads,self.balance_reads)
        self.prove_siblings(refresh=False);self.assertEqual(before,self.cash_state())
        start=monotonic();self.cash_release.set();done=self.verify_terminal(before);ms=(monotonic()-start)*1000
        self.assertEqual((2,1),(self.book_reads,self.cash_reads));self.assertEqual(1,self.max_physical)
        self.restart_owned();self.due(self.dedicated)
        self.assertEqual("NO_TERMINAL_BUY",self.dedicated.health()["status"]);self.assertEqual(done,self.cash_state())
        self.assertEqual((2,1),(self.book_reads,self.cash_reads))
        t=self.t
        for d in self.digests:self.assertEqual("APPLIED",t.rt.receipts.drain_buy(d))
        self.assertEqual(done,self.cash_state());self.assertEqual(["add"],t.transport.requests)
        with self.engine.connect() as db:
            self.assertEqual(0,db.execute(sa.select(sa.func.count()).select_from(t.g.actions).where(t.g.actions.c.strategy_owner=="PB1")).scalar_one())
            app=db.execute(sa.select(applications).where(applications.c.strategy_owner=="KR_INFINITE")).mappings().one()
            self.assertEqual((14,Decimal(727999)),(app["applied_qty"],app["applied_notional"]))
            from trader.compact_core_v4.kr_infinite_unit_state import read_same_day_terminal_unit_for_wait
            self.assertIsNone(read_same_day_terminal_unit_for_wait(db,t.buy,scope=t.scope,cycle="c3",cash_snapshot_id=done["snapshot"]))
        self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        print("OWNED_KODEX_NATIVE_CASH",dict(load=self.load,pb1_native_holds=len(self.symbols),partial_full=True,
            bad_fee_blocked=True,book_block_protection=True,ordinary_blocked_source_get0=True,physical_overlap=self.max_physical-1,
            terminal_once=True,holding=80,custody_unverified=True,restart=True,duplicates=0,final_cash_ms=ms),flush=True)

    def late_source(self,stop):
        self.partial_no_source();before=self.full_receipt();self.block_cash=True;self.advance(self.dedicated,wait=False)
        self.assertTrue(self.cash_entered.wait(10))
        updated=Event();captured=Event();release=Event();raw=self.driver._source_clock
        t=self.t
        def updated_cash(conn,cursor,statement,parameters,ctx,many):
            if (statement.lstrip().startswith("UPDATE "+t.buy.cash.name+" SET ") and "snapshot_id=" in statement
                    and "spendable_micros=" in statement):
                if not stop:t.now+=timedelta(seconds=29.9)
                updated.set()
        def late_clock():
            stamp=raw()
            if updated.is_set() and current_thread().name=="cc-v4-native_kodex_terminal_cash" and not captured.is_set():
                captured.set();self.assertTrue(release.wait(10))
            return stamp
        sa.event.listen(self.engine,"after_cursor_execute",updated_cash)
        try:
            with patch.object(self.driver,"_source_clock",side_effect=late_clock):
                self.cash_release.set();self.assertTrue(captured.wait(10))
                if stop:
                    self.assertEqual("STOP_PENDING",self.driver.stop(timeout=0).status);release.set()
                else:
                    with self.driver._coordinator._lock:
                        start=monotonic();release.set();sleep(.22);held=monotonic()-start
                    self.assertGreaterEqual(held,.2)
                self.until(lambda:self.dedicated.health()["status"]=="OWNED_TERMINAL_CASH_SOURCE_FENCED")
        finally:release.set();sa.event.remove(self.engine,"after_cursor_execute",updated_cash)
        self.assertEqual(before,self.cash_state());self.assertEqual(0,self.dedicated.health()["terminal_cash_commits"])
        if stop:self.restart_owned()
        self.block_cash=False
        if t.now.microsecond:t.now=t.now.replace(microsecond=0)+timedelta(seconds=1)
        self.due(self.dedicated);self.verify_terminal(before);self.assertEqual((2,2),(self.book_reads,self.cash_reads))
        print("OWNED_KODEX_NATIVE_CASH_LATE",dict(load=self.load,owner_revoked=stop,late_ttl=not stop,
            rollback=True,fresh_retry_once=True,duplicate=0),flush=True)

    def test_owned_kodex_late_owner_revocation(self):
        if BASELINE:self.skipTest("candidate only")
        self.late_source(True)
    def test_owned_kodex_post_clock_expiry(self):
        if BASELINE:self.skipTest("candidate only")
        self.late_source(False)

    def test_owned_kodex_discovery_bad_unit_and_db_fault(self):
        if BASELINE:self.skipTest("candidate only")
        self.partial_no_source();before=self.full_receipt();t=self.t;table=t.buy.kr_infinite_units
        with self.engine.begin() as db:db.execute(table.update().where(table.c.attempt_id=="add").values(state_digest="0"*64))
        try:
            self.due(self.dedicated);self.assertEqual("TERMINAL_CASH_SOURCE_UNPROVEN",self.dedicated.health()["status"])
            self.assertEqual((0,0),(self.book_reads,self.cash_reads))
        finally:
            with self.engine.begin() as db:db.execute(table.update().where(table.c.attempt_id=="add").values(state_digest=before["unit"]["state_digest"]))
        hits=[];codes=[];names=(t.g.dispatch_journal.name,t.rt._buy.outcomes.name,t.buy.reserved.name)
        def fault(conn,cursor,statement,parameters,ctx,many):
            if current_thread().name=="cc-v4-native_kodex_terminal_cash" and not hits and all(n in statement for n in names):
                hits.append(1);return "SELECT 1/0",()
            return statement,parameters
        def report(ctx):
            code=getattr(ctx.original_exception,"pgcode",None)
            if code:codes.append(code)
        sa.event.listen(self.engine,"before_cursor_execute",fault,retval=True);sa.event.listen(self.engine,"handle_error",report)
        try:
            self.due(self.dedicated)
            self.assertEqual([1],hits);self.assertIn("22012",codes)
            self.assertEqual("TERMINAL_CASH_SOURCE_UNPROVEN",self.dedicated.health()["status"])
        finally:
            sa.event.remove(self.engine,"before_cursor_execute",fault);sa.event.remove(self.engine,"handle_error",report)
        self.assertEqual(before,self.cash_state());self.assertEqual((0,0),(self.book_reads,self.cash_reads))
        self.due(self.dedicated);self.verify_terminal(before)
        print("OWNED_KODEX_NATIVE_CASH_FAULT",dict(load=self.load,malformed_unit_denied=True,malformed_full_status="TERMINAL_CASH_SOURCE_UNPROVEN",sqlstate22012=True,
            no_source_reads=True,fresh_retry_once=True,duplicate=0),flush=True)

    def test_locked_kernel_rechecks_after_read_only_discovery(self):
        if BASELINE:self.skipTest("candidate only")
        self.partial_no_source();before=self.full_receipt();t=self.t
        # Both mutations occur after the second native candidate prefilter and
        # the original cash callback has physically begun. The existing
        # locked terminal settlement kernel, not the read-only prefilter,
        # must refuse the changed durable unit or custody.
        for table,where,changed,restore,status in (
            (t.buy.kr_infinite_units,t.buy.kr_infinite_units.c.attempt_id=="add",
                dict(state_digest="0"*64),dict(state_digest=before["unit"]["state_digest"]),
                "KR_INF_NATIVE_UNIT_ACCOUNTING_UNPROVEN"),
            (t.g.custody,sa.and_(t.g.custody.c.market=="KR",t.g.custody.c.account==self.account,t.g.custody.c.symbol=="122630"),
                dict(holding=81),dict(holding=80),"KR_BUY_NATIVE_CASH_CUSTODY_MISMATCH")):
            self.cash_entered.clear();self.cash_release.clear();self.block_cash=True
            self.advance(self.dedicated,wait=False);self.assertTrue(self.cash_entered.wait(10))
            with self.engine.begin() as db:db.execute(table.update().where(where).values(**changed))
            try:
                self.cash_release.set();self.until(lambda:self.dedicated.health()["status"]==status)
                state=self.cash_state()
                for field in ("filled","terminal","revision","snapshot","spendable","journal"):
                    self.assertEqual(before[field],state[field])
                self.assertEqual(0,self.dedicated.health()["terminal_cash_commits"])
            finally:
                with self.engine.begin() as db:db.execute(table.update().where(where).values(**restore))
            self.assertEqual(before,self.cash_state())
        self.block_cash=False;self.due(self.dedicated);self.verify_terminal(before)
        self.assertEqual((3,3),(self.book_reads,self.cash_reads))
        print("OWNED_KODEX_LOCKED_RECHECK",dict(load=self.load,after_discovery_unit_change_denied=True,
            after_discovery_custody_change_denied=True,prior_cash_unchanged=True,fresh_once=True,duplicate=0),flush=True)
