"""Actual composed native owned driver baseline: legacy observer is manual only.
All accounts, books, history and exchange packets are synthetic isolated fixtures.
"""
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
from threading import Lock
from time import sleep,monotonic
import json,os,unittest
from unittest.mock import patch
import sqlalchemy as sa
from test_owned_us_session_driver import OwnedDriverTest
import test_us_prepared_lifecycle as lifecycle
from test_balance_poll import witness
from test_us_session_runtime import at
from trader.compact_core_v4.holding_ownership import BrokerHolding,OwnershipWitness,verify_holdings
from trader.compact_core_v4.native_ws_ingress import NativeSubscription
from trader.compact_core_v4.recovery_sources import OriginalOrder,OriginalBook,OriginalBalance,CustodyRow,order_rows_digest,balance_rows_digest
from trader.compact_core_v4.us_legacy_v2_observation import LegacyV2Order,LegacyV2History,LegacyV2Lifecycle
from trader.compact_core_v4.isolated_us_session_driver import IsolatedUSSessionDriver
from trader.us.entry_exit_contract import build_us_entry_exit_contract
from trader.compact_core_v4.decision_events import Lane,ClockSource
from trader.settlement.schema import applications

class LegacyOwnedBaseline(OwnedDriverTest):
    def refresh(self):
        c=self.c
        rr=tuple(CustodyRow(p.symbol,p.quantity,p.orderable) for p in self.physical_rows)
        source=witness(c.us,c.account,c.now,rr)
        calls=[]
        def read(scope):
            self.assertEqual(c.us,scope);calls.append(scope);return source
        result=c.runtime.refresh_pb1_balance_source(read_balance=read)
        if c.held:
            self.assertEqual([c.us],calls)
            self.assertEqual("BALANCE_SOURCE_VERIFIED",result.source_status)
        else:
            self.assertEqual([],calls)
            self.assertEqual("BALANCE_NO_ORDINARY_HOLDINGS",result.source_status)
        self.snaps=dict(result.snapshots)
        self.assertEqual(set(c.held),set(self.snaps))
        # With no ordinary holding this is an unconsumed fixture source,
        # never presented as successful native GET.
        self.balance=source

    def book(self,day,rows):
        return OriginalBook("US",self.c.account,day,self.c.now,"kis_authenticated_order_book",True,
            "original-book-"+day.isoformat(),1,True,True,True,True,True,rows,order_rows_digest(rows))

    def packet(self,symbol,mark):
        frame=self.c.native_packet(symbol,self.c.now-timedelta(seconds=1),mark)
        return frame.replace("DNAS"+symbol,"DNYS"+symbol,1) if symbol in ("DHR","TMO") else frame

    def prepare_legacy(self,n):
        original=lifecycle.PreparedLifecycle.holdings
        def holdings(f,*args,**kwargs):
            h=original(f,*args,**kwargs)
            broker=tuple(BrokerHolding(f.us,p.symbol,p.quantity,p.orderable) for p in h.proven)
            owned=tuple(OwnershipWitness(f.us,p.symbol,p.owner,p.cycle_id,p.quantity) for p in h.proven)
            self.physical_rows=broker+(BrokerHolding(f.us,"DHR",4,4),BrokerHolding(f.us,"TMO",6,6))
            return verify_holdings(scope=f.us,broker_rows=self.physical_rows,
                ledger_rows=owned+(OwnershipWitness(f.us,"TMO","US_STANDARD",None,6),),
                broker_snapshot_complete=True,ledger_scope_verified=True)
        wire=self.wire_start
        def start(rt,subs,**kwargs):
            return wire(rt,tuple(subs)+(NativeSubscription("DHR","NYSE"),NativeSubscription("TMO","NYSE")),**kwargs)
        with patch.object(lifecycle.PreparedLifecycle,"holdings",holdings),patch.object(self,"wire_start",side_effect=start):
            super().prepare(n)
        c=self.c
        self.assertEqual(frozenset({"DHR","TMO"}),self.hp.legacy_unbound_symbols)
        self.assertEqual(frozenset(c.held),c.runtime._workset.pb1_holdings)
        self.src_day=c.us.trading_date-timedelta(days=3)
        self.sell_day=c.us.trading_date-timedelta(days=1)
        self.histories={}
        all_orders=[]
        for symbol,qty,sold,number in (("DHR",8,4,"101"),("TMO",9,3,"102")):
            with patch.dict("os.environ",{"US_SWING_EXIT_MODE":"LEGACY_V2","US_HARD_STOP_PCT":"0.06",
                                           "US_DEFAULT_ENTRY_BOOK":"SWING_BOOK","US_DEFAULT_ENTRY_HORIZON":"SWING_CARRY"}):
                contract=build_us_entry_exit_contract(dict(symbol=symbol,strategy_owner="US_STANDARD"))
            life="original-legacy-lifecycle-"+symbol
            buy=OriginalOrder(symbol,"NYSE",number,"BUY",qty,qty,0,0,Decimal(qty*100))
            sell=OriginalOrder(symbol,"NYSE",str(int(number)+100),"SELL",sold,sold,0,0,Decimal(sold*110))
            orders=(LegacyV2Order(c.us,self.src_day,buy,"US_STANDARD","ENTRY:US_STANDARD:"+symbol,
                contract["sha256"],"FILLED"),
                LegacyV2Order(c.us,self.sell_day,sell,"US_STANDARD",life,contract["sha256"],"FILLED"))
            h=LegacyV2History(c.us,symbol,"NYSE",life,self.src_day,c.now,json.dumps(contract),Decimal(100),
                orders,True,True,LegacyV2Lifecycle("practice",c.us.account,c.us.epoch,
                    "US_STANDARD",life,self.src_day,True),"")
            self.histories[symbol]=replace(h,digest=h.evidence_digest())
            all_orders.extend(orders)
        self.books=tuple(self.book(day,tuple(r.order for r in all_orders if r.trade_date==day))
                         for day in (self.src_day,self.sell_day,c.us.trading_date))
        rows=tuple(CustodyRow(r.symbol,r.quantity,r.orderable) for r in self.physical_rows)
        self.assertEqual(rows,self.balance.rows)
        self.assertEqual(c.now,self.balance.observed_at)

    def observe(self,symbol):
        c=self.c
        return c.runtime.observe_legacy_pb1_hard_stop(symbol=symbol,history=self.histories[symbol],
            books=self.books,balance=self.balance,gate=self.s.gate,owner=self.s.owner,
            native_price_field="bid",max_quote_age=timedelta(seconds=5))

    def test_owned_native_missing_automatic_legacy_observer(self):
        n=int(os.environ.get("CC_V4_DRIVER_LOAD","5"))
        self.prepare_legacy(n);c=self.c;rt=c.runtime
        driver=IsolatedUSSessionDriver(coordinator=self.coordinator,bridge=self.bridge,
            recovery=self.make_recovery(blocked=False),evaluate=self.evaluate,urgent_inputs=self.urgent_inputs,
            term=1,interval=.05,protection_workers=1)
        self.driver=driver
        self.addCleanup(lambda:driver.stop(timeout=10));self.addCleanup(self.boundary_release.set)
        def quoted(s):
            return self.s.gate.read(c.us,s,now=c.now,max_source_age=timedelta(seconds=5),
                max_observed_age=timedelta(seconds=5),require_two_sided=False)
        def legacy_count():
            with c.engine.connect() as db:
                t=rt._inbox.events
                return db.execute(sa.select(sa.func.count()).select_from(t).where(t.c.symbol.in_(("DHR","TMO")))).scalar_one()
        with patch.object(rt,"observe_legacy_pb1_hard_stop",wraps=rt.observe_legacy_pb1_hard_stop) as observer:
            self.assertTrue(driver.start())
            start=monotonic()
            self.push("DHR",93);self.push("TMO",101)
            for s in c.held:self.push(s,100)
            self.until(lambda:all(quoted(s) is not None for s in c.held+("DHR","TMO")),seconds=15)
            self.until(lambda:all(any(name==s for name,_ in self.results) for s in c.held),seconds=20)
            for s in ("DHR","TMO"):
                q=quoted(s);self.assertEqual(ClockSource.NATIVE_EXCHANGE,q.event.clock_source)
                self.assertEqual(1,(q.event.observed_at-q.event.source_at).total_seconds())
            # Actual driver has no automatic observer invocation even though
            # both missing-only names received their real native source/ACK.
            sleep(.20);self.assertEqual(0,observer.call_count)
            self.assertEqual(0,legacy_count());self.assertEqual(0,c.count(c.g.reservations))
            d=self.observe("DHR");t=self.observe("TMO")
            self.assertEqual(2,observer.call_count)
            self.assertEqual(("HARD_STOP_OBSERVED","HARD_STOP_OBSERVED"),(d.status,t.status))
            self.assertEqual((True,False),(d.hard_stop_touched,t.hard_stop_touched))
            self.assertFalse(d.full_protection_assessed or d.order_authorized or t.full_protection_assessed or t.order_authorized)
            self.assertEqual(0,legacy_count());self.assertEqual(0,c.count(c.g.reservations))
            # Current canonical sibling remains executable from independent
            # full account custody, never from the legacy observation.
            self.push(c.held[0],93)
            self.until(lambda:len(self.digests)==2,seconds=20)
            self.until(lambda:c.count(applications)==1,seconds=20)
            self.assertEqual(1,len(self.fake.requests));self.assertEqual(1,c.count(c.g.dispatch_journal))
            self.assertEqual(0,legacy_count());self.assertEqual(0,c.count(c.buy.reserved))
            self.assertEqual("STOPPED",driver.stop(timeout=10).status)
            print("OWNED_LEGACY_OBSERVER_BASELINE",dict(load=n,legacy_quotes=2,automatic_calls=0,
                manual_observed=2,touched=1,full_coverage=0,legacy_events=0,buy=0,canonical_sells=1,
                duplicates=0,elapsed_ms=(monotonic()-start)*1000),flush=True)

    def test_zero_canonical_existing_owned_cadence_does_not_get_balance(self):
        from trader.compact_core_v4.owned_native_balance_cadence import IsolatedOwnedNativeBalanceCadence
        self.prepare_legacy(0);c=self.c
        calls=[];cadence=IsolatedOwnedNativeBalanceCadence(runtime=c.runtime,read_balance=lambda scope:calls.append(scope),initial_delay=0.)
        driver=IsolatedUSSessionDriver(coordinator=self.coordinator,bridge=self.bridge,recovery=self.make_recovery(blocked=False),
            evaluate=lambda claim:self.fail("no executable holding"),urgent_inputs=lambda symbol:None,term=1,interval=.05,balance_cadence=cadence)
        self.driver=driver;self.addCleanup(lambda:driver.stop(timeout=10));self.addCleanup(self.boundary_release.set)
        self.assertTrue(driver.start())
        self.push("DHR",93);self.push("TMO",101)
        self.until(lambda:cadence.health()["status"]=="BALANCE_NO_ORDINARY_HOLDINGS")
        self.assertEqual([],calls);self.assertEqual(0,c.count(c.g.reservations))
        self.assertEqual("STOPPED",driver.stop(timeout=10).status)
        print("LEGACY_ONLY_BALANCE_BASELINE",dict(canonical=0,legacy=2,physical_gets=0,legacy_orders=0),flush=True)
