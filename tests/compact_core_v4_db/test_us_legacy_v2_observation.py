"""Isolated source lineage and read-only V2 protection on prepared runtime.

DHR/TMO-shaped synthetic carry evidence; no actual prior KIS/production data.
"""
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
import json
from unittest.mock import patch
import unittest
import sqlalchemy as sa

from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.holding_ownership import BrokerHolding,OwnershipWitness,verify_holdings
from trader.compact_core_v4.recovery_sources import OriginalOrder,OriginalBook,OriginalBalance,CustodyRow,order_rows_digest,balance_rows_digest
from trader.compact_core_v4.us_legacy_v2_observation import LegacyV2Order,LegacyV2History,LegacyV2Lifecycle,NAMESPACE
from trader.compact_core_v4.ws_owner import ScopedWSOwner,WSOwner,WSPhase
from trader.us.entry_exit_contract import build_us_entry_exit_contract
from trader.execution_state import SemanticActionIdentity
from tests.compact_core_v4.test_us_hard_stop_protection import original_hard_stop,fixture as hard_fixture
import test_us_prepared_lifecycle as prepared_fixture


class LegacyPreparedObservation(unittest.TestCase):
    def setUp(self):
        self.f=prepared_fixture.PreparedLifecycle();self.f.setUp();self.addCleanup(self.f.tearDown)
        f=self.f;f.prepare(n=1)
        self.scope=f.us;self.now=f.now
        self.held=f.held[0]
        broker=[BrokerHolding(self.scope,self.held,10,10),BrokerHolding(self.scope,"DHR",4,4),
            BrokerHolding(self.scope,"TMO",6,6),BrokerHolding(self.scope,"TQQQ",2,2)]
        witness=[OwnershipWitness(self.scope,self.held,"US_STANDARD","cycle-"+self.held,10),
            OwnershipWitness(self.scope,"TQQQ","TQQQ_INFINITE","dedicated",2),
            OwnershipWitness(self.scope,"TMO","US_STANDARD",None,6)]
        self.broker=tuple(broker);self.witness=tuple(witness)
        self.holdings=verify_holdings(scope=self.scope,broker_rows=self.broker,ledger_rows=self.witness,
            broker_snapshot_complete=True,ledger_scope_verified=True)
        self.rt=f.open(self.holdings,f.expected)
        self.src_day=self.scope.trading_date-timedelta(days=3)
        self.sell_day=self.scope.trading_date-timedelta(days=1)
        self.histories={}
        all_orders=[]
        for symbol,qty,sold,number in (("DHR",8,4,"101"),("TMO",9,3,"102")):
            with patch.dict("os.environ",{"US_SWING_EXIT_MODE":"LEGACY_V2","US_HARD_STOP_PCT":"0.06",
                                           "US_DEFAULT_ENTRY_BOOK":"SWING_BOOK","US_DEFAULT_ENTRY_HORIZON":"SWING_CARRY"}):
                contract=build_us_entry_exit_contract(dict(symbol=symbol,strategy_owner="US_STANDARD"))
            life="original-legacy-lifecycle-"+symbol
            buy=OriginalOrder(symbol,"NYSE",number,"BUY",qty,qty,0,0,Decimal(qty*100))
            sell=OriginalOrder(symbol,"NYSE",str(int(number)+100),"SELL",sold,sold,0,0,Decimal(sold*110))
            orders=(LegacyV2Order(self.scope,self.src_day,buy,"US_STANDARD","ENTRY:US_STANDARD:"+symbol,
                contract["sha256"],"FILLED"),
                LegacyV2Order(self.scope,self.sell_day,sell,"US_STANDARD",life,contract["sha256"],"FILLED"))
            h=LegacyV2History(self.scope,symbol,"NYSE",life,self.src_day,self.now,json.dumps(contract),Decimal(100),
                orders,True,True,LegacyV2Lifecycle("practice",self.scope.account,self.scope.epoch,
                    "US_STANDARD",life,self.src_day,True),"")
            self.histories[symbol]=replace(h,digest=h.evidence_digest())
            all_orders.extend(orders)
        self.books=tuple(self.book(day,tuple(r.order for r in all_orders if r.trade_date==day))
                         for day in (self.src_day,self.sell_day,self.scope.trading_date))
        rows=tuple(CustodyRow(r.symbol,r.quantity,r.orderable) for r in broker)
        self.balance=OriginalBalance("US",f.account,self.scope.epoch,self.scope.trading_date,self.now,
            "kis_authenticated_balance",True,True,True,rows,balance_rows_digest(rows))
        self.feed()

    def feed(self):
        self.gate=ScopedWSOwner();self.owner=WSOwner(self.scope,"fixture","g1",1)
        self.assertTrue(self.gate.acquire(self.owner,phase=WSPhase.TRADE_AM,subscriber_enabled=True,
                      native_network_allowed=True,verified_owner=True))
        self.assertTrue(self.rt._native_quote_fence.bind(self.gate,self.owner))
        for sym,mark in (("DHR",93),("TMO",101),(self.held,93),("TQQQ",93)):
            self.assertTrue(self.gate.acknowledge(self.owner,sym,exchange="NYSE",native_ack_verified=True))
            q=self.gate.publish_native_snapshot(self.owner,sym,dict(market="US",symbol=sym,requested_symbol=sym,
                source_identity="KIS_WS_PARSED_SYMBOL",source="KIS_WEBSOCKET_COLLECTOR",
                exchange="NYSE",collector_generation="g1",received_at=self.f.now.timestamp(),
                last=str(mark),bid=str(mark),ask=str(Decimal(mark)+Decimal(".01"))),local_sequence=1)
            self.assertIsNotNone(q)

    def book(self,day,rows):
        return OriginalBook("US",self.f.account,day,self.now,"kis_authenticated_order_book",True,
            "original-book-"+day.isoformat(),1,True,True,True,True,True,rows,order_rows_digest(rows))

    def observe(self,symbol="DHR",**changes):
        return self.rt.observe_legacy_pb1_hard_stop(**(dict(symbol=symbol,history=self.histories[symbol],
            books=self.books,balance=self.balance,gate=self.gate,owner=self.owner,native_price_field="bid",
            max_quote_age=timedelta(seconds=5))|changes))

    def test_actual_prepared_runtime_legacy_unknown_until_verified_then_observed_without_authority(self):
        # Complete current native physical custody, but original V2 has no
        # portfolio/cycle and must never become executable V4 ownership.
        self.assertEqual(frozenset({self.held}),self.rt._workset.pb1_holdings)
        self.assertEqual((( "DHR","OWNER_OR_LIFECYCLE_UNPROVEN"),("TMO","OWNER_OR_LIFECYCLE_UNPROVEN")),
                         self.holdings.blocked)
        self.assertEqual(frozenset({"DHR","TMO"}),self.holdings.legacy_unbound_symbols)
        self.assertEqual((),self.rt.offer_quote(self.gate.read(self.scope,"DHR",now=self.f.now,
            max_source_age=timedelta(seconds=5),max_observed_age=timedelta(seconds=5),require_two_sided=False)))
        before=self.f.count(self.rt._inbox.events)
        calls=[]
        def sql(*args):calls.append(args[2])
        sa.event.listen(self.f.engine,"before_cursor_execute",sql)
        try:
            d=self.observe();t=self.observe("TMO")
        finally:sa.event.remove(self.f.engine,"before_cursor_execute",sql)
        self.assertEqual([],calls)
        self.assertEqual("HARD_STOP_OBSERVED",d.status)
        self.assertTrue(d.hard_stop_touched);self.assertFalse(t.hard_stop_touched)
        self.assertEqual(bool(original_hard_stop(100.,93.,4,4,.06)),d.hard_stop_touched)
        self.assertEqual(bool(original_hard_stop(100.,101.,6,6,.06)),t.hard_stop_touched)
        self.assertTrue(d.observation_key.startswith(NAMESPACE));self.assertNotEqual(d.observation_key,t.observation_key)
        self.assertFalse(d.full_protection_assessed or d.order_authorized)
        self.assertEqual("LOCAL_RECEIPT_PROXY",d.quote_clock)
        self.assertEqual(before,self.f.count(self.rt._inbox.events))
        self.assertEqual(0,self.f.count(self.f.g.actions))
        # No global risk override: unresolved physical owner still blocks BUY,
        # even after valid read-only hard-stop observations.
        self.assertEqual(("QUEUED",),self.rt.offer_bars(((self.f.item.bar,self.f.item.window),)))
        c=self.rt.claim_next(Lane.ENTRY,term=1).claim
        self.assertEqual("US_POLICY_EVIDENCE_UNPROVEN",self.f.reserve(self.rt,c,self.f.policy|{"holdings":self.holdings}))
        self.assertEqual(0,self.f.count(self.f.buy.reserved))
        # Current native valid holding remains independently executable. No
        # legacy observation can become the claim/order identity.
        q=self.gate.read(self.scope,self.held,now=self.f.now,max_source_age=timedelta(seconds=5),
            max_observed_age=timedelta(seconds=5),require_two_sided=False)
        self.assertEqual(("QUEUED",),self.rt.offer_quote(q))
        claim=self.rt.claim_next(Lane.PB1_PROTECTION,term=1).claim
        _,args=hard_fixture(self.scope,93,symbol=self.held,cycle="cycle-"+self.held)
        args.pop("now");args["holdings"]=self.holdings
        ident=SemanticActionIdentity("practice",self.f.account,"US",self.scope.epoch,"US_STANDARD",
                "cycle-"+self.held,"SELL:HARD_STOP_FULL_EXIT",self.scope.trading_date)
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",self.rt.reserve_hard_stop(claim,**args,
                identity=ident,attempt_id="real-current-stop",client_order_key="current-stop",
                writer_term=1,custody_snapshot_id="held",verified_fresh_custody=True).status)
        self.assertEqual(1,self.f.count(self.f.g.actions))
        # Reopen same DB, reacquire independent exact native input. No old
        # provisional label or order identity is persisted/materialized.
        self.f.restart(self.holdings,self.f.expected);self.rt=self.f.runtime;self.feed()
        repeat=self.observe()
        self.assertEqual(d.observation_key,repeat.observation_key)
        self.assertEqual(1,self.f.count(self.f.g.actions))
        self.assertEqual(0,self.f.count(self.f.buy.reserved))

    def test_missing_only_lineage_distinct_from_ambiguous_current_owner(self):
        variants=(
            (OwnershipWitness(self.scope,"DHR","TQQQ_INFINITE",None,4),),
            (OwnershipWitness(self.scope,"DHR","US_STANDARD",None,4),
             OwnershipWitness(self.scope,"DHR","US_STANDARD",None,4)),
            (OwnershipWitness(self.scope,"DHR","US_STANDARD",None,3),),
            (OwnershipWitness(self.scope,"DHR","US_STANDARD","other-cycle",4,
                mirror_of_cycle="other",mirror_proven=True),),
        )
        for extra in variants:
            proof=verify_holdings(scope=self.scope,broker_rows=self.broker,ledger_rows=self.witness+extra,
                    broker_snapshot_complete=True,ledger_scope_verified=True)
            self.assertNotIn("DHR",proof.legacy_unbound_symbols)
            self.assertIn("TMO",proof.legacy_unbound_symbols)
            self.rt=self.f.open(proof,self.f.expected);self.feed()
            self.assertEqual("UNKNOWN_INPUT",self.observe().status)
            self.assertEqual("HARD_STOP_OBSERVED",self.observe("TMO").status)
            self.assertEqual(frozenset({self.held}),self.rt._workset.pb1_holdings)
        self.assertEqual(0,self.f.count(self.f.g.actions))
        self.assertEqual(0,self.f.count(self.f.buy.reserved))

    def test_bad_proof_stays_unknown_and_other_legacy_observation_available(self):
        h=self.histories["DHR"]
        def signed(x):return replace(x,digest=x.evidence_digest())
        for bad in (replace(h,digest="b"*64),signed(replace(h,complete_scoped_history=False)),
            signed(replace(h,verified_no_stop_revision=False)),
            signed(replace(h,verified_entry_price=Decimal("99.99"))),
            signed(replace(h,original_lifecycle_proof=replace(h.original_lifecycle_proof,is_open=False))),
            signed(replace(h,original_lifecycle_proof=replace(h.original_lifecycle_proof,account="other"))),
            signed(replace(h,original_lifecycle_proof=replace(h.original_lifecycle_proof,portfolio_epoch="fabricated"))),
            signed(replace(h,orders=h.orders+(h.orders[0],))),
            signed(replace(h,orders=(replace(h.orders[0],portfolio_epoch="fabricated"),h.orders[1]))),
            signed(replace(h,orders=(h.orders[0],replace(h.orders[1],lifecycle_ref="wrong")))),
            signed(replace(h,orders=(h.orders[0],replace(h.orders[1],status="PARTIAL")))),
            signed(replace(h,captured_at=self.now-timedelta(seconds=61)))):
            self.assertEqual("UNKNOWN_INPUT",self.observe(history=bad).status)
        for books in (self.books[:-1],(replace(self.books[0],pages=0),*self.books[1:]),
            (replace(self.books[0],complete=False),*self.books[1:]),
            (*self.books[:-1],self.book(self.scope.trading_date,(OriginalOrder("DHR","NYSE","999","SELL",1,0,0,1,Decimal(0)),)))):
            self.assertEqual("UNKNOWN_INPUT",self.observe(books=books).status)
        rows=tuple(replace(r,holding=3,orderable=3) if r.symbol=="DHR" else r for r in self.balance.rows)
        self.assertEqual("UNKNOWN_INPUT",self.observe(balance=replace(self.balance,rows=rows,rows_sha256=balance_rows_digest(rows))).status)
        self.assertEqual("UNKNOWN_INPUT",self.observe(balance=replace(self.balance,all_exchanges=False)).status)
        self.assertEqual("UNKNOWN_INPUT",self.observe(symbol="DHR",history=self.histories["TMO"]).status)
        self.assertEqual("UNKNOWN_INPUT",self.rt.observe_legacy_pb1_hard_stop(symbol="TQQQ",history=h,
            books=self.books,balance=self.balance,gate=self.gate,owner=self.owner,native_price_field="bid",
            max_quote_age=timedelta(seconds=5)).status)
        self.assertEqual("HARD_STOP_OBSERVED",self.observe("TMO").status)
        # A distinct publisher with copied scope, owner, sequence cannot
        # substitute another observation under the existing runtime fence.
        impostor=ScopedWSOwner()
        self.assertTrue(impostor.acquire(self.owner,phase=WSPhase.TRADE_AM,subscriber_enabled=True,
                      native_network_allowed=True,verified_owner=True))
        self.assertTrue(impostor.acknowledge(self.owner,"DHR",exchange="NYSE",native_ack_verified=True))
        self.assertIsNotNone(impostor.publish_native_snapshot(self.owner,"DHR",dict(market="US",symbol="DHR",requested_symbol="DHR",
            source_identity="KIS_WS_PARSED_SYMBOL",source="KIS_WEBSOCKET_COLLECTOR",exchange="NYSE",collector_generation="g1",
            received_at=self.f.now.timestamp(),last="101",bid="101",ask="101.01"),local_sequence=1))
        self.assertEqual("UNKNOWN_INPUT",self.observe(gate=impostor).status)
        self.gate.revoke_subscription(self.owner,"DHR")
        self.assertEqual("UNKNOWN_INPUT",self.observe().status)
        self.assertEqual("HARD_STOP_OBSERVED",self.observe("TMO").status)
        self.f.now+=timedelta(seconds=6)
        self.assertEqual("UNKNOWN_INPUT",self.observe("TMO").status)
        self.assertEqual(0,self.f.count(self.f.g.actions))
        self.assertEqual(0,self.f.count(self.f.buy.reserved))
