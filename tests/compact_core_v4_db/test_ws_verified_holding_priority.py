"""Held-first native subscription admission with actual isolated socket fixtures."""
import json
import os
import unittest
from datetime import date,datetime,timedelta,timezone
from hashlib import sha256
from unittest.mock import patch
import sqlalchemy as sa

from trader.compact_core_v4.decision_events import Scope
from trader.compact_core_v4.durable_ws_owner import IsolatedWSLeaseRegistry
from trader.compact_core_v4.holding_ownership import BrokerHolding,OwnershipWitness,verify_holdings
from trader.compact_core_v4.isolated_ws_supervisor import FixtureNativeSocket,IsolatedNativeSocketSupervisor
from trader.compact_core_v4.native_ws_ingress import NativeSubscription
from trader.compact_core_v4.ws_owner import ScopedWSOwner,WSOwner,WSPhase


def proof(scope,symbols,*,complete=True,mismatch=None):
    owners=tuple(OwnershipWitness(scope,sym,
        ("KR_INFINITE" if sym=="122630" else "PB1") if scope.market=="KR" else
        ("TQQQ_INFINITE" if sym=="TQQQ" else "US_STANDARD"),
        "cycle-"+sym,2 if sym==mismatch else 1) for sym in symbols)
    return verify_holdings(scope=scope,
        broker_rows=tuple(BrokerHolding(scope,sym,1,1) for sym in symbols),
        ledger_rows=owners,broker_snapshot_complete=complete,ledger_scope_verified=True)


def ack(key,code="0"):
    return json.dumps({"header":{"tr_id":key[0],"tr_key":key[1]},"body":{"rt_cd":code}})


def trade(key):
    fields=[key[1],"4","20261223","20261223","101500","20261223","231500",
            "200.0","205.0","198.0","203.5","2","1.0","0.5","203.4","203.6"]+["10"]*9
    return "0|HDFSCNT0|1|"+"^".join(fields)


class VerifiedHoldingPriority(unittest.TestCase):
    def setUp(self):
        url=("postgresql+psycopg2://postgres:postgres@127.0.0.1:5432/cc_v4_isolated"
             if os.getenv("CC_V4_ISOLATED_PG")=="1" else "sqlite:///:memory:")
        self.engine=sa.create_engine(url)
        self.registry=IsolatedWSLeaseRegistry(self.engine)
        self.registry.metadata.drop_all(self.engine);self.registry.metadata.create_all(self.engine)
        self.scope=Scope("US","priority-fixture",date(2026,12,23),"epoch")
        self.gate=ScopedWSOwner()
        self.fingerprint=sha256(b"fixture-priority-credential").hexdigest()
        self.flags=dict(phase=WSPhase.TRADE_AM,subscriber_enabled=True,
                        native_network_allowed=True,verified_owner=True)
        self.now=datetime(2026,12,23,15,15,1,tzinfo=timezone.utc)
        self.fresh=dict(now=self.now,max_source_age=timedelta(seconds=3),
                        max_observed_age=timedelta(seconds=3),require_two_sided=True)

    def tearDown(self):
        self.registry.metadata.drop_all(self.engine);self.engine.dispose()

    def make(self,symbols,cap,term=1,scope=None):
        scope=scope or self.scope
        owner=WSOwner(scope,"fixture","priority-g"+str(term),term)
        subs=[NativeSubscription(s,"NASDAQ" if scope.market=="US" else None) for s in symbols]
        supervisor=IsolatedNativeSocketSupervisor(self.registry,self.gate,owner,
            FixtureNativeSocket(),subs,max_subscriptions=cap,
            credential_fingerprint=self.fingerprint)
        self.assertTrue(supervisor.start(**self.flags))
        return supervisor

    def feed(self,s,frame,t):
        s.transport.incoming.append(frame)
        return s.receive_step(received_at=self.now,now_mono=t)

    def send_ack_trade(self,s,t):
        key=s.send_step(now_mono=t)
        self.assertIsNotNone(key)
        self.assertEqual("ACK",self.feed(s,ack(key),t+.1).status)
        self.assertEqual(1,len(self.feed(s,trade(key),t+.2).quotes))
        return key

    def test_3_10_20_30_held_first_without_duplicate_slot_or_quote_loss(self):
        for term,n in enumerate((3,10,20,30),1):
            with self.subTest(holdings=n):
                candidates=tuple("C"+str(i).zfill(2) for i in range(30))
                holdings=tuple("H"+str(i).zfill(2) for i in range(n))
                # Same authorized roster/capacity without the explicit
                # priority hint: preserve baseline behavior as a control.
                baseline=self.make(candidates+holdings,n+1,term*2-1)
                try:
                    baseline_keys=tuple(self.send_ack_trade(baseline,i) for i in range(n+1))
                    baseline_held=sum(key[1][4:] in holdings for key in baseline_keys)
                    self.assertEqual(max(0,n+1-len(candidates)),baseline_held)
                finally:self.assertTrue(baseline.stop())
                s=self.make(candidates+holdings,n+1,term*2)
                try:
                    # First candidate was admitted and actually ACKed before
                    # holdings refresh. Retain its broker slot and quote.
                    first=self.send_ack_trade(s,0)
                    self.assertEqual(("HDFSCNT0","DNASC00"),first)
                    old=self.gate.read(self.scope,"C00",**self.fresh)
                    self.assertIsNotNone(old)
                    p=proof(self.scope,holdings)
                    result=s.prioritize_holdings(s.owner,p)
                    self.assertEqual("PRIORITY_APPLIED",result.status)
                    self.assertEqual(holdings,result.admitted_holdings)
                    self.assertEqual((),result.capacity_wait)
                    self.assertEqual("PRIORITY_UNCHANGED",s.prioritize_holdings(s.owner,p).status)
                    self.assertEqual(old,self.gate.read(self.scope,"C00",**self.fresh))
                    emitted=tuple(self.send_ack_trade(s,i+1)[1][4:] for i in range(n))
                    self.assertEqual(holdings,emitted)
                    self.assertIsNone(s.send_step(now_mono=n+2))
                    self.assertEqual(n+1,len(s.transport.submitted))
                    self.assertEqual(n+1,len(set(s.transport.submitted)))
                    self.assertEqual(1,s.transport.open_calls)
                    self.assertEqual(len(s.pump.keys),n+1)
                    self.assertEqual(len(s.ingress._wanted),n+30)
                    print(f"V4_WS_HOLDING_PRIORITY holdings={n} baseline_held={baseline_held} "
                          f"prioritized_held={len(emitted)} same_send_budget={n+1} duplicate_sends=0")
                    self.assertTrue(s.transition(WSPhase.TRADE_PM))
                finally:self.assertTrue(s.stop())

    def test_claimed_and_retrying_keys_keep_capacity_and_backoff(self):
        s=self.make(("C00","C01","H00","H01"),2)
        try:
            pending=s.pump.claim_next(now_mono=0)
            self.assertEqual(("HDFSCNT0","DNASC00"),pending)
            result=s.prioritize_holdings(s.owner,proof(self.scope,("H00","H01")))
            self.assertEqual(("H00",),result.admitted_holdings)
            self.assertEqual(("H01",),result.capacity_wait)
            self.assertEqual(pending,s.pump._pending)
            self.assertTrue(s.transport.send_subscription(pending))
            self.assertTrue(s.pump.complete_send(pending,now_mono=0,sent=True))
            self.assertEqual("SUBSCRIPTION_REJECTED",self.feed(s,ack(pending,"1"),.1).status)
            self.assertIn(pending,s.pump.keys)
            self.assertEqual("PRIORITY_UNCHANGED",s.prioritize_holdings(s.owner,proof(self.scope,("H00","H01"))).status)
            self.assertEqual(("HDFSCNT0","DNASH00"),self.send_ack_trade(s,.5))
            self.assertIsNone(s.send_step(now_mono=1.09))
            self.assertEqual(pending,self.send_ack_trade(s,1.1))
            self.assertEqual([pending,("HDFSCNT0","DNASH00"),pending],s.transport.submitted)
            self.assertIsNone(s.send_step(now_mono=2))
        finally:self.assertTrue(s.stop())

    def test_roster_debt_blocked_scope_and_owner_proof_never_create_subscription(self):
        s=self.make(("C00","H00","H01"),2)
        try:
            original=tuple(s.ingress._wanted)
            wrong_scope=Scope("US","other-account",self.scope.trading_date,self.scope.epoch)
            self.assertEqual("HOLDINGS_UNPROVEN",s.prioritize_holdings(s.owner,proof(wrong_scope,("H00",))).status)
            self.assertEqual("HOLDINGS_UNPROVEN",s.prioritize_holdings(s.owner,proof(self.scope,("H00",),complete=False)).status)
            with patch.object(self.registry,"is_current",side_effect=RuntimeError("fixture DB failure")):
                self.assertEqual("OWNER_UNVERIFIED",s.prioritize_holdings(s.owner,proof(self.scope,("H00",))).status)
            p=proof(self.scope,("H00","H01","OUTSIDE"),mismatch="H01")
            result=s.prioritize_holdings(s.owner,p)
            self.assertEqual(("H00",),result.admitted_holdings)
            self.assertEqual(("OUTSIDE",),result.unrostered_holdings)
            self.assertEqual((("H01","BROKER_LEDGER_QUANTITY_MISMATCH"),),result.blocked_holdings)
            self.assertEqual(original,tuple(s.ingress._wanted))
            self.assertNotIn(("HDFSCNT0","DNASOUTSIDE"),s.pump.keys)
            self.assertEqual(("HDFSCNT0","DNASH00"),self.send_ack_trade(s,0))
            self.assertEqual(("HDFSCNT0","DNASC00"),self.send_ack_trade(s,1))
            self.assertIsNone(s.send_step(now_mono=2))
        finally:self.assertTrue(s.stop())

    def test_restart_requires_explicit_current_generation_and_fresh_native_ack(self):
        s=self.make(("C00","H00"),1)
        p=proof(self.scope,("H00",))
        self.assertEqual("PRIORITY_APPLIED",s.prioritize_holdings(s.owner,p).status)
        old_key=self.send_ack_trade(s,0)
        self.assertEqual(("HDFSCNT0","DNASH00"),old_key)
        self.assertTrue(s.stop())
        self.assertEqual("GENERATION_FENCED",s.prioritize_holdings(s.owner,p).status)
        newer=self.make(("C00","H00"),1,2)
        try:
            self.assertEqual("GENERATION_FENCED",newer.prioritize_holdings(s.owner,p).status)
            self.assertIsNone(self.gate.read(self.scope,"H00",**self.fresh))
            self.assertEqual("PRIORITY_APPLIED",newer.prioritize_holdings(newer.owner,p).status)
            self.assertEqual("ACK_UNPROVEN",self.feed(newer,ack(old_key),0).status)
            self.assertIsNone(self.gate.read(self.scope,"H00",**self.fresh))
            self.assertEqual(old_key,self.send_ack_trade(newer,1))
            self.assertEqual([old_key],newer.transport.submitted)
        finally:self.assertTrue(newer.stop())

    def test_KR_dedicated_owner_and_PB1_holding_share_priority_not_order_permission(self):
        scope=Scope("KR","priority-fixture-kr",date(2026,12,23),"epoch")
        s=self.make(("000001","005930","122630"),2,scope=scope)
        try:
            p=proof(scope,("005930","122630"))
            result=s.prioritize_holdings(s.owner,p)
            self.assertEqual(("005930","122630"),result.admitted_holdings)
            self.assertEqual((("H0STCNT0","000001"),),s.pump.excess)
            self.assertEqual(("H0STCNT0","005930"),s.send_step(now_mono=0))
            self.assertEqual(("H0STCNT0","122630"),s.send_step(now_mono=1))
            self.assertEqual(2,len(s.transport.submitted))
        finally:self.assertTrue(s.stop())
