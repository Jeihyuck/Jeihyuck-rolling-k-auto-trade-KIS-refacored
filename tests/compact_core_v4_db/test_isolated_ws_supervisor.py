from hashlib import sha256
from datetime import date, datetime, timedelta, timezone
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from concurrent.futures import ThreadPoolExecutor
import unittest
from unittest.mock import patch
import sqlalchemy as sa
from trader.compact_core_v4.decision_events import Scope
from trader.compact_core_v4.durable_ws_owner import IsolatedWSLeaseRegistry
from trader.compact_core_v4.isolated_ws_supervisor import FixtureNativeSocket, IsolatedNativeSocketSupervisor
from trader.compact_core_v4.native_ws_ingress import NativeSubscription
from trader.compact_core_v4.ws_owner import ScopedWSOwner, WSOwner, WSPhase


def ack(key,code="0",msg=""):
    return json.dumps({"header":{"tr_id":key[0],"tr_key":key[1]},"body":{"rt_cd":code,"msg1":msg}})


def trade(key):
    fields=[key[1],"4","20261223","20261223","101500","20261223","231500","200.0","205.0","198.0","203.5","2","1.0","0.5","203.4","203.6"]+["10"]*9
    return "0|HDFSCNT0|1|"+"^".join(fields)


class SupervisorTest(unittest.TestCase):
    def setUp(self):
        self.tmp=TemporaryDirectory()
        if os.getenv("CC_V4_ISOLATED_PG")=="1":
            self.engine=sa.create_engine("postgresql+psycopg2://postgres:postgres@127.0.0.1:5432/cc_v4_isolated")
        else:
            self.engine=sa.create_engine(f"sqlite:///{Path(self.tmp.name)/'ws.sqlite'}",connect_args={"timeout":10})
        self.wall=1_800_000_000.0
        self.registry=IsolatedWSLeaseRegistry(self.engine,fixture_clock=lambda:self.wall)
        self.registry.metadata.drop_all(self.engine);self.registry.metadata.create_all(self.engine)
        self.gate=ScopedWSOwner()
        self.scope=Scope("US","isolated",date(2026,12,23),"epoch")
        self.fingerprint=sha256(b'fixture-credential').hexdigest()
        self.owner=WSOwner(self.scope,"fixture","g1",1)
        self.subs=[NativeSubscription("AAPL","NASDAQ"),NativeSubscription("IBM","NYSE")]
        self.flags=dict(phase=WSPhase.TRADE_AM,subscriber_enabled=True,native_network_allowed=True,verified_owner=True)
        self.now=datetime(2026,12,23,15,15,1,tzinfo=timezone.utc)
        self.fresh=dict(now=self.now,max_source_age=timedelta(seconds=3),max_observed_age=timedelta(seconds=3),require_two_sided=True)

    def tearDown(self):
        self.registry.metadata.drop_all(self.engine);self.engine.dispose();self.tmp.cleanup()

    def test_concurrent_same_token_one_physical_open(self):
        a=self.make();b=self.make(gate=ScopedWSOwner())
        with ThreadPoolExecutor(max_workers=2) as pool:
            outcomes=[f.result() for f in (pool.submit(a.start,**self.flags),pool.submit(b.start,**self.flags))]
        self.assertCountEqual([True,False],outcomes)
        self.assertEqual(1,a.transport.open_calls+b.transport.open_calls)
        self.assertTrue((a if outcomes[0] else b).stop())

    def make(self,owner=None,transport=None,gate=None,subs=None,fingerprint=None):
        return IsolatedNativeSocketSupervisor(self.registry,gate or self.gate,owner or self.owner,transport or FixtureNativeSocket(),subs or self.subs,max_subscriptions=29,credential_fingerprint=fingerprint or self.fingerprint,ack_timeout=2)

    def feed(self,s,frame,t):
        s.transport.incoming.append(frame)
        return s.receive_step(received_at=self.now,now_mono=t)

    def test_same_credential_cross_market_account_and_epoch_single_owner(self):
        a=self.make();self.assertTrue(a.start(**self.flags))
        scope=Scope('KR','different-account',date(2026,12,24),'new-epoch')
        other=WSOwner(scope,'other','kr-g1',1)
        b=self.make(owner=other,subs=[NativeSubscription('005930')])
        self.assertFalse(b.start(**self.flags))
        self.assertEqual(0,b.transport.open_calls)
        self.assertFalse(self.registry.retire(self.owner,verified_disconnect=True))
        self.assertFalse(self.registry.retire(self.owner,verified_disconnect=True,credential_fingerprint=sha256(b'wrong').hexdigest()))
        self.assertTrue(self.registry.is_current(self.owner,credential_fingerprint=self.fingerprint))
        # A distinct proof digest has separate credential capacity.
        c=self.make(owner=other,subs=[NativeSubscription('005930')],fingerprint=sha256(b'other-fixture').hexdigest())
        self.assertTrue(c.start(**self.flags));self.assertTrue(c.stop())
        self.assertTrue(a.stop())
        b2=self.make(owner=WSOwner(scope,'other','kr-g2',2),subs=[NativeSubscription('005930')])
        self.assertTrue(b2.start(**self.flags));self.assertTrue(b2.stop())

    def test_cross_scope_concurrency_one_credential_socket(self):
        a=self.make();other=WSOwner(Scope('KR','different',date(2026,12,24),'epoch'),'other','kr',1)
        b=self.make(owner=other,subs=[NativeSubscription('005930')])
        with ThreadPoolExecutor(max_workers=2) as pool:
            results=[f.result() for f in (pool.submit(a.start,**self.flags),pool.submit(b.start,**self.flags))]
        self.assertCountEqual([True,False],results)
        self.assertEqual(1,a.transport.open_calls+b.transport.open_calls)
        self.assertTrue((a if results[0] else b).stop())

    def test_prep_and_duplicate_socket_blocked_am_pm_reuses(self):
        s=self.make()
        self.assertFalse(s.start(**(self.flags|dict(phase=WSPhase.PREP_SCAN))))
        self.assertEqual(0,s.transport.open_calls)
        self.assertTrue(s.start(**self.flags))
        duplicate=self.make(gate=ScopedWSOwner())
        self.assertFalse(duplicate.start(**self.flags))
        self.assertEqual(0,duplicate.transport.open_calls)
        self.assertTrue(s.transition(WSPhase.TRADE_PM))
        self.assertEqual(1,s.transport.open_calls)
        self.assertTrue(s.stop())

    def test_actual_frame_path_timeout_retry_no_unproven_trade(self):
        s=self.make();self.assertTrue(s.start(**self.flags))
        a=s.send_step(now_mono=0);b=s.send_step(now_mono=.5)
        self.assertNotEqual(a,b)
        self.assertEqual("ACK",self.feed(s,ack(b),.6).status)
        h=dict(now=self.now,max_source_age=timedelta(seconds=3),max_observed_age=timedelta(seconds=3))
        self.assertEqual({"AAPL":"ACK_PENDING","IBM":"NO_FRESH_TRADE"},s.health(**h))
        self.assertEqual(1,len(self.feed(s,trade(b),.7).quotes))
        self.assertEqual("FRESH_TWO_SIDED",s.health(**h)["IBM"])
        self.assertEqual("NO_FRESH_TRADE",s.health(**(h|dict(now=self.now+timedelta(seconds=10))))["IBM"])
        self.assertEqual("NO_VERIFIED_TRADE",self.feed(s,trade(a),.8).status)
        self.assertIsNone(s.send_step(now_mono=2))
        self.assertEqual("ACK_UNPROVEN",self.feed(s,ack(a),2.1).status)
        self.assertEqual(a,s.send_step(now_mono=3))
        self.assertEqual("ACK",self.feed(s,ack(a),3.1).status)
        self.assertEqual(1,len(self.feed(s,trade(a),3.2).quotes))
        self.assertIsNotNone(self.gate.read(self.scope,"AAPL",**self.fresh))
        heartbeat=json.dumps({"header":{"tr_id":"PINGPONG"}})
        self.assertEqual("HEARTBEAT",self.feed(s,heartbeat,3.3).status)
        self.assertEqual([heartbeat],s.transport.echoes)
        self.assertTrue(s.stop())
        self.assertIsNone(self.gate.read(self.scope,"AAPL",**self.fresh))

    def test_appkey_and_uncertain_close_fence_sender_and_replacement(self):
        t=FixtureNativeSocket(close_proven=False);s=self.make(transport=t)
        self.assertTrue(s.start(**self.flags))
        a=s.send_step(now_mono=0)
        self.assertEqual("ACK",self.feed(s,ack(a),.1).status)
        self.feed(s,trade(a),.2)
        self.assertEqual("FEED_QUARANTINED",self.feed(s,ack(("(null)",""),"1","APPKEY ALREADY IN USE"),.3).status)
        self.assertIsNone(self.gate.read(self.scope,"AAPL",**self.fresh))
        self.assertTrue(self.registry.is_current(self.owner,credential_fingerprint=self.fingerprint))
        new=self.make(owner=WSOwner(self.scope,"fixture","g2",2))
        self.assertFalse(new.start(**self.flags))
        t.close_proven=True
        self.assertTrue(s.stop())
        self.assertFalse(new.start(**self.flags))
        self.wall+=60
        self.assertTrue(new.start(**self.flags))
        self.assertEqual("GENERATION_FENCED",self.feed(s,trade(a),.5).status)
        self.assertIsNone(self.gate.read(self.scope,"AAPL",**self.fresh))
        self.assertTrue(new.stop())

    def test_29_kr_symbols_and_no_book_not_mislabeled(self):
        scope=Scope("KR","isolated",date(2026,12,24),"epoch")
        self.now=datetime(2026,12,24,1,0,1,tzinfo=timezone.utc)
        owner=WSOwner(scope,"fixture","kr1",1)
        subs=[NativeSubscription(f"{i:06}") for i in range(1,30)]
        s=self.make(owner=owner,subs=subs);self.assertTrue(s.start(**self.flags))
        for i,sub in enumerate(subs):
            k=s.send_step(now_mono=i)
            self.assertEqual("ACK",self.feed(s,ack(k),i+.1).status)
            fields=[sub.symbol,"100000","70100","2","100","0.14","70000","69900","70200","69800","70200","70100","25","12345"]
            fields+=['0']*(46-len(fields));fields[33]="20261224"
            if i==0: fields[10]=fields[11]="0"
            self.assertEqual(1,len(self.feed(s,"0|H0STCNT0|1|"+"^".join(fields),i+.2).quotes))
        health=s.health(now=self.now,max_source_age=timedelta(seconds=3),max_observed_age=timedelta(seconds=3))
        self.assertEqual(28,list(health.values()).count("FRESH_TWO_SIDED"))
        self.assertEqual("NO_EXECUTABLE_BOOK",health[subs[0].symbol])
        self.assertTrue(s.stop())

    def test_appkey_cooldown_persists_cross_scope_and_restarts_60_120_240_300(self):
        # Recreate registry/supervisor, use distinct session scope, keep exact DB deadline.
        for i,delay in enumerate((60,120,240,300,300),1):
            scope=Scope('US',f'acct{i}',date(2026,12,23),'epoch')
            owner=WSOwner(scope,'fixture',f'g{i}',1)
            s=self.make(owner=owner);self.assertTrue(s.start(**self.flags))
            self.assertEqual('FEED_QUARANTINED',self.feed(s,ack(('(null)',''),'1','APPKEY ALREADY IN USE'),0).status)
            self.registry=IsolatedWSLeaseRegistry(self.engine,fixture_clock=lambda:self.wall)
            other=WSOwner(Scope('KR',f'kr{i}',date(2026,12,24),'epoch'),'fixture',f'kr{i}',1)
            denied=self.make(owner=other,subs=[NativeSubscription('005930')])
            self.assertFalse(denied.start(**self.flags));self.wall+=delay-1
            self.assertFalse(denied.start(**self.flags));self.wall+=1
            self.assertTrue(denied.start(**self.flags));self.assertTrue(denied.stop())

    def test_cooldown_write_failure_fences_and_retains_claim(self):
        s=self.make();self.assertTrue(s.start(**self.flags))
        with patch.object(self.registry,'mark_appkey_contention',side_effect=RuntimeError('fixture DB unavailable')):
            self.assertEqual('FEED_QUARANTINED',self.feed(s,ack(('(null)',''),'1','APPKEY ALREADY IN USE'),0).status)
            self.assertTrue(self.registry.is_current(self.owner,credential_fingerprint=self.fingerprint))
            self.assertIsNone(s.send_step(now_mono=1))
            h=s.health(now=self.now,max_source_age=timedelta(seconds=3),max_observed_age=timedelta(seconds=3))
            self.assertEqual({'COOLDOWN_PERSISTENCE_UNPROVEN'},set(h.values()))
        self.assertTrue(s.stop())
        new=self.make(owner=WSOwner(self.scope,'fixture','g2',2))
        self.assertFalse(new.start(**self.flags));self.wall+=60
        self.assertTrue(new.start(**self.flags));self.assertTrue(new.stop())

    def test_8_symbols_one_connection_verified_bid_ask(self):
        subs=[NativeSubscription(x,"NASDAQ") for x in ("AAPL","MSFT","AMD","NVDA","AMZN","TSLA","META","GOOG")]
        s=self.make(subs=subs);self.assertTrue(s.start(**self.flags))
        count=0
        for i in range(8):
            k=s.send_step(now_mono=i)
            self.assertEqual("ACK",self.feed(s,ack(k),i+.1).status)
            q,=self.feed(s,trade(k),i+.2).quotes
            self.assertTrue(q.has_two_sided_quote)
            count+=1
        self.assertEqual((8,8,1),(count,len(s.transport.submitted),s.transport.open_calls))
        self.assertTrue(s.stop())
