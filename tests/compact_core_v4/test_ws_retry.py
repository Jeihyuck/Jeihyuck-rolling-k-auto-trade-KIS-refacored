from datetime import date,datetime,timedelta,timezone
import unittest
from trader.compact_core_v4.decision_events import Scope
from trader.compact_core_v4.native_ws_ingress import NativeWSIngress,NativeSubscription
from trader.compact_core_v4.ws_owner import ScopedWSOwner,WSOwner,WSPhase
from trader.compact_core_v4.ws_retry import NativeSubscriptionPump
from tests.compact_core_v4.test_native_ws_ingress import ack,us_trade


class SubscriptionRetryTest(unittest.TestCase):
    def setUp(self):
        self.scope=Scope("US","fixture",date(2026,12,23),"epoch")
        self.owner=WSOwner(self.scope,"p","g",1)
        self.now=datetime(2026,12,23,15,0,1,tzinfo=timezone.utc)
        self.gate=ScopedWSOwner()
        self.gate.acquire(self.owner,phase=WSPhase.TRADE_AM,subscriber_enabled=True,native_network_allowed=True,verified_owner=True)
        subs=[NativeSubscription("AAPL","NASDAQ"),NativeSubscription("IBM","NYSE"),NativeSubscription("SPY","AMEX")]
        self.ingress=NativeWSIngress(self.gate,self.owner,subs)
        self.pump=NativeSubscriptionPump(self.ingress,subs,max_subscriptions=2)
        self.keyA=("HDFSCNT0","DNASAAPL");self.keyB=("HDFSCNT0","DNYSIBM")
        self.fresh=dict(now=self.now,max_source_age=timedelta(seconds=3),max_observed_age=timedelta(seconds=3),require_two_sided=True)
    def send(self,key,t):
        self.assertEqual(key,self.pump.claim_next(now_mono=t))
        self.assertIsNone(self.pump.claim_next(now_mono=t))
        self.assertTrue(self.pump.complete_send(key,now_mono=t,sent=True))
    def feed(self,frame,t):
        return self.pump.ingest(self.owner,frame,received_at=self.now,now_mono=t)
    def test_rejected_symbol_backoff_does_not_starve_next(self):
        self.send(self.keyA,0)
        self.assertEqual("SUBSCRIPTION_REJECTED",self.feed(ack(*self.keyA,"1","fixture reject"),0).status)
        self.assertIsNone(self.pump.claim_next(now_mono=.1))
        self.send(self.keyB,.5)
        self.assertEqual("ACK",self.feed(ack(*self.keyB),.5).status)
        self.assertEqual(1,len(self.feed("0|HDFSCNT0|1|"+us_trade("DNYSIBM"),.5).quotes))
        self.assertIsNone(self.pump.claim_next(now_mono=.9))
        self.send(self.keyA,1)
        self.assertEqual("SUBSCRIPTION_REJECTED",self.feed(ack(*self.keyA,"1"),1).status)
        self.assertEqual(1,len(self.feed("0|HDFSCNT0|1|"+us_trade("DNYSIBM"),2).quotes))
        self.assertIsNone(self.pump.claim_next(now_mono=2.99))
        self.send(self.keyA,3)
        self.assertEqual("ACK",self.feed(ack(*self.keyA),3).status)
        self.assertEqual(1,len(self.feed("0|HDFSCNT0|1|"+us_trade(),3).quotes))
        self.assertIsNone(self.pump.claim_next(now_mono=4))
        self.assertEqual((("HDFSCNT0","DAMSSPY"),),self.pump.excess)
    def test_rejection_fences_old_quote_until_new_ack_and_trade(self):
        self.send(self.keyA,0);self.feed(ack(*self.keyA),0)
        self.feed("0|HDFSCNT0|1|"+us_trade(),0)
        self.assertIsNotNone(self.gate.read(self.scope,"AAPL",**self.fresh))
        self.feed(ack(*self.keyA,"1"),.1)
        self.assertIsNone(self.gate.read(self.scope,"AAPL",**self.fresh))
        self.assertEqual("ACK_UNPROVEN",self.feed(ack(*self.keyA),.2).status)
        self.assertFalse(self.feed("0|HDFSCNT0|1|"+us_trade(),.2).quotes)
        self.send(self.keyB,.5);self.feed(ack(*self.keyB),.5)
        self.send(self.keyA,1.1)
        self.feed(ack(*self.keyA),1.1)
        self.assertIsNone(self.gate.read(self.scope,"AAPL",**self.fresh))
        self.assertTrue(self.feed("0|HDFSCNT0|1|"+us_trade(),1.1).quotes)
        self.assertIsNotNone(self.gate.read(self.scope,"AAPL",**self.fresh))
    def test_retry_cap_and_actual_send_failure(self):
        self.assertEqual(self.keyA,self.pump.claim_next(now_mono=0))
        self.assertFalse(self.pump.complete_send(self.keyA,now_mono=0,sent=False))
        self.send(self.keyB,.5);self.feed(ack(*self.keyB),.5)
        now=1
        for delay in (2,4,8,15,15,15):
            self.send(self.keyA,now)
            self.feed(ack(*self.keyA,"1"),now)
            self.assertIsNone(self.pump.claim_next(now_mono=now+delay-.01))
            now+=delay
        self.send(self.keyA,now)
        self.feed(ack(*self.keyA),now)
        self.feed(ack(*self.keyA,"1"),now+.1)
        self.assertIsNone(self.pump.claim_next(now_mono=now+1.09))
        self.send(self.keyA,now+1.1)
    def test_global_contention_stops_all_not_symbol_retry(self):
        self.send(self.keyA,0);self.feed(ack(*self.keyA),0)
        self.feed("0|HDFSCNT0|1|"+us_trade(),0)
        result=self.feed(ack("(null)","","1","APPKEY ALREADY IN USE"),.1)
        self.assertEqual(("FEED_QUARANTINED","APPKEY_CONTENTION"),(result.status,result.fault_reason))
        self.assertIsNone(self.gate.read(self.scope,"AAPL",**self.fresh))
        self.assertIsNone(self.pump.claim_next(now_mono=999))
        with self.assertRaises(ValueError):
            self.pump.claim_next(now_mono=2)

    def test_retired_owner_cannot_claim_or_confirm_new_send(self):
        self.assertEqual(self.keyA,self.pump.claim_next(now_mono=0))
        self.assertTrue(self.gate.retire(self.owner,verified_disconnect=True))
        self.assertFalse(self.pump.complete_send(self.keyA,now_mono=.2,sent=True))
        self.assertIsNone(self.pump.claim_next(now_mono=10))
