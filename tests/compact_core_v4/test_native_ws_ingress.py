from datetime import date,datetime,timedelta,timezone
from decimal import Decimal
import json
import unittest

from trader.compact_core_v4.decision_events import Scope,DecisionWorkset,Lane
from trader.compact_core_v4.decision_inputs import bind_quote
from trader.compact_core_v4.native_ws_ingress import NativeWSIngress,NativeSubscription
from trader.compact_core_v4.ws_owner import WSOwner,WSPhase,ScopedWSOwner


def ack(tr_id,key,code="0",msg=""):
    return json.dumps({"header":{"tr_id":tr_id,"tr_key":key},"body":{"rt_cd":code,"msg1":msg}})


def kr_trade(symbol="005930",width=46):
    fields=[symbol,"100000","70100","2","100","0.14","70000","69900","70200","69800","70200","70100","25","12345"]
    fields+=["0"]*(width-len(fields)); fields[33]="20261224"
    return "^".join(fields)


def us_trade(symbol="DNASAAPL",legacy=False):
    fields=[symbol,"4","20261223","20261223","101500","20261223","231500","200.0","205.0","198.0","203.5","2","1.0","0.5","203.4","203.6"]+["10"]*9
    if legacy:fields=[symbol[:4],symbol[4:]]+fields[1:]
    return "^".join(fields)


class NativeIngressTest(unittest.TestCase):
    def setUp(self):
        self.gate=ScopedWSOwner()
        self.scope=Scope("US","isolated",date(2026,12,23),"epoch")
        self.owner=WSOwner(self.scope,"fixture","g1",1)
        self.now=datetime(2026,12,23,15,15,1,tzinfo=timezone.utc)
        self.flags=dict(phase=WSPhase.TRADE_AM,subscriber_enabled=True,native_network_allowed=True,verified_owner=True)
        self.assertTrue(self.gate.acquire(self.owner,**self.flags))
        self.ingress=NativeWSIngress(self.gate,self.owner,[NativeSubscription("AAPL","NASDAQ"),NativeSubscription("IBM","NYSE")])
        self.fresh=dict(now=self.now,max_source_age=timedelta(seconds=3),max_observed_age=timedelta(seconds=3),require_two_sided=True)

    def feed(self,frame,owner=None):
        return self.ingress.ingest(owner or self.owner,frame,received_at=self.now)

    def arm(self,key="DNASAAPL"):
        self.assertTrue(self.ingress.record_sent(self.owner,"HDFSCNT0",key))
        self.assertEqual("ACK",self.feed(ack("HDFSCNT0",key)).status)

    def test_request_ack_first_trade_and_exact_protection_binding(self):
        self.assertEqual("ACK_UNPROVEN",self.feed(ack("HDFSCNT0","DNASAAPL")).status)
        self.assertEqual("NO_VERIFIED_TRADE",self.feed("0|HDFSCNT0|1|"+us_trade()).status)
        self.assertTrue(self.ingress.record_sent(self.owner,"HDFSCNT0","DNASAAPL"))
        self.assertEqual("ACK_UNPROVEN",self.feed(ack("HDFSCNT0","DNASAAPL",None)).status)
        self.assertEqual("NO_VERIFIED_TRADE",self.feed("0|HDFSCNT0|1|"+us_trade()).status)
        self.arm()
        q,=self.feed("0|HDFSCNT0|1|"+us_trade()).quotes
        self.assertEqual((Decimal("203.5"),Decimal("203.4"),Decimal("203.6")),(q.last,q.bid,q.ask))
        self.assertIs(q,self.gate.read(self.scope,"AAPL",**self.fresh))
        w=DecisionWorkset(self.scope,frozenset({"AAPL"}),frozenset(),frozenset({"IBM"}))
        bound,=bind_quote(q,w)
        self.assertEqual(Lane.PB1_PROTECTION,bound.lane);self.assertIs(q,bound.quote)

    def test_bundles_and_legacy_layout_preserve_symbol_and_book(self):
        self.arm();self.arm("DNYSIBM")
        for legacy in (False,True):
            rows=self.feed("0|HDFSCNT0|2|"+us_trade(legacy=legacy)+"^"+us_trade("DNYSIBM",legacy)).quotes
            self.assertEqual(["AAPL","IBM"],[q.event.symbol for q in rows])
            self.assertTrue(all(q.has_two_sided_quote for q in rows))
        self.assertEqual("INVALID_FRAME",self.feed("0|HDFSCNT0|2|"+us_trade()).status)

    def test_wrong_exchange_symbol_and_generation(self):
        self.arm()
        self.assertEqual("NO_VERIFIED_TRADE",self.feed("0|HDFSCNT0|1|"+us_trade("DNYSAAPL")).status)
        bad=us_trade(legacy=True).replace("DNAS^AAPL","DNASOTHER^AAPL")
        self.assertEqual("NO_VERIFIED_TRADE",self.feed("0|HDFSCNT0|1|"+bad).status)
        self.assertEqual("GENERATION_FENCED",self.feed("0|HDFSCNT0|1|"+us_trade(),WSOwner(self.scope,"older","old",2)).status)

    def test_appkey_conflict_quarantines_existing_quotes_no_durable_release(self):
        self.arm();self.feed("0|HDFSCNT0|1|"+us_trade())
        self.assertIsNotNone(self.gate.read(self.scope,"AAPL",**self.fresh))
        self.assertEqual("FEED_QUARANTINED",self.feed(ack("(null)","","1","APPKEY ALREADY IN USE")).status)
        self.assertIsNone(self.gate.read(self.scope,"AAPL",**self.fresh))
        self.assertEqual("GENERATION_FENCED",self.feed("0|HDFSCNT0|1|"+us_trade()).status)
        self.assertFalse(self.gate.acquire(self.owner,**self.flags))

    def test_missing_book_not_invented(self):
        self.arm()
        row=us_trade().replace("203.4^203.6","0^0")
        q,=self.feed("0|HDFSCNT0|1|"+row).quotes
        self.assertFalse(q.has_two_sided_quote)
        self.assertIsNone(self.gate.read(self.scope,"AAPL",**self.fresh))

    def test_kr_46_47_bundle_exact_clock_and_reconnect(self):
        scope=Scope("KR","isolated",date(2026,12,24),"epoch")
        now=datetime(2026,12,24,1,0,1,tzinfo=timezone.utc)
        subscriptions=[NativeSubscription("005930"),NativeSubscription("000660")]
        for term in range(1,8):
            owner=WSOwner(scope,"fixture",f"k{term}",term)
            self.assertTrue(self.gate.acquire(owner,**self.flags))
            ingress=NativeWSIngress(self.gate,owner,subscriptions)
            for sub in subscriptions:
                self.assertTrue(ingress.record_sent(owner,"H0STCNT0",sub.symbol))
                self.assertEqual("ACK",ingress.ingest(owner,ack("H0STCNT0",sub.symbol),received_at=now).status)
            for width in (46,47):
                rows=ingress.ingest(owner,"0|H0STCNT0|2|"+kr_trade(width=width)+"^"+kr_trade("000660",width),received_at=now).quotes
                self.assertEqual(["005930","000660"],[q.event.symbol for q in rows])
                self.assertTrue(all(q.event.generation==owner.generation and q.event.source_at==now-timedelta(seconds=1) for q in rows))
            self.assertTrue(self.gate.retire(owner,verified_disconnect=True))
            self.assertIsNone(self.gate.read(scope,"005930",**(self.fresh|dict(now=now))))
            self.assertFalse(ingress.ingest(owner,"0|H0STCNT0|1|"+kr_trade(),received_at=now).quotes)

    def test_29_symbol_eight_generation_replay(self):
        scope=Scope("KR","isolated",date(2026,12,24),"epoch")
        now=datetime(2026,12,24,1,0,1,tzinfo=timezone.utc)
        subs=[NativeSubscription(f"{i:06}") for i in range(1,30)]
        acknowledgements=trades=0
        for term in range(1,9):
            owner=WSOwner(scope,"fixture",f"replay{term}",term)
            self.assertTrue(self.gate.acquire(owner,**self.flags))
            ingress=NativeWSIngress(self.gate,owner,subs)
            selected=subs[:1] if term==1 else subs
            for sub in selected:
                self.assertTrue(ingress.record_sent(owner,"H0STCNT0",sub.symbol))
                if term==1:continue  # interrupted before ACK
                self.assertEqual("ACK",ingress.ingest(owner,ack("H0STCNT0",sub.symbol),received_at=now).status)
                acknowledgements+=1
                q,=ingress.ingest(owner,"0|H0STCNT0|1|"+kr_trade(sub.symbol),received_at=now).quotes
                trades+=1
                self.assertEqual(owner.generation,q.event.generation)
            self.assertTrue(self.gate.retire(owner,verified_disconnect=True))
            for sub in subs:
                self.assertIsNone(self.gate.read(scope,sub.symbol,**(self.fresh|dict(now=now))))
        self.assertEqual((203,203),(acknowledgements,trades))
