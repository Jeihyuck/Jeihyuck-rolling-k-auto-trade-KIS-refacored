from datetime import date,datetime,timedelta,timezone
from decimal import Decimal
from dataclasses import replace
import json
import unittest

from trader.compact_core_v4.decision_events import Scope,DecisionWorkset
from trader.compact_core_v4.decision_inputs import bind_quote
from trader.compact_core_v4.decision_payload import encode,decode
from trader.compact_core_v4.native_ws_ingress import NativeWSIngress,NativeSubscription
from trader.compact_core_v4.ws_owner import WSOwner,ScopedWSOwner,WSPhase
from trader.compact_core_v4.kr_ws_volume import read_existing_kr_trade,native_volume_proof
from trader.kr.volume_proof import build_kr_volume_proof
from tests.compact_core_v4.test_native_ws_ingress import ack,kr_trade


class DailyFixture:
    """Narrow DataFrame-compatible read interface required by exact native proof."""
    columns=("date","volume")
    def __init__(self,rows):self.rows=rows
    def __getitem__(self,key):return self
    def to_dict(self,orient):return list(self.rows)


class KRVolumeTest(unittest.TestCase):
    def setUp(self):
        self.scope=Scope("KR","isolated",date(2026,12,24),"epoch")
        self.owner=WSOwner(self.scope,"fixture","g1",1)
        self.now=datetime(2026,12,24,1,0,1,tzinfo=timezone.utc)
        self.gate=ScopedWSOwner()
        self.flags=dict(phase=WSPhase.TRADE_AM,subscriber_enabled=True,native_network_allowed=True,verified_owner=True)
        self.assertTrue(self.gate.acquire(self.owner,**self.flags))
        self.ingress=NativeWSIngress(self.gate,self.owner,[NativeSubscription("005930")])
        self.ingress.record_sent(self.owner,"H0STCNT0","005930")
        self.ingress.ingest(self.owner,ack("H0STCNT0","005930"),received_at=self.now)
        self.bars=DailyFixture([dict(date=self.scope.trading_date-timedelta(days=i),volume=10000+i) for i in range(1,51)])
        self.args=dict(now=self.now,max_age=timedelta(seconds=5))
    def trade(self,volume="12345",vwap="70000",bid="70100",ask="70200"):
        f=kr_trade().split("^");f[13]=volume;f[6]=vwap;f[10]=ask;f[11]=bid
        return self.ingress.ingest(self.owner,"0|H0STCNT0|1|"+"^".join(f),received_at=self.now).quotes[0]
    def read(self,**kw):
        return read_existing_kr_trade(self.gate,self.scope,"005930",**(self.args|kw))
    def proof(self,**kw):
        return native_volume_proof(self.gate,self.scope,"005930",**self.args,bars=self.bars,entry_style="PULLBACK",**kw)

    def test_exact_native_volume_and_vwap_same_frame_without_book(self):
        q=self.trade(volume="12345678901234567",vwap="70000.125",bid="0",ask="0")
        self.assertIs(q,self.read(require_vwap=True))
        self.assertEqual(Decimal("12345678901234567"),q.native_cumulative_volume)
        self.assertEqual(Decimal("70000.125"),q.native_weighted_average)
        self.assertFalse(q.has_two_sided_quote)

    def test_no_splicing_older_volume_when_new_quote_lacks_it(self):
        self.trade()
        q=self.trade(volume="0",vwap="0")
        self.assertIsNone(q.native_cumulative_volume);self.assertIsNone(q.native_weighted_average)
        self.assertIsNone(self.read())
        self.assertNotEqual("VERIFIED",self.proof()[1]["confirmation_state"])
        # Protection can still read the proven current price.
        self.assertIs(q,self.gate.read(self.scope,"005930",now=self.now,
            max_source_age=timedelta(seconds=5),max_observed_age=timedelta(seconds=5),require_two_sided=True))

    def test_native_original_volume_proof_parity_and_decrease(self):
        q=self.trade()
        snap=dict(source="KIS_WEBSOCKET",source_identity="KIS_WS_PARSED_SYMBOL",symbol="005930",
                  requested_symbol="005930",last=q.last,stck_bsop_date="20261224",stck_cntg_hour="100000",
                  received_at=self.now,acml_vol=Decimal("12345"),wghn_avrg_stck_prc=Decimal("70000"))
        expected=build_kr_volume_proof(bars=self.bars,snapshot=snap,trade_date=self.scope.trading_date,
                observed_at=self.now,code="005930",market="KR",entry_style="PULLBACK")
        self.assertEqual((q,expected),self.proof());self.assertEqual("VERIFIED",expected["confirmation_state"])
        self.assertEqual("cumulative_volume_decreased",self.proof(previous_cumulative=13000)[1]["failure_reason"])

    def test_invalid_volume_and_wrong_clock_never_prove(self):
        for value in ("1.5","-1","nan","inf",""):
            q=self.trade(volume=value)
            self.assertIsNone(q.native_cumulative_volume)
            self.assertIsNone(self.read())
        self.trade()
        self.assertIsNone(self.read(now=self.now+timedelta(seconds=10)))
        self.assertTrue(self.gate.retire(self.owner,verified_disconnect=True))
        self.assertIsNone(self.read())

    def test_native_fields_roundtrip_and_legacy_v1_unchanged(self):
        q=self.trade()
        work=DecisionWorkset(self.scope,frozenset({"005930"}),frozenset(),frozenset())
        item,=bind_quote(q,work)
        payload,digest=encode(item)
        self.assertEqual(2,json.loads(payload)["v"])
        self.assertEqual(item,decode(payload,digest))
        legacy=replace(item,quote=replace(q,native_cumulative_volume=None,native_weighted_average=None))
        self.assertEqual(1,json.loads(encode(legacy)[0])["v"])
        self.assertEqual(legacy,decode(*encode(legacy)))
