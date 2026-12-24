from datetime import date,datetime,timedelta,timezone
from decimal import Decimal
import unittest
from trader.compact_core_v4.decision_events import Scope,ClockSource
from trader.compact_core_v4.shared_quotes import SharedQuoteStore
from trader.compact_core_v4.native_quote_adapter import adapt_native_quote

class NativeQuoteAdapterContract(unittest.TestCase):
    def setUp(self):
        self.kr=Scope("KR","fake",date(2026,12,24),"epoch");self.us=Scope("US","fake",date(2026,12,23),"epoch")
        self.kr_receipt=datetime(2026,12,24,1,0,1,tzinfo=timezone.utc).timestamp()
        self.us_receipt=datetime(2026,12,23,15,0,1,tzinfo=timezone.utc).timestamp()
        self.common=dict(last="100",bid="99",ask="101",source_identity="KIS_WS_PARSED_SYMBOL",stale=False,suspect=False)
        self.krow=dict(self.common,market="KR",symbol="005930",requested_symbol="005930",source="KIS_WEBSOCKET",shared_generation="g1",received_at=self.kr_receipt,stck_bsop_date="20261224",stck_cntg_hour="100000")
        self.urow=dict(self.common,market="US",symbol="TQQQ",requested_symbol="TQQQ",source="KIS_WEBSOCKET_COLLECTOR",collector_generation="g1",received_at=self.us_receipt,exchange="NASDAQ")
    def k(self,**changes):return adapt_native_quote(self.krow|changes,scope=self.kr,symbol="005930",expected_generation="g1",local_sequence=1)
    def u(self,**changes):return adapt_native_quote(self.urow|changes,scope=self.us,symbol="TQQQ",expected_generation="g1",local_sequence=1,expected_exchange="NASDAQ")
    def test_kr_native_exchange_and_receipt_distinct(self):
        q=self.k();self.assertEqual(ClockSource.NATIVE_EXCHANGE,q.event.clock_source);self.assertEqual(timedelta(seconds=1),q.event.observed_at-q.event.source_at);self.assertTrue(q.has_two_sided_quote)
    def test_us_receipt_proxy_not_exchange_clock(self):
        q=self.u();self.assertEqual(ClockSource.LOCAL_RECEIPT_PROXY,q.event.clock_source);self.assertEqual(q.event.observed_at,q.event.source_at)
        store=SharedQuoteStore();store.activate(self.us,"US_WS_COLLECTOR","g1",1);self.assertTrue(store.publish(q));args=dict(now=q.event.observed_at,max_source_age=timedelta(seconds=2),max_observed_age=timedelta(seconds=2),require_two_sided=True)
        self.assertIs(q,store.read(self.us,"US_WS_COLLECTOR","TQQQ",**args));self.assertIsNone(store.read(self.us,"US_WS_COLLECTOR","TQQQ",require_exchange_clock=True,**args))
    def test_missing_book_is_not_synthesized(self):
        q=self.u(bid=None,ask=None);self.assertEqual(Decimal(100),q.last);self.assertFalse(q.has_two_sided_quote)
        self.assertIsNone(self.u(bid="102",ask="101"))
    def test_wrong_symbol_generation_exchange_and_unparsed_rows_rejected(self):
        for changes in ({"symbol":"QQQ"},{"requested_symbol":"QQQ"},{"collector_generation":"old"},{"exchange":"NYSE"},{"source_identity":None},{"stale":True},{"suspect":True}):
            with self.subTest(changes=changes):self.assertIsNone(self.u(**changes))
    def test_kr_missing_wrong_or_future_native_clock_not_inferred(self):
        for changes in ({"stck_cntg_hour":None},{"stck_bsop_date":"20261223"},{"stck_cntg_hour":"100002"},{"shared_generation":"old"}):
            with self.subTest(changes=changes):self.assertIsNone(self.k(**changes))

if __name__ == "__main__":unittest.main()
