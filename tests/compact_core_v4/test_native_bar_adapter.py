from datetime import date,datetime,timedelta,timezone
from decimal import Decimal
import unittest
from trader.compact_core_v4.decision_events import Scope,ClockSource
from trader.compact_core_v4.native_bar_adapter import adapt_verified_bar
from trader.compact_core_v4.completed_bars import IncrementalBarWindow

class NativeBarAdapter(unittest.TestCase):
    def setUp(self):
        self.kr=Scope("KR","fake",date(2026,12,24),"epoch");self.us=Scope("US","fake",date(2026,12,24),"epoch")
        self.kopen=datetime(2026,12,24,0,0,tzinfo=timezone.utc);self.uopen=datetime(2026,12,24,14,30,tzinfo=timezone.utc)
        self.row=dict(open=100.0,high=101.0,low=99.0,close=100.5,volume=10.0)
    def k(self,**changes):
        row=self.row|dict(timestamp="2026-12-24T09:00:00+09:00")
        args=dict(scope=self.kr,symbol="005930",source="KIS_FHKST03010200",generation="proof",local_sequence=0,observed_at=self.kopen+timedelta(minutes=1),session_open=self.kopen,session_close=self.kopen+timedelta(minutes=390),verified_native_scope=True)
        return adapt_verified_bar(changes.pop("row",row),**(args|changes))
    def u(self,**changes):
        row=self.row|dict(time_et="2026-12-24T09:30:00-05:00",turnover=1001.0)
        args=dict(scope=self.us,symbol="TMO",source="KIS_OVERSEAS_1M",generation="proof",local_sequence=0,observed_at=self.uopen+timedelta(minutes=1),session_open=self.uopen,session_close=self.uopen+timedelta(minutes=210),verified_native_scope=True)
        return adapt_verified_bar(changes.pop("row",row),**(args|changes))
    def test_kr_proof_and_us_turnover_exact(self):
        k=self.k();u=self.u();self.assertEqual(10,k.volume);self.assertIsNone(k.turnover);self.assertEqual(Decimal("1001.0"),u.turnover);self.assertEqual(ClockSource.NATIVE_EXCHANGE,k.event.clock_source)
        self.assertEqual(k.start+timedelta(minutes=1),k.event.source_at)
    def test_unfinished_or_unproven_never_adapted(self):
        self.assertIsNone(self.k(observed_at=self.kopen+timedelta(seconds=59)))
        self.assertIsNone(self.k(verified_native_scope=False));self.assertIsNone(self.u(source="WS"))
        self.assertIsNone(self.k(row=self.row|dict(timestamp="2026-12-24T09:00:00")))
    def test_kr_canonical_source_aliases_must_match_exact_exchange_minute(self):
        row=self.row|dict(timestamp="2026-12-24T09:00:00+09:00",date="2026-12-24",time="090000")
        valid=self.k(row=row)
        self.assertIsNotNone(valid)
        self.assertEqual(valid,self.k())  # canonical timestamp-only cleaned row
        for change in (dict(date="2026-12-23"),dict(time="100000"),
                       dict(date=None),dict(time=None),dict(time="090015"),dict(time="0900")):
            with self.subTest(change=change):
                self.assertIsNone(self.k(row=row|change))
        for key in ("date","time"):
            partial=dict(row);del partial[key]
            self.assertIsNone(self.k(row=partial))
        observed=self.kopen+timedelta(minutes=1,seconds=35)
        late=self.k(row=row,observed_at=observed)
        self.assertEqual(valid.event.source_at,late.event.source_at)
        self.assertEqual(observed,late.event.observed_at)
        self.assertIsNone(self.k(row=row,observed_at=self.kopen+timedelta(seconds=59)))
        self.assertIsNone(self.k(row=row,verified_native_scope=False))

    def test_early_close_not_normal_390_minutes(self):
        row=self.row|dict(time_et="2026-12-24T13:00:00-05:00",turnover=1001)
        self.assertIsNone(self.u(row=row,observed_at=self.uopen+timedelta(minutes=211)))
    def test_no_volume_or_turnover_synthesis(self):
        self.assertIsNone(self.k(row=self.row|dict(timestamp="2026-12-24T09:00:00+09:00",volume=0)))
        self.assertIsNone(self.u(row=self.row|dict(time_et="2026-12-24T09:30:00-05:00",volume=10.5)))
        u=self.u(row=self.row|dict(time_et="2026-12-24T09:30:00-05:00",volume=0))
        self.assertEqual(0,u.volume);self.assertIsNone(u.turnover)
    def test_native_rows_feed_bounded_window_without_reprocessing(self):
        w=IncrementalBarWindow(self.kr,"005930","KIS_FHKST03010200","proof",session_open=self.kopen,recent_limit=15)
        for n in range(390):
            start=self.kopen+timedelta(minutes=n)
            b=self.k(row=self.row|dict(timestamp=start.isoformat()),local_sequence=n,observed_at=start+timedelta(minutes=1))
            self.assertEqual("ADDED",w.add(b))
        snap=w.snapshot();self.assertEqual((390,30,15),(snap.count,len(snap.opening_bars),len(snap.recent_bars)));self.assertTrue(snap.opening_complete)

if __name__ == "__main__":unittest.main()
