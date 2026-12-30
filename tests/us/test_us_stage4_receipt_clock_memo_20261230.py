"""Exact normalized KIS fill snapshots with changing local receipt clocks."""
from copy import deepcopy
from datetime import datetime,timedelta,timezone
from types import SimpleNamespace
from unittest.mock import patch
import unittest
from trader.us.execution import fills
from trader.us.execution.stage4_fill_memo import VerifiedFillPersistenceMemo,fills_digest

class TestNativeReceiptClockMemo(unittest.TestCase):
    def setUp(self):
        self.now=datetime(2026,12,29,18,45,tzinfo=timezone.utc)
        self.raw=[dict(pdno=s,ovrs_excg_cd="NASD",sll_buy_dvsn_cd="02",
                       odno=str(i),ord_dt="20261229",ord_tmd="233000",
                       ft_ord_qty="8",ft_ccld_qty="8",nccs_qty="0",ft_ccld_unpr3="100.25",
                       status="FILLED") for i,s in enumerate(("GD","APP","ZS","LSCC","PANW"),1)]
        self.reads=0
        def get(**kwargs):
            self.reads+=1
            return deepcopy(self.raw)
        self.provider=SimpleNamespace(_offline=False,_get_client=lambda:SimpleNamespace(get_us_fills_today=get))

    def normalized(self,after=0):
        stamp=self.now+timedelta(seconds=after)
        class Clock(datetime):
            @classmethod
            def now(cls,tz=None):return stamp.astimezone(tz) if tz else stamp.replace(tzinfo=None)
        with patch.object(fills,"datetime",Clock):
            result=fills.get_fills_today(provider=self.provider,trade_date="2026-12-29")
        self.assertEqual("OK",result["status"])
        self.assertEqual(len(self.raw),len(result["fills"]))
        return result["fills"]

    def test_exact_normalized_broker_rows_vary_only_local_fetch_clocks(self):
        first=self.normalized()
        second=self.normalized(30)
        self.assertNotEqual(first,second)
        saved=deepcopy(first)
        self.assertEqual(fills_digest(first),fills_digest(second))
        self.assertEqual(saved,first,"no mutation of persisted evidence")
        self.assertEqual(2,self.reads)
        self.assertEqual(first[0]["broker_order_at"],second[0]["broker_order_at"])
        self.assertIsNone(second[0]["broker_executed_at"])

    def test_all_real_changes_and_contradictory_clock_are_not_memoized(self):
        first=self.normalized()
        later=self.normalized(30)
        self.assertEqual(fills_digest(first),fills_digest(later))
        changes=[
            lambda r:r["raw"].update(ft_ccld_qty="9"),
            lambda r:r["raw"].update(observed_at="native-field-a"),
            lambda r:r.update(cumulative_filled_qty=9),
            lambda r:r.update(price=101),
            lambda r:r.update(order_no="99"),
            lambda r:r["raw"].update(ord_tmd="233001"),
            lambda r:r.update(broker_order_at="2026-12-29T14:30:01+00:00"),
            lambda r:r.update(broker_executed_at=first[0]["observed_at"]),
            lambda r:r.update(execution_received_at=first[0]["observed_at"]),
            lambda r:r["meta"].update(broker_observed_at=first[0]["observed_at"]),
            lambda r:r["meta"].update(source_endpoint="OTHER"),
        ]
        for change in changes:
            v=deepcopy(later);change(v[0])
            self.assertNotEqual(fills_digest(first),fills_digest(v))
        # Raw observed-at must be retained if part of actual native payload.
        a=deepcopy(later); b=deepcopy(later)
        a[0]["raw"]["observed_at"]="original-1";b[0]["raw"]["observed_at"]="original-2"
        self.assertNotEqual(fills_digest(a),fills_digest(b))

    def test_bounded_refresh_and_failed_persist_restart(self):
        time=[0.];memo=VerifiedFillPersistenceMemo(clock=lambda:time[0],refresh_sec=120)
        writes=0
        for i in range(10):
            time[0]=30*i
            data=self.normalized(30*i)
            if memo.should_persist(data):
                writes+=1;memo.mark_persisted_digest(fills_digest(data),status="OK")
        self.assertEqual(10,self.reads)
        self.assertEqual(3,writes)
        memo.mark_persisted_digest(fills_digest(self.normalized(300)),status="ERROR")
        self.assertTrue(memo.should_persist(self.normalized(301)))
        self.assertTrue(VerifiedFillPersistenceMemo().should_persist(self.normalized(302)))
        self.assertTrue(memo.should_persist([]))

if __name__=="__main__":unittest.main()
