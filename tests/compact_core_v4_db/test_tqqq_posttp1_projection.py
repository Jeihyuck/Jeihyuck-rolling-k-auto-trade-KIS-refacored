"""Measure exact proof at the fake TQQQ real-runtime TP2 call sites."""
import unittest
from unittest.mock import patch
import sqlalchemy as sa
from trader.compact_core_v4 import tqqq_exit_ledger as ledger
from trader.settlement.schema import applications
import test_tqqq_native_buy_runtime as fixture


class TQQQPostTP1Projection(unittest.TestCase):
    def test_full_buy_after_tp1_two_reads_without_cash_wait(self):
        original=ledger.verified_post_tp1_holding
        successful=[];failures=[];tamper_checked=[]
        def measured(conn,g,**kwargs):
            statements=[]
            def track(c,cu,s,p,ctx,m):statements.append(s.strip().upper())
            sa.event.listen(conn,"before_cursor_execute",track)
            try:out=original(conn,g,**kwargs)
            finally:sa.event.remove(conn,"before_cursor_execute",track)
            self.assertTrue(all(s.startswith("SELECT") for s in statements),statements)
            if out is None:
                failures.append(len(statements))
                return out
            successful.append((len(statements),out))
            # Do not let the projection accept mismatched economics or
            # duplicate receipt identity after a restart/partial evidence.
            if not tamper_checked:
                tamper_checked.append(True)
                with conn.begin_nested() as save:
                    conn.execute(applications.update().where(
                        applications.c.market=="US",applications.c.side=="BUY",
                        applications.c.client_order_key=="TQQQ_INF_V3:tqqq-life:2026-12-24:BUY"
                    ).values(priced_qty=0))
                    self.assertIsNone(original(conn,g,**kwargs))
                    save.rollback()
                rr=g.receipts
                with conn.begin_nested() as save:
                    row=conn.execute(sa.select(rr).where(rr.c.attempt_id=="post-tp-buy")).mappings().one()
                    conn.execute(rr.insert().values(**(dict(row)|dict(digest="f"*64))))
                    self.assertIsNone(original(conn,g,**kwargs))
                    save.rollback()
                self.assertEqual(out,original(conn,g,**kwargs))
            return out
        # The existing native runtime test reproduces TP1, the following
        # day's actual-shaped BUY 10->14, then TP2 14->0. It also checks
        # corrupted cycle proof and independent cash release after ARM.
        case=fixture.TQQQRuntime("test_post_tp1_native_balance_refresh_preserves_buy_cost_and_stage")
        with patch.object(ledger,"verified_post_tp1_holding",side_effect=measured):
            result=case.run()
        self.assertTrue(result.wasSuccessful(),str(result.errors)+str(result.failures))
        self.assertGreaterEqual(len(successful),3)
        counts=[count for count,digest in successful]
        print(f"TQQQ_POST_TP1_PROOF reads={counts}; blocked_reads={failures}")
        self.assertEqual({2},set(counts))
        self.assertTrue(tamper_checked)
