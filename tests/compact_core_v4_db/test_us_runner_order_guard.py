"""Runner reservation/arm/send shares one exact account-symbol order guard."""
import unittest
import sqlalchemy as sa
from trader.compact_core_v4.us_runner_stage_ledger import runner_no_other_orders
import test_us_pb1_hold_runtime as fixture


class USRunnerOrderGuard(unittest.TestCase):
    def setUp(self):fixture.USPB1HoldRuntime.setup_case(self,30)
    def tearDown(self):fixture.USPB1HoldRuntime.cleanup_case(self)
    def physical(self,symbol):return dict(market="US",account=self.account,symbol=symbol)
    def probe(self,symbol,exclude=None):
        with self.engine.connect() as db:
            return runner_no_other_orders(db,self.g,self.physical(symbol),exclude_attempt=exclude)
    def test_three_guard_boundaries_for_thirty_holdings_one_read_each(self):
        # Same three guard boundaries (reserve, arm, send), a clean account.
        # Count the scoped guard only, not total runtime or database latency.
        statements=[]
        def capture(c,cursor,stmt,p,ctx,m):statements.append(stmt.strip().upper())
        sa.event.listen(self.engine,"before_cursor_execute",capture)
        try:
            for sym in self.symbols:
                self.assertTrue(self.probe(sym))
                self.assertTrue(self.probe(sym,"current"))
                self.assertTrue(self.probe(sym,"current"))
        finally:sa.event.remove(self.engine,"before_cursor_execute",capture)
        self.assertEqual(90,len(statements))
        self.assertTrue(all(s.startswith("SELECT") for s in statements))

    def test_scope_exclusion_active_and_terminal_orders(self):
        sym,other=self.symbols[:2]
        sql=self.g.reservations
        buy=self.buy.reserved
        with self.engine.begin() as db:
            for attempt,market,account,symbol,terminal in (
                ("current","US",self.account,sym,False),
                ("other","US",self.account,other,False),
                ("foreign","US","foreign",sym,False),
                ("kr","KR",self.account,sym,False),
                ("terminal","US",self.account,sym,True)):
                db.execute(sql.insert().values(attempt_id=attempt,market=market,account=account,symbol=symbol,
                    action_key="x"*64,client_key=attempt,writer_term=1,requested=1,terminal=terminal))
        self.assertFalse(self.probe(sym))
        self.assertTrue(self.probe(sym,"current"))
        self.assertFalse(self.probe(other,"current"))
        with self.engine.begin() as db:
            db.execute(buy.insert().values(attempt_id="buy-current",**self.physical(sym),epoch=self.s.epoch,
                action_key="y"*64,client_key="buy-current",writer_term=1,qty=1,price_micros=1000000,
                fee_micros=0,reserved_micros=1000000,currency="USD",terminal=False))
        # Exclusion must apply only to the current SELL, never a BUY.
        self.assertFalse(self.probe(sym,"current"))
        self.assertFalse(self.probe(sym,"buy-current"))
        with self.engine.begin() as db:
            db.execute(buy.update().where(buy.c.attempt_id=="buy-current").values(terminal=True))
        self.assertTrue(self.probe(sym,"current"))
        self.assertFalse(self.probe(sym))
        # Not having a registered BUY guard must still fail closed.
        from types import SimpleNamespace
        incomplete=SimpleNamespace(reservations=sql,metadata=sa.MetaData(),_where=self.g._where)
        with self.engine.connect() as db:
            self.assertFalse(runner_no_other_orders(db,incomplete,self.physical(sym),exclude_attempt="current"))
