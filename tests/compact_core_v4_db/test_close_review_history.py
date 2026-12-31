"""Isolated close: retain all history, transfer only reservation exceptions."""
import unittest
import sqlalchemy as sa
from trader.compact_core_v4.close_review import inspect_close
from trader.compact_core_v4.decision_events import Scope
import test_buy_cash_gate as fixture


class CloseHistoryTransfer(unittest.TestCase):
    setUp = fixture.BuyCashGateTest.setUp
    tearDown = fixture.BuyCashGateTest.tearDown
    count = fixture.BuyCashGateTest.count

    def seed(self, market, begin, end):
        # Fixture rows stand for completed historical records; not a simulated
        # economic settlement or a claim that every terminal order is safe.
        ckey = dict(market=market, account=self.account)
        claims, sells, buys, refreshes = [], [], [], []
        def add(side, tag, *, symbol="A", terminal=True, claim=True,
                active=False, refresh=True, refresh_market=None, refresh_account=None,
                account=self.account):
            ident = f"{market}-{side}-{tag}"
            key = f"claim-{ident}" if claim else f"missing-{ident}"
            if claim:
                claims.append(dict(action_key=key, env="practice", account_id=account,
                    market=market, trading_epoch_id="old-epoch", strategy_owner="PB1",
                    lifecycle_id=ident, action=side, target_qty=1,
                    action_state="FILLED" if terminal else "UNCERTAIN",
                    active_attempt_id=ident if active else None))
            common = dict(ckey, account=account, symbol=symbol, action_key=key,
                          attempt_id=ident, writer_term=1, client_key=ident, terminal=terminal)
            if side == "SELL":
                sells.append(dict(common, requested=1, filled=int(terminal)))
            else:
                buys.append(dict(common, epoch="old-epoch", qty=1, price_micros=1,
                    fee_micros=0, reserved_micros=1, currency="KRW" if market=="KR" else "USD",
                    filled_qty=int(terminal), filled_cost_micros=int(terminal)))
                if refresh:
                    refreshes.append(dict(attempt_id=ident, market=refresh_market or market,
                        account=refresh_account or account, snapshot_id=ident,
                        previous_snapshot_id="prior", proof_digest="a"*64))
        for n in range(begin,end):
            for side in ("BUY","SELL"):
                add(side,str(n))
        if begin==0:
            for side in ("BUY","SELL"):
                add(side,"pending",symbol="B",terminal=False,active=True,refresh=False)
                add(side,"missing",claim=False)
                add(side,"active",active=True)
                add(side,"no-custody",symbol="MISSING")
                add(side,"foreign",symbol="FOREIGN",claim=False,account="foreign")
            add("BUY","no-refresh",refresh=False)
            add("BUY","wrong-market",refresh_market="US" if market=="KR" else "KR")
            add("BUY","wrong-account",refresh_account="foreign")
        with self.engine.begin() as db:
            for table, rows in ((self.g.actions,claims),(self.g.reservations,sells),
                                (self.buy.reserved,buys),(self.buy.cash_refreshes,refreshes)):
                db.execute(table.insert(),rows)
            if begin==0:
                for side in ("BUY","SELL"):
                    aid=f"{market}-{side}-pending"
                    db.execute(self.g.dispatch_journal.insert().values(attempt_id=aid,
                        token_digest="a"*64,action_key=f"claim-{aid}",writer_term=1,
                        snapshot_id="snap",status="POSSIBLE_SEND"))

    def review(self, market):
        scope=Scope(market,self.scope.account,self.scope.trading_date,self.scope.epoch)
        selects=[]
        def capture(conn,cursor,stmt,params,ctx,many):
            selects.append((stmt,params))
        sa.event.listen(self.engine,"before_cursor_execute",capture)
        try:
            report=inspect_close(self.g,scope=scope,expected_holdings=frozenset({"A","B"}),
                                 day_exit_symbols=frozenset(),buy_gate=self.buy)
        finally:
            sa.event.remove(self.engine,"before_cursor_execute",capture)
        self.assertFalse(any(s.lstrip().upper().startswith(("INSERT","UPDATE","DELETE")) for s,p in selects))
        self.assertEqual(7,sum(s.lstrip().upper().startswith("SELECT") for s,p in selects))
        # Replay only the exact two read statements in the isolated snapshot
        # to count result rows, not underlying scanned rows.
        with self.engine.connect() as db:
            counts=[len(db.exec_driver_sql(s,p).fetchall()) for s,p in selects
                    if " AS claim_key" in s and " AS dispatch_status" in s]
        return report, counts

    def test_history_growth_same_reasons_narrow_transfer(self):
        expected={
            "A": {"RESERVATION_CLAIM_MISSING","TERMINAL_RESERVATION_ACTIVE_CLAIM",
                  "BUY_RESERVATION_CLAIM_MISSING","TERMINAL_BUY_ACTIVE_CLAIM",
                  "BUY_TERMINAL_CASH_PROOF_MISSING"},
            "B": {"UNRESOLVED_RESERVATION","DISPATCH_OUTCOME_UNPROVEN",
                  "UNRESOLVED_BUY_CASH_RESERVATION","BUY_DISPATCH_OUTCOME_UNPROVEN"},
            "MISSING": {"RESERVATION_CUSTODY_MISSING","BUY_RESERVATION_CUSTODY_MISSING"},
        }
        for market in ("KR","US"):
            self.seed(market,0,30)
            small,small_rows=self.review(market)
            self.seed(market,30,3900)
            large,large_rows=self.review(market)
            self.assertEqual(small,large)
            self.assertEqual("REVIEW_REQUIRED",large.state)
            self.assertFalse(large.global_reasons)
            self.assertEqual(expected,{s.symbol:set(s.reasons) for s in large.symbols})
            self.assertEqual([4,7],small_rows)
            self.assertEqual([4,7],large_rows)
        self.assertEqual(2*(3900+5),self.count(self.g.reservations))
        self.assertEqual(2*(3900+8),self.count(self.buy.reserved))

if __name__=="__main__":
    unittest.main()
