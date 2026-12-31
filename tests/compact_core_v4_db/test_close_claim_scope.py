"""Close must not accept a claim/reservation from a different physical scope."""
import unittest
import sqlalchemy as sa
from trader.compact_core_v4.close_review import inspect_close
from trader.compact_core_v4.decision_events import Scope
import test_buy_cash_gate as fixture


class CloseClaimScope(unittest.TestCase):
    setUp = fixture.BuyCashGateTest.setUp
    tearDown = fixture.BuyCashGateTest.tearDown

    def seed(self, market, side, tag, *, claim_overrides=None, reservation_overrides=None, active=False):
        ident = f"{market}-{side}-{tag}"
        claim_key = f"claim-{ident}"
        claim = dict(action_key=claim_key, env="practice", account_id=self.account,
                     market=market, trading_epoch_id=self.scope.epoch,
                     strategy_owner="PB1" if market=="KR" else "US_STANDARD",
                     lifecycle_id="newA", action=side, target_qty=1,
                     action_state="UNCERTAIN" if active else "FILLED",
                     active_attempt_id=ident if active else None)
        common = dict(market=market, account=self.account, symbol="A", attempt_id=ident,
                      action_key=claim_key, writer_term=1, client_key=ident, terminal=not active)
        common.update(reservation_overrides or {})
        claim.update(claim_overrides or {})
        with self.engine.begin() as db:
            db.execute(self.g.actions.insert().values(**claim))
            if side == "SELL":
                db.execute(self.g.reservations.insert().values(**common, requested=1, filled=int(not active)))
            else:
                common.setdefault("epoch", self.scope.epoch)
                db.execute(self.buy.reserved.insert().values(**common, qty=1, price_micros=1,
                    fee_micros=0, reserved_micros=1, currency="KRW" if market=="KR" else "USD",
                    filled_qty=int(not active), filled_cost_micros=int(not active)))
                db.execute(self.buy.cash_refreshes.insert().values(attempt_id=ident,
                    market=common["market"], account=common["account"], snapshot_id=ident,
                    previous_snapshot_id="prior", proof_digest="a"*64))

    def review(self, market):
        scope = Scope(market, self.scope.account, self.scope.trading_date, self.scope.epoch)
        statements = []
        def capture(conn,cursor,stmt,params,ctx,many):
            statements.append(stmt)
        sa.event.listen(self.engine, "before_cursor_execute", capture)
        try:
            result = inspect_close(self.g, scope=scope, expected_holdings=frozenset({"A","B"}),
                                   day_exit_symbols=frozenset(), buy_gate=self.buy)
        finally:
            sa.event.remove(self.engine, "before_cursor_execute", capture)
        self.assertFalse(any(s.lstrip().upper().startswith(("UPDATE","INSERT","DELETE")) for s in statements))
        self.assertEqual(7, sum(s.lstrip().upper().startswith("SELECT") for s in statements))
        return result

    def test_foreign_account_claim_cannot_clear_sell(self):
        self.seed("KR","SELL","foreign",claim_overrides={"account_id":"foreign"})
        result = self.review("KR")
        self.assertEqual("REVIEW_REQUIRED", result.state)
        self.assertIn("RESERVATION_CLAIM_MISSING", result.symbols[0].reasons)

    def test_foreign_market_claim_cannot_clear_buy(self):
        self.seed("US","BUY","foreign",claim_overrides={"market":"KR"})
        result=self.review("US")
        self.assertEqual("REVIEW_REQUIRED", result.state)
        self.assertIn("BUY_RESERVATION_CLAIM_MISSING",result.symbols[0].reasons)

    def test_live_claim_cannot_clear_practice_reservation(self):
        self.seed("KR","BUY","live",claim_overrides={"env":"real"})
        result=self.review("KR")
        self.assertEqual("REVIEW_REQUIRED",result.state)
        self.assertIn("BUY_RESERVATION_CLAIM_MISSING",result.symbols[0].reasons)

    def test_wrong_epoch_buy_claim_cannot_clear(self):
        self.seed("US","BUY","epoch",claim_overrides={"trading_epoch_id":"foreign-epoch"})
        result=self.review("US")
        self.assertEqual("REVIEW_REQUIRED",result.state)
        self.assertIn("BUY_RESERVATION_CLAIM_MISSING",result.symbols[0].reasons)

    def test_foreign_reservation_cannot_hide_active_local_sell_claim(self):
        self.seed("KR","SELL","foreign",active=True,reservation_overrides={"account":"foreign"})
        result=self.review("KR")
        self.assertEqual("REVIEW_REQUIRED",result.state)
        self.assertIn("NATIVE_CLAIM_WITHOUT_RESERVATION",result.symbols[0].reasons)

    def test_different_epoch_buy_reservation_cannot_hide_active_claim(self):
        self.seed("US","BUY","epoch",active=True,reservation_overrides={"epoch":"foreign-epoch"})
        result=self.review("US")
        self.assertEqual("REVIEW_REQUIRED",result.state)
        self.assertIn("NATIVE_CLAIM_WITHOUT_RESERVATION",result.symbols[0].reasons)

    def test_matching_historical_claims_still_clear_and_foreign_scope_ignored(self):
        for market in ("KR","US"):
            self.seed(market,"SELL","historical",claim_overrides={"trading_epoch_id":"old"})
            self.seed(market,"BUY","historical",claim_overrides={"trading_epoch_id":"old"},reservation_overrides={"epoch":"old"})
            self.seed(market,"SELL","unrelated",claim_overrides={"account_id":"foreign"},reservation_overrides={"account":"foreign"})
            self.assertEqual("ISOLATED_REVIEW_CLEAR", self.review(market).state)
