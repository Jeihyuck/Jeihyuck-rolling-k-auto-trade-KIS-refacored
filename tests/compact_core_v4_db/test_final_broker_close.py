"""Same-transaction final brokerage comparison; isolated fixtures only."""
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import unittest
import sqlalchemy as sa
from trader.compact_core_v4.close_review import (
    FinalBrokerHolding, FinalBrokerSnapshot, inspect_final_close, inspect_close,
)
from trader.compact_core_v4.decision_events import Scope
import test_buy_cash_gate as fixture


class FinalBrokerClose(unittest.TestCase):
    setUp = fixture.BuyCashGateTest.setUp
    tearDown = fixture.BuyCashGateTest.tearDown
    reserve_buy = fixture.BuyCashGateTest.reserve_buy

    def build(self, market):
        scope = Scope(market, self.scope.account, self.scope.trading_date, self.scope.epoch)
        cutoff = datetime.combine(scope.trading_date, datetime.min.time(), tzinfo=timezone.utc)
        cutoff += timedelta(hours=6 if market == "KR" else 18)
        currency = "KRW" if market == "KR" else "USD"
        with self.engine.begin() as c:
            c.execute(self.g.custody.update().where(self.g.custody.c.market == market,
                self.g.custody.c.symbol == "A").values(holding=9, orderable=7))
        proof = FinalBrokerSnapshot(scope, cutoff+timedelta(seconds=20), "a"*64, True, True,
                                    currency, Decimal("100"), (FinalBrokerHolding("A",9,7),))
        return scope, cutoff, proof

    def review(self, scope, cutoff, proof, **changes):
        return inspect_final_close(self.g, **(dict(scope=scope, expected_holdings=frozenset({"A","B"}),
            day_exit_symbols=frozenset(), buy_gate=self.buy, broker_snapshot=proof,
            close_cutoff=cutoff, reviewed_at=cutoff+timedelta(seconds=30)) | changes))

    def test_both_markets_flat_omission_allowed_and_no_write(self):
        statements=[]
        def capture(conn, cursor, stmt, parameters, context, executemany):
            statements.append(stmt.strip().upper())
        for market in ("KR","US"):
            scope, cutoff, proof = self.build(market)
            sa.event.listen(self.engine,"before_cursor_execute",capture)
            try:r=self.review(scope, cutoff, proof)
            finally:sa.event.remove(self.engine,"before_cursor_execute",capture)
            self.assertEqual("ISOLATED_BROKER_COMPARISON_CLEAR",r.state)
            self.assertFalse(r.symbols or r.global_reasons)
        self.assertEqual(14, sum(s.startswith("SELECT") for s in statements))
        self.assertFalse(any(s.startswith(("INSERT","DELETE","UPDATE")) for s in statements))

    def test_position_orderable_and_cash_exact_independent_differences(self):
        scope,cutoff,proof=self.build("KR")
        bad=replace(proof,spendable=Decimal("99"),holdings=(FinalBrokerHolding("A",8,8),FinalBrokerHolding("C",1,1)))
        r=self.review(scope,cutoff,bad)
        self.assertEqual("REVIEW_REQUIRED",r.state)
        self.assertIn("FINAL_BROKER_CASH_MISMATCH",r.global_reasons)
        reasons={s.symbol:set(s.reasons) for s in r.symbols}
        self.assertEqual({"FINAL_BROKER_HOLDING_MISMATCH","FINAL_BROKER_ORDERABLE_MISMATCH"},reasons["A"])
        self.assertEqual({"FINAL_BROKER_HOLDING_MISSING_LOCALLY"},reasons["C"])
        self.assertIn("FINAL_BROKER_HOLDING_MISSING",self.review(scope,cutoff,replace(proof,holdings=())).symbols[0].reasons)

    def test_unverified_complete_scope_clock_and_money_fail_closed(self):
        scope,cutoff,proof=self.build("KR")
        cases=(None,replace(proof,scope=replace(scope,account="wrong")),
            replace(proof,scope=replace(scope,epoch="other")),replace(proof,complete_pages=False),
            replace(proof,spendable_before_local_reserves=False),replace(proof,currency="USD"),
            replace(proof,source_digest=""),replace(proof,spendable=Decimal("99.5")),
            replace(proof,spendable=Decimal("NaN")),replace(proof,observed_at=cutoff-timedelta(seconds=1)),
            replace(proof,observed_at=cutoff+timedelta(seconds=31)),replace(proof,observed_at=cutoff.replace(tzinfo=None)),
            replace(proof,holdings=proof.holdings*2),replace(proof,holdings=(FinalBrokerHolding("A",1,2),)),
            replace(proof,holdings=(FinalBrokerHolding("A",True,0),)))
        for case in cases:
            with self.subTest(case=case):
                self.assertIn("FINAL_BROKER_SNAPSHOT_UNPROVEN",self.review(scope,cutoff,case).global_reasons)
        self.assertIn("FINAL_BROKER_SNAPSHOT_UNPROVEN",self.review(scope,cutoff,proof,reviewed_at=cutoff+timedelta(minutes=3)).global_reasons)

    def test_matched_balances_do_not_clear_unresolved_reservation_or_day_exit(self):
        scope,cutoff,proof=self.build("KR")
        self.assertEqual("CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve_buy(symbol="B"))
        r=self.review(scope,cutoff,proof,day_exit_symbols=frozenset({"A"}))
        self.assertEqual("REVIEW_REQUIRED",r.state)
        reasons={s.symbol:s.reasons for s in r.symbols}
        self.assertIn("DAY_EXIT_REMAINDER",reasons["A"])
        self.assertIn("UNRESOLVED_BUY_CASH_RESERVATION",reasons["B"])
        self.assertEqual("REVIEW_REQUIRED",inspect_close(self.g,scope=scope,
            expected_holdings=frozenset({"A","B"}),day_exit_symbols=frozenset(),buy_gate=self.buy).state)

    def test_legacy_review_not_mislabelled_as_broker_comparison(self):
        scope,cutoff,proof=self.build("US")
        self.assertEqual("ISOLATED_REVIEW_CLEAR",inspect_close(self.g,scope=scope,
            expected_holdings=frozenset({"A","B"}),day_exit_symbols=frozenset(),buy_gate=self.buy).state)
        with self.assertRaises(ValueError):self.review(scope,cutoff,proof,buy_gate=None)
