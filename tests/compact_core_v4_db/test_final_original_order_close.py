from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
import unittest
import sqlalchemy as sa
from trader.compact_core_v4.close_review import (
    FinalBrokerSnapshot, inspect_final_order_close,
)
from trader.compact_core_v4.close_order_review import FinalOrder, FinalOrderSnapshot
from trader.settlement.schema import applications, evidence
import test_integrated_buy_sell_close as fixture


class FinalOriginalOrderClose(unittest.TestCase):
    setUp=fixture.IntegratedBuySellClose.setUp
    tearDown=fixture.IntegratedBuySellClose.tearDown
    setup_market=fixture.IntegratedBuySellClose.setup_market
    connect_lanes=fixture.IntegratedBuySellClose.connect_lanes
    restart=fixture.IntegratedBuySellClose.restart
    entry=fixture.IntegratedBuySellClose.entry
    receipt=fixture.IntegratedBuySellClose.receipt
    close=fixture.IntegratedBuySellClose.close
    protection=fixture.IntegratedBuySellClose.protection
    final_sell=fixture.IntegratedBuySellClose.final_sell

    def build(self,market):
        self.setup_market(market)
        self.entry();self.protection()
        cutoff=self.at+timedelta(hours=5)
        observed=cutoff+timedelta(seconds=10)
        balance=FinalBrokerSnapshot(self.s,observed,"a"*64,True,True,self.currency,
            Decimal(2000-self.qty*100-1),())
        partial=3 if market=="KR" else 5
        sell_price=108 if market=="KR" else 114
        last_price=94 if market=="KR" else 114
        rows=(FinalOrder(self.symbol,self.exchange,"buy-broker","BUY",self.qty,self.qty,0,0,Decimal(100*self.qty)),
              FinalOrder(self.symbol,self.exchange,"sell-broker","SELL",partial,partial,0,0,Decimal(sell_price*partial)),
              FinalOrder(self.symbol,self.exchange,"final-broker","SELL",self.qty-partial,self.qty-partial,0,0,Decimal(last_price*(self.qty-partial))))
        orders=FinalOrderSnapshot(self.s,observed,"b"*64,True,rows)
        return cutoff,balance,orders

    def check(self,cutoff,balance,orders):
        return inspect_final_order_close(self.g,scope=self.s,expected_holdings=frozenset({self.symbol}),
            day_exit_symbols=frozenset({self.symbol}),buy_gate=self.buy,broker_snapshot=balance,
            original_orders=orders,close_cutoff=cutoff,reviewed_at=cutoff+timedelta(seconds=20))

    def test_kr_complete_original_buy_and_sells_one_prior_aggregate(self):
        args=self.build("KR")
        statements=[]
        def capture(c,cursor,stmt,p,ctx,m):statements.append(stmt.strip().upper())
        sa.event.listen(self.engine,"before_cursor_execute",capture)
        try:self.assertEqual("ISOLATED_FULL_CLOSE_COMPARISON_CLEAR",self.check(*args).state)
        finally:sa.event.remove(self.engine,"before_cursor_execute",capture)
        self.assertEqual(10,sum(s.startswith(("SELECT","WITH")) for s in statements))
        self.assertFalse(any(s.startswith(("UPDATE","INSERT","DELETE")) for s in statements))

    def test_us_complete_and_scope_or_missing_page_fails_closed(self):
        cutoff,balance,orders=self.build("US")
        self.assertEqual("ISOLATED_FULL_CLOSE_COMPARISON_CLEAR",self.check(cutoff,balance,orders).state)
        for bad in (None,replace(orders,complete_original_pages=False),replace(orders,scope=replace(self.s,epoch="bad")),
                    replace(orders,observed_at=cutoff-timedelta(seconds=1)),replace(orders,orders=orders.orders+orders.orders)):
            self.assertIn("FINAL_ORIGINAL_ORDER_SNAPSHOT_UNPROVEN",self.check(cutoff,balance,bad).global_reasons)

    def test_balance_match_cannot_mask_original_or_ledger_difference(self):
        cutoff,balance,orders=self.build("KR")
        first=orders.orders[0]
        bad=replace(orders,orders=(replace(first,notional=first.notional+1),)+orders.orders[1:])
        r=self.check(cutoff,balance,bad)
        self.assertIn("FINAL_NATIVE_PRICED_LEDGER_UNPROVEN",r.symbols[0].reasons)
        bad=replace(orders,orders=orders.orders[1:])
        self.assertIn("FINAL_ORIGINAL_ACK_UNPROVEN",self.check(cutoff,balance,bad).symbols[0].reasons)
        bad=replace(orders,orders=orders.orders+(replace(first,broker_order_no="foreign",symbol="OTHER"),))
        self.assertIn("FINAL_ORIGINAL_ORDER_NOT_LINKED_LOCALLY",{s.symbol:s.reasons for s in self.check(cutoff,balance,bad).symbols}["OTHER"])
        with self.engine.begin() as c:c.execute(evidence.update().where(evidence.c.broker_order_no=="buy-broker").values(side="SELL"))
        self.assertIn("FINAL_NATIVE_PRICED_LEDGER_UNPROVEN",self.check(cutoff,balance,orders).symbols[0].reasons)

    def test_close_reports_orphan_evidence_even_when_all_originals_and_holdings_match(self):
        args=self.build("KR")
        self.assertEqual("ISOLATED_FULL_CLOSE_COMPARISON_CLEAR",self.check(*args).state)
        with self.engine.begin() as c:
            row=dict(c.execute(sa.select(evidence).where(evidence.c.broker_order_no=="buy-broker").limit(1)).mappings().one())
            c.execute(evidence.insert().values(**(row|{"evidence_id":"orphan-evidence","settlement_key":"missing-application"})))
        self.restart()
        report=self.check(*args)
        self.assertEqual("REVIEW_REQUIRED",report.state)
        self.assertIn("FINAL_NATIVE_EVIDENCE_WITHOUT_APPLICATION",report.global_reasons)
        self.assertEqual((),report.symbols)

    def test_close_rejects_conflicting_nonlast_evidence_but_keeps_valid_partial_history(self):
        args=self.build("US")
        self.assertEqual("ISOLATED_FULL_CLOSE_COMPARISON_CLEAR",self.check(*args).state)
        with self.engine.begin() as c:
            prior=c.execute(sa.select(evidence.c.evidence_id,evidence.c.settlement_key)
                .where(evidence.c.broker_order_no=="sell-broker",evidence.c.confirmed_cumulative_qty==1)).one()
            last=c.execute(sa.select(applications.c.last_evidence_id).where(applications.c.settlement_key==prior.settlement_key)).scalar_one()
            self.assertNotEqual(prior.evidence_id,last)
            c.execute(evidence.update().where(evidence.c.evidence_id==prior.evidence_id)
                .values(confirmed_cumulative_qty=6))
        self.restart()
        report=self.check(*args)
        self.assertEqual("REVIEW_REQUIRED",report.state)
        self.assertIn("FINAL_NATIVE_EVIDENCE_APPLICATION_CONFLICT",report.global_reasons)
        self.assertEqual((),report.symbols)
        # Other independent identities with the same key are not credited.
        with self.engine.begin() as c:
            c.execute(evidence.update().where(evidence.c.evidence_id==prior.evidence_id)
                .values(confirmed_cumulative_qty=1,account_scope="foreign"))
        report=self.check(*args)
        self.assertIn("FINAL_NATIVE_EVIDENCE_APPLICATION_CONFLICT",report.global_reasons)

    def test_close_scoped_evidence_cannot_be_linked_to_foreign_application(self):
        args=self.build("KR")
        with self.engine.begin() as c:
            row=dict(c.execute(sa.select(evidence).where(evidence.c.broker_order_no=="buy-broker").limit(1)).mappings().one())
            application=dict(c.execute(sa.select(applications).where(applications.c.settlement_key==row["settlement_key"])).mappings().one())
            c.execute(applications.insert().values(**(application|{"settlement_key":"foreign-application","account_scope":"foreign"})))
            c.execute(evidence.insert().values(**(row|{"evidence_id":"wrong-account-link","settlement_key":"foreign-application"})))
        r=self.check(*args)
        self.assertEqual(("FINAL_NATIVE_EVIDENCE_APPLICATION_CONFLICT",),r.global_reasons)
        self.assertEqual((),r.symbols)

    def test_close_orphan_check_is_scoped_to_original_account_market_day(self):
        args=self.build("KR")
        with self.engine.begin() as c:
            row=dict(c.execute(sa.select(evidence).where(evidence.c.broker_order_no=="buy-broker").limit(1)).mappings().one())
            for i,changes in enumerate(({"account_scope":"foreign"},{"market":"US"},
                    {"broker_trade_date":self.s.trading_date-timedelta(days=1)},{"env":"live"})):
                c.execute(evidence.insert().values(**(row|{"evidence_id":f"foreign-{i}","settlement_key":f"unrelated-{i}"}|changes)))
        self.assertEqual("ISOLATED_FULL_CLOSE_COMPARISON_CLEAR",self.check(*args).state)

    def test_native_terminal_without_authoritative_ack_not_clear(self):
        cutoff,balance,orders=self.build("US")
        with self.engine.begin() as c:c.execute(self.g.attempts.update().where(self.g.attempts.c.attempt_id=="final").values(authoritative=False))
        self.assertIn("FINAL_ORIGINAL_TERMINAL_STATE_UNPROVEN",self.check(cutoff,balance,orders).symbols[0].reasons)

import test_buy_cancel_cash as cancelfixture
from trader.compact_core_v4.close_review import FinalBrokerHolding
from trader.compact_core_v4.custody_refresh import IsolatedCustodyRefresh
from trader.compact_core_v4.decision_events import Scope
from datetime import datetime, timezone


class FinalCancelledOrderClose(unittest.TestCase):
    setUp=cancelfixture.BuyCancelCashTest.setUp
    tearDown=cancelfixture.BuyCancelCashTest.tearDown
    reserve_buy=cancelfixture.BuyCancelCashTest.reserve_buy
    arm=cancelfixture.BuyCancelCashTest.arm
    dispatch=cancelfixture.BuyCancelCashTest.dispatch
    ready=cancelfixture.BuyCancelCashTest.ready
    ack=cancelfixture.BuyCancelCashTest.ack
    setup_order=cancelfixture.BuyCancelCashTest.setup_order
    obs=cancelfixture.BuyCancelCashTest.obs
    receive=cancelfixture.BuyCancelCashTest.receive
    state=cancelfixture.BuyCancelCashTest.state
    proof=cancelfixture.BuyCancelCashTest.proof
    cancelproof=cancelfixture.BuyCancelCashTest.cancelproof
    apply=cancelfixture.BuyCancelCashTest.apply

    def check_cancel(self,market,filled):
        self.setup_order(market)
        if filled:self.inbox.drain(self.receive(self.obs(filled)))
        self.assertEqual("CASH_REFRESHED_CANCELLED_BUY_NO_ORDER_AUTHORITY",self.apply(filled))
        h,c,r=self.state()
        scope=Scope(market,self.scope.account,self.scope.trading_date,self.scope.epoch)
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",IsolatedCustodyRefresh(self.g).refresh(
            scope=scope,symbol="A",writer_term=1,expected_revision=h["revision"],previous_snapshot_id=h["snapshot_id"],
            new_snapshot_id="final",broker_holding=filled,broker_orderable=filled,verified_fresh_custody=True))
        cutoff=datetime.combine(scope.trading_date,datetime.min.time(),tzinfo=timezone.utc)+timedelta(hours=6 if market=="KR" else 18)
        currency="KRW" if market=="KR" else "USD"
        balance=FinalBrokerSnapshot(scope,cutoff,"a"*64,True,True,currency,
            Decimal(100-19*filled-int(filled>0)),(FinalBrokerHolding("A",filled,filled),))
        row=FinalOrder("A","KRX" if market=="KR" else "NASD","original","BUY",3,filled,3-filled,0,Decimal(19*filled),"cancel-original")
        order=FinalOrderSnapshot(scope,cutoff,"b"*64,True,(row,))
        def review(orders):
            return inspect_final_order_close(self.g,scope=scope,expected_holdings=frozenset({"A","B"}),
                day_exit_symbols=frozenset(),buy_gate=self.buy,broker_snapshot=balance,original_orders=orders,
                close_cutoff=cutoff,reviewed_at=cutoff+timedelta(seconds=10))
        self.assertEqual("ISOLATED_FULL_CLOSE_COMPARISON_CLEAR",review(order).state,review(order))
        bad=replace(order,orders=(replace(row,cancel_order_no="wrong"),))
        self.assertIn("FINAL_ORIGINAL_CANCEL_MISMATCH",review(bad).symbols[0].reasons)

    def test_zero_kr_cancel(self):self.check_cancel("KR",0)
    def test_partial_us_cancel(self):self.check_cancel("US",1)
