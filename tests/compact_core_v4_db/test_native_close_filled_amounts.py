"""Exact gross filled notional only from an unchanged successful native CLOSE comparison."""
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
from unittest.mock import patch
import unittest
import sqlalchemy as sa
import test_final_original_order_close as original
from trader.compact_core_v4.close_order_review import FinalOrderSnapshot
from trader.compact_core_v4.close_review import FinalBrokerSnapshot,inspect_final_close
from trader.settlement.schema import applications,evidence


class NativeCloseFilledAmounts(unittest.TestCase):
    setUp=original.FinalOriginalOrderClose.setUp
    tearDown=original.FinalOriginalOrderClose.tearDown
    setup_market=original.FinalOriginalOrderClose.setup_market
    connect_lanes=original.FinalOriginalOrderClose.connect_lanes
    restart=original.FinalOriginalOrderClose.restart
    entry=original.FinalOriginalOrderClose.entry
    receipt=original.FinalOriginalOrderClose.receipt
    close=original.FinalOriginalOrderClose.close
    protection=original.FinalOriginalOrderClose.protection
    final_sell=original.FinalOriginalOrderClose.final_sell
    build=original.FinalOriginalOrderClose.build
    check=original.FinalOriginalOrderClose.check

    def assert_amounts(self,report,orders,buy_qty,buy_amount,sell_qty,sell_amount):
        self.assertEqual("ISOLATED_FULL_CLOSE_COMPARISON_CLEAR",report.state)
        a=report.native_filled_amounts;self.assertIsNotNone(a)
        self.assertEqual((self.s.market,self.account,self.s.epoch,self.s.trading_date.isoformat(),
                          self.currency,orders.observed_at,orders.source_digest),
                         (a.market,a.account_scope,a.trading_epoch_id,a.trade_date,a.currency,
                          a.observed_at,a.original_source_digest))
        self.assertEqual((buy_qty,Decimal(buy_amount),sell_qty,Decimal(sell_amount)),
                         (a.buy.filled_qty,a.buy.gross_notional,a.sell.filled_qty,a.sell.gross_notional))
        return a

    def actual_full(self,market,qty,buy_amount,sell_amount):
        args=self.build(market);orders=args[2]
        def data():
            with self.engine.connect() as db:
                return tuple(tuple(x) for x in db.execute(sa.select(applications.c.settlement_key,
                    applications.c.applied_qty,applications.c.applied_notional,
                    applications.c.last_evidence_id,applications.c.updated_at).order_by(applications.c.settlement_key)))
        baseline=data()
        statements=[]
        def track(c,cu,s,p,ctx,m):statements.append(s.strip().upper())
        sa.event.listen(self.engine,"before_cursor_execute",track)
        try:
            first=self.check(*args);a=self.assert_amounts(first,orders,qty,buy_amount,qty,sell_amount)
            self.assertEqual((1,2),(a.buy.filled_orders,a.sell.filled_orders))
            for _ in range(10):self.assertEqual(first,self.check(*args))
        finally:sa.event.remove(self.engine,"before_cursor_execute",track)
        self.assertFalse(any(s.startswith(("INSERT","UPDATE","DELETE","MERGE")) for s in statements))
        # Existing statement count: no extra ledger, per-order or source read.
        self.assertEqual((10 if market=="KR" else 9)*11,sum(x.startswith(("SELECT","WITH")) for x in statements))
        self.assertEqual(baseline,data())
        self.restart();self.assertEqual(first,self.check(*args));self.assertEqual(baseline,data())
        print("V4_NATIVE_CLOSE_FILLED_AMOUNTS",dict(market=market,buy_qty=qty,buy_notional=str(a.buy.gross_notional),
            sell_qty=qty,sell_notional=str(a.sell.gross_notional),buy_orders=1,sell_orders=2,reads=11,
            sql=len(statements),mutations=0,original_receipt_replay_no_duplicate=True),flush=True)

    def test_kr_actual_partial_full_buy_sell_amounts(self):self.actual_full("KR",12,"1200","1170")
    def test_us_actual_partial_full_buy_sell_amounts(self):self.actual_full("US",10,"1000","1140")

    def test_no_original_order_manifest_never_reports_zero(self):
        self.setup_market("US");cutoff=self.at+timedelta(hours=5)
        balance=FinalBrokerSnapshot(self.s,cutoff,"a"*64,True,True,self.currency,Decimal(2000),())
        result=inspect_final_close(self.g,scope=self.s,expected_holdings=frozenset({self.symbol}),day_exit_symbols=frozenset(),
                                 buy_gate=self.buy,broker_snapshot=balance,close_cutoff=cutoff,reviewed_at=cutoff+timedelta(seconds=1))
        self.assertIsNone(result.native_filled_amounts)
        orders=FinalOrderSnapshot(self.s,cutoff,"b"*64,True,())
        a=self.assert_amounts(self.check(cutoff,balance,orders),orders,0,"0",0,"0")
        self.assertEqual((0,0),(a.buy.filled_orders,a.sell.filled_orders))
        for bad in (None,replace(orders,complete_original_pages=False),
                    replace(orders,scope=replace(self.s,account="foreign")),replace(orders,source_digest="unknown"),
                    replace(orders,observed_at=cutoff-timedelta(seconds=1))):
            self.assertIsNone(self.check(cutoff,balance,bad).native_filled_amounts)

    def test_current_proof_conflicts_do_not_return_partial_or_zero_amount(self):
        cutoff,balance,orders=self.build("US")
        good=self.check(cutoff,balance,orders);self.assert_amounts(good,orders,10,"1000",10,"1140")
        # Every malformed original source returns explicit unavailable.
        for bad in (None,replace(orders,complete_original_pages=False),replace(orders,scope=replace(self.s,epoch="foreign")),
                    replace(orders,orders=orders.orders+orders.orders),
                    replace(orders,orders=(replace(orders.orders[0],notional=orders.orders[0].notional+1),)+orders.orders[1:]),
                    replace(orders,orders=orders.orders[:-1])):
            r=self.check(cutoff,balance,bad)
            self.assertEqual("REVIEW_REQUIRED",r.state)
            self.assertIsNone(r.native_filled_amounts)
        with self.engine.connect() as db:
            app=dict(db.execute(sa.select(applications).where(applications.c.side=="SELL")).mappings().first())
            ev=dict(db.execute(sa.select(evidence).where(evidence.c.evidence_id==app["last_evidence_id"])).mappings().one())
        akey=applications.c.settlement_key==app["settlement_key"]
        ekey=evidence.c.evidence_id==ev["evidence_id"]
        def mutate(table,key,original,changes,*,old_close_detects):
            with self.engine.begin() as db:db.execute(table.update().where(key).values(**changes))
            try:
                r=self.check(cutoff,balance,orders)
                self.assertIsNone(r.native_filled_amounts)
                if old_close_detects:self.assertEqual("REVIEW_REQUIRED",r.state)
                else:self.assertEqual(good.state,r.state) # report-only refusal, existing CLOSE unchanged
            finally:
                with self.engine.begin() as db:db.execute(table.update().where(key).values(**{k:original[k] for k in changes}))
            self.assertEqual(good,self.check(cutoff,balance,orders))
        mutate(applications,akey,app,{"applied_notional":app["applied_notional"]+1},old_close_detects=True)
        mutate(applications,akey,app,{"price_status":"PRICE_PENDING"},old_close_detects=True)
        mutate(applications,akey,app,{"settlement_status":"PRICE_PENDING"},old_close_detects=False)
        mutate(evidence,ekey,ev,{"account_scope":"foreign"},old_close_detects=True)
        mutate(evidence,ekey,ev,{"execution_price":ev["execution_price"]+1},old_close_detects=False)
        mutate(evidence,ekey,ev,{"execution_qty":1},old_close_detects=False)
        mutate(evidence,ekey,ev,{"evidence_digest":""},old_close_detects=False)
        # Missing native ledger is not a verified zero; restore exact original.
        with self.engine.begin() as db:db.execute(applications.delete().where(akey))
        try:self.assertIsNone(self.check(cutoff,balance,orders).native_filled_amounts)
        finally:
            with self.engine.begin() as db:db.execute(applications.insert().values(**app))
        self.assertEqual(good,self.check(cutoff,balance,orders))
        # Account cash unresolved: conservative unavailable even if the
        # independent current order book itself could compare exactly.
        cash=self.buy.cash
        where=(cash.c.market==self.s.market)&(cash.c.account==self.account)
        with self.engine.begin() as db:db.execute(cash.update().where(where).values(uncertain=True))
        self.assertIsNone(self.check(cutoff,balance,orders).native_filled_amounts)

class NativeCancelledCloseFilledAmounts(unittest.TestCase):
    def actual_cancel(self,market,filled):
        case=original.FinalCancelledOrderClose("test_zero_kr_cancel" if market=="KR" else "test_partial_us_cancel")
        fn=original.inspect_final_order_close;captured=[]
        def trace(*a,**k):
            result=fn(*a,**k);captured.append(result);return result
        case.setUp()
        try:
            with patch.object(original,"inspect_final_order_close",trace):
                case.check_cancel(market,filled)
            self.assertEqual(3,len(captured))
            for r in captured[:2]:
                self.assertEqual("ISOLATED_FULL_CLOSE_COMPARISON_CLEAR",r.state)
                amounts=r.native_filled_amounts;self.assertIsNotNone(amounts)
                self.assertEqual((filled,Decimal(19*filled),int(filled>0),0,Decimal(0),0),
                    (amounts.buy.filled_qty,amounts.buy.gross_notional,amounts.buy.filled_orders,
                     amounts.sell.filled_qty,amounts.sell.gross_notional,amounts.sell.filled_orders))
            self.assertEqual("REVIEW_REQUIRED",captured[-1].state)
            self.assertIsNone(captured[-1].native_filled_amounts)
        finally:case.tearDown()
    def test_actual_kr_native_zero_cancel(self):self.actual_cancel("KR",0)
    def test_actual_us_native_partial_cancel(self):self.actual_cancel("US",1)
