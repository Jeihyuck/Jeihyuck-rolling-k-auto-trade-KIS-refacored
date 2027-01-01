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

    def test_zero_application_cross_positive_evidence_is_unavailable(self):
        from datetime import datetime,timezone
        from trader.execution_state import SemanticActionIdentity
        from trader.compact_core_v4.settlement_inbox import IsolatedSettlementInbox
        from trader.compact_core_v4.custody_refresh import IsolatedCustodyRefresh
        from trader.compact_core_v4.close_review import FinalBrokerHolding,inspect_final_order_close
        from trader.compact_core_v4.close_order_review import FinalOrder
        from trader.settlement.core import SettlementObservation
        case=original.FinalCancelledOrderClose("test_zero_kr_cancel")
        case.setUp()
        try:
            case.setup_order("KR")
            self.assertEqual("CASH_REFRESHED_CANCELLED_BUY_NO_ORDER_AUTHORITY",case.apply(0))
            h,_,_=case.state()
            scope=case.scope
            refresh=IsolatedCustodyRefresh(case.g)
            self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",refresh.refresh(
                scope=scope,symbol="A",writer_term=1,expected_revision=h["revision"],previous_snapshot_id=h["snapshot_id"],
                new_snapshot_id="final-a",broker_holding=0,broker_orderable=0,verified_fresh_custody=True))
            # Same actual fixture custody/ACK/receipt kernel as the original
            # native tests: positive sibling is not an invented evidence row.
            with case.engine.begin() as db:
                db.execute(case.g.custody.update().where(case.g.custody.c.market=="KR",
                    case.g.custody.c.symbol=="B").values(holding=5,orderable=5))
            ident=SemanticActionIdentity("practice",case.account,"KR",scope.epoch,"PB1","life3","SELL:TP1",scope.trading_date)
            self.assertEqual("RESERVED_NOT_DISPATCH_AUTHORIZED",case.g.reserve_sell(scope=scope,identity=ident,
                symbol="B",attempt_id="sibling-sell",client_order_key="sibling-key",qty=1,writer_term=1,
                custody_snapshot_id="snap",verified_fresh_custody=True).status)
            inbox=IsolatedSettlementInbox(case.g)
            self.assertEqual("ACK_BOUND_NO_DISPATCH",inbox.bind_ack(identity=ident,symbol="B",attempt_id="sibling-sell",
                client_key="sibling-key",broker_order_no="sibling-original",exchange="KRX",
                proof_digest="sibling-ack",authoritative_ack=True))
            obs=SettlementObservation("practice","KR",case.account,scope.epoch,"PB1","life3","sibling-key",
                scope.trading_date,"KRX","sibling-original","SELL",1,1,"KIS_ORDER_CUMULATIVE_ACTUAL",
                "sibling-native","KRW",Decimal(20))
            digest=inbox.receive(identity=ident,symbol="B",attempt_id="sibling-sell",observation=obs,authoritative_fill=True)
            self.assertEqual("APPLIED",inbox.drain(digest));self.assertEqual("APPLIED",inbox.drain(digest))
            with case.engine.connect() as db:
                h=db.execute(sa.select(case.g.custody).where(case.g.custody.c.market=="KR",
                    case.g.custody.c.symbol=="B")).mappings().one()
                positive=dict(db.execute(sa.select(applications)).mappings().one())
            self.assertEqual((1,Decimal(20)),(positive["applied_qty"],positive["applied_notional"]))
            self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",refresh.refresh(
                scope=scope,symbol="B",writer_term=1,expected_revision=h["revision"],previous_snapshot_id=h["snapshot_id"],
                new_snapshot_id="final-b",broker_holding=4,broker_orderable=4,verified_fresh_custody=True))
            cutoff=datetime.combine(scope.trading_date,datetime.min.time(),tzinfo=timezone.utc)+timedelta(hours=6)
            balance=FinalBrokerSnapshot(scope,cutoff,"a"*64,True,True,"KRW",Decimal(100),
                (FinalBrokerHolding("A",0,0),FinalBrokerHolding("B",4,4)))
            order=FinalOrderSnapshot(scope,cutoff,"b"*64,True,(
                FinalOrder("A","KRX","original","BUY",3,0,3,0,Decimal(0),"cancel-original"),
                FinalOrder("B","KRX","sibling-original","SELL",1,1,0,0,Decimal(20))))
            def review():
                return inspect_final_order_close(case.g,scope=scope,expected_holdings=frozenset({"A","B"}),
                    day_exit_symbols=frozenset(),buy_gate=case.buy,broker_snapshot=balance,original_orders=order,
                    close_cutoff=cutoff,reviewed_at=cutoff+timedelta(seconds=10))
            good=review();self.assertEqual("ISOLATED_FULL_CLOSE_COMPARISON_CLEAR",good.state,good)
            self.assertEqual((Decimal(0),Decimal(20)),(good.native_filled_amounts.buy.gross_notional,
                good.native_filled_amounts.sell.gross_notional))
            # Introduce the coherent zero application with either no evidence
            # or a contradictory last pointer into the actual sibling ledger.
            key="adversarial-zero-application"
            for last in (None,positive["last_evidence_id"]):
                with case.engine.begin() as db:
                    db.execute(applications.insert().values(settlement_key=key,env="practice",market="KR",
                        account_scope=case.account,trading_epoch_id=scope.epoch,strategy_owner="PB1",
                        position_cycle_id=case.ident.lifecycle_id,client_order_key="key-a",requested_qty=3,
                        broker_trade_date=scope.trading_date,exchange="KRX",side="BUY",currency="KRW",
                        applied_qty=0,applied_notional=Decimal(0),priced_qty=0,price_status="PRICE_PENDING",
                        settlement_status="QUANTITY_PENDING",last_evidence_id=last))
                try:
                    changed=review()
                    self.assertEqual(good.state,changed.state)
                    self.assertIsNone(changed.native_filled_amounts)
                finally:
                    with case.engine.begin() as db:db.execute(applications.delete().where(applications.c.settlement_key==key))
                self.assertEqual(good,review())
            print("V4_NATIVE_CLOSE_ZERO_APPLICATION_CONTRADICTION",dict(
                actual_zero_cancel=True,positive_sibling_notional="20",cross_pointer_denied=True,
                empty_pointer_denied=True,existing_close_unchanged=True,native_duplicate=0),flush=True)
        finally:case.tearDown()

    def test_actual_kr_raw_gross_nonterminating_price_and_corruption(self):
        import os
        from datetime import datetime,timezone
        from trader.execution_state import SemanticActionIdentity
        from trader.compact_core_v4.settlement_inbox import IsolatedSettlementInbox
        from trader.compact_core_v4.kr_sell_native_amount import NativeKRSellBook,raw_rows_digest,receive_native_kr_sell
        from trader.compact_core_v4.custody_refresh import IsolatedCustodyRefresh
        from trader.compact_core_v4.close_review import FinalBrokerHolding,inspect_final_order_close
        from trader.compact_core_v4.close_order_review import FinalOrder
        prior=os.getenv("CC_V4_KR_REPORT_PRICE_BASELINE")=="1"
        case=original.FinalCancelledOrderClose("test_zero_kr_cancel")
        case.setUp()
        try:
            case.setup_order("KR")
            self.assertEqual("CASH_REFRESHED_CANCELLED_BUY_NO_ORDER_AUTHORITY",case.apply(0))
            h,_,_=case.state();scope=case.scope;refresh=IsolatedCustodyRefresh(case.g)
            self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",refresh.refresh(
                scope=scope,symbol="A",writer_term=1,expected_revision=h["revision"],previous_snapshot_id=h["snapshot_id"],
                new_snapshot_id="zero-final",broker_holding=0,broker_orderable=0,verified_fresh_custody=True))
            # Original fixture physical B plus the actual exact native KR
            # receive adapter. Gross61 / qty3 is a nonterminating decimal;
            # broker avg_prvs20 is accepted by original native display rule.
            # Evidence stores derived 20.33333333, not display20 or gross60.
            symbol="005930";physical=dict(market="KR",account=case.account,symbol=symbol)
            with case.engine.begin() as db:
                db.execute(case.g.custody.update().where(case.g.custody.c.market=="KR",case.g.custody.c.symbol=="B").values(symbol=symbol,holding=5,orderable=5))
                db.execute(case.g.binding.update().where(case.g.binding.c.market=="KR",case.g.binding.c.symbol=="B").values(symbol=symbol))
            ident=SemanticActionIdentity("practice",case.account,"KR",scope.epoch,"PB1","life3","SELL:TP1",scope.trading_date)
            self.assertEqual("RESERVED_NOT_DISPATCH_AUTHORIZED",case.g.reserve_sell(scope=scope,identity=ident,
                symbol=symbol,attempt_id="raw-sell",client_order_key="raw-key",qty=3,writer_term=1,
                custody_snapshot_id="snap",verified_fresh_custody=True).status)
            inbox=IsolatedSettlementInbox(case.g);odno="0000000777"
            self.assertEqual("ACK_BOUND_NO_DISPATCH",inbox.bind_ack(identity=ident,symbol=symbol,attempt_id="raw-sell",
                client_key="raw-key",broker_order_no=odno,exchange="KRX",proof_digest="raw-native-ack",authoritative_ack=True))
            row=dict(pdno=symbol,sll_buy_dvsn_cd="01",ord_qty="3",tot_ccld_qty="3",tot_ccld_amt="61",
                avg_prvs="20",odno=odno,ord_dt=scope.trading_date.strftime("%Y%m%d"),ord_tmd="100000",market="J",cncl_yn="N")
            book=NativeKRSellBook(case.account,scope.epoch,scope.trading_date,"kis_authenticated_order_book",
                True,True,"raw-fixture-book",1,(row,),raw_rows_digest((row,)))
            d=receive_native_kr_sell(inbox,identity=ident,symbol=symbol,attempt_id="raw-sell",client_key="raw-key",
                broker_order_no=odno,requested_qty=3,book=book)
            self.assertEqual("APPLIED",inbox.drain(d));self.assertEqual("APPLIED",inbox.drain(d))
            with case.engine.connect() as db:
                h=db.execute(sa.select(case.g.custody).where(case.g._where(case.g.custody,physical))).mappings().one()
                app=db.execute(sa.select(applications)).mappings().one()
                ev=db.execute(sa.select(evidence).where(evidence.c.evidence_id==app["last_evidence_id"])).mappings().one()
            self.assertEqual((3,Decimal(61),Decimal("20.33333333")),(app["applied_qty"],app["applied_notional"],ev["execution_price"]))
            self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",refresh.refresh(
                scope=scope,symbol=symbol,writer_term=1,expected_revision=h["revision"],previous_snapshot_id=h["snapshot_id"],
                new_snapshot_id="raw-final",broker_holding=2,broker_orderable=2,verified_fresh_custody=True))
            cutoff=datetime.combine(scope.trading_date,datetime.min.time(),tzinfo=timezone.utc)+timedelta(hours=6)
            balance=FinalBrokerSnapshot(scope,cutoff,"a"*64,True,True,"KRW",Decimal(100),
                (FinalBrokerHolding("A",0,0),FinalBrokerHolding(symbol,2,2)))
            orders=FinalOrderSnapshot(scope,cutoff,"b"*64,True,(
                FinalOrder("A","KRX","original","BUY",3,0,3,0,Decimal(0),"cancel-original"),
                FinalOrder(symbol,"KRX",odno,"SELL",3,3,0,0,Decimal(61))))
            def review():
                return inspect_final_order_close(case.g,scope=scope,expected_holdings=frozenset({"A",symbol}),
                    day_exit_symbols=frozenset(),buy_gate=case.buy,broker_snapshot=balance,original_orders=orders,
                    close_cutoff=cutoff,reviewed_at=cutoff+timedelta(seconds=10))
            good=review();self.assertEqual("ISOLATED_FULL_CLOSE_COMPARISON_CLEAR",good.state,good)
            self.assertEqual((3,Decimal(61)),(good.native_filled_amounts.sell.filled_qty,good.native_filled_amounts.sell.gross_notional))
            where=evidence.c.evidence_id==ev["evidence_id"]
            for bad in (Decimal("999999"),ev["execution_price"]+Decimal("0.00000001")):
                with case.engine.begin() as db:db.execute(evidence.update().where(where).values(execution_price=bad))
                try:
                    changed=review()
                    self.assertEqual(good.state,changed.state)
                    if prior:self.assertEqual(good.native_filled_amounts,changed.native_filled_amounts)
                    else:self.assertIsNone(changed.native_filled_amounts)
                finally:
                    with case.engine.begin() as db:db.execute(evidence.update().where(where).values(execution_price=ev["execution_price"]))
                self.assertEqual(good,review())
            print("V4_KR_NATIVE_PRICE_CONSISTENCY",dict(prior_false_certificate=prior,
                raw_gross="61",qty=3,display_price="20",stored_derived_price=str(ev["execution_price"]),
                exact_notional_unchanged=True,absurd_and_one_ulp_corruption_tested=True,report_unavailable=not prior,
                existing_close_unchanged=True,native_duplicate=0),flush=True)
        finally:case.tearDown()
