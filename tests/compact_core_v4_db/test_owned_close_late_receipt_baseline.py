"""Actual late native settlement after isolated STOPPED driver: close gap baseline.

No real transport, operation DB, order or liquidation. These tests use the
existing exact isolated trade runtime, original broker-format fixtures and
manual read-only close review to prove the absence of owned close invocation.
"""
import os,unittest
from dataclasses import replace
from datetime import datetime,timedelta
from decimal import Decimal
from hashlib import sha256
from time import monotonic,sleep
from zoneinfo import ZoneInfo
import sqlalchemy as sa

from trader.compact_core_v4.isolated_us_session_driver import IsolatedUSSessionDriver
from trader.compact_core_v4.recovery_cadence import IsolatedRecoveryCadence
from trader.compact_core_v4.boundary_recovery import IsolatedBoundaryRecovery
from trader.compact_core_v4.recovery_sources import OriginalOrder,OriginalBook,CustodyRow,order_rows_digest
from trader.compact_core_v4.close_review import FinalBrokerSnapshot,FinalBrokerHolding
from trader.compact_core_v4.close_order_review import FinalOrderSnapshot,FinalOrder
from trader.compact_core_v4.us_sell_cash_refresh import USSellCashProof,KRSellCashProof
from trader.execution_state import SemanticActionIdentity
from trader.settlement.schema import applications
from test_us_session_runtime import receipt
from test_balance_poll import witness
import test_owned_us_session_driver as us
import test_owned_kr_session_driver as kr
import test_owned_native_balance_cadence as native


@unittest.skipUnless(os.getenv("CC_V4_ISOLATED_PG")=="1" and os.getenv("CC_V4_CLOSE_BASELINE")=="1",
    "dedicated isolated PG native close baseline only")
class LateNativeCloseBaseline(unittest.TestCase):
    def setUp(self):
        # Existing exact disposable CI loopback schema fixture; never reset
        # a local/shared or external account. Separate synthetic case IDs.
        native.NativeBalanceCadence.setUp(self)
        self.n=int(os.getenv("CC_V4_CLOSE_LOAD","5"))

    def own_us(self,unknown):
        h=us.OwnedDriverTest("test_owned_native_workers_with_blocked_stage4")
        h.setUp();self.addCleanup(h.doCleanups);self.addCleanup(h.tearDown)
        h.prepare(self.n);c=h.c;rt=c.runtime;symbol=h.symbols[0]
        broker="101";attempt="a-close-known";h.seed_old(symbol,attempt,broker,bind=True)
        if unknown:h.seed_old(h.symbols[1],"b-close-unknown","102",bind=False)
        h.refresh()
        rec=h.make_recovery(blocked=False,block_balance=True)
        driver=IsolatedUSSessionDriver(coordinator=h.coordinator,bridge=h.bridge,recovery=rec,
            evaluate=h.evaluate,urgent_inputs=h.urgent_inputs,term=1,interval=.05,protection_workers=2)
        h.driver=driver;h.addCleanup(lambda:driver.stop(timeout=10));h.addCleanup(h.boundary_release.set)
        self.assertTrue(driver.start());healthy=h.symbols[2:] if unknown else h.symbols[1:]
        for s in healthy:h.push(s,100)
        h.until(lambda:all(driver.health()["protection"].get(s,{}).get("count",0)>=1 for s in healthy))
        cutoff=rt._protection_gate.window.market_close
        self.assertEqual((13,0), (cutoff.astimezone(ZoneInfo("America/New_York")).hour,
                                  cutoff.astimezone(ZoneInfo("America/New_York")).minute))
        def set_clock(v):c.now=h.now=v
        set_clock(cutoff-timedelta(seconds=1))
        self.assertEqual("STOPPED",driver.stop(timeout=10).status)
        self.assertFalse(h.s.gate.is_current(h.s.owner));self.assertTrue(rec.stop_requested)
        set_clock(cutoff+timedelta(seconds=2))
        ident=SemanticActionIdentity("practice",c.account,"US",c.us.epoch,"US_STANDARD",
            "cycle-"+symbol,"SELL:HARD_STOP_FULL_EXIT",c.us.trading_date)
        digests=tuple(rt.receipts.receive(identity=ident,symbol=symbol,attempt_id=attempt,
                observation=receipt(ident,attempt,broker,"SELL",10,qty,"93.00"),authoritative_fill=True)
            for qty in (4,10))
        return dict(market="US",rt=rt,h=h,scope=c.us,g=c.g,buy=c.buy,engine=c.engine,account=c.account,
            symbols=h.symbols,sold=symbol,attempt=attempt,client=attempt,broker=broker,exchange="NASD",
            cutoff=cutoff,set_clock=set_clock,clock=lambda:c.now,digests=digests,
            fake=h.fake,price=Decimal("93.00"),spendable=Decimal("1429.75"),currency="USD",
            proof=USSellCashProof,driver=driver,unknown=unknown)

    def own_kr(self,unknown):
        h=kr.OwnedKRDriver("test_owned_kr_native_protection_parallel_buy_and_blocked_recovery")
        h.setUp();self.addCleanup(h.doCleanups);self.addCleanup(h.tearDown)
        h.prepare(self.n);h.wave=0;symbol=h.symbols[0];rt=h.rt
        out=h.evaluate(h.manual_native(symbol,94));self.assertEqual(10,out.qty)
        broker="0000000401";client=h.ack(out.identity,symbol,out.attempt_id,broker)
        if unknown:
            other=h.evaluate(h.manual_native(h.symbols[1],94));self.assertEqual(10,other.qty)
        with h.engine.connect() as db:
            row=db.execute(sa.select(h.g.dispatch_journal).where(h.g.dispatch_journal.c.attempt_id==out.attempt_id)).mappings().one()
            submitted=row["kr_native_intent"]["submitted_at"]
        if isinstance(submitted,str):submitted=datetime.fromisoformat(submitted)
        self.assertIsNotNone(submitted.tzinfo)
        h.wave=1;driver=h.create_driver(h.evaluate,blocked=False)
        self.assertTrue(driver.start())
        healthy=h.symbols[2:] if unknown else h.symbols[1:]
        for s in healthy:h.push(s,100)
        h.until(lambda:all(driver.health()["protection"].get(s,{}).get("count",0)>=1 for s in healthy))
        cutoff=rt._protection.window.market_close
        self.assertEqual((15,30),(cutoff.astimezone(ZoneInfo("Asia/Seoul")).hour,
                                  cutoff.astimezone(ZoneInfo("Asia/Seoul")).minute))
        def set_clock(v):h.t.now=h.w.now=v
        set_clock(cutoff-timedelta(seconds=1))
        self.assertEqual("STOPPED",driver.stop(timeout=10).status)
        self.assertFalse(h.w.s.gate.is_current(h.w.s.owner));self.assertTrue(driver._recovery.stop_requested)
        set_clock(cutoff+timedelta(seconds=2))
        digests=[]
        for qty,amount in ((4,376),(10,940)):
            book=h.native_book(symbol,broker,10,qty,amount,94,submit_time=submitted)
            digests.append(rt.receipts.receive_sell(identity=out.identity,symbol=symbol,
                attempt_id=out.attempt_id,client_key=client,broker_order_no=broker,book=book))
        return dict(market="KR",rt=rt,h=h,scope=h.scope,g=h.g,buy=h.buy,engine=h.engine,account=h.account,
            symbols=h.symbols,sold=symbol,attempt=out.attempt_id,client=client,broker=broker,exchange="KRX",
            cutoff=cutoff,set_clock=set_clock,clock=lambda:h.t.now,digests=tuple(digests),
            fake=h.fake,price=Decimal(94),spendable=Decimal(1036),currency="KRW",
            proof=KRSellCashProof,driver=driver,unknown=unknown)

    def states(self,v):
        g=v["g"]
        with g.engine.connect() as db:
            rows=db.execute(sa.select(g.receipts.c.state).where(g.receipts.c.digest.in_(v["digests"]))).scalars().all()
            apps=db.execute(sa.select(applications.c.applied_qty,applications.c.applied_notional)
                .where(applications.c.client_order_key==v["client"])).all()
        return rows,apps

    def source(self,v):
        scope=v["scope"];now=v["clock"]()
        rows=tuple(CustodyRow(s,0 if s==v["sold"] else 10,0 if s==v["sold"] else 10) for s in v["symbols"])
        account=witness(scope,v["account"],now,rows)
        original=(OriginalOrder(v["sold"],v["exchange"],v["broker"],"SELL",10,10,0,0,v["price"]*10),)
        book=OriginalBook(market=scope.market,account_scope=v["account"],query_date=scope.trading_date,
            observed_at=now,source="kis_authenticated_order_book",authoritative=True,query_id="native-close-original-page",
            pages=1,complete=True,all_symbols=True,all_sides=True,all_statuses=True,all_exchanges=True,
            rows=original,rows_sha256=order_rows_digest(original))
        self.assertTrue(account.verified(market=scope.market,account_scope=v["account"],epoch=scope.epoch,
            trade_date=scope.trading_date,started=now,ended=now))
        self.assertTrue(book.verified(market=scope.market,account_scope=v["account"],query_date=scope.trading_date,
            started=now,ended=now))
        # Fixture direct original account cash, independent of local DB totals.
        # Bind its explicit currency and original complete custody rows.
        digest=sha256((account.rows_sha256+"|"+v["currency"]+"|"+str(v["spendable"])).encode()).hexdigest()
        broker=FinalBrokerSnapshot(scope,now,digest,True,True,v["currency"],v["spendable"],
            tuple(FinalBrokerHolding(r.symbol,r.holding,r.orderable) for r in rows))
        orders=FinalOrderSnapshot(scope,now,book.rows_sha256,True,
            tuple(FinalOrder(r.symbol,r.exchange,r.order_no,r.side,r.requested,r.filled,r.cancelled,r.open_qty,r.notional)
                for r in original))
        return account,book,broker,orders

    def check_close(self,v):
        rt,g,buy,scope=v["rt"],v["g"],v["buy"],v["scope"];fake=v["fake"]
        self.assertEqual("STOPPED",v["driver"].health()["worker_state"])
        expected=frozenset(v["symbols"]);day_exit=frozenset({v["sold"]})
        with g.engine.connect() as db:
            pos=db.execute(sa.select(g.custody.c.symbol,g.custody.c.holding).where(
                g.custody.c.market==scope.market,g.custody.c.account==v["account"],g.custody.c.holding>0)).all()
        self.assertEqual(set((s,10) for s in expected),set(pos))
        self.assertEqual((["PENDING","PENDING"],[]),self.states(v))
        # Actual stopped worker cannot autonomously drain a subsequently
        # arriving fully original native receipt (or start a CLOSE page).
        sleep(.25)
        self.assertEqual((["PENDING","PENDING"],[]),self.states(v))
        account,book,broker,orders=self.source(v)
        review=lambda b=broker,o=orders:rt.review_close(expected_holdings=expected,day_exit_symbols=day_exit,
            broker_snapshot=b,original_orders=o)
        initial=review();self.assertEqual("REVIEW_REQUIRED",initial.state)
        self.assertTrue(any("FILL_RECEIPT_PENDING" in row.reasons for row in initial.symbols))
        dispatch_count=len(fake.requests);self.assertEqual(2 if v["unknown"] else 1,dispatch_count)
        original_queries=[];balance_queries=[]
        def read_balance(**kw):
            balance_queries.append(v["clock"]())
            return self.source(v)[0]
        def read_book(**kw):
            original_queries.append(v["clock"]())
            return self.source(v)[1]
        cadence=IsolatedRecoveryCadence(receipt_runtime=rt.receipts,
            boundary_worker=IsolatedBoundaryRecovery(g,read_balance=read_balance,read_original=read_book,now=v["clock"]),
            owner_generation="manual-close-proof",phase="CLOSE",current_interval=.01,audit_interval=.01,boundary_interval=.01)
        started=monotonic()
        for _ in range(3):
            result=cadence.run_current()
            if self.states(v)[0]==["APPLIED","APPLIED"]:break
            sleep(.02)
        self.assertEqual((["APPLIED","APPLIED"],[(10,v["price"]*10)]),self.states(v))
        self.assertEqual("RAN",cadence.run_audit().status)
        boundary=cadence.run_boundary();self.assertEqual("RAN",boundary.status)
        self.assertEqual(dispatch_count,len(fake.requests))
        # Original balance refresh existing native one-account path after exact
        # receipt drain. Unknown possible send stays independently fenced.
        v["set_clock"](v["cutoff"]+timedelta(seconds=3))
        # Existing ordinary account refresh deliberately captures only
        # positive custody rows. A terminal zero remains uncertain today.
        # Prove that exact gap, then manual S09 zero-custody refresh using
        # the actual same original account source token and old revision.
        c,b=g.custody,g.binding
        with g.engine.connect() as db:
            prior=db.execute(sa.select(c.c.holding,c.c.orderable,c.c.uncertain,c.c.uncertain_reason,
                c.c.revision,c.c.snapshot_id,b.c.owner,b.c.lifecycle).select_from(c.join(b,
                    sa.and_(c.c.market==b.c.market,c.c.account==b.c.account,c.c.symbol==b.c.symbol))).where(
                    c.c.market==scope.market,c.c.account==v["account"],c.c.symbol==v["sold"],b.c.epoch==scope.epoch)).mappings().one()
        self.assertEqual(0,prior["holding"]);self.assertTrue(prior["uncertain"])
        self.assertIn(prior["uncertain_reason"],("FILL_REQUIRES_FRESH_CUSTODY","TERMINAL_REQUIRES_FRESH_CUSTODY"))
        self.assertEqual(("US_STANDARD" if scope.market=="US" else "PB1","cycle-"+v["sold"]),(prior["owner"],prior["lifecycle"]))
        account_reads=[]
        def original_account(read_scope):
            self.assertEqual(scope,read_scope)
            account=self.source(v)[0];account_reads.append(account)
            return account
        refreshed=rt.refresh_pb1_balance_source(read_balance=original_account)
        self.assertEqual("BALANCE_SOURCE_VERIFIED",refreshed.source_status)
        self.assertEqual("BALANCE_OWNER_UNPROVEN",dict(refreshed.outcomes)[v["sold"]])
        self.assertEqual(1,len(account_reads));account=account_reads[0]
        native=next(r for r in account.rows if r.symbol==v["sold"])
        self.assertEqual((0,0),(native.holding,native.orderable))
        with g.engine.connect() as db:
            unchanged=db.execute(sa.select(c.c.uncertain,c.c.revision,c.c.snapshot_id).where(
                c.c.market==scope.market,c.c.account==v["account"],c.c.symbol==v["sold"])).one()
        self.assertEqual((True,prior["revision"],prior["snapshot_id"]),tuple(unchanged))
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",rt._custody_refresh.refresh(scope=scope,
            symbol=v["sold"],writer_term=1,expected_revision=prior["revision"],previous_snapshot_id=prior["snapshot_id"],
            new_snapshot_id="manual-close-exact-zero",broker_holding=0,broker_orderable=0,verified_fresh_custody=True,
            _balance_fence=(v["clock"],account.observed_at,prior["owner"],prior["lifecycle"],
                refreshed.source_token,account.rows_sha256)))
        account,book,broker,orders=self.source(v)
        before_cash=review(broker,orders);self.assertEqual("REVIEW_REQUIRED",before_cash.state)
        self.assertIn("BUY_CASH_SNAPSHOT_UNVERIFIED",before_cash.global_reasons)
        # Capture cash revision BEFORE retrieving new original book/account.
        with g.engine.connect() as db:
            cash=db.execute(sa.select(buy.cash).where(buy.cash.c.market==scope.market,buy.cash.c.account==v["account"])).mappings().one()
        v["set_clock"](v["cutoff"]+timedelta(seconds=4))
        account,book,broker,orders=self.source(v)
        proof=v["proof"](scope,cash["snapshot_id"],"manual-close-cash",cash["revision"],1,orders,broker)
        cash_status=rt.refresh_sell_cash(proof)
        final=review(broker,orders)
        if v["unknown"]:
            self.assertEqual("SELL_CASH_UNRESOLVED_RESERVATION",cash_status)
            self.assertEqual("REVIEW_REQUIRED",final.state)
            self.assertTrue(any("UNRESOLVED_RESERVATION" in row.reasons for row in final.symbols))
            # No ACK: boundary selection must not invent a broker order ID or query.
            self.assertEqual((0,0),(len(balance_queries),len(original_queries)))
        else:
            self.assertEqual("SELL_CASH_REFRESHED_NO_ORDER_AUTHORITY",cash_status)
            self.assertEqual("ISOLATED_FULL_CLOSE_COMPARISON_CLEAR",final.state)
            self.assertEqual("SELL_CASH_ALREADY_APPLIED",rt.refresh_sell_cash(proof))
            self.assertEqual("REVIEW_REQUIRED",review(broker,replace(orders,complete_original_pages=False)).state)
            v["set_clock"](v["cutoff"]-timedelta(seconds=1))
            self.assertEqual("REVIEW_REQUIRED",review(broker,orders).state)
            v["set_clock"](v["cutoff"]+timedelta(seconds=4))
        for d in v["digests"]:
            self.assertEqual("APPLIED",(rt.receipts.drain if scope.market=="US" else rt.receipts.drain_sell)(d))
        self.assertEqual((["APPLIED","APPLIED"],[(10,v["price"]*10)]),self.states(v))
        self.assertEqual(dispatch_count,len(fake.requests));self.assertEqual(dispatch_count,len(set(fake.requests)))
        print("OWNED_CLOSE_BASELINE",dict(market=scope.market,load=self.n,unknown=v["unknown"],cutoff=v["cutoff"].isoformat(),
            actual_stopped=True,late_pending=2,manual_current_applied=2,manual_audit=True,manual_boundary=True,
            terminal_cash_debt=True,ordinary_zero_unproven=True,manual_exact_zero=True,final=final.state,cash_status=cash_status,duplicates=0,
            original_balance_calls=len(balance_queries),original_book_calls=len(original_queries),
            elapsed_ms=(monotonic()-started)*1000),flush=True)

    def test_us_early_close_late_receipt_manual_clear(self):self.check_close(self.own_us(False))
    def test_us_early_close_preserves_unknown(self):self.check_close(self.own_us(True))
    def test_kr_regular_close_late_native_pages_manual_clear(self):self.check_close(self.own_kr(False))
    def test_kr_regular_close_preserves_unknown(self):self.check_close(self.own_kr(True))
