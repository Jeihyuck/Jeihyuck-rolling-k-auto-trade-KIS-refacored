"""Dedicated TQQQ original terminal cash source baseline, isolated only."""
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
import os
import unittest
from unittest.mock import patch
import sqlalchemy as sa
import test_tqqq_native_buy_runtime as native
import test_us_session_runtime as us
from trader.execution_state import SemanticActionIdentity
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.compact_core_v4.tqqq_custody_activation import TQQQBalanceWitness,balance_digest
from trader.compact_core_v4.buy_cash_refresh import TerminalBuyCashProof
from trader.compact_core_v4.close_review import FinalBrokerSnapshot,FinalBrokerHolding
from trader.compact_core_v4.recovery_sources import OriginalBook,OriginalOrder,order_rows_digest
from trader.compact_core_v4.us_buy_cash_source import USBuyCashSource,USBuyFeeWitness,us_buy_cash_source_digest

BASELINE=os.getenv("CC_V4_TQQQ_NATIVE_CASH_BASELINE")=="1"


class DedicatedCashBaseline(native.TQQQRuntime):
    def setUp(self):
        if not BASELINE or os.getenv("CC_V4_ISOLATED_PG")!="1":self.skipTest("exact predecessor isolated PG")
        super().setUp()

    def scope_load(self):
        self.load=int(os.getenv("CC_V4_TQQQ_CASH_LOAD","5"))
        self.extra=tuple(f"S{i:02d}" for i in range(max(0,self.load-1)))
        if not self.extra:return
        with self.engine.begin() as db:
            for s in self.extra:
                db.execute(self.g.custody.insert().values(market="US",account=self.account,symbol=s,
                    snapshot_id="snap",holding=10,orderable=10,uncertain=False))
                db.execute(self.g.binding.insert().values(market="US",account=self.account,epoch=self.us.epoch,
                    owner="US_STANDARD",lifecycle="owner-"+s,symbol=s))

    def original(self,held,broker,qty,held_qty,source_type=USBuyCashSource):
        cost=Decimal("211.8" if held else "158.7");spendable=Decimal("788.15" if held else "91.25")
        book_rows=(OriginalOrder("TQQQ","NASD",broker,"BUY",qty,qty,0,0,cost),)
        book=OriginalBook("US",self.account,self.us.trading_date,self.now,"kis_authenticated_order_book",True,
            "tqqq-terminal-original-book",2,True,True,True,True,True,book_rows,order_rows_digest(book_rows))
        holdings=(FinalBrokerHolding("A",10,10),FinalBrokerHolding("TQQQ",held_qty,held_qty))+tuple(
            FinalBrokerHolding(s,10,10) for s in self.extra)
        return source_type(FinalBrokerSnapshot(self.us,self.now,"b"*64,True,True,"USD",spendable,holdings),book,
            USBuyFeeWitness(self.account,self.us.epoch,self.us.trading_date,"NASD",broker,Decimal(".05"),self.now,
                "kis_authenticated_order_fee","f"*64,True))

    def full(self,held):
        from test_owned_tqqq_health import OwnedTQQQHealth
        self.init(held=held,available="1000" if held else "250");self.scope_load()
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(OwnedTQQQHealth.native_claim(self,self,"53")).status)
        arm=self.arm_inputs()
        if not held:arm["identity"]=SemanticActionIdentity("practice",self.account,"US",self.us.epoch,
            "TQQQ_INFINITE",self.newid,"TQQQ_INFINITE_BUY",self.us.trading_date,action_instance=self.us.trading_date.isoformat())
        ident=arm["identity"];p=self.runtime.arm_buy(**arm);self.assertIsNotNone(p)
        fake=FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",self.runtime.dispatch_buy_fake(p,fake,
            verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True))
        cycle="tqqq-life" if held else self.newid;client=f"TQQQ_INF_V3:{cycle}:2026-12-23:BUY"
        broker="000123" if held else "000124";qty=4 if held else 3;held_qty=33 if held else 3
        self.assertEqual("BUY_ACK_BOUND_NO_DISPATCH",us.ack(self.runtime,ident,"TQQQ","tq",client,broker,"BUY"))
        prior=None;digests=[]
        for n,price in ((2,"52.9"),(4,"52.95")) if held else ((1,"52.8"),(3,"52.9")):
            d=self.runtime.receipts.receive(identity=ident,symbol="TQQQ",attempt_id="tq",
                observation=us.receipt(ident,client,broker,"BUY",qty,n,price),authoritative_fill=True)
            self.assertEqual("APPLIED",self.runtime.receipts.drain(d));digests.append(d)
            with self.engine.connect() as db:
                r=db.execute(sa.select(self.buy.reserved).where(self.buy.reserved.c.attempt_id=="tq")).mappings().one()
                self.assertEqual((n,False),(r["filled_qty"],r["terminal"]))
            if n<qty:
                prior=d
                if hasattr(self,"partial_source_check"):self.partial_source_check(ident,client,broker,qty,held_qty,held)
        self.assertIsNotNone(prior)
        cost=Decimal("211.8" if held else "158.7");spendable=Decimal("788.15" if held else "91.25")
        with self.engine.connect() as db:
            cash=db.execute(sa.select(self.buy.cash).where(self.buy.cash.c.market=="US")).mappings().one()
            custody=db.execute(sa.select(self.g.custody).where(self.g.custody.c.market=="US",self.g.custody.c.symbol=="TQQQ")).mappings().one()
        snap=TQQQBalanceWitness(self.us,cycle,"snap","new-custody",custody["revision"],held_qty,held_qty,
            Decimal("53.87" if held else "52.9"),"",True)
        snap=replace(snap,source_digest=balance_digest(snap))
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",self.runtime.refresh_tqqq_custody(witness=snap,writer_term=1))
        source=self.original(held,broker,qty,held_qty)
        proof=TerminalBuyCashProof("cash","tqqq-terminal-cash",cash["revision"],1,broker,"NASD","USD",cost,Decimal(".05"),
            spendable,us_buy_cash_source_digest(source),True,True)
        args=dict(identity=ident,symbol="TQQQ",attempt_id="tq",client_key=client)
        return args,proof,source,digests,fake,held_qty

    def exercise(self,held):
        args,proof,source,digests,fake,held_qty=self.full(held)
        # Ordinary PB1 native source contract is deliberately insufficient for
        # a dedicated strategy, and no separate dedicated source path exists.
        self.assertEqual("US_BUY_NATIVE_TERMINAL_CASH_REQUIRED",self.runtime.refresh_native_buy_cash(**args,proof=proof,source=source))
        self.assertFalse(hasattr(self.runtime,"refresh_native_tqqq_buy_cash"))
        self.assertEqual("CASH_REFRESHED_FULL_BUY_NO_ORDER_AUTHORITY",self.runtime.refresh_buy_cash(**args,
            proof=replace(proof,source_digest="fixture-native-cash")))
        with self.engine.connect() as db:
            r=db.execute(sa.select(self.buy.tqqq_cycle_state)).mappings().one()
            self.assertEqual((held_qty,True),(r["holding"],r["custody_proven"]))
            self.assertEqual(0,db.execute(sa.select(sa.func.count()).select_from(self.buy.native_us_terminal_cash)).scalar_one())
            self.assertEqual(1,db.execute(sa.select(sa.func.count()).select_from(self.buy.cash_refreshes)).scalar_one())
        self.runtime=self.reopen()
        for d in digests:self.assertEqual("APPLIED",self.runtime.receipts.drain(d))
        self.assertEqual(["tq"],fake.requests);self.assertEqual(1,self.count(self.g.dispatch_journal))
        print("TQQQ_TERMINAL_CASH_PREDECESSOR",dict(load=self.load,initial=not held,partial_full=True,
            ordinary_native_refused=True,dedicated_native_endpoint=False,legacy_assertion_released=True,
            original_native_marker=0,restart=True,duplicate0=True),flush=True)

    def test_existing_cycle_terminal_source_gap(self):self.exercise(True)
    def test_initial_cycle_terminal_source_gap(self):self.exercise(False)

# Use fixture helpers, not inherited test suite.
for n in dir(native.TQQQRuntime):
    if n.startswith("test_"):setattr(DedicatedCashBaseline,n,None)

class DedicatedCashCandidate(DedicatedCashBaseline):
    def setUp(self):
        if BASELINE or os.getenv("CC_V4_ISOLATED_PG")!="1":self.skipTest("dedicated candidate isolated PG")
        native.TQQQRuntime.setUp(self)

    def claim(self,price="53"):
        from test_owned_tqqq_health import OwnedTQQQHealth
        return OwnedTQQQHealth.native_claim(self,self,price)

    def applied(self):
        with self.engine.connect() as db:
            r=db.execute(sa.select(self.buy.reserved).where(self.buy.reserved.c.attempt_id=="tq")).mappings().one()
            cash=db.execute(sa.select(self.buy.cash).where(self.buy.cash.c.market=="US")).mappings().one()
            marker=db.execute(sa.select(sa.func.count()).select_from(self.buy.native_us_terminal_cash)).scalar_one()
            j=db.execute(sa.select(sa.func.count()).select_from(self.buy.cash_refreshes)).scalar_one()
            return r["terminal"],cash["revision"],cash["snapshot_id"],cash["spendable_micros"],marker,j

    def partial_source_check(self,ident,client,broker,qty,held_qty,held):
        from trader.compact_core_v4.us_buy_cash_source import USTQQQBuyCashSource
        s=self.original(held,broker,qty,held_qty,USTQQQBuyCashSource);before=self.applied()
        p=TerminalBuyCashProof("cash","terminal-too-early",before[1],1,broker,"NASD","USD",
            Decimal("211.8" if held else "158.7"),Decimal(".05"),s.broker.spendable,us_buy_cash_source_digest(s),True,True)
        self.assertEqual("CASH_REFRESH_FULL_FILL_OR_DEBIT_UNPROVEN",self.runtime.refresh_native_tqqq_buy_cash(
            identity=ident,symbol="TQQQ",attempt_id="tq",client_key=client,proof=p,source=s))
        self.assertEqual(before,self.applied())

    def exercise(self,held):
        from trader.compact_core_v4.us_buy_cash_source import USTQQQBuyCashSource
        from trader.compact_core_v4.settlement_inbox import _digest
        args,p,ordinary,digests,fake,held_qty=self.full(held)
        source=USTQQQBuyCashSource(ordinary.broker,ordinary.book,ordinary.fee)
        p=replace(p,source_digest=us_buy_cash_source_digest(source))
        def apply(p,s):return self.runtime.refresh_native_tqqq_buy_cash(**args,proof=p,source=s)
        before=self.applied();self.assertEqual((False,0,0),(before[0],before[4],before[5]))
        self.assertEqual("US_TQQQ_NATIVE_TERMINAL_CASH_REQUIRED",apply(p,ordinary))
        self.assertEqual("US_BUY_NATIVE_TERMINAL_CASH_REQUIRED",self.runtime.refresh_native_buy_cash(
            **args,proof=p,source=source))
        old=self.now-timedelta(seconds=31)
        wrong=[
            replace(source,book=replace(source.book,complete=False)),
            replace(source,book=replace(source.book,all_exchanges=False)),
            replace(source,book=replace(source.book,observed_at=old)),
            replace(source,fee=replace(source.fee,observed_at=old)),
            replace(source,fee=replace(source.fee,fee=p.fee+1)),
            replace(source,fee=replace(source.fee,broker_order_no=p.broker_order_no.lstrip("0"))),
            replace(source,fee=replace(source.fee,account_scope="foreign")),
            replace(source,broker=replace(source.broker,complete_pages=False)),
        ]
        for bad in wrong:
            self.assertEqual("US_BUY_NATIVE_TERMINAL_CASH_REQUIRED",apply(
                replace(p,source_digest=us_buy_cash_source_digest(bad)),bad))
            self.assertEqual(before,self.applied())
        # All supplied aliases agree with each other, but not the original
        # dedicated raw ACK. Ordinary PB1 numeric alias rule is not reused.
        raw=p.broker_order_no.lstrip("0");rows=tuple(replace(x,order_no=raw) for x in source.book.rows)
        wrong_alias=replace(source,book=replace(source.book,rows=rows,rows_sha256=order_rows_digest(rows)),
            fee=replace(source.fee,broker_order_no=raw))
        self.assertEqual("CASH_REFRESH_NATIVE_TERMINAL_UNPROVEN",apply(
            replace(p,broker_order_no=raw,source_digest=us_buy_cash_source_digest(wrong_alias)),wrong_alias))
        self.assertEqual(before,self.applied())
        bad_hold=replace(source,broker=replace(source.broker,holdings=tuple(replace(x,holding=x.holding+1)
            if x.symbol=="TQQQ" else x for x in source.broker.holdings)))
        self.assertEqual("US_BUY_NATIVE_CASH_CUSTODY_MISMATCH",apply(
            replace(p,source_digest=us_buy_cash_source_digest(bad_hold)),bad_hold))
        self.assertEqual(before,self.applied())
        table=self.buy.tqqq_cycle_state
        with self.engine.begin() as db:
            original=dict(db.execute(sa.select(table)).mappings().one())
            db.execute(table.update().values(state_digest="bad"))
        self.assertEqual("TQQQ_CYCLE_FILL_ACCOUNTING_UNPROVEN",apply(p,source))
        self.assertEqual(before,self.applied())
        with self.engine.begin() as db:db.execute(table.update().values(state_digest=original["state_digest"]))
        from time import perf_counter
        start=perf_counter()
        self.assertEqual("CASH_REFRESHED_FULL_BUY_NO_ORDER_AUTHORITY",apply(p,source))
        elapsed=(perf_counter()-start)*1000
        after=self.applied();self.assertEqual((True,1,1),(after[0],after[4],after[5]))
        with self.engine.connect() as db:
            cycle=dict(db.execute(sa.select(table)).mappings().one())
            marker=db.execute(sa.select(self.buy.native_us_terminal_cash)).mappings().one()
            journal=db.execute(sa.select(self.buy.cash_refreshes)).mappings().one()
            self.assertEqual(original,cycle)
            self.assertEqual(("US_NATIVE_TQQQ_TERMINAL_BUY_CASH_V1",p.source_digest,digests[-1],journal["proof_digest"]),
                (marker["proof_body"]["native_us_terminal"],marker["source_digest"],marker["receipt_digest"],_digest(marker["proof_body"])))
            self.assertEqual(0,db.execute(sa.select(sa.func.count()).select_from(self.buy.slot_claims)).scalar_one())
        self.runtime=self.reopen()
        for d in digests:self.assertEqual("APPLIED",self.runtime.receipts.drain(d))
        self.assertEqual("CASH_REFRESH_ALREADY_APPLIED",apply(p,source))
        self.assertEqual(after,self.applied())
        self.assertEqual(["tq"],fake.requests);self.assertEqual(1,self.count(self.g.dispatch_journal))
        print("TQQQ_NATIVE_TERMINAL_CASH",dict(load=self.load,initial=not held,partial_denied=True,exact_raw=True,
            native_terminal_once=True,cycle_unchanged=True,restart=True,duplicate0=True,source_ms=elapsed,negatives=len(wrong)+6),flush=True)

    def test_legacy_asserted_dedicated_digest_not_native(self):
        from trader.compact_core_v4.us_buy_cash_source import USTQQQBuyCashSource
        args,p,ordinary,digests,fake,_=self.full(True)
        source=USTQQQBuyCashSource(ordinary.broker,ordinary.book,ordinary.fee)
        p=replace(p,source_digest=us_buy_cash_source_digest(source))
        self.assertEqual("CASH_REFRESHED_FULL_BUY_NO_ORDER_AUTHORITY",self.runtime.refresh_buy_cash(**args,proof=p))
        self.assertEqual("US_BUY_NATIVE_TERMINAL_CASH_REQUIRED",self.runtime.refresh_native_tqqq_buy_cash(**args,proof=p,source=source))
        self.assertEqual((True,0,1),(self.applied()[0],self.applied()[4],self.applied()[5]))
        print("TQQQ_NATIVE_LEGACY_DENIED",dict(load=self.load,legacy_marker=False,duplicate0=True),flush=True)


    def test_dedicated_original_cash_keeps_next_unit_policy(self):
        from trader.compact_core_v4.us_buy_cash_source import USTQQQBuyCashSource
        original_init=self.init;seen=[];monitors=[]
        def init_native(**kw):
            original_init(**kw);self.scope_load()
            rt=self.runtime
            def exact(**args):
                original=self.original(True,"000123",4,33,USTQQQBuyCashSource)
                proof=replace(args["proof"],source_digest=us_buy_cash_source_digest(original))
                result=rt.refresh_native_tqqq_buy_cash(**(args|{"proof":proof}),source=original)
                seen.append(result);return result
            m=patch.object(rt,"refresh_buy_cash",side_effect=exact);m.start();monitors.append(m);self.addCleanup(m.stop)
        with patch.object(self,"init",side_effect=init_native):
            native.TQQQRuntime.test_next_native_tqqq_buy_requires_exact_prior_balance_cash_and_state(self)
        self.assertEqual(["CASH_REFRESHED_FULL_BUY_NO_ORDER_AUTHORITY"],seen)
        with self.engine.connect() as db:
            marker=db.execute(sa.select(self.buy.native_us_terminal_cash)).mappings().one()
            self.assertEqual("cash2",marker["snapshot_id"])
        print("TQQQ_NATIVE_TERMINAL_NEXT_UNIT",dict(load=self.load,first_native_terminal=True,
            prior_cycle_digest_preserved=True,next_native_buy=True,duplicate0=True),flush=True)
