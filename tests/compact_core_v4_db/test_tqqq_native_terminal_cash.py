"""Dedicated TQQQ original terminal cash source baseline, isolated only."""
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
import os
import unittest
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

    def full(self,held):
        from test_owned_tqqq_health import OwnedTQQQHealth
        self.init(held=held,available="1000" if held else "250")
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
            if n<qty:prior=d
        self.assertIsNotNone(prior)
        cost=Decimal("211.8" if held else "158.7");spendable=Decimal("788.15" if held else "91.25")
        with self.engine.connect() as db:
            cash=db.execute(sa.select(self.buy.cash).where(self.buy.cash.c.market=="US")).mappings().one()
            custody=db.execute(sa.select(self.g.custody).where(self.g.custody.c.market=="US",self.g.custody.c.symbol=="TQQQ")).mappings().one()
        snap=TQQQBalanceWitness(self.us,cycle,"snap","new-custody",custody["revision"],held_qty,held_qty,
            Decimal("53.87" if held else "52.9"),"",True)
        snap=replace(snap,source_digest=balance_digest(snap))
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",self.runtime.refresh_tqqq_custody(witness=snap,writer_term=1))
        book_rows=(OriginalOrder("TQQQ","NASD",broker,"BUY",qty,qty,0,0,cost),)
        book=OriginalBook("US",self.account,self.us.trading_date,self.now,"kis_authenticated_order_book",True,
            "tqqq-terminal-original-book",2,True,True,True,True,True,book_rows,order_rows_digest(book_rows))
        source=USBuyCashSource(FinalBrokerSnapshot(self.us,self.now,"b"*64,True,True,"USD",spendable,(
            FinalBrokerHolding("A",10,10),FinalBrokerHolding("TQQQ",held_qty,held_qty))),book,
            USBuyFeeWitness(self.account,self.us.epoch,self.us.trading_date,"NASD",broker,Decimal(".05"),self.now,
                "kis_authenticated_order_fee","f"*64,True))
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
        print("TQQQ_TERMINAL_CASH_PREDECESSOR",dict(initial=not held,partial_full=True,
            ordinary_native_refused=True,dedicated_native_endpoint=False,legacy_assertion_released=True,
            original_native_marker=0,restart=True,duplicate0=True),flush=True)

    def test_existing_cycle_terminal_source_gap(self):self.exercise(True)
    def test_initial_cycle_terminal_source_gap(self):self.exercise(False)

# Use fixture helpers, not inherited test suite.
for n in dir(native.TQQQRuntime):
    if n.startswith("test_"):setattr(DedicatedCashBaseline,n,None)
