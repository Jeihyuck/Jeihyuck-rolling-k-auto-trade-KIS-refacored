"""Reproduce terminal BUY source ownership gap using exact #849 native paths."""
from decimal import Decimal
from unittest.mock import patch
import os
import unittest
import sqlalchemy as sa

import test_owned_native_balance_cadence as native
from trader.compact_core_v4.buy_cash_refresh import TerminalBuyCashProof

BASELINE=os.getenv("CC_V4_TERMINAL_CASH_BASELINE")=="1"


class TerminalCashBaseline(native.NativeBalanceCadence):
    def setUp(self):
        if not BASELINE:self.skipTest("predecessor only")
        super().setUp()
        self.cash_calls=0

    def prepare(self,*a,**kw):
        super().prepare(*a,**kw)
        raw=self.rt.refresh_buy_cash
        def manual(*args,**kwargs):
            # The original explicit cash proof is now available, but the
            # owner has not acquired or applied it independently. Current
            # receipt/holdings workers already completed both native fills.
            self.assertEqual(0,self.cash_calls)
            self.cash_calls+=1
            table=self.h.buy.reserved if self.market=="KR" else self.h.c.buy.reserved
            with self.engine.connect() as db:
                row=db.execute(sa.select(table).where(table.c.attempt_id=="a")).mappings().one()
            self.assertEqual((2,False),(row["filled_qty"],row["terminal"]))
            self.assertFalse(any("cash" in name for name in self.driver.health()["lanes"]))
            return raw(*args,**kwargs)
        monitor=patch.object(self.rt,"refresh_buy_cash",side_effect=manual)
        monitor.start();self.addCleanup(monitor.stop)

    def test_kr_full_fill_periodic_balance_needs_external_terminal_cash(self):
        super().test_kr_native_buy_partial_and_full_account_admission()
        self.assertEqual(1,self.cash_calls)
        self.assertIn(self.h.candidate,self.rt._workset.pb1_holdings)
        print("OWNED_TERMINAL_CASH_PREDECESSOR",dict(market="KR",load=self.n,native_buy=1,
            partial_full=True,owned_cash_source_calls=0,manual_native_terminal_cash=1,
            automatic_after_cash_holding_admitted=True,duplicate0=True),flush=True)

    def test_us_full_fill_and_balance_no_cash_source_or_activation(self):
        super().test_us_native_buy_partial_and_full_no_unproved_admission()
        h=self.h;c=h.c
        self.assertEqual(0,self.cash_calls)
        with c.engine.connect() as db:
            row=db.execute(sa.select(c.buy.reserved).where(c.buy.reserved.c.attempt_id=="a")).mappings().one()
        self.assertEqual((2,False),(row["filled_qty"],row["terminal"]))
        self.assertNotIn(c.symbol,self.rt._workset.pb1_holdings)
        self.assertFalse(any("cash" in name for name in self.driver.health()["lanes"]))
        print("OWNED_TERMINAL_CASH_PREDECESSOR",dict(market="US",load=self.n,native_buy=1,
            partial_full=True,owned_cash_source_calls=0,remaining_cash_reserved=True,
            new_holding_not_admitted=True,duplicate0=True),flush=True)
        # This existing isolated fixture API is explicitly a synthetic
        # independent adapter assertion, not a real original cash source.
        # A self-asserted digest+amount is accepted by its current contract;
        # the new owned source must NOT treat this as native authentication.
        cost=c.inputs["limit_price"]*2
        proof=TerminalBuyCashProof("cash","synthetic-only-cash",2,1,"92","NASD","USD",cost,
            Decimal("0.25"),Decimal(500)-cost-Decimal("0.25"),
            "fixture-only-no-original-account-or-fee-page",True,True)
        self.assertEqual("CASH_REFRESHED_FULL_BUY_NO_ORDER_AUTHORITY",self.rt.refresh_buy_cash(
            identity=c.inputs["identity"],symbol=c.symbol,attempt_id="a",client_key="a",proof=proof))
        self.assertEqual(1,self.cash_calls)
        print("US_TERMINAL_CASH_EXISTING_FIXTURE_ASSERTION",dict(load=self.n,
            synthetic_proof_accepted=True,original_source_proven=False,order_authority=False),flush=True)


class NativeUSTerminalCash(native.NativeBalanceCadence):
    def setUp(self):
        if BASELINE:self.skipTest("candidate only")
        super().setUp()

    def source(self,c):
        from trader.compact_core_v4.close_review import FinalBrokerSnapshot,FinalBrokerHolding
        from trader.compact_core_v4.recovery_sources import OriginalBook,OriginalOrder,order_rows_digest
        from trader.compact_core_v4.us_buy_cash_source import USBuyCashSource,USBuyFeeWitness,us_buy_cash_source_digest
        cost=c.inputs["limit_price"]*2;fee=Decimal("0.25");cash=Decimal(500)-cost-fee
        rows=(OriginalOrder(c.symbol,"NASD","92","BUY",2,2,0,0,cost),)
        book=OriginalBook("US",c.account,c.us.trading_date,c.now,"kis_authenticated_order_book",True,
            "terminal-buy-native-book",2,True,True,True,True,True,rows,order_rows_digest(rows))
        holdings=tuple(FinalBrokerHolding(s,q,o) for s,(q,o) in self.provider_rows.items())
        broker=FinalBrokerSnapshot(c.us,c.now,"b"*64,True,True,"USD",cash,holdings)
        fw=USBuyFeeWitness(c.account,c.us.epoch,c.us.trading_date,"NASD","92",fee,c.now,
            "kis_authenticated_order_fee","f"*64,True)
        source=USBuyCashSource(broker,book,fw)
        proof=TerminalBuyCashProof("cash","native-terminal-buy-cash",2,1,"92","NASD","USD",cost,fee,cash,
            us_buy_cash_source_digest(source),True,True)
        return proof,source

    def test_exact_native_terminal_cash_no_synthetic_or_stale_release(self):
        from dataclasses import replace
        from datetime import timedelta
        from trader.compact_core_v4.recovery_sources import order_rows_digest
        from trader.compact_core_v4.us_buy_cash_source import us_buy_cash_source_digest
        native.NativeBalanceCadence.test_us_native_buy_partial_and_full_no_unproved_admission(self)
        c=self.h.c;proof,source=self.source(c)
        def apply(proof,source):
            return self.rt.refresh_native_buy_cash(identity=c.inputs["identity"],symbol=c.symbol,
                attempt_id="a",client_key="a",proof=proof,source=source)
        def state():
            with c.engine.connect() as db:
                cash=db.execute(sa.select(c.buy.cash).where(c.buy.cash.c.market=="US")).mappings().one()
                reservation=db.execute(sa.select(c.buy.reserved).where(c.buy.reserved.c.attempt_id=="a")).mappings().one()
                n=db.execute(sa.select(sa.func.count()).select_from(c.buy.cash_refreshes)).scalar_one()
                native_n=db.execute(sa.select(sa.func.count()).select_from(c.buy.native_us_terminal_cash)).scalar_one()
                return cash["revision"],cash["snapshot_id"],cash["spendable_micros"],reservation["terminal"],n,native_n
        def bind(s):
            return replace(proof,source_digest=us_buy_cash_source_digest(s))
        before=state()
        self.assertEqual((2,"cash",False,0,0),(before[0],before[1],before[3],before[4],before[5]))
        self.assertEqual("US_BUY_NATIVE_TERMINAL_CASH_REQUIRED",apply(
            replace(proof,source_digest="fixture-only-no-original-proof"),None))
        old=c.now-timedelta(seconds=31)
        row=source.book.rows[0]
        partial=(replace(row,filled=1,open_qty=1,notional=row.notional/2),)
        wrong=(replace(row,notional=row.notional+1),)
        wrong_cash=replace(source,broker=replace(source.broker,spendable=proof.spendable+1))
        bad=[
            replace(source,book=replace(source.book,complete=False)),
            replace(source,book=replace(source.book,all_exchanges=False)),
            replace(source,book=replace(source.book,rows=partial,rows_sha256=order_rows_digest(partial))),
            replace(source,book=replace(source.book,rows=wrong,rows_sha256=order_rows_digest(wrong))),
            replace(source,book=replace(source.book,observed_at=old)),
            replace(source,fee=replace(source.fee,observed_at=old)),
            replace(source,fee=replace(source.fee,account_scope="foreign")),
            replace(source,fee=replace(source.fee,fee=proof.fee+1)),
            replace(source,fee=replace(source.fee,source_digest="not-original")),
            replace(source,fee=replace(source.fee,authoritative=False)),
            replace(source,broker=replace(source.broker,complete_pages=False)),
            wrong_cash,
        ]
        for s in bad:
            self.assertEqual("US_BUY_NATIVE_TERMINAL_CASH_REQUIRED",apply(bind(s),s))
            self.assertEqual(before,state())
        wrong_hold=replace(source,broker=replace(source.broker,holdings=tuple(
            replace(h,holding=h.holding-1,orderable=min(h.orderable,h.holding-1)) if h.symbol==c.symbol else h
            for h in source.broker.holdings)))
        self.assertEqual("US_BUY_NATIVE_CASH_CUSTODY_MISMATCH",apply(bind(wrong_hold),wrong_hold))
        self.assertEqual(before,state())
        rr=c.g.receipts
        with c.engine.begin() as db:
            rows=db.execute(sa.select(rr).where(rr.c.attempt_id=="a")).mappings().all()
            last=next(r for r in rows if r["body"]["observation"]["cumulative_qty"]==2)
            db.execute(rr.update().where(rr.c.digest==last["digest"]).values(state="CONFLICT"))
        self.assertEqual("CASH_REFRESH_PENDING_ACCOUNT_RECEIPT",apply(proof,source))
        self.assertEqual(before,state())
        with c.engine.begin() as db:
            db.execute(rr.update().where(rr.c.digest==last["digest"]).values(state="APPLIED"))
        # A coherent but foreign economic row may retain the same evidence
        # digest and key. It is not the original BUY evidence.
        from trader.settlement.schema import evidence
        with c.engine.begin() as db:
            ek=db.execute(sa.select(evidence.c.evidence_id,evidence.c.strategy_owner).where(
                evidence.c.confirmed_cumulative_qty==2,evidence.c.side=="BUY")).one()
            db.execute(evidence.update().where(evidence.c.evidence_id==ek.evidence_id).values(strategy_owner="FOREIGN"))
        self.assertEqual("US_BUY_NATIVE_TERMINAL_CASH_REQUIRED",apply(proof,source))
        self.assertEqual(before,state())
        with c.engine.begin() as db:
            db.execute(evidence.update().where(evidence.c.evidence_id==ek.evidence_id).values(strategy_owner=ek.strategy_owner))
        # Actual post-write source expiration must roll back journal, reservation
        # and cash together. SQLAlchemy hook changes only the fixture clock.
        tick=c.now;seen=[]
        def expire_after_cash(conn,cursor,statement,parameters,ctx,many):
            if (statement.lstrip().startswith("UPDATE "+c.buy.cash.name+" SET ")
                    and "snapshot_id=" in statement and "spendable_micros=" in statement):
                c.now=tick+timedelta(seconds=31);self.h.now=c.now;seen.append(True)
        sa.event.listen(c.engine,"after_cursor_execute",expire_after_cash)
        try:
            self.assertEqual("US_BUY_NATIVE_TERMINAL_CASH_REQUIRED",apply(proof,source))
        finally:
            sa.event.remove(c.engine,"after_cursor_execute",expire_after_cash)
        self.assertEqual([True],seen)
        self.assertEqual(before,state());self.assertEqual(1,c.count(c.g.dispatch_journal))
        # Acquire a distinct fresh complete source at the new clock; do not
        # rewind the original expired witness or its timestamp.
        proof,source=self.source(c)
        from time import perf_counter
        start=perf_counter()
        actual=apply(proof,source)
        elapsed=(perf_counter()-start)*1000
        self.assertEqual("CASH_REFRESHED_FULL_BUY_NO_ORDER_AUTHORITY",actual)
        after=state();self.assertEqual((3,"native-terminal-buy-cash",True,1,1),(after[0],after[1],after[3],after[4],after[5]))
        with c.engine.connect() as db:
            marker=db.execute(sa.select(c.buy.native_us_terminal_cash)).mappings().one()
            journal=db.execute(sa.select(c.buy.cash_refreshes)).mappings().one()
            self.assertEqual((last["digest"],proof.source_digest,journal["proof_digest"]),(marker["receipt_digest"],marker["source_digest"],marker["proof_digest"]))
            from trader.compact_core_v4.settlement_inbox import _digest
            self.assertEqual(journal["proof_digest"],_digest(marker["proof_body"]))
            self.assertEqual(("US_NATIVE_TERMINAL_BUY_CASH_V1",proof.source_digest),(marker["proof_body"]["native_us_terminal"],marker["proof_body"]["proof"]["source_digest"]))
        self.assertEqual("CASH_REFRESH_ALREADY_APPLIED",apply(proof,source))
        self.assertEqual(after,state())
        # A shape-valid source hash is not a lineage proof. Bind the exact
        # retained canonical marker body to the independent cash journal.
        marker_table=c.buy.native_us_terminal_cash
        wrong_source="e"*64
        original_body=marker["proof_body"]
        wrong_body=original_body|{"proof":original_body["proof"]|{"source_digest":wrong_source}}
        for changed in (dict(source_digest=wrong_source),
            dict(source_digest=wrong_source,proof_body=wrong_body,proof_digest=_digest(wrong_body))):
            with c.engine.begin() as db:
                db.execute(marker_table.update().where(marker_table.c.attempt_id=="a").values(**changed))
            self.assertEqual("US_BUY_NATIVE_TERMINAL_CASH_REQUIRED",apply(proof,source))
            self.assertEqual(after,state())
            with c.engine.begin() as db:
                db.execute(marker_table.update().where(marker_table.c.attempt_id=="a").values(
                    source_digest=proof.source_digest,proof_body=original_body,proof_digest=marker["proof_digest"]))
        # Real partial receipt hash is valid but not the original full receipt.
        partial=next(r for r in rows if r["body"]["observation"]["cumulative_qty"]==1)
        journal=c.buy.native_us_terminal_cash
        with c.engine.begin() as db:
            db.execute(journal.update().where(journal.c.attempt_id=="a").values(receipt_digest=partial["digest"]))
        self.assertEqual("US_BUY_NATIVE_TERMINAL_CASH_REQUIRED",apply(proof,source))
        self.assertEqual(after,state())
        with c.engine.begin() as db:
            db.execute(journal.update().where(journal.c.attempt_id=="a").values(receipt_digest=last["digest"]))
        self.assertEqual("CASH_REFRESH_ALREADY_APPLIED",apply(proof,source))
        self.assertEqual(1,c.count(c.g.dispatch_journal))
        self.assertNotIn(c.symbol,self.rt._workset.pb1_holdings)
        print("US_NATIVE_TERMINAL_BUY_CASH",dict(load=self.n,negative=len(bad)+8,original_source=True,post_write_expiry_rollback=True,
            full_receipt=True,terminal_once=True,duplicate0=True,source_ms=elapsed,owned_activation=False),flush=True)

    def test_legacy_asserted_exact_digest_never_native_replay(self):
        native.NativeBalanceCadence.test_us_native_buy_partial_and_full_no_unproved_admission(self)
        c=self.h.c;proof,source=self.source(c)
        args=dict(identity=c.inputs["identity"],symbol=c.symbol,attempt_id="a",client_key="a",proof=proof)
        self.assertEqual("CASH_REFRESHED_FULL_BUY_NO_ORDER_AUTHORITY",self.rt.refresh_buy_cash(**args))
        self.assertEqual("US_BUY_NATIVE_TERMINAL_CASH_REQUIRED",self.rt.refresh_native_buy_cash(**args,source=source))
        with c.engine.connect() as db:
            self.assertEqual(0,db.execute(sa.select(sa.func.count()).select_from(c.buy.native_us_terminal_cash)).scalar_one())
            self.assertEqual(1,db.execute(sa.select(sa.func.count()).select_from(c.buy.cash_refreshes)).scalar_one())
        self.assertEqual(1,c.count(c.g.dispatch_journal))
        print("US_NATIVE_CASH_LEGACY_ONLY",dict(load=self.n,native_proof=False,synthetic_journal=1,duplicate0=True),flush=True)

    def test_native_terminal_padded_original_receipt_and_book_alias(self):
        from dataclasses import replace
        from trader.compact_core_v4.recovery_sources import order_rows_digest
        from trader.compact_core_v4.us_buy_cash_source import us_buy_cash_source_digest
        from trader.settlement.schema import evidence
        raw=native.us.receipt
        def padded(identity,client,broker,side,requested,total,price):
            return raw(identity,client,"000092" if broker=="92" and side=="BUY" else broker,side,requested,total,price)
        with patch.object(native.us,"receipt",side_effect=padded):
            native.NativeBalanceCadence.test_us_native_buy_partial_and_full_no_unproved_admission(self)
        c=self.h.c;proof,source=self.source(c)
        rows=tuple(replace(r,order_no="00092") for r in source.book.rows)
        source=replace(source,book=replace(source.book,rows=rows,rows_sha256=order_rows_digest(rows)),
            fee=replace(source.fee,broker_order_no="092"))
        proof=replace(proof,broker_order_no="0000092",source_digest=us_buy_cash_source_digest(source))
        args=dict(identity=c.inputs["identity"],symbol=c.symbol,attempt_id="a",client_key="a")
        with c.engine.connect() as db:
            self.assertEqual("92",db.execute(sa.select(c.g.ack_bindings.c.broker_order_no).where(
                c.g.ack_bindings.c.attempt_id=="a")).scalar_one())
            self.assertEqual("000092",db.execute(sa.select(evidence.c.broker_order_no).where(
                evidence.c.confirmed_cumulative_qty==2,evidence.c.side=="BUY")).scalar_one())
        wrong=replace(source,fee=replace(source.fee,broker_order_no="93"))
        self.assertEqual("US_BUY_NATIVE_TERMINAL_CASH_REQUIRED",self.rt.refresh_native_buy_cash(
            **args,proof=replace(proof,source_digest=us_buy_cash_source_digest(wrong)),source=wrong))
        ack_table=c.g.ack_bindings
        with c.engine.begin() as db:
            retained=dict(db.execute(sa.select(ack_table).where(ack_table.c.attempt_id=="a")).mappings().one())
            db.execute(ack_table.insert().values(**(retained|dict(attempt_id="peer",client_key="peer",
                broker_order_no="00000092"))))
        self.assertEqual("US_BUY_NATIVE_TERMINAL_CASH_REQUIRED",self.rt.refresh_native_buy_cash(
            **args,proof=proof,source=source))
        with c.engine.begin() as db:
            db.execute(ack_table.delete().where(ack_table.c.attempt_id=="peer"))
        self.assertEqual("CASH_REFRESHED_FULL_BUY_NO_ORDER_AUTHORITY",self.rt.refresh_native_buy_cash(
            **args,proof=proof,source=source))
        self.assertEqual("CASH_REFRESH_ALREADY_APPLIED",self.rt.refresh_native_buy_cash(
            **args,proof=proof,source=source))
        self.assertEqual(1,c.count(c.g.dispatch_journal))
        print("US_NATIVE_CASH_ALIAS",dict(load=self.n,original_ack="92",original_receipt="000092",
            native_cash_terminal_once=True,duplicate0=True),flush=True)

# Reuse the native fixture without duplicating its inherited full suite.
for _name in dir(native.NativeBalanceCadence):
    if _name.startswith("test_"):setattr(NativeUSTerminalCash,_name,None)
