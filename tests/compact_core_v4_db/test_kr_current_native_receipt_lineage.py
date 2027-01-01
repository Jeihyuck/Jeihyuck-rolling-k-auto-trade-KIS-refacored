"""Current KR PB1 raw native receipt lineage RCA only; exact approved d232.

An already APPLIED historical drain remains an audit read, not proof of a
current native semantic claim. Synthetic isolated adversarial deletion is
never an operating repair and does not issue a broker order.
"""
from decimal import Decimal
from unittest.mock import patch
import sqlalchemy as sa
import unittest
import os
from trader.settlement.core import SettlementConflict
from trader.settlement.schema import applications,evidence
import test_kr_receipt_runtime as native


class KRCurrentReceiveLineage(unittest.TestCase):
    setUp=native.KRReceiptRuntimeTest.setUp
    tearDown=native.KRReceiptRuntimeTest.tearDown
    count=native.KRReceiptRuntimeTest.count
    connect=native.KRReceiptRuntimeTest.connect
    restart=native.KRReceiptRuntimeTest.restart
    position=native.KRReceiptRuntimeTest.position
    contract=native.KRReceiptRuntimeTest.contract
    claim=native.KRReceiptRuntimeTest.claim
    reserve=native.KRReceiptRuntimeTest.reserve
    arm=native.KRReceiptRuntimeTest.arm
    pending=native.KRReceiptRuntimeTest.pending
    book=native.KRReceiptRuntimeTest.book
    bind=native.KRReceiptRuntimeTest.bind
    receive=native.KRReceiptRuntimeTest.receive
    economic=native.KRReceiptRuntimeTest.economic
    def snapshot_without_claim(self):
        g=self.g
        tables=(g.writer,g.custody,g.binding,g.reservations,g.dispatch_journal,g.ack_bindings,
            g.receipts,self.buy.cash,self.rt._sell.outcomes,self.rt._inbox.events,applications,evidence)
        with self.engine.connect() as db:
            return {t.name:tuple(sorted(repr(dict(r)) for r in db.execute(sa.select(t)).mappings())) for t in tables}

    def measure_orphan(self,full):
        self.pending();self.assertEqual("ACK_BOUND_NO_DISPATCH",self.bind())
        partial_book=self.book();partial=self.receive(partial_book)
        self.assertEqual("APPLIED",self.rt.receipts.drain_sell(partial))
        target_book=partial_book;target=partial
        if full:
            target_book=self.book(tot_ccld_qty="2",tot_ccld_amt="217",avg_prvs="109",rmn_qty="0")
            target=self.receive(target_book)
            self.assertEqual("APPLIED",self.rt.receipts.drain_sell(target))
        self.assertEqual(target,self.receive(target_book))
        orig=self.snapshot_without_claim();econ=self.economic();g=self.g
        ak=g.actions.c.action_key==self.ident.action_key;tk=g.attempts.c.attempt_id=="tp"
        with self.engine.begin() as db:
            a=dict(db.execute(sa.select(g.actions).where(ak)).mappings().one())
            attempt=dict(db.execute(sa.select(g.attempts).where(tk)).mappings().one())
            if self.engine.dialect.name=="postgresql":
                with self.assertRaises(sa.exc.IntegrityError):
                    with db.begin_nested():
                        db.execute(g.actions.delete().where(ak))
            # Constraint behavior is retained. Remove exact child then parent
            # only in this isolated adversarial database.
            self.assertEqual(1,db.execute(g.attempts.delete().where(tk)).rowcount)
            self.assertEqual(1,db.execute(g.actions.delete().where(ak)).rowcount)
        self.restart();g=self.g
        self.assertEqual(orig,self.snapshot_without_claim())
        with self.engine.connect() as db:
            self.assertEqual(0,db.execute(sa.select(sa.func.count()).select_from(g.actions).where(
                g.actions.c.action_key==self.ident.action_key)).scalar_one())
            self.assertEqual(0,db.execute(sa.select(sa.func.count()).select_from(g.attempts).where(
                g.attempts.c.attempt_id=="tp")).scalar_one())
        lower=self.rt.receipts.sell;baseline=os.getenv("CC_V4_KR_CURRENT_RECEIVE_BASELINE")=="1"
        def expect_current():
            if baseline:self.assertEqual(target,self.receive(target_book))
            else:
                with self.assertRaisesRegex(SettlementConflict,"KR_CURRENT_NATIVE_RECEIVE_CLAIM_UNPROVEN"):
                    self.receive(target_book)
        with patch.object(lower,"_locked_scope",wraps=lower._locked_scope) as locked:
            expect_current()
            if baseline:locked.assert_not_called()
            else:self.assertTrue(locked.called)
        # APPLIED drain is deliberately historical, not a new claim certificate.
        self.assertEqual("APPLIED",self.rt.receipts.drain_sell(target))
        if full:
            self.assertEqual(partial,self.receive(partial_book))
            self.assertEqual("APPLIED",self.rt.receipts.drain_sell(partial))
        self.assertEqual(orig,self.snapshot_without_claim())
        # Force old fast economic shortcut to miss, retaining exact original
        # APPLIED receipt and native raw book. The current locked fallback
        # also certifies the same orphan without a canonical action/attempt.
        with self.engine.begin() as db:
            db.execute(applications.update().where(applications.c.client_order_key=="client-tp").values(price_status="PRICE_PENDING"))
        modified=self.snapshot_without_claim()
        with patch.object(lower,"_locked_scope",wraps=lower._locked_scope) as locked:
            expect_current();self.assertTrue(locked.called)
        self.assertEqual(modified,self.snapshot_without_claim())
        self.assertEqual("APPLIED",self.rt.receipts.drain_sell(target))
        with self.engine.begin() as db:
            db.execute(applications.update().where(applications.c.client_order_key=="client-tp").values(price_status="CONFIRMED"))
            db.execute(g.actions.insert().values(**a));db.execute(g.attempts.insert().values(**attempt))
        self.restart();self.assertEqual(orig,self.snapshot_without_claim())
        self.assertEqual(target,self.receive(target_book))
        self.assertEqual("APPLIED",self.rt.receipts.drain_sell(target))
        self.assertEqual(orig,self.snapshot_without_claim());self.assertEqual(econ,self.economic())
        self.assertEqual(["tp"],self.t.requests);self.assertEqual(1,self.count(g.ack_bindings))
        self.assertEqual(2 if full else 1,self.count(evidence))
        print("V4_KR_CURRENT_NATIVE_RECEIVE_ORPHAN",dict(baseline=baseline,full=full,qty=2 if full else 1,
            notional="217" if full else "108",actual_native_raw=True,action_before=a["action_state"],
            attempt_before=attempt["attempt_state"],attempt_authoritative=attempt["authoritative"],
            active_before=a["active_attempt_id"] is not None,action_removed=True,attempt_removed=True,
            fast_orphan_accepted=baseline,locked_orphan_accepted=baseline,historical_applied=True,
            prior_partial_history=full,restored=True,ledger_unchanged=True,physical_orders=1,duplicate=0),flush=True)

    def test_current_full_raw_kr_orphan(self):self.measure_orphan(True)
    def test_current_partial_raw_kr_orphan(self):self.measure_orphan(False)

    @unittest.skipIf(os.getenv("CC_V4_KR_CURRENT_RECEIVE_BASELINE")=="1","candidate only")
    def test_current_partial_and_full_semantic_corruption(self):
        self.pending();self.bind();part=self.book();p=self.receive(part);self.assertEqual("APPLIED",self.rt.receipts.drain_sell(p))
        g=self.g;a,t=g.actions,g.attempts;ak=a.c.action_key==self.ident.action_key;tk=t.c.attempt_id=="tp"
        def deny(book,d,changes):
            original=self.snapshot_without_claim()
            for table,key,field,bad in changes:
                with self.subTest(field=field):
                    with self.engine.begin() as db:
                        before=db.execute(sa.select(table.c[field]).where(key)).scalar_one()
                        db.execute(table.update().where(key).values(**{field:bad}))
                    try:
                        with self.assertRaisesRegex(SettlementConflict,"KR_CURRENT_NATIVE_RECEIVE_CLAIM_UNPROVEN"):
                            self.receive(book)
                        self.assertEqual("APPLIED",self.rt.receipts.drain_sell(d))
                        self.assertEqual(original,self.snapshot_without_claim())
                    finally:
                        with self.engine.begin() as db:db.execute(table.update().where(key).values(**{field:before}))
                    self.assertEqual(d,self.receive(book))
            self.assertEqual(original,self.snapshot_without_claim())
        def contradictory_cancel(book,d):
            with self.engine.begin() as db:
                db.execute(g.cancel_proofs.insert().values(attempt_id="tp",market="KR",account=self.account,
                    trade_date=self.scope.trading_date,exchange="KRX",cancel_order_no="contradictory-cancel",
                    proof_digest="contradictory",filled=1,cancelled=1))
            try:
                with self.assertRaisesRegex(SettlementConflict,"KR_CURRENT_NATIVE_RECEIVE_CLAIM_UNPROVEN"):self.receive(book)
                self.assertEqual("APPLIED",self.rt.receipts.drain_sell(d))
            finally:
                with self.engine.begin() as db:db.execute(g.cancel_proofs.delete().where(g.cancel_proofs.c.attempt_id=="tp"))
            self.assertEqual(d,self.receive(book))
        contradictory_cancel(part,p)
        common=[(a,ak,"env","Practice"),(a,ak,"market","US"),(a,ak,"account_id","foreign"),(a,ak,"lifecycle_id","wrong"),
            (a,ak,"trading_epoch_id","other"),(a,ak,"strategy_owner","KR_INFINITE"),(a,ak,"action","SELL:WRONG"),
            (a,ak,"action_instance","wrong"),(a,ak,"trade_date",None),(a,ak,"claim_conflicts",1),
            (a,ak,"filled_qty_before_attempt",1),(a,ak,"target_qty",4),
            (t,tk,"authoritative",False),(t,tk,"client_order_key","foreign"),(t,tk,"requested_qty",3),
            (t,tk,"attempt_no",0)]
        deny(part,p,common+[(a,ak,"active_attempt_id",None),(a,ak,"action_state","SATISFIED"),
            (a,ak,"cumulative_filled_qty",0),(a,ak,"remaining_target_qty",0),
            (t,tk,"attempt_state","ACKED"),(t,tk,"cumulative_filled_qty",0)])
        final=self.book(tot_ccld_qty="2",tot_ccld_amt="217",avg_prvs="109",rmn_qty="0")
        d=self.receive(final);self.assertEqual("APPLIED",self.rt.receipts.drain_sell(d))
        contradictory_cancel(final,d)
        deny(final,d,common+[(a,ak,"active_attempt_id","unexpected"),(a,ak,"action_state","PARTIALLY_SATISFIED"),
            (a,ak,"cumulative_filled_qty",1),(a,ak,"remaining_target_qty",1),
            (t,tk,"attempt_state","PARTIALLY_FILLED"),(t,tk,"cumulative_filled_qty",1)])
        with self.engine.begin() as db:
            row=dict(db.execute(sa.select(t).where(tk)).mappings().one())
            row.update(attempt_id="orphan-later",attempt_no=2,client_order_key="other",attempt_state="CREATED",
                cumulative_filled_qty=None,authoritative=False)
            db.execute(t.insert().values(**row))
        try:
            with self.assertRaisesRegex(SettlementConflict,"KR_CURRENT_NATIVE_RECEIVE_CLAIM_UNPROVEN"):
                self.receive(final)
            self.assertEqual(p,self.receive(part));self.assertEqual("APPLIED",self.rt.receipts.drain_sell(p))
        finally:
            with self.engine.begin() as db:db.execute(t.delete().where(t.c.attempt_id=="orphan-later"))
        # An orphan newer attempt with a synthetic matching reservation
        # still cannot turn the old same watermark into a current certificate.
        with self.engine.begin() as db:
            db.execute(t.insert().values(**row))
            reservation=dict(db.execute(sa.select(g.reservations).where(g.reservations.c.attempt_id=="tp")).mappings().one())
            db.execute(g.reservations.insert().values(**dict(reservation,attempt_id="orphan-later",client_key="other",terminal=False,filled=0)))
        try:
            with self.assertRaisesRegex(SettlementConflict,"KR_CURRENT_NATIVE_RECEIVE_CLAIM_UNPROVEN"):self.receive(final)
            self.assertEqual(p,self.receive(part));self.assertEqual("APPLIED",self.rt.receipts.drain_sell(d))
        finally:
            with self.engine.begin() as db:
                db.execute(g.reservations.delete().where(g.reservations.c.attempt_id=="orphan-later"))
                db.execute(t.delete().where(t.c.attempt_id=="orphan-later"))
        # The simple single probe must prove absence of every other
        # ordinal, even an adversarial older ordinal zero.
        with self.engine.begin() as db:
            db.execute(t.insert().values(**dict(row,attempt_id="orphan-older",attempt_no=0,client_order_key="older")))
        try:
            with self.assertRaisesRegex(SettlementConflict,"KR_CURRENT_NATIVE_RECEIVE_CLAIM_UNPROVEN"):self.receive(final)
            self.assertEqual("APPLIED",self.rt.receipts.drain_sell(d))
        finally:
            with self.engine.begin() as db:db.execute(t.delete().where(t.c.attempt_id=="orphan-older"))
        self.assertEqual(d,self.receive(final));self.assertEqual(["tp"],self.t.requests)
        print("V4_KR_CURRENT_NATIVE_SEMANTIC_NEGATIVES",dict(partial=22,full=22,orphan_later=True,
            historical_partial=True,restored=True,duplicate=0),flush=True)


import test_kr_native_stale_partial as partial_fixture
class KRCurrentNativeContinuation(unittest.TestCase):
    setUp=partial_fixture.KRNativeStalePartial.setUp
    tearDown=partial_fixture.KRNativeStalePartial.tearDown
    identity=partial_fixture.KRNativeStalePartial.identity
    reserve=partial_fixture.KRNativeStalePartial.reserve
    count=partial_fixture.KRNativeStalePartial.count
    ready=partial_fixture.KRNativeStalePartial.ready
    receive=partial_fixture.KRNativeStalePartial.receive
    snapshot=partial_fixture.KRNativeStalePartial.snapshot

    @unittest.skipIf(os.getenv("CC_V4_KR_CURRENT_RECEIVE_BASELINE")=="1","candidate continuity")
    def test_exact_prior_positive_cancel_and_native_retry(self):
        from trader.compact_core_v4.cancel_recovery import IsolatedCancelRecovery,TerminalCancellationEvidence
        from trader.compact_core_v4.custody_refresh import IsolatedCustodyRefresh
        self.ready();g=self.g
        p=self.receive(72,1800010);self.assertEqual("APPLIED",self.inbox.drain(p))
        c=TerminalCancellationEvidence(self.odno,"cancel-native","key-a",self.scope.trading_date,"KRX",80,72,8,0,"native-cancel",True)
        self.assertEqual("CANCEL_PROVEN_RESERVATION_TERMINAL_REFRESH_REQUIRED",IsolatedCancelRecovery(g).apply(identity=self.ident,symbol="000001",attempt_id="a",proof=c))
        self.assertEqual(p,self.receive(72,1800010))
        with self.engine.begin() as db:db.execute(g.cancel_proofs.update().where(g.cancel_proofs.c.attempt_id=="a").values(filled=71))
        try:
            with self.assertRaisesRegex(SettlementConflict,"KR_CURRENT_NATIVE_RECEIVE_CLAIM_UNPROVEN"):self.receive(72,1800010)
            self.assertEqual("APPLIED",self.inbox.drain(p))
        finally:
            with self.engine.begin() as db:db.execute(g.cancel_proofs.update().where(g.cancel_proofs.c.attempt_id=="a").values(filled=72))
        self.assertEqual(p,self.receive(72,1800010))
        with self.engine.begin() as db:db.execute(g.cancel_proofs.update().where(g.cancel_proofs.c.attempt_id=="a").values(cancel_order_no=self.odno))
        try:
            with self.assertRaisesRegex(SettlementConflict,"KR_CURRENT_NATIVE_RECEIVE_CLAIM_UNPROVEN"):self.receive(72,1800010)
            self.assertEqual("APPLIED",self.inbox.drain(p))
        finally:
            with self.engine.begin() as db:db.execute(g.cancel_proofs.update().where(g.cancel_proofs.c.attempt_id=="a").values(cancel_order_no="cancel-native"))
        self.assertEqual(p,self.receive(72,1800010))
        with self.engine.connect() as db:h=db.execute(sa.select(g.custody).where(g.custody.c.market=="KR",g.custody.c.symbol=="000001")).mappings().one()
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",IsolatedCustodyRefresh(g).refresh(scope=self.scope,symbol="000001",
            writer_term=1,expected_revision=h["revision"],previous_snapshot_id=h["snapshot_id"],new_snapshot_id="native-continuation",
            broker_holding=8,broker_orderable=8,verified_fresh_custody=True))
        before=self.snapshot()
        self.assertEqual("SEMANTIC_CLAIM_BLOCKED",g.reserve_sell(scope=self.scope,identity=self.ident,symbol="000001",
            attempt_id="retry",client_order_key="retry-key",qty=8,writer_term=1,custody_snapshot_id="native-continuation",verified_fresh_custody=True).status)
        self.assertEqual(before,self.snapshot());self.assertEqual(1,self.count(g.attempts));self.assertEqual("APPLIED",self.inbox.drain(p))
        print("V4_KR_CURRENT_NATIVE_CONTINUATION",dict(actual_prior_partial=72,original_gross="1800010",corrupt_cancel_denied=True,
            existing_positive_retry_blocked=True,historical_applied=True,same_economics=True,duplicate=0),flush=True)

import test_kr_unarmed_tp_rearm as retry_fixture
class KRCurrentNativeNoSendRetry(unittest.TestCase):
    setUp=retry_fixture.KRUnarmedTP.setUp
    tearDown=retry_fixture.KRUnarmedTP.tearDown
    count=retry_fixture.KRUnarmedTP.count
    connect=retry_fixture.KRUnarmedTP.connect
    restart=retry_fixture.KRUnarmedTP.restart
    position=retry_fixture.KRUnarmedTP.position
    contract=retry_fixture.KRUnarmedTP.contract
    claim=retry_fixture.KRUnarmedTP.claim
    reserve=retry_fixture.KRUnarmedTP.reserve
    rows=retry_fixture.KRUnarmedTP.rows
    full=retry_fixture.KRUnarmedTP.full
    refresh=retry_fixture.KRUnarmedTP.refresh
    old=retry_fixture.KRUnarmedTP.old
    time_out=retry_fixture.KRUnarmedTP.time_out
    original_fill=retry_fixture.KRUnarmedTP.original_fill
    prior=retry_fixture.KRUnarmedTP.prior
    retry=retry_fixture.KRUnarmedTP.retry
    arm=retry_fixture.KRUnarmedTP.arm
    symbol="005930"
    def test_real_no_send_retry_and_prior_contradictions(self):
        from trader.compact_core_v4.kr_sell_native_amount import NativeKRSellBook,raw_rows_digest
        prior_baseline=os.getenv("CC_V4_KR_PRIOR_CONFLICT_BASELINE")=="1"
        old,fresh=self.prior();retry=self.retry(fresh);self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",retry.status)
        self.original_fill(retry,2,fresh);g=self.g;odno="0000000002";qty=retry.qty
        raw=dict(pdno=self.symbol,sll_buy_dvsn_cd="01",ord_dvsn_cd="01",ord_qty=str(qty),tot_ccld_qty=str(qty),
            tot_ccld_amt=str(108*qty),avg_prvs="108",odno=odno,ord_dt=self.scope.trading_date.strftime("%Y%m%d"),
            ord_tmd=self.now.strftime("%H%M%S"),market="J",rmn_qty="0",cncl_cfrm_qty="0",rjct_qty="0")
        book=NativeKRSellBook(self.account,self.scope.epoch,self.scope.trading_date,"kis_authenticated_order_book",True,True,"fixture-book",1,(raw,),raw_rows_digest((raw,)))
        def receive():return self.rt.receipts.receive_sell(identity=retry.identity,symbol=self.symbol,attempt_id="tp2",client_key="client-tp2",broker_order_no=odno,book=book)
        d=receive();self.assertEqual("APPLIED",self.rt.receipts.drain_sell(d))
        # Real rare retry path measured separately from common single native
        # receipts; the same current source is read anew for each sample.
        from time import perf_counter_ns
        from statistics import mean,median
        from math import ceil
        samples=[];statements=[]
        def timing(conn,cur,sql,p,ctx,many):statements.append(sql.lstrip().upper())
        sa.event.listen(self.engine,"before_cursor_execute",timing)
        try:
            for _ in range(30):
                start=perf_counter_ns();self.assertEqual(d,receive());self.assertEqual("APPLIED",self.rt.receipts.drain_sell(d))
                samples.append((perf_counter_ns()-start)/1e6)
        finally:sa.event.remove(self.engine,"before_cursor_execute",timing)
        self.assertFalse(any(x.startswith(("UPDATE","INSERT","DELETE","MERGE")) for x in statements))
        print("V4_KR_RARE_RETRY_REPLAY_COST",dict(baseline=os.getenv("CC_V4_KR_RARE_COST")=="1",prior=prior_baseline,
            mean=mean(samples),p50=median(samples),p95=sorted(samples)[ceil(.95*len(samples))-1],max=max(samples),
            sql=len(statements),writes=0,duplicate=0),flush=True)
        if os.getenv("CC_V4_KR_RARE_COST")=="1":return
        with self.engine.connect() as db:
            rr=dict(db.execute(sa.select(g.receipts).where(g.receipts.c.digest==d)).mappings().one())
            app=dict(db.execute(sa.select(applications).where(applications.c.client_order_key=="client-tp2")).mappings().one())
            ev=dict(db.execute(sa.select(evidence).where(evidence.c.evidence_id==app["last_evidence_id"])).mappings().one())
            act=dict(db.execute(sa.select(g.actions).where(g.actions.c.action_key==retry.identity.action_key)).mappings().one())
            at=dict(db.execute(sa.select(g.attempts).where(g.attempts.c.attempt_id=="tp1")).mappings().one())
        cases=[
            (g.receipts,dict(rr,attempt_id="tp1",digest="f"*64),g.receipts.c.digest=="f"*64),
            (g.cancel_proofs,dict(attempt_id="tp1",market="KR",account=self.account,trade_date=self.scope.trading_date,exchange="KRX",
              cancel_order_no="old-cancel",proof_digest="old-proof",filled=0,cancelled=qty),g.cancel_proofs.c.attempt_id=="tp1"),
            (applications,dict(app,settlement_key="adverse-old-app",client_order_key="client-tp1",trading_epoch_id="other-epoch",
              applied_qty=1,applied_notional=Decimal(1),priced_qty=1,last_evidence_id=None),applications.c.settlement_key=="adverse-old-app"),
            (evidence,dict(ev,evidence_id="adverse-old-evidence",settlement_key="adverse-old-evidence-key",client_order_key="client-tp1",
              confirmed_cumulative_qty=1),evidence.c.evidence_id=="adverse-old-evidence"),
            (g.ack_bindings,dict(attempt_id="orphan-client-ack",market="KR",account=self.account,symbol=self.symbol,side="SELL",
              trade_date=self.scope.trading_date,exchange="KRX",broker_order_no="0000000801",client_key="client-tp1",proof_digest="cross-client"),g.ack_bindings.c.attempt_id=="orphan-client-ack")]
        def deny():
            if prior_baseline:self.assertEqual(d,receive())
            else:
                with self.assertRaisesRegex(SettlementConflict,"KR_CURRENT_NATIVE_RECEIVE_CLAIM_UNPROVEN"):receive()
            self.assertEqual("APPLIED",self.rt.receipts.drain_sell(d))
        for table,values,key in cases:
            with self.engine.begin() as db:db.execute(table.insert().values(**values))
            try:deny()
            finally:
                with self.engine.begin() as db:db.execute(table.delete().where(key))
            self.assertEqual(d,receive())
        with self.engine.begin() as db:
            db.execute(g.actions.insert().values(**dict(act,action_key="e"*64,lifecycle_id="other-cycle",active_attempt_id=None)))
            db.execute(g.attempts.insert().values(**dict(at,attempt_id="other-client-attempt",action_key="e"*64)))
        try:deny()
        finally:
            with self.engine.begin() as db:
                db.execute(g.attempts.delete().where(g.attempts.c.attempt_id=="other-client-attempt"))
                db.execute(g.actions.delete().where(g.actions.c.action_key=="e"*64))
        if not prior_baseline:
            with self.engine.begin() as db:
                db.execute(g.attempts.update().where(g.attempts.c.attempt_id=="tp1").values(attempt_state="CANCELLED_PARTIAL_FILL",cumulative_filled_qty=1))
                db.execute(g.reservations.update().where(g.reservations.c.attempt_id=="tp1").values(filled=1))
            try:deny()
            finally:
                with self.engine.begin() as db:
                    db.execute(g.attempts.update().where(g.attempts.c.attempt_id=="tp1").values(attempt_state=at["attempt_state"],cumulative_filled_qty=at["cumulative_filled_qty"]))
                    db.execute(g.reservations.update().where(g.reservations.c.attempt_id=="tp1").values(filled=0))
        self.restart();self.assertEqual(d,receive());self.assertEqual("APPLIED",self.rt.receipts.drain_sell(d));self.assertEqual(1,self.count(self.g.dispatch_journal))
        print("V4_KR_CURRENT_NATIVE_NO_SEND",dict(prior_false_certificates=prior_baseline,actual_retry=True,prior_conflicts=6,
            positive_prior_unproven=not prior_baseline,historical_applied=True,restored=True,duplicate=0),flush=True)


import test_kr_pb1_full_protection_scaling as scaling
class KRCurrentNativeReceiveCost(unittest.TestCase):
    setup_case=scaling.KRFullProtectionScaling.setup_case
    cleanup_case=scaling.KRFullProtectionScaling.cleanup_case
    native=scaling.KRFullProtectionScaling.native

    @unittest.skipUnless(os.getenv("CC_V4_KR_CURRENT_RECEIVE_COST")=="1","dedicated actual paired replay")
    def test_actual_native_full_current_replay_cost(self):
        from datetime import timedelta
        from statistics import mean,median
        from math import ceil
        from time import perf_counter_ns
        from trader.compact_core_v4.decision_events import Lane
        from trader.compact_core_v4.preio_fence import FakeTransport
        from trader.compact_core_v4.kr_ack_evidence import RetainedKRAck
        from trader.compact_core_v4.kr_sell_native_amount import NativeKRSellBook,raw_rows_digest
        from test_kr_session_gate import quote
        n=int(os.environ["CC_V4_KR_CURRENT_RECEIVE_LOAD"]);self.setup_case(n)
        try:
            fake=FakeTransport("lost_ack");rows=[]
            for i,symbol in enumerate(self.symbols):
                self.assertEqual(("QUEUED",),self.rt.offer_quote(quote(self.scope,symbol,self.now,94,i+1)))
                claim=self.rt.claim_next(Lane.PB1_PROTECTION,term=1).claim
                self.assertIsNotNone(claim);self.assertEqual(symbol,claim.item.event.symbol)
                out=self.rt.reserve_pb1_protection(claim,**self.native(symbol,94,i+1))
                self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",10),(out.status,out.qty))
                token=self.rt.arm_sell(identity=out.identity,symbol=symbol,attempt_id=out.attempt_id,writer_term=1,
                    custody_snapshot_id="snap",verified_fresh_quote=True)
                self.assertIsNotNone(token)
                self.assertEqual("FAKE_ACK_LOST",self.rt.dispatch_sell_fake(token,fake,verified_fresh_quote=True))
                self.assertEqual("PERMIT_INVALID_OR_SPENT",self.rt.dispatch_sell_fake(token,fake,verified_fresh_quote=True))
                with self.engine.connect() as db:
                    j=db.execute(sa.select(self.g.dispatch_journal).where(
                        self.g.dispatch_journal.c.attempt_id==out.attempt_id)).mappings().one()
                odno=f"{1000+i:010d}";client=f"client-{symbol}-{i+1}"
                receipt=RetainedKRAck("ORIGINAL_SUBMIT_RECEIPT",True,j["kr_native_intent"],j["token_digest"],
                    self.now+timedelta(seconds=1),{"rt_cd":"0","output":{"ODNO":odno}})
                self.assertEqual("ACK_BOUND_NO_DISPATCH",self.rt.receipts.bind_sell_ack(identity=out.identity,symbol=symbol,
                    attempt_id=out.attempt_id,client_key=client,receipt=receipt))
                def book(qty,gross):
                    raw=dict(pdno=symbol,sll_buy_dvsn_cd="01",ord_dvsn_cd="01",ord_qty="10",
                        tot_ccld_qty=str(qty),tot_ccld_amt=str(gross),avg_prvs=str(round(Decimal(gross)/qty)),
                        odno=odno,ord_dt=self.scope.trading_date.strftime("%Y%m%d"),ord_tmd=self.now.strftime("%H%M%S"),
                        market="J",rmn_qty=str(10-qty),cncl_cfrm_qty="0",rjct_qty="0")
                    return NativeKRSellBook(self.account,self.scope.epoch,self.scope.trading_date,
                        "kis_authenticated_order_book",True,True,"cost-native",1,(raw,),raw_rows_digest((raw,)))
                args=dict(identity=out.identity,symbol=symbol,attempt_id=out.attempt_id,client_key=client,broker_order_no=odno)
                p=self.rt.receipts.receive_sell(book=book(4,377),**args)
                self.assertEqual("APPLIED",self.rt.receipts.drain_sell(p))
                full=book(10,943);d=self.rt.receipts.receive_sell(book=full,**args)
                self.assertEqual("APPLIED",self.rt.receipts.drain_sell(d));rows.append((args,full,d))
            self.assertEqual(n,len(fake.requests))
            def snapshot():
                tables=(self.g.custody,self.g.reservations,self.g.actions,self.g.attempts,self.g.receipts,applications,evidence,self.buy.cash)
                with self.engine.connect() as db:
                    return {t.name:tuple(sorted(repr(dict(x)) for x in db.execute(sa.select(t)).mappings())) for t in tables}
            prior=snapshot();counts=[];times=[]
            def trace(conn,cursor,sql,p,ctx,m):counts.append(sql.lstrip().upper())
            for k in range(32):
                if k==2:sa.event.listen(self.engine,"before_cursor_execute",trace)
                start=perf_counter_ns()
                try:
                    for args,full,d in rows:
                        self.assertEqual(d,self.rt.receipts.receive_sell(book=full,**args))
                        self.assertEqual("APPLIED",self.rt.receipts.drain_sell(d))
                finally:
                    if k==31:sa.event.remove(self.engine,"before_cursor_execute",trace)
                if k>=2:times.append((perf_counter_ns()-start)/1e6)
            self.assertEqual(prior,snapshot())
            self.assertFalse(any(x.startswith(("INSERT","UPDATE","DELETE","MERGE")) for x in counts))
            self.assertEqual(30,len(times))
            print("V4_KR_CURRENT_RAW_REPLAY_COST",dict(n=n,baseline=os.getenv("CC_V4_KR_CURRENT_RECEIVE_BASELINE")=="1",
                mean=mean(times),p50=median(times),p95=sorted(times)[ceil(.95*len(times))-1],max=max(times),
                sql=len(counts),writes=0,actual_fake_orders=n,duplicate=0),flush=True)
        finally:self.cleanup_case()
