"""Native original KR ACK then partial/final exact SELL, no live broker."""
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
import unittest
import sqlalchemy as sa

from trader.compact_core_v4.kr_ack_evidence import RetainedKRAck,KRHistoricalAckBundle,amendment_history_digest
from trader.compact_core_v4.kr_sell_native_amount import NativeKRSellBook,raw_rows_digest
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.settlement.core import SettlementConflict,ExactKRCumulativeSellObservation
from trader.settlement.schema import metadata,applications,evidence
from test_kr_session_gate import at
import test_kr_session_runtime as runtime_fixture


class KRReceiptRuntimeTest(unittest.TestCase):
    setUp=runtime_fixture.KRRuntimeProtection.setUp
    count=runtime_fixture.KRRuntimeProtection.count
    connect=runtime_fixture.KRRuntimeProtection.connect
    restart=runtime_fixture.KRRuntimeProtection.restart
    position=runtime_fixture.KRRuntimeProtection.position
    contract=runtime_fixture.KRRuntimeProtection.contract
    claim=runtime_fixture.KRRuntimeProtection.claim
    reserve=runtime_fixture.KRRuntimeProtection.reserve
    arm=runtime_fixture.KRRuntimeProtection.arm
    def tearDown(self):
        metadata.drop_all(self.engine)
        runtime_fixture.KRRuntimeProtection.tearDown(self)
    def pending(self,*,arm=True,send=True):
        metadata.drop_all(self.engine);metadata.create_all(self.engine)
        self.now=at(12,57)
        self.symbol="005930";self.odno="0000000321"
        c=self.claim(self.symbol,108)
        out=self.reserve(c,"tp");self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",out.status)
        self.ident=out.identity;self.qty=out.qty;self.out=out
        self.t=FakeTransport("lost_ack")
        if not arm:return
        token=self.arm(out,self.symbol);self.assertIsNotNone(token);self.token=token
        if send:self.assertEqual("FAKE_ACK_LOST",self.rt.dispatch_sell_fake(token,self.t,verified_fresh_quote=True))
        with self.engine.connect() as db:j=db.execute(sa.select(self.g.dispatch_journal).where(self.g.dispatch_journal.c.attempt_id=="tp")).mappings().one()
        self.ack=RetainedKRAck("ORIGINAL_SUBMIT_RECEIPT",True,j["kr_native_intent"],j["token_digest"],
            self.now+timedelta(seconds=1),{"rt_cd":"0","output":{"ODNO":self.odno}})
        self.raw=dict(pdno=self.symbol,sll_buy_dvsn_cd="01",ord_dvsn_cd="01",ord_qty=str(self.qty),
            tot_ccld_qty="1",tot_ccld_amt="108",avg_prvs="108",odno=self.odno,ord_dt=self.scope.trading_date.strftime("%Y%m%d"),
            ord_tmd="125700",market="J",rmn_qty="1",cncl_cfrm_qty="0",rjct_qty="0")
    def book(self,**changes):
        r=self.raw|changes
        return NativeKRSellBook(self.account,self.scope.epoch,self.scope.trading_date,"kis_authenticated_order_book",
            True,True,"fixture-native-page",1,(r,),raw_rows_digest((r,)))
    def bind(self,receipt=None,**changes):
        return self.rt.receipts.bind_sell_ack(**(dict(identity=self.ident,symbol=self.symbol,attempt_id="tp",client_key="client-tp",receipt=receipt or self.ack)|changes))
    def receive(self,book=None,**changes):
        return self.rt.receipts.receive_sell(**(dict(identity=self.ident,symbol=self.symbol,attempt_id="tp",client_key="client-tp",
            broker_order_no=self.odno,book=book or self.book())|changes))
    def economic(self):
        with self.engine.connect() as c:
            h=c.execute(sa.select(self.g.custody).where(self.g.custody.c.market=="KR",self.g.custody.c.symbol==self.symbol)).mappings().one()
            cash=c.execute(sa.select(self.buy.cash).where(self.buy.cash.c.market=="KR")).mappings().one()
            a=c.execute(sa.select(applications)).mappings().one_or_none()
            r=c.execute(sa.select(self.g.reservations).where(self.g.reservations.c.attempt_id=="tp")).mappings().one()
            return (h["holding"],r["filled"],r["terminal"],cash["uncertain"],cash["revision"],
                    None if a is None else (a["applied_qty"],a["applied_notional"]))

    def test_original_ack_without_full_book_then_partial_final_after_close_restart(self):
        self.pending();self.now=at(15,31);self.restart()
        self.assertEqual("ACK_BOUND_NO_DISPATCH",self.bind())
        self.assertEqual((10,0,False,False,0,None),self.economic())
        self.assertEqual("ACK_ALREADY_BOUND",self.bind())
        digest=self.receive()
        self.assertEqual(digest,self.receive(replace(self.book(),query_id="later-complete-query",pages=2)))
        self.assertEqual(1,self.count(self.g.receipts))
        self.assertEqual("APPLIED",self.rt.receipts.drain_sell(digest))
        self.assertEqual((9,1,False,True,1,(1,Decimal(108))),self.economic())
        self.restart();self.assertEqual("APPLIED",self.rt.receipts.drain_sell(digest))
        final=self.book(tot_ccld_qty="2",tot_ccld_amt="217",avg_prvs="109",rmn_qty="0")
        d=self.receive(final);self.assertEqual("APPLIED",self.rt.receipts.drain_sell(d))
        self.assertEqual((8,2,True,True,2,(2,Decimal(217))),self.economic())
        self.restart()
        self.assertEqual("APPLIED",self.rt.receipts.drain_sell(d))
        self.assertEqual("APPLIED",self.rt.receipts.drain_sell(digest))
        self.assertEqual((8,2,True,True,2,(2,Decimal(217))),self.economic())
        self.assertEqual(2,self.count(evidence))
        bundle=KRHistoricalAckBundle(self.ack,final,True,(),amendment_history_digest(()))
        self.assertEqual("ACK_ALREADY_BOUND",self.rt.receipts.recover_sell_ack(identity=self.ident,symbol=self.symbol,
            attempt_id="tp",client_key="client-tp",bundle=bundle))
        self.assertEqual(1,self.count(self.g.ack_bindings));self.assertEqual(["tp"],self.t.requests)
        self.assertIsNone(self.arm(self.out,self.symbol))

    def test_restart_discovers_pending_receipts_in_quantity_order_without_digest_memory(self):
        self.pending(); self.bind()
        final=self.receive(self.book(tot_ccld_qty="2",tot_ccld_amt="217",avg_prvs="109",rmn_qty="0"))
        partial=self.receive()
        self.now=at(15,31); self.restart()
        before=self.economic()
        page=self.rt.receipts.discover_pending()
        self.assertEqual(before,self.economic())
        self.assertEqual(("tp",),tuple(a.attempt_id for a in page.attempts))
        self.assertEqual("READY_FOR_REVALIDATION",page.attempts[0].status)
        self.assertEqual((partial,final),tuple(r.digest for r in page.attempts[0].receipts))
        from trader.compact_core_v4.receipt_recovery import drain_pending_receipts
        first=drain_pending_receipts(self.rt.receipts,max_drains=1)
        self.assertEqual(((partial,"APPLIED"),),first.attempts[0].results)
        self.assertEqual("DEFERRED_RECEIPT_LIMIT",first.attempts[0].status)
        self.assertTrue(first.limit_reached)
        self.assertIsNone(first.next_cursor)
        self.assertEqual((9,1,False,True,1,(1,Decimal(108))),self.economic())
        self.restart()
        # A fresh scan after restart never requires the previous digest.
        done=drain_pending_receipts(self.rt.receipts,cursor=first.next_cursor,max_drains=1)
        self.assertEqual(((final,"APPLIED"),),done.attempts[0].results)
        self.assertEqual("APPLIED",done.attempts[0].status)
        self.assertFalse(done.limit_reached)
        self.restart()
        self.assertEqual((),drain_pending_receipts(self.rt.receipts).attempts)
        self.assertEqual((8,2,True,True,2,(2,Decimal(217))),self.economic())
        self.assertEqual(2,self.count(evidence))
        self.assertEqual(["tp"],self.t.requests)

    def test_pending_discovery_bounds_and_preserves_review_debt(self):
        from trader.compact_core_v4.settlement_inbox import _digest
        from trader.compact_core_v4.receipt_recovery import discover_pending_receipts
        self.pending();self.bind()
        self.receive();self.receive(self.book(tot_ccld_qty="2",tot_ccld_amt="217",avg_prvs="109",rmn_qty="0"))
        with self.engine.begin() as c:
            row=dict(c.execute(sa.select(self.g.receipts).where(self.g.receipts.c.attempt_id=="tp").limit(1)).mappings().one())
            def clone(attempt,state="PENDING",*,body_changes=None,obs_changes=None,other=None,corrupt=False):
                body=row["body"]|{"attempt_id":attempt}|(body_changes or {})
                body=body|{"observation":body["observation"]|(obs_changes or {})}
                digest=_digest(body) if not corrupt else "f"*64
                c.execute(self.g.receipts.insert().values(**(row|dict(attempt_id=attempt,body=body,digest=digest,state=state)|(other or {}))))
            clone("01-conflict","CONFLICT")
            clone("02-historical",body_changes={"identity":row["body"]["identity"]|{"trade_date":"2026-12-23"}})
            clone("03-invalid",corrupt=True)
            clone("04-ambiguous",obs_changes={"evidence_digest":"one"})
            clone("04-ambiguous",obs_changes={"evidence_digest":"two"})
            clone("05-other-account",other={"account":"other-account"})
            clone("06-other-market",other={"market":"US"})
            clone("07-applied","APPLIED")
        before=self.economic();count=self.count(self.g.receipts)
        page=self.rt.receipts.discover_pending(attempt_limit=2,receipt_limit=1)
        self.assertEqual(["REVIEW_CONFLICT","REVIEW_HISTORICAL_SCOPE"],[a.status for a in page.attempts])
        with self.assertRaisesRegex(ValueError,"cursor scope"):
            discover_pending_receipts(self.g,replace(self.scope,epoch="new"),cursor=page.next_cursor)
        page=self.rt.receipts.discover_pending(cursor=page.next_cursor,attempt_limit=2,receipt_limit=1)
        self.assertEqual(["REVIEW_INVALID_RECEIPT","REVIEW_RECEIPT_LIMIT"],[a.status for a in page.attempts])
        self.assertTrue(all(not a.receipts for a in page.attempts))
        last=self.rt.receipts.discover_pending(cursor=page.next_cursor,attempt_limit=2,receipt_limit=4)
        self.assertEqual(["tp"],[a.attempt_id for a in last.attempts]);self.assertIsNone(last.next_cursor)
        all_attempts=self.rt.receipts.discover_pending(attempt_limit=8,receipt_limit=4)
        self.assertEqual(["REVIEW_CONFLICT","REVIEW_HISTORICAL_SCOPE","REVIEW_INVALID_RECEIPT",
                          "REVIEW_AMBIGUOUS_CUMULATIVE","READY_FOR_REVALIDATION"],[a.status for a in all_attempts.attempts])
        self.assertTrue(all(not a.receipts for a in all_attempts.attempts[:-1]))
        self.assertEqual(count,self.count(self.g.receipts)); self.assertEqual(before,self.economic())
        self.assertEqual(["tp"],self.t.requests)
        for limits in ({"attempt_limit":0},{"attempt_limit":33},{"receipt_limit":129},{"receipt_limit":True}):
            with self.assertRaises(ValueError):self.rt.receipts.discover_pending(**limits)

    def _second_pending_sell(self):
        symbol="086280";attempt="zz-next";odno="0000000322"
        c=self.claim(symbol,108);out=self.reserve(c,attempt)
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",out.status)
        token=self.arm(out,symbol);self.assertIsNotNone(token)
        fake=FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",self.rt.dispatch_sell_fake(token,fake,verified_fresh_quote=True))
        with self.engine.connect() as db:
            j=db.execute(sa.select(self.g.dispatch_journal).where(self.g.dispatch_journal.c.attempt_id==attempt)).mappings().one()
        ack=RetainedKRAck("ORIGINAL_SUBMIT_RECEIPT",True,j["kr_native_intent"],j["token_digest"],
            self.now+timedelta(seconds=1),{"rt_cd":"0","output":{"ODNO":odno}})
        self.assertEqual("ACK_BOUND_NO_DISPATCH",self.rt.receipts.bind_sell_ack(identity=out.identity,
            symbol=symbol,attempt_id=attempt,client_key="client-"+attempt,receipt=ack))
        digest=self.rt.receipts.receive_sell(identity=out.identity,symbol=symbol,attempt_id=attempt,
            client_key="client-"+attempt,broker_order_no=odno,book=self.book(pdno=symbol,odno=odno,ord_qty=str(out.qty)))
        return digest,fake

    def _receipt_progress(self):
        with self.engine.connect() as c:
            receipts=dict(c.execute(sa.select(self.g.receipts.c.attempt_id,self.g.receipts.c.state)).all())
            holdings=dict(c.execute(sa.select(self.g.custody.c.symbol,self.g.custody.c.holding)
                .where(self.g.custody.c.market=="KR",self.g.custody.c.symbol.in_(("005930","086280")))).all())
            cash=c.execute(sa.select(self.buy.cash.c.revision).where(self.buy.cash.c.market=="KR")).scalar_one()
            return receipts,holdings,cash,self.count(evidence),self.count(applications)

    def test_worker_defers_only_lock_unavailable_then_continues_and_replays(self):
        from trader.compact_core_v4.receipt_recovery import drain_pending_receipts
        self.pending();self.bind();first=self.receive();second,fake=self._second_pending_sell()
        class LockUnavailable(Exception):
            pgcode="55P03"
        def fail(conn,cursor,stmt,params,context,many):
            # Failure at #745's atomic receipt acknowledgement, after the new
            # economic delta has been staged but BEFORE it can commit.
            if stmt.startswith("UPDATE cc_v4_iso_fill_receipt") and first in str(params):
                raise sa.exc.OperationalError(stmt,params,LockUnavailable(),connection_invalidated=False)
        sa.event.listen(self.engine,"before_cursor_execute",fail)
        try:
            page=drain_pending_receipts(self.rt.receipts,current_only=True)
        finally:sa.event.remove(self.engine,"before_cursor_execute",fail)
        self.assertEqual(["DEFERRED_LOCK_CONTENTION","APPLIED"],[a.status for a in page.attempts])
        self.assertEqual(((first,"DEFERRED_LOCK_CONTENTION"),),page.attempts[0].results)
        self.assertEqual(((second,"APPLIED"),),page.attempts[1].results)
        self.assertEqual(({"tp":"PENDING","zz-next":"APPLIED"},{"005930":10,"086280":9},1,1,1),self._receipt_progress())
        self.restart()
        done=drain_pending_receipts(self.rt.receipts,current_only=True)
        self.assertEqual(((first,"APPLIED"),),done.attempts[0].results)
        self.assertEqual(({"tp":"APPLIED","zz-next":"APPLIED"},{"005930":9,"086280":9},2,2,2),self._receipt_progress())
        self.assertEqual((),drain_pending_receipts(self.rt.receipts,current_only=True).attempts)
        self.assertEqual(["tp"],self.t.requests);self.assertEqual(["zz-next"],fake.requests)

    def test_receipt_worker_lock_budget_rejects_invalid_limits(self):
        from trader.compact_core_v4.receipt_recovery import drain_pending_receipts
        self.pending();self.bind();self.receive();before=self._receipt_progress()
        for value in (None,False,0,5001,1.5):
            with self.assertRaisesRegex(ValueError,"lock wait"):
                drain_pending_receipts(self.rt.receipts,lock_timeout_ms=value)
        self.assertEqual(before,self._receipt_progress())

    def test_worker_does_not_swallow_admin_cancel_or_disconnect(self):
        from trader.compact_core_v4.receipt_recovery import drain_pending_receipts
        self.pending();self.bind();self.receive();before=self._receipt_progress()
        for pgcode,invalidated in (("57014",False),("08006",True),("55P03",True)):
            class Failure(Exception):
                pass
            e=Failure();e.pgcode=pgcode
            def fail(conn,cursor,stmt,params,context,many):
                if stmt.startswith("UPDATE cc_v4_iso_fill_receipt"):
                    raise sa.exc.OperationalError(stmt,params,e,connection_invalidated=invalidated)
            sa.event.listen(self.engine,"before_cursor_execute",fail)
            try:
                with self.assertRaises(sa.exc.OperationalError):
                    drain_pending_receipts(self.rt.receipts,current_only=True)
            finally:sa.event.remove(self.engine,"before_cursor_execute",fail)
            self.assertEqual(before,self._receipt_progress())

    def test_real_pg_receipt_lock_rolls_back_without_blocking_other_attempt(self):
        if self.engine.dialect.name!="postgresql":self.skipTest("isolated PostgreSQL row lock test")
        from trader.compact_core_v4.receipt_recovery import drain_pending_receipts
        from time import monotonic
        from trader.compact_core_v4.recovery_budget import receipt_lock_config
        # Existing tighter timeout wins, and SET LOCAL never leaks to the pool.
        with self.engine.connect() as c:
            original=c.execute(sa.text("SHOW lock_timeout")).scalar_one()
            c.execute(sa.text("SET LOCAL lock_timeout='40ms'"))
            receipt_lock_config(100)(c)
            self.assertEqual("40ms",c.execute(sa.text("SHOW lock_timeout")).scalar_one())
            c.rollback()
            self.assertEqual(original,c.execute(sa.text("SHOW lock_timeout")).scalar_one())
        self.pending();self.bind();first=self.receive();second,fake=self._second_pending_sell()
        with self.engine.begin() as holder:
            holder.execute(sa.select(self.g.receipts.c.digest).where(self.g.receipts.c.digest==first).with_for_update()).one()
            start=monotonic()
            page=drain_pending_receipts(self.rt.receipts,current_only=True,lock_timeout_ms=100)
            elapsed=monotonic()-start
            self.assertLess(elapsed,5)
            self.assertEqual(["DEFERRED_LOCK_CONTENTION","APPLIED"],[a.status for a in page.attempts])
            self.assertEqual(({"tp":"PENDING","zz-next":"APPLIED"},{"005930":10,"086280":9},1,1,1),self._receipt_progress())
        self.restart()
        done=drain_pending_receipts(self.rt.receipts,current_only=True,lock_timeout_ms=100)
        self.assertEqual(((first,"APPLIED"),),done.attempts[0].results)
        self.assertEqual(({"tp":"APPLIED","zz-next":"APPLIED"},{"005930":9,"086280":9},2,2,2),self._receipt_progress())
        self.assertEqual(["tp"],self.t.requests);self.assertEqual(["zz-next"],fake.requests)
        print(f"V4_RECEIPT_LOCK_DEFER elapsed_s={elapsed:.3f} duplicate_sends=0")

    def test_current_worker_not_starved_by_historical_prefix(self):
        from trader.compact_core_v4.settlement_inbox import _digest
        from trader.compact_core_v4.receipt_recovery import drain_pending_receipts
        self.pending(); self.bind()
        partial=self.receive()
        final=self.receive(self.book(tot_ccld_qty="2",tot_ccld_amt="217",avg_prvs="109",rmn_qty="0"))
        r=self.g.receipts
        with self.engine.begin() as c:
            seed=dict(c.execute(sa.select(r).where(r.c.digest==partial)).mappings().one())
            for i in range(32):
                attempt=f"historical-{i:02d}"
                body=seed["body"]|{"attempt_id":attempt}
                body=body|{"identity":body["identity"]|{"trade_date":"2026-12-23"}}
                c.execute(r.insert().values(**(seed|{"attempt_id":attempt,"body":body,"digest":_digest(body)})))
        before=self.economic()
        self.restart()
        audit=self.rt.receipts.discover_pending(attempt_limit=4)
        self.assertEqual(["REVIEW_HISTORICAL_SCOPE"]*4,[a.status for a in audit.attempts])
        self.assertEqual(before,self.economic())
        # Measure work pages, not SQL wall latency. The current attempt
        # previously appeared only after scanning eight historical pages.
        def pages_until_current(current_only):
            cursor=None; pages=0; selects=[]
            def count_queries(conn,cur,stmt,params,context,many):
                if stmt.lstrip().upper().startswith("SELECT"):selects.append(stmt)
            sa.event.listen(self.engine,"before_cursor_execute",count_queries)
            try:
                while True:
                    p=self.rt.receipts.discover_pending(cursor=cursor,attempt_limit=4,current_only=current_only)
                    pages+=1
                    if any(a.attempt_id=="tp" for a in p.attempts):break
                    cursor=p.next_cursor
                    self.assertIsNotNone(cursor)
            finally:sa.event.remove(self.engine,"before_cursor_execute",count_queries)
            return pages,len(selects)
        self.assertEqual((9,18),pages_until_current(False))
        self.assertEqual((1,2),pages_until_current(True))
        self.assertEqual(before,self.economic())
        with self.assertRaisesRegex(ValueError,"cursor"):
            self.rt.receipts.discover_pending(cursor=audit.next_cursor,current_only=True)
        page=drain_pending_receipts(self.rt.receipts,attempt_limit=4,max_drains=1,current_only=True)
        self.assertEqual(("tp","DEFERRED_RECEIPT_LIMIT"),(page.attempts[0].attempt_id,page.attempts[0].status))
        self.assertEqual(((partial,"APPLIED"),),page.attempts[0].results)
        self.restart()
        done=drain_pending_receipts(self.rt.receipts,cursor=page.next_cursor,current_only=True)
        self.assertEqual(((final,"APPLIED"),),done.attempts[0].results)
        self.assertEqual((8,2,True,True,2,(2,Decimal(217))),self.economic())
        self.assertEqual((),drain_pending_receipts(self.rt.receipts,current_only=True).attempts)
        # Full audit still sees every historical obligation, unchanged.
        cursor=None; reviewed=[]
        while True:
            audit=self.rt.receipts.discover_pending(cursor=cursor,attempt_limit=4)
            reviewed.extend(audit.attempts)
            cursor=audit.next_cursor
            if cursor is None:break
        self.assertEqual(32,len(reviewed))
        self.assertTrue(all(a.status=="REVIEW_HISTORICAL_SCOPE" for a in reviewed))
        self.assertEqual(34,self.count(self.g.receipts))
        self.assertEqual(2,self.count(evidence));self.assertEqual(["tp"],self.t.requests)

    def test_current_selector_reviews_all_rows_of_mixed_attempt_and_isolates_cursor(self):
        from trader.compact_core_v4.settlement_inbox import _digest
        from trader.compact_core_v4.receipt_recovery import drain_pending_receipts
        self.pending();self.bind();d=self.receive()
        r=self.g.receipts
        with self.engine.begin() as c:
            seed=dict(c.execute(sa.select(r).where(r.c.digest==d)).mappings().one())
            old=seed["body"]|{"identity":seed["body"]["identity"]|{"trade_date":"2026-12-23"}}
            c.execute(r.insert().values(**(seed|{"body":old,"digest":_digest(old)})))
            # A second current attempt is only a candidate, not authority.
            body=seed["body"]|{"attempt_id":"zz-unlinked"}
            c.execute(r.insert().values(**(seed|{"attempt_id":"zz-unlinked","body":body,"digest":_digest(body)})))
        before=self.economic()
        page=drain_pending_receipts(self.rt.receipts,attempt_limit=1,current_only=True)
        self.assertEqual("REVIEW_HISTORICAL_SCOPE",page.attempts[0].status)
        self.assertIsNotNone(page.next_cursor)
        with self.assertRaisesRegex(ValueError,"cursor"):
            self.rt.receipts.discover_pending(cursor=page.next_cursor)
        second=drain_pending_receipts(self.rt.receipts,cursor=page.next_cursor,current_only=True)
        self.assertEqual("REVIEW_SETTLEMENT_CONFLICT",second.attempts[0].status)
        self.assertEqual(before,self.economic());self.assertEqual(["tp"],self.t.requests)

    def test_pending_page_batch_reads_remain_bounded_at_32_attempts(self):
        from trader.compact_core_v4.settlement_inbox import _digest
        self.pending(); self.bind(); self.receive()
        r=self.g.receipts
        with self.engine.begin() as c:
            seed=dict(c.execute(sa.select(r).where(r.c.attempt_id=="tp")).mappings().one())
            rows=[]
            for i in range(32):
                attempt=f"batch-{i:02d}"
                for j in range(4 if i==0 else 1):
                    body=seed["body"]|{"attempt_id":attempt}
                    body=body|{"observation":body["observation"]|{"evidence_digest":f"proof-{i}-{j}"}}
                    rows.append(seed|{"attempt_id":attempt,"body":body,"digest":_digest(body)})
            for market,account,attempt in (("US",self.account,"batch-00"),("KR","other-account","batch-00")):
                body=seed["body"]|{"attempt_id":attempt}
                body=body|{"observation":body["observation"]|{"evidence_digest":market+account}}
                rows.append(seed|{"market":market,"account":account,"attempt_id":attempt,
                                  "body":body,"digest":_digest(body)})
            c.execute(r.insert(),rows)
        before=self.economic()
        def measured(**kwargs):
            queries=[]
            def count_queries(conn,cursor,statement,parameters,context,executemany):
                if statement.lstrip().upper().startswith("SELECT"):
                    queries.append(statement)
            sa.event.listen(self.engine,"before_cursor_execute",count_queries)
            try:
                page=self.rt.receipts.discover_pending(**kwargs)
            finally:
                sa.event.remove(self.engine,"before_cursor_execute",count_queries)
            return page,len(queries)
        page,n=measured(attempt_limit=32,receipt_limit=2)
        self.assertEqual(32,len(page.attempts))
        self.assertEqual("REVIEW_RECEIPT_LIMIT",page.attempts[0].status)
        self.assertEqual((),page.attempts[0].receipts)
        self.assertTrue(all(a.status=="READY_FOR_REVALIDATION" for a in page.attempts[1:]))
        self.assertEqual("batch-31",page.next_cursor.after_attempt)
        self.assertEqual(2,n,"one bounded ID query plus one bounded row batch")
        tail,n=measured(cursor=page.next_cursor,attempt_limit=32,receipt_limit=2)
        self.assertEqual(("tp",),tuple(a.attempt_id for a in tail.attempts))
        self.assertIsNone(tail.next_cursor)
        self.assertEqual(2,n)
        self.assertEqual(before,self.economic())
        self.assertEqual(["tp"],self.t.requests)

    def test_native_receipt_settles_during_balance_circuit_without_new_send(self):
        from trader.compact_core_v4.balance_poll import BalanceCircuitWitness
        from trader.compact_core_v4.recovery_sources import OriginalBalance,CustodyRow,balance_rows_digest
        self.pending(); start=self.now; calls=[]
        def source(scope):
            calls.append(self.now)
            if len(calls)==1:
                return BalanceCircuitWitness(scope,self.now,self.now+timedelta(seconds=56),
                    "GET /uapi/domestic-stock/v1/trading/inquire-balance")
            rows=(CustodyRow("005930",8,8),CustodyRow("086280",10,10))
            return OriginalBalance("KR",self.account,scope.epoch,scope.trading_date,self.now,
                "kis_authenticated_balance",True,True,True,rows,balance_rows_digest(rows))
        self.assertEqual("BALANCE_SOURCE_CIRCUIT_OPEN",self.rt.poll_balance_source(read_balance=source).status)
        self.now=start+timedelta(seconds=10); self.restart()
        self.assertEqual("ACK_BOUND_NO_DISPATCH",self.bind())
        partial=self.receive()
        self.assertEqual("APPLIED",self.rt.receipts.drain_sell(partial))
        self.now=start+timedelta(seconds=20)
        self.assertEqual("BALANCE_RETRY_DEFERRED",self.rt.poll_balance_source(read_balance=source).status)
        final=self.receive(self.book(tot_ccld_qty="2",tot_ccld_amt="217",avg_prvs="109",rmn_qty="0"))
        self.assertEqual("APPLIED",self.rt.receipts.drain_sell(final))
        self.restart()
        for _ in range(3):
            self.assertEqual("APPLIED",self.rt.receipts.drain_sell(final))
            self.assertEqual("APPLIED",self.rt.receipts.drain_sell(partial))
        self.assertEqual((8,2,True,True,2,(2,Decimal(217))),self.economic())
        self.assertEqual(2,self.count(evidence))
        self.assertEqual(["tp"],self.t.requests)
        self.assertEqual([start],calls)
        self.now=start+timedelta(seconds=56)
        result=self.rt.refresh_pb1_balance_source(read_balance=source)
        self.assertEqual("BALANCE_SOURCE_VERIFIED",result.source_status)
        self.assertEqual([start,self.now],calls)
        stop=self.reserve(self.claim("086280",94),"fresh-after-circuit",
            custody_snapshot_id=dict(result.snapshots)["086280"])
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",stop.status)
        permit=self.arm(stop,"086280",custody_snapshot_id=dict(result.snapshots)["086280"])
        self.assertIsNotNone(permit)
        transport=FakeTransport()
        self.assertEqual("FAKE_ACK_OBSERVED",self.rt.dispatch_sell_fake(permit,transport,verified_fresh_quote=True))
        self.assertEqual("PERMIT_INVALID_OR_SPENT",self.rt.dispatch_sell_fake(permit,transport,verified_fresh_quote=True))
        self.assertEqual(["fresh-after-circuit"],transport.requests)

    def test_native_kr_sell_cash_and_official_close_review(self):
        from trader.compact_core_v4.close_review import FinalBrokerSnapshot,FinalBrokerHolding
        from trader.compact_core_v4.close_order_review import FinalOrderSnapshot,FinalOrder
        from trader.compact_core_v4.us_sell_cash_refresh import KRSellCashProof,USSellCashProof
        self.pending();self.bind()
        self.assertEqual("APPLIED",self.rt.receipts.drain_sell(self.receive()))
        final=self.book(tot_ccld_qty="2",tot_ccld_amt="217",avg_prvs="109",rmn_qty="0")
        self.assertEqual("APPLIED",self.rt.receipts.drain_sell(self.receive(final)))
        self.now=at(15,31);self.restart()
        with self.engine.connect() as c:
            h=c.execute(sa.select(self.g.custody).where(self.g.custody.c.market=="KR",self.g.custody.c.symbol==self.symbol)).mappings().one()
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",self.rt.refresh_custody(symbol=self.symbol,
            expected_revision=h["revision"],previous_snapshot_id="snap",new_snapshot_id="post-sell",
            broker_holding=8,broker_orderable=8,verified_fresh_custody=True))
        broker=FinalBrokerSnapshot(self.scope,self.now,"a"*64,True,True,"KRW",Decimal(316),
            (FinalBrokerHolding("005930",8,8),FinalBrokerHolding("086280",10,10),FinalBrokerHolding("122630",66,66)))
        orders=FinalOrderSnapshot(self.scope,self.now,"b"*64,True,(
            FinalOrder("005930","KRX",self.odno,"SELL",2,2,0,0,Decimal(217)),))
        proof=KRSellCashProof(self.scope,"cash","sell-cash",2,1,orders,broker)
        holdings=frozenset({"005930","086280","122630"})
        before=self.rt.review_close(expected_holdings=holdings,day_exit_symbols=frozenset(),broker_snapshot=broker,original_orders=orders)
        self.assertEqual("REVIEW_REQUIRED",before.state)
        self.assertIn("FINAL_BROKER_CASH_MISMATCH",before.global_reasons)
        self.assertEqual("SELL_CASH_PROOF_UNPROVEN",self.rt.refresh_sell_cash(USSellCashProof(
            self.scope,"cash","sell-cash",2,1,orders,broker)))
        self.assertEqual("SELL_CASH_ORIGINAL_ORDER_MISMATCH",self.rt.refresh_sell_cash(replace(proof,
            original_orders=replace(orders,orders=(replace(orders.orders[0],notional=Decimal(218)),)))))
        self.assertEqual("SELL_CASH_CUSTODY_MISMATCH",self.rt.refresh_sell_cash(replace(proof,
            broker_snapshot=replace(broker,holdings=broker.holdings[:2]))))
        self.assertEqual("SELL_CASH_REFRESHED_NO_ORDER_AUTHORITY",self.rt.refresh_sell_cash(proof))
        self.restart()
        self.assertEqual("SELL_CASH_ALREADY_APPLIED",self.rt.refresh_sell_cash(proof))
        self.assertEqual("ISOLATED_FULL_CLOSE_COMPARISON_CLEAR",self.rt.review_close(
            expected_holdings=holdings,day_exit_symbols=frozenset(),broker_snapshot=broker,original_orders=orders).state)
        self.now=at(15,29)
        self.assertEqual("REVIEW_REQUIRED",self.rt.review_close(expected_holdings=holdings,day_exit_symbols=frozenset(),
            broker_snapshot=replace(broker,observed_at=self.now),original_orders=replace(orders,observed_at=self.now)).state)
        with self.engine.connect() as c:
            cash=c.execute(sa.select(self.buy.cash).where(self.buy.cash.c.market=="KR")).mappings().one()
        self.assertEqual(316_000_000,cash["spendable_micros"]);self.assertEqual(1,self.count(self.buy.sell_cash_refreshes))

    def test_before_arm_no_ack_or_receipt_even_matching_fields(self):
        self.pending(arm=False)
        with self.assertRaisesRegex(SettlementConflict,"KR_RECEIPT_LINKED_POSSIBLE_SEND_UNPROVEN"):
            self.rt.receipts.bind_sell_ack(identity=self.ident,symbol=self.symbol,attempt_id="tp",client_key="client-tp",receipt=None)
        self.assertEqual(0,self.count(self.g.ack_bindings));self.assertEqual((10,0,False,False,0,None),self.economic())

    def test_no_synthetic_or_wrong_token_or_generic_ack(self):
        self.pending()
        for a in (replace(self.ack,dispatch_token_digest="a"*64),
                  replace(self.ack,response={"rt_cd":"0","output":{"ODNO":self.odno,"_stub":True}}),
                  replace(self.ack,source="BALANCE_MATCH"),
                  replace(self.ack,intent=self.ack.intent|{"portfolio_epoch_id":"other"}),
                  replace(self.ack,received_at=self.now-timedelta(seconds=1))):
            with self.assertRaises(SettlementConflict):self.bind(a)
        with self.assertRaisesRegex(SettlementConflict,"KR_RETAINED_ORIGINAL_ACK_REQUIRED"):
            self.rt.receipts.sell.bind_ack(identity=self.ident,symbol=self.symbol,attempt_id="tp",client_key="client-tp",
                broker_order_no=self.odno,exchange="KRX",proof_digest="guess",authoritative_ack=True)
        self.assertEqual(0,self.count(self.g.ack_bindings));self.assertEqual((10,0,False,False,0,None),self.economic())

    def test_exact_book_type_time_scope_quantity_conservation(self):
        self.pending();self.assertEqual("ACK_BOUND_NO_DISPATCH",self.bind())
        for b in (self.book(ord_dvsn_cd="00"),self.book(ord_tmd="125659"),self.book(ord_tmd="125702"),
                  self.book(rmn_qty="0"),self.book(sll_buy_dvsn_cd="02"),self.book(tot_ccld_amt="108.5"),
                  replace(self.book(),complete=False),replace(self.book(),account_scope="other"),
                  self.book(odno="0000000001")):
            with self.assertRaises(SettlementConflict):self.receive(b)
        self.assertEqual(0,self.count(self.g.receipts));self.assertEqual((10,0,False,False,0,None),self.economic())

    def test_native_sell_receipt_one_snapshot_read_before_inbox(self):
        from unittest.mock import patch
        from trader.compact_core_v4 import kr_receipt_runtime as native
        self.pending(); self.bind()
        reads=[]; boundaries=[]
        def capture(conn,cursor,statement,params,context,executemany):
            if statement.lstrip().upper().startswith("SELECT"):
                reads.append(statement)
        original=native._receive_native_kr_sell_record
        def forward(*args,**kwargs):
            boundaries.append(len(reads))
            return original(*args,**kwargs)
        sa.event.listen(self.engine,"before_cursor_execute",capture)
        try:
            with patch.object(native,"_receive_native_kr_sell_record",side_effect=forward):
                partial=self.receive()
        finally:sa.event.remove(self.engine,"before_cursor_execute",capture)
        print(f"KR_NATIVE_SELL_PRE_INBOX_READS={boundaries}")
        self.assertEqual([1],boundaries)
        self.assertIn("cc_v4_iso_ack",reads[0])
        self.assertEqual("APPLIED",self.rt.receipts.drain_sell(partial))
        self.restart()
        final=self.receive(self.book(tot_ccld_qty="2",tot_ccld_amt="217",avg_prvs="109",rmn_qty="0"))
        self.assertEqual("APPLIED",self.rt.receipts.drain_sell(final))
        self.assertEqual("APPLIED",self.rt.receipts.drain_sell(final))
        self.assertEqual((8,2,True,True,2,(2,Decimal(217))),self.economic())
        self.assertEqual(["tp"],self.t.requests)

    def test_native_sell_ack_projection_rejects_each_mismatched_identity(self):
        self.pending()
        with self.assertRaisesRegex(SettlementConflict,"KR_RECEIPT_ORIGINAL_BOOK_IDENTITY_UNPROVEN"):
            self.receive()
        self.bind()
        with self.assertRaisesRegex(SettlementConflict,"KR_RECEIPT_ORIGINAL_BOOK_IDENTITY_UNPROVEN"):
            self.receive(broker_order_no="0000000001")
        ack=self.g.ack_bindings
        with self.engine.connect() as c:
            original=dict(c.execute(sa.select(ack)).mappings().one())
        for field,value in (("account","other"),("market","US"),("symbol","086280"),
                ("side","BUY"),("trade_date",self.scope.trading_date-timedelta(days=1)),
                ("client_key","other"),("broker_order_no","0000000001"),
                ("native_receipt_digest","bad"),("native_received_at","bad")):
            with self.subTest(field=field):
                with self.engine.begin() as c:
                    c.execute(ack.update().where(ack.c.attempt_id=="tp").values({field:value}))
                try:
                    with self.assertRaisesRegex(SettlementConflict,"KR_RECEIPT_ORIGINAL_BOOK_IDENTITY_UNPROVEN"):
                        self.receive()
                    self.assertEqual(0,self.count(self.g.receipts))
                    self.assertEqual((10,0,False,False,0,None),self.economic())
                finally:
                    with self.engine.begin() as c:
                        c.execute(ack.update().where(ack.c.attempt_id=="tp").values({field:original[field]}))
        self.assertEqual("APPLIED",self.rt.receipts.drain_sell(self.receive()))
        self.assertEqual((9,1,False,True,1,(1,Decimal(108))),self.economic())
        self.assertEqual(["tp"],self.t.requests)

    def test_receipt_rollback_preserves_original_cash_and_custody(self):
        self.pending();self.bind();digest=self.receive()
        def fail(c,cursor,statement,params,context,many):
            if statement.startswith("UPDATE cc_v4_iso_buy_cash"):raise RuntimeError("injected cash update failure")
        sa.event.listen(self.engine,"before_cursor_execute",fail)
        try:
            with self.assertRaisesRegex(RuntimeError,"injected"):self.rt.receipts.drain_sell(digest)
        finally:sa.event.remove(self.engine,"before_cursor_execute",fail)
        self.assertEqual((10,0,False,False,0,None),self.economic())
        self.restart()
        self.assertEqual("APPLIED",self.rt.receipts.drain_sell(digest))
        self.assertEqual((9,1,False,True,1,(1,Decimal(108))),self.economic())

    def test_applied_digest_corruption_rejected_and_ack_identity_conflict(self):
        self.pending();self.bind();digest=self.receive()
        self.assertEqual("APPLIED",self.rt.receipts.drain_sell(digest))
        with self.engine.begin() as c:
            body=c.execute(sa.select(self.g.receipts.c.body).where(self.g.receipts.c.digest==digest)).scalar_one()
            c.execute(self.g.receipts.update().where(self.g.receipts.c.digest==digest).values(body=body|{"symbol":"086280"}))
        with self.assertRaisesRegex(SettlementConflict,"KR_RECEIPT_DIGEST_SCOPE_UNPROVEN"):self.rt.receipts.drain_sell(digest)
        self.assertEqual("ACK_IDENTITY_CONFLICT_FENCED",self.bind(replace(self.ack,response={"rt_cd":"0","output":{"ODNO":"0000000322"}})))
        self.assertEqual(1,self.count(self.g.ack_bindings));self.assertEqual((9,1,False,True,1,(1,Decimal(108))),self.economic())

    def test_raw_exact_receipt_without_verified_book_cannot_be_promoted(self):
        self.pending();self.bind()
        obs=ExactKRCumulativeSellObservation("practice","KR",self.account,self.scope.epoch,"PB1",
            self.ident.lifecycle_id,"client-tp",self.scope.trading_date,"KRX",self.odno,"SELL",
            self.qty,1,"KIS_ORDER_CUMULATIVE_ACTUAL",raw_rows_digest((self.raw,)),"KRW",
            execution_price=Decimal(108),cumulative_notional=Decimal(108))
        d=self.rt.receipts.sell.receive(identity=self.ident,symbol=self.symbol,attempt_id="tp",
            observation=obs,authoritative_fill=True)
        with self.assertRaisesRegex(SettlementConflict,"KR_RECEIPT_DIGEST_SCOPE_UNPROVEN"):
            self.rt.receipts.drain_sell(d)
        with self.assertRaisesRegex(SettlementConflict,"ISOLATED_KR_BOOK_PROOF_CONFLICT"):self.receive()
        self.assertEqual((10,0,False,False,0,None),self.economic())
