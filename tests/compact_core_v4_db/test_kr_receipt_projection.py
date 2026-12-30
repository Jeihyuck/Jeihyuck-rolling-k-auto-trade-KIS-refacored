"""Actual native KR receipt recovery and unchanged full-book replays.

Baseline drain is the exact prior b914ea0a runtime method; native link
validation, economics, transport and all input evidence are identical.
All orders, books, receipts and DB records are isolated fixtures.
"""
from datetime import date,timedelta
from math import ceil
from statistics import mean,median
from time import perf_counter_ns
from types import MethodType
from unittest.mock import patch
import os
import unittest

import sqlalchemy as sa
from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.kr_ack_evidence import RetainedKRAck
from trader.compact_core_v4.kr_sell_native_amount import NativeKRSellBook,raw_rows_digest,verify_native_kr_book_proof
from trader.compact_core_v4.settlement_inbox import _digest
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.execution_state import SemanticActionIdentity
from trader.settlement.core import SettlementConflict
from trader.settlement.schema import applications,evidence
from test_kr_session_gate import quote
import test_kr_pb1_full_protection_scaling as fixture
from test_receipt_recovery_lanes import seed_debt


def original_drain_sell(self,digest,*,lock_timeout_ms=None):
    with self.engine.connect() as c:
        row=c.execute(sa.select(self.g.receipts).where(self.g.receipts.c.digest==digest,
            self.g.receipts.c.market=="KR",self.g.receipts.c.account==self.account)).mappings().one_or_none()
    if row is None:raise SettlementConflict("KR_RECEIPT_DIGEST_SCOPE_UNPROVEN")
    try:
        body=row["body"];d=dict(body["identity"]);d["trade_date"]=date.fromisoformat(d["trade_date"])
        identity=SemanticActionIdentity(**d);obs=body["observation"]
        if (_digest(body)!=digest or row["symbol"]!=body["symbol"] or row["attempt_id"]!=body["attempt_id"]
                or obs["side"]!="SELL" or obs["currency"]!="KRW" or "cumulative_notional" not in obs
                or not verify_native_kr_book_proof(row["native_kr_book_proof"],body=body)):
            raise ValueError("native exact receipt unproven")
    except (KeyError,TypeError,ValueError,AttributeError) as exc:
        raise SettlementConflict("KR_RECEIPT_DIGEST_SCOPE_UNPROVEN") from exc
    self._linked(identity=identity,symbol=row["symbol"],attempt_id=row["attempt_id"],client_key=obs["client_order_key"])
    return self.sell.drain(digest,lock_timeout_ms=lock_timeout_ms)



class NativeKRReceiptProjection(unittest.TestCase):
    setup_case=fixture.KRFullProtectionScaling.setup_case
    cleanup_case=fixture.KRFullProtectionScaling.cleanup_case
    native=fixture.KRFullProtectionScaling.native

    def prepare(self,n):
        self.setup_case(n)
        self.fake=FakeTransport("lost_ack")
        self.sells=[];rows=[]
        for i,s in enumerate(self.symbols):
            self.assertEqual(("QUEUED",),self.rt.offer_quote(quote(self.scope,s,self.now,94)))
            claim=self.rt.claim_next(Lane.PB1_PROTECTION,term=1).claim
            out=self.rt.reserve_pb1_protection(claim,**self.native(s,94,1))
            self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",10,"SELL:HARD_STOP:FULL_EXIT"),
                (out.status,out.qty,out.identity.action))
            permit=self.rt.arm_sell(identity=out.identity,symbol=s,attempt_id=out.attempt_id,writer_term=1,
                custody_snapshot_id="snap",verified_fresh_quote=True)
            self.assertIsNotNone(permit)
            self.assertEqual("FAKE_ACK_LOST",self.rt.dispatch_sell_fake(permit,self.fake,verified_fresh_quote=True))
            odno=f"{i+1:010d}"
            key=f"client-{s}-1"
            with self.engine.connect() as db:
                journal=db.execute(sa.select(self.g.dispatch_journal).where(
                    self.g.dispatch_journal.c.attempt_id==out.attempt_id)).mappings().one()
            ack=RetainedKRAck("ORIGINAL_SUBMIT_RECEIPT",True,journal["kr_native_intent"],journal["token_digest"],
                self.now+timedelta(seconds=1),{"rt_cd":"0","output":{"ODNO":odno}})
            args=dict(identity=out.identity,symbol=s,attempt_id=out.attempt_id,client_key=key)
            self.assertEqual("ACK_BOUND_NO_DISPATCH",self.rt.receipts.bind_sell_ack(**args,receipt=ack))
            self.sells.append(args|{"broker_order_no":odno})
            rows.append(dict(pdno=s,sll_buy_dvsn_cd="01",ord_dvsn_cd="01",ord_qty="10",
                tot_ccld_qty="10",tot_ccld_amt="940",avg_prvs="94",odno=odno,
                ord_dt=self.scope.trading_date.strftime("%Y%m%d"),ord_tmd=self.now.strftime("%H%M%S"),
                market="J",rmn_qty="0",cncl_cfrm_qty="0",rjct_qty="0"))
        rows=tuple(rows)
        self.book=NativeKRSellBook(self.account,self.scope.epoch,self.scope.trading_date,
            "kis_authenticated_order_book",True,True,"complete-account-fixture",1,rows,raw_rows_digest(rows))
        self.digests=tuple(self.rt.receipts.receive_sell(**args,book=self.book) for args in self.sells)
        seed_debt(self,self.digests[0],40)  # 40 historical + 1 malformed, preserved
        self.assertEqual([args["attempt_id"] for args in self.sells],self.fake.requests)

    def state(self):
        with self.engine.connect() as c:
            r=self.g.reservations;h=self.g.custody;cash=self.buy.cash;f=self.g.receipts
            return (
                tuple(c.execute(sa.select(r.c.attempt_id,r.c.requested,r.c.filled,r.c.terminal).order_by(r.c.attempt_id)).all()),
                tuple(c.execute(sa.select(h.c.symbol,h.c.holding,h.c.orderable,h.c.revision,h.c.uncertain).where(
                    h.c.market=="KR",h.c.symbol.in_(self.symbols)).order_by(h.c.symbol)).all()),
                tuple(c.execute(sa.select(cash.c.revision,cash.c.uncertain).where(cash.c.market=="KR")).one()),
                tuple(c.execute(sa.select(applications.c.settlement_key,applications.c.applied_qty,applications.c.applied_notional)
                    .order_by(applications.c.settlement_key)).all()),
                c.execute(sa.select(sa.func.count()).select_from(evidence)).scalar_one(),
                tuple(c.execute(sa.select(f.c.digest,f.c.state).order_by(f.c.digest)).all()),
                tuple(self.fake.requests))

    def recovery_pass(self,n,baseline):
        self.prepare(n)
        try:
            runtime=self.rt.receipts
            old=MethodType(original_drain_sell,runtime)
            sql=[]
            def capture(c,cur,stmt,params,ctx,many):sql.append(stmt)
            sa.event.listen(self.engine,"before_cursor_execute",capture)
            start=perf_counter_ns()
            try:
                with patch.object(runtime,"drain_sell",new=old) if baseline else patch.object(runtime,"drain_sell",new=runtime.drain_sell):
                    page=self.rt.receipt_recovery.current.run_page(attempt_limit=32,max_drains=32)
            finally:
                elapsed=(perf_counter_ns()-start)/1e6
                sa.event.remove(self.engine,"before_cursor_execute",capture)
            self.assertEqual(n,len(page.attempts))
            self.assertTrue(all(a.status=="APPLIED" for a in page.attempts))
            self.assertEqual((),self.rt.receipt_recovery.current.run_page().attempts)
            audit=self.rt.receipt_recovery.audit.run_page(attempt_limit=32)
            self.assertEqual(32,len(audit.attempts))
            self.assertTrue(all(a.status=="REVIEW_HISTORICAL_SCOPE" for a in audit.attempts))
            snapshot=self.state()
            self.assertTrue(all(row[2:]==(10,True) for row in snapshot[0]))
            self.assertTrue(all(row[1]==0 for row in snapshot[1]))
            self.assertEqual(n,snapshot[4])
            self.assertEqual(n,sum(state=="APPLIED" for _,state in snapshot[5]))
            self.assertEqual(41,sum(state=="PENDING" for _,state in snapshot[5]))
            return snapshot,len(sql),elapsed
        finally:self.cleanup_case()

    def sample(self,n,baseline):
        runtime=self.rt.receipts
        old=MethodType(original_drain_sell,runtime)
        sql=[];writes=[];drain_total=0.0
        def capture(c,cur,stmt,params,ctx,many):
            sql.append(stmt)
            if stmt.lstrip().upper().startswith(("UPDATE ","INSERT ","DELETE ")):writes.append(stmt)
        sa.event.listen(self.engine,"before_cursor_execute",capture)
        start=perf_counter_ns()
        try:
            with patch.object(runtime,"drain_sell",new=old) if baseline else patch.object(runtime,"drain_sell",new=runtime.drain_sell):
                for args,digest in zip(self.sells,self.digests):
                    self.assertEqual(digest,runtime.receive_sell(**args,book=self.book))
                    first=perf_counter_ns()
                    self.assertEqual("APPLIED",runtime.drain_sell(digest))
                    drain_total+=(perf_counter_ns()-first)/1e6
        finally:
            elapsed=(perf_counter_ns()-start)/1e6
            sa.event.remove(self.engine,"before_cursor_execute",capture)
        self.assertFalse(writes)
        return len(sql),elapsed,drain_total

    @staticmethod
    def stats(xs):
        return [mean(xs),median(xs),sorted(xs)[ceil(.95*len(xs))-1],max(xs)]

    def test_actual_pending_recovery_and_unchanged_book_replay(self):
        repeats=40 if os.getenv("CC_V4_KR_RECEIPT_REPLAY")=="1" else 1
        for n in (5,10,15):
            old=self.recovery_pass(n,True);new=self.recovery_pass(n,False)
            self.assertEqual(old[0],new[0])
            self.assertEqual(n,old[1]-new[1])
            self.prepare(n)
            try:
                self.assertEqual(n,len(self.rt.receipt_recovery.current.run_page(attempt_limit=32,max_drains=32).attempts))
                before=self.state()
                if repeats>1:
                    self.sample(n,True);self.sample(n,False)
                b=[];a=[]
                for i in range(repeats):
                    if i%2:
                        new_sample=self.sample(n,False);old_sample=self.sample(n,True)
                    else:
                        old_sample=self.sample(n,True);new_sample=self.sample(n,False)
                    self.assertEqual(2*n,old_sample[0]-new_sample[0])
                    b.append(old_sample);a.append(new_sample)
                self.assertEqual(before,self.state())
                fmt=lambda xs:"/".join(f"{x:.3f}" for x in xs)
                print(f"V4_KR_RECEIPT_REPLAY orders={n} historical_debt=41 repeats={repeats} "
                    f"pending_sql={old[1]}->{new[1]} pending_single_ms={old[2]:.3f}->{new[2]:.3f} "
                    f"replay_sql={b[0][0]}->{a[0][0]} "
                    f"replay_mean_p50_p95_max_ms={fmt(self.stats([x[1] for x in b]))}->{fmt(self.stats([x[1] for x in a]))} "
                    f"drain_mean_p50_p95_max_ms={fmt(self.stats([x[2] for x in b]))}->{fmt(self.stats([x[2] for x in a]))} writes=0 duplicate_sends=0")
            finally:self.cleanup_case()

    def test_applied_replay_preserves_all_scope_and_link_fences(self):
        self.prepare(5)
        try:
            self.rt.receipt_recovery.current.run_page(attempt_limit=32,max_drains=32)
            runtime=self.rt.receipts;digest=self.digests[0];attempt=self.sells[0]["attempt_id"]
            old=MethodType(original_drain_sell,runtime)
            out=runtime.outcomes;res=self.g.reservations;j=self.g.dispatch_journal;events=runtime.events;f=self.g.receipts
            with self.engine.connect() as c:
                eid=c.execute(sa.select(out.c.identity).where(out.c.attempt_id==attempt)).scalar_one()
            before=self.state()
            cases=(
                (f,f.c.digest==digest,"account","foreign","KR_RECEIPT_DIGEST_SCOPE_UNPROVEN"),
                (f,f.c.digest==digest,"native_kr_book_proof",{},"KR_RECEIPT_DIGEST_SCOPE_UNPROVEN"),
                (out,out.c.attempt_id==attempt,"action_key","foreign","KR_RECEIPT_LINKED_POSSIBLE_SEND_UNPROVEN"),
                (out,out.c.attempt_id==attempt,"client_key","foreign","KR_RECEIPT_LINKED_POSSIBLE_SEND_UNPROVEN"),
                (out,out.c.attempt_id==attempt,"native_kr_proof_digest","f"*64,"KR_RECEIPT_NATIVE_INTENT_UNPROVEN"),
                (res,res.c.attempt_id==attempt,"symbol","999999","KR_RECEIPT_LINKED_POSSIBLE_SEND_UNPROVEN"),
                (res,res.c.attempt_id==attempt,"requested",11,"KR_RECEIPT_LINKED_POSSIBLE_SEND_UNPROVEN"),
                (j,j.c.attempt_id==attempt,"status","NO_TRANSPORT","KR_RECEIPT_LINKED_POSSIBLE_SEND_UNPROVEN"),
                (j,j.c.attempt_id==attempt,"writer_term",9,"KR_RECEIPT_LINKED_POSSIBLE_SEND_UNPROVEN"),
                (j,j.c.attempt_id==attempt,"kr_native_intent",{},"KR_RECEIPT_NATIVE_INTENT_UNPROVEN"),
                (events,events.c.identity==eid,"state","PENDING","KR_RECEIPT_LINKED_POSSIBLE_SEND_UNPROVEN"),
                (events,events.c.identity==eid,"digest","f"*64,"KR_RECEIPT_LINKED_POSSIBLE_SEND_UNPROVEN"),
                (events,events.c.identity==eid,"symbol","999999","KR_RECEIPT_LINKED_POSSIBLE_SEND_UNPROVEN"),
            )
            for table,predicate,column,value,message in cases:
                with self.subTest(table=table.name,column=column):
                    with self.engine.begin() as c:
                        previous=c.execute(sa.select(table.c[column]).where(predicate)).scalar_one()
                        c.execute(table.update().where(predicate).values({column:value}))
                    try:
                        for fn in (old,runtime.drain_sell):
                            with self.assertRaisesRegex(SettlementConflict,message):fn(digest)
                    finally:
                        with self.engine.begin() as c:c.execute(table.update().where(predicate).values({column:previous}))
            for fn in (old,runtime.drain_sell):
                with self.assertRaises(ValueError):fn(digest,lock_timeout_ms=0)
                self.assertEqual("APPLIED",fn(digest))
            self.assertEqual(before,self.state())
        finally:self.cleanup_case()

    def test_pending_receipt_still_reread_and_revalidated_before_economic_apply(self):
        self.prepare(5)
        try:
            runtime=self.rt.receipts;digest=self.digests[0];f=self.g.receipts
            original=runtime._read_sell_receipt_projection
            def tamper(value):
                row,link=original(value)
                with self.engine.begin() as c:c.execute(f.update().where(f.c.digest==value).values(
                    body=row["body"]|{"symbol":"999999"}))
                return row,link
            with patch.object(runtime,"_read_sell_receipt_projection",new=tamper):
                with self.assertRaisesRegex(SettlementConflict,"ISOLATED_RECEIPT_DIGEST_INVALID"):
                    runtime.drain_sell(digest)
            with self.engine.connect() as c:
                self.assertEqual(0,c.execute(sa.select(sa.func.count()).select_from(evidence)).scalar_one())
                self.assertEqual("PENDING",c.execute(sa.select(f.c.state).where(f.c.digest==digest)).scalar_one())
        finally:self.cleanup_case()
