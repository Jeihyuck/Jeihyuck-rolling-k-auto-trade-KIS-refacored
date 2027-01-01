"""Predeclared identical-wall-offset sibling risk trace during new continuation.
No product edit, no KIS, actual native-shaped isolated pending receipts. The
controlled 150ms writer hold is an injected DB transaction delay, NOT an
operating latency or a new timeout. All original lock/authority paths retained.
"""
from concurrent.futures import ThreadPoolExecutor
from threading import Event,local
from decimal import Decimal
from time import monotonic,sleep
from unittest.mock import patch
import os
import sqlalchemy as sa
from test_current_receipt_burst_continuation import ContinuationCadence
from test_receipt_recovery_lanes import seed_debt
from trader.compact_core_v4.native_ws_ingress import NativeSubscription
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.settlement.schema import applications,evidence

class ContinuationOverlap(ContinuationCadence):
    def run_overlap(self,market,controlled):
        n=int(os.environ["CC_V4_SEND_BLOCK_LOAD"])
        (self.setup_case if market=="KR" else self.setup_us)(n+1)
        try:self.overlap(n,controlled)
        finally:self.wire_end();self.cleanup_case()
    def overlap(self,n,controlled):
        self.assertEqual("postgresql",self.engine.dialect.name)
        self.refresh();self.wire_start(self.rt,[NativeSubscription(s,"NASDAQ") if self.scope.market=="US"
            else NativeSubscription(s) for s in self.symbols])
        fake=FakeTransport()
        pending=self.pending_burst(self.symbols[1:],fake)
        seed_debt(self,next(iter(pending.values()))[0],5)
        r=self.g.receipts;w=self.g.writer
        current={d for ds in pending.values() for d in ds}
        def states():
            with self.engine.connect() as db:return dict(db.execute(sa.select(r.c.digest,r.c.state)).all())
        historical=set(states())-current
        def historical_rows():
            with self.engine.connect() as db:return sorted((dict(x) for x in db.execute(sa.select(r).where(r.c.digest.in_(historical))).mappings()),key=lambda x:x["digest"])
        historical_before=historical_rows()
        c=self.current_cadence()
        candidate=os.environ["CC_V4_BURST_ARM"]=="candidate"
        applied_at={};role=local();pids={};start_hold=Event();sibling_wait=Event();hold_ms=[];errors=[];armed=[False]
        drain_name="drain_sell" if self.scope.market=="KR" else "drain"
        old_drain=getattr(self.rt.receipts,drain_name)
        def drain(d,*a,**kw):
            result=old_drain(d,*a,**kw)
            if result=="APPLIED":applied_at.setdefault(d,monotonic())
            return result
        def before(conn,cur,stmt,params,ctx,many):
            if w.name in stmt and "FOR UPDATE" in stmt.upper():
                tag=getattr(role,"tag",None)
                if tag=="sibling":pids["sibling"]=conn.connection.driver_connection.get_backend_pid();sibling_wait.set()
                elif tag=="current" and armed[0] and not start_hold.is_set():
                    ctx._overlap_writer=True;pids["current"]=conn.connection.driver_connection.get_backend_pid()
        def after(conn,cur,stmt,params,ctx,many):
            if controlled and getattr(ctx,"_overlap_writer",False) and not start_hold.is_set():
                # Lock already acquired in the existing transaction. Hold only
                # this first second-or-later page in each arm, then unwind normally.
                t=monotonic();start_hold.set();sleep(.150);hold_ms.append((monotonic()-t)*1000)
        def error(ctx):
            errors.append(getattr(ctx.original_exception,"sqlstate",None) or getattr(ctx.original_exception,"pgcode",None))
        def call_current(target=None):
            role.tag="current"
            try:
                if target is not None:sleep(max(0,target-monotonic()))
                at=monotonic();res=c.run_current();return at,monotonic(),res
            finally:role.tag=None
        def call_sibling(target):
            role.tag="sibling"
            try:
                sleep(max(0,target-monotonic()));at=monotonic()
                prepared=self.claim_native(self.symbols[0],n+1);claim=monotonic()
                link=self.reserve(prepared);reserved=monotonic()
                p=self.arm(link);armed_at=monotonic()
                self.assertEqual("FAKE_ACK_OBSERVED",self.rt.dispatch_sell_fake(p,fake,verified_fresh_quote=True))
                self.assertEqual("PERMIT_INVALID_OR_SPENT",self.rt.dispatch_sell_fake(p,fake,verified_fresh_quote=True))
                sent=monotonic()
                ds=self.queue(link,n+1);receipt_ready=monotonic()
                return at,claim,reserved,armed_at,sent,receipt_ready,link,ds
            finally:role.tag=None
        sa.event.listen(self.engine,"before_cursor_execute",before);sa.event.listen(self.engine,"after_cursor_execute",after)
        sa.event.listen(self.engine,"handle_error",error)
        try:
            with patch.object(self.rt.receipts,drain_name,side_effect=drain):
                _,first_end,first=call_current()
                self.assertEqual("RAN",first.status)
                self.assertEqual(4,len(first.result.attempts));self.assertTrue(all(a.status=="APPLIED" for a in first.result.attempts))
                self.assertEqual(8,len(applied_at));self.assertIsNotNone(first.result.next_cursor)
                self.assertEqual("NOT_DUE",c.run_current().status)
                # Predeclared wall targets relative to actual first page return
                # are identical across arms. New current may start second page;
                # old current must return NOT_DUE.
                armed[0]=True;block_observed=False
                with ThreadPoolExecutor(max_workers=2) as pool:
                    cur=pool.submit(call_current,first_end+.260)
                    sibling=pool.submit(call_sibling,first_end+.300)
                    if controlled and candidate:
                        self.assertTrue(start_hold.wait(2));self.assertTrue(sibling_wait.wait(2))
                        end=monotonic()+.12
                        while monotonic()<end and not cur.done():
                            with self.engine.connect() as db:
                                block_observed=pids["current"] in db.execute(sa.text("select pg_blocking_pids(:pid)"),{"pid":pids["sibling"]}).scalar_one()
                            if block_observed:break
                            sleep(.002)
                        self.assertTrue(block_observed,"sibling actual writer wait not observed")
                    ca,ce,second=cur.result(timeout=10)
                    sa_,cl,rr,ar,st,sr,link,ds=sibling.result(timeout=10)
                self.assertGreaterEqual(ca-first_end,.259);self.assertLess(ca-first_end,.5)
                self.assertGreaterEqual(sa_-first_end,.299);self.assertLess(sa_-first_end,.5)
                self.assertEqual("RAN" if candidate else "NOT_DUE",second.status)
                if candidate:self.assertTrue(all(a.status=="APPLIED" for a in second.result.attempts))
                elif controlled:self.assertFalse(start_hold.is_set())
                self.assertLess(link[1],first.result.next_cursor.after_attempt) # genuine later receipt behind cursor
                self.assertEqual(n+1,len(fake.requests));self.assertEqual(n+1,len(set(fake.requests)))
                current.update(ds)
                pages=2 if candidate else 1
                for _ in range(8):
                    if current==set(applied_at):break
                    due=c._current.next_at
                    self.assertIsNotNone(due);sleep(max(0,due-monotonic())+.005)
                    a,b,out=call_current()
                    if out.status=="NOT_DUE":
                        # Expired short due is a typed, zero-page result. Keep
                        # original due; never turn into a catchup loop.
                        self.assertGreater(c._current.next_at,b)
                        continue
                    self.assertEqual("RAN",out.status);pages+=1
                    self.assertTrue(all(x.status=="APPLIED" for x in out.result.attempts))
                self.assertEqual(current,set(applied_at))
                self.assertEqual({d:"APPLIED" for d in current}|{d:"PENDING" for d in historical},states())
                self.assertEqual(historical_before,historical_rows());self.assertEqual([],errors)
                self.assertEqual("NOT_DUE",c.run_current().status)
        finally:
            sa.event.remove(self.engine,"before_cursor_execute",before)
            sa.event.remove(self.engine,"after_cursor_execute",after)
            sa.event.remove(self.engine,"handle_error",error)
        if controlled:
            self.assertEqual(1,len(hold_ms));self.assertGreaterEqual(hold_ms[0],150)
        else:self.assertEqual([],hold_ms)
        with self.engine.connect() as db:
            self.assertEqual([(10,Decimal(940 if self.scope.market=="KR" else 930))]*(n+1),db.execute(sa.select(applications.c.applied_qty,applications.c.applied_notional)).all())
            self.assertEqual(2*(n+1),db.execute(sa.select(sa.func.count()).select_from(evidence)).scalar_one())
            self.assertEqual([(0,0)]*(n+1),db.execute(sa.select(self.g.custody.c.holding,self.g.custody.c.orderable).where(
                self.g.custody.c.market==self.scope.market,self.g.custody.c.account==self.account,self.g.custody.c.symbol.in_(self.symbols))).all())
            self.assertEqual(n+1,db.execute(sa.select(sa.func.count()).select_from(self.g.dispatch_journal)).scalar_one())
        print("CURRENT_CONTINUATION_OVERLAP",dict(arm=os.environ["CC_V4_BURST_ARM"],market=self.scope.market,n=n,
            controlled=controlled,current_start_ms=(ca-first_end)*1000,sibling_start_ms=(sa_-first_end)*1000,
            current_status=second.status,current_elapsed_ms=(ce-ca)*1000,current_window_overlap=ca<=sa_<=ce and second.status=="RAN",
            claim_ms=(cl-sa_)*1000,reserve_ms=(rr-cl)*1000,arm_ms=(ar-rr)*1000,dispatch_ms=(st-ar)*1000,
            quote_to_fake_ms=(st-sa_)*1000,quote_to_ready_receipts_ms=(sr-sa_)*1000,
            quote_to_final_receipt_ms=(max(applied_at[d] for d in ds)-sa_)*1000,
            remaining_burst_ms=(max(applied_at.values())-first_end)*1000,pages=pages,
            actual_sibling_writer_block=block_observed,injected_hold_ms=hold_ms,
            historical_rows_unchanged=True,orders=n+1,duplicate=0,settled_qty=10*(n+1)),flush=True)
    def test_kr_normal_overlap(self):self.run_overlap("KR",False)
    def test_us_normal_overlap(self):self.run_overlap("US",False)
    def test_kr_locked_overlap(self):self.run_overlap("KR",True)
    def test_us_locked_overlap(self):self.run_overlap("US",True)
