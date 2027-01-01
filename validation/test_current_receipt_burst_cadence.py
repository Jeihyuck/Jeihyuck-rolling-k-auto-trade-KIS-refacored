"""Real bounded current receipt recovery cadence, scope only isolated native fixture.
Current ready burst, one actual receipt lock, and common writer lock are separate.
No product changes; wall clock real, exchange clock fixed captured fixture.
"""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime,timedelta
from decimal import Decimal
from threading import Event
from unittest.mock import patch
from time import monotonic,sleep
from zoneinfo import ZoneInfo
import os
import sqlalchemy as sa
from test_native_final_send_profile import ActualProfile
from test_receipt_recovery_lanes import seed_debt
import test_us_session_runtime as us
from trader.compact_core_v4.native_ws_ingress import NativeSubscription
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.compact_core_v4.kr_ack_evidence import RetainedKRAck
from trader.compact_core_v4.kr_sell_native_amount import NativeKRSellBook,raw_rows_digest
from trader.compact_core_v4.boundary_recovery import IsolatedBoundaryRecovery
from trader.compact_core_v4.recovery_cadence import IsolatedRecoveryCadence
from trader.settlement.schema import applications,evidence

class BurstCadence(ActualProfile):
    def queue(self,link,i):
        ident,attempt,client,symbol=link;broker=f"{200+i:010d}"
        if self.scope.market=="KR":
            with self.engine.connect() as c:j=c.execute(sa.select(self.g.dispatch_journal).where(self.g.dispatch_journal.c.attempt_id==attempt)).mappings().one()
            ack=RetainedKRAck("ORIGINAL_SUBMIT_RECEIPT",True,j["kr_native_intent"],j["token_digest"],
                self.now+timedelta(milliseconds=500),{"rt_cd":"0","output":{"ODNO":broker}})
            self.assertEqual("ACK_BOUND_NO_DISPATCH",self.rt.receipts.bind_sell_ack(identity=ident,symbol=symbol,
                attempt_id=attempt,client_key=client,receipt=ack))
        else:self.assertEqual("ACK_BOUND_NO_DISPATCH",us.ack(self.rt,ident,symbol,attempt,client,broker,"SELL"))
        ds=[]
        for qty in (4,10):
            if self.scope.market=="KR":
                row=dict(pdno=symbol,sll_buy_dvsn_cd="01",ord_dvsn_cd="01",ord_qty="10",
                    tot_ccld_qty=str(qty),tot_ccld_amt=str(qty*94),avg_prvs="94",odno=broker,
                    ord_dt=self.scope.trading_date.strftime("%Y%m%d"),
                    ord_tmd=datetime.fromisoformat(j["kr_native_intent"]["submitted_at"]).astimezone(ZoneInfo("Asia/Seoul")).strftime("%H%M%S"),
                    market="J",rmn_qty=str(10-qty),cncl_cfrm_qty="0",rjct_qty="0")
                book=NativeKRSellBook(self.account,self.scope.epoch,self.scope.trading_date,"kis_authenticated_order_book",True,True,
                    "fixture-native-complete",1,(row,),raw_rows_digest((row,)))
                d=self.rt.receipts.receive_sell(identity=ident,symbol=symbol,attempt_id=attempt,client_key=client,broker_order_no=broker,book=book)
                drain=self.rt.receipts.drain_sell
            else:
                obs=us.receipt(ident,client,broker,"SELL",10,qty,"93")
                d=self.rt.receipts.receive(identity=ident,symbol=symbol,attempt_id=attempt,observation=obs,authoritative_fill=True)
                drain=self.rt.receipts.drain
            ds.append(d)
        return tuple(ds)

    def exercise(self,market,mode):
        n=int(os.environ["CC_V4_SEND_BLOCK_LOAD"])
        (self.setup_case if market=="KR" else self.setup_us)(n)
        try:self.run_burst(n,mode)
        finally:
            self.wire_end();self.cleanup_case()
    def run_burst(self,n,mode):
        self.assertEqual("postgresql",self.engine.dialect.name)
        self.refresh()
        self.wire_start(self.rt,[NativeSubscription(s,"NASDAQ") if self.scope.market=="US"
              else NativeSubscription(s) for s in self.symbols])
        fake=FakeTransport();pending={}
        for i,symbol in enumerate(self.symbols,1):
            link=self.reserve(self.claim_native(symbol,i));permit=self.arm(link)
            self.assertEqual("FAKE_ACK_OBSERVED",self.rt.dispatch_sell_fake(permit,fake,verified_fresh_quote=True))
            self.assertEqual("PERMIT_INVALID_OR_SPENT",self.rt.dispatch_sell_fake(permit,fake,verified_fresh_quote=True))
            pending[link[1]]=self.queue(link,i)
        self.assertEqual(n,len(fake.requests));self.assertEqual(n,len(set(fake.requests)))
        first=sorted(pending)[0];seed_debt(self,pending[first][0],5)
        r=self.g.receipts;w=self.g.writer
        historical=set()
        def states():
            with self.engine.connect() as c:
                return dict(c.execute(sa.select(r.c.digest,r.c.state)).all())
        initial=states();self.assertEqual(2*n+6,len(initial))
        self.assertEqual({"PENDING"},set(initial.values()))
        current={d for ds in pending.values() for d in ds};historical=set(initial)-current
        self.assertEqual(6,len(historical))
        with self.engine.connect() as c:
            self.assertEqual(0,c.execute(sa.select(sa.func.count()).select_from(applications)).scalar_one())
        def disallowed(**kw):self.fail("current or audit cannot invoke native boundary source")
        worker=IsolatedBoundaryRecovery(self.g,read_balance=disallowed,read_original=disallowed,now=lambda:self.now)
        cadence=IsolatedRecoveryCadence(receipt_runtime=self.rt.receipts,boundary_worker=worker,
            owner_generation=self.s.owner.generation,phase="AM_START",current_interval=5,audit_interval=30,boundary_interval=60)
        failures=[];wait_pid=[];entered=Event();lockpid=None
        def listen(conn,cur,stmt,params,ctx,many):
            if lockpid is not None and "FOR UPDATE" in stmt.upper() and (
                    (mode=="writer" and w.name in stmt) or (mode=="receipt" and r.name in stmt)):
                pid=conn.connection.driver_connection.get_backend_pid()
                if pid!=lockpid:wait_pid.append(pid);entered.set()
        def error(ctx):
            if isinstance(ctx.original_exception,Exception):
                failures.append(getattr(ctx.original_exception,"sqlstate",None) or getattr(ctx.original_exception,"pgcode",None))
        def actual_wait():
            self.assertTrue(entered.wait(2))
            end=monotonic()+1
            while monotonic()<end:
                with self.engine.connect() as c:
                    if any(lockpid in c.execute(sa.text("select pg_blocking_pids(:pid)"),{"pid":p}).scalar_one() for p in set(wait_pid)):
                        return True
                sleep(.005)
            return False
        pages=[];applied_at={};queued=monotonic()
        drain_name="drain_sell" if self.scope.market=="KR" else "drain"
        original_drain=getattr(self.rt.receipts,drain_name)
        def measured_drain(d,*a,**kw):
            result=original_drain(d,*a,**kw)
            if result=="APPLIED":applied_at.setdefault(d,monotonic())
            return result
        measured=patch.object(self.rt.receipts,drain_name,side_effect=measured_drain)
        measured.start()
        def invoke():
            started=monotonic();inv=cadence.run_current();ended=monotonic()
            self.assertEqual("RAN",inv.status)
            out=inv.result;now=states()
            self.assertEqual({d for d in current if now[d]=="APPLIED"},set(applied_at))
            self.assertTrue(all(now[d]=="PENDING" for d in historical))
            self.assertEqual("NOT_DUE",cadence.run_current().status)
            pages.append(dict(start=started-queued,end=ended-queued,elapsed_ms=(ended-started)*1000,
                statuses=[(a.attempt_id,a.status,a.results) for a in out.attempts],
                applied=len(applied_at),next_cursor=out.next_cursor.after_attempt if out.next_cursor else None))
            return out
        sa.event.listen(self.engine,"before_cursor_execute",listen);sa.event.listen(self.engine,"handle_error",error)
        try:
            if mode=="ready":
                page=invoke()
                self.assertEqual(4,len(page.attempts));self.assertEqual(8,len(applied_at))
                self.assertEqual([],failures)
            else:
                with self.engine.connect() as holder:
                    tx=holder.begin()
                    lockpid=holder.execute(sa.text("select pg_backend_pid()")).scalar_one()
                    if mode=="writer":
                        holder.execute(sa.select(w).where(w.c.market==self.scope.market,w.c.account==self.account).with_for_update()).one()
                    else:
                        holder.execute(sa.select(r).where(r.c.digest==pending[first][0]).with_for_update()).one()
                    with ThreadPoolExecutor(max_workers=1) as pool:
                        f=pool.submit(invoke)
                        try:
                            self.assertTrue(actual_wait(),"real PG blocking chain absent")
                            self.assertEqual("LANE_BUSY",cadence.run_current().status)
                            start=monotonic()
                            audit=cadence.run_audit()
                            audit_ms=(monotonic()-start)*1000
                            self.assertEqual("RAN",audit.status)
                            self.assertEqual(4,len(audit.result.attempts))
                            self.assertTrue(all(a.status=="REVIEW_HISTORICAL_SCOPE" for a in audit.result.attempts))
                            self.assertFalse(f.done(),"audit should finish during held PG lock")
                            page=f.result(timeout=10)
                            self.assertEqual(4,len(page.attempts))
                            if mode=="writer":
                                self.assertEqual(["DEFERRED_LOCK_CONTENTION"]*4,[a.status for a in page.attempts])
                                self.assertEqual(0,len(applied_at));self.assertEqual(["55P03"]*4,failures)
                            else:
                                self.assertEqual(first,page.attempts[0].attempt_id)
                                self.assertEqual("DEFERRED_LOCK_CONTENTION",page.attempts[0].status)
                                self.assertEqual(["APPLIED"]*3,[a.status for a in page.attempts[1:]])
                                self.assertEqual(6,len(applied_at));self.assertEqual(["55P03"],failures)
                        finally:
                            tx.rollback()
                    lockpid=None
            for _ in range(1+(n+3)//4):
                if len(applied_at)==2*n:break
                due=cadence._current.next_at
                self.assertIsNotNone(due)
                sleep(max(0,due-monotonic())+.005)
                invoke()
            self.assertEqual(current,set(applied_at))
            for prev,next_ in zip(pages,pages[1:]):
                self.assertGreaterEqual(next_["start"]-prev["end"],4.99)
            # Restart lane cursor is new; exact current debt is now empty,
            # historical review remains unchanged and read-only.
            fresh=IsolatedRecoveryCadence(receipt_runtime=self.rt.receipts,boundary_worker=worker,
                owner_generation=self.s.owner.generation,phase="AM_START",current_interval=5,audit_interval=30,boundary_interval=60)
            self.assertEqual((),fresh.run_current().result.attempts)
            self.assertEqual("NOT_DUE",fresh.run_current().status)
            self.assertEqual("RAN",fresh.run_audit().status)
            final=states()
            self.assertEqual({d:"APPLIED" for d in current}|{d:"PENDING" for d in historical},final)
        finally:
            measured.stop()
            sa.event.remove(self.engine,"before_cursor_execute",listen)
            sa.event.remove(self.engine,"handle_error",error)
        with self.engine.connect() as c:
            self.assertEqual([(10,10,True)]*n,c.execute(sa.select(self.g.reservations.c.requested,self.g.reservations.c.filled,self.g.reservations.c.terminal)).all())
            self.assertEqual([(10,Decimal(940 if self.scope.market=="KR" else 930))]*n,c.execute(sa.select(applications.c.applied_qty,applications.c.applied_notional)).all())
            self.assertEqual(2*n,c.execute(sa.select(sa.func.count()).select_from(evidence)).scalar_one())
            self.assertEqual([(0,0)]*n,c.execute(sa.select(self.g.custody.c.holding,self.g.custody.c.orderable).where(
                self.g.custody.c.market==self.scope.market,self.g.custody.c.account==self.account,self.g.custody.c.symbol.in_(self.symbols))).all())
            self.assertEqual(n,c.execute(sa.select(sa.func.count()).select_from(self.g.dispatch_journal)).scalar_one())
        print("CURRENT_NATIVE_PENDING_BURST",dict(market=self.scope.market,n=n,mode=mode,pages=pages,
            first_ms=min(applied_at.values())*1000-queued*1000,last_ms=max(applied_at.values())*1000-queued*1000,
            sqlstate=failures,restart_current_empty=True,historical_pending=len(historical),
            audit_ms=None if mode=="ready" else audit_ms,orders=n,duplicate=0,settled_qty=10*n),flush=True)

    def test_kr_ready(self):self.exercise("KR","ready")
    def test_us_ready(self):self.exercise("US","ready")
    def test_kr_receipt_lock(self):self.exercise("KR","receipt")
    def test_us_receipt_lock(self):self.exercise("US","receipt")
    def test_kr_writer_lock(self):self.exercise("KR","writer")
    def test_us_writer_lock(self):self.exercise("US","writer")
