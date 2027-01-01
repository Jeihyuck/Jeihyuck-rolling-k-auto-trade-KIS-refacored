"""Real bounded current receipt recovery cadence, scope only isolated native fixture.
Current ready burst, one actual receipt lock, and common writer lock are separate.
No product changes; wall clock real, exchange clock fixed captured fixture.
"""
from collections import Counter
from dataclasses import replace
import unittest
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
from trader.compact_core_v4.reservation_gateway import IsolatedReservationGateway
from trader.compact_core_v4.buy_cash_gate import IsolatedBuyCashGate
from trader.compact_core_v4.kr_session_runtime import IsolatedKRSessionRuntime
from trader.compact_core_v4.us_session_runtime import IsolatedUSSessionRuntime
from test_kr_pb1_full_protection_scaling import window

class ContinuationCadence(ActualProfile):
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
        def historical_rows(g):
            with g.engine.connect() as c:
                return sorted((dict(x) for x in c.execute(sa.select(g.receipts).where(g.receipts.c.digest.in_(historical))).mappings()),key=lambda x:x['digest'])
        historical_before=historical_rows(self.g)
        with self.engine.connect() as c:
            self.assertEqual(0,c.execute(sa.select(sa.func.count()).select_from(applications)).scalar_one())
        def disallowed(**kw):self.fail("current or audit cannot invoke native boundary source")
        worker=IsolatedBoundaryRecovery(self.g,read_balance=disallowed,read_original=disallowed,now=lambda:self.now)
        cadence=IsolatedRecoveryCadence(receipt_runtime=self.rt.receipts,boundary_worker=worker,
            owner_generation=self.s.owner.generation,phase="AM_START",current_interval=5,audit_interval=30,boundary_interval=60)
        cadence_clock=[]
        def record_current_clock():
            at=monotonic();cadence_clock.append(at);return at
        cadence._current.clock=record_current_clock
        failures=[];wait_pid=[];entered=Event();lockpid=None;sql_counts=Counter()
        candidate=os.environ["CC_V4_BURST_ARM"]=="candidate"
        def listen(conn,cur,stmt,params,ctx,many):
            sql_counts["statements"]+=1
            if "FOR UPDATE" in stmt.upper():sql_counts["lock_selects"]+=1
            if stmt.lstrip().upper().startswith(("INSERT","UPDATE","DELETE")):sql_counts["dml"]+=1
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
            prior=cadence._lanes.current._cursor
            idx=len(cadence_clock);started=monotonic();inv=cadence.run_current();ended=monotonic()
            self.assertEqual(idx+2,len(cadence_clock));from_at,to_at=cadence_clock[idx:]
            self.assertEqual("RAN",inv.status)
            out=inv.result;now=states()
            if candidate and out.next_cursor is not None and len(out.attempts)==4 and all(x.status=="APPLIED" for x in out.attempts):
                self.assertTrue(cadence._forward_page(out,prior))
                for bad in (replace(out,limit_reached=True),replace(out,next_cursor=None),
                        replace(out,next_cursor=replace(out.next_cursor,current_only=False)),
                        replace(out,attempts=(replace(out.attempts[0],status="DEFERRED_LOCK_CONTENTION"),)+out.attempts[1:]),
                        replace(out,attempts=(out.attempts[0],out.attempts[0])+out.attempts[2:]),
                        replace(out,attempts=(replace(out.attempts[0],results=()),)+out.attempts[1:])):
                    self.assertFalse(cadence._forward_page(bad,prior))
                self.assertFalse(cadence._forward_page(out,out.next_cursor))
            self.assertEqual({d for d in current if now[d]=="APPLIED"},set(applied_at))
            self.assertTrue(all(now[d]=="PENDING" for d in historical))
            self.assertEqual("NOT_DUE",cadence.run_current().status)
            pages.append(dict(due=cadence._current.next_at-queued,scheduled_from=to_at-queued,scheduled_start=from_at-queued,start=started-queued,end=ended-queued,elapsed_ms=(ended-started)*1000,
                statuses=[(a.attempt_id,a.status,a.results) for a in out.attempts],
                applied=len(applied_at),next_cursor=out.next_cursor.after_attempt if out.next_cursor else None))
            return out
        sa.event.listen(self.engine,"before_cursor_execute",listen);sa.event.listen(self.engine,"handle_error",error)
        try:
            if mode in ("ready","late"):
                page=invoke()
                self.assertEqual(4,len(page.attempts));self.assertEqual(8,len(applied_at))
                self.assertEqual([],failures)
                if mode=="late":
                    sleep(2.1)
                    if candidate:
                        # Expired continuation is a real caller attempt that
                        # starts no page: restore its original completion+5s.
                        snap=states()
                        before_count=len(applied_at)
                        with patch.object(cadence._lanes.current,"run_page",side_effect=AssertionError("expired shortcut launched a page")) as denied:
                            self.assertEqual("NOT_DUE",cadence.run_current().status)
                            denied.assert_not_called()
                        self.assertEqual(snap,states())
                        self.assertEqual(before_count,len(applied_at))
                        self.assertAlmostEqual(5,cadence._current.next_at-(queued+pages[-1]["scheduled_from"]),places=5)
                        pages[-1]["expired_due"]=cadence._current.next_at-queued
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
            chain=None;count=0
            for page in pages:
                statuses=page["statuses"]
                qualifies=(candidate and len(statuses)==4 and all(x[1]=="APPLIED" for x in statuses)
                           and page["next_cursor"] is not None)
                if qualifies and chain is None:chain=page["scheduled_start"]
                delta=page["due"]-page["scheduled_from"]
                fast=qualifies and count<3 and page["scheduled_from"]+.25-chain<=2
                if fast:
                    self.assertAlmostEqual(.25,delta,places=5);count+=1
                    if "expired_due" in page:chain=None;count=0
                else:
                    self.assertAlmostEqual(5,delta,places=5);chain=None;count=0
            for prev,next_ in zip(pages,pages[1:]):
                self.assertGreaterEqual(next_["start"],prev.get("expired_due",prev["due"])-.001)
            # Actual fixture socket retirement and a new registry generation,
            # new gateway/runtime and a fresh engine connection pool.
            # Writer/lane term intentionally unchanged: no claim of operating
            # term takeover or OS-process restart.
            self.assertTrue(self.s.stop());old_generation=self.s.owner.generation
            self.engine.dispose()
            self.g=IsolatedReservationGateway(self.engine);self.buy=IsolatedBuyCashGate(self.g)
            if self.scope.market=="KR":
                self.rt=IsolatedKRSessionRuntime(gateway=self.g,cash_gate=self.buy,
                    protection_window=window(self.scope,"protection_day"),entry_window=window(self.scope),
                    workset=self.work,clock=lambda:self.now,writer_term=1)
            else:
                self.rt=IsolatedUSSessionRuntime(gateway=self.g,cash_gate=self.buy,window=us.plan(self.scope,"am"),
                    workset=self.work,clock=lambda:self.now,writer_term=1)
            self.wire_start(self.rt,[NativeSubscription(s,"NASDAQ") if self.scope.market=="US"
                else NativeSubscription(s) for s in self.symbols],term=2)
            self.assertNotEqual(old_generation,self.s.owner.generation)
            new_worker=IsolatedBoundaryRecovery(self.g,read_balance=disallowed,read_original=disallowed,now=lambda:self.now)
            fresh=IsolatedRecoveryCadence(receipt_runtime=self.rt.receipts,boundary_worker=new_worker,
                owner_generation=self.s.owner.generation,phase="AM_START",current_interval=5,audit_interval=30,boundary_interval=60)
            self.assertEqual((),fresh.run_current().result.attempts)
            self.assertEqual("NOT_DUE",fresh.run_current().status)
            self.assertEqual("RAN",fresh.run_audit().status)
            final=states()
            self.assertEqual({d:"APPLIED" for d in current}|{d:"PENDING" for d in historical},final)
            self.assertEqual(historical_before,historical_rows(self.g))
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
        print("CURRENT_NATIVE_PENDING_CONTINUATION",dict(arm=os.environ["CC_V4_BURST_ARM"],market=self.scope.market,n=n,mode=mode,pages=pages,
            first_ms=min(applied_at.values())*1000-queued*1000,last_ms=max(applied_at.values())*1000-queued*1000,
            sqlstate=failures,sql_counts=dict(sql_counts),restart_current_empty=True,reopened_generation=2,historical_rows_unchanged=True,historical_pending=len(historical),
            audit_ms=None if mode in ("ready","late") else audit_ms,orders=n,duplicate=0,settled_qty=10*n),flush=True)

    def reopened(self):
        self.assertTrue(self.s.stop());old=self.s.owner.generation
        self.engine.dispose();self.g=IsolatedReservationGateway(self.engine);self.buy=IsolatedBuyCashGate(self.g)
        if self.scope.market=="KR":
            self.rt=IsolatedKRSessionRuntime(gateway=self.g,cash_gate=self.buy,
                protection_window=window(self.scope,"protection_day"),entry_window=window(self.scope),
                workset=self.work,clock=lambda:self.now,writer_term=1)
        else:
            self.rt=IsolatedUSSessionRuntime(gateway=self.g,cash_gate=self.buy,window=us.plan(self.scope,"am"),
                workset=self.work,clock=lambda:self.now,writer_term=1)
        self.wire_start(self.rt,[NativeSubscription(s,"NASDAQ") if self.scope.market=="US"
            else NativeSubscription(s) for s in self.symbols],term=2)
        self.assertNotEqual(old,self.s.owner.generation)
    def current_cadence(self):
        def deny(**kw):self.fail("unexpected original native recovery source read")
        w=IsolatedBoundaryRecovery(self.g,read_balance=deny,read_original=deny,now=lambda:self.now)
        return IsolatedRecoveryCadence(receipt_runtime=self.rt.receipts,boundary_worker=w,
            owner_generation=self.s.owner.generation,phase="AM_START",current_interval=5,audit_interval=30,boundary_interval=60)
    def pending_burst(self,symbols,fake):
        pending={}
        for i,s in enumerate(symbols,1):
            link=self.reserve(self.claim_native(s,i));p=self.arm(link)
            self.assertEqual("FAKE_ACK_OBSERVED",self.rt.dispatch_sell_fake(p,fake,verified_fresh_quote=True))
            self.assertEqual("PERMIT_INVALID_OR_SPENT",self.rt.dispatch_sell_fake(p,fake,verified_fresh_quote=True))
            pending[link[1]]=self.queue(link,i)
        return pending
    def new_controls(self,market,reopen):
        n=int(os.environ["CC_V4_SEND_BLOCK_LOAD"])
        # Extra sibling is explicitly additional to n queued holdings.
        (self.setup_case if market=="KR" else self.setup_us)(n if reopen else n+1)
        try:
            self.refresh();self.wire_start(self.rt,[NativeSubscription(s,"NASDAQ") if self.scope.market=="US"
                else NativeSubscription(s) for s in self.symbols])
            fake=FakeTransport();pending=self.pending_burst(self.symbols if reopen else self.symbols[1:],fake)
            seed_debt(self,next(iter(pending.values()))[0],5)
            r=self.g.receipts
            def states():
                with self.engine.connect() as db:return dict(db.execute(sa.select(r.c.digest,r.c.state)).all())
            all_pending={d for ds in pending.values() for d in ds}
            history=set(states())-all_pending
            def historical():
                with self.engine.connect() as db:return sorted((dict(x) for x in db.execute(sa.select(r).where(r.c.digest.in_(history))).mappings()),key=lambda x:x["digest"])
            historical_before=historical();c=self.current_cadence();first=sorted(pending)[0];first_page=None
            if reopen:
                # Actual caller worker terminates after exactly one invocation,
                # then its socket closes. No claim of core stop API/term
                # takeover: d232 has no owned driver.
                with ThreadPoolExecutor(max_workers=1) as pool:first_page=pool.submit(c.run_current).result(timeout=10)
                self.assertEqual("RAN",first_page.status)
                self.assertEqual(8,sum(states()[d]=="APPLIED" for d in all_pending))
                before=states();sleep(.35);self.assertEqual(before,states())
                self.reopened();c=self.current_cadence()
                self.assertEqual(before,states())
            else:
                # Actual independent held receipt transaction; current apply
                # holds the existing writer lock while its finalizer waits.
                blocked=Event();pids=[];holder_pid=None
                def listen(conn,cur,stmt,params,ctx,many):
                    if r.name in stmt and "FOR UPDATE" in stmt.upper():
                        pid=conn.connection.driver_connection.get_backend_pid()
                        if pid!=holder_pid:pids.append(pid);blocked.set()
                sa.event.listen(self.engine,"before_cursor_execute",listen)
                try:
                    with self.engine.connect() as holder:
                        tx=holder.begin();holder_pid=holder.execute(sa.text("select pg_backend_pid()")).scalar_one()
                        holder.execute(sa.select(r).where(r.c.digest==pending[first][0]).with_for_update()).one()
                        with ThreadPoolExecutor(max_workers=1) as pool:
                            f=pool.submit(c.run_current)
                            try:
                                self.assertTrue(blocked.wait(2))
                                end=monotonic()+1;seen=False
                                while monotonic()<end and not seen:
                                    with self.engine.connect() as db:seen=any(holder_pid in db.execute(sa.text("select pg_blocking_pids(:p)"),{"p":p}).scalar_one() for p in set(pids))
                                    if not seen:sleep(.005)
                                self.assertTrue(seen)
                                start=monotonic();prepared=self.claim_native(self.symbols[0],n+1);claim_ms=(monotonic()-start)*1000
                                self.assertFalse(f.done());self.assertEqual(n,len(fake.requests))
                                first_page=f.result(timeout=10);self.assertEqual("RAN",first_page.status)
                                self.assertEqual("DEFERRED_LOCK_CONTENTION",first_page.result.attempts[0].status)
                                self.assertEqual(6,sum(states()[d]=="APPLIED" for d in all_pending))
                            finally:tx.rollback()
                finally:sa.event.remove(self.engine,"before_cursor_execute",listen)
                # Actual original lane claim was admitted while receipt waited;
                # reserve/arm/send only after known writer and holder return.
                start=monotonic();link=self.reserve(prepared);permit=self.arm(link)
                self.assertEqual("FAKE_ACK_OBSERVED",self.rt.dispatch_sell_fake(permit,fake,verified_fresh_quote=True))
                self.assertEqual("PERMIT_INVALID_OR_SPENT",self.rt.dispatch_sell_fake(permit,fake,verified_fresh_quote=True))
                send_ms=(monotonic()-start)*1000
                self.assertLess(link[1],first) # new receipt behind active cursor
                all_pending.update(self.queue(link,n+1))
                self.assertEqual(n+1,len(fake.requests));self.assertEqual(n+1,len(set(fake.requests)))
            start=monotonic();calls=0
            while any(states()[d]=="PENDING" for d in all_pending):
                self.assertLess(calls,8)
                if c._current.next_at is not None:sleep(max(0,c._current.next_at-monotonic())+.005)
                inv=c.run_current();self.assertEqual("RAN",inv.status);calls+=1
                self.assertEqual("NOT_DUE",c.run_current().status)
            self.assertEqual({d:"APPLIED" for d in all_pending}|{d:"PENDING" for d in history},states())
            self.assertEqual(historical_before,historical())
            count=n if reopen else n+1
            with self.engine.connect() as db:
                self.assertEqual([(10,Decimal(940 if market=="KR" else 930))]*count,db.execute(sa.select(applications.c.applied_qty,applications.c.applied_notional)).all())
                self.assertEqual(2*count,db.execute(sa.select(sa.func.count()).select_from(evidence)).scalar_one())
                self.assertEqual([(0,0)]*count,db.execute(sa.select(self.g.custody.c.holding,self.g.custody.c.orderable).where(
                    self.g.custody.c.market==market,self.g.custody.c.account==self.account,self.g.custody.c.symbol.in_(self.symbols))).all())
            self.assertEqual(count,len(fake.requests));self.assertEqual(count,len(set(fake.requests)))
            print("CURRENT_CONTINUATION_CONTROL",dict(arm=os.environ["CC_V4_BURST_ARM"],market=market,n=n,mode="reopen" if reopen else "sibling",
                calls=calls,elapsed_ms=(monotonic()-start)*1000,claim_ms=None if reopen else claim_ms,
                send_ms=None if reopen else send_ms,reopened_generation=2 if reopen else None,
                orders=count,duplicate=0,historical_rows_unchanged=True,settled_qty=10*count),flush=True)
        finally:self.wire_end();self.cleanup_case()
    def test_kr_reopen(self):self.new_controls("KR",True)
    def test_us_reopen(self):self.new_controls("US",True)
    def test_kr_sibling(self):self.new_controls("KR",False)
    def test_us_sibling(self):self.new_controls("US",False)

    def test_kr_cap(self):
        with patch.dict(os.environ,{"CC_V4_SEND_BLOCK_LOAD":"20"}):self.exercise("KR","ready")
    def test_us_cap(self):
        with patch.dict(os.environ,{"CC_V4_SEND_BLOCK_LOAD":"20"}):self.exercise("US","ready")
    def test_kr_late(self):self.exercise("KR","late")
    def test_us_late(self):self.exercise("US","late")
    def test_kr_ready(self):self.exercise("KR","ready")
    def test_us_ready(self):self.exercise("US","ready")
    def test_kr_receipt_lock(self):self.exercise("KR","receipt")
    def test_us_receipt_lock(self):self.exercise("US","receipt")
    def test_kr_writer_lock(self):self.exercise("KR","writer")
    def test_us_writer_lock(self):self.exercise("US","writer")

class CadenceClockControls(unittest.TestCase):
    def test_clock_and_page_failures(self):
        from trader.compact_core_v4.recovery_cadence import _Cadence
        tick=[0.];c=_Cadence(5,lambda:tick[0],forward_current=True)
        ran=[]
        def work():ran.append(tick[0]);return True
        def schedule():return c.run(work,forward_check=lambda result:result)
        self.assertEqual("RAN",schedule().status);self.assertEqual(.25,c.next_at)
        self.assertEqual("NOT_DUE",schedule().status);self.assertEqual(1,len(ran))
        tick[0]=.25;self.assertEqual("RAN",schedule().status);self.assertEqual(.5,c.next_at)
        tick[0]=.5;self.assertEqual("RAN",schedule().status);self.assertEqual(.75,c.next_at)
        tick[0]=.75;self.assertEqual("RAN",schedule().status);self.assertEqual(5.75,c.next_at)
        tick[0]=7380.;self.assertEqual("RAN",schedule().status);self.assertEqual(7380.25,c.next_at)
        self.assertEqual("NOT_DUE",schedule().status);self.assertEqual(5,len(ran))
        tick[0]=7382.1;self.assertEqual("NOT_DUE",schedule().status);self.assertEqual(5,len(ran));self.assertAlmostEqual(7385.,c.next_at)
        tick[0]=7385.;self.assertEqual("RAN",schedule().status);self.assertAlmostEqual(7385.25,c.next_at)
        tick[0]=7384.9;self.assertEqual("NOT_DUE",schedule().status);self.assertAlmostEqual(7390.,c.next_at)
        tick[0]=7390.;self.assertEqual("RAN",schedule().status)
        tick[0]=float("nan")
        with self.assertRaises(ValueError):schedule()
        self.assertAlmostEqual(7395.,c.next_at)
        tick[0]=7395.
        self.assertEqual("RAN",c.run(lambda:None,forward_check=lambda r:False).status)
        self.assertAlmostEqual(7400.,c.next_at)
        tick[0]=7400.
        with self.assertRaisesRegex(RuntimeError,"source"):
            c.run(lambda:(_ for _ in ()).throw(RuntimeError("source")),forward_check=lambda _:True)
        self.assertAlmostEqual(7405.,c.next_at)
        tick[0]=7405.
        def invalid_end():tick[0]=float("nan");return True
        self.assertEqual("RAN",c.run(invalid_end,forward_check=lambda r:r).status)
        self.assertEqual(float("inf"),c.next_at)
        print("CURRENT_CONTINUATION_CLOCK_CONTROLS cap=3 age=2 no_catchup=1 failure_full=1 invalid_end_fenced=1",flush=True)
