"""Read-only instrumentation of actual isolated native KR/US SELL lifecycle.

No product edits. Raw fixture WS/ACK/KR cumulative book and normalized US
receipt; one original complete account callback, no authenticated/live source.
"""
from datetime import datetime,timedelta
from decimal import Decimal
from zoneinfo import ZoneInfo
from time import perf_counter_ns,thread_time_ns
from unittest.mock import patch
from contextlib import ExitStack
from collections import Counter,defaultdict
import cProfile,pstats,os,unittest
import sqlalchemy as sa

from validation_native_writer_blocked_transport import NativeWriterContention
from test_native_quote_runtime_bridge import BridgeFixture,kr_trade
from test_us_prepared_lifecycle import PreparedLifecycle
import test_us_session_runtime as us
from trader.execution_state import SemanticActionIdentity
from trader.compact_core_v4.native_ws_ingress import NativeSubscription
from trader.compact_core_v4.decision_events import Lane,ClockSource
from trader.compact_core_v4.preio_fence import FakeTransport,IsolatedPreIOFence
from trader.compact_core_v4.native_quote_generation_fence import NativeQuoteGenerationFence
from trader.compact_core_v4 import balance_custody_evidence as balance
from trader.compact_core_v4.kr_ack_evidence import RetainedKRAck
from trader.compact_core_v4.kr_sell_native_amount import NativeKRSellBook,raw_rows_digest
from trader.settlement.schema import applications,evidence

class ActualProfile(BridgeFixture,NativeWriterContention):
    def frame(self,symbol):
        source=self.now-timedelta(seconds=1)
        if self.scope.market=="US":return PreparedLifecycle.native_packet(symbol,source,93)
        kst=source.astimezone(ZoneInfo("Asia/Seoul"))
        fields=kr_trade(symbol,"94").split("|")[-1].split("^")
        fields[1]=kst.strftime("%H%M%S");fields[33]=kst.strftime("%Y%m%d")
        fields[6]="94";fields[10]="95";fields[11]="94"
        return "0|H0STCNT0|1|"+"^".join(fields)
    def claim_native(self,symbol,i):
        self.assertEqual(1,self.receive(self.frame(symbol)).queued)
        self.assertEqual("QUEUED",self.bridge.dispatch_one(symbol))
        out=self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1);self.assertEqual("CLAIMED",out.status)
        c=out.claim;self.assertEqual(symbol,c.item.event.symbol)
        self.assertEqual(ClockSource.NATIVE_EXCHANGE,c.item.event.clock_source)
        self.assertEqual(1,(c.item.event.observed_at-c.item.event.source_at).total_seconds())
        self.assertEqual(self.s.owner.generation,c.item.event.generation)
        if self.scope.market=="KR":
            args=self.native(symbol,94,i);args["custody_snapshot_id"]=self.snapshots[symbol];ident=None
        else:
            _,args=us.hard_fixture(self.scope,93,symbol=symbol,cycle="cycle-"+symbol)
            args.pop("now");args["holdings"]=self.hp
            ident=SemanticActionIdentity("practice",self.account,"US",self.scope.epoch,"US_STANDARD","cycle-"+symbol,
                "SELL:HARD_STOP_FULL_EXIT",self.scope.trading_date)
            args.update(identity=ident,attempt_id=f"attempt-{symbol}-{i}",client_order_key=f"client-{symbol}-{i}",
                writer_term=1,custody_snapshot_id=self.snapshots[symbol],verified_fresh_custody=True)
        return c,args,ident
    def settle(self,link,i):
        ident,attempt,client,symbol=link;broker=f"{200+i:010d}"
        if self.scope.market=="KR":
            with self.engine.connect() as c:j=c.execute(sa.select(self.g.dispatch_journal).where(self.g.dispatch_journal.c.attempt_id==attempt)).mappings().one()
            ack=RetainedKRAck("ORIGINAL_SUBMIT_RECEIPT",True,j["kr_native_intent"],j["token_digest"],
                self.now+timedelta(milliseconds=500),{"rt_cd":"0","output":{"ODNO":broker}})
            self.assertEqual("ACK_BOUND_NO_DISPATCH",self.rt.receipts.bind_sell_ack(identity=ident,symbol=symbol,
                attempt_id=attempt,client_key=client,receipt=ack))
        else:self.assertEqual("ACK_BOUND_NO_DISPATCH",us.ack(self.rt,ident,symbol,attempt,client,broker,"SELL"))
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
            self.assertEqual("APPLIED",drain(d));self.assertEqual("APPLIED",drain(d))
    def run_profile(self,market):
        n=int(os.environ["CC_V4_SEND_BLOCK_LOAD"])
        (self.setup_case if market=="KR" else self.setup_us)(n)
        try:self.exercise_profile(n)
        finally:
            self.wire_end();self.cleanup_case()
    def exercise_profile(self,n):
        self.refresh()
        subs=[NativeSubscription(s,"NASDAQ") if self.scope.market=="US" else NativeSubscription(s) for s in self.symbols]
        self.wire_start(self.rt,subs)
        fake=FakeTransport();phase=["none"];counts=defaultdict(Counter);sql_ms=defaultdict(list)
        groups=defaultdict(list);samples=defaultdict(list);timed=os.getenv("CC_V4_FINAL_SEND_PROFILE")=="1"
        prof=cProfile.Profile()
        def before(c,cur,stmt,params,ctx,many):
            ctx._v4_profile_start=perf_counter_ns();ctx._v4_profile_phase=phase[0]
            counts[phase[0]]["sql"]+=1
            if "FOR UPDATE" in stmt.upper():counts[phase[0]]["lock_sql"]+=1
            if stmt.lstrip().upper().startswith(("INSERT","UPDATE","DELETE")):counts[phase[0]]["dml"]+=1
        def after(c,cur,stmt,params,ctx,many):sql_ms[ctx._v4_profile_phase].append((perf_counter_ns()-ctx._v4_profile_start)/1e6)
        def wrap(name,fn):
            def measured(*a,**kw):
                p=phase[0];start=perf_counter_ns();cpu=thread_time_ns()
                try:return fn(*a,**kw)
                finally:groups[(p,name)].append(((perf_counter_ns()-start)/1e6,(thread_time_ns()-cpu)/1e6))
            return measured
        def run(p,fn,*a):
            phase[0]=p;start=perf_counter_ns();cpu=thread_time_ns()
            if timed and p in ("arm","dispatch"):prof.enable()
            try:return fn(*a)
            finally:
                if timed and p in ("arm","dispatch"):prof.disable()
                samples[p].append(((perf_counter_ns()-start)/1e6,(thread_time_ns()-cpu)/1e6))
        sa.event.listen(self.engine,"before_cursor_execute",before);sa.event.listen(self.engine,"after_cursor_execute",after)
        start=perf_counter_ns()
        try:
            with ExitStack() as st:
                st.enter_context(patch.object(type(self.rt),"_linked",wrap("runtime_linked",type(self.rt)._linked)))
                st.enter_context(patch.object(IsolatedPreIOFence,"_check",wrap("preio_check",IsolatedPreIOFence._check)))
                st.enter_context(patch.object(NativeQuoteGenerationFence,"linked_item",wrap("linked_item",NativeQuoteGenerationFence.linked_item)))
                st.enter_context(patch.object(balance,"account_balance_current",wrap("account_balance",balance.account_balance_current)))
                for i,symbol in enumerate(self.symbols,1):
                    claim=run("quote_claim",self.claim_native,symbol,i)
                    link=run("reserve",self.reserve,claim)
                    permit=run("arm",self.arm,link)
                    def dispatch():
                        self.assertEqual("FAKE_ACK_OBSERVED",self.rt.dispatch_sell_fake(permit,fake,verified_fresh_quote=True))
                        self.assertEqual("PERMIT_INVALID_OR_SPENT",self.rt.dispatch_sell_fake(permit,fake,verified_fresh_quote=True))
                    run("dispatch",dispatch)
                    run("receipt",self.settle,link,i)
        finally:
            sa.event.remove(self.engine,"before_cursor_execute",before);sa.event.remove(self.engine,"after_cursor_execute",after)
        elapsed=(perf_counter_ns()-start)/1e6
        self.assertEqual(n,len(fake.requests));self.assertEqual(n,len(set(fake.requests)))
        with self.engine.connect() as c:
            self.assertEqual([(10,10,True)]*n,c.execute(sa.select(self.g.reservations.c.requested,self.g.reservations.c.filled,self.g.reservations.c.terminal)).all())
            self.assertEqual([(10,Decimal(940 if self.scope.market=="KR" else 930))]*n,
                c.execute(sa.select(applications.c.applied_qty,applications.c.applied_notional)).all())
            self.assertEqual(2*n,c.execute(sa.select(sa.func.count()).select_from(evidence)).scalar_one())
            self.assertEqual(2*n,c.execute(sa.select(sa.func.count()).select_from(self.g.receipts).where(self.g.receipts.c.state=="APPLIED")).scalar_one())
            self.assertEqual([(0,0)]*n,c.execute(sa.select(self.g.custody.c.holding,self.g.custody.c.orderable).where(self.g.custody.c.market==self.scope.market,self.g.custody.c.account==self.account,self.g.custody.c.symbol.in_(self.symbols))).all())
        self.assertEqual(n,len(groups[("arm","preio_check")]))
        self.assertEqual(n,len(groups[("dispatch","preio_check")]))
        self.assertEqual(n,len(groups[("arm","linked_item")]))
        self.assertEqual(n,len(groups[("dispatch","linked_item")]))
        print("NATIVE_FINAL_SEND_PROFILE",dict(market=self.scope.market,n=n,profiled=timed,elapsed=elapsed,
            phases={p:dict(samples=v,counts=dict(counts[p]),sql_ms=sum(sql_ms[p])) for p,v in samples.items()},
            groups={p+":"+k:v for (p,k),v in groups.items()},orders=n,duplicate=0,settled_qty=10*n),flush=True)
        if timed:
            stats=pstats.Stats(prof)
            chosen=[]
            for (f,line,fn),(cc,nc,tt,ct,callers) in stats.stats.items():
                if any(x in f for x in ("/sqlalchemy/sql/","/sqlalchemy/engine/","/compact_core_v4/preio_fence.py","/compact_core_v4/native_quote_generation_fence.py","/compact_core_v4/balance_custody_evidence.py","/compact_core_v4/decision_payload.py")):
                    chosen.append((f.rsplit("/",3)[-3:],line,fn,nc,tt*1000,ct*1000))
            print("NATIVE_FINAL_SEND_CPROFILE",dict(market=self.scope.market,n=n,top=sorted(chosen,key=lambda x:-x[-1])[:35]),flush=True)
    def test_kr_profile(self):self.run_profile("KR")
    def test_us_profile(self):self.run_profile("US")
