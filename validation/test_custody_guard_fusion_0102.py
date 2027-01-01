"""Isolated current d232 ordinary custody handoff fusion paired and actual PG
writer/row contention. No real source, orders or operating DB.
"""
import os,json,unittest
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from threading import Event,local
from time import perf_counter,perf_counter_ns,sleep,thread_time_ns
from datetime import timedelta
from unittest.mock import patch
from contextlib import ExitStack
import sqlalchemy as sa
from test_native_final_send_profile import ActualProfile
from test_account_custody_generation_handoff_0102 import BalanceGeneration,KRBalanceGeneration
from trader.compact_core_v4.custody_refresh import IsolatedCustodyRefresh
from trader.compact_core_v4.kr_session_runtime import IsolatedKRSessionRuntime
from trader.compact_core_v4.us_session_runtime import IsolatedUSSessionRuntime
from trader.compact_core_v4.recovery_sources import CustodyRow
from test_balance_poll import witness
from trader.settlement.schema import applications,evidence

class CostMixin:
    def attach_cost(self,engine,g):
        tls=self.cost_tls;self.cost_engine=engine;self.cost_g=g
        def after(conn,cur,stmt,params,ctx,many):
            item=getattr(tls,"current",None)
            if item is None:return
            t=stmt.upper()
            if g.writer.name in stmt and "FOR UPDATE" in t:
                assert item.get("writer_acquired") is None
                item["writer_acquired"]=perf_counter_ns()
            if g.custody.name in stmt and "FOR UPDATE" in t:
                item["custody_locks"]+=1
                item["joined_probe"]+=int("SKIP LOCKED" in t)
        def before(conn,cur,stmt,params,ctx,many):
            item=getattr(tls,"current",None)
            if item is not None:
                item["sql"]+=1
                item["dml"]+=int(stmt.lstrip().upper().startswith(("INSERT","UPDATE","DELETE")))
        sa.event.listen(engine,"before_cursor_execute",before);sa.event.listen(engine,"after_cursor_execute",after)
        self.cost_hooks=(engine,before,after)
    def detach_cost(self):
        if getattr(self,"cost_hooks",None):
            e,b,a=self.cost_hooks
            sa.event.remove(e,"before_cursor_execute",b);sa.event.remove(e,"after_cursor_execute",a);self.cost_hooks=None
    def measure(self,work):
        self.cost_tls=local();self.cost_calls=[];self.cost_phases=[];self.cost_hooks=None
        original=IsolatedCustodyRefresh.refresh
        def wrapped(obj,*a,**kw):
            item=dict(symbol=kw["symbol"],sql=0,dml=0,custody_locks=0,joined_probe=0,writer_acquired=None)
            self.cost_tls.current=item;t=perf_counter_ns();cpu=thread_time_ns();status="EXCEPTION"
            try:
                status=original(obj,*a,**kw);return status
            finally:
                ended=perf_counter_ns();writer=item.pop("writer_acquired")
                item.update(status=status,elapsed_ms=(ended-t)/1e6,cpu_ms=(thread_time_ns()-cpu)/1e6,
                    writer_to_return_upper_ms=None if writer is None else (ended-writer)/1e6)
                self.cost_calls.append(item);self.cost_tls.current=None
        try:
            with ExitStack() as stack:
                stack.enter_context(patch.object(IsolatedCustodyRefresh,"refresh",wrapped))
                for cls in (IsolatedUSSessionRuntime,IsolatedKRSessionRuntime):
                    fn=cls.refresh_pb1_balance_source
                    def phase(obj,*a,_fn=fn,**kw):
                        t=perf_counter_ns();status="EXCEPTION"
                        try:
                            r=_fn(obj,*a,**kw);status=r.source_status;return r
                        finally:self.cost_phases.append(dict(status=status,elapsed_ms=(perf_counter_ns()-t)/1e6))
                    stack.enter_context(patch.object(cls,"refresh_pb1_balance_source",phase))
                work()
        finally:self.detach_cost()
        n=int(os.environ["CC_V4_SEND_BLOCK_LOAD"])
        assert len(self.cost_calls)==2*n
        controlled=os.environ["KRUS_BALANCE_HANDOFF_MODE"]!="natural"
        assert len(self.cost_phases)==2+int(controlled)
        assert sum(x["status"]=="BALANCE_SOURCE_VERIFIED" for x in self.cost_phases)==2
        assert sum(x["status"]=="BALANCE_READ_ACTIVE" for x in self.cost_phases)==int(controlled)
        assert all(x["writer_to_return_upper_ms"] is not None for x in self.cost_calls)
        print("CUSTODY_FUSION_COST "+json.dumps(dict(n=n,market=os.environ["CUSTODY_FUSION_MARKET"],
            arm=os.environ["CUSTODY_FUSION_ARM"],mode=os.environ["KRUS_BALANCE_HANDOFF_MODE"],
            slot=int(os.environ["KRUS_BALANCE_HANDOFF_SLOT"]),source_phases=self.cost_phases,calls=self.cost_calls)),flush=True)

class USFusionCost(CostMixin,BalanceGeneration):
    def start(self,n=5):
        c=super().start(n);self.attach_cost(c.engine,c.g)
        # PreparedCoverage cleanup runs after measure returns.
        return c
    def test_cost(self):self.measure(self.test_handoff)

class KRFusionCost(CostMixin,KRBalanceGeneration):
    def setup_case(self,n):
        super().setup_case(n);self.attach_cost(self.engine,self.g)
    def cleanup_case(self):
        self.detach_cost();super().cleanup_case()
    def test_cost(self):self.measure(self.test_handoff_kr)

class CustodyFusionFaults(ActualProfile):
    def test_fault(self):
        market=os.environ["CUSTODY_FUSION_MARKET"];mode=os.environ["CUSTODY_FUSION_MODE"]
        assert market in ("KR","US")
        (self.setup_case if market=="KR" else self.setup_us)(5)
        try:self.exercise_fault(market,mode)
        finally:self.cleanup_case()
    def exercise_fault(self,market,mode):
        self.refresh();rt=self.rt;target=self.symbols[0]
        original_before=self.rows();old_cash=self.economic()
        rows=tuple(CustodyRow(s,10,9) for s in self.symbols)
        candidate=os.environ["CUSTODY_FUSION_ARM"]=="candidate"
        assert self.engine.dialect.name=="postgresql"
        modes=("writer-pending","writer-binding","writer-source","custody-pending","custody-clean","active-sell","active-buy","conflict",
            "foreign-debt","missing","stale","clock","second-clock","bad-fence","stale-bad-fence","uncertain","fill-refresh","wrong-owner")
        assert mode in modes
        key=dict(market=market,account=self.account);phys={**key,"symbol":target}
        tls=local();ready,go=Event(),Event()
        attempts=Counter();pids={};signals={x:Event() for x in ("writer","custody","joined")}
        hold_proof=False;post_publish=Event();publish_release=Event()
        original=rt._custody_refresh.refresh;source_calls=[];source_result=[]
        def before(conn,cur,stmt,params,ctx,many):
            role=getattr(tls,"role",None);t=stmt.upper()
            if role=="target":
                attempts["sql"]+=1
                if self.g.writer.name in stmt and "FOR UPDATE" in t:
                    attempts["writer"]+=1;pids["worker"]=conn.connection.driver_connection.get_backend_pid();signals["writer"].set()
                if self.g.custody.name in stmt and "FOR UPDATE" in t:
                    label="joined" if "SKIP LOCKED" in t else "custody"
                    attempts[label]+=1;signals[label].set()
                if "SELECT" in t and "COUNT(" in t and self.g.binding.name in stmt:
                    attempts["guard"]+=1
        def after(conn,cur,stmt,params,ctx,many):
            role=getattr(tls,"role",None);t=stmt.upper()
            if role=="target" and mode=="clock" and "SELECT" in t and "COUNT(" in t and self.g.binding.name in stmt:
                self.now+=timedelta(seconds=31)
            if role=="publish" and self.g.balance_poll_state.name in stmt and t.startswith("UPDATE") and "verified_token" in stmt:
                pids["holder"]=conn.connection.driver_connection.get_backend_pid()
                post_publish.set();assert publish_release.wait(5)
        def sql_holder(c):pids["holder"]=c.connection.driver_connection.get_backend_pid()
        def wait_edge():
            assert signals["writer"].wait(2)
            end=perf_counter()+1
            while perf_counter()<end:
                with self.engine.connect() as c:
                    z=c.execute(sa.text("SELECT wait_event_type,pg_blocking_pids(pid) FROM pg_stat_activity WHERE pid=:p"),{"p":pids["worker"]}).one_or_none()
                if z and z[0]=="Lock" and pids["holder"] in z[1]:return True
                sleep(.005)
            return False
        def read(scope):
            assert scope==self.scope;source_calls.append(scope)
            v=witness(scope,self.account,self.now,rows);source_result.append(v);return v
        def refresh():
            tls.role="source"
            try:return rt.refresh_pb1_balance_source(read_balance=read)
            finally:tls.role=None
        def wrap(*a,**kw):
            if kw["symbol"]!=target:return original(*a,**kw)
            ready.set();assert go.wait(5)
            if mode in ("bad-fence","stale-bad-fence"):
                f=list(kw["_balance_fence"]);f[4]="bad";kw["_balance_fence"]=tuple(f)
            if mode=="wrong-owner":
                f=list(kw["_balance_fence"]);f[2]="foreign";kw["_balance_fence"]=tuple(f)
            if mode=="second-clock":
                f=list(kw["_balance_fence"]);counters=[]
                def clock():
                    counters.append(1)
                    return self.now if len(counters)==1 else self.now+timedelta(seconds=31)
                f[0]=clock;kw["_balance_fence"]=tuple(f)
            tls.role="target"
            try:return original(*a,**kw)
            finally:tls.role="source"
        def add_receipt(conn,account=self.account,state="PENDING"):
            conn.execute(self.g.receipts.insert().values(market=market,account=account,symbol=target,
                digest="b"*64,attempt_id="fixture-debt",body={},state=state))
        def add_binding(conn):
            owner="PB1" if market=="KR" else "US_STANDARD"
            conn.execute(self.g.binding.insert().values(**phys,epoch=self.scope.epoch,owner=owner,lifecycle="fixture-duplicate"))
        def mutate(conn):
            if mode=="writer-pending":add_receipt(conn)
            elif mode=="writer-binding":add_binding(conn)
            elif mode=="active-sell":conn.execute(self.g.reservations.insert().values(**phys,attempt_id="fixture-sell",
                action_key="a"*64,writer_term=1,client_key="fixture-sell",requested=1,filled=0,terminal=False))
            elif mode=="active-buy":conn.execute(self.buy.reserved.insert().values(**phys,attempt_id="fixture-buy",epoch=self.scope.epoch,
                action_key="a"*64,client_key="fixture-buy",writer_term=1,qty=1,price_micros=100,fee_micros=0,reserved_micros=100,
                currency="KRW" if market=="KR" else "USD",terminal=False))
            elif mode=="conflict":add_receipt(conn,state="CONFLICT")
            elif mode=="foreign-debt":add_receipt(conn,account="f"*64)
            elif mode=="missing":conn.execute(self.g.custody.delete().where(self.g._where(self.g.custody,phys)))
            elif mode in ("stale","stale-bad-fence"):conn.execute(self.g.custody.update().where(self.g._where(self.g.custody,phys)).values(
                snapshot_id="newer",revision=original_before[target]["revision"]+1))
            elif mode in ("uncertain","fill-refresh"):conn.execute(self.g.custody.update().where(self.g._where(self.g.custody,phys)).values(
                uncertain=True,uncertain_reason="FIXTURE_UNRESOLVED" if mode=="uncertain" else "FILL_REQUIRES_FRESH_CUSTODY"))
        edge=False;fallback=False;mutated=None
        sa.event.listen(self.engine,"before_cursor_execute",before);sa.event.listen(self.engine,"after_cursor_execute",after)
        try:
            with patch.object(rt._custody_refresh,"refresh",wrap),ThreadPoolExecutor(max_workers=2) as pool:
                work=pool.submit(refresh)
                try:
                    assert ready.wait(2)
                    if mode=="writer-source":
                        def pub():
                            tls.role="publish"
                            try:return rt.poll_balance_source(read_balance=lambda scope:witness(scope,self.account,self.now,
                                tuple(CustodyRow(s,10,8) for s in self.symbols)))
                            finally:tls.role=None
                        pubwork=pool.submit(pub)
                        assert post_publish.wait(2);go.set();assert wait_edge();edge=True
                        publish_release.set();assert pubwork.result(timeout=3).status=="BALANCE_SOURCE_VERIFIED"
                    elif mode in ("writer-pending","writer-binding","custody-pending","custody-clean"):
                        with self.engine.begin() as c:
                            if mode.startswith("writer"):
                                self.g._locked(c,self.g.writer,key,"term")
                                mutate(c)
                            else:self.g._locked(c,self.g.custody,phys,"holding")
                            sql_holder(c);go.set()
                            assert wait_edge();edge=True
                            if mode.startswith("custody"):
                                assert signals["custody"].is_set()
                                fallback=signals["joined"].is_set()
                                assert fallback==candidate
                                if mode=="custody-pending":add_receipt(c)
                    else:
                        with self.engine.begin() as c:
                            self.g._locked(c,self.g.writer,key,"term");mutate(c)
                        go.set()
                finally:go.set();publish_release.set()
                result=work.result(timeout=5)
        finally:sa.event.remove(self.engine,"before_cursor_execute",before);sa.event.remove(self.engine,"after_cursor_execute",after)
        assert result.source_status=="BALANCE_SOURCE_VERIFIED" and source_calls==[self.scope] and len(source_result)==1
        outcomes=dict(result.outcomes);after=self.rows()
        expected={"writer-pending":"FILL_EVIDENCE_PENDING","writer-binding":"BALANCE_OWNER_UNPROVEN",
            "writer-source":"BALANCE_SOURCE_SUPERSEDED","custody-pending":"FILL_EVIDENCE_PENDING",
            "custody-clean":"CUSTODY_REFRESHED_NO_ORDER_AUTHORITY","active-sell":"BALANCE_ACTIVE_ATTEMPT","active-buy":"BALANCE_ACTIVE_ATTEMPT",
            "conflict":"FILL_EVIDENCE_PENDING","foreign-debt":"CUSTODY_REFRESHED_NO_ORDER_AUTHORITY","missing":"WRITER_OR_CUSTODY_UNPROVEN",
            "stale":"STALE_REFRESH_REVISION","clock":"BALANCE_REFRESH_EVIDENCE_EXPIRED","second-clock":"BALANCE_REFRESH_EVIDENCE_EXPIRED",
            "bad-fence":"BALANCE_SOURCE_SUPERSEDED","stale-bad-fence":"STALE_REFRESH_REVISION","uncertain":"UNRESOLVED_CUSTODY_FENCE",
            "fill-refresh":"CUSTODY_REFRESHED_NO_ORDER_AUTHORITY","wrong-owner":"BALANCE_OWNER_UNPROVEN"}[mode]
        assert outcomes[target]==expected,(mode,outcomes)
        other_expected=("BALANCE_SOURCE_SUPERSEDED" if mode=="writer-source" else "BALANCE_REFRESH_EVIDENCE_EXPIRED" if mode=="clock" else "CUSTODY_REFRESHED_NO_ORDER_AUTHORITY")
        assert all(outcomes[s]==other_expected for s in self.symbols[1:]),outcomes
        if mode=="missing":assert target not in after
        elif expected=="CUSTODY_REFRESHED_NO_ORDER_AUTHORITY":
            assert (after[target]["holding"],after[target]["orderable"],after[target]["revision"],after[target]["uncertain"])==(10,9,original_before[target]["revision"]+1,False)
        elif mode in ("stale","stale-bad-fence"):
            assert after[target]["revision"]==original_before[target]["revision"]+1 and after[target]["snapshot_id"]=="newer"
        elif mode=="uncertain":assert after[target]["uncertain"] and after[target]["uncertain_reason"]=="FIXTURE_UNRESOLVED" and after[target]["snapshot_id"]==original_before[target]["snapshot_id"]
        else:assert after[target]==original_before[target],(mode,after[target],original_before[target])
        assert self.economic()==old_cash
        if mode=="foreign-debt":assert self.count(self.g.receipts)==1
        elif mode in ("writer-pending","custody-pending","conflict"):assert self.count(self.g.receipts)==1
        else:assert self.count(self.g.receipts)==0
        assert self.count(self.g.dispatch_journal)==self.count(self.g.ack_bindings)==0
        print("CUSTODY_FUSION_FAULT "+json.dumps(dict(market=market,mode=mode,arm=os.environ["CUSTODY_FUSION_ARM"],status=outcomes[target],
            sibling_status=other_expected,writer_or_row_edge=edge,fallback=fallback,trace=dict(attempts),native_source_callbacks=1,
            source_generation_replaced=mode=="writer-source",economics_unchanged=True,fake=0,auth=False)),flush=True)
    def rows(self):
        with self.engine.connect() as c:
            return {r["symbol"]:dict(r) for r in c.execute(sa.select(self.g.custody).where(self.g.custody.c.market==self.scope.market,
                self.g.custody.c.account==self.account,self.g.custody.c.symbol.in_(self.symbols))).mappings().all()}
    def count(self,table):
        with self.engine.connect() as c:return c.execute(sa.select(sa.func.count()).select_from(table)).scalar_one()
    def economic(self):
        with self.engine.connect() as c:return {t.name:[dict(r) for r in c.execute(sa.select(t)).mappings().all()] for t in
            (self.buy.cash,applications,evidence,self.g.ack_bindings,self.g.dispatch_journal)}
