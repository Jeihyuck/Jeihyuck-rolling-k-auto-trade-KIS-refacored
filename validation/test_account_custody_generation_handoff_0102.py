"""Approved d232 current account lease and per-symbol custody handoff baseline.
Synthetic native-shaped complete balance, real PG and actual native WS ACK,
entry/protection and fake receipt paths; not live KIS or a scheduler SLA.
"""
import os,json,unittest
from concurrent.futures import ThreadPoolExecutor
from threading import Event,local
from time import perf_counter_ns
from decimal import Decimal
from datetime import timedelta
from collections import Counter
from unittest.mock import patch
import sqlalchemy as sa
from test_us_prepared_protection_gate import PreparedCoverage
from test_us_prepared_lifecycle import hard_fixture
from test_us_session_runtime import ack,receipt
from test_balance_poll import witness
from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.recovery_sources import CustodyRow
from trader.compact_core_v4.us_entry_policy import evaluate_us_frozen_entry_policy
from trader.compact_core_v4.us_entry_advisory import evaluate_us_entry_advisory
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.execution_state import SemanticActionIdentity
from trader.settlement.schema import applications,evidence
from tests.compact_core_v4.test_us_entry_advisory import build,PREP,THRESHOLDS

def native_candidates(c):
    # Exact original prepared selection and eight distinct candidate inputs;
    # actual native dual-clock WS ingress, original timing and frozen policy.
    selected=c.snapshot.selection
    symbols=tuple(sorted(c.runtime._workset.entry_candidates))
    assert len(symbols)==8
    seen={}
    for symbol in symbols:
        item,q,now,_=build(c.us,38,symbol=symbol)
        assert now==c.now
        if symbol==c.symbol:q=c.inputs["quote"]
        else:q=c.native_quote(symbol,q.last,bid=q.bid,ask=q.ask)
        row=next(x for x in selected.pool.rows if x.symbol==symbol)
        policy=c.policy|dict(candidate=c.policy["candidate"]|dict(symbol=symbol,atr_pct=row.value,
            atr_status=row.status,rank_final30=selected.final_symbols.index(symbol)+1))
        timing=evaluate_us_entry_advisory(item,quote=q,now=now,style="ENTRY_PULLBACK",prep=PREP,
            thresholds=THRESHOLDS,verified_quote_owner=True,max_quote_age=timedelta(seconds=15))
        reason,qty,admission=evaluate_us_frozen_entry_policy(scope=c.us,symbol=symbol,style="ENTRY_PULLBACK",
            now=now,final_qty=2,**policy)
        seen[symbol]=dict(timing=timing["state"],reason=reason,qty=qty)
        assert timing["state"]=="READY" and reason=="US_NATIVE_POLICY_ADVISORY_ALLOWED" and admission is not None
    return seen

def ms(t):return (perf_counter_ns()-t)/1e6

class BalanceGeneration(PreparedCoverage):
    def test_handoff(self):
        n=int(os.environ["CC_V4_SEND_BLOCK_LOAD"]);mode=os.environ["KRUS_BALANCE_HANDOFF_MODE"]
        assert mode in ("natural","controlled-hold","controlled-sell","controlled-stale-sell")
        c=self.start(n);rt=c.runtime;assert c.engine.dialect.name=="postgresql"
        sell_only=mode in ("controlled-sell","controlled-stale-sell")
        sold_symbol=c.held[-1] if mode=="controlled-stale-sell" else c.held[0]
        c.prove_current_protection()
        assert c.proof_source_calls==1 and len(c.protection_snaps)==n
        old=dict(c.protection_snaps);decisions=native_candidates(c);entry=self.claim(eight=True)
        old_poll,old_custody=self.account_rows(c)
        assert old_poll["active_token"] is None and old_poll["failures"]==0
        old_token=old_poll["verified_token"]
        assert all(r["account_source_proof"]["source_token"]==old_token for r in old_custody.values())
        # Same original market clock and independently complete same native
        # quantity data; only actual source lease/generation changes.
        rows=tuple(CustodyRow(s,10,10) for s in c.held)
        source_enter,source_release=Event(),Event()
        first_done,first_release=Event(),Event()
        if mode=="natural":source_release.set();first_release.set()
        traces=Counter();timings={};methods=[];calls=[];tls=local()
        original=rt._custody_refresh.refresh
        pre=perf_counter_ns()
        def sql(db,cur,stmt,params,ctx,many):
            if not getattr(tls,"refresh",False):return
            t=stmt.upper();traces["sql"]+=1
            traces["writer_lock"]+=int(c.g.writer.name in stmt and "FOR UPDATE" in t)
            traces["custody_lock"]+=int(c.g.custody.name in stmt and "FOR UPDATE" in t)
            traces["custody_update"]+=int(stmt.lstrip().upper().startswith("UPDATE "+c.g.custody.name.upper()))
            traces["poll_update"]+=int(stmt.lstrip().upper().startswith("UPDATE "+c.g.balance_poll_state.name.upper()))
        def checkout(*a):
            if getattr(tls,"refresh",False):traces["checkout"]+=1
        def read(scope):
            assert scope==c.us;calls.append(scope);timings["source_enter_ms"]=ms(pre);source_enter.set()
            assert source_release.wait(5)
            value=witness(scope,c.account,c.now,rows)
            timings["source_return_ms"]=ms(pre);return value
        def wrapped(*a,**kw):
            sym=kw["symbol"];t=perf_counter_ns()
            result=original(*a,**kw);elapsed=ms(t)
            methods.append(dict(symbol=sym,status=result,start_ms=(t-pre)/1e6,returned_ms=ms(pre),elapsed_ms=elapsed,
                snapshot=kw["new_snapshot_id"]))
            want="STALE_REFRESH_REVISION" if mode=="controlled-stale-sell" and sym==sold_symbol else "CUSTODY_REFRESHED_NO_ORDER_AUTHORITY"
            assert result==want,(sym,result,want)
            if len(methods)==1:
                first_done.set();assert first_release.wait(5)
            return result
        def refresh():
            tls.refresh=True
            try:return rt.refresh_pb1_balance_source(read_balance=read)
            finally:timings["refresh_return_ms"]=ms(pre);tls.refresh=False
        def hold_at(symbol,snapshot,mark=100):
            q,args=hard_fixture(c.us,mark,symbol=symbol,cycle="cycle-"+symbol)
            q=c.native_quote(symbol,mark);args.pop("now");args["holdings"]=c.holdings()
            assert rt.offer_quote(q)==("QUEUED",)
            claim=rt.claim_next(Lane.PB1_PROTECTION,term=1).claim
            assert claim.item.event.symbol==symbol
            risk=dict(scope=c.us,symbol=symbol,contract_sha=args["evidence"]["contract_sha"],verified_native_risk_row=True,pilot_enabled=False)
            runner=args["evidence"]|dict(verified_high=100.,high_verified=True,trend_state="HEALTHY",trend_verified=True,
                partial_stage_status="NOT_TRIGGERED",final_stage_status="NOT_TRIGGERED",
                atr_evidence=dict(valid=True,atr14=1.,two_completed_below_stop=False,stop=90.))
            def finish(snap):return rt.complete_pb1_hold(claim,**args,risk_witness=risk,runner_evidence=runner,custody_snapshot_id=snap)
            return claim,args,finish
        def sell(claim,args,sym,snapshot):
            t=perf_counter_ns()
            ident=SemanticActionIdentity("practice",c.account,"US",c.us.epoch,"US_STANDARD","cycle-"+sym,
                "SELL:HARD_STOP_FULL_EXIT",c.us.trading_date)
            kw=dict(identity=ident,attempt_id="sibling",client_order_key="sibling",writer_term=1,
                custody_snapshot_id=snapshot,verified_fresh_custody=True)
            result=rt.reserve_hard_stop(claim,**args,**kw)
            assert result.status=="LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",result.status
            permit=rt.arm_sell(identity=ident,symbol=sym,attempt_id="sibling",writer_term=1,
                custody_snapshot_id=snapshot,verified_fresh_quote=True)
            assert permit is not None
            fake=FakeTransport("lost_ack")
            assert rt.dispatch_sell_fake(permit,fake,verified_fresh_quote=True)=="FAKE_ACK_LOST"
            assert rt.dispatch_sell_fake(permit,fake,verified_fresh_quote=True)=="PERMIT_INVALID_OR_SPENT" and fake.requests==["sibling"]
            timings["sell_claim_to_fake_ms"]=ms(t)
            assert ack(rt,ident,sym,"sibling","sibling","000093","SELL")=="ACK_BOUND_NO_DISPATCH"
            ds=[]
            for qty in (4,10):
                d=rt.receipts.receive(identity=ident,symbol=sym,attempt_id="sibling",
                    observation=receipt(ident,"sibling","93" if qty==4 else "000093","SELL",10,qty,"93"),authoritative_fill=True)
                assert rt.receipts.drain(d)==rt.receipts.drain(d)=="APPLIED";ds.append(d)
            timings["sell_claim_to_full_ms"]=ms(t);return ds
        first,last=c.held[0],c.held[-1];tail_finish=None;sell_ds=[];buy_ds=[]
        active_probe=partial_probe=tail_denial=early_hold=sell_before_release=False
        sa.event.listen(c.engine,"before_cursor_execute",sql);sa.event.listen(c.engine,"checkout",checkout)
        try:
            with patch.object(rt._custody_refresh,"refresh",wrapped),ThreadPoolExecutor(max_workers=1) as pool:
                work=pool.submit(refresh)
                try:
                    assert source_enter.wait(2)
                    if mode!="natural":
                        active,stale=self.account_rows(c)
                        assert active["active_token"] and active["verified_token"]==old_token and stale==old_custody
                        self.deny(entry);active_probe=True
                        def no_read(_):raise AssertionError("competing active lease must not call source")
                        busy=rt.refresh_pb1_balance_source(read_balance=no_read)
                        assert busy.source_status=="BALANCE_READ_ACTIVE" and not busy.snapshots
                    source_release.set()
                    assert first_done.wait(2)
                    if mode!="natural":
                        current,prefix=self.account_rows(c)
                        token=current["verified_token"]
                        assert token!=old_token and current["active_token"] is None and current["failures"]==0
                        assert len(methods)==1 and methods[0]["symbol"]==first
                        assert prefix[first]["account_source_proof"]["source_token"]==token
                        assert all(prefix[s]==old_custody[s] for s in c.held[1:])
                        self.deny(entry);partial_probe=True
                        c.protection_snaps[first]=methods[0]["snapshot"]
                        if mode=="controlled-hold":
                            _,_,early=hold_at(first,c.protection_snaps[first])
                            assert early(c.protection_snaps[first])=="US_NATIVE_PROTECTION_HOLD_RECORDED"
                            early_hold=True
                            _,_,tail_finish=hold_at(last,old[last])
                            assert tail_finish(old[last])=="US_PROTECTION_HOLD_UNPROVEN"
                            tail_denial=True
                        else:
                            snap=c.protection_snaps[sold_symbol]
                            claim,args,check=hold_at(sold_symbol,snap,93)
                            assert check(snap)=="US_HARD_STOP_REQUIRES_ORDER"
                            sell_ds=sell(claim,args,sold_symbol,snap)
                            assert not work.done() and len(methods)==1
                            sell_before_release=True
                finally:source_release.set();first_release.set()
                outcome=work.result(timeout=5)
        finally:
            sa.event.remove(c.engine,"before_cursor_execute",sql);sa.event.remove(c.engine,"checkout",checkout)
        assert outcome.source_status=="BALANCE_SOURCE_VERIFIED" and len(calls)==1 and len(outcome.snapshots)==n-int(mode=="controlled-stale-sell")
        assert [x["symbol"] for x in methods]==list(c.held)
        assert sum(x["status"]=="CUSTODY_REFRESHED_NO_ORDER_AUTHORITY" for x in methods)==n-int(mode=="controlled-stale-sell")
        assert traces["writer_lock"]==n+2 and traces["custody_lock"]==n and traces["custody_update"]==n-int(mode=="controlled-stale-sell") and traces["poll_update"]==2,traces
        c.protection_snaps=dict(outcome.snapshots)
        after,by=self.account_rows(c);token=after["verified_token"]
        assert token!=old_token and after["active_token"] is None and after["failures"]==0
        for symbol in c.held:
            if sell_only and symbol==sold_symbol:
                assert (by[symbol]["holding"],by[symbol]["orderable"])==(0,0);continue
            assert by[symbol]["snapshot_id"]==c.protection_snaps[symbol]
            assert by[symbol]["revision"]==old_custody[symbol]["revision"]+1
            assert by[symbol]["account_source_proof"]["source_token"]==token
        if not sell_only:
            if tail_finish:
                assert tail_finish(c.protection_snaps[last])=="US_NATIVE_PROTECTION_HOLD_RECORDED"
            pending=set(c.held)-({first,last} if mode=="controlled-hold" else set())
            c.prove_current_protection(refresh=False,symbols=pending)
            assert self.reserve(entry)=="LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED"
            permit,checks=self.arm();assert permit is not None
            fake=FakeTransport("lost_ack")
            assert rt.dispatch_buy_fake(permit,fake,**checks)=="FAKE_ACK_LOST"
            assert rt.dispatch_buy_fake(permit,fake,**checks)=="PERMIT_INVALID_OR_SPENT" and fake.requests==["a"]
            ident=c.inputs["identity"];sym=c.symbol;price=c.inputs["limit_price"]
            assert ack(rt,ident,sym,"a","a","000092","BUY")=="BUY_ACK_BOUND_NO_DISPATCH"
            claim,args,check=hold_at(first,c.protection_snaps[first],93)
            assert check(c.protection_snaps[first])=="US_HARD_STOP_REQUIRES_ORDER"
            sell_ds=sell(claim,args,first,c.protection_snaps[first])
            for qty in (1,2):
                d=rt.receipts.receive(identity=ident,symbol=sym,attempt_id="a",
                    observation=receipt(ident,"a","92" if qty==1 else "000092","BUY",2,qty,str(price)),authoritative_fill=True)
                assert rt.receipts.drain(d)==rt.receipts.drain(d)=="APPLIED";buy_ds.append(d)
        else:
            assert self.reserve(entry)=="CASH_UNPROVEN"
            assert c.count(c.buy.reserved)==0
        with c.engine.connect() as db:
            apps=db.execute(sa.select(applications)).mappings().all()
            expected=[("SELL",10,Decimal(930),10)]
            if not sell_only:expected.insert(0,("BUY",2,c.inputs["limit_price"]*2,2))
            assert sorted((x["side"],x["applied_qty"],x["applied_notional"],x["priced_qty"]) for x in apps)==expected
            for x in apps:
                ev=db.execute(sa.select(evidence).where(evidence.c.settlement_key==x["settlement_key"])).mappings().all()
                assert len(ev)==2 and any(r["evidence_id"]==x["last_evidence_id"] for r in ev)
            assert db.execute(sa.select(sa.func.count()).select_from(c.g.receipts).where(
                c.g.receipts.c.digest.in_(tuple(buy_ds+sell_ds)),c.g.receipts.c.state=="APPLIED")).scalar_one()==len(buy_ds+sell_ds)
            cash=db.execute(sa.select(c.buy.cash).where(c.buy.cash.c.market=="US")).mappings().one()
            assert cash["uncertain"]
            e=rt._inbox.events;k=rt._inbox.key(c.us,Lane.ENTRY)
            states=db.execute(sa.select(e.c.state).where(e.c.lane_key==k)).scalars().all()
            assert sorted(states)==(["CLAIMED"] if sell_only else ["DONE"])+["PENDING"]*7
        assert c.count(c.g.ack_bindings)==c.count(c.g.dispatch_journal)==len(expected)
        assert c.count(c.g.receipts)==len(expected)*2
        print("US_BALANCE_GENERATION_BASELINE "+json.dumps(dict(n=n,mode=mode,slot=int(os.getenv("KRUS_BALANCE_HANDOFF_SLOT","0")),
            candidates=len(decisions),actual_source_callbacks=1,initial_source_callbacks=c.proof_source_calls,
            source_active_old_buy_denied=active_probe,partial_old_buy_denied=partial_probe,tail_old_hold_denied=tail_denial,
            first_current_hold=early_hold,sell_before_tail_release=sell_before_release,sold_symbol=sold_symbol,stale_tail_sell=mode=="controlled-stale-sell",sql=dict(traces),
            timings=timings,handoffs=methods,source_return_to_first_ms=methods[0]["returned_ms"]-timings["source_return_ms"],
            source_return_to_last_ms=methods[-1]["returned_ms"]-timings["source_return_ms"],
            first_to_last_ms=methods[-1]["returned_ms"]-methods[0]["returned_ms"],buy_fake=len(buy_ds)//2,sell_fake=1,
            ack_count=len(expected),receipts=len(buy_ds+sell_ds),duplicate=0,economics_verified=True,real_auth=False,
            whole_ms=ms(pre))),flush=True)
    def account_rows(self,c):
        with c.engine.connect() as db:
            p=db.execute(sa.select(c.g.balance_poll_state).where(c.g.balance_poll_state.c.market=="US",c.g.balance_poll_state.c.account==c.account)).mappings().one()
            rr=db.execute(sa.select(c.g.custody).where(c.g.custody.c.market=="US",c.g.custody.c.account==c.account,
                c.g.custody.c.symbol.in_(c.held))).mappings().all()
        assert len(rr)==len(c.held)
        return dict(p),{r["symbol"]:dict(r) for r in rr}

from test_native_final_send_profile import ActualProfile
from trader.compact_core_v4.native_ws_ingress import NativeSubscription
from trader.compact_core_v4.balance_custody_evidence import account_balance_current
from types import SimpleNamespace

class KRBalanceGeneration(ActualProfile):
    def test_handoff_kr(self):
        n=int(os.environ["CC_V4_SEND_BLOCK_LOAD"]);mode=os.environ["KRUS_BALANCE_HANDOFF_MODE"]
        assert mode in ("natural","controlled-sell")
        self.setup_case(n)
        try:self.exercise_kr(n,mode)
        finally:self.wire_end();self.cleanup_case()
    def exercise_kr(self,n,mode):
        self.refresh();self.wire_start(self.rt,[NativeSubscription(s) for s in self.symbols])
        rt=self.rt;first,last=self.symbols[0],self.symbols[-1];old=dict(self.snapshots)
        rows=tuple(CustodyRow(s,10,10) for s in self.symbols)
        calls=[];methods=[];tls=local();trace=Counter();timings={}
        source_enter,source_release=Event(),Event();first_done,first_release=Event(),Event()
        if mode=="natural":source_release.set();first_release.set()
        pre=perf_counter_ns();original=rt._custody_refresh.refresh
        def sql(db,cur,stmt,params,ctx,many):
            if not getattr(tls,"refresh",False):return
            t=stmt.upper();trace["sql"]+=1
            trace["writer_lock"]+=int(self.g.writer.name in stmt and "FOR UPDATE" in t)
            trace["custody_lock"]+=int(self.g.custody.name in stmt and "FOR UPDATE" in t)
            trace["custody_update"]+=int(stmt.lstrip().upper().startswith("UPDATE "+self.g.custody.name.upper()))
            trace["poll_update"]+=int(stmt.lstrip().upper().startswith("UPDATE "+self.g.balance_poll_state.name.upper()))
        def checkout(*a):
            if getattr(tls,"refresh",False):trace["checkout"]+=1
        def read(scope):
            assert scope==self.scope;calls.append(scope)
            timings["source_enter_ms"]=ms(pre);source_enter.set();assert source_release.wait(5)
            value=witness(scope,self.account,self.now,rows)
            timings["source_return_ms"]=ms(pre);return value
        def refresh():
            tls.refresh=True
            try:return rt.refresh_pb1_balance_source(read_balance=read)
            finally:timings["refresh_return_ms"]=ms(pre);tls.refresh=False
        def wrapped(*a,**kw):
            t=perf_counter_ns();result=original(*a,**kw)
            methods.append(dict(symbol=kw["symbol"],status=result,start_ms=(t-pre)/1e6,returned_ms=ms(pre),
                elapsed_ms=ms(t),snapshot=kw["new_snapshot_id"]))
            assert result=="CUSTODY_REFRESHED_NO_ORDER_AUTHORITY"
            if len(methods)==1:first_done.set();assert first_release.wait(5)
            return result
        def current(symbol,snap):
            key=dict(market="KR",account=self.account);phys={**key,"symbol":symbol}
            with self.engine.begin() as db:
                writer=self.g._locked(db,self.g.writer,key,"term")
                row=self.g._locked(db,self.g.custody,phys,"holding")
                assert writer["term"]==1 and writer["epoch"]==self.scope.epoch and row["snapshot_id"]==snap
                bind=db.execute(sa.select(self.g.binding).where(self.g._where(self.g.binding,{**phys,"epoch":self.scope.epoch}))).mappings().one()
                return account_balance_current(row,self.scope,SimpleNamespace(strategy_owner=bind["owner"],lifecycle_id=bind["lifecycle"]),
                    1,lambda:self.now,conn=db,gateway=self.g)
        assert current(first,old[first]) and current(last,old[last])
        wire_fake=FakeTransport();early=False;active_denied=tail_denied=False
        def full(symbol,i):
            t=perf_counter_ns();link=self.reserve(self.claim_native(symbol,i));permit=self.arm(link)
            assert rt.dispatch_sell_fake(permit,wire_fake,verified_fresh_quote=True)=="FAKE_ACK_OBSERVED"
            assert rt.dispatch_sell_fake(permit,wire_fake,verified_fresh_quote=True)=="PERMIT_INVALID_OR_SPENT"
            timings["sell_"+symbol+"_fake_ms"]=ms(t)
            self.settle(link,i);timings["sell_"+symbol+"_full_ms"]=ms(t)
        sa.event.listen(self.engine,"before_cursor_execute",sql);sa.event.listen(self.engine,"checkout",checkout)
        try:
            with patch.object(rt._custody_refresh,"refresh",wrapped),ThreadPoolExecutor(max_workers=1) as pool:
                work=pool.submit(refresh)
                try:
                    assert source_enter.wait(2)
                    if mode!="natural":
                        assert not current(last,old[last]);active_denied=True
                        def no_read(_):raise AssertionError("active lease called source")
                        assert rt.refresh_pb1_balance_source(read_balance=no_read).source_status=="BALANCE_READ_ACTIVE"
                    source_release.set();assert first_done.wait(2)
                    if mode!="natural":
                        assert len(methods)==1 and methods[0]["symbol"]==first
                        self.snapshots[first]=methods[0]["snapshot"]
                        assert current(first,self.snapshots[first]) and not current(last,old[last]);tail_denied=True
                        full(first,1);assert not work.done() and len(methods)==1;early=True
                finally:source_release.set();first_release.set()
                result=work.result(timeout=5)
        finally:
            sa.event.remove(self.engine,"before_cursor_execute",sql);sa.event.remove(self.engine,"checkout",checkout)
        assert result.source_status=="BALANCE_SOURCE_VERIFIED" and len(result.snapshots)==n and calls==[self.scope]
        assert [x["symbol"] for x in methods]==list(self.symbols)
        assert trace["writer_lock"]==n+2 and trace["custody_lock"]==n and trace["custody_update"]==n and trace["poll_update"]==2,trace
        self.snapshots=dict(result.snapshots)
        for i,symbol in enumerate(self.symbols,1):
            if early and symbol==first:continue
            assert current(symbol,self.snapshots[symbol]);full(symbol,i)
        assert len(wire_fake.requests)==len(set(wire_fake.requests))==n
        with self.engine.connect() as db:
            apps=db.execute(sa.select(applications)).mappings().all();assert len(apps)==n
            assert all((r["side"],r["applied_qty"],r["applied_notional"],r["priced_qty"])==("SELL",10,Decimal(940),10) for r in apps)
            for app in apps:
                ev=db.execute(sa.select(evidence).where(evidence.c.settlement_key==app["settlement_key"])).mappings().all()
                assert len(ev)==2 and any(x["evidence_id"]==app["last_evidence_id"] for x in ev)
            assert db.execute(sa.select(sa.func.count()).select_from(self.g.receipts).where(self.g.receipts.c.state=="APPLIED")).scalar_one()==2*n
            assert db.execute(sa.select(self.g.custody.c.holding,self.g.custody.c.orderable).where(self.g.custody.c.market=="KR",
                self.g.custody.c.account==self.account,self.g.custody.c.symbol.in_(self.symbols))).all()==[(0,0)]*n
        print("KR_BALANCE_GENERATION_BASELINE "+json.dumps(dict(n=n,mode=mode,slot=int(os.getenv("KRUS_BALANCE_HANDOFF_SLOT","0")),
            candidates=0,actual_source_callbacks=1,active_old_proof_denied=active_denied,tail_old_proof_denied=tail_denied,
            sell_before_tail_release=early,sql=dict(trace),timings=timings,handoffs=methods,
            source_return_to_first_ms=methods[0]["returned_ms"]-timings["source_return_ms"],
            source_return_to_last_ms=methods[-1]["returned_ms"]-timings["source_return_ms"],
            first_to_last_ms=methods[-1]["returned_ms"]-methods[0]["returned_ms"],sell_fake=n,
            ack_count=n,receipts=2*n,duplicate=0,economics_verified=True,real_auth=False,whole_ms=ms(pre))),flush=True)
