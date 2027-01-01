"""Isolated current US rare oversized attempt and bounded fair-page candidate.
Original locked economic drain only; no KIS, order, or production authority.
"""
from time import perf_counter,sleep
from decimal import Decimal
from concurrent.futures import ThreadPoolExecutor
from threading import Event,local
from unittest.mock import patch
import json,sys,os
import sqlalchemy as sa
from test_us_current_receipt_oversize import Oversize
from test_receipt_recovery_lanes import seed_debt
import test_us_session_runtime as us
from trader.compact_core_v4.decision_events import Lane,ClockSource
from trader.compact_core_v4.holding_ownership import BrokerHolding,OwnershipWitness,verify_holdings
from trader.compact_core_v4.recovery_sources import OriginalBalance,CustodyRow,balance_rows_digest
from trader.compact_core_v4.native_ws_ingress import NativeSubscription
from trader.compact_core_v4.us_session_runtime import IsolatedUSSessionRuntime
from trader.compact_core_v4.reservation_gateway import IsolatedReservationGateway
from trader.compact_core_v4.buy_cash_gate import IsolatedBuyCashGate
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.compact_core_v4.settlement_inbox import _digest
from trader.execution_state import SemanticActionIdentity
from trader.settlement.schema import applications,evidence

class FairCandidate(Oversize):
    def claim_size(self,symbol,qty,i):
        self.assertEqual(1,self.receive(self.frame(symbol)).queued)
        self.assertEqual("QUEUED",self.bridge.dispatch_one(symbol))
        out=self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1);self.assertEqual("CLAIMED",out.status)
        c=out.claim;assert c.item.event.symbol==symbol and c.item.event.clock_source is ClockSource.NATIVE_EXCHANGE
        _,args=us.hard_fixture(self.scope,93,qty=qty,orderable=qty,symbol=symbol,cycle="cycle-"+symbol)
        args.pop("now");args["holdings"]=self.hp
        ident=SemanticActionIdentity("practice",self.account,"US",self.scope.epoch,"US_STANDARD","cycle-"+symbol,
            "SELL:HARD_STOP_FULL_EXIT",self.scope.trading_date)
        args.update(identity=ident,attempt_id=f"attempt-{symbol}-{i}",client_order_key=f"client-{symbol}-{i}",
            writer_term=1,custody_snapshot_id=self.snapshots[symbol],verified_fresh_custody=True)
        return c,args,ident

    def execute(self,n,mode,arm):
        self.setup_us(n);sql=[]
        def count(*a):sql.append(1)
        sa.event.listen(self.engine,"before_cursor_execute",count);t=perf_counter()
        try:self.burst(n,mode,arm,t,sql)
        finally:
            sa.event.remove(self.engine,"before_cursor_execute",count)
            self.wire_end();self.cleanup_case()

    def burst(self,n,mode,arm,started,sql):
        target=self.symbols[0];fresh_sym=self.symbols[-1] if mode=="overlap" else None
        requested=10 if mode in ("normal","small3","small4") else 130 if mode=="max130" else 40
        qtys={s:requested if s==target else 10 for s in self.symbols}
        with self.engine.begin() as db:
            assert db.execute(self.g.custody.update().where(self.g.custody.c.market=="US",
                self.g.custody.c.account==self.account,self.g.custody.c.symbol==target).values(holding=requested,orderable=requested)).rowcount==1
        self.hp=verify_holdings(scope=self.scope,
            broker_rows=tuple(BrokerHolding(self.scope,s,q,q) for s,q in qtys.items()),
            ledger_rows=tuple(OwnershipWitness(self.scope,s,"US_STANDARD","cycle-"+s,q) for s,q in qtys.items()),
            broker_snapshot_complete=True,ledger_scope_verified=True)
        rows=tuple(CustodyRow(s,q,q) for s,q in qtys.items());source_calls=[]
        def read(scope):
            source_calls.append(scope)
            return OriginalBalance(scope.market,self.account,scope.epoch,scope.trading_date,self.now,
                "kis_authenticated_balance",True,True,True,rows,balance_rows_digest(rows))
        fresh=self.rt.refresh_pb1_balance_source(read_balance=read)
        self.snapshots=dict(fresh.snapshots);assert len(self.snapshots)==n
        self.wire_start(self.rt,[NativeSubscription(s,"NASDAQ") for s in self.symbols]);original_gen=self.s.owner.generation
        fake=FakeTransport();pending={};links={};fake_boundary={}
        target_qs=(4,10) if mode=="normal" else (1,4,10) if mode=="small3" else (1,3,6,10) if mode=="small4" else tuple(range(1,requested+(0 if mode=="late" else 1)))
        def open_sell(symbol,i,totals):
            t=perf_counter()
            link=self.reserve(self.claim_size(symbol,qtys[symbol],i))
            ident,attempt,client,sym=link;assert sym==symbol;broker=f"{200+i:010d}"
            permit=self.arm(link)
            assert self.rt.dispatch_sell_fake(permit,fake,verified_fresh_quote=True)=="FAKE_ACK_OBSERVED"
            fake_boundary[symbol]=(perf_counter()-t)*1000
            assert self.rt.dispatch_sell_fake(permit,fake,verified_fresh_quote=True)=="PERMIT_INVALID_OR_SPENT"
            assert us.ack(self.rt,ident,symbol,attempt,client,broker,"SELL")=="ACK_BOUND_NO_DISPATCH"
            ds=[]
            for q in totals:
                d=self.rt.receipts.receive(identity=ident,symbol=symbol,attempt_id=attempt,
                    observation=us.receipt(ident,client,broker,"SELL",qtys[symbol],q,"93"),authoritative_fill=True)
                ds.append(d)
            links[symbol]=(ident,attempt,client,broker);pending[attempt]=tuple(ds)
        for i,sym in enumerate(self.symbols,1):
            if sym!=fresh_sym:open_sell(sym,i,target_qs if sym==target else (4,10))
        ident,attempt,client,broker=links[target]
        seed_debt(self,pending[attempt][0],5)
        def receipt_rows():
            with self.engine.connect() as c:return {r["digest"]:dict(r) for r in c.execute(sa.select(self.g.receipts)).mappings()}
        def current_set():return {d for ds in pending.values() for d in ds}
        initial=receipt_rows();historical={k:v for k,v in initial.items() if k not in current_set()};assert len(historical)==6
        def state():
            allrows=receipt_rows()
            with self.engine.connect() as c:
                app=c.execute(sa.select(applications.c.applied_qty).where(applications.c.client_order_key==client)).scalar_one_or_none()
                held=c.execute(sa.select(self.g.custody.c.holding).where(self.g.custody.c.market=="US",
                    self.g.custody.c.account==self.account,self.g.custody.c.symbol==target)).scalar_one()
            target_ds=set(pending[attempt])
            return dict(target_pending=sum(allrows[d]["state"]=="PENDING" for d in target_ds),
                target_qty=app or 0,target_holding=held,sibling_applied=sum(allrows[d]["state"]=="APPLIED" for d in current_set()-target_ds))
        audit=self.rt.receipt_recovery.audit.run_page();assert len(audit.attempts)==4 and receipt_rows()==initial
        pages=[]
        def page(limit=None):
            order=[];original=self.rt.receipts.drain
            def traced(d,*a,**kw):
                order.append(d)
                return original(d,*a,**kw)
            t=perf_counter()
            with patch.object(self.rt.receipts,"drain",side_effect=traced):
                out=self.rt.receipt_recovery.current.run_page(**({} if limit is None else {"receipt_limit":limit}))
            record=dict(limit=32 if limit is None else limit,elapsed_ms=(perf_counter()-t)*1000,
                statuses=[(x.attempt_id,x.status,len(x.results)) for x in out.attempts],order=order,state=state(),
                cursor=None if out.next_cursor is None else out.next_cursor.after_attempt)
            pages.append(record);return out
        def reopen():
            assert self.s.stop()
            self.engine.dispose();self.g=IsolatedReservationGateway(self.engine);self.buy=IsolatedBuyCashGate(self.g)
            self.rt=IsolatedUSSessionRuntime(gateway=self.g,cash_gate=self.buy,window=us.plan(self.scope,"am"),
                workset=self.work,clock=lambda:self.now,writer_term=1)
            self.wire_start(self.rt,[NativeSubscription(s,"NASDAQ") for s in self.symbols],term=2)
            assert self.s.owner.generation!=original_gen
        bad=None;bad_status=None;protection_ms=None;pg_blocker=False
        if mode=="ambiguous":
            bad=self.rt.receipts.receive(identity=ident,symbol=target,attempt_id=attempt,
                observation=us.receipt(ident,client,broker,"SELL",40,7,"94"),authoritative_fill=True)
        if mode=="mixed":
            # Isolated contradictory same physical attempt: a historical
            # body cannot disappear behind current ID selection. Restore only
            # this injected adverse row after exact denial.
            with self.engine.begin() as c:
                data=dict(c.execute(sa.select(self.g.receipts).where(self.g.receipts.c.digest==pending[attempt][0])).mappings().one())
                body=data["body"]|{"identity":data["body"]["identity"]|{"trading_epoch_id":"old-epoch"}}
                bad=_digest(body);c.execute(self.g.receipts.insert().values(**(data|{"body":body,"digest":bad})))
        protection_writer_edge=False
        if mode in ("overlap","target-lock"):
            # Real target receipt row contention. In overlap, old skips
            # target by explicit limit and candidate newly attempts canonical
            # target drain after healthy sibling receipts.
            h=self.engine.connect();tx=h.begin()
            holder=h.connection.driver_connection.get_backend_pid()
            h.execute(sa.select(self.g.receipts.c.digest).where(self.g.receipts.c.digest==pending[attempt][0]).with_for_update())
            pids={};seen=Event();protect_seen=Event();tls=local()
            def listener(conn,cur,stmt,params,ctx,many):
                if "FOR UPDATE" not in stmt.upper():return
                pid=conn.connection.driver_connection.get_backend_pid()
                if getattr(tls,"protect",False) and self.g.writer.name in stmt:
                    pids["protect"]=pid;protect_seen.set()
                elif self.g.receipts.name in stmt and pid!=holder:
                    pids["receipt"]=pid;seen.set()
            def wait_for(role,blocker):
                until=perf_counter()+1
                while perf_counter()<until:
                    with self.engine.connect() as c:
                        waits=c.execute(sa.text("select pg_blocking_pids(:p)"),{"p":pids[role]}).scalar_one()
                    if blocker in waits:return True
                    sleep(.005)
                return False
            def protect():
                tls.protect=True
                try:return open_sell(fresh_sym,n,(4,10))
                finally:tls.protect=False
            sa.event.listen(self.engine,"before_cursor_execute",listener)
            try:
                with ThreadPoolExecutor(max_workers=2) as pool:
                    pf=pool.submit(page)
                    if arm=="candidate":
                        assert seen.wait(2)
                        pg_blocker=wait_for("receipt",holder)
                        assert pg_blocker and not pf.done()
                    else:
                        old=pf.result(timeout=3)
                        assert any(a.status=="REVIEW_RECEIPT_LIMIT" for a in old.attempts)
                    if mode=="target-lock":
                        result=pf.result(timeout=3)
                        assert any(a.attempt_id==attempt and a.status=="DEFERRED_LOCK_CONTENTION" and len(a.results)==1 for a in result.attempts)
                        assert state()["target_qty"]==0 and state()["target_pending"]==40 and state()["sibling_applied"]==6
                        tx.rollback();h.close()
                    else:
                        uf=pool.submit(protect)
                        if arm=="candidate":
                            assert protect_seen.wait(2)
                            protection_writer_edge=wait_for("protect",pids["receipt"])
                            assert protection_writer_edge and not uf.done()
                        sleep(.15)
                        if arm=="candidate":assert not uf.done()
                        tx.rollback();h.close();pf.result(timeout=3);uf.result(timeout=3)
                        protection_ms=fake_boundary[fresh_sym]
            finally:
                if not h.closed:
                    if tx.is_active:tx.rollback()
                    h.close()
                sa.event.remove(self.engine,"before_cursor_execute",listener)
            saved=receipt_rows();reopen();assert receipt_rows()==saved
            if arm=="base":
                # Existing explicit configured cap after actual restart,
                # complete same-input economics; old default stays held.
                page(128)
        else:
            out=page(128 if mode=="configured" else None)
            first=pages[-1]["state"].copy()
            if mode in ("large","late","small3","small4"):
                assert first["target_qty"]==(2 if requested!=10 else (4 if mode=="small3" else 3))
                assert first["sibling_applied"]==6
                target_ds=set(pending[attempt]);assert all(d not in target_ds for d in pages[-1]["order"][:6])
            if mode=="configured":
                assert first["target_qty"]==8 and first["sibling_applied"]==0 # explicit old path
            if mode=="max130":
                assert first["target_qty"]==0 and first["sibling_applied"]==6
                assert any(a.status=="REVIEW_RECEIPT_LIMIT_MAX128" for a in out.attempts)
            if mode in ("ambiguous","mixed"):
                expected="REVIEW_AMBIGUOUS_CUMULATIVE" if mode=="ambiguous" else "REVIEW_HISTORICAL_SCOPE"
                assert first["target_qty"]==0 and first["sibling_applied"]==6
                assert any(a.attempt_id==attempt and a.status==expected for a in out.attempts);bad_status=expected
                with self.engine.begin() as c:assert c.execute(self.g.receipts.delete().where(self.g.receipts.c.digest==bad)).rowcount==1
            if mode=="late":
                assert pages[-1]["cursor"] is not None and pages[-1]["cursor"]>attempt
                d=self.rt.receipts.receive(identity=ident,symbol=target,attempt_id=attempt,
                    observation=us.receipt(ident,client,broker,"SELL",40,40,"93"),authoritative_fill=True)
                assert d not in current_set()
                pending[attempt]+= (d,)
                prior=page();assert all(a.attempt_id!=attempt for a in prior.attempts)
                for _ in range(n+3):
                    wrapped=page()
                    if any(a.attempt_id==attempt for a in wrapped.attempts):break
                assert any(a.attempt_id==attempt for a in wrapped.attempts)
            if mode!="normal":
                saved=receipt_rows();reopen();assert receipt_rows()==saved
        for _ in range(n+24):
            out=page()
            st=state()
            if mode=="max130":
                if st["sibling_applied"]==2*(n-1):break
            elif st["target_pending"]==0 and st["sibling_applied"]==2*(n-1):break
        final=receipt_rows()
        assert {k:v for k,v in final.items() if k in historical}==historical
        maxed=mode=="max130"
        for a,ds in pending.items():
            assert all(final[d]["state"]==("PENDING" if maxed and a==attempt else "APPLIED") for d in ds)
        with self.engine.connect() as c:
            apps=c.execute(sa.select(applications)).mappings().all()
            assert len(apps)==n-int(maxed)
            for sym,(i,a,cl,b) in links.items():
                custody=c.execute(sa.select(self.g.custody).where(self.g.custody.c.market=="US",self.g.custody.c.account==self.account,
                    self.g.custody.c.symbol==sym)).mappings().one()
                if maxed and sym==target:
                    assert (custody["holding"],custody["orderable"])==(130,130) and all(x["client_order_key"]!=cl for x in apps);continue
                p=next(x for x in apps if x["client_order_key"]==cl)
                q=qtys[sym];assert (p["applied_qty"],p["applied_notional"],p["priced_qty"])==(q,Decimal(q*93),q)
                es=c.execute(sa.select(evidence).where(evidence.c.settlement_key==p["settlement_key"])).mappings().all()
                expected=(list(target_qs)+([40] if mode=="late" else [])) if sym==target else [4,10]
                assert sorted(x["confirmed_cumulative_qty"] for x in es)==expected
                assert any(e["evidence_id"]==p["last_evidence_id"] and e["confirmed_cumulative_qty"]==q for e in es)
                assert (custody["holding"],custody["orderable"])==(0,0)
        with self.engine.connect() as c:
            cash=c.execute(sa.select(self.buy.cash).where(self.buy.cash.c.market=="US")).mappings().one()
            assert cash["uncertain"]
        assert len(fake.requests)==len(set(fake.requests))==n and len(source_calls)==1
        if not maxed:
            assert self.rt.receipts.drain(pending[attempt][0])=="APPLIED" and receipt_rows()==final
        print("US_FAIR_RECEIPT_CANDIDATE "+json.dumps(dict(n=n,mode=mode,arm=arm,requested=requested,
            first=pages[0]["state"],final=state(),bad_status=bad_status,pg_blocker=pg_blocker,protection_writer_edge=protection_writer_edge,
            protection_ms=protection_ms,history_unchanged=len(historical),fake=n,duplicate=0,
            elapsed_ms=(perf_counter()-started)*1000,sql=len(sql),pages=pages),sort_keys=True),flush=True)
if __name__=="__main__":FairCandidate("test_us_profile").execute(int(sys.argv[1]),sys.argv[2],sys.argv[3])
