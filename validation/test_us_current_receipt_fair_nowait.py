"""Isolated current US rare oversized attempt and bounded fair-page candidate.
Original locked economic drain only; no KIS, order, or production authority.
"""
from time import perf_counter,sleep
from decimal import Decimal
from concurrent.futures import ThreadPoolExecutor
from threading import Event,local,RLock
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
from trader.settlement.core import SettlementConflict
from trader.compact_core_v4 import settlement_inbox as sell_inbox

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
        fake=FakeTransport();pending={};links={};fake_boundary={};fixture_guard=RLock()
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
            with fixture_guard:
                links[symbol]=(ident,attempt,client,broker);pending[attempt]=tuple(ds)
        for i,sym in enumerate(self.symbols,1):
            if sym!=fresh_sym:open_sell(sym,i,target_qs if sym==target else (4,10))
        ident,attempt,client,broker=links[target]
        seed_debt(self,pending[attempt][0],5)
        def receipt_rows():
            with self.engine.connect() as c:return {r["digest"]:dict(r) for r in c.execute(sa.select(self.g.receipts)).mappings()}
        def current_set():
            with fixture_guard:return {d for ds in pending.values() for d in ds}
        initial=receipt_rows();historical={k:v for k,v in initial.items() if k not in current_set()};assert len(historical)==6
        def state():
            with fixture_guard:
                allrows=receipt_rows();known=current_set()
            with self.engine.connect() as c:
                app=c.execute(sa.select(applications.c.applied_qty).where(applications.c.client_order_key==client)).scalar_one_or_none()
                held=c.execute(sa.select(self.g.custody.c.holding).where(self.g.custody.c.market=="US",
                    self.g.custody.c.account==self.account,self.g.custody.c.symbol==target)).scalar_one()
            target_ds=set(pending[attempt])
            return dict(target_pending=sum(allrows[d]["state"]=="PENDING" for d in target_ds),
                target_qty=app or 0,target_holding=held,sibling_applied=sum(allrows[d]["state"]=="APPLIED" for d in known-target_ds))
        audit=self.rt.receipt_recovery.audit.run_page();assert len(audit.attempts)==4 and receipt_rows()==initial
        pages=[];rollback_verified=0;error_states=[];nowait_sql=0;writer_tx=set();sibling6=Event();ordinary_applied=0
        def exact_target_rows():
            with self.engine.connect() as db:
                return tuple([dict(r) for r in db.execute(query).mappings()] for query in (
                    sa.select(applications).where(applications.c.client_order_key==client).order_by(applications.c.settlement_key),
                    sa.select(evidence).where(evidence.c.client_order_key==client).order_by(evidence.c.evidence_id),
                    sa.select(self.g.custody).where(self.g.custody.c.market=="US",self.g.custody.c.account==self.account,self.g.custody.c.symbol==target),
                    sa.select(self.g.reservations).where(self.g.reservations.c.attempt_id==attempt),
                    sa.select(self.g.actions).where(self.g.actions.c.action_key==ident.action_key),
                    sa.select(self.g.attempts).where(self.g.attempts.c.attempt_id==attempt),
                    sa.select(self.g.dispatch_journal).where(self.g.dispatch_journal.c.attempt_id==attempt),
                    sa.select(self.g.ack_bindings).where(self.g.ack_bindings.c.attempt_id==attempt),
                    sa.select(self.g.receipts).where(self.g.receipts.c.digest==pending[attempt][0]),
                    sa.select(self.buy.cash).where(self.buy.cash.c.market=="US",self.buy.cash.c.account==self.account)))
        def page(limit=None):
            order=[];original=self.rt.receipts.drain
            def traced(d,*a,**kw):
                nonlocal rollback_verified,ordinary_applied
                order.append(d)
                before=exact_target_rows() if mode in ("target-lock","custody-lock","replay-lock","explicit-lock","finalize-fault") and d==pending[attempt][0] else None
                try:got=original(d,*a,**kw)
                except (sa.exc.DBAPIError,SettlementConflict):
                    if before is not None:
                        assert exact_target_rows()==before;rollback_verified+=1
                    raise
                if d not in pending[attempt] and got=="APPLIED":
                    ordinary_applied+=1
                    if ordinary_applied==6:sibling6.set()
                return got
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
        if mode=="replay-lock":
            # Actual prior immutable economic commit; isolated simulation of
            # original historical split PENDING acknowledgement only.
            assert self.rt.receipts.drain(pending[attempt][0])=="APPLIED"
            with self.engine.begin() as db:
                assert db.execute(self.g.receipts.update().where(self.g.receipts.c.digest==pending[attempt][0],
                    self.g.receipts.c.state=="APPLIED").values(state="PENDING")).rowcount==1
            assert state()["target_qty"]==1 and state()["target_pending"]==40
        if mode in ("overlap","target-lock","custody-lock","replay-lock","explicit-lock"):
            h=self.engine.connect();tx=h.begin();holder=h.connection.driver_connection.get_backend_pid()
            if mode=="custody-lock":
                h.execute(sa.select(self.g.custody.c.symbol).where(self.g.custody.c.market=="US",
                    self.g.custody.c.account==self.account,self.g.custody.c.symbol==target).with_for_update())
            else:h.execute(sa.select(self.g.receipts.c.digest).where(self.g.receipts.c.digest==pending[attempt][0]).with_for_update())
            pids={};seen=Event();tls=local()
            def listener(conn,cur,stmt,params,ctx,many):
                nonlocal nowait_sql
                if "FOR UPDATE" not in stmt.upper():return
                pid=conn.connection.driver_connection.get_backend_pid()
                if getattr(tls,"protect",False) and self.g.writer.name in stmt:pids["protect"]=pid
                elif (self.g.receipts.name in stmt or mode=="custody-lock" and self.g.custody.name in stmt) and pid!=holder:
                    pids["receipt"]=pid;seen.set()
                    if self.g.receipts.name in stmt and "NOWAIT" in stmt.upper():
                        assert (pid,conn.get_transaction()) in writer_tx
                        nowait_sql+=1
            def after(conn,cur,stmt,params,ctx,many):
                if self.g.writer.name in stmt and "FOR UPDATE" in stmt.upper():
                    writer_tx.add((conn.connection.driver_connection.get_backend_pid(),conn.get_transaction()))
            def error(ctx):
                code=getattr(ctx.original_exception,"sqlstate",None) or getattr(ctx.original_exception,"pgcode",None)
                if code:error_states.append(code)
            def observe_waits():
                nonlocal pg_blocker,protection_writer_edge
                if "receipt" not in pids:return
                with self.engine.connect() as db:
                    if holder in db.execute(sa.text("select pg_blocking_pids(:p)"),{"p":pids["receipt"]}).scalar_one():pg_blocker=True
                    if "protect" in pids and pids["receipt"] in db.execute(sa.text("select pg_blocking_pids(:p)"),{"p":pids["protect"]}).scalar_one():protection_writer_edge=True
            def protect():
                tls.protect=True
                try:return open_sell(fresh_sym,n,(4,10))
                finally:tls.protect=False
            sa.event.listen(self.engine,"before_cursor_execute",listener);sa.event.listen(self.engine,"after_cursor_execute",after);sa.event.listen(self.engine,"handle_error",error)
            try:
                with ThreadPoolExecutor(max_workers=2) as pool:
                    pf=pool.submit(page,128 if mode=="explicit-lock" else None)
                    if mode=="overlap":
                        # Same actual sixth ordinary sibling receipt boundary
                        # across old/fair/NOWAIT, no wait for the new writer.
                        assert sibling6.wait(2)
                        uf=pool.submit(protect);end=perf_counter()+.15
                        while perf_counter()<end:
                            observe_waits();sleep(.003)
                        tx.rollback();h.close();result=pf.result(timeout=3);uf.result(timeout=3)
                        protection_ms=fake_boundary[fresh_sym]
                        target_result=next(a for a in result.attempts if a.attempt_id==attempt)
                        if arm=="base":assert target_result.status=="REVIEW_RECEIPT_LIMIT"
                        elif arm=="nowait":
                            assert target_result.status=="DEFERRED_LOCK_CONTENTION" and nowait_sql>=1 and "55P03" in error_states
                            assert pages[-1]["state"]["target_qty"]==0
                        else:assert pg_blocker and target_result.status=="DEFERRED_RECEIPT_LIMIT"
                    else:
                        until=perf_counter()+2
                        while not pf.done() and perf_counter()<until:
                            observe_waits();sleep(.003)
                        result=pf.result(timeout=3)
                        assert any(a.attempt_id==attempt and a.status=="DEFERRED_LOCK_CONTENTION" and len(a.results)==1 for a in result.attempts)
                        assert state()["target_qty"]==(1 if mode=="replay-lock" else 0) and state()["target_pending"]==40
                        assert rollback_verified==1 and "55P03" in error_states
                        if mode=="target-lock":assert nowait_sql==1 and not pg_blocker
                        else:assert nowait_sql==0 and pg_blocker
                        tx.rollback();h.close()
            finally:
                if not h.closed:
                    if tx.is_active:tx.rollback()
                    h.close()
                sa.event.remove(self.engine,"before_cursor_execute",listener);sa.event.remove(self.engine,"after_cursor_execute",after);sa.event.remove(self.engine,"handle_error",error)
            saved=receipt_rows();reopen();assert receipt_rows()==saved
            if arm=="base":page(128)
        elif mode=="finalize-fault":
            original=sell_inbox._finalize_receipt;injected=[]
            def fault(conn,table,receipt,*,replayed,nowait=False):
                if receipt["digest"]==pending[attempt][0] and nowait:
                    altered=receipt["body"]|{"symbol":"wrong-finalize"}
                    assert conn.execute(table.update().where(table.c.digest==receipt["digest"]).values(body=altered)).rowcount==1
                    injected.append(receipt["digest"])
                return original(conn,table,receipt,replayed=replayed,nowait=nowait)
            with patch.object(sell_inbox,"_finalize_receipt",side_effect=fault):out=page()
            assert len(injected)==1 and rollback_verified==1 and state()["target_qty"]==0 and state()["target_pending"]==40
            assert any(a.attempt_id==attempt and a.status=="REVIEW_SETTLEMENT_CONFLICT" for a in out.attempts)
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
            receipt_nowait_sql=nowait_sql,error_states=error_states,rollback_verified=rollback_verified,
            protection_ms=protection_ms,history_unchanged=len(historical),fake=n,duplicate=0,
            elapsed_ms=(perf_counter()-started)*1000,sql=len(sql),pages=pages),sort_keys=True),flush=True)
if __name__=="__main__":FairCandidate("test_us_profile").execute(int(sys.argv[1]),sys.argv[2],sys.argv[3])
