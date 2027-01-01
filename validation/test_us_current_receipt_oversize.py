"""Current d232 oversized *current* receipt attempt liveness baseline.
Actual isolated native-shaped hard-stop 40 shares and 40 cumulative receipts.
No receipt policy/default changes or actual KIS credentials/orders.
"""
from time import perf_counter
from decimal import Decimal
from datetime import timedelta
import os,json,sys
import sqlalchemy as sa
from test_native_final_send_profile import ActualProfile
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
from trader.execution_state import SemanticActionIdentity
from trader.settlement.schema import applications,evidence

def guard(e,a):
    if e in {"socket.connect","socket.connect_ex","socket.getaddrinfo","socket.sendto","subprocess.Popen","os.system","os.exec","os.spawn","os.posix_spawn"}:
        raise RuntimeError("NO_EXTERNAL_IO")
sys.addaudithook(guard)
assert os.environ["GITHUB_ACTIONS"]=="true" and os.environ["ALLOW_REAL_ORDER"]=="0" and os.environ["CC_V4_ISOLATED_PG"]=="1"

class Oversize(ActualProfile):
    def claim40(self,symbol):
        self.assertEqual(1,self.receive(self.frame(symbol)).queued)
        self.assertEqual("QUEUED",self.bridge.dispatch_one(symbol))
        out=self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1);self.assertEqual("CLAIMED",out.status)
        c=out.claim;self.assertEqual(symbol,c.item.event.symbol)
        self.assertEqual(ClockSource.NATIVE_EXCHANGE,c.item.event.clock_source)
        self.assertEqual(1,(c.item.event.observed_at-c.item.event.source_at).total_seconds())
        _,args=us.hard_fixture(self.scope,93,qty=40,orderable=40,symbol=symbol,cycle="cycle-"+symbol)
        args.pop("now");args["holdings"]=self.hp
        ident=SemanticActionIdentity("practice",self.account,"US",self.scope.epoch,"US_STANDARD","cycle-"+symbol,
            "SELL:HARD_STOP_FULL_EXIT",self.scope.trading_date)
        args.update(identity=ident,attempt_id=f"attempt-{symbol}-1",client_order_key=f"client-{symbol}-1",
            writer_term=1,custody_snapshot_id=self.snapshots[symbol],verified_fresh_custody=True)
        return c,args,ident

    def execute(self,n,mode):
        self.setup_us(n)
        try:self.burst40(n,mode)
        finally:self.wire_end();self.cleanup_case()

    def burst40(self,n,mode):
        assert self.engine.dialect.name=="postgresql"
        target=self.symbols[0];source_calls=[]
        with self.engine.begin() as db:
            assert db.execute(self.g.custody.update().where(self.g.custody.c.market=="US",
                self.g.custody.c.account==self.account,self.g.custody.c.symbol==target).values(holding=40,orderable=40)).rowcount==1
        qtys={s:(40 if s==target else 10) for s in self.symbols}
        self.hp=verify_holdings(scope=self.scope,
            broker_rows=tuple(BrokerHolding(self.scope,s,q,q) for s,q in qtys.items()),
            ledger_rows=tuple(OwnershipWitness(self.scope,s,"US_STANDARD","cycle-"+s,q) for s,q in qtys.items()),
            broker_snapshot_complete=True,ledger_scope_verified=True)
        assert len(self.hp.proven)==n and not self.hp.blocked
        rows=tuple(CustodyRow(s,q,q) for s,q in qtys.items())
        def read(scope):
            source_calls.append(scope)
            return OriginalBalance(scope.market,self.account,scope.epoch,scope.trading_date,self.now,
                "kis_authenticated_balance",True,True,True,rows,balance_rows_digest(rows))
        result=self.rt.refresh_pb1_balance_source(read_balance=read)
        self.snapshots=dict(result.snapshots);assert len(self.snapshots)==n and source_calls==[self.scope]
        self.wire_start(self.rt,[NativeSubscription(s,"NASDAQ") for s in self.symbols])
        original_gen=self.s.owner.generation
        fake=FakeTransport();pending={};links={}
        for i,sym in enumerate(self.symbols,1):
            link=self.reserve(self.claim40(sym) if sym==target else self.claim_native(sym,i))
            ident,attempt,client,symbol=link;assert symbol==sym
            p=self.arm(link);assert self.rt.dispatch_sell_fake(p,fake,verified_fresh_quote=True)=="FAKE_ACK_OBSERVED"
            assert self.rt.dispatch_sell_fake(p,fake,verified_fresh_quote=True)=="PERMIT_INVALID_OR_SPENT"
            broker=f"{200+i:010d}"
            assert us.ack(self.rt,ident,symbol,attempt,client,broker,"SELL")=="ACK_BOUND_NO_DISPATCH"
            ds=[]
            for qty in (range(1,41) if sym==target else (4,10)):
                obs=us.receipt(ident,client,broker,"SELL",qtys[sym],qty,"93")
                d=self.rt.receipts.receive(identity=ident,symbol=symbol,attempt_id=attempt,observation=obs,authoritative_fill=True)
                ds.append(d)
            assert len(set(ds))==len(ds)
            pending[attempt]=tuple(ds);links[sym]=(ident,attempt,client,broker)
        assert len(fake.requests)==len(set(fake.requests))==n
        ident,attempt,client,broker=links[target];target_ds=pending[attempt]
        seed_debt(self,target_ds[0],5)
        current_set={d for ds in pending.values() for d in ds}
        assert len(current_set)==40+2*(n-1)
        def receipt_rows():
            with self.engine.connect() as c:return {r["digest"]:dict(r) for r in c.execute(sa.select(self.g.receipts)).mappings()}
        def snapshot():
            allrows=receipt_rows()
            with self.engine.connect() as c:
                app=c.execute(sa.select(applications.c.applied_qty,applications.c.applied_notional).where(
                    applications.c.client_order_key==client)).one_or_none()
                held=c.execute(sa.select(self.g.custody.c.holding).where(
                    self.g.custody.c.market=="US",self.g.custody.c.account==self.account,self.g.custody.c.symbol==target)).scalar_one()
            return dict(target_pending=sum(allrows[d]["state"]=="PENDING" for d in target_ds),
                target_qty=0 if app is None else app.applied_qty,target_holding=held,
                sibling_applied=sum(allrows[d]["state"]=="APPLIED" for d in current_set-set(target_ds)))
        initial=receipt_rows();historic={k:v for k,v in initial.items() if k not in current_set}
        assert len(historic)==6 and all(v["state"]=="PENDING" for v in initial.values())
        assert snapshot()==dict(target_pending=40,target_qty=0,target_holding=40,sibling_applied=0)
        # Separate current and audit lanes; old fake source calls never used.
        audit=self.rt.receipt_recovery.audit.run_page()
        assert len(audit.attempts)==4 and receipt_rows()==initial
        page_log=[]
        def page(limit=None):
            t=perf_counter()
            kw={} if limit is None else {"receipt_limit":limit}
            out=self.rt.receipt_recovery.current.run_page(**kw)
            record=dict(limit=32 if limit is None else limit,elapsed_ms=(perf_counter()-t)*1000,
                statuses=[(x.attempt_id,x.status,len(x.results)) for x in out.attempts],state=snapshot(),
                cursor=None if out.next_cursor is None else out.next_cursor.after_attempt)
            page_log.append(record);return out
        def reopen():
            assert self.s.stop()
            self.engine.dispose();self.g=IsolatedReservationGateway(self.engine);self.buy=IsolatedBuyCashGate(self.g)
            self.rt=IsolatedUSSessionRuntime(gateway=self.g,cash_gate=self.buy,window=us.plan(self.scope,"am"),
                workset=self.work,clock=lambda:self.now,writer_term=1)
            self.wire_start(self.rt,[NativeSubscription(s,"NASDAQ") for s in self.symbols],term=2)
            assert self.s.owner.generation!=original_gen
        auto_before_restart=0;adverse_status=None;configured_first=None
        if mode=="default":
            for _ in range(n+3):
                out=page()
                if snapshot()["sibling_applied"]==2*(n-1) and sum(any(x[0]==attempt and x[1]=="REVIEW_RECEIPT_LIMIT" for x in p["statuses"]) for p in page_log)>=2:break
            target_reviews=sum(any(x[0]==attempt and x[1]=="REVIEW_RECEIPT_LIMIT" for x in p["statuses"]) for p in page_log)
            assert target_reviews>=2 and snapshot()==dict(target_pending=40,target_qty=0,target_holding=40,sibling_applied=2*(n-1))
            auto_before_restart=target_reviews
            before=receipt_rows();reopen();assert receipt_rows()==before
            out=page();assert [(a.attempt_id,a.status) for a in out.attempts]==[(attempt,"REVIEW_RECEIPT_LIMIT")]
            assert snapshot()["target_pending"]==40
            # Actual extra same-order cumulative quantity with conflicting
            # native economics; original whole-chain review must refuse even
            # configured larger cap. Delete ONLY fixture-created adverse row
            # after exact refusal; no recovery/data repair represented.
            obs=us.receipt(ident,client,broker,"SELL",40,7,"94")
            bad=self.rt.receipts.receive(identity=ident,symbol=target,attempt_id=attempt,observation=obs,authoritative_fill=True)
            assert bad not in current_set
            damaged=receipt_rows();out=page(128)
            assert [(a.attempt_id,a.status) for a in out.attempts]==[(attempt,"REVIEW_AMBIGUOUS_CUMULATIVE")]
            adverse_status=out.attempts[0].status
            assert receipt_rows()==damaged and snapshot()["target_qty"]==0
            with self.engine.begin() as db:
                assert db.execute(self.g.receipts.delete().where(self.g.receipts.c.digest==bad)).rowcount==1
            assert receipt_rows()==before
            out=page(128)
            assert out.attempts[0].status=="DEFERRED_RECEIPT_LIMIT" and len(out.attempts[0].results)==8
            assert snapshot()["target_qty"]==8 and snapshot()["target_pending"]==32
        else:
            out=page(128)
            assert out.attempts[0].attempt_id==attempt and out.attempts[0].status=="DEFERRED_RECEIPT_LIMIT"
            assert len(out.attempts[0].results)==8
            configured_first=snapshot()
            assert configured_first==dict(target_pending=32,target_qty=8,target_holding=32,sibling_applied=0)
            before=receipt_rows();reopen();assert receipt_rows()==before
        # Default limits unchanged; once exact configured full-chain review
        # drained eight, remaining <=32. Measure actual target-vs-sibling page
        # fairness after restart rather than assuming a speed gain.
        for _ in range(n+12):
            out=page()
            x=snapshot()
            if x["target_pending"]==0 and x["sibling_applied"]==2*(n-1):break
        assert snapshot()==dict(target_pending=0,target_qty=40,target_holding=0,sibling_applied=2*(n-1))
        final=receipt_rows()
        assert all(final[d]["state"]=="APPLIED" for d in current_set)
        assert {k:v for k,v in final.items() if k in historic}==historic
        with self.engine.connect() as c:
            apps=c.execute(sa.select(applications)).mappings().all()
            assert len(apps)==n
            for sym,(i,a,cl,b) in links.items():
                p=next(x for x in apps if x["client_order_key"]==cl)
                q=qtys[sym]
                assert (p["applied_qty"],p["applied_notional"],p["priced_qty"],p["position_cycle_id"])==(q,Decimal(q*93),q,"cycle-"+sym)
                es=c.execute(sa.select(evidence).where(evidence.c.settlement_key==p["settlement_key"])).mappings().all()
                assert sorted(x["confirmed_cumulative_qty"] for x in es)==(list(range(1,41)) if sym==target else [4,10])
                assert any(x["evidence_id"]==p["last_evidence_id"] and x["confirmed_cumulative_qty"]==q for x in es)
                custody=c.execute(sa.select(self.g.custody).where(self.g.custody.c.market=="US",self.g.custody.c.account==self.account,
                    self.g.custody.c.symbol==sym)).mappings().one()
                assert (custody["holding"],custody["orderable"])==(0,0)
        # Original receipt duplicate replay no economic changes.
        for d in (target_ds[0],target_ds[-1]):
            assert self.rt.receipts.drain(d)=="APPLIED"
        assert receipt_rows()==final and len(fake.requests)==n and len(source_calls)==1
        print("US_RECEIPT_OVERSIZE "+json.dumps(dict(n=n,mode=mode,target_receipts=40,sibling_receipts=2*(n-1),
            auto_limit_reviews_before_restart=auto_before_restart,adverse_status=adverse_status,configured_first=configured_first,
            generations=2,actual_fake=n,source_calls=1,history_unchanged=len(historic),duplicate=0,
            final_target_qty=40,final_gross=str(Decimal(93*(40+10*(n-1)))),pages=page_log),sort_keys=True),flush=True)
if __name__=="__main__":Oversize("test_us_profile").execute(int(sys.argv[1]),sys.argv[2])
