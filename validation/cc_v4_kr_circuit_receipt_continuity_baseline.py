"""#670 native receipt work during verified KR balance circuit, baseline only.
Virtual 56s circuit. Exact synthetic quota/price inputs; no live scheduler or KIS.
"""
import json,os,sys,unittest
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
from time import perf_counter_ns
import sqlalchemy as sa
assert os.environ["GITHUB_ACTIONS"]=="true" and os.environ["ALLOW_REAL_ORDER"]=="0" and os.environ["DRY_RUN"]=="1"
def guard(e,a):
    if e in {"socket.connect","socket.connect_ex","socket.getaddrinfo","socket.sendto","subprocess.Popen","os.system","os.exec","os.spawn","os.posix_spawn"}:raise RuntimeError("NO_EXTERNAL_IO")
sys.addaudithook(guard)
from trader.compact_core_v4.balance_poll import BalanceCircuitWitness
from trader.compact_core_v4.boundary_recovery import IsolatedBoundaryRecovery
from trader.compact_core_v4.recovery_cadence import IsolatedRecoveryCadence
from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.holding_ownership import BrokerHolding,OwnershipWitness,verify_holdings
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.compact_core_v4.kr_ack_evidence import RetainedKRAck
from trader.compact_core_v4.kr_sell_native_amount import NativeKRSellBook,raw_rows_digest
from trader.settlement.schema import applications,evidence
from test_balance_poll import KRAccountBalanceRefresh,witness,CustodyRow
from test_kr_session_runtime import KRRuntimeProtection
from test_receipt_recovery_lanes import seed_debt
from test_kr_session_gate import at

class Scenario(KRAccountBalanceRefresh):
    def prepare(self,n):
        self.symbols=["005930","086280"]+[f"9{i:05d}" for i in range(n-2)]
        self.cycles={s:("c1" if i==0 else "c2" if i==1 else "fixture-"+s) for i,s in enumerate(self.symbols)}
        self.work=replace(self.work,pb1_holdings=frozenset(self.symbols))
        k=self.rt._inbox.key(self.scope,Lane.PB1_PROTECTION)
        with self.engine.begin() as db:
            self.assertEqual(0,db.execute(sa.select(sa.func.count()).select_from(self.rt._inbox.events)).scalar_one())
            db.execute(self.rt._inbox.symbols.delete().where(self.rt._inbox.symbols.c.lane_key==k))
            db.execute(self.rt._inbox.lanes.delete().where(self.rt._inbox.lanes.c.key==k))
            db.execute(self.g.custody.update().where(self.g.custody.c.market=="KR",self.g.custody.c.account==self.account,
                self.g.custody.c.symbol=="005930").values(holding=3,orderable=3))
            for s in self.symbols[2:]:
                db.execute(self.g.custody.insert().values(market="KR",account=self.account,symbol=s,
                    snapshot_id="snap",holding=10,orderable=10,uncertain=False))
                db.execute(self.g.binding.insert().values(market="KR",account=self.account,epoch=self.scope.epoch,
                    owner="PB1",lifecycle=self.cycles[s],symbol=s))
        self.rt=self.connect()
        self.rt._inbox.initialize_pb1_symbols(self.work,capacity_per_symbol=4,term=1)
        self.proof(False)
    def qty(self,s):return 3 if s=="005930" else 10
    def proof(self,closed):
        self.hp=verify_holdings(scope=self.scope,
            broker_rows=tuple(BrokerHolding(self.scope,s,0 if closed and s=="005930" else self.qty(s),
                0 if closed and s=="005930" else self.qty(s)) for s in self.symbols)+(BrokerHolding(self.scope,"122630",66,66),),
            ledger_rows=tuple(OwnershipWitness(self.scope,s,"PB1",self.cycles[s],self.qty(s)) for s in self.symbols)+
                (OwnershipWitness(self.scope,"122630","KR_INFINITE","c3",66),),
            broker_snapshot_complete=True,ledger_scope_verified=True)
    def position(self,symbol):
        p=KRRuntimeProtection.position(self,"005930")
        p.update(code=symbol,position_cycle_id=self.cycles[symbol],position_lifecycle_id="native-life-"+self.cycles[symbol],
            qty=self.qty(symbol),orderable_qty=self.qty(symbol))
        if symbol=="005930":
            p.update(avg_buy_price=1100.0,stop_price_at_entry=1050.0,
                entry_exit_plan_json={"exit_policy_family":"SWING_STAGED_EXIT","risk_plan":{"risk_R":50.0,"initial_stop":1050.0}})
        return p
    def contract(self,symbol):return None
    def source(self,closed=False):
        return witness(self.scope,self.account,self.now,tuple(CustodyRow(s,0 if closed and s=="005930" else self.qty(s),
            0 if closed and s=="005930" else self.qty(s)) for s in self.symbols)+(CustodyRow("122630",66,66),))
    def order(self,symbol,seq,attempt,snap,price,num,transport):
        out=self.reserve(self.claim(symbol,price,seq),attempt,contract=None,verified_stage_state=False,custody_snapshot_id=snap)
        self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",self.qty(symbol)),(out.status,out.qty))
        permit=self.rt.arm_sell(identity=out.identity,symbol=symbol,attempt_id=attempt,writer_term=1,
            custody_snapshot_id=snap,verified_fresh_quote=True)
        self.assertIsNotNone(permit)
        self.assertEqual("FAKE_ACK_OBSERVED",self.rt.dispatch_sell_fake(permit,transport,verified_fresh_quote=True))
        self.assertEqual("PERMIT_INVALID_OR_SPENT",self.rt.dispatch_sell_fake(permit,transport,verified_fresh_quote=True))
        with self.engine.connect() as db:j=db.execute(sa.select(self.g.dispatch_journal).filter_by(attempt_id=attempt)).mappings().one()
        no=str(num).zfill(10)
        ack=RetainedKRAck("ORIGINAL_SUBMIT_RECEIPT",True,j["kr_native_intent"],j["token_digest"],
            self.now+timedelta(seconds=1),{"rt_cd":"0","output":{"ODNO":no}})
        args=dict(identity=out.identity,symbol=symbol,attempt_id=attempt,client_key="client-"+attempt)
        self.assertEqual("ACK_BOUND_NO_DISPATCH",self.rt.receipts.bind_sell_ack(**args,receipt=ack))
        return args,no,self.now,out.qty
    def receive(self,args,no,stamp,qty,cum,price):
        raw=dict(pdno=args["symbol"],ord_dt=self.scope.trading_date.strftime("%Y%m%d"),sll_buy_dvsn_cd="01",ord_dvsn_cd="01",
            ord_qty=str(qty),tot_ccld_qty=str(cum),tot_ccld_amt=str(cum*price),avg_prvs=str(price),
            odno=no,ord_tmd=stamp.strftime("%H%M%S"),market="J",rmn_qty=str(qty-cum),cncl_cfrm_qty="0",rjct_qty="0")
        book=NativeKRSellBook(self.account,self.scope.epoch,self.scope.trading_date,"kis_authenticated_order_book",
            True,True,"fixture670",1,(raw,),raw_rows_digest((raw,)))
        return self.rt.receipts.receive_sell(**args,broker_order_no=no,book=book)
    def debt(self):
        with self.engine.connect() as c:
            return tuple(sorted(repr(dict(r)) for r in c.execute(sa.select(self.g.receipts).where(
                self.g.receipts.c.attempt_id.like("01-old-%")| (self.g.receipts.c.attempt_id=="02-malformed"))).mappings()))
    def total(self):
        with self.engine.connect() as c:
            return c.execute(sa.select(sa.func.count(),sa.func.coalesce(sa.func.sum(applications.c.applied_qty),0),
                sa.func.coalesce(sa.func.sum(applications.c.applied_notional),0)).select_from(applications)).one()
    def exercise(self,n):
        self.prepare(n);self.now=at(12,54);calls=[];wall=perf_counter_ns()
        def first(scope):calls.append("initial");return self.source()
        ready=self.rt.refresh_pb1_balance_source(read_balance=first);self.assertEqual("BALANCE_SOURCE_VERIFIED",ready.source_status)
        snaps=dict(ready.snapshots);self.assertEqual(n,len(snaps))
        f=FakeTransport()
        args,no,stamp,qty=self.order("005930",1,"circuit-target",snaps["005930"],1000,701,f)
        self.assertEqual(3,qty)
        start=self.now;clock=[0.0]
        def circuit(scope):
            calls.append("circuit-local")
            return BalanceCircuitWitness(scope,self.now,self.now+timedelta(seconds=56),"GET /uapi/domestic-stock/v1/trading/inquire-balance")
        c=self.rt.refresh_pb1_balance_source(read_balance=circuit)
        self.assertEqual(("BALANCE_SOURCE_CIRCUIT_OPEN",56.0),(c.source_status,c.retry_after_seconds))
        def cadence():
            return IsolatedRecoveryCadence(receipt_runtime=self.rt.receipts,
                boundary_worker=IsolatedBoundaryRecovery(self.g,read_balance=lambda **k:self.fail("boundary source"),
                    read_original=lambda **k:self.fail("original lookup"),now=lambda:self.now),
                owner_generation="fixture-generation",phase="AM_START",current_interval=5,audit_interval=30,boundary_interval=60,
                clock=lambda:clock[0])
        self.restart();worker=cadence()
        def tick(sec):
            clock[0]=float(sec);self.now=start+timedelta(seconds=sec)
        def deferred():
            x=self.rt.refresh_pb1_balance_source(read_balance=lambda s:self.fail("premature read"))
            self.assertEqual("BALANCE_RETRY_DEFERRED",x.source_status)
        tick(2);deferred();a=self.receive(args,no,stamp,qty,2,1000)
        seed_debt(self,a,4);olddebt=self.debt();self.assertEqual(5,len(olddebt))
        self.assertEqual("RAN",worker.run_audit().status);self.assertEqual((0,0,0),self.total())
        x=worker.run_current();self.assertEqual("RAN",x.status)
        self.assertEqual(((a,"APPLIED"),),x.result.attempts[0].results)
        self.assertEqual((1,2,Decimal(2000)),self.total());self.assertEqual("NOT_DUE",worker.run_current().status)
        for s in self.symbols[1:]:
            q=self.reserve(self.claim(s,94,1),"blocked-"+s,contract=None,verified_stage_state=False,custody_snapshot_id=snaps[s])
            self.assertEqual(("CUSTODY_UNPROVEN",None,0),(q.status,q.identity,q.qty))
        self.assertEqual(1,self.count(self.g.reservations))
        tick(20);deferred();b=self.receive(args,no,stamp,qty,3,1000)
        x=worker.run_current();self.assertEqual("RAN",x.status)
        self.assertEqual(((b,"APPLIED"),),x.result.attempts[0].results)
        self.assertEqual((1,3,Decimal(3000)),self.total());self.assertEqual("NOT_DUE",worker.run_current().status)
        self.assertEqual("APPLIED",self.rt.receipts.drain_sell(a));self.assertEqual("APPLIED",self.rt.receipts.drain_sell(b))
        self.assertEqual(olddebt,self.debt())
        tick(55);deferred()
        wall_circuit=(perf_counter_ns()-wall)/1e6
        tick(56)
        def fresh(scope):calls.append("fresh");return self.source(True)
        released=self.rt.refresh_pb1_balance_source(read_balance=fresh)
        self.assertEqual("BALANCE_SOURCE_VERIFIED",released.source_status)
        self.assertEqual(["initial","circuit-local","fresh"],calls)
        new=dict(released.snapshots)
        self.assertTrue(all(s in new for s in self.symbols[1:]));self.proof(True)
        self.restart();worker=cadence()
        for i,s in enumerate(self.symbols[1:],1):
            x,no2,stamp2,q=self.order(s,2,"healthy-"+s,new[s],94,800+i,f)
            for cum in (4,10):
                d=self.receive(x,no2,stamp2,q,cum,94)
                self.assertEqual("APPLIED",self.rt.receipts.drain_sell(d))
                self.assertEqual("APPLIED",self.rt.receipts.drain_sell(d))
        self.assertEqual((n,3+10*(n-1),Decimal(3000+940*(n-1))),self.total())
        self.assertEqual(2*n,self.count(evidence));self.assertEqual(n,len(set(f.requests)));self.assertEqual(n,len(f.requests))
        self.assertEqual(olddebt,self.debt())
        self.assertEqual(0,self.count(self.g.cancel_proofs))
        for s in self.symbols:self.assertEqual((0,0),(self.rows()[s]["holding"],self.rows()[s]["orderable"]))
        print("KR670_V4_ACTUAL "+json.dumps(dict(backend=self.engine.dialect.name,n=n,virtual_release=56,
            target_partial_at=2,target_final_at=20,target_qty=3,target_gross=3000,healthy=n-1,blocked=n-1,
            source_calls=3,balance_native_callbacks=2,local_circuit_witness=1,early_callbacks=0,history_unchanged=5,
            economics_qty=3+10*(n-1),economics_gross=3000+940*(n-1),duplicate=0,
            wall_circuit_ms=wall_circuit,wall_total_ms=(perf_counter_ns()-wall)/1e6,actual_orders=0,network=0,
            explicit_cadence=True),sort_keys=True),flush=True)
class Baseline(unittest.TestCase):
    def test_native_circuit(self):
        for n in (5,10,15):
            with self.subTest(n=n):
                t=Scenario();t.setUp()
                try:t.exercise(n)
                finally:t.tearDown();t.doCleanups()
if __name__=="__main__":unittest.main()
