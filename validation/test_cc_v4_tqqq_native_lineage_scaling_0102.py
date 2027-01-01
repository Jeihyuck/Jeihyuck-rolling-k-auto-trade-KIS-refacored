"""Approved d232 actual TQQQ positive partial final cancellation lineage scaling.
Real native-shaped prepared BUY, dedicated stage reserve/arm/fake/ACK/cumulative
fills/cancel, healthy sibling native protection under actual disposable PG.
No operational source/authority or broker transport.
"""
import os,json,time,threading,statistics
from collections import Counter,defaultdict
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
from hashlib import sha256
from unittest.mock import patch
import sqlalchemy as sa
from trader.execution_state import SemanticActionIdentity
from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.holding_ownership import verify_holdings,BrokerHolding,OwnershipWitness
from trader.compact_core_v4.native_ws_ingress import NativeSubscription
from trader.compact_core_v4.native_quote_runtime_bridge import IsolatedNativeQuoteRuntimeBridge
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.compact_core_v4.buy_cash_refresh import TerminalBuyCashProof
from trader.compact_core_v4.cancel_recovery import TerminalCancellationEvidence,CancellationCustodyWitness,tqqq_cancel_digest
from trader.compact_core_v4 import tqqq_exit_ledger as ledger
from trader.settlement.schema import applications,evidence
from trader.us.infinite.config import InfiniteConfig
from trader.us.infinite.models import InfiniteState,PositionSnapshot,Status
from tests.compact_core_v4.test_us_hard_stop_protection import fixture as hard_fixture
import test_us_prepared_lifecycle as prep
import test_us_prepared_protection_gate as coverage
import test_native_quote_runtime_bridge as source
import test_us_session_runtime as us

class Trace:
    def __init__(self,g,engine,overlap):
        self.g=g;self.engine=engine;self.overlap=overlap;self.local=threading.local()
        self.phases=[];self.calls=defaultdict(Counter)
        self.writer_held=threading.Event();self.release=threading.Event();self.sibling_writer=threading.Event()
        self.pids={};self.hold_start=None;self.hold_end=None
    def phase(self,name,fn):
        row=dict(name=name,sql=0,select=0,write=0,lock=0,sql_ms=0.,writer_acquired=[],commit_events=[],writer_to_commit_event_ms=[],active_writers={})
        self.local.row=row;start=time.perf_counter_ns();row["begin_ns"]=start
        try:return fn()
        finally:
            end=time.perf_counter_ns();row["end_ns"]=end;row["wall_ms"]=(end-start)/1e6
            # commit event is lower bound, Python return upper bound of writer hold.
            row["writer_to_return_ms"]=[(end-a)/1e6 for a in row["writer_acquired"]]
            self.phases.append(row);self.local.row=None
    def before(self,conn,cursor,stmt,params,ctx,many):
        row=getattr(self.local,"row",None)
        if row is None:return
        ctx._lineage_start=time.perf_counter_ns()
        row["sql"]+=1
        s=stmt.lower().lstrip()
        if s.startswith("select"):row["select"]+=1
        elif s.startswith(("insert","update","delete")):row["write"]+=1
        if "for update" in s:
            row["lock"]+=1
            if self.g.writer.name in s:
                self.pids[row["name"]]=conn.connection.driver_connection.get_backend_pid()
                if row["name"]=="sibling_reserve":self.sibling_writer.set()
    def after(self,conn,cursor,stmt,params,ctx,many):
        row=getattr(self.local,"row",None)
        if row is None:return
        end=time.perf_counter_ns();start=getattr(ctx,"_lineage_start",end)
        row["sql_ms"]+=(end-start)/1e6
        s=stmt.lower()
        if "for update" in s and self.g.writer.name in s:
            txn=conn.get_transaction()
            key=(id(conn),id(txn))
            if key not in row["active_writers"]:
                row["active_writers"][key]=(txn,end);row["writer_acquired"].append(end)
            if self.overlap and row["name"]=="final_arm" and not self.writer_held.is_set():
                self.hold_start=time.perf_counter_ns();self.writer_held.set()
                if not self.release.wait(5):raise RuntimeError("controlled writer overlap timed out")
                self.hold_end=time.perf_counter_ns()
    def commit(self,conn):
        row=getattr(self.local,"row",None)
        if row is not None:
            key=(id(conn),id(conn.get_transaction()))
            item=row["active_writers"].pop(key,None)
            if item is not None:
                end=time.perf_counter_ns();row["commit_events"].append(end);row["writer_to_commit_event_ms"].append((end-item[1])/1e6)
    def wrap(self,name,fn):
        def traced(*a,**kw):
            row=getattr(self.local,"row",None)
            if row is not None:self.calls[row["name"]][name]+=1
            return fn(*a,**kw)
        return traced
    def attach(self):
        sa.event.listen(self.engine,"before_cursor_execute",self.before)
        sa.event.listen(self.engine,"after_cursor_execute",self.after)
        sa.event.listen(self.engine,"commit",self.commit)
    def detach(self):
        sa.event.remove(self.engine,"before_cursor_execute",self.before)
        sa.event.remove(self.engine,"after_cursor_execute",self.after)
        sa.event.remove(self.engine,"commit",self.commit)
    def report(self):
        out=[]
        for row in self.phases:
            out.append({k:v for k,v in row.items() if k not in ("begin_ns","end_ns","writer_acquired","commit_events","active_writers")}|
                       dict(calls=dict(self.calls[row["name"]])))
        return out

class NativeLineage(source.BridgeFixture,prep.PreparedLifecycle):
    def make(self):
        super().make()
        with self.engine.begin() as db:
            db.execute(self.g.custody.insert().values(market="US",account=self.account,symbol="TQQQ",snapshot_id="tqqq-snap",holding=29,orderable=29,uncertain=False))
            db.execute(self.g.binding.insert().values(market="US",account=self.account,epoch=self.us.epoch,owner="TQQQ_INFINITE",lifecycle="tqqq-life",symbol="TQQQ"))
    def holdings(self,with_buy=False):
        # Read only exact fixture-owned physical symbols; no inferred zero or
        # old roster quantity after real partial/cancel/fill. Seed original
        # prepared held rows and existing dedicated original fixture bootstrap.
        symbols=set(self.held)|{"TQQQ"}
        if with_buy:symbols.add(self.symbol)
        with self.engine.connect() as db:
            rows=db.execute(sa.select(self.g.custody).where(self.g.custody.c.market=="US",self.g.custody.c.account==self.account,
                    self.g.custody.c.symbol.in_(symbols))).mappings().all()
        self.assertEqual(symbols,{x["symbol"] for x in rows})
        rr=[(r["symbol"],r["holding"],r["orderable"]) for r in rows if r["holding"]>0]
        def owner(s):return "TQQQ_INFINITE" if s=="TQQQ" else "US_STANDARD"
        def life(s):return "tqqq-life" if s=="TQQQ" else "newAMGN" if s==self.symbol else "cycle-"+s
        return verify_holdings(scope=self.us,broker_rows=tuple(BrokerHolding(self.us,s,q,o) for s,q,o in rr),
            ledger_rows=tuple(OwnershipWitness(self.us,s,owner(s),life(s),q) for s,q,o in rr),
            broker_snapshot_complete=True,ledger_scope_verified=True)
    def tearDown(self):
        self.wire_end();super().tearDown()
    def init(self,n):
        self.prepare(n)
        self.assertEqual(frozenset({"TQQQ"}),self.runtime._workset.infinite_holdings)
        self.assertEqual(8,len(self.runtime._workset.entry_candidates))
        subs=tuple(NativeSubscription(s,"NASDAQ") for s in sorted(set(self.held)|set(self.runtime._workset.entry_candidates)|{"TQQQ"}))
        self.wire_start(self.runtime,subs)
        self.proof_gate=self.gate;self.proof_owner=self.s.owner;self.proof_ingress=self.s.ingress
        self.state=InfiniteState(cycle_id="tqqq-life",status=Status.ACTIVE,anchor_price=59.355,
            core_filled_notional=1470.045,cycle_age_trading_days=29,metadata={"units_used":6,"strategy_owner":"TQQQ_INFINITE","sleeve_id":"TQQQ_INFINITE"})
        self.expected_apps={};self.expected_receipts=0;self.fakes=[]
    def current(self,symbol):
        with self.engine.connect() as db:return db.execute(sa.select(self.g.custody).where(self.g.custody.c.market=="US",
            self.g.custody.c.account==self.account,self.g.custody.c.symbol==symbol)).mappings().one()
    def refresh(self,rem,new):
        c=self.current("TQQQ")
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",self.runtime.refresh_custody(symbol="TQQQ",
            expected_revision=c["revision"],previous_snapshot_id=c["snapshot_id"],new_snapshot_id=new,
            broker_holding=rem,broker_orderable=rem,verified_fresh_custody=True))
    def apply_fill(self,ident,symbol,attempt,client,broker,side,requested,q,price):
        d=self.runtime.receipts.receive(identity=ident,symbol=symbol,attempt_id=attempt,
            observation=us.receipt(ident,client,broker,side,requested,q,str(price)),authoritative_fill=True)
        self.assertEqual("APPLIED",self.runtime.receipts.drain(d))
        self.assertEqual("APPLIED",self.runtime.receipts.drain(d))
        self.expected_receipts+=1
        self.expected_apps[client]=(requested,q,Decimal(str(price))*q,side)
        return d
    def initial_buy(self):
        # Actual existing prepared policy inputs, source roster+canonical HOLD
        # and eight original minute candidates. No forced cash approval.
        self.prove_current_protection()
        self.c=self
        claim=coverage.PreparedCoverage.claim(self,eight=True)
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(self.runtime,claim,self.policy))
        p,checks=coverage.PreparedCoverage.arm(self);self.assertIsNotNone(p)
        fake=FakeTransport("lost_ack");self.assertEqual("FAKE_ACK_LOST",self.runtime.dispatch_buy_fake(p,fake,**checks))
        self.assertEqual("PERMIT_INVALID_OR_SPENT",self.runtime.dispatch_buy_fake(p,fake,**checks));self.fakes+=fake.requests
        ident=self.inputs["identity"]
        self.assertEqual("BUY_ACK_BOUND_NO_DISPATCH",us.ack(self.runtime,ident,self.symbol,"a","a","92","BUY"))
        for q in (1,2):d=self.apply_fill(ident,self.symbol,"a","a","92","BUY",2,q,self.inputs["limit_price"])
        cost=self.inputs["limit_price"]*2
        proof=TerminalBuyCashProof("cash","postbuy",2,1,"92","NASD","USD",cost,Decimal(".25"),
            Decimal(500)-cost-Decimal(".25"),"buy-cash-proof",True,True)
        self.assertEqual("CASH_REFRESHED_FULL_BUY_NO_ORDER_AUTHORITY",self.runtime.refresh_buy_cash(identity=ident,
            symbol=self.symbol,attempt_id="a",client_key="a",proof=proof))
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",self.runtime.refresh_custody(symbol=self.symbol,
            expected_revision=2,previous_snapshot_id="snap",new_snapshot_id="postbuy-holding",
            broker_holding=2,broker_orderable=2,verified_fresh_custody=True))
        self.restart(self.holdings(True),self.expected)
        self.bridge=IsolatedNativeQuoteRuntimeBridge(self.s,self.runtime,capacity_per_symbol=4)
        self.assertEqual("APPLIED",self.runtime.receipts.drain(d))
        roster=dict(identity=ident,symbol=self.symbol,attempt_id="a",client_key="a",receipt_digest=d,
                    custody_snapshot_id="postbuy-holding",capacity_per_symbol=4,term=1)
        self.assertEqual("US_PB1_ROSTER_ACTIVATED_NO_ORDER_AUTHORITY",self.runtime.activate_settled_pb1_holding(**roster))
        self.now+=timedelta(seconds=1)
        self.prove_current_protection(holdings=self.holdings(True))
        return proof.spendable
    def tqqq_claim(self,px):
        self.now+=timedelta(seconds=1)
        p=Decimal(px)
        packet=self.native_packet("TQQQ",self.now,p,p-Decimal(".005"),p+Decimal(".005"))
        self.assertEqual(1,self.receive(packet).queued);self.assertEqual("QUEUED",self.bridge.dispatch_one("TQQQ"))
        c=self.bridge.claim_protection(Lane.INFINITE_PROTECTION,term=1)
        self.assertEqual("CLAIMED",c.status);return c.claim
    def tqqq_native(self,qty,px,state):
        return dict(config=InfiniteConfig(),state=state,position=PositionSnapshot(qty,qty,50.691,float(px)),
            authoritative_position=True,pending_buy=False,pending_sell=False,daily_filled_buy_notional=0.,
            overlay={"market_state":"RISK_OFF","tqqq_context_quality":"ok"},trading_sessions=frozenset({self.us.trading_date}),
            entry_allowed=False,buy_multiplier=1.,regime_reserve_permission=False,effective_regime_name="RISK_OFF",native_price_field="last")
    def tqqq_reserve(self,claim,attempt,qty,px,snapshot,state):
        return self.runtime.reserve_tqqq_native_tp(claim,native=self.tqqq_native(qty,px,state),holdings=self.holdings(True),
            verified_quote_owner=True,max_quote_age=timedelta(seconds=5),attempt_id=attempt,writer_term=1,
            custody_snapshot_id=snapshot,verified_fresh_custody=True)
    def tqqq_arm(self,out,snapshot):
        p=self.runtime.arm_sell(identity=out.identity,symbol="TQQQ",attempt_id=out.attempt_id,writer_term=1,
            custody_snapshot_id=snapshot,verified_fresh_quote=True)
        self.assertIsNotNone(p);return p
    def tqqq_dispatch(self,p,attempt):
        fake=FakeTransport("lost_ack");self.assertEqual("FAKE_ACK_LOST",self.runtime.dispatch_sell_fake(p,fake,verified_fresh_quote=True))
        self.assertEqual("PERMIT_INVALID_OR_SPENT",self.runtime.dispatch_sell_fake(p,fake,verified_fresh_quote=True))
        self.assertEqual([attempt],fake.requests);self.fakes+=fake.requests
    def tqqq_read(self):
        with self.engine.connect() as db:return ledger.partial_final_exit(db,self.g,scope=self.us,cycle="tqqq-life",group="TP2",
            outcomes=self.runtime._sell.outcomes,events=self.runtime._inbox.events)
    def sibling(self,trace=None):
        symbol=self.held[0]
        def quote_claim():
            q,args=hard_fixture(self.us,93,symbol=symbol,cycle="cycle-"+symbol)
            args.pop("now");args["holdings"]=self.holdings(True)
            q=self.native_quote(symbol,93)
            self.assertEqual(("QUEUED",),self.runtime.offer_quote(q))
            claim=self.runtime.claim_next(Lane.PB1_PROTECTION,term=1).claim
            self.assertEqual(symbol,claim.item.event.symbol)
            return claim,args
        clock=time.perf_counter_ns()
        run=trace.phase if trace else lambda name,fn:fn()
        claim,args=run("sibling_claim",quote_claim)
        ident=SemanticActionIdentity("practice",self.account,"US",self.us.epoch,"US_STANDARD","cycle-"+symbol,"SELL:HARD_STOP_FULL_EXIT",self.us.trading_date)
        r=dict(identity=ident,attempt_id="sibling-hard",client_order_key="sibling-hard",writer_term=1,
               custody_snapshot_id=self.protection_snaps[symbol],verified_fresh_custody=True)
        out=run("sibling_reserve",lambda:self.runtime.reserve_hard_stop(claim,**args,**r))
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",out.status)
        p=run("sibling_arm",lambda:self.runtime.arm_sell(identity=ident,symbol=symbol,attempt_id="sibling-hard",writer_term=1,
            custody_snapshot_id=self.protection_snaps[symbol],verified_fresh_quote=True));self.assertIsNotNone(p)
        fake=FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",run("sibling_dispatch",lambda:self.runtime.dispatch_sell_fake(p,fake,verified_fresh_quote=True)))
        elapsed=(time.perf_counter_ns()-clock)/1e6
        self.assertEqual("PERMIT_INVALID_OR_SPENT",self.runtime.dispatch_sell_fake(p,fake,verified_fresh_quote=True))
        self.fakes+=fake.requests
        self.assertEqual("ACK_BOUND_NO_DISPATCH",us.ack(self.runtime,ident,symbol,"sibling-hard","sibling-hard","91","SELL"))
        for q in (4,10):self.apply_fill(ident,symbol,"sibling-hard","sibling-hard","91","SELL",10,q,"93")
        return elapsed
    def overlap_arm(self,trace,out,snapshot):
        edge=False
        with ThreadPoolExecutor(max_workers=2) as pool:
            a=pool.submit(lambda:trace.phase("final_arm",lambda:self.tqqq_arm(out,snapshot)))
            try:
                self.assertTrue(trace.writer_held.wait(2))
                s=pool.submit(lambda:self.sibling(trace))
                self.assertTrue(trace.sibling_writer.wait(3))
                end=time.monotonic()+1.0
                with self.engine.connect() as conn:
                    while time.monotonic()<end:
                        blockers=conn.execute(sa.text("SELECT pg_blocking_pids(:p)"),dict(p=trace.pids["sibling_reserve"])).scalar_one()
                        if trace.pids["final_arm"] in blockers:edge=True;break
                        time.sleep(.005)
                self.assertTrue(edge)
            finally:trace.release.set()
            permit=a.result(timeout=10)
            latency=s.result(timeout=10)
        return permit,latency,edge
    def exercise_lineage(self,n,depth,overlap):
        start=time.perf_counter_ns();self.init(n);cash=self.initial_buy()
        prep_ms=(time.perf_counter_ns()-start)/1e6
        trace=Trace(self.g,self.engine,overlap);trace.attach()
        first_snapshot=self.current("TQQQ")["snapshot_id"]
        lineage_start=time.perf_counter_ns();metrics=[]
        try:
            from contextlib import ExitStack
            with ExitStack() as stack:
                for name in ("verify_exit_retry_lineage","verify_zero_retry_lineage","_stage_exit","_final_remainder_witness","first_exit","verified_partial_attempt_base"):
                    fn=getattr(ledger,name);stack.enter_context(patch.object(ledger,name,side_effect=trace.wrap(name,fn)))
                first=trace.phase("tp1_reserve",lambda:self.tqqq_reserve(self.tqqq_claim("53.245"),"tp1",29,"53.245",first_snapshot,self.state))
                self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED","TP1",20),(first.status,first.identity.action_instance,first.qty))
                p=trace.phase("tp1_arm",lambda:self.tqqq_arm(first,first_snapshot))
                trace.phase("tp1_dispatch",lambda:self.tqqq_dispatch(p,"tp1"))
                c1=f"TQQQ_INF_V3:tqqq-life:{self.us.trading_date.isoformat()}:TP1_DEFENSE";b1="000591"
                self.assertEqual("ACK_BOUND_NO_DISPATCH",us.ack(self.runtime,first.identity,"TQQQ","tp1",c1,b1,"SELL"))
                for q in (10,20):self.apply_fill(first.identity,"TQQQ","tp1",c1,b1,"SELL",20,q,"53.24")
                self.refresh(9,"first-fresh")
                state=replace(self.state,status=Status.EXIT_PENDING,metadata={**self.state.metadata,"profit_stage":"TP2_FILLED"})
                rem=9;previous=None;snapshot="first-fresh";cancel_digests={}
                for i in range(depth):
                    attempt=f"part-{i+1}";claim=self.tqqq_claim("56")
                    used_state=self.state if i==0 else state
                    out=trace.phase(f"part{i+1}_reserve",lambda:self.tqqq_reserve(claim,attempt,rem,"56",snapshot,used_state))
                    self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED","TP2",rem),(out.status,out.identity.action_instance,out.qty))
                    p=trace.phase(f"part{i+1}_arm",lambda:self.tqqq_arm(out,snapshot))
                    trace.phase(f"part{i+1}_dispatch",lambda:self.tqqq_dispatch(p,attempt))
                    client=f"TQQQ_INF_V3:tqqq-life:{self.us.trading_date.isoformat()}:TP2"+("" if previous is None else ":P:"+sha256(previous.encode()).hexdigest()[:16])
                    broker=f"000{592+i}"
                    self.assertEqual("ACK_BOUND_NO_DISPATCH",us.ack(self.runtime,out.identity,"TQQQ",attempt,client,broker,"SELL"))
                    trace.phase(f"part{i+1}_fill",lambda:self.apply_fill(out.identity,"TQQQ",attempt,client,broker,"SELL",rem,1,"55.99"))
                    self.assertEqual("TQQQ_FINAL_PARTIAL_CANCEL_UNPROVEN",self.tqqq_read().status)
                    c=self.current("TQQQ");remaining=rem-1
                    proof=TerminalCancellationEvidence(broker,f"cancel-{broker}",client,self.us.trading_date,"NASD",rem,1,remaining,0,"",True,
                        CancellationCustodyWitness(1,c["revision"],c["snapshot_id"],remaining,Decimal("55.99"),"original-"+broker))
                    proof=replace(proof,proof_digest=tqqq_cancel_digest(out.identity,attempt,proof));cancel_digests[attempt]=proof.proof_digest
                    self.assertEqual("CANCEL_PROVEN_RESERVATION_TERMINAL_REFRESH_REQUIRED",trace.phase(f"part{i+1}_cancel",lambda:self.runtime.recover_tqqq_sell_cancel(
                        identity=out.identity,attempt_id=attempt,client_key=client,proof=proof)))
                    previous=attempt;rem=remaining;snapshot=f"cancel-{i+1}-fresh"
                    got=trace.phase(f"part{i+1}_read",self.tqqq_read)
                    self.assertEqual(("TQQQ_FINAL_PARTIAL_CANCEL_VERIFIED",1,rem,9),(got.status,got.qty,got.residual,got.stage_target))
                    self.refresh(rem,snapshot)
                claim=self.tqqq_claim("56");last="final"
                out=trace.phase("final_reserve",lambda:self.tqqq_reserve(claim,last,rem,"56",snapshot,state))
                self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED","TP2",rem),(out.status,out.identity.action_instance,out.qty))
                if overlap:
                    p,latency,edge=self.overlap_arm(trace,out,snapshot)
                else:p=trace.phase("final_arm",lambda:self.tqqq_arm(out,snapshot));edge=False
                trace.phase("final_dispatch",lambda:self.tqqq_dispatch(p,last))
                finalclient=f"TQQQ_INF_V3:tqqq-life:{self.us.trading_date.isoformat()}:TP2:P:"+sha256(previous.encode()).hexdigest()[:16]
                broker=f"000{592+depth}"
                self.assertEqual("ACK_BOUND_NO_DISPATCH",us.ack(self.runtime,out.identity,"TQQQ",last,finalclient,broker,"SELL"))
                trace.phase("final_fill",lambda:self.apply_fill(out.identity,"TQQQ",last,finalclient,broker,"SELL",rem,rem,"55.99"))
                done=trace.phase("terminal_read",lambda:self.terminal_result())
                self.assertEqual(("TQQQ_TERMINAL_EXIT_VERIFIED",rem,0,9),(done.status,done.qty,done.residual,done.stage_target))
                self.assertEqual(0,self.current("TQQQ")["holding"])
                if not overlap:latency=self.sibling(trace)
                # Exact historical root tamper denies terminal certification,
                # restore only the fixture row and verify unchanged economics.
                with self.engine.begin() as db:db.execute(self.g.tqqq_cancel_proofs.update().where(
                    self.g.tqqq_cancel_proofs.c.attempt_id=="part-1").values(digest="0"*64))
                self.assertEqual("TQQQ_TERMINAL_EXIT_UNPROVEN",self.terminal_result().status)
                with self.engine.begin() as db:db.execute(self.g.tqqq_cancel_proofs.update().where(
                    self.g.tqqq_cancel_proofs.c.attempt_id=="part-1").values(digest=cancel_digests["part-1"]))
                self.assertEqual(done,self.terminal_result())
        finally:trace.detach()
        lineage_ms=(time.perf_counter_ns()-lineage_start)/1e6
        with self.engine.connect() as db:
            apps=db.execute(sa.select(applications)).mappings().all()
            actual={r["client_order_key"]:(r["requested_qty"],r["applied_qty"],r["applied_notional"],r["side"]) for r in apps}
            self.assertEqual(self.expected_apps,actual)
            self.assertEqual(self.expected_receipts,int(db.execute(sa.select(sa.func.count()).select_from(evidence)).scalar_one()))
            self.assertEqual(self.expected_receipts,int(db.execute(sa.select(sa.func.count()).select_from(self.g.receipts).where(self.g.receipts.c.state=="APPLIED")).scalar_one()))
            cashrow=db.execute(sa.select(self.buy.cash).where(self.buy.cash.c.market=="US",self.buy.cash.c.account==self.account)).mappings().one()
            self.assertTrue(cashrow["uncertain"])
        self.assertEqual(0,self.current(self.held[0])["holding"])
        self.assertEqual(2,self.current(self.symbol)["holding"])
        self.assertCountEqual(["a","tp1",*[f"part-{i+1}" for i in range(depth)],"final","sibling-hard"],self.fakes)
        print("TQQQ_LINEAGE_BASELINE "+json.dumps(dict(n=n,depth=depth,overlap=overlap,prep_ms=prep_ms,lineage_ms=lineage_ms,
            sibling_quote_to_fake_ms=latency,actual_writer_edge=edge,controlled_hold_ms=(None if trace.hold_end is None else (trace.hold_end-trace.hold_start)/1e6),
            phases=trace.report(),receipts=self.expected_receipts,apps=len(self.expected_apps),fake=len(self.fakes),cash_uncertain=True,
            cash_revision=cashrow["revision"],initial_postbuy_cash=str(cash),tqqq_gross=str(Decimal(20)*Decimal("53.24")+Decimal(9)*Decimal("55.99")),sibling_gross="930",order_authority=False),sort_keys=True),flush=True)
    def terminal_result(self):
        with self.engine.connect() as db:return ledger.terminal_exit(db,self.g,scope=self.us,cycle="tqqq-life",outcomes=self.runtime._sell.outcomes,events=self.runtime._inbox.events)
    def test_depth(self):
        self.exercise_lineage(int(os.environ["TQQQ_LOAD"]),int(os.environ["TQQQ_DEPTH"]),os.environ["TQQQ_MODE"]=="overlap")
