"""Actual native-shaped prior-day historical receipt debt vs current page baseline.
No invented retained receipt rows, no schema/default/authority change.
"""
from test_us_fresh_entry_head_wait_0102 import *
from trader.compact_core_v4.buy_cash_gate import _micros
from test_us_session_runtime import at,plan
from trader.compact_core_v4.us_session_runtime import IsolatedUSSessionRuntime
from trader.compact_core_v4.recovery_sources import CustodyRow
from trader.compact_core_v4.us_sell_cash_refresh import USSellCashProof
from trader.compact_core_v4.close_review import FinalBrokerSnapshot,FinalBrokerHolding
from trader.compact_core_v4.close_order_review import FinalOrderSnapshot,FinalOrder
from test_balance_poll import witness
from concurrent.futures import ThreadPoolExecutor
from threading import Event,get_ident
from hashlib import sha256
from trader.compact_core_v4.receipt_recovery import discover_pending_receipts
import statistics

def ns():return time.perf_counter_ns()
def ms(t):return (ns()-t)/1e6
def canon(x):return json.dumps(x,sort_keys=True,separators=(",",":"),default=str)
class ArchiveDebt(FreshEntryWait):
    def wire_start(self,rt,subs,*,term=1,cap=4):
        return super().wire_start(rt,subs,term=2 if getattr(self,"old_done",False) else term,cap=cap)
    def prepare(self,n):
        super().prepare(n);self.depth=int(os.environ["RECEIPT_DEBT"]);self.old_done=False
        assert self.depth in (0,100,1000)
        old=replace(self.us,trading_date=self.us.trading_date-timedelta(days=1))
        current_now=self.now;self.now=at(10,0,day=old.trading_date)
        oldsym="ARCHIVE";life="archive-cycle";attempt="000-archive-prior";client="archive-prior";broker="0000000123"
        with self.engine.begin() as db:
            db.execute(self.g.custody.insert().values(market="US",account=self.account,symbol=oldsym,snapshot_id="archive-holding",
                holding=2,orderable=2,uncertain=False))
            db.execute(self.g.binding.insert().values(market="US",account=self.account,epoch=old.epoch,owner="US_STANDARD",lifecycle=life,symbol=oldsym))
            # Explicit isolated bootstrap. The subsequent genuine old SELL cash
            # source (net185.75) returns the same current $500 fixture baseline.
            self.assertEqual(1,db.execute(self.buy.cash.update().where(self.buy.cash.c.market=="US",self.buy.cash.c.account==self.account).values(
                snapshot_id="cash-old",spendable_micros=_micros(Decimal("314.25"),"USD"))).rowcount)
        old_symbols=tuple(self.held)+(oldsym,)
        hp=verify_holdings(scope=old,broker_rows=tuple(BrokerHolding(old,s,2 if s==oldsym else 10,2 if s==oldsym else 10) for s in old_symbols),
            ledger_rows=tuple(OwnershipWitness(old,s,"US_STANDARD",life if s==oldsym else "cycle-"+s,2 if s==oldsym else 10) for s in old_symbols),
            broker_snapshot_complete=True,ledger_scope_verified=True)
        work=DecisionWorkset(old,frozenset(old_symbols),frozenset(),frozenset(),frozenset())
        rt=IsolatedUSSessionRuntime(gateway=self.g,cash_gate=self.buy,window=plan(old),workset=work,clock=lambda:self.now,writer_term=1)
        rt._inbox.initialize_pb1_symbols(work,capacity_per_symbol=4,term=1)
        result=rt.refresh_pb1_balance_source(read_balance=lambda scope:witness(scope,self.account,self.now,
            tuple(CustodyRow(p.symbol,p.quantity,p.orderable) for p in hp.proven)))
        self.assertEqual("BALANCE_SOURCE_VERIFIED",result.source_status)
        snaps=dict(result.snapshots);self.assertEqual(set(old_symbols),set(snaps))
        self.wire_start(rt,tuple(NativeSubscription(s,"NASDAQ") for s in sorted(old_symbols)))
        self.assertEqual(1,self.receive(self.native_packet(oldsym,self.now,93)).queued)
        self.assertEqual("QUEUED",self.bridge.dispatch_one(oldsym))
        claim=self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1).claim
        self.assertEqual(oldsym,claim.item.event.symbol)
        # The original helper's template event uses Dec24; discard it.
        # Only unchanged strategy geometry/contract from the template is
        # used, and old scope evidence is explicitly the actual old runtime.
        _,args=hard_fixture(self.us,93,qty=2,orderable=2,symbol=oldsym,cycle=life)
        args.pop("now");args["holdings"]=hp;args["evidence"]=args["evidence"]|dict(scope=old)
        ident=SemanticActionIdentity("practice",self.account,"US",old.epoch,"US_STANDARD",life,"SELL:HARD_STOP_FULL_EXIT",old.trading_date)
        req=dict(identity=ident,attempt_id=attempt,client_order_key=client,writer_term=1,custody_snapshot_id=snaps[oldsym])
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",rt.reserve_hard_stop(claim,**args,**req,verified_fresh_custody=True).status)
        permit=rt.arm_sell(identity=ident,symbol=oldsym,attempt_id=attempt,writer_term=1,custody_snapshot_id=snaps[oldsym],verified_fresh_quote=True)
        fake=FakeTransport("lost_ack");self.assertEqual("FAKE_ACK_LOST",rt.dispatch_sell_fake(permit,fake,verified_fresh_quote=True))
        self.assertEqual("PERMIT_INVALID_OR_SPENT",rt.dispatch_sell_fake(permit,fake,verified_fresh_quote=True));self.assertEqual([attempt],fake.requests)
        self.assertEqual("ACK_BOUND_NO_DISPATCH",ack(rt,ident,oldsym,attempt,client,broker,"SELL"))
        old_applied=[]
        for qty in (1,2):
            d=rt.receipts.receive(identity=ident,symbol=oldsym,attempt_id=attempt,observation=receipt(ident,client,broker,"SELL",2,qty,"93"),authoritative_fill=True)
            self.assertEqual("APPLIED",rt.receipts.drain(d));self.assertEqual("APPLIED",rt.receipts.drain(d));old_applied.append(d)
        with self.engine.connect() as db:
            c=db.execute(sa.select(self.g.custody.c.revision).where(self.g.custody.c.market=="US",self.g.custody.c.account==self.account,self.g.custody.c.symbol==oldsym)).scalar_one()
            rev=db.execute(sa.select(self.buy.cash.c.revision).where(self.buy.cash.c.market=="US",self.buy.cash.c.account==self.account)).scalar_one()
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",rt.refresh_custody(symbol=oldsym,expected_revision=c,previous_snapshot_id=snaps[oldsym],
            new_snapshot_id="archive-zero",broker_holding=0,broker_orderable=0,verified_fresh_custody=True))
        source=FinalOrderSnapshot(old,self.now,"a"*64,True,(FinalOrder(oldsym,"NASD",broker,"SELL",2,2,0,0,Decimal(186)),))
        balance=FinalBrokerSnapshot(old,self.now,"b"*64,True,True,"USD",Decimal(500),tuple(FinalBrokerHolding(s,10,10) for s in self.held))
        self.assertEqual("SELL_CASH_REFRESHED_NO_ORDER_AUTHORITY",rt.refresh_sell_cash(USSellCashProof(old,"cash-old","cash",rev,1,source,balance)))
        self.old_attempt=attempt;self.old_applied=tuple(old_applied)
        # New raw witness of identical full cumulative, exact same old
        # order and native source-shaped economics, distinct fixture receipt
        # digest. Each is independently admitted through original lower
        # receive; no direct receipt inserts, no applied-evidence fabrication.
        baseobs=receipt(ident,client,broker,"SELL",2,2,"93")
        start=ns();self.debt=[]
        for i in range(self.depth):
            raw=replace(baseobs,evidence_digest=sha256(canon((old.trading_date,broker,2,"93","fixture-original-observation",i)).encode()).hexdigest())
            d=rt.receipts.receive(identity=ident,symbol=oldsym,attempt_id=attempt,observation=raw,authoritative_fill=True)
            self.debt.append(d)
        self.admission_ms=ms(start)
        self.assertEqual(self.depth,len(set(self.debt)));self.assertFalse(set(self.debt)&set(self.old_applied))
        self.assertEqual(1,self.count(applications));self.assertEqual(2,self.count(evidence))
        self.assertTrue(self.s.stop());self.old_owner=self.s.owner;self.old_done=True;self.now=current_now
        self.old_rows=self.receipt_rows()
        self.assertEqual(self.depth,sum(r["state"]=="PENDING" for r in self.old_rows.values()))
    def receipt_rows(self):
        r=self.g.receipts
        with self.engine.connect() as c:return {x["digest"]:dict(x) for x in c.execute(sa.select(r)).mappings()}
    def buy_lifecycle(self,claim):
        s=claim.item.event.symbol;self.bought=s;args=self.args(s,self.quotes[s]);p=self.policies[s]
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve_head(claim))
        nxt=self.runtime.claim_next(Lane.ENTRY,term=1);self.assertEqual("CLAIMED",nxt.status);self.next_symbol=nxt.claim.item.event.symbol
        self.assertNotEqual(s,self.next_symbol)
        _,_,admission=evaluate_us_frozen_entry_policy(scope=self.us,symbol=s,style="ENTRY_PULLBACK",now=self.now,final_qty=2,**p)
        with self.engine.connect() as db:
            c=self.g.custody
            rows=db.execute(sa.select(c.c.symbol,c.c.snapshot_id,c.c.revision,c.c.holding,c.c.orderable).where(c.c.market=="US",c.c.account==self.account)).all()
            rev=db.execute(sa.select(self.buy.cash.c.revision).where(self.buy.cash.c.market=="US")).scalar_one()
        risk=BuyRiskPreIOProof(admission,rev,self.holdings(),tuple(sorted(tuple(r) for r in rows)),2,
            _micros(args["limit_price"],"USD"),True,"fixture-final-risk",timedelta(seconds=15))
        checks=dict(verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True,risk_proof=risk)
        ident=args["identity"];attempt=args["attempt_id"];client=args["client_order_key"]
        token=self.runtime.arm_buy(identity=ident,symbol=s,attempt_id=attempt,writer_term=1,custody_snapshot_id="snap",
            cash_snapshot_id="cash",prep_policy=p,entry_style="ENTRY_PULLBACK",**checks);self.assertIsNotNone(token)
        t=FakeTransport("lost_ack");self.assertEqual("FAKE_ACK_LOST",self.runtime.dispatch_buy_fake(token,t,**checks))
        self.assertEqual("PERMIT_INVALID_OR_SPENT",self.runtime.dispatch_buy_fake(token,t,**checks));self.assertEqual([attempt],t.requests)
        self.assertEqual("BUY_ACK_BOUND_NO_DISPATCH",ack(self.runtime,ident,s,attempt,client,"92","BUY"))
        for q in (1,2):
            d=self.runtime.receipts.receive(identity=ident,symbol=s,attempt_id=attempt,
                observation=receipt(ident,client,"92","BUY",2,q,str(args["limit_price"])),authoritative_fill=True)
            self.assertEqual("APPLIED",self.runtime.receipts.drain(d));self.assertEqual("APPLIED",self.runtime.receipts.drain(d))
        cost=args["limit_price"]*2;self.cost=cost
        with self.engine.connect() as db:
            final_cash_rev=db.execute(sa.select(self.buy.cash.c.revision).where(self.buy.cash.c.market=="US")).scalar_one()
        cashproof=TerminalBuyCashProof("cash","postbuy",final_cash_rev,1,"92","NASD","USD",cost,Decimal(".25"),
            Decimal(500)-cost-Decimal(".25"),"buy-cash-proof",True,True)
        self.assertEqual("CASH_REFRESHED_FULL_BUY_NO_ORDER_AUTHORITY",self.runtime.refresh_buy_cash(identity=ident,symbol=s,attempt_id=attempt,client_key=client,proof=cashproof))
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",self.runtime.refresh_custody(symbol=s,expected_revision=2,
            previous_snapshot_id="snap",new_snapshot_id="postbuy-holding",broker_holding=2,broker_orderable=2,verified_fresh_custody=True))
        self.restart(self.holdings(True),self.expected)
        self.bridge=IsolatedNativeQuoteRuntimeBridge(self.s,self.runtime,capacity_per_symbol=4)
        self.assertEqual("APPLIED",self.runtime.receipts.drain(d))
        roster=dict(identity=ident,symbol=s,attempt_id=attempt,client_key=client,receipt_digest=d,
            custody_snapshot_id="postbuy-holding",capacity_per_symbol=4,term=1)
        self.assertEqual("US_PB1_ROSTER_ACTIVATED_NO_ORDER_AUTHORITY",self.runtime.activate_settled_pb1_holding(**roster))
        original_symbol,original_inputs=self.symbol,self.inputs
        self.symbol=s;self.inputs=self.inputs|dict(limit_price=args["limit_price"])
        try:self.prove_current_protection(holdings=self.holdings(True))
        finally:self.symbol=original_symbol;self.inputs=original_inputs
        return nxt.claim

    def buy_or_hold(self):
        c=self.claim_head(self.symbol)
        if not self.depth:
            self.buy_lifecycle(c);return "ACTUAL_BUY_FILLED"
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve_head(c))
        args=self.args(self.symbol,self.quotes[self.symbol]);p=self.policies[self.symbol]
        _,_,admission=evaluate_us_frozen_entry_policy(scope=self.us,symbol=self.symbol,style="ENTRY_PULLBACK",now=self.now,final_qty=2,**p)
        with self.engine.connect() as db:
            t=self.g.custody
            rows=db.execute(sa.select(t.c.symbol,t.c.snapshot_id,t.c.revision,t.c.holding,t.c.orderable).where(t.c.market=="US",t.c.account==self.account)).all()
            rev=db.execute(sa.select(self.buy.cash.c.revision).where(self.buy.cash.c.market=="US")).scalar_one()
        risk=BuyRiskPreIOProof(admission,rev,self.holdings(),tuple(sorted(tuple(r) for r in rows)),2,_micros(args["limit_price"],"USD"),True,"fixture-final-risk",timedelta(seconds=15))
        permit=self.runtime.arm_buy(identity=args["identity"],symbol=self.symbol,attempt_id=args["attempt_id"],writer_term=1,custody_snapshot_id="snap",
            cash_snapshot_id="cash",prep_policy=p,entry_style="ENTRY_PULLBACK",verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True,risk_proof=risk)
        self.assertIsNone(permit)
        with self.engine.connect() as db:
            self.assertIsNone(db.execute(sa.select(self.g.dispatch_journal.c.attempt_id).where(self.g.dispatch_journal.c.attempt_id==args["attempt_id"])).scalar_one_or_none())
            self.assertEqual(0,db.execute(sa.select(self.buy.reserved.c.filled_qty).where(self.buy.reserved.c.attempt_id==args["attempt_id"])).scalar_one())
        return "ACCOUNT_PENDING_RISK_DENY_NO_PERMIT"
    def current_sibling(self,bought):
        s=self.held[0];life="cycle-"+s
        start=ns();self.assertEqual(1,self.receive(self.native_packet(s,self.now,93)).queued)
        self.assertEqual("QUEUED",self.bridge.dispatch_one(s))
        claim=self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1).claim
        self.assertEqual(s,claim.item.event.symbol)
        _,inputs=hard_fixture(self.us,93,qty=10,orderable=10,symbol=s,cycle=life)
        inputs.pop("now");inputs["holdings"]=self.holdings(bought)
        ident=SemanticActionIdentity("practice",self.account,"US",self.us.epoch,"US_STANDARD",life,"SELL:HARD_STOP_FULL_EXIT",self.us.trading_date)
        snap=self.protection_snaps[s]
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",self.runtime.reserve_hard_stop(claim,**inputs,
            identity=ident,attempt_id="sell",client_order_key="sell",writer_term=1,custody_snapshot_id=snap,verified_fresh_custody=True).status)
        permit=self.runtime.arm_sell(identity=ident,symbol=s,attempt_id="sell",writer_term=1,custody_snapshot_id=snap,verified_fresh_quote=True)
        fake=FakeTransport("lost_ack");self.assertEqual("FAKE_ACK_LOST",self.runtime.dispatch_sell_fake(permit,fake,verified_fresh_quote=True))
        self.assertEqual("PERMIT_INVALID_OR_SPENT",self.runtime.dispatch_sell_fake(permit,fake,verified_fresh_quote=True));self.assertEqual(["sell"],fake.requests)
        latency=ms(start);self.assertEqual("ACK_BOUND_NO_DISPATCH",ack(self.runtime,ident,s,"sell","sell","0000000093","SELL"))
        ds=tuple(self.runtime.receipts.receive(identity=ident,symbol=s,attempt_id="sell",observation=receipt(ident,"sell","0000000093","SELL",10,q,"93"),authoritative_fill=True) for q in (4,10))
        return ds,latency
    def test_receipt_isolation(self):
        n=int(os.environ["ENTRY_LOAD"]);whole=ns();self.setup_source(n,"ready")
        self.assertNotEqual(self.old_owner.generation,self.s.owner.generation)
        self.assertEqual(self.old_rows,self.receipt_rows())
        buy_status=self.buy_or_hold();bought=not self.depth
        # Hold the independent audit's real cursor SELECT after returned
        # row(s), leaving only its original read transaction and local lane
        # guard active. Current protection and current receipt page continue.
        main=get_ident();entered=Event();release=Event();captured=[];queries=[];first=[None];phase=[""]
        def before(conn,cursor,stmt,params,ctx,many):ctx._isolation_begin=ns()
        def after(conn,cursor,stmt,params,ctx,many):
            sql=" ".join(stmt.lower().split())
            if "cc_v4_iso_fill_receipt.attempt_id" not in sql or not sql.startswith("select distinct"):return
            if get_ident()!=main:
                captured.append(cursor.rowcount);entered.set()
                if not release.wait(15):raise RuntimeError("audit fixture wait")
            else:
                queries.append(dict(phase=phase[0],ms=ms(ctx._isolation_begin),rowcount=cursor.rowcount))
                if first[0] is None:first[0]=(stmt,dict(params))
        sa.event.listen(self.engine,"before_cursor_execute",before);sa.event.listen(self.engine,"after_cursor_execute",after)
        try:
            with ThreadPoolExecutor(max_workers=1) as pool:
                future=pool.submit(self.runtime.receipt_recovery.audit.run_page)
                try:
                    self.assertTrue(entered.wait(3))
                    lifecycle=ns();ds,sibling=self.current_sibling(bought)
                    phase[0]="probe";probe=[]
                    for _ in range(5):
                        start=ns();p=discover_pending_receipts(self.g,self.us,current_only=True)
                        self.assertEqual([("sell","READY_FOR_REVALIDATION")],[(x.attempt_id,x.status) for x in p.attempts]);probe.append(ms(start))
                    phase[0]="drain";start=ns();page=self.runtime.receipt_recovery.current.run_page();page_ms=ms(start)
                    self.assertEqual([("sell","APPLIED",2)],[(a.attempt_id,a.status,len(a.results)) for a in page.attempts]);self.assertFalse(page.limit_reached)
                    self.assertFalse(future.done());lifecycle_ms=ms(lifecycle)
                finally:release.set()
                audit=future.result(timeout=5)
        finally:
            sa.event.remove(self.engine,"before_cursor_execute",before);sa.event.remove(self.engine,"after_cursor_execute",after)
        self.assertEqual(1,len(captured));self.assertEqual(6,len(queries));self.assertIsNotNone(first[0])
        if self.depth:self.assertIn((self.old_attempt,"REVIEW_RECEIPT_LIMIT"),[(a.attempt_id,a.status) for a in audit.attempts])
        else:self.assertFalse(audit.attempts)
        # EXPLAIN selection on the actual original current SQL after both
        # current rows are already APPLIED; this characterizes no-current-work
        # discovery cost with retained historical debt, not pre-drain cost.
        stmt,params=first[0]
        def explain():
            with self.engine.begin() as c:
                c.exec_driver_sql("SET TRANSACTION READ ONLY")
                raw=c.exec_driver_sql("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) "+stmt,params).scalar_one()
            d=raw if isinstance(raw,list) else json.loads(raw)
            nodes=[]
            def walk(x):
                nodes.append({k:x[k] for k in ("Node Type","Relation Name","Index Name","Actual Rows","Actual Loops","Rows Removed by Filter","Shared Hit Blocks","Shared Read Blocks","Filter") if k in x})
                for z in x.get("Plans",[]):walk(z)
            walk(d[0]["Plan"]);return dict(ms=d[0]["Execution Time"],nodes=nodes)
        before=explain()
        with self.engine.begin() as c:c.exec_driver_sql("ANALYZE cc_v4_iso_fill_receipt")
        after=explain()
        # Runtime and pool reopen retains exact historic debt and original
        # terminal economic state. No re-entry into current lane or duplicate.
        self.restart(self.holdings(bought),self.expected)
        self.assertFalse(self.runtime.receipt_recovery.current.run_page().attempts)
        for d in ds:self.assertEqual("APPLIED",self.runtime.receipts.drain(d))
        final=self.receipt_rows()
        self.assertEqual(self.old_rows,{d:final[d] for d in self.old_rows})
        self.assertEqual(2+int(bought),self.count(applications));self.assertEqual(4+2*int(bought),self.count(evidence))
        with self.engine.connect() as c:
            apps={r["client_order_key"]:(r["applied_qty"],r["applied_notional"]) for r in c.execute(sa.select(applications)).mappings()}
            self.assertEqual((2,Decimal(186)),apps["archive-prior"]);self.assertEqual((10,Decimal(930)),apps["sell"])
            if bought:self.assertEqual((2,self.cost),apps["buy-"+self.bought])
            self.assertTrue(c.execute(sa.select(self.buy.cash.c.uncertain).where(self.buy.cash.c.market=="US")).scalar_one())
        print("US_HIST_RECEIPT_ISOLATION "+json.dumps(dict(n=n,depth=self.depth,old_native_sell=1,old_applied=2,old_debt=self.depth,
            admission_ms=self.admission_ms,buy_status=buy_status,current_buy=int(bought),current_sell=1,current_applied=2+2*int(bought),
            old_preserved=True,audit_overlap=True,audit_status=[(a.attempt_id,a.status) for a in audit.attempts],selects=queries,
            probe_mean_ms=statistics.mean(probe),current_page_ms=page_ms,sibling_fake_ms=sibling,current_sell_lifecycle_ms=lifecycle_ms,
            whole_diagnostic_ms=ms(whole),empty_plan_before=before,empty_plan_after=after,order_authority=False)),flush=True)
