"""Approved d232 actual isolated SELL cash comparison/next BUY baseline only."""
import os,time,json,re
from dataclasses import replace
from decimal import Decimal
from datetime import timedelta
from collections import Counter
from unittest.mock import patch
import sqlalchemy as sa
from trader.compact_core_v4 import us_sell_cash_refresh as cashmod
from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.native_quote_runtime_bridge import IsolatedNativeQuoteRuntimeBridge
from trader.compact_core_v4.buy_risk_preio import BuyRiskPreIOProof
from trader.compact_core_v4.buy_cash_gate import _micros
from trader.compact_core_v4.buy_cash_refresh import TerminalBuyCashProof
from trader.compact_core_v4.us_entry_policy import evaluate_us_frozen_entry_policy
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.compact_core_v4.us_sell_cash_refresh import USSellCashProof
from trader.compact_core_v4.close_review import FinalBrokerSnapshot,FinalBrokerHolding
from trader.compact_core_v4.close_order_review import FinalOrderSnapshot,FinalOrder
from trader.execution_state import SemanticActionIdentity
from trader.settlement.schema import applications,evidence
from tests.compact_core_v4.test_us_hard_stop_protection import fixture as hard_fixture
from test_us_session_runtime import ack,receipt
from test_us_fresh_entry_head_wait_0102 import FreshEntryWait
class SellCashBaseline(FreshEntryWait):
    def sell_held(self,s,ordinal,*,bought=False):
        life="cycle-"+s;attempt="sell-"+s;number=str(100+ordinal)
        start=time.perf_counter_ns()
        self.assertEqual(1,self.receive(self.native_packet(s,self.now,93)).queued)
        self.assertEqual("QUEUED",self.bridge.dispatch_one(s))
        o=self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1)
        self.assertEqual(("CLAIMED",s),(o.status,o.claim.item.event.symbol))
        _,inputs=hard_fixture(self.us,93,qty=10,orderable=10,symbol=s,cycle=life)
        inputs.pop("now");inputs["holdings"]=self.holdings(bought)
        ident=SemanticActionIdentity("practice",self.account,"US",self.us.epoch,"US_STANDARD",life,
            "SELL:HARD_STOP_FULL_EXIT",self.us.trading_date)
        snap=self.protection_snaps[s]
        args=dict(identity=ident,attempt_id=attempt,client_order_key=attempt,writer_term=1,
            custody_snapshot_id=snap,verified_fresh_custody=True)
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",self.runtime.reserve_hard_stop(o.claim,**inputs,**args).status)
        token=self.runtime.arm_sell(identity=ident,symbol=s,attempt_id=attempt,writer_term=1,
            custody_snapshot_id=snap,verified_fresh_quote=True);self.assertIsNotNone(token)
        t=FakeTransport("lost_ack");self.assertEqual("FAKE_ACK_LOST",self.runtime.dispatch_sell_fake(token,t,verified_fresh_quote=True))
        self.assertEqual("PERMIT_INVALID_OR_SPENT",self.runtime.dispatch_sell_fake(token,t,verified_fresh_quote=True))
        latency=(time.perf_counter_ns()-start)/1e6
        self.assertEqual("ACK_BOUND_NO_DISPATCH",ack(self.runtime,ident,s,attempt,attempt,number,"SELL"))
        for q in (4,10):
            d=self.runtime.receipts.receive(identity=ident,symbol=s,attempt_id=attempt,
                observation=receipt(ident,attempt,number,"SELL",10,q,"93.00"),authoritative_fill=True)
            self.assertEqual("APPLIED",self.runtime.receipts.drain(d));self.assertEqual("APPLIED",self.runtime.receipts.drain(d))
        self.assertEqual([attempt],t.requests)
        return latency,FinalOrder(s,"NASD",number,"SELL",10,10,0,0,Decimal(930)),snap
    def close_holding(self,s,snap):
        with self.engine.connect() as db:
            c=self.g.custody;row=db.execute(sa.select(c).where(c.c.symbol==s)).mappings().one()
        self.assertEqual((0,0),(row["holding"],row["orderable"]))
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",self.runtime.refresh_custody(symbol=s,
            expected_revision=row["revision"],previous_snapshot_id=snap,new_snapshot_id="closed-"+s,
            broker_holding=0,broker_orderable=0,verified_fresh_custody=True))
        self.held=tuple(x for x in self.held if x!=s)
        self.restart(self.holdings(),self.expected);self.bridge=IsolatedNativeQuoteRuntimeBridge(self.s,self.runtime,capacity_per_symbol=4)
        self.prove_current_protection()
    def cash_row(self):
        with self.engine.connect() as d:return dict(d.execute(sa.select(self.buy.cash).where(self.buy.cash.c.market=="US",self.buy.cash.c.account==self.account)).mappings().one())
    def profile_refresh(self,p):
        steps=[];compare=[];start=time.perf_counter_ns();locked=[];commit=[];orig=cashmod.compare_orders
        def before(conn,cursor,sql,params,ctx,many):
            ctx._cash_trace_started=time.perf_counter_ns()
        def after(conn,cursor,sql,params,ctx,many):
            t=time.perf_counter_ns();s=sql.lower();op=s.lstrip().split()[0]
            if self.g.writer.name in s and "for update" in s:locked.append(t)
            kind=("reservation_projection" if "union all" in s and "numeric_peer_conflict" in s else
                  "ledger_projection" if "union all" in s and "evidence_review_reason" in s else
                  "writer" if self.g.writer.name in s and "for update" in s else
                  "other")
            steps.append(dict(kind=kind,op=op,rowcount=cursor.rowcount,ms=(t-ctx._cash_trace_started)/1e6))
        def at_commit(conn):commit.append(time.perf_counter_ns())
        def traced(*a,**k):
            t=time.perf_counter_ns();result=orig(*a,**k);compare.append((time.perf_counter_ns()-t)/1e6);return result
        sa.event.listen(self.engine,"before_cursor_execute",before);sa.event.listen(self.engine,"after_cursor_execute",after)
        sa.event.listen(self.engine,"commit",at_commit)
        try:
            with patch.object(cashmod,"compare_orders",side_effect=traced):
                result=self.runtime.refresh_sell_cash(p)
        finally:
            sa.event.remove(self.engine,"before_cursor_execute",before);sa.event.remove(self.engine,"after_cursor_execute",after)
            sa.event.remove(self.engine,"commit",at_commit)
        end=time.perf_counter_ns()
        self.assertEqual("SELL_CASH_REFRESHED_NO_ORDER_AUTHORITY",result);self.assertEqual(1,len(compare))
        self.assertEqual(1,len(locked));self.assertEqual(1,len(commit))
        projection=[s for s in steps if s["kind"] in ("reservation_projection","ledger_projection")]
        self.assertEqual(2,len(projection));self.assertEqual([len(p.original_orders.orders)]*2,[x["rowcount"] for x in projection])
        return dict(refresh_ms=(end-start)/1e6,writer_to_commit_event_ms=(commit[0]-locked[0])/1e6,
            writer_to_return_ms=(end-locked[0])/1e6,compare_ms=compare[0],sql=len(steps),projections=projection,
            dml=sum(x["op"] in ("insert","update","delete") for x in steps))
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
            cash_snapshot_id=self.inputs["cash_snapshot_id"],prep_policy=p,entry_style="ENTRY_PULLBACK",**checks);self.assertIsNotNone(token)
        t=FakeTransport("lost_ack");self.assertEqual("FAKE_ACK_LOST",self.runtime.dispatch_buy_fake(token,t,**checks))
        self.assertEqual("PERMIT_INVALID_OR_SPENT",self.runtime.dispatch_buy_fake(token,t,**checks));self.assertEqual([attempt],t.requests)
        self.assertEqual("BUY_ACK_BOUND_NO_DISPATCH",ack(self.runtime,ident,s,attempt,client,"92","BUY"))
        for q in (1,2):
            d=self.runtime.receipts.receive(identity=ident,symbol=s,attempt_id=attempt,
                observation=receipt(ident,client,"92","BUY",2,q,str(args["limit_price"])),authoritative_fill=True)
            self.assertEqual("APPLIED",self.runtime.receipts.drain(d));self.assertEqual("APPLIED",self.runtime.receipts.drain(d))
        cost=args["limit_price"]*2;self.cost=cost
        with self.engine.connect() as db:
            row=db.execute(sa.select(self.buy.cash).where(self.buy.cash.c.market=="US",self.buy.cash.c.account==self.account)).mappings().one()
        cashproof=TerminalBuyCashProof(row["snapshot_id"],"postbuy",row["revision"],1,"92","NASD","USD",cost,Decimal(".25"),
            self.fresh_spendable-cost-Decimal(".25"),"buy-cash-proof",True,True)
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

    def test_full_cash(self):
        n=int(os.environ["ENTRY_LOAD"]);mode=os.environ["CASH_DEPTH"];whole=time.perf_counter_ns()
        self.setup_source(n,"ready")
        initial=tuple(self.held);depth=1 if mode=="one" else n-2
        rows=[];latencies=[]
        for i,s in enumerate(initial[:depth]):
            dt,o,snap=self.sell_held(s,i);latencies.append(dt);rows.append(o)
            self.close_holding(s,snap)
        self.assertEqual(n-depth,len(self.held));self.assertEqual(depth,self.count(applications));self.assertEqual(depth*2,self.count(evidence))
        old=self.cash_row();self.assertTrue(old["uncertain"])
        # Explicit synthetic original broker sample (fee assumption .25 per
        # fixture order), not inferred production cash or authenticated KIS.
        self.fresh_spendable=Decimal(500)+Decimal("929.75")*depth
        broker=FinalBrokerSnapshot(self.us,self.now,"c"*64,True,True,"USD",self.fresh_spendable,
            tuple(FinalBrokerHolding(s,10,10) for s in self.held))
        orders=FinalOrderSnapshot(self.us,self.now,"d"*64,True,tuple(rows))
        proof=USSellCashProof(self.us,old["snapshot_id"],"postsell",old["revision"],1,orders,broker)
        claim=self.claim_head(self.symbol)
        # The retained original policy is updated with the independently
        # refreshed actual current fixture roster; no policy/threshold change.
        for s in self.candidates:
            self.policies[s]=self.policies[s]|dict(holdings=self.holdings())
            self.quotes[s]=self.quote_now(s,self.items[s].bar.close)
        self.assertEqual("CASH_UNPROVEN",self.reserve_head(claim))
        if mode=="fault":
            before=self.econ_snapshot();journal=self.buy.sell_cash_refreshes
            bad=replace(proof,original_orders=replace(orders,orders=(replace(rows[0],notional=Decimal(929)),*rows[1:])))
            self.assertEqual("SELL_CASH_ORIGINAL_ORDER_MISMATCH",self.runtime.refresh_sell_cash(bad))
            self.assertEqual(before,self.econ_snapshot());self.assertEqual(0,self.count(journal))
            bad=replace(proof,broker_snapshot=replace(broker,holdings=()))
            self.assertEqual("SELL_CASH_CUSTODY_MISMATCH",self.runtime.refresh_sell_cash(bad))
            self.assertEqual(before,self.econ_snapshot());self.assertEqual(0,self.count(journal))
        timing=self.profile_refresh(proof)
        self.assertEqual("SELL_CASH_ALREADY_APPLIED",self.runtime.refresh_sell_cash(proof))
        current=self.cash_row();self.assertEqual(("postsell",old["revision"]+1,False),
            (current["snapshot_id"],current["revision"],current["uncertain"]))
        self.assertEqual(_micros(self.fresh_spendable,"USD"),current["spendable_micros"])
        self.assertEqual(1,self.count(self.buy.sell_cash_refreshes));self.inputs=self.inputs|dict(cash_snapshot_id="postsell")
        # Actual prepared BUY uses original #832 coverage, cash and risk proof;
        # native partial/full, durable new custody and roster, then sibling SELL.
        self.buy_lifecycle(claim)
        self.assertEqual(depth+1,self.count(applications));self.assertEqual(depth*2+2,self.count(evidence))
        sibling=self.held[0];sibling_latency,final,_=self.sell_held(sibling,depth,bought=True)
        self.assertEqual(depth+2,self.count(applications));self.assertEqual(depth*2+4,self.count(evidence))
        with self.engine.connect() as db:
            apps={r["client_order_key"]:(r["applied_qty"],r["applied_notional"]) for r in db.execute(sa.select(applications)).mappings()}
        for r in (*rows,final):self.assertEqual((10,Decimal(930)),apps["sell-"+r.symbol])
        self.assertEqual((2,self.cost),apps["buy-"+self.bought]);self.assertTrue(self.cash_row()["uncertain"])
        print("US_SELL_CASH_COMPARISON "+json.dumps(dict(n=n,depth=depth,mode=mode,
            native_sell=depth+1,native_buy=1,active_candidates=8,source_proof="synthetic original-shaped",
            sibling_ms=sibling_latency,prior_sell_ms=latencies,whole_ms=(time.perf_counter_ns()-whole)/1e6,
            application_count=depth+2,evidence_count=depth*2+4,order_authority=False,**timing)),flush=True)
