"""Approved d232 native US ENTRY known WAIT head-of-line baseline.
No advisory is forcibly completed or retired; real isolated prepared source,
native quote and policy, actual BUY and independent protective SELL controls.
"""
import os,json,time
from collections import Counter
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
import sqlalchemy as sa
from trader.compact_core_v4.decision_events import Lane,DecisionWorkset
from trader.compact_core_v4.decision_inputs import bind_completed_bar
from trader.compact_core_v4.native_bar_adapter import adapt_verified_bar
from trader.compact_core_v4.completed_bars import IncrementalBarWindow
from trader.compact_core_v4.native_ws_ingress import NativeSubscription
from trader.compact_core_v4.native_quote_runtime_bridge import IsolatedNativeQuoteRuntimeBridge
from trader.compact_core_v4.us_entry_advisory import evaluate_us_entry_advisory
from trader.compact_core_v4.us_entry_policy import evaluate_us_frozen_entry_policy
from trader.compact_core_v4.buy_risk_preio import BuyRiskPreIOProof
from trader.compact_core_v4.buy_cash_gate import _micros
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.compact_core_v4.buy_cash_refresh import TerminalBuyCashProof
from trader.compact_core_v4.holding_ownership import BrokerHolding,OwnershipWitness,verify_holdings
from trader.execution_state import SemanticActionIdentity
from trader.settlement.schema import applications,evidence
from tests.compact_core_v4.test_us_entry_advisory import build,PREP,THRESHOLDS
from tests.compact_core_v4.test_us_hard_stop_protection import fixture as hard_fixture
from test_native_quote_runtime_bridge import BridgeFixture
from test_us_prepared_lifecycle import PreparedLifecycle
from test_us_session_runtime import ack,receipt

class FreshEntryWait(BridgeFixture,PreparedLifecycle):
    def tearDown(self):
        self.wire_end();super().tearDown()
    def holdings(self,with_buy=False):
        rows=[(s,"cycle-"+s,10) for s in self.held]
        if with_buy:
            s=self.bought;rows.append((s,"new"+s,2))
        return verify_holdings(scope=self.us,broker_rows=tuple(BrokerHolding(self.us,s,q,q) for s,_,q in rows),
            ledger_rows=tuple(OwnershipWitness(self.us,s,"US_STANDARD",life,q) for s,life,q in rows),
            broker_snapshot_complete=True,ledger_scope_verified=True)
    def snapshot_rows(self):
        tables=(self.g.actions,self.g.attempts,self.g.reservations,self.g.dispatch_journal,self.g.ack_bindings,
            self.g.receipts,self.g.custody,self.buy.reserved,self.buy.cash,self.buy.slot_claims,self.buy.slot_budget,applications,evidence)
        with self.engine.connect() as db:
            return {t.name:[dict(x) for x in db.execute(sa.select(t).order_by(*t.primary_key.columns)).mappings()] for t in tables}
    def lane_rows(self):
        e=self.runtime._inbox.events;k=self.runtime._inbox.key(self.us,Lane.ENTRY)
        with self.engine.connect() as db:
            return [dict(x) for x in db.execute(sa.select(e).where(e.c.lane_key==k).order_by(e.c.id)).mappings()]
    def falling(self,symbol):
        item,_,now,raw=build(self.us,38,symbol=symbol)
        start=item.window.opening_bars[0].start;source="KIS_OVERSEAS_1M"
        w=IncrementalBarWindow(self.us,symbol,source,"g",session_open=start,recent_limit=15)
        for i,row in enumerate(raw):
            t=start+timedelta(minutes=i);end=t+timedelta(minutes=1)
            if i>=34:
                px=Decimal("100.5")-Decimal(i-34)/10
                row=row|dict(open=float(px),high=float(px+Decimal(".05")),low=float(px-Decimal(".1")),close=float(px),turnover=float(px*100))
            bar=adapt_verified_bar(row,scope=self.us,symbol=symbol,source=source,generation="g",local_sequence=i,
                observed_at=end,session_open=start,session_close=start+timedelta(minutes=390),verified_native_scope=True)
            self.assertEqual("ADDED",w.add(bar))
        work=DecisionWorkset(self.us,frozenset(),frozenset(),frozenset({symbol}),frozenset({symbol}))
        result,=bind_completed_bar(bar,w.snapshot(),work)
        return result
    def setup_source(self,n,mode):
        self.prepare(n)
        self.candidates=(self.symbol,)+tuple(sorted(self.runtime._workset.entry_candidates-{self.symbol}))
        self.assertEqual(8,len(self.candidates));self.peer=self.candidates[1]
        with self.engine.begin() as db:
            for s in self.candidates[1:]:
                db.execute(self.g.custody.insert().values(market="US",account=self.account,symbol=s,snapshot_id="snap",holding=0,orderable=0,uncertain=False))
                db.execute(self.g.binding.insert().values(market="US",account=self.account,epoch=self.us.epoch,owner="US_STANDARD",lifecycle="new"+s,symbol=s))
        self.wire_start(self.runtime,tuple(NativeSubscription(s,"NASDAQ") for s in sorted(set(self.held)|set(self.candidates))))
        self.proof_gate=self.gate;self.proof_owner=self.s.owner;self.proof_ingress=self.s.ingress
        self.prove_current_protection()
        self.items={s:build(self.us,38,symbol=s)[0] for s in self.candidates}
        if mode in ("known","peer-first"):self.items[self.symbol]=self.falling(self.symbol)
        self.quotes={}
        for s in self.candidates:
            px=self.items[s].bar.close
            if mode=="transient" and s==self.symbol:self.quotes[s]=self.quote_now(s,px,bid=px-Decimal(".3"),ask=px+Decimal(".3"))
            else:self.quotes[s]=self.quote_now(s,px)
        self.policies={};self.decisions={}
        for s in self.candidates:
            row=next(r for r in self.snapshot.selection.pool.rows if r.symbol==s)
            pp=self.policy|dict(candidate=self.policy["candidate"]|dict(symbol=s,atr_pct=row.value,atr_status=row.status,
                rank_final30=self.snapshot.selection.final_symbols.index(s)+1))
            self.policies[s]=pp
            reason,digest,_=evaluate_us_frozen_entry_policy(scope=self.us,symbol=s,style="ENTRY_PULLBACK",now=self.now,final_qty=2,**pp)
            self.assertEqual("US_NATIVE_POLICY_ADVISORY_ALLOWED",reason);self.assertTrue(digest)
            self.decisions[s]=self.geometry(s,self.quotes[s])
        expected="WAIT" if mode in ("known","peer-first","transient") else "READY"
        self.assertEqual(expected,self.decisions[self.symbol]["state"])
        if mode in ("known","peer-first"):self.assertEqual("reversal_not_confirmed",self.decisions[self.symbol]["reason"])
        if mode=="transient":self.assertEqual("spread_exceeds_limit",self.decisions[self.symbol]["reason"])
        self.assertTrue(all(self.decisions[s]["state"]=="READY" for s in self.candidates[1:]))
        order=(self.peer,self.symbol)+self.candidates[2:] if mode=="peer-first" else self.candidates
        self.assertEqual(("QUEUED",)*8,self.runtime.offer_bars(tuple((self.items[s].bar,self.items[s].window) for s in order)))
        return order
    def quote_now(self,s,px,*,bid=None,ask=None):
        q=self.receive(self.native_packet(s,self.now,px,bid=px-Decimal(".01") if bid is None else bid,ask=px+Decimal(".01") if ask is None else ask))
        self.assertEqual(1,q.unrouted)
        return self.gate.read(self.us,s,now=self.now,max_source_age=timedelta(seconds=15),
            max_observed_age=timedelta(seconds=15),require_two_sided=True)
    def geometry(self,s,q):
        self.assertIsNotNone(q)
        return evaluate_us_entry_advisory(self.items[s],quote=q,now=self.now,style="ENTRY_PULLBACK",prep=PREP,
            thresholds=THRESHOLDS,verified_quote_owner=True,max_quote_age=timedelta(seconds=15))
    def args(self,s,q):
        return self.inputs|dict(identity=SemanticActionIdentity("practice",self.account,"US",self.us.epoch,"US_STANDARD","new"+s,"ENTRY",self.us.trading_date),
            attempt_id="buy-"+s,client_order_key="buy-"+s,limit_price=q.ask,quote=q)
    def claim_head(self,s):
        o=self.runtime.claim_next(Lane.ENTRY,term=1);self.assertEqual(("CLAIMED",s),(o.status,o.claim.item.event.symbol));return o.claim
    def reserve_head(self,claim,policy=None,**changes):
        s=claim.item.event.symbol;args=self.args(s,self.quotes[s])|changes
        return self.runtime.reserve_verified_entry(claim,policy=self.policies[s] if policy is None else policy,**args).status
    def assert_blocked(self,claim,before):
        a=self.lane_rows();self.assertEqual({"CLAIMED":1,"PENDING":7},dict(Counter(x["state"] for x in a)))
        row=next(x for x in a if x["identity"]==claim.identity)
        self.assertEqual(("CLAIMED",claim.token,claim.term,None),(row["state"],row["token"],row["term"],row["no_order_reason"]))
        for _ in range(3):self.assertEqual("EMPTY_OR_BUSY",self.runtime.claim_next(Lane.ENTRY,term=1).status)
        self.assertEqual(a,self.lane_rows());self.assertEqual(before,self.econ_snapshot())
    def econ_snapshot(self):return self.snapshot_rows()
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
        cashproof=TerminalBuyCashProof("cash","postbuy",2,1,"92","NASD","USD",cost,Decimal(".25"),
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
    def sibling(self,bought):
        s=self.held[0];life="cycle-"+s
        start=time.perf_counter_ns()
        self.assertEqual(1,self.receive(self.native_packet(s,self.now,93)).queued);self.assertEqual("QUEUED",self.bridge.dispatch_one(s))
        o=self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1);self.assertEqual(("CLAIMED",s),(o.status,o.claim.item.event.symbol))
        _,inputs=hard_fixture(self.us,93,qty=10,orderable=10,symbol=s,cycle=life)
        inputs.pop("now");inputs["holdings"]=self.holdings(bought)
        ident=SemanticActionIdentity("practice",self.account,"US",self.us.epoch,"US_STANDARD",life,"SELL:HARD_STOP_FULL_EXIT",self.us.trading_date)
        snap=self.protection_snaps[s]
        args=dict(identity=ident,attempt_id="sell",client_order_key="sell",writer_term=1,custody_snapshot_id=snap,verified_fresh_custody=True)
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",self.runtime.reserve_hard_stop(o.claim,**inputs,**args).status)
        token=self.runtime.arm_sell(identity=ident,symbol=s,attempt_id="sell",writer_term=1,custody_snapshot_id=snap,verified_fresh_quote=True)
        t=FakeTransport("lost_ack");self.assertEqual("FAKE_ACK_LOST",self.runtime.dispatch_sell_fake(token,t,verified_fresh_quote=True))
        self.assertEqual("PERMIT_INVALID_OR_SPENT",self.runtime.dispatch_sell_fake(token,t,verified_fresh_quote=True))
        self.sibling_ms=(time.perf_counter_ns()-start)/1e6
        self.assertEqual("ACK_BOUND_NO_DISPATCH",ack(self.runtime,ident,s,"sell","sell","93","SELL"))
        for q in (4,10):
            d=self.runtime.receipts.receive(identity=ident,symbol=s,attempt_id="sell",observation=receipt(ident,"sell","93","SELL",10,q,"93.00"),authoritative_fill=True)
            self.assertEqual("APPLIED",self.runtime.receipts.drain(d));self.assertEqual("APPLIED",self.runtime.receipts.drain(d))
        self.assertEqual(["sell"],t.requests)
    def test_baseline(self):
        n=int(os.environ["ENTRY_LOAD"]);mode=os.environ["ENTRY_MODE"];start=time.perf_counter_ns()
        self.assertIn(mode,("known","peer-first","transient","unknown","risk"))
        order=self.setup_source(n,mode);before=self.econ_snapshot();head=self.claim_head(order[0])
        self.next_symbol=None;buy=False;initial=None;later=None
        if mode=="known":
            initial=self.reserve_head(head);self.assertEqual("US_NATIVE_ENTRY_NOT_READY",initial)
            self.assert_blocked(head,before)
            self.now+=timedelta(seconds=1)
            self.quotes[self.symbol]=self.quote_now(self.symbol,self.items[self.symbol].bar.close)
            self.assertEqual("reversal_not_confirmed",self.geometry(self.symbol,self.quotes[self.symbol])["reason"])
            later=self.reserve_head(head);self.assertEqual(initial,later)
            self.restart(self.holdings(),self.expected)
            self.bridge=IsolatedNativeQuoteRuntimeBridge(self.s,self.runtime,capacity_per_symbol=4)
            self.assert_blocked(head,before)
            self.assertTrue(self.gate.is_current(self.s.owner))
        elif mode=="peer-first":
            initial="PEER_READY";tail=self.buy_lifecycle(head);buy=True
            self.assertEqual(self.symbol,tail.item.event.symbol)
            # Peer BUY full lifecycle changed current cash/coverage. Do not
            # re-evaluate the old AMGN policy under a stale roster or retire it.
        elif mode=="transient":
            initial=self.reserve_head(head);self.assertEqual("US_NATIVE_ENTRY_NOT_READY",initial);self.assert_blocked(head,before)
            self.now+=timedelta(seconds=1);self.quotes[self.symbol]=self.quote_now(self.symbol,self.items[self.symbol].bar.close)
            self.assertEqual("READY",self.geometry(self.symbol,self.quotes[self.symbol])["state"])
            self.buy_lifecycle(head);buy=True;later="READY_SAME_RETAINED_MINUTE"
        elif mode=="unknown":
            initial=self.reserve_head(head,verified_quote_owner=False)
            self.assertEqual("US_NATIVE_ENTRY_EVIDENCE_UNPROVEN",initial);self.assert_blocked(head,before)
        else:
            p=self.policies[self.symbol];p=p|dict(overlay=p["overlay"]|dict(market_regime="RISK_OFF"))
            expected,proof,_=evaluate_us_frozen_entry_policy(scope=self.us,symbol=self.symbol,style="ENTRY_PULLBACK",now=self.now,final_qty=2,**p)
            self.assertIsNone(proof);initial=self.reserve_head(head,policy=p);self.assertEqual(expected,initial);self.assert_blocked(head,before)
        self.sibling(buy)
        self.assertEqual(1+int(buy),self.count(applications));self.assertEqual(2+2*int(buy),self.count(evidence))
        with self.engine.connect() as db:
            a={x["client_order_key"]:(x["applied_qty"],x["applied_notional"]) for x in db.execute(sa.select(applications)).mappings()}
            self.assertEqual((10,Decimal(930)),a["sell"])
            if buy:self.assertEqual((2,self.cost),a["buy-"+self.bought])
        print("US_FRESH_ENTRY_HEAD_BASELINE "+json.dumps(dict(n=n,mode=mode,head=order[0],initial=initial,later=later,
            head_reason=self.decisions[self.symbol]["reason"],candidate_ready=sum(d["state"]=="READY" for d in self.decisions.values()),
            states=dict(Counter(x["state"] for x in self.lane_rows())),next_claim=self.next_symbol,buy_fake=int(buy),sell_fake=1,
            sibling_ms=self.sibling_ms,whole_ms=(time.perf_counter_ns()-start)/1e6,explicit_retirement=False,order_authority=False)),flush=True)
