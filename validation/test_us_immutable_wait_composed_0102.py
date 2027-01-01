"""Detached held #834 immutable WAIT composition, validation-only.
Actual original evaluator captured, no runtime production integration.
"""
import os,json,time,copy
from collections import Counter
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
from unittest.mock import patch
import sqlalchemy as sa
from trader.compact_core_v4 import buy_decision_handoff as actual
from trader.compact_core_v4.us_entry_policy import evaluate_us_frozen_entry_policy
from trader.compact_core_v4.us_entry_immutable_wait import wait_table,_qualify_actual_wait,_retire_qualified_wait,WAIT_RETIRED,WAIT_UNPROVEN,WAIT_REASON
from trader.compact_core_v4.us_entry_expiry import EXPIRED,REASON as EXPIRED_REASON
from trader.compact_core_v4.native_ws_ingress import NativeSubscription
from trader.compact_core_v4.native_quote_runtime_bridge import IsolatedNativeQuoteRuntimeBridge
from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.decision_payload import encode
from trader.execution_state import SemanticActionIdentity
from trader.settlement.schema import applications,evidence
from tests.compact_core_v4.test_us_entry_advisory import build,PREP,THRESHOLDS
from test_us_fresh_entry_head_wait_0102 import FreshEntryWait

class ComposedWait(FreshEntryWait):
    def attach_wait_table(self):
        self._wait_table=wait_table(self.runtime._inbox.metadata)
        self._wait_table.create(self.engine,checkfirst=True)
        return self._wait_table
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
        if mode=="all-known":self.items={s:self.falling(s) for s in self.candidates}
        elif mode in ("known","peer-first"):self.items[self.symbol]=self.falling(self.symbol)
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
        expected="WAIT" if mode in ("known","peer-first","transient","all-known") else "READY"
        self.assertEqual(expected,self.decisions[self.symbol]["state"])
        if mode in ("known","peer-first","all-known"):self.assertEqual("reversal_not_confirmed",self.decisions[self.symbol]["reason"])
        if mode=="transient":self.assertEqual("spread_exceeds_limit",self.decisions[self.symbol]["reason"])
        self.assertTrue(all(self.decisions[s]["state"]==("WAIT" if mode=="all-known" else "READY") for s in self.candidates[1:]))
        order=(self.peer,self.symbol)+self.candidates[2:] if mode=="peer-first" else self.candidates
        self.assertEqual(("QUEUED",)*8,self.runtime.offer_bars(tuple((self.items[s].bar,self.items[s].window) for s in order)))
        return order
    def setup_all(self,n,mode):return self.setup_source(n,mode)
    def wait_rows(self):
        with self.engine.connect() as db:return [dict(x) for x in db.execute(sa.select(self._wait_table).order_by(self._wait_table.c.identity)).mappings()]
    def observe(self,claim,policy=None,**changes):
        if not hasattr(self,"_wait_table") or self._wait_table.metadata is not self.runtime._inbox.metadata:self.attach_wait_table()
        s=claim.item.event.symbol;args=self.args(s,self.quotes[s])|changes
        policy=self.policies[s] if policy is None else policy
        pfn=actual.evaluate_us_frozen_entry_policy;tfn=actual.evaluate_us_entry_advisory;seenp=[];seent=[]
        def pcall(**kw):
            out=pfn(**kw);seenp.append(({k:copy.deepcopy(v) if type(v) in (dict,list) else v for k,v in kw},out));return out
        def tcall(item,**kw):
            out=tfn(item,**kw);self.assertEqual(claim.item,item);seent.append(({k:copy.deepcopy(v) if type(v) in (dict,list) else v for k,v in kw},copy.deepcopy(out)));return out
        with patch.object(actual,"evaluate_us_frozen_entry_policy",side_effect=pcall),patch.object(actual,"evaluate_us_entry_advisory",side_effect=tcall):
            result=self.runtime.reserve_verified_entry(claim,policy=policy,**args)
        if result.status!="US_NATIVE_ENTRY_NOT_READY" or len(seent)!=1 or seent[0][1].get("reason")!="reversal_not_confirmed":
            return result.status,None
        self.assertEqual(1,len(seenp))
        proof=_qualify_actual_wait(self.runtime,claim,result,seenp[0][0],seenp[0][1],seent[0][0],seent[0][1],args,self._wait_table)
        return result.status,proof
    def reserve_head(self,claim,policy=None,**changes):
        status,proof=self.observe(claim,policy,**changes)
        if getattr(self,"enabled",False) and proof is not None:return _retire_qualified_wait(proof) or status
        return status
    def expected_retired(self,claim):
        row=next(r for r in self.lane_rows() if r["identity"]==claim.identity)
        self.assertEqual(("NO_ORDER",WAIT_REASON,None,None),(row["state"],row["no_order_reason"],row["term"],row["token"]))
        w=next(x for x in self.wait_rows() if x["identity"]==claim.identity)
        self.assertEqual((row["digest"],row["lane_key"],row["symbol"]),(w["event_digest"],w["lane_key"],w["symbol"]))
        self.assertEqual(64,len(w["policy_digest"]));self.assertEqual(64,len(w["decision_digest"]));self.assertEqual(64,len(w["proof_digest"]))
    def test_composed(self):
        self.enabled=os.environ["WAIT_ARM"]=="candidate"
        mode=os.environ["ENTRY_MODE"];n=int(os.environ["ENTRY_LOAD"])
        if mode not in ("known","all-known") or not self.enabled:
            super().test_baseline()
            self.assertEqual([],self.wait_rows())
            print("US_IMMUTABLE_WAIT_ARM "+json.dumps(dict(arm=os.environ["WAIT_ARM"],mode=mode,n=n,retirements=0)),flush=True)
            return
        start=time.perf_counter_ns();order=self.setup_source(n,mode);self.attach_wait_table();before=self.econ_snapshot()
        if mode=="known":
            claim=self.claim_head(self.symbol)
            self.assertEqual(WAIT_RETIRED,self.reserve_head(claim));self.expected_retired(claim)
            self.assertEqual(before,self.econ_snapshot());self.assertEqual(1,len(self.wait_rows()))
            self.assertEqual({"NO_ORDER":1,"PENDING":7},dict(Counter(x["state"] for x in self.lane_rows())))
            # Actual first peer no longer blocked; original BUY/slot/coverage
            # lifecycle and next peer claim remain the only authority.
            nxt=self.claim_head(self.peer);self.buy_lifecycle(nxt);self.assertNotEqual(self.symbol,self.next_symbol)
            self.attach_wait_table();self.expected_retired(claim)
            self.assertEqual(1,len(self.wait_rows()));self.sibling(True)
            self.assertEqual(2,self.count(applications));self.assertEqual(4,self.count(evidence))
            buy=1;retired=1
        else:
            for s in order:
                claim=self.claim_head(s);self.assertEqual(WAIT_RETIRED,self.reserve_head(claim));self.expected_retired(claim)
            self.assertEqual(before,self.econ_snapshot());self.assertEqual(8,len(self.wait_rows()))
            self.assertEqual({"NO_ORDER":8},dict(Counter(x["state"] for x in self.lane_rows())))
            self.assertEqual("EMPTY_OR_BUSY",self.runtime.claim_next(Lane.ENTRY,term=1).status)
            self.sibling(False);self.assertEqual(1,self.count(applications));self.assertEqual(2,self.count(evidence));buy=0;retired=8
        with self.engine.connect() as db:
            apps={r["client_order_key"]:(r["applied_qty"],r["applied_notional"]) for r in db.execute(sa.select(applications)).mappings()}
        self.assertEqual((10,Decimal(930)),apps["sell"])
        if buy:self.assertEqual((2,self.cost),apps["buy-"+self.peer])
        print("US_IMMUTABLE_WAIT_ARM "+json.dumps(dict(n=n,arm="candidate",mode=mode,retirements=retired,
            buy_fake=buy,sell_fake=1,next_claim=getattr(self,"next_symbol",None),sibling_ms=self.sibling_ms,
            whole_ms=(time.perf_counter_ns()-start)/1e6,order_authority=False)),flush=True)
    def test_fault(self):
        self.enabled=True;n=int(os.environ["ENTRY_LOAD"]);mode=os.environ["WAIT_FAULT"]
        self.setup_source(n,"known");self.attach_wait_table();head=self.claim_head(self.symbol)
        before=self.econ_snapshot();prior=self.lane_rows();status,proof=self.observe(head)
        self.assertEqual("US_NATIVE_ENTRY_NOT_READY",status);self.assertIsNotNone(proof)
        if mode=="expiry":
            self.now+=timedelta(seconds=121)
            self.assertEqual(EXPIRED,self.runtime.claim_next(Lane.ENTRY,term=1).status);self.assertEqual([],self.wait_rows())
            row=next(r for r in self.lane_rows() if r["identity"]==head.identity);self.assertEqual(("NO_ORDER",EXPIRED_REASON),(row["state"],row["no_order_reason"]))
            self.assertEqual(before,self.econ_snapshot());self.prove_current_protection();self.sibling(False)
            print("US_IMMUTABLE_WAIT_FAULT "+json.dumps(dict(mode=mode,expiry_preserved=True,retirements=0,fake=0,sibling=1)),flush=True);return
        if mode in ("replace-writer","replace-after-cas"):
            seen=[];e=self.runtime._inbox.events
            def after(conn,cursor,stmt,params,ctx,many):
                s=stmt.lower().lstrip()
                hit=(self.g.writer.name in s and "for update" in s) if mode=="replace-writer" else (s.startswith("update") and e.name in s)
                if hit and not seen:
                    self.now+=timedelta(seconds=1)
                    q=self.quote_now(self.symbol,self.items[self.symbol].bar.close)
                    self.assertNotEqual(q,proof.quote);seen.append(q.event.sequence)
            sa.event.listen(self.engine,"after_cursor_execute",after)
            try:self.assertEqual(WAIT_UNPROVEN,_retire_qualified_wait(proof))
            finally:sa.event.remove(self.engine,"after_cursor_execute",after)
            self.assertEqual(1,len(seen))
        elif mode in ("correction","correction-visible"):
            item=head.item;b=item.bar;new=replace(b,close=b.close+Decimal(".01"))
            w=replace(item.window,recent_bars=item.window.recent_bars[:-1]+(new,))
            changed=replace(item,bar=new,window=w)
            self.assertEqual(("IDENTITY_CONFLICT",),self.runtime.offer_bars(((new,w),)))
            self.assertEqual(prior,self.lane_rows())
            if mode=="correction-visible":
                observed=_retire_qualified_wait(proof)
                self.assertIn(observed,(WAIT_RETIRED,WAIT_UNPROVEN))
                if observed==WAIT_RETIRED:self.expected_retired(head)
                else:self.assertEqual(prior,self.lane_rows());self.assertEqual([],self.wait_rows())
                self.assertEqual(before,self.econ_snapshot())
                print("US_IMMUTABLE_WAIT_FAULT "+json.dumps(dict(mode=mode,actual=observed,old_durable_row_unchanged_before=True,
                    correction_unobserved=(observed==WAIT_RETIRED),retirements=int(observed==WAIT_RETIRED),fake=0,sibling=0,
                    order_authority=False)),flush=True);return
            # Separate controlled durable corruption tests CAS, not whether
            # the original producer conflict itself becomes visible.
            e=self.runtime._inbox.events;row=next(x for x in prior if x["identity"]==head.identity)
            p,d=encode(changed)
            with self.engine.begin() as db:db.execute(e.update().where(e.c.identity==head.identity).values(payload=p,digest=d))
            bad=self.lane_rows();self.assertEqual(WAIT_UNPROVEN,_retire_qualified_wait(proof))
            self.assertEqual(bad,self.lane_rows())
            with self.engine.begin() as db:db.execute(e.update().where(e.c.identity==head.identity).values(payload=row["payload"],digest=row["digest"]))
        elif mode in ("target-sell-orphan","unrelated-sell-orphan"):
            s=self.symbol if mode=="target-sell-orphan" else self.peer
            ident=SemanticActionIdentity("practice",self.account,"US",self.us.epoch,"US_STANDARD","new"+s,
                "SELL:HARD_STOP_FULL_EXIT",self.us.trading_date)
            with self.engine.begin() as db:
                self.g._locked(db,self.g.writer,dict(market="US",account=self.account),"term")
                orphan=self.g.claims.acquire(ident,attempt_id="orphan-sell-"+s,client_order_key="orphan-sell-"+s,
                    requested_qty=1,fresh_validation=True,_conn=db)
                self.assertTrue(orphan.acquired)
            debt=self.econ_snapshot()
            self.assertEqual(before.keys(),debt.keys())
            for name in before:
                if name not in (self.g.actions.name,self.g.attempts.name):self.assertEqual(before[name],debt[name])
            self.assertEqual(len(before[self.g.actions.name])+1,len(debt[self.g.actions.name]))
            self.assertEqual(len(before[self.g.attempts.name])+1,len(debt[self.g.attempts.name]))
            self.assertEqual(prior,self.lane_rows())
            observed=_retire_qualified_wait(proof)
            self.assertIn(observed,(WAIT_RETIRED,WAIT_UNPROVEN))
            if observed==WAIT_RETIRED:self.expected_retired(head)
            else:self.assertEqual(prior,self.lane_rows());self.assertEqual([],self.wait_rows())
            self.assertEqual(debt,self.econ_snapshot())
            print("US_IMMUTABLE_WAIT_FAULT "+json.dumps(dict(mode=mode,actual=observed,
                physical_target_orphan_unobserved=(mode=="target-sell-orphan" and observed==WAIT_RETIRED),
                retirements=int(observed==WAIT_RETIRED),fake=0,sibling=0,order_authority=False)),flush=True);return
        elif mode=="writer-busy":
            codes=[]
            def error(ctx):
                code=getattr(ctx.original_exception,"pgcode",None)
                if code:codes.append(code)
            sa.event.listen(self.engine,"handle_error",error)
            try:
                with self.engine.begin() as holder:
                    self.g._locked(holder,self.g.writer,dict(market="US",account=self.account),"term")
                    self.assertEqual(WAIT_UNPROVEN,_retire_qualified_wait(proof))
            finally:sa.event.remove(self.engine,"handle_error",error)
            self.assertEqual(["55P03"],codes)
        elif mode=="economic":
            table=self.g.cancel_proofs;attempt=proof.reservation["attempt_id"]
            with self.engine.begin() as db:db.execute(table.insert().values(attempt_id=attempt,market="US",account=self.account,
                trade_date=self.us.trading_date,exchange="NASD",cancel_order_no="0000000001",proof_digest="a"*64,filled=0,cancelled=1))
            self.assertEqual(WAIT_UNPROVEN,_retire_qualified_wait(proof))
            with self.engine.begin() as db:
                self.assertEqual(1,db.execute(table.delete().where(table.c.attempt_id==attempt)).rowcount)
        else:raise AssertionError(mode)
        self.assertEqual(prior,self.lane_rows());self.assertEqual(before,self.econ_snapshot());self.assertEqual([],self.wait_rows())
        self.sibling(False);self.assertEqual(1,self.count(applications));self.assertEqual(2,self.count(evidence))
        print("US_IMMUTABLE_WAIT_FAULT "+json.dumps(dict(mode=mode,denied=True,exact_restore=True,retirements=0,fake=0,sibling=1)),flush=True)
