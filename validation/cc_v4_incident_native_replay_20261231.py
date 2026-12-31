"""Validation-only product-path replay; no external broker or production DB.

The normal US full lifecycle uses its exact tree's fixture: new source proof
is required only in candidate, so the difference includes safety work.
KR full lifecycle is the existing BUY/partial+full/SELL/CLOSE case; additionally
exercise 5/10/15 genuine native hard-stop and TP orders with ten frozen and
queued candidate bars. Do not claim the latter are ten sent BUYs.
"""
from __future__ import annotations
import os,sys,json,time
from pathlib import Path
from collections import Counter
from decimal import Decimal

ROOT=Path.cwd()
sys.path.insert(0,str(ROOT/"tests"/"compact_core_v4_db"))
sys.path.insert(0,str(ROOT))
assert os.getenv("GITHUB_ACTIONS")=="true" and os.getenv("V4_DISPOSABLE_CI_SCHEMA")=="1"
def guard(event,args):
    if event in {"subprocess.Popen","os.system","socket.sendto"}:
        raise RuntimeError("External process/transport prohibited")
    if event in {"socket.connect","socket.connect_ex"}:
        addr=args[1]
        if not (os.getenv("CC_V4_ISOLATED_PG")=="1" and isinstance(addr,tuple) and addr[:2]==("127.0.0.1",5432)):
            raise RuntimeError("Only dedicated local PostgreSQL permitted")
    if event=="socket.getaddrinfo" and not (os.getenv("CC_V4_ISOLATED_PG")=="1" and args[0] in {"127.0.0.1","localhost"}):
        raise RuntimeError("No external DNS")
sys.addaudithook(guard)
import sqlalchemy as sa
from trader.settlement.schema import applications
from trader.compact_core_v4.decision_events import Lane
from unittest.mock import patch

def reset_independent_fixture():
    if os.getenv("CC_V4_ISOLATED_PG")!="1":return
    # Only fixed disposable service DB. Never reset during a lifecycle or
    # crash/restart. Separate arms do not share synthetic identifiers.
    engine=sa.create_engine("postgresql+psycopg2://postgres:postgres@127.0.0.1:5432/cc_v4_isolated")
    try:
        with engine.begin() as c:
            assert c.exec_driver_sql("SELECT current_database()").scalar_one()=="cc_v4_isolated"
            assert c.exec_driver_sql("SELECT inet_server_addr() IS NOT NULL").scalar_one()
            c.exec_driver_sql("DROP SCHEMA public CASCADE")
            c.exec_driver_sql("CREATE SCHEMA public")
    finally:engine.dispose()

def snapshot(t):
    def conv(x):return str(x) if isinstance(x,Decimal) else x
    def query(stmt):
        with t.engine.connect() as c:
            return sorted((tuple(conv(v) for v in row) for row in c.execute(stmt).all()),key=repr)
    # Economic state only. Snapshot identity/revisions/proof counts may
    # deliberately differ because fresh source proof is added in the union.
    return {"applications":query(sa.select(applications.c.market,applications.c.strategy_owner,applications.c.side,
               applications.c.requested_qty,applications.c.applied_qty,applications.c.applied_notional,
               applications.c.priced_qty,applications.c.price_status,applications.c.settlement_status)),
            "cash":query(sa.select(t.buy.cash.c.market,t.buy.cash.c.spendable_micros,t.buy.cash.c.uncertain)),
            "custody":query(sa.select(t.g.custody.c.market,t.g.custody.c.symbol,t.g.custody.c.holding,t.g.custody.c.orderable,t.g.custody.c.uncertain)),
            "receipt_count":t.count(t.g.receipts),"sell_journal_count":t.count(t.buy.sell_cash_refreshes),
            "dispatch_journal_count":t.count(t.g.dispatch_journal)}

def scaled_us_case(n):
    from test_us_prepared_lifecycle import PreparedLifecycle
    from tests.compact_core_v4.test_us_entry_advisory import build
    class EightCandidates(PreparedLifecycle):
        def _measure(self,name,call,*a,**kw):
            started=time.perf_counter()
            try:
                return call(*a,**kw)
            finally:
                self.phases[name]=self.phases.get(name,0.0)+time.perf_counter()-started

        def prepare(self,*args,**kw):
            self.phases={}
            self._measure("prepare",super().prepare,*args,**kw)
            rt=self.runtime
            self.measure_order_methods(rt)
            orig=rt.offer_bars
            self.extra_enqueued=0
            def expanded(batch):
                # Add seven actual completed native minute inputs around the
                # original target, preserving its existing call/assertion.
                out=orig(batch)
                if (not self.extra_enqueued and len(batch)==1 and out==("QUEUED",)
                        and batch[0][0].event.symbol==self.symbol):
                    symbols=sorted(rt.verified_workset.prep_result.workset.entry_candidates-{self.symbol})
                    self.assertEqual(7,len(symbols))
                    additional=[build(self.us,38,symbol=s)[0] for s in symbols]
                    self.assertEqual(("QUEUED",)*7,orig(tuple((x.bar,x.window) for x in additional)))
                    self.extra_enqueued=7
                return out
            rt.offer_bars=expanded

        def measure_order_methods(self,rt):
            for name,phase in (("reserve_verified_entry","entry_reserve"),
                               ("arm_buy","entry_arm"),("dispatch_buy_fake","entry_dispatch")):
                original=getattr(rt,name)
                def traced(*a,_original=original,_phase=phase,**kw):
                    return self._measure(_phase,_original,*a,**kw)
                setattr(rt,name,traced)

        def prove_current_protection(self,*args,**kw):
            # Actual helper only called by the newer fixture. Earlier
            # source trees never invoke this hook, and no proof is fabricated.
            return self._measure("fresh_protection_proof",super().prove_current_protection,*args,**kw)

        def restart(self,*args,**kw):
            super().restart(*args,**kw)
            self.measure_order_methods(self.runtime)

    t=EightCandidates("test_full_lifecycle_5")
    def run():
        t.exercise(n)
        t.assertEqual(7,t.extra_enqueued)
        return {"phases":t.phases}
    return t,run

def kr_full_case():
    from test_kr_new_holding_admission import KRBuyProtectionBridge
    t=KRBuyProtectionBridge("test_actual_filled_candidate_protection_reopen_and_single_sell")
    return t,t.test_actual_filled_candidate_protection_reopen_and_single_sell

def kr_scale_case(n,stage):
    # Exact test-only benchmark classes copied byte-for-byte from the union
    # into baseline worktrees by the workflow. Each uses actual gateway,
    # native balance, protection evaluation, reserve, arm and FakeTransport.
    if stage=="hard":
        from test_kr_balance_generation import KRBalanceGenerationBenchmark as Benchmark
    else:
        from test_kr_unarmed_tp_rearm import KRTpNormalBenchmark as Benchmark
    from test_kr_session_gate import at,bars
    class TenCandidates(Benchmark):
        def setup_case(self,count):
            # Original scaling fixture initializes capacity=2 (one
            # intentionally pending ENTRY). For this ten-candidate workload,
            # call the actual initialization with capacity=10 in both arms.
            from trader.compact_core_v4.durable_decision_inbox import IsolatedDurableDecisionInbox
            initialize=IsolatedDurableDecisionInbox.initialize
            def initialize_ten(inbox,scope,lane,*,capacity,term):
                return initialize(inbox,scope,lane,capacity=10 if lane==Lane.ENTRY else capacity,term=term)
            with patch.object(IsolatedDurableDecisionInbox,"initialize",initialize_ten):
                super().setup_case(count)
            orig=self.rt.offer_bars
            self.additional=0
            def expanded(batch):
                first=orig(batch)
                if not self.additional and len(batch)==1 and first==("QUEUED",):
                    first_symbol=batch[0][0].event.symbol
                    symbols=sorted(self.rt._workset.entry_candidates-{first_symbol})
                    self.assertEqual(9,len(symbols))
                    extra=tuple(bars(self.scope,s,at(9),130) for s in symbols)
                    self.assertEqual(("QUEUED",)*9,orig(extra))
                    self.additional=9
                return first
            self.rt.offer_bars=expanded
    t=TenCandidates()
    values=t.sample(n)
    t.assertEqual(9,t.additional)
    if stage=="hard":
        total,read_ms,sql,read_sql=values
        extra={"native_balance_ms":read_ms,"native_balance_sql":read_sql}
    else:total,sql=values;extra={}
    # The exact helpers assert distinct native reservation quantity/order,
    # exact fake request list, one source GET, exhausted permit never reused.
    evidence={"verified_per_symbol_qty":10 if stage=="hard" else 2,"holdings":n,
              "native_fake_requests":n,"duplicate_sends":0,"queued_candidates":10,"source_get":1}
    return total/1000,sql,evidence,extra

def stale_union_case(n,arm):
    from test_us_prepared_lifecycle import PreparedLifecycle
    from tests.compact_core_v4.test_us_entry_advisory import build
    if arm!="union":
        # Baseline demonstrates the unchanged blocked route using the same
        # native completed bar workload. It does not generate artificial
        # valid protection proof that old parser cannot supply.
        t=PreparedLifecycle("test_full_lifecycle_5")
        def run():
            t.prepare(n)
            syms=[t.symbol,*sorted(t.runtime.verified_workset.prep_result.workset.entry_candidates-{t.symbol})]
            t.assertEqual(8,len(syms))
            inputs=[build(t.us,38,symbol=s)[0] for s in syms]
            t.assertEqual(("QUEUED",)*8,t.runtime.offer_bars(tuple((x.bar,x.window) for x in inputs)))
            t.assertIsNotNone(t.runtime.claim_next(Lane.ENTRY,term=1).claim)
            _,_,t.now,_=build(t.us,46,symbol=t.symbol)
            # Same eight retirement checks and fresh candidate inputs as the
            # union arm. Preserve old backpressure, do not force admission.
            statuses=[t.runtime.claim_next(Lane.ENTRY,term=1).status for _ in syms]
            t.assertEqual(["EMPTY_OR_BUSY"]*8,statuses)
            t.assertEqual(("DUPLICATE",)*8,t.runtime.offer_bars(tuple((i.bar,i.window) for i in inputs)))
            fresh=[build(t.us,46,symbol=s)[0] for s in syms]
            fresh_status=t.runtime.offer_bars(tuple((i.bar,i.window) for i in fresh))
            t.assertEqual(("BACKPRESSURE",)*8,fresh_status)
            t.assertEqual("EMPTY_OR_BUSY",t.runtime.claim_next(Lane.ENTRY,term=1).status)
            t.assertEqual(0,t.count(t.buy.reserved))
            return {"recovered":False,"blocked":"EMPTY_OR_BUSY","fake_requests":0,"expired_no_order":0,
                    "fresh_input_statuses":fresh_status,"retirement_statuses":statuses}
        return t,run
    from test_us_stale_entry_retirement import StaleEntryRecovery
    class IntegratedStale(StaleEntryRecovery):
        native_packet=staticmethod(PreparedLifecycle.native_packet)
        native_quote=PreparedLifecycle.native_quote
        prove_current_protection=PreparedLifecycle.prove_current_protection
        def prepare(self,*args,**kw):
            super().prepare(*args,**kw)
            self.prove_current_protection()
        def fresh(self,n=46):
            item=super().fresh(n)
            # Use the current synthetic raw native input's price geometry,
            # not the prior quote, then actual full roster source + HOLDs.
            self.quote=self.inputs["quote"]
            self.prove_current_protection()
            return item
    t=IntegratedStale("test_full_5")
    def run():
        retired,active,total=t.exercise_full(n,stale=True)
        t.assertEqual(8,t.expired_proof_count());t.assertEqual(1,t.count(t.buy.reserved))
        return {"recovered":True,"expired_no_order":8,"fake_requests":1,
                "retirement_ms":retired,"entry_ms":active,"full_ms":total}
    return t,run

def measured(case,arm):
    reset_independent_fixture()
    if case.startswith("kr_hard") or case.startswith("kr_tp"):
        stage,n=case.split(":")
        elapsed,sql,evidence,extra=kr_scale_case(int(n),stage.split("_")[1])
        return {"elapsed_s":elapsed,"sql_total":sql,"evidence":evidence,"extra":extra}
    if case.startswith("us_full"):
        _,n=case.split(":");t,action=scaled_us_case(int(n))
    elif case=="kr_full":t,action=kr_full_case()
    elif case.startswith("us_stale"):
        _,n=case.split(":");t,action=stale_union_case(int(n),arm)
    else:raise RuntimeError(case)
    t.setUp()
    counts=Counter()
    def capture(conn,cursor,stmt,params,ctx,many):
        parts=stmt.strip().split()
        if parts:counts[parts[0].upper()]+=1
    sa.event.listen(t.engine,"before_cursor_execute",capture)
    try:
        start=time.perf_counter();extra=action();elapsed=time.perf_counter()-start
        sa.event.remove(t.engine,"before_cursor_execute",capture)
        evidence=extra if case.startswith("us_stale") else snapshot(t)
        return {"elapsed_s":elapsed,"sql":dict(counts),"sql_total":sum(counts.values()),
                "evidence":evidence,"extra":extra if isinstance(extra,dict) and not case.startswith("us_stale") else {}}
    finally:
        if sa.event.contains(t.engine,"before_cursor_execute",capture):
            sa.event.remove(t.engine,"before_cursor_execute",capture)
        t.tearDown()

if __name__=="__main__":
    case,arm,rep=sys.argv[1:]
    row=measured(case,arm)|{"case":case,"arm":arm,"rep":int(rep)}
    print("V4_INCIDENT_NATIVE_BENCH="+json.dumps(row,sort_keys=True,default=str),flush=True)
