"""Actual native KR runner stages and optional existing-ledger report."""
import copy,json,math,os,statistics,sys,unittest
from datetime import timedelta
from hashlib import sha256
from time import perf_counter_ns
from unittest.mock import patch
from dataclasses import asdict
from decimal import Decimal
import sqlalchemy as sa
assert os.environ["GITHUB_ACTIONS"]=="true" and os.environ["ALLOW_REAL_ORDER"]=="0" and os.environ["DRY_RUN"]=="1"
def guard(e,a):
    if e in {"socket.connect","socket.connect_ex","socket.getaddrinfo","socket.sendto","subprocess.Popen","os.system","os.exec","os.spawn","os.posix_spawn"}:raise RuntimeError("NO_EXTERNAL_IO")
sys.addaudithook(guard)
from trader.compact_core_v4 import kr_runner_stage_review as review
from trader.compact_core_v4.kr_tp_stage_ledger import KRStageLedger,read_stage_ledger
from trader.kr.us_standard_profit_parity import build_new_swing_parity_contract,verified_contract,_canonical_sha
from trader.settlement.schema import applications,evidence
from test_kr_session_gate import at
import test_kr_tp_stage_ledger as fixture

COMPLETE="V4_CANONICAL_LEDGER_REPORTED_COMPLETE"
ABSENT="NO_COMPLETED_STAGE_IN_PREFIX"
UNKNOWN="UNSETTLED_OR_UNPROVEN"

class Scenario(fixture.KRExactTPStages):
    def snapshot(self):
        with self.engine.connect() as c:
            return tuple((t.name,tuple(sorted(repr(dict(r)) for r in c.execute(sa.select(t)).mappings())))
                for t in (self.g.actions,self.g.attempts,self.g.reservations,self.buy.reserved,self.g.dispatch_journal,
                    self.g.ack_bindings,self.g.receipts,self.g.binding,self.g.custody,self.buy.cash,
                    self.g.local_no_send,self.g.cancel_proofs,self.rt._sell.outcomes,self.rt._buy.outcomes,self.rt._inbox.events,applications,evidence))
    def report(self,**changes):
        context=copy.deepcopy(self.context)|changes
        before=self.snapshot()
        statements=[]
        def trace(conn,cursor,statement,params,ctx,many):statements.append(statement)
        sa.event.listen(self.engine,"before_cursor_execute",trace)
        try:out=review.inspect_kr_runner_stage_quality(self.rt,**context)
        finally:sa.event.remove(self.engine,"before_cursor_execute",trace)
        self.assertEqual(before,self.snapshot())
        self.assertFalse(out.order_authorized)
        self.assertEqual(("TP1","TP2","TP3","PROFIT_DEFENSE_PARTIAL","RUNNER_FINAL"),tuple(x.stage for x in out.stages))
        self.assertFalse(any(s.strip().upper().startswith(("UPDATE","INSERT","DELETE")) or "FOR UPDATE" in s.upper() for s in statements))
        for x in out.stages:self.assertIn(x.classification,(COMPLETE,ABSENT,UNKNOWN))
        return out
    def unknown(self,r,reason=None):
        self.assertEqual("UNPROVEN",r.state)
        if reason is not None:self.assertEqual(reason,r.ledger_status)
        self.assertTrue(all(x.classification==UNKNOWN and x.completed_qty is None for x in r.stages))
    def propose(self,n,qty,snap,mark=108,**changes):
        if "contract" in changes and changes["contract"] and changes["contract"].get("runner_version")=="US_V3":
            pos=changes["position"]
            self.context=dict(symbol=self.symbol,cycle=pos["position_cycle_id"],native_lifecycle=pos["position_lifecycle_id"],
                portfolio_epoch=pos["portfolio_epoch_id"],contract=changes["contract"])
            r=self.report()
            if n==1:
                self.assertEqual("EXISTING_CANONICAL_LEDGER_RESULT",r.state)
                self.assertTrue(all(x.classification==ABSENT and x.completed_qty is None for x in r.stages))
                self.empty+=1
        out=super().propose(n,qty,snap,mark=mark,**changes)
        if out.status=="LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED":
            self.unknown(self.report(),"KR_NATIVE_STAGE_TERMINAL_UNPROVEN");self.pending+=1
        return out
    def original_fill(self,out,n,snap,*,partial=False):
        super().original_fill(out,n,snap,partial=partial)
        r=self.report()
        if partial:
            self.unknown(r,"KR_NATIVE_STAGE_TERMINAL_UNPROVEN");return
        self.assertEqual("EXISTING_CANONICAL_LEDGER_RESULT",r.state)
        stage=out.identity.action.split(":")[1].removeprefix("KR_TAKE_PROFIT_")
        q=next(x for x in r.stages if x.stage==stage)
        self.assertEqual((COMPLETE,out.qty),(q.classification,q.completed_qty))
        self.completed+=1
    def start(self):
        self.pending=self.completed=self.empty=0
    def contract_v3(self):
        with patch.dict(os.environ,{"KR_SWING_US_PROFIT_MODE":"ACTIVE_PRACTICE","KIS_ENV":"practice"}):
            return build_new_swing_parity_contract(strategy_owner="PB1",exit_policy_family="SWING_STAGED_EXIT",
                trade_horizon="SWING",position_action="NEW_POSITION_BUY",account_id=self.scope.account,
                trading_epoch_id=self.scope.epoch,position_cycle_id="c1",runner_version="US_V3",code=self.symbol)
    def exercise_partial(self):
        self.start();self.now=at(12,57)
        c=self.contract_v3();pos=self.updated(10)["position"]|{"entry_date":"2026-11-20"}
        out=self.propose(1,10,"snap",contract=c,position=pos)
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",out.status)
        self.original_fill(out,1,"snap",partial=True);self.refresh("snap","partial",9);self.restart()
        self.unknown(self.report(),"KR_NATIVE_STAGE_TERMINAL_UNPROVEN")
        self.assertEqual(1,self.count(self.g.reservations))
        print("KR712_REPORT_PARTIAL "+json.dumps(dict(backend=self.engine.dialect.name,unknown=True,pending=self.pending,
            empty=self.empty,completed=self.completed,source_unchanged=True,actual_orders=0,no_authority=True)),flush=True)
    def exercise_full(self,direct):
        self.start()
        if direct:self.test_native_v3_final_can_skip_partial_but_not_unsettled_stage()
        else:self.test_native_v3_runner_partial_then_final_even_below_tp_threshold()
        expected=(2,2,1,None,5) if direct else (2,2,1,2,3)
        good=self.report()
        self.assertEqual(expected,tuple(x.completed_qty for x in good.stages))
        self.assertEqual(ABSENT if direct else COMPLETE,good.stages[3].classification)
        self.assertEqual(4 if direct else 5,self.pending);self.assertEqual(self.pending,self.completed);self.assertEqual(1,self.empty)
        before=self.snapshot()
        # Exact conflicting physical binding and reverse same-cycle foreign owner.
        binding=self.g.binding
        for values in (dict(market="KR",account=self.account,epoch=self.scope.epoch,owner="PB1",lifecycle="competing",symbol=self.symbol),
            dict(market="KR",account=self.account,epoch=self.scope.epoch,owner="KR_INFINITE",lifecycle="c1",symbol="122630")):
            with self.engine.begin() as c:c.execute(binding.insert().values(**values))
            try:self.unknown(self.report(),"KR_STAGE_REPORT_SCOPE_UNPROVEN")
            finally:
                with self.engine.begin() as c:c.execute(binding.delete().where(*(binding.c[k]==v for k,v in values.items())))
            self.assertEqual(good,self.report())
        wrong=copy.deepcopy(self.context["contract"]);wrong["account_sha256"]=sha256(b"foreign").hexdigest()
        wrong.pop("sha256");wrong["sha256"]=_canonical_sha(wrong);self.assertTrue(verified_contract(wrong))
        self.unknown(self.report(contract=wrong),"KR_STAGE_REPORT_SCOPE_UNPROVEN")
        changed=copy.deepcopy(self.context["contract"]);changed["runner_min_remain_pct"]=0.123
        changed.pop("sha256");changed["sha256"]=_canonical_sha(changed);self.assertTrue(verified_contract(changed))
        self.unknown(self.report(contract=changed),"KR_NATIVE_STAGE_ORIGINAL_PROPOSAL_UNPROVEN")
        for kw in (dict(native_lifecycle="foreign"),dict(portfolio_epoch="foreign")):
            self.unknown(self.report(**kw),"KR_NATIVE_STAGE_ORIGINAL_PROPOSAL_UNPROVEN")
        self.unknown(self.report(native_lifecycle=""),"KR_STAGE_REPORT_SCOPE_UNPROVEN")
        self.unknown(self.report(symbol="122630"),"KR_STAGE_REPORT_SCOPE_UNPROVEN")
        # Existing actual terminal evidence fault; report must not mutate.
        with self.engine.connect() as c:a=dict(c.execute(sa.select(applications).limit(1)).mappings().one())
        with self.engine.begin() as c:c.execute(applications.update().where(applications.c.settlement_key==a["settlement_key"]).values(applied_notional=a["applied_notional"]+1))
        try:self.unknown(self.report(),"KR_NATIVE_STAGE_ECONOMICS_UNPROVEN")
        finally:
            with self.engine.begin() as c:c.execute(applications.update().where(applications.c.settlement_key==a["settlement_key"]).values(applied_notional=a["applied_notional"]))
        bad=KRStageLedger("KR_NATIVE_STAGE_LEDGER_VERIFIED",{"TP1":{"status":"FILLED","broker_fill_proven":True,
            "target_qty":True,"filled_qty":True}},"a"*64)
        with patch.object(review,"read_stage_ledger",return_value=bad):
            self.unknown(self.report(),"KR_STAGE_REPORT_RESULT_UNPROVEN")
        with patch.object(review,"read_stage_ledger",side_effect=sa.exc.OperationalError("SELECT",{},Exception("fixture"))):
            self.unknown(self.report(),"KR_STAGE_REPORT_STORAGE_UNAVAILABLE")
        self.assertEqual(good,self.report());self.assertEqual(before,self.snapshot())
        # Existing pure reader's on-demand work vs separate optional report.
        # Normal decision source remains untouched, not a market-speed claim.
        samples={x:[] for x in ("original_reader","optional_report")};sql={x:[] for x in samples}
        for i in range(21):
            for mode in (tuple(samples) if i%2==0 else tuple(reversed(samples))):
                statements=[]
                def trace(conn,cursor,statement,params,ctx,many):statements.append(statement)
                sa.event.listen(self.engine,"before_cursor_execute",trace)
                try:
                    start=perf_counter_ns()
                    if mode=="original_reader":
                        with self.engine.connect() as c:
                            l=read_stage_ledger(c,self.g,scope=self.scope,symbol=self.symbol,cycle=self.context["cycle"],
                                native_lifecycle=self.context["native_lifecycle"],portfolio_epoch=self.context["portfolio_epoch"],
                                contract_sha=self.context["contract"]["sha256"],outcomes=self.rt._sell.outcomes,events=self.rt._inbox.events,include_runner=True)
                        self.assertEqual(good,review._render(l))
                    else:self.assertEqual(good,review.inspect_kr_runner_stage_quality(self.rt,**self.context))
                    elapsed=(perf_counter_ns()-start)/1e6
                finally:sa.event.remove(self.engine,"before_cursor_execute",trace)
                self.assertFalse(any(s.strip().upper().startswith(("UPDATE","INSERT","DELETE")) or "FOR UPDATE" in s.upper() for s in statements))
                if i:samples[mode].append(elapsed);sql[mode].append(len(statements))
        self.assertEqual(before,self.snapshot())
        def stats(x):return dict(mean=statistics.mean(x),p95=sorted(x)[math.ceil(.95*len(x))-1],max=max(x),raw=x)
        print("KR712_REPORT_FULL "+json.dumps(dict(backend=self.engine.dialect.name,direct=direct,stages=[asdict(x) for x in good.stages],
            completed=self.completed,pending=self.pending,empty=self.empty,faults=11,source_unchanged=True,
            cost={k:stats(v)|dict(sql=sql[k]) for k,v in samples.items()},actual_orders=0,no_authority=True),sort_keys=True),flush=True)
class Candidate(unittest.TestCase):
    def test_complete(self):
        for direct in (False,True):
            with self.subTest(direct=direct):
                t=Scenario();t.setUp()
                try:t.exercise_full(direct)
                finally:t.tearDown();t.doCleanups()
    def test_partial(self):
        t=Scenario();t.setUp()
        try:t.exercise_partial()
        finally:t.tearDown();t.doCleanups()
if __name__=="__main__":unittest.main()
