"""Original #712 policy diagnostics vs exact current native runner inputs.
Cross-process replay uses immutable synthetic fixture JSON, no real native source/order.
"""
import copy,hashlib,json,logging,os,sys,unittest
from datetime import date
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch
assert os.environ["GITHUB_ACTIONS"]=="true" and os.environ["ALLOW_REAL_ORDER"]=="0" and os.environ["DRY_RUN"]=="1"
def guard(e,a):
    if e in {"socket.connect","socket.connect_ex","socket.getaddrinfo","socket.sendto","subprocess.Popen","os.system","os.exec","os.spawn","os.posix_spawn"}:raise RuntimeError("NO_EXTERNAL_IO")
sys.addaudithook(guard)
from trader.kr import us_v3_runner_active as policy
def canon(x):return json.dumps(x,sort_keys=True,separators=(",",":"),allow_nan=False)
def digest(x):return hashlib.sha256(canon(x).encode()).hexdigest()
def encode_kwargs(kw):
    x=copy.deepcopy(kw);x["today"]=x["today"].isoformat();canon(x);return x
def decode_kwargs(x):
    x=copy.deepcopy(x);x["today"]=date.fromisoformat(x["today"]);return x
def pack(kw,result,origin):
    x=encode_kwargs(kw);y=copy.deepcopy(result);canon(y)
    return dict(input=x,result=y,input_sha256=digest(x),result_sha256=digest(y),origin=origin)
def save(path,values):
    with open(path,"w") as fd:fd.write(canon(values))
def load(path):
    with open(path) as fd:rows=json.load(fd)
    assert all(digest(x["input"])==x["input_sha256"] and digest(x["result"])==x["result_sha256"] for x in rows)
    return rows
class Trace(logging.Handler):
    def __init__(self):super().__init__();self.events=[]
    def emit(self,record):
        text=record.getMessage()
        if "[POLICY_DIAGNOSTIC]" in text:self.events.append(json.loads(text.split(" data=",1)[1]))
def evaluate(rows,want_trace):
    logger=logging.getLogger("trader.kr.us_v3_runner_active");trace=Trace();logger.addHandler(trace);old=logger.level;logger.setLevel(logging.INFO)
    try:
        for row in rows:
            before=len(trace.events)
            got=policy.evaluate_kr_v3_runner(**decode_kwargs(row["input"]))
            assert canon(got)==canon(row["result"]),(row["origin"],got,row["result"])
            assert len(trace.events)-before==int(want_trace)
            if want_trace:assert trace.events[-1]["order_authorized"] is False
    finally:logger.removeHandler(trace);logger.setLevel(old)
    return trace.events

def da_original():
    from tests.kr import test_kr_runner_policy_evidence_20261229 as fixture
    actual=fixture.evaluate_kr_v3_runner;rows=[]
    def capture(**kw):
        frozen=copy.deepcopy(kw);out=actual(**kw);rows.append(pack(frozen,out,"da_original_fixture"));return out
    names=("test_completed_quantities_no_duplicate_and_final_signal_preserved",
        "test_pending_vs_unverified_partial_cannot_create_final",
        "test_soft_stop_distinct_tick_recovery_and_hard_precedence","test_swing_hold_vs_hard_stop_is_policy_not_broker_failure")
    suite=unittest.TestSuite(fixture.TestKRPolicyEvidence(n) for n in names)
    with patch.object(fixture,"evaluate_kr_v3_runner",new=capture):
        r=unittest.TextTestRunner(verbosity=2).run(suite)
    assert r.wasSuccessful() and r.testsRun==4 and len(rows)==17
    save(os.environ["KR712_DA_FILE"],rows)
    print("KR712_DA_ORIGINAL",4,len(rows),digest(rows),flush=True)

def v4_current():
    import sqlalchemy as sa
    from trader.settlement.schema import applications,evidence
    import test_kr_tp_stage_ledger as fixture
    rows=load(os.environ["KR712_DA_FILE"])
    assert len(rows)==17 and evaluate(rows,False)==[]
    actual=policy.evaluate_kr_v3_runner;native=[];summaries=[]
    logger=logging.getLogger("trader.kr.us_v3_runner_active");trace=Trace();logger.addHandler(trace);old=logger.level;logger.setLevel(logging.INFO)
    names=("test_native_v3_runner_partial_then_final_even_below_tp_threshold",
           "test_native_v3_final_can_skip_partial_but_not_unsettled_stage")
    try:
        for name in names:
            t=fixture.KRExactTPStages(name);t.setUp()
            def capture(**kw):
                frozen=copy.deepcopy(kw)
                source="native_runtime" if Path(sys._getframe(1).f_code.co_filename).name=="kr_pb1_native_proposal.py" else "fixture_reference"
                out=actual(**kw);native.append(pack(frozen,out,name+":"+source));return out
            try:
                with patch.object(policy,"evaluate_kr_v3_runner",new=capture):getattr(t,name)()
                with t.engine.connect() as c:
                    qty,amount=c.execute(sa.select(sa.func.sum(applications.c.applied_qty),sa.func.sum(applications.c.applied_notional))).one()
                    h,o=c.execute(sa.select(t.g.custody.c.holding,t.g.custody.c.orderable).where(
                        t.g.custody.c.market=="KR",t.g.custody.c.symbol==t.symbol)).one()
                expected=5 if name==names[0] else 4
                assert (qty,amount,h,o,t.count(evidence),t.count(t.g.dispatch_journal))==(10,Decimal(1080),0,0,expected,expected)
                summaries.append(dict(case=name,qty=qty,gross=str(amount),custody=h,evidence=expected,dispatch=expected,duplicate=0))
            finally:t.tearDown();t.doCleanups()
        assert not trace.events
    finally:logger.removeHandler(trace);logger.setLevel(old)
    real=[x for x in native if x["origin"].endswith(":native_runtime")]
    active=[(x["result"].get("stage"),x["result"].get("qty")) for x in real if x["result"].get("action")=="ACTIVE_RUNNER"]
    assert ("PROFIT_DEFENSE_PARTIAL",2) in active and ("RUNNER_FINAL",3) in active and ("RUNNER_FINAL",5) in active
    for name in ("test_partial_tp_and_caller_filled_flag_cannot_advance","test_corrupt_ledger_blocks_tp2_but_hard_stop_independent"):
        t=fixture.KRExactTPStages(name);t.setUp()
        try:getattr(t,name)()
        finally:t.tearDown();t.doCleanups()
    save(os.environ["KR712_V4_FILE"],native)
    print("KR712_V4_ACTUAL "+canon(dict(backend=os.environ["CC_V4_ISOLATED_PG"],da_same_inputs=len(rows),
        native_vectors=len(native),runtime_vectors=len(real),active=active,summary=summaries,negative_stage_tests=2,
        policy_diagnostic_count=0,native_sha256=digest(native),actual_orders=0,network=0,no_authority=True)),flush=True)

def da_replay():
    for pg in ("0","1"):
        rows=load(os.environ["KR712_V4_PREFIX"]+pg+".json")
        events=evaluate(rows,True)
        assert len(events)==len(rows) and all(x["order_authorized"] is False for x in events)
        print("KR712_DA_REPLAY "+canon(dict(backend=pg,exact_inputs=len(rows),diagnostics=len(events),
            runtime_vectors=sum(x["origin"].endswith(":native_runtime") for x in rows),input_source=digest(rows),
            classifications=[x["stages"]["PROFIT_DEFENSE_PARTIAL"]["classification"] for x in events],
            actual_orders=0,network=0,no_authority=True)),flush=True)
if __name__=="__main__":
    {"da_original":da_original,"v4":v4_current,"da_replay":da_replay}[sys.argv[1]]()
