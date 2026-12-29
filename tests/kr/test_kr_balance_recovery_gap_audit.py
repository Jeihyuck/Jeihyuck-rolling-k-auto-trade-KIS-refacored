"""Same synthetic clock with three balance skips and failed recovery lanes."""
import ast
from pathlib import Path
from trader.kr.balance_recovery_audit import KRBalanceRecoveryAudit,observe_balance_recovery,broker_pb1_holding_count

def test_three_skips_then_verified_protection_first_with_max_gap(caplog):
    a=KRBalanceRecoveryAudit("afternoon")
    def tick(i,t,mode="native",count=3):
        a.start_tick(index=i)
        a.balance_seen(run_id=f"r{i}",observed_at=t,verified=(mode in {"native","cached"}),native=mode=="native",expected=3)
        if mode=="skip":
            a.balance_skip(observed_at=t)
        elif mode in {"native","cached"}:
            a.exit_pass_start(run_id=f"r{i}",planned=3,observed_at=t+1)
            a.holding_evaluation_start(run_id=f"r{i}",observed_at=t+4)
            a.exit_pass_complete(run_id=f"r{i}",evaluated=count,observed_at=t+12)
        a.finish_tick(result_status="DEGRADED_BALANCE_UNKNOWN" if mode=="skip" else "OK_NO_TRADE",observed_at=t+13)
    with caplog.at_level("INFO"):
        tick(1,0)
        for i,t in ((2,67),(3,134),(4,201)):tick(i,t,"skip")
        assert a.skipped==3
        tick(5,268,"cached")
        # Cache proof or incomplete pass must retain outage, no success.
        assert a.skipped==3 and a.last_complete_at==12
        tick(6,340,"native",count=2)
        assert a.skipped==3 and a.first_recovery_at==340
        tick(7,400,"native")
    assert a.skipped==0 and a.last_complete_at==412 and a.maximum_complete_gap==400
    assert a.maximum_consecutive_skips==3
    assert "first_recovery_to_eval_sec=64" in caplog.text
    assert "prior_complete_gap_sec=400" in caplog.text
    assert "state=UNVERIFIED_OR_INCOMPLETE" in caplog.text
    assert "order_authorization=0" in caplog.text

def test_empty_unverified_and_wrong_run_identity_not_completion(caplog):
    a=KRBalanceRecoveryAudit("am")
    a.start_tick(index=1);a.balance_seen(run_id="skip",observed_at=0,verified=False,native=False)
    a.balance_skip(observed_at=0)
    a.start_tick(index=2);a.balance_seen(run_id="current",observed_at=60,verified=True,native=True)
    a.exit_pass_start(run_id="wrong",planned=1,observed_at=61)
    a.holding_evaluation_start(run_id="wrong",observed_at=62)
    a.exit_pass_complete(run_id="wrong",evaluated=1,observed_at=63)
    assert a.planned is None
    a.exit_pass_start(run_id="current",planned=0,observed_at=64)
    a.exit_pass_complete(run_id="current",evaluated=0,observed_at=65)
    a.finish_tick(result_status="OK_NO_TRADE",observed_at=66)
    assert a.skipped==1 and a.last_complete_at is None and not a.completed
    assert a.first_recovery_at==60

def test_telemetry_errors_cannot_change_policy():
    class Bad:
        def event(self,**kwargs):raise ValueError("bad fixture")
    assert observe_balance_recovery(Bad(),"event") is None

def test_real_source_order_is_protection_before_entry_and_no_new_order_calls():
    root=Path(__file__).resolve().parents[2]
    runner=ast.parse((root/"trader/pb1_runner.py").read_text())
    engine=ast.parse((root/"trader/pb1_engine.py").read_text())
    def observed(tree,name):
        return [n.lineno for n in ast.walk(tree) if isinstance(n,ast.Call)
                and isinstance(n.func,ast.Name) and n.func.id=="observe_balance_recovery"
                and len(n.args)>1 and isinstance(n.args[1],ast.Constant) and n.args[1].value==name]
    seen=observed(runner,"balance_seen")
    skip=observed(runner,"balance_skip")
    begin=observed(engine,"exit_pass_start")
    first=observed(engine,"holding_evaluation_start")
    complete=observed(engine,"exit_pass_complete")
    # All canonical business calls retain their existing order; telemetry has
    # no network or submit API and cannot cause a synthetic evaluation.
    plan=[n.lineno for n in ast.walk(engine) if isinstance(n,ast.Call)
          and isinstance(n.func,ast.Attribute) and n.func.attr=="_plan_exit_event"]
    after_exit=[n.lineno for n in ast.walk(engine) if isinstance(n,ast.Call)
                and isinstance(n.func,ast.Name) and n.func.id=="_after_exit"]
    assert len(seen)==len(skip)==len(begin)==len(first)==len(complete)==1
    assert seen[0] < skip[0]
    assert begin[0]<first[0]<min(p for p in plan if p>first[0])<complete[0]
    assert min(after_exit)>complete[0]


def test_original_coverage_count_is_conservative_and_excludes_kodex():
    normal={"pdno":"005930","hldg_qty":"3"}
    kodex={"pdno":"122630","hldg_qty":"79"}
    zero={"pdno":"000660","hldg_qty":"0"}
    assert broker_pb1_holding_count({"output1":[normal,kodex,zero]})==1
    assert broker_pb1_holding_count({"output1":[]})==0
    for rows in ([normal,normal],[normal|{"hldg_qty":""}],[normal|{"hldg_qty":"nan"}],[{}]):
        assert broker_pb1_holding_count({"output1":rows}) is None

def test_complete_planned_smaller_than_original_is_not_recovery():
    a=KRBalanceRecoveryAudit("afternoon")
    a.start_tick(index=1);a.balance_seen(run_id="r1",observed_at=0,verified=False,native=False)
    a.balance_skip(observed_at=0)
    a.start_tick(index=2);a.balance_seen(run_id="r2",observed_at=60,verified=True,native=True,expected=3)
    a.exit_pass_start(run_id="r2",planned=2,observed_at=61)
    a.holding_evaluation_start(run_id="r2",observed_at=62)
    a.exit_pass_complete(run_id="r2",evaluated=2,observed_at=63)
    assert not a.completed and a.skipped==1
