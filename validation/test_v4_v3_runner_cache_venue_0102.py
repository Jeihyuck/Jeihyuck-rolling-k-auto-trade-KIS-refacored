"""Current approved V4 source parity for exact original DA cache venue fixture."""
import json,os,sys
from datetime import date,datetime,timezone
from pathlib import Path
from trader.compact_core_v4.decision_events import Scope
from trader.compact_core_v4.us_runner_daily import build_runner_daily_feature
from trader.us.entry_exit_contract import verify_us_entry_exit_contract
from trader.us.pb1.swing_runner_exit_v3 import evaluate_v3_runner
assert os.environ["GITHUB_ACTIONS"]=="true" and os.environ["ALLOW_REAL_ORDER"]=="0"
def guard(e,a):
    if e in {"socket.connect","socket.connect_ex","socket.getaddrinfo","socket.sendto","subprocess.Popen","os.system","os.exec","os.spawn","os.posix_spawn"}:raise RuntimeError("NO_EXTERNAL_IO")
sys.addaudithook(guard)
DAY=date(2026,11,5);NOW=datetime(2026,11,5,14,tzinfo=timezone.utc);scope=Scope("US","practice:fixture",DAY,"e")
a=json.loads(Path(sys.argv[1]).read_text());assert len(a)==9
for case,r in a.items():
    valid=case in ("correct","coherent_position_alias")
    for symbol,x,expected,contract in (
        ("REGN",r["cache"],r["canonical"],r["contract"]),
        ("PG",r["sibling"],"NYSE",r["sibling_contract"]),
    ):
        assert verify_us_entry_exit_contract(contract)
        inputs=dict(scope=scope,symbol=symbol,exchange=expected,contract=contract,cache=x,verified_original_source=True,now=NOW)
        feature=build_runner_daily_feature(**inputs)
        should=symbol=="PG" or valid
        assert bool(feature)==should,(case,symbol,feature)
        evidence=feature.evidence(scope,symbol,expected,contract["sha256"],NOW) if feature else None
        decision=evaluate_v3_runner(entry_price=100,verified_high=104,current_price=102,holding_qty=5,orderable_qty=5,
            trend_state="HEALTHY",trend_verified=True,high_verified=True,atr_evidence=evidence,
            partial_stage_status="NOT_TRIGGERED",final_stage_status="NOT_TRIGGERED",policy=contract["management"]["runner_exit"])
        if symbol=="REGN" and valid:
            assert decision["action"]=="SELL" and decision["reason"]==r["da_reason"]=="R3_TWO_CLOSES_CHANDELIER"
            assert decision["qty"]==5 and decision["atr14"]==r["da_atr"] and decision["chandelier_stop"]==r["da_stop"]
        else:assert decision["action"]=="HOLD" and decision["reason"]=="V3_RUNNER_HOLD"
        print("V4_RUNNER_CACHE_VENUE "+json.dumps(dict(case=case,symbol=symbol,expected=expected,feature_proven=bool(feature),
            action=decision["action"],reason=decision["reason"],atr=decision["atr14"],orders=0,auth=False),sort_keys=True),flush=True)
# The isolated V4 builder itself relies on a caller-authenticated canonical
# exchange. Matching untrusted arbitrary strings is NOT authoritative scope.
r=a["writer_malformed_source"]
x=dict(scope=scope,symbol="REGN",exchange="MALFORMED",contract=r["contract"],cache=r["cache"],verified_original_source=True,now=NOW)
f=build_runner_daily_feature(**x)
assert f and f.verified and f.exchange=="MALFORMED"
assert build_runner_daily_feature(**dict(x,verified_original_source=False)) is None
print("V4_RUNNER_UNTRUSTED_MATCH "+json.dumps(dict(malformed_expected_matches=True,source_fixture_flag=True,authoritative=False,orders=0)),flush=True)
