"""Read-only V4 paired native timing vs exact captured DA coherent fixture.
No V4 admission/cash/route/dispatch or final runtime acceptor is invoked.
"""
import os,sys,json,hashlib
from datetime import datetime,date,timedelta
from pathlib import Path
from zoneinfo import ZoneInfo
assert os.getenv("GITHUB_ACTIONS")=="true" and os.getenv("DRY_RUN")=="1" and os.getenv("ALLOW_REAL_ORDER")=="0" and os.getenv("KIS_ENV")=="practice"
def guard(event,args):
    if event in {"socket.connect","socket.connect_ex","socket.getaddrinfo","socket.sendto","subprocess.Popen","os.system","os.exec","os.spawn","os.posix_spawn","sqlite3.connect"}:
        raise RuntimeError("No DB/source/network/process in V4 read-only compare")
sys.addaudithook(guard)
from trader.compact_core_v4.decision_events import Scope,DecisionWorkset,ClockSource
from trader.compact_core_v4.native_bar_adapter import adapt_verified_bar
from trader.compact_core_v4.native_quote_adapter import adapt_native_quote
from trader.compact_core_v4.us_native_trade_clock import native_us_trade_clock
from trader.compact_core_v4.completed_bars import IncrementalBarWindow
from trader.compact_core_v4.decision_inputs import bind_completed_bar
from trader.compact_core_v4.entry_comparison import compare_us_entry
from trader.compact_core_v4.us_entry_advisory import evaluate_us_entry_advisory,native_us_rows
from trader.us.entry_timing.opportunity import evaluate_price_opportunity,normalize_bars,select_us_executable_buy_price
from trader.us.market_calendar import regular_close_time_for_date
from trader.us.decision_evidence_5w1h import verify_decision_evidence
from trader.us.entry_exit_contract import verify_us_entry_exit_contract
def canonical(v):return json.dumps(v,sort_keys=True,separators=(",",":"),ensure_ascii=True,default=str)
def digest(v):return hashlib.sha256(canonical(v).encode()).hexdigest()
def main():
    full=json.loads(Path(sys.argv[1]).read_text())
    assert full["data_synthetic"] is True and full["formal_acceptance"] is False and full["operating_action"] is False
    if full["result"]!="ACTUAL_COHERENT_SIGNED_SIGNAL_ONLY":
        return {"result":"NO_EXACT_DA_SIGNED_SIGNAL_TO_COMPARE","da_result":full["result"],"order_authority":False,"formal_acceptance":False}
    if not full.get("actual_advisory_input"):
        raise ValueError("missing exact original evaluator trace")
    args=full["actual_advisory_input"];out=full["actual_advisory_output"]
    assert digest(args)==full["actual_advisory_input_digest"]
    assert digest(full["native_rows"])==full["native_minute_digest"]
    assert digest(full["actual_executable_input"])==full["actual_executable_input_digest"]
    assert verify_decision_evidence(full["decision_5w1h"]) and verify_us_entry_exit_contract(full["signed"])
    assert full["signed"]["entry_provenance"]["entry_decision_evidence_5w1h"]==full["decision_5w1h"]
    assert full["signed"]["entry_provenance"]["us_entry_opportunity_v1"]["evidence_sha256"]==out["evidence_sha256"]
    assert full["native_timing"]["evidence_sha256"]==out["evidence_sha256"] and out["broker_authorized"] is False
    now=datetime.fromisoformat(args["now_et"]);day=date.fromisoformat(full["date"])
    assert args["trade_date"]==day.isoformat() and now.astimezone(ZoneInfo("America/New_York")).date()==day
    rows=normalize_bars(full["native_rows"],trade_date=day.isoformat(),now_et=now)
    assert rows==args["verified_bars"] and len(rows)==34
    raw=dict(full["native_quote"]);assert raw==args["quote"]
    sym=full["target"];ex=raw["exchange"];assert sym==raw["symbol"]==raw["requested_symbol"]
    # These are original fixture source values, not substituted receipt time.
    proof=native_us_trade_clock(exchange=ex,local_day=raw["native_local_date"],local_time=raw["native_local_time"],
                               kst_day=raw["native_kst_date"],kst_time=raw["native_kst_time"])
    assert proof and proof["native_exchange_epoch"]==datetime.fromisoformat(raw["source_at"]).timestamp()
    raw["us_native_clock"]=proof
    # Opaque scoped fixture account/epoch from DA original lock; no new
    # portfolio lifecycle or authority is fabricated for this comparison.
    scope=Scope("US",raw["scope_sha256"],day,"coherent-s11-epoch")
    q=adapt_native_quote(raw,scope=scope,symbol=sym,expected_generation=raw["collector_generation"],local_sequence=1,expected_exchange=ex)
    assert q and q.event.clock_source is ClockSource.NATIVE_EXCHANGE and q.event.source_at<q.event.observed_at<now
    assert (now-q.event.observed_at).total_seconds()==raw["age_sec"]
    ny=ZoneInfo("America/New_York");start=datetime.combine(day,datetime.min.time(),tzinfo=ny).replace(hour=9,minute=30)
    close=datetime.combine(day,regular_close_time_for_date(day),tzinfo=ny)
    # One original fixture response observes all completed bars together.
    observed=datetime.fromisoformat(full["native_minute_fixture_observed_at"])
    w=IncrementalBarWindow(scope,sym,"KIS_OVERSEAS_1M","coherent-s11-native-minute-observation",session_open=start,recent_limit=15)
    bars=[]
    for i,row in enumerate(rows):
        b=adapt_verified_bar(row,scope=scope,symbol=sym,source="KIS_OVERSEAS_1M",generation="coherent-s11-native-minute-observation",
             local_sequence=i,observed_at=observed,session_open=start,session_close=close,verified_native_scope=True)
        assert b and w.add(b)=="ADDED";bars.append(b)
    members=frozenset(s for s,_ in full["locked_pairs"]);assert sym in members and len(members)==8
    work=DecisionWorkset(scope,frozenset(),frozenset(),members,members)
    item,=bind_completed_bar(bars[-1],w.snapshot(),work)
    thresholds=out["facts"]["thresholds"]
    assert native_us_rows(item,now)==rows
    verdict=evaluate_us_entry_advisory(item,quote=q,now=now,style=args["style"],prep=args["prep"],
                                       thresholds=thresholds,verified_quote_owner=True,max_quote_age=timedelta(seconds=5))
    diffs=sorted(k for k in verdict.keys()|out.keys() if verdict.get(k)!=out.get(k))
    assert not diffs,diffs
    pair=compare_us_entry(item,full_bars=tuple(bars),session_open=start,quote=q,now=now,style=args["style"],prep=args["prep"],
                        thresholds=thresholds,verified_quote_owner=True,max_quote_age=timedelta(seconds=5))
    assert pair.identical and pair.full_bar_count==34
    py_args=dict(args);py_args["now_et"]=now;py_args["feature_scope"]=tuple(py_args["feature_scope"]) if py_args.get("feature_scope") is not None else None
    assert evaluate_price_opportunity(**py_args)==out
    limit=select_us_executable_buy_price(**full["actual_executable_input"])
    assert list(limit)==full["actual_executable_output"] and limit[0]==full["limit"]
    # No V4 risk/BUY policy input invented: comparison is exact timing+price
    # on authenticated-by-fixture observations only; final slot/account
    # reservation, original setup/5W1H retention are separately unproven.
    return {"result":"READONLY_V4_NATIVE_TIMING_AND_EXECUTABLE_PRICE_MATCH","source_data_synthetic":True,"target":sym,
            "actual_da_state":out["state"],"actual_v4_state":verdict["state"],"actual_da_evidence_sha":out["evidence_sha256"],
            "actual_v4_evidence_sha":verdict["evidence_sha256"],"difference_fields":diffs,"bars":pair.full_bar_count,
            "native_clock":"NATIVE_EXCHANGE_FIXTURE","source_receipt_distinct":True,"exec_limit":limit[0],"exec_reason":limit[1],
            "actual_da_qty":full["qty"],"v4_qty":None,"da_original_signed_contract_sha":full["signed"]["sha256"],
            "v4_original_contract_producer_proven":False,"v4_full_admission_proven":False,"order_authority":False,"formal_acceptance":False}
if __name__=="__main__":print("S11_COHERENT_NATIVE_V4_COMPARE="+canonical(main()),flush=True)
