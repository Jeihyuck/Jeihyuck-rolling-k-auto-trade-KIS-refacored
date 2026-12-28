"""Fail-closed offline P0 operational SLA evidence audit."""
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path


def module():
    path = Path(__file__).resolve().parents[2] / "scripts" / "kr_p0_latency_acceptance.py"
    spec = spec_from_file_location("kr_p0_latency_acceptance", path)
    mod = module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


SHA = "a" * 40
OTHER = "b" * 40


def log(day, elapsed, *, sha=SHA, status="OK", tick_id="sample"):
    return (f"{day} 09:32:00 [KR_LATENCY][TICK_END] kind=am "
            f"index=2 total_elapsed_s={elapsed:.3f} result_status={status} "
            f"sha={sha} run_id=sample tick_run_id={tick_id}")


def test_successful_fast_ticks_still_not_accepted_without_other_sla_proofs():
    audit = module()
    logs = "\n".join([
        log("2026-12-03", 42.0) for _ in range(10)
    ] + [
        log("2026-12-04", 35.0) for _ in range(10)
    ])
    out = audit.analyze_log(logs, sha=SHA)
    assert out["tick_count"] == 20
    assert out["tick_p95_sec"] == 42.0
    assert out["operational_acceptance"] == "NOT_PROVEN"
    assert "FULL_CYCLE_95_PERCENT_ATTRIBUTION_NOT_PROVEN" in out["missing_gates"]
    assert "EVENT_TO_ORDER_SLA_NOT_PROVEN" in out["missing_gates"]
    assert "ATOMIC_FILL_SLA_NOT_PROVEN" in out["missing_gates"]


def test_failures_and_timeouts_count_toward_p95_not_only_success_ticks():
    audit = module()
    logs = "\n".join([
        log("2026-12-03", 25.0, tick_id=f"tick-{i}") for i in range(19)
    ] + [log("2026-12-04", 110.0, status="TIMEOUT", tick_id="tick-19")])
    out = audit.analyze_log(logs, sha=SHA, min_ticks=20, min_days=2)
    assert out["unique_ticks_by_day"] == {"2026-12-03": 19, "2026-12-04": 1}
    assert "INSUFFICIENT_UNIQUE_TICK_SAMPLE" not in out["missing_gates"]
    assert "INSUFFICIENT_DISTINCT_DAYS" not in out["missing_gates"]
    assert "DUPLICATE_TICK_ID_LOG_ROWS" not in out["missing_gates"]
    assert out["tick_p95_sec"] == 25.0
    assert out["tick_p99_sec"] == 110.0
    assert out["tick_max_sec"] == 110.0
    assert out["status_counts"]["TIMEOUT"] == 1
    assert "INSUFFICIENT_PER_DAY_UNIQUE_TICK_SAMPLE" in out["missing_gates"]


def test_wrong_code_sha_is_not_counted_as_current_performance():
    audit = module()
    logs = "\n".join([log("2026-12-03", 2.0, sha=OTHER),
                         log("2026-12-03", 65.0, sha=SHA)])
    out = audit.analyze_log(logs, sha=SHA)
    assert out["tick_count"] == 1
    assert out["rejected_other_sha"] == 1
    assert out["tick_p95_sec"] == 65.0
    assert "P95_TICK_TARGET_NOT_PROVEN" in out["missing_gates"]


def test_stage_root_coverage_cannot_be_misrepresented_as_full_tick():
    audit = module()
    logs = (
        '2026-12-03 09:32:00 [KR_CRITICAL_PATH][RUN] '
        '{"scope":"run_once_entry_to_engine_exit","coverage_pct":99.9}'
    )
    out = audit.analyze_log(logs, sha=SHA, min_ticks=1, min_days=0)
    assert out["root_trace_count"] == 1
    assert out["root_stage_coverage_p50_pct"] == 99.9
    assert out["full_cycle_stage_attribution_proven"] is False
    assert out["operational_acceptance"] == "NOT_PROVEN"


def test_full_serial_tick_trace_is_sha_scoped_and_never_auto_accepted():
    from scripts.kr_p0_latency_acceptance import analyze_log
    import json

    sha = "b" * 40
    marker = "[KR_CRITICAL_PATH][TICK] "
    trace = {
        "scope": "serial_tick_through_run_once", "coverage_pct": 97.0,
        "overflow": 0, "context": {"checkout_sha": sha, "tick_index": 1},
    }
    other = {**trace, "context": {"checkout_sha": "c" * 40, "tick_index": 2}}
    result = analyze_log(
        marker + json.dumps(trace) + "\n" + marker + json.dumps(other),
        sha=sha, min_ticks=0, min_days=0,
    )
    assert result["serial_tick_trace_count"] == 1
    assert result["serial_tick_stage_coverage_p95_pct"] == 97.0
    assert result["full_cycle_stage_attribution_proven"] is False
    assert result["operational_acceptance"] == "NOT_PROVEN"


def test_identical_log_lines_cannot_fake_sixty_operating_ticks():
    import json
    audit = module()
    line = log("2026-12-03", 3.0)
    repeated = "\n".join([line] * 40 + [log("2026-12-04", 3.0)] * 40)
    result = audit.analyze_log(repeated, sha=SHA)
    assert result["tick_count"] == 80
    assert result["unique_tick_count"] == 1
    assert result["duplicate_tick_rows"] == 79
    assert "INSUFFICIENT_UNIQUE_TICK_SAMPLE" in result["missing_gates"]
    assert "DUPLICATE_TICK_ID_LOG_ROWS" in result["missing_gates"]
    assert result["operational_acceptance"] == "NOT_PROVEN"


def test_full_coverage_requires_matching_unique_sha_tick_status_and_root_wall_time():
    import json
    audit = module()
    p = {
        "run_id":"run-uuid-unique", "scope":"serial_tick_through_run_once",
        "observed_window_ms":10000, "covered_ms":9700,
        "unattributed_ms":300, "coverage_pct":97, "overflow":0, "invalid":0,
        "context":{"checkout_sha":SHA,"tick_index":1,
                   "session_kind":"am","result_status":"OK"},
        "spans":[{"stage":"exit.evaluate","duration_ms":9700,"attributed":True}],
    }
    def end(status="OK"):
        return ("2026-12-03 09:32:00 [KR_LATENCY][TICK_END] kind=am "
                "index=1 total_elapsed_s=10.0 result_status=" + status +
                " sha=" + SHA + " run_id=outer tick_run_id=run-uuid-unique")
    marker = "[KR_CRITICAL_PATH][TICK] "
    good = audit.analyze_log(end()+"\n"+marker+json.dumps(p),
                             sha=SHA,min_ticks=1,min_days=1)
    assert good["matched_95pct_full_tick_traces"] == 1
    assert good["full_cycle_stage_attribution_proven"] is True
    assert good["operational_acceptance"] == "NOT_PROVEN"  # other SLAs unproven
    mismatched = audit.analyze_log(end("TIMEOUT")+"\n"+marker+json.dumps(p),
                                   sha=SHA,min_ticks=1,min_days=1)
    assert mismatched["full_cycle_stage_attribution_proven"] is False
    p["context"]["checkout_sha"] = OTHER
    invalid = audit.analyze_log(end()+"\n"+marker+json.dumps(p),
                                sha=SHA,min_ticks=1,min_days=1)
    assert invalid["full_cycle_stage_attribution_proven"] is False


def test_tick_identity_regex_matches_actual_korean_runner_log_shape():
    from scripts.kr_p0_latency_acceptance import TICK_ID_RE
    assert TICK_ID_RE.search(log("2026-12-03", 42.0)).groups() == (
        "am", "2", "sample",
    )


def test_real_runner_undated_end_uses_exact_same_kind_call_once():
    audit = module()
    call = (
        "INFO:trader.pb1_runner:[PB1][TICK][CALL_RUN_ONCE] kind=pm "
        "now=2026-12-03T13:00:00+09:00 session_end=2026-12-03T15:10:00+09:00"
    )
    end = log("2026-12-03", 30.0).split("[KR_LATENCY]", 1)[1]
    end = "INFO:trader.pb1_runner:[KR_LATENCY]" + end.replace("kind=am", "kind=pm")
    result = audit.analyze_log(call + "\n" + end, sha=SHA)
    assert result["unique_ticks_by_day"] == {"2026-12-03": 1}
    assert result["call_bound_unique_ticks"] == 1
    assert result["operational_acceptance"] == "NOT_PROVEN"
    for bad in (call.replace("kind=pm", "kind=am"),
                call.replace("+09:00", "+00:00"), call + "\n" + call,
                call + "\n" + audit.LOG_BOUNDARY, ""):
        result = audit.analyze_log(bad + "\n" + end, sha=SHA)
        assert result["unique_tick_count"] == 1
        assert result["unique_ticks_by_day"] == {}
        assert "UNDATED_UNIQUE_TICKS" in result["missing_gates"]
    result = audit.analyze_log(
        call + "\n" + end.replace(SHA, OTHER) + "\n" + end, sha=SHA
    )
    assert result["call_bound_unique_ticks"] == 0
    assert "UNDATED_UNIQUE_TICKS" in result["missing_gates"]


def test_normal_stage_diagnostics_require_exact_identity_and_use_union():
    import json
    audit = module()
    def end(index, seconds, status="OK_NO_TRADE", sha=SHA):
        return (
            "2026-12-03 13:00:00 [KR_LATENCY][TICK_END] kind=pm "
            f"index={index} total_elapsed_s={seconds} result_status={status} "
            f"sha={sha} run_id=outer tick_run_id=t-{index}"
        )
    def trace(index, seconds, status="OK_NO_TRADE", sha=SHA):
        return "[KR_CRITICAL_PATH][TICK] " + json.dumps({
            "scope":"serial_tick_through_run_once","run_id":f"t-{index}",
            "observed_window_ms":seconds*1000,
            "context":{"checkout_sha":sha,"tick_index":index,
                       "session_kind":"pm","result_status":status},
            "spans":[
                {"stage":"engine_run","offset_ms":0,"duration_ms":20000,"attributed":False},
                {"stage":"post_capital.exit_pass","offset_ms":1000,"duration_ms":10000},
                {"stage":"post_capital.exit_pass","offset_ms":9000,"duration_ms":2000},
                {"stage":"post_capital.exit_pass.child","offset_ms":2000,"duration_ms":3000},
            ],
        })
    # Three distinct normal tick ends. Only one is paired to an exact,
    # same-SHA, same-status, nonduplicate trace. A degraded tick isn't normal.
    lines = [end(1, 30), trace(1, 30),
             end(2, 50), trace(2, 50, status="TIMEOUT"),
             end(3, 60), trace(3, 60, sha=OTHER),
             end(4, 25, status="DEGRADED_BALANCE_UNKNOWN"), trace(4, 25, "DEGRADED_BALANCE_UNKNOWN")]
    result = audit.analyze_log("\n".join(lines), sha=SHA)
    cohort = result["normal_tick_diagnostics"]
    assert cohort["unique_normal_ticks"] == 3
    assert cohort["matched_normal_traces"] == 1
    assert cohort["full_tick"]["mean_sec"] == round(140/3, 3)
    assert cohort["full_tick"]["p50_sec"] == 50
    assert cohort["full_tick"]["p95_sec"] == 60
    assert cohort["stages"]["engine_run"]["mean_sec"] == 20
    assert cohort["stages"]["post_capital.exit_pass"] == {
        "observed_count":1, "mean_sec":10.0, "p50_sec":10.0,
        "p95_sec":10.0,"max_sec":10.0, "unobserved_ticks":2,
    }
    assert cohort["stages"]["pre_reconcile_call"]["mean_sec"] is None
    assert cohort["stages"]["pre_reconcile_call"]["unobserved_ticks"] == 3
    assert result["normal_diagnostics_by_session_kind"]["pm"] == cohort
    duplicate = audit.analyze_log("\n".join(lines + [trace(1, 30)]), sha=SHA)
    assert duplicate["normal_tick_diagnostics"]["matched_normal_traces"] == 0
    assert duplicate["operational_acceptance"] == "NOT_PROVEN"
