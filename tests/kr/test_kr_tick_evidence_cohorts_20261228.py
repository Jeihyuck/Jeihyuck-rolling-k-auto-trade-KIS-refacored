"""Synthetic offline paired-tick cohorts; no original records or credentials."""
from datetime import datetime,timedelta
import json
from scripts.kr_tick_evidence_cohorts import analyze_logs

SHA="a"*40
DAY="2026-01-05"
START=DAY+"T09:30:00+09:00"
STOP=DAY+"T10:00:00+09:00"


def block(i=1, start=START, *, sha=SHA, status="OK_NO_TRADE",
          before="",after="", done=True, trace_changes=None, end_run=None):
    run=f"synthetic-{i}"
    trace={
        "run_id":run, "scope":"serial_tick_through_run_once",
        "context":{"checkout_sha":sha,"tick_index":i,"session_kind":"am","result_status":status},
        "observed_window_ms":100000,"invalid":0,"overflow":0,
        "spans":[
            {"stage":"engine_run","offset_ms":0,"duration_ms":80000,"outcome":"OK","attributed":False},
            {"stage":"entry.candidate_scoped_compute","offset_ms":10000,"duration_ms":20000,"outcome":"OK","attributed":True},
            {"stage":"entry.candidate_scoped_compute.child","offset_ms":12000,"duration_ms":10000,"outcome":"OK","attributed":True},
            {"stage":"entry.order_submit","offset_ms":30000,"duration_ms":10000,"outcome":"OK","attributed":True},
        ],
    }
    trace.update(trace_changes or {})
    finish=(datetime.fromisoformat(start)+timedelta(seconds=100)).isoformat()
    return "\n".join([
        f"[PB1][TICK][CALL_RUN_ONCE] kind=am now={start} session_end={DAY}T12:55:00+09:00",
        before, "[PB1][STAGE][END] stage=entry.order_submit elapsed=10",after,
        "[KR_CRITICAL_PATH][TICK] "+json.dumps(trace),
        f"[KR_LATENCY][TICK_END] kind=am index={i} total_elapsed_s=100 result_status={status} sha={sha} outer=X tick_run_id={end_run or run}",
        f"[PB1][TICK][DONE] kind=am now={finish} result_status={status}" if done else "",
    ])


def recovery(i, value=40):
    return f"[KR_RECONCILE][TOTAL] elapsed_ms={value*1000} mode=FULL_RECOVERY run_id=synthetic-{i}"


def test_after_submit_cohort_and_overlap_not_inclusive_sum():
    r=analyze_logs([block(after=recovery(1)),block(2,before=recovery(2)),
                    block(3,after=recovery(99))],sha=SHA)
    c=r["labeled_reconcile_cohorts"]
    assert c["FULL_RECOVERY_AFTER_SUBMIT"]["ticks"]==1
    assert c["FULL_RECOVERY_AFTER_SUBMIT"]["tail_monotonic_sec"]["mean"]==60
    assert c["FULL_RECOVERY_AFTER_SUBMIT"]["recovery_stopwatch_sec"]["mean"]==40
    assert c["NO_MATCHING_FULL_RECOVERY_LOG"]["ticks"]==2
    assert c["NO_MATCHING_FULL_RECOVERY_LOG"]["recovery_stopwatch_sec"]["mean"] is None
    coverage=r["coverage_monotonic"]
    assert coverage["covered_union_sec"]==90
    assert coverage["unattributed_union_sec"]==210
    assert coverage["weighted_unattributed_pct"]==70
    assert coverage["overlap_sec"]["mean"]==10
    assert r["end_to_end_speed_target_proven"] is False


def test_duplicate_wrong_sha_missing_and_ambiguous_recovery_fail_closed():
    truncated=block(8).split("[KR_CRITICAL_PATH]",1)[0]
    complete=block(9)
    wrong=block(2,sha="b"*40)
    r=analyze_logs([block(),block(),wrong,truncated,complete,
        block(3,end_run="different"),block(4,after=recovery(4)+"\n"+recovery(4)),
        block(5,trace_changes={"overflow":1})],sha=SHA)
    assert r["matched_ticks"]==3
    m=r["missing_or_rejected_blocks"]
    assert m["DUPLICATE_RUN_ID"]==2 and m["OTHER_SHA"]==1
    assert m["MISSING_OR_AMBIGUOUS_TRACE_END"]==1
    assert m["TRACE_IDENTITY_OR_WINDOW_UNPROVEN"]==1
    assert r["labeled_reconcile_cohorts"]["UNPROVEN"]["ticks"]==2
    assert r["coverage_monotonic"]["complete_spans_ticks"]==2


def test_window_uses_actual_start_and_done_not_stage_clock_or_failure_as_judgment():
    lines=[
        block(1,DAY+"T09:29:00+09:00"),
        block(2,START),block(3,DAY+"T09:35:00+09:00",status="DEGRADED_BALANCE_UNKNOWN"),
        block(4,DAY+"T09:40:00+09:00",done=False),
        block(5,DAY+"T09:59:30+09:00"),block(6,DAY+"T10:02:00+09:00"),
        block(7,DAY+"T09:50:00+09:00").split("[KR_CRITICAL_PATH]",1)[0],
    ]
    r=analyze_logs(lines,sha=SHA,window_start=START,window_end=STOP)
    w=r["window"]
    assert w["paired_tick_starts"]==4 and w["paired_tick_completions"]==3
    assert w["normal_candidate_bearing_start_count"]==3
    assert w["start_statuses"]["DEGRADED_BALANCE_UNKNOWN"]==1
    assert w["last_in_window_to_next_normal_candidate_tick_start_sec"]==150
    assert w["normal_candidate_tick_start_spacing_sec"]["n"]==2
    assert w["missing_or_rejected_starts"]=={"MISSING_OR_AMBIGUOUS_TRACE_END":1}
    assert r["missing_done_wall_clock"]==1


def test_attested_activity_never_default_zero_and_block_metrics_not_sql_wall():
    after="\n".join([
        recovery(1), "[DB][CONNECT_ARGS][TIMEOUTS] lock_connection=0",
        "[DB][READ][PATH] op=orders.get_open_orders active_tx=0",
        "[DB][RETRY] op=load_price_daily attempt=1/5 err=synthetic sleep=1.2s",
        "[DB][LEDGER_EVENT][APPEND][OK] event_type=ORDER_SKIP attempt=1 elapsed=0.5",
        "[KR_KIS_HTTP][ATTEMPT] rid=s1 method=GET endpoint=inquire-balance",
        "[KR_KIS_HTTP][RESPONSE] rid=s1 endpoint=inquire-balance status=200 elapsed_sec=3",
        "[KR_KIS_HTTP][ATTEMPT] rid=s2 method=GET endpoint=inquire-price",
        "[KR_KIS_HTTP][NETWORK_ERROR] rid=s2 endpoint=inquire-price type=X elapsed_sec=2",
        "[KR_KIS_HTTP][RESPONSE] rid=unbound endpoint=inquire-price status=200 elapsed_sec=1",
        "[KR_EVENT_TO_ORDER] event_to_order_attribution=UNVERIFIED",
    ])
    evidence={"synthetic-1":{"checkout_sha":SHA,"common":"ACTIVE_ATTESTED"},
              "synthetic-2":{"checkout_sha":SHA,"common":"EMPTY_ATTESTED","independent":"EMPTY_ATTESTED"}}
    r=analyze_logs([block(after=after),block(2),block(3)],sha=SHA,activity=evidence)
    assert r["labeled_cohorts_by_caller_attested_activity"]["ACTIVITY_ATTESTED"]["FULL_RECOVERY_AFTER_SUBMIT"]["ticks"]==1
    assert r["labeled_cohorts_by_caller_attested_activity"]["BOTH_LEDGERS_EMPTY_ATTESTED"]["NO_MATCHING_FULL_RECOVERY_LOG"]["ticks"]==1
    assert r["labeled_cohorts_by_caller_attested_activity"]["ACTIVITY_UNVERIFIED"]["NO_MATCHING_FULL_RECOVERY_LOG"]["ticks"]==1
    m=r["block_observations"]
    assert m["http_attempt_rids_by_endpoint"]=={"inquire-balance":1,"inquire-price":1}
    assert m["http_completed_outcomes"]=={"RESPONSE":1,"NETWORK_ERROR":1}
    assert m["http_stopwatch_sum_sec_not_wall"]=={"inquire-balance":3,"inquire-price":2}
    assert m["ledger_append_sum_sec_not_wall"]=={"ORDER_SKIP":.5}
    assert m["totals"]["ambiguous_http_rids"]==1
    assert m["db_retry_scheduled_not_actual_sleep_sec"]==1.2
    assert m["attribution"]=="CALL_TO_TRACE_LOG_BLOCK_NOT_RUN_MONOTONIC"
    assert not m["sql_statement_count_proven"]
    assert not r["signal_to_kis_send_sla_proven"]
    assert not r["broker_fill_to_atomic_db_sla_proven"]
