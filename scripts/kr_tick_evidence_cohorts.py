#!/usr/bin/env python3
"""Offline KR post-entry reconciliation / judgment evidence, no broker or DB access.

Exact serial tick identity and process-local monotonic span offsets are required.
Textual DB/KIS markers can interleave unrelated observers: count them as bounded
log-block evidence, not run-scoped SQL counts or monotonic stage attribution.
"""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from datetime import datetime, timedelta
import json
from math import ceil, isfinite
from pathlib import Path
import re
from statistics import mean

CALL = re.compile(r"\[PB1\]\[TICK\]\[CALL_RUN_ONCE\] kind=(\S+) now=(\S+) session_end=(\S+)")
END = re.compile(r"\[KR_LATENCY\]\[TICK_END\] kind=(\S+) index=(\d+) total_elapsed_s=(\S+) result_status=(\S+) sha=([0-9a-f]{40}) .*?tick_run_id=(\S+)")
DONE = re.compile(r"\[PB1\]\[TICK\]\[DONE\] kind=(\S+) now=(\S+) result_status=(\S+)")
TRACE = "[KR_CRITICAL_PATH][TICK] "
SUBMIT_END = "[PB1][STAGE][END] stage=entry.order_submit "
FULL = re.compile(r"\[KR_RECONCILE\]\[TOTAL\] elapsed_ms=([\d.]+) mode=(\S+) run_id=(\S+)")
HTTP = re.compile(r"\[KR_KIS_HTTP\]\[(ATTEMPT|RESPONSE|NETWORK_ERROR)\] rid=(\S+).*?endpoint=(\S+)")
HTTP_ELAPSED = re.compile(r"elapsed_sec=([\d.]+)")
DB_READ = re.compile(r"\[DB\]\[READ\]\[PATH\] op=(\S+)")
DB_RETRY = re.compile(r"\[DB\]\[RETRY\] op=(\S+).*?sleep=([\d.]+)s")
LEDGER = re.compile(r"\[DB\]\[LEDGER_EVENT\]\[APPEND\]\[OK\] event_type=(\S+) attempt=\d+ elapsed=([\d.]+)")
DEFER = re.compile(r"\[KR_RECONCILE_LANES\]\[(\w+)\].*?deferred=(\d+)")
NORMAL = {"OK", "OK_NO_TRADE", "OK_TRADE"}


def _kst(value):
    try:
        parsed = datetime.fromisoformat(value)
        return parsed if parsed.utcoffset() == timedelta(hours=9) else None
    except (TypeError, ValueError):
        return None


def _num(value):
    try:
        n = float(value)
        return n if isfinite(n) and n >= 0 else None
    except (TypeError, ValueError, OverflowError):
        return None


def _stats(values):
    values = sorted(values)
    if not values:
        return {"n": 0, "mean": None, "p50": None, "p95": None, "max": None}
    return {
        "n": len(values), "mean": round(mean(values), 3),
        "p50": round(values[ceil(.5*len(values))-1], 3),
        "p95": round(values[ceil(.95*len(values))-1], 3),
        "max": round(values[-1], 3),
    }


def _union(intervals):
    total = end = 0.
    for a, b in sorted(intervals):
        total += max(0., b - max(a, end))
        end = max(end, b)
    return total


def _block_metrics(lines):
    # No raw IDs/payload/order data enter report. A unique rid pair is only a
    # local HTTP stopwatch; its elapsed interval is not aligned to KRStageTrace.
    db_reads = Counter()
    retries = Counter()
    scheduled_sleep = []
    connects = 0
    ledger_elapsed=defaultdict(list)
    http = defaultdict(list)
    events = defers = 0
    for line in lines:
        if "[DB][CONNECT_ARGS][TIMEOUTS]" in line and "lock_connection=0" in line:
            connects += 1
        if m := DB_READ.search(line):
            db_reads[m[1]] += 1
        if m := DB_RETRY.search(line):
            retries[m[1]] += 1
            if (v := _num(m[2])) is not None:
                scheduled_sleep.append(v)
        if m := LEDGER.search(line):
            if (v := _num(m[2])) is not None:
                ledger_elapsed[m[1]].append(v)
        if m := HTTP.search(line):
            kind, rid, endpoint = m.groups()
            elapsed = HTTP_ELAPSED.search(line)
            http[rid].append((kind, endpoint, _num(elapsed[1]) if elapsed else None))
        if "[KR_EVENT_TO_ORDER]" in line and "event_to_order_attribution=UNVERIFIED" in line:
            events += 1
        if m := DEFER.search(line):
            defers += int(m[2])
    attempts = Counter()
    outcomes = Counter()
    durations = defaultdict(list)
    ambiguous = 0
    for records in http.values():
        kinds = [r[0] for r in records]
        if (len(records) not in (1, 2) or kinds[0] != "ATTEMPT"
                or (len(records) == 2 and (
                    kinds[1] not in ("RESPONSE", "NETWORK_ERROR")
                    or records[0][1] != records[1][1] or records[1][2] is None))):
            ambiguous += 1
            continue
        attempts[records[0][1]] += 1
        if len(records) == 2:
            outcomes[records[1][0]] += 1
            durations[records[0][1]].append(records[1][2])
    return {
        "db_config_markers": connects, "db_read_path_markers": db_reads,
        "db_retry_markers": retries, "db_retry_scheduled_sleep_sec": scheduled_sleep,
        "ledger_append_elapsed_sec":ledger_elapsed,
        "http_attempt_rids": attempts, "http_completed_outcomes": outcomes,
        "http_elapsed_sec": durations, "ambiguous_http_rids": ambiguous,
        "event_to_order_unverified_markers": events,
        "reported_reconcile_deferral_count": defers,
    }


def _paired_block(lines, sha):
    call = CALL.search(lines[0])
    kind, raw_start, raw_end = call.groups()
    started, limit = _kst(raw_start), _kst(raw_end)
    if not started or not limit or started.date() != limit.date() or started > limit:
        return None, "INVALID_CALL"
    traces = [(i,l) for i,l in enumerate(lines) if TRACE in l]
    ends = [(i,m) for i,l in enumerate(lines) if (m := END.search(l))]
    dones = [(i,m) for i,l in enumerate(lines) if (m := DONE.search(l))]
    if len(traces) != 1 or len(ends) != 1:
        return None, "MISSING_OR_AMBIGUOUS_TRACE_END"
    ti, line = traces[0]; ei, end = ends[0]
    if ei <= ti:
        return None, "TRACE_END_ORDER_UNPROVEN"
    ek, index, elapsed, status, actual_sha, run_id = end.groups()
    if actual_sha != sha:
        return None, "OTHER_SHA"
    try:
        trace = json.loads(line.split(TRACE, 1)[1])
        ctx = trace["context"]
        window = _num(trace["observed_window_ms"])
        elapsed = _num(elapsed)
        if (trace["run_id"] != run_id or ctx["checkout_sha"] != sha
                or str(ctx["tick_index"]) != index or ctx["session_kind"] != kind or ek != kind
                or ctx["result_status"] != status or trace["scope"] != "serial_tick_through_run_once"
                or window is None or elapsed is None or abs(window/1000-elapsed) > max(.25,elapsed*.05)
                or not isinstance(trace["spans"], list)):
            return None, "TRACE_IDENTITY_OR_WINDOW_UNPROVEN"
    except (ValueError, TypeError, KeyError):
        return None, "MALFORMED_TRACE"
    done = None
    if len(dones) == 1:
        di, dm = dones[0]
        dk, raw_done, ds = dm.groups()
        candidate = _kst(raw_done)
        if (di > ei and candidate and candidate.date()==started.date()
                and candidate >= started and dk == kind and ds == status):
            done = candidate
    # Compute union of the known, attributed intervals only. Parent
    # engine_run and missing/overflowed spans must never create coverage.
    intervals = []; candidate_stage = False; submits = []
    valid_spans = True
    for sp in trace["spans"]:
        try:
            offset, length = _num(sp["offset_ms"]), _num(sp["duration_ms"])
            if offset is None or length is None or offset + length > window + .01:
                valid_spans = False; break
            if sp.get("attributed") is True:
                intervals.append((offset, min(window,offset+length)))
            if sp.get("stage") == "entry.candidate_scoped_compute" and sp.get("outcome") == "OK":
                candidate_stage = True
            if sp.get("stage") == "entry.order_submit" and sp.get("outcome") == "OK":
                submits.append(offset+length)
        except (TypeError, KeyError):
            valid_spans = False; break
    try:
        complete_trace = valid_spans and not int(trace.get("overflow") or 0) and not int(trace.get("invalid") or 0)
    except (TypeError,ValueError):
        complete_trace = False
    coverage = None
    if complete_trace:
        covered = _union(intervals)
        coverage = {"covered_sec": covered/1000, "unattributed_sec": max(0,window-covered)/1000,
                    "overlap_sec": max(0,sum(b-a for a,b in intervals)-covered)/1000,
                    "unattributed_pct": 100*(window-covered)/window if window else None}
    # Only one successful monotonic submit span AND one textual end marker.
    # The subsequent TOTAL stopwatch is same run_id, but lacks matching
    # monotonic start/end offsets, so do not subtract it from tail or union.
    rec_class, rec_sec, tail_sec = "UNPROVEN", None, None
    submit_ends = [i for i,l in enumerate(lines[:ti]) if SUBMIT_END in l]
    if complete_trace and len(submits)==len(submit_ends)==1:
        tail_sec = (window-submits[0])/1000
        after = [m for l in lines[submit_ends[0]+1:ti] if (m := FULL.search(l))
                 and m[2]=="FULL_RECOVERY" and m[3]==run_id]
        if len(after)==1 and (rec_sec := _num(after[0][1])) is not None:
            rec_class = "FULL_RECOVERY_AFTER_SUBMIT"; rec_sec /= 1000
        elif not after:
            rec_class = "NO_MATCHING_FULL_RECOVERY_LOG"
    return {
        "run_id": run_id, "started": started, "done": done, "kind": kind,
        "status": status, "wall_tick_sec": elapsed, "window_sec": window/1000,
        "coverage": coverage, "candidate_stage": complete_trace and candidate_stage,
        "rec_class": rec_class, "rec_sec": rec_sec, "tail_sec": tail_sec,
        "block_metrics": {
            **_block_metrics(lines[:ti]),
            "post_trace_event_to_order_unverified_markers":sum(
                "[KR_EVENT_TO_ORDER]" in l and "event_to_order_attribution=UNVERIFIED" in l for l in lines[ti:]),
        },
    }, None


def _activity_class(row, evidence, sha):
    # Caller-provided read-only ledger attestations are never broker proof.
    # Absent/mismatched evidence MUST NOT be transformed into zero activity.
    record = evidence.get(row["run_id"]) if isinstance(evidence,dict) else None
    if not isinstance(record,dict) or record.get("checkout_sha") != sha:
        return "ACTIVITY_UNVERIFIED"
    common, independent = record.get("common"), record.get("independent")
    if "ACTIVE_ATTESTED" in (common, independent):
        return "ACTIVITY_ATTESTED"
    if common == independent == "EMPTY_ATTESTED":
        return "BOTH_LEDGERS_EMPTY_ATTESTED"
    return "ACTIVITY_UNVERIFIED"


def _rec_report(rows):
    result = {}
    for label in ("FULL_RECOVERY_AFTER_SUBMIT","NO_MATCHING_FULL_RECOVERY_LOG","UNPROVEN"):
        cohort = [r for r in rows if r["rec_class"]==label]
        result[label] = {"ticks":len(cohort),
            "tail_monotonic_sec":_stats([r["tail_sec"] for r in cohort if r["tail_sec"] is not None]),
            "recovery_stopwatch_sec":_stats([r["rec_sec"] for r in cohort if r["rec_sec"] is not None]),
            "whole_tick_sec":_stats([r["wall_tick_sec"] for r in cohort])}
    return result


def _coverage_report(rows):
    measured=[r["coverage"] for r in rows if r["coverage"] is not None]
    covered=sum(c["covered_sec"] for c in measured)
    unmeasured=sum(c["unattributed_sec"] for c in measured)
    return {"complete_spans_ticks":len(measured), "covered_union_sec":round(covered,3),
            "unattributed_union_sec":round(unmeasured,3),
            "weighted_unattributed_pct":round(100*unmeasured/(covered+unmeasured),3)
                if covered+unmeasured else None,
            "unattributed_sec":_stats([c["unattributed_sec"] for c in measured]),
            "unattributed_pct":_stats([c["unattributed_pct"] for c in measured if c["unattributed_pct"] is not None]),
            "overlap_sec":_stats([c["overlap_sec"] for c in measured])}


def _merge_block_metrics(rows):
    totals = Counter(); reads = Counter(); retries = Counter(); attempts = Counter(); outcomes = Counter()
    durations = defaultdict(list); sleeps=[]; ledger=defaultdict(list)
    for r in rows:
        m=r["block_metrics"]
        for k in ("db_config_markers","ambiguous_http_rids","event_to_order_unverified_markers","post_trace_event_to_order_unverified_markers","reported_reconcile_deferral_count"):
            totals[k]+=m[k]
        reads.update(m["db_read_path_markers"]); retries.update(m["db_retry_markers"])
        attempts.update(m["http_attempt_rids"]); outcomes.update(m["http_completed_outcomes"])
        sleeps.extend(m["db_retry_scheduled_sleep_sec"])
        for endpoint, values in m["http_elapsed_sec"].items():
            durations[endpoint].extend(values)
        for event,values in m["ledger_append_elapsed_sec"].items():
            ledger[event].extend(values)
    return {"attribution":"CALL_TO_TRACE_LOG_BLOCK_NOT_RUN_MONOTONIC","totals":dict(totals),
            "db_read_path_markers_by_op":dict(reads), "db_retry_markers_by_op":dict(retries),
            "db_retry_scheduled_not_actual_sleep_sec":sum(sleeps),
            "http_attempt_rids_by_endpoint":dict(attempts), "http_completed_outcomes":dict(outcomes),
            "http_stopwatch_sec_by_endpoint":{k:_stats(v) for k,v in durations.items()},
            "http_stopwatch_sum_sec_not_wall":{k:round(sum(v),3) for k,v in durations.items()},
            "ledger_append_stopwatch_sec_by_type":{k:_stats(v) for k,v in ledger.items()},
            "ledger_append_sum_sec_not_wall":{k:round(sum(v),3) for k,v in ledger.items()},
            "sql_statement_count_proven":False, "db_call_wall_time_proven":False}


def analyze_logs(contents, *, sha, window_start=None, window_end=None, activity=None):
    if (window_start is None)!=(window_end is None) or (
        window_start is not None and (not _kst(window_start) or not _kst(window_end)
                                      or _kst(window_start)>=_kst(window_end))):
        raise ValueError("exact KST start/end required")
    missing=Counter(); pairs=[]; rejected=[]
    def finish(block):
        row, reason = _paired_block(block,sha)
        if row is None:
            missing[reason]+=1
            rejected.append((_kst(CALL.search(block[0])[2]),reason))
        else: pairs.append(row)
    for text in contents:
        block=None
        for line in text.splitlines():
            if CALL.search(line):
                if block:finish(block)
                block=[line]
            elif block is not None:
                block.append(line)
        if block:finish(block)
    counts=Counter(r["run_id"] for r in pairs)
    rows=[r for r in pairs if counts[r["run_id"]]==1]
    missing["DUPLICATE_RUN_ID"]=sum(n for n in counts.values() if n>1)
    statuses=Counter(r["status"] for r in rows)
    labels=[r for r in rows if r["status"]=="OK_NO_TRADE"]
    by_activity={k:_rec_report([r for r in labels if _activity_class(r,activity,sha)==k])
        for k in ("ACTIVITY_ATTESTED","BOTH_LEDGERS_EMPTY_ATTESTED","ACTIVITY_UNVERIFIED")}
    info={
        "matched_ticks":len(rows), "missing_or_rejected_blocks":dict(missing), "statuses":dict(statuses),
        "missing_done_wall_clock":sum(r["done"] is None for r in rows),
        "full_tick_sec":_stats([r["wall_tick_sec"] for r in rows]),
        "labeled_ok_no_trade_count":len(labels), "labeled_reconcile_cohorts":_rec_report(labels),
        "labeled_cohorts_by_caller_attested_activity":by_activity,
        "coverage_monotonic":_coverage_report(rows),
        "coverage_normal_label_monotonic":_coverage_report([r for r in rows if r["status"] in NORMAL]),
        "block_observations":_merge_block_metrics(rows),
        "signal_to_kis_send_sla_proven":False, "broker_fill_to_atomic_db_sla_proven":False,
        "end_to_end_speed_target_proven":False,
    }
    if window_start is not None:
        a,b=_kst(window_start),_kst(window_end)
        starts=[r for r in rows if a<=r["started"]<b]
        completions=[r for r in rows if r["done"] is not None and a<=r["done"]<b]
        normal_judgment=sorted((r for r in rows if r["status"] in NORMAL and r["candidate_stage"]),
                               key=lambda r:r["started"])
        selected=[r for r in normal_judgment if a<=r["started"]<b]
        # Only adjacent same-kind, same-day exact candidate-bearing tick
        # starts. They express a judgment-containing TICK cadence, not the
        # exchange signal or candidate-stage actual wall timestamp.
        gaps=[]; next_gap=None
        for left,right in zip(normal_judgment,normal_judgment[1:]):
            if left["kind"]!=right["kind"] or left["started"].date()!=right["started"].date():
                continue
            if a<=left["started"]<b:
                gap=(right["started"]-left["started"]).total_seconds()
                if gap<=0:continue
                if right["started"]<b:gaps.append(gap)
                else:next_gap=gap
        info["window"]={
            "paired_tick_starts":len(starts), "paired_tick_completions":len(completions),
            "start_statuses":dict(Counter(r["status"] for r in starts)),
            "normal_candidate_bearing_start_count":len(selected),
            "missing_or_rejected_starts":dict(Counter(reason for when,reason in rejected if when and a<=when<b)),
            "duplicate_run_starts_excluded":sum(1 for r in pairs if counts[r["run_id"]]>1 and a<=r["started"]<b),
            "coverage_monotonic":_coverage_report(starts),
            "normal_candidate_tick_start_spacing_sec":_stats(gaps),
            "last_in_window_to_next_normal_candidate_tick_start_sec":next_gap,
            "clock_basis":"CALL_RUN_ONCE_WALL_KST_NOT_DECISION_TIMESTAMP",
            "start_block_observations":_merge_block_metrics(starts),
        }
    return info


def main():
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument("logs",nargs="+",type=Path)
    ap.add_argument("--sha", required=True)
    ap.add_argument("--window-start");ap.add_argument("--window-end")
    ap.add_argument("--activity-attestations",type=Path)
    args=ap.parse_args()
    if not re.fullmatch("[0-9a-f]{40}",args.sha):
        ap.error("exact 40-digit SHA required")
    # Pass each file separately to prevent pairing markers across truncations.
    evidence=json.loads(args.activity_attestations.read_text()) if args.activity_attestations else None
    result=analyze_logs((p.read_text(errors="replace",encoding="utf-8") for p in args.logs),
        sha=args.sha,window_start=args.window_start,window_end=args.window_end,activity=evidence)
    print(json.dumps(result,ensure_ascii=False,indent=2,sort_keys=True))


if __name__=="__main__":
    main()
