"""KR 2026-12-03 P0-A stage trace: read-only accounting and runner wiring."""
import json
from pathlib import Path

from trader.kr.critical_path_trace import KRStageTrace


def test_union_coverage_does_not_double_count_overlapping_work():
    trace = KRStageTrace(run_id="kr-001")
    assert trace.record("pre_reconcile_call", 100.0, 104.0)
    assert trace.record("engine_initialization", 103.0, 106.0)
    observed = trace.snapshot()
    assert observed["span_count"] == 2
    assert observed["observed_window_ms"] == 6000.0
    assert observed["covered_ms"] == 6000.0
    assert observed["unattributed_ms"] == 0.0
    assert observed["overlap_ms"] == 1000.0
    assert observed["coverage_pct"] == 100.0
    assert observed["scope"] == "observed_stages_only"


def test_explicit_unattributed_gap_is_not_mislabeled_as_idle():
    trace = KRStageTrace(run_id="kr-002")
    trace.record("pre_reconcile_call", 10.0, 12.0)
    trace.record("engine_initialization", 15.0, 16.0)
    actual = trace.snapshot()
    assert actual["observed_window_ms"] == 6000.0
    assert actual["covered_ms"] == 3000.0
    assert actual["unattributed_ms"] == 3000.0
    assert actual["coverage_pct"] == 50.0
    assert [s["offset_ms"] for s in actual["spans"]] == [0.0, 5000.0]


def test_invalid_and_overflow_do_not_raise_or_corrupt_stage_count():
    trace = KRStageTrace(run_id="kr-003", max_spans=1)
    assert trace.record("bad", float("nan"), 10.0) is False
    assert trace.record("bad", 11.0, 10.0) is False
    assert trace.record("good", 0.0, 1.0) is True
    assert trace.record("overflow", 1.0, 2.0) is False
    snap = trace.snapshot()
    assert snap["span_count"] == 1
    assert snap["overflow"] == 1
    assert snap["invalid"] == 2


def test_empty_trace_marks_coverage_unknown_not_pass():
    snap = KRStageTrace(run_id="no-observation").snapshot()
    assert snap["coverage_pct"] is None
    assert snap["observed_window_ms"] == 0
    assert snap["unattributed_ms"] == 0


def test_single_structured_log_record_with_no_account_secrets():
    class Logger:
        calls = []

        def info(self, template, data):
            self.calls.append((template, data))

    trace = KRStageTrace(run_id="safe-run")
    trace.record("engine_run", 100.0, 101.0, outcome="FAILED")
    logger = Logger()
    trace.emit(logger)
    assert len(logger.calls) == 1
    template, content = logger.calls[0]
    assert template.startswith("[KR_CRITICAL_PATH][RUN]")
    payload = json.loads(content)
    assert payload["run_id"] == "safe-run"
    assert payload["spans"][0]["outcome"] == "FAILED"
    assert "account" not in content.lower()


def test_legacy_runner_hooks_preserve_separate_reconcile_and_engine_stages():
    runner = (Path(__file__).resolve().parents[2] / "trader" / "pb1_runner.py").read_text(encoding="utf-8")
    for name in (
        "pre_reconcile_call", "post_reconcile_call",
        "engine_initialization", "engine_run",
    ):
        assert f'"{name}"' in runner
    assert "kr_stage_trace.emit(logger)" in runner
    assert 'result = engine_runner.run()' in runner  # no replacement writer
    assert "reconcile_result = reconcile_kis(" in runner


def test_real_pb1_engine_stage_context_emits_trace_without_order_side_effects(monkeypatch):
    from trader.pb1_engine import PB1Engine

    engine = PB1Engine.__new__(PB1Engine)
    trace = KRStageTrace(run_id="kr-stage")
    engine._kr_stage_trace = trace
    monkeypatch.delenv("PB1_LAST_STAGE", raising=False)

    with engine._stage_timer("entry.candidate_scoped_compute"):
        pass
    with engine._stage_timer_with_timeout("exit.positions_lookup", 0):
        pass

    spans = trace.snapshot()["spans"]
    assert [span["stage"] for span in spans] == [
        "entry.candidate_scoped_compute", "exit.positions_lookup"
    ]
    assert all(span["lane"] == "PB1_ENGINE" for span in spans)
    assert all(span["duration_ms"] >= 0 for span in spans)


def test_real_stage_exception_still_records_outcome(monkeypatch):
    from trader.pb1_engine import PB1Engine

    engine = PB1Engine.__new__(PB1Engine)
    trace = KRStageTrace(run_id="kr-stage-failure")
    engine._kr_stage_trace = trace
    try:
        with engine._stage_timer("entry.buyable_gate"):
            raise ValueError("test injected failure")
    except ValueError:
        pass
    else:
        raise AssertionError("canonical stage exceptions must propagate")
    spans = trace.snapshot()["spans"]
    assert len(spans) == 1
    assert spans[0]["outcome"] == "EXCEPTION"


def test_explicit_runner_window_exposes_pre_engine_unknown_time():
    trace = KRStageTrace(run_id="bounded-run")
    trace.record("pre_reconcile_call", 4.0, 6.0)
    trace.record("engine_run", 7.0, 9.0)
    assert trace.set_window(0.0, 10.0)
    snapshot = trace.snapshot()
    assert snapshot["scope"] == "run_once_entry_to_engine_exit"
    assert snapshot["observed_window_ms"] == 10000.0
    assert snapshot["covered_ms"] == 4000.0
    assert snapshot["unattributed_ms"] == 6000.0
    assert snapshot["coverage_pct"] == 40.0
    assert [x["offset_ms"] for x in snapshot["spans"]] == [4000.0, 7000.0]


def test_root_window_does_not_falsely_mark_uninstrumented_time_covered():
    trace = KRStageTrace(run_id="nothing-yet")
    assert trace.set_window(100.0, 110.0)
    snapshot = trace.snapshot()
    assert snapshot["scope"] == "run_once_entry_to_engine_exit"
    assert snapshot["observed_window_ms"] == 10000.0
    assert snapshot["covered_ms"] == 0.0
    assert snapshot["unattributed_ms"] == 10000.0
    assert snapshot["coverage_pct"] == 0.0
    assert trace.set_window(105.0, 104.0) is False
    assert trace.snapshot()["invalid"] == 1


def test_earlier_and_later_stage_edges_are_clipped_to_root():
    trace = KRStageTrace(run_id="clipped")
    trace.record("before", 1.0, 4.0)
    trace.record("inside", 4.0, 7.0)
    trace.record("after", 8.0, 12.0)
    assert trace.set_window(3.0, 10.0)
    snapshot = trace.snapshot()
    assert snapshot["observed_window_ms"] == 7000.0
    assert snapshot["covered_ms"] == 6000.0
    assert snapshot["unattributed_ms"] == 1000.0
    assert snapshot["overlap_ms"] == 0.0


def test_runner_measures_entry_to_engine_exit_not_full_management_cycle():
    runner = (Path(__file__).resolve().parents[2] / "trader" / "pb1_runner.py").read_text("utf-8")
    assert "_kr_run_once_started = time_mod.monotonic()" in runner
    assert "kr_stage_trace.set_window(_kr_run_once_started, _engine_end)" in runner


def test_engine_container_cannot_falsify_stage_coverage():
    trace = KRStageTrace(run_id="realistic-gaps")
    trace.record("engine_run", 0.0, 100.0, attributed=False)
    trace.record("entry.candidate_scoped_compute", 10.0, 15.0,
                 lane="PB1_ENGINE")
    trace.record("exit.positions_lookup", 50.0, 53.0,
                 lane="PB1_ENGINE")
    assert trace.set_window(0.0, 100.0)
    snap = trace.snapshot()
    assert snap["span_count"] == 3
    assert snap["attributed_span_count"] == 2
    assert snap["covered_ms"] == 8000.0
    assert snap["unattributed_ms"] == 92000.0
    assert snap["coverage_pct"] == 8.0
    container = next(x for x in snap["spans"] if x["stage"] == "engine_run")
    assert container["attributed"] is False


def test_real_serial_tick_scope_does_not_attribute_uninstrumented_runner_or_engine():
    from trader.kr.critical_path_trace import KRStageTrace

    trace = KRStageTrace(run_id="tick-1")
    trace.context = {"tick_index": 4, "checkout_sha": "a"*40}
    assert trace.record("pre_reconcile", 101, 109, lane="KR_RUNNER")
    assert trace.record("engine_run", 109, 195, attributed=False)
    assert trace.record("exit.positions_lookup", 109, 114, lane="PB1_ENGINE")
    assert trace.set_window(100, 200, scope="serial_tick_through_run_once")
    snap = trace.snapshot()
    assert snap["scope"] == "serial_tick_through_run_once"
    assert snap["context"]["tick_index"] == 4
    assert snap["observed_window_ms"] == 100000
    assert snap["covered_ms"] == 13000
    assert snap["coverage_pct"] == 13.0
    assert snap["unattributed_ms"] == 87000
    assert trace.set_window(100, 200, scope="UNKNOWN_SCOPE") is False


def test_serial_runner_uses_one_shared_monotonic_trace_not_aggregate_coverage():
    from pathlib import Path
    code = (Path(__file__).resolve().parents[2] / "trader/pb1_runner.py").read_text("utf-8")
    assert "kr_latency_trace=_kr_tick_trace" in code
    assert 'scope="serial_tick_through_run_once"' in code
    assert 'marker="[KR_CRITICAL_PATH][TICK]"' in code
    assert 'if kr_latency_trace is None:' in code
