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
