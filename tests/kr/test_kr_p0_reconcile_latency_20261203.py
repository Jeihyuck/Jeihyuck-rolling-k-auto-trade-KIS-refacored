"""Read-only KIS reconcile instrumentation: every row is measured, never authorized."""
from pathlib import Path

from trader.kr.reconcile_latency import ReconcileLatency, nearest_rank


def test_nearest_rank_unknown_and_exact_even_samples():
    assert nearest_rank([], .95) is None
    assert nearest_rank([0, 5, 3, 2], .5) == 2
    assert nearest_rank([0, 5, 3, 2], .95) == 5
    assert nearest_rank([-1, float("nan")], .95) is None


def test_early_continue_rows_and_source_lookup_measure_without_io():
    clock = iter([0.0, .001, .002, .005, .006, .009, .013])
    meter = ReconcileLatency(clock=lambda: next(clock))
    meter.new_row()       # 0
    meter.source_lookup(.0)  # 1ms
    meter.new_row()       # prior row 2ms; next started at 5ms
    meter.source_lookup(.005)  # 1ms
    meter.end_row()       # 9ms -> 4ms row
    meter.end_row()       # idempotent no extra count
    snapshot = meter.snapshot()
    assert snapshot["row_count"] == 2
    assert snapshot["row_total_ms"] == 6
    assert snapshot["row_p50_ms"] == 2
    assert snapshot["row_p95_ms"] == 4
    assert snapshot["source_lookup_count"] == 2
    assert snapshot["source_lookup_total_ms"] == 2
    assert snapshot["order_authorization"] is False


def test_sample_cap_does_not_erase_actual_total_or_row_count():
    tick = [0.0]
    def clock():
        tick[0] += .001
        return tick[0]
    meter = ReconcileLatency(clock=clock, max_samples=2)
    for _ in range(6):
        meter.new_row()
    snap = meter.snapshot()
    assert snap["row_count"] == 6
    assert snap["row_sample_count"] == 2
    assert snap["row_total_ms"] > 0
    assert snap["row_p95_ms"] is not None


def test_integration_only_adds_non_authorizing_audit_and_keeps_recovery():
    src = (Path(__file__).resolve().parents[2] / "trader/reconcile_kis.py").read_text("utf-8")
    start = src.index("def reconcile_today(")
    end = src.index("\ndef reconcile_kis(", start)
    section = src[start:end]
    assert "_kr_reconcile_latency.new_row()" in section
    assert "_kr_reconcile_latency.source_lookup(" in section
    assert "_kr_reconcile_row_timing = _kr_reconcile_latency.snapshot()" in section
    assert '"ccld_latency_breakdown": dict(_kr_reconcile_breakdown)' in section
    assert "orders_repo.recover_proven_kr_pb1_prebroker_claims" in section
    assert "execution_claim_health = _execution_claim_health(" in section
    assert "ledger_repo.append_event(" in section
