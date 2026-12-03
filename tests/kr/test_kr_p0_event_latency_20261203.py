"""KR P0 event-to-evaluation timing requires validated native scope."""
import json
from pathlib import Path

from trader.kr.event_latency import validated_monitor_observation_delay_ms as lag


def payload(**fields):
    return json.dumps({
        "source": "LOCKED_MINUTE_MONITOR",
        "is_order_authorization": False,
        "monitor_captured_monotonic": 100.0,
        **fields,
    })


def test_measures_only_verified_native_monotonic_elapsed_time():
    assert lag(verified_event_scope=True, raw_wake=payload(),
               evaluated_monotonic=102.17) == 2170.
    assert lag(verified_event_scope=False, raw_wake=payload(),
               evaluated_monotonic=102.17) is None
    assert lag(verified_event_scope=True, raw_wake=payload(),
               evaluated_monotonic=99.0) is None
    assert lag(verified_event_scope=True, raw_wake=payload(),
               evaluated_monotonic=400.0) is None


def test_rejects_forged_missing_and_nonfinite_timestamp():
    for bad in [
        payload(source="OTHER"), payload(is_order_authorization=True),
        payload(monitor_captured_monotonic=None),
        payload(monitor_captured_monotonic=True),
        payload(monitor_captured_monotonic="nan"),
        payload(monitor_captured_monotonic="inf"),
        payload(monitor_captured_monotonic="malformed"),
        "{bad",
    ]:
        assert lag(verified_event_scope=True, raw_wake=bad,
                   evaluated_monotonic=102) is None


def test_connected_only_to_verified_locked_scope_and_single_writer():
    root = Path(__file__).resolve().parents[2]
    runner = (root / "trader/pb1_runner.py").read_text("utf-8")
    engine = (root / "trader/pb1_engine.py").read_text("utf-8")
    scope = engine.index('if _wake_scope["mode"] == "EVENT_SCOPED":')
    meter = engine.index("_kr_p0_event_capture_raw =", scope)
    assert meter > scope
    assert '"source": "LOCKED_MINUTE_MONITOR"' in runner
    assert '"monitor_captured_monotonic": _kr416_tick_event["started"]' in runner
    assert "[KR_LATENCY][EVENT_TO_CANDIDATE_EVAL_START]" in engine
    assert "[KR_LATENCY][EVENT_TO_CANONICAL_SHORTLIST]" in engine
    assert 'KR_P0_EVENT_SCOPED_ENTRY_ENABLED", "1"' in engine
    assert "action=FULL_CANONICAL_EVALUATION" in engine
