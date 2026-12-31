"""KR416 wake provenance is exact-symbol metadata, never an order permit."""
import json
from datetime import datetime
from pathlib import Path

from trader.kr.minute_order_trace import wake_hint_for_order
from trader.kr.opening_bar_contract import KST


def raw(*, code="000006", date="2026-12-01", allowed=False):
    return json.dumps({
        "env": "practice", "owner": "PB1", "trade_date": date,
        "is_order_authorization": allowed,
        "events": [{
            "code": code, "tier": "WARM",
            "bar_ts": "2026-12-01T09:30:00+09:00",
            "proof_sha256": "a" * 64,
            "is_order_authorization": False,
        }],
    })


def test_exact_code_and_verified_non_authorizing_provenance_only():
    now = datetime(2026, 12, 1, 9, 31, 5, tzinfo=KST)
    trace = wake_hint_for_order(
        raw=raw(), code="A000006", trade_date="2026-12-01", now=now)
    assert trace["code"] == "000006" and trace["tier"] == "WARM"
    assert trace["link_type"] == "WAKE_HINT_NOT_CAUSAL_PROOF"
    assert trace["is_order_authorization"] is False
    assert wake_hint_for_order(raw=raw(), code="000007",
                               trade_date="2026-12-01", now=now) is None


def test_expired_forged_future_and_wrong_day_are_never_recorded():
    stale = datetime(2026, 12, 1, 9, 34, tzinfo=KST)
    valid = datetime(2026, 12, 1, 9, 31, 5, tzinfo=KST)
    assert wake_hint_for_order(raw=raw(), code="000006",
                               trade_date="2026-12-01", now=stale) is None
    assert wake_hint_for_order(raw=raw(date="2026-12-02"), code="000006",
                               trade_date="2026-12-01", now=valid) is None
    assert wake_hint_for_order(raw=raw(allowed=True), code="000006",
                               trade_date="2026-12-01", now=valid) is None
    assert wake_hint_for_order(raw="{bad json", code="000006",
                               trade_date="2026-12-01", now=valid) is None


def test_canonical_order_boundary_persists_provenance_without_alternative_submitter():
    engine = Path("trader/pb1_engine.py").read_text()
    runner = Path("trader/pb1_runner.py").read_text()
    trace = Path("trader/kr/minute_order_trace.py").read_text()
    assert "request_payload[\"kr416_wake_hint\"] = _kr416_wake" in engine
    assert '"kr416_wake_hint"' not in trace
    assert "submit_order" not in trace and "place_order" not in trace
    assert 'os.environ["KR416_MINUTE_WAKE_JSON"]' in runner
    assert 'os.environ.pop("KR416_MINUTE_WAKE_JSON", None)' in runner


def test_newest_valid_minute_wins_even_after_malformed_or_nonhex_hint():
    now = datetime(2026, 12, 1, 9, 32, 5, tzinfo=KST)
    payload = json.loads(raw())
    first = payload["events"][0]
    latest = {**first, "bar_ts": "2026-12-01T09:31:00+09:00",
              "proof_sha256": "b" * 64}
    payload["events"] = [
        {**first, "bar_ts": "bad"},
        first,
        latest,
        {**latest, "proof_sha256": "z" * 64},
    ]
    trace = wake_hint_for_order(raw=json.dumps(payload), code="000006",
                                trade_date="2026-12-01", now=now)
    assert trace["bar_ts"] == latest["bar_ts"]
    assert trace["proof_sha256"] == latest["proof_sha256"]
    assert trace["is_order_authorization"] is False


def test_wake_lineage_never_touches_infinite_sleeve_or_other_owners():
    engine = Path("trader/pb1_engine.py").read_text()
    segment = engine.split('from trader.kr.minute_order_trace import wake_hint_for_order')[0][-500:]
    assert 'STRATEGY_NAME' in segment
    assert 'pb1_pullback_close' in segment
    assert '!= "122630"' in segment


def test_canonical_ready_evidence_is_not_dependent_on_wake_and_rejects_stale():
    from trader.kr.minute_order_trace import canonical_ready_evidence, timing_wait_state
    now = datetime(2026, 12, 1, 9, 31, 5, tzinfo=KST)
    evidence = dict(state="READY_SHADOW", mode="ENFORCE", approved=True,
                    latest_bar_ts="2026-12-01T09:30:00+09:00",
                    evaluated_at_kst=now.isoformat(), is_order_authorization=False)
    args = dict(code="000006", trade_date="2026-12-01", now=now, stage="PB1-AM")
    result = canonical_ready_evidence(**args, timing=evidence)
    assert result["state"] == "READY" and result["is_order_authorization"] is False
    for patch in ({"state": "WAIT"}, {"mode": "SHADOW"}, {"approved": False},
                  {"latest_bar_ts": "2026-12-01T09:25:00+09:00"},
                  {"is_order_authorization": True}):
        assert canonical_ready_evidence(**args, timing={**evidence, **patch}) is None
    assert canonical_ready_evidence(**{**args, "stage": "PB1-CLOSE"}, timing=evidence) is None
    assert timing_wait_state("UNKNOWN") == "DATA_WAIT"
    assert timing_wait_state("WAIT") == "PRICE_WAIT"


def test_locked_intent_persistence_never_falls_through_to_best_effort():
    source = Path("trader/pb1_engine.py").read_text()
    source = source[source.index("    def _place_entry("):]
    start = source.index('logger.exception("[PB1][ENTRY][DB_FAIL]')
    segment = source[start:source.index("if not created:", start)]
    assert segment.index("if _kr416_locked_entry:") < segment.index('if policy == "best_effort":')
    assert "raise" in segment[:segment.index('if policy == "best_effort":')]
    assert 'request_payload["kr416_canonical_ready"] = _kr416_ready' in source


def test_capture_latency_only_uses_same_bar_and_valid_timestamps():
    from trader.kr.minute_order_trace import elapsed_evidence_ms
    now = datetime(2026, 12, 1, 9, 31, 5, tzinfo=KST)
    payload = json.loads(raw())
    payload["events"][0]["captured_at"] = "2026-12-01T09:31:02+09:00"
    hint = wake_hint_for_order(raw=json.dumps(payload), code="000006",
                               trade_date="2026-12-01", now=now)
    assert elapsed_evidence_ms(hint["captured_at"], now) == 3000
    assert elapsed_evidence_ms(now, hint["captured_at"]) is None
    payload["events"][0]["captured_at"] = "2026-12-01T09:31:10+09:00"
    hint = wake_hint_for_order(raw=json.dumps(payload), code="000006",
                               trade_date="2026-12-01", now=now)
    assert "captured_at" not in hint
    assert elapsed_evidence_ms(None, now) is None
