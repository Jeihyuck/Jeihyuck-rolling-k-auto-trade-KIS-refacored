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
