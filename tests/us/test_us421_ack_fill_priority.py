"""P14: current-day scoped ACK wakes one Stage4 economic writer, no broker POST."""
import pytest

from trader.us.execution.authoritative_reconcile_worker import (
    read_scoped_ack_count, ack_count_changed_for_fill_priority,
)


class Scalar:
    def __init__(self, value):
        self.value = value
    def scalar_one(self):
        return self.value


class Connection:
    def __init__(self, n):
        self.count = n
        self.calls = []
    def execute(self, query, params):
        assert "us_order_events" in str(query)
        assert "BROKER_ACK_RECEIVED" in str(query)
        assert "BROKER_ACK_RECOVERED" in str(query)
        self.calls.append(dict(params))
        return Scalar(self.count)


SCOPE = {
    "env": "practice", "account_id": "acct-hash-verified",
    "trading_epoch_id": "epoch-current",
}


def test_current_account_and_epoch_only_can_trigger_fill_first_cycle():
    db = Connection(7)
    count = read_scoped_ack_count(
        conn=db, scope=SCOPE, trade_date="2026-12-01",
    )
    assert count == 7
    assert db.calls == [{
        "td": "2026-12-01",
        "account_id": "acct-hash-verified", "epoch": "epoch-current",
    }]
    assert not ack_count_changed_for_fill_priority(previous=7, current=7)
    assert ack_count_changed_for_fill_priority(previous=7, current=8)
    assert not ack_count_changed_for_fill_priority(previous=8, current=7)


@pytest.mark.parametrize("scope", [
    {}, {"env": "live", **{k: v for k, v in SCOPE.items() if k != "env"}},
    {"env": "practice", "account_id": "", "trading_epoch_id": "epoch"},
    {"env": "practice", "account_id": "hash", "trading_epoch_id": ""},
])
def test_ack_wakeup_never_relaxes_unverified_account_epoch(scope):
    db = Connection(1)
    with pytest.raises(RuntimeError, match="US_ACK_WAKE_SCOPE_UNVERIFIED"):
        read_scoped_ack_count(
            conn=db, scope=scope, trade_date="2026-12-01",
        )
    assert db.calls == []


def test_historical_date_never_used_as_current_ack_cursor():
    db = Connection(2)
    assert read_scoped_ack_count(
        conn=db, scope=SCOPE, trade_date="2026-12-01",
    ) == 2
    assert db.calls[0]["td"] == "2026-12-01"
    assert "event_type" not in db.calls[0]  # set exclusively by SQL allowlist
