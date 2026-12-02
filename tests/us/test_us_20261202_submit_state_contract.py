"""Regression for the 2026-12-01 US CREATED/SUBMITTED self-fence.

No real KIS, Supabase, or trading-account writes. The fake database supplies
the same joined row shape as the PostgreSQL authority query. A separate
disposable PostgreSQL acceptance suite exercises the real SQL transaction.
"""
from __future__ import annotations

from contextlib import contextmanager

import pytest

from trader.us.execution.account_authority import (
    AccountExecutionAuthority, AuthorityUnavailable,
)


class _RowResult:
    def __init__(self, row):
        self._row = row

    def mappings(self):
        return self

    def one_or_none(self):
        return self._row


class _ReadConnection:
    def __init__(self, broker_record):
        self.record = broker_record

    def execute(self, sql, params):
        if "FROM us_execution_account_reservations" in str(sql):
            if params["attempt"] != "exact-attempt":
                return _RowResult(None)
            assert params["account"] == "a" * 64
            assert params["epoch"] == "exact-epoch"
            return _RowResult(self.record)
        assert "pg_advisory_xact_lock" in str(sql)
        return _RowResult(None)


class _Engine:
    def __init__(self, row):
        self.connection = _ReadConnection(row)

    @contextmanager
    def begin(self):
        yield self.connection


def _authority():
    row = {
        "state": "RESERVED", "strategy_owner": "US_STANDARD",
        "symbol": "DHR", "side": "SELL", "requested_qty": 3,
        "client_order_key": "US_PC_DHR_TP1", "attempt_qty": 3,
        "attempt_state": "CREATED", "authoritative": False,
        "active_attempt_id": "exact-attempt", "claim_owner": "US_STANDARD",
        "action_state": "IN_FLIGHT",
    }
    instance = AccountExecutionAuthority.__new__(AccountExecutionAuthority)
    instance.scope = {"env": "practice", "account": "a" * 64,
                      "epoch": "exact-epoch"}
    instance.engine = _Engine(row)
    return instance, row


def _proof(authority):
    return dict(
        attempt_id="exact-attempt", client_order_key="US_PC_DHR_TP1",
        strategy_owner="US_STANDARD", symbol="DHR", side="SELL", qty=3,
    )


def test_created_and_submitted_require_disjoint_exact_states():
    authority, row = _authority()
    fields = _proof(authority)
    authority.assert_reserved_submit_authority(**fields)
    with pytest.raises(AuthorityUnavailable, match="US_RESERVED_SUBMIT_AUTHORITY_STALE"):
        authority.assert_submitted_http_authority(**fields)

    # Mirrors DurableExecutionClaimRepo.record_observation(SUBMITTED), which
    # must be executed only after all CREATED-only quote/TP checks.
    row["attempt_state"] = "SUBMITTED"
    with pytest.raises(AuthorityUnavailable, match="US_RESERVED_SUBMIT_AUTHORITY_STALE"):
        authority.assert_reserved_submit_authority(**fields)
    authority.assert_submitted_http_authority(**fields)


@pytest.mark.parametrize(("field", "invalid"), [
    ("state", "RELEASED"),
    ("attempt_state", "UNRESOLVED"),
    ("attempt_state", "ACKED"),
    ("active_attempt_id", "different-attempt"),
    ("action_state", "UNCERTAIN"),
    ("claim_owner", "TQQQ_INFINITE"),
    ("strategy_owner", "TQQQ_INFINITE"),
    ("attempt_qty", 2),
    ("requested_qty", 2),
    ("authoritative", True),
])
def test_submitted_post_boundary_never_ignores_cross_owner_or_uncertain_state(
        field, invalid):
    authority, row = _authority()
    row["attempt_state"] = "SUBMITTED"
    row[field] = invalid
    with pytest.raises(AuthorityUnavailable, match="US_RESERVED_SUBMIT_AUTHORITY_STALE"):
        authority.assert_submitted_http_authority(**_proof(authority))


def test_submitted_proof_checks_full_order_identity_and_scope():
    authority, row = _authority()
    row["attempt_state"] = "SUBMITTED"
    for field, invalid in (
        ("symbol", "CME"), ("side", "BUY"), ("qty", 4),
        ("client_order_key", "US_PC_OTHER_TP1"),
        ("strategy_owner", "TQQQ_INFINITE"),
        ("attempt_id", "old-attempt"),
    ):
        identity = _proof(authority)
        identity[field] = invalid
        with pytest.raises(AuthorityUnavailable, match="US_RESERVED_SUBMIT_AUTHORITY_STALE"):
            authority.assert_submitted_http_authority(**identity)
