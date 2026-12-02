"""Real disposable PostgreSQL acceptance for the US P0 submit-state fix.

Only CI's PBCORE_TEST_POSTGRES_URL is used. Never connect to Supabase/KIS.
Run with a one-off disposable PostgreSQL service and no order credentials.
"""
from __future__ import annotations

import hashlib
import os
from pathlib import Path

import pytest
from sqlalchemy import create_engine, text

from trader.execution_claims import DurableExecutionClaimRepo
from trader.us.db.execution_claim_schema import us_execution_claims
from trader.us.execution.account_authority import (
    AccountExecutionAuthority, AuthorityUnavailable,
)


pytestmark = pytest.mark.skipif(
    not os.getenv("PBCORE_TEST_POSTGRES_URL"),
    reason="disposable PostgreSQL integration URL not configured",
)

ACTION = "US-P0-DHR-TP1-ACTION"
ATTEMPT = "US-P0-DHR-TP1-ATTEMPT"
CLIENT = "US_PC_DHR_TAKE_PROFIT_TP1"
ACCOUNT = hashlib.sha256(b"offline-p0-dhr-account").hexdigest()
EPOCH = "p0-test-epoch"


@pytest.fixture
def authority():
    engine = create_engine(os.environ["PBCORE_TEST_POSTGRES_URL"], future=True)
    with engine.begin() as conn:
        for table in (
            "us_execution_account_reservations",
            "us_execution_authority_leases",
            "us_execution_attempts",
            "us_execution_claims",
        ):
            conn.execute(text(f"DROP TABLE IF EXISTS {table} CASCADE"))
        conn.exec_driver_sql(Path("migrations/0053_execution_state_claims.sql").read_text())
        conn.exec_driver_sql(Path("migrations/0054_semantic_action_instances.sql").read_text())
        conn.exec_driver_sql(Path("migrations/0056_us_execution_authority_reservations.sql").read_text())
        for column in ("portfolio_epoch_id", "position_cycle_id"):
            conn.exec_driver_sql(
                f"ALTER TABLE us_execution_claims ADD COLUMN IF NOT EXISTS {column} TEXT"
            )
        conn.execute(text("""
            INSERT INTO us_execution_claims (
                action_key, env, account_id, market, trading_epoch_id,
                strategy_owner, lifecycle_id, action, target_qty,
                cumulative_filled_qty, remaining_target_qty,
                filled_qty_before_attempt, active_attempt_id, action_state
            ) VALUES (
                :action, 'practice', :account, 'US', :epoch,
                'US_STANDARD', 'dhr-cycle', 'TP1', 3, 0, 3, 0,
                :attempt, 'IN_FLIGHT'
            )
        """), dict(action=ACTION, account=ACCOUNT, epoch=EPOCH, attempt=ATTEMPT))
        conn.execute(text("""
            INSERT INTO us_execution_attempts (
                attempt_id, action_key, attempt_no, requested_qty,
                client_order_key, cumulative_filled_qty, attempt_state, authoritative
            ) VALUES (:attempt, :action, 1, 3, :client, NULL, 'CREATED', FALSE)
        """), dict(attempt=ATTEMPT, action=ACTION, client=CLIENT))
        conn.execute(text("""
            INSERT INTO us_execution_account_reservations (
                action_key, env, account_fingerprint, trading_epoch_id,
                strategy_owner, symbol, side, requested_qty,
                reserved_cash_usd, reserved_shares,
                state, holder_id, fencing_token
            ) VALUES (
                :attempt, 'practice', :account, :epoch,
                'US_STANDARD', 'DHR', 'SELL', 3, 0, 3,
                'RESERVED', 'ci-offline', 1
            )
        """), dict(attempt=ATTEMPT, account=ACCOUNT, epoch=EPOCH))
    instance = AccountExecutionAuthority(
        engine, env="practice", account_fingerprint=ACCOUNT,
        trading_epoch_id=EPOCH,
    )
    try:
        yield instance
    finally:
        engine.dispose()


def _proof():
    return dict(
        attempt_id=ATTEMPT, client_order_key=CLIENT,
        strategy_owner="US_STANDARD", symbol="DHR", side="SELL", qty=3,
    )


def test_postgres_real_claim_state_transition_and_strict_http_fence(authority):
    proof = _proof()
    authority.assert_reserved_submit_authority(**proof)
    with pytest.raises(AuthorityUnavailable, match="US_RESERVED_SUBMIT_AUTHORITY_STALE"):
        authority.assert_submitted_http_authority(**proof)

    # Exercise the actual durable Claim repo method, not a test-only SQL
    # success stub. This transition used to precede a CREATED-only TP guard.
    repo = DurableExecutionClaimRepo(authority.engine, us_execution_claims)
    observed = repo.record_observation(
        ACTION, attempt_id=ATTEMPT, state="SUBMITTED",
        cumulative_filled_qty=None, authoritative=False,
    )
    assert observed is not None
    with authority.engine.connect() as conn:
        assert conn.execute(text("""
            SELECT attempt_state FROM us_execution_attempts
            WHERE attempt_id=:attempt
        """), dict(attempt=ATTEMPT)).scalar_one() == "SUBMITTED"

    with pytest.raises(AuthorityUnavailable, match="US_RESERVED_SUBMIT_AUTHORITY_STALE"):
        authority.assert_reserved_submit_authority(**proof)
    authority.assert_submitted_http_authority(**proof)


def test_postgres_cross_attempt_and_uncertain_hold_never_submit(authority):
    repo = DurableExecutionClaimRepo(authority.engine, us_execution_claims)
    repo.record_observation(
        ACTION, attempt_id=ATTEMPT, state="SUBMITTED",
        cumulative_filled_qty=None, authoritative=False,
    )
    with authority.engine.begin() as conn:
        conn.execute(text("""
            UPDATE us_execution_account_reservations SET state='UNCERTAIN'
            WHERE action_key=:attempt
        """), dict(attempt=ATTEMPT))
    with pytest.raises(AuthorityUnavailable, match="US_RESERVED_SUBMIT_AUTHORITY_STALE"):
        authority.assert_submitted_http_authority(**_proof())
    with authority.engine.begin() as conn:
        conn.execute(text("""
            UPDATE us_execution_account_reservations SET state='RESERVED'
            WHERE action_key=:attempt
        """), dict(attempt=ATTEMPT))
        conn.execute(text("""
            UPDATE us_execution_claims SET active_attempt_id='other-attempt'
            WHERE action_key=:action
        """), dict(action=ACTION))
    with pytest.raises(AuthorityUnavailable, match="US_RESERVED_SUBMIT_AUTHORITY_STALE"):
        authority.assert_submitted_http_authority(**_proof())
