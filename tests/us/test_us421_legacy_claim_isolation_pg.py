"""P05 V3: isolated PostgreSQL regression for legacy stop fence semantics.

No broker POST and no production DB connection.  Only disposable PG supplied
by PBCORE_TEST_POSTGRES_URL may run these tests.
"""
from __future__ import annotations
import hashlib
import os
from pathlib import Path
import pytest
from sqlalchemy import create_engine, text
from trader.us.execution.recovery_identity import (
    USRecoveryScope, USRecoveryIdentityError,
    assert_no_conflicting_us_legacy_stop_claim,
)

pytestmark = pytest.mark.skipif(
    not os.getenv("PBCORE_TEST_POSTGRES_URL"),
    reason="disposable PostgreSQL URL not provided",
)
ACCOUNT = hashlib.sha256(b"offline-us421-dhr").hexdigest()
CYCLE, EPOCH = "v3-dhr-cycle", "v3-epoch"
SCOPE = USRecoveryScope(
    env="practice", account_id=ACCOUNT,
    trading_epoch_id=EPOCH, portfolio_epoch_id="v3-portfolio",
    position_cycle_id=CYCLE, strategy_owner="US_STANDARD",
)


@pytest.fixture
def db():
    engine = create_engine(os.environ["PBCORE_TEST_POSTGRES_URL"], future=True)
    with engine.begin() as conn:
        conn.execute(text("DROP TABLE IF EXISTS us_execution_attempts CASCADE"))
        conn.execute(text("DROP TABLE IF EXISTS us_execution_claims CASCADE"))
        conn.exec_driver_sql(
            Path("migrations/0053_execution_state_claims.sql").read_text()
        )
        conn.exec_driver_sql(
            "ALTER TABLE us_execution_claims ADD COLUMN IF NOT EXISTS "
            "portfolio_epoch_id TEXT"
        )
        conn.exec_driver_sql(
            "ALTER TABLE us_execution_claims ADD COLUMN IF NOT EXISTS "
            "position_cycle_id TEXT"
        )
    try:
        yield engine
    finally:
        engine.dispose()


def seed(conn, state, attempt_state, authority, filled=0, active=False,
         owner="US_STANDARD", cycle=CYCLE, epoch=EPOCH):
    conn.execute(text("""
        INSERT INTO us_execution_claims (
            action_key,env,account_id,market,trading_epoch_id,
            portfolio_epoch_id,position_cycle_id,strategy_owner,lifecycle_id,
            action,target_qty,cumulative_filled_qty,remaining_target_qty,
            filled_qty_before_attempt,active_attempt_id,action_state
        ) VALUES ('old-stop','practice',:account,'US',:epoch,'v3-portfolio',
                  :cycle,:owner,:cycle,'SOFT_STOP_LOSS',1,:filled,
                  :remaining,0,:active,:state)
    """), dict(
        account=ACCOUNT, epoch=epoch, cycle=cycle, owner=owner,
        filled=filled, remaining=1-filled,
        active="old-attempt" if active else None, state=state,
    ))
    if attempt_state is not None:
        conn.execute(text("""
            INSERT INTO us_execution_attempts (
                attempt_id,action_key,attempt_no,requested_qty,
                client_order_key,cumulative_filled_qty,attempt_state,
                authoritative
            ) VALUES ('old-attempt','old-stop',1,1,'old-client',
                      :filled,:state,:authoritative)
        """), dict(
            filled=filled, state=attempt_state, authoritative=authority,
        ))


@pytest.mark.parametrize(
    "state,attempt_state,authority,filled,active,blocked", [
        ("OPEN", "ABANDONED_PRE_SUBMIT", True, 0, False, False),
        ("RETRYABLE", "REJECTED_EXPLICIT", True, 0, False, False),
        ("RETRYABLE", "CANCELLED_ZERO_FILL", True, 0, False, False),
        ("OPEN", None, False, 0, False, True),
        ("OPEN", "CREATED", False, 0, False, True),
        ("OPEN", "ABANDONED_PRE_SUBMIT", False, 0, False, True),
        ("OPEN", "ABANDONED_PRE_SUBMIT", True, 0, True, True),
        ("RETRYABLE", "CANCELLED_ZERO_FILL", True, 1, False, True),
        ("UNCERTAIN", "UNRESOLVED", False, 0, True, True),
        ("PARTIALLY_SATISFIED", "CANCELLED_PARTIAL_FILL", True, 1, False, True),
    ],
)
def test_verified_terminal_only_is_exempt(
    db, state, attempt_state, authority, filled, active, blocked
):
    with db.begin() as conn:
        seed(conn, state, attempt_state, authority, filled, active)
        if blocked:
            with pytest.raises(
                USRecoveryIdentityError,
                match="US_LEGACY_STOP_OTHER_ACTION_UNRESOLVED",
            ):
                assert_no_conflicting_us_legacy_stop_claim(
                    conn, scope=SCOPE, prospective_action_key="new-stop",
                )
        else:
            assert_no_conflicting_us_legacy_stop_claim(
                conn, scope=SCOPE, prospective_action_key="new-stop",
            )


@pytest.mark.parametrize("owner,cycle,epoch", [
    ("TQQQ_INFINITE", CYCLE, EPOCH),
    ("US_STANDARD", "other-cycle", EPOCH),
    ("US_STANDARD", CYCLE, "other-epoch"),
])
def test_unrelated_owner_or_cycle_never_fenced(db, owner, cycle, epoch):
    with db.begin() as conn:
        seed(conn, "UNCERTAIN", "UNRESOLVED", False, active=True,
             owner=owner, cycle=cycle, epoch=epoch)
        assert_no_conflicting_us_legacy_stop_claim(
            conn, scope=SCOPE, prospective_action_key="new-stop",
        )
