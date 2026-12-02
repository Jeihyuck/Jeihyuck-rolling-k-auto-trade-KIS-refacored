"""Disposable PostgreSQL proof for the CREATED-only reservation fence.

This reproduces the exact DB contract that used to self-fence the native KIS
callback after the router prematurely recorded SUBMITTED. No broker API calls.
"""
from __future__ import annotations

from datetime import date
import hashlib
import os
from pathlib import Path

import pytest
from sqlalchemy import create_engine, insert, text

from trader.us.db.execution_claim_schema import (
    metadata, us_execution_claims, us_execution_attempts,
)
from trader.us.execution.account_authority import (
    AccountExecutionAuthority, AuthorityUnavailable,
)


@pytest.mark.skipif(
    not os.getenv("PBCORE_TEST_POSTGRES_URL"),
    reason="disposable CI PostgreSQL is required; never production DB",
)
def test_created_reservation_proves_post_authority_and_submitted_self_fences():
    engine = create_engine(os.environ["PBCORE_TEST_POSTGRES_URL"], future=True)
    try:
        with engine.begin() as conn:
            conn.execute(text("DROP TABLE IF EXISTS us_execution_account_reservations"))
            conn.execute(text("DROP TABLE IF EXISTS us_execution_authority_leases"))
            conn.execute(text("DROP TABLE IF EXISTS us_execution_attempts CASCADE"))
            conn.execute(text("DROP TABLE IF EXISTS us_execution_claims CASCADE"))
        metadata.create_all(engine)
        with engine.begin() as conn:
            conn.exec_driver_sql(Path(
                "migrations/0056_us_execution_authority_reservations.sql"
            ).read_text(encoding="utf-8"))

        account = hashlib.sha256(b"disposable-us-p0-a-account").hexdigest()
        epoch, attempt_id, client_key = (
            "p0-disposable-epoch", "p0-native-attempt", "US_PC_TEST_TP1",
        )
        scope = {
            "env": "practice", "account": account, "epoch": epoch,
            "attempt": attempt_id, "client": client_key,
        }
        with engine.begin() as conn:
            conn.execute(insert(us_execution_claims).values(
                action_key="p0-account-authority-claim", env="practice",
                account_id=account, market="US", trading_epoch_id=epoch,
                strategy_owner="US_STANDARD", lifecycle_id="p0-buy-cycle",
                action="TAKE_PROFIT_TP1", target_qty=2,
                active_attempt_id=attempt_id, action_state="IN_FLIGHT",
                trade_date=date(2026, 12, 1),
            ))
            conn.execute(insert(us_execution_attempts).values(
                attempt_id=attempt_id, action_key="p0-account-authority-claim",
                attempt_no=1, requested_qty=2, client_order_key=client_key,
                attempt_state="CREATED", authoritative=False,
            ))
            conn.execute(text("""
                INSERT INTO us_execution_account_reservations
                  (action_key,env,account_fingerprint,trading_epoch_id,
                   strategy_owner,symbol,side,requested_qty,
                   reserved_cash_usd,reserved_shares,state,holder_id,fencing_token)
                VALUES (:attempt,'practice',:account,:epoch,
                        'US_STANDARD','ICE','SELL',2,0,2,'RESERVED','p0-worker',1)
            """), scope)
        authority = AccountExecutionAuthority(
            engine, env="practice",
            account_fingerprint=account, trading_epoch_id=epoch,
        )
        request = dict(attempt_id=attempt_id, client_order_key=client_key,
                       strategy_owner="US_STANDARD", symbol="ICE",
                       side="SELL", qty=2)
        # At this point the actual CREATED-only authority permits the claim.
        assert authority.assert_reserved_submit_authority(**request) is None
        with engine.begin() as conn:
            conn.execute(text("""
                UPDATE us_execution_attempts SET attempt_state='SUBMITTED'
                WHERE attempt_id=:attempt
            """), scope)
        # The old code invoked this CREATED-only validator after SUBMITTED.
        # It must still fail closed; the router fix moves that invocation.
        with pytest.raises(AuthorityUnavailable, match="US_RESERVED_SUBMIT_AUTHORITY_STALE"):
            authority.assert_reserved_submit_authority(**request)
    finally:
        engine.dispose()
