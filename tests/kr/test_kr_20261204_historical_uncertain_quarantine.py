"""KR P0: prior UNCERTAIN remains fenced only on its proved PB1 symbol."""
from datetime import date
import hashlib
from types import SimpleNamespace

import pytest
import sqlalchemy as sa

from trader.kr.historical_uncertain_quarantine import prior_uncertain_codes


DAY = date(2026, 12, 4)
SCOPE = SimpleNamespace(env="practice", account_key="practice:test:01", trading_epoch_id="active")


@pytest.fixture
def db():
    engine = sa.create_engine("sqlite:///:memory:")
    with engine.begin() as conn:
        for ddl in (
            "CREATE TABLE execution_claims (action_key TEXT, action TEXT, lifecycle_id TEXT, active_attempt_id TEXT, market TEXT, env TEXT, account_id TEXT, trading_epoch_id TEXT, strategy_owner TEXT, action_state TEXT, trade_date DATE)",
            "CREATE TABLE execution_attempts (attempt_id TEXT, action_key TEXT, client_order_key TEXT)",
            "CREATE TABLE orders (order_id TEXT, client_order_key TEXT, env TEXT, trading_epoch_id TEXT, code TEXT, side TEXT, strategy TEXT, position_cycle_id TEXT)",
        ):
            conn.execute(sa.text(ddl))
    return engine


def _claim(db, *, key="one", code="012750", side="BUY", day="2026-11-27",
           epoch="active", owner="PB1", state="UNCERTAIN", order=True):
    lifecycle = "PB1_ENTRY:pb1_pullback_close:KOSPI:1:" + code if side == "BUY" else "cycle-" + key
    with db.begin() as conn:
        conn.execute(sa.text("""
            INSERT INTO execution_claims VALUES (:key,:action,:life,:key,'KR',
                'practice',:account,:epoch,:owner,:state,:day)
        """), dict(key=key, action=side + ":test", life=lifecycle,
                   account=hashlib.sha256(SCOPE.account_key.encode()).hexdigest(),
                   epoch=epoch, owner=owner, state=state, day=day))
        conn.execute(sa.text("INSERT INTO execution_attempts VALUES (:key,:key,:key)"), {"key":key})
        if order:
            conn.execute(sa.text("""
                INSERT INTO orders VALUES (:key,:key,'practice',:epoch,:code,
                    :side,'pb1_pullback_close',:cycle)
            """), dict(key=key, epoch=epoch, code=code, side=side, cycle=lifecycle))


def test_three_old_claims_isolate_only_their_symbols(db):
    _claim(db)
    _claim(db, key="two", code="293490")
    _claim(db, key="three", code="035760", side="SELL", day="2026-12-01")
    _claim(db, key="other", code="005935", epoch="old")
    _claim(db, key="settled", code="064400", state="SATISFIED")
    _claim(db, key="today", code="079940", day="2026-12-04")
    assert prior_uncertain_codes(engine=db, scope=SCOPE, trade_date=DAY) == {
        "012750", "293490", "035760"
    }
    # This quarantine does not authorize any other order; today's claims
    # continue to be handled by canonical current-day reconciliation.


def test_missing_source_is_not_a_safe_quarantine(db):
    _claim(db, order=False)
    with pytest.raises(ValueError, match="IDENTITY_UNPROVEN"):
        prior_uncertain_codes(engine=db, scope=SCOPE, trade_date=DAY)


def test_duplicate_source_is_not_a_safe_quarantine(db):
    _claim(db)
    with db.begin() as conn:
        conn.execute(sa.text("INSERT INTO orders SELECT * FROM orders"))
    with pytest.raises(ValueError, match="IDENTITY_UNPROVEN"):
        prior_uncertain_codes(engine=db, scope=SCOPE, trade_date=DAY)


def test_read_only_no_claim_mutation(db):
    _claim(db)
    prior_uncertain_codes(engine=db, scope=SCOPE, trade_date=DAY)
    with db.connect() as conn:
        assert conn.execute(sa.text("SELECT action_state FROM execution_claims")).scalar_one() == "UNCERTAIN"
