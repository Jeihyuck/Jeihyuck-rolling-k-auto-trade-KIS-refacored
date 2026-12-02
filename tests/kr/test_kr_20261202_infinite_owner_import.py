from datetime import datetime, timezone
from uuid import uuid4

import sqlalchemy as sa

from trader.db.repos import PositionsRepo
from trader.db.schema import schema_for_engine


def test_reserved_kodex_not_imported_by_standard_pb1(monkeypatch):
    monkeypatch.delenv("TRADING_EPOCH_ENFORCE", raising=False)
    monkeypatch.delenv("WSL_RUN_MARKET", raising=False)
    engine = sa.create_engine("sqlite:///:memory:")
    schema = schema_for_engine(engine)
    schema.metadata.create_all(engine)
    repo = PositionsRepo(engine)
    account = "practice:test:01"
    holdings = [{"pdno": "122630", "hldg_qty": "12", "pchs_avg_pric": "61200"},
                {"pdno": "A122630", "hldg_qty": "12", "pchs_avg_pric": "61200"}]
    assert repo.restore_missing_from_holdings(
        env="practice", strategy="pb1_pullback_close", sid=1, mode=1,
        holdings=holdings, account_id=account,
    ) == 0
    repo.upsert_positions_from_kis_holdings(
        env="practice", account_key=account, holdings=holdings,
    )
    with engine.connect() as conn:
        assert conn.execute(sa.select(sa.func.count()).select_from(schema.positions)).scalar_one() == 0


def test_reserved_guard_does_not_delete_or_rewrite_stale_economics(monkeypatch):
    monkeypatch.delenv("TRADING_EPOCH_ENFORCE", raising=False)
    monkeypatch.delenv("WSL_RUN_MARKET", raising=False)
    engine = sa.create_engine("sqlite:///:memory:")
    schema = schema_for_engine(engine)
    schema.metadata.create_all(engine)
    repo = PositionsRepo(engine)
    epoch, cycle, position_id = (str(uuid4()) for _ in range(3))
    account = "practice:test:01"
    now = datetime.now(timezone.utc)
    with engine.begin() as conn:
        conn.execute(sa.insert(schema.portfolio_epochs).values(
            portfolio_epoch_id=epoch, trading_epoch_id=None, env="practice", account_id=account,
            sid=1, mode=1, strategy="pb1_pullback_close", status="ACTIVE",
        ))
        conn.execute(sa.insert(schema.positions).values(
            position_id=position_id, position_cycle_id=cycle,
            portfolio_epoch_id=epoch, trading_epoch_id=None, opened_at=now, position_origin="SYSTEM",
            env="practice", strategy="pb1_pullback_close", sid=1, mode=1,
            code="122630", market="KOSPI", qty=54, avg_buy_price=52472.9,
            total_cost=54*52472.9, realized_pnl=0, status="OPEN",
            entry_meta_json={}, entry_exit_plan_json={}, position_meta={},
        ))
    holdings = [{"pdno": "122630", "hldg_qty": "12", "pchs_avg_pric": "61200"}]
    assert repo.restore_missing_from_holdings(
        env="practice", strategy="pb1_pullback_close", sid=1, mode=1,
        holdings=holdings, account_id=account,
    ) == 0
    repo.upsert_positions_from_kis_holdings(env="practice", account_key=account, holdings=holdings)
    with engine.connect() as conn:
        rows = conn.execute(sa.select(schema.positions)).mappings().all()
        assert len(rows) == 1 and rows[0]["qty"] == 54 and rows[0]["status"] == "OPEN"
        assert rows[0]["realized_pnl"] == 0
