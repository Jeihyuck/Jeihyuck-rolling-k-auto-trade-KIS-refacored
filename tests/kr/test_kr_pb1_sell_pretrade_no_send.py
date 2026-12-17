from types import SimpleNamespace

import pytest
import sqlalchemy as sa

from trader.db import repos, schema
from trader.kr.us_profit_execution_router import has_unresolved_kr_sell_orders


@pytest.fixture
def local_order(monkeypatch):
    engine = sa.create_engine("sqlite://")
    meta = sa.MetaData()
    fields = """order_id client_order_key env trading_epoch_id strategy code position_cycle_id
                side status kis_odno broker_order_id submitted_at acked_at stage updated_at""".split()
    order = sa.Table("orders", meta, *[sa.Column(x, sa.String) for x in fields],
                     sa.Column("qty", sa.Integer), sa.Column("request_json", sa.JSON),
                     sa.Column("response_json", sa.JSON))
    meta.create_all(engine)
    fake_schema = SimpleNamespace(orders=order)
    monkeypatch.setattr(schema, "schema_for_engine", lambda _: fake_schema)
    monkeypatch.setattr(repos, "active_trading_epoch_id", lambda *a, **kw: "epoch")
    monkeypatch.setattr(repos, "get_account_key", lambda **kw: "fake-account")
    repo = repos.OrdersRepo.__new__(repos.OrdersRepo)
    repo.engine, repo._schema = engine, fake_schema
    identity = dict(order_id="original", client_order_key="local-attempt", code="005930",
                    position_cycle_id="former-cycle")
    row = {**identity, "env": "practice", "trading_epoch_id": "epoch",
           "strategy": "pb1_pullback_close", "side": "SELL", "status": "CREATED",
           "qty": 9, "request_json": {"strategy_owner": "PB1"}}
    return repo, order, identity, row


def test_avoids_following_cycle_ghost_sell(local_order):
    repo, order, identity, row = local_order
    with repo.engine.begin() as conn:
        conn.execute(order.insert(), row)
        conn.execute(order.insert(), {**row, "order_id": "next-buy",
                     "client_order_key": "next-buy", "side": "BUY", "status": "FILLED",
                     "position_cycle_id": "next-cycle", "qty": 34})

    def blocked(env="practice"):
        return has_unresolved_kr_sell_orders(engine=repo.engine, env=env,
                                              code="005930", trading_epoch_id="epoch")

    assert blocked()
    assert repo.mark_practice_sell_pretrade_not_sent(**identity)
    assert not repo.mark_practice_sell_pretrade_not_sent(**identity)
    assert not blocked()
    with repo.engine.begin() as conn:
        # Simulate later contradictory evidence: a durable broker marker wins.
        conn.execute(order.update().where(order.c.order_id == "original")
                     .values(submitted_at="broker-marker"))
    assert blocked()


@pytest.mark.parametrize("changes", [
    {"status": "EXPIRED"}, {"status": "UNRESOLVED_ACK"},
    {"status": "ACKED"}, {"status": "PARTIAL_FILLED"},
    {"kis_odno": "broker"}, {"broker_order_id": "broker"},
    {"submitted_at": "known"}, {"acked_at": "known"},
    {"position_cycle_id": "other"}, {"client_order_key": "other"},
    {"strategy": "infinite"}, {"trading_epoch_id": "other"},
    {"env": "real"}, {"side": "BUY"},
])
def test_does_not_rewrite_other_or_uncertain_order(local_order, changes):
    repo, order, identity, row = local_order
    with repo.engine.begin() as conn:
        conn.execute(order.insert(), {**row, **changes})
    assert not repo.mark_practice_sell_pretrade_not_sent(**identity)
    with repo.engine.connect() as conn:
        actual = conn.execute(sa.select(order)).mappings().one()
    assert actual["status"] == changes.get("status", row["status"])
    assert actual["response_json"] is None


def test_tampered_or_real_proof_is_not_excluded(local_order):
    repo, order, _, row = local_order
    row.update(env="real", status="ERROR", response_json={
        "rt_cd": "KR_PB1_SELL_PRETRADE_DENIED", "broker_submit": False,
        "order_http_attempted": False})
    with repo.engine.begin() as conn:
        conn.execute(order.insert(), row)
        conn.execute(order.insert(), {**row, "order_id": "unproven",
                     "env": "practice", "response_json": {**row["response_json"],
                                                           "order_http_attempted": None}})
    for env in ("real", "practice"):
        assert has_unresolved_kr_sell_orders(engine=repo.engine, env=env,
                                             code="005930", trading_epoch_id="epoch")


def test_native_denied_stop_leaves_proof_without_broker_send(monkeypatch):
    from tests.kr.test_kr257_paper_stop36_e2e import _setup, _tick
    from tests.kr.test_pr144_pb1_ambiguous_order_paths import _new_db, RetryableSellKis

    db = _new_db()
    kis = RetryableSellKis()
    engine, pos = _setup(monkeypatch, db, kis, mark=94)
    monkeypatch.setattr(engine, "_pretrade_check", lambda **kwargs: False)
    result = _tick(engine, pos, mark=94)
    assert result["order_skip_reasons"] == ["pretrade_blocked"]
    assert kis.sell_quantities == []
    table = schema.schema_for_engine(db).orders
    with db.connect() as conn:
        row = conn.execute(sa.select(table).where(table.c.side == "SELL")).mappings().one()
    assert row["status"] == "ERROR"
    assert row["request_json"].get("strategy_owner") == "PB1", (row["request_json"].get("strategy_owner"), row["position_cycle_id"])
    assert row["response_json"]["rt_cd"] == "KR_PB1_SELL_PRETRADE_DENIED"
    assert not has_unresolved_kr_sell_orders(engine=db, env="practice", code=row["code"],
                                             trading_epoch_id=row["trading_epoch_id"])
    db.dispose()
