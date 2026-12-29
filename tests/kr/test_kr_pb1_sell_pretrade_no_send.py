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
    fills = sa.Table("fills", meta, sa.Column("order_id", sa.String))
    claims = sa.Table("execution_claims", meta, *[sa.Column(x, sa.String) for x in ("action_key","env","market")])
    attempts = sa.Table("execution_attempts", meta, *[sa.Column(x, sa.String) for x in ("attempt_id","action_key","client_order_key")])
    meta.create_all(engine)
    fake_schema = SimpleNamespace(orders=order, fills=fills,
                                  execution_claims=claims, execution_attempts=attempts)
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
    assert result["pretrade_no_send_evidence"]["status"] == "PERSISTED"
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

@pytest.mark.parametrize("evidence", ["fill","attempt","duplicate","http_response"])
def test_preclaim_proof_cannot_be_written_over_contradiction(local_order, evidence):
    repo, order, identity, row = local_order
    with repo.engine.begin() as conn:
        conn.execute(order.insert(), row)
        if evidence == "fill":
            conn.execute(repo._schema.fills.insert(), {"order_id":"original"})
        elif evidence == "attempt":
            conn.execute(repo._schema.execution_claims.insert(), {"action_key":"a","env":"practice","market":"KR"})
            conn.execute(repo._schema.execution_attempts.insert(), {"attempt_id":"a","action_key":"a","client_order_key":"local-attempt"})
        elif evidence == "duplicate":
            conn.execute(order.insert(), {**row,"order_id":"conflict"})
        else:
            conn.execute(order.update().values(response_json={"http_outcome":"UNKNOWN"}))
    assert not repo.mark_practice_sell_pretrade_not_sent(**identity)
    diag={}
    assert has_unresolved_kr_sell_orders(engine=repo.engine,env="practice",code="005930",
        trading_epoch_id="epoch",position_cycle_id="next-cycle",diagnostic=diag)
    assert diag["blocking_order_count"] >= 1
    assert not diag["blocking_orders"][0]["same_position"]
    assert diag["blocking_orders"][0]["status"] == "CREATED"

@pytest.mark.parametrize("evidence", ["fill","attempt","duplicate"])
def test_later_contradiction_invalidates_preclaim_proof(local_order, evidence):
    repo, order, identity, row = local_order
    with repo.engine.begin() as conn:
        conn.execute(order.insert(), row)
    assert repo.mark_practice_sell_pretrade_not_sent(**identity)
    with repo.engine.begin() as conn:
        if evidence == "fill":
            conn.execute(repo._schema.fills.insert(), {"order_id":"original"})
        elif evidence == "attempt":
            conn.execute(repo._schema.execution_claims.insert(), {"action_key":"a","env":"practice","market":"KR"})
            conn.execute(repo._schema.execution_attempts.insert(), {"attempt_id":"a","action_key":"a","client_order_key":"local-attempt"})
        else:
            conn.execute(order.insert(), {**row,"order_id":"conflict"})
    diag={}
    assert has_unresolved_kr_sell_orders(engine=repo.engine,env="practice",code="005930",
        trading_epoch_id="epoch",position_cycle_id="former-cycle",diagnostic=diag)
    original=next(r for r in diag["blocking_orders"] if r["order_id"]=="original")
    assert original["same_position"]
    assert original["reason"]=="CONTRADICTORY_LOCAL_EXECUTION_EVIDENCE"

@pytest.mark.parametrize("raises", [False,True])
def test_native_pretrade_failed_proof_reports_identity_and_preserves_fence(monkeypatch, raises):
    from tests.kr.test_kr257_paper_stop36_e2e import _setup, _tick
    from tests.kr.test_pr144_pb1_ambiguous_order_paths import _new_db, RetryableSellKis
    db = _new_db()
    kis = RetryableSellKis()
    engine, pos = _setup(monkeypatch, db, kis, mark=94)
    monkeypatch.setattr(engine, "_pretrade_check", lambda **kwargs: False)
    def fail(**kwargs):
        if raises:
            raise RuntimeError("proof write failed")
        return False
    monkeypatch.setattr(engine.orders_repo,"mark_practice_sell_pretrade_not_sent",fail)
    result = _tick(engine, pos, mark=94)
    assert kis.sell_quantities == []
    table = schema.schema_for_engine(db).orders
    with db.connect() as conn:
        row = conn.execute(sa.select(table).where(table.c.side == "SELL")).mappings().one()
    assert row["status"] == "CREATED"
    evidence=result["pretrade_no_send_evidence"]
    assert evidence["status"] == ("WRITE_FAILED:RuntimeError" if raises else "NOT_PERSISTED")
    assert evidence["order_id"] == str(row["order_id"])
    assert evidence["client_order_key"] == row["client_order_key"]
    assert evidence["position_cycle_id"] == str(row["position_cycle_id"])
    diag={}
    assert has_unresolved_kr_sell_orders(engine=db,env="practice",code=row["code"],
        trading_epoch_id=row["trading_epoch_id"],position_cycle_id=str(row["position_cycle_id"]),diagnostic=diag)
    assert diag["blocking_order_count"] == 1
    assert diag["blocking_orders"][0]["order_id"] == str(row["order_id"])
    assert diag["blocking_orders"][0]["same_position"]
    assert diag["first_blocking_created_at"]
    db.dispose()

@pytest.mark.parametrize("marker", ["KR_PB1_SELL_PRETRADE_DENIED","KR_US_TP_PRETRADE_DENIED"])
def test_legacy_preclaim_marker_does_not_override_execution_attempt(local_order, marker):
    repo, order, identity, row = local_order
    with repo.engine.begin() as conn:
        conn.execute(order.insert(), {**row, "status":"ERROR","response_json":{
            "rt_cd":marker, "broker_submit":False,"order_http_attempted":False}})
        conn.execute(repo._schema.execution_claims.insert(), {"action_key":"a","env":"practice","market":"KR"})
        conn.execute(repo._schema.execution_attempts.insert(), {"attempt_id":"a","action_key":"a","client_order_key":"local-attempt"})
    assert has_unresolved_kr_sell_orders(engine=repo.engine,env="practice",code="005930",trading_epoch_id="epoch")

def test_other_owner_cannot_reuse_pb1_preclaim_marker(local_order):
    repo, order, identity, row = local_order
    with repo.engine.begin() as conn:
        conn.execute(order.insert(), {**row, "strategy":"infinite", "status":"ERROR","response_json":{
            "rt_cd":"KR_PB1_SELL_PRETRADE_DENIED","broker_submit":False,"order_http_attempted":False}})
    assert has_unresolved_kr_sell_orders(engine=repo.engine,env="practice",code="005930",trading_epoch_id="epoch")
