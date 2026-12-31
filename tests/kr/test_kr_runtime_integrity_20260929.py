from __future__ import annotations

from datetime import datetime, timedelta
from types import SimpleNamespace
from uuid import uuid4

import pytest
import sqlalchemy as sa

from trader.db.repos import FillsRepo
from trader.db.schema import schema_for_engine
from trader.kr import runtime_integrity_20260929 as fix
from trader.kis_wrapper import KisTemporaryError

STRATEGY = "pb1_pullback_close"
# These fixtures assume the order created two minutes earlier is on the same
# trading date, and one day earlier is the previous date. A CI run around
# KST midnight violates those preconditions. Keep synthetic business time fixed.
_FIXTURE_NOW = datetime(2026, 9, 29, 10, 30, tzinfo=fix._KST)


def _db():
    engine = sa.create_engine("sqlite:///:memory:")
    schema_for_engine(engine).metadata.create_all(engine)
    return engine


def _portfolio_epoch(conn, schema, epoch_id: str):
    conn.execute(
        sa.insert(schema.portfolio_epochs).values(
            portfolio_epoch_id=epoch_id,
            env="practice",
            account_id="practice:test",
            sid=1,
            mode=1,
            strategy=STRATEGY,
            status="ACTIVE",
        )
    )


def _plan():
    return {
        "entry_thesis": "PULLBACK_CONTINUATION",
        "entry_reason": "ENTRY_PULLBACK",
        "entry_style_selected": "ENTRY_PULLBACK",
        "trade_horizon": "SWING",
        "exit_policy_family": "SWING_STAGED_EXIT",
        "eod_action": "CARRY_IF_NO_EXIT_SIGNAL",
        "force_eod_close": False,
        "policy_source": "style_mapping",
        "policy_version": "pb1_entry_exit_plan_v1",
        "risk_plan": {"initial_stop": 43573.21428571428, "risk_R": 5776.785714285717},
        "time_plan": {"max_trading_days": 10},
    }


def _meta():
    return {
        "entry_reason": "ENTRY_PULLBACK",
        "entry_style_selected": "ENTRY_PULLBACK",
        "entry_decision_family": "ENTRY_PULLBACK_OVERRIDE",
        "entry_thesis": "PULLBACK_CONTINUATION",
        "trade_horizon": "SWING",
        "exit_policy_family": "SWING_STAGED_EXIT",
        "initial_stop_price": 43573.21428571428,
        "tp1_done": False,
        "tp2_done": False,
    }


def _ccld_row(
    odno: str,
    *,
    qty: int = 21,
    avg: float = 49350.0,
    code: str = "028050",
    ccld_tmd: str | None = "101530",
):
    row = {
        "odno": odno,
        "pdno": code,
        "sll_buy_dvsn_cd": "02",
        "ord_qty": str(qty),
        "tot_ccld_qty": str(qty),
        "avg_prvs": str(avg),
    }
    if ccld_tmd is not None:
        row["ccld_tmd"] = ccld_tmd
    return row


class _ExactCcldKis:
    def __init__(self, rows):
        self.rows = list(rows)
        self.calls = []

    def inquire_daily_ccld(self, **kwargs):
        self.calls.append(dict(kwargs))
        return {"rt_cd": "0", "output1": list(self.rows)}


def _insert_source_order(
    conn,
    schema,
    *,
    order_id: str,
    cycle_id: str,
    epoch_id: str,
    now,
    status: str = "ACKED",
    odno: str = "0000010034",
    qty: int = 21,
):
    conn.execute(
        sa.insert(schema.orders).values(
            order_id=order_id,
            position_cycle_id=cycle_id,
            portfolio_epoch_id=epoch_id,
            env="practice",
            strategy=STRATEGY,
            sid=1,
            mode=1,
            code="028050",
            market="KOSPI",
            side="BUY",
            ord_type="LIMIT",
            qty=qty,
            stage="ENTRY",
            client_order_key=f"sep28-samsung-ea-{order_id}",
            status=status,
            kis_odno=odno,
            broker_order_id=odno,
            entry_meta_json=_meta(),
            entry_reason="ENTRY_PULLBACK",
            entry_style_selected="ENTRY_PULLBACK",
            entry_decision_family="ENTRY_PULLBACK_OVERRIDE",
            request_json={
                "pre_order_holding_qty": 0,
                "entry_meta": _meta(),
                "entry_exit_plan": _plan(),
            },
            response_json={"rt_cd": "0"},
            submitted_at=now - timedelta(days=1, minutes=1),
            acked_at=now - timedelta(days=1),
            created_at=now - timedelta(days=1, minutes=2),
        )
    )


def _insert_imported_position(conn, schema, *, position_id: str, cycle_id: str, epoch_id: str, now):
    conn.execute(
        sa.insert(schema.positions).values(
            position_id=position_id,
            position_cycle_id=cycle_id,
            portfolio_epoch_id=epoch_id,
            opened_at=now,
            position_origin="IMPORTED",
            env="practice",
            strategy=STRATEGY,
            sid=1,
            mode=1,
            code="028050",
            market="KOSPI",
            qty=21,
            avg_buy_price=49350.0,
            status="OPEN",
            entry_thesis="POLICY_MISSING",
            exit_policy_family="POLICY_MISSING",
            policy_source="missing",
            entry_meta_json={},
            entry_exit_plan_json={},
            position_meta={},
        )
    )


def test_buy_submit_budget_gate_fails_before_http(monkeypatch):
    calls = []

    def original(self, method, url, *args, **kwargs):
        calls.append((method, url))
        return {"rt_cd": "0"}

    monkeypatch.setattr(fix, "kr_tick_remaining_sec", lambda *_args, **_kwargs: 8.0)
    wrapped = fix._build_order_submit_budget_guard(original)
    with pytest.raises(KisTemporaryError, match="BEFORE_KIS_REQUEST"):
        wrapped(
            SimpleNamespace(_kr_stage_deadline=None),
            "POST",
            "https://openapivts.koreainvestment.com:29443/uapi/domestic-stock/v1/trading/order-cash",
            headers={"tr_id": "VTTC0012U"},
        )
    assert calls == []


def test_buy_submit_budget_gate_never_blocks_sell(monkeypatch):
    calls = []

    def original(self, method, url, *args, **kwargs):
        calls.append((method, url))
        return {"rt_cd": "0"}

    monkeypatch.setattr(fix, "kr_tick_remaining_sec", lambda *_args, **_kwargs: 1.0)
    wrapped = fix._build_order_submit_budget_guard(original)
    result = wrapped(
        SimpleNamespace(_kr_stage_deadline=None),
        "POST",
        "https://openapivts.koreainvestment.com:29443/uapi/domestic-stock/v1/trading/order-cash",
        headers={"tr_id": "VTTC0011U"},
    )
    assert result["rt_cd"] == "0"
    assert len(calls) == 1


def test_buy_submit_budget_gate_does_not_block_data_endpoint(monkeypatch):
    calls = []

    def original(self, method, url, *args, **kwargs):
        calls.append((method, url))
        return {"rt_cd": "0"}

    monkeypatch.setattr(fix, "kr_tick_remaining_sec", lambda *_args, **_kwargs: 1.0)
    wrapped = fix._build_order_submit_budget_guard(original)
    result = wrapped(
        SimpleNamespace(_kr_stage_deadline=None),
        "GET",
        "https://x/uapi/domestic-stock/v1/quotations/inquire-price",
    )
    assert result["rt_cd"] == "0"
    assert len(calls) == 1


def test_daily_ccld_capture_rejects_diag_stub_and_incomplete_page():
    day = _FIXTURE_NOW.strftime("%Y%m%d")

    def diag(_self, **_kwargs):
        return {"rt_cd": "0", "_diag_stub": True, "output1": []}

    kis = SimpleNamespace()
    fix._build_daily_ccld_capture_guard(diag)(kis, start_date=day, end_date=day)
    assert not hasattr(kis, "_kr_20260929_daily_ccld_snapshot")

    def incomplete(_self, **_kwargs):
        return {
            "rt_cd": "0",
            "output1": [{"pdno": "005930"}],
            "ctx_area_fk100": "NEXT",
            "ctx_area_nk100": "KEY",
            "_response_meta": {"tr_cont": "F"},
        }

    fix._build_daily_ccld_capture_guard(incomplete)(kis, start_date=day, end_date=day)
    assert not hasattr(kis, "_kr_20260929_daily_ccld_snapshot")


def test_active_epoch_lookup_failure_fails_closed_when_enforced(monkeypatch):
    monkeypatch.setattr(fix, "trading_epoch_enforced", lambda: True)
    monkeypatch.setattr(fix, "get_account_key", lambda **_kwargs: "practice:test")

    def fail(*_args, **_kwargs):
        raise RuntimeError("epoch db unavailable")

    monkeypatch.setattr(fix, "active_trading_epoch_id", fail)
    with pytest.raises(RuntimeError, match="epoch db unavailable"):
        fix._active_epoch(object(), "practice")


def test_same_day_unresolved_requires_two_distinct_negative_proofs(monkeypatch):
    engine = _db()
    schema = schema_for_engine(engine)
    order_id, cycle_id, epoch_id = str(uuid4()), str(uuid4()), str(uuid4())
    now = _FIXTURE_NOW
    with engine.begin() as conn:
        _portfolio_epoch(conn, schema, epoch_id)
        conn.execute(
            sa.insert(schema.orders).values(
                order_id=order_id,
                position_cycle_id=cycle_id,
                portfolio_epoch_id=epoch_id,
                env="practice",
                strategy=STRATEGY,
                sid=1,
                mode=1,
                code="039030",
                market="KOSPI",
                side="BUY",
                ord_type="LIMIT",
                qty=2,
                stage="ENTRY",
                client_order_key="sep29-unresolved",
                status="UNRESOLVED_ACK",
                request_json={"pre_order_holding_qty": 0},
                response_json={"rt_cd": "UNRESOLVED_ACK"},
                created_at=now - timedelta(minutes=2),
            )
        )
    monkeypatch.setattr(fix, "_active_epoch", lambda *_args, **_kwargs: None)
    kis = SimpleNamespace(
        _kr_20260929_daily_ccld_snapshot={
            "captured_mono": fix.time.monotonic(),
            "start_date": now.strftime("%Y%m%d"),
            "end_date": now.strftime("%Y%m%d"),
            "codes": [],
            "authoritative_complete": True,
        }
    )

    first = fix._terminalize_unresolved_orders(
        engine=engine, kis=kis, env="practice", strategy=STRATEGY, holdings_rows=[], now=now
    )
    assert first["terminalized"] == []
    with engine.connect() as conn:
        row = conn.execute(sa.select(schema.orders).where(schema.orders.c.order_id == order_id)).mappings().one()
    assert row["status"] == "UNRESOLVED_ACK"
    assert fix._json_dict(row["response_json"])["negative_broker_truth"]["count"] == 1

    same = fix._terminalize_unresolved_orders(
        engine=engine,
        kis=kis,
        env="practice",
        strategy=STRATEGY,
        holdings_rows=[],
        now=now + timedelta(seconds=5),
    )
    assert same["terminalized"] == []

    kis._kr_20260929_daily_ccld_snapshot["captured_mono"] = fix.time.monotonic() - 0.001
    second = fix._terminalize_unresolved_orders(
        engine=engine,
        kis=kis,
        env="practice",
        strategy=STRATEGY,
        holdings_rows=[],
        now=now + timedelta(seconds=10),
    )
    assert second["terminalized"] == ["039030"]
    with engine.connect() as conn:
        row = conn.execute(sa.select(schema.orders).where(schema.orders.c.order_id == order_id)).mappings().one()
    assert row["status"] == "ERROR"
    assert fix._json_dict(row["response_json"])["manual_resolution"] == "BROKER_TRUTH_NO_ORDER_OBSERVED"


def test_prior_day_no_odno_day_order_without_fill_is_terminalized(monkeypatch):
    engine = _db()
    schema = schema_for_engine(engine)
    order_id, cycle_id, epoch_id = str(uuid4()), str(uuid4()), str(uuid4())
    now = _FIXTURE_NOW
    with engine.begin() as conn:
        _portfolio_epoch(conn, schema, epoch_id)
        conn.execute(
            sa.insert(schema.orders).values(
                order_id=order_id,
                position_cycle_id=cycle_id,
                portfolio_epoch_id=epoch_id,
                env="practice",
                strategy=STRATEGY,
                sid=1,
                mode=1,
                code="047050",
                market="KOSPI",
                side="BUY",
                ord_type="LIMIT",
                qty=20,
                stage="ENTRY",
                client_order_key="sep28-stale-unresolved",
                status="UNRESOLVED_ACK",
                request_json={"pre_order_holding_qty": 0},
                response_json={"rt_cd": "UNRESOLVED_ACK"},
                created_at=now - timedelta(days=1, minutes=10),
            )
        )
    monkeypatch.setattr(fix, "_active_epoch", lambda *_args, **_kwargs: None)
    result = fix._terminalize_unresolved_orders(
        engine=engine,
        kis=SimpleNamespace(),
        env="practice",
        strategy=STRATEGY,
        holdings_rows=[],
        now=now,
    )
    assert result["terminalized"] == ["047050"]
    with engine.connect() as conn:
        row = conn.execute(sa.select(schema.orders).where(schema.orders.c.order_id == order_id)).mappings().one()
    assert row["status"] == "ERROR"
    assert fix._json_dict(row["response_json"])["manual_resolution"] == "BROKER_TRUTH_EXPIRED_DAY_ORDER_NO_HOLDING"


def test_cross_day_acked_buy_restores_only_with_exact_execution_proof(monkeypatch):
    engine = _db()
    schema = schema_for_engine(engine)
    order_id = str(uuid4())
    source_cycle, imported_cycle, epoch_id, position_id = (
        str(uuid4()), str(uuid4()), str(uuid4()), str(uuid4())
    )
    now = _FIXTURE_NOW
    with engine.begin() as conn:
        _portfolio_epoch(conn, schema, epoch_id)
        _insert_source_order(
            conn,
            schema,
            order_id=order_id,
            cycle_id=source_cycle,
            epoch_id=epoch_id,
            now=now,
        )
        _insert_imported_position(
            conn,
            schema,
            position_id=position_id,
            cycle_id=imported_cycle,
            epoch_id=epoch_id,
            now=now,
        )
    monkeypatch.setattr(fix, "_active_epoch", lambda *_args, **_kwargs: None)
    kis = _ExactCcldKis([_ccld_row("0000010034")])

    result = fix._recover_cross_day_contract_from_holdings(
        engine=engine,
        kis=kis,
        env="practice",
        strategy=STRATEGY,
        holdings_rows=[{"pdno": "028050", "hldg_qty": "21", "pchs_avg_pric": "49350"}],
        now=now,
    )
    assert result["recovered"] == ["028050"]
    with engine.connect() as conn:
        pos = conn.execute(sa.select(schema.positions).where(schema.positions.c.position_id == position_id)).mappings().one()
        order = conn.execute(sa.select(schema.orders).where(schema.orders.c.order_id == order_id)).mappings().one()
        fills = conn.execute(sa.select(schema.fills).where(schema.fills.c.order_id == order_id)).mappings().all()
    assert pos["position_origin"] == "SYSTEM"
    assert str(pos["position_cycle_id"]) == source_cycle
    assert pos["entry_reason"] == "ENTRY_PULLBACK"
    assert pos["entry_decision_family"] == "ENTRY_PULLBACK_OVERRIDE"
    assert pos["trade_horizon"] == "SWING"
    assert pos["exit_policy_family"] == "SWING_STAGED_EXIT"
    expected_opened_at = datetime.combine(
        (now - timedelta(days=1)).date(),
        datetime.strptime("101530", "%H%M%S").time(),
        tzinfo=fix._KST,
    )
    assert fix._kst_dt(pos["opened_at"]) == expected_opened_at
    assert fix._kst_dt(pos["entry_ts"]) == expected_opened_at
    assert float(pos["initial_stop_price"]) == pytest.approx(43573.21428571428)
    assert order["status"] == "FILLED"
    assert sum(int(fill["qty"]) for fill in fills) == 21
    assert kis.calls


def test_kis_ord_timestamp_aliases_preserve_cross_day_execution_date():
    timestamp = fix._execution_fill_timestamp(
        {"ord_dt": "20261004", "ord_tmd": "101530"},
        fallback_date=datetime(2026, 10, 5).date(),
    )

    assert timestamp == datetime(2026, 10, 4, 10, 15, 30, tzinfo=fix._KST)


def test_cross_day_fill_without_execution_time_stays_policy_missing(monkeypatch):
    engine = _db()
    schema = schema_for_engine(engine)
    order_id, source_cycle, imported_cycle, epoch_id, position_id = (
        str(uuid4()), str(uuid4()), str(uuid4()), str(uuid4()), str(uuid4())
    )
    now = _FIXTURE_NOW
    with engine.begin() as conn:
        _portfolio_epoch(conn, schema, epoch_id)
        _insert_source_order(
            conn,
            schema,
            order_id=order_id,
            cycle_id=source_cycle,
            epoch_id=epoch_id,
            now=now,
        )
        _insert_imported_position(
            conn,
            schema,
            position_id=position_id,
            cycle_id=imported_cycle,
            epoch_id=epoch_id,
            now=now,
        )
    monkeypatch.setattr(fix, "_active_epoch", lambda *_args, **_kwargs: None)
    result = fix._recover_cross_day_contract_from_holdings(
        engine=engine,
        kis=_ExactCcldKis([_ccld_row("0000010034", ccld_tmd=None)]),
        env="practice",
        strategy=STRATEGY,
        holdings_rows=[{"pdno": "028050", "hldg_qty": "21", "pchs_avg_pric": "49350"}],
        now=now,
    )
    assert result["recovered"] == []
    assert result["review_required"] == ["028050"]
    with engine.connect() as conn:
        pos = conn.execute(
            sa.select(schema.positions).where(schema.positions.c.position_id == position_id)
        ).mappings().one()
    assert pos["position_origin"] == "IMPORTED"
    assert pos["exit_policy_family"] == "POLICY_MISSING"


def test_cross_day_acked_buy_without_execution_evidence_stays_policy_missing(monkeypatch):
    engine = _db()
    schema = schema_for_engine(engine)
    order_id, source_cycle, imported_cycle, epoch_id, position_id = (
        str(uuid4()), str(uuid4()), str(uuid4()), str(uuid4()), str(uuid4())
    )
    now = _FIXTURE_NOW
    with engine.begin() as conn:
        _portfolio_epoch(conn, schema, epoch_id)
        _insert_source_order(
            conn,
            schema,
            order_id=order_id,
            cycle_id=source_cycle,
            epoch_id=epoch_id,
            now=now,
        )
        _insert_imported_position(
            conn,
            schema,
            position_id=position_id,
            cycle_id=imported_cycle,
            epoch_id=epoch_id,
            now=now,
        )
    monkeypatch.setattr(fix, "_active_epoch", lambda *_args, **_kwargs: None)
    result = fix._recover_cross_day_contract_from_holdings(
        engine=engine,
        kis=_ExactCcldKis([]),
        env="practice",
        strategy=STRATEGY,
        holdings_rows=[{"pdno": "028050", "hldg_qty": "21", "pchs_avg_pric": "49350"}],
        now=now,
    )
    assert result["recovered"] == []
    with engine.connect() as conn:
        pos = conn.execute(sa.select(schema.positions).where(schema.positions.c.position_id == position_id)).mappings().one()
        order = conn.execute(sa.select(schema.orders).where(schema.orders.c.order_id == order_id)).mappings().one()
    assert pos["position_origin"] == "IMPORTED"
    assert pos["exit_policy_family"] == "POLICY_MISSING"
    assert order["status"] == "ACKED"


def test_cross_day_partial_fill_persists_only_missing_remainder(monkeypatch):
    engine = _db()
    schema = schema_for_engine(engine)
    order_id, source_cycle, imported_cycle, epoch_id, position_id = (
        str(uuid4()), str(uuid4()), str(uuid4()), str(uuid4()), str(uuid4())
    )
    now = _FIXTURE_NOW
    with engine.begin() as conn:
        _portfolio_epoch(conn, schema, epoch_id)
        _insert_source_order(
            conn,
            schema,
            order_id=order_id,
            cycle_id=source_cycle,
            epoch_id=epoch_id,
            now=now,
            status="PARTIAL_FILLED",
        )
        _insert_imported_position(
            conn,
            schema,
            position_id=position_id,
            cycle_id=imported_cycle,
            epoch_id=epoch_id,
            now=now,
        )
    FillsRepo(engine).upsert_fill(
        env="practice",
        run_id=None,
        order_id=order_id,
        kis_odno="0000010034",
        trade_id=f"partial-existing-{order_id}",
        code="028050",
        market="KOSPI",
        side="BUY",
        qty=8,
        price=49350.0,
        fee=0.0,
        tax=0.0,
        filled_at=now - timedelta(days=1),
        raw_json={"source": "test_existing_partial"},
        fill_meta_json={"fill_source": "test"},
    )
    monkeypatch.setattr(fix, "_active_epoch", lambda *_args, **_kwargs: None)
    result = fix._recover_cross_day_contract_from_holdings(
        engine=engine,
        kis=_ExactCcldKis([_ccld_row("0000010034")]),
        env="practice",
        strategy=STRATEGY,
        holdings_rows=[{"pdno": "028050", "hldg_qty": "21", "pchs_avg_pric": "49350"}],
        now=now,
    )
    assert result["recovered"] == ["028050"]
    with engine.connect() as conn:
        fills = conn.execute(sa.select(schema.fills).where(schema.fills.c.order_id == order_id)).mappings().all()
        order = conn.execute(sa.select(schema.orders).where(schema.orders.c.order_id == order_id)).mappings().one()
    assert sorted(int(fill["qty"]) for fill in fills) == [8, 13]
    assert sum(int(fill["qty"]) for fill in fills) == 21
    assert order["status"] == "FILLED"


def test_cross_day_policy_recovery_refuses_symbol_only_ambiguity(monkeypatch):
    engine = _db()
    schema = schema_for_engine(engine)
    epoch_id = str(uuid4())
    now = _FIXTURE_NOW
    order_ids = [str(uuid4()), str(uuid4())]
    with engine.begin() as conn:
        _portfolio_epoch(conn, schema, epoch_id)
        for order_id, odno in zip(order_ids, ("ODNO-A", "ODNO-B")):
            _insert_source_order(
                conn,
                schema,
                order_id=order_id,
                cycle_id=str(uuid4()),
                epoch_id=epoch_id,
                now=now,
                odno=odno,
            )
        _insert_imported_position(
            conn,
            schema,
            position_id=str(uuid4()),
            cycle_id=str(uuid4()),
            epoch_id=epoch_id,
            now=now,
        )
    monkeypatch.setattr(fix, "_active_epoch", lambda *_args, **_kwargs: None)
    kis = _ExactCcldKis([_ccld_row("ODNO-A"), _ccld_row("ODNO-B")])
    result = fix._recover_cross_day_contract_from_holdings(
        engine=engine,
        kis=kis,
        env="practice",
        strategy=STRATEGY,
        holdings_rows=[{"pdno": "028050", "hldg_qty": "21", "pchs_avg_pric": "49350"}],
        now=now,
    )
    assert result["recovered"] == []
    assert result["review_required"] == ["028050"]


@pytest.mark.parametrize("prior_day", [False, True])
@pytest.mark.parametrize("claim_epoch_matches", [True, False])
def test_durable_pb1_uncertain_claim_never_terminalized_by_negative_observation(
    monkeypatch, prior_day, claim_epoch_matches,
):
    engine = _db()
    schema = schema_for_engine(engine)
    now = datetime(2026, 11, 27, 10, 30, tzinfo=fix._KST)
    order_id, cycle_id, epoch_id = str(uuid4()), str(uuid4()), str(uuid4())
    key = "claimed-negative-buy"
    action_key = "a" * 64
    trading_epoch = str(uuid4())
    claim_epoch = trading_epoch if claim_epoch_matches else str(uuid4())
    with engine.begin() as conn:
        _portfolio_epoch(conn, schema, epoch_id)
        conn.execute(schema.orders.insert().values(
            order_id=order_id, position_cycle_id=cycle_id, portfolio_epoch_id=epoch_id,
            trading_epoch_id=trading_epoch,
            env="practice", strategy=STRATEGY, sid=1, mode=1, code="012750",
            market="KOSPI", side="BUY", ord_type="LIMIT", qty=19, stage="ENTRY",
            client_order_key=key, status="UNRESOLVED_ACK",
            request_json={"pre_order_holding_qty": 0},
            response_json={"rt_cd": "UNRESOLVED_ACK"},
            created_at=now-timedelta(days=int(prior_day), minutes=3)))
        conn.execute(schema.execution_claims.insert().values(
            action_key=action_key, env="practice", account_id="fixture", market="KR",
            trading_epoch_id=claim_epoch, strategy_owner="PB1", lifecycle_id="entry:012750",
            action="BUY_ENTRY:PB1-AM", target_qty=19, cumulative_filled_qty=0,
            remaining_target_qty=19, active_attempt_id="attempt",
            action_state="UNCERTAIN", trade_date=(now-timedelta(days=int(prior_day))).date()))
        conn.execute(schema.execution_attempts.insert().values(
            attempt_id="attempt", action_key=action_key, attempt_no=1,
            requested_qty=19, client_order_key=key, attempt_state="UNRESOLVED",
            authoritative=False))
    monkeypatch.setattr(fix, "_active_epoch", lambda *_a, **_kw: trading_epoch)
    kis = SimpleNamespace(_kr_20260929_daily_ccld_snapshot={
        "captured_mono": fix.time.monotonic(), "start_date": now.strftime("%Y%m%d"),
        "end_date": now.strftime("%Y%m%d"), "codes": [], "authoritative_complete": True})
    for _ in range(2):
        result = fix._terminalize_unresolved_orders(engine=engine, kis=kis,
            env="practice", strategy=STRATEGY, holdings_rows=[], now=now)
        assert result["terminalized"] == []
        kis._kr_20260929_daily_ccld_snapshot["captured_mono"] -= .001
    with engine.connect() as conn:
        order = conn.execute(sa.select(schema.orders).where(
            schema.orders.c.order_id == order_id)).mappings().one()
        assert order["status"] == "UNRESOLVED_ACK"
        assert order["trading_epoch_id"] == trading_epoch
        claim = conn.execute(sa.select(schema.execution_claims)).mappings().one()
        assert claim["trading_epoch_id"] == claim_epoch
        assert claim["action_state"] == "UNCERTAIN"
        assert claim["active_attempt_id"] == "attempt"
        if not prior_day:
            response = fix._json_dict(order["response_json"])
            assert response["negative_truth_claim_fenced"] is True
            assert response.get("auto_terminalized") is not True


@pytest.mark.parametrize("current_proven", [True, False])
def test_current_only_convergence_wrapper_preserves_canonical_proof(monkeypatch, current_proven):
    from trader.kr.historical_recovery_journal import (
        RecoveryLane, current_tick_reconcile_proves_buy_safe,
    )
    # A dated historical claim remains unresolved but cannot trigger the
    # legacy all-dates query on this tick. A current proof failure still blocks.
    result = {
        "ok": current_proven, "degraded": None if current_proven else "CURRENT_UNVERIFIED",
        "historical_recovery_executed": False,
        "current_only_fresh_broker_proven": current_proven,
        "frozen_contract_invariant_violations": 0,
        "unresolved_broker_activity": not current_proven,
        "guard_reason": None,
        "_final_holdings_rows": [],
        "execution_claim_health": {
            "available": True, "unresolved_execution_actions": 2,
            "unresolved_source_date_prior": 2,
            "unresolved_source_date_current": 0,
            "unresolved_source_date_other_or_unknown": 0,
        },
    }
    def forbidden(**kwargs):
        pytest.fail("CURRENT_ONLY must not enter legacy historical recovery or global open count")
    for name in ("_recover_cross_day_contract_from_holdings",
                 "_terminalize_unresolved_orders", "_count_open_activity"):
        monkeypatch.setattr(fix, name, forbidden)
    wrapped = fix._build_reconcile_convergence_guard(lambda **kwargs: result)
    actual = wrapped(engine=object(), kis=object(), env="practice",
                     strategy=STRATEGY, historical_recovery=False)
    assert actual is result
    assert current_tick_reconcile_proves_buy_safe(
        lane=RecoveryLane("CURRENT_ONLY"), result=actual,
        durable_record_ok=True,
    ) is current_proven
    assert not current_tick_reconcile_proves_buy_safe(
        lane=RecoveryLane("CURRENT_ONLY"), result=actual,
        durable_record_ok=False,
    )


def test_full_recovery_keeps_legacy_convergence_maintenance(monkeypatch):
    calls = []
    def recovery(**kwargs):
        calls.append("cross_day")
        return {"recovered": [], "review_required": []}
    def converge(**kwargs):
        calls.append("negative_truth")
        return {"terminalized": []}
    def count(**kwargs):
        calls.append("open_count")
        return 1
    monkeypatch.setattr(fix, "_recover_cross_day_contract_from_holdings", recovery)
    monkeypatch.setattr(fix, "_terminalize_unresolved_orders", converge)
    monkeypatch.setattr(fix, "_count_open_activity", count)
    result = {"ok": False, "historical_recovery_executed": True,
              "_final_holdings_rows": [], "unresolved_broker_activity": True}
    wrapped = fix._build_reconcile_convergence_guard(lambda **kwargs: result)
    actual = wrapped(engine=object(), kis=object(), env="practice",
                     strategy=STRATEGY, historical_recovery=True)
    assert calls == ["cross_day", "negative_truth", "open_count"]
    assert actual["unresolved_broker_activity"] is True
    assert actual["ok"] is False
