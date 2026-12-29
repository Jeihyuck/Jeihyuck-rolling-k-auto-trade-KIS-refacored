"""PR: cross-date PB1 SELL reconciliation is bounded, original-day and fail-closed."""
from datetime import date, datetime, timezone
from types import SimpleNamespace
from zoneinfo import ZoneInfo

from trader.kr import cross_day_sell_auto_reconcile as recovery

KST = ZoneInfo("Asia/Seoul")


def _order(**overrides):
    row = {
        "order_id": "order-one",
        "env": "practice",
        "strategy": "pb1_pullback_close",
        "code": "028050",
        "side": "SELL",
        "qty": 33,
        "status": "SUBMITTED",
        "kis_odno": "0000034802",
        "broker_order_id": "0000034802",
        "trading_epoch_id": "current-epoch",
        "position_cycle_id": "exact-cycle",
        "portfolio_epoch_id": "exact-portfolio",
        "submitted_at": datetime(2026, 10, 27, 6, 16, tzinfo=timezone.utc),
        "created_at": datetime(2026, 10, 27, 6, 16, tzinfo=timezone.utc),
    }
    row.update(overrides)
    return row


def test_oct27_samsung_ea_is_still_candidate_oct30():
    selected, reason = recovery.select_pending_historical_sell(
        [_order()], today=date(2026, 10, 30), epoch_id="current-epoch"
    )
    assert reason == "READY"
    assert selected["code"] == "028050"
    assert selected["qty"] == 33
    assert selected["kis_odno"] == "0000034802"


def test_no_arbitrary_day_cutoff_for_still_unsettled_sell():
    selected, reason = recovery.select_pending_historical_sell(
        [_order(submitted_at=datetime(2026, 3, 1, tzinfo=timezone.utc))],
        today=date(2026, 10, 30), epoch_id="current-epoch",
    )
    assert reason == "READY" and selected is not None


def test_other_epoch_never_reconciled_under_current_account():
    selected, reason = recovery.select_pending_historical_sell(
        [_order(trading_epoch_id="previous-account-epoch")],
        today=date(2026, 10, 30), epoch_id="current-epoch",
    )
    assert selected is None and reason == "NO_PRIOR_DAY_PENDING_SELL"


def test_duplicate_broker_identity_and_missing_cycle_fail_closed():
    selected, reason = recovery.select_pending_historical_sell(
        [_order(), _order(order_id="another-order")],
        today=date(2026, 10, 30), epoch_id="current-epoch",
    )
    assert selected is None and reason == "DUPLICATE_ORIGINAL_SELL_IDENTITY"
    selected, reason = recovery.select_pending_historical_sell(
        [_order(position_cycle_id=None)],
        today=date(2026, 10, 30), epoch_id="current-epoch",
    )
    assert selected is None and reason == "ORIGINAL_SELL_IDENTITY_OR_QTY_INVALID"


def test_never_reconcile_current_day_or_filled_or_missing_broker_id():
    rows = [
        _order(status="FILLED"),
        _order(submitted_at=datetime(2026, 10, 30, 0, 1, tzinfo=timezone.utc)),
    ]
    selected, reason = recovery.select_pending_historical_sell(
        rows, today=date(2026, 10, 30), epoch_id="current-epoch",
    )
    assert selected is None and reason == "NO_PRIOR_DAY_PENDING_SELL"
    selected, reason = recovery.select_pending_historical_sell(
        [_order(kis_odno=None, broker_order_id=None)],
        today=date(2026, 10, 30), epoch_id="current-epoch",
    )
    assert selected is None and reason == "ORIGINAL_SELL_IDENTITY_OR_QTY_INVALID"


def test_close_only_and_practice_only(monkeypatch):
    stamp = datetime(2026, 10, 30, 15, 20, tzinfo=KST)
    monkeypatch.setenv("PB1_SESSION", "am")
    assert not recovery.should_run_close_recovery(env="practice", tick_ts=stamp)
    monkeypatch.setenv("PB1_SESSION", "close")
    assert recovery.should_run_close_recovery(env="practice", tick_ts=stamp)
    assert not recovery.should_run_close_recovery(env="real", tick_ts=stamp)
    assert not recovery.should_run_close_recovery(
        env="practice", tick_ts=datetime(2026, 10, 30, 14, 0, tzinfo=KST)
    )
    assert not recovery.should_run_close_recovery(env="practice", tick_ts=stamp, enabled="0")


class _Connection:
    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False


class _Engine:
    def connect(self):
        return _Connection()


def test_calls_original_day_authoritative_writer_once(monkeypatch):
    monkeypatch.setenv("PB1_SESSION", "close")
    monkeypatch.setattr(recovery, "get_account_key", lambda **kw: "practice-account")
    monkeypatch.setattr(recovery, "active_trading_epoch_id", lambda *a, **kw: "current-epoch")
    monkeypatch.setattr(recovery, "_load_pending_orders", lambda **kw: [_order()])
    monkeypatch.setattr(recovery, "_verify_original_sell_economics", lambda **kw: (True, "ECONOMIC_SETTLED"))
    import trader.reconcile_kis as rk
    calls = []

    def verified_reconcile(**kwargs):
        calls.append(kwargs)
        return {"orders": 1, "fills": 1}

    monkeypatch.setattr(rk, "reconcile_today", verified_reconcile)
    import trader.kr.unpriced_sell_audit as audit
    monkeypatch.setattr(audit, "audit_kr_pending_sell_orders", lambda *a, **kw: {"orders": []})
    result = recovery.run_one_historical_sell_recovery(
        engine=_Engine(), kis=object(), env="practice",
        strategy="pb1_pullback_close",
        tick_ts=datetime(2026, 10, 30, 15, 20, tzinfo=KST),
        ctx=object(),
    )
    assert result["state"] == "BATCH_COMPLETE"
    assert len(calls) == 1
    assert calls[0]["trade_date"] == date(2026, 10, 27)
    assert calls[0]["require_authoritative"] is True
    assert calls[0]["strict_sell_targets"] == {"028050": ("0000034802", 33)}
    assert calls[0]["strict_sell_order_ids"] == {"028050": "order-one"}
    assert calls[0]["strict_sell_epoch_id"] == "current-epoch"


def test_unverified_broker_response_keeps_retry_state(monkeypatch):
    monkeypatch.setenv("PB1_SESSION", "close")
    monkeypatch.setattr(recovery, "get_account_key", lambda **kw: "practice-account")
    monkeypatch.setattr(recovery, "active_trading_epoch_id", lambda *a, **kw: "current-epoch")
    monkeypatch.setattr(recovery, "_load_pending_orders", lambda **kw: [_order()])
    monkeypatch.setattr(recovery, "_verify_original_sell_economics", lambda **kw: (True, "ECONOMIC_SETTLED"))
    import trader.reconcile_kis as rk

    def failed_original_day(**kwargs):
        raise RuntimeError("KR_KIS_EXECUTION_EVIDENCE_NOT_AUTHORITATIVE")

    monkeypatch.setattr(rk, "reconcile_today", failed_original_day)
    result = recovery.run_one_historical_sell_recovery(
        engine=_Engine(), kis=object(), env="practice",
        strategy="pb1_pullback_close",
        tick_ts=datetime(2026, 10, 30, 15, 20, tzinfo=KST),
        ctx=object(),
    )
    assert result["state"] == "BATCH_WITH_PENDING"
    assert result["orders"][0]["error_type"] == "RuntimeError"


def test_order_read_failure_is_not_false_empty(monkeypatch):
    monkeypatch.setenv("PB1_SESSION", "close")
    monkeypatch.setattr(recovery, "get_account_key", lambda **kw: "practice-account")
    monkeypatch.setattr(recovery, "active_trading_epoch_id", lambda *a, **kw: "current-epoch")
    def no_db_read(**kwargs):
        assert kwargs["env"] == "practice"
        assert kwargs["strategy"] == "pb1_pullback_close"
        raise TimeoutError("database unavailable")
    monkeypatch.setattr(recovery, "_load_pending_orders", no_db_read)
    result = recovery.run_one_historical_sell_recovery(
        engine=_Engine(), kis=object(), env="practice",
        strategy="pb1_pullback_close",
        tick_ts=datetime(2026, 10, 30, 15, 20, tzinfo=KST),
        ctx=object(),
    )
    assert result["state"] == "RETRY_NEXT_CLOSE"


def test_all_symbols_are_recovered_even_when_one_proof_fails(monkeypatch):
    monkeypatch.setenv("PB1_SESSION", "close")
    monkeypatch.setattr(recovery, "get_account_key", lambda **kw: "account")
    monkeypatch.setattr(recovery, "active_trading_epoch_id", lambda *a, **kw: "current-epoch")
    orders = [
        _order(code="028050", order_id="one", kis_odno="0000034802"),
        _order(code="253590", order_id="two", kis_odno="0000013020"),
        _order(code="293490", order_id="three", kis_odno="0000034803"),
    ]
    monkeypatch.setattr(recovery, "_load_pending_orders", lambda **kw: list(orders))
    monkeypatch.setattr(recovery, "_verify_original_sell_economics", lambda **kw: (True, "ECONOMIC_SETTLED"))
    import trader.reconcile_kis as rk
    calls = []

    def fake_reconcile(**kwargs):
        code = next(iter(kwargs["strict_sell_targets"]))
        calls.append(code)
        if code == "253590":
            raise ValueError("unproven KIS execution amount")
        return {"orders": 1, "fills": 1}

    monkeypatch.setattr(rk, "reconcile_today", fake_reconcile)
    import trader.kr.unpriced_sell_audit as audit
    monkeypatch.setattr(audit, "audit_kr_pending_sell_orders", lambda *a, **kw: {"orders": []})
    result = recovery.run_all_historical_sell_recovery(
        engine=_Engine(), kis=object(), env="practice",
        strategy="pb1_pullback_close",
        tick_ts=datetime(2026, 10, 30, 15, 20, tzinfo=KST), ctx=object(),
    )
    assert result["eligible"] == 3
    assert result["attempted"] == 3
    assert result["pending"] == 1
    assert set(calls) == {"028050", "253590", "293490"}
    assert result["state"] == "BATCH_WITH_PENDING"


def test_invalid_one_symbol_does_not_starve_valid_other():
    valid, blocked = recovery.classify_pending_historical_sells(
        [_order(code="028050", order_id="bad", kis_odno="", broker_order_id=""),
         _order(code="293490", order_id="good", kis_odno="0000034803")],
        today=date(2026, 10, 30), epoch_id="current-epoch",
    )
    assert len(valid) == 1 and valid[0]["order_id"] == "good"
    assert len(blocked) == 1 and blocked[0]["order_id"] == "bad"


def test_two_distinct_orders_same_symbol_both_processed():
    items, blocked = recovery.classify_pending_historical_sells(
        [_order(order_id="one", kis_odno="0000034802"),
         _order(order_id="two", kis_odno="0000034803")],
        today=date(2026, 10, 30), epoch_id="current-epoch",
    )
    assert len(items) == 2 and not blocked



def test_terminal_filled_with_missing_economics_still_retries():
    selected, blocked = recovery.classify_pending_historical_sells(
        [_order(status="FILLED", _economic_repair_required=True)],
        today=date(2026, 10, 30), epoch_id="current-epoch",
    )
    assert len(selected) == 1 and not blocked


def test_actual_trading_reconcile_has_no_historical_calls():
    from pathlib import Path
    source = Path("trader/reconcile_kis.py").read_text(encoding="utf-8")
    # Only the post-close separate process may call historical original-day
    # KIS proof; never under synchronous protective SELL/BUIY reconciliation.
    assert "run_one_historical_sell_recovery(" not in source
    assert "run_all_historical_sell_recovery(" not in source


def test_close_wrapper_waits_for_trading_child_before_historical_repair():
    from pathlib import Path
    source = Path("scripts/wsl/run-kr-close.sh").read_text(encoding="utf-8")
    assert source.index("python -m trader.kr.runner.trade_session_runner") < source.index(
        "python -m scripts.kr_cross_day_sell_reconcile_close")
    assert "DISABLE_REAL_TRADING=1 NO_TRADE=1" in source
    assert 'if [[ "$rc" -ne 124 && "$rc" -ne 137' in source


def test_sqlite_all_statuses_and_native_economic_gap(monkeypatch):
    """Exercise the *actual* SQLAlchemy schema and historical SELL queue."""
    import uuid
    import sqlalchemy as sa
    from trader.db.schema import schema_for_engine

    def new_id():
        return str(uuid.uuid4())

    engine = sa.create_engine("sqlite:///:memory:")
    schema = schema_for_engine(engine)
    schema.metadata.create_all(engine)
    epoch = new_id()
    portfolio = new_id()
    cycle_a = new_id()
    cycle_b = new_id()
    order_a = new_id()
    order_b = new_id()
    now = datetime(2026, 10, 27, 6, 16, tzinfo=timezone.utc)
    def order_row(oid, cycle, code, no, status):
        return dict(order_id=oid, env="practice", strategy="pb1_pullback_close",
                    sid=1, mode=1, code=code, side="SELL", ord_type="MARKET",
                    market="KRX", qty=33, client_order_key="kr292:" + oid,
                    status=status, kis_odno=no, broker_order_id=no,
                    trading_epoch_id=epoch, portfolio_epoch_id=portfolio,
                    position_cycle_id=cycle, submitted_at=now, created_at=now,
                    request_json={"reason": "KR_CLOSE_DAY_FORCE_EOD"},
                    response_json={"confirmed_fill_qty": 33, "confirmed_fill_price": 24000,
                                   "confirmed_fill_notional": 792000})
    with engine.begin() as conn:
        conn.execute(sa.insert(schema.orders), [
            order_row(order_a, cycle_a, "028050", "0000034802", "FILLED"),
            order_row(order_b, cycle_b, "253590", "0000034803", "RECONCILED"),
        ])
        conn.execute(sa.insert(schema.positions), [
            dict(position_id=new_id(), env="practice", strategy="pb1_pullback_close",
                 sid=1, mode=1, code="028050", market="KRX", qty=0,
                 status="CLOSED", position_cycle_id=cycle_a, portfolio_epoch_id=portfolio,
                 trading_epoch_id=epoch, total_cost=0, realized_pnl=-50000,
                 avg_buy_price=None, closed_reason="FULL_SELL",
                 position_meta={"sell_execution_reconcile": {order_a: {
                     "confirmed_cumulative_qty": 33,
                     "qty_accounted": 33, "pnl_accounted_qty": 33,
                     "realized_pnl_status": "CONFIRMED",
                     "pnl_accounted_notional": 792000,
                 }}}),
            dict(position_id=new_id(), env="practice", strategy="pb1_pullback_close",
                 sid=1, mode=1, code="253590", market="KRX", qty=33,
                 status="OPEN", position_cycle_id=cycle_b, portfolio_epoch_id=portfolio,
                 trading_epoch_id=epoch, total_cost=825000, realized_pnl=0,
                 avg_buy_price=25000, closed_reason=None, position_meta={}),
        ])
        conn.execute(sa.insert(schema.fills), dict(
            fill_id=new_id(), env="practice", order_id=order_a, code="028050",
            market="KRX", side="SELL", qty=33, price=24000,
            trading_epoch_id=epoch, portfolio_epoch_id=portfolio,
            position_cycle_id=cycle_a, trade_id="kr292-exact-native", fee=0,
            tax=0, filled_at=now, raw_json={},
            fill_meta_json={"evidence_kind": "KIS_ORDER_CUMULATIVE_EXECUTION"},
        ))
    # SQLite drops tzinfo from DateTime(timezone=True). Explicitly restore the
    # *fixture's known UTC provenance*; production Postgres emits aware values
    # and deliberately fails closed on genuinely unproven naïve timestamps.
    original_kst_date = recovery._kst_date
    def sqlite_known_utc_date(value):
        if isinstance(value, datetime) and value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        return original_kst_date(value)
    monkeypatch.setattr(recovery, "_kst_date", sqlite_known_utc_date)
    try:
        rows = recovery._load_pending_orders(
            engine=engine, env="practice", strategy="pb1_pullback_close", epoch_id=epoch,
        )
        assert [r["code"] for r in rows] == ["253590"], rows
        assert rows[0]["_economic_repair_required"] is True
        selected, blocked = recovery.classify_pending_historical_sells(
            rows, today=date(2026, 10, 30), epoch_id=epoch,
        )
        assert len(selected) == 1 and not blocked
        assert selected[0]["code"] == "253590"
        with engine.connect() as conn:
            assert conn.execute(sa.select(schema.positions.c.qty).where(
                schema.positions.c.code == "253590")).scalar() == 33
    finally:
        engine.dispose()


def test_sqlite_sell_quantity_and_epoch_mismatch_never_pass_as_settled():
    import uuid
    import sqlalchemy as sa
    from trader.db.schema import schema_for_engine
    engine = sa.create_engine("sqlite:///:memory:")
    schema = schema_for_engine(engine)
    schema.metadata.create_all(engine)
    uid = lambda: str(uuid.uuid4())
    order_id, cycle, portfolio, epoch = uid(), uid(), uid(), uid()
    original = _order(
        order_id=order_id, position_cycle_id=cycle,
        portfolio_epoch_id=portfolio, trading_epoch_id=epoch,
    )
    with engine.begin() as conn:
        conn.execute(sa.insert(schema.orders), dict(
            order_id=order_id, env="practice", strategy="pb1_pullback_close",
            sid=1, mode=1, code="028050", market="KRX", side="SELL",
            ord_type="MARKET", qty=33, client_order_key="kr292:" + order_id,
            status="FILLED", kis_odno="0000034802",
            portfolio_epoch_id=portfolio, position_cycle_id=cycle,
            trading_epoch_id=epoch, request_json={"reason": "KR_CLOSE_DAY_FORCE_EOD"},
            response_json={"confirmed_fill_qty": 33, "confirmed_fill_notional": 792000,
                           "confirmed_fill_price": 24000},
        ))
        conn.execute(sa.insert(schema.positions), dict(
            position_id=uid(), env="practice", strategy="pb1_pullback_close",
            sid=1, mode=1, code="028050", market="KRX", qty=0, status="CLOSED",
            total_cost=0, realized_pnl=0, position_cycle_id=cycle,
            portfolio_epoch_id=portfolio, trading_epoch_id=epoch,
            closed_reason="FULL_SELL",
        ))
    try:
        good, reason = recovery._verify_original_sell_economics(engine=engine, source=original)
        assert not good and reason == "NATIVE_PRICED_SELL_FILL_GAP"
        old_epoch = dict(original, trading_epoch_id=uid())
        good, reason = recovery._verify_original_sell_economics(engine=engine, source=old_epoch)
        assert not good and reason == "ORIGINAL_ORDER_NOT_FILLED"
    finally:
        engine.dispose()


def test_bounded_close_batch_resumes_next_order_across_runs(monkeypatch, tmp_path):
    """A 420-second cap must not indefinitely retry the same oldest order."""
    monkeypatch.setenv("PB1_SESSION", "close")
    monkeypatch.setattr(recovery, "get_account_key", lambda **kw: "account")
    monkeypatch.setattr(recovery, "active_trading_epoch_id", lambda *a, **kw: "current-epoch")
    path = tmp_path / "cursor.json"
    monkeypatch.setattr(recovery, "_cursor_path", lambda **kw: path)
    orders = [
        _order(code="028050", order_id="one", kis_odno="0000034802"),
        _order(code="253590", order_id="two", kis_odno="0000013020"),
        _order(code="293490", order_id="three", kis_odno="0000034803"),
    ]
    monkeypatch.setattr(recovery, "_load_pending_orders", lambda **kw: list(orders))
    monkeypatch.setattr(recovery, "_verify_original_sell_economics", lambda **kw: (True, "ECONOMIC_SETTLED"))
    import trader.reconcile_kis as rk
    calls = []

    def old_day(**kwargs):
        calls.append(next(iter(kwargs["strict_sell_targets"])))
        return {"orders": 1, "fills": 1}
    monkeypatch.setattr(rk, "reconcile_today", old_day)
    for _ in range(3):
        moments = iter([0, 0, 400])
        monkeypatch.setattr(recovery, "monotonic", lambda: next(moments))
        result = recovery.run_all_historical_sell_recovery(
            engine=_Engine(), kis=object(), env="practice",
            strategy="pb1_pullback_close",
            tick_ts=datetime(2026, 10, 30, 15, 20, tzinfo=KST), ctx=object(),
        )
        assert result["attempted"] == 1
        assert result["deferred"] == 2
    assert set(calls) == {"028050", "253590", "293490"}
    assert path.is_file()
    assert not list(tmp_path.glob("*.tmp"))


def test_manual_postclose_entrypoint_refuses_nonpractice(monkeypatch):
    from scripts import kr_cross_day_sell_reconcile_close as entry
    monkeypatch.setenv("KIS_ENV", "real")
    monkeypatch.setenv("STRATEGY_ENV", "practice")
    monkeypatch.setenv("PB1_SESSION", "close")
    monkeypatch.setenv("WSL_RUN_SESSION", "close")
    monkeypatch.setenv("DISABLE_REAL_TRADING", "1")
    monkeypatch.setenv("NO_TRADE", "1")
    assert entry.main() == 3


def test_ack_only_sells_are_queued_without_broker_fill_inference():
    row = _order(
        code="253590", kis_odno=None, broker_order_id=None,
        status="ACK_DB_FAILED_RECONCILE_REQUIRED",
        response_json={"rt_cd": "0", "output": {"ODNO": "0000013020"}},
    )
    selected, blocked = recovery.classify_pending_historical_sells(
        [row], today=date(2026, 11, 2), epoch_id="current-epoch",
    )
    assert not blocked and len(selected) == 1
    assert selected[0]["_ack_only_odno"] == "0000013020"
    assert selected[0]["kis_odno"] is None  # must NOT mutate DB before original KIS proof
    bad = dict(row, response_json={"rt_cd": "1", "output": {"ODNO": "0000013020"}})
    selected, blocked = recovery.classify_pending_historical_sells(
        [bad], today=date(2026, 11, 2), epoch_id="current-epoch",
    )
    assert not selected and blocked


def test_original_ack_fallback_rejects_cross_epoch_and_ambiguous_orders(monkeypatch):
    """The missing-ODNO path is scoped to exact broker response and current account."""
    import uuid
    import sqlalchemy as sa
    from trader.db.schema import schema_for_engine
    uid = lambda: str(uuid.uuid4())
    engine = sa.create_engine("sqlite:///:memory:")
    schema = schema_for_engine(engine)
    schema.metadata.create_all(engine)
    epoch_id, old_epoch_id, cycle, portfolio = uid(), uid(), uid(), uid()
    order_id = uid()
    created = datetime(2026, 10, 30, 0, 45, 46, tzinfo=timezone.utc)
    with engine.begin() as conn:
        conn.execute(sa.insert(schema.orders), dict(
            order_id=order_id, env="practice", strategy="pb1_pullback_close",
            sid=1, mode=1, code="253590", market="KRX", side="SELL",
            ord_type="LIMIT", qty=110,
            client_order_key="kr292-ack-only:" + order_id,
            status="ACK_DB_FAILED_RECONCILE_REQUIRED",
            trading_epoch_id=epoch_id, portfolio_epoch_id=portfolio,
            position_cycle_id=cycle, kis_odno=None, broker_order_id=None,
            created_at=created, submitted_at=created,
            request_json={"entry_reason": "ENTRY_MOMENTUM_CONTINUATION"},
            response_json={"rt_cd": "0", "output": {"ODNO": "0000013020"}},
        ))
    monkeypatch.setattr(recovery, "get_account_key", lambda **kw: "account")
    monkeypatch.setattr(recovery, "active_trading_epoch_id", lambda *a, **kw: epoch_id)
    original_kst_date = recovery._kst_date
    def sqlite_known_utc_date(value):
        if isinstance(value, datetime) and value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        return original_kst_date(value)
    monkeypatch.setattr(recovery, "_kst_date", sqlite_known_utc_date)
    try:
        source = recovery.find_strict_original_ack_source(
            engine=engine, env="practice", strategy="pb1_pullback_close",
            code="253590", odno="0000013020",
            trade_date=date(2026, 10, 30), requested_qty=110,
        )
        assert source is not None and source["order_id"] == order_id
        assert source["kis_odno"] is None  # read-only identity lookup
        assert recovery.find_strict_original_ack_source(
            engine=engine, env="practice", strategy="pb1_pullback_close",
            code="253590", odno="0000013020",
            trade_date=date(2026, 10, 29), requested_qty=110,
        ) is None
        assert recovery.find_strict_original_ack_source(
            engine=engine, env="practice", strategy="pb1_pullback_close",
            code="253590", odno="0000013020",
            trade_date=date(2026, 10, 30), requested_qty=109,
        ) is None
        monkeypatch.setattr(recovery, "active_trading_epoch_id", lambda *a, **kw: old_epoch_id)
        assert recovery.find_strict_original_ack_source(
            engine=engine, env="practice", strategy="pb1_pullback_close",
            code="253590", odno="0000013020",
            trade_date=date(2026, 10, 30), requested_qty=110,
        ) is None
    finally:
        engine.dispose()


def test_ack_only_original_day_evidence_reaches_economic_validator(monkeypatch):
    """P1 regression: successful ACK with missing DB kis_odno must not be stranded."""
    import pytest
    from trader import reconcile_kis as rk
    from trader.run_context import RunContext
    from trader.kr import runtime_integrity_20260929 as integrity

    broker_row = {
        "ord_dt": "20261030", "ord_tmd": "094546", "pdno": "253590",
        "sll_buy_dvsn_cd": "01", "odno": "0000013020", "ord_qty": "110",
        "tot_ccld_qty": "110", "tot_ccld_amt": "1698400",
        "avg_prvs": "15440",
    }
    response = {"rt_cd": "0", "_sep29_complete": True, "output1": [broker_row], "output2": []}
    monkeypatch.setattr(integrity, "_daily_ccld_all_pages_for_date", lambda *a, **kw: response)
    monkeypatch.setattr(rk, "_resolve_reconcile_run_id", lambda *a: None)
    monkeypatch.setattr(rk, "get_account_key", lambda **kw: "practice-test-account")
    monkeypatch.setattr(rk, "active_trading_epoch_id", lambda *a, **kw: "test-epoch")
    class NoStoredBrokerId:
        def get_order_by_kis_odno_scoped(self, *a, **kw):
            return None
    monkeypatch.setattr(rk, "OrdersRepo", lambda eng: NoStoredBrokerId())
    for name in ("FillsRepo", "PositionsRepo", "LedgerEventsRepo", "ReconcileLogRepo"):
        monkeypatch.setattr(rk, name, lambda eng: object())
    original = {
        "order_id": "original-sell-uuid", "env": "practice",
        "strategy": "pb1_pullback_close", "sid": 1, "mode": 1,
        "code": "253590", "side": "SELL", "qty": 110,
        "client_order_key": "original-ack-only",
        "kis_odno": None, "broker_order_id": None,
        "trading_epoch_id": "test-epoch",
        "position_cycle_id": "position-cycle", "portfolio_epoch_id": "portfolio-epoch",
        "response_json": {"rt_cd": "0", "output": {"ODNO": "0000013020"}},
    }
    monkeypatch.setattr(recovery, "find_strict_original_ack_source", lambda **kw: dict(original))
    real_proof = rk._verified_kr_cumulative_sell_evidence
    captured = {}
    def verify_and_stop(*args, **kwargs):
        actual = real_proof(*args, **kwargs)
        captured["source"] = kwargs["source_order"]
        captured["evidence"] = actual
        raise RuntimeError("INTENTIONAL_STOP_BEFORE_ANY_DB_WRITE")
    monkeypatch.setattr(rk, "_verified_kr_cumulative_sell_evidence", verify_and_stop)

    with pytest.raises(RuntimeError, match="INTENTIONAL_STOP_BEFORE_ANY_DB_WRITE"):
        rk.reconcile_today(
            engine=None, kis=object(),
            ctx=RunContext(env="practice", strategy="pb1_pullback_close"),
            trade_date=date(2026, 10, 30), require_authoritative=True,
            strict_sell_targets={"253590": ("0000013020", 110)},
            strict_sell_order_ids={"253590": "original-sell-uuid"},
            strict_sell_epoch_id="test-epoch",
        )
    assert captured["source"]["kis_odno"] == "0000013020"
    assert captured["source"]["broker_order_id"] == "0000013020"
    assert captured["evidence"]["qty"] == 110
    assert captured["evidence"]["notional"] == 1698400
    assert original["kis_odno"] is None  # original durable record untouched


def test_partial_sell_settlement_uses_actual_position_order_watermark():
    """P2 regression: a valid non-closing SELL is not retried indefinitely."""
    import uuid
    import sqlalchemy as sa
    from trader.db.schema import schema_for_engine
    uid = lambda: str(uuid.uuid4())
    engine = sa.create_engine("sqlite:///:memory:")
    schema = schema_for_engine(engine)
    schema.metadata.create_all(engine)
    order_id, cycle, portfolio, epoch = uid(), uid(), uid(), uid()
    day = datetime(2026, 10, 27, 6, 16, tzinfo=timezone.utc)
    source = {
        "order_id": order_id, "env": "practice", "strategy": "pb1_pullback_close",
        "code": "028050", "side": "SELL", "qty": 4,
        "position_cycle_id": cycle, "portfolio_epoch_id": portfolio,
        "trading_epoch_id": epoch,
    }
    watermark = {
        "confirmed_cumulative_qty": 4, "qty_accounted": 4,
        "pnl_accounted_qty": 4, "realized_pnl_status": "CONFIRMED",
        "pnl_accounted_notional": 240000,
    }
    meta = {"sell_execution_reconcile": {order_id: watermark}}
    with engine.begin() as conn:
        conn.execute(sa.insert(schema.orders), dict(
            order_id=order_id, env="practice", strategy="pb1_pullback_close",
            sid=1, mode=1, code="028050", market="KRX", side="SELL",
            ord_type="LIMIT", qty=4, client_order_key="pr292:partial:" + order_id,
            status="FILLED", kis_odno="0000034802", position_cycle_id=cycle,
            portfolio_epoch_id=portfolio, trading_epoch_id=epoch,
            request_json={}, response_json={
                "confirmed_fill_qty": 4, "confirmed_fill_notional": 240000,
                "confirmed_fill_price": 60000,
            },
        ))
        conn.execute(sa.insert(schema.positions), dict(
            position_id=uid(), env="practice", strategy="pb1_pullback_close",
            sid=1, mode=1, code="028050", market="KRX", qty=6,
            status="OPEN", avg_buy_price=55000, total_cost=330000,
            realized_pnl=20000, position_cycle_id=cycle,
            portfolio_epoch_id=portfolio, trading_epoch_id=epoch,
            position_meta=meta,
        ))
        conn.execute(sa.insert(schema.fills), dict(
            fill_id=uid(), order_id=order_id, env="practice", side="SELL",
            code="028050", market="KRX", qty=4, price=60000,
            fee=0, tax=0, filled_at=day, raw_json={},
            fill_meta_json={"evidence_kind": "KIS_ORDER_CUMULATIVE_EXECUTION"},
            position_cycle_id=cycle, portfolio_epoch_id=portfolio,
            trading_epoch_id=epoch, trade_id="test-pr292-cumulative",
        ))
    try:
        done, why = recovery._verify_original_sell_economics(engine=engine, source=source)
        assert done and why == "ECONOMIC_SETTLED"
        with engine.begin() as conn:
            conn.execute(sa.update(schema.positions).where(
                schema.positions.c.position_cycle_id == cycle
            ).values(position_meta={"sell_execution_reconcile": {"other-order": watermark}}))
        done, why = recovery._verify_original_sell_economics(engine=engine, source=source)
        assert not done and why == "SELL_POSITION_APPLY_UNPROVEN"
    finally:
        engine.dispose()


def test_prior_reconcile_error_with_original_ack_gets_readmitted():
    """Shape of 12/1 PB1 TP1: 9 shares, broker ACK, unproven settlement."""
    submitted_at = datetime(2026, 12, 1, 0, 1, 47, tzinfo=timezone.utc)
    row = _order(code="035760", status="RECONCILE_ERROR", qty=9,
                 submitted_at=submitted_at, acked_at=submitted_at, stage="KR_US_TP1")
    selected, reason = recovery.select_pending_historical_sell(
        [row], today=date(2026, 12, 15), epoch_id="current-epoch",
    )
    assert reason == "READY" and selected is row


def test_reconcile_error_without_persisted_ack_or_conflicting_ids_stays_blocked():
    ack = datetime(2026, 12, 1, 0, 1, 50, tzinfo=timezone.utc)
    for row in (_order(status="RECONCILE_ERROR", acked_at=None),
                _order(status="RECONCILE_ERROR", acked_at=ack, broker_order_id="0000034803"),
                _order(status="RECONCILE_ERROR", acked_at=ack, kis_odno=None, broker_order_id=None)):
        selected, blocked = recovery.classify_pending_historical_sells(
            [row, _order(order_id="healthy", code="005930", kis_odno="0000034808")],
            today=date(2026, 12, 15), epoch_id="current-epoch",
        )
        assert [r["order_id"] for r in selected] == ["healthy"]
        assert blocked == [{"order_id":"order-one","reason":"RECONCILE_ERROR_ORIGINAL_ACK_UNPROVEN"}]


def test_reconcile_error_reuses_existing_duplicate_identity_fence():
    ack = datetime(2026, 12, 1, 0, 1, 50, tzinfo=timezone.utc)
    rows = [_order(status="RECONCILE_ERROR", submitted_at=ack, acked_at=ack), _order(order_id="duplicate", submitted_at=ack)]
    selected, blocked = recovery.classify_pending_historical_sells(
        rows, today=date(2026, 12, 15), epoch_id="current-epoch",
    )
    assert selected == []
    assert {x["reason"] for x in blocked} == {"DUPLICATE_ORIGINAL_SELL_IDENTITY"}


def test_cj_shape_uses_original_day_and_retries_when_native_proof_missing(monkeypatch, tmp_path):
    from trader import reconcile_kis as rk
    from trader.kr import runtime_integrity_20260929 as integrity
    from trader.run_context import RunContext

    order_time = datetime(2026, 12, 1, 0, 1, 47, tzinfo=timezone.utc)
    row = _order(code="035760", qty=9, status="RECONCILE_ERROR",
                 submitted_at=order_time, acked_at=order_time)
    seen = []
    monkeypatch.setenv("PB1_SESSION", "close")
    monkeypatch.setattr(recovery, "get_account_key", lambda **kw: "practice-fixture")
    monkeypatch.setattr(recovery, "active_trading_epoch_id", lambda *a, **kw: "current-epoch")
    monkeypatch.setattr(recovery, "_load_pending_orders", lambda **kw: [row])
    monkeypatch.setattr(recovery, "_cursor_path", lambda **kw: tmp_path / "cursor.json")
    monkeypatch.setattr(rk, "_resolve_reconcile_run_id", lambda *a: None)

    class ReadOnlyBoundary:
        def __getattr__(self, method):
            raise AssertionError("unexpected external method: " + method)

    def incomplete_pages(kis, day, *args, **kwargs):
        seen.append(day)
        return {"rt_cd": "0", "_sep29_complete": False, "output1": [], "output2": []}

    monkeypatch.setattr(integrity, "_daily_ccld_all_pages_for_date", incomplete_pages)
    out = recovery.run_all_historical_sell_recovery(
        engine=_Engine(), kis=ReadOnlyBoundary(), env="practice",
        strategy="pb1_pullback_close", tick_ts=datetime(2026, 12, 15, 15, 20, tzinfo=KST),
        ctx=RunContext(env="practice", strategy="pb1_pullback_close"),
    )
    assert seen == [date(2026, 12, 1)]
    assert out["state"] == "BATCH_WITH_PENDING" and out["pending"] == 1
    assert out["apparently_reconciled"] == 0 and row["status"] == "RECONCILE_ERROR"

def test_hmm_shaped_unknown_ack_reports_exact_missing_native_identity():
    unknown = _order(order_id="unknown-ack", code="011200", qty=53,
        status="UNRESOLVED_ACK", kis_odno=None, broker_order_id=None,
        acked_at=None, response_json={"broker_submit": True, "error": "READ_TIMEOUT"})
    selected, blocked = recovery.classify_pending_historical_sells(
        [unknown, _order()], today=date(2026, 10, 30), epoch_id="current-epoch",
        include_identity_details=True)
    assert selected == [_order()]
    assert blocked == [{
        "order_id": "unknown-ack", "reason": "ORIGINAL_SELL_IDENTITY_OR_QTY_INVALID",
        "identity_or_qty_failures": ["MISSING_NATIVE_BROKER_ORDER_NO"],
    }]
    # Quantity, holding delta and submitted marker never act as broker identity.
    selected, blocked = recovery.classify_pending_historical_sells(
        [dict(unknown, position_cycle_id=None, qty=0)],
        today=date(2026, 10, 30), epoch_id="current-epoch", include_identity_details=True)
    assert not selected
    assert blocked[0]["identity_or_qty_failures"] == [
        "MISSING_NATIVE_BROKER_ORDER_NO", "MISSING_POSITION_CYCLE_ID",
        "INVALID_REQUESTED_QUANTITY",
    ]

    # The original classifier remains exactly compatible for existing callers.
    selected, blocked = recovery.classify_pending_historical_sells(
        [unknown], today=date(2026, 10, 30), epoch_id="current-epoch")
    assert selected == []
    assert blocked == [{"order_id":"unknown-ack","reason":"ORIGINAL_SELL_IDENTITY_OR_QTY_INVALID"}]
