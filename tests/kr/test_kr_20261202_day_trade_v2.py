from datetime import datetime, date
from zoneinfo import ZoneInfo

import pytest

from trader.kr.day_trade_v2 import decide, freeze_plan, policy, frozen_plan, stage_targets
from trader.execution_state import exit_stage_for_reason


def eval_day(ret, peak=None, *, evidence=(7, (0, 0, 0)), qty=7,
             hh=10, mm=30, prior=False, stop=False):
    now = datetime(2026, 12, 2, hh, mm, tzinfo=ZoneInfo("Asia/Seoul"))
    return decide(qty=qty, orderable=qty, ret_pct=ret,
                  peak_pct=ret if peak is None else peak, now=now,
                  entry_day=date(2026, 12, 1 if prior else 2),
                  stop_hit=stop, evidence=evidence)


def test_frozen_day_policy_is_explicit_and_does_not_modify_swing():
    original = {"trade_horizon": "DAY_TRADE", "profit_plan": {"tp1_r": 1.5},
                "protection_plan": {"trail_enabled": False}}
    p = freeze_plan(original)
    assert "day_trade_v2" not in original
    assert p["day_trade_v2"] == policy()
    assert frozen_plan({"entry_exit_plan_json": p}) == p
    assert p["profit_plan"]["tp1_r"] is None
    assert p["profit_plan"]["tp2_profit_pct"] == 3.0
    assert p["profit_plan"]["tp3_profit_pct"] == 5.0
    swing = {"trade_horizon": "SWING"}
    assert freeze_plan(swing) == swing
    assert frozen_plan({"entry_exit_plan_json": original}) is None
    p["day_trade_v2"]["hard_stop_pct"] = 5
    with pytest.raises(ValueError, match="KR_DAY_V2_CONTRACT_INVALID"):
        frozen_plan({"entry_exit_plan_json": p})


def test_robotis_replay_does_not_full_sell_at_old_trailing_signal():
    assert stage_targets(7) == (2, 2, 1)
    tp1 = eval_day(2.13)
    assert tp1["reason"] == "EXIT_DAY_TP1" and tp1["qty"] == 2
    assert not eval_day(0.82, 2.13)["exit_ok"]
    assert not eval_day(0.82, 2.13, qty=5, evidence=(7, (2, 0, 0)))["exit_ok"]
    assert eval_day(0.2, 2.13, qty=5, evidence=(7, (2, 0, 0)))["qty"] == 5


@pytest.mark.parametrize("qty", range(1, 101))
def test_integer_stage_allocations_leave_runner(qty):
    targets = stage_targets(qty)
    assert sum(targets) < qty
    assert all(q >= 0 for q in targets)


def test_sequential_stages_use_original_qty_and_partial_remaining():
    assert eval_day(5.1)["reason"] == "EXIT_DAY_TP1"
    assert eval_day(3.1, evidence=(7, (1, 0, 0)), qty=6)["qty"] == 1
    two = eval_day(3.0, evidence=(7, (2, 0, 0)), qty=5)
    assert two["reason"] == "EXIT_DAY_TP2" and two["qty"] == 2
    three = eval_day(5.0, evidence=(7, (2, 2, 0)), qty=3)
    assert three["reason"] == "EXIT_DAY_TP3" and three["qty"] == 1
    assert eval_day(3.9, 5.0, evidence=(7, (2, 2, 1)), qty=2)["qty"] == 2


def test_no_native_evidence_never_authorizes_profit_sale():
    assert not eval_day(8.0, evidence=None)["exit_ok"]
    assert not eval_day(4.0, evidence=(7, (3, 0, 0)))["exit_ok"]


def test_hard_stop_and_close_do_not_wait_for_evidence():
    assert eval_day(-2.0, evidence=None)["reason"] == "EXIT_DAY_STOP_LOSS"
    assert eval_day(-0.3, evidence=None, hh=15, mm=5)["qty"] == 7
    assert eval_day(0.0, evidence=None, hh=9, mm=0, prior=True)["reason"] == "EXIT_DAY_FORCE_CLOSE"
    assert not eval_day(-0.3, evidence=None, hh=15, mm=4)["exit_ok"]


@pytest.mark.parametrize("stage", (1, 2, 3))
def test_stage_names_feed_existing_durable_claim(stage):
    assert exit_stage_for_reason(f"EXIT_DAY_TP{stage}", requested_sell_qty=2,
                                 broker_qty_before=7) == f"TP{stage}"

def test_native_stage_progression_requires_exact_active_cycle_and_fill(monkeypatch):
    from types import SimpleNamespace
    from uuid import uuid4
    import sqlalchemy as sa
    from trader.db.schema import schema_for_engine
    from trader.kr.day_trade_v2 import native_quantities
    from trader.kr import recovery_scope_20261104 as recovery

    engine = sa.create_engine("sqlite:///:memory:")
    schema = schema_for_engine(engine)
    schema.metadata.create_all(engine)
    trading_epoch, portfolio, cycle, buy_id, sell_id = (str(uuid4()) for _ in range(5))
    account = "practice:test:01"
    monkeypatch.setattr(recovery, "resolve_kr_recovery_scope",
                        lambda **kw: SimpleNamespace(account_key=account, trading_epoch_id=trading_epoch))
    plan = freeze_plan({"trade_horizon": "DAY_TRADE", "code": "108490"})
    pos = {"code": "108490", "qty": 7, "position_cycle_id": cycle,
           "portfolio_epoch_id": portfolio, "trading_epoch_id": trading_epoch}
    at = datetime(2026, 12, 2, 10, 2, tzinfo=ZoneInfo("Asia/Seoul"))
    def add_order(conn, oid, side, qty, odno, status, request, confirmed, stage=None):
        conn.execute(sa.insert(schema.orders).values(
            order_id=oid, position_cycle_id=cycle, portfolio_epoch_id=portfolio,
            trading_epoch_id=trading_epoch, env="practice",
            strategy="pb1_pullback_close", sid=1, mode=1, code="108490",
            side=side, ord_type="MARKET", qty=qty, stage=stage or ("PB1-AM" if side=="BUY" else "TP1"),
            client_order_key=oid, kis_odno=odno, broker_order_id=odno, status=status,
            request_json=request, response_json={"confirmed_fill_qty": confirmed}, created_at=at,
        ))
    def add_fill(conn, oid, side, qty, odno):
        conn.execute(sa.insert(schema.fills).values(
            fill_id=str(uuid4()), order_id=oid, position_cycle_id=cycle,
            portfolio_epoch_id=portfolio, trading_epoch_id=trading_epoch,
            env="practice", code="108490", side=side, qty=qty, price=304500,
            kis_odno=odno, trade_id=oid, broker_fill_id=oid, filled_at=at,
            fill_meta_json={"fill_source": "daily_ccld"},
        ))
    with engine.begin() as conn:
        conn.execute(sa.insert(schema.trading_epochs).values(
            trading_epoch_id=trading_epoch, env="practice", account_id=account, status="ACTIVE",
            reason="TEST_DAY_V2_NATIVE_FILL",
        ))
        conn.execute(sa.insert(schema.portfolio_epochs).values(
            portfolio_epoch_id=portfolio, trading_epoch_id=trading_epoch,
            env="practice", account_id=account, sid=1, mode=1,
            strategy="pb1_pullback_close", status="ACTIVE",
        ))
        add_order(conn, buy_id, "BUY", 7, "0000000001", "FILLED", {"entry_exit_plan": plan}, 7)
        add_fill(conn, buy_id, "BUY", 7, "0000000001")
    assert native_quantities(engine, position=pos, env="practice", plan=plan) == (7,(0,0,0))
    with engine.begin() as conn:
        add_order(conn, sell_id, "SELL", 2, "0000000002", "ACKED", {"exit_reason":"EXIT_DAY_TP1"}, 0)
    assert native_quantities(engine, position=pos, env="practice", plan=plan) is None
    with engine.begin() as conn:
        add_fill(conn, sell_id, "SELL", 2, "0000000002")
        conn.execute(sa.update(schema.orders).where(schema.orders.c.order_id==sell_id).values(
            status="FILLED", response_json={"confirmed_fill_qty":2},
        ))
    assert native_quantities(engine, position={**pos,"qty":5}, env="practice", plan=plan) == (7,(2,0,0))
    assert native_quantities(engine, position={**pos,"qty":5,"trading_epoch_id":str(uuid4())}, env="practice", plan=plan) is None
    # A FILLED marker cannot advance TP when native cumulative fills disagree
    # with the submitted quantity, even if response and position agree.
    with engine.begin() as conn:
        conn.execute(sa.update(schema.orders).where(schema.orders.c.order_id==sell_id).values(qty=3))
    assert native_quantities(engine, position={**pos,"qty":5}, env="practice", plan=plan) is None
    from trader.kr.day_trade_cancel import exact_cancel_proof
    raw_cancel = {"pdno":"108490", "sll_buy_dvsn_cd":"01", "ord_dt":"20261202",
                  "odno":"0000000002", "cncl_yn":"N", "ord_qty":"3",
                  "tot_ccld_qty":"2", "cncl_cfrm_qty":"1", "rjct_qty":"0",
                  "rmn_qty":"0", "tot_ccld_amt":"609000", "avg_prvs":"304500"}
    proof = exact_cancel_proof(raw_cancel, order={"code":"108490","kis_odno":"0000000002","qty":3}, trade_date=at.date())
    assert proof is not None
    with engine.begin() as conn:
        conn.execute(sa.update(schema.orders).where(schema.orders.c.order_id==sell_id).values(status="CANCELLED"))
    assert native_quantities(engine, position={**pos,"qty":5}, env="practice", plan=plan) is None
    with engine.begin() as conn:
        conn.execute(sa.update(schema.orders).where(schema.orders.c.order_id==sell_id).values(
            response_json={**raw_cancel, "confirmed_fill_qty":2, "day_v2_terminal_cancellation_proof":proof,
                           "day_v2_cancellation_row":raw_cancel}))
    assert native_quantities(engine, position={**pos,"qty":5}, env="practice", plan=plan) == (7,(2,0,0))
    with engine.begin() as conn:
        conn.execute(sa.update(schema.orders).where(schema.orders.c.order_id==sell_id).values(qty=1))
    assert native_quantities(engine, position={**pos,"qty":5}, env="practice", plan=plan) is None
    with engine.begin() as conn:
        conn.execute(sa.update(schema.orders).where(schema.orders.c.order_id==sell_id).values(qty=2, status="FILLED"))
        add_id = str(uuid4())
        add_order(conn, add_id, "BUY", 3, "0000000003", "FILLED", {
            "entry_exit_plan": plan, "entry_reason": "ENTRY_PYRAMID",
            "parent_position_cycle_id": cycle, "parent_portfolio_epoch_id": portfolio,
        }, 3, stage="PB1-ADD")
        add_fill(conn, add_id, "BUY", 3, "0000000003")
    # Original BUY 7 + ADD 3 - TP1 2 = 8 shares, denominator remains 7.
    assert native_quantities(engine, position={**pos,"qty":8}, env="practice", plan=plan) == (7,(2,0,0))
    with engine.begin() as conn:
        conn.execute(sa.update(schema.orders).where(schema.orders.c.order_id==add_id).values(
            request_json={"entry_exit_plan": plan, "entry_reason": "ENTRY_PYRAMID",
                          "parent_position_cycle_id": str(uuid4()), "parent_portfolio_epoch_id": portfolio}))
    assert native_quantities(engine, position={**pos,"qty":8}, env="practice", plan=plan) is None


def test_out_of_order_stage_evidence_cannot_enable_profit_sale():
    assert not eval_day(5.1, evidence=(7,(0,2,0)), qty=5)["exit_ok"]


def test_day_buy_cutoff_is_kst_and_fail_closed_for_naive_time():
    from datetime import timezone
    from trader.kr.day_trade_v2 import buy_cutoff_reached
    assert not buy_cutoff_reached(datetime(2026, 12, 2, 5, 59, 59, tzinfo=timezone.utc))
    assert buy_cutoff_reached(datetime(2026, 12, 2, 6, 0, tzinfo=timezone.utc))
    assert buy_cutoff_reached(datetime(2026, 12, 2, 14, 0))


def test_add_on_checks_day_cutoff_at_both_order_boundaries():
    import inspect
    from trader.pb1_engine import PB1Engine
    source = inspect.getsource(PB1Engine._place_add_on)
    assert source.count("if _day_v2_add and buy_cutoff_reached(") == 2
    assert source.index("if _day_v2_add and buy_cutoff_reached(") < source.index("create_intent_idempotent(")
    assert source.rindex("if _day_v2_add and buy_cutoff_reached(") < source.index("self.kis.buy_stock_limit(")
    assert "release_execution_claim_before_submit_for_order(client_key)" in source


def test_day_v2_ack_cache_defers_to_durable_gate_without_clearing():
    import inspect
    from trader.pb1_engine import PB1Engine
    source = inspect.getsource(PB1Engine._plan_exit_event)
    early = source.split("_day_v2_defer_ack_cache = False", 1)[1].split("_pos_meta = ", 1)[0]
    assert 'session_block_reason == "SELL_ACCEPTED"' in early
    assert "frozen_plan(pos) is not None" in early
    assert "if session_blocked and not _day_v2_defer_ack_cache:" in early
    assert ".pop(" not in early and ".clear(" not in early
    assert source.index("self._durable_sell_block(") < source.index("if code_key in self._session_sell_blocked_codes:")


@pytest.mark.parametrize("status", ["ACKED", "SUBMITTED", "UNRESOLVED_ACK", "PARTIAL_FILLED"])
def test_day_v2_prior_session_pending_sell_blocks_close(monkeypatch, status):
    from types import SimpleNamespace
    from trader.pb1_engine import PB1Engine
    monkeypatch.setenv("PB1_SESSION_KIND", "afternoon")
    row={"strategy":"pb1_pullback_close","position_cycle_id":"cycle",
         "stage":"TP1","status":status,"order_id":"old-order",
         "request_json":{"trade_session":"morning","pre_order_holding_qty":7,
                         "submitted_qty":2,"exit_reason":"EXIT_DAY_TP1"}}
    engine=SimpleNamespace(env="practice",STRATEGY_NAME="pb1_pullback_close",
                           window_internal="day",_authoritative_balance=None,
                           orders_repo=SimpleNamespace(list_today_orders=lambda *a,**k:[row]))
    blocked, prior=PB1Engine._durable_sell_block(engine,code="108490",
        position_cycle_id="cycle",exit_stage="FULL_EXIT",day_v2_contract_active=True)
    assert blocked and prior["order_id"]=="old-order"
    # Preserve the preexisting legacy session filter for non-DAY positions.
    assert PB1Engine._durable_sell_block(engine,code="108490",
        position_cycle_id="cycle",exit_stage="FULL_EXIT")== (False,None)
    assert PB1Engine._durable_sell_block(engine,code="108490",
        position_cycle_id="other",exit_stage="FULL_EXIT",
        day_v2_contract_active=True)==(False,None)


def test_day_v2_cross_session_cancel_requires_exact_proof(monkeypatch):
    from types import SimpleNamespace
    from trader.pb1_engine import PB1Engine
    monkeypatch.setenv("PB1_SESSION_KIND", "close")
    row={"strategy":"pb1_pullback_close","position_cycle_id":"cycle",
         "stage":"TP1","status":"CANCELLED","order_id":"old-order",
         "request_json":{"trade_session":"morning","exit_reason":"EXIT_DAY_TP1"},
         "response_json":{}}
    engine=SimpleNamespace(env="practice",STRATEGY_NAME="pb1_pullback_close",
                           window_internal="close",_authoritative_balance=None,
                           orders_repo=SimpleNamespace(list_today_orders=lambda *a,**k:[row]))
    blocked, prior=PB1Engine._durable_sell_block(engine,code="108490",
        position_cycle_id="cycle",exit_stage="FULL_EXIT",day_v2_contract_active=True)
    assert blocked and prior["order_id"]=="old-order"


def test_day_close_audit_requires_db_and_broker_zero():
    from trader.kr.day_close_audit import evaluate_obligations
    from trader.kr.day_trade_v2 import freeze_plan
    from zoneinfo import ZoneInfo
    at=datetime(2026,12,2,15,30,tzinfo=ZoneInfo("Asia/Seoul"))
    p={"code":"108490","position_cycle_id":"cycle","status":"OPEN","qty":7,
       "entry_exit_plan_json":freeze_plan({"trade_horizon":"DAY_TRADE"})}
    assert evaluate_obligations([p],[],{},now=at)["day_close_pending"]==1
    closed={**p,"status":"CLOSED","qty":0,"closed_ts":at}
    assert evaluate_obligations([closed],[],{"108490":1},now=at)["day_close_pending"]==1
    assert evaluate_obligations([closed],[],None,now=at)["day_close_pending"]==1
    assert evaluate_obligations([closed],[],{},now=at)["day_close_state"]=="DAY_ZERO_OBSERVED"
    assert evaluate_obligations([{**p,"code":"122630"}],[],{},now=at)["day_close_state"]=="NOT_APPLICABLE"
    assert evaluate_obligations([{**p,"entry_exit_plan_json":{}}],[],{},now=at)["day_close_state"]=="NOT_APPLICABLE"


def test_day_close_audit_rejects_stub_partial_and_duplicate_balance():
    from trader.kr.day_close_audit import holdings_from_full_raw
    raw={"output1":[],"output2":{"dnca_tot_amt":"100"},"ctx_area_fk100":"","ctx_area_nk100":""}
    assert holdings_from_full_raw(raw)=={}
    for bad in ({"_stub":True},{"ctx_area_nk100":"next"},{"rt_cd":"1"},{"output2":{}},
                {"output1":[{"pdno":"108490","hldg_qty":"1.5"}]},
                {"output1":[{"pdno":"108490","hldg_qty":"1"}]*2}):
        with pytest.raises(ValueError):
            holdings_from_full_raw({**raw,**bad})


def test_day_zero_before_close_cannot_complete_obligation():
    from trader.kr.day_close_audit import evaluate_obligations
    from trader.kr.day_trade_v2 import freeze_plan
    from zoneinfo import ZoneInfo
    at=datetime(2026,12,2,15,20,tzinfo=ZoneInfo("Asia/Seoul"))
    closed={"code":"108490","position_cycle_id":"cycle","status":"CLOSED","qty":0,
            "closed_ts":at,"entry_exit_plan_json":freeze_plan({"trade_horizon":"DAY_TRADE"})}
    early=evaluate_obligations([closed],[],{},now=at)
    assert early["day_close_pending"]==1
    assert "MARKET_CLOSE_NOT_YET_OBSERVED" in early["day_close_reasons"]
    assert evaluate_obligations([closed],[],{},now=at.replace(minute=30))["day_close_state"]=="DAY_ZERO_OBSERVED"


def test_post_close_maintenance_preserves_day_and_historical_debt():
    from scripts.kr_cross_day_sell_reconcile_close import merge_day_close_debt
    complete={"state":"BATCH_COMPLETE"}
    zero={"day_close_state":"DAY_ZERO_OBSERVED","day_close_pending":0}
    pending={"day_close_state":"DAY_EXIT_PENDING","day_close_pending":1}
    assert merge_day_close_debt(complete,zero)["state"]=="BATCH_COMPLETE"
    assert merge_day_close_debt(complete,pending)["state"]=="BATCH_WITH_PENDING"
    assert merge_day_close_debt(complete,{})["state"]=="BATCH_WITH_PENDING"
    assert merge_day_close_debt({"state":"BATCH_WITH_PENDING"},zero)["state"]=="BATCH_WITH_PENDING"
    assert merge_day_close_debt(complete,{"day_close_state":"DAY_ZERO_OBSERVED"})["state"]=="BATCH_WITH_PENDING"
