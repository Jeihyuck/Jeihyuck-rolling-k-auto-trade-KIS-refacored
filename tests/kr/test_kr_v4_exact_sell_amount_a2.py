"""Native SELL reconciliation and read-only close evidence regression (fake KIS)."""
from datetime import date, datetime, timezone
from copy import deepcopy
from zoneinfo import ZoneInfo
from uuid import uuid4

import pytest
import sqlalchemy as sa

from scripts.kr_close_settlement_audit import audit_sell_settlement
from tests.kr.test_kr_20261006_execution_convergence import _db
from tests.kr.test_kr_pr249_kis_stub_end_to_end import _accepted_sell, KISDailyReplay
from trader.account_state import get_account_key
from trader.db.repos import OrdersRepo
from trader.db.schema import schema_for_engine
from trader.reconcile_kis import reconcile_today
from trader.run_context import RunContext


DAY=date(2026,10,22)


@pytest.fixture
def isolated(monkeypatch):
    monkeypatch.setenv("CANO","12345678")
    monkeypatch.setenv("ACNT_PRDT_CD","01")
    monkeypatch.setenv("TRADING_EPOCH_ENFORCE","1")
    engine=_db(); schema=schema_for_engine(engine)
    # Empty dedicated-owner tables: real scoped owner lookup remains active.
    with engine.begin() as conn:
        conn.exec_driver_sql("CREATE TABLE kr_infinite_state(strategy_id TEXT, symbol TEXT, cycle_id TEXT, trading_epoch_id TEXT, status TEXT)")
        conn.exec_driver_sql("CREATE TABLE kr_infinite_order_intents(id INTEGER PRIMARY KEY, strategy_id TEXT, symbol TEXT, cycle_id TEXT, side TEXT, broker_order_id TEXT, trade_date DATE, trading_epoch_id TEXT, requested_qty INTEGER, filled_qty INTEGER, status TEXT)")
    pos,oid=_accepted_sell(engine,code="086280",ordered_qty=9,pre_qty=9,
                           avg_price=230000,odno="0000040226",order_key="exact-sell")
    repo=OrdersRepo(engine)
    _,claim=repo.claim_execution_action(env="practice",market="KR",strategy_owner="PB1",
        lifecycle_id=str(pos["position_cycle_id"]),action="SELL:EXIT_DAY:FULL_EXIT",trade_date=DAY,
        attempt_id="test-exact-sell",requested_qty=9,client_order_key="exact-sell",fresh_validation=True)
    assert claim.acquired
    repo.record_execution_claim_for_order("exact-sell",state="ACKED",cumulative_filled_qty=None,authoritative=False)
    raw={"pdno":"086280","sll_buy_dvsn_cd":"01","ord_qty":"9","tot_ccld_qty":"9",
         "tot_ccld_amt":"2108000","avg_prvs":"234222","odno":"0000040226",
         "ord_dt":"20261022","ord_tmd":"151810","ord_stat_cd":"FILLED","market":"J","cncl_yn":"N"}
    ctx=RunContext(run_id=None,env="practice",strategy="pb1_pullback_close",
                   started_at=datetime(2026,10,22,15,18,tzinfo=ZoneInfo("Asia/Seoul")),dry_run=True)
    class Fake(KISDailyReplay):
        CANO="12345678"
        ACNT_PRDT_CD="01"
    yield engine,schema,oid,raw,ctx,Fake
    engine.dispose()


def run(isolated, raw=None):
    engine,schema,oid,original,ctx,Fake=isolated
    return reconcile_today(engine=engine,kis=Fake(raw or original),ctx=ctx,trade_date=DAY)


def snapshot(isolated):
    engine,schema, *_=isolated
    with engine.connect() as conn:
        result={name:[dict(x) for x in conn.execute(sa.select(getattr(schema,name))).mappings()]
                for name in ("orders","fills","positions")}
        for fill in result["fills"]:
            fill["evidence_kind"]=fill["fill_meta_json"].get("evidence_kind")
        # Resolve account as load_snapshot does; attach UTC timezone explicitly
        # only for this fixture, whose SQLite schema stores known UTC dates.
        for order in result["orders"]:
            order["scope_account"]=get_account_key(env="practice")
            for k in ("created_at","submitted_at"):
                if order.get(k) and order[k].tzinfo is None:
                    order[k]=order[k].replace(tzinfo=timezone.utc)
    return result


def test_rounded_display_is_not_money_and_native_replays_preserve_state(isolated):
    assert run(isolated)["ok"]
    data=snapshot(isolated)
    assert data["positions"][0]["qty"]==0
    assert data["positions"][0]["realized_pnl"]==pytest.approx(38000)
    assert audit_sell_settlement(**data,trade_date=DAY)["native_amount_checks"][0]["notional"]=="2108000"
    assert audit_sell_settlement(**data,trade_date=DAY)["gap_count"]==0
    for _ in range(5):
        assert run(isolated)["ok"]
    assert snapshot(isolated)["positions"][0]["realized_pnl"]==pytest.approx(38000)


def test_fractional_won_native_reconcile_never_books_economic_fill(isolated):
    raw={**isolated[3],"tot_ccld_amt":"2108000.5"}
    before=snapshot(isolated)
    result=run(isolated,raw)
    data=snapshot(isolated)
    assert not result["ok"]
    assert data==before
    engine,schema,*_=isolated
    with engine.connect() as conn:
        assert conn.execute(sa.select(schema.execution_claims.c.action_state)).scalar_one() != "SATISFIED"


@pytest.mark.parametrize("fault,reason",[
    ("one_won","NATIVE_CUMULATIVE_WATERMARK_CONFLICT"),
    ("one_won_ack","NATIVE_CUMULATIVE_POSITION_AMOUNT_CONFLICT"),
    ("date","NATIVE_CUMULATIVE_IDENTITY_UNVERIFIED"),
    ("account","NATIVE_CUMULATIVE_SCOPE_UNVERIFIED"),
    ("epoch","NATIVE_CUMULATIVE_SCOPE_UNVERIFIED"),
    ("cycle","NATIVE_CUMULATIVE_SCOPE_UNVERIFIED"),
    ("mixed","NATIVE_CUMULATIVE_MIXED_OR_DUPLICATE"),
    ("duplicate","NATIVE_CUMULATIVE_MIXED_OR_DUPLICATE"),
    ("fee","NATIVE_CUMULATIVE_COST_CONFLICT"),
    ("fee_without_watermark","NATIVE_CUMULATIVE_COST_UNVERIFIED"),
])
def test_close_audit_keeps_conflicts_pending_without_writes(isolated,fault,reason):
    assert run(isolated)["ok"]
    data=snapshot(isolated); before=deepcopy(data)
    order,fill=data["orders"][0],data["fills"][0]
    if fault in {"one_won","one_won_ack"}:
        fill["raw_json"]["kis_response"]["tot_ccld_amt"]="2108001"
        if fault=="one_won_ack":
            order["response_json"]["confirmed_fill_notional"]=2108001
    elif fault=="date": fill["raw_json"]["kis_response"]["ord_dt"]="20261021"
    elif fault=="account": order["scope_account"]="practice:87654321:01"
    elif fault=="epoch": fill["trading_epoch_id"]=str(uuid4())
    elif fault=="cycle": fill["position_cycle_id"]=str(uuid4())
    elif fault in {"mixed","duplicate"}:
        row=deepcopy(fill)
        if fault=="mixed": row["fill_meta_json"]["evidence_kind"]="KIS_INDIVIDUAL_EXECUTION"
        data["fills"].append(row)
    elif fault=="fee_without_watermark":
        fill["fee"]=1
    elif fault=="fee":
        order["response_json"]["broker_truth_sell_applied"]={"qty":9,"notional":2108000,"fee":0,"tax":0}
        fill["fee"]=1
    report=audit_sell_settlement(**data,trade_date=DAY)
    assert report["gap_count"]==1 and report["gaps"][0]["reason"]==reason
    assert snapshot(isolated)==before


def test_actual_close_entry_loads_scoped_native_evidence(isolated):
    from trader.kr.close_settlement_state_258 import audit_close_priced_sell_evidence
    assert run(isolated)["ok"]
    engine, schema, *_=isolated
    # Full read-only audit projection uses public tables. Mirror the exact
    # isolated SQLite data into a separate local schema, with UTC dates
    # explicit as a PG timestamptz response would be.
    with engine.begin() as conn:
        conn.exec_driver_sql("ATTACH DATABASE ':memory:' AS public")
        for table in ("orders","fills","positions","portfolio_epochs","trading_epochs"):
            conn.exec_driver_sql(f"CREATE TABLE public.{table} AS SELECT * FROM main.{table}")
        conn.exec_driver_sql("UPDATE public.orders SET created_at=created_at||'+00:00',submitted_at=submitted_at||'+00:00'")
        conn.exec_driver_sql("UPDATE public.fills SET filled_at=datetime(filled_at,'-9 hours')||'+00:00'")
    result=audit_close_priced_sell_evidence(engine=engine,env="practice",day=DAY)
    assert result["native_amount_checked_count"]==1, result
    assert result["gap_count"]==0
    with engine.begin() as conn:
        conn.exec_driver_sql("UPDATE public.orders SET response_json=json_set(response_json,'$.confirmed_fill_notional',2108001)")
    result=audit_close_priced_sell_evidence(engine=engine,env="practice",day=DAY)
    assert result["gap_count"]==1
    assert result["gaps"][0]["reason"]=="NATIVE_CUMULATIVE_WATERMARK_CONFLICT"


def test_close_audit_exact_legacy_gross_float_projection_only(monkeypatch):
    """Synthetic quantity/amount: no tolerance or production data."""
    from hashlib import sha256
    from trader.kr.native_cumulative_amount import KIND
    account = "practice:fixture:01"
    monkeypatch.setattr("trader.account_state.get_account_key", lambda **kw: account)
    qty, amount = 11, 100002
    price = float(amount / qty)
    persisted = price * qty
    assert persisted != amount
    odno, code, day = "0000000001", "111111", "20261022"
    key = f"KR_KIS_CUM:{sha256(account.encode()).hexdigest()}:{day}:{odno}:{code}:SELL"
    identity = dict(order_id="fixture-sell", env="practice", code=code,
                    market="KOSPI", side="SELL", kis_odno=odno,
                    trading_epoch_id="fixture-epoch", portfolio_epoch_id="fixture-portfolio",
                    position_cycle_id="fixture-cycle")
    order = dict(identity, scope_account=account, strategy="pb1_pullback_close",
                 status="FILLED", qty=qty, created_at=datetime(2026,10,22,5,tzinfo=timezone.utc),
                 response_json=dict(broker_cumulative_evidence_type=KIND,
                     confirmed_fill_qty=qty, confirmed_fill_notional=amount,
                     confirmed_fill_price=price, applied_broker_fill_ids=[key]))
    fill = dict(identity, qty=qty, price=9091.09, fee=0, tax=0,
                broker_fill_id=key, trade_id=key, evidence_kind=KIND,
                fill_meta_json=dict(evidence_kind=KIND, fill_source="daily_ccld_order_cumulative"),
                raw_json={"kis_response": dict(ord_dt=day, odno=odno, pdno=code,
                    sll_buy_dvsn_cd="01", tot_ccld_qty=str(qty), tot_ccld_amt=str(amount),
                    avg_prvs="9091")})
    state = dict(confirmed_cumulative_qty=qty, qty_accounted=qty, pnl_accounted_qty=qty,
                 fill_price=price, pnl_accounted_notional=persisted,
                 realized_pnl_status="CONFIRMED", realized_pnl_value_basis="GROSS_EX_FEES_TAX",
                 realized_pnl_net_status="FEES_TAX_UNVERIFIED",
                 manual_mts_source="fixture-display", manual_mts_price_provisional=False,
                 manual_mts_source_superseded_by="KIS_ORIGINAL_ORDER_EXECUTION")
    position = dict(identity, status="CLOSED", qty=0, closed_reason="FULL_SELL",
                    position_meta={"sell_execution_reconcile": {"fixture-sell": state}})
    data = dict(orders=[order], fills=[fill], positions=[position], trade_date=DAY)
    before = deepcopy(data)
    for _ in range(2):
        got = audit_sell_settlement(**data)
        assert got["gap_count"] == 0, got
        assert got["native_amount_checks"][0]["notional"] == str(amount)
        assert got["native_amount_checks"][0]["position_amount_evidence"] == "EXACT_LEGACY_GROSS_FLOAT_PROJECTION"
        assert got["native_amount_checks"][0]["cost_status"] == "FEES_TAX_UNVERIFIED"
    assert before == data
    # A genuine 1-KRW conflict, invented sub-won number, missing replacement
    # evidence, incorrect native price, or uncertain P&L is never accepted.
    for delta in (
        {"pnl_accounted_notional": amount + 1},
        {"pnl_accounted_notional": "100002.00000000002"},
        {"manual_mts_price_provisional": True},
        {"manual_mts_source_superseded_by": None},
        {"fill_price": price + 0.01},
        {"realized_pnl_status": "REALIZED_PNL_UNRESOLVED"},
        {"confirmed_cumulative_qty": qty - 1},
    ):
        corrupt = deepcopy(data)
        corrupt["positions"][0]["position_meta"]["sell_execution_reconcile"]["fixture-sell"].update(delta)
        report = audit_sell_settlement(**corrupt)
        assert report["gap_count"] == 1
        assert report["gaps"][0]["reason"] == "NATIVE_CUMULATIVE_POSITION_AMOUNT_CONFLICT"
    corrupt = deepcopy(data)
    corrupt["orders"][0]["response_json"]["confirmed_fill_notional"] = amount + 1
    assert audit_sell_settlement(**corrupt)["gaps"][0]["reason"] == "NATIVE_CUMULATIVE_WATERMARK_CONFLICT"
    corrupt = deepcopy(data)
    corrupt["orders"][0]["response_json"]["applied_broker_fill_ids"] = ["unbound"]
    assert audit_sell_settlement(**corrupt)["gaps"][0]["reason"] == "NATIVE_CUMULATIVE_POSITION_AMOUNT_CONFLICT"
    corrupt = deepcopy(data)
    corrupt["fills"][0]["fee"] = 1
    assert audit_sell_settlement(**corrupt)["gaps"][0]["reason"] == "NATIVE_CUMULATIVE_COST_UNVERIFIED"
    assert before == data
