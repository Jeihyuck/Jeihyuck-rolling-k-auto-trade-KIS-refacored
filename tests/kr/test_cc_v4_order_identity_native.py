"""Check six repeated CCLD rows through the real offline reconciliation entry point."""
import collections
from datetime import date, datetime
from inspect import unwrap
from zoneinfo import ZoneInfo
import pytest
import sqlalchemy as sa
import trader.reconcile_kis as rk
from trader.db.schema import schema_for_engine
from trader.run_context import RunContext
from tests.kr.test_kr_20261006_execution_convergence import _db
from tests.kr.test_kr_pr249_kis_stub_end_to_end import KISDailyReplay, _accepted_sell

@pytest.mark.parametrize("with_runtime_guard, expected_queries", [(False, 24), (True, 30)])
def test_six_replayed_rows(monkeypatch, with_runtime_guard, expected_queries):
    from trader.kr import broker_truth_final_review_fixes as guards
    class LocalOrdersRepo(rk.OrdersRepo):
        # Other integration tests may already have changed the global class.
        upsert_reconciled_order = unwrap(rk.OrdersRepo.upsert_reconciled_order)
        _pr125_response_merge_guard_installed = False
    monkeypatch.setattr(rk, "OrdersRepo", LocalOrdersRepo)
    monkeypatch.setattr(guards, "OrdersRepo", LocalOrdersRepo)
    if with_runtime_guard:
        guards._install_order_response_merge_guard()
    engine = _db()
    rows = []
    schemas = schema_for_engine(engine)
    for i in range(6):
        code, odno, key = f"{251970+i:06}", f"{40226+i:010}", f"s09-test-{i}"
        _accepted_sell(engine, code=code, ordered_qty=17, pre_qty=17, avg_price=68400,
                       odno=odno, order_key=key)
        rows.append({"pdno":code,"sll_buy_dvsn_cd":"01","ord_qty":"17",
                     "tot_ccld_qty":"10","tot_ccld_amt":"685000","avg_prvs":"68500",
                     "odno":odno,"ord_dt":"20261022","ord_tmd":"151810",
                     "ord_stat_cd":"PARTIAL_FILLED","market":"J","cncl_yn":"N"})
    class KIS(KISDailyReplay):
        def inquire_daily_ccld(self, **kwargs):
            result=super().inquire_daily_ccld(**kwargs)
            return {**result,"output1":[dict(row) for row in rows]}
    monkeypatch.setattr(rk,"_execution_claim_integrity_reason",lambda *a,**k:None)
    ctx=RunContext(run_id=None,env="practice",strategy="pb1_pullback_close",
                   started_at=datetime(2026,10,22,15,18,tzinfo=ZoneInfo("Asia/Seoul")),dry_run=True)
    def replay():
        return rk.reconcile_today(engine=engine,kis=KIS(rows[0]),ctx=ctx,trade_date=date(2026,10,22))
    result=replay()
    assert result["ok"]
    def position_values():
        with engine.connect() as conn:
            values=conn.execute(sa.select(schemas.positions).order_by(schemas.positions.c.code)).mappings().all()
        return [{k:v for k,v in row.items() if k!="updated_at"} for row in values]
    positions_before=position_values()
    counts = collections.Counter()

    @sa.event.listens_for(engine, "before_cursor_execute")
    def count_order_selects(conn, cursor, statement, parameters, context, executemany):
        sql = " ".join(statement.lower().split())
        if sql.startswith("select") and "from orders" in sql:
            counts["orders"] += 1
            if "_broker_probe" in sql and "_client_probe" in sql:
                counts["combined_identity"] += 1

    assert replay()["ok"]
    assert counts["orders"] == expected_queries
    assert counts["combined_identity"] == 6  # One combined lookup per fill, with either guard mode.
    with engine.connect() as conn:
        fills=conn.execute(sa.select(schemas.fills)).mappings().all()
        pos=conn.execute(sa.select(schemas.positions)).mappings().all()
        orders=conn.execute(sa.select(schemas.orders)).mappings().all()
    assert position_values()==positions_before
    assert len(fills)==len(pos)==len(orders)==6
    assert {int(x["qty"]) for x in fills}=={10}
    assert {int(x["qty"]) for x in pos}=={7}
    assert {float(x["realized_pnl"]) for x in pos}=={1000}
    assert {x["status"] for x in orders}=={"PARTIAL_FILLED"}
