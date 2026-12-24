"""Practice SELL probes must never delay an independent serial SELL POST."""
from __future__ import annotations
import ast
from pathlib import Path
from types import SimpleNamespace
from datetime import datetime
from zoneinfo import ZoneInfo
import pytest
import sqlalchemy as sa

from trader.kr.exit_ack_probe_batch import exit_ack_probe_batch, dispatch_sell_ack_probe
from tests.kr.test_kr_20261006_execution_convergence import _db
from tests.kr.test_kr_pr249_kis_stub_end_to_end import _accepted_sell
from trader.db.repos import OrdersRepo
from trader.db.schema import schema_for_engine

def engine(events,**extra):
    result=SimpleNamespace(env="practice",STRATEGY_NAME="pb1_pullback_close",
        dry_run=False,intended_live=True,force_block_live=False,window_internal="morning",
        _kr_fast_ack_settlement_enabled=True,_kr_exit_ack_probe_batch=None)
    result._try_kr_fast_ack_settlement=lambda **kw:events.append(("probe",kw["code"]))
    for k,v in extra.items():setattr(result,k,v)
    return result

def route(e,events,code,**kwargs):
    events.append(("post",code))
    events.append(("durable_ack",code))
    dispatch_sell_ack_probe(e,code=code,kis_odno="0000012345",client_key="intent-"+code,
        expected_order_id="order-"+code,persisted_order_id=kwargs.pop("persisted_order_id","order-"+code),
        cooldown_until=kwargs.pop("cooldown_until",None),reconcile_required=kwargs.pop("reconcile_required",False))

def test_in_batch_two_independent_posts_precede_probe(monkeypatch):
    events=[];e=engine(events)
    rows=[{"code":"000001"},{"code":"000002"}]
    with exit_ack_probe_batch(e,rows,remaining=lambda:100):
        route(e,events,"000001");route(e,events,"000002")
    assert events==[("post","000001"),("durable_ack","000001"),("post","000002"),("durable_ack","000002"),("probe","000001"),("probe","000002")]
    assert e._kr_exit_ack_probe_batch is None

@pytest.mark.parametrize("extra",[{"env":"real"},{"dry_run":True},{"window_internal":"close"},{"force_block_live":True},{"intended_live":False}])
def test_unapproved_context_uses_existing_synchronous_probe(extra):
    events=[];e=engine(events,**extra)
    with exit_ack_probe_batch(e,[{"code":"000001"},{"code":"000002"}],remaining=lambda:100):
        route(e,events,"000001");route(e,events,"000002")
    assert events[2]==("probe","000001") and events[-1]==("probe","000002")

@pytest.mark.parametrize("kwargs",[{"persisted_order_id":None},{"persisted_order_id":"different"},{"cooldown_until":"2026-12-25"},{"reconcile_required":True}])
def test_uncertain_ack_or_risk_cooldown_keeps_original_order(kwargs):
    events=[];e=engine(events)
    with exit_ack_probe_batch(e,[{"code":"000001"},{"code":"000002"}],remaining=lambda:100):
        route(e,events,"000001",**kwargs);route(e,events,"000002")
    assert events[2]==("probe","000001") and events[-1]==("probe","000002")

def test_same_symbol_and_rollback_avoid_batch(monkeypatch):
    for rows,flag in [([{"code":"000001"},{"code":"000001"}],"1"),([{"code":"000001"},{"code":"000002"}],"0")]:
        monkeypatch.setenv("KR_DEFER_SELL_ACK_PROBES",flag)
        events=[];e=engine(events)
        with exit_ack_probe_batch(e,rows,remaining=lambda:100):
            route(e,events,"000001")
            assert events[-1]==("probe","000001")

def test_budget_and_failed_exit_keep_durable_ack_for_canonical_recovery():
    events=[];e=engine(events)
    with exit_ack_probe_batch(e,[{"code":"000001"},{"code":"000002"}],remaining=lambda:0):
        route(e,events,"000001")
    assert events==[("post","000001"),("durable_ack","000001")]
    assert e._kr_exit_ack_probe_batch is None
    with pytest.raises(RuntimeError,match="interrupted"):
        with exit_ack_probe_batch(e,[{"code":"000001"},{"code":"000002"}],remaining=lambda:100):
            route(e,events,"000001")
            raise RuntimeError("interrupted")
    assert e._kr_exit_ack_probe_batch is None and all(x[0]!="probe" for x in events)

def test_exact_native_ack_return_is_committed_row_identity(monkeypatch):
    import trader.db.repos as repos
    when=datetime(2026,10,22,15,18,tzinfo=ZoneInfo("Asia/Seoul"))
    monkeypatch.setattr(repos,"now_kst",lambda:when)
    db=_db();schema=schema_for_engine(db)
    _,order_id=_accepted_sell(db,code="251970",ordered_qty=17,pre_qty=17,avg_price=68400,
                             odno="0000040226",order_key="ack-proof")
    result=OrdersRepo(db).mark_acked("practice","0000040226",{"rt_cd":"0"})
    assert result==order_id
    with db.connect() as conn:
        row=conn.execute(sa.select(schema.orders).where(schema.orders.c.order_id==order_id)).mappings().one()
    assert row["status"]=="ACKED"
    assert OrdersRepo(db).mark_acked("practice","9999999999",{"rt_cd":"0"}) is None

def test_native_engine_call_and_batch_boundary_present():
    # Parse the real product source without importing unrelated pykrx/data
    # dependencies; behavior of its invoked helper is executed above.
    path=Path(__file__).resolve().parents[2]/"trader/pb1_engine.py"
    source=path.read_text()
    tree=ast.parse(source)
    method=next(n for n in ast.walk(tree) if isinstance(n,ast.FunctionDef) and n.name=="_run_exit_always")
    body=ast.get_source_segment(source,method)
    assert "with exit_ack_probe_batch(self, pos_list" in body
    assert body.index("with exit_ack_probe_batch")<body.index("self._plan_exit_event")<body.index("holdings_count =")
    sell=next(n for n in ast.walk(tree) if isinstance(n,ast.FunctionDef) and n.name=="_plan_exit_event")
    body=ast.get_source_segment(source,sell)
    assert body.index("_persisted_ack_order_id = self.orders_repo.mark_acked")<body.index("dispatch_sell_ack_probe(")
    assert "expected_order_id=order_id" in body
    assert "persisted_order_id=_persisted_ack_order_id" in body

def test_actual_engine_exit_loop_orders_before_optional_probe(monkeypatch):
    """Execute the real exit-pass loop AST, using only fake holdings/ACKs."""
    import pandas as pd
    import logging
    import time
    source=Path(__file__).resolve().parents[2].joinpath("trader/pb1_engine.py").read_text()
    tree=ast.parse(source)
    method=next(n for n in ast.walk(tree) if isinstance(n,ast.FunctionDef) and n.name=="_run_exit_always")
    with_node=next(n for n in method.body if isinstance(n,ast.With) and
                   isinstance(n.items[0].context_expr,ast.Call) and
                   getattr(n.items[0].context_expr.func,"id",None)=="exit_ack_probe_batch")
    compiled=compile(ast.fix_missing_locations(ast.Module(body=[with_node],type_ignores=[])),
                     "native_exit_pass_loop", "exec")
    rows=[{"code":"000001","holding_days":0,"qty":1,"market":"J","avg_buy_price":100},
          {"code":"000002","holding_days":0,"qty":1,"market":"J","avg_buy_price":100}]
    def run(flag):
        monkeypatch.setenv("KR_DEFER_SELL_ACK_PROBES", flag)
        events=[];e=engine(events)
        e._display_code=lambda code:code
        e._today="2026-10-22"
        def place(pos,*_):
            route(e,events,pos["code"])
            return {"submitted":1,"exit_ok":True}
        e._plan_exit_event=place
        namespace={"self":e,"pos_list":rows,"marks_fallback":{},"exit_evaluations":[],
                   "exit_ohlcv_iter":iter((row,(pd.DataFrame(),{})) for row in rows),
                   "timed_ordered_exit_history":lambda it:((0,x) for x in it),
                   "classify_exit_evaluation_latency":lambda x:"OK",
                   "exit_ack_probe_batch":exit_ack_probe_batch,"kr_tick_remaining_sec":lambda:100,
                   "time":time,"logger":logging.getLogger("actual-exit-pass-test")}
        exec(compiled,namespace)
        assert len(namespace["exit_evaluations"])==2
        return events
    old=run("0");new=run("1")
    assert old==[("post","000001"),("durable_ack","000001"),("probe","000001"),
                 ("post","000002"),("durable_ack","000002"),("probe","000002")]
    assert new==[("post","000001"),("durable_ack","000001"),("post","000002"),
                 ("durable_ack","000002"),("probe","000001"),("probe","000002")]
