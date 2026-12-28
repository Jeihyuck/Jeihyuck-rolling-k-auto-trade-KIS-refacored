"""Native practice TQQQ no-order I/O regression; no actual KIS or order."""
from __future__ import annotations

import json
import os
from datetime import date
from urllib.parse import urlparse

import pytest
import sqlalchemy as sa
from sqlalchemy.pool import StaticPool

from trader.us.infinite.integration import run_sleeve
from trader.us.infinite.models import InfiniteState, Status
from trader.us.infinite.repository import InfiniteRepository

DAY = date(2026,12,28)
START = date(2026,12,1)
EPOCH = "fixture"
CYCLE = "owned"
BUY_KEY = "TQQQ_INF_V3:owned:2026-12-01:BUY"


class NativeRepo(InfiniteRepository):
    # Only account epoch / schema probe are fixture-specific; all state CAS,
    # open order, original fills, pending amount, reconciliation use real SQL.
    def _epoch_id(self,*args,**kwargs):
        return EPOCH
    def ensure_schema(self):
        with self.engine.connect() as conn:
            assert conn.exec_driver_sql("SELECT to_regclass('pg_temp.us_tqqq_infinite_state')").scalar()
    def load_verified_cycle_entry_evidence(self,**kwargs):
        return None


@pytest.fixture
def repo(monkeypatch):
    url = os.getenv("PBCORE_TEST_POSTGRES_URL")
    if not url:
        pytest.skip("Dedicated PostgreSQL test URL required")
    parsed=urlparse(url)
    if parsed.hostname not in {"localhost","127.0.0.1"} or parsed.path!="/us_tqqq_idle_ci":
        pytest.skip("Only dedicated loopback us_tqqq_idle_ci is permitted")
    for key,value in {
        "KIS_ENV":"practice", "US_TQQQ_INFINITE_ENABLED":"1",
        "US_TQQQ_INFINITE_REAL_ORDER":"1", "US_TQQQ_INFINITE_ALLOW_BUY":"1",
        "US_TQQQ_INFINITE_ALLOW_SELL":"1","US_TQQQ_IDLE_NOOP_IO_ENABLED":"0",
        "US_TQQQ_SELL_SKIP_BUY_ACCOUNTING":"1",
    }.items():
        monkeypatch.setenv(key,value)
    # Guard against any unexpected BUY policy transition in this fixture.\n    def no_broker(*args, **kwargs):\n        raise AssertionError("External KIS query not permitted")\n    monkeypatch.setattr("trader.us.infinite.integration.fetch_fresh_tqqq_preorder_position", no_broker)\n    engine=sa.create_engine(url,poolclass=StaticPool)
    try:
        with engine.begin() as conn:
            conn.exec_driver_sql("""
                CREATE TEMP TABLE us_tqqq_infinite_state (
                  trading_epoch_id text,strategy_id text,symbol text,cycle_id text,
                  cycle_start_date date,cycle_complete_date date,anchor_price numeric,
                  core_filled_notional numeric,reserve_filled_notional numeric,last_buy_date date,
                  last_exit_date date,market_crash_streak integer,material_market_crash boolean,
                  reserve_unlocked boolean,cycle_age_trading_days integer,status text,metadata jsonb,
                  version integer,updated_at timestamptz,
                  PRIMARY KEY(trading_epoch_id,strategy_id,symbol));
                CREATE TEMP TABLE us_fills (
                  trade_date date,side text,qty integer,price_usd numeric,meta jsonb,
                  client_order_key text,order_no text,trading_epoch_id text,symbol text,
                  filled_at timestamptz DEFAULT now(),created_at timestamptz DEFAULT now());
                CREATE TEMP TABLE us_order_intents (
                  strategy text,meta jsonb,client_order_key text,trading_epoch_id text);
                CREATE TEMP TABLE us_orders (
                  trade_date date,symbol text,side text,status text,trading_epoch_id text,
                  client_order_key text,meta jsonb,qty_requested integer,qty_filled integer,
                  committed_notional_usd numeric);
            """)
            conn.execute(sa.text("""
                INSERT INTO us_fills
                    (trade_date,side,qty,price_usd,meta,client_order_key,order_no,trading_epoch_id,symbol)
                    VALUES (:day,'BUY',29,50.691,CAST(:meta AS jsonb),:key,'fixture-order',:epoch,'TQQQ')
            """),dict(day=START,meta=json.dumps({
                "strategy":"TQQQ_INFINITE_V3", "book":"TQQQ_INFINITE", "cycle_id":CYCLE,
                "fill_evidence_type":"KIS_ORDER_CUMULATIVE_ACTUAL",
            }),key=BUY_KEY,epoch=EPOCH))
        r=NativeRepo(engine)
        r.save_state(InfiniteState(cycle_id=CYCLE,cycle_start_date=START,
            anchor_price=50.691,core_filled_notional=29*50.691,status=Status.ACTIVE,
            metadata={"strategy_owner":"TQQQ_INFINITE","sleeve_id":"TQQQ_INFINITE","units_used":6}))
        yield r
    finally:
        engine.dispose()


def rows(qty=29,avg=50.691):
    return [{"symbol":"TQQQ","qty":qty,"orderable_qty":qty,"avg_price":avg,
        "authoritative_positions":True,"balance_source":"kis_balance_authoritative"}]


def market(state="RISK_OFF"):
    return {"market_state":state,"tqqq_context_quality":"ok",
        "qqq_completed_close":100,"qqq_ma50":99,"qqq_ma200":98,
        "qqq_ma200_slope":.1,"qqq_20d_return":.02,"qqq_drawdown_252":-.05,
        "qqq_realized_vol_20d":.2,"qqq_trend_efficiency_20d":.5,
        "enforce_authoritative_preorder_balance":True}


def invoke(repo, *, price=51., positions=None, state="RISK_OFF", sent=None):
    if sent is None: sent=[]
    return run_sleeve(positions=rows() if positions is None else positions,
        price=price,trading_date=DAY,overlay=market(state),
        repository=repo,route=lambda intent:(sent.append(intent) or {"status":"BLOCK"}))


def measured(repo,n):
    statements=[]
    def capture(c,cur,stmt,params,ctx,many): statements.append(stmt.strip().upper())
    sa.event.listen(repo.engine,"before_cursor_execute",capture)
    try:
        outputs=[invoke(repo) for _ in range(n)]
    finally:
        sa.event.remove(repo.engine,"before_cursor_execute",capture)
    return outputs,statements


def test_298_exact_idle_ticks_save_and_pending_sum_eliminated(repo,monkeypatch):
    # First tick establishes real reconciled policy state before comparing.
    warm=invoke(repo); assert warm["decision"].reason=="defense_risk_off_wait"
    initial=repo.load_state()
    old,old_sql=measured(repo,298)
    old_state=repo.load_state()
    assert old_state.version-initial.version==298
    monkeypatch.setenv("US_TQQQ_IDLE_NOOP_IO_ENABLED","1")
    new,new_sql=measured(repo,298)
    assert [x["decision"] for x in old]==[x["decision"] for x in new]
    assert all(x["decision"].reason=="defense_risk_off_wait"
               and x["status"]=="BLOCK" and not x["orders"] for x in new)
    assert repo.load_state()==old_state
    count=lambda stmts,needle:sum(needle in s for s in stmts)
    assert count(old_sql,"INSERT INTO US_TQQQ_INFINITE_STATE")==298
    assert count(new_sql,"INSERT INTO US_TQQQ_INFINITE_STATE")==0
    assert count(old_sql,"SUM(")==298 and count(new_sql,"SUM(")==0
    assert count(old_sql,"SELECT DISTINCT SIDE FROM US_ORDERS")==count(new_sql,"SELECT DISTINCT SIDE FROM US_ORDERS")==298
    assert count(old_sql,"FROM US_FILLS F")==count(new_sql,"FROM US_FILLS F")==596
    assert len(old_sql)-len(new_sql)==596


def test_price_trigger_still_sends_protected_tp_and_version_cas(repo,monkeypatch):
    assert invoke(repo)["decision"].reason=="defense_risk_off_wait"
    before=repo.load_state().version
    monkeypatch.setenv("US_TQQQ_IDLE_NOOP_IO_ENABLED","1")
    sent=[]
    out=invoke(repo,price=53.245,sent=sent)
    assert out["decision"].reason=="TAKE_PROFIT_TP1_DEFENSE"
    assert len(sent)==1 and sent[0]["qty"]==20 and sent[0]["side"]=="SELL"
    assert sent[0]["meta"]["strategy_owner"]=="TQQQ_INFINITE"
    assert repo.load_state().version>before
    assert sent[0]["meta"]["tqqq_buy_accounting_status"]=="NOT_APPLICABLE_SELL"


def test_noop_never_overwrites_concurrent_version_before_sell(repo,monkeypatch):
    assert invoke(repo)["decision"].reason=="defense_risk_off_wait"
    monkeypatch.setenv("US_TQQQ_IDLE_NOOP_IO_ENABLED","1")
    original=repo.load_open_order_sides
    def concurrent(*args,**kwargs):
        result=original(*args,**kwargs)
        with repo.engine.begin() as conn:
            conn.exec_driver_sql("UPDATE us_tqqq_infinite_state SET version=version+1")
        return result
    monkeypatch.setattr(repo,"load_open_order_sides",concurrent)
    before=repo.load_state().version
    sent=[]
    out=invoke(repo,price=53.245,sent=sent)
    assert not sent and out["reason"]=="isolated_exception"
    assert "STALE_VERSION_OR_CYCLE" in out["error"]
    assert repo.load_state().version==before+1


def test_native_fill_change_remains_persisted(repo,monkeypatch):
    assert invoke(repo)["decision"].reason=="defense_risk_off_wait"
    monkeypatch.setenv("US_TQQQ_IDLE_NOOP_IO_ENABLED","1")
    before=repo.load_state().version
    with repo.engine.begin() as conn:
        conn.execute(sa.text("""
            INSERT INTO us_fills (trade_date,side,qty,price_usd,meta,client_order_key,
                order_no,trading_epoch_id,symbol)
              VALUES (:day,'BUY',1,49,CAST(:meta AS jsonb),:key,'fixture-next',:epoch,'TQQQ')
        """),dict(day=DAY,meta=json.dumps({
             "strategy":"TQQQ_INFINITE_V3","book":"TQQQ_INFINITE","cycle_id":CYCLE,
             "fill_evidence_type":"KIS_ORDER_CUMULATIVE_ACTUAL",
         }),key=f"TQQQ_INF_V3:{CYCLE}:2026-12-28:BUY",epoch=EPOCH))
    out=invoke(repo,price=50.,positions=rows(30,(29*50.691+49)/30))
    assert not out["orders"] and out["decision"].reason=="daily_buy_limit"
    after=repo.load_state()
    assert after.version>before and after.metadata["broker_qty"]==30
    assert after.last_buy_date==DAY and after.metadata["last_buy_fill_price"]==49


def test_held_buy_retains_fresh_pending_budget_and_version_cas(repo,monkeypatch):
    from trader.us.infinite.models import PositionSnapshot
    assert invoke(repo)["decision"].reason=="defense_risk_off_wait"
    monkeypatch.setenv("US_TQQQ_IDLE_NOOP_IO_ENABLED","1")
    with repo.engine.begin() as conn:
        conn.execute(sa.text("""
            INSERT INTO us_orders (trade_date,symbol,side,status,trading_epoch_id,
                client_order_key,meta,qty_requested,qty_filled,committed_notional_usd)
            VALUES (:day,'TQQQ','BUY','OPEN',:epoch,'TQQQ_INF_V3:elsewhere:pending','{}',1,0,25)
        """),dict(day=DAY,epoch=EPOCH))
    # Explicit isolated authoritative fresh broker fixture, no KIS request.
    monkeypatch.setattr("trader.us.infinite.integration.fetch_fresh_tqqq_preorder_position",
        lambda:{"authoritative":True,
                "position":PositionSnapshot(qty=29,orderable_qty=29,average_price=50.691,price=50.)})
    before=repo.load_state().version
    sent=[]
    out=invoke(repo,price=50.,sent=sent)
    assert out["decision"].reason=="FAST_DIP_ADD_BUY"
    assert len(sent)==1 and sent[0]["side"]=="BUY" and sent[0]["qty"]==5
    assert sent[0]["meta"]["tqqq_daily_committed_before_usd"]==25
    assert repo.load_state().version>before
