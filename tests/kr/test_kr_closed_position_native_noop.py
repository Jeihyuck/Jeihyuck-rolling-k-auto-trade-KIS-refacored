"""Keep exact closed lifecycle validation but skip redundant position writes."""
from copy import deepcopy
from datetime import date,datetime,timezone,timedelta
from zoneinfo import ZoneInfo
import sqlalchemy as sa
import pytest
from trader.db.repos import PositionsRepo
from trader.db.schema import schema_for_engine
from tests.kr.test_kr_reconcile_json_flat_replay import initialize
from tests.kr.test_kr_terminal_reconcile_native_noop import count_writes
from tests.kr.test_kr_pr249_kis_stub_end_to_end import _accepted_sell,KISDailyReplay
from tests.kr.test_kr_20261006_execution_convergence import _db,_open_position

def test_native_closed_position_duplicate_no_writes(monkeypatch):
    engine,schema,order_id,kis,run,read=initialize(monkeypatch)
    old,fills_before,pos_before=read()
    writes=count_writes(engine)
    for _ in range(5):
        assert run()["ok"]
    assert writes.get("positions",0)==0
    assert writes.get("orders",0)==0
    after,fills,pos=read()
    assert after==old and fills==fills_before and pos==pos_before
    # The completed order has later broker evidence; order update is kept,
    # position values remain unchanged and must not be written.
    kis.row["fixture_broker_note"]="new note"
    assert run()["ok"]
    assert writes.get("orders",0)>0 and writes.get("positions",0)==0

def test_ten_completed_positions_five_repeats_no_updates(monkeypatch):
    from trader.run_context import RunContext
    import trader.reconcile_kis as reconcile
    engine=_db();schema=schema_for_engine(engine);rows=[]
    for i in range(10):
        code=f"{251970+i:06}";odno=f"{40226+i:010}"
        _accepted_sell(engine,code=code,ordered_qty=17,pre_qty=17,
                       avg_price=68400,odno=odno,order_key=f"kr-closed-{i}")
        rows.append({"pdno":code,"sll_buy_dvsn_cd":"01","ord_qty":"17","tot_ccld_qty":"17",
                     "tot_ccld_amt":"1164500","avg_prvs":"68500","odno":odno,"ord_dt":"20261022",
                     "ord_tmd":"151810","ord_stat_cd":"FILLED","market":"J","cncl_yn":"N"})
    class KIS(KISDailyReplay):
        def inquire_daily_ccld(self,**kwargs):
            return {"rt_cd":"0","output1":deepcopy(rows),"output2":[]}
    monkeypatch.setattr(reconcile,"_execution_claim_integrity_reason",lambda *a,**k:None)
    ctx=RunContext(run_id=None,env="practice",strategy="pb1_pullback_close",
                   started_at=datetime(2026,10,22,15,18,tzinfo=ZoneInfo("Asia/Seoul")),dry_run=True)
    def run():return reconcile.reconcile_today(engine=engine,kis=KIS(rows[0]),ctx=ctx,trade_date=date(2026,10,22))
    def read():
        with engine.connect() as conn:
            return [list(conn.execute(sa.select(t)).mappings()) for t in (schema.orders,schema.fills,schema.positions)]
    assert run()["ok"]
    old=read();writes=count_writes(engine)
    for _ in range(5):
        assert run()["ok"]
    assert writes.get("orders",0)==writes.get("positions",0)==0
    assert read()==old

def test_closed_late_price_and_changed_metadata_still_write(monkeypatch):
    engine=_db();schema=schema_for_engine(engine);repo=PositionsRepo(engine)
    position=_open_position(engine,code="123452",qty=5,avg=100.0)
    key="sell-full-late-price"
    when=datetime(2026,10,6,1,tzinfo=timezone.utc)
    args=dict(env="practice",strategy="pb1_pullback_close",sid=1,mode=1,
        code="123452",market="J",confirmed_cumulative_qty=5,filled_at=when,
        position_cycle_id=str(position["position_cycle_id"]),portfolio_epoch_id=str(position["portfolio_epoch_id"]),
        order_id=key,pre_order_holding_qty=5)
    first=repo.reconcile_sell_execution(**args,fill_price=None,broker_holding_qty=0)
    assert first["qty_applied"]==5 and first["pnl_qty_applied"]==0
    writes=count_writes(engine)
    second=repo.reconcile_sell_execution(**args,fill_price=120.0,native_original_order_price_proof=True)
    assert second["qty_applied"]==0 and second["pnl_qty_applied"]==5
    assert writes.get("positions",0)==1
    def read():
        with engine.connect() as c:return dict(c.execute(sa.select(schema.positions)).mappings().one())
    settled=read()
    assert settled["realized_pnl"]==100
    assert repo.reconcile_sell_execution(**args,fill_price=120.0,native_original_order_price_proof=True)["pnl_qty_applied"]==0
    assert writes.get("positions",0)==1 and read()==settled
    with pytest.raises(RuntimeError,match="KR_SELL_RECONCILE_CONFIRMED_PRICE_CONFLICT"):
        repo.reconcile_sell_execution(**args,fill_price=121.0,native_original_order_price_proof=True)
    # A genuinely missing metadata field must be repaired rather than
    # comparing an already-mutated alias of the old state.
    meta=deepcopy(settled["position_meta"])
    del meta["sell_execution_reconcile"][key]["realized_pnl_net_status"]
    with engine.begin() as c:
        c.execute(sa.update(schema.positions).values(position_meta=meta))
    before=writes["positions"]
    repo.reconcile_sell_execution(**args,fill_price=120.0,native_original_order_price_proof=True)
    assert writes["positions"]==before+1
    assert read()["position_meta"]["sell_execution_reconcile"][key]["realized_pnl_net_status"]=="FEES_TAX_UNVERIFIED"

def test_rollback_and_open_partial_keep_position_write(monkeypatch):
    engine,schema,order_id,kis,run,read=initialize(monkeypatch)
    writes=count_writes(engine)
    monkeypatch.setenv("KR_RECONCILE_CLOSED_POSITION_NOOP","0")
    assert run()["ok"] and writes.get("positions",0)==1
    monkeypatch.setenv("KR_RECONCILE_CLOSED_POSITION_NOOP","1")
    engine,schema,order_id,kis,run,read=initialize(monkeypatch,cumulative=10)
    writes=count_writes(engine)
    assert run()["ok"] and writes.get("positions",0)==1
    assert read()[2]["status"]=="OPEN" and read()[2]["qty"]==7

def test_closed_replay_does_not_change_new_open_lifecycle_or_event_stamp(monkeypatch):
    engine=_db();schema=schema_for_engine(engine);repo=PositionsRepo(engine)
    before=_open_position(engine,code="123454",qty=5,avg=100.0)
    when=datetime(2026,10,6,1,tzinfo=timezone.utc)
    args=dict(env="practice",strategy="pb1_pullback_close",sid=1,mode=1,code="123454",
        market="J",confirmed_cumulative_qty=5,fill_price=120.0,filled_at=when,
        position_cycle_id=str(before["position_cycle_id"]),portfolio_epoch_id=str(before["portfolio_epoch_id"]),
        order_id="original-full",pre_order_holding_qty=5,native_original_order_price_proof=True)
    assert repo.reconcile_sell_execution(**args)["qty_applied"]==5
    current=_open_position(engine,code="123454",qty=3,avg=125.0)
    assert current["position_cycle_id"]!=before["position_cycle_id"]
    def read():
        with engine.connect() as c:return {str(r["position_cycle_id"]):dict(r) for r in c.execute(sa.select(schema.positions)).mappings()}
    old=read();writes=count_writes(engine)
    assert repo.reconcile_sell_execution(**args)["qty_applied"]==0
    assert writes.get("positions",0)==0 and read()==old
    changed={**args,"filled_at":when+timedelta(seconds=1)}
    repo.reconcile_sell_execution(**changed)
    now=read()
    assert writes["positions"]==1
    assert now[str(current["position_cycle_id"])]==old[str(current["position_cycle_id"])]
    assert now[str(before["position_cycle_id"])]["closed_ts"]==old[str(before["position_cycle_id"])]["closed_ts"]
    assert now[str(before["position_cycle_id"])]["last_reconciled_at"]!=old[str(before["position_cycle_id"])]["last_reconciled_at"]
