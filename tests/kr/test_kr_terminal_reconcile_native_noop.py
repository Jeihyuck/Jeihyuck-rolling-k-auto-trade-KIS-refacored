"""Exact native terminal CCLD no-op, preserves the economic reconciliation lane."""
from copy import deepcopy
from datetime import datetime, timezone
import sqlalchemy as sa
import pytest
from tests.kr.test_kr_reconcile_json_flat_replay import initialize
from trader.kr import reconcile_order_noop as guard

def count_writes(engine):
    writes={}
    @sa.event.listens_for(engine,"before_cursor_execute")
    def track(conn,cursor,stmt,params,ctx,many):
        if stmt.lower().lstrip().startswith("update "):
            table=stmt.lower().lstrip().split()[1]
            writes[table]=writes.get(table,0)+1
    return writes

def test_exact_native_terminal_replays_only_skip_order_update(monkeypatch):
    monkeypatch.setenv("KR_RECONCILE_CLOSED_POSITION_NOOP","0")
    engine,schema,order_id,kis,run,read=initialize(monkeypatch)
    old,old_fills,old_pos=read()
    writes=count_writes(engine)
    for _ in range(5):
        result=run()
        assert result["ok"] and result["fills"]==0
    assert writes.get("orders",0)==0
    assert writes.get("positions",0)==5  # settlement still runs
    after,fills,pos=read()
    assert after==old
    assert fills==old_fills and pos["qty"]==old_pos["qty"]==0
    # New broker evidence is observed normally, even if economic qty is same.
    kis.row["fixture_changed_note"]="later broker evidence"
    assert run()["ok"]
    assert writes["orders"]>0
    updated,_,_=read()
    assert updated["request_json"]["_reconcile_observation"]["kis_row"]["fixture_changed_note"]=="later broker evidence"
    before=writes["orders"]
    assert run()["ok"] and writes["orders"]==before

def test_ten_completed_orders_50_replays_do_not_write_orders(monkeypatch):
    monkeypatch.setenv("KR_RECONCILE_CLOSED_POSITION_NOOP","0")
    from tests.kr.test_kr_pr249_kis_stub_end_to_end import _accepted_sell,KISDailyReplay
    from tests.kr.test_kr_20261006_execution_convergence import _db
    from trader.db.schema import schema_for_engine
    from trader.run_context import RunContext
    import trader.reconcile_kis as reconcile
    from datetime import date
    from zoneinfo import ZoneInfo
    engine=_db()
    schema=schema_for_engine(engine)
    rows=[]
    for i in range(10):
        code=f"{251970+i:06}"
        odno=f"{40226+i:010}"
        _accepted_sell(engine,code=code,ordered_qty=17,pre_qty=17,
                       avg_price=68400,odno=odno,order_key=f"kr-done-{i}")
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
    assert run()["ok"]
    writes=count_writes(engine)
    for _ in range(5):
        assert run()["ok"]
    assert writes.get("orders",0)==0
    assert writes.get("positions",0)==50
    with engine.connect() as conn:
        assert len(conn.execute(sa.select(schema.fills)).all())==10
        assert all(p["qty"]==0 for p in conn.execute(sa.select(schema.positions)).mappings())

def test_rollback_and_changed_terminal_evidence_are_not_noop(monkeypatch):
    monkeypatch.setenv("KR_RECONCILE_CLOSED_POSITION_NOOP","0")
    engine,schema,order_id,kis,run,read=initialize(monkeypatch)
    writes=count_writes(engine)
    monkeypatch.setenv("KR_RECONCILE_TERMINAL_NATIVE_NOOP","0")
    assert run()["ok"] and writes.get("orders",0)==1

def test_native_order_aliases_do_not_bypass_any_scope_economics_or_mutable_columns(monkeypatch):
    from datetime import timedelta
    engine,schema,order_id,kis,run,read=initialize(monkeypatch)
    old,_,_=read()
    # Real native fixture's aliases: execution price and absent order type
    # fallback, neither of which is assigned by the repository UPDATE.
    incoming={**old,"limit_price":68500.0,"ord_type":"RECONCILED",
              "submitted_at":old["submitted_at"].replace(tzinfo=timezone.utc),
              "acked_at":old["acked_at"].replace(tzinfo=timezone.utc)}
    assert guard.same_native_terminal_order_update(persisted=old,incoming=incoming,sqlite=True)
    assert not guard.same_native_terminal_order_update(persisted=old,incoming=incoming,sqlite=False)
    aware_old={**old,"submitted_at":old["submitted_at"].replace(tzinfo=timezone.utc),
               "acked_at":old["acked_at"].replace(tzinfo=timezone.utc)}
    assert guard.same_native_terminal_order_update(persisted=aware_old,incoming=incoming)
    for field,value in (("status","PARTIAL_FILLED"),("qty",18),("trading_epoch_id","foreign"),
                        ("portfolio_epoch_id","foreign"),("position_cycle_id","foreign"),
                        ("client_order_key","foreign"),("kis_odno","foreign"),("broker_order_id","foreign"),
                        ("code","999999"),("side","BUY"),("strategy","other"),("market","KOSDAQ"),
                        ("acked_at",incoming["acked_at"]+timedelta(seconds=1))):
        assert not guard.same_native_terminal_order_update(persisted=old,incoming={**incoming,field:value},sqlite=True),field
    for field,value in (("source_order_id","foreign"),("source_client_order_key","foreign"),
                        ("confirmed_fill_qty",16),("confirmed_fill_notional",1164501),
                        ("applied_broker_fill_ids",[]),("broker_cumulative_evidence_type","UNVERIFIED")):
        changed=deepcopy(incoming)
        changed["response_json"][field]=value
        assert not guard.same_native_terminal_order_update(persisted=old,incoming=changed,sqlite=True),field
    # Even if both persisted/incoming carry identical bad proof, a response
    # equality alone cannot suppress the UPDATE.
    for field,value in (("confirmed_fill_qty",16),("confirmed_fill_notional",1164501),
                        ("source_order_id","foreign"),("applied_broker_fill_ids",[])):
        a,b=deepcopy(old),deepcopy(incoming)
        a["response_json"][field]=value;b["response_json"][field]=value
        assert not guard.same_native_terminal_order_update(persisted=a,incoming=b,sqlite=True),field
