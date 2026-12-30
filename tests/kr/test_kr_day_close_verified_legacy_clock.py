"""Native closed-clock audit: synthetic IDs, fake balance, no broker calls."""
from datetime import datetime, timezone
from hashlib import sha256
from uuid import uuid4
from zoneinfo import ZoneInfo
import sqlalchemy as sa
import pytest
from trader.account_state import get_account_key
from trader.kr.day_close_audit import audit
from trader.kr.day_trade_v2 import freeze_plan
from trader.db.schema import schema_for_engine
from tests.kr.test_kr_20261006_execution_convergence import _db,_open_position

KST=ZoneInfo("Asia/Seoul")
AT=datetime(2026,12,24,15,15,tzinfo=KST)
OLD=datetime(2026,12,18,6,18,49,tzinfo=timezone.utc)
PLAN=freeze_plan({"trade_horizon":"DAY_TRADE"})

class FakeBroker:
    CANO="12345678"
    ACNT_PRDT_CD="01"
    def __init__(self):self.calls=0
    def get_balance(self,**kw):
        self.calls+=1
        return {},"api",{"rt_cd":"0","output1":[{"pdno":"222222","hldg_qty":"2"},{"pdno":"122630","hldg_qty":"66"}],"output2":[{"balance":"mock"}],"ctx_area_fk100":"","ctx_area_nk100":""}

@pytest.fixture
def ledger(monkeypatch):
    monkeypatch.setenv("WSL_RUN_MARKET","KR")
    monkeypatch.setenv("CANO",FakeBroker.CANO)
    monkeypatch.setenv("ACNT_PRDT_CD",FakeBroker.ACNT_PRDT_CD)
    eng=_db();s=schema_for_engine(eng)
    pos=_open_position(eng,code="111111",qty=5,avg=1000)
    _open_position(eng,code="222222",qty=2,avg=2000)
    # Seed the historical imported PB1 mirror in the isolated audit fixture,
    # not through a now-forbidden live PB1 import of the dedicated symbol.
    old_mirror=_open_position(eng,code="999999",qty=66,avg=1000)
    with eng.begin() as c:
        c.execute(s.positions.update().where(s.positions.c.position_id==old_mirror["position_id"]).values(code="122630"))
    oid=str(uuid4());odno="0000000042"
    account=get_account_key(env="practice");key=f"KR_KIS_CUM:{sha256(account.encode()).hexdigest()}:20261218:{odno}:111111:SELL"
    raw={"odno":odno,"ord_dt":"20261218","pdno":"111111","sll_buy_dvsn_cd":"01","tot_ccld_qty":"5","tot_ccld_amt":"5050"}
    with eng.begin() as c:
        c.execute(s.positions.update().where(s.positions.c.position_id==pos["position_id"]).values(qty=0,status="CLOSED",closed_reason="FULL_SELL",closed_ts=OLD.replace(tzinfo=None),entry_exit_plan_json=PLAN,position_meta={"sell_execution_reconcile":{oid:{"qty_accounted":5,"pnl_accounted_qty":5,"pnl_accounted_notional":5050}}}))
        c.execute(s.positions.update().where(s.positions.c.code=="222222").values(entry_exit_plan_json={"trade_horizon":"SWING"}))
        c.execute(s.orders.insert().values(order_id=oid,env="practice",strategy="pb1_pullback_close",sid=1,mode=1,code="111111",market=pos["market"],side="SELL",ord_type="MARKET",qty=5,stage="CLOSE",client_order_key="fake-day-sell",status="FILLED",kis_odno=odno,broker_order_id=odno,request_json={"entry_exit_plan":PLAN},response_json={"broker_cumulative_evidence_type":"KIS_ORDER_CUMULATIVE_EXECUTION","confirmed_fill_qty":5,"confirmed_fill_notional":5050,"applied_broker_fill_ids":[key]},portfolio_epoch_id=pos["portfolio_epoch_id"],position_cycle_id=pos["position_cycle_id"],trading_epoch_id=pos["trading_epoch_id"],created_at=OLD,submitted_at=OLD,acked_at=OLD))
        c.execute(s.fills.insert().values(fill_id=str(uuid4()),env="practice",order_id=oid,kis_odno=odno,trade_id=key,broker_fill_id=key,code="111111",market=pos["market"],side="SELL",qty=5,price=1010,fee=0,tax=0,portfolio_epoch_id=pos["portfolio_epoch_id"],position_cycle_id=pos["position_cycle_id"],trading_epoch_id=pos["trading_epoch_id"],filled_at=OLD,raw_json={"kis_response":raw},fill_meta_json={"evidence_kind":"KIS_ORDER_CUMULATIVE_EXECUTION","fill_source":"daily_ccld_order_cumulative","filled_at_source":"ORDER_TIME_PROXY"}))
        # Use raw ISO timestamps in SQLite to reproduce PostgreSQL's actual
        # timestamptz-aware fill/order fields vs naive legacy closed_ts.
        c.execute(sa.text("UPDATE orders SET submitted_at=:v,created_at=:v WHERE order_id=:id"),{"v":OLD.isoformat(),"id":oid})
        c.execute(sa.text("UPDATE fills SET filled_at=:v WHERE order_id=:id"),{"v":OLD.isoformat(),"id":oid})
    return eng,s,pos,oid,raw,key

def execute(l):
    broker=FakeBroker()
    result=audit(engine=l[0],kis=broker,env="practice",now=AT,run_id=str(uuid4()))
    return result,broker

def test_prior_closed_cycle_uses_exact_aware_sell_witness(ledger):
    writes=[]
    @sa.event.listens_for(ledger[0],"before_cursor_execute")
    def track(conn,cursor,stmt,params,context,executemany):
        if stmt.lstrip().upper().startswith(("UPDATE","INSERT","DELETE")):writes.append(stmt)
    result,broker=execute(ledger)
    assert result["day_close_state"]=="NOT_APPLICABLE"
    assert result["day_close_pending"]==0 and result["day_close_audit_state"]=="OK"
    assert result["day_close_clock_proofs"][0]["source"]=="ORDER_TIME_PROXY"
    assert broker.calls==0 and not writes

@pytest.mark.parametrize("fault",["missing","wrong_clock","wrong_order","wrong_scope","wrong_amount","duplicate","same_day"])
def test_unproven_clock_remains_pending(ledger,fault):
    eng,s,pos,oid,raw,key=ledger
    with eng.begin() as c:
        if fault=="missing":c.execute(s.fills.delete())
        if fault=="wrong_clock":c.execute(s.positions.update().where(s.positions.c.code=="111111").values(closed_ts=datetime(2026,12,18,7,18,49)))
        if fault=="wrong_order":c.execute(s.orders.update().where(s.orders.c.order_id==oid).values(status="ACKED"))
        if fault=="wrong_scope":c.execute(s.fills.update().values(trading_epoch_id=str(uuid4())))
        if fault=="wrong_amount":c.execute(s.fills.update().values(raw_json={"kis_response":{**raw,"tot_ccld_amt":"5051"}}))
        if fault=="duplicate":
            row=dict(c.execute(sa.select(s.fills)).mappings().one());row.update(fill_id=str(uuid4()),trade_id="fake-duplicate",broker_fill_id="fake-duplicate",price=1011)
            c.execute(s.fills.insert().values(**row))
        if fault=="same_day":
            # A current DAY obligation cannot be skipped even if clock valid.
            c.execute(s.positions.update().where(s.positions.c.code=="111111").values(closed_ts=datetime(2026,12,24,6,0)))
    result,_=execute(ledger)
    assert result["day_close_pending"]==1
    assert result["day_close_state"]!="NOT_APPLICABLE"
    assert not result.get("day_close_clock_proofs")

def test_explicit_rollback_retains_diagnostic(ledger,monkeypatch):
    monkeypatch.setenv("KR_DAY_CLOSE_PROVEN_LEGACY_UTC_CLOCK","0")
    result,_=execute(ledger)
    assert result["day_close_pending"]==1
    assert any(d["reason"]=="KR_DAY_CLOSE_NAIVE_CLOCK" for d in result["day_close_diagnostics"])

def test_same_day_verified_clock_does_not_skip_day_obligation(ledger):
    eng,s,pos,oid,raw,key=ledger
    now=datetime(2026,12,24,6,0,tzinfo=timezone.utc)
    newkey=key.replace("20261218","20261224")
    with eng.begin() as c:
        c.execute(s.positions.update().where(s.positions.c.code=="111111").values(closed_ts=now.replace(tzinfo=None)))
        c.execute(s.orders.update().where(s.orders.c.order_id==oid).values(response_json={"broker_cumulative_evidence_type":"KIS_ORDER_CUMULATIVE_EXECUTION","confirmed_fill_qty":5,"confirmed_fill_notional":5050,"applied_broker_fill_ids":[newkey]}))
        c.execute(s.fills.update().values(raw_json={"kis_response":{**raw,"ord_dt":"20261224"}},broker_fill_id=newkey,trade_id=newkey))
        c.execute(sa.text("UPDATE orders SET submitted_at=:v,created_at=:v WHERE order_id=:id"),{"v":now.isoformat(),"id":oid})
        c.execute(sa.text("UPDATE fills SET filled_at=:v WHERE order_id=:id"),{"v":now.isoformat(),"id":oid})
    result=audit(engine=eng,kis=None,env="practice",now=AT)
    assert result["day_close_pending"]==1
    assert result["day_close_clock_proofs"][0]["source"]=="ORDER_TIME_PROXY"
    assert result["day_close_state"]=="DAY_EXIT_UNVERIFIED"

def test_conflicting_linked_fill_outside_cycle_prevents_clock_proof(ledger):
    eng,s,pos,oid,raw,key=ledger
    with eng.begin() as c:
        row=dict(c.execute(sa.select(s.fills)).mappings().one())
        row.update(fill_id=str(uuid4()),trade_id="foreign-linked",broker_fill_id="foreign-linked",trading_epoch_id=str(uuid4()),position_cycle_id=str(uuid4()),price=1011)
        c.execute(s.fills.insert().values(**row))
    result,_=execute(ledger)
    assert result["day_close_pending"]==1 and not result.get("day_close_clock_proofs")
