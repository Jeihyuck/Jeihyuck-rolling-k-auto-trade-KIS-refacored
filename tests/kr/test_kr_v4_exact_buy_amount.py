"""Isolated original-value reproduction (not actual brokerage records)."""
from datetime import datetime, timezone
from hashlib import sha256
from uuid import uuid4
import logging
import sqlalchemy as sa
import pytest
from trader.db.schema import schema_for_engine
from trader.kr import broker_truth_final_review_fixes as retry
from tests.kr.test_pr125_final_review_fixes import _order, STRATEGY

@pytest.fixture
def native(monkeypatch):
    # Fake account credentials are never used to create a broker client.
    monkeypatch.setenv("CANO","12345678")
    monkeypatch.setenv("ACNT_PRDT_CD","01")
    from trader.account_state import get_account_key
    account=get_account_key(env="practice")
    eng=sa.create_engine("sqlite:///:memory:")
    s=schema_for_engine(eng); s.metadata.create_all(eng)
    ep,port,cycle,oid=[str(uuid4()) for _ in range(4)]
    odno="0000000042"; code="086280"
    ts=datetime(2026,12,24,1,0,tzinfo=timezone.utc)
    raw={"odno":odno,"ord_dt":"20261224","ord_tmd":"100000","pdno":code,
         "sll_buy_dvsn_cd":"02","tot_ccld_qty":"9","tot_ccld_amt":"2108000","avg_prvs":"234222"}
    key=f"KR_KIS_CUM:{sha256(account.encode()).hexdigest()}:20261224:{odno}:{code}:BUY"
    with eng.begin() as c:
        c.execute(s.trading_epochs.insert().values(trading_epoch_id=ep,env="practice",account_id=account,status="ACTIVE",reason="synthetic"))
        c.execute(s.portfolio_epochs.insert().values(portfolio_epoch_id=port,trading_epoch_id=ep,env="practice",account_id=account,sid=1,mode=1,strategy=STRATEGY,status="ACTIVE"))
    _order(eng,order_id=oid,cycle_id=cycle,epoch_id=port,odno=odno,qty=9,baseline=0)
    with eng.begin() as c:
        c.execute(s.orders.update().where(s.orders.c.order_id==oid).values(code=code,trading_epoch_id=ep,created_at=ts,submitted_at=ts,acked_at=ts,status="FILLED",
             response_json={"confirmed_fill_qty":9,"confirmed_fill_notional":2108000,"broker_cumulative_evidence_type":"KIS_ORDER_CUMULATIVE_EXECUTION"}))
        c.execute(s.positions.insert().values(position_id=str(uuid4()),position_cycle_id=cycle,portfolio_epoch_id=port,trading_epoch_id=ep,opened_at=ts,position_origin="SYSTEM",env="practice",strategy=STRATEGY,sid=1,mode=1,code=code,market="KOSPI",qty=9,avg_buy_price=2108000/9,total_cost=2108000,realized_pnl=0,status="OPEN",entry_meta_json={retry._BUY_APPLIED_KEY:{oid:{"qty":9,"notional":2108000,"fee":0,"tax":0}},"entry_reason":"ENTRY_PULLBACK_CONFIRM"},entry_exit_plan_json={"trade_horizon":"SWING"},position_meta={}))
        c.execute(s.fills.insert().values(fill_id=str(uuid4()),position_cycle_id=cycle,portfolio_epoch_id=port,trading_epoch_id=ep,env="practice",order_id=oid,kis_odno=odno,trade_id=key,broker_fill_id=key,code=code,market="KOSPI",side="BUY",qty=9,price=234222,fee=0,tax=0,filled_at=ts,raw_json={"kis_response":raw},fill_meta_json={"fill_source":"daily_ccld_order_cumulative","evidence_kind":"KIS_ORDER_CUMULATIVE_EXECUTION"}))
    # Only clock/day selection is simulated, matching the supplied incident date.
    def fills_today(self,env,**kwargs):
        with eng.connect() as c: return [dict(x) for x in c.execute(sa.select(s.fills)).mappings()]
    monkeypatch.setattr(retry.FillsRepo,"list_today_fills",fills_today)
    return eng,s,oid,raw,key

def snapshot(native):
    eng,s,*_=native
    with eng.connect() as c:
        return tuple(tuple(sorted(dict(x).items())) for x in c.execute(sa.select(s.positions)).mappings())

def run(native):
    return retry._link_buy_fills_retry_safe(engine=native[0],env="practice",strategy=STRATEGY)

def test_41_exact_replays_no_false_regression(native,caplog):
    before=snapshot(native)
    writes=[]
    @sa.event.listens_for(native[0],"before_cursor_execute")
    def count_writes(conn,cursor,statement,parameters,context,executemany):
        if statement.strip().upper().startswith(("UPDATE ","INSERT ","DELETE ")):
            writes.append(statement)
    with caplog.at_level(logging.WARNING):
        for _ in range(41):
            assert run(native)=={"linked_fills":0,"positions_promoted":0}
    assert "CUMULATIVE_REGRESSION" not in caplog.text
    assert snapshot(native)==before and not writes

@pytest.mark.parametrize("fault",["missing_amount","different_amount","different_date","different_symbol","other_account","wrong_qty","wrong_epoch","wrong_cycle","mixed"])
def test_missing_or_conflicting_native_money_preserves_prior_position(native,caplog,fault):
    eng,s,oid,raw,key=native; raw=dict(raw)
    with eng.begin() as c:
        if fault=="missing_amount": raw.pop("tot_ccld_amt")
        if fault=="different_amount": raw["tot_ccld_amt"]="2107999"
        if fault=="different_date": raw["ord_dt"]="20261223"
        if fault=="different_symbol": raw["pdno"]="000001"
        if fault=="wrong_qty": raw["tot_ccld_qty"]="8"
        c.execute(s.fills.update().values(raw_json={"kis_response":raw}))
        if fault=="other_account": c.execute(s.fills.update().values(broker_fill_id=key.replace(key.split(":")[1],"a"*64),trade_id=key.replace(key.split(":")[1],"a"*64)))
        if fault=="wrong_epoch": c.execute(s.fills.update().values(trading_epoch_id=str(uuid4())))
        if fault=="wrong_cycle": c.execute(s.fills.update().values(position_cycle_id=str(uuid4())))
        if fault=="mixed":
            row=dict(c.execute(sa.select(s.fills)).mappings().one())
            row.update(fill_id=str(uuid4()),broker_fill_id="native-individual",trade_id="native-individual",qty=1,price=1,fill_meta_json={"evidence_kind":"KIS_INDIVIDUAL_EXECUTION"})
            c.execute(s.fills.insert().values(**row))
    before=snapshot(native)
    with caplog.at_level(logging.WARNING):
        assert run(native)["positions_promoted"]==0
    assert snapshot(native)==before
    assert "NATIVE_CUMULATIVE_ECONOMICS_UNVERIFIED" in caplog.text

def test_same_qty_real_one_won_correction_not_auto_applied(native,caplog):
    eng,s,oid,raw,key=native; raw=dict(raw);raw["tot_ccld_amt"]="2108001"
    with eng.begin() as c:
        c.execute(s.fills.update().values(raw_json={"kis_response":raw}))
        c.execute(s.orders.update().where(s.orders.c.order_id==oid).values(response_json={"confirmed_fill_qty":9,"confirmed_fill_notional":2108001,"broker_cumulative_evidence_type":"KIS_ORDER_CUMULATIVE_EXECUTION"}))
    before=snapshot(native)
    with caplog.at_level(logging.WARNING):
        assert run(native)["positions_promoted"]==0
    assert "NATIVE_CUMULATIVE_CORRECTION_REQUIRED" in caplog.text
    assert snapshot(native)==before

def test_same_qty_fee_correction_not_auto_applied(native,caplog):
    eng,s,*_=native
    with eng.begin() as c: c.execute(s.fills.update().values(fee=1))
    before=snapshot(native)
    with caplog.at_level(logging.WARNING):
        assert run(native)["positions_promoted"]==0
    assert "NATIVE_CUMULATIVE_CORRECTION_REQUIRED" in caplog.text
    assert snapshot(native)==before

def test_rollback_retains_old_regression(native,monkeypatch,caplog):
    monkeypatch.setenv("KR_NATIVE_BUY_EXACT_CUMULATIVE_AMOUNT","0")
    with caplog.at_level(logging.WARNING): run(native)
    assert "CUMULATIVE_REGRESSION" in caplog.text

def test_new_partial_quantity_keeps_exact_cumulative_amount(native,caplog):
    eng,s,oid,raw,key=native
    # 4 shares already applied at exact 936889; current cumulative 9/2108000.
    with eng.begin() as c:
        meta=dict(c.execute(sa.select(s.positions.c.entry_meta_json)).scalar_one())
        meta[retry._BUY_APPLIED_KEY][oid]={"qty":4,"notional":936889,"fee":0,"tax":0}
        c.execute(s.positions.update().values(qty=4,total_cost=936889,avg_buy_price=936889/4,entry_meta_json=meta))
    assert run(native)["positions_promoted"]==1
    with eng.connect() as c:
        pos=dict(c.execute(sa.select(s.positions)).mappings().one())
    assert pos["qty"]==9 and pos["total_cost"]==pytest.approx(2108000)
    assert pos["entry_meta_json"][retry._BUY_APPLIED_KEY][oid]["notional"]==2108000
    assert run(native)["positions_promoted"]==0

def test_native_unowned_not_linked_by_reused_odno(native,caplog):
    eng,s,*_=native
    with eng.begin() as c: c.execute(s.fills.update().values(order_id=None))
    with caplog.at_level(logging.WARNING): result=run(native)
    assert result=={"linked_fills":0,"positions_promoted":0}
    with eng.connect() as c: assert c.execute(sa.select(s.fills.c.order_id)).scalar_one_or_none() is None

def test_stale_snapshot_older_quantity_not_reapplied(native,caplog):
    eng,s,oid,raw,key=native
    raw=dict(raw); raw.update(tot_ccld_qty="4",tot_ccld_amt="936889")
    with eng.begin() as c:
        c.execute(s.fills.update().values(qty=4,raw_json={"kis_response":raw}))
        c.execute(s.orders.update().where(s.orders.c.order_id==oid).values(response_json={"confirmed_fill_qty":4,"confirmed_fill_notional":936889,"broker_cumulative_evidence_type":"KIS_ORDER_CUMULATIVE_EXECUTION"}))
    before=snapshot(native)
    with caplog.at_level(logging.WARNING): assert run(native)["positions_promoted"]==0
    assert "NATIVE_CUMULATIVE_STATUS_CONFLICT" in caplog.text
    assert snapshot(native)==before
    with eng.connect() as c: assert c.execute(sa.select(s.orders.c.status)).scalar_one()=="FILLED"
