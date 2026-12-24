"""Integrated KR practice reprocessing + read-only signed-cycle audit.

All identifiers are synthetic; isolates legacy cumulative-confirmation shape.
"""
from copy import deepcopy
from datetime import timezone
from hashlib import sha256

import pytest
import sqlalchemy as sa

from scripts.kr_buy_sell_contract_audit import audit_buy, _sha
from tests.kr.test_kr_v4_exact_buy_amount import native, run
from tests.kr.test_kr_buy_sell_integrity_20261112 import _fixture_case
from trader.account_state import get_account_key
from trader.db.repos import _kr_buy_entry_contract_hash
from trader.kr import broker_truth_final_review_fixes as retry


CASES = [(9, 2108000, 234222, "234222"),
         (19, 2629800, 138411, "138410"),
         (34, 2386700, 70197.1, "70197")]


def prepare(native, case):
    engine,schema,oid,_,_=native
    qty,amount,price,raw_avg=case
    order,pos,_,_,_=_fixture_case()
    plan=deepcopy(order["request_json"]["entry_exit_plan"])
    plan.update(trade_horizon="SWING", eod_action="CARRY")
    request=deepcopy(order["request_json"])
    code="000001";account=get_account_key(env="practice")
    with engine.begin() as c:
        old=dict(c.execute(sa.select(schema.orders)).mappings().one())
        odno=old["kis_odno"]
        request.update(entry_exit_plan=plan, requested_qty=qty,submitted_qty=qty,strategy_owner="PB1",
                       client_order_key=old["client_order_key"],
                       position_cycle_id=str(old["position_cycle_id"]),
                       portfolio_epoch_id=str(old["portfolio_epoch_id"]),
                       trading_epoch_id=str(old["trading_epoch_id"]))
        digest=_kr_buy_entry_contract_hash(request)
        request["entry_contract_sha256"]=digest
        key=f"KR_KIS_CUM:{sha256(account.encode()).hexdigest()}:20261224:{odno}:{code}:BUY"
        ack={"confirmed_fill_qty":qty,"confirmed_fill_notional":amount,
             "confirmed_fill_price":amount/qty,"broker_cumulative_evidence_type":None,
             "applied_broker_fill_ids":[key],
             "_kr_buy_entry_contract":{"entry_contract_sha256":digest}}
        raw={"odno":odno,"ord_dt":"20261224","ord_tmd":"100000","pdno":code,
             "sll_buy_dvsn_cd":"02","tot_ccld_qty":str(qty),
             "tot_ccld_amt":str(amount),"avg_prvs":raw_avg}
        c.execute(schema.orders.update().values(code=code,qty=qty,request_json=request,response_json=ack))
        entry={"entry_contract_sha256":digest,"entry_exit_plan_sha256":_sha(plan),
               "source_buy_order_id":oid,"entry_reason":"ENTRY_PULLBACK_CONFIRM",
               retry._BUY_APPLIED_KEY:{oid:{"qty":qty,"notional":amount,"fee":0,"tax":0}}}
        c.execute(schema.positions.update().values(code=code,qty=qty,total_cost=amount,avg_buy_price=price,
             entry_exit_plan_json=plan,entry_meta_json=entry,entry_style_selected=plan["entry_style_selected"],
             exit_policy_family=plan["exit_policy_family"],trade_horizon="SWING",eod_action="CARRY",
             last_exit_eval_json={"entry_exit_plan":plan,"entry_exit_plan_status":"OK"}))
        c.execute(schema.fills.update().values(code=code,qty=qty,price=price,trade_id=key,
             broker_fill_id=key,raw_json={"kis_response":raw},fee=0,tax=0))
    return raw


def snapshot(native):
    engine,schema,*_=native
    with engine.connect() as c:
        return {name:[dict(x) for x in c.execute(sa.select(getattr(schema,name))).mappings()]
                for name in ("orders","fills","positions","execution_claims","execution_attempts")}


def read_audit(native):
    rows=snapshot(native)
    order=rows["orders"][0]
    for k in ("created_at","submitted_at"):
        if order[k].tzinfo is None:
            # Fixture inserted these values as UTC. SQLite strips tzinfo.
            order[k]=order[k].replace(tzinfo=timezone.utc)
    return audit_buy(order,positions=rows["positions"],fills=rows["fills"],
                     sells=[],sell_fills=[],names={},verified_audit_account=get_account_key(env="practice"))


@pytest.mark.parametrize("case",CASES)
def test_legacy_native_reprocess_and_contract_audit_same_snapshot(native,case,caplog):
    prepare(native,case)
    before=snapshot(native)
    writes=[]
    @sa.event.listens_for(native[0],"before_cursor_execute")
    def count(*args):
        statement=args[2]
        if statement.strip().upper().startswith(("UPDATE ","INSERT ","DELETE ")):
            writes.append(statement)
    for _ in range(41):
        assert run(native)=={"linked_fills":0,"positions_promoted":0}
        result=read_audit(native)
        assert result["proven_buy_fill_qty"]==case[0]
        assert result["buy_native_exact_notional"]==str(case[1])
        assert "BUY:CUMULATIVE_NOTIONAL_CONFLICT_WITH_ORIGINAL_KIS" not in result["issues"]
        assert result["status"] in ("EXPECTED","REVIEW_REQUIRED")  # timestamp is independent
    assert not writes and snapshot(native)==before
    assert "NATIVE_CUMULATIVE_ECONOMICS_UNVERIFIED" not in caplog.text
    assert "CUMULATIVE_REGRESSION" not in caplog.text


@pytest.mark.parametrize("fault",["raw_one_won","ack_one_won","both_one_won","fee","tax","wrong_scope","explicit_marker","missing_marker","duplicate_id","foreign_id","wrong_owner","wrong_broker_id","wrong_confirmed_price","partial_applied_qty","missing_applied_fee"])
def test_corrections_stay_pending_and_preserve_all_ledgers(native,fault,caplog):
    raw=prepare(native,CASES[0]);engine,schema,*_=native
    with engine.begin() as c:
        order=dict(c.execute(sa.select(schema.orders)).mappings().one())
        ack=deepcopy(order["response_json"])
        if fault in {"raw_one_won","both_one_won"}:
            raw["tot_ccld_amt"]="2108001";c.execute(schema.fills.update().values(raw_json={"kis_response":raw}))
        if fault in {"ack_one_won","both_one_won"}:
            ack["confirmed_fill_notional"]=2108001
        if fault=="explicit_marker": ack["broker_cumulative_evidence_type"]="KIS_INDIVIDUAL_EXECUTION"
        if fault=="missing_marker": ack.pop("broker_cumulative_evidence_type")
        if fault=="duplicate_id": ack["applied_broker_fill_ids"] *= 2
        if fault=="foreign_id": ack["applied_broker_fill_ids"]=["foreign"]
        if fault=="wrong_confirmed_price": ack["confirmed_fill_price"]+=1
        if fault=="wrong_owner":
            req=deepcopy(order["request_json"]);req["strategy_owner"]="KR_INFINITE"
            c.execute(schema.orders.update().values(request_json=req))
        if fault=="wrong_broker_id": c.execute(schema.orders.update().values(broker_order_id="0000000001"))
        if fault in {"partial_applied_qty","missing_applied_fee"}:
            pos=dict(c.execute(sa.select(schema.positions)).mappings().one())
            entry=deepcopy(pos["entry_meta_json"]);applied=entry[retry._BUY_APPLIED_KEY][str(order["order_id"])]
            if fault=="partial_applied_qty": applied["qty"]-=1
            else: applied.pop("fee")
            c.execute(schema.positions.update().values(entry_meta_json=entry))
        c.execute(schema.orders.update().values(response_json=ack))
        if fault in {"fee","tax"}: c.execute(schema.fills.update().values(**{fault:1}))
        if fault=="wrong_scope": c.execute(schema.fills.update().values(position_cycle_id="foreign"))
    before=snapshot(native)
    with caplog.at_level("WARNING"):
        assert run(native)["positions_promoted"]==0
    result=read_audit(native)
    assert result["proven_buy_fill_qty"] is None
    assert snapshot(native)==before
    assert ("NATIVE_CUMULATIVE_ECONOMICS_UNVERIFIED" in caplog.text
            or "NATIVE_CUMULATIVE_CORRECTION_REQUIRED" in caplog.text)


def test_collect_uses_same_legacy_ledger_after_reprocessing(native):
    from scripts.kr_buy_sell_contract_audit import collect
    prepare(native,CASES[0])
    engine,schema,*_=native
    before=snapshot(native)
    assert run(native)=={"linked_fills":0,"positions_promoted":0}
    assert snapshot(native)==before
    with engine.begin() as c:
        c.exec_driver_sql("ATTACH DATABASE ':memory:' AS public")
        for table in ("orders","fills","positions","portfolio_epochs","trading_epochs","universe_members"):
            c.exec_driver_sql(f"CREATE TABLE public.{table} AS SELECT * FROM main.{table}")
        c.exec_driver_sql("UPDATE public.orders SET created_at=created_at||'+00:00',submitted_at=submitted_at||'+00:00'")
        c.exec_driver_sql("CREATE TABLE public.kr_infinite_state(strategy_id TEXT,symbol TEXT,cycle_id TEXT,status TEXT,units_used INTEGER,last_buy_date TEXT,last_buy_price REAL,policy_version TEXT,metadata TEXT,trading_epoch_id TEXT)")
        c.exec_driver_sql("CREATE TABLE public.kr_infinite_order_intents(strategy_id TEXT,symbol TEXT,cycle_id TEXT,trade_date TEXT,side TEXT,status TEXT,requested_qty INTEGER,filled_qty INTEGER,requested_notional_krw REAL,filled_notional_krw REAL,broker_order_id TEXT,metadata TEXT,trading_epoch_id TEXT)")
    writes=[]
    @sa.event.listens_for(engine,"before_cursor_execute")
    def count(conn,cursor,statement,params,context,many):
        if statement.strip().upper().startswith(("UPDATE ","INSERT ","DELETE ")):
            writes.append(statement)
    result=collect(engine,env="practice")
    buy=result["buys"][0]
    assert buy["buy_native_exact_notional"]==str(CASES[0][1])
    assert buy["proven_buy_fill_qty"]==CASES[0][0]
    assert not writes


def test_legacy_buy_replay_does_not_release_native_sell_fence(native):
    from uuid import uuid4
    from trader.kr.us_profit_execution_router import has_unresolved_kr_sell_orders
    prepare(native,CASES[0])
    engine,schema,*_=native
    source=snapshot(native)["orders"][0]
    assert run(native)["positions_promoted"]==0
    assert read_audit(native)["proven_buy_fill_qty"]==CASES[0][0]
    gate=lambda: has_unresolved_kr_sell_orders(engine=engine,env="practice",
                   code=source["code"],trading_epoch_id=str(source["trading_epoch_id"]))
    assert not gate()
    with engine.begin() as c:
        c.execute(schema.orders.insert().values(order_id=str(uuid4()),env="practice",
            strategy=source["strategy"],sid=1,mode=1,code=source["code"],market=source["market"],
            side="SELL",ord_type="MARKET",qty=1,status="UNRESOLVED_ACK",
            stage="TP1",client_order_key="synthetic-unknown-sell",
            trading_epoch_id=source["trading_epoch_id"],portfolio_epoch_id=source["portfolio_epoch_id"],
            position_cycle_id=source["position_cycle_id"],request_json={"strategy_owner":"PB1"}))
    assert gate()
    before=snapshot(native)
    assert run(native)["positions_promoted"]==0
    assert gate() and snapshot(native)==before
