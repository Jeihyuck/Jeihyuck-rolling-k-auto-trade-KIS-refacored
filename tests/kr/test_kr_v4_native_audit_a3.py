"""Read-only exact-money contract audit, synthetic replay of 086280 values."""
from copy import deepcopy
from hashlib import sha256

import pytest

from scripts.kr_buy_sell_contract_audit import audit_buy
from tests.kr.test_kr_buy_sell_integrity_20261112 import _fixture_case
from trader.account_state import get_account_key
from trader.db.repos import _kr_buy_entry_contract_hash
from trader.kr.order_execution_evidence import summarize_native_order


@pytest.fixture
def exact(monkeypatch):
    monkeypatch.setenv("CANO","12345678")
    monkeypatch.setenv("ACNT_PRDT_CD","01")
    account=get_account_key(env="practice")
    order,pos,fill,_,_=_fixture_case()
    odno="0000040226"; code="086280"
    order.update(code=code, kis_odno=odno, qty=9, status="FILLED",
                 created_at="2026-12-24T10:00:00+09:00")
    request=order["request_json"]
    request.update(requested_qty=9, submitted_qty=9)
    request["entry_contract_sha256"]=_kr_buy_entry_contract_hash(request)
    order["response_json"]={"_kr_buy_entry_contract":{"entry_contract_sha256":request["entry_contract_sha256"]},
                            "broker_cumulative_evidence_type":"KIS_ORDER_CUMULATIVE_EXECUTION",
                            "confirmed_fill_qty":9,"confirmed_fill_notional":2108000}
    pos.update(code=code,qty=9)
    pos["entry_meta_json"].update(entry_contract_sha256=request["entry_contract_sha256"],
        broker_truth_buy_applied_orders={"order1":{"qty":9,"notional":2108000,"fee":0,"tax":0}})
    key=f"KR_KIS_CUM:{sha256(account.encode()).hexdigest()}:20261224:{odno}:{code}:BUY"
    fill.update(code=code,kis_odno=odno,qty=9,price=234222,fee=0,tax=0,trade_id=key,broker_fill_id=key,
                filled_at="2026-12-24T10:00:00+09:00")
    fill["fill_meta_json"]["fill_source"]="daily_ccld_order_cumulative"
    fill["raw_json"]={"kis_response":{"pdno":code,"odno":odno,"ord_dt":"20261224","sll_buy_dvsn_cd":"02",
                        "tot_ccld_qty":"9","tot_ccld_amt":"2108000","avg_prvs":"234222"}}
    return account,order,pos,fill


def report(exact, fills=None, *, verified=True):
    account,order,pos,fill=exact
    return audit_buy(order,positions=[pos],fills=fills if fills is not None else [fill],
                     sells=[],sell_fills=[],names={},
                     verified_audit_account=account if verified else None)


def test_real_contract_audit_same_original_9_shares_replays_41_times(exact):
    old=report(exact,verified=False)
    assert old["status"]=="FILL_EVIDENCE_MISSING"
    assert set(old["issues"])=={"BUY:CUMULATIVE_NOTIONAL_CONFLICT_WITH_ORIGINAL_KIS",
                                "ORIGINAL_PRICED_BUY_FILL_UNPROVEN","POSITION_ECONOMIC_CHAIN_UNPROVEN"}
    before=deepcopy(exact)
    for _ in range(41):
        result=report(exact)
        assert result["status"]=="EXPECTED"
        assert result["proven_buy_fill_qty"]==9 and result["remaining_qty"]==9
        assert result["buy_native_exact_notional"]=="2108000"
        assert result["issues"]==[]
    assert exact==before
    # Historical selector does not pass verified_audit_account; behavior
    # remains conservative and unchanged.
    assert summarize_native_order(exact[1],[exact[3]])["evidence_status"]=="CONFLICT"


@pytest.mark.parametrize("fault,reason",[
    ("raw_one_won","CUMULATIVE_AUDIT_ORDER_WATERMARK_CONFLICT"),
    ("ack_one_won","CUMULATIVE_AUDIT_ORDER_WATERMARK_CONFLICT"),
    ("both_one_won","CUMULATIVE_AUDIT_POSITION_WATERMARK_CONFLICT"),
    ("raw_fraction","CUMULATIVE_AUDIT_AMOUNT_INVALID"),
    ("date","CUMULATIVE_AUDIT_NATIVE_IDENTITY_UNVERIFIED"),
    ("account","CUMULATIVE_AUDIT_NATIVE_IDENTITY_UNVERIFIED"),
    ("epoch","FILL_IDENTITY_INVALID:trading_epoch_id:MISMATCH"),
    ("cycle","FILL_IDENTITY_INVALID:position_cycle_id:MISMATCH"),
    ("fee","CUMULATIVE_AUDIT_COST_WATERMARK_CONFLICT"),
    ("tax","CUMULATIVE_AUDIT_COST_WATERMARK_CONFLICT"),
    ("missing_cost","CUMULATIVE_AUDIT_COST_WATERMARK_CONFLICT"),
    ("mixed","CUMULATIVE_AUDIT_MIXED_OR_DUPLICATE"),
    ("duplicate","CUMULATIVE_AUDIT_MIXED_OR_DUPLICATE"),
    ("unrelated_display","CUMULATIVE_AUDIT_DISPLAY_PRICE_UNVERIFIED"),
])
def test_exact_audit_does_not_hide_real_conflict(exact,fault,reason):
    _,order,pos,fill=exact
    raw=fill["raw_json"]["kis_response"]
    if fault in {"raw_one_won","both_one_won"}: raw["tot_ccld_amt"]="2108001"
    if fault in {"ack_one_won","both_one_won"}: order["response_json"]["confirmed_fill_notional"]=2108001
    if fault=="raw_fraction": raw["tot_ccld_amt"]="2108000.5"
    if fault=="date": raw["ord_dt"]="20261223"
    if fault=="account":
        parts=fill["broker_fill_id"].split(":");parts[1]="f"*64
        fill["broker_fill_id"]=fill["trade_id"]=":".join(parts)
    if fault=="epoch": fill["trading_epoch_id"]="foreign"
    if fault=="cycle": fill["position_cycle_id"]="foreign"
    if fault=="fee": fill["fee"]=1
    if fault=="tax": fill["tax"]=1
    if fault=="missing_cost": fill.pop("fee")
    if fault=="unrelated_display": raw["avg_prvs"]="100";fill["price"]=100
    fills=[fill]
    if fault in {"mixed","duplicate"}:
        other=deepcopy(fill)
        if fault=="mixed":
            other["fill_meta_json"]["evidence_kind"]="KIS_INDIVIDUAL_EXECUTION"
            other["broker_fill_id"]=other["trade_id"]="native-individual"
        fills.append(other)
    before=deepcopy(exact)
    result=report(exact,fills)
    assert result["status"]=="FILL_EVIDENCE_MISSING"
    assert "BUY:"+reason in result["issues"]
    assert result["proven_buy_fill_qty"] is None
    assert exact==before


def test_actual_collect_checks_portfolio_account_before_opt_in(exact):
    import json
    import sqlalchemy as sa
    from scripts.kr_buy_sell_contract_audit import collect
    from tests.kr.test_kr_20261006_execution_convergence import _db
    from trader.db.trading_epoch import active_trading_epoch_id

    account,order,pos,fill=exact
    engine=_db()
    epoch=str(active_trading_epoch_id(engine,env="practice",account_id=account,required=True))
    for row in (order,pos,fill):
        row["trading_epoch_id"]=epoch
    request=order["request_json"];request["trading_epoch_id"]=epoch
    digest=_kr_buy_entry_contract_hash(request)
    request["entry_contract_sha256"]=digest
    order["response_json"]["_kr_buy_entry_contract"]["entry_contract_sha256"]=digest
    pos["entry_meta_json"]["entry_contract_sha256"]=digest
    pos.setdefault("position_meta",{})
    fill.setdefault("created_at",fill["filled_at"])
    try:
        with engine.begin() as conn:
            conn.exec_driver_sql("ATTACH DATABASE ':memory:' AS public")
            def table(name, rows, cols):
                decl=", ".join(str(k)+" "+("INTEGER" if k in {"qty","fee","tax"} else "TEXT") for k in cols)
                conn.exec_driver_sql(f"CREATE TABLE public.{name} ({decl})")
                for row in rows:
                    values={k:json.dumps(row[k]) if isinstance(row.get(k),dict) else row.get(k) for k in cols}
                    conn.execute(sa.text(f"INSERT INTO public.{name} ({','.join(cols)}) VALUES ({','.join(':'+k for k in cols)})"),values)
            table("trading_epochs",[{"trading_epoch_id":epoch,"env":"practice","account_id":account,"status":"ACTIVE"}],["trading_epoch_id","env","account_id","status"])
            table("portfolio_epochs",[{"portfolio_epoch_id":"portfolio1","account_id":account,"env":"practice","strategy":"pb1_pullback_close","trading_epoch_id":epoch}],["portfolio_epoch_id","account_id","env","strategy","trading_epoch_id"])
            table("orders",[order],list(dict.fromkeys([*order, "broker_order_id", "submitted_at"])))
            table("positions",[pos],list(pos))
            table("fills",[fill],list(fill))
            table("universe_members",[],["stock_code","name"])
            table("kr_infinite_state",[],["strategy_id","symbol","cycle_id","status","units_used","last_buy_date","last_buy_price","policy_version","metadata","trading_epoch_id"])
            table("kr_infinite_order_intents",[],["strategy_id","symbol","cycle_id","trade_date","side","status","requested_qty","filled_qty","requested_notional_krw","filled_notional_krw","broker_order_id","metadata","trading_epoch_id"])
        writes=[]
        @sa.event.listens_for(engine,"before_cursor_execute")
        def count(conn,cursor,statement,params,context,many):
            if statement.strip().upper().startswith(("UPDATE","INSERT","DELETE")):
                writes.append(statement)
        result=collect(engine,env="practice")
        buy=result["buys"][0]
        assert buy["status"]=="EXPECTED" and buy["buy_native_exact_notional"]=="2108000"
        assert writes==[]
        with engine.begin() as conn:
            conn.exec_driver_sql("UPDATE public.portfolio_epochs SET account_id='practice:87654321:01'")
        result=collect(engine,env="practice")
        assert result["buys"][0]["buy_native_exact_notional"] is None
        assert "PORTFOLIO_OWNER_ACCOUNT_MISMATCH_OR_UNKNOWN" in result["buys"][0]["issues"]
        assert writes==["UPDATE public.portfolio_epochs SET account_id='practice:87654321:01'"]
    finally:
        engine.dispose()


def test_legacy_exact_price_unchanged_and_modern_ack_conflict_detected(exact):
    _,order,pos,fill=exact
    raw=fill["raw_json"]["kis_response"]
    raw.update(tot_ccld_amt="2107998",avg_prvs="234222")
    order["response_json"]["confirmed_fill_notional"]=2107998
    pos["entry_meta_json"].pop("broker_truth_buy_applied_orders")
    normal=report(exact)
    assert normal["status"]=="EXPECTED"
    assert normal["buy_native_exact_notional"] is None
    order["response_json"]["confirmed_fill_notional"]=2107999
    mismatch=report(exact)
    assert mismatch["status"]=="FILL_EVIDENCE_MISSING"
    assert "BUY:CUMULATIVE_AUDIT_ORDER_WATERMARK_CONFLICT" in mismatch["issues"]
