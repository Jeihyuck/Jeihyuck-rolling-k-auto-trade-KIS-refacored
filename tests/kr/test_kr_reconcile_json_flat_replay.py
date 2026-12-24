"""Native KR CCLD replay, reconstructs the reported recursive request chain."""
import json
from copy import deepcopy
from datetime import date, datetime
from zoneinfo import ZoneInfo
import pytest
import sqlalchemy as sa
import trader.reconcile_kis as reconcile
from trader.db.schema import schema_for_engine
from trader.db.repos import OrdersRepo
from trader.run_context import RunContext
from tests.kr.test_kr_20261006_execution_convergence import _db
from tests.kr.test_kr_pr249_kis_stub_end_to_end import KISDailyReplay,_accepted_sell

DAY=date(2026,10,22)
CODE="251970"
ODNO="0000040226"

def depth(request):
    count=0
    while isinstance(request.get("_reconcile_observation"),dict):
        count+=1
        request=request["_reconcile_observation"]
    return count

def size(request):
    return len(json.dumps(request,sort_keys=True,separators=(",",":")))

def initialize(monkeypatch, *, cumulative=17):
    engine=_db()
    schema=schema_for_engine(engine)
    _,order_id=_accepted_sell(engine,code=CODE,ordered_qty=17,pre_qty=17,
                              avg_price=68400,odno=ODNO,order_key="kr-json-replay")
    row={"pdno":CODE,"sll_buy_dvsn_cd":"01","ord_qty":"17","tot_ccld_qty":str(cumulative),
         "tot_ccld_amt":str(cumulative*68500),"avg_prvs":"68500","odno":ODNO,
         "ord_dt":"20261022","ord_tmd":"151810","ord_stat_cd":"FILLED" if cumulative==17 else "PARTIAL_FILLED",
         "market":"J","cncl_yn":"N"}
    kis=KISDailyReplay(row)
    monkeypatch.setattr(reconcile,"_execution_claim_integrity_reason",lambda *a,**k:None)
    ctx=RunContext(run_id=None,env="practice",strategy="pb1_pullback_close",
                   started_at=datetime(2026,10,22,15,18,tzinfo=ZoneInfo("Asia/Seoul")),dry_run=True)
    def run():
        return reconcile.reconcile_today(engine=engine,kis=kis,ctx=ctx,trade_date=DAY)
    def read():
        with engine.connect() as conn:
            order=dict(conn.execute(sa.select(schema.orders).where(schema.orders.c.order_id==order_id)).mappings().one())
            fills=[dict(r) for r in conn.execute(sa.select(schema.fills)).mappings()]
            pos=dict(conn.execute(sa.select(schema.positions)).mappings().one())
        return order,fills,pos
    assert run()["ok"]
    return engine,schema,order_id,kis,run,read

def test_native_filled_order_replay_keeps_request_identical(monkeypatch):
    engine,schema,order_id,kis,run,read=initialize(monkeypatch)
    before,fills_before,pos_before=read()
    for _ in range(3):
        assert run()["ok"]
    after,fills_after,pos_after=read()
    assert size(after["request_json"])==size(before["request_json"])
    assert after["request_json"]==before["request_json"]
    assert depth(after["request_json"])==1
    assert fills_after==fills_before
    assert pos_after["qty"]==pos_before["qty"]==0

def test_198_legacy_chain_200_replays_and_distinct_audit_preserved(monkeypatch):
    engine,schema,order_id,kis,run,read=initialize(monkeypatch)
    old,old_fills,old_pos=read()
    req=old["request_json"]
    current=req["_reconcile_observation"]
    flat={k:v for k,v in current.items() if k!="_reconcile_observation"}
    legacy=flat
    for _ in range(197):
        legacy={**flat,"_reconcile_observation":legacy}
    req={**req,"_reconcile_observation":legacy}
    assert depth(req)==198
    with engine.begin() as conn:
        conn.execute(sa.update(schema.orders).where(schema.orders.c.order_id==order_id).values(request_json=req))
    # Native replay once, then 199 repeats of the same canonical order upsert
    # with no real KIS or DB outside this isolated in-memory fixture.
    assert run()["ok"]
    now,_,_=read()
    assert now["request_json"]==req
    repo=OrdersRepo(engine)
    def repeat():
        current,_,_=read()
        incoming={**current["request_json"],"kis_row":dict(kis.row)}
        repo.upsert_reconciled_order(env="practice",run_id=None,strategy=current["strategy"],
            sid=current["sid"],mode=current["mode"],code=current["code"],market=current["market"],
            side=current["side"],ord_type=current["ord_type"],qty=current["qty"],
            limit_price=current["limit_price"],stage=current["stage"],client_order_key=current["client_order_key"],
            kis_odno=current["kis_odno"],status=current["status"],request_json=incoming,
            response_json=current["response_json"],submitted_at=current["submitted_at"],acked_at=current["acked_at"])
    for _ in range(199):
        repeat()
    after,fills_after,pos_after=read()
    assert after["request_json"]==req and size(after["request_json"])==size(req)
    assert fills_after==old_fills and pos_after["qty"]==old_pos["qty"]
    # Distinct original broker evidence must remain visible, never suppressed.
    kis.row["fixture_broker_note"]="new observation"
    repeat()
    changed,_,_=read()
    assert changed["request_json"]["_reconcile_observation"]["kis_row"]["fixture_broker_note"]=="new observation"
    assert changed["request_json"]["_reconcile_observation_legacy"]==legacy
    assert depth(changed["request_json"])==1
    assert "_reconcile_observation" not in changed["request_json"]["_reconcile_observation"]
    repeat()
    assert read()[0]["request_json"]==changed["request_json"]

def test_partial_to_full_new_broker_evidence_remains_visible(monkeypatch):
    engine,schema,order_id,kis,run,read=initialize(monkeypatch,cumulative=10)
    first,_,_=read()
    kis.row.update(tot_ccld_qty="17",tot_ccld_amt="1164500",ord_stat_cd="FILLED")
    assert run()["ok"]
    final,fills,pos=read()
    assert final["status"]=="FILLED" and final["response_json"]["confirmed_fill_qty"]==17
    assert final["request_json"]["_reconcile_observation"]["kis_row"]["tot_ccld_qty"]=="17"
    assert final["request_json"]["_reconcile_observation_history"][-1]==first["request_json"]["_reconcile_observation"]
    assert pos["qty"]==0 and sum(int(f["qty"]) for f in fills)==17

def test_200_native_filled_reconcile_replays(monkeypatch):
    engine,schema,order_id,kis,run,read=initialize(monkeypatch)
    before,old_fills,old_pos=read()
    for _ in range(200):
        result=run()
        assert result["ok"] and result["fills"]==0
    after,fills,pos=read()
    assert depth(after["request_json"])==1
    assert size(after["request_json"])==size(before["request_json"])
    assert after["request_json"]==before["request_json"]
    assert fills==old_fills and pos["qty"]==old_pos["qty"]==0

def test_partial_cancel_preserves_fills_and_audit(monkeypatch):
    engine,schema,order_id,kis,run,read=initialize(monkeypatch,cumulative=10)
    first,old_fills,old_pos=read()
    # Native CCLD with a nonzero partial fill may retain PARTIAL_FILLED
    # when cancel proof is insufficient. Compare the existing policy,
    # not an invented terminal transition.
    kis.row.update(ord_stat_cd="CANCELLED",cncl_yn="Y")
    monkeypatch.setenv("KR_RECONCILE_FLAT_OBSERVATION","0")
    _,_,_,baseline_kis,baseline_run,baseline_read=initialize(monkeypatch,cumulative=10)
    baseline_kis.row.update(ord_stat_cd="CANCELLED",cncl_yn="Y")
    assert baseline_run()["ok"]
    baseline=baseline_read()[0]["status"]
    monkeypatch.setenv("KR_RECONCILE_FLAT_OBSERVATION","1")
    assert run()["ok"]
    final,fills,pos=read()
    assert final["status"]==baseline
    assert sum(int(f["qty"]) for f in fills)==10 and pos["qty"]==old_pos["qty"]==7
    assert final["request_json"]["_reconcile_observation"]["kis_row"]["ord_stat_cd"]=="CANCELLED"
    assert final["request_json"]["_reconcile_observation_history"][-1]==first["request_json"]["_reconcile_observation"]
    assert run()["ok"] and read()[0]["request_json"]==final["request_json"]

def test_unproven_source_or_different_audit_never_discarded(monkeypatch):
    from trader.kr.reconcile_order_noop import merge_native_reconcile_observation
    engine,schema,order_id,kis,run,read=initialize(monkeypatch)
    old,_,_=read()
    request={**old["request_json"],"kis_row":dict(kis.row)}
    assert merge_native_reconcile_observation(persisted=old,request=request,response=old["response_json"])==old["request_json"]
    assert merge_native_reconcile_observation(persisted=old,request=request,response={**old["response_json"],"source_order_id":"foreign"}) is None
    assert merge_native_reconcile_observation(persisted=old,request={**request,"_reconcile_observation":{"foreign":True}},response=old["response_json"]) is None
    assert merge_native_reconcile_observation(persisted=old,request={**request,"kis_row":{**kis.row,"odno":"9999"}},response=old["response_json"]) is None
    for field,value in (("pdno","999999"),("sll_buy_dvsn_cd","02")):
        assert merge_native_reconcile_observation(persisted=old,request={**request,"kis_row":{**kis.row,field:value}},response=old["response_json"]) is None

def test_rollback_can_restore_prior_behavior(monkeypatch):
    engine,schema,order_id,kis,run,read=initialize(monkeypatch)
    before,_,_=read()
    monkeypatch.setenv("KR_RECONCILE_FLAT_OBSERVATION","0")
    assert run()["ok"]
    after,_,_=read()
    assert depth(after["request_json"])==depth(before["request_json"])+1

def test_buy_payload_preserves_original_entry_contract_and_broker_corrections():
    from trader.kr.reconcile_order_noop import merge_native_reconcile_observation
    broker={"pdno":"000001","odno":"0000123","sll_buy_dvsn_cd":"02","tot_ccld_qty":"5","ord_stat_cd":"FILLED"}
    intent={"enforce_entry_contract":True,"entry_exit_plan":{"stop":97},"entry_contract_sha256":"fixture-sha",
            "strategy_owner":"KR_STANDARD","position_lifecycle_id":"fixture-cycle"}
    prior={**intent,"kis_row":broker}
    current={**intent,"_reconcile_observation":prior}
    order={"order_id":"fixture-buy-id","client_order_key":"fixture-buy-key","kis_odno":"123",
           "code":"000001","side":"BUY","request_json":current}
    response={"source_order_id":"fixture-buy-id","source_client_order_key":"fixture-buy-key"}
    assert merge_native_reconcile_observation(persisted=order,request={**current,"kis_row":broker},response=response)==current
    corrected={**broker,"tot_ccld_qty":"6"}
    new=merge_native_reconcile_observation(persisted=order,request={**current,"kis_row":corrected},response=response)
    assert new["_reconcile_observation_history"]==[prior]
    assert new["_reconcile_observation"]["kis_row"]==corrected
    assert {k:new[k] for k in intent}==intent
    latest={**order,"request_json":new}
    assert merge_native_reconcile_observation(persisted=latest,request={**new,"kis_row":corrected},response=response)==new
