"""Synthetic source bundle only. No external DB, broker or submit operation."""
from copy import deepcopy

import pytest

from scripts.kr_historical_sell_identity_preview import preview


def bundle():
    order={"order_id":"fixture-original", "client_order_key":"fixture-attempt",
           "account_key":"practice:fixture:01","trading_epoch_id":"epoch",
           "portfolio_epoch_id":"portfolio","position_cycle_id":"cycle",
           "strategy":"pb1_pullback_close","code":"123456","side":"SELL",
           "env":"practice","status":"UNRESOLVED_ACK","qty":17,"ord_type":"MARKET",
           "submitted_at":"2026-10-22T11:20:01+09:00"}
    ack={**order,"source":"ORIGINAL_SUBMIT_RECEIPT",
         "received_at":"2026-10-22T11:20:04+09:00",
         "response":{"rt_cd":"0","output":{"ODNO":"0000000042"}}}
    row={"odno":"0000000042","pdno":"123456","sll_buy_dvsn_cd":"01",
         "ord_dt":"20261022","ord_tmd":"112002","ord_dvsn_cd":"01",
         "ord_qty":"17","tot_ccld_qty":"17","tot_ccld_amt":"170000",
         "avg_prvs":"10000","rmn_qty":"0","cncl_cfrm_qty":"0","rjct_qty":"0"}
    archive={"account_key":order["account_key"],"trading_epoch_id":"epoch",
             "trade_date":"2026-10-22","order_amend_cancel_history_complete":True,
             "order_amend_cancel_history":[],
             "pages":[{"request_cursor":["",""],"response":{"rt_cd":"0",
                        "output1":[{**row,"odno":"0000000043"}],
                        "_response_meta":{"tr_cont":"F"},"ctx_area_fk100":"NEXT",
                        "ctx_area_nk100":"NEXT2"}},
                      {"request_cursor":["NEXT","NEXT2"],"response":{"rt_cd":"0",
                       "output1":[row],"_response_meta":{"tr_cont":"D"}}}]}
    return {"original_order":order,"retained_ack":ack,"original_day_archive":archive}


def test_exact_linked_ack_all_pages_candidate_only_and_repeat_unchanged():
    b=bundle()
    before=deepcopy(b)
    result=preview(b)
    assert result["state"]=="ORIGINAL_IDENTITY_AND_NATIVE_ECONOMICS_CANDIDATE",result
    assert result["native_confirmed_qty"]==17
    assert result["native_notional_krw"]=="170000"
    assert result["proposed_position"] is None and result["proposed_pnl"] is None
    assert result["recovery_authorized"] is False and result["resend_authorized"] is False
    assert b==before and preview(b)==result


@pytest.mark.parametrize("change",["missing_ack","different_key","different_account","different_cycle",
    "incomplete_pages","bad_cursor","zero_matches","duplicate_id","wrong_type","wrong_time",
    "wrong_qty","wrong_date","wrong_side","amendment","incomplete_history","live_remainder",
    "partial","synthetic"])
def test_incomplete_ambiguous_or_conflicting_original_evidence_stays_blocked(change):
    b=bundle(); a=b["original_day_archive"]; row=a["pages"][-1]["response"]["output1"][0]
    if change=="missing_ack": del b["retained_ack"]
    elif change=="different_key": b["retained_ack"]["client_order_key"]="other"
    elif change=="different_account": a["account_key"]="other"
    elif change=="different_cycle": b["retained_ack"]["position_cycle_id"]="other"
    elif change=="incomplete_pages": a["pages"].pop()
    elif change=="bad_cursor": a["pages"][-1]["request_cursor"]=["wrong","wrong"]
    elif change=="zero_matches": a["pages"][-1]["response"]["output1"]=[]
    elif change=="duplicate_id": a["pages"][-1]["response"]["output1"].append(deepcopy(row))
    elif change=="wrong_type": row["ord_dvsn_cd"]="00"
    elif change=="wrong_time": row["ord_tmd"]="112009"
    elif change=="wrong_qty": row["ord_qty"]="18"
    elif change=="wrong_date": row["ord_dt"]="20261023"
    elif change=="wrong_side": row["sll_buy_dvsn_cd"]="02"
    elif change=="amendment": a["order_amend_cancel_history"]=[{"original_order_no":"0000000042"}]
    elif change=="incomplete_history": a["order_amend_cancel_history_complete"]=False
    elif change=="live_remainder": row["rmn_qty"]="1"
    elif change=="partial": row.update(tot_ccld_qty="14",tot_ccld_amt="140000",cncl_cfrm_qty="3")
    elif change=="synthetic": a["pages"][0]["response"]["_stub"]=True
    result=preview(b)
    assert result["state"]=="EVIDENCE_INSUFFICIENT",result
    assert result["proposed_db_change"] is None
    assert not result["resend_authorized"] and not result["recovery_authorized"]


def test_zero_fill_requires_native_terminal_cancellation_not_empty_page():
    b=bundle(); row=b["original_day_archive"]["pages"][-1]["response"]["output1"][0]
    row.update(tot_ccld_qty="0",tot_ccld_amt="0",avg_prvs="0",cncl_cfrm_qty="17",cncl_yn="N")
    result=preview(b)
    assert result["state"]=="ORIGINAL_IDENTITY_AND_NATIVE_ECONOMICS_CANDIDATE",result
    assert result["native_confirmed_qty"]==0 and not result["recovery_authorized"]
    row["cncl_cfrm_qty"]="0"
    assert preview(b)["state"]=="EVIDENCE_INSUFFICIENT"


@pytest.mark.parametrize("original_cycle",["cycle-1","different-cycle"])
def test_actual_tp_fence_blocks_same_symbol_even_other_cycle(monkeypatch,original_cycle):
    import sqlalchemy as sa
    from trader.kr import us_profit_execution_router as router
    from trader.db.schema import schema_for_engine
    from tests.kr.test_kr_us_profit_active_router_20261111 import setup_contract, FakeKis, FakeBalance
    real_fence=router.has_unresolved_kr_sell_orders
    pos=setup_contract(monkeypatch,code="123456")
    monkeypatch.setattr(router,"has_unresolved_kr_sell_orders",real_fence)
    pos.update(kis_qty=18,qty=18,orderable_qty=18)
    engine=sa.create_engine("sqlite://")
    schema=schema_for_engine(engine);schema.metadata.create_all(engine)
    with engine.begin() as conn:
        conn.execute(schema.orders.insert().values(order_id="fixture",client_order_key="fixture",
            env="practice",trading_epoch_id="epoch-1",strategy="pb1_pullback_close",
            code="123456",side="SELL",qty=17,status="UNRESOLVED_ACK",
            position_cycle_id=original_cycle,sid=1,mode=1,ord_type="MARKET",market="KRX"))
    result=router.evaluate_active_kr_tp(position=pos,engine=engine,
        kis=FakeKis(code="123456"),env="practice",code="123456",
        balance_snapshot=FakeBalance(broker_qty=18,broker_orderable=18))
    assert result["action"]=="BLOCK" and "UNRESOLVED_SELL_OR_ACK" in result["reason"],result
    assert not real_fence(engine=engine,env="practice",code="012750",trading_epoch_id="epoch-1")


def test_hard_stop_claim_fences_same_lifecycle_not_unrelated_lifecycle():
    """Claim-layer distinction only; claim is not broker order authorization."""
    from datetime import date
    import sqlalchemy as sa
    from trader.execution_claims import DurableExecutionClaimRepo,build_execution_claim_tables
    from trader.execution_state import SemanticActionIdentity
    engine=sa.create_engine("sqlite://")
    metadata=sa.MetaData()
    actions,attempts=build_execution_claim_tables(metadata,"execution_claims","execution_attempts")
    metadata.create_all(engine)
    repo=DurableExecutionClaimRepo(engine,actions,attempts)
    def ident(cycle,action,when):
        return SemanticActionIdentity("practice","fixture-account","KR","epoch","PB1",cycle,action,when)
    old=ident("same-cycle","SELL:STOP:SOFT_PARTIAL",date(2026,10,22))
    claim=repo.acquire(old,attempt_id="fixture-old-attempt",requested_qty=17,
                       client_order_key="fixture-old",fresh_validation=True)
    assert claim.acquired
    repo.record_observation(old,attempt_id="fixture-old-attempt",state="UNRESOLVED",
                            cumulative_filled_qty=None,authoritative=False)
    repo=DurableExecutionClaimRepo(engine,actions,attempts)  # restart
    blocked=repo.acquire(ident("same-cycle","SELL:HARD_STOP:FULL_EXIT",date(2026,10,30)),
            attempt_id="fixture-stop",requested_qty=18,fresh_validation=True)
    assert not blocked.acquired and blocked.reason=="unresolved_lifecycle_action"
    other=repo.acquire(ident("other-cycle","SELL:HARD_STOP:FULL_EXIT",date(2026,10,30)),
            attempt_id="fixture-other",requested_qty=18,fresh_validation=True)
    assert other.acquired  # layer isolated; final KIS/balance/order checks remain


def test_preview_does_not_change_existing_cross_day_recovery_queue():
    from datetime import date
    from trader.kr.cross_day_sell_auto_reconcile import classify_pending_historical_sells
    b=bundle()
    original=b["original_order"]
    assert preview(b)["state"]=="ORIGINAL_IDENTITY_AND_NATIVE_ECONOMICS_CANDIDATE"
    selected,blocked=classify_pending_historical_sells([original],today=date(2026,10,30),epoch_id="epoch")
    assert selected==[]
    assert blocked==[{"order_id":"fixture-original","reason":"ORIGINAL_SELL_IDENTITY_OR_QTY_INVALID"}]
    assert original.get("kis_odno") is None and original["status"]=="UNRESOLVED_ACK"


def test_canonical_linked_sell_replay_preserves_residual_quantity_after_failure(monkeypatch):
    """Known ACK fixture, separate from unknown-ACK preview; no new writer."""
    from datetime import date,datetime
    from zoneinfo import ZoneInfo
    import sqlalchemy as sa
    import trader.reconcile_kis as rk
    from trader.db.repos import OrdersRepo,PositionsRepo
    from trader.db.schema import schema_for_engine
    from trader.run_context import RunContext
    from tests.kr.test_kr_20261006_execution_convergence import _db
    from tests.kr.test_kr_pr249_kis_stub_end_to_end import KISDailyReplay,_accepted_sell
    engine=_db()
    pos,oid=_accepted_sell(engine,code="123456",ordered_qty=17,pre_qty=35,avg_price=9000,
                           odno="0000000042",order_key="fixture-native-accepted")
    schema=schema_for_engine(engine)
    kis=KISDailyReplay({"pdno":"123456","sll_buy_dvsn_cd":"01","ord_qty":"17",
        "tot_ccld_qty":"17","tot_ccld_amt":"170000","avg_prvs":"10000","odno":"0000000042",
        "ord_dt":"20261022","ord_tmd":"151810","ord_stat_cd":"FILLED","market":"J"})
    ctx=RunContext(run_id=None,env="practice",strategy="pb1_pullback_close",
        started_at=datetime(2026,10,22,15,18,tzinfo=ZoneInfo("Asia/Seoul")),dry_run=True)
    orders=OrdersRepo(engine)
    _,claim=orders.claim_execution_action(env="practice",market="KR",strategy_owner="PB1",
        lifecycle_id=str(pos["position_cycle_id"]),action="SELL:EXIT_DAY:FULL_EXIT",
        trade_date=date(2026,10,22),attempt_id="fixture-native-claim",requested_qty=17,
        client_order_key="fixture-native-accepted",fresh_validation=True)
    assert claim.acquired
    orders.record_execution_claim_for_order("fixture-native-accepted",state="ACKED",
        cumulative_filled_qty=None,authoritative=False)
    def snapshot():
        with engine.connect() as conn:
            order=conn.execute(sa.select(schema.orders).where(
                schema.orders.c.order_id==oid)).mappings().one()
            fills=conn.execute(sa.select(schema.fills).where(schema.fills.c.order_id==oid)).mappings().all()
            position=conn.execute(sa.select(schema.positions).where(
                schema.positions.c.position_cycle_id==str(pos["position_cycle_id"]))).mappings().one()
            claim=conn.execute(sa.select(schema.execution_claims)).mappings().one()
            return (order["status"],[(f["qty"],f["price"]) for f in fills],
                    position["qty"],float(position["realized_pnl"]),
                    claim["action_state"],claim["cumulative_filled_qty"])
    before=snapshot()
    def failure(*a,**k):
        raise RuntimeError("fixture write failure")
    with monkeypatch.context() as m:
        m.setattr(OrdersRepo,"upsert_reconciled_order",failure)
        with pytest.raises(RuntimeError,match="fixture write failure"):
            rk.reconcile_today(engine=engine,kis=kis,ctx=ctx,trade_date=date(2026,10,22))
    assert snapshot()==before
    rk.reconcile_today(engine=engine,kis=kis,ctx=ctx,trade_date=date(2026,10,22))
    after=snapshot()
    assert after==("FILLED",[(17,10000)],18,17000,"SATISFIED",17)
    rk.reconcile_today(engine=engine,kis=kis,ctx=ctx,trade_date=date(2026,10,22))
    assert snapshot()==after
