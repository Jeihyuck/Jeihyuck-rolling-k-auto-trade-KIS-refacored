"""Actual original DA #257 independent run/tick durable state, SQLite fake KIS."""
from tests.kr.test_kr257_paper_stop36_e2e import _setup,_tick,_stored,_order
from tests.kr.test_pr144_pb1_ambiguous_order_paths import RetryableSellKis,_new_db
from trader.db.repos import OrdersRepo,PositionsRepo
from trader.reconcile_kis import _project_pb1_exit_stage_truth
import json

def test_actual_independent_round_and_reset(monkeypatch):
    db=_new_db();kis=RetryableSellKis()
    monkeypatch.setattr("trader.kr.us_profit_execution_router.evaluate_active_kr_tp",
        lambda **kw:{"action":"HOLD","reason":"TP_THRESHOLD_NOT_MET"})
    try:
        engine,pos=_setup(monkeypatch,db,kis,mark=97.0)
        for run,mark,n in (("original-round-1",97.,1),("original-round-1",97.,1),
                           ("original-recovered",98.,0),("original-after-recovery",97.,1)):
            engine.run_id=run;engine._resolve_price_with_fallback=lambda *_a,**_kw:(mark,"test")
            result=_tick(engine,pos,mark=mark);observed=_stored(db,pos)["position_meta"]
            assert result.get("submitted",0)==0 and kis.sell_quantities==[]
            assert observed["kr_paper_stop36_breach_ticks"]==n and observed["kr_paper_stop36_last_tick"]==run
            assert not observed.get("kr_paper_stop36_soft_done")
            # Actual durable original store, not a supplied synthetic counter.
            pos["position_meta"]=dict(observed)
            print("DA_KR_SOFT_OBS "+json.dumps(dict(round=run,mark=mark,count=n,fake=0,durable=True)),flush=True)
        engine.run_id="original-round-2";engine._resolve_price_with_fallback=lambda *_a,**_kw:(97.,"test")
        result=_tick(engine,pos,mark=97.)
        assert result.get("submitted")==1 and result["decision_reason"]=="KR_PB1_SOFT_STOP_3PCT"
        assert kis.sell_quantities==[10];order=_order(db)
        assert not _stored(db,pos)["position_meta"].get("kr_paper_stop36_soft_done")
        orders=OrdersRepo(db)
        for qty,kind,done in ((4,"PARTIALLY_FILLED",False),(10,"FILLED",True)):
            orders.record_execution_claim_for_order(order["client_order_key"],state=kind,cumulative_filled_qty=qty,authoritative=True)
            _project_pb1_exit_stage_truth(orders_repo=orders,positions_repo=PositionsRepo(db),env="practice",code="123450",
                strategy="pb1_pullback_close",source_order=order,request_json=order["request_json"])
            assert bool(_stored(db,pos)["position_meta"].get("kr_paper_stop36_soft_done")) is done
        print("DA_KR_SOFT_STATE "+json.dumps(dict(half=10,fake=1,partial_not_done=True,full_done=True,exact_durable=True,order_authority=False)),flush=True)
    finally:db.dispose()
