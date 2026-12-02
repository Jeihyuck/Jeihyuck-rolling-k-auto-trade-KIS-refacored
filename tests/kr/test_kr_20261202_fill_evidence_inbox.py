from contextlib import closing
from datetime import date, datetime
from types import SimpleNamespace
from zoneinfo import ZoneInfo
import pytest

from trader.kr.fill_evidence_inbox import (connect, enqueue, inbox_path, native_economics,
    native_identity, pending, mark_committed, scope_key)

DAY=date(2026,12,2)
SCOPE=SimpleNamespace(env="practice",account_key="practice:12345678:01",trading_epoch_id="epoch")
ORDER={"env":"practice","strategy":"pb1_pullback_close","code":"108490","side":"BUY",
       "trading_epoch_id":"epoch","order_id":"id","position_cycle_id":"cycle","portfolio_epoch_id":"portfolio",
       "client_order_key":"key","kis_odno":"0000000042","qty":7,
       "created_at":datetime(2026,12,2,10,tzinfo=ZoneInfo("Asia/Seoul"))}
ROW={"pdno":"108490","ord_dt":"20261202","sll_buy_dvsn_cd":"02","odno":"0000000042",
     "ord_qty":"7","tot_ccld_qty":"2","tot_ccld_amt":"600000","avg_prvs":"300000"}


def test_durable_duplicate_partial_restart_and_commit(tmp_path):
    identity=native_identity(ORDER,SCOPE,DAY)
    path=inbox_path(SCOPE,DAY,tmp_path/"private")
    response={"rt_cd":"0","output1":[ROW]}
    with closing(connect(path)) as db:
        assert enqueue(db,identity=identity,response=response)==1
        assert enqueue(db,identity=identity,response=response)==0
        assert enqueue(db,identity=identity,response={"rt_cd":"0","output1":[{**ROW,"tot_ccld_qty":"3","tot_ccld_amt":"900000"}]})==1
    with closing(connect(path)) as db:
        rows=pending(db,scope_key(SCOPE,DAY))
        assert len(rows)==2 and rows[0][1]==identity
        mark_committed(db,rows[0][0],identity["scope"],rows[0][3])
    with closing(connect(path)) as db:
        assert len(pending(db,identity["scope"]))==1
        with pytest.raises(RuntimeError,match="INTEGRITY"):
            pending(db,"wrong")
        with db:
            db.execute("UPDATE evidence SET raw='{}' WHERE state='PENDING'")
        with pytest.raises(RuntimeError,match="INTEGRITY"):
            pending(db,identity["scope"])


@pytest.mark.parametrize("change", [{"pdno":"122630"},{"ord_dt":"20261201"},{"odno":"43"},
    {"tot_ccld_qty":"8"},{"tot_ccld_qty":"2.5"},{"tot_ccld_amt":"0"},{"avg_prvs":"NaN"},
    {"sll_buy_dvsn_cd":"01"},{"ccld_no":"123"},{"synthetic":True}])
def test_wrong_native_evidence_never_enqueued(change):
    assert native_economics({**ROW,**change},native_identity(ORDER,SCOPE,DAY)) is None


def test_stub_and_cross_owner(tmp_path):
    for change in ({"code":"122630"},{"trading_epoch_id":"other"},{"strategy":"other"},{"env":"real"}):
        with pytest.raises(ValueError):
            native_identity({**ORDER,**change},SCOPE,DAY)
    with closing(connect(inbox_path(SCOPE,DAY,tmp_path/"private"))) as db:
        for flag in ("_diag_stub","_stub","_kis_disabled"):
            assert enqueue(db,identity=native_identity(ORDER,SCOPE,DAY),
                           response={"rt_cd":"0","output1":[ROW],flag:True})==0


def test_pending_wake_is_readonly_and_deduped(tmp_path):
    from trader.kr.fill_evidence_inbox import pending_wake
    identity=native_identity(ORDER,SCOPE,DAY)
    path=inbox_path(SCOPE,DAY,tmp_path/"private")
    seen=set()
    assert pending_wake(path,identity["scope"],seen) is None
    assert not path.exists()
    with closing(connect(path)) as db:
        enqueue(db,identity=identity,response={"rt_cd":"0","output1":[ROW]})
    assert pending_wake(path,identity["scope"],seen)=={"kind":"KR_FILL_EVIDENCE_PENDING","code":"108490","is_order_authorization":False}
    assert pending_wake(path,identity["scope"],seen) is None
    with closing(connect(path)) as db:
        assert len(pending(db,identity["scope"]))==1


def test_invalid_execution_timestamp_is_not_actual_fill_time():
    from trader.reconcile_kis import _parse_execution_time_with_source
    row={"ord_dt":"20261202","ord_tmd":"101500","ccld_tmd":"999999"}
    at, source=_parse_execution_time_with_source(row)
    assert source=="ORDER_TIME_PROXY" and at.hour==10 and at.minute==15
    at, source=_parse_execution_time_with_source({**row,"ccld_tmd":"101501"})
    assert source=="KIS_EXECUTION_TIMESTAMP" and at.second==1


def test_claim_lifecycle_uses_actual_pb1_entry_generation_and_sell_cycle():
    from trader.kr.fill_evidence_inbox import claim_lifecycle
    order={**ORDER,"stage":"PB1-AM","market":"KOSDAQ","mode":1}
    assert claim_lifecycle(order)=="PB1_ENTRY:pb1_pullback_close:KOSDAQ:1:108490"
    assert claim_lifecycle({**order,"request_json":{"entry_meta":{"position_lifecycle_id":"entry-identity"}}})=="entry-identity"
    assert claim_lifecycle({**order,"request_json":{"features":{"position_lifecycle_id":"feature-identity"}}})=="feature-identity"
    assert claim_lifecycle({**order,"stage":"PB1-ADD"})=="cycle"
    assert claim_lifecycle({**order,"side":"SELL","request_json":{"position_lifecycle_id":"sell-identity"}})=="sell-identity"
