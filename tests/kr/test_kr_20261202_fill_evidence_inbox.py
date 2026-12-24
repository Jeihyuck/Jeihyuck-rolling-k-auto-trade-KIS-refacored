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
    seen={}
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


def test_replay_retry_preserves_order_fifo_without_blocking_other_orders(tmp_path):
    from datetime import timedelta, timezone
    from trader.kr.fill_evidence_inbox import defer_replay
    identity=native_identity(ORDER,SCOPE,DAY)
    other=native_identity({**ORDER,"order_id":"id2","client_order_key":"key2",
        "kis_odno":"0000000043","position_cycle_id":"cycle2"},SCOPE,DAY)
    path=inbox_path(SCOPE,DAY,tmp_path/"private")
    at=datetime(2026,12,2,1,0,tzinfo=timezone.utc)
    with closing(connect(path)) as db:
        enqueue(db,identity=identity,response={"rt_cd":"0","output1":[ROW]},received=at)
        enqueue(db,identity=identity,response={"rt_cd":"0","output1":[
            {**ROW,"tot_ccld_qty":"3","tot_ccld_amt":"900000"}]},received=at+timedelta(seconds=1))
        enqueue(db,identity=other,response={"rt_cd":"0","output1":[
            {**ROW,"odno":"0000000043"}]},received=at+timedelta(seconds=2))
        ready=at+timedelta(seconds=3)
        selected=pending(db,identity["scope"],ready_at=ready)
        assert [row[1]["order_id"] for row in selected]==["id","id2"]
        first,second=selected
        defer_replay(db,first[0],identity["scope"],now=ready)
        assert [row[1]["order_id"] for row in pending(db,identity["scope"],ready_at=ready)]==["id2"]
        mark_committed(db,second[0],identity["scope"],second[3])
    # Retry metadata survives restart; first order's next cumulative row
    # cannot overtake the unresolved first row.
    with closing(connect(path)) as db:
        assert pending(db,identity["scope"],ready_at=ready)==[]
        selected=pending(db,identity["scope"],ready_at=ready+timedelta(seconds=5))
        assert len(selected)==1 and selected[0][0]==first[0]
        mark_committed(db,first[0],identity["scope"],first[3])
        selected=pending(db,identity["scope"],ready_at=ready+timedelta(seconds=5))
        assert len(selected)==1 and selected[0][2]["tot_ccld_qty"]=="3"


def test_collector_round_robin_does_not_starve_order_33_or_older():
    from trader.kr.independent_fill_collector import next_target
    rows=[{**ORDER,"order_id":f"{i:03d}","client_order_key":f"k{i}",
           "kis_odno":str(i+1)} for i in range(70)]
    # One completely invalid page must not trap the scan.
    for row in rows[:32]:
        row["qty"]=-1
    def page(engine,scope,day,*,after=None):
        return [r for r in rows if after is None or r["order_id"]>after][:32]
    cursor=None
    target,cursor=next_target(None,SCOPE,DAY,after=cursor,read_page=page)
    assert target is None and cursor=="031"
    visited=[]
    for _ in range(38):
        target,cursor=next_target(None,SCOPE,DAY,after=cursor,read_page=page)
        visited.append(target["order_id"])
    assert visited==[f"{i:03d}" for i in range(32,70)]
    target,cursor=next_target(None,SCOPE,DAY,after=cursor,read_page=page)
    assert target is None and cursor=="031"


def test_collector_keyset_survives_order_completion_and_new_orders():
    from trader.kr.independent_fill_collector import next_target
    rows=[{**ORDER,"order_id":i,"client_order_key":"key"+i,"kis_odno":str(n)}
          for n,i in enumerate(("a","b","c"),start=1)]
    def page(engine,scope,day,*,after=None):
        return [r for r in rows if after is None or r["order_id"]>after][:32]
    target,cursor=next_target(None,SCOPE,DAY,read_page=page)
    assert target["order_id"]=="a"
    rows.pop(0)  # prior order becomes terminal
    rows.insert(0,{**ORDER,"order_id":"0","client_order_key":"key0","kis_odno":"4"})
    for expected in ("b","c","0"):
        target,cursor=next_target(None,SCOPE,DAY,after=cursor,read_page=page)
        assert target["order_id"]==expected


def test_collector_query_excludes_wrong_day_and_owner(tmp_path):
    import sqlalchemy as sa
    from datetime import timedelta
    from trader.db.schema import schema_for_engine
    from trader.kr.independent_fill_collector import read_target_page
    engine=sa.create_engine("sqlite:///:memory:")
    schema=schema_for_engine(engine); schema.metadata.create_all(engine)
    at=ORDER["created_at"]
    with engine.begin() as conn:
        conn.execute(sa.insert(schema.trading_epochs).values(
            trading_epoch_id="epoch",env="practice",account_id=SCOPE.account_key,
            status="ACTIVE",reason="TEST_COLLECTOR"))
        conn.execute(sa.insert(schema.portfolio_epochs).values(
            portfolio_epoch_id="portfolio",trading_epoch_id="epoch",env="practice",
            account_id=SCOPE.account_key,sid=1,mode=1,strategy="pb1_pullback_close",status="ACTIVE"))
        for i in range(40):
            conn.execute(sa.insert(schema.orders).values(
                **{**ORDER,"order_id":f"{i:03d}","client_order_key":f"k{i}","kis_odno":str(i+1)},
                sid=1,mode=1,ord_type="LIMIT",status="ACKED"))
        for i,override in enumerate(({"created_at":at+timedelta(days=1)},
            {"code":"122630"},{"status":"FILLED"},{"side":"SELL","trading_epoch_id":"other"},
            {"strategy":"other"},{"submitted_at":at-timedelta(days=1)}),start=40):
            values={**ORDER,"order_id":f"{i:03d}","client_order_key":f"k{i}",
                    "kis_odno":str(i+1),"sid":1,"mode":1,"ord_type":"LIMIT","status":"ACKED",
                    **override}
            conn.execute(sa.insert(schema.orders).values(**values))
    first=read_target_page(engine,SCOPE,DAY)
    assert len(first)==32 and first[0]["order_id"]=="000"
    second=read_target_page(engine,SCOPE,DAY,after=first[-1]["order_id"])
    assert [r["order_id"] for r in second]==[f"{i:03d}" for i in range(32,40)]
    assert read_target_page(engine,SCOPE,DAY,after="039")==[]


def test_zero_fill_day_sell_cancellation_only_exact_frozen_contract(tmp_path):
    from trader.kr.day_trade_v2 import freeze_plan
    sell={**ORDER,"side":"SELL","request_json":{
        "strategy_owner":"KR_STANDARD","entry_exit_plan":freeze_plan({"trade_horizon":"DAY_TRADE"})}}
    ident=native_identity(sell,SCOPE,DAY)
    raw={**ROW,"sll_buy_dvsn_cd":"01","tot_ccld_qty":"0","tot_ccld_amt":"0",
         "avg_prvs":"0","cncl_yn":"N","cncl_cfrm_qty":"7","rjct_qty":"0","rmn_qty":"0"}
    assert ident["day_v2_cancel"] is True
    assert native_economics(raw,ident)==(0,0)
    assert native_economics(raw,native_identity({**sell,"request_json":{}},SCOPE,DAY)) is None
    for change in ({"cncl_cfrm_qty":"6"},{"rmn_qty":"1"},{"rjct_qty":"1"},
                   {"tot_ccld_amt":"1"},{"ord_dt":"20261201"},{"odno":"43"},
                   {"synthetic":True},{"sll_buy_dvsn_cd":"02"}):
        assert native_economics({**raw,**change},ident) is None
    with closing(connect(inbox_path(SCOPE,DAY,tmp_path/"private"))) as db:
        assert enqueue(db,identity=ident,response={"rt_cd":"0","output1":[raw]})==1
        assert enqueue(db,identity=ident,response={"rt_cd":"0","output1":[raw]})==0
        assert pending(db,ident["scope"])[0][2]==raw


@pytest.mark.parametrize("owner", ["PB1","KR_STANDARD"])
def test_native_cancel_uses_persisted_pb1_owner(owner):
    from trader.kr.day_trade_cancel import is_day_v2_sell
    from trader.kr.day_trade_v2 import freeze_plan
    request={"strategy_owner":owner,
             "entry_exit_plan":freeze_plan({"trade_horizon":"DAY_TRADE"})}
    sell={**ORDER,"side":"SELL","request_json":request}
    assert is_day_v2_sell(sell,request)
    assert native_identity(sell,SCOPE,DAY)["day_v2_cancel"] is True
    for foreign in ("KR_INFINITE","US_STANDARD","UNKNOWN",""):
        wrong={**request,"strategy_owner":foreign}
        assert not is_day_v2_sell(sell,wrong)
    assert not is_day_v2_sell({**sell,"code":"122630"},request)
    assert not is_day_v2_sell({**sell,"env":"real"},request)


@pytest.fixture
def wake_clock(monkeypatch):
    from datetime import timedelta, timezone
    from trader.kr import fill_evidence_inbox as inbox
    class Clock(datetime):
        at=datetime(2026,12,2,1,tzinfo=timezone.utc)
        @classmethod
        def now(cls,tz=None):
            return cls.at.astimezone(tz) if tz is not None else cls.at.replace(tzinfo=None)
    monkeypatch.setattr(inbox,"datetime",Clock)
    return Clock


def test_wake_rearms_only_when_durable_retry_due(tmp_path,wake_clock):
    from datetime import timedelta
    from trader.kr.fill_evidence_inbox import pending_wake, defer_replay
    identity=native_identity(ORDER,SCOPE,DAY); key=identity["scope"]
    path=inbox_path(SCOPE,DAY,tmp_path/"private")
    seen={}
    with closing(connect(path)) as db:
        enqueue(db,identity=identity,response={"rt_cd":"0","output1":[ROW]})
        assert pending_wake(path,key,seen) is not None
        digest=pending(db,key)[0][0]
        defer_replay(db,digest,key,now=wake_clock.at)
        assert pending_wake(path,key,seen) is None
        wake_clock.at+=timedelta(seconds=4)
        assert pending_wake(path,key,seen) is None
        wake_clock.at+=timedelta(seconds=1)
        assert pending_wake(path,key,seen)=={"kind":"KR_FILL_EVIDENCE_PENDING","code":"108490","is_order_authorization":False}
        assert pending_wake(path,key,seen) is None
        row=pending(db,key,ready_at=wake_clock.at)[0]
        mark_committed(db,digest,key,row[3])
        wake_clock.at+=timedelta(seconds=35)
        assert pending_wake(path,key,seen) is None


def test_wake_does_not_skip_ready_unrelated_identity(tmp_path,wake_clock):
    from trader.kr.fill_evidence_inbox import pending_wake, defer_replay
    path=inbox_path(SCOPE,DAY,tmp_path/"private"); key=scope_key(SCOPE,DAY)
    seen={}
    with closing(connect(path)) as db:
        for i in range(17):
            code=f"{108490+i:06d}"
            identity=native_identity({**ORDER,"order_id":str(i),"client_order_key":str(i),
                "code":code,"kis_odno":str(100+i)},SCOPE,DAY)
            enqueue(db,identity=identity,response={"rt_cd":"0","output1":[
                {**ROW,"pdno":code,"odno":str(100+i)}]})
        for digest,*_ in pending(db,key,limit=16):
            defer_replay(db,digest,key,now=wake_clock.at)
        assert pending_wake(path,key,seen)=={"kind":"KR_FILL_EVIDENCE_PENDING","code":"108506","is_order_authorization":False}
        assert pending_wake(path,key,seen) is None


def test_lost_wake_is_bounded_and_restart_rearms(tmp_path,wake_clock):
    from datetime import timedelta
    from trader.kr.fill_evidence_inbox import pending_wake
    identity=native_identity(ORDER,SCOPE,DAY); key=identity["scope"]
    path=inbox_path(SCOPE,DAY,tmp_path/"private")
    seen={}
    with closing(connect(path)) as db:
        enqueue(db,identity=identity,response={"rt_cd":"0","output1":[ROW]})
        assert pending_wake(path,key,seen) is not None
        wake_clock.at+=timedelta(seconds=29)
        assert pending_wake(path,key,seen) is None
        wake_clock.at+=timedelta(seconds=1)
        assert pending_wake(path,key,seen) is not None
        assert pending_wake(path,key,seen) is None
        assert pending_wake(path,key,{}) is not None
        assert len(pending(db,key))==1


def test_durable_retry_wakes_existing_serial_wait_before_regular_tick(tmp_path,wake_clock):
    from datetime import timedelta
    from trader.kr.fill_evidence_inbox import pending_wake, defer_replay
    from trader.kr.quote_wake import wait_for_quote_wake
    identity=native_identity(ORDER,SCOPE,DAY); key=identity["scope"]
    path=inbox_path(SCOPE,DAY,tmp_path/"private")
    seen={}
    with closing(connect(path)) as db:
        enqueue(db,identity=identity,response={"rt_cd":"0","output1":[ROW]})
        assert pending_wake(path,key,seen) is not None
        digest=pending(db,key)[0][0]
        defer_replay(db,digest,key,now=wake_clock.at)
    start=wake_clock.at
    def sleep(seconds):
        wake_clock.at+=timedelta(seconds=seconds)
    hint=wait_for_quote_wake(targets=[],state=SimpleNamespace(select_targets=lambda *a,**k: []),
        seconds=300,session_end=start+timedelta(minutes=10),now=lambda:wake_clock.at,
        monotonic=lambda:(wake_clock.at-start).total_seconds(),sleep=sleep,
        fill_probe=lambda:pending_wake(path,key,seen))
    assert hint=={"kind":"KR_FILL_EVIDENCE_PENDING","code":"108490","is_order_authorization":False}
    assert 5 <= (wake_clock.at-start).total_seconds() < 10
    with closing(connect(path)) as db:
        assert len(pending(db,key))==1  # a wake cannot write economic state
