from datetime import datetime, timedelta
import pytest
import sqlalchemy as sa
from trader.kr.prep_evidence_mirror import build_snapshot, spool, read_spool, persist
from trader.kr.opening_bar_contract import KST
from trader.db.schema import schema_for_engine

AT=datetime(2026,12,2,9,30,tzinfo=KST)
SCOPE="practice:12345678:01"
P={"state":"PREP_COLLECTION_ACTIVE","is_order_authorization":False,
   "epoch":"epoch","prep_run_id":"run","universe_hash":"hash","final30_digest":"digest","code_sha":"a"*40,
   "hot":["000001"],"warm":["000002"],"cold":[f"{i:06d}" for i in range(3,31)],
   "selected_records":[{"code":"000001"},{"code":"000002"}]}


def test_missing_is_not_synthetic_and_milestone_is_immutable(tmp_path):
    first=build_snapshot(priority=P,account_scope=SCOPE,observed_at=AT,
                         phase="OPENING_FIRST",load=lambda **kw:None)
    assert first["expected_opening"]==60 and first["actual_opening"]==0
    assert first["complete_symbols"]==0 and first["is_order_authorization"] is False
    assert first["symbol_evidence"][0]["coverage"]["opening_unobserved_minutes"]==[f"09:{i:02d}" for i in range(30)]
    path=spool(tmp_path,first)
    later={**first,"observed_at":(AT+timedelta(seconds=50)).isoformat()}
    spool(tmp_path,later)
    assert read_spool(path)["observed_at"]==first["observed_at"]
    path.write_text("{}")
    with pytest.raises((ValueError,KeyError)): read_spool(path)


def test_checkpoint_immutable_membership_and_no_latest_regression(tmp_path):
    engine=sa.create_engine("sqlite:///:memory:")
    schema=schema_for_engine(engine); schema.metadata.create_all(engine)
    first=build_snapshot(priority=P,account_scope=SCOPE,observed_at=AT,
                         phase="LATEST",load=lambda **kw:None)
    newer={**first,"observed_at":(AT+timedelta(minutes=1)).isoformat()}
    persist(engine,newer); persist(engine,first)
    with engine.connect() as conn:
        rows=conn.execute(sa.select(schema.job_checkpoints)).mappings().all()
        latest=next(r["payload"] for r in rows if r["job_key"].endswith(":LATEST"))
        assert latest["observed_at"]==newer["observed_at"]
        assert len(rows)==2
    with pytest.raises(RuntimeError,match="IMMUTABLE"):
        persist(engine,{**newer,"membership":{**newer["membership"],"universe_hash":"changed"}})
    with engine.connect() as conn:
        assert conn.execute(sa.select(sa.func.count()).select_from(schema.orders)).scalar_one()==0


def test_local_capture_milestones_independent_of_db(tmp_path):
    from trader.kr.prep_evidence_mirror import _capture_loop
    stamps=iter([AT-timedelta(minutes=1), AT, AT+timedelta(minutes=2),
                 AT.replace(hour=15,minute=30), AT.replace(hour=15,minute=33)])
    class Stop:
        def is_set(self): return False
        def wait(self, seconds): pass
    _capture_loop(stop=Stop(),base=tmp_path,day="2026-12-02",
                  account_scope=SCOPE,final30_file=None,now_fn=lambda:next(stamps),
                  load_priority=lambda **kw:P,
                  build=lambda **kw:build_snapshot(**kw,load=lambda **ignored:None))
    root=tmp_path/"epoch"
    assert read_spool(root/"OPENING_FIRST.json")["observed_at"]==AT.isoformat()
    assert read_spool(root/"OPENING_GRACE.json")["observed_at"]==(AT+timedelta(minutes=2)).isoformat()
    assert read_spool(root/"CLOSE.json")["observed_at"]==AT.replace(hour=15,minute=30).isoformat()
    assert read_spool(root/"LATEST.json")["actual_opening"]==0


def test_local_capture_continues_during_blocked_db(tmp_path, monkeypatch):
    import threading
    from trader.kr import prep_evidence_mirror as mirror
    from trader.db import engine as db_engine, trading_epoch
    entered=threading.Event()
    release=threading.Event()
    captured=threading.Event()
    class Engine:
        def dispose(self): pass
    def blocked_epoch(*a,**kw):
        entered.set()
        if not release.wait(5): raise RuntimeError("test DB deadline")
        return "epoch"
    original=mirror._capture_loop
    def capture(**kw):
        if not entered.wait(5): return
        stamps=iter([AT,AT.replace(hour=15,minute=33)])
        class NoWait:
            def is_set(self): return kw["stop"].is_set()
            def wait(self, seconds): pass
        original(**{**kw,"stop":NoWait()},now_fn=lambda:next(stamps),load_priority=lambda **unused:P,
                 build=lambda **args:build_snapshot(**args,load=lambda **unused:None))
        captured.set()
    class Clock(datetime):
        @classmethod
        def now(cls,tz=None): return AT
    monkeypatch.setattr(mirror,"datetime",Clock)
    monkeypatch.setattr(mirror,"repo_root",lambda:tmp_path)
    monkeypatch.setattr(mirror,"_capture_loop",capture)
    monkeypatch.setattr(db_engine,"make_engine",Engine)
    monkeypatch.setattr(trading_epoch,"active_trading_epoch_id",blocked_epoch)
    monkeypatch.setenv("KR_PREP_EVIDENCE_MIRROR_ENABLED","1")
    stop,worker=mirror.start(day="2026-12-02",account_scope=SCOPE)
    try:
        assert entered.wait(5)
        # Capture must finish before the DB call is released.
        assert captured.wait(3)
        assert not release.is_set()
        paths=list(tmp_path.rglob("OPENING_FIRST.json"))
        assert len(paths)==1 and read_spool(paths[0])["observed_at"]==AT.isoformat()
    finally:
        stop.set(); release.set(); worker.join(5)
    assert not worker.is_alive()
