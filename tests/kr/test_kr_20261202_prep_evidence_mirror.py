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
