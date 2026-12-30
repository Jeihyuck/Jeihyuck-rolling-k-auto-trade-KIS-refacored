"""12/30 KR CLOSE KODEX boundary: actual guarded writer + native PG projection."""
from datetime import datetime,timedelta
from types import SimpleNamespace
from unittest.mock import patch
from zoneinfo import ZoneInfo

import pytest
import sqlalchemy as sa

from trader.db.schema import schema_for_engine
from trader.reconcile_db import close_stale_positions, save_reconcile_guard

STRATEGY="pb1_pullback_close"
TZ=ZoneInfo("Asia/Seoul")
NOW=datetime(2026,12,30,15,19,tzinfo=TZ)


def make_sqlite():
    engine=sa.create_engine("sqlite:///:memory:")
    schema=schema_for_engine(engine)
    schema.metadata.create_all(engine)
    with engine.begin() as db:
        for ident,code,qty in (("mirror","122630",79),("alias","A122630",79),("normal","005930",3)):
            db.execute(schema.positions.insert().values(position_id=ident,env="practice",strategy=STRATEGY,
                sid=1,mode=1,code=code,market="KOSPI",qty=qty,avg_buy_price=100.0,total_cost=100.0*qty,
                realized_pnl=5.0,status="OPEN"))
    return engine,schema


def economics(e,schema):
    with e.connect() as c:
        rows=c.execute(sa.select(schema.positions.c.position_id,schema.positions.c.qty,
            schema.positions.c.avg_buy_price,schema.positions.c.total_cost,
            schema.positions.c.realized_pnl,schema.positions.c.status)).mappings().all()
    return {r["position_id"]:dict(r) for r in rows}


def run_close(e,raw,*,tmp_path=None,**kwargs):
    return close_stale_positions(engine=e,env="practice",strategy=STRATEGY,
        reason="exit_phase",ts=NOW,kis_balance=raw,runtime_dir=tmp_path,**kwargs)


def test_actual_close_writes_normal_only_even_if_kodex_book_is_missing(tmp_path):
    e,schema=make_sqlite()
    before=economics(e,schema)
    # Baseline call signature intentionally unchanged: old writer updates mirror 79→92.
    raw={"output1":[{"pdno":"122630","hldg_qty":"92","ord_psbl_qty":"92","pchs_avg_pric":"108"},
                    {"pdno":"A122630","hldg_qty":"92","ord_psbl_qty":"92","pchs_avg_pric":"108"},
                    {"pdno":"005930","hldg_qty":"4","ord_psbl_qty":"4","pchs_avg_pric":"110"}]}
    with patch("trader.reconcile_db.trading_epoch_enforced",return_value=False):
        run_close(e,raw,tmp_path=tmp_path)
        result=economics(e,schema)
        assert result["mirror"]==before["mirror"] and result["alias"]==before["alias"]
        assert (result["normal"]["qty"],result["normal"]["total_cost"],result["normal"]["realized_pnl"])==(4,440.0,5.0)
        save_reconcile_guard(tmp_path,{"last_holdings_empty":True,"empty_streak":3})
        run_close(e,{},tmp_path=tmp_path)
        result=economics(e,schema)
        assert result["mirror"]==before["mirror"] and result["alias"]==before["alias"]
        assert result["normal"]["qty"]==0 and result["normal"]["status"]=="BROKER_RECONCILED_CLOSED"
    e.dispose()


def test_repo_legacy_balance_and_auto_close_never_write_reserved_mirror(monkeypatch):
    from trader.db.repos import PositionsRepo
    from trader.pb1_engine import PB1Engine
    e,schema=make_sqlite();repo=PositionsRepo(e)
    before=economics(e,schema)
    monkeypatch.setenv("ACCOUNT_SANITY_RECONCILE_FROM_KIS","1")
    monkeypatch.setattr("trader.db.repos.active_trading_epoch_id",lambda *a,**k:None)
    monkeypatch.setattr("trader.db.repos.trading_epoch_enforced",lambda:False)
    fake=SimpleNamespace(env="practice",STRATEGY_NAME=STRATEGY,kis=None,positions_repo=repo,
                         _masked_account=lambda:"fixture",_name_for_code=lambda _:None)
    PB1Engine._reconcile_positions_from_kis_balance(fake,
        [{"pdno":"122630","hldg_qty":"92","pchs_avg_pric":"108"},
         {"pdno":"A122630","hldg_qty":"92","pchs_avg_pric":"108"},
         {"pdno":"005930","hldg_qty":"4","pchs_avg_pric":"110"}],
        [
            {**row,"code":code,"sid":1,"mode":1}
            for row,code in zip((before["mirror"],before["alias"],before["normal"]),("122630","A122630","005930"))])
    repo.update_position_fields(env="practice",strategy=STRATEGY,sid=1,mode=1,code="122630",
        fields={"qty":92,"avg_buy_price":110,"total_cost":10120,"realized_pnl":1000,"status":"CLOSED"})
    assert repo.bootstrap_from_kis_holdings("practice",STRATEGY,1,1,
        [{"pdno":"122630","hldg_qty":"92"}])==0
    with pytest.raises(RuntimeError,match="KR_PB1_KODEX_IMPORT_OWNER_CONFLICT"):
        repo.get_or_create_imported_cycle_for_kis_holding(env="practice",strategy=STRATEGY,
            account_id="fixture",sid=1,mode=1,code="122630",market="KOSPI",qty=92,avg_price=110)
    with pytest.raises(RuntimeError,match="KR_PB1_KODEX_FILL_WRITE_OWNER_CONFLICT"):
        repo.apply_fill(env="practice",strategy=STRATEGY,sid=1,mode=1,code="A122630",market="KOSPI",
            side="BUY",qty=13,price=110,fee=0,tax=0,filled_at=NOW)
    with pytest.raises(RuntimeError,match="KR_PB1_KODEX_SELL_WRITE_OWNER_CONFLICT"):
        repo.reconcile_sell_execution(env="practice",strategy=STRATEGY,sid=1,mode=1,code="122630",
            market="KOSPI",confirmed_cumulative_qty=13,fill_price=110,filled_at=NOW,
            position_cycle_id="fixture",portfolio_epoch_id="prior",order_id="fixture")
    assert repo.close_positions(env="practice",strategy=STRATEGY,codes=["122630","A122630","005930"])==1
    result=economics(e,schema)
    assert result["mirror"]==before["mirror"] and result["alias"]==before["alias"]
    assert result["normal"]["qty"]==0
    e.dispose()


def test_existing_pb1_kodex_native_ccld_source_kept_unresolved(monkeypatch):
    from tests.kr.test_kr_pr249_kis_stub_end_to_end import KISDailyReplay,_accepted_sell,_db
    import trader.reconcile_kis as rk
    from trader.run_context import RunContext
    e=_db();schema=schema_for_engine(e)
    # Seed historical PB1 data using ordinary fixture setup, then set the
    # legacy reserved symbol directly in the *isolated test DB*; the new
    # import guard must not create that row via the production entry point.
    pos,order_id=_accepted_sell(e,code="005930",ordered_qty=13,pre_qty=79,avg_price=50000,
                              odno="0000040999",order_key="fixture-old-pb1-kodex")
    with e.begin() as c:
        c.execute(schema.positions.update().where(schema.positions.c.position_cycle_id==pos["position_cycle_id"]).values(code="122630"))
        c.execute(schema.orders.update().where(schema.orders.c.order_id==order_id).values(code="122630"))
    with e.connect() as c:
        before=c.execute(sa.select(schema.positions).where(schema.positions.c.code=="122630")).mappings().all()
    kis=KISDailyReplay({"pdno":"122630","sll_buy_dvsn_cd":"01","ord_qty":"13","tot_ccld_qty":"13",
        "tot_ccld_amt":"650000","avg_prvs":"50000","odno":"0000040999",
        "ord_dt":"20261022","ord_tmd":"151810","ord_stat_cd":"FILLED","market":"J"})
    ctx=RunContext(run_id=None,env="practice",strategy=STRATEGY,
                   started_at=datetime(2026,10,22,15,18,tzinfo=TZ),dry_run=True)
    monkeypatch.setattr(rk,"_execution_claim_integrity_reason",lambda *a,**k:None)
    with pytest.raises(RuntimeError,match="KR_RECONCILE_KODEX_DEDICATED_OWNER_UNPROVEN"):
        rk.reconcile_today(engine=e,kis=kis,ctx=ctx,trade_date=datetime(2026,10,22).date())
    with e.connect() as c:
        assert c.execute(sa.select(schema.positions).where(schema.positions.c.code=="122630")).mappings().all()==before
        assert c.execute(sa.select(sa.func.count()).select_from(schema.fills).where(schema.fills.c.order_id==order_id)).scalar_one()==0
        assert c.execute(sa.select(schema.orders.c.status).where(schema.orders.c.order_id==order_id)).scalar_one()=="ACKED"


def prepare_native_pg(e,epoch):
    # The existing #779 read-only proof fixture uses real PostgreSQL and minimal
    # columns; add only the physical columns read/written by actual CLOSE.
    with e.begin() as c:
        for ddl in (
            "ALTER TABLE positions ADD COLUMN position_id TEXT",
            "ALTER TABLE positions ADD COLUMN avg_buy_price NUMERIC",
            "ALTER TABLE positions ADD COLUMN updated_at TIMESTAMPTZ",
            "ALTER TABLE positions ADD COLUMN realized_pnl NUMERIC DEFAULT 5",
            "ALTER TABLE positions ADD COLUMN closed_reason TEXT",
            "ALTER TABLE positions ADD COLUMN closed_ts TIMESTAMPTZ",
            "ALTER TABLE orders ADD COLUMN strategy TEXT DEFAULT 'pb1_pullback_close'",
            "ALTER TABLE orders ADD COLUMN status TEXT DEFAULT 'FILLED'",
            # The broad runner imports the actual pending-fill wrapper.
            # Its empty exact joins must still compile on native PostgreSQL.
            "ALTER TABLE fills ADD COLUMN side TEXT",
            "ALTER TABLE fills ADD COLUMN order_id TEXT",
            "ALTER TABLE fills ADD COLUMN kis_odno TEXT",
            "ALTER TABLE fills ADD COLUMN qty INTEGER",
            "ALTER TABLE orders ADD COLUMN side TEXT",
            "ALTER TABLE orders ADD COLUMN position_cycle_id TEXT",
            "ALTER TABLE orders ADD COLUMN portfolio_epoch_id TEXT",
            "ALTER TABLE positions ADD COLUMN portfolio_epoch_id TEXT",
        ):c.exec_driver_sql(ddl)
        c.execute(sa.text("UPDATE positions SET position_id=position_cycle_id,avg_buy_price=total_cost/qty"))
        c.execute(sa.text("""INSERT INTO positions
            (code,strategy,status,qty,total_cost,position_origin,position_cycle_id,trading_epoch_id,env,position_id,avg_buy_price)
            VALUES ('005930','pb1_pullback_close','OPEN',3,300,'IMPORTED','normal',:ep,'practice','normal',100)
        """),{"ep":epoch})


def test_native_pg_close_with_79_to_92_dedicated_projection_and_conflicts(tmp_path):
    from tests.kr.test_kr_infinite_readonly_projection import fixture_db,seed,snapshot,project,ACCOUNT,EPOCH,COST
    from trader.kr.infinite import pb1_write_boundary
    from trader.kr.infinite.readonly_custody_projection import observe_native_kodex_custody
    from scripts.generate_portfolio_pnl_report import _build_holdings_pnl
    with fixture_db() as e:
        prepare_native_pg(e,EPOCH);seed(e,7)
        schema=schema_for_engine(e)
        before=economics(e,schema)
        raw=snapshot(7);raw["output1"][0].update(pchs_avg_pric="50300",prpr="51000",prdt_name="KODEX")
        raw["output1"].append({"pdno":"005930","hldg_qty":"4","ord_psbl_qty":"4","pchs_avg_pric":"110"})
        proof=dict(raw_snapshot=raw,source="api",broker_account=ACCOUNT,original_at=NOW)
        # Observe exact synthetic original time, not a wall-clock dependent test.
        with patch("trader.reconcile_db.get_account_key",return_value=ACCOUNT),              patch("trader.reconcile_db.trading_epoch_enforced",return_value=True),              patch.object(pb1_write_boundary,"datetime",SimpleNamespace(now=lambda tz:NOW+timedelta(seconds=1))):
            audit={}
            run_close(e,raw,tmp_path=tmp_path,native_custody_evidence=proof,custody_audit=audit)
            assert audit["kodex"]["status"]=="DEDICATED_AGGREGATE_CORROBORATED_READONLY"
            assert (audit["kodex"]["qty"],audit["kodex"]["physical_custody_count"])==(92,1)
            result=economics(e,schema)
            assert result["old-mirror"]==before["old-mirror"] and result["foreign"]==before["foreign"]
            assert result["normal"]["qty"]==4
            # The existing #779 view reads the dedicated physical quantity once.
            assert project(e)["common_readonly_holding"]["qty"]==92
            with e.connect() as c:
                assert c.execute(sa.text("SELECT sum(filled_qty) FROM kr_infinite_order_intents")).scalar_one()==92
                assert c.execute(sa.text("SELECT count(*) FROM kr_infinite_order_intents")).scalar_one()==7
                assert c.execute(sa.text("SELECT count(*) FROM fills")).scalar_one()==0
                assert c.execute(sa.text("SELECT count(*) FROM orders")).scalar_one()==1
            # A previously changed 92 row must remain byte-for-byte unchanged.
            with e.begin() as c:
                c.execute(sa.text("UPDATE positions SET qty=92,total_cost=:cost WHERE position_id='old-mirror'"),{"cost":sum(COST)})
            already=economics(e,schema)["old-mirror"]
            run_close(e,raw,tmp_path=tmp_path,native_custody_evidence=proof,custody_audit={})
            assert economics(e,schema)["old-mirror"]==already
            assert project(e)["common_readonly_holding"]["mirror_is_lagging_prefix"] is False
            # Actual close values can have non-exact average-derived cost;
            # report physical KIS once, but never pretend ownership is verified.
            with e.begin() as c:
                c.execute(sa.text("UPDATE positions SET total_cost=total_cost+0.1 WHERE position_id='old-mirror'"))
            already=economics(e,schema)["old-mirror"]
            audit={}
            run_close(e,raw,tmp_path=tmp_path,native_custody_evidence=proof,custody_audit=audit)
            assert audit["kodex"]["status"]=="OWNERSHIP_CONFLICT"
            obs=observe_native_kodex_custody(broker_snapshot=raw,source="api",broker_account=ACCOUNT,
                configured_account=ACCOUNT,original_at=NOW,observed_now=NOW+timedelta(seconds=1))
            rows,_=_build_holdings_pnl(raw["output1"],[{"code":"122630","qty":92,"avg_buy_price":50300,
                "name":"mirror"}],[],NOW.date(),kodex_native_custody=obs)
            assert [r["qty"] for r in rows if r["code"]=="122630"]==[92]
            assert economics(e,schema)["old-mirror"]==already
            # Every incomplete/conflicting snapshot still freezes the replica.
            for evidence in (
                None,proof|{"source":"wrapper_cache"},proof|{"broker_account":"other"},
                proof|{"raw_snapshot":dict(raw,output1=[{"pdno":"122630","hldg_qty":"0"}])},
                proof|{"raw_snapshot":dict(raw,output1=[])},
                proof|{"raw_snapshot":dict(raw,ctx_area_nk100="next")},
                proof|{"raw_snapshot":dict(raw,output1=raw["output1"]+[raw["output1"][0]])},
            ):
                audit={}
                run_close(e,(evidence or {}).get("raw_snapshot",{}),tmp_path=tmp_path,
                          native_custody_evidence=evidence,custody_audit=audit)
                assert audit["kodex"]["status"]=="OWNERSHIP_CONFLICT"
                assert economics(e,schema)["old-mirror"]==already
            # Two active same-account epochs cannot authorize any update.
            with e.begin() as c:
                c.execute(sa.text("""INSERT INTO trading_epochs VALUES ('dup','practice',:a,'ACTIVE',NOW(),NOW())"""),{"a":ACCOUNT})
            with pytest.raises(RuntimeError,match="MULTIPLE_ACTIVE"):
                run_close(e,raw,tmp_path=tmp_path,native_custody_evidence=proof,custody_audit={})
            assert economics(e,schema)["old-mirror"]==already



def test_actual_pending_fill_preflight_failure_is_not_close_success():
    from trader.kr.broker_truth_pending_fill_fence import _close_stale_positions_guarded_with_fill_fence
    e,schema=make_sqlite()
    before=economics(e,schema);audit={}
    with patch("trader.kr.broker_truth_pending_fill_fence._pending_fill_application_codes",
               side_effect=RuntimeError("fixture unavailable")):
        assert _close_stale_positions_guarded_with_fill_fence(engine=e,env="practice",strategy=STRATEGY,
            reason="exit_phase",ts=NOW,kis_balance={"output1":[]},custody_audit=audit)==0
    assert audit["preflight_failed"] is True
    assert economics(e,schema)==before
    e.dispose()
