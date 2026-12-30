"""Native read-only dedicated holdings projection: 79→92 once, no PB1 write."""
from __future__ import annotations

from contextlib import contextmanager
from copy import deepcopy
from datetime import date,datetime,timedelta
from zoneinfo import ZoneInfo
import hashlib,json,os,uuid
from unittest.mock import patch

import pytest
import sqlalchemy as sa

from trader.kr.infinite.readonly_custody_projection import read_common_dedicated_holding
from trader.kr.infinite.active_custody_audit import audit_active_buy_only_custody

ACCOUNT="synthetic-account"
EPOCH="fixture-epoch"
CYCLE="fixture-cycle"
TZ=ZoneInfo("Asia/Seoul")
NOW=datetime(2026,12,30,11,0,tzinfo=TZ)
Q=[13,13,13,14,13,13,13]
COST=[q*(50000+i*100) for i,q in enumerate(Q,1)]
assert sum(Q[:6])==79 and sum(Q)==92


def fixture_url():
    if os.getenv("KR_CUSTODY_PROJECTION_TEST_PG")=="1":
        return "postgresql+psycopg://fixture:fixture@127.0.0.1:55441/kr_custody_projection"
    for db in ("kr_ci","us_ci"):
        if os.getenv("PBCORE_TEST_POSTGRES_URL")==f"postgresql+psycopg2://postgres:postgres@localhost:5432/{db}":
            return f"postgresql+psycopg://postgres:postgres@127.0.0.1:5432/{db}"
    pytest.skip("isolated native PostgreSQL fixture not enabled")


@contextmanager
def fixture_db():
    url=fixture_url();schema="kr_custody_"+uuid.uuid4().hex[:16]
    admin=sa.create_engine(url)
    with admin.begin() as c:c.exec_driver_sql(f"CREATE SCHEMA {schema}")
    e=sa.create_engine(url,connect_args={"options":f"-c search_path={schema}"})
    try:
        with e.begin() as c:
            for ddl in [
                """CREATE TABLE trading_epochs(trading_epoch_id TEXT PRIMARY KEY,env TEXT,account_id TEXT,status TEXT,started_at TIMESTAMPTZ,created_at TIMESTAMPTZ)""",
                """CREATE TABLE kr_infinite_state(strategy_id TEXT,symbol TEXT,cycle_id TEXT,trading_epoch_id TEXT,status TEXT,cycle_start_date DATE,cycle_complete_date DATE,last_exit_date DATE,units_used INTEGER,core_units_used INTEGER,reserve_units_used INTEGER,core_filled_notional NUMERIC,reserve_filled_notional NUMERIC)""",
                """CREATE TABLE kr_infinite_order_intents(id INTEGER,strategy_id TEXT,symbol TEXT,cycle_id TEXT,trading_epoch_id TEXT,status TEXT,side TEXT,idempotency_key TEXT,broker_order_id TEXT,trade_date DATE,requested_qty INTEGER,filled_qty INTEGER,filled_notional_krw NUMERIC,unit_sequence INTEGER,metadata JSONB)""",
                """CREATE TABLE positions(code TEXT,strategy TEXT,status TEXT,qty INTEGER,total_cost NUMERIC,position_origin TEXT,position_cycle_id TEXT,trading_epoch_id TEXT,env TEXT)""",
                """CREATE TABLE orders(order_id TEXT,env TEXT,trading_epoch_id TEXT,code TEXT,created_at TIMESTAMPTZ)""",
                """CREATE TABLE fills(env TEXT,trading_epoch_id TEXT,code TEXT,filled_at TIMESTAMPTZ,created_at TEXT)""",
                """CREATE TABLE execution_claims(action_key TEXT,env TEXT,account_id TEXT,market TEXT,trading_epoch_id TEXT,strategy_owner TEXT,lifecycle_id TEXT,action_state TEXT,target_qty INTEGER,cumulative_filled_qty INTEGER,remaining_target_qty INTEGER,claim_conflicts INTEGER,active_attempt_id TEXT)""",
                """CREATE TABLE execution_attempts(attempt_id TEXT,action_key TEXT,client_order_key TEXT,attempt_state TEXT,authoritative BOOLEAN,requested_qty INTEGER,cumulative_filled_qty INTEGER)""",
            ]:c.exec_driver_sql(ddl)
            c.execute(sa.text("INSERT INTO trading_epochs VALUES (:ep,'practice',:account,'ACTIVE',NOW(),NOW())"),{"ep":EPOCH,"account":ACCOUNT})
            c.execute(sa.text("INSERT INTO positions VALUES ('122630','pb1_pullback_close','OPEN',79,:cost,'IMPORTED','old-mirror',:ep,'practice')"),{"ep":EPOCH,"cost":sum(COST[:6])})
            c.execute(sa.text("INSERT INTO positions VALUES ('122630','pb1_pullback_close','OPEN',12,500000,'IMPORTED','foreign','foreign-epoch','practice')"))
            c.execute(sa.text("INSERT INTO orders VALUES ('old','practice',:ep,'122630','2026-10-27 09:30:00+09')"),{"ep":EPOCH})
        yield e
    finally:
        e.dispose()
        with admin.begin() as c:c.exec_driver_sql(f"DROP SCHEMA {schema} CASCADE")
        admin.dispose()


def seed(e,n):
    with e.begin() as c:
        for table in ("kr_infinite_state","kr_infinite_order_intents","execution_claims","execution_attempts"):
            c.execute(sa.text("DELETE FROM "+table))
        c.execute(sa.text("""
            INSERT INTO kr_infinite_state VALUES ('KR_INFINITE_V1','122630',:cycle,:ep,
               'ACTIVE','2026-12-07',NULL,NULL,:n,:n,0,:cost,0)
        """),{"cycle":CYCLE,"ep":EPOCH,"n":n,"cost":sum(COST[:n])})
        for i,(qty,cost) in enumerate(zip(Q[:n],COST[:n]),1):
            key=f"i{i}";claim=f"c{i}";attempt=f"a{i}"
            meta={"strategy_owner":"KR_INFINITE","execution_claim_action_key":claim,
                  "execution_submit_attempt_id":attempt,"kis_fill_price_verified":False}
            c.execute(sa.text("""
                INSERT INTO kr_infinite_order_intents VALUES (:i,'KR_INFINITE_V1','122630',
                   :cycle,:ep,'FILLED','BUY',:key,:odno,:day,:qty,:qty,:cost,:i,CAST(:meta AS jsonb))
            """),{"i":i,"cycle":CYCLE,"ep":EPOCH,"key":key,"odno":f"{i:010}","day":date(2026,12,7+i),"qty":qty,"cost":cost,"meta":json.dumps(meta)})
            c.execute(sa.text("""
                INSERT INTO execution_claims VALUES (:claim,'practice',:account,'KR',:ep,
                'KR_INFINITE',:life,'SATISFIED',:qty,:qty,0,0,NULL)
            """),{"claim":claim,"account":hashlib.sha256(ACCOUNT.encode()).hexdigest(),"ep":EPOCH,"life":f"122630:{CYCLE}","qty":qty})
            c.execute(sa.text("INSERT INTO execution_attempts VALUES (:attempt,:claim,:key,'FILLED',TRUE,:qty,:qty)"),
                      {"attempt":attempt,"claim":claim,"key":key,"qty":qty})


def snapshot(n):
    return {"rt_cd":"0","_kr_native_book_complete":True,"output1":[{"pdno":"122630","hldg_qty":str(sum(Q[:n])),
                                         "ord_psbl_qty":str(sum(Q[:n])),
                                         "pchs_amt":str(sum(COST[:n]))}],
            "output2":[{"nass_amt":"100000000"}],"ctx_area_fk100":"","ctx_area_nk100":""}


def project(e,n=7,**changes):
    p=dict(engine=e,broker_snapshot=snapshot(n),source="api",broker_account=ACCOUNT,
        configured_account=ACCOUNT,audited_epoch=EPOCH,original_at=NOW,observed_now=NOW+timedelta(seconds=1))
    p.update(changes)
    return read_common_dedicated_holding(**p)


def test_actual_native_readonly_consumer_79_to_92_no_pb1_economics():
    with fixture_db() as e:
        seed(e,6)
        before=project(e,6)
        assert before["common_readonly_holding"]["qty"]==79
        assert before["common_readonly_holding"]["mirror_is_lagging_prefix"] is False
        # Native fixture commits the seventh dedicated BUY, not a PB1 fill.
        seed(e,7)
        first=project(e); repeated=project(e)
        assert first==repeated
        h=first["common_readonly_holding"]
        assert h["qty"]==92 and h["mirror_qty"]==79 and h["mirror_is_lagging_prefix"]
        assert h["physical_custody_count"]==1 and h["owner"]=="KR_INFINITE"
        assert h["individual_fill_price_verified"] is False
        assert not h["order_authorization"] and not h["pb1_economic_write"]
        assert first["status"]=="BLOCKED" and first["reason"]=="PB1_MIRROR_AGGREGATE_CONFLICT"
        assert first["updated_rows"]==0
        with e.connect() as c:
            assert c.execute(sa.text("SELECT qty FROM positions WHERE trading_epoch_id=:ep"),{"ep":EPOCH}).scalar_one()==79
            assert c.execute(sa.text("SELECT SUM(filled_qty) FROM kr_infinite_order_intents")).scalar_one()==92
            assert c.execute(sa.text("SELECT count(*) FROM fills")).scalar_one()==0
            assert c.execute(sa.text("SELECT count(*) FROM orders")).scalar_one()==1


def test_actual_native_projection_fences_stale_partial_and_conflicting_scope():
    with fixture_db() as e:
        seed(e,7)
        for kwargs in [
            {"source":"wrapper_cache"},
            {"broker_account":"other"},
            {"original_at":NOW-timedelta(seconds=21)},
            {"broker_snapshot":dict(snapshot(7),ctx_area_nk100="next")},
            {"broker_snapshot":dict(snapshot(7),_diag_stub=True)},
            {"broker_snapshot":snapshot(6)},
            {"audited_epoch":"prior"},
        ]:
            assert "common_readonly_holding" not in project(e,**kwargs)
        with e.begin() as c:
            c.execute(sa.text("UPDATE execution_attempts SET authoritative=FALSE WHERE attempt_id='a7'"))
        assert project(e)["reason"]=="ATTEMPT_EVIDENCE_CONFLICT"
        with e.begin() as c:
            c.execute(sa.text("UPDATE execution_attempts SET authoritative=TRUE WHERE attempt_id='a7'"))
            c.execute(sa.text("UPDATE positions SET qty=80 WHERE trading_epoch_id=:ep"),{"ep":EPOCH})
        assert project(e)["reason"]=="PB1_MIRROR_NOT_EXACT_LAGGING_PREFIX"
        with e.begin() as c:
            c.execute(sa.text("UPDATE positions SET qty=79 WHERE trading_epoch_id=:ep"),{"ep":EPOCH})
            c.execute(sa.text("INSERT INTO orders VALUES ('competing','practice',:ep,'122630','2026-12-30 09:32:00+09')"),{"ep":EPOCH})
        assert project(e)["reason"]=="PB1_SELL_INTENT_CONFLICT"


def test_common_pnl_reporting_native_zero_unknown_duplicate_and_other_symbol_parity():
    from trader.kr.infinite.readonly_custody_projection import observe_native_kodex_custody
    from scripts.generate_portfolio_pnl_report import _build_holdings_pnl
    other={"pdno":"005930","hldg_qty":"3","pchs_avg_pric":"50000","prpr":"60000","pchs_amt":"150000","prdt_name":"other"}
    stale={"code":"122630","qty":79,"avg_buy_price":50500,"name":"stale","entry_exit_plan_json":{"entry_style_selected":"PB1"}}
    db=[stale,{"code":"005930","qty":3,"avg_buy_price":50000,"name":"other"}]
    native=snapshot(7);native["output1"][0].update(pchs_avg_pric="50300",prpr="51000",prdt_name="KODEX")
    native["output1"].append(other)
    def observe(raw,source="api"):
        return observe_native_kodex_custody(broker_snapshot=raw,source=source,broker_account=ACCOUNT,
                   configured_account=ACCOUNT,original_at=NOW,observed_now=NOW+timedelta(seconds=1))
    def report(raw,source="api"):
        custody=observe(raw,source)
        rows,_warnings=_build_holdings_pnl(raw.get("output1",[]),db,[],NOW.date(),
                                           kodex_native_custody=custody)
        return {r["code"]:r for r in rows},custody,_warnings
    rows,custody,_=report(native)
    assert custody["qty"]==92 and rows["122630"]["qty"]==92
    assert rows["122630"]["entry_exit_plan_status"]=="DEDICATED_SLEEVE_NOT_PB1"
    baseline={r["code"]:r for r in _build_holdings_pnl(native["output1"],db,[],NOW.date())[0]}
    assert rows["005930"]==baseline["005930"]
    for raw in [
        dict(native,output1=[other]),
        dict(native,output1=[dict(native["output1"][0],hldg_qty="0"),other]),
    ]:
        got,obs,_=report(raw)
        assert obs["status"]=="BROKER_PHYSICAL_ZERO" and "122630" not in got
        assert got["005930"]==baseline["005930"]
    for raw,source in [
        (dict(native,output1=[other]),"wrapper_cache"),
        (dict(native,ctx_area_fk100="next"),"api"),
        (dict(native,output1=native["output1"]+[native["output1"][0]]),"api"),
        ({"output1":[other]},"api"),
    ]:
        got,obs,warnings=report(raw,source)
        assert obs["qty"] is None and "122630" not in got
        assert any(w.startswith("KODEX_CUSTODY_UNKNOWN:") for w in warnings)
        assert got["005930"]==baseline["005930"]


def test_broker_client_scope_has_no_env_fallback():
    from types import SimpleNamespace
    from trader.kr.infinite.readonly_custody_projection import native_practice_account_key
    # Invented fixture account only; no real credentials or endpoint.
    assert native_practice_account_key(SimpleNamespace(env="practice",CANO="12345678",ACNT_PRDT_CD="01"))=="practice:12345678:01"
    assert native_practice_account_key(SimpleNamespace(env="real",CANO="12345678",ACNT_PRDT_CD="01")) is None
    assert native_practice_account_key(SimpleNamespace(env="practice",CANO="",ACNT_PRDT_CD="01")) is None


def test_actual_wrapper_merged_native_balance_keeps_complete_book_proof():
    from trader.kis_wrapper import KisAPI, KisBalanceUnavailable
    from trader.kr.infinite.readonly_custody_projection import observe_native_kodex_custody
    kis=KisAPI.__new__(KisAPI)
    kis.env="practice";kis.CANO="12345678";kis.ACNT_PRDT_CD="01"
    kis._balance_cache=None;kis._balance_cache_at=None
    kis._kr_stage_deadline=None;kis._balance_invalidation_version=0
    page1={"rt_cd":"0","output1":[{"pdno":"005930","hldg_qty":"3"}],
           "output2":[{"nass_amt":"100000000"}],"ctx_area_fk100":"continue","ctx_area_nk100":"next"}
    target=snapshot(7)["output1"][0]
    page2={"rt_cd":"0","output1":[target],"ctx_area_fk100":"","ctx_area_nk100":""}
    with patch("trader.kis_wrapper.kis_http_enabled",return_value=True), \
         patch("trader.kis_wrapper._breaker_record_success"), \
         patch.object(kis,"_inquire_balance_page",side_effect=[page1,page2]) as native:
        normalized,source,raw=kis.get_balance_cached(force=True,return_source=True,return_raw=True)
        assert native.call_count==2 and source=="api"
        assert raw["rt_cd"]=="0" and raw["_kr_native_book_complete"] is True
        assert normalized["_kr_native_book_complete"] is True
        proof=observe_native_kodex_custody(broker_snapshot=raw,source=source,
              broker_account=ACCOUNT,configured_account=ACCOUNT,original_at=kis._balance_cache_at,
              observed_now=kis._balance_cache_at)
        assert proof["qty"]==92
        incomplete=deepcopy(raw);incomplete.pop("_kr_native_book_complete")
        assert observe_native_kodex_custody(broker_snapshot=incomplete,source=source,
              broker_account=ACCOUNT,configured_account=ACCOUNT,original_at=kis._balance_cache_at,
              observed_now=kis._balance_cache_at)["qty"] is None
    with patch("trader.kis_wrapper.kis_http_enabled",return_value=True), \
         patch("trader.kis_wrapper._breaker_record_success"), \
         patch.object(kis,"_inquire_balance_page",side_effect=[page1,{"rt_cd":"1","output1":[]}]):
        with pytest.raises(KisBalanceUnavailable):
            kis.get_balance_cached(force=True,return_source=True,return_raw=True)
        assert kis._balance_cache is None and kis._balance_cache_at is None
