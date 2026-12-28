"""12/28: same-input legacy original evidence projection, real PG without KIS."""
from __future__ import annotations

from urllib.parse import urlparse
import json
import os

import pytest
import sqlalchemy as sa

from trader.us.entry_exit_contract import build_us_entry_exit_contract
from trader.us.execution import us_legacy_nine_active_sell as bridge


ACCOUNT = "practice:fixture:01"
EPOCH = "test-epoch"
LIFE = "e99168d3d539b95886a3ae4b"
DAY = "2026-12-28"
BUY_DAY = "2026-10-27"


class SerialConnection:
    """Real PG connection preserving old one-query-per-table advisory path."""
    def __init__(self, conn):
        self.conn = conn
    def execute(self, *args, **kwargs):
        return self.conn.execute(*args, **kwargs)


@pytest.fixture
def native_pg(monkeypatch):
    url = os.getenv("PBCORE_TEST_POSTGRES_URL")
    if not url:
        pytest.skip("Dedicated PostgreSQL test URL required")
    parsed = urlparse(url)
    if parsed.hostname not in {"localhost", "127.0.0.1"} or parsed.path != "/us_legacy_advisory_ci":
        pytest.skip("Only dedicated loopback us_legacy_advisory_ci is permitted")
    monkeypatch.setenv("US_SWING_EXIT_MODE", "LEGACY_V2")
    engine = sa.create_engine(url)
    with engine.connect() as conn:
        tx = conn.begin()
        try:
            # Temp tables are session-local; no permanent schema/data mutation.
            conn.exec_driver_sql("""
                CREATE TEMP TABLE us_positions (
                   symbol text, qty integer, exchange text, as_of date, meta jsonb,
                   account_id text, trading_epoch_id text, portfolio_epoch_id text,
                   position_cycle_id text, created_at timestamp DEFAULT now());
                CREATE TEMP TABLE us_position_risk_state (
                   trade_date date, state jsonb, trading_epoch_id text, symbol text);
                CREATE TEMP TABLE us_orders (
                   id serial, trade_date date, order_no text, qty_requested integer,
                   qty_filled integer, status text, meta jsonb, account_id text,
                   trading_epoch_id text, portfolio_epoch_id text, position_cycle_id text,
                   client_order_key text, symbol text, side text, env text, dry_run boolean);
                CREATE TEMP TABLE us_fills (
                   id serial, trade_date date, order_no text, side text, qty integer,
                   meta jsonb, account_id text, trading_epoch_id text,
                   portfolio_epoch_id text, position_cycle_id text, client_order_key text,
                   symbol text);
                CREATE TEMP TABLE us_profit_capture_lifecycle (
                   trade_date date, position_lifecycle_id text, stage text, stage_status text,
                   symbol text, trading_epoch_id text);
            """)
            contract = build_us_entry_exit_contract({
                "symbol":"TMO", "strategy_owner":"US_STANDARD", "book":"SWING_BOOK",
                "horizon":"SWING_CARRY", "entry_reason":"FIXTURE_ONLY",
            })
            digest = contract["sha256"]
            life = {
                "lifecycle_id":LIFE, "opened_trade_date":BUY_DAY, "is_open":True,
                "account_id":ACCOUNT, "env":"practice", "trading_epoch_id":EPOCH,
                "strategy_owner":"US_STANDARD", "high_watermark":729.66,
                "high_watermark_at":"2026-12-28T14:30:00+00:00",
                "high_watermark_source":"us_position_risk_state",
            }
            conn.execute(sa.text("""
                INSERT INTO us_positions
                    (symbol,qty,exchange,as_of,meta,trading_epoch_id)
                    VALUES ('TMO',5,'NYSE',CAST(:day AS date),CAST(:meta AS jsonb),:epoch)
            """),{"day":DAY,"epoch":EPOCH,"meta":json.dumps({
                "entry_exit_contract":contract, "entry_exit_contract_sha256":digest,
            })})
            conn.execute(sa.text("""
                INSERT INTO us_position_risk_state VALUES
                  (CAST(:day AS date), CAST(:state AS jsonb), :epoch, 'TMO')
            """),{"day":DAY,"epoch":EPOCH,"state":json.dumps({"lifecycle":life})})
            buy_meta={"strategy_owner":"US_STANDARD",
                      "position_lifecycle_id":"ENTRY:US_STANDARD:TMO",
                      "entry_exit_contract_sha256":digest}
            conn.execute(sa.text("""
                INSERT INTO us_orders (trade_date,order_no,qty_requested,qty_filled,status,
                    meta,trading_epoch_id,symbol,side,env,dry_run)
                  VALUES (CAST(:day AS date),'001',5,5,'FILLED',CAST(:meta AS jsonb),
                    :epoch,'TMO','BUY','practice',false)
            """),{"day":BUY_DAY,"epoch":EPOCH,"meta":json.dumps(buy_meta)})
            conn.execute(sa.text("""
                INSERT INTO us_fills (trade_date,order_no,side,qty,meta,trading_epoch_id,symbol)
                    VALUES (CAST(:day AS date),'001','BUY',5,CAST(:meta AS jsonb),:epoch,'TMO')
            """),{"day":BUY_DAY,"epoch":EPOCH,"meta":json.dumps({
                **buy_meta,"fill_evidence_type":"KIS_ORDER_CUMULATIVE_ACTUAL",
            })})
            conn.execute(sa.text("""
                INSERT INTO us_orders (trade_date,order_no,qty_requested,qty_filled,status,
                    meta,trading_epoch_id,symbol,side,env,dry_run)
                  VALUES ('2026-10-30','002',1,0,'OPEN',CAST(:meta AS jsonb),
                    :epoch,'TMO','SELL','practice',false)
            """),{"epoch":EPOCH,"meta":json.dumps({"position_lifecycle_id":LIFE})})
            conn.execute(sa.text("""
                INSERT INTO us_profit_capture_lifecycle VALUES
                  ('2026-10-30',:life,'tp1','PENDING','TMO',:epoch)
            """),{"life":LIFE,"epoch":EPOCH})
            yield conn, contract
        finally:
            tx.rollback()
    engine.dispose()


def observe(conn, adapter, intent):
    reads=[]
    def count(c,cursor,statement,params,ctx,many):
        reads.append(statement.strip().upper())
    sa.event.listen(conn.engine,"before_cursor_execute",count)
    try:
        output=bridge._evidence_from_db(adapter,symbol="TMO",trade_date=DAY,
            active_epoch=EPOCH,raw_account=ACCOUNT,intent=intent)
    finally:
        sa.event.remove(conn.engine,"before_cursor_execute",count)
    assert all(s.startswith("SELECT") for s in reads)
    return output, len(reads)


def test_native_pg_same_input_seven_to_two_and_no_authority(native_pg):
    conn, contract = native_pg
    intent = bridge._READ_ONLY_ORIGINAL_DECISION
    before, old_count = observe(conn,SerialConnection(conn),intent)
    after, new_count = observe(conn,conn,intent)
    assert (old_count,new_count)==(7,2)
    assert before==after
    evidence, reason = after
    assert reason=="DB_LEGACY_EVIDENCE_VERIFIED"
    assert evidence["old_unresolved"]==[("2026-10-30","002",1,0)]
    assert evidence["completed_tp_stages"]==[]
    assert evidence["original_runtime_lifecycle"]["high_watermark"]==729.66

    # A router intent deliberately retains the separate durable pending and
    # fresh broker guard path. Keeping the original OPEN row is mandatory.
    actual_intent={"meta":{
        "source_entry_contract_sha256":contract["sha256"],
        "source_entry_contract_version":contract["version"],
    }}
    routed, route_count=observe(conn,conn,actual_intent)
    assert route_count==7
    assert routed==before

    # A later native change must be re-read, not cached by symbol or cycle.
    conn.execute(sa.text("UPDATE us_orders SET status='CANCELLED',meta=meta || '{\"fill_evidence_type\":\"KIS_ORDER_STATUS_ACTUAL\"}'::jsonb WHERE order_no='002'"))
    b,_=observe(conn,SerialConnection(conn),intent)
    a,n=observe(conn,conn,intent)
    assert b==a and n==2
    assert a[0]["old_unresolved"]==[]


@pytest.mark.parametrize("mutation,reason",[
    ("UPDATE us_positions SET qty=6","ORIGINAL_FILL_NET_NOT_CURRENT_HOLDING"),
    ("UPDATE us_positions SET account_id='another-account'","LEGACY_POSITION_ACCOUNT_OR_EPOCH_MISMATCH"),
    ("UPDATE us_fills SET qty=4","ORIGINAL_BUY_FILL_CONFLICT"),
    ("UPDATE us_profit_capture_lifecycle SET position_lifecycle_id='other-cycle'","ORIGINAL_TP_STAGE_CYCLE_CONFLICT"),
    ("UPDATE us_orders SET qty_filled=1 WHERE order_no='002'","ORIGINAL_SELL_NO_FILL_UNVERIFIED"),
    ("UPDATE us_orders SET account_id='other-account' WHERE order_no='002'","ORIGINAL_SELL_ACTIVE_ACCOUNT_OR_EPOCH_MISMATCH"),
])
def test_native_pg_contradictions_remain_fenced(native_pg,mutation,reason):
    conn,_=native_pg
    conn.exec_driver_sql(mutation)
    intent=bridge._READ_ONLY_ORIGINAL_DECISION
    before,_=observe(conn,SerialConnection(conn),intent)
    after,_=observe(conn,conn,intent)
    assert before==after==(None,reason)
