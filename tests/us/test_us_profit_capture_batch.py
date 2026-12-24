"""Same immutable fixture for singleton and batched TP reads. No external I/O."""
from datetime import date
import sqlite3
from contextlib import contextmanager
import pytest
from trader.us.db import repos

DAY="2026-12-23"
EPOCH="fixture-active-epoch"
SCHEMA="""CREATE TABLE us_profit_capture_lifecycle (
 symbol TEXT, position_lifecycle_id TEXT, stage TEXT, stage_status TEXT,
 client_order_key TEXT, raw_broker_order_no TEXT, cumulative_filled_qty INTEGER,
 state TEXT, updated_at TEXT, trade_date TEXT, trading_epoch_id TEXT)"""

def seed(conn, pairs):
    rows=[]
    for sym,life in pairs.items():
        rows.extend([
            (sym,life,"tp1","PENDING","old-pending","old-ack",0,'{"tp1_pending":true}',"08:00","2026-12-22",EPOCH),
            (sym,life,"tp1","EXPIRED","latest",None,0,'{"tp1_pending":true}',"09:00",DAY,EPOCH),
            (sym,life,"tp2","PENDING","tp2-pending","broker-ack",0,'{"proof":"tp2"}',"09:00",DAY,EPOCH),
            (sym,life,"tp1","DONE","future",None,1,'{}',"00:00","2026-12-24",EPOCH),
            (sym,life,"tp1","DONE","foreign-epoch",None,1,'{}',"10:00",DAY,"foreign-epoch"),
            (sym,life+"-old","tp1","DONE","old-cycle",None,1,'{}',"10:00",DAY,EPOCH),
        ])
    # Specific crossed pair must not enter either symbol's state.
    keys=list(pairs)
    if len(keys)>1:
        rows.append((keys[0],pairs[keys[1]],"tp1","DONE","crossed",None,1,'{}',"10:00",DAY,EPOCH))
    conn.executemany("INSERT INTO us_profit_capture_lifecycle VALUES (?,?,?,?,?,?,?,?,?,?,?)",rows)

class Result:
    def __init__(self, rows): self.rows=rows
    def mappings(self): return self
    def all(self): return self.rows
class SQLiteEngine:
    def __init__(self):
        self.db=sqlite3.connect(":memory:")
        self.db.row_factory=sqlite3.Row
        self.db.execute(SCHEMA)
        self.calls=[]
        self.connections=0
        self.epoch_calls=0
        self.fail=False
    @contextmanager
    def connect(self):
        self.connections+=1
        yield self
    def execute(self, statement, params):
        sql=str(statement)
        self.calls.append((sql,dict(params)))
        if self.fail: raise RuntimeError("simulated DB read failure")
        if "DISTINCT ON (stage)" in sql:
            # SQLite doesn't support PostgreSQL DISTINCT ON; emulate ONLY the
            # legacy singleton reduction on its exact WHERE/ORDER BY inputs.
            sql=sql.replace("SELECT DISTINCT ON (stage)","SELECT")
            rows=[dict(r) for r in self.db.execute(sql,params)]
            by_stage={}
            for row in rows: by_stage.setdefault(row["stage"],row)
            return Result(list(by_stage.values()))
        return Result([dict(r) for r in self.db.execute(sql,params)])

def setup(monkeypatch,pairs,epoch=EPOCH):
    db=SQLiteEngine()
    seed(db.db,pairs)
    monkeypatch.setenv("KIS_ENV","practice")
    monkeypatch.setattr(repos,"_get_engine_or_none",lambda:db)
    def active(*_a,**_k):
        db.epoch_calls+=1
        return epoch
    monkeypatch.setattr(repos,"_active_us_epoch",active)
    monkeypatch.setattr(repos,"_MEM_PROFIT_CAPTURE_STATE",{})
    return db

@pytest.mark.parametrize("size",[2,3,10,20,30])
def test_batched_tp_state_exact_parity_and_round_trips(monkeypatch,size):
    symbols=["DHR","TMO"]+[f"S{i:02}" for i in range(size-2)]
    pairs={sym:"fixture-cycle-"+sym for sym in symbols}
    db=setup(monkeypatch,pairs)
    monkeypatch.setenv("US_PROFIT_CAPTURE_BATCH_READ","0")
    old=repos.load_us_profit_capture_state(DAY,symbols,pairs)
    assert len(db.calls)==size and db.epoch_calls==size
    db.calls.clear();db.epoch_calls=0;db.connections=0
    monkeypatch.setenv("US_PROFIT_CAPTURE_BATCH_READ","1")
    new=repos.load_us_profit_capture_state(DAY,symbols,pairs)
    assert new==old
    assert (len(db.calls),db.epoch_calls,db.connections)==(1,1,1)
    for sym,row in new.items():
        assert row["position_lifecycle_id"]==pairs[sym]
        assert row["tp1_order_key"]=="latest"
        assert not row["tp1_pending"] and not row["tp1_done"]
        assert row["tp2_pending"] and row["tp2_broker_order_no"]=="broker-ack"

def test_mixed_legacy_duplicate_and_no_stage(monkeypatch):
    pairs={"DHR":"cy-dhr","TMO":"cy-tmo"}
    db=setup(monkeypatch,pairs)
    all_pairs={**pairs,"NONE":"cy-none"}
    result=repos.load_us_profit_capture_state(DAY,["DHR","TMO","DHR","NONE","LEGACY",""],all_pairs)
    assert set(result)=={"DHR","TMO","NONE","LEGACY"}
    assert not result["NONE"]["tp1_pending"]
    assert result["LEGACY"]["position_lifecycle_id"]=="LEGACY"
    assert len(db.calls)==1

def test_batch_db_error_never_retries_or_uses_memory(monkeypatch):
    db=setup(monkeypatch,{"DHR":"cy-dhr","TMO":"cy-tmo"})
    db.fail=True
    with pytest.raises(RuntimeError,match="simulated DB read failure"):
        repos.load_us_profit_capture_state(DAY,["DHR","TMO"],{"DHR":"cy-dhr","TMO":"cy-tmo"})
    assert len(db.calls)==1

def test_no_epoch_no_batch_and_no_cross_scope_change(monkeypatch):
    pairs={"DHR":"cy-dhr","TMO":"cy-tmo"}
    db=setup(monkeypatch,pairs,epoch=None)
    result=repos.load_us_profit_capture_state(DAY,list(pairs),pairs)
    assert len(db.calls)==2 and all("DISTINCT ON (stage)" in q for q,_ in db.calls)

def test_supplied_transaction_and_real_mode_keep_singleton(monkeypatch):
    pairs={"DHR":"cy-dhr","TMO":"cy-tmo"}
    db=setup(monkeypatch,pairs)
    repos.load_us_profit_capture_state(DAY,list(pairs),pairs,_conn=db)
    assert len(db.calls)==2 and db.connections==0
    db.calls.clear()
    monkeypatch.setenv("KIS_ENV","real")
    repos.load_us_profit_capture_state(DAY,list(pairs),pairs)
    assert len(db.calls)==2

def test_postgres_actual_query_equals_singletons_in_ci(monkeypatch):
    """Only CI's disposable local PostgreSQL service; transaction temp table."""
    import os
    import sqlalchemy as sa
    url=os.getenv("PBCORE_TEST_POSTGRES_URL")
    if not url:
        pytest.skip("isolated PostgreSQL test URL unavailable")
    parsed=sa.engine.make_url(url)
    if (parsed.get_backend_name()!="postgresql" or parsed.host not in {"localhost","127.0.0.1","::1"}
            or not parsed.database or not ("test" in parsed.database or "ci" in parsed.database)
            or os.getenv("GITHUB_ACTIONS")!="true"):
        pytest.skip("only GitHub Actions disposable loopback test DB accepted")
    engine=sa.create_engine(url)
    try:
        with engine.connect() as conn, conn.begin():
            conn.execute(sa.text(SCHEMA.replace("CREATE TABLE","CREATE TEMP TABLE")+" ON COMMIT DROP"))
            fixture=sqlite3.connect(":memory:")
            fixture.execute(SCHEMA)
            pairs={"DHR":"fixture-dhr","TMO":"fixture-tmo"}
            seed(fixture,pairs)
            rows=list(fixture.execute("SELECT * FROM us_profit_capture_lifecycle"))
            fixture.close()
            for row in rows:
                conn.execute(sa.text("INSERT INTO us_profit_capture_lifecycle VALUES ("+
                    ",".join(f":p{i}" for i in range(len(row)))+")"),
                    {f"p{i}":value for i,value in enumerate(row)})
            class LocalTransaction:
                @contextmanager
                def connect(self):
                    yield conn
            monkeypatch.setenv("KIS_ENV","practice")
            monkeypatch.setattr(repos,"_get_engine_or_none",lambda:LocalTransaction())
            monkeypatch.setattr(repos,"_active_us_epoch",lambda *_a,**_k:EPOCH)
            monkeypatch.setattr(repos,"_MEM_PROFIT_CAPTURE_STATE",{})
            monkeypatch.setenv("US_PROFIT_CAPTURE_BATCH_READ","0")
            baseline=repos.load_us_profit_capture_state(DAY,list(pairs),pairs)
            monkeypatch.setenv("US_PROFIT_CAPTURE_BATCH_READ","1")
            assert repos.load_us_profit_capture_state(DAY,list(pairs),pairs)==baseline
    finally:
        engine.dispose()

def test_native_profit_evaluator_same_intent_and_duplicate_fence(monkeypatch):
    from datetime import datetime, timezone
    from trader.us.market_state_overlay import build_profit_capture_intents
    pairs={"DHR":"fixture-dhr","TMO":"fixture-tmo"}
    db=setup(monkeypatch,pairs)
    # Original logs show DHR holding one share and TMO five; the original
    # lifecycle rows are not available, so this is explicitly reconstructed.
    auth={"broker_avg_price_source":"kis_pchs_avg_pric","broker_avg_price_currency":"USD",
          "broker_avg_price_asof":datetime.now(timezone.utc).isoformat(),
          "balance_source":"kis_balance_authoritative","authoritative_positions":True}
    positions=[dict(symbol="DHR",qty=1,orderable_qty=1,broker_avg_price=100,current_price_usd=104,
                    position_lifecycle_id=pairs["DHR"],**auth),
               dict(symbol="TMO",qty=5,orderable_qty=5,broker_avg_price=691.166,current_price_usd=719,
                    position_lifecycle_id=pairs["TMO"],**auth)]
    ctx={"market_state":"STRONG_RISK_ON","profit_capture_enabled":True}
    def decisions(flag):
        monkeypatch.setenv("US_PROFIT_CAPTURE_BATCH_READ",flag)
        intents=build_profit_capture_intents(positions,ctx,trade_date=DAY,defer_pending_until_claim=True)
        return [(i.get("symbol"),i.get("qty"),i.get("reason")) for i in intents]
    # Missing durable attempt lineage must remain blocked; no TMO bypass.
    assert decisions("0")==decisions("1")==[]
    # A fresh lifecycle with no original attempt reaches the same native TP
    # decision, while its foreign-epoch/crossed/old-cycle rows remain.
    db.db.execute("DELETE FROM us_profit_capture_lifecycle WHERE symbol='TMO' AND position_lifecycle_id=? AND trading_epoch_id=? AND trade_date<=?", (pairs["TMO"],EPOCH,DAY))
    expected=decisions("0")
    assert expected and expected[0][0]=="TMO"
    assert decisions("1")==expected
    db.db.execute("INSERT INTO us_profit_capture_lifecycle VALUES (?,?,?,?,?,?,?,?,?,?,?)",("TMO",pairs["TMO"],"tp1","PENDING","new","broker-ack",0,"{}","10:00",DAY,EPOCH))
    assert decisions("0")==decisions("1")==[]
