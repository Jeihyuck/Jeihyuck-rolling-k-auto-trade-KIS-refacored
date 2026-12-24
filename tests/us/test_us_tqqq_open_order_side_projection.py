"""Actual native SQLite open-order query + isolated sleeve fake order routing."""
from datetime import date
import json
import pytest
from sqlalchemy import create_engine, text, event
from trader.us.infinite.repository import InfiniteRepository
from trader.us.infinite.models import InfiniteState, Status
from trader.us.infinite.integration import run_sleeve
from tests.us.test_us_tqqq_infinite_integration import FakeRepository, market

DAY=date(2026,12,23)
CYCLE="owned"

def db(n=30):
    engine=create_engine("sqlite:///:memory:")
    with engine.begin() as conn:
        conn.execute(text("CREATE TABLE us_orders(symbol TEXT,client_order_key TEXT,side TEXT,status TEXT,trading_epoch_id TEXT,meta TEXT)"))
        payload=json.dumps({"irrelevant_audit":"a"*4096})
        for i in range(n):
            conn.execute(text("INSERT INTO us_orders VALUES ('TQQQ',:k,:s,:st,'e',:m)"),dict(k=f"TQQQ_INF_V3:{CYCLE}:{i}",s="BUY" if i%2 else "SELL",st=["INTENT","SUBMITTED","ACK","OPEN","PENDING","PARTIALLY_FILLED","RECONCILE_PENDING","ACK_DB_FAILED"][i%8],m=payload))
        for symbol,key,side,status,epoch in [
            ("TQQQ","TQQQ_INF_V3:other:1","SELL","OPEN","e"),
            ("TQQQ","TQQQ_INF_V3:owned:expired","SELL","EXPIRED","e"),
            ("TQQQ","TQQQ_INF_V3:owned:filled","BUY","FILLED","e"),
            ("TQQQ","TQQQ_INF_V3:owned:wrong_epoch","SELL","OPEN","other"),
            ("QQQ","TQQQ_INF_V3:owned:wrong_symbol","SELL","OPEN","e"),
        ]:
            conn.execute(text("INSERT INTO us_orders VALUES (:sym,:k,:s,:st,:e,:m)"),dict(sym=symbol,k=key,s=side,st=status,e=epoch,m=payload))
    return engine

class ActualRepo(InfiniteRepository):
    def __init__(self,engine,epoch="e"):
        super().__init__(engine); self.epoch=epoch
        self.state=InfiniteState(cycle_id=CYCLE,status=Status.ACTIVE,anchor_price=59.355,
                                  core_filled_notional=1470.045,cycle_age_trading_days=29,
                                  metadata={"units_used":6,"strategy_owner":"TQQQ_INFINITE","sleeve_id":"TQQQ_INFINITE"})
        self.legacy_calls=0
    def _epoch_id(self,*a,**kw):return self.epoch
    def ensure_schema(self):pass
    def load_state(self,**kw):return self.state
    def reconcile_metadata(self,state,**kw):return state
    def save_state(self,state):self.state=state
    def load_open_orders(self,**kw):
        self.legacy_calls+=1
        return super().load_open_orders(**kw)
    def pending_buy_notional(self,*args):return 25
    def fill_accounting(self,*args):return 1470.045,0,0,None,None
    def has_pending_infinite_order(self,*args):return False

@pytest.mark.parametrize("n",[3,10,30,100])
def test_projection_same_fences_no_large_metadata(monkeypatch,n):
    monkeypatch.setenv("KIS_ENV","practice")
    e=db(n);r=ActualRepo(e)
    try:
        old=r.load_open_orders(symbol="TQQQ",cycle_id=CYCLE)
        assert len(old)==n
        assert sum(len(x["meta"]) for x in old)==n*len(old[0]["meta"])
        r.legacy_calls=0
        statements=[]
        @event.listens_for(e, "before_cursor_execute")
        def capture(conn,cursor,statement,parameters,context,executemany):
            statements.append(statement)
        sides=r.load_open_order_sides(symbol="TQQQ",cycle_id=CYCLE)
        assert sides=={str(o["side"]).upper() for o in old}
        assert r.legacy_calls==0
        assert len(statements)==1 and "SELECT DISTINCT side FROM us_orders" in statements[0]
        # A subsequent query must see new state, no tick or process cache.
        with e.begin() as c:c.execute(text("UPDATE us_orders SET status='FILLED' WHERE trading_epoch_id='e' AND symbol='TQQQ' AND client_order_key LIKE 'TQQQ_INF_V3:owned:%'"))
        assert r.load_open_order_sides(symbol="TQQQ",cycle_id=CYCLE)==set()
    finally:e.dispose()

@pytest.mark.parametrize("env,epoch",[("real","e"),("practice",None)])
def test_non_scoped_path_uses_existing_query(monkeypatch,env,epoch):
    monkeypatch.setenv("KIS_ENV",env)
    e=db(3);r=ActualRepo(e,epoch)
    try:
        expected={str(o["side"]).upper() for o in r.load_open_orders(symbol="TQQQ",cycle_id=CYCLE)}
        r.legacy_calls=0
        statements=[]
        @event.listens_for(e,"before_cursor_execute")
        def capture(conn,cursor,statement,parameters,context,executemany):
            statements.append(statement)
        assert r.load_open_order_sides(symbol="TQQQ",cycle_id=CYCLE)==expected
        assert len(statements)==1 and "SELECT * FROM us_orders" in statements[0]
    finally:e.dispose()

@pytest.mark.parametrize("n",[0,3])
def test_native_sleeve_uses_projection_without_changing_sell_decision(monkeypatch,n):
    monkeypatch.setenv("KIS_ENV","practice")
    monkeypatch.setenv("US_TQQQ_INFINITE_ENABLED","1")
    monkeypatch.setenv("US_TQQQ_INFINITE_REAL_ORDER","1")
    records=[]
    for flag in ("0","1"):
        monkeypatch.setenv("US_TQQQ_OPEN_ORDER_SIDE_PROJECTION",flag)
        e=db(n);r=ActualRepo(e);sent=[]
        try:
            out=run_sleeve(positions=[{"symbol":"TQQQ","qty":29,"orderable_qty":29,"avg_price":50.691,
                                       "authoritative_positions":True,"balance_source":"kis_balance_authoritative"}],
                price=53.245,trading_date=DAY,overlay=market("RISK_OFF",enforce_authoritative_preorder_balance=True),
                repository=r,route=lambda i:(sent.append(i) or {"status":"ACK"}))
            records.append((out.get("decision"),[(i["side"],i["qty"],i["reason"]) for i in sent],r.legacy_calls))
        finally:e.dispose()
    assert records[0][:2]==records[1][:2]
    assert records[0][2]==1 and records[1][2]==0
    if n==0:
        assert records[1][0].reason=="TAKE_PROFIT_TP1_DEFENSE"
        assert records[1][1]==[("SELL",20,"TAKE_PROFIT_TQQQ_INFINITE")]
    else: assert records[1][1]==[]
