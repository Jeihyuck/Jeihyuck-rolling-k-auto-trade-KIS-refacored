"""Native cycle accounting query scope: no cache, exact Python attribution remains."""
from datetime import date
from dataclasses import replace
import json
import sqlite3
import pytest
from sqlalchemy import create_engine, text
from trader.us.infinite.repository import InfiniteRepository
from trader.us.infinite.models import InfiniteState, Status
from trader.us.infinite.config import InfiniteConfig
from trader.us.infinite.strategy import evaluate
from trader.us.infinite.models import PositionSnapshot

TODAY=date(2026,12,23)
# Intentional SQL LIKE wildcards, escape character, and case distractors.
CYCLE='cycle_%!x'
STATE=InfiniteState(cycle_id=CYCLE,cycle_start_date=date(2026,11,24),status=Status.ACTIVE,
                    anchor_price=50.691,core_filled_notional=1470.045,last_buy_date=date(2026,12,21),
                    cycle_age_trading_days=29, metadata={'remaining_units':34})


def _db(n=100):
    e=create_engine('sqlite:///:memory:',connect_args={'detect_types':sqlite3.PARSE_DECLTYPES})
    with e.begin() as c:
        c.execute(text('CREATE TABLE us_fills (trade_date DATE, side TEXT, qty INTEGER, price_usd REAL, meta TEXT, client_order_key TEXT, order_no TEXT, symbol TEXT, trading_epoch_id TEXT, filled_at TEXT, created_at TEXT)'))
        c.execute(text('CREATE TABLE us_order_intents (client_order_key TEXT, trading_epoch_id TEXT, strategy TEXT, meta TEXT)'))
        c.execute(text('CREATE TABLE us_orders (client_order_key TEXT, trading_epoch_id TEXT, meta TEXT)'))
        def add(i, cycle, *, side='BUY', qty=1, price=50.691, epoch='e', key=None, active=True, book='TQQQ_INFINITE', day=TODAY, policy=None):
            key=key or f'TQQQ_INF_V3:{cycle}:{i}'
            meta={'book':book,'cycle_id':cycle,'strategy':'TQQQ_INFINITE_V3', 'fill_evidence_type':'KIS_ORDER_CUMULATIVE_ACTUAL','accounting_active':active}
            if side=='SELL':meta['desired_profit_stage']='TP1_SUBMITTED'
            if policy:meta['policy_action']=policy
            c.execute(text('INSERT INTO us_fills VALUES (:d,:s,:q,:p,:m,:k,:o,\'TQQQ\',:e,:t,:t)'),dict(d=day,s=side,q=qty,p=price,m=json.dumps(meta),k=key,o=str(i),e=epoch,t=f'{i:07d}'))
            c.execute(text('INSERT INTO us_order_intents VALUES (:k,:e,\'TQQQ_INFINITE_V3\',:m)'),dict(k=key,e=epoch,m=json.dumps(meta)))
            c.execute(text('INSERT INTO us_orders VALUES (:k,:e,:m)'),dict(k=key,e=epoch,m=json.dumps(meta)))
        add(1,CYCLE,qty=29,day=date(2026,12,21),policy='REBOUND_PROBE')
        add(2,CYCLE,side='SELL',qty=20,price=53.24,active=False) # retired accounting treated as legacy stage proof exactly as before
        add(3,CYCLE,qty=2,book='WRONG') # exact prefix, attribution rejected
        add(4,CYCLE,qty=19,epoch='other')
        for i in range(10,10+n):add(i,'cycleABCx',qty=100,price=1)
        add(10+n,'cycle_%!x2',qty=100,price=1)
        add(11+n,CYCLE,qty=100,price=1,key='MANUAL')
    return e


class MeasuredRepository(InfiniteRepository):
    def __init__(self,engine,epoch='e'):
        super().__init__(engine);self.epoch=epoch;self.transferred=[]
    def _epoch_id(self,*a,**k):return self.epoch
    def _summarize_fill_rows(self,rows,state,day):
        self.transferred.append(len(rows))
        return super()._summarize_fill_rows(rows,state,day)


@pytest.mark.parametrize('n',[30,100,300])
def test_cycle_scope_exact_parity_and_bounded_rows(monkeypatch,n):
    monkeypatch.setenv('KIS_ENV','practice');e=_db(n);r=MeasuredRepository(e)
    def run(flag):
        monkeypatch.setenv('US_TQQQ_EXACT_CYCLE_FILL_QUERY',flag);r.transferred.clear()
        stats=r.cycle_fill_stats(STATE,TODAY);acct=r.fill_accounting(STATE,TODAY)
        state=r.reconcile_metadata(STATE,trading_date=TODAY,broker_qty=29,broker_average_price=50.691,core_cap=7500)
        decision=evaluate(config=InfiniteConfig(enabled=True),state=state,position=PositionSnapshot(qty=29,orderable_qty=29,average_price=50.691,price=53.245),trading_date=TODAY,overlay={'market_state':'RISK_OFF'},entry_allowed=False,effective_regime_name='RISK_OFF')
        return stats,acct,state,decision,list(r.transferred)
    try:
        b=run('0');a=run('1');assert b[:4]==a[:4]
        assert b[0]['confirmed_buy_shares']==29 and b[0]['last_profit_stage']=='TP1_FILLED'
        assert b[1][0]==29*50.691
        assert a[3].action.value=='SELL' and a[3].qty==20 and a[3].reason=='TAKE_PROFIT_TP1_DEFENSE'
        assert b[4]==[n+5]*3
        assert a[4]==[3]*3
        print(f'n={n} transferred rows {b[4]} -> {a[4]}, decision={a[3].action}:{a[3].qty}:{a[3].reason}')
    finally:e.dispose()

@pytest.mark.parametrize('env,epoch,cycle',[('real','e',CYCLE),('practice',None,CYCLE),('practice','e',None)])
def test_other_scope_unchanged(monkeypatch,env,epoch,cycle):
    monkeypatch.setenv('KIS_ENV',env);e=_db();r=MeasuredRepository(e,epoch);s=replace(STATE,cycle_id=cycle)
    try:
        monkeypatch.setenv('US_TQQQ_EXACT_CYCLE_FILL_QUERY','0');b=r.cycle_fill_stats(s,TODAY);before=r.transferred[-1]
        monkeypatch.setenv('US_TQQQ_EXACT_CYCLE_FILL_QUERY','1');a=r.cycle_fill_stats(s,TODAY)
        assert a==b and before==r.transferred[-1]
    finally:e.dispose()


def test_new_fill_is_fetched_between_calls(monkeypatch):
    monkeypatch.setenv('KIS_ENV','practice');monkeypatch.setenv('US_TQQQ_EXACT_CYCLE_FILL_QUERY','1')
    e=_db();r=MeasuredRepository(e)
    try:
        assert r.cycle_fill_stats(STATE,TODAY)['confirmed_buy_shares']==29
        with e.begin() as conn:conn.execute(text("UPDATE us_fills SET qty=30 WHERE order_no='1' AND trading_epoch_id='e'"))
        assert r.cycle_fill_stats(STATE,TODAY)['confirmed_buy_shares']==30
        assert r.fill_accounting(STATE,TODAY)[0]==30*50.691
    finally:e.dispose()
