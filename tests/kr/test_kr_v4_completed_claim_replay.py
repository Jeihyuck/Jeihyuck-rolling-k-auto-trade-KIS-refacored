"""Exact authoritative settled KR practice claims don't need duplicate writes."""
from datetime import date
import sqlalchemy as sa
import pytest
from trader.execution_claims import DurableExecutionClaimRepo, build_execution_claim_tables
from trader.execution_state import SemanticActionIdentity
from tests.kr.test_kr_v4_native_reconcile_perf_regression import _scenario


@pytest.mark.parametrize('n', [3,10,20,30])
def test_native_replay_skips_only_exact_completed_claims(monkeypatch,n):
    monkeypatch.setenv('KR_RECONCILE_COMPLETED_CLAIM_NOOP','0')
    old=_scenario(monkeypatch,n,True)
    monkeypatch.setenv('KR_RECONCILE_COMPLETED_CLAIM_NOOP','1')
    new=_scenario(monkeypatch,n,True)
    assert old[3:]==new[3:]
    for table in ('execution_claims','execution_attempts'):
        assert old[1][0].get(table,0)==n*5
        assert new[1][0].get(table,0)==0
        assert new[0][0].get(table,0)>0
    print(f'Native {n}: old={old[1][0]} new={new[1][0]}')

@pytest.mark.parametrize('env,market,owner,side,enabled,authoritative,qty,state,expect',[
    ('practice','KR','PB1','SELL',True,True,10,'FILLED',0),
    ('practice','KR','PB1','SELL',False,True,10,'FILLED',2),
    ('real','KR','PB1','SELL',True,True,10,'FILLED',2),
    ('practice','US','PB1','SELL',True,True,10,'FILLED',2),
    ('practice','KR','INFINITE','SELL',True,True,10,'FILLED',2),
    ('practice','KR','PB1','BUY',True,True,10,'FILLED',2),
    ('practice','KR','PB1','SELL',True,False,10,'FILLED',2),
    ('practice','KR','PB1','SELL',True,True,9,'FILLED',2),
    ('practice','KR','PB1','SELL',True,True,None,'FILLED',2),
])
def test_exact_terminal_guard(monkeypatch,env,market,owner,side,enabled,authoritative,qty,state,expect):
    monkeypatch.setenv('KR_RECONCILE_COMPLETED_CLAIM_NOOP',str(int(enabled)))
    e=sa.create_engine('sqlite:///:memory:'); m=sa.MetaData()
    a,b=build_execution_claim_tables(m,'execution_claims','execution_attempts');m.create_all(e)
    repo=DurableExecutionClaimRepo(e,a,b)
    identity=SemanticActionIdentity(env=env,market=market,account_id='test',trading_epoch_id='e',strategy_owner=owner,lifecycle_id='p',action=f'{side}:TP1',trade_date=date(2026,12,24))
    assert repo.acquire(identity,attempt_id='attempt',requested_qty=10).acquired
    previous=repo.record_observation(identity,attempt_id='attempt',state='FILLED',cumulative_filled_qty=10,authoritative=True)
    writes=[]
    @sa.event.listens_for(e,'before_cursor_execute')
    def count(*args):
        if args[2].lstrip().upper().startswith('UPDATE '):writes.append(args[2])
    try:
        actual=repo.record_observation(identity,attempt_id='attempt',state=state,cumulative_filled_qty=qty,authoritative=authoritative)
        assert actual==previous
        assert len(writes)==expect
    finally:e.dispose()


def test_partial_fill_and_first_authoritative_terminal_transition_still_written(monkeypatch):
    monkeypatch.setenv('KR_RECONCILE_COMPLETED_CLAIM_NOOP','1')
    old=_scenario(monkeypatch,3,True,mixed=True)
    assert any(p[1:3]==('OPEN',7) for p in old[3]['positions'])
    assert all(p[1:3]==('CLOSED',0) for p in old[4]['positions'])
    assert old[2][0].get('execution_claims',0)>0
    assert old[2][0].get('execution_attempts',0)>0
