"""Offline product runner regression for the practice-only protective wait."""
from datetime import datetime
import socket
import sys
from types import SimpleNamespace as NS
from zoneinfo import ZoneInfo

import pytest
import requests


class CrossedStage4(BaseException):
    """Stop at the first fill-read boundary after Stage4; never reach orders."""


@pytest.mark.parametrize("kind,flag,deadline,ready,error,expected", [
    ("profit","1",70,38,"US_STAGE4_WRITER_STALE",(True,38,39)),
    ("stop","1",70,38,"US_STAGE4_WRITER_NOT_READY",(True,38,39)),
    (None,"1",70,38,"US_STAGE4_WRITER_STALE",(False,3,13)),
    ("profit","0",70,38,"US_STAGE4_WRITER_STALE",(False,3,13)),
    ("profit","1",27,38,"US_STAGE4_WRITER_STALE",(False,12,13)),
    ("profit","1",15,38,"US_STAGE4_WRITER_STALE",(False,0,0)),
    ("profit","1",70,46,"US_STAGE4_WRITER_STALE",(False,45,46)),
    ("profit","1",70,38,"US_STAGE4_WRITER_GENERATION_MISMATCH",(False,3,4)),
    ("profit","1",70,38,"US_STAGE4_WORKER_PROCESS_DEAD",(False,0,1)),
    ("profit","1",70,0,"slow_success",(False,50,1)),
])
def test_stage4_product_tick(monkeypatch,kind,flag,deadline,ready,error,expected):
    from trader.us import data_provider, market_calendar, budget
    from trader.us.db import repos
    from trader.us.execution import reconcile, stage4_lifecycle as lifecycle
    from trader.us.runner import trade_tick_runner as runner

    elapsed=[0.0]
    reads=[]
    identity=dict(symbol="CME",strategy_owner="US_STANDARD",position_lifecycle_id="cycle",
                  position_cycle_id="cycle",portfolio_epoch_id="port",
                  trading_epoch_id="epoch",broker_account_hash="test")

    def forbid(*a,**kw):
        pytest.fail("real network forbidden")

    def read(*,env,max_age_seconds):
        assert env=="practice" and max_age_seconds==30.0
        reads.append(elapsed[0])
        if error == "slow_success":
            elapsed[0] += 50
        elif elapsed[0]<ready:
            raise RuntimeError(error)
        return dict(worker_state="READY",reconcile_status="OK",replay_status="OK",
                    writer_generation="test")

    def sleep(seconds):
        elapsed[0]+=seconds

    def fill(*a,**kw):
        local=sys._getframe(1).f_locals
        assert (local["entry_can_proceed"],local["session_entry_allowed"],
                local["tqqq_policy_override_allowed"])==(False,False,False)
        assert local["_stage4_health"]["worker_state"]=="READY"
        raise CrossedStage4

    actual_poll=lifecycle.read_stage4_tick_health_with_bounded_retry

    def poll(**kwargs):
        return actual_poll(health_reader=read,clock=lambda:elapsed[0],sleeper=sleep,**kwargs)

    for k,v in dict(KIS_ENV="practice",WSL_RUN_MARKET="US",US_RECONCILE_WORKER_MODE="WORKER",
                    US_EARLY_HARD_STOP_PILOT_ENABLED="1",US_ENTRY_PROTECTIVE_INTERRUPT_ENABLED="1",
                    US_PRACTICE_PROTECTIVE_STAGE4_WAIT=flag,US_STAGE4_HEALTH_MAX_AGE_SEC="30",
                    US_STAGE4_TICK_HEALTH_RETRY_SEC="3",US_WS_COLLECTOR_ENABLED="0").items():
        monkeypatch.setenv(k,v)
    patches=[
        (requests.sessions.Session,"request",forbid),(socket.socket,"connect",forbid),
        (requests,"post",forbid),
        (data_provider,"USDataProvider",lambda **kw:NS(get_orderable_cash=lambda **kw:100)),
        (market_calendar,"now_ny",lambda:datetime(2026,12,15,10,tzinfo=ZoneInfo("America/New_York"))),
        (market_calendar,"is_us_trading_day",lambda *a:True),
        (market_calendar,"market_phase",lambda *a:"REGULAR_MID"),
        (budget,"resolve_us_order_budget",lambda *a:dict(effective_order_budget_usd=100)),
        (reconcile,"reconcile_positions",lambda **kw:dict(status="OK",position_symbols=["CME"],
                                                           positions=[identity],position_count=1)),
        (lifecycle,"read_stage4_tick_health_with_bounded_retry",poll),
        (repos,"load_today_fills",fill),(runner,"time",NS(monotonic=lambda:elapsed[0])),
        (runner,"_prior_failed_orders_require_reconcile_only",lambda *a:False),
        (runner,"_journal_has_unrecovered_buy_ack",lambda *a:False),
    ]
    for obj,key,val in patches:
        monkeypatch.setattr(obj,key,val)
    options=dict(tick_deadline_monotonic=deadline,entry_can_proceed=True,
                 session_entry_allowed=True,tqqq_policy_override_allowed=True)
    if kind:
        options.update(protective_wakeup_identity=identity,protective_wakeup_kind=kind)
    if expected[0]:
        with pytest.raises(CrossedStage4):
            runner.run_trade_tick(**options)
    else:
        result=runner.run_trade_tick(**options)
        assert result["reason"]=="stage4_worker_evidence_unavailable"
        assert result["orders"]==[] and result["orders_sent"]==0
    assert (elapsed[0],len(reads))==expected[1:]
