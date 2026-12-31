"""Combined native current TP and terminal receipt proof exclusivity.

The underlying C and D production PG fixtures both run on this exact tree.
No native broker, operating DB or account.
"""
import os
from datetime import date
import pytest
from sqlalchemy import text
from tests.us.test_us_tp_stage_reserve_current_proof_20261231 import (
    amgn_pg_engine,init,ids,seed,reserve,TD,HASH,EPOCH,PORTFOLIO,
)
from trader.execution_state import SemanticActionIdentity
from trader.us.db import repos
from trader.us.execution.completed_claim_replay import USCompletedFillScope

pytestmark=pytest.mark.skipif(not os.getenv("PBCORE_TEST_POSTGRES_URL"),
                             reason="isolated native PostgreSQL required")

@pytest.mark.parametrize("arm",["0","1"])
def test_current_and_terminal_proofs_cannot_be_combined_before_native_submit(amgn_pg_engine,monkeypatch,arm):
    e=amgn_pg_engine;init(e,monkeypatch)
    monkeypatch.setenv("US_TP_SUBMITTED_HISTORY_PROJECTION",arm)
    identity=SemanticActionIdentity("practice",HASH,"US",EPOCH,"US_STANDARD",
        "combined-proof-cycle","tp1",date.fromisoformat(TD))
    p=ids(0,cycle=identity.lifecycle_id,action=identity.action_key)
    seed(e,p);assert reserve(p)
    current={"client_order_key":p["key"],"requested_qty":p["qty"]}
    # Deliberately contradictory proof objects. The mixed call must fail
    # BEFORE any economic row changes even if the types are otherwise valid.
    terminal=USCompletedFillScope(HASH,EPOCH,PORTFOLIO,p["cycle"],p["key"],
        p["attempt"],TD,p["sym"],"tp1","0000000123",p["qty"])
    def locked_snapshot(conn):
        return (conn.execute(text("SELECT action_state,active_attempt_id,target_qty,cumulative_filled_qty FROM us_execution_claims WHERE action_key=:action"),p).one(),
                conn.execute(text("SELECT attempt_state,requested_qty,authoritative,cumulative_filled_qty FROM us_execution_attempts WHERE attempt_id=:attempt"),p).one())
    options=dict(attempt_id=p["attempt"],state="SUBMITTED",cumulative_filled_qty=None,
                 authoritative=False,_native_us_tp_pre_io=current,_verified_us_terminal_sell_scope=terminal)
    with e.begin() as c:
        before=locked_snapshot(c)
        for fn in (repos.record_execution_action_observation,repos._execution_claim_repo().record_observation):
            with pytest.raises(ValueError,match="US_CLAIM_MUTUALLY_EXCLUSIVE_OBSERVATION_PROOFS"):
                fn(identity,_conn=c,**options)
            assert locked_snapshot(c)==before
        # A normal exact current C proof still succeeds, without using D.
        repos.record_execution_action_observation(identity,_conn=c,
                attempt_id=p["attempt"],state="SUBMITTED",cumulative_filled_qty=None,
                authoritative=False,_native_us_tp_pre_io=current)
        after=locked_snapshot(c)
        assert after[0][0]=="IN_FLIGHT" and after[0][1]==p["attempt"]
        assert after[1][0]=="SUBMITTED" and after[1][1]==p["qty"] and after[1][2] is False
        assert c.execute(text("SELECT COUNT(*) FROM us_orders")).scalar_one()==0
        assert c.execute(text("SELECT COUNT(*) FROM us_fills")).scalar_one()==0
        # A retry of the same current proof is never authorized.
        with pytest.raises(RuntimeError,match="US_TP_NATIVE_SUBMIT_ATTEMPT_FENCED"):
            repos.record_execution_action_observation(identity,_conn=c,
                attempt_id=p["attempt"],state="SUBMITTED",cumulative_filled_qty=None,
                authoritative=False,_native_us_tp_pre_io=current)
        assert locked_snapshot(c)==after
