"""Validation-only typed normal minute WAIT boundaries."""
from copy import deepcopy
import pytest
from trader.us.entry_timing import hot_event_evaluator as hot

MINUTE="2026-12-29T10:20:00-05:00"
FOCUS={"kind":"minute_slot","generation":"native-generation","pairs":[["AAA","NYSE",MINUTE]]}
BLOCK={"symbol":"AAA","reason":"reversal_not_confirmed","state":"WAIT","block_stage":"intent_generation"}
OP={"symbol":"AAA","family":"ENTRY_PULLBACK","state":"WAIT","reason":"reversal_not_confirmed",
    "verified_bars":50,"last_completed_bar_et":MINUTE,"last_completed_bar_age_sec":82,"observed_at_et":"2026-12-29T10:21:22-05:00",
    "opening_coverage":{"observed_1m":30}}
def status(**overrides):
    params=dict(eligible_rows=[{"symbol":"AAA"}],blocked_rows=[dict(BLOCK)],
      evaluated_symbols=["AAA"],engine_completed=True,entry_intents=[],opportunity_rows=[deepcopy(OP)])
    params.update(overrides)
    return hot.classify_locked_minute_symbol_results(FOCUS,**params)[0]["status"]

@pytest.mark.parametrize("family,reason",[("ENTRY_PULLBACK","reversal_not_confirmed"),("ENTRY_MOMENTUM","reversal_not_confirmed"),("ENTRY_BREAKOUT","breakout_not_confirmed")])
def test_typed_native_strategy_wait_exact(family,reason):
    assert status(blocked_rows=[{**BLOCK,"reason":reason}],opportunity_rows=[{**OP,"family":family,"reason":reason}])=="EVALUATED_WAIT"

@pytest.mark.parametrize("change",[
    {"opportunity_rows":[]},{"opportunity_rows":[{k:v for k,v in OP.items() if k!="observed_at_et"}]},
    {"opportunity_rows":[{**OP,"observed_at_et":"2026-12-29T10:21:22"}]},
    {"opportunity_rows":[{**OP,"observed_at_et":"2026-12-29T10:23:01-05:00"}]},
    {"opportunity_rows":[{**OP,"observed_at_et":"2026-12-30T10:21:22-05:00"}]},
    {"opportunity_rows":[{**OP,"observed_at_et":"2026-12-29T10:21:59-05:00"}]},{"opportunity_rows":[{**OP,"last_completed_bar_et":"2026-12-29T10:21:00-05:00"}]},
    {"opportunity_rows":[{**OP,"last_completed_bar_et":"2026-12-29T10:20:00"}]},
    {"opportunity_rows":[{**OP,"last_completed_bar_age_sec":181}]},
    {"opportunity_rows":[{**OP,"last_completed_bar_age_sec":11}]},
    {"opportunity_rows":[{**OP,"verified_bars":29}]},
    {"opportunity_rows":[{**OP,"opening_coverage":{"observed_1m":29}}]},
    {"opportunity_rows":[{**OP,"family":"ENTRY_BREAKOUT"}]},
    {"opportunity_rows":[{**OP,"state":"WATCH"}]},
    {"opportunity_rows":[OP,OP]},
    {"blocked_rows":[]},
    {"blocked_rows":[{**BLOCK,"state":"UNKNOWN"}]},
    {"blocked_rows":[BLOCK,BLOCK]},
    {"blocked_rows":[{**BLOCK,"block_stage":"preflight"}]},
    {"eligible_rows":[]},
    {"evaluated_symbols":[]},
    {"engine_completed":False},
    {"entry_intents":[{"symbol":"AAA","side":"BUY"}]},
])
def test_missing_partial_or_contradictory_wait_proof_never_done(change):
    assert status(**change)=="NOT_EVALUATED"

@pytest.mark.parametrize("reason",["spread_exceeds_limit","fresh_broker_quote_missing","recent_minute_bars_stale",
    "opening_minute_bars_insufficient","stop_reference_too_far","unfavorable_reference_reward_risk","entry_ceiling_below_ask"])
def test_real_risk_or_data_gate_remains_pre_send_blocked(reason):
    assert status(blocked_rows=[{**BLOCK,"reason":reason}],opportunity_rows=[{**OP,"reason":reason}])=="EVALUATED_BLOCKED"

def test_other_actual_block_not_overridden_by_normal_wait():
    assert status(blocked_rows=[BLOCK,{"symbol":"AAA","reason":"pending_order","block_stage":"preflight"}])=="EVALUATED_BLOCKED"

def test_strict_ack_requires_no_order_and_completed_engine():
    proof={"entry_engine_called":True,"entry_engine_completed":True,"ordinary_route_count":0,"attempted_buy_symbols":[]}
    assert hot._partition_scoped_minute("EVALUATED_WAIT","AAA",proof,{})==("DONE","STRATEGY_EVALUATED")
    assert hot._partition_scoped_minute("EVALUATED_WAIT","AAA",{**proof,"attempted_buy_symbols":["AAA"],"ordinary_route_count":1},{})==("UNCERTAIN","SUBMIT_UNCERTAIN")
    assert hot._partition_scoped_minute("EVALUATED_WAIT","AAA",proof,{"AAA":[{"status":"BROKER_SUBMIT_RESULT_UNKNOWN"}]})==("UNCERTAIN","SUBMIT_UNCERTAIN")
    assert hot._partition_scoped_minute("EVALUATED_WAIT","AAA",{**proof,"entry_engine_completed":False},{})==("UNCERTAIN","SUBMIT_UNCERTAIN")
