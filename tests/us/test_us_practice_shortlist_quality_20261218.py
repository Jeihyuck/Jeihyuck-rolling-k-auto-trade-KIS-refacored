import pytest
from trader.us.final30_quality import verify_us_final30_scored_rows as candidate, _REQUIRED_COLS

baseline = candidate
from trader.us.prep_contract import build_us_prep_contract

def rows(n):
    return [{**dict.fromkeys(_REQUIRED_COLS, 1), "symbol": f"FIX{i}", "asset_type":"stock",
             "rank_final30":i, "entry_style_selected":"pb1_pullback"} for i in range(1,n+1)]

def gate(r, v, **kwargs):
    return build_us_prep_contract(trade_date="2026-12-17", env="practice", status="OK",
        dynamic_universe_result={}, candidate_pool_result={}, paths={}, validation=v,
        watchlist_result={"final30_scored_count":len(r), "final30_scored":r, **kwargs})

@pytest.mark.parametrize("n", [20,21,22,23,24])
def test_admission(n):
    r = rows(n)
    b = baseline(r, required_rows=n)
    assert gate(r,b)["trade_block_reason"] == "validation_failed"
    v = candidate(r, required_rows=n, practice_degraded=True)
    assert v["ok"], v
    c = gate(r,v)
    assert c["entry_can_proceed"] == 1 and c["exit_can_proceed"] == c["close_can_proceed"] == 1
    assert c["underfilled_capital_haircut"] == .75

@pytest.mark.parametrize("key,value",[
    ("atr_pct",float("nan")),("ma20",0),("agent_b_score",None),("score_final",float("inf")),
    ("close",float("inf")),("rank_final30",23.2),("risk_score",None),("symbol","FIX23")])
def test_reject_bad_row(key,value):
    r = rows(24)
    if key == "risk_score":
        del r[-1][key]
    else:
        r[-1][key]=value
    assert not candidate(r, required_rows=24, practice_degraded=True)["ok"]

@pytest.mark.parametrize("n",[0,15,19,25,30])
def test_outside_scope(n):
    r=rows(n)
    assert candidate(r,required_rows=n,practice_degraded=True)["errors"] == baseline(r,required_rows=n)["errors"]

def test_non_practice_unchanged():
    r=rows(24)
    assert not candidate(r,required_rows=24)["ok"]

@pytest.mark.parametrize("overrides",[
    {"cap_violations":["FINAL30_EMPTY"]}, {"cluster_contract_ok":False},
    {"market_state_overlay":{"market_regime":"RISK_OFF"}},
    {"market_state_overlay":{"force_entry_block":True}},
    {"final30_sync_failed_count":1}])
def test_risk_guards_preserved(overrides):
    r=rows(24)
    c=gate(r,candidate(r,required_rows=24,practice_degraded=True),**overrides)
    assert c["entry_can_proceed"] == 0 and c["exit_can_proceed"] == c["close_can_proceed"] == 1


@pytest.mark.parametrize("risk_off", [False, True])
def test_shortlist_writer_and_canonical_reader(tmp_path, monkeypatch, risk_off):
    from datetime import datetime
    import json
    from trader.us import path_contract, prep_contract as pc
    from trader.us.entry_timing import opening_observer as obs
    from tests.us.test_us_20261203_prep_real_readback import _actual_pipeline, DAY, NY

    _actual_pipeline(tmp_path, monkeypatch)
    short = rows(24)
    for row in short:
        row.update(entry_style_selected="ENTRY_PULLBACK", strategy_owner="US_STANDARD",
                   exchange="NASD", trade_date=DAY)
    current = candidate(short, required_rows=24, practice_degraded=True)
    assert current["ok"]
    market = {"market_regime": "RISK_OFF"} if risk_off else {"market_regime": "NEUTRAL"}
    c = pc.build_us_prep_contract(
        trade_date=DAY, env="practice", status="OK", dynamic_universe_result={},
        candidate_pool_result={}, paths={}, validation=current,
        watchlist_result={"final30_scored_count":24, "final30_scored":short,
                          "market_state_overlay":market},
    )
    c["run_id"] = "fixture-shortlist"
    assert c["entry_can_proceed"] == int(not risk_off)
    path_contract.us_final30_scored_path(DAY).write_text(json.dumps(
        {"trade_date":DAY, "env":"practice", "final30_scored":short}),encoding="utf-8")
    saved = pc.save_us_prep_contract(c)
    assert saved["ok"], saved.get("errors")
    ts=datetime(2026,12,1,8,30,tzinfo=NY).timestamp()
    n = dict(env="practice",scope="scope:epoch",trade_date=DAY,base=tmp_path,now_epoch=ts)
    obs.publish_prep_collection_priority(**n,rows=short,contract=c)
    locked=obs.locked_prep_entry_pairs(**n)
    assert len(locked) == (0 if risk_off else 8)
