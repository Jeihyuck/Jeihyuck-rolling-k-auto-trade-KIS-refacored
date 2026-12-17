"""Four-family signals shortage is not a hard PREP failure in practice."""
from types import SimpleNamespace

import pytest

from trader.us import watchlist_builder
from trader.us.final30_quality import verify_us_final30_scored_rows
from trader.us.prep_contract import build_us_prep_contract


def build(monkeypatch, qualified, env="practice", regime="NEUTRAL"):
    monkeypatch.setenv("US_FOUR_FAMILY_FAIR_ARBITRATION_ENABLED", "1")
    monkeypatch.setenv("US_WATCHLIST_FINALN", "30")
    monkeypatch.setenv("US_VCP_PREBREAKOUT_ARMING_ENABLED", "0")
    monkeypatch.setattr("trader.us.db.repos.load_positions", lambda **_: [])
    monkeypatch.setattr(watchlist_builder, "_build_rotation_context", lambda *_: {"rotation_regime":"NEUTRAL"})
    monkeypatch.setattr(watchlist_builder, "_compute_agent_a_score", lambda *_: (.8, []))
    monkeypatch.setattr(watchlist_builder, "_compute_agent_b_score", lambda *_: (.8, [], "momentum", .8, .8, .8, .8, .8, .8))
    monkeypatch.setattr(watchlist_builder, "_compute_final_score", lambda *a, **k: .8)
    market={"market_state":"NORMAL", "market_regime":regime,"max_ai_tech_ratio":.35,
            "max_single_cluster_ratio":1., "sector_cap_enforced":True}
    rows=[{"symbol":f"TEST{i:02}", "exchange":"NASDAQ", "asset_type":"stock",
           "price":100., "close":100., "atr_pct":.02,
           "sector":("INDUSTRIAL","HEALTHCARE","FINANCIAL","STAPLES","ENERGY","UTILITIES")[i%6],
           "candidate_score":.8, "rs_20d":.1, "rs_60d":.2, "rs_percentile":.7,
           "trend_score":.8, "volume_accel_score":.6, "liquidity_score":.7,
           "ma20":98., "ma50":95., "pullback_pct":.02, "source_tags":["fixture"],
           "independent_entry_contract_v1": i < qualified,
           "entry_signal_proof_source":"completed_daily_ohlcv", "pullback_pass":True}
          for i in range(34)]
    out=watchlist_builder.build_us_watchlist(trade_date="2026-12-16", env=env,
        candidate_pool=rows, provider=SimpleNamespace(), force_rebuild=True,
        market_regime_constraints=market)
    assert {r["symbol"] for r in out["broader_scored"]} == {r["symbol"] for r in rows[:qualified]}
    final=out["final30_scored"]
    assert len(final) == min(qualified,30)
    assert all("pb1_pullback" in r["independent_eligible_entry_styles"] for r in final)
    assert all(int(r["symbol"][4:]) < qualified for r in final)
    out["market_state_overlay"]=market
    return out


@pytest.mark.parametrize("qualified,regime,entry,tier",[
    (25,"NEUTRAL",1,"normal_underfilled"),
    (24,"NEUTRAL",0,"degraded_underfilled"),
    (14,"NEUTRAL",0,"blocked_underfilled"),
    (25,"RISK_OFF",0,"normal_underfilled"),
    (30,"NEUTRAL",1,"normal"),
])
def test_existing_prep_policy_owns_admission(monkeypatch,qualified,regime,entry,tier):
    out=build(monkeypatch,qualified,regime=regime)
    validations=verify_us_final30_scored_rows(out["final30_scored"], required_rows=min(qualified,30), source="TEST")
    assert validations["ok"] is (qualified >= 25), validations["errors"]
    contract=build_us_prep_contract(trade_date="2026-12-16",env="practice",status="OK",
        dynamic_universe_result={"status":"OK"},candidate_pool_result={"status":"OK"},
        watchlist_result=out,validation=validations,paths={})
    assert contract["entry_can_proceed"]==entry, contract["trade_block_reason"]
    assert contract["underfilled_tier"]==tier
    assert contract["exit_can_proceed"]==contract["close_can_proceed"]==1
    if qualified==24:
        assert contract["underfilled_capital_haircut"]==.75


@pytest.mark.parametrize("qualified,env", [(25,"live"),(25,"unknown"),(0,"practice")])
def test_strict_paths_unchanged(monkeypatch,qualified,env):
    with pytest.raises(RuntimeError,match=f"UNDERFILLED qualified={qualified} required=30"):
        build(monkeypatch,qualified,env)
