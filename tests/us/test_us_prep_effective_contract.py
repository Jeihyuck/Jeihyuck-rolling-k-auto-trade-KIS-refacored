from pathlib import Path

import pytest

from trader.us.prep_effective import (
    is_effective_prep_contract,
    is_effective_prep_status,
    locked_rows_match_prep_run,
)


@pytest.mark.parametrize(
    "status",
    [
        "OK",
        "OK_WITH_WARNINGS",
        "OK_WITH_WARNINGS_ENTRY_BLOCKED_CLUSTER_CAP",
        "OK_WITH_WARNINGS_CLUSTER_INCOMPLETE",
        "OK_WITH_WARNINGS_ENTRY_BLOCKED_UNDERFILLED",
    ],
)
def test_completed_ok_status_family_is_effective(status):
    assert is_effective_prep_status(status) is True


@pytest.mark.parametrize("status", ["", "STARTED", "ERROR", "DEGRADED", "FAILED_CLUSTER_CAP_CONTRACT"])
def test_non_completed_or_fatal_status_is_not_effective(status):
    assert is_effective_prep_status(status) is False


def _contract(status="OK_WITH_WARNINGS_ENTRY_BLOCKED_CLUSTER_CAP", **extra):
    return {
        "trade_date": "2026-09-29",
        "status": status,
        "contract_ok": True,
        "trade_can_proceed": 1,
        "entry_can_proceed": 0,
        "exit_can_proceed": 1,
        "close_can_proceed": 1,
        "final30_scored_count": 28,
        "score_nonzero_count": 28,
        **extra,
    }


def _locked_rows(run_id: str, count: int = 28):
    return [
        {"symbol": f"S{i}", "score_final": 1.0, "run_id": run_id}
        for i in range(count)
    ]


def test_entry_blocked_warning_contract_still_prevents_recovery_rerun():
    rows = [{"symbol": f"S{i}", "score_final": 1.0} for i in range(28)]
    assert is_effective_prep_contract(
        _contract(), rows, trade_date="2026-09-29", min_rows=10
    ) is True


def test_effective_contract_rejects_score_or_date_mismatch():
    rows = [{"symbol": f"S{i}", "score_final": 1.0} for i in range(28)]
    assert not is_effective_prep_contract(
        _contract(score_nonzero_count=27), rows, trade_date="2026-09-29"
    )
    assert not is_effective_prep_contract(
        _contract(trade_date="2026-09-28"), rows, trade_date="2026-09-29"
    )


def test_completed_prep_cannot_reuse_older_same_day_locked_rows_after_save_failure():
    """New PREP completion + old locked rows must preserve EXIT_ONLY fail-closed."""
    completed_prep = {
        "run_id": "prep-new",
        "status": "OK_WITH_WARNINGS_ENTRY_BLOCKED_CLUSTER_CAP",
    }
    assert locked_rows_match_prep_run(completed_prep, _locked_rows("prep-old")) is False
    assert locked_rows_match_prep_run(completed_prep, _locked_rows("prep-new")) is True


def test_locked_watchlist_run_binding_rejects_mixed_or_missing_run_ids():
    completed_prep = {"run_id": "prep-new", "status": "OK"}
    mixed = _locked_rows("prep-new", 10)
    mixed[-1]["run_id"] = "prep-old"
    missing = _locked_rows("prep-new", 10)
    missing[-1].pop("run_id")

    assert locked_rows_match_prep_run(completed_prep, mixed) is False
    assert locked_rows_match_prep_run(completed_prep, missing) is False
    assert locked_rows_match_prep_run({"status": "OK"}, _locked_rows("prep-new", 10)) is False
    assert locked_rows_match_prep_run(completed_prep, []) is False


def test_recovery_and_preflight_use_shared_effective_contract_helper():
    recovery = Path("scripts/wsl/run-us-prep-recovery.sh").read_text(encoding="utf-8")
    preflight = Path("scripts/wsl/check-us-prep-before-am.sh").read_text(encoding="utf-8")
    prep = Path("scripts/wsl/run-us-prep.sh").read_text(encoding="utf-8")
    assert "check_effective_prep_sources" in recovery
    assert "check_effective_prep_sources" in preflight
    assert "check_effective_prep_sources" in prep
    assert "status in {\"OK\", \"OK_WITH_WARNINGS\"}" not in recovery
    assert "status in {'OK', 'OK_WITH_WARNINGS'}" not in preflight
    assert "exec bash scripts/wsl/run-us-prep.sh" in recovery
    assert "CLEAR_STALE_EXIT_ONLY" in prep


# 12/23 sparse PREP regression (synthetic CI counterpart of original replay).
from types import SimpleNamespace
from trader.us import prep_effective as pe, prep_contract as pc, path_contract
from trader.us.db import repos
from trader.us.score_columns import canonicalize_us_watchlist_row

DAY="2026-12-23"

@pytest.fixture
def sparse_case(monkeypatch,tmp_path):
    rows=[{"symbol":f"OBS{i}","exchange":"NYSE","rank_final30":i+1,
           "score_final":1-i/100,"entry_style_selected":"pb1_pullback"} for i in range(8)]
    contract={"market":"US","env":"practice","trade_date":DAY,"run_id":"fixture",
              "run_revision":"a"*40,
              "status":"OK_WITH_WARNINGS_ENTRY_BLOCKED_UNDERFILLED",
              "underfilled_tier":"blocked_underfilled",
              "trade_block_reason":"final30_below_absolute_min",
              "contract_ok":True,"trade_can_proceed":1,"entry_can_proceed":0,
              "exit_can_proceed":1,"close_can_proceed":1,"final30_trade_ready":False,
              "final30_scored_count":8,"score_nonzero_count":8,
              "final30_hash":pc._compute_final30_hash({"final30_scored":rows})}
    assert contract["final30_hash"]==pc._compute_final30_hash({"final30_scored":rows})
    dbresult=dict(contract,prep_lock_verification="VERIFIED",prep_lock_symbol_count=0)
    completion=dict(run_id=contract["run_id"],trade_date=DAY,status=contract["status"],finished_at="2026-12-23T13:48:59Z",result=dbresult)
    # Reconstruct only the native canonical DB representation; not actual DB.
    # Simulate exactly the columns returned by load_locked_us_watchlist.
    # Use the real save-side meta projector and read-side canonicalizer.
    locked=[canonicalize_us_watchlist_row({
        "symbol":r["symbol"],"exchange":r["exchange"],
        "score":r["score_final"],"strategy":r["entry_style_selected"],
        "meta":repos._merge_us_daily_metrics_meta(canonicalize_us_watchlist_row(r)),
        "run_id":contract["run_id"],"prep_status":contract["status"],
    }) for r in rows]
    calls=[]
    monkeypatch.setattr(path_contract,"load_us_prep_contract",lambda _:contract)
    monkeypatch.setattr(path_contract,"load_us_final30_scored",lambda _:rows)
    monkeypatch.setattr(repos,"load_us_prep_completion_for_run",lambda *_:completion)
    def load(**kw):
        calls.append(kw["min_count"])
        return locked if len(locked)>=kw["min_count"] else []
    monkeypatch.setattr(repos,"load_locked_us_watchlist",load)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(pc,"_current_git_commit_sha",lambda:contract["run_revision"])
    return SimpleNamespace(c=contract,rows=rows,db=completion,locked=locked,calls=calls)

def test_exact_underfilled_completed_is_not_missing(sparse_case):
    p=pe.check_effective_prep_sources(DAY)
    assert p["ok"] is True
    assert p["entry_authorized"] is False and p["entry_revision"] is None
    assert p["artifact_count"]==p["locked_count"]==8 and sparse_case.calls==[8]
    g=pc.check_us_prep_guard(DAY,session="am")
    assert g["entry_can_proceed"] is False and g["exit_can_proceed"] is True
    assert g["close_can_proceed"] is True and g["new_buy_budget"]==0
    assert g["trade_block_reason"]=="final30_below_absolute_min"

@pytest.mark.parametrize("fault",["artifact_score","artifact_date","missing_permission","wrong_status","no_hash","db_missing","db_unfinished","db_entry_yes","db_entry_missing","db_wrong_hash","db_wrong_revision","db_wrong_run","unverified_db_lock","missing_row","different_symbol","mixed_run","bad_score","bad_provenance"])
def test_invalid_or_missing_proof_does_not_clear_preflight(sparse_case,fault):
    c,d,rows,locked=sparse_case.c,sparse_case.db["result"],sparse_case.rows,sparse_case.locked
    if fault=="artifact_score": rows[0]["score_final"]+=.1
    elif fault=="artifact_date": c["trade_date"]="2026-12-22"
    elif fault=="missing_permission": c.pop("entry_can_proceed")
    elif fault=="wrong_status": c["status"]="OK"
    elif fault=="no_hash": c.pop("final30_hash")
    elif fault=="db_missing": sparse_case.db.clear()
    elif fault=="db_unfinished": sparse_case.db["finished_at"]=None
    elif fault=="db_entry_yes": d["entry_can_proceed"]=1
    elif fault=="db_entry_missing": d.pop("entry_can_proceed")
    elif fault=="db_wrong_hash": d["final30_hash"]="x"
    elif fault=="db_wrong_revision": d["run_revision"]="b"*40
    elif fault=="db_wrong_run": sparse_case.db["run_id"]="other"
    elif fault=="unverified_db_lock": d["prep_lock_verification"]="FAILED"
    elif fault=="missing_row": locked.pop()
    elif fault=="different_symbol": locked[0]["symbol"]="BAD"
    elif fault=="mixed_run": locked[0]["run_id"]="other"
    elif fault=="bad_score": locked[0]["score_final"]+=.1
    elif fault=="bad_provenance": locked[0]["entry_style_selected"]="untradable"
    p=pe.check_effective_prep_sources(DAY)
    assert p["ok"] is False and not p.get("entry_authorized",False)
