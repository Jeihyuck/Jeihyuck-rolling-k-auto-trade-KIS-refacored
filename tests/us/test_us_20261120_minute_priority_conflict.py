"""US_STANDARD pre-minute collector priorities and immutable minute conflicts.

No KIS, network, trading account or real order. Synthetic offline evidence.
"""
from __future__ import annotations

from datetime import datetime
from zoneinfo import ZoneInfo
import json
import pytest
from trader.us import path_contract, prep_contract
from trader.us.entry_timing import opening_observer as obs

from trader.us.entry_timing.opening_observer import (
    load_bars, load_preminute_priority, next_priority_pair, open_store,
    persist_bars, priority_manifest_path, publish_preminute_candidates,
    store_path,
)

DAY = "2026-10-28"
NY = ZoneInfo("America/New_York")


def _row(last="100.5", minute="093000"):
    return {
        "xymd": "20261028", "xhms": minute,
        "open": "100", "high": "101", "low": "99",
        "last": last, "evol": "500", "eamt": "50250",
    }


def test_finished_minute_conflict_quarantined_without_rewriting_original(tmp_path):
    path = store_path(env="practice", account_scope="scope:epoch",
                      trade_date=DAY, base=tmp_path)
    db = open_store(path)
    now = datetime(2026, 10, 28, 10, 5, tzinfo=NY)
    assert persist_bars(db, trade_date=DAY, symbol="CL", owner="US_STANDARD",
                        native_rows=[_row()], now_et=now) == 1
    before = db.execute("SELECT row_json FROM verified_bars").fetchone()[0]
    altered = _row(last="100.6")
    assert persist_bars(db, trade_date=DAY, symbol="CL", owner="US_STANDARD",
                        native_rows=[altered], now_et=now) == 0
    after = db.execute("SELECT row_json FROM verified_bars").fetchone()[0]
    assert after == before
    history = db.execute(
        "SELECT original_row_json,incoming_row_json,status FROM bar_conflicts"
    ).fetchall()
    assert len(history) == 1
    assert "100.5" in history[0][0] and "100.6" in history[0][1]
    assert history[0][2] == "UNRESOLVED"
    assert load_bars(db, trade_date=DAY, symbol="CL") == []
    db.close()

    # Durable even after process restart; repeated same correction deduplicates.
    db = open_store(path)
    assert persist_bars(db, trade_date=DAY, symbol="CL", owner="US_STANDARD",
                        native_rows=[altered], now_et=now) == 0
    assert db.execute("SELECT count(*) FROM bar_conflicts").fetchone()[0] == 1
    assert load_bars(db, trade_date=DAY, symbol="CL") == []
    db.close()


def test_unrelated_minute_conflict_does_not_globally_block_other_evidence(tmp_path):
    db = open_store(store_path(env="practice", account_scope="scope:epoch",
                               trade_date=DAY, base=tmp_path))
    now = datetime(2026, 10, 28, 10, 5, tzinfo=NY)
    assert persist_bars(db, trade_date=DAY, symbol="CL", owner="US_STANDARD",
                        native_rows=[_row(minute="093000"), _row(minute="093100")],
                        now_et=now) == 2
    persist_bars(db, trade_date=DAY, symbol="CL", owner="US_STANDARD",
                 native_rows=[_row(last="100.6", minute="093000")], now_et=now)
    bars = load_bars(db, trade_date=DAY, symbol="CL")
    assert len(bars) == 1
    assert bars[0]["time_et"][11:16] == "09:31"
    db.close()


def _pairs(count=18):
    return [(f"P{i:02d}", "NYSE") for i in range(count)]


def _candidates(pairs):
    return [(1.0 - i / 100, sym, exch, None, {"position_state": "NOT_HELD"})
            for i, (sym, exch) in enumerate(pairs)]


def test_manifest_candidate_pub_consume_fairness_and_ttl(tmp_path):
    pairs = _pairs()
    published = publish_preminute_candidates(
        env="practice", scope="scope:epoch", trade_date=DAY,
        candidates=_candidates(pairs), now_epoch=1000.0,
        base=tmp_path,
    )
    assert published["hot"] == 4
    assert published["warm"] == 4
    assert priority_manifest_path(
        env="practice", scope="scope:epoch", trade_date=DAY,
        base=tmp_path,
    ).is_file()
    lanes, state = load_preminute_priority(
        env="practice", scope="scope:epoch", trade_date=DAY,
        pairs=pairs, now_epoch=1002.0, base=tmp_path,
    )
    assert state == "VALID"
    assert tuple(map(len, (lanes["HOT"], lanes["WARM"], lanes["COLD"]))) == (4, 4, 10)
    offsets = {"HOT": 0, "WARM": 0, "COLD": 0}
    counts = {"HOT": 0, "WARM": 0, "COLD": 0}
    for slot in range(60):
        pair, tier = next_priority_pair(lanes, slot=slot, offsets=offsets)
        assert pair in pairs
        counts[tier] += 1
    assert counts == {"HOT": 30, "WARM": 30, "COLD": 0}
    assert len({p[0] for p in lanes["HOT"]}) == 4
    stale_lanes, stale = load_preminute_priority(
        env="practice", scope="scope:epoch", trade_date=DAY,
        pairs=pairs, now_epoch=1181, base=tmp_path,
    )
    assert stale == "STALE"
    assert next_priority_pair(stale_lanes, slot=0, offsets={}) is None
    _, cross_scope = load_preminute_priority(
        env="practice", scope="other:epoch", trade_date=DAY,
        pairs=pairs, now_epoch=1002, base=tmp_path,
    )
    assert cross_scope == "MISSING"


def test_malformed_manifest_falls_back_without_buy_authority(tmp_path):
    pairs = _pairs(4)
    path = priority_manifest_path(env="practice", scope="epoch",
                                  trade_date=DAY, base=tmp_path)
    path.write_text("{broken", encoding="utf-8")
    lanes, status = load_preminute_priority(
        env="practice", scope="epoch", trade_date=DAY,
        pairs=pairs, now_epoch=1002, base=tmp_path,
    )
    assert status == "INVALID"
    assert lanes["HOT"] == [] and lanes["WARM"] == []
    assert lanes["COLD"] == []
    assert next_priority_pair(lanes, slot=0, offsets={}) is None


def test_zero_candidates_does_not_publish_fake_coverage_or_cross_owner(tmp_path):
    pairs = [("CL", "NYSE"), ("PG", "NYSE")]
    results = publish_preminute_candidates(
        env="practice", scope="scope", trade_date=DAY, now_epoch=1000,
        candidates=[(1.0, "TQQQ", "NASDAQ", None,
                     {"strategy_owner": "TQQQ_INFINITE"})],
        base=tmp_path,
    )
    assert results["hot"] == results["warm"] == 0
    lanes, state = load_preminute_priority(
        env="practice", scope="scope", trade_date=DAY,
        pairs=pairs, now_epoch=1002, base=tmp_path,
    )
    assert state == "VALID"
    assert lanes["COLD"] == []
    assert next_priority_pair(lanes, slot=0, offsets={}) is None


def test_native_priority_limits_lower_tier_slots_and_rejects_overcap():
    lanes = {"HOT": [], "WARM": _pairs(4), "COLD": _pairs(6)}
    assert next_priority_pair(lanes, slot=0, offsets={})[1] == "WARM"
    assert next_priority_pair(lanes, slot=4, offsets={})[1] == "WARM"
    assert next_priority_pair(lanes, slot=5, offsets={})[1] == "WARM"
    assert next_priority_pair({"HOT": _pairs(5)}, slot=0, offsets={}) is None
    assert next_priority_pair({"WARM": _pairs(9)}, slot=4, offsets={}) is None


def test_request_clock_excludes_in_progress_minute(tmp_path):
    db = open_store(store_path(env="practice", account_scope="scope", trade_date=DAY, base=tmp_path))
    request_time = datetime(2026, 10, 28, 9, 31, 59, tzinfo=NY)
    try:
        assert persist_bars(db, trade_date=DAY, symbol="CL", owner="US_STANDARD", native_rows=[_row(minute="093000"), _row(minute="093100")], now_et=request_time) == 1
        assert len(load_bars(db, trade_date=DAY, symbol="CL")) == 1
    finally:
        db.close()


def test_conflict_repair_requires_three_spaced_distinct_native_observations(tmp_path):
    db = open_store(store_path(env="practice", account_scope="scope", trade_date=DAY, base=tmp_path))
    now = datetime(2026, 10, 28, 10, 5, tzinfo=NY)
    def save(row, oid=None, epoch=None):
        return persist_bars(db, trade_date=DAY, symbol="CL", owner="US_STANDARD",
                            native_rows=[row], now_et=now, observation_id=oid, observed_epoch=epoch)
    try:
        assert save(_row()) == 1
        assert save(_row("100.6"), "http-1", 1000.0) == 0
        assert load_bars(db, trade_date=DAY, symbol="CL") == []
        assert save(_row("100.6"), "http-1", 1060.0) == 0
        assert save(_row("100.6"), "http-too-soon", 1030.0) == 0
        assert save(_row("100.6"), "http-2", 1060.0) == 0
        assert load_bars(db, trade_date=DAY, symbol="CL") == []
        assert save(_row("100.6"), "http-3", 1120.0) == 1
        assert load_bars(db, trade_date=DAY, symbol="CL")[0]["close"] == 100.6
        assert db.execute("SELECT status FROM bar_conflicts").fetchone()[0] == "RESOLVED"
        assert db.execute("SELECT count(*) FROM bar_conflict_resolution_history").fetchone()[0] == 1
        # A new conflicting native value reopens quarantine without erasing history.
        assert save(_row("100.5"), "http-4", 1180.0) == 0
        assert load_bars(db, trade_date=DAY, symbol="CL") == []
        assert db.execute("SELECT count(*) FROM bar_conflict_resolution_history").fetchone()[0] == 1
    finally:
        db.close()


def test_conflict_repair_resets_on_a_different_candidate(tmp_path):
    db = open_store(store_path(env="practice", account_scope="scope", trade_date=DAY, base=tmp_path))
    now = datetime(2026, 10, 28, 10, 5, tzinfo=NY)
    try:
        for i, value in enumerate(["100.5", "100.6", "100.6", "100.7", "100.6"]):
            persist_bars(db, trade_date=DAY, symbol="CL", owner="US_STANDARD",
                         native_rows=[_row(value)], now_et=now,
                         observation_id=f"http-{i}", observed_epoch=1000.0+i*60)
        assert load_bars(db, trade_date=DAY, symbol="CL") == []
        assert db.execute("SELECT count(*) FROM bar_conflict_resolution_history").fetchone()[0] == 0
    finally:
        db.close()


def test_holiday_observer_never_opens_store_or_broker(monkeypatch):
    from trader.us.entry_timing import opening_observer as observer
    def unexpected(*args, **kwargs):
        raise AssertionError("holiday must not open store")
    monkeypatch.setattr(observer, "open_store", unexpected)
    import os
    for flag in ("US_ORDER_ARMED", "LIVE_TRADING_ENABLED", "US_LIVE_TRADING_ENABLED"):
        monkeypatch.setenv(flag, "1")
    for flag in ("US_OPENING_OBSERVER_READ_ONLY", "US_SHARED_KIS_LIMITER_ENABLED"):
        monkeypatch.setenv(flag, "0")
    assert observer.run_observer(env="practice", trade_date="2026-11-26",
        scope="scope:epoch", parent_pid=1, watchlist=[{"symbol":"CL","exchange":"NYSE"}],
        continuous=True) == 0
    for flag in ("US_ORDER_ARMED", "LIVE_TRADING_ENABLED", "US_LIVE_TRADING_ENABLED"):
        assert os.environ[flag] == "0"


def test_continuous_observer_singleton_does_not_start_second_collector(tmp_path, monkeypatch):
    import fcntl
    import json
    import os
    import sys
    from trader.us.entry_timing import opening_observer as observer
    monkeypatch.chdir(tmp_path)
    watchlist = tmp_path / "watchlist.json"
    watchlist.write_text(json.dumps([{"symbol":"CL","exchange":"NYSE"}]))
    monkeypatch.setattr(sys, "argv", ["observer", "--env", "practice", "--trade-date", DAY,
        "--scope", "scope:epoch", "--parent-pid", "123", "--watchlist-file", str(watchlist), "--continuous"])
    lock = observer.store_path(env="practice", account_scope="scope:epoch", trade_date=DAY).with_suffix(".observer.lock")
    fd = os.open(lock, os.O_CREAT | os.O_RDWR, 0o600)
    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    calls = []
    monkeypatch.setattr(observer, "run_observer", lambda **kwargs: calls.append(kwargs) or 0)
    try:
        assert observer.main() == 0
        assert calls == []
    finally:
        os.close(fd)
    assert observer.main() == 0
    assert len(calls) == 1 and calls[0]["continuous"] is True
    assert calls[0]["max_runtime_sec"] == 12 * 3600  # PREP-to-close observer longevity


def test_early_close_caps_us_trading_sessions_but_not_close_reconciliation():
    from trader.us.runner.trade_session_runner import _session_end_dt
    from trader.us.market_calendar import regular_close_time_for_date
    early = datetime(2026, 11, 27, 10, 0, tzinfo=NY)
    regular = datetime(2026, 11, 25, 10, 0, tzinfo=NY)
    assert _session_end_dt("afternoon", early).time() <= regular_close_time_for_date(early.date())
    assert _session_end_dt("am", early).time() <= regular_close_time_for_date(early.date())
    assert _session_end_dt("afternoon", regular).time() > _session_end_dt("afternoon", early).time()
    assert _session_end_dt("close", early).time() == _session_end_dt("close", regular).time()


def test_prep_collection_manifest_survives_preopen_ttl_and_rejects_wrong_contract(tmp_path):
    from trader.us.prep_contract import _compute_final30_hash
    from trader.us.entry_timing.opening_observer import publish_prep_collection_priority
    import pytest
    rows = [{"symbol": symbol, "exchange": exch, "score_final": 90-i,
             "rank_final30": i+1} for i,(symbol,exch) in enumerate(_pairs(18))]
    contract = {"market": "US", "env": "practice", "trade_date": DAY,
                "contract_ok": True, "run_revision": "a"*40,
                "final30_hash": _compute_final30_hash({"final30_scored": rows})}
    before = datetime(2026,10,28,8,30,tzinfo=NY).timestamp()
    publish_prep_collection_priority(env="practice", scope="scope:epoch", trade_date=DAY,
        rows=rows, contract=contract, now_epoch=before, base=tmp_path)
    kwargs = dict(env="practice", scope="scope:epoch", trade_date=DAY, pairs=_pairs(18),
                  now_epoch=before+3600, base=tmp_path, prep_only=True)
    lanes, state = load_preminute_priority(**kwargs, verified_prep_contract=contract)
    assert state == "PREP_VALID"
    assert list(map(len, (lanes["HOT"],lanes["WARM"],lanes["COLD"]))) == [4,4,10]
    bad = dict(contract, run_revision="b"*40)
    assert load_preminute_priority(**kwargs, verified_prep_contract=bad)[1] == "INVALID"
    with pytest.raises(ValueError):
        publish_prep_collection_priority(env="practice", scope="scope:epoch", trade_date=DAY,
            rows=rows[:-1], contract=contract, now_epoch=before, base=tmp_path)


def test_collection_manifest_merge_is_observation_only_and_preserves_caps():
    from trader.us.entry_timing.opening_observer import merge_collection_priorities
    pairs=_pairs(18)
    prep={"HOT":pairs[:4],"WARM":pairs[4:8],"COLD":pairs[8:]}
    empty={"HOT":[],"WARM":[],"COLD":[]}
    assert merge_collection_priorities(empty,prep)==prep
    execution={"HOT":[pairs[15]],"WARM":[pairs[16]],"COLD":[]}
    merged=merge_collection_priorities(execution,prep)
    assert merged["HOT"][:2]==pairs[15:17]
    assert [len(merged[k]) for k in ("HOT","WARM","COLD")]==[4,4,10]
    assert set(sum(merged.values(),[]))==set(pairs)


def test_prep_launch_is_readonly_and_never_runs_on_holiday(tmp_path, monkeypatch):
    import subprocess
    from types import SimpleNamespace
    from trader.us.entry_timing.opening_observer import start_prep_observer
    calls=[]
    monkeypatch.setattr(subprocess,"Popen",lambda *args,**kw: calls.append((args,kw)) or SimpleNamespace(pid=123))
    rows=[{"symbol":"CL","exchange":"NYSE"}]
    assert start_prep_observer(env="practice",scope="scope:epoch",trade_date="2026-11-26",
        rows=rows,now_et=datetime(2026,11,26,8,30,tzinfo=NY),base=tmp_path,log_base=tmp_path) is None
    assert not calls
    assert start_prep_observer(env="practice",scope="scope:epoch",trade_date=DAY,
        rows=rows,now_et=datetime(2026,10,28,8,30,tzinfo=NY),base=tmp_path,log_base=tmp_path).pid==123
    args,kwargs=calls[0]
    assert "--continuous" in args[0]
    assert kwargs["start_new_session"] is True
    assert kwargs["env"]["US_ORDER_ARMED"]=="0"
    assert kwargs["env"]["LIVE_TRADING_ENABLED"]=="0"
    assert kwargs["env"]["US_LIVE_TRADING_ENABLED"]=="0"
    assert kwargs["env"]["US_KIS_ORDER_ALLOWED"]=="0"
    assert kwargs["env"]["DRY_RUN"]=="1"


def test_continuous_collection_rebind_requires_exact_recovered_prep_contract(tmp_path,monkeypatch):
    import json
    from trader.us import path_contract
    from trader.us.prep_contract import _compute_final30_hash
    from trader.us.entry_timing.opening_observer import collection_priorities, publish_prep_collection_priority
    old_pairs=_pairs(8)
    rows=[{"symbol":symbol,"exchange":exch,"score_final":90-i,"rank_final30":i+1}
          for i,(symbol,exch) in enumerate(_pairs(18)[8:])]
    contract={"market":"US","env":"practice","trade_date":DAY,"contract_ok":True,
              "run_revision":"a"*40,"final30_hash":_compute_final30_hash({"final30_scored":rows})}
    cfile=tmp_path/"contract.json"
    pfile=tmp_path/"scored.json"
    cfile.write_text(json.dumps(contract))
    pfile.write_text(json.dumps({"trade_date":DAY,"env":"practice","final30_scored":rows}))
    monkeypatch.setattr(path_contract,"us_prep_contract_path",lambda day:cfile)
    monkeypatch.setattr(path_contract,"us_final30_scored_path",lambda day:pfile)
    before=datetime(2026,10,28,8,30,tzinfo=NY).timestamp()
    publish_prep_collection_priority(env="practice",scope="scope:epoch",trade_date=DAY,
        rows=rows,contract=contract,now_epoch=before,base=tmp_path)
    kw=dict(env="practice",scope="scope:epoch",trade_date=DAY,pairs=old_pairs,
            now_epoch=before+3600,base=tmp_path)
    lanes,status=collection_priorities(**kw,allow_prep_rebind=True)
    assert status=="PREP_VALID"
    assert set(sum(lanes.values(),[]))==set(_pairs(18)[8:])
    assert not set(sum(lanes.values(),[])) & set(old_pairs)
    # A fresh old execution manifest must not survive a half-published
    # replacement of the PREP scored universe.
    publish_preminute_candidates(env="practice",scope="scope:epoch",trade_date=DAY,
        candidates=_candidates(old_pairs),now_epoch=before+3599,base=tmp_path)
    assert load_preminute_priority(**{k:v for k,v in kw.items()})[1] == "VALID"
    cfile.write_text(json.dumps(dict(contract,final30_hash="wrong")))
    lanes,status=collection_priorities(**kw,allow_prep_rebind=True)
    assert status=="PREP_REBIND_UNVERIFIED" and not sum(lanes.values(),[])
    cfile.write_text(json.dumps(dict(contract,run_revision="b"*40)))
    lanes,status=collection_priorities(**kw,allow_prep_rebind=True)
    assert status=="PREP_REBIND_UNVERIFIED" and not sum(lanes.values(),[])

    # The scored file and independent PREP contract may be replaced on
    # different ticks. A still-fresh execution file cannot validate either.
    for broken_source in (cfile, pfile):
        cfile.write_text(json.dumps(contract))
        pfile.write_text(json.dumps({"trade_date": DAY, "env": "practice", "final30_scored": rows}))
        broken_source.write_text("{")
        lanes, status = collection_priorities(**kw, allow_prep_rebind=True)
        assert status == "PREP_REBIND_UNVERIFIED" and not any(lanes.values())
        broken_source.unlink()
        lanes, status = collection_priorities(**kw, allow_prep_rebind=True)
        assert status == "PREP_REBIND_UNVERIFIED" and not any(lanes.values())


def test_locked_hot_warm_rotation_ignores_cold_and_honors_hot_deadlines():
    pairs = _pairs(14)
    lanes = {"HOT": pairs[:4], "WARM": pairs[4:8], "COLD": pairs[8:]}
    offsets = {}
    observed = [next_priority_pair(lanes, slot=slot, offsets=offsets)
                for slot in range(16)]
    assert all(result is not None and result[1] in {"HOT", "WARM"} for result in observed)
    assert set(pair for pair, tier in observed if tier == "HOT") == set(lanes["HOT"])
    assert set(pair for pair, tier in observed if tier == "WARM") == set(lanes["WARM"])
    assert not (set(pair for pair, _ in observed) & set(lanes["COLD"]))
    assert next_priority_pair(lanes, slot=0, offsets={},
        last_hot_attempt={pairs[0]:0.0}, now_mono=100.0)[0] == pairs[0]


def test_bad_promoted_or_demoted_symbol_never_enters_hot():
    pairs = _pairs(8)
    lanes = {"HOT": pairs[:4], "WARM": pairs[4:], "COLD": []}
    selected, tier = next_priority_pair(lanes, slot=0, offsets={},
        promoted_hot={("FORGED", "NYSE")}, last_hot_attempt={("FORGED","NYSE"):0.0},
        now_mono=100)
    assert selected in lanes["HOT"] and tier == "HOT"


def test_hot_repair_cooldown_requires_actual_coverage_not_http_success():
    from trader.us.entry_timing.opening_observer import repair_retry_delay
    for result, expected in [
        ({"requests":0,"missing_targets":None,"conflict_targets":None},None),
        ({"requests":1,"missing_targets":None,"conflict_targets":None},None),
        ({"requests":1,"missing_targets":4,"conflict_targets":0},0.0),
        ({"requests":4,"missing_targets":1,"conflict_targets":2},0.0),
        ({"requests":2,"missing_targets":0,"conflict_targets":2},60.0),
        ({"requests":1,"missing_targets":0,"conflict_targets":0},120.0),
    ]:
        assert repair_retry_delay(result)==expected


def test_daily_prep_lock_is_immutable_and_hot_warm_reader_has_exact_eight(tmp_path, monkeypatch):
    import json
    import pytest
    from trader.us import path_contract
    from trader.us.prep_contract import _compute_final30_hash
    from trader.us.entry_timing.opening_observer import (
        locked_prep_entry_pairs, publish_prep_collection_priority
    )
    rows = [{"symbol": sym, "exchange": exch, "score_final": 100-i,
             "rank_final30": i+1} for i, (sym, exch) in enumerate(_pairs(18))]
    contract = {"market":"US", "env":"practice", "trade_date":DAY,
                "contract_ok":True, "run_revision":"a"*40,
                "final30_hash":_compute_final30_hash({"final30_scored":rows})}
    source = tmp_path / "scored.json"
    contract_path = tmp_path / "contract.json"
    source.write_text(json.dumps({"trade_date":DAY,"env":"practice",
                                  "final30_scored":rows}), encoding="utf-8")
    contract_path.write_text(json.dumps(contract), encoding="utf-8")
    monkeypatch.setattr(path_contract,"us_final30_scored_path",lambda td:source)
    monkeypatch.setattr(path_contract,"us_prep_contract_path",lambda td:contract_path)
    before = datetime(2026,10,28,8,30,tzinfo=NY).timestamp()
    kw=dict(env="practice",scope="account:epoch",trade_date=DAY,
            base=tmp_path,now_epoch=before)
    initial = publish_prep_collection_priority(rows=rows,contract=contract,**kw)
    assert (initial["hot"],initial["warm"]) == (4,4)
    assert locked_prep_entry_pairs(env="practice",scope="account:epoch",
                                   trade_date=DAY,base=tmp_path,
                                   now_epoch=before+60) == set(_pairs(8))
    with pytest.raises(ValueError,match="PREP_NOT_VERIFIED"):
        locked_prep_entry_pairs(env="practice",scope="wrong:epoch",
                                trade_date=DAY,base=tmp_path,now_epoch=before+60)
    repeat=publish_prep_collection_priority(rows=rows,contract=contract,
                                            **dict(kw,now_epoch=before+60))
    assert repeat["generation"] == initial["generation"]
    rotated=[dict(x) for x in rows]
    rotated[0]["rank_final30"], rotated[8]["rank_final30"] = 9, 1
    other=dict(contract,final30_hash=_compute_final30_hash({"final30_scored":rotated}))
    with pytest.raises(ValueError,match="PREP_LOCK_CONFLICT"):
        publish_prep_collection_priority(rows=rotated,contract=other,
                                         **dict(kw,now_epoch=before+120))
    assert locked_prep_entry_pairs(env="practice",scope="account:epoch",
                                   trade_date=DAY,base=tmp_path,
                                   now_epoch=before+60) == set(_pairs(8))


def test_late_session_gap_detection_includes_midday_missing_native_minutes(tmp_path):
    from trader.us.entry_timing.opening_observer import _minute_repair_targets
    path=store_path(env="practice",account_scope="account:epoch",trade_date=DAY,base=tmp_path)
    db=open_store(path)
    try:
        at=datetime(2026,10,28,13,5,tzinfo=NY)
        missing,conflicts=_minute_repair_targets(
            db,trade_date=DAY,symbol="P00",requested_at=at)
        assert datetime(2026,10,28,9,31,tzinfo=NY).isoformat() in missing
        assert datetime(2026,10,28,12,0,tzinfo=NY).isoformat() in missing
        assert len(missing)==215 and not conflicts
    finally:
        db.close()


# 12/23 underfilled PREP regression: anonymized/scaled fixture; original replay separate.

UNDERFILLED_DAY="2026-12-23"
UNDERFILLED_TS=datetime(2026,12,23,9,0,tzinfo=ZoneInfo("America/New_York")).timestamp()


@pytest.fixture
def underfilled_prep_fixture(tmp_path,monkeypatch):
    p={"trade_date":UNDERFILLED_DAY,"env":"practice","final30_scored":[
        {"symbol":f"OBS{i}","exchange":"NYSE","rank_final30":i+1,
         "score_final":1-i/100,"entry_style_selected":"pb1_pullback"}
        for i in range(8)]}
    c={"market":"US","env":"practice","trade_date":UNDERFILLED_DAY,
       "contract_ok":True,"run_revision":"a"*40,
       "final30_hash":prep_contract._compute_final30_hash(p),
       "entry_can_proceed":0,"exit_can_proceed":1,"close_can_proceed":1,
       "underfilled_tier":"blocked_underfilled","trade_block_reason":"final30_below_absolute_min",
       "final30_scored_count":8,"final30_count":8}
    assert c["final30_hash"]==prep_contract._compute_final30_hash(p)
    assert c["entry_can_proceed"]==0 and c["exit_can_proceed"]==1 and c["close_can_proceed"]==1
    assert c["trade_block_reason"]=="final30_below_absolute_min"
    cp=tmp_path/"contract.json";sp=tmp_path/"scored.json"
    cp.write_text(json.dumps(c));sp.write_text(json.dumps(p))
    monkeypatch.setattr(path_contract,"us_prep_contract_path",lambda _:cp)
    monkeypatch.setattr(path_contract,"us_final30_scored_path",lambda _:sp)
    monkeypatch.setenv("US_LOCKED_PREP_UNIVERSE_ENABLED","1")
    kw=dict(env="practice",scope="fixture:epoch",trade_date=UNDERFILLED_DAY,base=tmp_path,now_epoch=UNDERFILLED_TS)
    rows=p["final30_scored"]
    s=obs.publish_prep_collection_priority(**kw,rows=rows,contract=c)
    assert s["hot"]==s["warm"]==0  # entry lock must stay empty
    return kw,c,p,cp,sp

def test_underfilled_observation_does_not_admit_buys(underfilled_prep_fixture):
    kw,c,p,cp,sp=underfilled_prep_fixture
    pairs=obs.standard_entry_pairs(p["final30_scored"])
    result,state=obs.collection_priorities(**kw,pairs=pairs,allow_prep_rebind=True)
    assert state=="PREP_OBSERVATION_ONLY"
    assert result=={"HOT":pairs[:4],"WARM":pairs[4:8],"COLD":[]}
    assert obs.locked_prep_entry_pairs(**kw)==set()
    assert json.loads(cp.read_text())==c
    assert json.loads(sp.read_text())==p
    for n in range(8):
        assert obs.next_priority_pair(result,slot=n,offsets={}) is not None

def test_underfilled_entry_remains_empty(underfilled_prep_fixture):
    kw,c,p,*_=underfilled_prep_fixture
    assert obs.locked_prep_entry_pairs(**kw)==set()

@pytest.mark.parametrize("corruption",["score","style","date","entry","owner","missing_lock"])
def test_underfilled_corrupt_source_cannot_admit_observation(underfilled_prep_fixture,corruption):
    kw,c,p,cp,sp=underfilled_prep_fixture
    if corruption=="score":p["final30_scored"][0]["score_final"]+=.1
    elif corruption=="style":p["final30_scored"][0]["entry_style_selected"]="fake"
    elif corruption=="date":p["trade_date"]="2026-12-22"
    elif corruption=="entry":c["entry_can_proceed"]=1
    elif corruption=="owner":p["final30_scored"][0]["strategy_owner"]="TQQQ_INFINITE"
    else:obs.priority_manifest_path(**{k:v for k,v in kw.items() if k!="now_epoch"}).with_suffix(".prep.json").unlink()
    cp.write_text(json.dumps(c));sp.write_text(json.dumps(p))
    lanes,state=obs.collection_priorities(**kw,pairs=obs.standard_entry_pairs(p["final30_scored"]),allow_prep_rebind=True)
    assert state!="PREP_OBSERVATION_ONLY" or ("OBS0","NYSE") not in lanes["HOT"]+lanes["WARM"]
    if corruption!="owner":assert not lanes["HOT"] and not lanes["WARM"]

@pytest.mark.parametrize("n",[1,4,5,8,19])
def test_underfilled_sparse_counts_no_padding(underfilled_prep_fixture,n):
    kw,c,p,cp,sp=underfilled_prep_fixture
    rows=p["final30_scored"][:n]
    if n>8:
        for i in range(8,n):
            rows.append({**rows[0],"symbol":f"FIX{i}","rank_final30":i+1})
    p["final30_scored"]=rows
    c["final30_hash"]=prep_contract._compute_final30_hash(p)
    c["final30_scored_count"]=c["final30_count"]=n
    cp.write_text(json.dumps(c));sp.write_text(json.dumps(p))
    obs.priority_manifest_path(**{k:v for k,v in kw.items() if k!="now_epoch"}).with_suffix(".prep.json").unlink()
    obs.publish_prep_collection_priority(**kw,rows=rows,contract=c)
    lanes,state=obs.collection_priorities(**kw,pairs=obs.standard_entry_pairs(rows),allow_prep_rebind=True)
    assert state=="PREP_OBSERVATION_ONLY"
    assert (len(lanes["HOT"]),len(lanes["WARM"]))==(min(n,4),min(max(n-4,0),4))
    assert obs.locked_prep_entry_pairs(**kw)==set()

def test_underfilled_native_minute_batch_observes_eight_without_order_permission(underfilled_prep_fixture,tmp_path):
    from tests.us.test_us421_native_minute_batch import _native_page
    kw,c,p,*_=underfilled_prep_fixture
    pairs=obs.standard_entry_pairs(p["final30_scored"])
    lanes,state=obs.collection_priorities(**kw,pairs=pairs,allow_prep_rebind=True)
    selected=lanes["HOT"]+lanes["WARM"]
    calls=[]
    class FakeNative:
        def get_us_intraday_1m_page(self,symbol,exchange,**kwargs):
            calls.append((symbol,exchange))
            page=_native_page(symbol)
            page["requested_at"]=datetime(2026,12,23,10,1,10,tzinfo=ZoneInfo("America/New_York"))
            page["rows"][0]["xymd"]="20261223"
            page["observed_epoch"]=page["requested_at"].timestamp()
            return page
    db=obs.open_store(tmp_path/"bar.sqlite3")
    def eligible(pair):
        current,st=obs.collection_priorities(**kw,pairs=pairs,allow_prep_rebind=True)
        return st=="PREP_OBSERVATION_ONLY" and pair in current["HOT"]+current["WARM"]
    try:
        result=obs.collect_locked_native_minute_batch(pairs=selected,client_factory=FakeNative,
            db=db,trade_date=UNDERFILLED_DAY,still_eligible=eligible,max_workers=2)
        assert result["requested"]==result["persisted"]==8
        assert set(calls)==set(pairs)
        assert db.execute("SELECT COUNT(DISTINCT symbol) FROM verified_bars").fetchone()[0]==8
        assert obs.locked_prep_entry_pairs(**kw)==set()
    finally: db.close()

def test_underfilled_rollback_keeps_empty_entry_and_observation(underfilled_prep_fixture,monkeypatch):
    kw,c,p,*_=underfilled_prep_fixture
    monkeypatch.setenv("US_UNDERFILLED_OBSERVATION_ENABLED","0")
    lanes,state=obs.collection_priorities(**kw,pairs=obs.standard_entry_pairs(p["final30_scored"]),allow_prep_rebind=True)
    assert lanes=={"HOT":[],"WARM":[],"COLD":[]}
    assert obs.locked_prep_entry_pairs(**kw)==set()
