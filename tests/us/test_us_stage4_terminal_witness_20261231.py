"""Full worker same-input exact terminal DB revalidation, fake source only."""
from __future__ import annotations

from copy import deepcopy
from datetime import datetime, timezone
import os
import random
import time
from unittest.mock import patch

import pytest
import sqlalchemy as sa
from tests.us.test_us_postgres_integration_real import pg_engine
from tests.us.test_us_stage4_completed_claim_replay_20261231 import (
    prepare, seed, snapshot, stats, FP, TD, EPOCH,
)
from trader.us.execution import authoritative_reconcile_worker as worker
from trader.us.execution.stage4_fill_memo import VerifiedFillPersistenceMemo

pytestmark = pytest.mark.skipif(os.getenv("US_COMPLETED_CLAIM_TEST_PG") != "1",
                                reason="isolated native Stage4 PostgreSQL fixture")


def restore_memo(clock, monkeypatch):
    monkeypatch.setattr(worker, "_STAGE4_FILL_MEMOS",
                        {TD: VerifiedFillPersistenceMemo(clock=lambda: clock[0])})


def cycle(e, rows, clock, *, delta=121, generation="fixture", delay=0):
    """Production Stage4 persistence/TP/ACK entry point with fake native GET."""
    source = deepcopy(rows)
    observed = datetime.now(timezone.utc).isoformat()
    for record in source:
        for data in (record, record["meta"]):
            data.update({"observed_at": observed, "broker_observed_at": observed,
                         "execution_received_at": observed})
    counters = {"sql": 0, "economic_writes": 0, "attribution_reads": 0}
    def count(conn, cursor, stmt, *unused):
        counters["sql"] += 1
        if delay:
            time.sleep(delay/1000)
        upper = " ".join(stmt.upper().split())
        if "FROM US_ORDERS" in upper and "ORDER BY UPDATED_AT DESC NULLS LAST" in upper:
            counters["attribution_reads"] += 1
        if stmt.strip().upper().startswith((
                "UPDATE US_ORDERS", "UPDATE US_FILLS", "INSERT INTO US_FILLS",
                "INSERT INTO US_PROFIT_CAPTURE_LIFECYCLE", "UPDATE US_EXECUTION_CLAIMS",
                "UPDATE US_EXECUTION_ATTEMPTS", "INSERT INTO US_ORDER_EVENTS")):
            counters["economic_writes"] += 1
    clock[0] += delta
    sa.event.listen(e, "before_cursor_execute", count)
    try:
        started = time.perf_counter()
        result = worker.run_reconcile_once(
            provider=object(), trade_date=TD, session_run_id="fixture",
            writer_generation=generation, conn=None,
            scope={"env": "practice", "market": "US", "account_id": FP,
                   "trading_epoch_id": EPOCH},
            prefetched_fills={"status": "OK", "fills": source},
        )
        elapsed = (time.perf_counter()-started)*1000
    finally:
        sa.event.remove(e, "before_cursor_execute", count)
    assert result["filled_rows"] == len(rows)
    assert result["reconcile_status"] == "OK" and result["unresolved_count"] == 0
    assert result["replay_status"] == "NO_ACTIVE_CLAIMS"
    return result, elapsed, counters


def test_stage4_terminal_witness_native_many_cycles(pg_engine, monkeypatch, tmp_path):
    prepare(pg_engine, monkeypatch, tmp_path)
    monkeypatch.setenv("US_RECONCILE_COMPLETED_CLAIM_NOOP", "1")
    clock = [0.]
    for holdings in (5, 10, 15):
        for delta, repeats in ((121, 75), (10, 18)):
            # Seed equivalent isolated ledgers before each arm. Alternating
            # blocks avoids bias from process/DB warmup, without mutating a
            # candidate witness with a baseline write between measurements.
            orders = [("0","1"),("1","0"),("0","1")]
            random.Random(holdings+delta).shuffle(orders)
            report = {"0": [], "1": []}
            persist = {"0": [], "1": []}
            stages = {"0": [], "1": []}
            full = {"0":0,"1":0}
            counts = {"0":[], "1":[]}
            expected = None
            for pair in orders:
                for flag in pair:
                    rows = seed(pg_engine, holdings)
                    restore_memo(clock, monkeypatch)
                    with patch.dict(os.environ, {"US_STAGE4_TERMINAL_RECEIPT_WITNESS":flag}):
                        initial, _, _ = cycle(pg_engine, rows, clock)
                        assert initial["fill_receipt_commit"] is not None
                        own_snapshot = snapshot(pg_engine)
                        if expected is None:
                            expected = own_snapshot
                        assert own_snapshot == expected
                        if flag == "1":
                            # All five complete native receipts: no blind
                            # use of memo state or synthesized receipt proof.
                            assert len(worker._STAGE4_FILL_MEMOS[TD].terminal_witnesses) == 5
                        for _ in range(repeats//3):
                            result, elapsed, ctr = cycle(pg_engine, rows, clock, delta=delta)
                            assert snapshot(pg_engine) == expected
                            if flag=="1":
                                assert result["fill_receipt_commit"] is None, "not an actual new DB commit"
                                assert result["fill_current_db_witness_count"] == 5
                                assert ctr["economic_writes"] == 0
                            elif delta == 121:
                                assert result["fill_receipt_commit"] is not None
                            full[flag] += int(result["fill_receipt_commit"] is not None)
                            report[flag].append(elapsed)
                            counts[flag].append(ctr["sql"])
                            phase = result["latency"]["phases_ms"]
                            persist[flag].append(phase["db_fill_persist_or_memo"])
                            stages[flag].append(phase["current_fill_stage_updates"])
            print("US_STAGE4_TERMINAL_CURRENT_PROOF_COMPARE", {
                "holdings":holdings,"receipts":5,"prior_aborts":33,"each_arm_repeats":repeats,
                "virtual_interval_sec":delta,"baseline":stats(report["0"]),"candidate":stats(report["1"]),
                "persist_baseline":stats(persist["0"]),"persist_candidate":stats(persist["1"]),
                "stage_baseline":stats(stages["0"]),"stage_candidate":stats(stages["1"]),
                "full_saves":full,"sql_baseline":sorted(set(counts["0"])),"sql_candidate":sorted(set(counts["1"])),
            })
            assert len(report["0"]) == len(report["1"]) == repeats
            if delta==121:
                assert max(counts["1"]) < min(counts["0"])
                assert full == {"0":repeats,"1":0}
    # Exact PM workload count mix: 75 TTL full-save opportunities and 595
    # ordinary memo hits (not real market wall-clock replay). Use 70 groups
    # of eight 10s hits and five groups of seven. Each independently seeded
    # arm observes the same 670 native receipts batches and cadence.
    for holdings in (5, 10, 15):
        report = {"0":[], "1":[]}
        persist = {"0":[], "1":[]}
        stages = {"0":[], "1":[]}
        counts = {"0":[], "1":[]}
        full = {"0":0,"1":0}
        expected = None
        groups = [8]*70 + [7]*5
        random.Random(1231+holdings).shuffle(groups)
        for block in range(3):
            pair = ("0","1") if block%2==0 else ("1","0")
            intervals = [delta for hits in groups[block*25:(block+1)*25]
                         for delta in [121]+[10]*hits]
            for flag in pair:
                rows = seed(pg_engine, holdings)
                restore_memo(clock, monkeypatch)
                with patch.dict(os.environ, {"US_STAGE4_TERMINAL_RECEIPT_WITNESS":flag}):
                    initial, _, _ = cycle(pg_engine, rows, clock)
                    assert initial["fill_receipt_commit"] is not None
                    own_snapshot = snapshot(pg_engine)
                    if expected is None:
                        expected = own_snapshot
                    assert own_snapshot == expected
                    for delta in intervals:
                        result, elapsed, ctr = cycle(pg_engine, rows, clock, delta=delta)
                        assert snapshot(pg_engine) == expected
                        assert (result["fill_receipt_commit"] is not None) == (flag=="0" and delta==121)
                        if flag=="1":
                            assert ctr["economic_writes"] == 0
                            assert result["fill_current_db_witness_count"] == 5
                        report[flag].append(elapsed)
                        counts[flag].append(ctr["sql"])
                        phase = result["latency"]["phases_ms"]
                        persist[flag].append(phase["db_fill_persist_or_memo"])
                        stages[flag].append(phase["current_fill_stage_updates"])
                        full[flag] += int(result["fill_receipt_commit"] is not None)
        assert len(report["0"]) == len(report["1"]) == 670
        assert full == {"0":75,"1":0}
        print("US_STAGE4_TERMINAL_PM_MIXED_REPLAY", {
            "holdings":holdings,"receipt_count":5,"prior_aborts":33,"each_arm_repeats":670,
            "baseline":stats(report["0"]),"candidate":stats(report["1"]),
            "persist_baseline":stats(persist["0"]),"persist_candidate":stats(persist["1"]),
            "stage_baseline":stats(stages["0"]),"stage_candidate":stats(stages["1"]),
            "full_saves":full,"sql_baseline":sum(counts["0"]),"sql_candidate":sum(counts["1"]),
            "sql_baseline_per_cycle":sorted(set(counts["0"])),"sql_candidate_per_cycle":sorted(set(counts["1"])),
        })
    # Native unknown remaining can be a candidate only after exact current
    # persisted complete proof (both top and meta must agree if present).
    rows = seed(pg_engine, 5)
    for record in rows:
        record["remaining_qty"] = record["meta"]["remaining_qty"] = None
    restore_memo(clock, monkeypatch)
    monkeypatch.setenv("US_STAGE4_TERMINAL_RECEIPT_WITNESS", "1")
    cycle(pg_engine, rows, clock)
    assert len(worker._STAGE4_FILL_MEMOS[TD].terminal_witnesses) == 5
    verified, _, _ = cycle(pg_engine, rows, clock)
    assert verified["fill_receipt_commit"] is None
    before = snapshot(pg_engine)
    # DB evidence loss before TTL (memo would ordinarily hide this).
    with pg_engine.begin() as c:
        c.execute(sa.text("DELETE FROM us_order_events WHERE client_order_key='US_PC_PANW_tp1_6' AND event_type='ORDER_FILLED'"))
    restored, _, _ = cycle(pg_engine, rows, clock, delta=10)
    assert restored["fill_receipt_commit"]["count"] == 2  # PANW stage pair
    assert restored["fill_current_db_witness_count"] == 3
    assert snapshot(pg_engine) == before
    # Stage row lost between SQL commit and stage consumer. Canonical replay
    # restores exact TP lifecycle, and no new broker submission is possible.
    with pg_engine.begin() as c:
        c.execute(sa.text("DELETE FROM us_profit_capture_lifecycle WHERE symbol='LSCC' AND stage='tp1'"))
    restored, _, _ = cycle(pg_engine, rows, clock, delta=10)
    assert restored["fill_receipt_commit"]["count"] == 1  # LSCC only
    assert restored["fill_current_db_witness_count"] == 4
    assert snapshot(pg_engine) == before
    # Missing authoritative economic receipt must be restored, not hidden
    # behind the original terminal order or a previously verified digest.
    with pg_engine.begin() as c:
        c.execute(sa.text("DELETE FROM us_fills WHERE client_order_key='US_PC_ZS_tp2_3'"))
    restored, _, _ = cycle(pg_engine, rows, clock, delta=10)
    assert restored["fill_receipt_commit"]["count"] == 2  # ZS stage pair
    assert restored["fill_current_db_witness_count"] == 3
    assert snapshot(pg_engine) == before
    # A broker response missing a previously proven receipt is not a delta
    # success. Re-check all observed rows; the late receipt then returns and
    # only its same-symbol group goes through canonical economic persistence.
    missing, _, _ = cycle(pg_engine, rows[:-1], clock, delta=10)
    assert missing["fill_current_db_witness_count"] == 0
    assert missing["fill_receipt_commit"]["count"] == 4
    assert snapshot(pg_engine) == before
    late, _, _ = cycle(pg_engine, rows, clock, delta=10)
    assert late["fill_current_db_witness_count"] == 3
    assert late["fill_receipt_commit"]["count"] == 2
    assert snapshot(pg_engine) == before
    # Broker-native correction is a new source, not a memo replay.
    corrected = deepcopy(rows)
    corrected[0]["price_usd"] = corrected[0]["avg_price_usd"] = 105.5
    corrected[0]["raw"]["price"] = 105.5
    corrected[0]["meta"]["fee_usd"] = 1.23
    result, _, _ = cycle(pg_engine, corrected, clock, delta=10)
    assert result["fill_receipt_commit"]["count"] == 2
    assert result["fill_current_db_witness_count"] == 3
    fixed = snapshot(pg_engine)
    assert any(v[1].startswith("US_PC_PANW_tp1") and float(v[3])==105.5 and v[-1]=="1.23" for v in fixed[2])
    assert any(v[1].startswith("US_PC_PANW_tp1") and float(v[3])==105.5 for v in fixed[3])
    # Writer generation replacement cannot reuse earlier local proof.
    restarted, _, _ = cycle(pg_engine, corrected, clock, delta=10, generation="new")
    assert restarted["fill_receipt_commit"] is not None
    assert snapshot(pg_engine) == fixed
    # Source failure or a broken proof cannot permit READY: a real
    # persistence failure prevents any successful worker result.
    from trader.us.execution import stage4_terminal_fill_witness as witness
    with patch.object(witness,"_read",side_effect=RuntimeError("fixture disconnected")), \
         patch.object(__import__("trader.us.db.repos",fromlist=["save_fills_with_result"]),
                      "save_fills_with_result",return_value={"status":"DB_ERROR"}):
        with pytest.raises(RuntimeError, match="US_STAGE4_FILLS_PERSIST_UNVERIFIED"):
            cycle(pg_engine, corrected, clock, delta=10, generation="new")
    assert worker._STAGE4_FILL_MEMOS[TD].terminal_witnesses == ()
    # Native partial/regressed quantity falls through to strict canonical path.
    partial = deepcopy(corrected)
    partial[1].update({"qty":3,"cumulative_filled_qty":3,"remaining_qty":1})
    partial[1]["meta"].update({"cumulative_filled_qty":3,"remaining_qty":1})
    with pytest.raises(RuntimeError,match="US_STAGE4_FILLS_PERSIST_UNVERIFIED"):
        cycle(pg_engine, partial, clock, delta=10, generation="new")
    assert worker._STAGE4_FILL_MEMOS[TD].terminal_witnesses == ()
