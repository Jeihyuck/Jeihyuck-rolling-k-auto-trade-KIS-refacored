"""Real PG native first/changed receipt attribution and failure regression.

The frozen summary function below is the exact previous 592c748 body, with
only namespace/name qualification. It exercises the actual original locked
native save on the same synthetic scope-race input; no broker network.
"""
from __future__ import annotations
from copy import deepcopy
import os
import random
from unittest.mock import patch
import pytest
import sqlalchemy as sa
from tests.us.test_us_postgres_integration_real import pg_engine
from tests.us.test_us_stage4_completed_claim_replay_20261231 import prepare, seed, snapshot, stats, TD, FP
from tests.us.test_us_stage4_terminal_witness_20261231 import cycle, restore_memo
from trader.us.db import repos
from trader.us.execution import authoritative_reconcile_worker as worker

pytestmark = pytest.mark.skipif(os.getenv("US_COMPLETED_CLAIM_TEST_PG") != "1",
                                reason="isolated native Stage4 PostgreSQL fixture")

def legacy_summary_592c748(fills: list[dict], trade_date: str | None = None) -> dict:
    """Structured fill-save result for close/reconcile callers."""
    inserted = repos.save_fills(fills, trade_date=trade_date)
    terminal_statuses = {
        "UNATTRIBUTED_BROKER_FILL",
        "BROKER_FILL_IMPORT_PERSIST_FAILED",
        "BROKER_FILL_RECOVERY_UNAVAILABLE",
        "EXECUTION_CLAIM_UPDATE_FAILED",
        "EVIDENCE_QUANTITY_REGRESSION",
        "EVIDENCE_QUANTITY_CONFLICT",
        "EVIDENCE_QUANTITY_OVERFLOW",
        "FILL_ACCOUNTING_INVARIANT_FAILED",
        "RECONCILE_UPDATE_FAILED",
        "FILL_ORDER_NOT_FOUND",
        "FILL_ORIGINAL_ORDER_NOT_FOUND",
        "FILL_ORIGINAL_SCOPE_UNVERIFIED",
        "RECONCILE_ORDER_IDENTITY_REQUIRED",
        "RECONCILE_TRADE_DATE_REQUIRED",
        "RECONCILE_QTY_EVIDENCE_MISSING",
        "FILL_EPOCH_COLLISION",
        "ORDER_EPOCH_MISMATCH",
    }
    status_counts: dict[str, int] = {}
    for f in fills or []:
        status = str(f.get("save_status") or "")
        if status in terminal_statuses:
            status_counts[status] = status_counts.get(status, 0) + 1
    regression_count = status_counts.get("EVIDENCE_QUANTITY_REGRESSION", 0)
    if repos._LAST_SAVE_FILLS_ERROR:
        return {"status": "DB_ERROR", "inserted_count": int(inserted or 0), "updated_count": 0,
                "unchanged_count": 0, "regression_count": regression_count,
                "error_status_counts": status_counts, "error": repos._LAST_SAVE_FILLS_ERROR}
    if status_counts:
        priority = [
            "UNATTRIBUTED_BROKER_FILL",
            "BROKER_FILL_RECOVERY_UNAVAILABLE",
            "BROKER_FILL_IMPORT_PERSIST_FAILED",
            "EXECUTION_CLAIM_UPDATE_FAILED",
            "EVIDENCE_QUANTITY_OVERFLOW",
            "EVIDENCE_QUANTITY_CONFLICT",
            "EVIDENCE_QUANTITY_REGRESSION",
            "FILL_ACCOUNTING_INVARIANT_FAILED",
            "RECONCILE_UPDATE_FAILED",
            "FILL_ORDER_NOT_FOUND",
        "FILL_ORIGINAL_ORDER_NOT_FOUND",
        "FILL_ORIGINAL_SCOPE_UNVERIFIED",
            "RECONCILE_ORDER_IDENTITY_REQUIRED",
            "RECONCILE_TRADE_DATE_REQUIRED",
            "RECONCILE_QTY_EVIDENCE_MISSING",
            "FILL_EPOCH_COLLISION",
            "ORDER_EPOCH_MISMATCH",
        ]
        status = next((s for s in priority if status_counts.get(s)), next(iter(status_counts)))
        return {"status": status, "inserted_count": int(inserted or 0),
                "updated_count": 0,
                "unchanged_count": max(0, len(fills or []) - int(inserted or 0) - sum(status_counts.values())),
                "regression_count": regression_count, "error_status_counts": status_counts}
    return {"status": "OK", "inserted_count": int(inserted or 0), "updated_count": 0,
            "unchanged_count": max(0, len(fills or []) - int(inserted or 0)), "regression_count": 0,
            "error_status_counts": {}}



def test_native_first_and_changed_attribution_pg(pg_engine, monkeypatch, tmp_path):
    prepare(pg_engine, monkeypatch, tmp_path)
    monkeypatch.setenv("US_RECONCILE_COMPLETED_CLAIM_NOOP","1")
    monkeypatch.setenv("US_STAGE4_TERMINAL_RECEIPT_WITNESS","1")
    clock=[0.]
    for holdings in (5,10,15):
        report={phase:{k:[] for k in ("0","1")} for phase in ("first","changed")}
        counts={phase:{k:[] for k in ("0","1")} for phase in ("first","changed")}
        expected_first=expected_changed=None
        order=[("0","1"),("1","0")]*10
        random.Random(holdings).shuffle(order)
        for pair in order:
            for flag in pair:
                rows=seed(pg_engine,holdings)
                restore_memo(clock,monkeypatch)
                with patch.dict(os.environ,{"US_RECONCILE_NATIVE_ATTRIBUTION_REUSE":flag}):
                    initial, elapsed, ctr=cycle(pg_engine,rows,clock)
                    assert initial["fill_receipt_commit"]["count"]==5
                    report["first"][flag].append(elapsed)
                    counts["first"][flag].append(ctr)
                    observed=snapshot(pg_engine)
                    if expected_first is None:expected_first=observed
                    assert observed==expected_first
                    # Changed LSCC native receipt is single-order delta: the
                    # original scoped first lookup and later fresh locked
                    # send identity/account checks still apply.
                    amended=deepcopy(rows)
                    amended[1]["price_usd"]=amended[1]["avg_price_usd"]=105.5
                    amended[1]["raw"]["price"]=105.5
                    amended[1]["meta"]["fee_usd"]=1.23
                    changed,elapsed,ctr=cycle(pg_engine,amended,clock,delta=10)
                    assert changed["fill_current_db_witness_count"]==4
                    assert changed["fill_receipt_commit"]["count"]==1
                    report["changed"][flag].append(elapsed)
                    counts["changed"][flag].append(ctr)
                    observed=snapshot(pg_engine)
                    if expected_changed is None:expected_changed=observed
                    assert observed==expected_changed
        for phase in ("first","changed"):
            print("US_NATIVE_ATTRIBUTION_RECEIPT_COMPARE", {
                "phase":phase,"holdings":holdings,"each_arm_repeats":20,
                "baseline":stats(report[phase]["0"]),"candidate":stats(report[phase]["1"]),
                "baseline_sql":sorted({x["sql"] for x in counts[phase]["0"]}),
                "candidate_sql":sorted({x["sql"] for x in counts[phase]["1"]}),
                "baseline_attribution_reads":sorted({x["attribution_reads"] for x in counts[phase]["0"]}),
                "candidate_attribution_reads":sorted({x["attribution_reads"] for x in counts[phase]["1"]}),
            })
            assert max(x["attribution_reads"] for x in counts[phase]["1"]) < min(x["attribution_reads"] for x in counts[phase]["0"])


def test_native_attribution_conflicts_and_failure_propagation(pg_engine, monkeypatch, tmp_path):
    prepare(pg_engine,monkeypatch,tmp_path)
    monkeypatch.setenv("US_RECONCILE_COMPLETED_CLAIM_NOOP","1")
    monkeypatch.setenv("US_STAGE4_TERMINAL_RECEIPT_WITNESS","1")
    clock=[0.]
    original= repos._native_fill_attribution_reuse_safe
    observed_reuse=[]
    def check(*args,**kwargs):
        result=original(*args,**kwargs)
        observed_reuse.append(bool(result))
        return result
    monkeypatch.setattr(repos,"_native_fill_attribution_reuse_safe",check)
    for case in ("padded_alias","wrong_client_alias","partial_then_full"):
        expected=None
        for flag in ("0","1"):
            observed_reuse.clear()
            rows=seed(pg_engine,5)
            with patch.dict(os.environ,{"US_RECONCILE_NATIVE_ATTRIBUTION_REUSE":flag}):
                if case=="partial_then_full":
                    native=deepcopy(rows[1])
                    native.update({"qty":2,"cumulative_filled_qty":2,"remaining_qty":2,"status":"PARTIALLY_FILLED"})
                    native["meta"].update({"cumulative_filled_qty":2,"remaining_qty":2})
                    native["raw"]["qty"]=2
                    part=repos.save_fills_with_result([native],trade_date=TD)
                    assert part["status"]=="OK"
                    full=repos.save_fills_with_result([deepcopy(rows[1])],trade_date=TD)
                    assert full["status"]=="OK"
                    economic=snapshot(pg_engine)
                    # Actual native terminal idempotency remains successful,
                    # not a false error from the new status propagation.
                    repeated=repos.save_fills_with_result([deepcopy(rows[1])],trade_date=TD)
                    assert repeated["status"]=="OK" and snapshot(pg_engine)==economic
                    got=(part["status"],full["status"],economic)
                    if flag=="1":assert any(observed_reuse)
                else:
                    native=deepcopy(rows[0])
                    if case=="padded_alias":
                        native["order_no"]=native["order_no_raw"]="000"+native["order_no"]
                        native["raw"]["order_no"]=native["order_no"]
                    else:
                        native["client_order_key"]="US_PC_PANW_tp2_3"
                    result=repos.save_fills_with_result([native],trade_date=TD)
                    economic=snapshot(pg_engine)
                    # No wrong-client-key quantity can be attributed to the
                    # sibling TP2. Original strict fallback is unchanged.
                    assert [row for row in economic[2] if row[1]=="US_PC_PANW_tp2_3"][0][2]==0
                    assert not any(observed_reuse)
                    got=(result["status"],economic)
                if expected is None:expected=got
                assert got==expected

    real_mark=repos.mark_order_filled_by_reconcile
    def injected_race(kind):
        mutated=False
        def once(**kwargs):
            nonlocal mutated
            if not mutated and kwargs.get("_conn") is None:
                mutated=True
                with pg_engine.begin() as c:
                    if kind=="scope":
                        c.execute(sa.text("UPDATE us_orders SET account_id='synthetic-other' WHERE client_order_key='US_PC_PANW_tp1_6'"))
                    else:
                        c.execute(sa.text("UPDATE us_orders SET meta=meta || '{\"entry_exit_contract_sha256\":\"synthetic-conflict\"}'::jsonb WHERE client_order_key='US_PC_PANW_tp1_6'"))
            return real_mark(**kwargs)
        return once
    for kind,expected_status in (("scope","FILL_ORIGINAL_SCOPE_CONFLICT"),
                                  ("contract","FILL_ORIGINAL_CONTRACT_CONFLICT")):
        # Reproduce prior exact false-success summary on real locked native
        # DB write failure; do not assert the old main loop actually emitted
        # READY (other later phases could separately fail).
        rows=seed(pg_engine,5); before=snapshot(pg_engine)
        old_row=deepcopy(rows[0])
        with patch.object(repos,"mark_order_filled_by_reconcile",side_effect=injected_race(kind)), \
             patch.dict(os.environ,{"US_RECONCILE_NATIVE_ATTRIBUTION_REUSE":"0"}):
            old=legacy_summary_592c748([old_row],trade_date=TD)
        assert old_row["atomic_reconcile_result"]["status"]==expected_status
        assert old["status"]=="OK" and old["inserted_count"]==0 and snapshot(pg_engine)==before
        # Same real worker input, the changed summary now aborts before any
        # successful worker result; caller main() enters its FAILED path.
        rows=seed(pg_engine,5); before=snapshot(pg_engine)
        restore_memo(clock,monkeypatch)
        with patch.object(repos,"mark_order_filled_by_reconcile",side_effect=injected_race(kind)), \
             patch.dict(os.environ,{"US_RECONCILE_NATIVE_ATTRIBUTION_REUSE":"1"}):
            with pytest.raises(RuntimeError,match="US_STAGE4_FILLS_PERSIST_UNVERIFIED"):
                cycle(pg_engine,[rows[0]],clock)
        assert snapshot(pg_engine)==before
        assert worker._STAGE4_FILL_MEMOS[TD]._digest is None
        # Restore only the synthetic test hook's external corruption. The
        # next fresh native receipt commits exactly once, no old approval
        # or phantom stage/fill was created by the failed transaction.
        with pg_engine.begin() as c:
            if kind=="scope":
                c.execute(sa.text("UPDATE us_orders SET account_id=:a WHERE client_order_key='US_PC_PANW_tp1_6'"),{"a":FP})
            else:
                c.execute(sa.text("""
                    UPDATE us_orders SET meta=jsonb_set(meta,'{entry_exit_contract_sha256}',meta->'entry_exit_contract'->'sha256')
                    WHERE client_order_key='US_PC_PANW_tp1_6'
                """))
        # A complete current broker snapshot contains the other four
        # synthetic ACKed receipts too. Do not manufacture an OK result for
        # those unrelated still-pending rows via an incomplete fake book.
        recovered,_,_=cycle(pg_engine,rows,clock)
        assert recovered["fill_receipt_commit"]["count"]==5
        after=snapshot(pg_engine)
        assert len(after[3])==5
        assert len([f for f in after[3] if f[1]=="US_PC_PANW_tp1_6"])==1
        assert len([e for e in after[5] if e[0]=="US_PC_PANW_tp1_6" and e[1]=="ORDER_FILLED"])==1

    # Declared original portfolio metadata cannot replace a missing typed
    # scope in a current native US_STANDARD order, even without a race.
    rows=seed(pg_engine,5); before=snapshot(pg_engine)
    with pg_engine.begin() as c:
        c.execute(sa.text("UPDATE us_orders SET portfolio_epoch_id=NULL WHERE client_order_key='US_PC_PANW_tp1_6'"))
    restore_memo(clock,monkeypatch)
    observed_reuse.clear()
    with pytest.raises(RuntimeError,match="US_STAGE4_FILLS_PERSIST_UNVERIFIED"):
        cycle(pg_engine,[rows[0]],clock)
    assert not any(observed_reuse)
    assert snapshot(pg_engine)==before
    assert worker._STAGE4_FILL_MEMOS[TD]._digest is None
    print("US_NATIVE_ATOMIC_STATUS_RACE_REGRESSION",{
        "legacy_summary_false_ok":2,"actual_atomic_errors":["FILL_ORIGINAL_SCOPE_CONFLICT","FILL_ORIGINAL_CONTRACT_CONFLICT"],
        "new_worker_false_ok":0,"external_scope_missing_rejected":1,
        "economic_mutation_on_failed_receipt":0,"fresh_recovery_exact_commit":2,
    })
