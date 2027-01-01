"""Native non-TP source replay, isolated PG only (synthetic account/order data)."""
from __future__ import annotations
from copy import deepcopy
from datetime import date, datetime, timezone
from dataclasses import replace
import os
import random
import uuid
from unittest.mock import patch

import pytest
import sqlalchemy as sa
from tests.us.test_us_postgres_integration_real import pg_engine
from tests.us.test_us_stage4_completed_claim_replay_20261231 import (
    prepare, snapshot, stats, TD, ACCOUNT, FP, EPOCH, PORT, HOLDINGS,
)
from tests.us.test_us_stage4_terminal_witness_20261231 import cycle, restore_memo
from trader.execution_state import SemanticActionIdentity
from trader.us.db import repos
from trader.us.entry_exit_contract import build_us_entry_exit_contract
from trader.us.execution import authoritative_reconcile_worker as worker
from trader.us.execution.stage4_non_tp_fill_witness import (
    NonTpTerminalScope, closed_secondary_indices,
)

pytestmark = pytest.mark.skipif(os.getenv("US_COMPLETED_CLAIM_TEST_PG") != "1",
                                reason="isolated native PG")
# Same family/count/sequence as the observed incident, but synthetic pricing,
# symbols, contract economics and account. Never operational data.
GROUPS = (
    ("SYNAAA", "soft_stop_loss", "SOFT_STOP", "US_LEGACY_SOFT_STOP_FIRST_PARTIAL", 2),
    ("SYNAAA", "persistent_soft_stop_full_exit", "HARD_STOP", "HARD_STOP", 5),
    ("SYNBBB", "swing_giveback_partial_v3", "PROFIT_DEFENSE_PARTIAL", "PROFIT_DEFENSE_PARTIAL", 4),
    ("SYNAAA", "swing_giveback_partial_v3", "PROFIT_DEFENSE_PARTIAL", "PROFIT_DEFENSE_PARTIAL", 6),
)
# All identities and money are generated fixture values.
CYCLE = {"SYNAAA":"synthetic-non-tp-life-A", "SYNBBB":"synthetic-non-tp-life-B"}


def seed_non_tp(e, holdings, *, closed=True, defect=None):
    rows = []
    with e.begin() as c:
        repos._ensure_us_position_risk_state_table(c)
        for table in ("us_execution_attempts","us_execution_claims","us_order_events",
                      "us_fills","us_orders","us_order_intents","us_profit_capture_lifecycle",
                      "us_positions","us_position_risk_state"):
            c.exec_driver_sql("DELETE FROM "+table)
        for s in [x for x in (["SYNAAA","SYNBBB","SYNCCC"]+[x for x in HOLDINGS if x not in {"LSCC","ZS"}]) if not (closed and x=="SYNAAA")][:holdings]:
            c.execute(sa.text("""
                INSERT INTO us_positions(as_of,symbol,exchange,qty,avg_cost,current_px,meta,trading_epoch_id)
                VALUES (:td,:s,'NASDAQ',20,100,104,'{}'::jsonb,:e)
            """),{"td":TD,"s":s,"e":EPOCH})
        life = dict(lifecycle_id=CYCLE["SYNAAA"], position_cycle_id=CYCLE["SYNAAA"],
                    portfolio_epoch_id=PORT, env="practice", account_id=ACCOUNT,
                    trading_epoch_id=EPOCH, strategy_owner="US_STANDARD",
                    is_open=not closed, last_seen_qty=0 if closed else 20)
        if closed:
            life.update(closed_trade_date=TD, closed_at=TD+"T20:00:00+00:00")
        c.execute(sa.text("""
            INSERT INTO us_position_risk_state(trading_epoch_id,trade_date,symbol,state)
            VALUES (:e,:td,'SYNAAA',CAST(:state AS jsonb))
        """),{"e":EPOCH,"td":TD,"state":repos._json_param({"lifecycle":life})})
        # Original native BUY lineage remains present after all current
        # SELL receipts, same scope and contract across one position cycle.
        originals={}
        from trader.us.decision_evidence_5w1h import (build_decision_evidence,
            verified_original_buy_decision_binding,attach_original_buy_bound_sell_audit)
        for bn,sym in enumerate(CYCLE):
            buy_day="2026-12-29";key="SYNTH-ORIG-BUY-"+sym;no=str(69900+bn)
            esym="SYNWRONG" if defect=="wrong_5w1h_symbol" and sym=="SYNBBB" else sym
            evidence=build_decision_evidence(decision_id=f"synthetic-entry-{sym}",side="BUY",
                strategy_owner="US_STANDARD",symbol=esym,decision_at=buy_day+"T14:30:00+00:00",
                policy_version="fixture-v3",code_sha="f"*40,position_lifecycle_id="ENTRY:US_STANDARD:"+esym,
                decision_reason="synthetic confirmed entry",facts={},thresholds={},market_context={},sizing={"qty":25})
            with patch.dict(os.environ,{"US_SWING_EXIT_MODE":"V3_ACTIVE_PRACTICE","US_SWING_V3_DEPLOY_APPROVED":"1"}):
                contract=build_us_entry_exit_contract({"symbol":sym,"strategy_owner":"US_STANDARD",
                    "position_action":"NEW_POSITION_BUY","book":"SWING_BOOK","horizon":"SWING_CARRY",
                    "exit_policy":"US_SWING_DEFAULT","entry_decision_evidence_5w1h":evidence,
                    "entry_decision_evidence_sha256":evidence["sha256"]})
            if defect=="wrong_signed_symbol" and sym=="SYNBBB":
                from trader.us.entry_exit_contract import _sha, verify_us_entry_exit_contract
                contract["symbol"]="SYNWRONG"
                contract.pop("sha256")
                contract["sha256"]=_sha(contract)
                assert verify_us_entry_exit_contract(contract)
            original_meta={"position_action":"NEW_POSITION_BUY","env":"practice","strategy_owner":"US_STANDARD",
                "broker_account_hash":FP,"trading_epoch_id":EPOCH,"portfolio_epoch_id":PORT,
                "position_cycle_id":CYCLE[sym],"position_lifecycle_id":CYCLE[sym],
                "entry_exit_contract":contract,"entry_exit_contract_sha256":contract["sha256"],
                "entry_exit_contract_version":contract["version"],"pre_order_holding_qty":0,
                "entry_decision_evidence_5w1h":evidence,"entry_decision_evidence_sha256":evidence["sha256"]}
            fill_meta={**original_meta,"fill_evidence_type":"KIS_ORDER_CUMULATIVE_ACTUAL",
                       "source":"unverified-source" if defect=="wrong_original_native_source" and sym=="SYNBBB" else "broker_order_observation",
                       "cumulative_filled_qty":25,"is_synthetic":False}
            params={"day":buy_day,"key":key,"no":no,"sym":sym,"e":EPOCH,"a":FP,"p":PORT,
                    "cycle":CYCLE[sym],"meta":repos._json_param(original_meta),"fill_meta":repos._json_param(fill_meta)}
            c.execute(sa.text("""
              INSERT INTO us_order_intents(trade_date,client_order_key,symbol,exchange,side,qty,strategy,status,
                           trading_epoch_id,account_id,portfolio_epoch_id,position_cycle_id,meta)
              VALUES (:day,:key,:sym,'NASDAQ',:intent_side,25,'us_pb1','SENT',:e,:a,:p,:cycle,CAST(:meta AS jsonb))
            """),{**params,"intent_side":"SELL" if defect=="wrong_original_intent_side" and sym=="SYNBBB" else "BUY"})
            c.execute(sa.text("""
              INSERT INTO us_orders(trade_date,client_order_key,symbol,exchange,side,qty_requested,qty_filled,
                           avg_price_usd,order_no,status,trading_epoch_id,account_id,portfolio_epoch_id,position_cycle_id,meta,dry_run)
              VALUES (:day,:key,:sym,'NASDAQ','BUY',25,25,100,:no,'FILLED',:e,:a,:p,:cycle,CAST(:meta AS jsonb),FALSE)
            """),params)
            c.execute(sa.text("""
              INSERT INTO us_fills(trade_date,client_order_key,symbol,exchange,side,qty,price_usd,order_no,
                           filled_at,meta,fill_idempotency_key,trading_epoch_id,account_id,portfolio_epoch_id,position_cycle_id)
              VALUES (:day,:key,:sym,'NASDAQ','BUY',25,100,:no,'2026-12-29T14:35:00+00:00',
                        CAST(:fill_meta AS jsonb),:key,:e,:a,:p,:cycle)
            """),params)
            if defect=="wrong_original_source_alias" and sym=="SYNBBB":
                c.execute(sa.text("""
                    INSERT INTO us_fills(trade_date,client_order_key,symbol,exchange,side,qty,price_usd,order_no,
                           filled_at,meta,fill_idempotency_key,trading_epoch_id,account_id,portfolio_epoch_id,position_cycle_id)
                    SELECT trade_date,'SYNTH-ORIG-ALIAS',symbol,exchange,side,qty,price_usd,'000'||order_no,
                           filled_at,meta||jsonb_build_object('accounting_active',false),'SYNTH-ORIG-ALIAS-ID',
                           trading_epoch_id,account_id,portfolio_epoch_id,position_cycle_id
                      FROM us_fills WHERE client_order_key=:key
                """),params)
            receipt={"source_buy_trade_date":buy_day,"source_buy_client_order_key":key,
                     "source_entry_contract_sha256":contract["sha256"],"position_cycle_id":CYCLE[sym],
                     "portfolio_epoch_id":PORT}
            binding=verified_original_buy_decision_binding(symbol=sym,cycle=CYCLE[sym],contract=contract,
                intent_meta=original_meta,order_meta=original_meta,fill_meta=fill_meta,original_order_key=key,
                account_hash=FP,trading_epoch_id=EPOCH,portfolio_epoch_id=PORT)
            if esym==sym: assert binding
            originals[sym]=(contract,receipt,binding)
        for n,(sym,exit_type,family,action_label,qty) in enumerate(GROUPS):
            original,receipt,binding=originals[sym]
            contract=deepcopy(original)
            meta={"strategy_owner":"US_STANDARD","broker_account_hash":FP,"trading_epoch_id":EPOCH,
                  "portfolio_epoch_id":PORT,"position_cycle_id":CYCLE[sym],"position_lifecycle_id":CYCLE[sym],
                  "broker_avg_price":100.0,"stop_type":exit_type,"exit_family":family,
                  "source_entry_contract_version":original["version"],"source_entry_contract_sha256":original["sha256"],
                  "us_original_buy_sst_v1":receipt,
                  "reason":f"synthetic original {exit_type} observed signal"}
            if family=="PROFIT_DEFENSE_PARTIAL":
                meta.update(semantic_action=action_label,exit_stage=action_label,
                            v3_signed_entry_contract=deepcopy(contract))
            if binding:
                audit={"symbol":sym,"side":"SELL","qty":qty,"strategy_owner":"US_STANDARD",
                       "position_lifecycle_id":CYCLE[sym],"client_order_key":f"SYNTH-NONTP-{n}",
                       "exit_type":exit_type,"meta":meta}
                assert attach_original_buy_bound_sell_audit(audit,contract=original,binding=binding,
                    decision_at=TD+"T15:10:00+00:00",code_sha="f"*40)=="VERIFIED"
            if defect=="wrong_soft_instance" and n==0:
                meta["semantic_action"]="US_LEGACY_SOFT_STOP_FIRST_PARTIAL"
            from trader.us.execution.order_router import _semantic_action_identity
            identity=_semantic_action_identity({"symbol":sym,"side":"SELL","trade_date":TD,"qty":qty,
                    "strategy_owner":"US_STANDARD","position_lifecycle_id":CYCLE[sym],"meta":meta},
                    account_env="practice")
            if defect=="wrong_soft_instance" and n==0:
                identity=replace(identity, action_instance="synthetic-wrong-date")
            if defect=="missing_v3_source" and n==2:
                meta.pop("v3_signed_entry_contract")
            action=identity.action_key
            instance=identity.action_instance
            key=f"SYNTH-NONTP-{n}";attempt=f"SYNTH-ATTEMPT-{n}";no=str(70100+n)
            meta.update(execution_action_key=action,submit_attempt_id=attempt)
            p={"e":EPOCH,"a":FP,"p":PORT,"cycle":CYCLE[sym],"td":TD,"action":action,
                "label":identity.action.strip().upper(),"instance":instance,"qty":qty,"attempt":attempt,
                "key":key,"sym":sym,"no":no}
            c.execute(sa.text("""
                INSERT INTO us_execution_claims(action_key,env,account_id,market,trading_epoch_id,
                    portfolio_epoch_id,position_cycle_id,strategy_owner,lifecycle_id,action,action_instance,
                    target_qty,cumulative_filled_qty,remaining_target_qty,filled_qty_before_attempt,
                    active_attempt_id,action_state,trade_date,claim_conflicts)
                VALUES (:action,'practice',:a,'US',:e,:p,:cycle,'US_STANDARD',:cycle,:label,:instance,
                    :qty,0,:qty,0,:attempt,'IN_FLIGHT',:td,0)
            """),p)
            prior=n==0
            if prior:
                c.execute(sa.text("""
                    INSERT INTO us_execution_attempts(attempt_id,action_key,attempt_no,requested_qty,client_order_key,
                               cumulative_filled_qty,attempt_state,authoritative)
                    VALUES ('SYNTH-PRIOR-ATTEMPT',:action,1,:qty,'SYNTH-PRIOR-CLIENT',NULL,'ABANDONED_PRE_SUBMIT',TRUE)
                """),p)
                for event in ("BROKER_CLAIM_PREPARED","BROKER_SUBMIT_STARTED","BROKER_SUBMIT_ABORTED_PRE_IO"):
                    event_id=str(uuid.uuid4())
                    assert repos.append_us_order_event({
                        "event_id":event_id,"trade_date":TD,"event_type":event,
                        "event_timestamp":TD+"T15:00:00+00:00","session":"am",
                        "session_run_id":"fixture","tick_id":"fixture","trading_epoch_id":EPOCH,
                        "client_order_key":"SYNTH-PRIOR-CLIENT","submit_attempt_id":"SYNTH-PRIOR-ATTEMPT",
                        "symbol":sym,"side":"SELL","requested_qty":qty,
                        "raw_broker_order_no":None,"canonical_broker_order_no":None,
                        "position_lifecycle_id":CYCLE[sym],"position_cycle_id":CYCLE[sym],"portfolio_epoch_id":PORT,
                        "broker_account_hash":FP,"profit_capture_stage":None,"cumulative_filled_qty":None,
                        "payload":{"strategy_owner":"US_STANDARD"},"idempotency_key":event_id,
                    },_conn=c)
            if prior and defect=="wrong_prior_ack_client":
                event_id=str(uuid.uuid4())
                assert repos.append_us_order_event({
                    "event_id":event_id,"trade_date":TD,"event_type":"BROKER_ACK_RECEIVED",
                    "event_timestamp":TD+"T15:01:00+00:00","session":"am",
                    "session_run_id":"fixture","tick_id":"fixture","trading_epoch_id":EPOCH,
                    "client_order_key":"SYNTH-WRONG-PRIOR-CLIENT","submit_attempt_id":"SYNTH-PRIOR-ATTEMPT",
                    "symbol":sym,"side":"SELL","requested_qty":qty,
                    "raw_broker_order_no":"99999","canonical_broker_order_no":"99999",
                    "position_lifecycle_id":CYCLE[sym],"position_cycle_id":CYCLE[sym],"portfolio_epoch_id":PORT,
                    "broker_account_hash":FP,"profit_capture_stage":None,"cumulative_filled_qty":None,
                    "payload":{"strategy_owner":"US_STANDARD","broker_status":"ACK"},"idempotency_key":event_id,
                },_conn=c)
            c.execute(sa.text("""
                INSERT INTO us_execution_attempts(attempt_id,action_key,attempt_no,requested_qty,client_order_key,
                           cumulative_filled_qty,attempt_state,authoritative)
                VALUES (:attempt,:action,:attempt_no,:qty,:key,NULL,'ACKED',FALSE)
            """),{**p,"attempt_no":2 if prior else 1})
            c.execute(sa.text("""
                INSERT INTO us_orders(trade_date,client_order_key,symbol,exchange,side,qty_requested,qty_filled,
                    avg_price_usd,order_no,status,env,dry_run,account_id,trading_epoch_id,portfolio_epoch_id,
                    position_cycle_id,meta)
                VALUES (:td,:key,:sym,'NASDAQ','SELL',:qty,0,NULL,:no,'ACK','practice',FALSE,:a,:e,:p,:cycle,CAST(:meta AS jsonb))
            """),{**p,"meta":repos._json_param(meta)})
            price=104.0+n
            rows.append({"trade_date":TD,"symbol":sym,"exchange":"NASDAQ","side":"SELL",
                         "order_no":no,"order_no_raw":no,"qty":qty,"price_usd":price,
                         "avg_price_usd":price,"requested_qty":qty,"remaining_qty":0,
                         "cumulative_filled_qty":qty,"fill_evidence_type":"KIS_ORDER_CUMULATIVE_ACTUAL",
                         "broker_execution_time_status":"UNKNOWN_KIS_ORDER_CUMULATIVE",
                         "broker_executed_at":None,"status":"FILLED","raw":{"order_no":no,"qty":qty},
                         "meta":{"source_endpoint":"KIS_INQUIRE_CCNL","is_synthetic":False,
                                 "fill_evidence_type":"KIS_ORDER_CUMULATIVE_ACTUAL",
                                 "broker_execution_time_status":"UNKNOWN_KIS_ORDER_CUMULATIVE",
                                 "broker_executed_at":None,"remaining_qty":0,"requested_qty":qty,
                                 "cumulative_filled_qty":qty}})
    return rows


def seed_mixed_native_observation(e,holdings,*,defect=None):
    """3 current Stage4 receipts + one previously committed native hard exit."""
    rows=seed_non_tp(e,holdings,closed=True)
    source=rows[1];q=source["qty"];px=source["price_usd"]
    result=repos.apply_broker_order_observation(
        trade_date=TD,client_order_key="SYNTH-NONTP-1",raw_order_no=source["order_no"],
        canonical_order_no=source["order_no"],symbol=source["symbol"],side="SELL",
        requested_qty=q,filled_qty=q,remaining_qty=0,broker_status="FILLED",
        evidence_type="KIS_ORDER_CUMULATIVE_ACTUAL",observed_at=TD+"T15:15:00+00:00",
        raw_row={"requested_qty":q,"filled_qty":q,"remaining_qty":0,"avg_price_usd":px,
                 "avg_price":px,"order_no":source["order_no"]})
    assert result.get("status")=="OK" and result.get("authoritative") is True
    with e.begin() as c:
        meta=c.execute(sa.text("SELECT meta FROM us_fills WHERE client_order_key='SYNTH-NONTP-1'")).scalar_one()
        assert meta.get("source")=="broker_order_observation" and meta.get("source_endpoint") in (None,"")
        assert meta.get("fill_evidence_type")=="KIS_ORDER_CUMULATIVE_ACTUAL" and meta.get("is_synthetic") is False
        if defect=="atomic_source_conflict":
            c.execute(sa.text("""UPDATE us_order_events SET payload=jsonb_set(payload,'{source}',to_jsonb(CAST('unknown-source' AS text)))
                WHERE client_order_key='SYNTH-NONTP-1' AND event_type='ORDER_FILLED' AND payload->>'settlement_atomic'='true'"""))
    return rows


def all_snapshot(e):
    with e.connect() as c:
        risk=c.execute(sa.text("SELECT symbol,state::text FROM us_position_risk_state ORDER BY symbol")).all()
    return snapshot(e), risk


def assert_four_witnesses(e):
    ws=worker._STAGE4_FILL_MEMOS[TD].terminal_witnesses
    if len(ws)!=4:
        # No account, broker order numbers or proprietary payload: typed
        # eligibility evidence for synthetic fixture diagnosis only.
        with e.connect() as c:
            orders=c.execute(sa.text("SELECT COALESCE(meta->>'stop_type',meta->>'exit_type') AS kind,meta->>'strategy_owner' AS owner,meta->>'source_endpoint' AS source,status,qty_requested,qty_filled FROM us_orders WHERE side='SELL' ORDER BY id")).mappings().all()
            fills=c.execute(sa.text("SELECT meta->>'fill_evidence_type' AS kind,meta->>'source_endpoint' AS source,meta->>'remaining_qty' AS remaining FROM us_fills ORDER BY id")).mappings().all()
            claims=c.execute(sa.text("SELECT action,action_state,target_qty,cumulative_filled_qty,remaining_target_qty,action_instance IS NOT NULL AS instance_present FROM us_execution_claims ORDER BY action")).mappings().all()
        pytest.fail(f"expected four exact canonical generic receipts: captured={len(ws)}, orders={list(orders)}, fills={list(fills)}, claims={list(claims)}")
    assert all(isinstance(w.scope, NonTpTerminalScope) for w in ws)
    return ws


def test_non_tp_terminal_receipt_lifecycle_faults(pg_engine, monkeypatch, tmp_path):
    prepare(pg_engine,monkeypatch,tmp_path)
    monkeypatch.setenv("US_STAGE4_TERMINAL_RECEIPT_WITNESS","1")
    monkeypatch.setenv("US_STAGE4_NON_TP_TERMINAL_WITNESS","1")
    clock=[0.]
    rows=seed_non_tp(pg_engine,5,closed=True)
    restore_memo(clock,monkeypatch)
    first, _, _=cycle(pg_engine,rows,clock)
    assert first["fill_receipt_commit"]["count"]==4
    assert_four_witnesses(pg_engine)
    expected=all_snapshot(pg_engine)
    r,_,counts=cycle(pg_engine,rows,clock,delta=121)
    assert r["fill_current_db_witness_count"]==4 and r["fill_receipt_commit"] is None
    assert counts["economic_writes"]==0 and all_snapshot(pg_engine)==expected
    r,_,counts=cycle(pg_engine,rows,clock,delta=10)
    assert r["fill_current_db_witness_count"]==4 and counts["economic_writes"]==0
    # Same symbol native price correction must run all three related rows.
    corrected=deepcopy(rows)
    corrected[0]["price_usd"]=corrected[0]["avg_price_usd"]=106.
    corrected[0]["raw"]["price"]=106.
    r,_,_=cycle(pg_engine,corrected,clock,delta=10)
    assert r["fill_receipt_commit"]["count"]==3 and r["fill_current_db_witness_count"]==1
    corrected_snapshot=all_snapshot(pg_engine)
    assert_four_witnesses(pg_engine)
    # Missing atomic outbox from a same-symbol order invalidates the group.
    with pg_engine.begin() as c:
        c.execute(sa.text("DELETE FROM us_order_events WHERE client_order_key='SYNTH-NONTP-1' AND event_type='ORDER_FILLED'"))
    r,_,_=cycle(pg_engine,corrected,clock,delta=10)
    assert r["fill_receipt_commit"]["count"]==3 and r["fill_current_db_witness_count"]==1
    assert all_snapshot(pg_engine)==corrected_snapshot
    # Missing native receipt invalidates all exact scope reuse.
    r,_,_=cycle(pg_engine,corrected[:-1],clock,delta=10)
    assert r["fill_receipt_commit"]["count"]==3 and r["fill_current_db_witness_count"]==0
    cycle(pg_engine,corrected,clock,delta=10)
    assert all_snapshot(pg_engine)==corrected_snapshot
    assert_four_witnesses(pg_engine)
    # Restart/generation replacement needs a new original canonical write.
    r,_,_=cycle(pg_engine,corrected,clock,delta=10,generation="new")
    assert r["fill_receipt_commit"]["count"]==4 and all_snapshot(pg_engine)==corrected_snapshot
    # A partial broker order receipt is never a full terminal witness.
    partial=deepcopy(corrected);partial[0].update(qty=1,cumulative_filled_qty=1,remaining_qty=1,status="PARTIALLY_FILLED")
    partial[0]["meta"].update(cumulative_filled_qty=1,remaining_qty=1)
    with pytest.raises(RuntimeError,match="US_STAGE4_FILLS_PERSIST_UNVERIFIED"):
        cycle(pg_engine,partial,clock,delta=10,generation="new")
    # Missing current proof + failed canonical persistence cannot publish READY.
    from trader.us.execution import stage4_terminal_fill_witness as terminal
    with patch.object(terminal,"_read",side_effect=RuntimeError("fixture disconnected")), \
         patch.object(repos,"save_fills_with_result",return_value={"status":"DB_ERROR"}):
        with pytest.raises(RuntimeError,match="US_STAGE4_FILLS_PERSIST_UNVERIFIED"):
            cycle(pg_engine,corrected,clock,delta=121,generation="new")
    assert worker._STAGE4_FILL_MEMOS[TD].terminal_witnesses==()


def test_non_tp_open_soft_projection_not_elided(pg_engine, monkeypatch, tmp_path):
    prepare(pg_engine,monkeypatch,tmp_path)
    monkeypatch.setenv("US_STAGE4_TERMINAL_RECEIPT_WITNESS","1")
    monkeypatch.setenv("US_STAGE4_NON_TP_TERMINAL_WITNESS","1")
    clock=[0.]
    rows=seed_non_tp(pg_engine,5,closed=False)
    restore_memo(clock,monkeypatch)
    cycle(pg_engine,rows,clock)
    ws=assert_four_witnesses(pg_engine)
    scope={"env":"practice","market":"US","account_id":FP,"trading_epoch_id":EPOCH}
    assert closed_secondary_indices(dict(enumerate(ws)),trade_date=TD,scope=scope)==set()
    # On active same lifecycle the production secondary function must receive
    # the soft receipt, not be hidden by the complete economic proof.
    from trader.us.runner import trade_tick_runner as tick
    real=tick._mark_soft_stop_stages_from_records
    calls=[]
    def observe(records,**kw):
        if isinstance(records,list):
            calls.extend(str(row.get("order_no")) for row in records if isinstance(row,dict))
        return real(records,**kw)
    with patch.object(tick,"_mark_soft_stop_stages_from_records",side_effect=observe):
        r,_,_=cycle(pg_engine,rows,clock,delta=10)
    assert r["fill_current_db_witness_count"]==4 and rows[0]["order_no"] in calls
    # Actual original canonical projection persists its first execution.
    risk=repos.load_us_position_risk_state("SYNAAA",TD)
    assert risk["state"]["soft_stop_execution"]["soft_stop_triggered_today"] is True
    # Remove projection state; next cycle must recover it despite stable economics.
    with pg_engine.begin() as c:
        c.execute(sa.text("UPDATE us_position_risk_state SET state=state-'soft_stop_execution' WHERE symbol='SYNAAA' AND trading_epoch_id=:e"),{"e":EPOCH})
    cycle(pg_engine,rows,clock,delta=10)
    assert repos.load_us_position_risk_state("SYNAAA",TD)["state"]["soft_stop_execution"]["soft_stop_triggered_today"] is True
    # Explicit same-scope closed state is the only new skip. A different
    # reopened lifecycle must still enter the old guarded projection.
    with pg_engine.begin() as c:
        c.execute(sa.text("UPDATE us_position_risk_state SET state=jsonb_set(state,'{lifecycle,lifecycle_id}',to_jsonb(CAST('synthetic-new-life' AS text))) WHERE symbol='SYNAAA' AND trading_epoch_id=:e"),{"e":EPOCH})
    calls.clear()
    with patch.object(tick,"_mark_soft_stop_stages_from_records",side_effect=observe):
        cycle(pg_engine,rows,clock,delta=10)
    assert rows[0]["order_no"] in calls


def test_non_tp_first_partial_receipt_and_legacy_fence(pg_engine, monkeypatch, tmp_path):
    prepare(pg_engine,monkeypatch,tmp_path)
    monkeypatch.setenv("US_STAGE4_TERMINAL_RECEIPT_WITNESS","1")
    monkeypatch.setenv("US_STAGE4_NON_TP_TERMINAL_WITNESS","1")
    from trader.us.execution.stage4_terminal_fill_witness import capture_terminal_receipts
    from trader.us.execution.stage4_non_tp_fill_witness import classify_order
    rows=seed_non_tp(pg_engine,5,closed=False)
    partial=deepcopy(rows[0])
    partial.update(qty=1,cumulative_filled_qty=1,remaining_qty=1,status="PARTIALLY_FILLED")
    partial["meta"].update(cumulative_filled_qty=1,remaining_qty=1)
    # Actual isolated atomic persistence; no fake worker READY for pending.
    with capture_terminal_receipts(True) as captured:
        result=repos.save_fills_with_result([partial],trade_date=TD)
    assert result["status"]=="OK" and not captured
    with pg_engine.connect() as c:
        order=c.execute(sa.text("SELECT status,qty_filled FROM us_orders WHERE client_order_key='SYNTH-NONTP-0'")).one()
    assert order==("PARTIALLY_FILLED",1)
    with capture_terminal_receipts(True) as captured:
        assert repos.save_fills_with_result([deepcopy(rows[0])],trade_date=TD)["status"]=="OK"
    assert len(captured)==1 and isinstance(captured[0].scope,NonTpTerminalScope)
    # Direct strategy metadata gates, not inference from a closed position.
    meta={"strategy_owner":"US_STANDARD","exit_type":"soft_stop_loss","exit_family":"SOFT_STOP"}
    assert classify_order({},meta)=="SOFT_STOP"
    for update in ({"us_legacy_forward_management_version":"V2"}, {"forward_management_not_original_buy":True},
                   {"profit_capture_stage":"tp1"},{"trend_stage":"trend_trim"},{"strategy_owner":"TQQQ_INFINITE"},
                   {"exit_family":"HARD_STOP"},{"exit_type":"unknown"}):
        assert classify_order({},dict(meta,**update))==""

@pytest.mark.parametrize("defect,index",[("wrong_soft_instance",0),("missing_v3_source",2),("wrong_signed_symbol",2),("wrong_5w1h_symbol",2),("wrong_prior_ack_client",0),("wrong_original_intent_side",2),("wrong_original_source_alias",2),("wrong_original_native_source",2)])
def test_non_tp_original_router_lineage_fences(pg_engine,monkeypatch,tmp_path,defect,index):
    prepare(pg_engine,monkeypatch,tmp_path)
    monkeypatch.setenv("US_STAGE4_TERMINAL_RECEIPT_WITNESS","1")
    monkeypatch.setenv("US_STAGE4_NON_TP_TERMINAL_WITNESS","1")
    from trader.us.execution.stage4_terminal_fill_witness import capture_terminal_receipts
    rows=seed_non_tp(pg_engine,5,defect=defect)
    with capture_terminal_receipts(True) as captured:
        result=repos.save_fills_with_result([rows[index]],trade_date=TD)
    assert result["status"]=="OK" and not captured
    # Canonical native fill remains durable; only optional no-op proof denied.
    with pg_engine.connect() as c:
        assert c.execute(sa.text("SELECT status,qty_filled FROM us_orders WHERE client_order_key=:k"),
            {"k":f"SYNTH-NONTP-{index}"}).one()==("FILLED",rows[index]["qty"])


def test_non_tp_typed_source_alias_and_closed_clock(pg_engine,monkeypatch,tmp_path):
    prepare(pg_engine,monkeypatch,tmp_path)
    monkeypatch.setenv("US_STAGE4_TERMINAL_RECEIPT_WITNESS","1")
    monkeypatch.setenv("US_STAGE4_NON_TP_TERMINAL_WITNESS","1")
    from trader.us.execution.stage4_terminal_fill_witness import verify_current_receipts
    from trader.us.execution.stage4_non_tp_fill_witness import source_compatible
    rows=seed_non_tp(pg_engine,5,closed=True)
    clock=[0.];restore_memo(clock,monkeypatch)
    cycle(pg_engine,rows,clock)
    ws=assert_four_witnesses(pg_engine)
    scope={"env":"practice","market":"US","account_id":FP,"trading_epoch_id":EPOCH}
    current=verify_current_receipts(ws,rows,trade_date=TD,scope=scope)
    assert set(current)==set(range(4))
    assert closed_secondary_indices(current,trade_date=TD,scope=scope)=={0}
    for key in ("account_id","trading_epoch_id","portfolio_epoch_id","position_cycle_id",
                "position_lifecycle_id","strategy_owner","env","market","account_key","trading_env","exit_family"):
        bad=deepcopy(rows)
        bad[0]["meta"][key]="wrong-typed-identity"
        assert not source_compatible(current[0].scope,bad[0])
        assert set(verify_current_receipts(ws,bad,trade_date=TD,scope=scope))=={2}
    # The native prior attempt was authoritatively abandoned. Adding a
    # separate ACK with its exact attempt ID but wrong client must invalidate
    # the whole same-symbol current receipt group, not hide from client join.
    event_id=str(uuid.uuid4())
    with pg_engine.begin() as c:
        assert repos.append_us_order_event({
            "event_id":event_id,"trade_date":TD,"event_type":"BROKER_ACK_RECEIVED",
            "event_timestamp":TD+"T15:01:00+00:00","session":"am",
            "session_run_id":"fixture","tick_id":"fixture","trading_epoch_id":EPOCH,
            "client_order_key":"SYNTH-WRONG-PRIOR-CLIENT","submit_attempt_id":"SYNTH-PRIOR-ATTEMPT",
            "symbol":"SYNAAA","side":"SELL","requested_qty":2,
            "raw_broker_order_no":"99999","canonical_broker_order_no":"99999",
            "position_lifecycle_id":CYCLE["SYNAAA"],"position_cycle_id":CYCLE["SYNAAA"],"portfolio_epoch_id":PORT,
            "broker_account_hash":FP,"profit_capture_stage":None,"cumulative_filled_qty":None,
            "payload":{"strategy_owner":"US_STANDARD","broker_status":"ACK"},"idempotency_key":event_id,
        },_conn=c)
    assert set(verify_current_receipts(ws,rows,trade_date=TD,scope=scope))=={2}
    with pg_engine.begin() as c:
        c.execute(sa.text("DELETE FROM us_order_events WHERE event_id=:id"),{"id":event_id})
    assert set(verify_current_receipts(ws,rows,trade_date=TD,scope=scope))==set(range(4))
    # An exact original BUY source removal/change revokes all receipts
    # for that lifecycle even when native current SELL economics unchanged.
    with pg_engine.begin() as c:
        c.execute(sa.text("UPDATE us_order_intents SET meta=jsonb_set(meta,'{entry_exit_contract_sha256}',to_jsonb(CAST('wrong-original-sha' AS text))) WHERE client_order_key='SYNTH-ORIG-BUY-SYNAAA'"))
    assert set(verify_current_receipts(ws,rows,trade_date=TD,scope=scope))=={2}
    with pg_engine.begin() as c:
        c.execute(sa.text("UPDATE us_order_intents i SET meta=o.meta FROM us_orders o WHERE i.client_order_key=o.client_order_key AND i.client_order_key='SYNTH-ORIG-BUY-SYNAAA'"))
    assert set(verify_current_receipts(ws,rows,trade_date=TD,scope=scope))==set(range(4))
    with pg_engine.begin() as c:
        c.execute(sa.text("UPDATE us_order_intents SET side='SELL' WHERE client_order_key='SYNTH-ORIG-BUY-SYNAAA'"))
    assert set(verify_current_receipts(ws,rows,trade_date=TD,scope=scope))=={2}
    with pg_engine.begin() as c:
        c.execute(sa.text("UPDATE us_order_intents SET side='BUY' WHERE client_order_key='SYNTH-ORIG-BUY-SYNAAA'"))
    assert set(verify_current_receipts(ws,rows,trade_date=TD,scope=scope))==set(range(4))
    with pg_engine.begin() as c:
        c.execute(sa.text("""
          INSERT INTO us_fills(trade_date,client_order_key,symbol,exchange,side,qty,price_usd,order_no,
                   filled_at,meta,fill_idempotency_key,trading_epoch_id,account_id,portfolio_epoch_id,position_cycle_id)
          SELECT trade_date,'SYNTH-ORIG-ALIAS',symbol,exchange,side,qty,price_usd,'000'||order_no,
                   filled_at,meta||jsonb_build_object('accounting_active',false),'SYNTH-ORIG-ALIAS-ID',
                   trading_epoch_id,account_id,portfolio_epoch_id,position_cycle_id
            FROM us_fills WHERE client_order_key='SYNTH-ORIG-BUY-SYNAAA'
        """))
    assert set(verify_current_receipts(ws,rows,trade_date=TD,scope=scope))=={2}
    with pg_engine.begin() as c:
        c.execute(sa.text("DELETE FROM us_fills WHERE client_order_key='SYNTH-ORIG-ALIAS'"))
    assert set(verify_current_receipts(ws,rows,trade_date=TD,scope=scope))==set(range(4))
    # Actual extra inactive numeric alias with a distinct client is not an
    # exact original fill even if quantities and prices are otherwise valid.
    with pg_engine.begin() as c:
        c.execute(sa.text("""
            INSERT INTO us_fills(trade_date,symbol,exchange,side,qty,price_usd,order_no,client_order_key,
                    filled_at,meta,fill_idempotency_key,account_id,trading_epoch_id,portfolio_epoch_id,position_cycle_id)
              SELECT trade_date,symbol,exchange,side,qty,price_usd,'000'||order_no,'SYNTH-ALIAS-CONFLICT',
                    filled_at,meta||jsonb_build_object('accounting_active',false),'SYNTH-ALIAS-ID',
                    account_id,trading_epoch_id,portfolio_epoch_id,position_cycle_id
                FROM us_fills WHERE client_order_key='SYNTH-NONTP-0'
        """))
    assert set(verify_current_receipts(ws,rows,trade_date=TD,scope=scope))=={2}
    # Closed proof clock must be the same native trade date, not just a
    # separately stated date field.
    with pg_engine.begin() as c:
        c.execute(sa.text("UPDATE us_position_risk_state SET state=jsonb_set(state,'{lifecycle,closed_at}',to_jsonb(CAST('2026-12-29T20:00:00+00:00' AS text))) WHERE symbol='SYNAAA'"))
    assert closed_secondary_indices(current,trade_date=TD,scope=scope)==set()


def test_existing_broker_observation_requires_current_ccnl_and_atomic_source(pg_engine,monkeypatch,tmp_path):
    prepare(pg_engine,monkeypatch,tmp_path)
    monkeypatch.setenv("US_STAGE4_TERMINAL_RECEIPT_WITNESS","1")
    monkeypatch.setenv("US_STAGE4_NON_TP_TERMINAL_WITNESS","1")
    from trader.us.execution.stage4_terminal_fill_witness import (_compatible_native, verify_current_receipts)
    rows=seed_mixed_native_observation(pg_engine,5)
    clock=[0.];restore_memo(clock,monkeypatch)
    first,_,_=cycle(pg_engine,rows,clock)
    ws=assert_four_witnesses(pg_engine)
    legacy=[w for w in ws if w.legacy_broker_observation]
    assert len(legacy)==1 and legacy[0].scope.client_order_key=="SYNTH-NONTP-1"
    assert not any(w.legacy_broker_observation for w in ws if w.scope.client_order_key!="SYNTH-NONTP-1")
    with pg_engine.connect() as c:
        fm=c.execute(sa.text("SELECT meta FROM us_fills WHERE client_order_key='SYNTH-NONTP-1'")).scalar_one()
        om=c.execute(sa.text("SELECT meta FROM us_orders WHERE client_order_key='SYNTH-NONTP-1'")).scalar_one()
    assert fm.get("source")=="broker_order_observation" and fm.get("source_endpoint") in (None,"")
    assert om.get("source_endpoint")=="KIS_INQUIRE_CCNL"
    scope={"env":"practice","market":"US","account_id":FP,"trading_epoch_id":EPOCH}
    exact=all_snapshot(pg_engine)
    r,_,ctr=cycle(pg_engine,rows,clock,delta=121)
    assert r["fill_current_db_witness_count"]==4 and ctr["economic_writes"]==0 and all_snapshot(pg_engine)==exact
    for field in ("remaining_qty","trade_date","status"):
        bad=deepcopy(rows[1]);bad.pop(field,None)
        assert not _compatible_native(legacy[0],bad,TD)
    bad=deepcopy(rows[1]);bad["meta"].pop("remaining_qty")
    assert not _compatible_native(legacy[0],bad,TD)
    # Canonical original full commit still exists. A wrong source on that
    # atomic event denies the separate old-observation witness.
    rows=seed_mixed_native_observation(pg_engine,5,defect="atomic_source_conflict")
    restore_memo(clock,monkeypatch)
    cycle(pg_engine,rows,clock)
    ws=worker._STAGE4_FILL_MEMOS[TD].terminal_witnesses
    assert all(w.scope.client_order_key!="SYNTH-NONTP-1" for w in ws)
    assert not any(w.legacy_broker_observation for w in ws)


def test_economic_snapshot_reporting_and_atomic_events_have_total_tie_order(pg_engine,monkeypatch,tmp_path):
    """Reproduce the old ambiguous ORDER BY on real rows without mutating economics."""
    from collections import Counter
    prepare(pg_engine,monkeypatch,tmp_path)
    monkeypatch.setenv("US_STAGE4_TERMINAL_RECEIPT_WITNESS","1")
    monkeypatch.setenv("US_STAGE4_NON_TP_TERMINAL_WITNESS","1")
    rows=seed_mixed_native_observation(pg_engine,5)
    clock=[0.];restore_memo(clock,monkeypatch)
    cycle(pg_engine,rows,clock)
    # The production writer emitted both an atomic economic event and a
    # reporting event for the same client/type. Both orders are legal under
    # the previous two-column sort, and the old list comparison fails.
    projection="""SELECT client_order_key,event_type,cumulative_filled_qty,payload->>'settlement_atomic'
                    FROM us_order_events ORDER BY client_order_key,event_type,"""
    with pg_engine.connect() as c:
        first=c.execute(sa.text(projection+
            "cumulative_filled_qty NULLS FIRST,(payload->>'settlement_atomic') NULLS FIRST")).all()
        last=c.execute(sa.text(projection+
            "cumulative_filled_qty NULLS LAST,(payload->>'settlement_atomic') NULLS LAST")).all()
    assert first!=last and Counter(map(tuple,first))==Counter(map(tuple,last))
    tied=[tuple(row) for row in first if row[0]=="SYNTH-NONTP-1" and row[1]=="ORDER_FILLED"]
    assert tied==[("SYNTH-NONTP-1","ORDER_FILLED",None,None),
                  ("SYNTH-NONTP-1","ORDER_FILLED",5,"true")]
    exact=snapshot(pg_engine)
    assert exact[5]==first
    # No tuple deduplication, quantity normalization, or omission: either a
    # changed economic value or deleted reporting row remains visible.
    with pg_engine.begin() as c:
        c.execute(sa.text("""UPDATE us_order_events SET cumulative_filled_qty=4
            WHERE client_order_key='SYNTH-NONTP-1' AND event_type='ORDER_FILLED'
              AND payload->>'settlement_atomic'='true'"""))
    changed=snapshot(pg_engine)
    assert changed!=exact and len(changed[5])==len(exact[5])
    assert ("SYNTH-NONTP-1","ORDER_FILLED",4,"true") in changed[5]
    with pg_engine.begin() as c:
        c.execute(sa.text("""UPDATE us_order_events SET cumulative_filled_qty=5
            WHERE client_order_key='SYNTH-NONTP-1' AND event_type='ORDER_FILLED'
              AND payload->>'settlement_atomic'='true'"""))
        c.execute(sa.text("""DELETE FROM us_order_events WHERE client_order_key='SYNTH-NONTP-1'
            AND event_type='ORDER_FILLED' AND payload->>'settlement_atomic' IS NULL"""))
    fewer=snapshot(pg_engine)
    assert fewer!=exact and len(fewer[5])==len(exact[5])-1


def test_non_tp_current_mixed_worker_runtime(pg_engine, monkeypatch, tmp_path):
    prepare(pg_engine,monkeypatch,tmp_path)
    monkeypatch.setenv("US_STAGE4_TERMINAL_RECEIPT_WITNESS","1")
    clock=[0.]
    # 76 TTL + 604 memo hits based on observed proportions. Deterministic
    # paired alternating blocks, same four independent current native rows.
    groups=[8]*72+[7]*4
    random.Random(20270101).shuffle(groups)
    for holdings in (5,10,15):
        times={"0":[],"1":[]}; pers={"0":[],"1":[]};stages={"0":[],"1":[]}
        sql={"0":[],"1":[]}; full={"0":0,"1":0}
        expected=None
        for block in range(4):
            intervals=[delta for hits in groups[block*19:(block+1)*19] for delta in [121]+[10]*hits]
            for flag in (("0","1") if block%2==0 else ("1","0")):
                rows=seed_mixed_native_observation(pg_engine,holdings)
                restore_memo(clock,monkeypatch)
                with patch.dict(os.environ,{"US_STAGE4_NON_TP_TERMINAL_WITNESS":flag}):
                    initial,_,_=cycle(pg_engine,rows,clock)
                    assert initial["fill_receipt_commit"]["count"]==4
                    own=all_snapshot(pg_engine)
                    if expected is None:expected=own
                    assert own==expected
                    if flag=="1":
                        ws=assert_four_witnesses(pg_engine)
                        assert sum(w.legacy_broker_observation for w in ws)==1
                    else:assert not worker._STAGE4_FILL_MEMOS[TD].terminal_witnesses
                    for delta in intervals:
                        r,elapsed,ctr=cycle(pg_engine,rows,clock,delta=delta)
                        assert all_snapshot(pg_engine)==expected
                        assert (r["fill_receipt_commit"] is not None)==(flag=="0" and delta==121)
                        if flag=="1":
                            assert r["fill_current_db_witness_count"]==4
                            assert ctr["economic_writes"]==0
                        times[flag].append(elapsed)
                        phase=r["latency"]["phases_ms"]
                        pers[flag].append(phase["db_fill_persist_or_memo"])
                        stages[flag].append(phase["current_fill_stage_updates"])
                        sql[flag].append(ctr["sql"])
                        full[flag]+=int(r["fill_receipt_commit"] is not None)
        assert len(times["0"])==len(times["1"])==680
        assert full=={"0":76,"1":0}
        print("US_STAGE4_NON_TP_MIXED_FULL_RUNTIME",dict(holdings=holdings,native_receipts=4,prior_native_observation_count=1,
              cycles_per_arm=680,baseline=stats(times["0"]),candidate=stats(times["1"]),
              persist_baseline=stats(pers["0"]),persist_candidate=stats(pers["1"]),
              stage_baseline=stats(stages["0"]),stage_candidate=stats(stages["1"]),
              full_saves=full,sql_before=sum(sql["0"]),sql_after=sum(sql["1"])),flush=True)
        # Same-input entire worker measured improvement, not a count-only claim.
        assert stats(times["1"])["mean_ms"] < stats(times["0"])["mean_ms"]
        assert stats(times["1"])["p95_ms"] < stats(times["0"])["p95_ms"]
