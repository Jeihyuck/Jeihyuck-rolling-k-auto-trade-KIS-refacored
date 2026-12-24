"""Synthetic scoped ledger fixture using reported aggregate amounts; no I/O."""
from copy import deepcopy
import hashlib
import pytest
from trader.kr.infinite.active_custody_audit import audit_active_buy_only_custody


def evidence():
    scope=dict(market="KR",env="practice",account_key="synthetic_account",trading_epoch_id="epoch")
    state=dict(strategy_id="KR_INFINITE_V1",symbol="122630",cycle_id="cycle",trading_epoch_id="epoch",
               status="ACTIVE",units_used=5,core_units_used=5,reserve_units_used=0,
               core_filled_notional=3574360,reserve_filled_notional=0)
    sizes=[13,13,13,14,13]; amounts=[736085,732160,689815,727300,689000]
    rows=[]
    for i,(qty,amount) in enumerate(zip(sizes,amounts),1):
        rows.append(dict(id=i,strategy_id="KR_INFINITE_V1",symbol="122630",cycle_id="cycle",
                         trading_epoch_id="epoch",status="FILLED",side="BUY",
                         idempotency_key=f"i{i}",broker_order_id=f"{i:010}",
                         trade_date="2026-12-17",requested_qty=qty,filled_qty=qty,
                         filled_notional_krw=amount,unit_sequence=i,
                         metadata=dict(strategy_owner="KR_INFINITE",execution_claim_action_key=f"c{i}",
                                       execution_submit_attempt_id=f"a{i}")))
    return dict(broker_evidence=dict(source="KIS",state="OK",raw_snapshot_available=True,
                    checked_at_kst="2026-12-24T15:15:16+09:00",
                    raw_snapshot=dict(output1=[dict(pdno="122630",hldg_qty="66",
                                                   ord_psbl_qty="66",pchs_amt="3574360")])),
                broker_scope=scope.copy(),ledger_scope=scope.copy(),active_states=[state],cycle_intents=rows,
                pb1_open_positions=[dict(code="122630",status="OPEN",trading_epoch_id="epoch",qty=66,total_cost=3574360)],
                today_pb1_sell_intents=[],query_complete=True)


def test_aggregate_matching_counts_66_once_and_never_certifies():
    data=evidence()
    original=deepcopy(data)
    result=audit_active_buy_only_custody(**data)
    assert result["status"]=="AGGREGATE_CORROBORATED_ORIGINALS_UNVERIFIED"
    assert result["physical_custody_qty"]==result["dedicated_ledger_qty"]==result["pb1_mirror_qty"]==66
    assert result["broker_cost_krw"]=="3574360"
    assert not result["exclusive_owner_certified"] and not result["individual_broker_executions_certified"]
    assert not result["order_authorization"] and not result["mirror_retirement_authorized"]
    assert result["updated_rows"]==0 and data==original
    assert result["claim_evidence"]==result["attempt_evidence"]=="NOT_SUPPLIED"


@pytest.mark.parametrize("change,reason", [
    (lambda x:x.update(broker_scope=None),"ACCOUNT_EPOCH_SCOPE_UNPROVEN"),
    (lambda x:x["ledger_scope"].update(account_key="other"),"ACCOUNT_EPOCH_SCOPE_UNPROVEN"),
    (lambda x:x.update(query_complete=False),"COMPLETE_READ_ONLY_SCOPE_REQUIRED"),
    (lambda x:x["active_states"].append(x["active_states"][0]),"ACTIVE_CYCLE_NOT_UNIQUE"),
    (lambda x:x["cycle_intents"][0]["metadata"].update(strategy_owner="PB1"),"INTENT_SCOPE_OWNER_OR_FILL_CONFLICT"),
    (lambda x:x["cycle_intents"][0].update(broker_order_id=None),"INTENT_SCOPE_OWNER_OR_FILL_CONFLICT"),
    (lambda x:x["cycle_intents"][1].update(broker_order_id="0000000001"),"INTENT_SCOPE_OWNER_OR_FILL_CONFLICT"),
    (lambda x:x["cycle_intents"][0].update(status="SUBMITTED"),"INTENT_SCOPE_OWNER_OR_FILL_CONFLICT"),
    (lambda x:x["cycle_intents"][0].update(side="SELL"),"INTENT_SCOPE_OWNER_OR_FILL_CONFLICT"),
    (lambda x:x["cycle_intents"][0].update(filled_qty=12),"INTENT_SCOPE_OWNER_OR_FILL_CONFLICT"),
    (lambda x:x["cycle_intents"][0].update(filled_notional_krw=0),"INTENT_SCOPE_OWNER_OR_FILL_CONFLICT"),
    (lambda x:x["active_states"][0].update(core_filled_notional=1),"DEDICATED_UNIT_OR_COST_MISMATCH"),
    (lambda x:x["broker_evidence"]["raw_snapshot"]["output1"][0].update(hldg_qty="67"),"BROKER_DEDICATED_AGGREGATE_MISMATCH"),
    (lambda x:x["pb1_open_positions"].append(x["pb1_open_positions"][0]),"PB1_MIRROR_NOT_UNIQUE"),
    (lambda x:x["pb1_open_positions"][0].update(qty=132),"PB1_MIRROR_AGGREGATE_CONFLICT"),
    (lambda x:x["today_pb1_sell_intents"].append({"side":"SELL"}),"PB1_SELL_INTENT_CONFLICT"),
    (lambda x:x.update(claims=[]),"CLAIM_COVERAGE_UNPROVEN"),
    (lambda x:x.update(attempts=[]),"ATTEMPT_COVERAGE_UNPROVEN"),
])
def test_conflicts_are_fail_closed(change,reason):
    data=evidence(); change(data)
    r=audit_active_buy_only_custody(**data)
    assert r["status"]=="BLOCKED" and r["reason"]==reason
    assert not r["order_authorization"] and not r["mirror_retirement_authorized"]


def test_claim_and_attempt_db_evidence_never_become_original_kis_fills():
    data=evidence(); claims=[]; attempts=[]
    for intent in data["cycle_intents"]:
        i=intent["id"]; qty=intent["filled_qty"]
        claims.append(dict(action_key=f"c{i}",strategy_owner="KR_INFINITE",trading_epoch_id="epoch",
            account_id=hashlib.sha256(b"synthetic_account").hexdigest(),env="practice",market="KR",
            lifecycle_id="122630:cycle",action_state="SATISFIED",target_qty=qty,
            cumulative_filled_qty=qty,remaining_target_qty=0))
        attempts.append(dict(attempt_id=f"a{i}",action_key=f"c{i}",client_order_key=f"i{i}",
            attempt_state="FILLED",authoritative=True,requested_qty=qty,cumulative_filled_qty=qty))
    result=audit_active_buy_only_custody(**data,claims=claims,attempts=attempts)
    assert result["claim_evidence"]=="DB_CLAIMS_CORROBORATED"
    assert result["attempt_evidence"]=="DB_ATTEMPTS_CORROBORATED"
    assert not result["individual_broker_executions_certified"]
    attempts[0]["authoritative"]=False
    assert audit_active_buy_only_custody(**data,claims=claims,attempts=attempts)["reason"]=="ATTEMPT_EVIDENCE_CONFLICT"
