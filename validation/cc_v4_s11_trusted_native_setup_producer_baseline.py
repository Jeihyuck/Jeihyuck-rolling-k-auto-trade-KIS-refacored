"""Actual isolated original setup producer boundary baseline only.

The optional new source-commitment contract is externally supplied. Holding
every native gate/verified source label constant except an explicitly changed
raw source and matching witness is NOT proof that source was independently
authenticated. Never arm, dispatch, repair, or change strategy policy here.
"""
from cc_v4_s11_original_buy_exit_contract_fixed import (capture_input,reset,KRBuyProtectionBridge,
    PreparedLifecycle,OriginalBuyContractInput,source_commitment,one,patch,sa,_kr_buy_entry_contract_hash,build_us_entry_exit_contract)
from trader.compact_core_v4.decision_events import Lane
import json,os
from copy import deepcopy

def reservation_state(rt,claim):
    g=rt._gateway;o=rt._buy.outcomes;r=rt._cash_gate.reserved
    with g.engine.connect() as db:
        return dict(event=one(db,rt._inbox.events,identity=claim.identity)["state"],
            native_buy_outcomes=db.execute(sa.select(sa.func.count()).select_from(o)).scalar_one(),
            cash_reservations=db.execute(sa.select(sa.func.count()).select_from(r)).scalar_one(),
            dispatch_journal=db.execute(sa.select(sa.func.count()).select_from(g.dispatch_journal)).scalar_one(),
            sell_reservations=db.execute(sa.select(sa.func.count()).select_from(g.reservations)).scalar_one())

def coherent(scope,rt,claim,inputs,policy=None):
    kr=scope.market=="KR"
    honest,signed,original_witness=capture_input(rt,claim,inputs,policy)
    source=json.loads(honest.source_json);altered=deepcopy(source);altered["position_lifecycle_id"]="UNAUTHENTICATED_OTHER_NATIVE_LIFE"
    altered_signed=deepcopy(signed)
    if kr:
        # Deliberately adversarial raw fixture; no execution policy change.
        # Existing actual native quote, candidate, amount and risk gate unchanged.
        altered["entry_exit_plan"]["risk_plan"]["initial_stop"]=22.0
        altered_signed["entry_exit_plan"]=altered["entry_exit_plan"]
        altered_signed["entry_contract_sha256"]=_kr_buy_entry_contract_hash(altered_signed)
    else:
        altered["portfolio_epoch_id"]="UNAUTHENTICATED_OTHER_PORTFOLIO"
        altered_signed=build_us_entry_exit_contract(altered)
    wrong=OriginalBuyContractInput.capture(source=altered,original_signed=altered_signed)
    if kr:
        base=dict(inputs,policy_witness=original_witness)
        reserve=lambda raw,w:rt.reserve_verified_entry(claim,**(base|dict(original_buy_contract=raw,policy_witness=w)))
    else:
        base=dict(policy,original_setup_witness=original_witness)
        reserve=lambda raw,w:rt.reserve_verified_entry(claim,policy=base|dict(original_setup_witness=w),**(inputs|dict(original_buy_contract=raw)))
    before=reservation_state(rt,claim)
    assert before==dict(event="CLAIMED",native_buy_outcomes=0,cash_reservations=0,dispatch_journal=0,sell_reservations=0),before
    denied=reserve(wrong,original_witness)
    assert denied.status=="ORIGINAL_BUY_CONTRACT_UNPROVEN",denied
    assert reservation_state(rt,claim)==before
    alternate_witness=source_commitment(altered,altered_signed)
    assert alternate_witness!=original_witness
    altered["original_setup_witness"]=alternate_witness
    if kr:altered["final_preflight_witness"]=alternate_witness
    alternate=OriginalBuyContractInput.capture(source=altered,original_signed=altered_signed)
    accepted=reserve(alternate,alternate_witness)
    assert accepted.status=="LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",accepted
    state=reservation_state(rt,claim)
    assert state==dict(event="DONE",native_buy_outcomes=1,cash_reservations=1,dispatch_journal=0,sell_reservations=0),state
    with rt._gateway.engine.connect() as db:
        out=one(db,rt._buy.outcomes,attempt_id=inputs["attempt_id"])
        c=one(db,rt._cash_gate.reserved,attempt_id=inputs["attempt_id"])
        marker=out["original_contract_body"]
        assert out["original_contract_digest"]==c["original_contract_digest"]
        assert marker["source"]==altered and marker["signed"]==altered_signed
        assert marker["setup_witness"]==alternate_witness
        assert c["qty"]==inputs["qty"]==2
    return dict(market=scope.market,existing_native_inputs_unchanged_except_setup_commitment=True,
        same_original_witness_changed_raw=denied.status,new_coherent_external_witness=accepted.status,
        original_external_native_life_changed=True,original_external_portfolio_changed=not kr,
        original_external_kr_risk_changed=kr,signed_body_equal=signed==altered_signed,
        exact_cash_claim_qty=2,actual_dispatch_journal=0,fake_transport_calls=0,operating_authenticated_producer=False,
        user_strategy_policy_changed=False,formal_acceptance=False)

def kr():
    reset();t=KRBuyProtectionBridge("test_actual_filled_candidate_protection_reopen_and_single_sell");t.setUp()
    try:
        rt,ident,args,arm=t.setup_native_buy()
        with patch.dict(os.environ,{"KR_SWING_US_PROFIT_MODE":"ACTIVE_PRACTICE","KIS_ENV":"practice"}):
            return coherent(t.scope,rt,t.claim,args)
    finally:t.tearDown()

def us(n):
    reset();t=PreparedLifecycle("test_full_lifecycle_5");t.setUp()
    try:
        t.prepare(n);t.prove_current_protection()
        assert t.runtime.offer_bars(((t.item.bar,t.item.window),))==("QUEUED",)
        c=t.runtime.claim_next(Lane.ENTRY,term=1).claim;assert c is not None
        with patch.dict(os.environ,{"US_SWING_EXIT_MODE":"V3_ACTIVE_PRACTICE","US_SWING_V3_DEPLOY_APPROVED":"1","KIS_ENV":"practice","US_HARD_STOP_PCT":"0.06"}):
            return coherent(t.us,t.runtime,c,t.inputs,t.policy)|dict(holdings=n)
    finally:t.tearDown()
if __name__=="__main__":
    print("S11_TRUSTED_NATIVE_SETUP_PRODUCER_BASELINE="+json.dumps([kr(),us(int(os.getenv("S11_CONTRACT_LOAD","5")))],sort_keys=True))
