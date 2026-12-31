"""S11 original BUY→exit policy continuity baseline. Actual disposable fixture only.

No new schema, contract creation at BUY, or order permission. Existing native
entry/settlement/admission/restore paths are exercised unchanged. At original
SELL, compare missing original immutable contract with the original existing
test's explicitly external contract control; do not fabricate history.
"""
from cc_v4_s11_native_receipt_lifecycle import reset,plain,contains_key,contains_value,digest,sa
from contextlib import ExitStack
from copy import deepcopy
from datetime import timedelta
from decimal import Decimal
from hashlib import sha256
from unittest.mock import patch
import os
from trader.settlement.schema import applications,evidence
from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.decision_inputs import bind_quote
from trader.compact_core_v4.holding_ownership import BrokerHolding,OwnershipWitness,verify_holdings
from trader.compact_core_v4.kr_pb1_native_proposal import propose_pb1_protection
from trader.compact_core_v4.kr_session_runtime import IsolatedKRSessionRuntime
from trader.compact_core_v4.us_session_runtime import IsolatedUSSessionRuntime
from trader.compact_core_v4.reservation_gateway import IsolatedReservationGateway
from trader.compact_core_v4.buy_cash_gate import IsolatedBuyCashGate
from test_kr_new_holding_admission import KRBuyProtectionBridge
from test_us_prepared_lifecycle import PreparedLifecycle
from test_kr_session_gate import quote
from trader.kr.us_standard_profit_parity import build_new_swing_parity_contract

def rows(c,t,where):
    return plain([dict(x) for x in c.execute(sa.select(t).where(where).order_by(*t.primary_key.columns)).mappings()])
def exact_snapshot(rt,symbol,original_contract_sha):
    g=rt._gateway
    b=rt._buy; cash=b.cash_gate
    with g.engine.connect() as c:
        out=rows(c,b.outcomes,b.outcomes.c.attempt_id=="a")
        assert len(out)==1
        o=out[0];key=o["action_key"];client=o["client_key"]
        account=sha256(rt._scope.account.encode()).hexdigest()
        owner="PB1" if rt._scope.market=="KR" else "US_STANDARD"
        cycle="newA" if rt._scope.market=="KR" else "newAMGN"
        def economics(table):
            return sa.and_(table.c.market==rt._scope.market,table.c.account_scope==account,
                table.c.trading_epoch_id==rt._scope.epoch,table.c.strategy_owner==owner,
                table.c.position_cycle_id==cycle,table.c.broker_trade_date==rt._scope.trading_date,
                table.c.client_order_key==client,table.c.side=="BUY")
        tables={
            "original_buy_outcome":out,
            "original_entry_event":rows(c,rt._inbox.events,rt._inbox.events.c.identity==o["identity"]),
            "semantic_action":rows(c,g.actions,g.actions.c.action_key==key),
            "semantic_attempt":rows(c,g.attempts,g.attempts.c.action_key==key),
            "buy_cash_reservation":rows(c,cash.reserved,cash.reserved.c.attempt_id=="a"),
            "dispatch_journal":rows(c,g.dispatch_journal,g.dispatch_journal.c.attempt_id=="a"),
            "ack":rows(c,g.ack_bindings,g.ack_bindings.c.attempt_id=="a"),
            "native_receipts":rows(c,g.receipts,g.receipts.c.attempt_id=="a"),
            "current_custody":rows(c,g.custody,sa.and_(g.custody.c.market==rt._scope.market,g.custody.c.account==account,g.custody.c.symbol==symbol)),
            "physical_binding":rows(c,g.binding,sa.and_(g.binding.c.market==rt._scope.market,g.binding.c.account==account,g.binding.c.epoch==rt._scope.epoch,g.binding.c.symbol==symbol)),
            "economic_application":rows(c,applications,economics(applications)),
            "economic_evidence":rows(c,evidence,economics(evidence)),
        }
        assert c.execute(sa.select(sa.func.count()).select_from(g.reservations)).scalar_one()==0
        assert c.execute(sa.select(sa.func.count()).select_from(g.dispatch_journal)).scalar_one()==1
    assert all(len(tables[k])==1 for k in tables if k not in ("native_receipts","economic_evidence"))
    assert len(tables["native_receipts"])==len(tables["economic_evidence"])==2
    assert all(r["state"]=="APPLIED" for r in tables["native_receipts"])
    assert tables["original_entry_event"][0]["state"]=="DONE"
    a=tables["semantic_action"][0]; attempt=tables["semantic_attempt"][0]
    assert a["action_state"]=="SATISFIED" and a["account_id"]==account and a["market"]==rt._scope.market
    assert a["trading_epoch_id"]==rt._scope.epoch and a["strategy_owner"]==owner and a["lifecycle_id"]==cycle
    assert a["trade_date"]==rt._scope.trading_date.isoformat() and attempt["client_order_key"]==client
    assert tables["physical_binding"][0]["owner"]==owner and tables["physical_binding"][0]["lifecycle"]==cycle
    assert tables["economic_application"][0]["applied_qty"]==2
    assert tables["current_custody"][0]["holding"]==tables["current_custody"][0]["orderable"]==2
    assert tables["current_custody"][0]["uncertain"] is False
    contract_keys=("entry_exit_contract","entry_exit_contract_sha256","entry_contract_sha256","kr_us_profit_contract")
    assert not any(contains_key(tables,k) for k in contract_keys)
    assert not contains_value(tables,original_contract_sha)
    return dict(tables=tables,summary=dict(record_counts={k:len(v) for k,v in tables.items()},
        original_exit_contract_key=False,original_kr_outer_entry_and_nested_profit_contract_key=False,original_later_sell_contract_sha=False,
        native_fill_qty=2,native_cost=tables["economic_application"][0]["applied_notional"],
        linked_contract_not_available=True,original_row_snapshot_digest=digest(tables)))

def claim_state(rt,claim):
    with rt._gateway.engine.connect() as c:
        g=rt._gateway
        return dict(event=c.execute(sa.select(rt._inbox.events.c.state).where(rt._inbox.events.c.identity==claim.identity)).scalar_one(),
                    sell_reservations=c.execute(sa.select(sa.func.count()).select_from(g.reservations)).scalar_one(),
                    sends=c.execute(sa.select(sa.func.count()).select_from(g.dispatch_journal)).scalar_one())

def us_baseline(n):
    reset();t=PreparedLifecycle("test_full_lifecycle_5");t.setUp();seen=[]
    original=IsolatedUSSessionRuntime.reserve_hard_stop
    def inspect(rt,claim,**inputs):
        contract=inputs["position"]["entry_exit_contract"]
        status=exact_snapshot(rt,claim.item.event.symbol,contract["sha256"])
        before=claim_state(rt,claim);assert before==dict(event="CLAIMED",sell_reservations=0,sends=1)
        missing=deepcopy(inputs["position"])
        missing.pop("entry_exit_contract");missing.pop("entry_exit_contract_sha256",None)
        if isinstance(missing.get("meta"),dict):
            missing["meta"].pop("entry_exit_contract",None);missing["meta"].pop("entry_exit_contract_sha256",None)
        witness=deepcopy(inputs["evidence"]);witness.pop("contract_sha",None)
        denied=original(rt,claim,**(inputs|{"position":missing,"evidence":witness}))
        assert denied.status=="US_HARD_STOP_EVIDENCE_UNPROVEN",denied
        assert claim_state(rt,claim)==before
        assert exact_snapshot(rt,claim.item.event.symbol,contract["sha256"])==status
        control=original(rt,claim,**inputs)
        assert control.status=="LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",control
        assert claim_state(rt,claim)==dict(event="DONE",sell_reservations=1,sends=1)
        seen.append(dict(market="US",load=n,**status["summary"],without_original_contract=denied.status,
            external_signed_test_control=control.status,original_claim_unchanged=True,external_contract_not_original=True))
        return control
    try:
        with patch.object(IsolatedUSSessionRuntime,"reserve_hard_stop",inspect):
            t.exercise(n)
        assert len(seen)==1
        seen[0]["existing_full_native_buy_sell_receipt_close_pass"]=True
        seen[0]["duplicate_actual_fake_dispatch0"]=True
        return seen[0]
    finally:t.tearDown()

def kr_baseline():
    reset();t=KRBuyProtectionBridge("test_actual_filled_candidate_protection_reopen_and_single_sell")
    t.setUp()
    try:
        t.init();part,_=t.receipt();assert t.admit(part)=="KR_NEW_HOLDING_EVIDENCE_UNPROVEN"
        final,book=t.receipt(True);assert t.admit(final)=="KR_NEW_HOLDING_EVIDENCE_UNPROVEN"
        t.cash_refresh(book);assert t.admit(final)=="KR_NEW_HOLDING_PROTECTION_ADMITTED"
        t.engine.dispose();t.g=IsolatedReservationGateway(t.engine);t.buy=IsolatedBuyCashGate(t.g);t.rt=t.connect()
        assert t.admit(final)=="KR_NEW_HOLDING_PROTECTION_ADMITTED"
        rt=t.rt
        # The original fixture uses this external native exit-policy context
        # only AFTER actual BUY/receipt/cash/restart. Preserve unchanged fields
        # and never call the builder as a repair or fake original provenance.
        position=dict(env="practice",strategy="pb1_pullback_close",status="OPEN",position_origin="SYSTEM",position_book="SWING_BOOK",
            exit_policy_family="SWING_STAGED_EXIT",code="005930",position_cycle_id="newA",position_lifecycle_id="native-life-newA",
            portfolio_epoch_id="portfolio-A",trading_epoch_id=t.scope.epoch,avg_buy_price=24.5,stop_price_at_entry=23.0,
            qty=2,orderable_qty=2,position_meta={},entry_exit_plan_json={"exit_policy_family":"SWING_STAGED_EXIT",
                "risk_plan":{"risk_R":1.5,"initial_stop":23.0}})
        with patch.dict(os.environ,{"KR_SWING_US_PROFIT_MODE":"ACTIVE_PRACTICE","KIS_ENV":"practice"}):
            control_contract=build_new_swing_parity_contract(strategy_owner="PB1",exit_policy_family="SWING_STAGED_EXIT",
                trade_horizon="SWING",position_action="NEW_POSITION_BUY",account_id=t.scope.account,
                trading_epoch_id=t.scope.epoch,position_cycle_id="newA",runner_version="US_V2",code="005930")
        snap=exact_snapshot(rt,"005930",control_contract["sha256"])
        custody=snap["tables"]["current_custody"][0]["snapshot_id"]
        hp=verify_holdings(scope=t.scope,broker_rows=(BrokerHolding(t.scope,"005930",2,2),),
            ledger_rows=(OwnershipWitness(t.scope,"005930","PB1","newA",2),),broker_snapshot_complete=True,ledger_scope_verified=True)
        # Hard stop is intentionally contract-independent; preserve its original
        # policy. This probe is pure and never consumes a claim.
        def inputs_for(q,seq):
            inputs=dict(holdings=hp,position=position,stage_states={},native_tick_id="tick-"+str(seq),
                native_mark=float(q.bid),native_price_field="bid",max_quote_age=timedelta(seconds=30),
                verified_quote_owner=True,verified_native_policy=True,verified_stage_state=True,unresolved_sell=False,
                other_safety_exit=False,order_type="MARKET")
            return inputs
        def native(mark,seq):
            q=quote(t.scope,"005930",t.now,mark,seq)
            assert rt.offer_quote(q)==("QUEUED",)
            claim=rt.claim_next(Lane.PB1_PROTECTION,term=1).claim
            assert claim.item.event.symbol=="005930"
            return claim,inputs_for(q,seq)
        hard_q=quote(t.scope,"005930",t.now,20,1)
        bound=bind_quote(hard_q,rt._workset)
        assert len(bound)==1
        h_inputs=inputs_for(hard_q,1)
        hard_missing=propose_pb1_protection(bound[0],contract=None,now=t.now,**h_inputs)
        hard_control=propose_pb1_protection(bound[0],contract=control_contract,now=t.now,**h_inputs)
        assert hard_missing.proof==hard_control.proof and hard_missing.proof.qty==2
        # Pure no-queue hard stop control; no fabricated NO_ORDER.
        t.now+=timedelta(seconds=1)
        claim,n_inputs=native(30,2)
        before=claim_state(rt,claim)
        assert before==dict(event="CLAIMED",sell_reservations=0,sends=1)
        reserve=dict(attempt_id="sell",client_order_key="client-sell",writer_term=1,custody_snapshot_id=custody,verified_fresh_custody=True)
        denied=rt.reserve_pb1_protection(claim,contract=None,**n_inputs,**reserve)
        assert denied.status=="KR_NATIVE_PROTECTION_UNPROVEN",denied
        state=claim_state(rt,claim)
        assert state["event"]=="NO_ORDER" and state["sell_reservations"]==0 and state["sends"]==1,state
        assert exact_snapshot(rt,"005930",control_contract["sha256"])==snap
        t.now+=timedelta(seconds=1)
        fresh,inputs=native(30,3)
        control=rt.reserve_pb1_protection(fresh,contract=control_contract,**inputs,**reserve)
        assert control.status=="LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED" and control.qty==1,control
        assert claim_state(rt,fresh)==dict(event="DONE",sell_reservations=1,sends=1)
        return dict(market="KR",load=2,**snap["summary"],without_original_contract=denied.status,
            external_signed_test_control=control.status,external_tp_qty=control.qty,
            hard_missing_contract_same_advisory_qty=hard_missing.proof.qty,hard_stop_policy_unchanged=True,
            fake_dispatches_after_original_buy=0,profit_probe_native_fixture_not_operating_packet=True,
            external_contract_not_original=True)
    finally:t.tearDown()

if __name__=="__main__":
    reports=[kr_baseline(),us_baseline(5)]
    import json
    print("S11_ORIGINAL_BUY_EXIT_CONTRACT_BASELINE="+json.dumps(reports,sort_keys=True))
