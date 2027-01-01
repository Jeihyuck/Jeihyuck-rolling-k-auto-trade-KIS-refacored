"""Execute exact existing DA206e non-order source fixtures and retain boundaries.

Do not manufacture one combined native source: the existing read-only
opportunity fixture, PREP arbitration fixture, actual generator signal-only
fixture, KR plan fixture and repository fixture remain separate. A contract
hash here is from the actual existing producer, not a new policy or broker
authorization. No operations or production credentials.
"""
import os,sys,json,hashlib
from pathlib import Path
from copy import deepcopy
from urllib.parse import urlsplit
assert os.getenv("GITHUB_ACTIONS")=="true" and os.getenv("KIS_ENV")=="practice" and os.getenv("DRY_RUN")=="1" and os.getenv("ALLOW_REAL_ORDER")=="0"
root=Path.cwd()
assert (root/".git").is_file()
def block(event,args):
    if event in {"socket.connect","socket.connect_ex","socket.getaddrinfo","socket.sendto","subprocess.Popen","os.system","os.exec","os.spawn","os.posix_spawn"}:
        raise RuntimeError("no native transport or process allowed")
    if event=="sqlite3.connect":
        loc=os.fsdecode(args[0])
        if loc!=":memory:" and not Path(loc).resolve().is_relative_to(Path(os.getenv("TMPDIR","/tmp")).resolve()):
            raise RuntimeError("only isolated fixture SQLite")
sys.addaudithook(block)
import pytest
import sqlalchemy as sa
import requests
def canonical(v):return json.dumps(v,sort_keys=True,separators=(",",":"),ensure_ascii=True,default=str)
def digest(v):return hashlib.sha256(canonical(v).encode()).hexdigest()
def params(fn):
    ms=[m for m in fn.pytestmark if m.name=="parametrize"]
    assert len(ms)==1
    return ms[0].args[1]
def ensure_no_http(*a,**k):raise AssertionError("Unexpected actual HTTP in no-order fixture")
requests.sessions.Session.request=ensure_no_http

def us_arbitration():
    import tests.us.test_us_independent_signal_arbitration_20261010 as f
    source=f._select_entry_style;results=[]
    for style,scores,expected in params(f.test_each_independently_proven_family_can_win_one_symbol):
        captured=[]
        def wrapper(row,**kw):
            ret=source(row,**kw);captured.append((ret,deepcopy(row)));return ret
        with pytest.MonkeyPatch.context() as m:
            m.setattr(f,"_select_entry_style",wrapper)
            f.test_each_independently_proven_family_can_win_one_symbol(m,style,scores,expected)
        assert len(captured)==1 and captured[0][0]==expected
        results.append(dict(actual_winner=expected,eligible=captured[0][1]["independent_eligible_entry_styles"],
                            actual_existing_fixture=True,full_native_intraday_source=False))
    assert len(results)==4
    return results

def us_timing():
    import tests.us.test_us_price_aware_opening_entry_20261029 as f
    original=f.evaluate_price_opportunity;seen=[]
    def wrapper(**kw):
        result=original(**kw);seen.append((deepcopy(kw),deepcopy(result)));return result
    with pytest.MonkeyPatch.context() as m:
        m.setattr(f,"evaluate_price_opportunity",wrapper)
        f.test_reversal_price_room_ready_requires_true_contiguous_minute_bars()
    assert len(seen)==1
    kw,result=seen[0]
    assert result["state"]=="READY" and result["broker_authorized"] is False
    return dict(state=result["state"],completed_bars=len(kw["verified_bars"]),exact_input_digest=digest(kw),
        native_opportunity_digest=result["evidence_sha256"],structural_stop=result["structural_stop_reference"],
        structural_target=result["structural_target_reference"],same_fixture_not_generator=True)

def us_original_signal():
    import tests.us.test_us_four_family_buy_contract_chain_20261010 as f
    from trader.us.pb1 import us_entry_engine as entry
    from trader.us.execution import order_router as router
    from trader.us.db import repos
    from trader.us.decision_evidence_5w1h import verify_decision_evidence
    from trader.us.entry_exit_contract import verify_us_entry_exit_contract
    source=entry.generate_entry_intents;route=router.route_order
    results=[]
    for raw_style,expected_style,expected_signal in params(f.test_standard_style_prep_db_live_buy_frozen_contract):
        generated=[];signed=[]
        def pre(*a,**k):
            ret=source(*a,**k);generated.extend(deepcopy(ret));return ret
        def after(intent,*a,**k):
            assert k.get("signal_only") is True
            ret=route(intent,*a,**k);signed.append(deepcopy(ret));return ret
        def no_persist(*a,**k):raise AssertionError("Signal-only test attempted actual original order persistence")
        with pytest.MonkeyPatch.context() as m:
            m.setattr(entry,"generate_entry_intents",pre)
            m.setattr(router,"route_order",after)
            m.setattr(repos,"save_order_intent",no_persist)
            f.test_standard_style_prep_db_live_buy_frozen_contract(m,raw_style,expected_style,expected_signal)
        assert len(generated)==len(signed)==1 and signed[0]["status"]=="SIGNAL_ONLY"
        orig=generated[0];ret=signed[0]["intent"];meta=orig["meta"]
        ev=meta["entry_decision_evidence_5w1h"];sd=ret["meta"]["entry_exit_contract"];pr=sd["entry_provenance"]
        assert verify_decision_evidence(ev) and verify_us_entry_exit_contract(sd)
        assert ev["who"]["code_sha"]==os.getenv("US_PINNED_CODE_SHA")
        assert pr["entry_decision_evidence_5w1h"]==ev and pr["entry_decision_evidence_sha256"]==ev["sha256"]
        assert ret["meta"]["entry_exit_contract_sha256"]==sd["sha256"]
        assert pr["entry_style_selected"]==expected_style and ev["what"]["side"]=="BUY"
        assert ev["how"]["sizing"]["qty"]==orig["qty"]
        opportunity=pr.get("us_entry_opportunity_v1")
        results.append(dict(raw_style=raw_style,actual_style=expected_style,actual_signal=orig["entry_signal_type"],
            original_intent_fixture_digest=digest(orig),original_decision_5w1h_sha=ev["sha256"],actual_signed_contract_sha=sd["sha256"],
            original_signed_version=sd["version"],size=ev["how"]["sizing"],
            lifecycle_placeholder=ev["what"]["position_lifecycle_id"],existing_code_sha=ev["who"]["code_sha"],
            signed_provenance_keys=sorted(pr),opportunity_mode=opportunity.get("mode") if isinstance(opportunity,dict) else None,
            opportunity_state=opportunity.get("state") if isinstance(opportunity,dict) else None,
            original_fixture_quote_last_only=True,authenticated_native_minute_common_source=False,
            signal_only=True,order_persistence_calls=0,broker_calls=0))
    assert len(results)==4
    return results

def kr_final_winner():
    import tests.kr.test_kr_20261019_final30_proof_transfer as f
    import trader.kr_four_family_candidate_admission as arbitration
    import trader.trade_plan as plan_module
    source=arbitration.apply_verified_family_final_arbitration;build=plan_module.build_entry_exit_plan
    results=[]
    for args in params(f.test_arbitrated_final_style_owns_exit_plan_not_stale_prep_policy):
        winners=[];plans=[]
        def rank(rows):
            ret=source(rows);winners.extend(deepcopy(rows));return ret
        def plan(**kw):
            ret=build(**kw);plans.append(ret.to_dict());return ret
        with pytest.MonkeyPatch.context() as m:
            m.setattr(arbitration,"apply_verified_family_final_arbitration",rank)
            m.setattr(plan_module,"build_entry_exit_plan",plan)
            f.test_arbitrated_final_style_owns_exit_plan_not_stale_prep_policy(m,*args)
        assert len(winners)==len(plans)==1
        p=plans[0];w=winners[0]
        assert plan_module.validate_entry_exit_plan(p) and w["entry_style_selected"]==args[2]
        results.append(dict(original_stale_prep_style=args[0],actual_final_style=p["entry_style_selected"],
            actual_horizon=p["trade_horizon"],actual_exit_policy=p["exit_policy_family"],plan_sha=digest(p),
            risk_stop_source=p["risk_plan"]["stop_type"],raw_setup_stop_available=False,actual_full_plan_keys=sorted(p)))
    assert len(results)==4
    return results

def kr_real_plan():
    import tests.kr.test_kr_four_family_buy_sell_identity_guard_20261011 as f
    from trader.pb1_engine import PB1Engine
    from trader.trade_plan import validate_entry_exit_plan
    original=PB1Engine._prepare_entry_exit_plan;results=[]
    for args in params(f.test_actual_trade_plan_mapping_respects_verified_buy_style):
        captured=[]
        def prepare(self,cf,**kw):
            ret=original(self,cf,**kw);captured.append(deepcopy(ret));return ret
        with pytest.MonkeyPatch.context() as m:
            m.setattr(PB1Engine,"_prepare_entry_exit_plan",prepare)
            f.test_actual_trade_plan_mapping_respects_verified_buy_style(m,*args)
        assert len(captured)==1
        p,meta=captured[0];assert validate_entry_exit_plan(p)
        assert p["risk_plan"]["initial_stop"]==95.0
        results.append(dict(style=p["entry_style_selected"],horizon=p["trade_horizon"],exit_policy=p["exit_policy_family"],
            actual_plan_sha=digest(p),explicit_fixture_stop=p["risk_plan"]["initial_stop"],stop_type=p["risk_plan"]["stop_type"],
            actual_plan_keys=sorted(p),raw_native_minute_source=False))
    assert len(results)==4
    return results

def kr_repository():
    import tests.kr.test_kr_buy_contract_readback_20261126 as f
    from trader.db.repos import OrdersRepo,_kr_buy_entry_contract_hash
    from trader.kr.us_standard_profit_parity import verified_contract
    original=OrdersRepo.create_intent_idempotent;results=[]
    for args in f.INCIDENT_INTENTS:
        captured=[]
        def persist(self,**kw):
            ret=original(self,**kw)
            if ret[1]:
                assert self.engine.dialect.name=="sqlite" and self.engine.url.database==":memory:"
                with self.engine.connect() as db:
                    row=db.execute(sa.select(self._schema.orders.c.request_json).where(
                        self._schema.orders.c.client_order_key==kw["client_order_key"])).scalar_one()
                if isinstance(row,str):row=json.loads(row)
                captured.append(deepcopy(row))
            return ret
        with pytest.MonkeyPatch.context() as m:
            m.setattr(OrdersRepo,"create_intent_idempotent",persist)
            f.test_actual_repository_new_swing_intent_and_idempotency(m,*args)
        assert len(captured)==1
        raw=captured[0];parity=raw["kr_us_profit_contract"]
        assert verified_contract(parity) and raw["entry_contract_sha256"]==_kr_buy_entry_contract_hash(raw)
        assert raw["entry_meta"]["kr_us_profit_contract"]==parity
        assert parity["runner_version"]=="US_V3"
        results.append(dict(incident_time=args[0],code=args[1],qty=args[2],actual_kr_outer_entry_hash=raw["entry_contract_sha256"],
            actual_nested_profit_contract_hash=parity["sha256"],actual_runner_version=parity["runner_version"],
            root_original_plan_keys=sorted(raw["entry_exit_plan"]),actual_native_setup_not_fixture=False,
            separate_isolated_repository_fixture=True,idempotent=True,broker_calls=0))
    assert len(results)==14
    return results

if __name__=="__main__":
    out=dict(us_actual_arbitration=us_arbitration(),us_actual_native_opportunity=us_timing(),
        us_actual_signal_only_generator_and_signed=us_original_signal(),kr_actual_final_winner_and_plan=kr_final_winner(),
        kr_actual_prepared_plan=kr_real_plan(),kr_actual_signed_repository=kr_repository(),
        common_full_native_generator_arbitration_signed_original_fixture=False,automatic_adapter_proven=False,
        formal_acceptance=False,operating_action=False)
    print("S11_DA_ORIGINAL_NATIVE_POLICY_SOURCE_MAP="+canonical(out),flush=True)
