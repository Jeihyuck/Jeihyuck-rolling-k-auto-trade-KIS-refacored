"""DA exact router selector only; shared corrected opportunity in both arms.
Original synthetic native-shaped input and actual native fake POST + PG.
No product execution, signed history repair, or operational claim.
"""
import copy,os,statistics,time
import pytest
import da_us_breakout_native_route as prior
from tests.us.test_us_postgres_integration_real import amgn_pg_engine
from trader.execution_claims import DurableExecutionClaimRepo
from trader.us.db.execution_claim_schema import us_execution_claims,us_execution_attempts
from trader.us.entry_exit_contract import verify_us_entry_exit_contract
ARM=os.environ["DA_CHASE_ARM"]
assert ARM in ("old","fixed")
def relabel(i):
    i["entry_style_selected"]="ENTRY_VCP";i["entry_reason"]="ENTRY_VCP";i["meta"]["entry_style_selected"]="ENTRY_VCP"
    return i
def genuine_vcp(suffix):
    i=prior.fixture.intent_for(("AMGN","NASDAQ",2,96.26),suffix)
    return relabel(i)
def preserved(before,stored):
    after=stored["meta"]["us_entry_opportunity_v1"]
    assert after["evidence_sha256"]==before["evidence_sha256"]
    assert after["facts"]==before["facts"] and after["max_entry_price"]==before["max_entry_price"]
    assert after["entry_family"]==before["entry_family"]
    assert after["submission_binding_version"]==2
    return after
def check(engine,r,posts,state,*,expected,ws,reason=None):
    assert r["status"]==expected,r
    assert len(posts)==int(expected=="ACK") and state["ws"]==ws,(posts,state,r)
    order=prior.rows(engine,"us_orders")
    assert len(order)==int(expected=="ACK")
    assert not prior.rows(engine,"us_fills")
    if expected=="ACK":
        assert order[0]["symbol"]=="AMGN" and int(order[0]["qty_requested"])==2
        assert posts[0]["OVRS_ORD_UNPR"]==f"{r['intent']['limit_price']:.2f}"
    if expected=="BROKER_SUBMIT_PRE_IO_FAILED":
        assert r["broker_submit"] is False and reason in r["execution_integrity_error"],r
        ev=prior.rows(engine,"us_order_events")
        assert any(x["event_type"]=="BROKER_SUBMIT_ABORTED_PRE_IO" for x in ev),ev
        assert not any(x["event_type"]=="BROKER_ACK_RECEIVED" for x in ev),ev
def test_selector_exact_native_cases(amgn_pg_engine,monkeypatch,tmp_path):
    engine=amgn_pg_engine
    *_,posts,state,counts,reset,route=prior.setup(engine,monkeypatch,tmp_path)
    cases=[]
    def run(name,i,quote,old_result,new_result,old_ws,new_ws,reason=None,expect_signed=None):
        reset(name);state["quote"]=quote
        before=copy.deepcopy(i["meta"].get("us_entry_opportunity_v1"))
        r,ms=route(i)
        expected=old_result if ARM=="old" else new_result
        ws=old_ws if ARM=="old" else new_ws
        check(engine,r,posts,state,expected=expected,ws=ws,reason=reason)
        durable=prior.rows(engine,"us_order_intents")
        if expected=="US_RECOVERY_SCOPE_UNVERIFIED":assert not durable,durable
        else:
            assert len(durable)==1,durable
            stored=durable[0];meta=stored["meta"]
            assert verify_us_entry_exit_contract(meta["entry_exit_contract"])
            if expect_signed is True:
                preserved(before,stored)
            elif expect_signed is False:
                assert "us_entry_opportunity_v1" not in meta
            if ARM=="fixed" and expected=="BROKER_SUBMIT_PRE_IO_FAILED" and expect_signed is True:
                assert r.get("fresh_signal_required") is True and r.get("retry_order") is False and stored["status"]=="BLOCKED",r
        cases.append(dict(case=name,status=r["status"],fake_posts=len(posts),ws=state["ws"],ms=ms,
            limit=i["limit_price"],typed_reason=r.get("execution_integrity_error") or r.get("reason"),
            intent_status=durable[0]["status"] if durable else None))
    X="BROKER_SUBMIT_PRE_IO_FAILED";A="ACK";F="US_RECOVERY_SCOPE_UNVERIFIED"
    run("archive_cross_relabel",relabel(prior.make("cross",prior.old,suffix="arc")),prior.fresh("cross"),A,X,0,1,
        "US_ENTRY_TIMING_PROOF_INVALID",True)
    run("fresh_cross_moved_relabel",relabel(prior.make("cross",prior.op,suffix="moved")),prior.fresh("cross"),A,X,0,1,
        "US_ENTRY_TIMING_BROKER_PRICE_MOVED",True)
    run("fresh_safe_relabel",relabel(prior.make("safe",prior.op,suffix="conflict")),prior.fresh("safe"),A,X,0,1,
        "US_ENTRY_TIMING_PROOF_INVALID",True)
    run("fresh_cross_cent_normal",prior.make("cross",prior.op,suffix="cent"),
        dict(last=96.26,bid=96.21,ask=96.26,received_at=prior.NOW.timestamp()-1),A,A,1,1,expect_signed=True)
    run("fresh_safe_normal",prior.make("safe",prior.op,suffix="safe"),prior.fresh("safe"),A,A,1,1,expect_signed=True)
    run("genuine_vcp_proofless",genuine_vcp("vcp"),prior.fresh("safe"),A,A,0,0,expect_signed=False)
    run("pullback_normal",prior.make("pullback",prior.op,suffix="pull"),prior.fresh("pullback"),A,A,1,1,expect_signed=True)
    # Exact non-BREAKOUT signed relabel is explicitly outside this narrow
    # correction, an existing unrelated inconsistency not credited as safe.
    run("other_signed_family_relabel_existing_residual",relabel(prior.make("pullback",prior.op,suffix="residual")),
        prior.fresh("pullback"),A,A,0,0,expect_signed=True)
    i=prior.make("safe",prior.op,suffix="missing");i["meta"].pop("us_entry_opportunity_v1")
    run("missing_proof_breakout",i,prior.fresh("safe"),X,X,1,1,"US_ENTRY_TIMING_PROOF_MISSING",False)
    # Full deletion + mutable relabel is indistinguishable from genuine
    # proofless VCP at this original boundary; no new producer/auth is claimed.
    i=relabel(prior.make("safe",prior.op,suffix="deleted"));i["meta"].pop("us_entry_opportunity_v1")
    run("deleted_proof_vcp_existing_residual",i,prior.fresh("safe"),A,A,0,0,expect_signed=False)
    i=genuine_vcp("malformed");i["meta"]["us_entry_opportunity_v1"]="INVALID"
    run("present_malformed_vcp_marker",i,prior.fresh("safe"),A,X,0,1,"US_ENTRY_TIMING_PROOF_MISSING")
    i=relabel(prior.make("safe",prior.op,suffix="tamper"));i["meta"]["us_entry_opportunity_v1"]["max_entry_price"]=100
    run("tampered_signed_relabel",i,prior.fresh("safe"),F,F,0,0)
    i=relabel(prior.make("safe",prior.op,suffix="family"));i["meta"]["us_entry_opportunity_v1"].pop("entry_family")
    run("missing_signed_family_relabel",i,prior.fresh("safe"),F,F,0,0)
    prior.mark("DA_CHASE_SELECTOR_NATIVE_CASES",dict(arm=ARM,cases=cases,real_orders=0))

def test_selector_reopen_exact_blocked_or_ack(amgn_pg_engine,monkeypatch,tmp_path):
    engine=amgn_pg_engine
    router,repos,worker,client,posts,state,counts,reset,route=prior.setup(engine,monkeypatch,tmp_path)
    reset("reopen");state["quote"]=prior.fresh("safe")
    i=relabel(prior.make("safe",prior.op,suffix="conflict-reopen"))
    original=copy.deepcopy(i["meta"]["us_entry_opportunity_v1"])
    result,_=route(i)
    check(engine,result,posts,state,expected="ACK" if ARM=="old" else "BROKER_SUBMIT_PRE_IO_FAILED",
        ws=0 if ARM=="old" else 1,reason="US_ENTRY_TIMING_PROOF_INVALID")
    stored=prior.rows(engine,"us_order_intents")[0];final=copy.deepcopy(preserved(original,stored))
    assert stored["status"]==("SENT" if ARM=="old" else "BLOCKED")
    before=len(posts)
    engine.dispose()
    restarted=DurableExecutionClaimRepo(engine,us_execution_claims,us_execution_attempts)
    for k,v in dict(_execution_claim_repo=lambda:restarted,claim_execution_action=restarted.acquire,
        record_execution_action_observation=restarted.record_observation,
        release_execution_action_before_submit=restarted.release_before_submit).items():monkeypatch.setattr(repos,k,v)
    for k in ("_SENT_ORDER_KEYS","_BLOCKED_INTENT_KEYS","_CASH_EXHAUSTED_TICKS","_CASH_UNAVAILABLE_TICKS"):monkeypatch.setattr(router,k,set())
    replay=copy.deepcopy(result["intent"]);replay["meta"]=copy.deepcopy(stored["meta"])
    for key in ("env","broker_account_hash","trading_epoch_id","portfolio_epoch_id","position_cycle_id","position_lifecycle_id","submit_attempt_id"):
        replay[key]=stored["meta"][key]
    again,_=route(replay)
    assert again["status"]!="ACK" and len(posts)==before,again
    durable=prior.rows(engine,"us_order_intents")
    assert len(durable)==1 and durable[0]["meta"]["us_entry_opportunity_v1"]==final
    assert len(prior.rows(engine,"us_orders"))==before and not prior.rows(engine,"us_fills")
    prior.mark("DA_CHASE_SELECTOR_REOPEN",dict(arm=ARM,original=stored["status"],replay=again["status"],fake_posts=before,duplicate=0,
        same_signed_archive=True,repository_and_pool_recreated=True,real_orders=0))

def test_existing_pending_and_ack_controls(amgn_pg_engine,monkeypatch,tmp_path):
    prior.test_exact_native_restart_pending_and_ack(amgn_pg_engine,monkeypatch,tmp_path)

def test_same_function_selector_route_elapsed(amgn_pg_engine,monkeypatch,tmp_path):
    engine=amgn_pg_engine
    *_,posts,state,counts,reset,route=prior.setup(engine,monkeypatch,tmp_path)
    groups={}
    # Interleave unchanged normal BREAKOUT and proofless VCP within each arm.
    for kind in ("safe","vcp"):groups[kind]=[]
    for i in range(12):
        for kind in (("safe","vcp") if i%2==0 else ("vcp","safe")):
            reset(f"elapsed-{kind}-{i}");state["quote"]=prior.fresh("safe")
            intent=prior.make("safe",prior.op,suffix=f"safe{i}") if kind=="safe" else genuine_vcp(f"vcp{i}")
            r,ms=route(intent)
            group=dict(index=i,ms=ms,sql=counts["sql"],checkout=counts["checkout"],ws=state["ws"],posts=len(posts))
            check(engine,r,posts,state,expected="ACK",ws=int(kind=="safe"))
            assert r["intent"]["limit_price"]==96.26
            groups[kind].append(group)
    out={}
    for k,s in groups.items():
        values=sorted(x["ms"] for x in s[2:])
        out[k]=dict(raw=s,mean_ms=statistics.mean(values),p50_ms=statistics.median(values),p95_ms=values[-1],max_ms=values[-1],warmups=2,retained=len(values))
    prior.mark("DA_CHASE_SELECTOR_ROUTE_PERF",dict(arm=ARM,groups=out,real_orders=0))
