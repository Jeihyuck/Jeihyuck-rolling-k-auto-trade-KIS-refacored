"""#422 DAY final producer and current typed native BUY birth proof prerequisite.
No source authentication, new selection, proof injection, or BUY authority.
DA tests and current V4 full native-shaped PULLBACK BUY fixture are independent inputs.
"""
from datetime import datetime,date,timedelta,timezone
from zoneinfo import ZoneInfo
from decimal import Decimal
from pathlib import Path
from copy import deepcopy
from unittest.mock import patch
import hashlib,json,sys,os,unittest
assert os.environ["GITHUB_ACTIONS"]=="true" and os.environ["ALLOW_REAL_ORDER"]=="0" and os.environ["DRY_RUN"]=="1"
def guard(e,a):
    if e in {"socket.connect","socket.connect_ex","socket.getaddrinfo","socket.sendto","subprocess.Popen","os.system","os.exec","os.spawn","os.posix_spawn"}:raise RuntimeError("NO_EXTERNAL_IO")
sys.addaudithook(guard)
def canon(v):return json.dumps(v,sort_keys=True,separators=(",",":"),ensure_ascii=False,allow_nan=False,default=str)
def digest(v):return hashlib.sha256(canon(v).encode()).hexdigest()
from trader.kr.day_trade_v2 import buy_cutoff_reached,decide,frozen_plan
from trader.kr.final_entry_contract_proof import verify_final_entry_contract_proof
KST=ZoneInfo("Asia/Seoul");D=date(2026,12,24)
def at(h,m,s=0,day=D):return datetime(day.year,day.month,day.day,h,m,s,tzinfo=KST)
def clock_rows():
    vals=[at(14,59,59),at(15,0),at(15,4,59),at(15,5),at(15,19,59),at(15,20),
          at(15,0).astimezone(timezone.utc),at(14,59,59).astimezone(timezone.utc),
          datetime(2026,12,24,14,0)]
    return [dict(clock=x.isoformat(),cutoff=buy_cutoff_reached(x)) for x in vals]
assert [x["cutoff"] for x in clock_rows()]==[False,True,True,True,True,True,True,False,True]
if sys.argv[1]=="da":
    from trader.pb1_engine import PB1Engine
    from trader.kr.entry_identity_proof import kr_practice_trend_swing_enabled
    import test_pb1_entry_plan as original
    assert "PB1_KR_PRACTICE_TREND_SWING" not in os.environ and kr_practice_trend_swing_enabled(environment="practice")
    vectors=[
        ("PULLBACK",False,"ENTRY_PULLBACK_OVERRIDE","PULLBACK_OVERRIDE"),
        ("PULLBACK",True,"ENTRY_BREAKOUT_CONFIRMED","PULLBACK_OVERRIDE"),
        ("BREAKOUT",False,"ENTRY_BREAKOUT","BREAKOUT_TRIGGER"),
        ("BREAKOUT",True,"ENTRY_BREAKOUT_CONFIRMED","BREAKOUT_TRIGGER"),
        ("MOMENTUM",False,"ENTRY_MOMENTUM_CONTINUATION","MOMENTUM_CONTINUATION"),
        ("MOMENTUM",True,"ENTRY_BREAKOUT_CONFIRMED","MOMENTUM_CONTINUATION"),
    ]
    seen=[]; origin=PB1Engine._prepare_entry_exit_plan
    def capture(self,cf,*,entry_price_for_plan):
        # Snapshot original fixture candidate before its actual original method.
        copy=deepcopy(cf)
        result=origin(self,cf,entry_price_for_plan=entry_price_for_plan)
        seen.append((self,copy,entry_price_for_plan,result))
        return result
    with patch.object(PB1Engine,"_prepare_entry_exit_plan",capture):
        for v in vectors:original.test_final30_setup_identity_survives_live_trigger(*v)
    assert len(seen)==6
    rows=[]
    for (eng,cf,price,old),v in zip(seen,vectors):
        assert eng.env=="practice" and eng.dry_run is True and eng.kis is None
        raw=deepcopy(cf.features)
        # Actual full original signed final producer on the captured unmodified
        # original candidate; no decision/policy method or witness mocked.
        p,meta=eng.ensure_entry_exit_plan(cf,entry_price=price,order_price=price,
            qty=cf.planned_qty,stage="PB1-AM",allow_fail_open=False)
        proof=meta["final_entry_contract_proof"]
        assert proof==cf.features["final_entry_contract_proof"] and verify_final_entry_contract_proof(plan=p,proof=proof)
        assert p["trade_horizon"]==old[0]["trade_horizon"]
        family="DAY_TRADE" if v[0] in ("MOMENTUM","BREAKOUT") else "SWING"
        assert p["trade_horizon"]==family
        assert (frozen_plan(dict(entry_exit_plan_json=p))==p)==(family=="DAY_TRADE")
        wrong=deepcopy(p);wrong["trade_horizon"]="SWING" if family=="DAY_TRADE" else "DAY_TRADE"
        assert not verify_final_entry_contract_proof(plan=wrong,proof=proof)
        changed=deepcopy(p);changed["risk_plan"]["risk_R"]=-1
        assert not verify_final_entry_contract_proof(plan=changed,proof=proof)
        bad=deepcopy(proof);bad["code"]="000660"
        assert not verify_final_entry_contract_proof(plan=p,proof=bad)
        assert not verify_final_entry_contract_proof(plan=p,proof={})
        # Existing fixture does NOT originate a real native selected-candidate
        # provenance; an empty original identity must not be silently upgraded.
        orig=meta["original_entry_identity_proof"]
        assert orig==raw.get("entry_identity_proof",{}) and proof["original_selected_style"]==str(orig.get("selected_style") or "")
        rows.append(dict(vector=list(v),candidate_input=raw,plan=p,proof=proof,
            original_identity=orig,horizon_selection=cf.features["entry_horizon_selection_proof"],
            source_authenticated=False,actual_order=False))
    body=json.loads(canon(dict(rows=rows,clocks=clock_rows(),fixture="test_pb1_entry_plan.test_final30_setup_identity_survives_live_trigger")))
    out=dict(body=body,sha256=digest(body))
    Path(sys.argv[2]).write_text(canon(out))
    print("KR422_PRODUCER_DA "+canon(dict(count=len(rows),day=sum(x["plan"]["trade_horizon"]=="DAY_TRADE" for x in rows),
        swing=sum(x["plan"]["trade_horizon"]=="SWING" for x in rows),proofs=6,malformed=24,
        original_identity_present=sum(bool(x["original_identity"]) for x in rows),clock_cases=len(clock_rows()),
        horizon_reasons=[x["horizon_selection"]["reason"] for x in rows],sha256=out["sha256"],authenticated=False)),flush=True)
    sys.exit(0)
import sqlalchemy as sa
from trader.compact_core_v4.kr_session_runtime import IsolatedKRSessionRuntime
from trader.compact_core_v4.kr_ack_evidence import KRBuyOrderWitness
from trader.compact_core_v4.decision_events import Lane,Scope,DecisionWorkset
from trader.compact_core_v4.kr_session_gate import IsolatedKRSessionGate
from trader.settlement.schema import applications,evidence
from test_kr_session_runtime import KRRuntimeBuy
from test_kr_session_gate import window,quote,at as vat,LATE
from dataclasses import fields
archive=json.loads(Path(sys.argv[2]).read_text())
assert digest(archive["body"])==archive["sha256"] and archive["body"]["clocks"]==clock_rows()
for row in archive["body"]["rows"]:
    assert verify_final_entry_contract_proof(plan=row["plan"],proof=row["proof"])
    assert (frozen_plan(dict(entry_exit_plan_json=row["plan"]))==row["plan"])==(row["plan"]["trade_horizon"]=="DAY_TRADE")
assert {x.name for x in fields(KRBuyOrderWitness)}=={"portfolio_epoch_id","order_type","authoritative"}
def clocks():
    scope=Scope("KR","practice:synthetic-clock",D,"clock")
    w=window(scope,owner="afternoon")
    # Generic V4 entry window is not DAY-specific and cannot enforce the old
    # signed DAY cutoff by itself; never call reserve from this control.
    assert w.allows(scope,Lane.ENTRY,vat(14,59,59))
    assert w.allows(scope,Lane.ENTRY,vat(15,0))
    assert w.allows(scope,Lane.ENTRY,vat(15,5))
    assert not w.allows(scope,Lane.ENTRY,vat(15,10))
    assert not w.allows(scope,Lane.ENTRY,datetime(2026,12,24,14))
    p=window(scope,"protection_day");now=vat(15,5)
    work=DecisionWorkset(scope,frozenset({"005930"}),frozenset(),frozenset(),frozenset())
    g=IsolatedKRSessionGate(p,lambda:now)
    assert len(g.quote(quote(scope,"005930",vat(15,4,59),100),work))==1
    assert not g.quote(quote(scope,"005930",vat(15,5,1),100),work)
    assert not g.quote(quote(Scope("KR","foreign",D,"clock"),"005930",vat(15,4,59),100),work)
    late=Scope("KR","practice:synthetic-clock",LATE,"clock")
    lp=window(late,"protection_day");lw=DecisionWorkset(late,frozenset({"005930"}),frozenset(),frozenset(),frozenset())
    assert not IsolatedKRSessionGate(lp,lambda:vat(9,30,day=LATE)).quote(quote(late,"005930",vat(9,30,day=LATE),100),lw)
    assert len(IsolatedKRSessionGate(lp,lambda:vat(10,0,5,day=LATE)).quote(quote(late,"005930",vat(10,0,5,day=LATE),100),lw))==1
    return 10
forbidden={"day_trade_v2","trade_horizon","entry_exit_plan","entry_exit_plan_json","final_entry_contract_proof",
           "position_book","exit_policy_family","original_entry_identity_proof"}
def keys(v):
    if isinstance(v,str) and v[:1] in ("{","["):
        try:v=json.loads(v)
        except ValueError:return set()
    if isinstance(v,dict):
        return set(v)|set().union(*(keys(x) for x in v.values()))
    if isinstance(v,(tuple,list)):return set().union(*(keys(x) for x in v))
    return set()
class Baseline(unittest.TestCase):
    def test_birth(self):
        c=KRRuntimeBuy();c.setUp()
        try:
            seen=[]; original=IsolatedKRSessionRuntime.refresh_buy_cash
            def capture(runtime,**kw):
                status=original(runtime,**kw)
                if status!="CASH_REFRESHED_FULL_BUY_NO_ORDER_AUTHORITY":return status
                ident=kw["identity"];attempt=kw["attempt_id"];r=runtime.receipts;g=r.g
                with g.engine.connect() as db:
                    if g.engine.dialect.name=="postgresql":
                        db=db.execution_options(isolation_level="REPEATABLE READ")
                        db.exec_driver_sql("SET TRANSACTION READ ONLY")
                    else:db.exec_driver_sql("BEGIN")
                    out=dict(db.execute(sa.select(r.buy_outcomes).filter_by(attempt_id=attempt)).mappings().one())
                    event=dict(db.execute(sa.select(r.events).filter_by(identity=out["identity"])).mappings().one())
                    j=dict(db.execute(sa.select(g.dispatch_journal).filter_by(attempt_id=attempt)).mappings().one())
                    a=dict(db.execute(sa.select(g.actions).filter_by(action_key=ident.action_key)).mappings().one())
                    t=dict(db.execute(sa.select(g.attempts).filter_by(attempt_id=attempt)).mappings().one())
                    ack=dict(db.execute(sa.select(g.ack_bindings).filter_by(attempt_id=attempt)).mappings().one())
                    rr=[dict(x) for x in db.execute(sa.select(g.receipts).filter_by(attempt_id=attempt)).mappings()]
                    app=dict(db.execute(sa.select(applications)).mappings().one())
                    ev=[dict(x) for x in db.execute(sa.select(evidence)).mappings()]
                    assert event["state"]=="DONE" and len(rr)==len(ev)==2 and all(x["state"]=="APPLIED" for x in rr)
                    assert (app["applied_qty"],Decimal(app["applied_notional"]))==(2,Decimal(49))
                    assert out["native_kr_buy_proof"] and j["kr_native_intent"] and t["attempt_id"]==attempt
                    exact=[out,event,j,a,t,ack,*rr,app,*ev]
                    assert not keys(exact)&forbidden
                    seen.append(dict(backend=g.engine.dialect.name,attempt=attempt,style="ENTRY_PULLBACK",
                        outcome_fields=sorted(out["native_kr_buy_proof"]),intent_fields=sorted(j["kr_native_intent"]),
                        selected_records=len(exact),proof_keys_absent=sorted(forbidden),
                        app_qty=2,app_gross="49",receipts=2,evidence=2,archive_sha=archive["sha256"],
                        current_source_authenticated=False,common_final_candidate=False,day_proof_injected=False))
                    db.rollback()
                return status
            # Actual unchanged full native WS/BUY/partial/full original fixture.
            with patch.object(IsolatedKRSessionRuntime,"refresh_buy_cash",capture):
                c.test_native_buy_partial_final_receipt_after_close_and_restart()
            self.assertEqual(1,len(seen))
            row=seen[0];row["clock_controls"]=clocks();row["actual_order_authority"]=False
            print("KR422_PRODUCER_V4 "+canon(row),flush=True)
        finally:c.tearDown();c.doCleanups()
if __name__=="__main__":
    sys.argv=[sys.argv[0],"Baseline.test_birth"];unittest.main()
