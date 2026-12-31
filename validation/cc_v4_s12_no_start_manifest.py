"""S12 nonexecuting isolated acceptance evidence, NEVER a cutover gate.

This is a validation-only blocker report. It does not approve, start, stop,
migrate, deploy, enable orders or switch a runner. JSON assertions are not
native practice, an owner approval, a deployed schema/config attestation or
a recovery rehearsal. Even a structurally complete synthetic manifest returns
NO_START. Existing operational_parity inventory retains its separate role.
"""
import hashlib,json,os,sys
from datetime import datetime,date,timedelta,timezone
from pathlib import Path
from zoneinfo import ZoneInfo
from copy import deepcopy

def audit(event,args):
    if event.startswith(("socket.","subprocess.","os.exec","os.spawn","sqlite3.connect")) or event in {
        "os.system","os.fork","os.posix_spawn","os.remove","os.rename","os.rmdir","os.mkdir","os.chmod","os.symlink"}:
        raise RuntimeError("S12 nonexecuting audit "+event)
    if event=="open" and len(args)>=3 and isinstance(args[2],int) and args[2]&(os.O_WRONLY|os.O_RDWR|os.O_CREAT|os.O_TRUNC|os.O_APPEND):
        raise RuntimeError("S12 nonexecuting file mutation")

sys.addaudithook(audit)
ROOT=Path.cwd()
sys.path.insert(0,str(ROOT))

def dump(x):return json.dumps(x,sort_keys=True,separators=(",",":"),ensure_ascii=True,allow_nan=False)
def digest(x):return hashlib.sha256(dump(x).encode()).hexdigest()
def file_hash(p):return hashlib.sha256((ROOT/p).read_bytes()).hexdigest()
def hexstr(v,n):return type(v) is str and len(v)==n and all(c in "0123456789abcdef" for c in v)
def aware(v):
    if type(v) is not str:return None
    try:t=datetime.fromisoformat(v)
    except ValueError:return None
    return t if t.tzinfo is not None and t.utcoffset() is not None else None

APPROVED="d232515e7375610fc4e94e9bcbdd788dbb818827"
DA="206e2604104f1d5dd9d1e824fb200cf9ad9238f2"
CANDIDATE="91a3a3ab130d15f48d7dcdf2fc618ee61d992585"
CENSUS="1e4a119385c43fdb47776afd64d4df3b76cae7da"
POLICY_FILES=tuple("trader/compact_core_v4/"+s for s in (
    "native_us_final30_quality.py","native_us_selector.py","us_prep_selector.py","us_entry_policy.py",
    "kr_entry_advisory.py","us_entry_advisory.py","kr_pb1_native_proposal.py","kr_stop_protection.py",
    "kr_tp_protection.py","us_hard_stop_protection.py","us_soft_stop_protection.py","us_runner_protection.py","tqqq_protection.py"))
OBSERVED_AT="2026-12-31T22:30:00+00:00"

def local_source_probe(arm,census_path):
    import sqlalchemy as sa
    from sqlalchemy.dialects import postgresql,sqlite
    from sqlalchemy.schema import CreateIndex
    from trader.compact_core_v4.reservation_gateway import IsolatedReservationGateway
    from trader.compact_core_v4.buy_cash_gate import IsolatedBuyCashGate
    from trader.compact_core_v4.durable_decision_inbox import IsolatedDurableDecisionInbox
    from trader.compact_core_v4.durable_ws_owner import IsolatedWSLeaseRegistry
    from trader.compact_core_v4.decision_reservation_handoff import IsolatedDecisionReservationHandoff
    from trader.compact_core_v4.buy_decision_handoff import IsolatedBuyDecisionHandoff
    from trader.compact_core_v4.isolated_ws_supervisor import IsolatedNativeSocketSupervisor
    from trader.compact_core_v4.loopback_ws_transport import LoopbackKISQuoteTransport
    from trader.compact_core_v4.preio_fence import IsolatedPreIOFence,_Permit,FakeTransport
    from trader.compact_core_v4.ws_owner import ScopedWSOwner,WSOwner
    from trader.compact_core_v4.decision_events import Scope
    from trader.compact_core_v4.native_ws_ingress import NativeSubscription
    from trader.execution_state import SemanticActionIdentity
    from trader.compact_core_v4.operational_parity import review_inventory
    import trader.compact_core_v4.reservation_gateway as g_module
    assert Path(g_module.__file__).resolve()==(ROOT/"trader/compact_core_v4/reservation_gateway.py").resolve()
    # Constructors only. No engine.connect(), schema create, DDL or SQL.
    engine=sa.create_engine("sqlite:///:memory:")
    g=IsolatedReservationGateway(engine);cash=IsolatedBuyCashGate(g);inbox=IsolatedDurableDecisionInbox(engine)
    registry=IsolatedWSLeaseRegistry(engine)
    IsolatedDecisionReservationHandoff(inbox,g)
    IsolatedBuyDecisionHandoff(inbox,cash)
    def signature(metadata):
        result={}
        for t in sorted(metadata.tables.values(),key=lambda t:t.name):
            constraints=[]
            for c in t.constraints:
                item=dict(kind=type(c).__name__,name=str(c.name) if c.name is not None else None,
                    columns=list(c.columns.keys()))
                if isinstance(c,sa.CheckConstraint):item["expression"]=str(c.sqltext)
                if isinstance(c,sa.ForeignKeyConstraint):
                    item["targets"]=[f.target_fullname for f in c.elements]
                    item["ondelete"]=c.ondelete;item["onupdate"]=c.onupdate
                constraints.append(item)
            indexes=[dict(name=i.name,pg=str(CreateIndex(i).compile(dialect=postgresql.dialect())),
                sqlite=str(CreateIndex(i).compile(dialect=sqlite.dialect()))) for i in t.indexes]
            columns=[]
            for col in t.columns:
                columns.append(dict(name=col.name,pg=col.type.compile(dialect=postgresql.dialect()),
                    sqlite=col.type.compile(dialect=sqlite.dialect()),nullable=col.nullable,pk=col.primary_key,
                    default=None if col.server_default is None else str(col.server_default.arg),
                    json_none_as_null=getattr(col.type,"none_as_null",None)))
            result[t.name]=dict(columns=columns,constraints=sorted(constraints,key=dump),indexes=sorted(indexes,key=dump))
        return result
    schema={}
    for md in (g.metadata,inbox.metadata,registry.metadata):
        s=signature(md);assert not (set(s)&set(schema));schema.update(s)
    # Real source guard calls, all before any connection/permit use.
    failures=[]
    for ctor in (IsolatedReservationGateway,IsolatedDurableDecisionInbox,IsolatedWSLeaseRegistry):
        for label,url in (("nonlocal_host","postgresql+psycopg2://fixture:fixture@192.0.2.1:5432/cc_v4_isolated"),
            ("wrong_db","postgresql+psycopg2://fixture:fixture@127.0.0.1:5432/not_cc_v4_isolated")):
            invalid=sa.create_engine(url)
            try:ctor(invalid)
            except ValueError:failures.append(ctor.__name__+":"+label)
            else:raise AssertionError("unsafe isolated constructor")
    scope=Scope("US","fixture-only",date(2026,12,23),"fixture-epoch")
    owner=WSOwner(scope,"fixture-owner","fixture-gen",1);subs=(NativeSubscription("TMO","NASDAQ"),)
    try:IsolatedNativeSocketSupervisor(registry,ScopedWSOwner(),owner,object(),subs,max_subscriptions=1,credential_fingerprint="a"*64)
    except ValueError:failures.append("non_fixture_ws_transport")
    else:raise AssertionError("non-fixture WS")
    try:LoopbackKISQuoteTransport(port=1234,market="US",subscriptions=subs,approval="NOT-FIXTURE-PROOF")
    except ValueError:failures.append("non_fixture_loopback_approval")
    else:raise AssertionError("non-fixture approval")
    ident=SemanticActionIdentity("practice",hashlib.sha256(scope.account.encode()).hexdigest(),"US",scope.epoch,
        "US_STANDARD","fixture-cycle","SELL:HARD_STOP_FULL_EXIT",scope.trading_date)
    permit=_Permit("fixture-unissued",scope,ident,"TMO","fixture-attempt",1,"fixture-snapshot")
    preio=IsolatedPreIOFence(g)
    class WrongTransport:
        def _send(self,*_):raise AssertionError("must never call")
    assert preio.dispatch_fake(permit,WrongTransport(),verified_fresh_quote=True)=="PERMIT_INVALID"
    fake=FakeTransport()
    assert preio.dispatch_fake(permit,fake,verified_fresh_quote=True)=="PERMIT_INVALID_OR_SPENT" and not fake.requests
    failures+=["non_fake_order_transport","unissued_permit"]
    assert len(failures)==10
    # Existing inventory function remains the actual independent gate;
    # use separately retained census snapshot only as a frozen audit artifact.
    current=json.loads(Path(census_path).read_text())
    snapshot=current["snapshot"]
    assert snapshot["source_sha"]==DA and len(snapshot["source_pr_ids"])==456
    inv=review_inventory(current,expected_source_sha=DA,expected_merged_pr_ids=tuple(snapshot["source_pr_ids"]))
    assert not inv.coverage_ready and len(inv.outstanding_prs)==456
    own=json.loads((ROOT/"docs/compact_core_v4/dual_agent_pr_inventory.json").read_text())
    stale=False
    try:review_inventory(own,expected_source_sha=DA,expected_merged_pr_ids=tuple(snapshot["source_pr_ids"]))
    except ValueError:stale=True
    assert stale
    policies={p:file_hash(p) for p in POLICY_FILES}
    return dict(arm=arm,declared_schema=schema,declared_schema_digest=digest(schema),
        schema_scope="ISOLATED_CONSTRUCTOR_METADATA_ONLY",schema_tables=len(schema),
        policy_sources=policies,policy_source_digest=digest(policies),
        isolated_guard_denials=failures,no_connection_or_ddls=True,wrong_or_unissued_fake_transport_calls=0,
        current_frozen_inventory_outstanding=len(inv.outstanding_prs),native_practice_rows=0,
        own_inventory_stale_against_frozen_current_census=True)

REQUIRED={"version","scope","requested_source","approval","native_practice","rollback","dependencies","s11"}
SCOPE_KEYS={"market","account_digest","epoch","trade_date","not_before","expires_at"}
SOURCE_KEYS={"dual_agent","approved","candidate","isolated_schema_digest","policy_source_digest","deployed_schema_digest","runtime_policy_digest"}
DEPENDENCY_KEYS={"pr","head","merged","qualification"}

def review_manifest(doc,facts,now):
    """NO_START blocker projection only; facts are frozen isolated diagnostics."""
    blockers=set()
    def block(code):blockers.add(code)
    if type(doc) is not dict or set(doc)!=REQUIRED or doc.get("version")!="V4_S12_EVIDENCE_V1":
        return dict(disposition="NO_START",blockers=["MANIFEST_SHAPE_UNPROVEN","NONEXECUTING_VALIDATION_ONLY"],order_authority=False)
    s=doc["scope"];expected=facts["scope"]
    if (type(s) is not dict or set(s)!=SCOPE_KEYS or any(s.get(k)!=expected[k] for k in ("market","account_digest","epoch","trade_date"))
            or type(s.get("account_digest")) is not str or not hexstr(s["account_digest"],64)):
        block("SCOPE_MISMATCH")
    if type(s) is not dict:
        block("SCOPE_STALE")
    else:
        start,end=aware(s.get("not_before")),aware(s.get("expires_at"))
        if start is None or end is None or not start<=now<=end or end-start>timedelta(minutes=15) or s.get("trade_date")!=now.astimezone(ZoneInfo("Asia/Seoul" if expected["market"]=="KR" else "America/New_York")).date().isoformat():
            block("SCOPE_STALE")
    src=doc["requested_source"]
    if type(src) is not dict or set(src)!=SOURCE_KEYS:
        block("SOURCE_MANIFEST_UNPROVEN");src={}
    for field in ("dual_agent","approved","candidate"):
        if src.get(field)!=facts[field]:block("SOURCE_SHA_MISMATCH")
    if src.get("isolated_schema_digest")!=facts["candidate_schema"]:block("ISOLATED_SCHEMA_MISMATCH")
    if src.get("policy_source_digest")!=facts["candidate_policy_source"]:block("POLICY_SOURCE_DRIFT")
    # No actual operating DB/config was read. A proposed digest alone cannot
    # turn unobserved deployed compatibility into proof.
    if facts["deployed_schema"] is None:block("DEPLOYED_SCHEMA_UNATTESTED")
    elif src.get("deployed_schema_digest")!=facts["deployed_schema"]:block("DEPLOYED_SCHEMA_MISMATCH")
    if facts["runtime_policy"] is None:block("RUNTIME_POLICY_UNATTESTED")
    elif src.get("runtime_policy_digest")!=facts["runtime_policy"]:block("RUNTIME_POLICY_DRIFT")
    deps=doc["dependencies"]
    expected_deps=facts["dependencies"]
    if (type(deps) is not list or any(type(x) is not dict or set(x)!=DEPENDENCY_KEYS or type(x.get("pr")) is not int
            or type(x.get("merged")) is not bool for x in deps) or [x["pr"] for x in deps]!=[x["pr"] for x in expected_deps]
            or deps!=expected_deps):block("DEPENDENCY_MANIFEST_MISMATCH")
    if any(x["qualification"]!="APPROVED_MERGED" for x in expected_deps):block("DEPENDENCIES_NOT_QUALIFIED")
    if facts["ready_hold_integrated_rc"]!=0 or facts["raw_source_merge_passed"] is not True:block("HELD_840_INTEGRATED_GATE_FAILED")
    if facts["current_inventory_outstanding"]!=0:block("CURRENT_PARITY_INVENTORY_OPEN")
    if doc["s11"]!=facts["s11"] or facts["s11"]["full_runtime_parity"] is not True:block("S11_FULL_RUNTIME_PARITY_UNPROVEN")
    # Raw strings or synthetically complete claims cannot self-authenticate.
    # The isolated observation has no operating source/owner approval/rehearsal.
    for field,missing,unattested in (("native_practice","NATIVE_PRACTICE_MISSING","NATIVE_PRACTICE_UNATTESTED"),
        ("approval","CUTOVER_APPROVAL_MISSING","CUTOVER_APPROVAL_UNATTESTED"),("rollback","ROLLBACK_REHEARSAL_MISSING","ROLLBACK_REHEARSAL_UNATTESTED")):
        claim=doc[field]
        if claim is None:block(missing)
        if facts[field] is None or claim!=facts[field]:block(unattested)
    rollback=doc["rollback"]
    if rollback is not None:
        if (type(rollback) is not dict or rollback.get("target_source")!=facts["approved"]
                or rollback.get("target_isolated_schema")!=facts["approved_schema"]
                or rollback.get("target_policy_source")!=facts["approved_policy_source"]):
            block("ROLLBACK_TARGET_MISMATCH")
        if (type(rollback) is not dict or rollback.get("unknown_orders")!=0 or type(rollback.get("unknown_orders")) is not int
                or rollback.get("writer_retirement_verified") is not True or rollback.get("recovery_rehearsal_verified") is not True):
            block("ROLLBACK_SAFETY_UNPROVEN")
    block("NONEXECUTING_VALIDATION_ONLY")
    return dict(disposition="NO_START",blockers=sorted(blockers),order_authority=False)


def run_report(old,new,io):
    assert old["arm"]=="approved" and new["arm"]=="validated"
    assert io["source_snapshot"]==DA and io["candidate"]==CANDIDATE and io["approved"]==APPROVED
    assert old["declared_schema_digest"]==digest(old["declared_schema"])
    assert new["declared_schema_digest"]==digest(new["declared_schema"])
    assert old["declared_schema_digest"]!=new["declared_schema_digest"],"expect actual isolated schema drift"
    assert old["policy_source_digest"]==new["policy_source_digest"]
    assert old["isolated_guard_denials"]==new["isolated_guard_denials"] and len(new["isolated_guard_denials"])==10
    now=datetime.fromisoformat(OBSERVED_AT)
    facts=dict(scope=dict(market="US",account_digest="a"*64,epoch="fixture-epoch",trade_date="2026-12-31"),
        dual_agent=DA,approved=APPROVED,candidate=CANDIDATE,approved_schema=old["declared_schema_digest"],
        candidate_schema=new["declared_schema_digest"],approved_policy_source=old["policy_source_digest"],candidate_policy_source=new["policy_source_digest"],
        deployed_schema=None,runtime_policy=None,approval=None,native_practice=None,rollback=None,
        current_inventory_outstanding=new["current_frozen_inventory_outstanding"],dependencies=io["dependencies"],
        ready_hold_integrated_rc=io["ready_hold_integrated_rc"],raw_source_merge_passed=io["raw_source_merge_passed"],
        s11=dict(source=DA,run=53047024103,matched=110,total=110,full_runtime_parity=False))
    base=dict(version="V4_S12_EVIDENCE_V1",scope=dict(**facts["scope"],not_before=(now-timedelta(minutes=1)).isoformat(),
        expires_at=(now+timedelta(minutes=4)).isoformat()),requested_source=dict(dual_agent=DA,approved=APPROVED,candidate=CANDIDATE,
        isolated_schema_digest=facts["candidate_schema"],policy_source_digest=facts["candidate_policy_source"],
        deployed_schema_digest=None,runtime_policy_digest=None),approval=None,native_practice=None,rollback=None,
        dependencies=deepcopy(facts["dependencies"]),s11=deepcopy(facts["s11"]))
    actual=review_manifest(base,facts,now)
    tests=[]
    def check(label,change,expected):
        doc=deepcopy(base);change(doc);r=review_manifest(doc,facts,now)
        assert r["disposition"]=="NO_START" and r["order_authority"] is False and expected in r["blockers"],(label,r)
        tests.append(label)
    check("missing_native_practice",lambda d:None,"NATIVE_PRACTICE_MISSING")
    check("missing_cutover_approval",lambda d:None,"CUTOVER_APPROVAL_MISSING")
    check("missing_rollback_rehearsal",lambda d:None,"ROLLBACK_REHEARSAL_MISSING")
    check("approved_schema_not_candidate",lambda d:d["requested_source"].update(isolated_schema_digest=old["declared_schema_digest"]),"ISOLATED_SCHEMA_MISMATCH")
    check("wrong_candidate",lambda d:d["requested_source"].update(candidate=APPROVED),"SOURCE_SHA_MISMATCH")
    check("wrong_da",lambda d:d["requested_source"].update(dual_agent=APPROVED),"SOURCE_SHA_MISMATCH")
    check("policy_source_drift",lambda d:d["requested_source"].update(policy_source_digest="1"*64),"POLICY_SOURCE_DRIFT")
    check("claimed_deployed_schema",lambda d:d["requested_source"].update(deployed_schema_digest=facts["candidate_schema"]),"DEPLOYED_SCHEMA_UNATTESTED")
    check("claimed_runtime_policy",lambda d:d["requested_source"].update(runtime_policy_digest=facts["candidate_policy_source"]),"RUNTIME_POLICY_UNATTESTED")
    for label,field,val in (("wrong_market","market","KR"),("wrong_account","account_digest","b"*64),
            ("wrong_epoch","epoch","foreign"),("wrong_date","trade_date","2026-12-30")):
        check(label,lambda d,f=field,v=val:d["scope"].update({f:v}),"SCOPE_MISMATCH")
    check("expired_scope",lambda d:d["scope"].update(expires_at=(now-timedelta(seconds=1)).isoformat()),"SCOPE_STALE")
    check("naive_scope",lambda d:d["scope"].update(expires_at="2026-12-31T22:32:00"),"SCOPE_STALE")
    check("future_scope",lambda d:d["scope"].update(not_before=(now+timedelta(seconds=1)).isoformat()),"SCOPE_STALE")
    check("omitted_held_dependency",lambda d:d.update(dependencies=[x for x in d["dependencies"] if x["pr"]!=840]),"DEPENDENCY_MANIFEST_MISMATCH")
    check("false_merged_held_840",lambda d:next(x for x in d["dependencies"] if x["pr"]==840).update(merged=True,qualification="APPROVED_MERGED"),"DEPENDENCY_MANIFEST_MISMATCH")
    check("held_840_gate",lambda d:None,"HELD_840_INTEGRATED_GATE_FAILED")
    check("pretend_full_s11",lambda d:d["s11"].update(full_runtime_parity=True),"S11_FULL_RUNTIME_PARITY_UNPROVEN")
    check("native_practice_self_asserted",lambda d:d.update(native_practice={"kind":"AUTHENTIC_NATIVE_PRACTICE","digest":"2"*64,"scope":facts["scope"],"source":CANDIDATE}),"NATIVE_PRACTICE_UNATTESTED")
    check("approval_self_asserted",lambda d:d.update(approval={"kind":"OWNER_CUTOVER_APPROVAL","digest":"3"*64,"source":CANDIDATE}),"CUTOVER_APPROVAL_UNATTESTED")
    rollback=dict(target_source=APPROVED,target_isolated_schema=facts["approved_schema"],target_policy_source=facts["approved_policy_source"],
        unknown_orders=0,writer_retirement_verified=True,recovery_rehearsal_verified=True,witness_digest="4"*64)
    check("wrong_rollback_target",lambda d:d.update(rollback=rollback|dict(target_source=CANDIDATE)),"ROLLBACK_TARGET_MISMATCH")
    check("wrong_rollback_schema",lambda d:d.update(rollback=rollback|dict(target_isolated_schema=facts["candidate_schema"])),"ROLLBACK_TARGET_MISMATCH")
    check("unknown_orders",lambda d:d.update(rollback=rollback|dict(unknown_orders=1)),"ROLLBACK_SAFETY_UNPROVEN")
    check("writer_not_retired",lambda d:d.update(rollback=rollback|dict(writer_retirement_verified=False)),"ROLLBACK_SAFETY_UNPROVEN")
    check("synthetic_rollback_rehearsal",lambda d:d.update(rollback=rollback),"ROLLBACK_REHEARSAL_UNATTESTED")
    check("malformed_manifest",lambda d:d.update(extra=True),"MANIFEST_SHAPE_UNPROVEN")
    # Synthetic independent field commitments check mismatch mechanics
    # only, not evidence of any actual operating schema/configuration.
    shaped=deepcopy(facts);shaped["deployed_schema"]=facts["candidate_schema"];shaped["runtime_policy"]=facts["candidate_policy_source"]
    wrong=deepcopy(base);wrong["requested_source"].update(deployed_schema_digest=facts["approved_schema"],runtime_policy_digest="7"*64)
    r=review_manifest(wrong,shaped,now)
    assert r["disposition"]=="NO_START" and "DEPLOYED_SCHEMA_MISMATCH" in r["blockers"] and "RUNTIME_POLICY_DRIFT" in r["blockers"]
    tests+=["synthetic_schema_compare_mismatch","synthetic_runtime_policy_compare_mismatch"]
    fake=deepcopy(base);fake["approval"]={"kind":"OWNER_CUTOVER_APPROVAL","digest":"5"*64}
    fake["native_practice"]={"kind":"AUTHENTIC_NATIVE_PRACTICE","digest":"6"*64};fake["rollback"]=rollback
    fake["requested_source"].update(deployed_schema_digest=facts["candidate_schema"],runtime_policy_digest=facts["candidate_policy_source"])
    # Structurally plausible claims still cannot manufacture trust.
    denial=review_manifest(fake,facts,now)
    assert denial["disposition"]=="NO_START" and not denial["order_authority"]
    assert all(k in denial["blockers"] for k in ("NATIVE_PRACTICE_UNATTESTED","CUTOVER_APPROVAL_UNATTESTED","ROLLBACK_REHEARSAL_UNATTESTED"))
    changed=sorted(k for k in old["declared_schema"].keys()|new["declared_schema"].keys() if old["declared_schema"].get(k)!=new["declared_schema"].get(k))
    print("V4_S12_NO_START="+dump(dict(disposition=actual["disposition"],blockers=actual["blockers"],
        negative_tests=len(tests),negative_labels=tests,synthetic_complete_still_no_start=True,
        actual_source_snapshot=DA,approved=APPROVED,candidate=CANDIDATE,old_declared_tables=old["schema_tables"],
        new_declared_tables=new["schema_tables"],old_declared_schema=facts["approved_schema"],new_declared_schema=facts["candidate_schema"],
        declared_schema_changed_tables=changed,policy_source_unchanged=old["policy_source_digest"]==new["policy_source_digest"],
        policy_source_digest=facts["candidate_policy_source"],operating_schema_or_config_attested=False,
        source_guard_denials_per_arm=10,actual_guard_denials=old["isolated_guard_denials"],current_census_outstanding=456,
        dependencies=facts["dependencies"],ready_hold_integrated_rc=facts["ready_hold_integrated_rc"],
        raw_source_merge_passed=facts["raw_source_merge_passed"],s11_partial=facts["s11"],
        rollback_target_known=APPROVED,rollback_rehearsal_attested=False,actual_practice=False,explicit_cutover_approval_attested=False,
        operating_action=False,order_authority=False,not_formal_23_gate_acceptance=True)))

if __name__=="__main__":
    if sys.argv[1]=="probe":print(dump(local_source_probe(sys.argv[2],sys.argv[3])))
    elif sys.argv[1]=="report":run_report(*(json.loads(Path(p).read_text()) for p in sys.argv[2:5]))
    else:raise AssertionError("nonexecuting only")
