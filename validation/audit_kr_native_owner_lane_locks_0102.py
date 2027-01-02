"""Read-only exact held native owner/lane lock inventory. Text/AST diagnostic,
not proof of dynamic or external/mixed-version callers."""
import ast,json,re,subprocess
from pathlib import Path
files=subprocess.check_output(["git","ls-files","trader","scripts","migrations","tests/compact_core_v4","tests/compact_core_v4_db"],text=True).splitlines()
rx=re.compile(r"IsolatedWSLeaseRegistry|cc_v4_iso_ws_(?:owner|credential|generation)|\.registry\.(?:acquire(?:_fresh)?|retire|mark_appkey_contention|reconnect_admission|is_current)\(")
refs=[]
for f in files:
    p=Path(f)
    try:s=p.read_text()
    except (UnicodeError,OSError):continue
    for i,l in enumerate(s.splitlines(),1):
        if rx.search(l):refs.append((f,i,l.strip()))
print("KR_OWNER_REGISTRY_REFERENCE_COUNT",len(refs),len({f for f,_,_ in refs}))
for v in refs:print("KR_OWNER_REGISTRY_REFERENCE "+json.dumps(v,ensure_ascii=False))
targets={
"durable_ws_owner.py":("acquire","acquire_fresh","is_current","mark_appkey_contention","retire","reconnect_admission"),
"isolated_ws_supervisor.py":("start","transition","prioritize_holdings","receive_step","stop"),
"ws_reconnect_coordinator.py":("_claim_driver_bridge","_retire_driver_bridge","step","_step"),
"ws_owner.py":("acquire","is_current","is_event_current","quarantine","publish_native_snapshot"),
"durable_decision_inbox.py":("_lock","_claim","finish","_claim_verified_urgent_hard","_finish_protection_no_order","_expire_prior_session"),
"native_quote_runtime_bridge.py":("claim_protection","dispatch_one","claim_urgent_native_hard_stop","claim_kr_urgent_native_hard_stop"),
"kr_session_runtime.py":("claim_next","claim_urgent_hard_stop","claim_next_infinite"),
"isolated_us_session_driver.py":("_owned_balance_active","_claim","_claim_entry","start","_stop_owned"),
"decision_reservation_handoff.py":("reserve_then_complete",),
"buy_decision_handoff.py":("reserve_then_complete",),
}
for f,names in targets.items():
    path=Path("trader/compact_core_v4")/f
    if not path.exists():print("KR_OWNER_INVENTORY_ABSENT",str(path));continue
    src=path.read_text();root=ast.parse(src);lines=src.splitlines()
    for node in ast.walk(root):
        if not isinstance(node,(ast.FunctionDef,ast.AsyncFunctionDef)) or node.name not in names:continue
        hits=[]
        for n in ast.walk(node):
            if isinstance(n,ast.With):
                for item in n.items:
                    expr=ast.get_source_segment(src,item.context_expr)
                    if re.search(r"(_guard|_lock|\.begin\(|\.connect\(|_receiver|_active)",expr or ""):hits.append((n.lineno,"with",expr))
            elif isinstance(n,ast.Call):
                callee=ast.get_source_segment(src,n.func)
                if re.search(r"(with_for_update|\._lock|\.registry\.|\.retire|\.is_current|\.is_event_current|\.quarantine|\.claim_next|\.finish|\.update|\.insert|\.stop\b|\.close\b|\.open\b)",callee or ""):
                    hits.append((n.lineno,"call",callee))
        print("KR_OWNER_LOCK_FUNCTION "+json.dumps(dict(path=str(path),function=node.name,start=node.lineno,end=node.end_lineno,hits=sorted(hits)),ensure_ascii=False))
print("KR_OWNER_LOCK_INVENTORY_DONE",len(targets))
