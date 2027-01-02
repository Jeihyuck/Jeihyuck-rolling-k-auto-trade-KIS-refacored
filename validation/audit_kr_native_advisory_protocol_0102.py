"""Read-only original advisory state mutator and driver-owner protocol inventory.
Text/AST, not formal dynamic or arbitrary raw SQL proof."""
import ast,re,json,subprocess
from pathlib import Path
files=subprocess.check_output(["git","ls-files","trader","scripts","migrations"],text=True).splitlines()
pattern=re.compile(r"cc_v4_iso_decision_event|cc_v4_iso_decision_lane|\._driver_token\s*=|\._claim_driver_bridge\(|\._retire_driver_bridge\(|\.registry\.retire\(|\.takeover\(")
refs=[];hits=[]
for f in files:
    path=Path(f)
    try:src=path.read_text()
    except (UnicodeError,OSError):continue
    for i,l in enumerate(src.splitlines(),1):
        if pattern.search(l):refs.append((f,i,l.strip()))
    if not f.endswith(".py"):continue
    try:root=ast.parse(src)
    except SyntaxError:continue
    for node in ast.walk(root):
        if not isinstance(node,(ast.FunctionDef,ast.AsyncFunctionDef)):continue
        aliases=set()
        def match(expr):
            if isinstance(expr,ast.Attribute) and expr.attr in ("events","lanes","symbols"):
                return True
            if isinstance(expr,ast.Name) and expr.id in aliases:return True
            return False
        for _ in range(3):
            for q in ast.walk(node):
                if isinstance(q,ast.Assign):
                    for target in q.targets:
                        if isinstance(target,ast.Name) and match(q.value):aliases.add(target.id)
                        elif isinstance(target,(ast.Tuple,ast.List)) and isinstance(q.value,(ast.Tuple,ast.List)):
                            for t,v in zip(target.elts,q.value.elts):
                                if isinstance(t,ast.Name) and match(v):aliases.add(t.id)
                elif isinstance(q,ast.AnnAssign) and isinstance(q.target,ast.Name) and match(q.value):aliases.add(q.target.id)
        for q in ast.walk(node):
            if not isinstance(q,ast.Call) or not isinstance(q.func,ast.Attribute) or q.func.attr not in ("insert","update","delete"):continue
            direct=match(q.func.value)
            if direct:
                hits.append(dict(path=f,function=node.name,line=q.lineno,method=q.func.attr,target=ast.get_source_segment(src,q.func.value)))
        for q in ast.walk(node):
            if isinstance(q,ast.Call) and isinstance(q.func,ast.Attribute) and q.func.attr=="values":
                state=[(k.arg,ast.get_source_segment(src,k.value)) for k in q.keywords if k.arg in ("state","token","term","no_order_reason","last_claimed_symbol")]
                if state and ("CLAIMED" in repr(state) or "PENDING" in repr(state) or "NO_ORDER" in repr(state) or "SESSION_EXPIRED" in repr(state)
                    or "DONE" in repr(state) or "last_claimed_symbol" in repr(state)):
                    hits.append(dict(path=f,function=node.name,line=q.lineno,method="state_values",target=ast.get_source_segment(src,q.func.value),state=state))
print("NATIVE_ADVISORY_PROTOCOL_REFERENCE_COUNT",len(refs),len({x[0] for x in refs}))
for x in refs:print("NATIVE_ADVISORY_PROTOCOL_REFERENCE "+json.dumps(x,ensure_ascii=False))
print("NATIVE_ADVISORY_MUTATOR_CANDIDATE_COUNT",len(hits),len({x["path"] for x in hits}))
for x in sorted(hits,key=lambda q:(q["path"],q["line"],q["method"])):
    print("NATIVE_ADVISORY_MUTATOR_CANDIDATE "+json.dumps(x,ensure_ascii=False))
print("NATIVE_ADVISORY_PROTOCOL_AUDIT_DONE")
