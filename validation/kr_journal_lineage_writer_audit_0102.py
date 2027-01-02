"""Read-only exact held journal/outcome physical lineage mutator inventory.
Tracked source references + AST alias-aware direct DML, not dynamic formal proof.
"""
from pathlib import Path
from hashlib import sha1
import ast,subprocess,json
ROOT=Path.cwd()
H="23f069b9394dca2d09f2a7a877154c0269263fd4"
assert subprocess.check_output(["git","rev-parse","HEAD"],text=True).strip()==H
raw=subprocess.check_output(["git","grep","-n","-E","dispatch_journal|cc_v4_iso_dispatch|cc_v4_iso_buy_advisory|cc_v4_iso_advisory_reservation","--","trader","scripts","migrations"],text=True)
print("KR_LINEAGE_TRACKED_REFS",len(raw.splitlines()))
for l in raw.splitlines():print("KR_LINEAGE_REF "+l)
tracked=subprocess.check_output(["git","ls-files","trader","scripts","migrations"],text=True).splitlines()
mut=[];files={}
def dotted(n):
    try:return ast.unparse(n)
    except Exception:return ""
def root_names(n):
    return {a.id for a in ast.walk(n) if isinstance(a,ast.Name)}
def target_names(n):
    if isinstance(n,ast.Name):return {n.id}
    if isinstance(n,(ast.Tuple,ast.List)):
        return set().union(*(target_names(x) for x in n.elts))
    return set()
for p in tracked:
    if not p.endswith(".py"):continue
    b=Path(p).read_bytes()
    try:tree=ast.parse(b,filename=p)
    except SyntaxError:continue
    for f in ast.walk(tree):
        if not isinstance(f,(ast.FunctionDef,ast.AsyncFunctionDef)):continue
        nodes=list(ast.walk(f));parents={child:node for node in nodes for child in ast.iter_child_nodes(node)}
        aliases={}
        for n in nodes:
            if not isinstance(n,(ast.Assign,ast.AnnAssign)):continue
            targets=n.targets if isinstance(n,ast.Assign) else [n.target]
            def add_alias(target,value):
                if isinstance(target,(ast.Tuple,ast.List)) and isinstance(value,(ast.Tuple,ast.List)) and len(target.elts)==len(value.elts):
                    for a,b in zip(target.elts,value.elts):add_alias(a,b)
                    return
                # Only direct table assignments, not a query result/dict.
                rhs=dotted(value)
                kind=({"dispatch_journal"} if isinstance(value,ast.Attribute) and value.attr=="dispatch_journal" else
                    {"outcomes"} if isinstance(value,ast.Attribute) and value.attr in ("outcomes","_native_outcomes") else set())
                if kind:
                    for t in target_names(target):aliases.setdefault(t,set()).update(kind)
            for target in targets:add_alias(target,n.value)
        for n in nodes:
            if not isinstance(n,ast.Call) or not isinstance(n.func,ast.Attribute) or n.func.attr not in ("insert","update","delete"):continue
            recv=dotted(n.func.value);kinds=set()
            if "dispatch_journal" in recv:kinds.add("dispatch_journal")
            if ".outcomes" in recv or recv in ("outcomes","_native_outcomes"):kinds.add("outcomes")
            for name in root_names(n.func.value):
                kinds.update(aliases.get(name,set()))
            if not kinds:continue
            chain=n;writes=[];star=False
            while chain in parents:
                parent=parents[chain]
                if isinstance(parent,ast.Call) and isinstance(parent.func,ast.Attribute) and parent.func.attr=="values":
                    writes.extend(x.arg for x in parent.keywords if x.arg is not None)
                    star|=bool(parent.args) or any(x.arg is None for x in parent.keywords)
                if isinstance(parent,(ast.Assign,ast.AnnAssign,ast.Expr,ast.Return,ast.With,ast.If)):break
                chain=parent
            item=dict(path=p,line=n.lineno,function=f.name,operation=n.func.attr,receiver=recv,kinds=sorted(kinds),
                values=writes,dynamic_values=star)
            if item not in mut:mut.append(item)
            files[p]=sha1(b"blob "+str(len(b)).encode()+b"\0"+b).hexdigest()
print("KR_LINEAGE_DIRECT_DML "+json.dumps(sorted(mut,key=lambda x:(x["path"],x["line"])),sort_keys=True))
print("KR_LINEAGE_SOURCE_BLOBS "+json.dumps(files,sort_keys=True))
# The two original actual POSSIBLE_SEND insertion sites must be directly visible.
journal_inserts={(x["path"],x["function"]) for x in mut if "dispatch_journal" in x["kinds"] and x["operation"]=="insert"}
assert ("trader/compact_core_v4/preio_fence.py","arm") in journal_inserts
assert ("trader/compact_core_v4/buy_preio_fence.py","arm") in journal_inserts
print("KR_LINEAGE_AUDIT_COMPLETE "+json.dumps(dict(tracked_refs=len(raw.splitlines()),direct_dml=len(mut),
    journal_inserts=sorted(journal_inserts),dynamic_formal_proof=False,product=False),sort_keys=True))
