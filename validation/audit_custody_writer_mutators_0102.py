"""Inventory exact runtime mutations of custody refresh guard tables.
Static source coverage only; no operating DB, no transport, no runtime code import.
"""
import ast,re,subprocess
from pathlib import Path
GUARDS={"custody","binding","reservations","reserved","receipts","balance_poll_state"}
DML={"insert","update","delete","on_conflict_do_update","on_conflict_do_nothing"}
def key(node):
    if isinstance(node,ast.Name):return node.id
    if isinstance(node,ast.Attribute):return node.attr
    return None
def attrs(node):
    return {n.attr for n in ast.walk(node) if isinstance(n,ast.Attribute)}
def text(n):return ast.unparse(n)
def dml_calls(node):
    out=[]
    for n in ast.walk(node):
        if not isinstance(n,ast.Call):continue
        f=n.func
        if isinstance(f,ast.Attribute) and f.attr in DML:
            out.append(n)
        elif isinstance(f,ast.Name) and f.id in DML:
            out.append(n)
    return out
def fn_name(n):return getattr(n,"name","module")
def direct(n):
    f=n.func
    if isinstance(f,ast.Attribute):
        return bool((attrs(f.value)|{key(f.value)})&GUARDS or (n.args and (attrs(n.args[0])|{key(n.args[0])})&GUARDS))
    return bool(n.args and (attrs(n.args[0])|{key(n.args[0])})&GUARDS)
files=subprocess.check_output(["git","ls-files","trader","scripts","migrations"],text=True).splitlines()
py=[x for x in files if x.endswith(".py")]
assert len(py)>100
print("CUSTODY_MUTATOR_SOURCE_COUNTS",len(py),sum(x.startswith("trader/compact_core_v4/") for x in py))
for path in py:
    if not path.startswith("trader/compact_core_v4/") and not path.startswith("trader/settlement/"):continue
    src=Path(path).read_text(encoding="utf-8");root=ast.parse(src,filename=path)
    for n in ast.walk(root):
        if not isinstance(n,(ast.FunctionDef,ast.AsyncFunctionDef)):continue
        calls=dml_calls(n)
        if not calls:continue
        found=(attrs(n)&GUARDS)
        direct_calls=[c for c in calls if direct(c)]
        # Every DML in guard-referencing functions plus all ambiguous
        # execute/DML-bearing functions in runtime modules. Review source
        # manually to distinguish table aliases, local dicts and writers.
        if not found and not direct_calls and not any("execute" in text(c) for c in calls):continue
        print("CUSTODY_MUTATOR_FUNCTION",path,n.lineno,n.end_lineno,fn_name(n),"guard_attrs",",".join(sorted(found)),
            "writer_refs",sum(1 for x in ast.walk(n) if isinstance(x,ast.Attribute) and x.attr=="writer"))
        for c in sorted(calls,key=lambda x:x.lineno):
            print("CUSTODY_MUTATOR_DML",path,c.lineno,fn_name(n),text(c)[:450])
print("CUSTODY_MUTATOR_PHYSICAL_REFERENCES")
for path in files:
    if not path.endswith((".py",".sql",".sh",".yml",".yaml")):continue
    src=Path(path).read_text(encoding="utf-8",errors="replace")
    for i,line in enumerate(src.splitlines(),1):
        if re.search(r"cc_v4_iso_(custody|binding|reservation|buy_cash_reservation|fill_receipt|balance_poll)",line):
            print("CUSTODY_MUTATOR_PHYSICAL",path,i,line.strip()[:240])
