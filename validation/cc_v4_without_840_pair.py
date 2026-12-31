"""Exact #840 fixture: same native lifecycle and same original inputs."""
import ast, importlib.util, json, os, pathlib, sys, time, unittest
import sqlalchemy as sa
root=pathlib.Path.cwd()
# Use the original isolated audit hook before importing any fixture.
runner=root/"tests/compact_core_v4_db/run_isolated.py"
prefix=[]
for node in ast.parse(runner.read_text()).body:
    if isinstance(node,ast.Assign) and any(isinstance(t,ast.Name) and t.id=="benchmarks" for t in node.targets):break
    prefix.append(node)
assert any(isinstance(n,ast.Expr) and ast.unparse(n)=="sys.addaudithook(guard)" for n in prefix)
exec(compile(ast.Module(body=prefix,type_ignores=[]),str(runner),"exec"))
sys.path.insert(0,str(root/"tests/compact_core_v4_db"))
arm,load,rep,fixture_file=sys.argv[1:]
n=int(load)
raw=pathlib.Path(fixture_file).read_text()
start=raw.index("def original_hold(")
fixture=raw[:start]
if arm=="independent":
    line="from trader.compact_core_v4.us_pb1_ready_hold_batch import RETRY,RECORDED\nimport trader.compact_core_v4.us_pb1_ready_hold_batch as batchmod\n"
    assert fixture.count(line)==1
    fixture=fixture.replace(line,'RETRY="US_READY_HOLD_BATCH_RETRY_INDEPENDENT"\nRECORDED="US_NATIVE_PROTECTION_HOLD_RECORDED"\nbatchmod=None\n')
elif arm!="batch":raise ValueError(arm)
ns={"__name__":"same_native_fixture","__file__":fixture_file}
exec(compile(fixture,fixture_file,"exec"),ns)
t=ns["make_fixture"](arm=="batch"); t.setUp()
count=[0]
def statement(*args):count[0]+=1
sa.event.listen(t.engine,"before_cursor_execute",statement)
try:
    start=time.perf_counter(); t.exercise(n); elapsed=(time.perf_counter()-start)*1000.
    assert t.hold_members==2*n+1
    print("V4_NO840_PAIR="+json.dumps(dict(arm=arm,load=n,rep=int(rep),whole_ms=elapsed,
        completion_ms=t.batch_elapsed_ms,hold_members=t.hold_members,sql=count[0],
        batch_calls=getattr(t,"batch_calls",0),batch_retries=getattr(t,"batch_retries",0),
        exact_native_full_lifecycle=True,duplicate_orders=0),sort_keys=True),flush=True)
finally:
    sa.event.remove(t.engine,"before_cursor_execute",statement); t.tearDown()
