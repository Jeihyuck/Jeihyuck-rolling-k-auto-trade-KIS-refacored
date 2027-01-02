"""Exact tracked static source index only; no runtime imports or DB."""
import ast,subprocess,re,json,hashlib
from pathlib import Path
roots=["trader","scripts","migrations"]
files=subprocess.check_output(["git","ls-files","-z","--",*roots]).decode().split("\0")
names=re.compile(r"\b(us_order_intents|us_execution_claims|us_execution_attempts|us_order_events|save_order_intent|mark_order_intent_(?:sent|blocked|rejected|dry_run)|finalize_us_buy_intent_pre_submit|close_proven_unsent_us_buy_intent|claim_execution_action|record_execution_action_observation(?:_by_key)?|release_execution_action_before_submit|release_before_submit|append_us_order_event|ExecutionClaimRepository|ExecutionClaimRepo|_execution_claim_repo|AccountExecutionAuthority|release_proven_pre_http|us_execution_account_reservations|us_execution_authority_leases|persist_us_claim_scope|reserve_us_profit_capture_stage_after_claim|release_us_profit_capture_pre_http_abort|append_order_event|mark_us_profit_capture_stage)\b",re.I)
sql=re.compile(r"\b(?:INSERT\s+INTO|UPDATE|DELETE\s+FROM|TRUNCATE(?:\s+TABLE)?|ALTER\s+TABLE|CREATE\s+(?:OR\s+REPLACE\s+)?(?:TRIGGER|FUNCTION|TABLE))\s+(?:IF\s+NOT\s+EXISTS\s+)?(?:public\.)?(?:us_order_intents|us_execution_claims|us_execution_attempts|us_order_events)\b",re.I)
scope=[]; ast_fail=[]; matches=0
for p in files:
    if not p:continue
    q=Path(p)
    if q.is_symlink() or not q.is_file():continue
    try:s=q.read_text(encoding="utf8")
    except UnicodeDecodeError:continue
    context=[]
    if p.endswith(".py"):
        try:
            root=ast.parse(s)
            for n in ast.walk(root):
                if isinstance(n,(ast.FunctionDef,ast.AsyncFunctionDef,ast.ClassDef)):
                    context.append((n.lineno,n.end_lineno,n.name))
        except SyntaxError as e:ast_fail.append((p,e.lineno))
    if not names.search(s) and not sql.search(s):continue
    def owner(line):
        nested=[x for x in context if x[0]<=line<=x[1]]
        return "/".join(x[2] for x in sorted(nested,key=lambda x:(x[0],-x[1])))
    idx=[]
    for m in names.finditer(s):
        line=s.count("\n",0,m.start())+1
        idx.append((line,owner(line),m.group(0),s.splitlines()[line-1].strip()[:320]))
    dml=[]
    for m in sql.finditer(s):
        line=s.count("\n",0,m.start())+1
        dml.append((line,owner(line)," ".join(m.group().split())))
    matches+=len(idx)
    scope.append(dict(path=p,sha256=hashlib.sha256(s.encode()).hexdigest(),matches=idx,dml=dml))
    print("MATCH "+json.dumps(dict(path=p,matches=len(idx),dml=dml),ensure_ascii=False))
print("AUDIT_SUMMARY "+json.dumps(dict(tracked_paths=len([p for p in files if p]),matched_files=len(scope),literal_matches=matches,ast_errors=ast_fail)))
Path(__import__("os").environ["RUNNER_TEMP"],"da-hard-stop-intent-audit.json").write_text(json.dumps(scope,ensure_ascii=False))
