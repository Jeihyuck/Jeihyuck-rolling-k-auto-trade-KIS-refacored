"""VALIDATION ONLY. Pin and merge development heads in a disposable detached tree.
Do not use this file to merge or resolve any operating/development branch.
"""
import argparse
import ast
import json
import pathlib
import re
import subprocess

def git(tree,*args,check=True):
    return subprocess.run(["git","-C",str(tree),*args],check=check,text=True,
        stdout=subprocess.PIPE,stderr=subprocess.STDOUT)

def exact_replace(text,old,new,label):
    if text.count(old)!=1:
        raise AssertionError(f"expected one exact occurrence for {label}, observed {text.count(old)}")
    return text.replace(old,new,1)

def conflict_parts(text):
    pattern=re.compile(r"(?ms)^<<<<<<< [^\n]*\n(.*?)^=======\n(.*?)^>>>>>>> [^\n]*\n")
    return list(pattern.finditer(text))

def resolve_validation_only(root,path):
    p=root/path
    body=p.read_text()
    chunks=conflict_parts(body)
    if path=="trader/compact_core_v4/isolated_us_session_driver.py":
        # Exact observed four additive conflicts #851/#854. Both source
        # blob bodies independently checked. All optional lanes stay optional,
        # preserve independent same-session type/ownership and startup.
        expected=[
            ("from .owned_native_minute_entry import IsolatedOwnedNativeMinuteEntry\n",
             "from .owned_terminal_buy_cash import IsolatedOwnedTerminalBuyCashCadence\n",
             "from .owned_native_minute_entry import IsolatedOwnedNativeMinuteEntry\nfrom .owned_terminal_buy_cash import IsolatedOwnedTerminalBuyCashCadence\n"),
            ("                 term, interval=.05, protection_workers=2,balance_cadence=None,minute_entry=None):\n",
             "                 term, interval=.05, protection_workers=2,balance_cadence=None,terminal_cash_cadence=None):\n",
             "                 term, interval=.05, protection_workers=2,balance_cadence=None,minute_entry=None,terminal_cash_cadence=None):\n"),
            ("                or minute_entry is not None and (type(minute_entry) is not IsolatedOwnedNativeMinuteEntry or minute_entry._rt is not rt)\n",
             "                or terminal_cash_cadence is not None and (type(terminal_cash_cadence) is not IsolatedOwnedTerminalBuyCashCadence\n                    or terminal_cash_cadence._rt is not rt)\n",
             "                or minute_entry is not None and (type(minute_entry) is not IsolatedOwnedNativeMinuteEntry or minute_entry._rt is not rt)\n                or terminal_cash_cadence is not None and (type(terminal_cash_cadence) is not IsolatedOwnedTerminalBuyCashCadence\n                    or terminal_cash_cadence._rt is not rt)\n"),
            ("            if self._minute_entry is not None:\n                steps[\"entry\"]=self._claim_entry\n                steps.update({f\"minute:{i}\":lambda:self._minute_entry.step(self) for i in range(self._minute_entry._workers)})\n",
             "            if self._terminal_cash_cadence is not None:\n                steps[\"native_terminal_cash\"]=lambda:self._terminal_cash_cadence.step(self)\n",
             "            if self._minute_entry is not None:\n                steps[\"entry\"]=self._claim_entry\n                steps.update({f\"minute:{i}\":lambda:self._minute_entry.step(self) for i in range(self._minute_entry._workers)})\n            if self._terminal_cash_cadence is not None:\n                steps[\"native_terminal_cash\"]=lambda:self._terminal_cash_cadence.step(self)\n"),
        ]
        dedicated=len(chunks)==1 and chunks[0].group(0).endswith(">>>>>>> 05e8f1a9ffad10f5addf2536d5e31e1d960f3386\n")
        kodex=len(chunks)==1 and chunks[0].group(0).endswith(">>>>>>> 01c230fb0c7c70cfb7163ce293def26abf458840\n")
        stopping=len(chunks)==1 and chunks[0].group(0).endswith(">>>>>>> a5a03941cf6c87b892cbe333b740b14583dab6ba\n")
        if dedicated:
            # Exact #856 adds one separate TQQQ source worker to already
            # resolved prior20 minute + ordinary terminal constructor.
            assert chunks[0].group(0).endswith(">>>>>>> 05e8f1a9ffad10f5addf2536d5e31e1d960f3386\n")
            expected=[("                 term, interval=.05, protection_workers=2,balance_cadence=None,minute_entry=None,terminal_cash_cadence=None):\n",
                       "                 term, interval=.05, protection_workers=2,balance_cadence=None,terminal_cash_cadence=None,tqqq_terminal_cash_cadence=None):\n",
                       "                 term, interval=.05, protection_workers=2,balance_cadence=None,minute_entry=None,terminal_cash_cadence=None,tqqq_terminal_cash_cadence=None):\n")]
        elif kodex:
            # Exact prior22 constructor plus #857 separate KR-only source.
            expected=[("                 term, interval=.05, protection_workers=2,balance_cadence=None,minute_entry=None,terminal_cash_cadence=None,tqqq_terminal_cash_cadence=None):\n",
                       "                 term, interval=.05, protection_workers=2,balance_cadence=None,terminal_cash_cadence=None,tqqq_terminal_cash_cadence=None,\n                 kodex_terminal_cash_cadence=None):\n",
                       "                 term, interval=.05, protection_workers=2,balance_cadence=None,minute_entry=None,terminal_cash_cadence=None,tqqq_terminal_cash_cadence=None,\n                 kodex_terminal_cash_cadence=None):\n")]
        elif stopping:
            # Exact prior23 minute health and #858 owner-stop diagnostic
            # are independent output fields, not competing authority.
            expected=[("            return dict(state=state,worker_state=self._state,**feed,protection_status=statuses,balance_cadence=balance,minute_entry=minutes,\n",
                       "            return dict(state=state,worker_state=self._state,**feed,protection_status=statuses,balance_cadence=balance,\n                recovery_stop_bookkeeping=self._stop_bookkeeping_status,\n",
                       "            return dict(state=state,worker_state=self._state,**feed,protection_status=statuses,balance_cadence=balance,minute_entry=minutes,\n                recovery_stop_bookkeeping=self._stop_bookkeeping_status,\n")]
        assert len(chunks)==len(expected),(path,len(chunks))
        for m,(a,b,_) in zip(chunks,expected):
            assert (m.group(1),m.group(2))==(a,b),(path,m.group(0))
        for m,(_,_,both) in reversed(list(zip(chunks,expected))):
            body=body[:m.start()]+both+body[m.end():]
        assert not conflict_parts(body) and "<<<<<<<" not in body
        # Both independent bindings and ENTRY wake setup must also survive
        # Git's nonconflicting merge of the remaining constructor lines.
        for required in (
            "self._terminal_cash_cadence=terminal_cash_cadence",
            "if terminal_cash_cadence is not None and not terminal_cash_cadence._bind(self):",
            "self._minute_entry=minute_entry",
            "minute_entry._bind(self)",
            "if minute_entry is not None:self._wake[Lane.ENTRY]=Event()",
            "def _claim_entry(self):",
        ):
            assert body.count(required)==1,(path,required)
        if dedicated:
            assert body.count("or terminal_cash_cadence._rt is not rt or terminal_cash_cadence._dedicated_tqqq)")==1
        if dedicated or kodex or stopping:
            for required in (
                'or tqqq_terminal_cash_cadence is not None and (self._market!="US"',
                'or tqqq_terminal_cash_cadence._rt is not rt or not tqqq_terminal_cash_cadence._dedicated_tqqq',
                'or tqqq_terminal_cash_cadence is terminal_cash_cadence)',
                'self._tqqq_terminal_cash_cadence=tqqq_terminal_cash_cadence',
                'if tqqq_terminal_cash_cadence is not None and not tqqq_terminal_cash_cadence._bind(self):',
                'self._tqqq_terminal_cash_cadence.note_current_receipt(self)',
                'steps["native_tqqq_terminal_cash"]=lambda:self._tqqq_terminal_cash_cadence.step(self)',
            ):
                assert body.count(required)==1,(path,required)
        if kodex or stopping:
            for required in (
                'or terminal_cash_cadence._rt is not rt or terminal_cash_cadence._dedicated_tqqq or terminal_cash_cadence._dedicated_kodex)',
                'or kodex_terminal_cash_cadence is not None and (self._market!="KR"',
                'or type(kodex_terminal_cash_cadence) is not IsolatedOwnedTerminalBuyCashCadence',
                'or kodex_terminal_cash_cadence._rt is not rt or not kodex_terminal_cash_cadence._dedicated_kodex',
                'or kodex_terminal_cash_cadence is terminal_cash_cadence)',
                'self._kodex_terminal_cash_cadence=kodex_terminal_cash_cadence',
                'if kodex_terminal_cash_cadence is not None and not kodex_terminal_cash_cadence._bind(self):',
                'self._kodex_terminal_cash_cadence.note_current_receipt(self)',
                'steps["native_kodex_terminal_cash"]=lambda:self._kodex_terminal_cash_cadence.step(self)',
            ):
                assert body.count(required)==1,(path,required)
        if stopping:
            for required in (
                'if not self._recovery._claim_driver(self):return False',
                'if not self._recovery.request_stop(self):',
                'if not self._finish_stop_bookkeeping(deadline):',
                'def _finish_stop_bookkeeping(self,deadline):',
                'self._recovery.finalize_stop_bookkeeping(self).status',
                'minute_entry=minutes,',
                'recovery_stop_bookkeeping=self._stop_bookkeeping_status,',
            ):
                assert body.count(required)==1,(path,required)
            assert body.count('self._recovery._release_unstarted_driver(self)')==2
        ast.parse(body,filename=path)
        p.write_text(body)
        git(root,"add","--",path)
        return
    if len(chunks)!=1:
        raise AssertionError(f"expected exactly one known conflict in {path}, actual {len(chunks)}")
    m=chunks[0]
    a,b=m.group(1),m.group(2)
    if path=="trader/compact_core_v4/balance_poll.py":
        expect={
            '                source_token=token if scope.market=="US" else None\n                source_digest=None; roster=None\n',
            '                source_token=token\n                source_digest=None\n',
        }
        assert {a,b}==expect,(a,b)
        body=body[:m.start()]+'                source_token=token\n                source_digest=None; roster=None\n'+body[m.end():]
        # Both sources publish the exact generation and digest. Only US has
        # the new complete roster consumer. Never manufacture a KR roster.
        original=('                    roster=dict(observed=candidate.observed_at.isoformat(),rows_sha256=candidate.rows_sha256,\n'
                  '                        rows=[[r.symbol,r.holding,r.orderable] for r in candidate.rows])')
        proposed=('                    if scope.market=="US":\n'
                  '                        roster=dict(observed=candidate.observed_at.isoformat(),rows_sha256=candidate.rows_sha256,\n'
                  '                            rows=[[r.symbol,r.holding,r.orderable] for r in candidate.rows])')
        body=exact_replace(body,original,proposed,path+" roster scope")
    elif path=="tests/compact_core_v4_db/run_isolated.py":
        expect={
            '    ("CC_V4_US_COVERAGE_REPLAY","test_us_prepared_protection_gate.py"),\n'
            '    ("CC_V4_US_BUY_QUOTE_REPLAY","test_us_prepared_buy_quote.py"),\n'
            '    ("CC_V4_US_BUY_RETIRE_REPLAY","test_us_prepared_buy_retirement.py"),\n'
            '    ("CC_V4_READY_HOLD_REPLAY","test_us_pb1_ready_hold_batch.py")) if os.getenv(flag)=="1"]\n',
            '    ("CC_V4_US_STALE_ENTRY_REPLAY","test_us_stale_entry_retirement.py")) if os.getenv(flag)=="1"]\n',
        }
        assert {a,b}==expect,(a,b)
        body=body[:m.start()]+(
            '    ("CC_V4_US_COVERAGE_REPLAY","test_us_prepared_protection_gate.py"),\n'
            '    ("CC_V4_US_BUY_QUOTE_REPLAY","test_us_prepared_buy_quote.py"),\n'
            '    ("CC_V4_US_BUY_RETIRE_REPLAY","test_us_prepared_buy_retirement.py"),\n'
            '    ("CC_V4_READY_HOLD_REPLAY","test_us_pb1_ready_hold_batch.py"),\n'
            '    ("CC_V4_US_STALE_ENTRY_REPLAY","test_us_stale_entry_retirement.py")) if os.getenv(flag)=="1"]\n'
        )+body[m.end():]
    elif path=="trader/compact_core_v4/us_prepared_session.py":
        # Exact observed additive conflict #822 read-only V2 observation
        # and #853 native ordinary roster admission; no source branch writes.
        observe=('    def observe_legacy_pb1_hard_stop(self,**inputs):\n'
                 '        """Read-only V2 carry input, separate from executable PB1 roster."""\n'
                 '        from .us_legacy_v2_observation import observe_legacy_hard_stop\n'
                 '        return observe_legacy_hard_stop(self,**inputs)\n')
        admission=('    def refresh_pb1_balance_source(self,*,read_balance,_owned_admission=None):\n'
                   '        if _owned_admission is None:\n'
                   '            return super().refresh_pb1_balance_source(read_balance=read_balance)\n'
                   '        from .us_new_holding_admission import refresh_owned_us_holdings\n'
                   '        if type(_owned_admission) is not tuple or len(_owned_admission)!=2:\n'
                   '            from .balance_poll import AccountCustodyRefreshResult\n'
                   '            return AccountCustodyRefreshResult("BALANCE_SESSION_FENCED")\n'
                   '        return refresh_owned_us_holdings(self,read_balance=read_balance,cadence=_owned_admission[0],owner=_owned_admission[1])\n')
        assert {a,b}=={observe,admission},(a,b)
        body=body[:m.start()]+observe+"\n"+admission+body[m.end():]
    elif path=="trader/compact_core_v4/native_quote_generation_fence.py":
        # #822 is read-only observer, #837 added stricter independent BUY
        # source reader. Complete pinned files differ only by this method.
        # Preserve it and the existing observer method (outside marker).
        method="    def read_current_bound_observation(self,symbol,**freshness):\n        \"\"\"Independent quote reader for the publisher already bound here.\"\"\"\n        with self._guard:\n            if self._bound is None:return None\n            gate,owner=self._bound\n            quote=gate.read_native_buy(owner,symbol,**freshness)\n            if quote is None or not gate.is_event_current(owner,quote.event):return None\n            return owner,quote\n\n"
        assert {a,b}=={method,""},(a,b)
        body=body[:m.start()]+method+body[m.end():]
    else:
        raise AssertionError("unexpected conflict; validation must stop, no automatic resolution: "+path)
    if conflict_parts(body) or "<<<<<<<" in body:
        raise AssertionError("unresolved marker in "+path)
    ast.parse(body,filename=path)
    p.write_text(body)
    git(root,"add","--",path)

def main():
    ap=argparse.ArgumentParser()
    ap.add_argument("root")
    ap.add_argument("baseline")
    ap.add_argument("heads",nargs="+")
    ap.add_argument("--raw",action="store_true")
    ap.add_argument("--report",required=True)
    args=ap.parse_args()
    root=pathlib.Path(args.root).resolve()
    # The workflow creates a fresh detached worktree under RUNNER_TEMP.
    assert git(root,"branch","--show-current").stdout.strip()=="", "never merge on any branch"
    assert git(root,"rev-parse","HEAD").stdout.strip()==args.baseline
    assert not git(root,"status","--porcelain").stdout.strip()
    results=[]
    for sha in args.heads:
        assert git(root,"cat-file","-t",sha).stdout.strip()=="commit"
        r=git(root,"-c","user.name=validation only","-c","user.email=validation@example.invalid","merge","--no-ff","--no-edit",sha,check=False)
        row={"head":sha,"raw_merge_rc":r.returncode,"raw_log":r.stdout}
        conflicts=git(root,"diff","--name-only","--diff-filter=U").stdout.splitlines()
        row["conflicts"]=conflicts
        print("V4_INCIDENT_EXACT_MERGE="+json.dumps(row),flush=True)
        results.append(row)
        if r.returncode:
            assert conflicts, "merge failed without known content conflict"
            if args.raw:
                pathlib.Path(args.report).write_text(json.dumps({"raw_merge_clean":False,"steps":results},indent=2))
                raise SystemExit(3)
            for path in conflicts:
                print("V4_INCIDENT_CONFLICT_CHUNKS="+json.dumps({
                    "path":path,"chunks":[m.group(0) for m in conflict_parts((root/path).read_text())]
                }),flush=True)
                resolve_validation_only(root,path)
            assert not git(root,"diff","--name-only","--diff-filter=U").stdout.strip()
            git(root,"-c","user.name=validation only","-c","user.email=validation@example.invalid",
                "commit","--no-edit")
    tree=git(root,"rev-parse","HEAD^{tree}").stdout.strip()
    diff=git(root,"diff","--check",args.baseline,"HEAD",check=False)
    print("V4_INCIDENT_DIFF_CHECK="+json.dumps(dict(rc=diff.returncode,output=diff.stdout)),flush=True)
    info={"baseline":args.baseline,"heads":args.heads,"steps":results,
          "raw_merge_clean":not any(x["conflicts"] for x in results),
          "proposed_validation_only_tree":tree,"head":git(root,"rev-parse","HEAD").stdout.strip(),
          "diff_check_rc":diff.returncode,"diff_check_output":diff.stdout}
    pathlib.Path(args.report).write_text(json.dumps(info,indent=2))
    print("V4_INCIDENT_UNION_TREE="+json.dumps(info),flush=True)
if __name__=="__main__":
    main()
