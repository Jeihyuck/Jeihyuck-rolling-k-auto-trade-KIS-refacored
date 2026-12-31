"""Detached validation-only prototype; never applied to operating branch."""
from pathlib import Path
import hashlib,json,sys
root=Path(sys.argv[1]);assert root.name=="u1231-ready-proposed"
changes={}
def edit(name,pairs):
    path=root/name;old=path.read_text();new=old
    for a,b in pairs:
        assert new.count(a)==1,(name,a,new.count(a))
        new=new.replace(a,b)
    compile(new,name,"exec");path.write_text(new)
    changes[name]=[hashlib.sha256(old.encode()).hexdigest(),hashlib.sha256(new.encode()).hexdigest()]
edit("trader/us/runner/protection_coverage.py",[
    ('"max_confirmed_gap_sec": self.max_confirmed_gap_sec,\n                "active_count":len(self._active)',
     '"max_confirmed_gap_sec": self.max_confirmed_gap_sec,\n                "current_max_gap_sec": max(current.values(),default=0.0),\n                "active_count":len(self._active)')])
edit("trader/us/runner/protection_health_watch.py",[
    ("from __future__ import annotations","from __future__ import annotations\nimport math"),
    ("    def needs_observer(self, worker, probe):","    @staticmethod\n    def current_coverage_due(coverage):\n        if not isinstance(coverage,dict):return False\n        active=coverage.get('active_count',0)\n        gap=coverage.get('current_max_gap_sec')\n        unknown=coverage.get('unknown_input_gap_sec')\n        def due(value):\n            return isinstance(value,(float,int)) and not isinstance(value,bool) and math.isfinite(value) and value>=30.\n        return bool((type(active) is int and active>0 and due(gap)) or (coverage.get('status')=='UNKNOWN_INPUT' and due(unknown)))\n\n    def needs_observer(self, worker, probe):")])
edit("trader/us/runner/trade_session_runner.py",[
    ("def _poll_tqqq_recovery(*, enabled, allow_wake=False):","def _poll_tqqq_recovery(*, enabled, allow_wake=False, active_gap=False):"),
    ("trade_date=trade_date,admitted_scope=session_account_scope)\n                    if _tqqq_recovery_watch is None:",'trade_date=trade_date,admitted_scope=session_account_scope,\n                            **({"interval":35.,"timeout":15.} if active_gap else {}))\n                    if _tqqq_recovery_watch is None:'),
    ("                            _check_coverage()\n                            need_readonly = _verified_legacy_protection()","                            current_coverage = _check_coverage()\n                            active_gap = False\n                            need_readonly = _verified_legacy_protection()"),
    ("                                need_readonly = need_readonly or _running_health_watch.needs_observer(\n                                    _shadow_reconcile_child,_probe_running_writer)","                                active_gap = _running_health_watch.current_coverage_due(current_coverage)\n                                writer_unverified = _running_health_watch.needs_observer(_shadow_reconcile_child,_probe_running_writer)\n                                need_readonly = need_readonly or writer_unverified or active_gap"),
    ("                                _poll_tqqq_recovery(enabled=need_readonly,allow_wake=False)","                                _poll_tqqq_recovery(enabled=need_readonly,allow_wake=False,active_gap=active_gap)")])
print("US_READY_GAP_PROTOTYPE_PATCH="+json.dumps(changes,sort_keys=True))
