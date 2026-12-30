"""Exact source-gate replay: not a simulated order authorization."""
import ast
import logging
import importlib.util
import os
from pathlib import Path
import unittest
from unittest.mock import patch
from trader.kr.nontrading_eval_scope import scoped_nontrading_eval_mode

FLAG="NONTRADING_EVAL_MODE"
ROOT=Path(__file__).resolve().parents[2]
# Load the pure production env helpers without unrelated trader.utils package dependencies.
_spec=importlib.util.spec_from_file_location("pb1_scope_env", ROOT/"trader/utils/env.py")
_env=importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_env)
parse_bool_any, env_bool = _env.parse_bool_any, _env.env_bool


def source_replay(preflight=lambda:True):
    tree=ast.parse((ROOT/"trader/pb1_runner.py").read_text(encoding="utf-8"))
    run=next(n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name=="run_once")
    helpers=[next(n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name==name)
        for name in ("_env_bool_any","_is_nontrading_eval_mode","_handle_balance_unknown_precheck")]
    g=dict(os=os,parse_bool_any=parse_bool_any,env_bool=env_bool,logger=logging.getLogger(__name__),
        BALANCE_STATE_UNKNOWN="UNKNOWN",_resolve_session_kind=lambda:"am")
    exec(compile(ast.Module(body=helpers,type_ignores=[]),"<production-helper>","exec"),g)
    assign=next(n for n in ast.walk(run) if isinstance(n,ast.Assign)
        and any(isinstance(t,ast.Name) and t.id=="nontrading_eval_mode" for t in n.targets))
    write=next(n for n in ast.walk(run) if isinstance(n,ast.If)
        and ast.unparse(n.test)=="nontrading_eval_mode" and "os.environ" in ast.unparse(n))
    early=next(n.test for n in ast.walk(run) if isinstance(n,ast.If)
        and "KR_PROTECTIVE_SELL_RECONCILE_HANDOFF" in ast.unparse(n.test))
    full=next(n.test for n in ast.walk(run) if isinstance(n,ast.If)
        and ast.unparse(n.test)=="kis and (not nontrading_eval_mode) and (not deferred_full_reconcile)")
    publish=compile(ast.Module(body=[assign,write],type_ignores=[]),"<mode>","exec")
    early=compile(ast.Expression(body=early),"<preflight>","eval")
    full=compile(ast.Expression(body=full),"<full reconcile>","eval")
    def tick(order_allowed,balance_state="OK",mode="LIVE",force_block=False,error=None):
        state=dict(trading_day=True,mode=mode,compute_only_flags={"force_block_live":force_block},
            order_allowed=order_allowed,kis=object(),deferred_full_reconcile=False)
        exec(publish,g,state)
        trace=[("mode",state["nontrading_eval_mode"],os.environ.get(FLAG))]
        if error is not None:raise error
        if eval(early,g,state):
            trace.append("native_preflight")
            state["deferred_full_reconcile"]=bool(preflight())
        if eval(full,g,state):trace.append("full_pre_reconcile")
        proceed,*_,result=g["_handle_balance_unknown_precheck"](balance_state=balance_state,
            require_balance_for_entry=True,allow_compute_without_kis=False,order_allowed=order_allowed,
            entry_block_reason=None)
        trace.append("engine_boundary" if proceed else result)
        return trace
    # The historical source has no decorator; same replay then fails.
    return scoped_nontrading_eval_mode(tick) if any(
        ast.unparse(x)=="scoped_nontrading_eval_mode" for x in run.decorator_list) else tick


class NontradingEvalScope(unittest.TestCase):
    def setUp(self):
        p=patch.dict(os.environ,{"KR_PROTECTIVE_SELL_RECONCILE_HANDOFF":"1",
            "KR_BALANCE_FAIL_SOFT_ACTIVE":"0","EXIT_ALLOWED":"0","ENTRY_ALLOWED":"0"})
        p.start();self.addCleanup(p.stop);os.environ.pop(FLAG,None)

    def test_am_safe_mode_unknown_then_authoritative_balance_recovery(self):
        calls=[]
        run=source_replay(lambda:calls.append(1) or True)
        self.assertEqual(("mode",True,"1"),run(False)[0])
        self.assertNotIn(FLAG,os.environ)
        unknown=run(False,"UNKNOWN")
        self.assertEqual("DEGRADED_BALANCE_UNKNOWN",unknown[-1])
        self.assertNotIn("native_preflight",unknown)
        self.assertEqual([("mode",False,None),"native_preflight","engine_boundary"],run(True))
        self.assertEqual([1],calls)

    def test_pm_two_skips_unresolved_recovery_requires_full_reconcile(self):
        calls=[]
        run=source_replay(lambda:calls.append(1) or False)
        run(False);run(True)
        for _ in range(2):
            self.assertEqual("DEGRADED_BALANCE_UNKNOWN",run(False,"UNKNOWN")[-1])
        self.assertEqual([("mode",False,None),"native_preflight","full_pre_reconcile","engine_boundary"],run(True))
        self.assertEqual([1,1],calls)

    def test_explicit_true_false_are_preserved(self):
        run=source_replay()
        for raw in ("1","yes","TRUE"," on "):
            os.environ[FLAG]=raw
            self.assertEqual(("mode",True,raw),run(True)[0])
            self.assertNotIn("native_preflight",run(True))
            self.assertEqual(raw,os.environ[FLAG])
        for raw in ("0","false","no",""):
            os.environ[FLAG]=raw
            self.assertEqual(("mode",True,"1"),run(False)[0])
            self.assertEqual(raw,os.environ[FLAG])
            self.assertIn("native_preflight",run(True))

    def test_timeout_signal_exception_restore(self):
        run=source_replay()
        for raw in (None,"0","yes"):
            for exc in (TimeoutError("deadline"),SystemExit("SIGTERM"),KeyboardInterrupt(),
                        RuntimeError("DB failure")):
                if raw is None:os.environ.pop(FLAG,None)
                else:os.environ[FLAG]=raw
                with self.assertRaises(type(exc)):run(False,error=exc)
                self.assertEqual(raw,os.environ.get(FLAG))
                self.assertEqual(raw!="yes","native_preflight" in run(True))

    def test_diag_or_force_block_not_latched(self):
        run=source_replay()
        self.assertEqual(("mode",True,"1"),run(True,mode="DIAG")[0])
        self.assertNotIn(FLAG,os.environ)
        self.assertEqual(("mode",True,"1"),run(True,force_block=True)[0])
        self.assertNotIn(FLAG,os.environ)
        self.assertIn("native_preflight",run(True))

if __name__=="__main__":unittest.main()

