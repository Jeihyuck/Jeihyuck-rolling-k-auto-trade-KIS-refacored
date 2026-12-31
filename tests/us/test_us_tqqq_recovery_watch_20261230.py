"""Actual bounded recovery observer and session wake routing, broker-free."""
import ast
from copy import deepcopy
from datetime import datetime,timezone
import os
from pathlib import Path
import sys
from types import ModuleType,SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from trader.us.infinite import protection_runtime as runtime
from tests.us.test_us_tqqq_protection_evidence_20261230 import fixture, SCOPE


def raw_balance():
    rows=[{"ovrs_pdno":"TQQQ","ovrs_excg_cd":"NASD",
           "ovrs_cblc_qty":"9","ord_psbl_qty":"9","pchs_avg_pric":"50"}]
    return {"rt_cd":"0","balance_authoritative":True,"balance_complete":True,
            "failed_exchanges":{},"balance_conflicts":[],
            "queried_exchanges":["NASD","NYSE","AMEX"],
            "exchange_result_counts":{"NASD":1,"NYSE":0,"AMEX":0},
            "raw_by_exchange":{"NASD":{"rt_cd":"0","output1":rows},
                               "NYSE":{"rt_cd":"0","output1":[]},"AMEX":{"rt_cd":"0","output1":[]}},
            "output1":rows}


def mod(name,**values):
    m=ModuleType(name)
    m.__dict__.update(values)
    return m


class FakeReceiver:
    def __init__(self):self.payload=None;self.closed=False
    def poll(self,_):return self.payload is not None
    def recv(self):return self.payload
    def close(self):self.closed=True


class FakeProcess:
    def __init__(self,**kwargs):self.alive=False;self.killed=False
    def start(self):self.alive=True
    def is_alive(self):return self.alive
    def terminate(self):self.alive=False;self.killed=True
    def kill(self):self.terminate()
    def join(self,_):pass


class FakeContext:
    def __init__(self):self.receivers=[];self.children=[]
    def Pipe(self,**kwargs):
        r=FakeReceiver();s=FakeReceiver();self.receivers.append(r);return r,s
    def Process(self,**kwargs):
        p=FakeProcess(**kwargs);self.children.append(p);return p


class TestRecoveryWatch(unittest.TestCase):
    def test_explicit_native_sellable_not_normalized_fallback(self):
        raw=raw_balance()
        self.assertEqual(runtime._one_native_balance(raw,SCOPE)["positions"][0]["orderable_qty"],9)
        raw["output1"][0].pop("ord_psbl_qty")
        self.assertIsNone(runtime._one_native_balance(raw,SCOPE))
        raw=raw_balance();raw["output1"].append(deepcopy(raw["output1"][0]))
        self.assertIsNone(runtime._one_native_balance(raw,SCOPE))

    def test_actual_runtime_readonly_adapter(self):
        account={"env":"practice","account_digest":SCOPE["account_id"]}
        client=SimpleNamespace(get_us_balance=Mock(return_value=raw_balance()))
        quotes=Mock(return_value={("TQQQ","NASDAQ"):{"last":56,"received_at":1000,
            "source":"KIS_WEBSOCKET_COLLECTOR","collector_generation":"fixture"}})
        from trader.us.data_provider import normalize_us_balance
        modules={
            "trader.account_state":mod("trader.account_state",get_account_key=lambda **kw:"fixture-raw"),
            "trader.us.stop_policy_revision":mod("trader.us.stop_policy_revision",load_approved_revisions=lambda *a,**kw:{},scope_for_position=lambda p:("", "", ""),validated_revision=lambda p:{}),
            "trader.us.utils.session_guard":mod("trader.us.utils.session_guard",_child_fence_scope=lambda _:account),
            "trader.us.db.repos":mod("trader.us.db.repos",_us_execution_claim_scope=lambda:dict(SCOPE),_get_engine_or_none=lambda:"isolated"),
            "trader.us.market_calendar":mod("trader.us.market_calendar",now_ny=lambda:datetime(2026,12,29,15,tzinfo=timezone.utc),is_us_regular_market_open=lambda _:True),
            "trader.us.data_provider":mod("trader.us.data_provider",USDataProvider=lambda offline:SimpleNamespace(_get_client=lambda:client),normalize_us_balance=normalize_us_balance),
            "trader.marketdata.us_ws_collector":mod("trader.marketdata.us_ws_collector",get_quotes_many=quotes),
        }
        with patch.dict(sys.modules,modules), patch.dict(os.environ,{"KIS_ENV":"practice","WSL_RUN_MARKET":"US","US_SHARED_KIS_LIMITER_ENABLED":"1"}),patch.object(runtime,"read_native_cycle",return_value=fixture()["proof"]) as read,patch("trader.us.runner.recovery_pb1_hard_stop.read_pb1_native_roster",return_value={"scope":SCOPE,"positions":[],"fills":[],"pending":[]}),patch.object(runtime.time,"monotonic",return_value=10),patch.object(runtime.time,"time",return_value=1001):
            decision=runtime._runtime_observe("2026-12-29",account)
        self.assertEqual(decision["decision"],"SELL_SIGNAL")
        self.assertEqual(decision["proposed_qty"],9)
        self.assertFalse(decision["order_authorized"])
        client.get_us_balance.assert_called_once_with(force_refresh=True)
        read.assert_called_once()
        quotes.assert_called_once_with([("TQQQ","NASDAQ")],env="practice",max_age_sec=5,timeout_sec=.2)

    def test_deadline_late_payload_discard_and_gap(self):
        clock=[0.];ctx=FakeContext();watch=runtime.TqqqRecoveryWatch(
            trade_date="2026-12-29",admitted_scope={"env":"practice"},context=ctx,clock=lambda:clock[0])
        watch.poll()
        self.assertEqual(len(ctx.children),1)
        clock[0]=20
        ctx.receivers[0].payload={"status":"VALID_EVALUATION","decision":"SELL_SIGNAL",
            "strategy_owner":"TQQQ_INFINITE","order_authorized":False,"evaluated_mono":10,"wake_requested":True}
        self.assertIsNone(watch.poll())
        self.assertTrue(ctx.children[0].killed)
        self.assertEqual(watch.report()["status"],"UNKNOWN_INPUT")
        clock[0]=45;watch.poll()
        self.assertEqual(len(ctx.children),2)
        clock[0]=46;ctx.receivers[1].payload={"status":"VALID_EVALUATION","decision":"HOLD",
            "strategy_owner":"TQQQ_INFINITE","order_authorized":False,"evaluated_mono":46}
        self.assertEqual(watch.poll()["decision"],"HOLD")
        clock[0]=107
        self.assertEqual(watch.report()["status"],"VIOLATION")
        watch.close()
        self.assertEqual(len(watch.report()["history"]),1)
        clock[0]=999;watch.poll(enabled=False)
        self.assertEqual(watch.report()["read_attempts"],2)

    def test_actual_session_adapter_only_verified_wake(self):
        path=Path(__file__).resolve().parents[2]/"trader/us/runner/trade_session_runner.py"
        source=path.read_text()
        tree=ast.parse(source)
        node=next(n for n in ast.walk(tree) if isinstance(n,ast.FunctionDef) and n.name=="_poll_tqqq_recovery")
        # Execute the actual nested production helper in a broker-free scope.
        import textwrap
        harness="def build(watch):\n    _cadence=True\n    _tqqq_recovery_watch=watch\n    _tqqq_recovery_wake_pending=False\n    trade_date='2026-12-29'\n    session_account_scope={}\n"
        harness+=textwrap.indent(ast.unparse(node),"    ")+"\n    return _poll_tqqq_recovery\n"
        namespace={"logger":Mock()}
        exec(harness,namespace)
        watch=Mock();wake=namespace["build"](watch)
        watch.poll.return_value={"decision":"SELL_SIGNAL","wake_requested":True,"order_authorized":False}
        # Paused writer: retain only a read-only hint, no order/canonical wake.
        self.assertIsNone(wake(enabled=True,allow_wake=False))
        watch.poll.return_value=None
        self.assertEqual(wake(enabled=True,allow_wake=True),{"kind":"tqqq_readonly_recheck"})
        self.assertIsNone(wake(enabled=True,allow_wake=True))
        watch.poll.return_value={"pb1_protection":{"scope":"PB1_HARD_STOP_ONLY","order_authorized":False,"wake_requested":True}}
        self.assertIsNone(wake(enabled=True,allow_wake=False))
        watch.poll.return_value=None
        self.assertEqual(wake(enabled=True,allow_wake=True),{"kind":"tqqq_readonly_recheck"})
        self.assertIn("if _cadence is not None and _verified_legacy_protection():",source)
        self.assertIn("action=VERIFIED_LEGACY_SELL_RECHECK",source)
        self.assertIsNone(wake(enabled=False,allow_wake=False))

if __name__=="__main__":unittest.main()
