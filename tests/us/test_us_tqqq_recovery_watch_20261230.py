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


def strict_native_test_quote(symbol,price,when,*,generation,connection,receive):
    from datetime import datetime,timezone
    from zoneinfo import ZoneInfo
    from trader.marketdata.us_native_trade_clock import native_us_trade_clock
    utc=datetime.fromtimestamp(when,timezone.utc)
    ny=utc.astimezone(ZoneInfo("America/New_York"));kst=utc.astimezone(ZoneInfo("Asia/Seoul"))
    proof=native_us_trade_clock(exchange="NASDAQ",local_day=ny.strftime("%Y%m%d"),
        local_time=ny.strftime("%H%M%S"),kst_day=kst.strftime("%Y%m%d"),kst_time=kst.strftime("%H%M%S"))
    return dict(proof,market="US",symbol=symbol,exchange="NASDAQ",source="KIS_WEBSOCKET_COLLECTOR",
         source_identity="KIS_WS_PARSED_SYMBOL",quality="fresh",last=price,bid=price-.01,ask=price+.01,
         collector_generation=generation,ws_connection_generation=connection,received_at=receive)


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
        quotes=Mock(return_value={("TQQQ","NASDAQ"):strict_native_test_quote("TQQQ",56,1000,generation="fixture",connection="w",receive=1000)})
        from trader.marketdata.us_native_trade_clock import proven_native_us_collector_quote
        from trader.us.infinite.protection_runtime import observe_tqqq_protection
        clock=[1001.]
        def wallclock():
            clock[0]+=.01
            return clock[0]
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
        with patch.dict(sys.modules,modules), patch.dict(os.environ,{"KIS_ENV":"practice","WSL_RUN_MARKET":"US","US_SHARED_KIS_LIMITER_ENABLED":"1"}),patch.object(runtime,"read_native_cycle",return_value=fixture()["proof"]) as read,patch("trader.us.runner.recovery_pb1_hard_stop.read_pb1_native_roster",return_value={"scope":SCOPE,"positions":[],"fills":[],"pending":[]}),patch.object(runtime.time,"monotonic",return_value=10),patch.object(runtime.time,"time",side_effect=wallclock),patch("trader.marketdata.us_native_trade_clock.proven_native_us_collector_quote",wraps=proven_native_us_collector_quote) as checked,patch.object(runtime,"observe_tqqq_protection",wraps=observe_tqqq_protection) as evaluated:
            decision=runtime._runtime_observe("2026-12-29",account)
        self.assertEqual(checked.call_args.kwargs["now_epoch"],evaluated.call_args.kwargs["now_epoch"])
        self.assertEqual(decision["decision"],"SELL_SIGNAL")
        self.assertEqual(decision["proposed_qty"],9)
        self.assertFalse(decision["order_authorized"])
        client.get_us_balance.assert_called_once_with(force_refresh=True)
        read.assert_called_once()
        quotes.assert_called_once_with([("TQQQ","NASDAQ")],env="practice",max_age_sec=5,timeout_sec=.2,require_native_clock=True)

    def test_existing_watcher_tightens_without_restart_or_late_overlap(self):
        clock=[0.];ctx=FakeContext()
        watch=runtime.TqqqRecoveryWatch(trade_date="2026-12-29",admitted_scope={"env":"practice"},context=ctx,clock=lambda:clock[0])
        watch.poll(enabled=True)
        self.assertEqual((watch.starts,watch.interval,watch.timeout,watch.next_due),(1,45.,20.,45.))
        old=watch.child
        clock[0]=16.;watch.configure_gap_mode(True)
        self.assertEqual((watch.interval,watch.timeout,watch.next_due),(35.,15.,35.))
        watch.poll(enabled=True)
        self.assertFalse(old.is_alive());self.assertIsNone(watch.child);self.assertEqual(watch.starts,1)
        clock[0]=34.;watch.poll(enabled=True);self.assertEqual(watch.starts,1)
        clock[0]=35.;watch.poll(enabled=True);self.assertEqual(watch.starts,2)
        watch.configure_gap_mode(False);self.assertEqual(watch.timeout,15.)
        watch.close();watch.configure_gap_mode(False)
        self.assertEqual((watch.interval,watch.timeout),(45.,20.))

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


class ReadonlyAMPMHandoff(unittest.TestCase):
    @staticmethod
    def result(at):
        return {"status":"VALID_EVALUATION","strategy_owner":"TQQQ_INFINITE",
            "decision":"HOLD","evaluated_mono":at,"order_authorized":False,
            "native_all_venues_complete":True,"native_tqqq_held":True,
            "native_standard_held_count":9,"native_standard_empty_and_db_empty":False,
            "pb1_protection":{"scope":"PB1_HARD_STOP_ONLY","full_protection":"NOT_ASSESSED",
                "status":"HARD_STOP_ONLY_EVALUATED","roster_authoritative":True,
                "roster_symbols":[f"PB{i}" for i in range(9)],"unknown_symbols":[],
                "order_authorized":False,
                "rows":[{"symbol":f"PB{i}","evaluated_mono":at,"decision":"NO_HARD_STOP_SIGNAL",
                         "order_authorized":False} for i in range(9)]}}

    def test_window_and_hard_only_never_full_protection(self):
        from datetime import time as dt_time
        from zoneinfo import ZoneInfo
        from trader.us.runner import protection_readonly_handoff as h
        at=datetime(2026,12,30,12,49,20,tzinfo=ZoneInfo("America/New_York"))
        window=h.handoff_window(at,"2026-12-30",regular_close=dt_time(16))
        self.assertEqual(window[1].time(),dt_time(13,5))
        self.assertIsNone(h.handoff_window(at,"2026-12-30",regular_close=dt_time(13)))
        self.assertIsNone(h.handoff_window(at,"2026-12-29",regular_close=dt_time(16)))
        r=h.summarize_observation(self.result(10),11)
        self.assertTrue(r["pb1_hard_only_complete"])
        self.assertTrue(r["tqqq_readonly_valid"])
        self.assertEqual(r["full_protection"],"NOT_ASSESSED")
        self.assertFalse(r["order_authorized"])
        self.assertFalse(h.summarize_observation(self.result(10),71)["pb1_hard_only_complete"])
        partial=self.result(10);partial["pb1_protection"]["rows"].pop()
        self.assertFalse(h.summarize_observation(partial,11)["pb1_hard_only_complete"])
        bad=self.result(10);bad["pb1_protection"]["rows"][0]["order_authorized"]=True
        self.assertFalse(h.summarize_observation(bad,11)["pb1_hard_only_complete"])
        self.assertEqual(h._readonly_env({"US_KIS_ORDER_ALLOWED":"1"})["US_KIS_ORDER_ALLOWED"],"0")

    def test_exact_ack_rejects_other_scope_boot_token_and_clock(self):
        from trader.us.runner import protection_readonly_handoff as h
        scope={"env":"practice","account_digest":"a"*64}
        params=dict(scope=scope,trade_date="2026-12-30",sha="f"*40,
                    boot="boot",token="token",started=10,now=20)
        ack={"scope":scope,"trade_date":"2026-12-30","code_sha":"f"*40,
             "boot_id":"boot","token":"token","acknowledged_mono":19,
             "native_pm_current_proven":True,"order_authorized":False}
        self.assertTrue(h._exact_ack(ack,**params))
        for key,value in (("scope",{"env":"practice","account_digest":"b"*64}),
                          ("token","other"),("boot_id","other"),("code_sha","e"*40),
                          ("acknowledged_mono",21),("native_pm_current_proven",False),
                          ("order_authorized",True)):
            self.assertFalse(h._exact_ack({**ack,key:value},**params))

    def test_detached_reader_launch_scope_and_no_second_process(self):
        from datetime import time as dt_time
        from zoneinfo import ZoneInfo
        import tempfile
        from trader.us.runner import protection_readonly_handoff as h
        scope={"env":"practice","account_digest":"a"*64}
        sha="f"*40;day="2026-12-30"
        at=datetime(2026,12,30,12,49,20,tzinfo=ZoneInfo("America/New_York"))
        with tempfile.TemporaryDirectory() as directory, \
             patch("trader.us.market_calendar.now_ny",return_value=at), \
             patch("trader.us.market_calendar.is_us_trading_day",return_value=True), \
             patch("trader.us.market_calendar.regular_close_time_for_date",return_value=dt_time(16)), \
             patch.object(h,"_pinned_head",return_value=True), \
             patch.dict(os.environ,{"KIS_ENV":"practice","WSL_RUN_MARKET":"US",
                                    "US_SHARED_KIS_LIMITER_ENABLED":"1","US_READONLY_HANDOFF_ENABLED":"1"}), \
             patch.object(h,"inspect_handoff",return_value={"status":"READONLY_HANDOFF_UNVERIFIED"}) as inspect, \
             patch.object(h.subprocess,"Popen") as spawn:
            h.start_am_handoff(directory,scope,day,sha,wait_sec=0)
            spawn.assert_called_once()
            kwargs=spawn.call_args.kwargs
            self.assertTrue(kwargs["start_new_session"])
            for key,value in (("US_KIS_ORDER_ALLOWED","0"),("US_ORDER_ARMED","0"),("US_STAGE4_WRITER_AUTHORIZED","0"),
                              ("US_LIVE_TRADING_ENABLED","0"),("ALLOW_REAL_ORDER","0"),("DRY_RUN","1")):
                self.assertEqual(kwargs["env"][key],value)
            self.assertIn("--account-digest",spawn.call_args.args[0])
            inspect.return_value={"status":"READONLY_PARTIAL"}
            h.start_am_handoff(directory,scope,day,sha,wait_sec=0)
            spawn.assert_called_once()

    def test_existing_lock_prevents_second_reader_and_cap_reaps(self):
        import fcntl
        import tempfile
        from datetime import timedelta,time as dt_time
        from zoneinfo import ZoneInfo
        from trader.us.runner import protection_readonly_handoff as h
        from trader.us.infinite import protection_runtime as rt
        scope={"env":"practice","account_digest":"a"*64};sha="f"*40;day="2026-12-30"
        initial=datetime(2026,12,30,12,49,20,tzinfo=ZoneInfo("America/New_York"))
        clock=[100.0];opened=[];actual=self
        class FakeWatch:
            def __init__(self,**kwargs):
                opened.append(self)
                self.next_due=clock[0];self.child=None;self.starts=0;self.last_result=None
                self.closed=False
            def poll(self,*,enabled=True):
                if clock[0]>=self.next_due:
                    self.starts+=1;self.last_result=actual.result(clock[0]);self.next_due=clock[0]+35
            def close(self):
                self.closed=True;self.child=None
                return {"max_observed_gap_sec":35,"pb1_hard_stop_recovery":{"max_observed_gap_sec":35}}
        def now_ny():
            return initial+timedelta(seconds=clock[0]-100)
        def sleep(seconds):
            clock[0]+=seconds
        with tempfile.TemporaryDirectory() as directory, \
             patch("trader.us.market_calendar.now_ny",side_effect=now_ny), \
             patch("trader.us.market_calendar.is_us_trading_day",return_value=True), \
             patch("trader.us.market_calendar.regular_close_time_for_date",return_value=dt_time(16)), \
             patch("trader.us.utils.session_guard._child_fence_scope",return_value=scope), \
             patch.object(h,"_read_only_armed",return_value=True), \
             patch.object(h,"_pinned_head",return_value=True), \
             patch.object(rt,"TqqqRecoveryWatch",FakeWatch), \
             patch.object(h.time,"monotonic",side_effect=lambda:clock[0]), \
             patch.object(h.time,"sleep",side_effect=sleep):
            path,_,lock=h._paths(directory,scope)
            with open(lock,"a+") as fd:
                fcntl.flock(fd,fcntl.LOCK_EX|fcntl.LOCK_NB)
                self.assertEqual(h.worker(directory,scope,day,sha,"other"),0)
                self.assertEqual(opened,[])  # No second native reader/worker.
            self.assertEqual(h.worker(directory,scope,day,sha,"cap"),0)
            self.assertEqual(len(opened),1)
            self.assertTrue(opened[0].closed)
            state=h._read(path)
            self.assertEqual(state["state"],"STOPPED")
            self.assertEqual(state["stop_reason"],"CAP_CLEANUP_RESERVE")
            self.assertLess(clock[0]-100,940)  # 13:05 hard cap never extended.

    def test_actual_worker_lifetime_over_virtual_730_second_am_pm_gap(self):
        from datetime import timedelta,time as dt_time
        from pathlib import Path
        from zoneinfo import ZoneInfo
        import tempfile
        from trader.us.runner import protection_readonly_handoff as h
        from trader.us.infinite import protection_runtime as rt
        scope={"env":"practice","account_digest":"a"*64}
        sha="f"*40;day="2026-12-30"
        initial=datetime(2026,12,30,12,49,20,tzinfo=ZoneInfo("America/New_York"))
        clock=[100.0];done=[];actual=self
        class FakeWatch:
            def __init__(self, **kwargs):
                self.next_due=clock[0];self.child=None;self.last_result=None;self.starts=0
            def poll(self,*,enabled=True):
                if enabled and clock[0]>=self.next_due:
                    self.starts+=1
                    self.last_result=actual.result(clock[0])
                    self.next_due=clock[0]+35.0
                return self.last_result
            def close(self):
                self.child=None
                return {"pb1_hard_stop_recovery":{"max_observed_gap_sec":35.0},
                        "max_observed_gap_sec":35.0}
        def now_ny():
            return initial+timedelta(seconds=clock[0]-100)
        with tempfile.TemporaryDirectory() as directory:
            def sleep(seconds):
                clock[0]+=seconds
                if clock[0]>=830 and not done:
                    # Actual PM source must be separately qualified. A PM
                    # heartbeat/old handoff alone never stops the reader.
                    self.assertEqual(h.acknowledge_pm(directory,scope,day,sha,
                                     native_current_proven=False)["status"],"PM_CURRENT_PROOF_PENDING")
                    reply=h.acknowledge_pm(directory,scope,day,sha,native_current_proven=True)
                    self.assertEqual(reply["status"],"PM_TAKEOVER_ACKNOWLEDGED")
                    done.append(clock[0])
            with patch("trader.us.market_calendar.now_ny",side_effect=now_ny), \
                 patch("trader.us.market_calendar.is_us_trading_day",return_value=True), \
                 patch("trader.us.market_calendar.regular_close_time_for_date",return_value=dt_time(16)), \
                 patch("trader.us.utils.session_guard._child_fence_scope",return_value=scope), \
                 patch.object(h,"_read_only_armed",return_value=True), \
                 patch.object(h,"_pinned_head",return_value=True), \
                 patch.object(rt,"TqqqRecoveryWatch",FakeWatch), \
                 patch.object(h.time,"monotonic",side_effect=lambda:clock[0]), \
                 patch.object(h.time,"sleep",side_effect=sleep):
                self.assertEqual(h.worker(directory,scope,day,sha,"token"),0)
            path,_,_=h._paths(directory,scope)
            state=h._read(path)
            self.assertEqual(state["state"],"STOPPED")
            self.assertEqual(state["stop_reason"],"PM_CURRENT_PROOF_ACKNOWLEDGED")
            self.assertFalse(state["order_authorized"])
            self.assertEqual(state["full_protection"],"NOT_ASSESSED")
            self.assertGreaterEqual(state["read_attempts"],21)
            self.assertLess(clock[0]-100,731)
            self.assertEqual(state["max_pb1_hard_only_gap_sec"],35.0)

if __name__=="__main__":unittest.main()
