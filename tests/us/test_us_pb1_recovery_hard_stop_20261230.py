"""Exact native PB1 hard-stop scope and shared canonical pure decision."""
from copy import deepcopy
from datetime import date,datetime,timezone
from hashlib import sha256
from pathlib import Path
from types import ModuleType
from unittest.mock import Mock,patch
import ast
import os
import sys
import unittest

from trader.us.entry_exit_contract import build_us_entry_exit_contract, contract_exit_config
from trader.us.runner.recovery_pb1_hard_stop import native_standard_holdings, observe_pb1_hard_stop, read_pb1_native_roster
from trader.us.pb1.protective_stop_threshold import hard_stop_reached

DAY=date(2026,12,29)
RAW="fixture-practice-account"
ACCOUNT=sha256(RAW.encode()).hexdigest()
SCOPE={"env":"practice","market":"US","account_id":ACCOUNT,"trading_epoch_id":"e"}
ENV={"KIS_ENV":"practice","US_SWING_EXIT_MODE":"V3_ACTIVE_PRACTICE","US_SWING_V3_DEPLOY_APPROVED":"1",
     "US_HARD_STOP_PCT":"0.06","WSL_RUN_MARKET":""}


def fixture():
    with patch.dict(os.environ,ENV):
        contract=build_us_entry_exit_contract({"symbol":"ABC","strategy_owner":"US_STANDARD",
            "position_action":"NEW_POSITION_BUY","book":"SWING_BOOK","horizon":"SWING_CARRY"})
    pm={"strategy_owner":"US_STANDARD","position_lifecycle_id":"c","lineage_identity_status":"VERIFIED_ORIGINAL_KIS_BUY",
        "entry_exit_contract":contract,"entry_exit_contract_sha256":contract["sha256"]}
    pos={"symbol":"ABC","qty":10,"avg_cost":100,"trading_epoch_id":"e","account_id":ACCOUNT,
         "position_cycle_id":"c","portfolio_epoch_id":"p","meta":pm}
    fm={"fill_evidence_type":"KIS_ORDER_CUMULATIVE_ACTUAL","is_synthetic":False,"entry_exit_contract":contract}
    fill=dict(symbol="ABC",position_cycle_id="c",portfolio_epoch_id="p",trade_date=DAY,side="BUY",
        qty=10,price_usd=100,fill_id="f",fill_key="k",fill_account=ACCOUNT,fill_no="0001",fill_meta=fm,
        intent_key="k",intent_account=ACCOUNT,intent_meta={"entry_exit_contract":contract},
        intent_day=DAY,intent_cycle="c",intent_portfolio="p",
        order_key="k",order_no="1",order_day=DAY,qty_requested=10,qty_filled=10,order_status="FILLED",
        order_env="practice",dry_run=False,order_cycle="c",order_portfolio="p",order_account=ACCOUNT,
        attempt_id="a",authoritative=True,attempt_state="FILLED",cumulative_filled_qty=10,
        action_key="cl",claim_env="practice",claim_market="US",claim_account=ACCOUNT,claim_epoch="e",
        claim_owner="US_STANDARD",claim_lifecycle="c",claim_cycle="c",claim_portfolio="p",
        claim_day=DAY,action_state="SATISFIED")
    raw={"rt_cd":"0","balance_complete":True,"balance_authoritative":True,
        "output1":[{"ovrs_pdno":"ABC","ovrs_excg_cd":"NASD","ovrs_cblc_qty":"10",
                    "ord_psbl_qty":"8","pchs_avg_pric":"100"}]}
    native=native_standard_holdings(raw);quotes={("ABC","NASDAQ"):{"last":94,"received_at":1000,
        "source":"KIS_WEBSOCKET_COLLECTOR","collector_generation":"g"}}
    proof={"scope":SCOPE,"positions":[pos],"fills":[fill],"pending":[]}
    return dict(proof=proof,native_roster=native,scope=SCOPE,raw_account=RAW,quotes=quotes,
                balance_observed_mono=10,now_mono=11,now_epoch=1001,revision_reader=lambda _:{})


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


class HardRecovery(unittest.TestCase):
    def test_canonical_exact_boundary_qty_and_readonly_no_ledger(self):
        args=fixture();before=deepcopy(args["proof"])
        source=Path(__file__).resolve().parents[2]/"trader/us/pb1/us_exit_engine.py"
        fn=next(n for n in ast.parse(source.read_text()).body if isinstance(n,ast.FunctionDef) and n.name=="evaluate_exit")
        ledger=Mock();record=ModuleType("trader.us.protective_stop_obligation");record.record_confirmed_stop=ledger
        namespace={"_reload_env":lambda:contract_exit_config(args["proof"]["positions"][0]),
            "os":os,"logger":Mock(),"datetime":datetime,"timezone":timezone,
            "EXIT_HARD_STOP_LOSS":"hard_stop_loss",
            "_make_exit_intent":lambda **kw:kw}
        exec(compile(ast.Module(body=[fn],type_ignores=[]),str(source),"exec"),namespace)
        canonical={**args["proof"]["positions"][0], "entry_price":100,"orderable_qty":8,
                   "strategy_owner":"US_STANDARD","position_lifecycle_id":"c"}
        with patch.dict(os.environ,ENV),patch.dict(sys.modules,{"trader.us.protective_stop_obligation":record}):
            observed=observe_pb1_hard_stop(**args)
            self.assertEqual(observed["rows"][0]["decision"],"HARD_STOP_SIGNAL")
            self.assertEqual(observed["rows"][0]["proposed_qty"],8)
            ledger.assert_not_called()
            actual=namespace["evaluate_exit"](canonical,94,datetime(2026,12,29,15,tzinfo=timezone.utc),include_trend_time=False)
            self.assertEqual(actual["qty"],8);self.assertEqual(actual["exit_type"],"hard_stop_loss")
            ledger.assert_called_once()
        self.assertEqual(args["proof"],before)
        self.assertEqual(observed["full_protection"],"NOT_ASSESSED")
        self.assertFalse(observed["order_authorized"])
        args["quotes"][("ABC","NASDAQ")]["last"]=94.01
        self.assertFalse(observe_pb1_hard_stop(**args)["wake_requested"])

    def test_legacy_pending_stale_unknown_stay_separate(self):
        for mutation in (
            lambda a:a["proof"]["positions"][0].update(position_cycle_id=None),
            lambda a:a["proof"]["fills"][0].update(authoritative=False),
            lambda a:a["proof"]["fills"][0]["fill_meta"].update(entry_exit_contract={}),
            lambda a:a["proof"]["fills"].append(deepcopy(a["proof"]["fills"][0])),
            lambda a:a["proof"]["fills"][0].update(claim_account="foreign"),
            lambda a:a["proof"]["positions"][0].update(qty=9),
            lambda a:a["quotes"][("ABC","NASDAQ")].update(received_at=990),
        ):
            args=fixture();mutation(args)
            r=observe_pb1_hard_stop(**args)
            self.assertEqual(r["status"],"UNKNOWN_INPUT");self.assertFalse(r["wake_requested"])
        args=fixture();args["proof"]["pending"]=["ABC"]
        r=observe_pb1_hard_stop(**args)
        self.assertEqual(r["rows"][0]["order_state"],"PENDING_OR_UNVERIFIED")
        self.assertEqual(r["rows"][0]["decision"],"HARD_STOP_SIGNAL")
        self.assertFalse(r["order_authorized"])

    def test_exact_approved_revision_not_old_or_forged_contract(self):
        args=fixture()
        with patch.dict(os.environ,ENV|{"US_HARD_STOP_PCT":"0.08"}):
            contract=build_us_entry_exit_contract({"symbol":"ABC","strategy_owner":"US_STANDARD",
                "position_action":"NEW_POSITION_BUY","book":"SWING_BOOK","horizon":"SWING_CARRY"})
        pos=args["proof"]["positions"][0]
        pos["meta"].update(entry_exit_contract=contract,entry_exit_contract_sha256=contract["sha256"])
        fill=args["proof"]["fills"][0]
        for field in ("fill_meta","intent_meta"):
            fill[field]["entry_exit_contract"]=contract
        with patch.dict(os.environ,ENV):
            self.assertFalse(observe_pb1_hard_stop(**args)["wake_requested"])
            rev={"symbol":"ABC","lifecycle_id":"c","account_id":RAW,"strategy_owner":"US_STANDARD",
                 "source_contract_sha256":contract["sha256"],"revision_code":"PB1_STOP_3_6_V1",
                 "soft_stop":0.03,"hard_stop":0.06,"_db_verified":True}
            args["revision_reader"]=lambda _:{("ABC","c",RAW):rev}
            decision=observe_pb1_hard_stop(**args)
            self.assertTrue(decision["wake_requested"])
            self.assertEqual(decision["rows"][0]["proposed_qty"],8)
            rev["source_contract_sha256"]="wrong"
            self.assertEqual(observe_pb1_hard_stop(**args)["status"],"UNKNOWN_INPUT")

    def test_revision_db_delay_cannot_resurrect_stale_quote(self):
        args=fixture();args["epoch_clock"]=lambda:1006
        self.assertEqual(observe_pb1_hard_stop(**args)["status"],"UNKNOWN_INPUT")
        args=fixture();args["revision_reader"]=lambda _:None
        self.assertEqual(observe_pb1_hard_stop(**args)["status"],"UNKNOWN_INPUT")
        args=fixture();args["proof"]["positions"].append({"symbol":"LEGACY","qty":1})
        args["native_roster"][0]["LEGACY"]={"symbol":"LEGACY","qty":1}
        r=observe_pb1_hard_stop(**args)
        self.assertIn("LEGACY",r["unknown_symbols"]);self.assertEqual(len(r["rows"]),1)

    def test_actual_runtime_shares_one_balance_and_quote_batch(self):
        from trader.us.infinite import protection_runtime as rt
        from tests.us.test_us_tqqq_protection_evidence_20261230 import fixture as tqqq_fixture
        args=fixture();account={"env":"practice","account_digest":ACCOUNT}
        tqqq=tqqq_fixture()["proof"]
        tqqq["scope"]=SCOPE
        tqqq["state"]["trading_epoch_id"]="e"
        tqqq["state"]["metadata"]["trading_epoch_id"]="e"
        for row in tqqq["rows"]:row.update(claim_account=ACCOUNT,claim_epoch="e")
        native_rows=[
            {"ovrs_pdno":"ABC","ovrs_excg_cd":"NASD","ovrs_cblc_qty":"10","ord_psbl_qty":"8","pchs_avg_pric":"100"},
            {"ovrs_pdno":"TQQQ","ovrs_excg_cd":"NASD","ovrs_cblc_qty":"9","ord_psbl_qty":"9","pchs_avg_pric":"50"}]
        raw={"rt_cd":"0","balance_complete":True,"balance_authoritative":True,
             "failed_exchanges":{},"balance_conflicts":[],"queried_exchanges":["NASD","NYSE","AMEX"],
             "exchange_result_counts":{"NASD":2,"NYSE":0,"AMEX":0},
             "raw_by_exchange":{"NASD":{"rt_cd":"0","output1":native_rows},
                                "NYSE":{"rt_cd":"0","output1":[]},"AMEX":{"rt_cd":"0","output1":[]}},
             "output1":native_rows}
        from trader.us.data_provider import normalize_us_balance
        from types import SimpleNamespace
        client=SimpleNamespace(get_us_balance=Mock(return_value=raw))
        quote=Mock(return_value={("ABC","NASDAQ"):strict_native_test_quote("ABC",94,1000,generation="g",connection="w",receive=1000),
                                ("TQQQ","NASDAQ"):strict_native_test_quote("TQQQ",56,1000,generation="g",connection="w",receive=1000)})
        def module(name,**values):
            m=ModuleType(name);m.__dict__.update(values);return m
        modules={
            "trader.account_state":module("trader.account_state",get_account_key=lambda **kw:RAW),
            "trader.us.utils.session_guard":module("trader.us.utils.session_guard",_child_fence_scope=lambda _:account),
            "trader.us.db.repos":module("trader.us.db.repos",_us_execution_claim_scope=lambda:dict(SCOPE),_get_engine_or_none=lambda:"isolated"),
            "trader.us.market_calendar":module("trader.us.market_calendar",now_ny=lambda:datetime(2026,12,29,15,tzinfo=timezone.utc),is_us_regular_market_open=lambda _:True),
            "trader.us.data_provider":module("trader.us.data_provider",USDataProvider=lambda offline:SimpleNamespace(_get_client=lambda:client),normalize_us_balance=normalize_us_balance),
            "trader.marketdata.us_ws_collector":module("trader.marketdata.us_ws_collector",get_quotes_many=quote),
        }
        with patch.dict(sys.modules,modules),patch.dict(os.environ,ENV|{"WSL_RUN_MARKET":"US","US_SHARED_KIS_LIMITER_ENABLED":"1"}),patch.object(rt,"read_native_cycle",return_value=tqqq),patch("trader.us.runner.recovery_pb1_hard_stop.read_pb1_native_roster",return_value=args["proof"]),patch("trader.us.stop_policy_revision.load_approved_revisions",return_value={}),patch.object(rt.time,"monotonic",return_value=10),patch.object(rt.time,"time",return_value=1001):
            result=rt._runtime_observe("2026-12-29",account)
        self.assertEqual(result["decision"],"SELL_SIGNAL")
        self.assertEqual(result["pb1_protection"]["rows"][0]["decision"],"HARD_STOP_SIGNAL")
        self.assertFalse(result["pb1_protection"]["order_authorized"])
        from trader.us.runner.protection_readonly_handoff import summarize_observation
        handoff=summarize_observation(result,10)
        self.assertTrue(handoff["all_readonly_lanes_observed"])
        self.assertEqual(handoff["full_protection"],"NOT_ASSESSED")
        client.get_us_balance.assert_called_once_with(force_refresh=True)
        quote.assert_called_once_with([("TQQQ","NASDAQ"),("ABC","NASDAQ")],env="practice",max_age_sec=5,timeout_sec=.2,require_native_clock=True)

    def test_exact_legacy_v2_observation_is_hard_only_never_order_authority(self):
        args=fixture()
        with patch.dict(os.environ,ENV|{"US_SWING_EXIT_MODE":"LEGACY_V2"}):
            contract=build_us_entry_exit_contract({"symbol":"ABC","strategy_owner":"US_STANDARD",
                "book":"SWING_BOOK","horizon":"SWING_CARRY"})
        digest=contract["sha256"]
        original={"symbol":"ABC","qty":10,"avg_cost":100,"trading_epoch_id":"e",
                  "account_id":ACCOUNT,"position_cycle_id":None,"portfolio_epoch_id":None}
        restored={**original,"account_id":RAW,"env":"practice","strategy_owner":"US_STANDARD",
            "position_lifecycle_id":"original-v2","legacy_nine_decision_only_provisional":True,
            "lifecycle_identity_status":"VERIFIED_LEGACY_ORIGINAL",
            "meta":{"entry_exit_contract":contract,"entry_exit_contract_sha256":digest,
                    "position_lifecycle_id":"original-v2"},
            "_verified_legacy_runtime_lifecycle":{"env":"practice","account_id":RAW,
                    "trading_epoch_id":"e","strategy_owner":"US_STANDARD","lifecycle_id":"original-v2",
                    "opened_trade_date":"2026-10-30","is_open":True},
            "_legacy_nine_db_original_provenance":{"symbol":"ABC","epoch":"e","account_hash":ACCOUNT,
                    "original_cycle":"original-v2","v2_sha":digest,"source_buy_day":"2026-10-30",
                    "verified_holding_qty":10}}
        args["proof"]["positions"]=[original]
        args["proof"]["fills"]=[]
        with patch.dict(os.environ,ENV):
            self.assertEqual(observe_pb1_hard_stop(**args)["status"],"UNKNOWN_INPUT")
            exact=observe_pb1_hard_stop(**args,legacy_reader=lambda p:deepcopy(restored))
            self.assertEqual(exact["status"],"HARD_STOP_ONLY_EVALUATED")
            self.assertEqual(exact["rows"][0]["decision"],"HARD_STOP_SIGNAL")
            self.assertEqual(exact["rows"][0]["order_state"],"LEGACY_ORIGINAL_READONLY_ORDER_RECHECK_REQUIRED")
            self.assertFalse(exact["order_authorized"])
            self.assertEqual(exact["full_protection"],"NOT_ASSESSED")
            corrupt=deepcopy(restored)
            corrupt["_legacy_nine_db_original_provenance"]["verified_holding_qty"]=9
            self.assertEqual(observe_pb1_hard_stop(**args,legacy_reader=lambda p:corrupt)["status"],"UNKNOWN_INPUT")
            self.assertNotIn("portfolio_epoch_id",exact["rows"][0])

    def test_mid_child_health_probe_starts_readonly_only_after_actual_loss(self):
        from trader.us.runner.protection_health_watch import ActiveWriterReadOnlyWatch
        clock=[0.0];healthy=Mock();worker=Mock()
        worker.poll.return_value=None
        watch=ActiveWriterReadOnlyWatch(lambda:clock[0])
        self.assertFalse(watch.needs_observer(worker,healthy))
        healthy.assert_not_called()
        clock[0]=15;healthy.side_effect=RuntimeError("READY expired")
        self.assertTrue(watch.needs_observer(worker,healthy))
        clock[0]=16
        self.assertTrue(watch.needs_observer(worker,healthy))
        healthy.assert_called_once()
        clock[0]=30;healthy.side_effect=None
        self.assertFalse(watch.needs_observer(worker,healthy))
        worker.poll.return_value=1
        self.assertTrue(watch.needs_observer(worker,healthy))
        self.assertEqual(healthy.call_count,2)

    def test_actual_readonly_roster_sql(self):
        import json,sqlite3
        import sqlalchemy as sa
        sqlite3.register_adapter(dict,json.dumps)
        sqlite3.register_converter("JSONB",lambda v:json.loads(v))
        sqlite3.register_converter("BOOLEAN",lambda v:v==b"1")
        pg=os.getenv("US_TQQQ_RECOVERY_TEST_PG")=="1"
        if pg:
            from psycopg.types.json import Jsonb
            engine=sa.create_engine("postgresql+psycopg://postgres:postgres@127.0.0.1:5432/tqqq_recovery")
        else:engine=sa.create_engine("sqlite:///:memory:",connect_args={"detect_types":sqlite3.PARSE_DECLTYPES})
        args=fixture();p=args["proof"]["positions"][0];r=args["proof"]["fills"][0]
        tables={
            "trading_epochs":"trading_epoch_id TEXT,env TEXT,status TEXT",
            "us_positions":"symbol TEXT,qty INTEGER,avg_cost NUMERIC,trading_epoch_id TEXT,account_id TEXT,position_cycle_id TEXT,portfolio_epoch_id TEXT,meta JSONB,as_of DATE",
            "us_fills":"id INTEGER,symbol TEXT,position_cycle_id TEXT,portfolio_epoch_id TEXT,trade_date DATE,side TEXT,qty INTEGER,price_usd NUMERIC,fill_idempotency_key TEXT,client_order_key TEXT,account_id TEXT,order_no TEXT,meta JSONB,trading_epoch_id TEXT,filled_at TEXT,created_at TEXT",
            "us_order_intents":"symbol TEXT,side TEXT,trading_epoch_id TEXT,client_order_key TEXT,account_id TEXT,meta JSONB,trade_date DATE,position_cycle_id TEXT,portfolio_epoch_id TEXT",
            "us_orders":"symbol TEXT,side TEXT,trading_epoch_id TEXT,client_order_key TEXT,order_no TEXT,trade_date DATE,qty_requested INTEGER,qty_filled INTEGER,status TEXT,env TEXT,dry_run BOOLEAN,position_cycle_id TEXT,portfolio_epoch_id TEXT,account_id TEXT",
            "us_execution_attempts":"client_order_key TEXT,attempt_id TEXT,authoritative BOOLEAN,attempt_state TEXT,cumulative_filled_qty INTEGER,action_key TEXT",
            "us_execution_claims":"action_key TEXT,env TEXT,market TEXT,account_id TEXT,trading_epoch_id TEXT,strategy_owner TEXT,lifecycle_id TEXT,position_cycle_id TEXT,portfolio_epoch_id TEXT,trade_date DATE,action_state TEXT",
        }
        with engine.begin() as c:
            for name,columns in tables.items():c.execute(sa.text("CREATE TABLE "+name+" ("+columns+")"))
            def ins(table,record):
                params={k:Jsonb(v) if pg and isinstance(v,dict) else v for k,v in record.items()}
                c.execute(sa.text("INSERT INTO "+table+" ("+",".join(record)+") VALUES ("+",".join(":"+k for k in record)+")"),params)
            ins("trading_epochs",dict(trading_epoch_id="e",env="practice",status="ACTIVE"))
            ins("us_positions",p|{"as_of":DAY})
            common={"symbol":"ABC","side":"BUY","trading_epoch_id":"e","position_cycle_id":"c","portfolio_epoch_id":"p"}
            ins("us_fills",common|{"id":1,"trade_date":DAY,"qty":10,"price_usd":100,"fill_idempotency_key":"f","client_order_key":"k","account_id":ACCOUNT,"order_no":"0001","meta":r["fill_meta"]})
            ins("us_order_intents",common|{"trade_date":DAY,"client_order_key":"k","account_id":ACCOUNT,"meta":r["intent_meta"]})
            ins("us_orders",common|{"trade_date":DAY,"client_order_key":"k","order_no":"1","qty_requested":10,"qty_filled":10,"status":"FILLED","env":"practice","dry_run":False,"account_id":ACCOUNT})
            ins("us_execution_attempts",dict(client_order_key="k",attempt_id="a",authoritative=True,attempt_state="FILLED",cumulative_filled_qty=10,action_key="cl"))
            ins("us_execution_claims",dict(action_key="cl",env="practice",market="US",account_id=ACCOUNT,trading_epoch_id="e",
                strategy_owner="US_STANDARD",lifecycle_id="c",position_cycle_id="c",portfolio_epoch_id="p",trade_date=DAY,action_state="SATISFIED"))
        seen=[]
        def capture(conn,cursor,stmt,params,ctx,many):seen.append(stmt.strip().split()[0].upper())
        sa.event.listen(engine,"before_cursor_execute",capture)
        args["proof"]=read_pb1_native_roster(engine,SCOPE,DAY)
        self.assertEqual(seen,(["SET"] if pg else [])+["SELECT"]*3)
        self.assertEqual(observe_pb1_hard_stop(**args)["rows"][0]["proposed_qty"],8)
        sa.event.remove(engine,"before_cursor_execute",capture)
        if pg:
            with engine.begin() as c:
                for table in tables:c.execute(sa.text("DROP TABLE "+table))
        engine.dispose()

    def test_hard_only_gap_does_not_become_full_protection(self):
        from trader.us.infinite.protection_runtime import TqqqRecoveryWatch
        from tests.us.test_us_tqqq_recovery_watch_20261230 import FakeContext
        clock=[0.];watch=TqqqRecoveryWatch(trade_date=DAY,admitted_scope={"env":"practice"},context=FakeContext(),clock=lambda:clock[0])
        watch.poll()
        def evidence(at):
            return {"scope":"PB1_HARD_STOP_ONLY","full_protection":"NOT_ASSESSED","status":"HARD_STOP_ONLY_EVALUATED",
                "order_authorized":False,"wake_requested":False,"roster_symbols":["ABC","XYZ"],
                "rows":[{"symbol":"ABC","lifecycle":"c1","evaluated_mono":at,"decision":"NO_HARD_STOP_SIGNAL","order_authorized":False}],
                "unknown_symbols":["XYZ"]}
        watch.pb1_last=evidence(10);watch._observe_pb1(watch.pb1_last,10)
        watch.pb1_last=evidence(80);watch._observe_pb1(watch.pb1_last,80);clock[0]=80
        report=watch.report()["pb1_hard_stop_recovery"]
        # Direct no-intermediate-clock replay still records the confirmed gap.
        self.assertEqual(report["history"][0]["confirmed_gap_sec"],70)
        self.assertEqual(report["max_confirmed_gap_sec"],70)
        self.assertTrue(any(x["symbol"]=="XYZ" for x in report["active_violations"]))
        self.assertEqual(report["full_protection"],"NOT_ASSESSED")
        watch.close()

    def test_db_only_position_remains_unknown_and_tracked(self):
        from trader.us.infinite.protection_runtime import TqqqRecoveryWatch
        from tests.us.test_us_tqqq_recovery_watch_20261230 import FakeContext
        args=fixture()
        args["proof"]["positions"].append({**args["proof"]["positions"][0],"symbol":"XYZ"})
        r=observe_pb1_hard_stop(**args)
        self.assertEqual(r["roster_symbols"],["ABC","XYZ"])
        self.assertEqual(r["unknown_symbols"],["XYZ"])
        clock=[0.]
        watch=TqqqRecoveryWatch(trade_date=DAY,admitted_scope={"env":"practice"},context=FakeContext(),clock=lambda:clock[0])
        watch.poll(); watch.pb1_last=r; watch._observe_pb1(r,11)
        clock[0]=80
        self.assertTrue(any(x["symbol"]=="XYZ" for x in watch.report()["pb1_hard_stop_recovery"]["active_violations"]))
        watch.close()

    def test_authoritative_closed_roster_retires_old_gap_and_reentry_starts_fresh(self):
        from trader.us.infinite.protection_runtime import TqqqRecoveryWatch
        from tests.us.test_us_tqqq_recovery_watch_20261230 import FakeContext
        clock=[0.]
        watch=TqqqRecoveryWatch(trade_date=DAY,admitted_scope={"env":"practice"},
                                context=FakeContext(),clock=lambda:clock[0])
        watch.poll()
        def sample(roster,rows=(),unknown=(),authoritative=True):
            return {"scope":"PB1_HARD_STOP_ONLY","full_protection":"NOT_ASSESSED",
                    "status":"HARD_STOP_ONLY_EVALUATED","order_authorized":False,
                    "wake_requested":False,"roster_authoritative":authoritative,
                    "roster_symbols":list(roster),"rows":list(rows),
                    "unknown_symbols":list(unknown)}
        def evaluated(symbol,life,at):
            return {"symbol":symbol,"lifecycle":life,"evaluated_mono":at,
                    "decision":"NO_HARD_STOP_SIGNAL","order_authorized":False}
        watch._observe_pb1(sample(["ABC","XYZ"],[evaluated("ABC","c1",10)],
                                 ["XYZ"]),10)
        clock[0]=80
        watch._measure_pb1(80)
        self.assertEqual(set(watch.pb1_open),{"ABC","XYZ"})
        # An unavailable/non-authoritative result proves no closure.
        watch._observe_pb1(sample([],authoritative=False),81)
        self.assertEqual(set(watch.pb1_started),{"ABC","XYZ"})
        # Fresh complete balance/DB union proves ABC closed; DB-only XYZ
        # remains unknown and must keep its timer.
        watch._observe_pb1(sample(["XYZ"],unknown=["XYZ"]),82)
        self.assertNotIn("ABC",watch.pb1_started)
        self.assertNotIn("ABC",watch.pb1_valid)
        self.assertEqual(set(watch.pb1_open),{"XYZ"})
        self.assertEqual(watch.pb1_history[-1]["classification"],
                         "HOLDING_CLOSED_CONFIRMED_PRIOR_GAP_UNVERIFIED")
        clock[0]=160
        watch._measure_pb1(160)
        self.assertNotIn("ABC",watch.pb1_open)
        # Re-entry of the same symbol gets its own interval.
        watch._observe_pb1(sample(["ABC","XYZ"],[evaluated("ABC","c2",161)],
                                 ["XYZ"]),162)
        self.assertEqual(watch.pb1_started["ABC"],161)
        self.assertEqual(watch.pb1_valid["ABC"],("c2",161))
        self.assertNotIn("ABC",watch.pb1_open)
        # Authoritative empty roster retires all, with no new gap on time passage.
        watch._observe_pb1(sample([]),163)
        clock[0]=250
        watch._measure_pb1(250)
        self.assertEqual(watch.pb1_started,{})
        self.assertEqual(watch.pb1_valid,{})
        self.assertEqual(watch.pb1_open,{})
        watch.close()

    def test_first_seen_holding_after_authoritative_absence_is_not_backdated(self):
        from trader.us.infinite.protection_runtime import TqqqRecoveryWatch
        from tests.us.test_us_tqqq_recovery_watch_20261230 import FakeContext
        clock=[0.]
        watch=TqqqRecoveryWatch(trade_date=DAY,admitted_scope={"env":"practice"},
                                context=FakeContext(),clock=lambda:clock[0])
        watch.poll()
        empty={"scope":"PB1_HARD_STOP_ONLY","full_protection":"NOT_ASSESSED",
               "status":"NO_STANDARD_HOLDING_PROOF","order_authorized":False,
               "wake_requested":False,"roster_authoritative":True,
               "roster_symbols":[],"unknown_symbols":[],"rows":[]}
        watch._observe_pb1(empty,75)
        self.assertEqual(watch.pb1_previous_roster,set())
        # Non-authoritative missing evidence must not erase known absence.
        watch._observe_pb1({**empty,"roster_authoritative":False},77)
        row={"symbol":"NEW","lifecycle":"new-first","evaluated_mono":80,
             "decision":"NO_HARD_STOP_SIGNAL","order_authorized":False}
        watch._observe_pb1({**empty,"roster_symbols":["NEW"],"rows":[row]},81)
        self.assertEqual(watch.pb1_started["NEW"],80)
        self.assertEqual(watch.pb1_valid["NEW"],("new-first",80))
        self.assertEqual(watch.pb1_max_confirmed_gap,0)
        self.assertEqual(watch.pb1_history,[])
        self.assertEqual(watch.pb1_open,{})
        # First appearance without an authoritative prior absence remains
        # conservative instead of pretending earlier coverage.
        other=TqqqRecoveryWatch(trade_date=DAY,admitted_scope={"env":"practice"},
                                context=FakeContext(),clock=lambda:clock[0])
        other.poll()
        other._observe_pb1({**empty,"roster_authoritative":False},75)
        other._observe_pb1({**empty,"roster_symbols":["NEW"],"rows":[row]},81)
        self.assertEqual(other.pb1_started["NEW"],0)
        self.assertEqual(other.pb1_max_confirmed_gap,80)
        clock[0]=81
        watch.close();other.close()

    def test_native_seller_not_assumed(self):
        raw={"rt_cd":"0","balance_complete":True,"balance_authoritative":True,"output1":[
            {"symbol":"ABC","exchange":"NASDAQ","qty":10,"avg_price_usd":100}]}
        self.assertEqual(native_standard_holdings(raw),({},["ABC"]))
        self.assertEqual(native_standard_holdings({**raw,"balance_complete":False}),None)

if __name__=="__main__":unittest.main()
