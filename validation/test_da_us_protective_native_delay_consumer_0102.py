"""Validation only: exact DA #400/#820 consumer, synthetic native WS records; no broker route."""
import asyncio, json, os, sys
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import patch
from zoneinfo import ZoneInfo
def deny_io(event,args):
    if event in {"socket.connect","socket.connect_ex","socket.getaddrinfo","socket.sendto","subprocess.Popen","os.system","os.exec","os.spawn","os.posix_spawn"}:
        raise RuntimeError("NO_EXTERNAL_IO")
sys.addaudithook(deny_io)
assert os.environ["GITHUB_ACTIONS"]=="true" and os.environ["ALLOW_REAL_ORDER"]=="0"
from test_us_20261229_ws_pair_miss_evidence import USCollectorPairMissEvidence
from test_us_native_ws_source_clock_20261231 import native_frame
from trader.marketdata import us_ws_collector as collector
from trader.us import market_calendar
from trader.us.entry_exit_contract import (build_us_entry_exit_contract,us_entry_exit_contract_integrity_state,
    contract_exit_config,US_SWING_V3_CONTRACT_VERSION)
from trader.us.runner.protective_entry_interrupt import make_hard_stop_poll,snapshot_still_fresh,make_idle_hard_stop_poll,holding_identity

native=datetime(2026,1,5,14,30,tzinfo=timezone.utc).timestamp()
def position(symbol,exchange):
    p=dict(symbol=symbol,exchange=exchange,strategy_owner="US_STANDARD",book="SWING_BOOK",
        horizon="SWING_CARRY",position_lifecycle_id=symbol+"-life",position_cycle_id=symbol+"-life",
        portfolio_epoch_id="portfolio",trading_epoch_id="epoch",broker_account_hash="fixture-account-hash",
        qty=5,orderable_qty=5,entry_price=100,position_action="NEW_POSITION_BUY",
        entry_style_selected="PULLBACK",entry_strategy="us_pb1")
    contract=build_us_entry_exit_contract(p)
    assert contract["version"]==US_SWING_V3_CONTRACT_VERSION
    p["entry_exit_contract"]=contract
    p["entry_exit_contract_sha256"]=contract["sha256"]
    assert us_entry_exit_contract_integrity_state(p)=="VALID"
    assert contract_exit_config(p)["hard_stop"]==.06
    return p
def frame(symbol,prefix,px,second):
    f=[prefix+symbol]+native_frame(local=f"0930{second:02d}",kst=f"2330{second:02d}")[1:]
    f[10]=str(px);f[14]=str(px-.1);f[15]=str(px+.1)
    assert len(f)==25
    return "0|HDFSCNT0|1|"+"^".join(f)
def request_ack(p,symbol,exchange,prefix):
    assert p.quote(symbol,exchange)==(None,"SUBSCRIBE_PENDING")
    svc=p.service;key=(svc.US_TR_ID,prefix+symbol)
    asyncio.run(svc._handle_message(None,json.dumps(dict(header=dict(tr_id=key[0],tr_key=key[1]),body=dict(rt_cd="0")))))
    assert key in svc._broker_subscriptions_acked and p.quote(symbol,exchange)==(None,"NO_FIRST_QUOTE")
for n in (1,2):
    for case,delay,observe_age,px,expect_normal,expect_strict,expect_poll in (
        ("fresh",1,0,93,True,True,True),
        ("delayed",9,0,93,True,False,True),
        ("local_stale",1,6,93,False,False,False),
        ("healthy",1,0,98,True,True,False),
        ("delayed_recovered",9,0,93,True,False,True),
    ):
        p=USCollectorPairMissEvidence("test_known_wrong_exchange_fails_closed_in_both_single_and_batch")
        p.setUp()
        try:
            svc=p.service;svc._connected.set();svc._connection_generation="wire-generation-one"
            now=[native+delay]
            ctx=SimpleNamespace(broker_submit_allowed=lambda:True,remaining_sec=lambda:30)
            held=[position("REGN","NASDAQ")]+([position("PG","NYSE")] if n==2 else [])
            pairs=[(x["symbol"],x["exchange"]) for x in held]
            original_ipc=collector._send_request
            with patch("trader.marketdata.kis_ws_price.time.time",side_effect=lambda:now[0]),patch.object(market_calendar,"now_ny",side_effect=lambda:datetime.fromtimestamp(now[0],ZoneInfo("America/New_York"))),patch.object(collector,"_send_request",side_effect=lambda env,payload,timeout_sec,total_budget=False:original_ipc(env,payload,timeout_sec=timeout_sec)):
                request_ack(p,"REGN","NASDAQ","DNAS")
                if n==2:request_ack(p,"PG","NYSE","DNYS")
                asyncio.run(svc._handle_message(None,frame("REGN","DNAS",px,0)))
                now[0]+=observe_age
                if n==2:asyncio.run(svc._handle_message(None,frame("PG","DNYS",100,int(now[0]-native)-1)))
                normal,reason=p.quote()
                normal_many=collector.get_quotes_many(pairs,env="practice")
                strict=collector.get_quotes_many(pairs,env="practice",require_native_clock=True)
                target=pairs[0]
                assert (normal is not None)==expect_normal and (target in normal_many)==expect_normal and (target in strict)==expect_strict,(case,reason,normal_many,strict)
                if normal is not None:
                    assert normal["received_at"]==native+delay and normal["native_exchange_epoch"]==native
                    assert normal["last"]==px and normal["collector_generation"]=="g"
                if n==2:assert pairs[1] in strict and strict[pairs[1]]["last"]==100
                poll=make_hard_stop_poll(held,excluded_symbols=set(),trade_date="2026-01-05",env="practice",context=ctx)
                assert poll is not None
                before=len(p.ipc_calls)
                result=poll()
                assert len(p.ipc_calls)==before+1
                assert (result is not None)==expect_poll,(case,result)
                if result:
                    assert result["symbol"]=="REGN" and result["_protective_trigger_family"]=="HARD_STOP"
                    assert result["resolved_current_price"]==93 and result["exit_quote_evidence"]["asof_epoch"]==native+delay
                    assert snapshot_still_fresh(result,"2026-01-05",market_calendar.now_ny())
                    assert "native_exchange_epoch" not in result["exit_quote_evidence"]
                assert all("resolved_current_price" not in h for h in held)
                idle=make_idle_hard_stop_poll([dict(identity=holding_identity(h),entry=100,hard=.06,exchange=h["exchange"]) for h in held],trade_date="2026-01-05",env="practice")
                assert (idle() is not None)==expect_poll
                recovered=False
                if case=="delayed_recovered":
                    now[0]=native+10
                    asyncio.run(svc._handle_message(None,frame("REGN","DNAS",93,9)))
                    assert collector.get_quotes_many(pairs,env="practice",require_native_clock=True)[target]["native_exchange_epoch"]==native+9
                    assert poll()["resolved_current_price"]==93
                    recovered=True
                print("DA400_NATIVE_DELAY_CONSUMER "+json.dumps(dict(n=n,case=case,normal=expect_normal,strict=expect_strict,
                    native_age=delay+observe_age,local_age=observe_age,advisory=expect_poll,idle=expect_poll,
                    recovered=recovered,ipc=len(p.ipc_calls),orders=0,auth=False)),flush=True)
        finally:p.doCleanups()
