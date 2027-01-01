"""VCP original source and current Compact-Core boundary, isolated only.

Existing DA test's completed-daily proof and quote values are synthetic. The
original get_us_price/_get/provider/entry generator execute on a fake native
GET. No broker authentication, POST, real order, authority, or daily producer
proof. V4 receives that exact fixture proof but its own typed native WS quote
and required minute-window fixture; REST volume is not converted to WS proof.
"""
import os,sys,json,hashlib,copy
from pathlib import Path
from datetime import datetime,timedelta,date,timezone
from decimal import Decimal
from dataclasses import replace
from unittest.mock import patch
from zoneinfo import ZoneInfo
import unittest
import ipaddress
assert os.environ["GITHUB_ACTIONS"]=="true" and os.environ["ALLOW_REAL_ORDER"]=="0" and os.environ["DRY_RUN"]=="1"
def guard(e,a):
    if e in {"socket.connect","socket.connect_ex","socket.getaddrinfo","socket.sendto","subprocess.Popen","os.system","os.exec","os.spawn","os.posix_spawn"}:
        raise RuntimeError("NO_REAL_NETWORK_OR_PROCESS")
sys.addaudithook(guard)
TARGET="AMGN";DAY=date(2026,10,9);NY=ZoneInfo("America/New_York");KST=ZoneInfo("Asia/Seoul")
NOW=datetime(2026,10,9,10,5,tzinfo=NY)
MODE=os.environ["VCP_BASELINE_MODE"];FILE=Path(os.environ["VCP_BASELINE_FILE"]);assert FILE.resolve().is_relative_to(Path(os.environ["RUNNER_TEMP"]).resolve())
def canon(x):return json.dumps(x,sort_keys=True,separators=(",",":"),allow_nan=False)
def sha(s):return hashlib.sha256(s.encode()).hexdigest()
def marker(name,x):print(name+" "+canon(x),flush=True)

def da():
    import requests,pytest
    from trader.us.execution import kis_us_client as native
    from trader.us.execution.kis_us_registry import get_tr_info
    from trader.us.data_provider import USDataProvider
    from trader.us.pb1.us_entry_engine import generate_entry_intents,_verify_us_vcp_live_breakout
    from trader.us.db import repos
    from trader.us.db.repos import _merge_us_daily_metrics_meta
    from trader.us.score_columns import canonicalize_us_watchlist_row
    from trader.strategies.pb1_minervini_v2 import MinerviniConfig
    import test_us_vcp_live_broker_trigger_20261010 as original
    cfg=MinerviniConfig();assert (cfg.pivot_buffer_pct,cfg.breakout_vol_mult_20,cfg.max_extension_from_pivot)==(.003,1.5,.05)
    # The same checked-in original fixture proof and original test controls,
    # now specifically observed at the actual fake requests.get boundary.
    env={"KIS_ENV":"practice","US_MINERVINI_VCP_PROOF_ENABLED":"1",
         "US_VCP_LIVE_REST_MAX_PER_TICK":"1","US_MIN_ENTRY_SCORE":".01","US_MAX_NEW_ENTRIES_PER_TICK":"1",
         "US_MAX_ORDER_USD":"5000","US_MAX_POSITION_WEIGHT":"1","US_MIN_CASH_BUFFER_USD":"0",
         "US_MAX_DAILY_NOTIONAL_USD":"50000"}
    cases=[
        ("ready","101","180000",{},1,False,True),
        ("below","100.20","180000",{},1,False,False),
        ("above","106","180000",{},1,False,False),
        ("lowvol","101","140000",{},1,False,False),
        ("zerovol","101","0",{},1,False,False),
        ("missing","101","180000",{"vcp_daily_avg_volume20":None},1,False,False),
        ("budget","101","180000",{},0,False,False),
        ("cache16","101","180000",{},1,True,False),
    ]
    rows=[];positive=None
    for label,last,volume,changes,budget,cache,expected in cases:
        proof=original._proof()|changes;body={"rt_cd":"0","output":{"last":last,"tvol":volume}}
        actual_get=[];provider_calls=[];actual_quotes=[];clock=[NOW.timestamp()]
        class Response:
            status_code=200;headers={}
            def raise_for_status(self):return None
            def json(self):return copy.deepcopy(body)
        def fake_get(url,*,headers,params,timeout):
            tr=get_tr_info("us_price")
            assert url=="https://fixture.invalid"+tr["path"] and headers=={"tr_id":tr["tr_id"]}
            assert params=={"AUTH":"","EXCD":"NAS","SYMB":TARGET} and timeout==1.0
            actual_get.append(dict(path=tr["path"],tr=tr["tr_id"],params=dict(params),body=copy.deepcopy(body),
                fake_return_utc=datetime.now(timezone.utc).isoformat()))
            return Response()
        def forbidden(*a,**kw):raise AssertionError("no token/POST/order")
        with patch.dict(os.environ,env|{"US_VCP_LIVE_REST_MAX_PER_TICK":str(budget)},clear=False),patch.object(repos,"_get_engine_or_none",return_value=None):
            client=native.KisUSClient(env="practice",offline=True)
            client._offline=False;client._base_url="https://fixture.invalid";client._stage_max_attempts=1
            provider=object.__new__(USDataProvider);provider._offline=False;provider._stage_cancelled=lambda:False;provider._tick_context=None
            provider._get_client=lambda:client
            # Match the original test's non-volume preliminary observation;
            # actual VCP native volume goes through the original provider.
            provider.get_current_price=lambda symbol,exchange:{"last":"101"}
            original_volume=provider.get_current_price_with_volume
            def observed(symbol,exchange):
                provider_calls.append((symbol,exchange));q=original_volume(symbol,exchange);actual_quotes.append(dict(q));return q
            provider.get_current_price_with_volume=observed
            row={"symbol":TARGET,"exchange":"NASDAQ","entry_style_selected":"vcp","entry_style_raw":"vcp",
                "score_final":.90,"score":.90,"vcp_score":.95,"pullback_score":.30,"momentum_score":.50,"breakout_score":.35,
                "rank_final30":1,"reasons":["ENTRY_VCP"],"filters_passed":["volume","trend"],"score_breakdown":{"vcp":.95},**proof}
            db_row={"symbol":TARGET,"exchange":"NASDAQ","score":.90,"strategy":"vcp","meta":_merge_us_daily_metrics_meta(row)}
            with patch.object(client,"_assert_not_offline",lambda op:None),patch.object(client,"_build_headers",lambda tr:{"tr_id":tr}),patch.object(client,"_apply_rate_limit",lambda *a,**kw:None),patch.object(client,"_request_budget",lambda:1.0),patch.object(requests,"get",fake_get),patch.object(requests,"post",forbidden),patch.object(native.time,"time",lambda:clock[0]):
                if cache:
                    seed=client.get_us_price(TARGET,"NASDAQ")
                    assert seed["_quote_source"]=="KIS_LIVE" and len(actual_get)==1
                    clock[0]+=16
                diagnostics={}
                intents=generate_entry_intents(tickers=None,provider=provider,sold_today=set(),available_cash_usd=10000.0,
                    position_count=0,capital_usd_cap=10000.0,now=NOW,max_new_entries=1,
                    watchlist_entries=[canonicalize_us_watchlist_row(db_row)],current_position_symbols=set(),diagnostics=diagnostics)
            assert bool(intents) is expected,(label,diagnostics)
            expected_calls=0 if label in ("missing","budget") else 1
            assert len(provider_calls)==expected_calls and len(actual_get)==expected_calls,(label,actual_get,provider_calls)
            if actual_quotes:
                assert len(actual_quotes)==1 and actual_quotes[0]["symbol"]==TARGET
                passed,reason,ev=_verify_us_vcp_live_breakout(proof,actual_quotes[0])
                assert passed is expected
                if cache:assert actual_quotes[0]["source"]=="KIS_CACHE" and actual_quotes[0]["age_sec"]==16
                else:assert actual_quotes[0]["source"]=="KIS_LIVE" and actual_quotes[0]["age_sec"]==0
            else:reason=None
            if expected:
                assert len(intents)==1 and intents[0]["symbol"]==TARGET and intents[0]["side"]=="BUY"
                meta=intents[0]["meta"];assert meta["vcp_live_breakout_verified"] is True and meta["vcp_live_volume"]==180000
                assert float(intents[0]["limit_price"])>101 and "us_entry_opportunity_v1" not in meta
                positive=dict(symbol=TARGET,market="US",exchange="NASDAQ",date=DAY.isoformat(),proof=proof,
                    quote=actual_quotes[0],native_fake=actual_get[0],synthetic=True,authenticated=False,
                    decision="OBSERVED_ORIGINAL_BUY_INTENT",qty=intents[0]["qty"],limit_price=str(intents[0]["limit_price"]),
                    order_authority=False)
            r=dict(case=label,original_intent=bool(intents),fake_gets=len(actual_get),source=None if not actual_quotes else actual_quotes[0]["source"],
                veto=reason,quote=None if not actual_quotes else actual_quotes[0],real_post=0)
            rows.append(r);marker("VCP_DA_NATIVE_CASE",r)
    assert positive is not None and not FILE.exists()
    raw=canon(positive);FILE.write_text(raw);FILE.with_suffix(".sha256").write_text(sha(raw))
    marker("VCP_DA_NATIVE_RESULT",dict(cases=len(rows),positive=1,fake_gets=sum(r["fake_gets"] for r in rows),post=0,
        archive_sha=sha(raw),active_source_contract="original test flag explicitly enabled",synthetic=True,authenticated=False))

def v4():
    import sqlalchemy as sa
    import test_us_session_runtime as fixture
    import test_us_verified_entry_policy as policy_fixture
    from tests.compact_core_v4.test_us_entry_advisory import build
    from trader.compact_core_v4.native_quote_adapter import adapt_native_quote
    from trader.compact_core_v4.us_native_trade_clock import native_us_trade_clock
    from trader.compact_core_v4.decision_events import ClockSource
    from trader.compact_core_v4.us_entry_advisory import evaluate_us_entry_advisory
    from trader.compact_core_v4.durable_decision_inbox import IsolatedDurableDecisionInbox
    from trader.settlement.schema import applications,evidence
    raw=FILE.read_text();assert sha(raw)==FILE.with_suffix(".sha256").read_text();x=json.loads(raw)
    assert x["synthetic"] and not x["authenticated"] and not x["order_authority"] and x["date"]==DAY.isoformat() and x["symbol"]==TARGET
    assert x["quote"]["source"]=="KIS_LIVE" and x["quote"]["last"]=="101" and x["quote"]["tvol"]=="180000"
    class Test(fixture.MandatoryEntryRuntime):
        def actual(self):
            self.scope=replace(self.scope,trading_date=DAY)
            def native(scope,n,symbol=TARGET):
                assert scope.trading_date==DAY and symbol==TARGET
                item,_,now,rows=build(scope,35,symbol=symbol)
                # This is an independently declared native-shaped WS input.
                # Do not convert the original REST volume into WS provenance.
                receipt=now-timedelta(seconds=1);k=receipt.astimezone(KST)
                clock=native_us_trade_clock(exchange="NASDAQ",local_day=receipt.strftime("%Y%m%d"),local_time=receipt.strftime("%H%M%S"),
                    kst_day=k.strftime("%Y%m%d"),kst_time=k.strftime("%H%M%S"))
                assert clock is not None and now==NOW
                ws=dict(market="US",symbol=TARGET,requested_symbol=TARGET,source_identity="KIS_WS_PARSED_SYMBOL",
                    source="KIS_WEBSOCKET_COLLECTOR",exchange="NASDAQ",collector_generation="fixture-q",received_at=receipt.timestamp(),
                    last="101",bid="100.99",ask="101.01",us_native_clock=clock,tvol="0")
                nq=adapt_native_quote(ws,scope=scope,symbol=TARGET,expected_generation="fixture-q",local_sequence=1,expected_exchange="NASDAQ")
                assert nq is not None and nq.event.clock_source is ClockSource.NATIVE_EXCHANGE and nq.native_cumulative_volume is None
                # Even if raw WS field is nonzero, current US adapter does not
                # claim authoritative VCP accumulated REST volume from it.
                altered=adapt_native_quote(ws|{"tvol":"180000"},scope=scope,symbol=TARGET,expected_generation="fixture-q",local_sequence=1,expected_exchange="NASDAQ")
                assert altered==nq
                return item,nq,now,rows
            with patch.object(policy_fixture,"build",side_effect=native):self.setup_runtime()
            assert self.symbol==TARGET and self.us.trading_date==DAY
            style="ENTRY_VCP";self.policy["candidate"]["entry_style"]=style
            proof=x["proof"];d=evaluate_us_entry_advisory(self.claim.item,quote=self.quote,now=self.now,style=style,prep=proof,
                thresholds=self.inputs["thresholds"],verified_quote_owner=True,max_quote_age=timedelta(seconds=15))
            assert d["state"]=="NOT_APPLICABLE" and d["broker_authorized"] is False
            # Independent frozen policy passes its own verified input geometry;
            # VCP fails specifically at the actual native advisory path.
            self.assertEqual("US_NATIVE_ENTRY_NOT_READY",self.runtime.reserve_verified_entry(self.claim,policy=self.policy,
                **(self.inputs|dict(style=style,prep=proof,limit_price=Decimal(x["limit_price"]),qty=2))).status)
            for tab in (self.buy.reserved,self.buy.slot_claims,self.g.actions,self.g.attempts,self.g.dispatch_journal,self.g.receipts,self.g.ack_bindings,applications,evidence,self.runtime._buy.outcomes):
                self.assertEqual(0,self.count(tab),tab.name)
            with self.engine.connect() as db:
                row=db.execute(sa.select(self.inbox.events).where(self.inbox.events.c.identity==self.claim.identity)).mappings().one()
                assert row["state"]=="CLAIMED"
            marker("VCP_V4_NATIVE_RESULT",dict(backend=self.engine.dialect.name,archive_sha=sha(raw),symbol=TARGET,date=DAY.isoformat(),
                actual_native_advisory=d["state"],mandatory_cash_handoff="US_NATIVE_ENTRY_NOT_READY",claim_state="CLAIMED",
                rest_volume_in_typed_ws=False,reservation=0,orders=0,economics=0,broker_authenticated=False,order_authority=False))
    t=Test();t.setUp()
    try:t.actual()
    finally:t.tearDown();t.doCleanups()
if MODE=="da":da()
else:
    assert MODE=="v4";v4()
