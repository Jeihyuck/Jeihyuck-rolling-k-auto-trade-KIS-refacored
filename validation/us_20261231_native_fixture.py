"""Scheduled Tick experiment against pinned dual-agent HEAD and baseline.

All credentials synthetic, broker network prohibited. Uses actual PG epoch,
native same-day original BUY lineage, signed contract, actual Stage4 worker
cycle in a separate OS process with singleton lock and PID/birth proof. The
strategy signal inputs and native market data are synthetic (not a replay).
The first gate enumerates real optimization hits; a non-hit is NOT a pass.
This validation-only harness is not a production configuration.
"""
from __future__ import annotations

import copy
import hashlib
import json
import logging
import multiprocessing as mp
import os
import statistics
import time
import uuid
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest
import sqlalchemy as sa
from sqlalchemy import text
from tests.us.test_us_postgres_integration_real import amgn_pg_engine, _enable_mock_practice_router_permissions
from trader.us.data_provider import USDataProvider as NativeProvider

TD = "2026-12-29"
NOW = datetime(2026, 12, 29, 15, 20, tzinfo=timezone.utc)
OLD = "2026-12-29T14:35:00+00:00"
EPOCH = "e3d79991-73aa-425d-971b-cbb80c7e9c10"
PORTFOLIO = "f6f8b13e-10d9-481f-8f0d-8987be0946c0"
HOLD = "AAPL MSFT NVDA AMZN GOOGL META TSLA AMD MRVL QCOM AVGO ORCL CRM IBM INTC".split()
CAND = "GD APP ZS LSCC PANW RTX CME REGN".split()


def signed_position(symbol, account, index, case_key):
    from trader.us.decision_evidence_5w1h import build_decision_evidence
    from trader.us.entry_exit_contract import build_us_entry_exit_contract, verify_us_entry_exit_contract
    cycle = hashlib.sha256(("synthetic-cycle/"+case_key+"/"+symbol).encode()).hexdigest()[:32]
    quantity = 6 if symbol=="AAPL" else 3
    evidence = build_decision_evidence(
        decision_id="validate-native-buy-"+symbol, side="BUY", strategy_owner="US_STANDARD",
        symbol=symbol, decision_at=OLD, policy_version="v3",
        code_sha="isolated-fixture", position_lifecycle_id="ENTRY:US_STANDARD:"+symbol,
        decision_reason="CI_BUY", facts={"pullback_pct":0.06,"reversal":None},
        thresholds={}, market_context={"regime":"NORMAL"}, sizing={"qty":quantity},
    )
    contract = build_us_entry_exit_contract({
        "symbol":symbol, "strategy_owner":"US_STANDARD", "sleeve_id":"US_STANDARD",
        "position_action":"NEW_POSITION_BUY", "book":"SWING_BOOK","horizon":"SWING_CARRY",
        "exit_policy":"US_SWING_DEFAULT","entry_reason":"CI_BUY",
        "entry_strategy":"us_pb1","entry_signal_type":"pullback","entry_style_selected":"ENTRY_PULLBACK",
        "reasons":["ENTRY_PULLBACK"],"score_breakdown":{"pullback":0.8},"filters_passed":["score","risk"],
        "meta":{"entry_decision_evidence_5w1h":evidence,
                "entry_decision_evidence_sha256":evidence["sha256"]},
    })
    assert contract["version"]=="us_entry_exit_contract_v3"
    assert verify_us_entry_exit_contract(contract)
    scope={"env":"practice", "strategy_owner":"US_STANDARD",
           "sleeve_id":"US_STANDARD","broker_account_hash":hashlib.sha256(account.encode()).hexdigest(),
           "trading_epoch_id":EPOCH,"portfolio_epoch_id":PORTFOLIO,
           "position_cycle_id":cycle,"position_lifecycle_id":cycle}
    meta={**scope,"position_action":"NEW_POSITION_BUY",
          "entry_decision_evidence_5w1h":evidence,"entry_decision_evidence_sha256":evidence["sha256"],
          "entry_exit_contract":contract,"entry_exit_contract_sha256":contract["sha256"],
          "entry_exit_contract_version":contract["version"],"pre_order_holding_qty":0,
          "book":"SWING_BOOK","horizon":"SWING_CARRY","exit_policy":"US_SWING_DEFAULT"}
    position={**scope,"account_id":account,"symbol":symbol,"exchange":"NASDAQ","qty":quantity,
              "holding_qty":quantity,"orderable_qty":quantity,"sellable_qty":quantity,"avg_cost":100.0,
              "entry_price":100.0,"avg_price_usd":100.0,"current_px":100.0,
              "current_price_usd":100.0,"market_value_usd":quantity*100.,
              "entry_price_source":"kis_balance_authoritative","balance_source":"kis_balance_authoritative",
              "holding_trade_days":1,"opened_trade_date":TD,"meta":meta}
    raw={"pdno":symbol,"ovrs_excg_cd":"NASD","sll_buy_dvsn_cd":"02",
         "odno":str(100001+index),"ord_dt":TD.replace("-",""),"ord_tmd":"093500",
         "ft_ord_qty":str(quantity),"ft_ccld_qty":str(quantity),"nccs_qty":"0","ft_ccld_unpr3":"100",
         "status":"FILLED"}
    return position,meta,raw


def seed(engine, account, count, case_key):
    from trader.db.schema import schema_for_engine
    from trader.us.db import repos
    from trader.us.position_lifecycle_state import _entry_policy
    from trader.us.position_contract_provenance import carry_entry_policy
    from trader.us.original_buy_lineage import load_verified_us_original_buy_scope
    from trader.execution_state import SemanticActionIdentity
    from trader.us.market_calendar import previous_completed_us_session
    schema=schema_for_engine(engine)
    schema.trading_epochs.create(engine,checkfirst=True)
    schema.portfolio_epochs.create(engine,checkfirst=True)
    positions=[]; originals=[]
    digest=hashlib.sha256(account.encode()).hexdigest()
    with engine.begin() as conn:
        conn.exec_driver_sql(Path("migrations/0056_us_execution_authority_reservations.sql").read_text())
        conn.exec_driver_sql(Path("migrations/0057_us_stop_policy_revisions.sql").read_text())
        conn.exec_driver_sql(Path("migrations/0058_us_protective_stop_obligations.sql").read_text())
        conn.exec_driver_sql(Path("migrations/0059_us_stage4_reconcile_health.sql").read_text())
        conn.execute(text("ALTER TABLE us_orders ADD COLUMN IF NOT EXISTS env TEXT"))
        repos._ensure_us_position_risk_state_table(conn)
        conn.exec_driver_sql(Path("migrations/0062_us_portfolio_position_cycle_recovery_scope.sql").read_text())
        conn.execute(text("INSERT INTO trading_epochs(trading_epoch_id,env,account_id,status,reason) VALUES (:e,'practice',:a,'ACTIVE','ISOLATED_VALIDATION')"),{"e":EPOCH,"a":account})
        conn.execute(text("""INSERT INTO portfolio_epochs(portfolio_epoch_id,trading_epoch_id,env,account_id,sid,mode,strategy,status,reason)
        VALUES (:p,:e,'practice',:a,0,0,'US_STANDARD','ACTIVE','ISOLATED_VALIDATION')"""),{"p":PORTFOLIO,"e":EPOCH,"a":account})
        for index,sym in enumerate(HOLD[:count]):
            pos,meta,raw=signed_position(sym,account,index,case_key)
            quantity=pos["qty"]
            key="original-synthetic-"+case_key+"-"+sym
            identity=SemanticActionIdentity(env="practice",account_id=digest,market="US",
                trading_epoch_id=EPOCH,strategy_owner="US_STANDARD",lifecycle_id=pos["position_cycle_id"],
                action="BUY",trade_date=date.fromisoformat(TD))
            attempt=str(uuid.uuid5(uuid.NAMESPACE_URL,key))
            assert repos.claim_execution_action(identity,attempt_id=attempt,requested_qty=quantity,client_order_key=key,_conn=conn).acquired
            if case_key.startswith(("readonly_probe","bounded_balance_probe")):
                # Seed is a synthetic original order; reproduce canonical
                # router scope persistence, never inject missing authority
                # into actual recovery evidence or loosen proof.
                from trader.us.execution.recovery_identity import USRecoveryScope,persist_us_claim_scope
                persist_us_claim_scope(conn,action_key=identity.action_key,
                    scope=USRecoveryScope("practice",digest,EPOCH,PORTFOLIO,pos["position_cycle_id"],"US_STANDARD"))
            meta.update(execution_action_key=identity.action_key,submit_attempt_id=attempt,
                        requested_price_usd=100.,requested_notional_usd=quantity*100.)
            pos["meta"].update(meta)
            args={"sym":sym,"e":EPOCH,"a":digest,"p":PORTFOLIO,"cycle":pos["position_cycle_id"],"key":key,"day":TD,"meta":json.dumps(meta),"no":raw["odno"],"quantity":quantity,"notional":quantity*100.}
            conn.execute(text("""INSERT INTO us_order_intents
            (trade_date,client_order_key,symbol,exchange,side,qty,limit_price_usd,notional_usd,strategy,status,trading_epoch_id,account_id,portfolio_epoch_id,position_cycle_id,meta)
            VALUES (:day,:key,:sym,'NASDAQ','BUY',:quantity,100,:notional,'us_pb1','SENT',:e,:a,:p,:cycle,CAST(:meta AS jsonb))"""),args)
            conn.execute(text("""INSERT INTO us_orders(trade_date,client_order_key,symbol,exchange,side,qty_requested,qty_filled,order_no,status,trading_epoch_id,account_id,portfolio_epoch_id,position_cycle_id,meta,dry_run,env)
            VALUES (:day,:key,:sym,'NASDAQ','BUY',:quantity,0,:no,'ACK',:e,:a,:p,:cycle,CAST(:meta AS jsonb),FALSE,'practice')"""),args)
            positions.append(pos); originals.append((key,meta,raw))
    assert str(repos._active_us_epoch(required=True))==EPOCH
    for pos,(key,meta,raw) in zip(positions,originals):
        filled=repos.mark_order_filled_by_reconcile(order_no=raw["odno"],client_order_key=key,
            symbol=pos["symbol"],side="BUY",filled_qty=pos["qty"],requested_qty=pos["qty"],cumulative_filled_qty=pos["qty"],
            avg_price_usd=100.,trade_date=TD,evidence_type="KIS_ORDER_CUMULATIVE_ACTUAL",
            source="fills_by_order_no",meta={**meta,"fill_evidence_type":"KIS_ORDER_CUMULATIVE_ACTUAL","cumulative_filled_qty":pos["qty"]})
        assert filled["status"]=="OK",filled
        identity={"env":"practice","account_id":account,"trading_epoch_id":EPOCH,"strategy_owner":"US_STANDARD"}
        original=load_verified_us_original_buy_scope(symbol=pos["symbol"],trade_date=TD,qty=pos["qty"],identity=identity)
        assert original and original["position_cycle_id"]==pos["position_cycle_id"],original
        with engine.connect() as conn:
            state=conn.execute(text("SELECT action_state FROM us_execution_claims WHERE action_key=:k"),{"k":meta["execution_action_key"]}).scalar_one()
        assert state=="SATISFIED",state
        # Explicit original scope exists in durable native-shaped records above.
        # Set exact same-day risk row to model repeated stable intraday decisions.
        pos["meta"]["lineage_identity_status"]="VERIFIED_ORIGINAL_KIS_BUY"
        life={k:pos[k] for k in ("env","account_id","trading_epoch_id","portfolio_epoch_id","position_cycle_id","strategy_owner","opened_trade_date")}
        life.update(lifecycle_id=pos["position_lifecycle_id"],is_open=True,last_seen_qty=pos["qty"],
            high_watermark=101.,high_watermark_at=OLD,high_watermark_source="us_position_risk_state",
            opened_at=OLD,opened_at_source="confirmed_buy_fill",last_seen_trade_date=TD,
            last_holding_day_counted=TD,holding_trade_days=1,identity_status="IDENTIFIED",
            entry_policy=copy.deepcopy(_entry_policy(pos)))
        trend={"lifecycle_id":life["lifecycle_id"],"updated_at":"2026-12-29T09:35:00-05:00",
            "daily_metrics_trade_date":TD,"daily_metrics_as_of":previous_completed_us_session(TD).isoformat(),
            "daily_history_quality":"OK","trend_data_quality":"ok","trend_state":"HEALTHY",
            "ma20":100.,"ma50":98.,"ma150":95.,"ma200":90.,"rs_20d":0.02,"rs_60d":0.04,
            "daily_bar_count":260,"last_daily_update_trade_date":TD,"final30_absent_streak":0,
            "below_ma20_streak":0,"below_ma50_streak":0,"trend_trim_pending":False,
            "trend_trim_done":False,"time_stop_trim_pending":False,"time_stop_trim_done":False}
        state={"lifecycle":life,"trend":trend,
               "soft_stop_execution":{"position_lifecycle_id":life["lifecycle_id"],"soft_stop_partial_done":False}}
        with engine.begin() as conn:
            # Keep actual query history burden. No synthetic account mismatches.
            for d in range(24):
                day=(date.fromisoformat(TD)-timedelta(days=d)).isoformat()
                conn.execute(text("""INSERT INTO us_position_risk_state
                (trading_epoch_id,trade_date,symbol,state,updated_at,soft_stop_breach_count,last_price,last_pnl_pct)
                VALUES(:e,:td,:s,CAST(:state AS jsonb),CAST(:at AS timestamptz),0,100,0)"""),
                {"e":EPOCH,"td":day,"s":pos["symbol"],"state":json.dumps(state),"at":OLD})
    # A native broker balance does not carry a signed local lifecycle. First
    # persist only its quantity/price/exchange, through the ordinary strict
    # original identity binder. Verify the actual durable scoped position and
    # original signed contract independently before allowing SELL experiments.
    unbound=[{k:p[k] for k in ("symbol","exchange","qty","holding_qty","orderable_qty","sellable_qty",
                "avg_cost","current_px","current_price_usd","balance_source","market_value_usd")}
             for p in positions]
    assert repos.save_position_snapshot(unbound,trade_date=TD,balance_fetch_status="OK",
         balance_parse_status="OK",authoritative_positions=True,preserve_previous_positions=False,
         close_source="isolated_native_balance_original_binding")==count
    from trader.us.original_buy_lineage import prove_open_standard_buy_source
    saved={str(p["symbol"]):p for p in repos.load_positions(TD,include_epoch_mismatches=True)}
    with engine.connect() as conn:
        for pos in positions:
            actual=saved[pos["symbol"]]
            identity={k:pos[k] for k in ("env","account_id","trading_epoch_id","portfolio_epoch_id",
               "position_cycle_id","position_lifecycle_id","strategy_owner")}
            source=prove_open_standard_buy_source(conn=conn,symbol=pos["symbol"],trade_date=TD,identity=identity)
            assert source["contract"]==pos["meta"]["entry_exit_contract"],source
            assert actual["position_cycle_id"]==pos["position_cycle_id"],actual
            # Any subsequent fixture scope comes from the verified durable
            # position rather than claiming the raw broker supplied it.
            for key in ("env","portfolio_epoch_id","trading_epoch_id",
                        "position_cycle_id","position_lifecycle_id","strategy_owner"):
                if actual.get(key) is not None:pos[key]=actual[key]
            pos["meta"].update(actual.get("meta") or {})
            assert actual["account_id"]==digest and pos["meta"]["account_id"]==account
            pos["account_id"]=account  # verified native raw account, not the SQL hash
    return positions,[raw for _,_,raw in originals]


class Broker:
    def __init__(self,positions,raw):
        self.positions=positions;self.raw=raw;self.calls=[];self.callback=None;self.boundary=None;self.sell_boundary=None;self.sell_posts=0
        self._cano="00000000";self._acnt_prdt_cd="01";self._env="practice";self.quote_fixture=None;self.native_price_calls=[]
    def get_us_fills_today(self, **kw):
        return copy.deepcopy(self.raw)
    def get_orderable_cash(self, **kwargs): return 100000.
    def get_us_price(self,symbol,exchange,**kwargs):
        # Fake transport boundary: raw REST response and source time generated
        # once at acquisition, never refreshed by the production consumer.
        assert callable(self.quote_fixture)
        time.sleep(.005)
        raw=self.quote_fixture(symbol)
        self.native_price_calls.append((symbol,exchange,raw["_quote_asof_epoch"],raw["_quote_source"]))
        return raw
    def get_us_balance(self, **kwargs):
        # Synthetic but native-shaped full three-venue source, including
        # explicit empty venues and exact original rows. No invented
        # position lifecycle/cycle, strategy, scope or timestamp.
        rows=[{"ovrs_pdno":p["symbol"],"ovrs_excg_cd":{"NASDAQ":"NASD","NYSE":"NYSE","AMEX":"AMEX"}[p["exchange"]],
                "ovrs_cblc_qty":str(p["qty"]),"ord_psbl_qty":str(p["orderable_qty"]),
                "pchs_avg_pric":str(p["avg_cost"]),"ovrs_now_pric":str(p["current_px"]),
                "ovrs_stck_evlu_amt":str(p["market_value_usd"])} for p in self.positions]
        venues=["NASD","NYSE","AMEX"]
        originals={venue:{"rt_cd":"0","output1":[dict(x) for x in rows if x["ovrs_excg_cd"]==venue]}
                   for venue in venues}
        return {"rt_cd":"0","output1":rows,"output2":{},"balance_complete":True,"balance_authoritative":True,
                "failed_exchanges":{},"balance_conflicts":[],"queried_exchanges":venues,
                "raw_by_exchange":originals,"exchange_result_counts":{v:len(r["output1"]) for v,r in originals.items()}}
    def set_before_order_http(self,callback): self.callback=callback
    def clear_before_order_http(self): self.callback=None
    def place_us_buy_order(self,sym,exchange,qty,price):
        assert callable(self.callback),"native fake callback was missing"
        self.callback();self.boundary=time.perf_counter();self.calls.append(("BUY",sym,int(qty),float(price)))
        return {"ok":True,"order_no":"990001"}
    def place_us_sell_order(self,sym,exchange,qty,price):
        assert callable(self.callback),"native fake callback was missing"
        self.callback();self.sell_boundary=time.monotonic();self.calls.append(("SELL",sym,int(qty),float(price)))
        self.sell_posts+=1
        return {"ok":True,"order_no":str(990001+self.sell_posts)}


class Provider:
    get_today_orders=NativeProvider.get_today_orders
    get_fills_by_order_no=NativeProvider.get_fills_by_order_no
    get_order_lookup_provenance=NativeProvider.get_order_lookup_provenance
    def __init__(self,broker,offline=False):
        self._offline=offline;self._env="practice";self._tick_context=None;self.broker=broker;self.balance_calls=0;self.quote_override={};self.decision_now=NOW;self.native_source=False;self.fail_balance=False;self.strategy_clock_source=False;self.native_quote_defect=None
        self._cache_enabled=False;self._price_cache={};self._stage_cancel_event=None;self.stats={}
        self.broker.quote_fixture=self._native_raw_quote
    _stage_cancelled=NativeProvider._stage_cancelled
    def _get_client(self): return self.broker
    def get_balance(self,force_refresh=False,**kwargs):
        self.balance_calls+=1;time.sleep(.005)
        if self.fail_balance:
            if self._tick_context is not None:
                self._tick_context.balance_snapshot={}
                self._tick_context.balance_snapshot_at=None
            return {"positions":[],"balance_complete":False,"balance_authoritative":False,"balance_parse_status":"ERROR"}
        if self.native_source:
            # Use the real normalizer. A native broker row carries no
            # invented canonical position identity; production original
            # BUY + ledger binder must recover it from the durable DB.
            from trader.us.data_provider import normalize_us_balance
            normalized=normalize_us_balance(self.broker.get_us_balance(force_refresh=force_refresh))
            normalized.update(account_equity_usd=150000., account_equity_source="synthetic_independent_account_equity_fixture")
            if self._tick_context is not None:
                self._tick_context.balance_snapshot=normalized
                self._tick_context.balance_snapshot_at=time.monotonic()
            return normalized
        p=copy.deepcopy(self.broker.positions);total=sum(x["market_value_usd"] for x in p)
        return {"positions":p,"balance_complete":True,"balance_authoritative":True,
            "balance_parse_status":"OK","raw_output1_count":len(p),"normalized_position_count":len(p),
            "position_symbols":[x["symbol"] for x in p],"total_pvs":total,
            "total_pvs_semantics":"holdings_market_value_usd","total_pvs_source":"kis_balance",
            "holdings_market_value_usd":total,"account_equity_usd":150000.,
            "account_equity_source":"kis_broker_authoritative"}
    def get_orderable_cash(self,**kwargs): time.sleep(.005);return 100000.
    def _native_raw_quote(self,symbol):
        last=self.quote_override.get(symbol,100.0 if symbol in HOLD else 10.)
        source_at=(self.decision_now if self.strategy_clock_source else datetime.now(timezone.utc))
        source="KIS_LIVE"
        if self.native_quote_defect=="STALE": source_at-=timedelta(seconds=122000)
        if self.native_quote_defect=="UNKNOWN_SOURCE": source="WS_FIXTURE"
        return {"rt_cd":"0","output":{"last":str(last),"open":str(last),"high":str(last),
                    "low":str(last),"tvol":"100000","bid":str(last-.01),"ask":str(last+.01)},
                "_quote_source":source,"_quote_quality":"FRESH",
                "_quote_asof_epoch":source_at.timestamp(),"_quote_age_sec":122000.0 if self.native_quote_defect=="STALE" else 0.0}
    def get_current_price(self,symbol,exchange,**kwargs):
        if self.native_source or self.strategy_clock_source:
            return NativeProvider.get_current_price(self,symbol,exchange,**kwargs)
        time.sleep(.005)
        last=self.quote_override.get(symbol,100.0 if symbol in HOLD else 10.)
        return {"last":last,"bid":last-.01,"ask":last+.01,"asof":self.decision_now.isoformat(),
                "quality":"OK","source":"WS_FIXTURE"}
    def get_current_price_with_volume(self,symbol,exchange,**kwargs):
        q=self.get_current_price(symbol,exchange,**kwargs)
        return dict(q,volume=100000,trade_volume=100000)
    def get_daily_prices(self,*args,**kw):
        raise AssertionError("frozen synthetic daily history not supplied through broker")


def spawn_synthetic_native_source(*,env,admitted_scope,deadline):
    """Importable spawn transport fixture; real raw read/account scope."""
    from unittest.mock import patch
    from trader.us.runner.protection_balance_observation import refresh_readonly
    class FakeNative:
        def __init__(self,**kw):
            self._cano="00000000";self._acnt_prdt_cd="01";self._env="practice"
        def get_us_balance(self,force_refresh=False):
            assert force_refresh
            row={"ovrs_pdno":"AAPL","ovrs_excg_cd":"NASD","ovrs_cblc_qty":"6","ord_psbl_qty":"6","pchs_avg_pric":"100","ovrs_now_pric":"90","ovrs_stck_evlu_amt":"540"}
            return {"rt_cd":"0","balance_complete":True,"balance_authoritative":True,"failed_exchanges":{},"balance_conflicts":[],
                "queried_exchanges":["NASD","NYSE","AMEX"],"exchange_result_counts":{"NASD":1,"NYSE":0,"AMEX":0},
                "raw_by_exchange":{"NASD":{"rt_cd":"0","output1":[row]},"NYSE":{"rt_cd":"0","output1":[]},"AMEX":{"rt_cd":"0","output1":[]}},
                "output1":[row],"output2":{}}
    with patch("trader.us.execution.kis_us_client.KisUSClient",FakeNative):
        return refresh_readonly(env=env,admitted_scope=admitted_scope,deadline=deadline)


def spawn_kill_resistant_native_source(*,env,admitted_scope,deadline):
    """Test-only native GET hangs and ignores TERM; PID marker has no account data."""
    import signal
    signal.signal(signal.SIGTERM,signal.SIG_IGN)
    Path(os.environ["US_FIXTURE_SPAWN_PID_FILE"]).write_text(str(os.getpid()))
    time.sleep(60.)
    raise RuntimeError("should never return")


def worker_child(engine, provider, scope, generation, channel):
    from trader.us.execution import authoritative_reconcile_worker as worker
    try:
        engine.dispose(close=False)
        import logging
        logging.basicConfig(level=logging.INFO,force=True,format="%(levelname)s %(name)s %(message)s")
        os.environ["US_STAGE4_WORKER_PID"]=str(os.getpid())
        os.environ["US_STAGE4_WORKER_START_TICKS"]=worker.stage4_process_start_ticks(os.getpid())
        with engine.connect() as writer:
            key=worker.advisory_key(scope)
            assert writer.execute(text("SELECT pg_try_advisory_lock(:k)"),{"k":key}).scalar_one()
            writer.commit()
            try:
                while True:
                    command=channel.recv()
                    if command=="stop": return
                    if isinstance(command,tuple):
                        assert command[0]=="cycle"
                        provider.broker.raw=command[1];provider.broker.positions=command[2]
                    else: assert command=="cycle"
                    result=worker.run_reconcile_once(provider=provider,trade_date=TD,
                         session_run_id="scheduled-fixture",writer_generation=generation,
                         conn=writer,scope=scope)
                    with engine.begin() as c: worker.publish_health(c,scope=scope,generation=generation,state="READY",result=result)
                    channel.send(("OK",result))
            finally:
                writer.execute(text("SELECT pg_advisory_unlock(:k)"),{"k":key});writer.commit()
    except BaseException as error:
        channel.send(("ERROR",type(error).__name__+":"+str(error)[:300]))


def row_hits(statement):
    s=str(statement)
    return {
        "trend_exact_sql":"UPDATE us_position_risk_state AS target" in s,
        "v3_fresh_or_lifecycle_sql":"WITH active_scope AS" in s,
        "risk_projection_sql":"ROW_NUMBER() OVER" in s and "MAX(trade_date)" in s,
        "reservation_projection_sql":"WITH active_epochs AS MATERIALIZED" in s,
        "buy_reservation_aggregate_sql":"COUNT(*) FILTER (WHERE strategy_owner=" in s,
    }


@pytest.mark.parametrize("count",(5,10,15))
@pytest.mark.parametrize("case_rep",(0,1,2,3))
@pytest.mark.parametrize("case_kind",("buy","partial","full","outage","coverage","simultaneous","strategy","strategy_ws","strategy_ws_guarded","strategy_ws_guarded_minute","readonly_probe","bounded_balance_probe","starvation_ready","starvation_writer_loss"))
def test_scheduled_native_scope(monkeypatch,tmp_path,amgn_pg_engine,count,case_rep,case_kind,caplog):
    from trader.us.db import repos
    from trader.us.runner import trade_tick_runner
    from trader.us.execution import authoritative_reconcile_worker as worker,order_router
    from trader.us.pb1.us_pb1_engine import USPb1Engine
    from trader.account_state import get_account_key
    from trader.us.market_calendar import previous_completed_us_session
    from trader.us.pb1 import us_exit_engine
    import requests
    assert amgn_pg_engine.url.host in {"localhost","127.0.0.1"}
    assert amgn_pg_engine.url.database=="us_ci_amgn_original_buy_proof"
    _enable_mock_practice_router_permissions(monkeypatch)
    # All actual account/claim authority gates stay armed. Synthetic account
    # digits are not credentials. The fake broker is the only possible I/O.
    for k,v in {"KIS_ENV":"practice","STRATEGY_ENV":"practice","CANO":"00000000","ACNT_PRDT_CD":"01",
        "WSL_RUN_MARKET":"US","TRADING_REGION":"US","US_KIS_ORDER_ALLOWED":"1",
        "US_AGENT_ENABLED":"1","US_PAPER_TRADING_ENABLED":"1",
        "US_RECONCILE_WORKER_MODE":"WORKER","US_STAGE4_WORKER_ALIVE":"1","US_STAGE4_WRITER_AUTHORIZED":"1",
        "US_PROTECTIVE_STOP_LEDGER_MODE":"ENFORCE","US_STAGE4_PROCESS_PROOF_REQUIRED":"1",
        "US_ACCOUNT_RESERVATION_MODE":"ENFORCE","US_ATOMIC_CLAIM_OUTBOX_ENABLED":"1",
        "US_SWING_EXIT_MODE":"V3_ACTIVE_PRACTICE","US_SWING_V3_DEPLOY_APPROVED":"1",
        "US_TQQQ_INFINITE_ENABLED":"0","US_ORDER_JOURNAL_DIR":str(tmp_path/"journal"),
        "US_FILL_EVIDENCE_INBOX_DIR":str(tmp_path/"inbox"),"US_RISK_STATE_FORCE_SCHEMA_DDL":"0",
        "US_MAX_ORDER_USD":"5000","US_MAX_DAILY_NOTIONAL_USD":"100000","US_MAX_TOTAL_NOTIONAL_USD":"100000",
        "US_ENTRY_EVAL_TIMEOUT_SEC":"60","US_TICK_DEADLINE_SEC":"360","US_TICK_TIMEOUT_SEC":"360",
        "US_ALLOW_LEGACY_PREP_FOR_TEST":"1","US_MIN_ENTRY_EVAL_BUDGET_SEC":"5",
        "US_TICK_NONCRITICAL_MIN_REMAINING_SEC":"5","US_EXIT_QUOTE_PREFETCH_ENABLED":"0",
        "US_MAX_POSITIONS":"35","US_BLOCK_NEW_ENTRY_AFTER_ET":"15:45","US_STRATEGY_ENGINE":"pb1",
        "US_ENTRY_ENABLED":"1","US_EXIT_ENABLED":"1","US_OPEN_VOL_GUARD_ENABLED":"0",
    }.items(): monkeypatch.setenv(k,v)
    # Config is import-time in production. Re-read the isolated fixture env
    # with the real module, not by replacing permission functions.
    import importlib
    from trader.us import config as us_config
    importlib.reload(us_config)
    assert us_config.is_paper_order_allowed()
    account=get_account_key(env="practice")
    engine=amgn_pg_engine
    # The actual PREP observer resolves its epoch through the global engine.
    # Point it only at the asserted disposable native PG clone, never a
    # configured operating URL. The fixture role is synthetic.
    monkeypatch.setenv("PBCORE_DB_URL",engine.url.render_as_string(hide_password=False))
    monkeypatch.setenv("DATABASE_URL",engine.url.render_as_string(hide_password=False))
    case_key=f"{case_kind}-{count}-{case_rep}"
    positions,raw=seed(engine,account,count,case_key)
    broker=Broker(positions,raw);provider=Provider(broker)
    # New exact source union: enable the real bounded acquisition only
    # when #844 exists. The dynamically changing local broker fixture is
    # inherited by a fork-only transport child; genuine spawn is covered by
    # both the same source's dedicated PG tests and the representative probe.
    import importlib.util
    bounded_native_installed=importlib.util.find_spec("trader.us.runner.bounded_native_balance") is not None
    fixture_fork=mp.get_context("fork")
    bounded_read_calls=fixture_fork.Value("i",0);native_balance_http=fixture_fork.Value("i",0)
    original_native=broker.get_us_balance
    def fixture_native(**kw):
        with native_balance_http.get_lock():native_balance_http.value+=1
        if provider.fail_balance:return {"rt_cd":"1","balance_complete":False,"balance_authoritative":False}
        return original_native(**kw)
    monkeypatch.setattr(broker,"get_us_balance",fixture_native)
    if case_kind in {"coverage","simultaneous","strategy_ws_guarded","strategy_ws_guarded_minute"}:
        # Real provider's verified holdings subscription prewarm is part
        # of normal custody acquisition in both the pre/post source arms.
        original_balance=provider.get_balance
        def real_prewarm_balance(*args,**kwargs):
            result=original_balance(*args,**kwargs)
            if result.get("raw_balance") and result.get("balance_authoritative") is True:
                NativeProvider._prewarm_verified_us_holdings(provider,result["raw_balance"],result)
            return result
        provider.get_balance=real_prewarm_balance
    if bounded_native_installed and case_kind in {"coverage","simultaneous","starvation_ready","starvation_writer_loss","strategy_ws_guarded","strategy_ws_guarded_minute","readonly_probe","bounded_balance_probe"}:
        from trader.us.runner import bounded_native_balance as bounded
        from trader.us.execution import kis_us_client as native_client
        class ScopedNativeFactory:
            def __new__(cls,*args,**kw):return broker
        monkeypatch.setattr(native_client,"KisUSClient",ScopedNativeFactory)
        monkeypatch.setattr(bounded,"_context",lambda:fixture_fork)
        real_bounded=bounded.read_bounded
        def measured_bounded(**kw):
            with bounded_read_calls.get_lock():bounded_read_calls.value+=1
            return real_bounded(**kw)
        monkeypatch.setattr(bounded,"read_bounded",measured_bounded)
        monkeypatch.setenv("US_SHARED_KIS_LIMITER_ENABLED","1")
        provider._prewarm_verified_us_holdings=lambda raw,normalized:NativeProvider._prewarm_verified_us_holdings(provider,raw,normalized)
    # Native class replacement is only the I/O boundary, not the route guard.
    monkeypatch.setattr(order_router,"NativeKisUSClient",Broker)
    monkeypatch.setattr("trader.us.data_provider.USDataProvider",lambda offline=False:provider)
    monkeypatch.setattr("trader.us.market_calendar.now_ny",lambda:provider.decision_now.astimezone(ZoneInfo("America/New_York")))
    monkeypatch.setattr("trader.us.market_calendar.is_us_trading_day",lambda _day:True)
    monkeypatch.setattr("trader.us.market_calendar.market_phase",lambda _now:"REGULAR_MID")
    monkeypatch.setattr("trader.us.budget.resolve_us_order_budget",lambda _cash:{"effective_order_budget_usd":100000.,"capital_usd_cap":100000.})
    from trader.us.db import price_daily_repo
    previous=previous_completed_us_session(TD)
    daily=[{"trade_date":(previous-timedelta(days=i)).isoformat(),"open":100.,"high":101.,"low":99.,"close":100.,"volume":10000} for i in range(260,-1,-1)]
    monkeypatch.setattr(price_daily_repo,"load_recent_us_daily_bars",lambda **kw:copy.deepcopy(daily))
    monkeypatch.setattr("trader.us.watchlist_quality.US_MIN_LOCKED_WATCHLIST_COUNT",8)
    # External market data/entry signals are deterministic fixtures. The
    # actual lifecycle, resolver, stage truth, HWM, trend, risk and router
    # are not replaced. No claim that synthetic OHLCV is original evidence.
    monkeypatch.setattr("trader.us.market_state_overlay.evaluate_us_market_state",lambda **kw:{
       "market_state":"NORMAL","market_regime":"RISK_ON","allow_new_buy":True,
       "allow_add_to_existing":True,"exposure_multiplier":1.,"force_entry_block":False,
       "max_single_cluster_ratio":1.,"max_ai_tech_ratio":1.})
    monkeypatch.setattr("trader.us.portfolio_cluster_guard.evaluate_portfolio_cluster_guard",lambda *a,**kw:{
       "portfolio_cluster_guard_status":"OK","portfolio_ai_tech_weight":0.,
       "portfolio_cluster_cap_violations":[],"cluster_guard_trim_intents":[],"cluster_guard_trim_notional":0.})
    seen=[]; positive={"enabled":False,"accepted":[],"acceptor_calls":0,"acceptor_denials":[]}
    def entries(self,*args,**kwargs):
        viewed=args[6];seen.extend(str(row["symbol"]) for row in viewed)
        self.last_entry_diagnostics={"blocked":[],"accepted":0}
        if not positive["enabled"]: return []
        # Synthetic positive candidate; exact production acceptor, risk,
        # claim/reservation and native fake boundary remain intact.
        symbol="GD";qty=8;price=382.69
        digest=hashlib.sha256(account.encode()).hexdigest()
        cycle=hashlib.sha256("|".join((digest,EPOCH,PORTFOLIO,"US_STANDARD",symbol,TD,"NEW_POSITION_BUY")).encode()).hexdigest()[:32]
        meta={"strategy_owner":"US_STANDARD","position_action":"NEW_POSITION_BUY",
              "broker_account_hash":digest,"trading_epoch_id":EPOCH,
              "portfolio_epoch_id":PORTFOLIO,"position_cycle_id":cycle,
              "position_lifecycle_id":cycle,"entry_style_selected":"ENTRY_PULLBACK",
              "theme_cluster":"OTHER","classification_source":"CI_FINAL30_OFFLINE","position_state":"NEW"}
        intent={"trade_date":TD,"client_order_key":f"scheduled-native-GD-{case_key}","symbol":symbol,"exchange":"NYSE",
                "side":"BUY","qty":qty,"limit_price":price,"notional_usd":qty*price,
                "strategy_owner":"US_STANDARD","sleeve_id":"US_STANDARD","strategy":"us_pb1",
                "strategy_name":"us_pb1","strategy_version":"isolated-scheduled-v1",
                "entry_style_selected":"ENTRY_PULLBACK","position_action":"NEW_POSITION_BUY",
                "entry_reason":"ENTRY_PULLBACK","book":"SWING_BOOK","horizon":"SWING_CARRY",
                "theme_cluster":"OTHER","classification_source":"CI_FINAL30_OFFLINE",
                "position_state":"NEW","position_lifecycle_id":cycle,"position_cycle_id":cycle,
                "portfolio_epoch_id":PORTFOLIO,"trading_epoch_id":EPOCH,"broker_account_hash":digest,"meta":meta,
                "score_final":.95,"trend_score":.9,"rank_final30":1}
        positive["acceptor_calls"]+=1
        accepted=kwargs["intent_acceptor"](intent)
        self.last_entry_diagnostics["accepted"]=int(accepted.allowed)
        if accepted.allowed:
            positive["accepted"].append(copy.deepcopy(intent))
            if "ready_at" not in positive: positive["ready_at"]=time.perf_counter()
            return [intent]
        self.last_entry_diagnostics["blocked"]=[{"symbol":symbol,"reason":str(getattr(accepted,"reason","UNKNOWN"))}]
        positive["acceptor_denials"].append(str(getattr(accepted,"reason","UNKNOWN")))
        return []
    original_entry_evaluation=USPb1Engine.evaluate_entries
    actual_entry_observations=[]
    def measured_real_entry(self,*args,**kwargs):
        viewed=args[6];seen.extend(str(row["symbol"]) for row in viewed)
        entered=time.perf_counter()
        intents=original_entry_evaluation(self,*args,**kwargs)
        diagnostics=self.last_entry_diagnostics or {}
        actual_entry_observations.append(dict(
            elapsed=time.perf_counter()-entered,input_symbols=sorted(str(row["symbol"]) for row in viewed),
            phase2_symbols=sorted(set(diagnostics.get("phase2_started_symbols") or [])),
            blocked=[(x.get("symbol"),x.get("reason")) for x in diagnostics.get("blocked",[]) if isinstance(x,dict)],
            opportunities=[(x.get("symbol"),x.get("state"),x.get("reason"),x.get("verified_bars")) for x in diagnostics.get("price_opportunity",[]) if isinstance(x,dict)],
            intents=[(x.get("symbol"),x.get("qty"),x.get("side")) for x in intents]))
        return intents
    monkeypatch.setattr(USPb1Engine,"evaluate_entries",measured_real_entry if case_kind in {"strategy","strategy_ws","strategy_ws_guarded","strategy_ws_guarded_minute","readonly_probe","bounded_balance_probe"} else entries)
    monkeypatch.setattr(trade_tick_runner,"_get_strategy_engine",lambda **kw:USPb1Engine(**kw))
    rows=[{"symbol":s,"exchange":"NASDAQ","score":.95-i*.003,"score_final":.95-i*.003,"trend_score":.9,
           "theme_cluster":"OTHER","rank_final30":i+1,"classification_source":"locked_final30_fixture",
           "position_state":"NOT_HELD","position_action":"OPEN_NEW_POSITION","fixture_bucket":"HOT" if i<4 else "WARM"} for i,s in enumerate(CAND)]
    prep={"status":"OK","result":{"status":"OK","contract_version":"us_sector_rotation_v3",
      "market_regime_version":"us_leading_regime_v1","entry_can_proceed":1,"trade_can_proceed":1,
      "final30_trade_ready":True,"cluster_contract_ok":True,"cap_violations":[],"trade_block_reason":"",
      "rotation_regime":"BROAD_UP","allow_new_buy":True,"allow_ai_tech_buy":True,
      "capital_scale":1.,"max_new_positions":3,"effective_max_new_positions":3}}
    if case_kind in {"strategy","strategy_ws","strategy_ws_guarded","strategy_ws_guarded_minute","readonly_probe","bounded_balance_probe"}:
        from trader.us import path_contract
        from trader.us.entry_timing import opening_observer as observer
        from trader.us.prep_contract import _compute_final30_hash
        monkeypatch.setenv("US_LOCKED_PREP_UNIVERSE_ENABLED","1")
        monkeypatch.setenv("US_ENTRY_OPPORTUNITY_MODE","ENFORCE")
        monkeypatch.setenv("US_ENTRY_OPPORTUNITY_APPROVED","1")
        monkeypatch.setenv("US_ENTRY_OPPORTUNITY_LIVE_CLOCK","0")
        monkeypatch.setenv("US_WS_COLLECTOR_ENABLED","0")
        provider.strategy_clock_source=True
        # Use the production provider REST fallback with a synthetic raw
        # broker response; no network or invented collector generations.
        monkeypatch.setenv("US_WS_COLLECTOR_ENABLED","1")
        from trader.marketdata import us_ws_collector as _collector_module
        original_collector_get_quote=_collector_module.get_quote
        if case_kind not in {"strategy_ws","strategy_ws_guarded","strategy_ws_guarded_minute","readonly_probe","bounded_balance_probe"}:
            monkeypatch.setattr("trader.marketdata.us_ws_collector.get_quote",lambda *a,**kw:None)
        monkeypatch.setattr(observer,"_US_PROJECT_ROOT",tmp_path)
        verified_scope=observer.resolve_locked_scope(env="practice")
        monkeypatch.setenv("US_ENTRY_WINDOW_SCOPE",verified_scope)
        # Exercise the real PREP lock admission + native minute persistence
        # with a synthetic no-rebound market; actual entry engine not stubbed.
        for row in rows:
            row.update(strategy_owner="US_STANDARD",entry_style_selected="ENTRY_PULLBACK",
                       entry_reason="ENTRY_PULLBACK",entry_strategy="us_pb1",entry_signal_type="pullback")
            provider.quote_override[row["symbol"]]=100.0
            if case_kind in {"strategy_ws","strategy_ws_guarded","strategy_ws_guarded_minute","readonly_probe","bounded_balance_probe"}:
                row["exchange"]="NYSE" if row["symbol"] in {"GD","RTX"} else "NASDAQ"
                # Synthetic PREP eligibility inputs, never an injected BUY
                # intent. Actual opportunity and entry strategy still decide.
                row.update(entry_component="pullback",pullback_score=row["score"],
                    independent_entry_contract_v1=True,entry_signal_proof_source="completed_daily_ohlcv",
                    pullback_pass=True,pullback_completed_close=100.0)
        contract={"market":"US","env":"practice","trade_date":TD,"contract_ok":True,
                  "entry_can_proceed":1,"run_revision":"a"*40,
                  "final30_hash":_compute_final30_hash({"final30_scored":rows})}
        contract_path=tmp_path/"prep_contract.json";final_path=tmp_path/"final30_scored.json"
        contract_path.write_text(json.dumps(contract));final_path.write_text(json.dumps({"env":"practice","trade_date":TD,"final30_scored":rows}))
        monkeypatch.setattr(path_contract,"us_prep_contract_path",lambda *_:contract_path)
        monkeypatch.setattr(path_contract,"us_final30_scored_path",lambda *_:final_path)
        at=NOW.astimezone(ZoneInfo("America/New_York"))
        lock_stats=observer.publish_prep_collection_priority(env="practice",scope=verified_scope,trade_date=TD,rows=rows,
              contract=contract,now_epoch=at.replace(hour=8,minute=30).timestamp())
        assert (lock_stats["hot"],lock_stats["warm"])==(4,4),lock_stats
        # Preserve original TTL and exact account/epoch/hash proof. The test
        # replays Dec29 market time, not the later CI host wall clock. Bind
        # only the observer explicit clock input; verify a genuinely expired
        # lock still fails with the same native reason.
        real_locked_prep=observer.locked_prep_entry_pairs
        with pytest.raises(ValueError,match="PREP_LOCK_EXPIRED"):
            real_locked_prep(env="practice",scope=verified_scope,trade_date=TD,
                             now_epoch=(at+timedelta(days=2)).timestamp())
        def locked_at_fixture_market_time(*args,**kwargs):
            kwargs.setdefault("now_epoch",provider.decision_now.timestamp())
            return real_locked_prep(*args,**kwargs)
        monkeypatch.setattr(observer,"locked_prep_entry_pairs",locked_at_fixture_market_time)
        assert len(locked_at_fixture_market_time(env="practice",scope=verified_scope,trade_date=TD))==8
        db=observer.open_store(observer.store_path(env="practice",account_scope=verified_scope,trade_date=TD))
        try:
            first=at.replace(hour=9,minute=30,second=0,microsecond=0)
            for row in rows:
                bars=[]
                for offset in range(50):
                    minute=first+timedelta(minutes=offset)
                    bars.append(dict(xymd=minute.strftime("%Y%m%d"),xhms=minute.strftime("%H%M%S"),
                         open="100.00",high="105.00" if case_kind in {"strategy_ws","strategy_ws_guarded","strategy_ws_guarded_minute","readonly_probe","bounded_balance_probe"} and row["symbol"]=="GD" and offset<30 else "100.25",low="99.95",last="100.00",evol="1000",eamt="100000"))
                assert observer.persist_bars(db,trade_date=TD,symbol=row["symbol"],owner="US_STANDARD",
                       native_rows=bars,now_et=at)==50
        finally:db.close()
    scope=repos._us_execution_claim_scope();assert scope["trading_epoch_id"]==EPOCH
    generation=str(uuid.uuid4());monkeypatch.setenv("US_STAGE4_EXPECTED_GENERATION",generation)
    context=mp.get_context("fork")
    parent,child=context.Pipe()
    process=context.Process(target=worker_child,args=(engine,provider,scope,generation,child),daemon=True)
    process.start();child.close()
    monkeypatch.setenv("US_STAGE4_WORKER_PID",str(process.pid))
    monkeypatch.setenv("US_STAGE4_WORKER_START_TICKS",worker.stage4_process_start_ticks(process.pid))
    captured={}
    hits={}
    def instrument(module,name,key,success):
        fn=getattr(module,name)
        from functools import wraps
        @wraps(fn)
        def wrap(*args,**kwargs):
            out=fn(*args,**kwargs)
            hits[key+"_called"]=hits.get(key+"_called",0)+1
            if success(out): hits[key+"_hit"]=hits.get(key+"_hit",0)+1
            return out
        monkeypatch.setattr(module,name,wrap)
    import importlib
    for mod,name,key,success in (
       ("trader.us.trend_exact_row_save","try_save_exact_trend_leaf","trend",lambda out:out is not None),
       ("trader.us.atomic_hwm_noop","take_committed_noop","hwm",lambda out:out is not None),
       ("trader.us.pb1.exit_risk_newest_day","load_exit_risk_candidates","risk",lambda out:out is not None and bool(out[1])),
       ("trader.us.lifecycle_exact_noop_read","read_exact_same_day_lifecycle","lifecycle",lambda out:out is not None),
       ("trader.us.execution.v3_stage_truth","_read_stage_states_with_current_scope","v3",lambda out:out is not None),
       ("trader.us.original_buy_lineage","stage4_pending_buy_refresh_symbols","pending",lambda out:bool(out)),
       ("trader.us.execution.account_authority","practice_standard_new_buy_fastpath","buy_preclaim",lambda out:out is True),
    ):
        try: module=importlib.import_module(mod);getattr(module,name)
        except (ModuleNotFoundError,AttributeError):continue
        instrument(module,name,key,success)
    passes=[];sell_observed={};protection_callbacks=[]
    orig_generate=us_exit_engine.generate_exit_intents
    from functools import wraps
    @wraps(orig_generate)
    def observe_generate(*a,**kw):
        callback=kw.get("on_sell_ready")
        if callback:
            def observed(intent,mono):
                if intent.get("side")=="SELL":sell_observed.setdefault(str(intent.get("symbol")),float(mono))
                return callback(intent,mono)
            kw["on_sell_ready"]=observed
        coverage_cb=kw.get("on_protection_evaluated")
        if coverage_cb:
            def observe_coverage(pos,outcome,completed):
                try:
                    from trader.us.runner import protection_coverage as pc
                    from trader.us.entry_exit_contract import us_entry_exit_contract_integrity_state
                    quote=pos.get("exit_quote_evidence") or {}
                    # Synthetic fixture only; no account/raw identity logged.
                    key=pc._key(pos)
                    at=quote.get("asof_epoch")
                    if not isinstance(at,(int,float)):
                        try:at=datetime.fromisoformat(str(quote.get("asof")).replace("Z","+00:00")).timestamp()
                        except (ValueError,TypeError):at=None
                    protection_callbacks.append(dict(symbol=pos.get("symbol"),outcome=outcome,completed=completed,
                         identity_token=hashlib.sha256(repr(key).encode()).hexdigest() if key else None,
                         qty=pos.get("qty"),quote_source=quote.get("source"),quote_quality=quote.get("quality"),
                         quote_age_seconds=time.time()-at if at is not None else None,
                         quote_price=quote.get("price"),resolved_price=pos.get("resolved_current_price"),
                         resolved_entry_price=pos.get("resolved_entry_price"),
                         contract_state=us_entry_exit_contract_integrity_state(pos,pos.get("meta")),
                         exit_resolution_failed=bool(pos.get("exit_resolution_failed")),
                         visibility=pos.get("epoch_visibility_status")))
                except Exception as diagnostic_failure:
                    protection_callbacks.append(dict(symbol=pos.get('symbol') if isinstance(pos,dict) else None,diagnostic_error=type(diagnostic_failure).__name__))
                return coverage_cb(pos,outcome,completed)
            kw["on_protection_evaluated"]=observe_coverage
        result=orig_generate(*a,**kw)
        passes.append({"trend":bool(kw.get("include_trend_time",True)),
             "symbols":sorted(x["symbol"] for x in kw.get("prepared_snapshots",[])),
             "intents":[(x.get("symbol"),x.get("side"),x.get("qty")) for x in result]})
        return result
    monkeypatch.setattr(us_exit_engine,"generate_exit_intents",observe_generate)
    def sql_counter(conn,cur,stmt,params,ctx,many):
        time.sleep(.002)
        verb=str(stmt).lstrip().split(maxsplit=1)[0].upper()
        captured[verb]=captured.get(verb,0)+1
        for key,value in row_hits(stmt).items():
            if value: captured[key]=captured.get(key,0)+1
    def ready(command="cycle",allow_pending=False):
        parent.send(command);assert parent.poll(45),"real Stage4 child did not return READY"
        status,result=parent.recv();assert status=="OK",result
        health=worker.read_worker_health();assert health["worker_state"]=="READY"
        if not allow_pending: assert int(health["unresolved_count"])==0,health
        return result
    def tick(i,interval=1,**gates):
        provider.decision_now=NOW+timedelta(seconds=65*i)
        return trade_tick_runner.run_trade_tick(session=gates.pop("session","am"),env="practice",offline=False,tick_index=i,
           balance_reconcile_interval=interval,kis_order_allowed=True,prep_status_cache=prep,
           locked_watchlist_cache=rows,prep_cache_source="test",watchlist_cache_source="test",
           entry_can_proceed=gates.pop("entry_can_proceed",True),exit_can_proceed=True,**gates)
    try:
        if case_kind in {"strategy_ws","strategy_ws_guarded","strategy_ws_guarded_minute","readonly_probe","bounded_balance_probe"}:
            # Actual native HDFSCNT0 parser + subscription/ACK + collector
            # _handle/_reply and Unix socket client. No KIS connection or
            # invented market evidence; only transport is simulated.
            import asyncio,socket,threading,tempfile
            from trader.marketdata import kis_ws_price,us_ws_collector
            from trader.us.data_provider import USDataProvider as _ProductionProvider
            guarded=case_kind in {"strategy_ws_guarded","strategy_ws_guarded_minute","readonly_probe","bounded_balance_probe"}
            if guarded: provider.native_source=True
            service=kis_ws_price.KisWebSocketPriceService()
            for k,v in {"KIS_WS_PRICE_TEST_ENABLE":"1","KIS_WS_PRICE_ENABLED":"1",
                    "KIS_HTTP_ENABLED":"1","US_KIS_HTTP_ENABLED":"1","STRATEGY_MODE":"LIVE",
                    "US_WS_COLLECTOR_ENABLED":"1"}.items(): monkeypatch.setenv(k,v)
            for k in ("KIS_EXPLICIT_OFFLINE","DIAG_KIS_CALLS_ENABLED","MINERVINI_ONLY",
                      "US_PREP_SCAN_NO_WS"):monkeypatch.delenv(k,raising=False)
            # Simulate connected transport only; production source parser and
            # every identity/quote/age/ACK check stay real.
            service._connected.set()
            ws_gen="fixture-"+uuid.uuid4().hex
            service._connection_generation=ws_gen
            gen="fixture-collector-"+uuid.uuid4().hex
            monkeypatch.setattr(service,"_ensure_started",lambda:None)
            actual_get_quote=us_ws_collector.get_quote
            # Remove previous fixture-only unavailable quote mock, not a
            # production safety gate.
            if getattr(actual_get_quote,"__module__","")!=us_ws_collector.__name__:
                import importlib
                # Recover the original implementation captured at module import
                # below, before fixture-level REST-only override.
                actual_get_quote=original_collector_get_quote
            monkeypatch.setattr(us_ws_collector,"get_quote",actual_get_quote)
            # Real local Unix domain socket, no address/credentials from host.
            stopped=threading.Event()
            with tempfile.TemporaryDirectory(prefix="usws-fixture-") as socket_dir:
                path=Path(socket_dir)/"native.sock"
                monkeypatch.setattr(us_ws_collector,"socket_path",lambda _env:path)
                server=socket.socket(socket.AF_UNIX,socket.SOCK_STREAM)
                server.bind(str(path));server.listen(8);server.settimeout(.1)
                worker_errors=[]
                def listener():
                    while not stopped.is_set():
                        try: conn,_=server.accept()
                        except socket.timeout: continue
                        except OSError: break
                        try:
                            with conn: us_ws_collector._handle(conn,env="practice",generation=gen,service=service)
                        except Exception as exc: worker_errors.append(type(exc).__name__)
                reader=threading.Thread(target=listener,daemon=True);reader.start()
                try:
                    venue={s:"NASDAQ" for s in HOLD[:count]}
                    venue.update({r["symbol"]:r["exchange"] for r in rows})
                    first=NOW.astimezone(ZoneInfo("America/New_York")).replace(hour=9,minute=30,second=0,microsecond=0)
                    def pricebar(symbol,offset):
                        close=100.
                        if symbol=="GD" and offset>=54:
                            close=round(99.+.1*(offset-54),4)
                        low=round(close-.05,4)
                        high=105. if symbol=="GD" and offset<30 else round(close+.25,4)
                        return close,low,high
                    def native_frame(symbol,exchange,last,stamp,spread=.01):
                        ny=stamp.astimezone(ZoneInfo("America/New_York"));kst=stamp.astimezone(ZoneInfo("Asia/Seoul"))
                        prefix=service.us_subscription_key(symbol,exchange)
                        fields=[prefix,"4",ny.strftime("%Y%m%d"),ny.strftime("%Y%m%d"),ny.strftime("%H%M%S"),
                           kst.strftime("%Y%m%d"),kst.strftime("%H%M%S"),str(last),str(last+.25),str(last-.05),
                           str(last),"2","0","0",f"{last-spread:.2f}",f"{last+spread:.2f}"]
                        fields+=["0"]*(25-len(fields))
                        return "^".join(fields)
                    async def publish(stamp,positive_occurs,hard_probe=False,wide_symbol=None,omit_hold=False):
                        # Real broker subscribe ACK and raw bundled quote.
                        frames=[]
                        for symbol,exchange in venue.items():
                            if omit_hold and symbol in HOLD:continue
                            assert service.subscribe_us(symbol,exchange)
                            key=service.us_subscription_key(symbol,exchange)
                            await service._handle_message(None,json.dumps({"header":{"tr_id":service.US_TR_ID,"tr_key":key},"body":{"rt_cd":"0"}}))
                            last=(pricebar(symbol,int((stamp.astimezone(ZoneInfo("America/New_York")).replace(second=0,microsecond=0)-first).total_seconds()//60)-1)[0]
                                  if symbol in CAND and positive_occurs else 100.)
                            if hard_probe and symbol=="AAPL": last=90.
                            provider.quote_override[symbol]=last
                            frames.append(native_frame(symbol,exchange,last,stamp,spread=(1. if symbol==wide_symbol else .01)))
                        await service._handle_message(None,"0|"+service.US_TR_ID+"|"+str(len(frames))+"|"+"^".join(frames))
                    positive_call=None
                    guard_monitor=None
                    guard_admitted=None
                    guard_prior=None
                    has_current=False
                    if guarded:
                        import ast,inspect
                        from trader.us.runner import trade_session_runner
                        from trader.us.runner.protection_coverage_store import PersistentProtectionCoverage
                        from trader.us.utils.session_guard import _child_fence_scope
                        guard_admitted=_child_fence_scope("practice")
                        guard_monitor=PersistentProtectionCoverage(directory=tmp_path/"ws-coverage",
                             scope={**guard_admitted,"trading_epoch_id":EPOCH},trade_date=TD,session="am",now=time.monotonic())
                        tree=ast.parse(inspect.getsource(trade_session_runner))
                        has_current="require_protection_coverage" in inspect.signature(trade_tick_runner.run_trade_tick).parameters
                        if has_current:
                            guard=next(n for n in ast.walk(tree) if isinstance(n,ast.If)
                                and ast.unparse(n.test)=="_coverage_monitor is not None and (not target_is_injected)"
                                and "prior_protection_balance_proof" in ast.unparse(n))
                        else:
                            guard=next(n for n in ast.walk(tree) if isinstance(n,ast.If)
                                and ast.unparse(n.test)=="_coverage_at_submit and _coverage_at_submit.get('entry_blocked')"
                                and "entry_can_proceed" in ast.unparse(n))
                        compiled_guard=compile(ast.Module(body=[guard],type_ignores=[]),"<actual-native-ws-parent-dispatch>","exec")
                    def exact_guarded_tick(i,minute_focus=None):
                        nonlocal guard_prior
                        if not guarded:return tick(i),None
                        prep_result=prep["result"]
                        allowed=bool(prep_result.get("entry_can_proceed") and prep_result.get("trade_can_proceed"))
                        prior=guard_monitor.check(time.monotonic(),force=True)
                        original=dict(entry_can_proceed=allowed,session_entry_allowed=allowed,
                            tqqq_policy_override_allowed=False,entry_block_reason=str(prep_result.get("trade_block_reason") or ""))
                        ns={"_coverage_monitor":guard_monitor,"target_is_injected":False,
                            "_coverage_at_submit":prior,"tick_kwargs":original,"session_account_scope":guard_admitted,
                            "logger":logging.getLogger("native_ws_parent"),"_coverage_prior_balance_proof":guard_prior}
                        exec(compiled_guard,ns)
                        proof_args=ns["tick_kwargs"]
                        if has_current:
                            assert proof_args.get("require_protection_coverage") is True and proof_args["entry_can_proceed"]==allowed
                            proof_args["protection_progress"]=lambda evidence:guard_monitor.observe_progress(
                                {"protection_coverage":evidence},time.monotonic())
                        bounded_before=bounded_read_calls.value
                        native_before=native_balance_http.value
                        result=tick(i,session_run_id="native-ws-guarded",session_generation=1,
                            tick_id="native-ws-guarded-"+str(i),
                            **({"hot_focus":minute_focus} if minute_focus is not None else {}),**proof_args)
                        actual_bounded=bounded_read_calls.value-bounded_before
                        if bounded_native_installed and case_kind in {"strategy_ws_guarded","strategy_ws_guarded_minute","bounded_balance_probe"}:
                            assert actual_bounded==1,("exact full native acquisition not reached",i,result.get("reason"))
                        print("US_P0_BOUND_844_ACTUAL_ENTRY="+json.dumps(dict(case_kind=case_kind,count=count,tick=i,actual_bounded_reads=actual_bounded,native_balance_http_delta=native_balance_http.value-native_before)),flush=True)
                        guard_prior=result.get("_protection_balance_proof")
                        snapshot=guard_monitor.observe_tick(result,time.monotonic())
                        evidence=result.get("protection_coverage") or {}
                        qualified=sum(row.get("status")=="VALID_EVALUATION" for row in evidence.get("evaluations",[]))
                        summary=dict(current_proof_required=has_current,prior_blocked=bool(prior.get("entry_blocked")),
                            entry_blocked=bool(snapshot.get("entry_blocked")),qualified=qualified,
                            authoritative=bool(evidence.get("roster_authoritative")),
                            full=bool(evidence.get("roster_full_snapshot")),status=snapshot.get("status"),
                            max_gap_sec=snapshot.get("max_gap_sec"))
                        return result,summary
                    if guarded:
                        # A real initial HOLD Tick opens baseline's prior gate.
                        # This warmup precedes measured candidate bars; no
                        # fabricated coverage, source or minute result.
                        ready()
                        provider.decision_now=NOW
                        start_virtual=NOW.timestamp();start_real=time.monotonic()
                        with monkeypatch.context() as local_clock:
                            local_clock.setattr(time,"time",lambda:start_virtual+time.monotonic()-start_real)
                            asyncio.run(publish(NOW,False))
                            warm,coverage=exact_guarded_tick(0)
                        print("US_P0_WS_GUARD_WARMUP="+json.dumps(coverage,sort_keys=True),flush=True)
                        assert not broker.calls,coverage
                    if case_kind=="bounded_balance_probe":
                        assert has_current and coverage["qualified"]==count and coverage["authoritative"],coverage
                        from trader.us.runner import tick_process
                        from trader.us.execution import kis_us_client
                        proposed=bounded_native_installed
                        assert proposed==(os.getenv("US_READY_GAP_PROPOSED")=="1"),"wrong exact source tree"
                        unavailable=os.getenv("US_READY_GAP_SOURCE_UNAVAILABLE")=="1"
                        warm_times={tuple(k):float(v[1]) for k,v in guard_monitor.tracker._last.items()
                                    if k in guard_monitor.tracker._active and v[1] is not None}
                        assert len(warm_times)==count,warm_times
                        clock0=time.monotonic;start=clock0();scale=5.
                        def vc():return start+(clock0()-start)*scale
                        def wall():return NOW.timestamp()+vc()-start
                        fctx=mp.get_context("fork");raw_calls=fctx.Value("i",0);delay_started=fctx.Event()
                        raw_get=broker.get_us_balance
                        warm_calls=fctx.Value("i",0)
                        def prewarm(raw,normalized):
                            if normalized.get("balance_complete") is True:
                                with warm_calls.get_lock():warm_calls.value+=1
                            return NativeProvider._prewarm_verified_us_holdings(provider,raw,normalized)
                        provider._prewarm_verified_us_holdings=prewarm
                        original_get=provider.get_balance
                        def canonical_legacy_balance(*a,**kw):
                            result=original_get(*a,**kw)
                            if result.get("balance_complete") is True:prewarm(result["raw_balance"],result)
                            return result
                        if not proposed:provider.get_balance=canonical_legacy_balance
                        def controlled_native(**kw):
                            with raw_calls.get_lock():
                                raw_calls.value+=1;n=raw_calls.value
                            if n==1:
                                delay_started.set();deadline=vc()+65.
                                while vc()<deadline:time.sleep(.05)
                            if unavailable:return {"rt_cd":"1","balance_complete":False,"balance_authoritative":False}
                            return raw_get(**kw)
                        class NativeFactory:
                            def __new__(cls,*a,**kw):return broker
                        actual_tick=trade_tick_runner.run_trade_tick
                        def actual_child(**kw):
                            engine.dispose(close=False)
                            result=actual_tick(**kw)
                            return {**result,"_validation_native_fake_posts":copy.deepcopy(broker.calls),
                                    "_validation_native_sell_mono":broker.sell_boundary}
                        last_pub=-float("inf")
                        def poll():
                            nonlocal last_pub
                            at=vc()
                            if at-last_pub>=2.:
                                last_pub=at
                                asyncio.run(publish(NOW+timedelta(seconds=at-start),False,hard_probe=True))
                            guard_monitor.check(vc())
                        def kwargs(i,entry_allowed):
                            return dict(session="am",env="practice",offline=False,tick_index=i,
                                balance_reconcile_interval=1,kis_order_allowed=True,prep_status_cache=prep,locked_watchlist_cache=rows,
                                prep_cache_source="test",watchlist_cache_source="test",exit_can_proceed=True,
                                session_run_id="bounded-native",session_generation=1,tick_id="bounded-native-"+str(i),
                                entry_can_proceed=entry_allowed,session_entry_allowed=entry_allowed,
                                require_protection_coverage=True,protection_account_scope=guard_admitted)
                        # Only the read-only transport child uses fork test
                        # injection; default production spawn remains in
                        # proposed helper and actual main Tick process reaped.
                        with monkeypatch.context() as m:
                            m.setattr(time,"monotonic",vc);m.setattr(time,"time",wall)
                            m.setenv("US_SHARED_KIS_LIMITER_ENABLED","1")
                            m.setattr(broker,"get_us_balance",controlled_native)
                            m.setattr(kis_us_client,"KisUSClient",NativeFactory)
                            if proposed:
                                from trader.us.runner import bounded_native_balance
                                m.setattr(bounded_native_balance,"_context",lambda:fctx)
                            ready();poll();t=vc();real=time.perf_counter()
                            first=tick_process.run_tick_in_process(actual_child,kwargs=kwargs(1,True),timeout_sec=360,
                                observe_while_running=poll,observe_protection_progress=lambda e:guard_monitor.observe_progress(e,vc()),
                                mp_context=fctx,fence_account_scope=guard_admitted)
                            first_wall=vc()-t;first_real=time.perf_counter()-real;first_result=first.result
                            first_snapshot=guard_monitor.observe_tick(first_result,vc())
                            first_evidence=first_result.get("protection_coverage") or {}
                            first_posts=first_result.get("_validation_native_fake_posts",[])
                            assert delay_started.is_set(),first_result
                            next_result=None;next_wall=None;next_snapshot=None
                            if proposed:
                                assert first_result["reason"]=="US_PRE_ROUTE_NATIVE_BALANCE_UNAVAILABLE" and first_result["reader_reaped"] is True and first_result["current_tick_no_submit_proven"] is True and not first_posts,first_result
                                assert first_wall<22.,first_wall
                                # Serial isolated recovery proof: test runs
                                # next protective-only Tick after 5 virtual
                                # seconds. Actual product scheduler AST and
                                # cadence tested; full parent loop not executed.
                                from trader.us.runner.session_cadence import SessionCadence
                                from trader.us.runner.bounded_native_balance import RetryAdmission
                                cadence=SessionCadence(t,300.)
                                regular=cadence.begin(t);assert regular.consumed and regular.slot_index==0
                                admission=RetryAdmission()
                                # Extract actual parent production offer/take and
                                # entry-permission update from same patched tree.
                                ast_tree=ast.parse(inspect.getsource(trade_session_runner))
                                offer=next(n for n in ast.walk(ast_tree) if isinstance(n,ast.If)
                                    and "_native_balance_retry.offer" in ast.unparse(n)
                                    and "_scheduled_window is not None" in ast.unparse(n)
                                    and not any(isinstance(x,ast.Try) for x in ast.walk(n)))
                                from types import SimpleNamespace
                                nowdt=NOW
                                admission_env={"_cadence":cadence,"_scheduled_window":True,"_reconcile_mode":"WORKER",
                                    "_native_recheck_for_tick":False,"_native_balance_retry":admission,
                                    "tick_result":first_result,"graceful_deadline":nowdt+timedelta(seconds=300),
                                    "_now_ny":lambda _:nowdt}
                                exec(compile(ast.Module(body=[offer],type_ignores=[]),"<actual-parent-retry-admission>","exec"),admission_env)
                                assert admission.pending_slot==0
                                end=vc()+5.
                                while vc()<end:poll();time.sleep(.05)
                                take=next(n for n in ast.walk(ast_tree) if isinstance(n,ast.Assign) and "_native_balance_retry.take(" in ast.unparse(n))
                                # Preserve native retry when an already scheduled
                                # independent protective wake has priority.
                                compiled_take=compile(ast.Module(body=[take],type_ignores=[]),"<actual-parent-retry-take>","exec")
                                admission_env["_wakeup_for_tick"]="EXISTING_PROTECTIVE_WAKE"
                                exec(compiled_take,admission_env)
                                assert not admission_env["_native_recheck_for_tick"] and admission.pending_slot==0
                                admission_env["_wakeup_for_tick"]=None
                                exec(compiled_take,admission_env)
                                assert admission_env["_native_recheck_for_tick"] and not admission.take(seconds_until_cutoff=200)
                                late=RetryAdmission()
                                assert late.offer(first_result,slot=0,isolated_child_reaped=True,seconds_until_cutoff=200)
                                assert not late.take(seconds_until_cutoff=24.9) and late.pending_slot is None
                                # Existing parent protective followups stay ahead
                                # of native retry and neither is silently dropped.
                                parent_source=inspect.getsource(trade_session_runner)
                                sleep_branch=parent_source.index("if _native_balance_retry.pending_slot is not None:")
                                assert parent_source.rfind("if _active_protective_followup is not None:",0,sleep_branch)>0
                                assert parent_source.rfind("if (_entry_profit_followup is not None",0,sleep_branch)>0
                                retry=cadence.begin(vc(),protective=True)
                                assert not retry.consumed and cadence.next_index==1
                                assert not admission.offer(first_result,slot=0,isolated_child_reaped=True,seconds_until_cutoff=200)
                                assert not RetryAdmission().offer(dict(first_result,reader_reaped=False),slot=0,isolated_child_reaped=True,seconds_until_cutoff=200)
                                assert not RetryAdmission().offer(dict(first_result,orders_sent=1),slot=0,isolated_child_reaped=True,seconds_until_cutoff=200)
                                flags=next(n for n in ast.walk(ast_tree) if isinstance(n,ast.If) and ast.unparse(n.test)=="_native_recheck_for_tick" and "balance_reconcile_interval=1" in ast.unparse(n))
                                admission_env["tick_kwargs"]={}
                                exec(compile(ast.Module(body=[flags],type_ignores=[]),"<actual-parent-retry-flags>","exec"),admission_env)
                                assert admission_env["tick_kwargs"]==dict(entry_can_proceed=False,tqqq_policy_override_allowed=False,session_entry_allowed=False,balance_reconcile_interval=1,entry_block_reason="NATIVE_BALANCE_PROTECTION_RECHECK")
                                print("US_BOUNDED_RETRY_ADMISSION="+json.dumps(dict(slot=0,next_index=cadence.next_index,one_retry=True,unknown_or_unreaped_denied=True,buy=False)),flush=True)
                                ready();poll()
                                retry_kwargs=kwargs(2,False);retry_kwargs.update(admission_env["tick_kwargs"])
                                next_tick=tick_process.run_tick_in_process(actual_child,kwargs=retry_kwargs,timeout_sec=360,
                                    observe_while_running=poll,observe_protection_progress=lambda e:guard_monitor.observe_progress(e,vc()),
                                    mp_context=fctx,fence_account_scope=guard_admitted)
                                next_wall=vc()-t;next_result=next_tick.result
                                next_snapshot=guard_monitor.observe_tick(next_result,vc())
                            posts=(next_result if next_result is not None else first_result).get("_validation_native_fake_posts",[])
                            sell_boundary=(next_result if next_result is not None else first_result).get("_validation_native_sell_mono")
                            end_result=next_result if next_result is not None else first_result
                            end_snapshot=next_snapshot if next_snapshot is not None else first_snapshot
                            end_evidence=end_result.get("protection_coverage") or {}
                            first_qualified=sum(e.get("status")=="VALID_EVALUATION" for e in first_evidence.get("evaluations",[]))
                            end_qualified=sum(e.get("status")=="VALID_EVALUATION" for e in end_evidence.get("evaluations",[]))
                            end_times={tuple(e["key"]):float(e["evaluated_mono"]) for e in end_evidence.get("evaluations",[])
                                       if e.get("status")=="VALID_EVALUATION" and tuple(e["key"]) in warm_times}
                            measured_gaps=[end_times[k]-warm_times[k] for k in end_times]
                            report=dict(count=count,case_rep=case_rep,proposed=proposed,unavailable=unavailable,first_status=first_result.get("status"),
                                first_qualified=first_qualified,end_qualified=end_qualified,
                                end_authoritative=bool(end_evidence.get("roster_authoritative")),
                                full_observation_gap_sec=end_snapshot.get("max_gap_sec"),
                                actual_native_full_roster_gap_sec=max(measured_gaps) if len(end_times)==count else None,
                                full_roster_match_count=len(end_times),
                                max_confirmed_gap_sec=end_snapshot.get("max_confirmed_gap_sec"),
                                end_full_roster=bool(end_evidence.get("roster_full_snapshot")),
                                total_path_actual=time.perf_counter()-real,
                                first_reason=first_result.get("reason"),first_wall_virtual=first_wall,first_wall_actual=first_real,
                                reader_reaped=first_result.get("reader_reaped"),first_posts=first_posts,next_wall_virtual=next_wall,
                                native_calls=raw_calls.value,prewarm_calls=warm_calls.value,posts=posts,signal_to_fake_http_virtual=(sell_boundary-t if sell_boundary is not None else None),
                                next_status=(next_result or {}).get("status"),scheduler_wired=proposed,scheduler_parent_ast_tested=proposed)
                            print("US_BOUNDED_NATIVE_PROBE="+json.dumps(report,sort_keys=True),flush=True)
                            assert not any(x[0]=="BUY" for x in posts) and len(set(tuple(x) for x in posts))==len(posts),report
                            if unavailable:assert not posts and warm_calls.value==0,report
                            else:
                                assert warm_calls.value>=1,report
                                assert len(posts)==1 and posts[0][:3]==("SELL","AAPL",6),report
                                if proposed:
                                    assert report["signal_to_fake_http_virtual"]<60.,report
                                    assert end_qualified==count and report["end_authoritative"] and report["end_full_roster"],report
                                    assert report["actual_native_full_roster_gap_sec"] is not None and 0<=report["actual_native_full_roster_gap_sec"]<=60.,report
                            if not proposed:assert first_wall>=65.,report
                        if proposed and count==5 and case_rep==0 and not unavailable:
                            # Real spawn bootstrap with importable synthetic
                            # authorized native factory, no fork monkeypatch.
                            import ctypes
                            from trader.us.execution.tick_context import TickExecutionContext
                            from trader.us.runner import bounded_native_balance as bounded
                            def new_context(tick):
                                return TickExecutionContext(trade_date=TD,session="am",session_run_id="spawn-fixture",
                                    session_generation=1,tick_id=tick,deadline=time.monotonic()+50.)
                            with monkeypatch.context() as spawn_env:
                                spawn_env.setenv("US_SHARED_KIS_LIMITER_ENABLED","1")
                                # Restore genuine production spawn after fork-only
                                # earlier deterministic main Tick warmup.
                                spawn_env.setattr(bounded,"_context",lambda:mp.get_context("spawn"))
                                assert bounded._context().get_start_method()=="spawn"
                                context=new_context("spawn-1")
                                real=bounded.read_bounded(env="practice",admitted_scope=guard_admitted,context=context,timeout=15.,
                                    _source_reader=spawn_synthetic_native_source)
                                assert real.identity["tick_id"]=="spawn-1"
                                oldctx=provider._tick_context
                                provider._tick_context=new_context("wrong-tick")
                                try:
                                    with pytest.raises(bounded.NativeBalanceUnavailable):real.consume(provider)
                                    provider._tick_context=context
                                    result=real.consume(provider);assert result["balance_authoritative"] is True
                                    with pytest.raises(bounded.NativeBalanceUnavailable):real.consume(provider)
                                finally:provider._tick_context=oldctx
                                # Real reconcile boundary must propagate typed receipt
                                # failure rather than return a fallback TEMP_ERROR.
                                from trader.us.execution.reconcile import reconcile_positions
                                provider._tick_context=new_context("wrong-reconcile-tick")
                                try:
                                    with pytest.raises(bounded.NativeBalanceUnavailable):
                                        reconcile_positions(provider=provider,trade_date=TD,bounded_native_receipt=real)
                                finally:provider._tick_context=oldctx
                                def generic_failure(*a,**kw):
                                    raise RuntimeError("fixture unclassified source failure")
                                for owner,key in ((bounded,"_scope"),(bounded.socket,"socketpair"),(bounded,"_context")):
                                    with monkeypatch.context() as fault:
                                        fault.setattr(owner,key,generic_failure)
                                        with pytest.raises(bounded.NativeBalanceUnavailable) as failed:
                                            bounded.read_bounded(env="practice",admitted_scope=guard_admitted,
                                                context=new_context("construction-failure"),timeout=15.,
                                                _source_reader=spawn_synthetic_native_source)
                                        assert failed.value.reaped, key
                                class AmbiguousProcess:
                                    def start(self):raise RuntimeError("fixture process creation ambiguity")
                                    def is_alive(self):raise RuntimeError("fixture process state unknown")
                                class AmbiguousContext:
                                    def Process(self,*a,**kw):return AmbiguousProcess()
                                with monkeypatch.context() as fault:
                                    fault.setattr(bounded,"_context",lambda:AmbiguousContext())
                                    with pytest.raises(bounded.NativeBalanceUnavailable) as failed:
                                        bounded.read_bounded(env="practice",admitted_scope=guard_admitted,
                                             context=new_context("process-unknown"),timeout=15.,_source_reader=spawn_synthetic_native_source)
                                    assert failed.value.reaped is False
                                print("US_BOUNDED_TYPED_FAULTS="+json.dumps(dict(typed_scope=True,typed_socketpair=True,typed_context=True,typed_reconcile=True,unverified_process_fences=True)),flush=True)
                                # Native age and acquisition deadline include real
                                # synchronous canonical scope DB proof time. No stale
                                # cache install after a slow exact DB recheck.
                                original_scope=bounded._scope
                                def scope_delay(seconds):
                                    def delayed(scope):
                                        result=original_scope(scope);time.sleep(seconds);return result
                                    return delayed
                                age_ctx=new_context("delayed-receipt")
                                age_receipt=bounded.read_bounded(env="practice",admitted_scope=guard_admitted,
                                    context=age_ctx,timeout=15.,_source_reader=spawn_synthetic_native_source)
                                provider._tick_context=age_ctx
                                age_before=copy.deepcopy(age_ctx.balance_snapshot)
                                try:
                                    with monkeypatch.context() as delay:
                                        delay.setattr(bounded,"_scope",scope_delay(5.10))
                                        with pytest.raises(bounded.NativeBalanceUnavailable) as expired:
                                            age_receipt.consume(provider)
                                        assert expired.value.reaped and age_ctx.balance_snapshot==age_before
                                finally:provider._tick_context=oldctx
                                with monkeypatch.context() as delay:
                                    delay.setattr(bounded,"_scope",scope_delay(15.10))
                                    delay.setattr(bounded,"_context",lambda:(_ for _ in ()).throw(AssertionError("must not launch after expired scope")))
                                    with pytest.raises(bounded.NativeBalanceUnavailable) as expired:
                                        bounded.read_bounded(env="practice",admitted_scope=guard_admitted,
                                            context=new_context("delayed-initial-scope"),timeout=15.,_source_reader=spawn_synthetic_native_source)
                                    assert str(expired.value)=="NATIVE_BALANCE_SCOPE_DEADLINE" and expired.value.reaped
                                parent_scope_reads=0
                                def delayed_final_scope(scope):
                                    nonlocal parent_scope_reads
                                    result=original_scope(scope);parent_scope_reads+=1
                                    if parent_scope_reads==2:time.sleep(15.10)
                                    return result
                                with monkeypatch.context() as delay:
                                    delay.setattr(bounded,"_scope",delayed_final_scope)
                                    with pytest.raises(bounded.NativeBalanceUnavailable) as expired:
                                        bounded.read_bounded(env="practice",admitted_scope=guard_admitted,
                                             context=new_context("delayed-final-scope"),timeout=15.,_source_reader=spawn_synthetic_native_source)
                                    assert str(expired.value)=="NATIVE_BALANCE_FINAL_SCOPE_DEADLINE" and expired.value.reaped and parent_scope_reads==2
                                prewarm_ctx=new_context("delayed-prewarm")
                                prewarm_receipt=bounded.read_bounded(env="practice",admitted_scope=guard_admitted,
                                    context=prewarm_ctx,timeout=15.,_source_reader=spawn_synthetic_native_source)
                                provider._tick_context=prewarm_ctx
                                prewarm_before=copy.deepcopy(prewarm_ctx.balance_snapshot)
                                try:
                                    with monkeypatch.context() as delay:
                                        delay.setattr(provider,"_prewarm_verified_us_holdings",lambda *a:time.sleep(5.10))
                                        with pytest.raises(bounded.NativeBalanceUnavailable) as expired:
                                            prewarm_receipt.consume(provider)
                                        assert str(expired.value)=="NATIVE_BALANCE_RECEIPT_STALE_AFTER_PREWARM" and prewarm_ctx.balance_snapshot==prewarm_before
                                finally:provider._tick_context=oldctx
                                print("US_BOUNDED_SCOPE_CLOCK="+json.dumps(dict(initial_scope_15s_denied=True,final_scope_15s_denied=True,receipt_scope_5s_denied=True,prewarm_5s_denied=True,stale_cache_install=False)),flush=True)
                                # Spawned read-only worker ignores TERM. Hard
                                # deadline escalates and verified reap.
                                pidpath=tmp_path/"spawn-reader-pid"
                                spawn_env.setenv("US_FIXTURE_SPAWN_PID_FILE",str(pidpath))
                                began_real=time.monotonic()
                                with pytest.raises(bounded.NativeBalanceUnavailable) as fail:
                                    bounded.read_bounded(env="practice",admitted_scope=guard_admitted,context=new_context("spawn-timeout"),
                                        timeout=7.,_source_reader=spawn_kill_resistant_native_source)
                                assert fail.value.reaped and pidpath.exists() and time.monotonic()-began_real<9
                                pid=int(pidpath.read_text());assert not Path(f"/proc/{pid}").exists(),"reader not reaped"
                                pidpath.unlink()
                                # Immediate cancellation on actual running spawn
                                # reader; do not spend remainder of 20s budget.
                                import threading
                                cancel_ctx=new_context("cancel-active")
                                def cancel_on_native_start():
                                    deadline=time.monotonic()+10.
                                    while not pidpath.exists() and time.monotonic()<deadline:time.sleep(.02)
                                    cancel_ctx.cancellation_token.set()
                                thread=threading.Thread(target=cancel_on_native_start,daemon=True);thread.start()
                                began_real=time.monotonic()
                                with pytest.raises(bounded.NativeBalanceUnavailable) as cancelled:
                                    bounded.read_bounded(env="practice",admitted_scope=guard_admitted,context=cancel_ctx,
                                        timeout=20.,_source_reader=spawn_kill_resistant_native_source)
                                thread.join(1.)
                                assert str(cancelled.value)=="NATIVE_BALANCE_READ_CANCELLED" and cancelled.value.reaped and pidpath.exists() and time.monotonic()-began_real<12
                                pid=int(pidpath.read_text());assert not Path(f"/proc/{pid}").exists(),"cancelled reader not reaped"
                                pidpath.unlink()
                                print("US_BOUNDED_IMMEDIATE_CANCEL="+json.dumps(dict(spawn=True,reaped=True,remaining_read_budget_not_used=True,wall=time.monotonic()-began_real)),flush=True)
                                # Outer actual Tick process-group timeout.
                                # Set only test runner as child subreaper so
                                # orphan PID can be reaped/verified in CI.
                                assert ctypes.CDLL(None).prctl(36,1,0,0,0)==0
                                def outer_target(**kw):
                                    bounded.read_bounded(env="practice",admitted_scope=guard_admitted,context=new_context("outer-timeout"),
                                        timeout=20.,_source_reader=spawn_kill_resistant_native_source)
                                    return {}
                                with pytest.raises(tick_process.TickProcessTimeout):
                                    tick_process.run_tick_in_process(outer_target,kwargs={},timeout_sec=6.,terminate_grace_sec=.2,mp_context=fctx)
                                assert pidpath.exists()
                                pid=int(pidpath.read_text());deadline=time.monotonic()+3.
                                while time.monotonic()<deadline:
                                    try:
                                        if os.waitpid(pid,os.WNOHANG)[0]==pid:break
                                    except ChildProcessError:
                                        if not Path(f"/proc/{pid}").exists():break
                                    time.sleep(.05)
                                assert not Path(f"/proc/{pid}").exists(),"outer reader active/unreaped"
                                print("US_BOUNDED_SPAWN_AND_OUTER_KILL="+json.dumps(dict(scoped=True,one_use=True,wrong_tick_denied=True,kill_resistant_reaped=True,outer_group_reader_reaped=True)),flush=True)
                        return
                    if case_kind=="readonly_probe":
                        assert has_current and coverage["qualified"]==count and coverage["authoritative"],coverage
                        from trader.us.runner import protection_health_watch,tick_process
                        from trader.us.infinite.protection_runtime import TqqqRecoveryWatch
                        from trader.us.runner.protection_readonly_handoff import summarize_observation
                        from trader.us.execution.stage4_lifecycle import wait_for_stage4_ready as exact_wait
                        class WorkerAdapter:
                            def poll(self):return None if process.is_alive() else process.exitcode
                        prior_full={key[5]:(key[6],row[1]) for key,row in guard_monitor.tracker._last.items() if key in guard_monitor.tracker._active}
                        assert len(prior_full)==count and all(x[1] is not None for x in prior_full.values()),prior_full
                        proposed=os.getenv("US_READY_GAP_PROPOSED")=="1"
                        unavailable=os.getenv("US_READY_GAP_SOURCE_UNAVAILABLE")=="1"
                        # Diagnostic real native roster/journal chain. Fail
                        # with exact proof category rather than faking scope.
                        from trader.us.runner.recovery_pb1_hard_stop import native_standard_holdings,read_pb1_native_roster,_prove_chain
                        actual_scope=repos._us_execution_claim_scope()
                        proof=read_pb1_native_roster(engine,actual_scope,TD)
                        native,unknown=native_standard_holdings(broker.get_us_balance(force_refresh=True))
                        assert not unknown
                        chain_errors=[]
                        for pos in proof["positions"]:
                            try:_prove_chain(pos,[row for row in proof["fills"] if row.get("symbol")==pos["symbol"] and row.get("position_cycle_id")==pos["position_cycle_id"]],native[pos["symbol"]],actual_scope,account)
                            except (ValueError,TypeError,KeyError,ArithmeticError) as exc:chain_errors.append((pos["symbol"],str(exc)))
                        print("US_READY_NATIVE_CHAIN_PROBE="+json.dumps(dict(count=count,proof_positions=len(proof["positions"]),proof_fills=len(proof["fills"]),errors=chain_errors)),flush=True)
                        assert len(proof["positions"])==count and not chain_errors,chain_errors
                        if proposed:
                            # Direct real batch IPC stale-event/fresh receipt,
                            # unknown connection and mixed generation negative
                            # controls. Raw HDFSCNT0 clocks are not invented by
                            # consumer. Restore valid source before main delay.
                            pairs=[(symbol,venue[symbol]) for symbol in HOLD[:count]]
                            origin=time.monotonic()
                            with monkeypatch.context() as clock_control:
                                clock_control.setattr(time,"time",lambda:NOW.timestamp()+time.monotonic()-origin)
                                asyncio.run(publish(NOW,False))
                                fresh=us_ws_collector.get_quotes_many(pairs,env="practice",max_age_sec=5,require_native_clock=True)
                                assert len(fresh)==count and all(q["native_exchange_epoch"]>0 for q in fresh.values()),fresh
                                asyncio.run(publish(NOW-timedelta(seconds=20),False))
                                legacy=us_ws_collector.get_quotes_many(pairs,env="practice",max_age_sec=5)
                                stale=us_ws_collector.get_quotes_many(pairs,env="practice",max_age_sec=5,require_native_clock=True)
                                assert len(legacy)==count and not stale,(legacy,stale)
                                service._connection_generation=""
                                asyncio.run(publish(NOW,False))
                                unknown_generation=us_ws_collector.get_quotes_many(pairs,env="practice",max_age_sec=5,require_native_clock=True)
                                assert not unknown_generation
                                service._connection_generation=ws_gen
                                asyncio.run(publish(NOW,False))
                                native_read=service.get_us_quote_with_status
                                calls=[0]
                                def mixed_read(*a,**kw):
                                    q=native_read(*a,**kw);calls[0]+=1
                                    if calls[0]==2:service._connection_generation="fixture-mixed-generation"
                                    return q
                                with monkeypatch.context() as mixed_patch:
                                    mixed_patch.setattr(service,"get_us_quote_with_status",mixed_read)
                                    mixed=us_ws_collector.get_quotes_many(pairs,env="practice",max_age_sec=5,require_native_clock=True)
                                assert calls[0]>=2 and not mixed
                                service._connection_generation=ws_gen
                                asyncio.run(publish(NOW,False))
                                # Largest supported native batch: actual
                                # 16 symbols where fixture roster permits,
                                # both connection and collector at cap128.
                                base_gen=gen;gen="C"*128;service._connection_generation="W"*128
                                asyncio.run(publish(NOW,False))
                                worst_pairs=list(venue.items())[:16]
                                real_reply=us_ws_collector._reply
                                lengths=[]
                                def capture_reply(*a,**kw):
                                    reply=real_reply(*a,**kw)
                                    lengths.append(len(json.dumps(reply,separators=(",",":"),default=str).encode())+1)
                                    return reply
                                t=time.perf_counter()
                                with monkeypatch.context() as cap:
                                    cap.setattr(us_ws_collector,"_reply",capture_reply)
                                    worst=us_ws_collector.get_quotes_many(worst_pairs,env="practice",max_age_sec=5,require_native_clock=True,timeout_sec=.2)
                                worst_elapsed=time.perf_counter()-t
                                assert len(worst)==len(worst_pairs) and len(lengths)==1 and lengths[0]<=16384 and worst_elapsed<=.2,(len(worst),lengths,worst_elapsed)
                                service._connection_generation="W"*129
                                asyncio.run(publish(NOW,False))
                                over=us_ws_collector.get_quotes_many(worst_pairs,env="practice",max_age_sec=5,require_native_clock=True)
                                assert not over
                                gen=base_gen;service._connection_generation=ws_gen
                                asyncio.run(publish(NOW,False))
                                # Actual IPC client must reject a truncated,
                                # slow partial and malformed response; no
                                # connection to any non-local socket.
                                def fragment_control(payload,linger):
                                    with tempfile.TemporaryDirectory(prefix="usws-fragment-") as tmp:
                                        local_path=Path(tmp)/"fragment.sock"
                                        listener_socket=socket.socket(socket.AF_UNIX,socket.SOCK_STREAM)
                                        listener_socket.bind(str(local_path));listener_socket.listen(1)
                                        def reply_fragment():
                                            try:
                                                with listener_socket.accept()[0] as conn:
                                                    conn.recv(4096);conn.sendall(payload)
                                                    if linger:time.sleep(.15)
                                            finally:listener_socket.close()
                                        th=threading.Thread(target=reply_fragment,daemon=True);th.start()
                                        try:
                                            with monkeypatch.context() as path_patch:
                                                path_patch.setattr(us_ws_collector,"socket_path",lambda _:local_path)
                                                begun=time.perf_counter()
                                                got=us_ws_collector.get_quotes_many(pairs,env="practice",max_age_sec=5,require_native_clock=True,timeout_sec=.05)
                                                elapsed=time.perf_counter()-begun
                                            assert not got and elapsed<.2,(got,elapsed)
                                            return elapsed
                                        finally:th.join(1)
                                truncated=fragment_control(b'{"status":"OK"',False)
                                slow_partial=fragment_control(b'{"status":"OK"',True)
                                malformed=fragment_control(b'{not-json}'+bytes([10]),False)
                                print("US_READY_STRICT_NEGATIVES="+json.dumps(dict(count=count,valid_native=len(fresh),legacy_fresh_receipt_old_native=len(legacy),stale_native_rejected=count,unknown_generation_rejected=count,mixed_generation_rejected=count,oversize_generation_rejected=True,truncated_rejected=True,slow_partial_rejected=True,malformed_rejected=True,truncated_elapsed=truncated,slow_partial_elapsed=slow_partial,malformed_elapsed=malformed,worst_case_count=len(worst),worst_case_bytes=lengths[0],worst_case_elapsed_sec=worst_elapsed)),flush=True)
                                from trader.us.runner.recovery_pb1_hard_stop import observe_pb1_hard_stop
                                from trader.us.stop_policy_revision import load_approved_revisions
                                order=[]
                                def revised(positions):
                                    answer=load_approved_revisions(positions,env="practice")
                                    order.append("revision")
                                    # Reconnect during revision, then stream
                                    # actual new generation WIRE. Quote reader
                                    # must acquire after this event.
                                    service._connection_generation="reconnected-after-revision"
                                    asyncio.run(publish(NOW+timedelta(seconds=0),False))
                                    return answer
                                def after_revision():
                                    order.append("quote")
                                    q=us_ws_collector.get_quotes_many(pairs,env="practice",max_age_sec=5,require_native_clock=True)
                                    gs={(x["collector_generation"],x["ws_connection_generation"]) for x in q.values()}
                                    assert gs=={(gen,"reconnected-after-revision")},gs
                                    return q,next(iter(gs))
                                observed_mono=time.monotonic()
                                evidence=observe_pb1_hard_stop(proof=proof,native_roster=(native,unknown),scope=actual_scope,raw_account=account,
                                    quotes={},balance_observed_mono=observed_mono,now_mono=time.monotonic(),now_epoch=time.time(),
                                    revision_reader=revised,monotonic=time.monotonic,epoch_clock=time.time,native_quote_reader=after_revision)
                                assert order==["revision","quote"] and len(evidence["rows"])==count and evidence["order_authorized"] is False,evidence
                                # At the exact same captured evaluation clock:
                                # native event 5.1s old while local receipt newly
                                # stamped must fail; never upgrade receipt-only.
                                asyncio.run(publish(NOW-timedelta(seconds=6),False))
                                stale_after=us_ws_collector.get_quotes_many(pairs,env="practice",max_age_sec=5,require_native_clock=True)
                                assert not stale_after
                                service._connection_generation=ws_gen;asyncio.run(publish(NOW,False))
                                print("US_READY_REVISION_THEN_NATIVE="+json.dumps(dict(count=count,sequence=order,new_connection_proven=count,hard_only=len(evidence["rows"]),stale_rejected=count)),flush=True)
                                import builtins
                                from trader.us.infinite import protection_runtime as runtime
                                real_import=builtins.__import__
                                def missing_clock(name,*a,**kw):
                                    if name=="trader.marketdata.us_native_trade_clock":raise ImportError("synthetic missing required module")
                                    return real_import(name,*a,**kw)
                                with monkeypatch.context() as dependency:
                                    dependency.setenv("US_SHARED_KIS_LIMITER_ENABLED","1")
                                    dependency.setattr(builtins,"__import__",missing_clock)
                                    denied=runtime._runtime_observe(TD,guard_admitted)
                                assert denied["reason"]=="RECOVERY_NATIVE_CLOCK_DEPENDENCY_UNAVAILABLE" and denied["order_authorized"] is False,denied
                                print("US_READY_MISSING_CLOCK_DEPENDENCY_REJECTED="+str(count),flush=True)
                        realclock=time.monotonic;started=realclock()
                        def vc():return started+5.*(realclock()-started)
                        def wall():return NOW.timestamp()+vc()-started
                        ctx=mp.get_context("fork");began=ctx.Event();done=ctx.Event()
                        normal=provider.get_balance;raw_balance=broker.get_us_balance
                        def independent(**kw):
                            if unavailable and began.is_set() and not done.is_set():
                                return {"rt_cd":"1","balance_complete":False,"balance_authoritative":False}
                            return raw_balance(**kw)
                        def delayed(*a,**kw):
                            if not began.is_set():
                                began.set();deadline=vc()+65.
                                while vc()<deadline:time.sleep(.05)
                                done.set()
                            return normal(*a,**kw)
                        actual_tick=trade_tick_runner.run_trade_tick
                        def main_child(**kw):
                            engine.dispose(close=False);provider.get_balance=delayed
                            r=actual_tick(**kw)
                            return {**r,"_validation_native_fake_posts":copy.deepcopy(broker.calls)}
                        # Exercise an already created default-45/20 watch,
                        # not only the convenient new-instance branch.
                        watch=TqqqRecoveryWatch(trade_date=TD,admitted_scope=guard_admitted,context=ctx,clock=vc)
                        observations=[];health=[];before=None;last_pub=-float("inf")
                        if proposed:
                            # Exact dynamic scheduler state: simulate pre-existing
                            # active child and a live deadline; never reset gap
                            # counters or start a concurrent worker.
                            class FakeChild:
                                def __init__(self):self.alive=False
                                def start(self):self.alive=True
                                def is_alive(self):return self.alive
                                def terminate(self):self.alive=False
                                def kill(self):self.alive=False
                                def join(self,*a):pass
                            class Receiver:
                                def poll(self,*a):return False
                                def close(self):pass
                            class FakeContext:
                                def Pipe(self,**kw):return Receiver(),Receiver()
                                def Process(self,**kw):return FakeChild()
                            tm=[0.]
                            existing=TqqqRecoveryWatch(trade_date=TD,admitted_scope=guard_admitted,context=FakeContext(),clock=lambda:tm[0])
                            existing.poll(enabled=True)
                            assert existing.starts==1 and existing.interval==45 and existing.timeout==20 and existing.next_due==45
                            tm[0]=16;existing.configure_gap_mode(True)
                            assert existing.interval==35 and existing.timeout==15 and existing.next_due==35
                            existing.poll(enabled=True)
                            assert existing.child is None and existing.starts==1
                            tm[0]=34;existing.poll(enabled=True);assert existing.starts==1
                            tm[0]=35;existing.poll(enabled=True);assert existing.starts==2 and existing.child.is_alive()
                            existing.configure_gap_mode(False);assert existing.timeout==15
                            existing.close();existing.configure_gap_mode(False)
                            assert existing.interval==45 and existing.timeout==20
                            print("US_READY_EXISTING_WATCH="+json.dumps(dict(timeout=15,interval=35,old_worker_reaped=True,second_start=35,max_simultaneous=1)),flush=True)
                        def read_only(*,enabled,allow_wake=False,active_gap=False):
                            nonlocal watch
                            assert not allow_wake
                            if proposed:watch.configure_gap_mode(active_gap)
                            observed=watch.poll(enabled=enabled)
                            if observed is None:return
                            raw=watch.last_result
                            summary=summarize_observation(raw,vc())
                            with engine.connect() as c:
                                orders=c.execute(text("SELECT count(*) FROM us_orders WHERE side='SELL' AND trade_date=:td"),{"td":TD}).scalar_one()
                            observations.append(dict(hard_only=summary,main_delayed=began.is_set() and not done.is_set(),
                                sell_orders_before=before,sell_orders_now=orders,
                                rows=copy.deepcopy(raw.get("pb1_protection",{}).get("rows",[]))))
                        def probe(child,**kw):
                            current=exact_wait(child,**kw);health.append(current["worker_state"]);return current
                        # Run actual nested parent callback with real Stage4
                        # health and actual independent read-only subprocess;
                        # only synthetic time/data transport is injected.
                        fn=next(n for n in ast.walk(tree) if isinstance(n,ast.FunctionDef) and n.name=="_observe_running_child")
                        factory=ast.parse("def factory():\n    _running_recovery_observer=False\n    return _observe_running_child\n")
                        factory.body[0].body.insert(1,fn)
                        ns={"_check_coverage":lambda:guard_monitor.check(vc()),"_verified_legacy_protection":lambda:False,
                            "_running_health_watch":protection_health_watch.ActiveWriterReadOnlyWatch(vc),
                            "wait_for_stage4_ready":probe,"_shadow_reconcile_child":WorkerAdapter(),
                            "env":"practice","os":os,"logger":logging.getLogger("ready_parent"),
                            "_poll_tqqq_recovery":read_only,"_active_watch":None}
                        exec(compile(ast.fix_missing_locations(factory),"<exact-ready-parent>","exec"),ns)
                        parent_cb=ns["factory"]()
                        def poll():
                            nonlocal last_pub
                            current=vc()
                            if current-last_pub>=2.:
                                last_pub=current
                                asyncio.run(publish(NOW+timedelta(seconds=current-started),False,hard_probe=True))
                            parent_cb()
                        prior=guard_monitor.check(started,force=True)
                        ns={"_coverage_monitor":guard_monitor,"target_is_injected":False,"_coverage_at_submit":prior,
                            "tick_kwargs":dict(entry_can_proceed=True,session_entry_allowed=True,tqqq_policy_override_allowed=False,entry_block_reason=""),
                            "session_account_scope":guard_admitted,"_coverage_prior_balance_proof":guard_prior,
                            "logger":logging.getLogger("ready_parent")}
                        exec(compiled_guard,ns)
                        with engine.connect() as c:
                            before=c.execute(text("SELECT count(*) FROM us_orders WHERE side='SELL' AND trade_date=:td"),{"td":TD}).scalar_one()
                        kwargs=dict(session="am",env="practice",offline=False,tick_index=1,balance_reconcile_interval=1,
                            kis_order_allowed=True,prep_status_cache=prep,locked_watchlist_cache=rows,
                            prep_cache_source="test",watchlist_cache_source="test",exit_can_proceed=True,
                            session_run_id="ready-stall",session_generation=1,tick_id="ready-stall-1",**ns["tick_kwargs"])
                        ready()
                        with monkeypatch.context() as m:
                            m.setattr(time,"monotonic",vc);m.setattr(time,"time",wall)
                            m.setenv("US_SHARED_KIS_LIMITER_ENABLED","1");m.setattr(broker,"get_us_balance",independent)
                            try:
                                poll();t=time.perf_counter()
                                result=tick_process.run_tick_in_process(main_child,kwargs=kwargs,timeout_sec=360,
                                    observe_while_running=poll,observe_protection_progress=lambda e:guard_monitor.observe_progress(e,vc()),
                                    mp_context=ctx,fence_account_scope=guard_admitted)
                                elapsed=time.perf_counter()-t;snapshot=guard_monitor.observe_tick(result.result,vc())
                            finally:
                                if watch is not None:watch.close()
                        assert began.is_set() and done.is_set(),"actual main native delay not exercised"
                        assert health and all(x=="READY" for x in health),health
                        valid=[x for x in observations if x["main_delayed"] and x["hard_only"]["all_readonly_lanes_observed"] and len(x["rows"])==count]
                        gaps=[]
                        for x in valid:
                            assert x["sell_orders_now"]==x["sell_orders_before"],x
                            for row in x["rows"]:
                                assert row["order_authorized"] is False and row["lifecycle"]==prior_full[row["symbol"]][0],row
                                gaps.append(row["evaluated_mono"]-prior_full[row["symbol"]][1])
                        posts=result.result.get("_validation_native_fake_posts",[])
                        assert len(set(tuple(x) for x in posts))==len(posts) and not any(x[0]=="BUY" for x in posts),posts
                        report=dict(count=count,proposed=proposed,source_unavailable=unavailable,readonly=observations,
                            completed_readonly=len(valid),hard_gap_sec=max(gaps) if gaps else None,
                            main_status=result.result.get("status"),main_reason=result.result.get("reason"),
                            full_observational_gap_sec=snapshot.get("max_gap_sec"),rows_covered=len(valid[0]["rows"]) if valid else 0,
                            hard_only_full_strategy="NOT_ASSESSED",order_authorized=False,main_fake_posts=posts,
                            elapsed_real_sec=elapsed,virtual_delay_sec=65,healthy_probes=len(health),read_attempts=watch.starts if watch else 0)
                        print("US_READY_GAP_EXPERIMENT="+json.dumps(report,sort_keys=True),flush=True)
                        if proposed and not unavailable:
                            assert valid and max(gaps)<=60,report
                            assert any(row["symbol"]=="AAPL" and row["decision"]=="HARD_STOP_SIGNAL" for x in valid for row in x["rows"]),report
                        else:assert not valid,report
                        assert report["full_observational_gap_sec"]>60,report
                        return
                    minute_case=case_kind=="strategy_ws_guarded_minute"
                    if minute_case:
                        from trader.us.entry_timing import hot_event_evaluator as minute_hot
                        minute_consumed={}
                        minute_audit=minute_hot.MinuteSessionAudit() if hasattr(minute_hot,"MinuteSessionAudit") else None
                        def make_minute_poll():
                            return minute_hot.make_locked_minute_slot_poll(env="practice",scope=verified_scope,
                                trade_date=TD,clock=lambda:time.time(),monotonic=time.monotonic,consumed=minute_consumed)
                        minute_poll=make_minute_poll()
                        assert callable(minute_poll)
                        def ack_minute(focus,result,i,scenario):
                            args=dict(env="practice",scope=verified_scope,trade_date=TD)
                            if minute_audit is not None:
                                args.update(session_run_id="native-ws-guarded",tick_id="native-ws-guarded-"+str(i),
                                    session_generation=1,audit=minute_audit)
                            outcome=minute_hot.acknowledge_locked_minute_slot(focus,minute_consumed,result,**args)
                            db=observer.open_store(observer.store_path(env="practice",account_scope=verified_scope,trade_date=TD))
                            try:
                                durable={}
                                for sym,exc,minute in focus["pairs"]:
                                    rec=db.execute("""SELECT state FROM minute_analysis_ledger WHERE trade_date=? AND generation=? AND symbol=?
                                      AND exchange=? AND minute_et=?""",(TD,focus["generation"],sym,exc,minute)).fetchone()
                                    assert rec is not None,(sym,minute,outcome)
                                    classification=None
                                    if minute_audit is not None:
                                        x=db.execute("""SELECT classification FROM minute_analysis_outcomes WHERE trade_date=? AND generation=? AND symbol=?
                                          AND exchange=? AND minute_et=? AND session_run_id=? AND tick_id=? AND session_generation=?""",
                                          (TD,focus["generation"],sym,exc,minute,"native-ws-guarded","native-ws-guarded-"+str(i),1)).fetchone()
                                        assert x is not None,(sym,minute,outcome)
                                        classification=x[0]
                                    durable[sym]={"state":rec[0],"classification":classification}
                            finally:db.close()
                            raw_result=result or {}
                            proof=raw_result.get("minute_focus_result_scope")
                            print("US_NATIVE_FOCUSED_MINUTE="+json.dumps(dict(count=count,case_rep=case_rep,scenario=scenario,
                                focused_members=len(focus["pairs"]),engine_calls=len(actual_entry_observations),
                                focus_symbols=[p[0] for p in focus["pairs"]],result_scope=proof,
                                guard_skip=bool(raw_result.get("minute_focus_guard_skip_proof")),
                                child_states=raw_result.get("minute_focus_symbol_results"),child_status=raw_result.get("status"),
                                child_reason=raw_result.get("reason"),
                                ordinary_orders=[dict(symbol=(o.get("intent") or {}).get("symbol") or o.get("symbol"),
                                  status=o.get("status"),kis_ack=o.get("kis_ack"),ack_db_saved=o.get("ack_db_saved"),
                                  requires_reconcile=o.get("requires_reconcile"),broker_submit=o.get("broker_submit"))
                                  for o in raw_result.get("orders",[]) if isinstance(o,dict)],
                                actual_diagnostics=copy.deepcopy(actual_entry_observations),outcome=outcome,durable=durable,
                                audit=minute_audit.report() if minute_audit is not None else None,
                                posts=copy.deepcopy(broker.calls)),sort_keys=True),flush=True)
                            assert len(durable)==len(focus["pairs"])
                            if minute_audit is not None:
                                assert sum(minute_audit.report()["counts"].values())==minute_audit.report()["input_members"]
                            return outcome,durable
                        def dispatch_minute(focus,i):
                            if minute_audit is not None:
                                minute_audit.dispatch("native-ws-guarded-"+str(i),focus)
                        def extra_minute(i,subset,scenario,*,lost=False,wrong_generation=False,wide_symbol=None,coverage_fault=False):
                            nonlocal minute_consumed,minute_poll
                            provider.decision_now=NOW+timedelta(seconds=65*i)
                            current=provider.decision_now.astimezone(ZoneInfo("America/New_York"))
                            cutoff=current.replace(second=0,microsecond=0)
                            db=observer.open_store(observer.store_path(env="practice",account_scope=verified_scope,trade_date=TD))
                            try:
                                for row in rows:
                                    if row["symbol"] not in subset:continue
                                    bars=[]
                                    for offset in range(int((cutoff-first).total_seconds()//60)):
                                        minute=first+timedelta(minutes=offset);close,low,high=pricebar(row["symbol"],offset)
                                        bars.append(dict(xymd=minute.strftime("%Y%m%d"),xhms=minute.strftime("%H%M%S"),
                                            open=str(close),high=str(high),low=str(low),last=str(close),evol="1000",eamt=str(int(close*1000))))
                                    observer.persist_bars(db,trade_date=TD,symbol=row["symbol"],owner="US_STANDARD",
                                                          native_rows=bars,now_et=current)
                            finally:db.close()
                            ready();seen.clear();actual_entry_observations.clear();captured.clear();hits.clear();passes.clear()
                            start_virtual=provider.decision_now.timestamp();start_real=time.monotonic()
                            with monkeypatch.context() as local_clock:
                                local_clock.setattr(time,"time",lambda:start_virtual+time.monotonic()-start_real)
                                asyncio.run(publish(provider.decision_now,False,wide_symbol=wide_symbol,omit_hold=coverage_fault))
                                focus=minute_poll()
                                assert focus and set(p[0] for p in focus["pairs"])==set(subset),focus
                                dispatch_minute(focus,i)
                                if lost:
                                    result=None
                                else:
                                    dispatch={**focus,"generation":"wrong-locked-generation"} if wrong_generation else focus
                                    prior=provider.native_quote_defect
                                    try:
                                        if coverage_fault:provider.native_quote_defect="UNKNOWN_SOURCE"
                                        result,_=exact_guarded_tick(i,dispatch)
                                    finally:provider.native_quote_defect=prior
                                outcome,durable=ack_minute(focus,result,i,scenario)
                                assert not broker.calls,(scenario,broker.calls)
                                if (lost or wrong_generation) and minute_audit is not None:
                                    assert all(x["state"]=="UNCERTAIN" and x["classification"]=="SUBMIT_UNCERTAIN" for x in durable.values()),(scenario,durable)
                                if coverage_fault and minute_audit is not None:
                                    assert result and not actual_entry_observations
                                    assert result.get("minute_focus_guard_skip_proof"),(result.get("status"),result.get("reason"),result.get("minute_focus_symbol_results"))
                                    assert all(x["classification"]=="SKIPPED_GUARD" for x in durable.values()),durable
                                minute_consumed={};minute_poll=make_minute_poll()
                                assert minute_poll() is None,(scenario,"durable restart replayed old focus")
                    for rep,i in enumerate((1,2,3,8)):
                        provider.decision_now=NOW+timedelta(seconds=65*i)
                        current=provider.decision_now.astimezone(ZoneInfo("America/New_York"))
                        cutoff=current.replace(second=0,microsecond=0)
                        db=observer.open_store(observer.store_path(env="practice",account_scope=verified_scope,trade_date=TD))
                        try:
                            for row in rows:
                                bars=[]
                                for offset in range(int((cutoff-first).total_seconds()//60)):
                                    minute=first+timedelta(minutes=offset);close,low,high=pricebar(row["symbol"],offset)
                                    bars.append(dict(xymd=minute.strftime("%Y%m%d"),xhms=minute.strftime("%H%M%S"),
                                        open=str(close),high=str(high),low=str(low),last=str(close),evol="1000",eamt=str(int(close*1000))))
                                observer.persist_bars(db,trade_date=TD,symbol=row["symbol"],owner="US_STANDARD",
                                                      native_rows=bars,now_et=current)
                        finally:db.close()
                        ready();seen.clear();actual_entry_observations.clear();captured.clear();hits.clear();passes.clear()
                        start_virtual=provider.decision_now.timestamp();start_real=time.monotonic()
                        with monkeypatch.context() as local_clock:
                            # Deterministic historical market wall clock;
                            # elapsed/monotonic clocks and real PG unaffected.
                            local_clock.setattr(time,"time",lambda:start_virtual+time.monotonic()-start_real)
                            asyncio.run(publish(provider.decision_now,rep==3))
                            evidence=[]
                            for row in rows:
                                q=actual_get_quote(row["symbol"],row["exchange"],env="practice",max_age_sec=5)
                                assert q and q["symbol"]==row["symbol"] and q["exchange"]==row["exchange"],q
                                assert q.get("source_identity")=="KIS_WS_PARSED_SYMBOL" and q.get("source")=="KIS_WEBSOCKET_COLLECTOR",q
                                assert q["bid"]>0 and q["ask"]>=q["bid"] and q["collector_generation"]==gen,q
                                native_clock_ok=None
                                try:
                                    from trader.marketdata.us_native_trade_clock import proven_native_us_collector_quote
                                except ImportError:pass
                                else:
                                    native_clock_ok=proven_native_us_collector_quote(q,symbol=row["symbol"],exchange=row["exchange"],
                                      expected_collector_generation=gen,expected_connection_generation=ws_gen,now_epoch=time.time())
                                    assert native_clock_ok,q
                                evidence.append(dict(symbol=row["symbol"],exchange=row["exchange"],last=q["last"],
                                    bid=q["bid"],ask=q["ask"],age=q["age_sec"],native_clock_ok=native_clock_ok))
                            minute_focus=None
                            if minute_case:
                                minute_focus=minute_poll()
                                assert minute_focus and len(minute_focus["pairs"])==8,minute_focus
                                assert set(p[0] for p in minute_focus["pairs"])==set(CAND)
                                dispatch_minute(minute_focus,i)
                            sa.event.listen(engine,"before_cursor_execute",sql_counter)
                            try:
                                t=time.perf_counter();result,guard_summary=exact_guarded_tick(i,minute_focus);elapsed=time.perf_counter()-t
                            finally:sa.event.remove(engine,"before_cursor_execute",sql_counter)
                            if minute_case:
                                scenario="positive" if rep==3 else "negative-"+str(rep)
                                ack_minute(minute_focus,result,i,scenario)
                                # Real new in-memory owner simulates session
                                # restart: durable consumption forbids replay.
                                minute_consumed={}
                                minute_poll=make_minute_poll()
                                assert minute_poll() is None
                        obs=dict(count=count,case_rep=case_rep,replicate=rep,warmup=rep==0 or case_rep==0,
                               kind="positive" if rep==3 else "negative",candidate_symbols=sorted(set(seen)),
                               broker_calls=copy.deepcopy(broker.calls),entry_observations=copy.deepcopy(actual_entry_observations),
                               ws_evidence=evidence,tick_wall_sec=elapsed,status=result.get("status"),reason=result.get("reason"),sql=dict(captured),parent_coverage=guard_summary)
                        print("US_P0_NATIVE_WS_STRATEGY="+json.dumps(obs,sort_keys=True),flush=True)
                        assert actual_entry_observations and set(actual_entry_observations[0]["phase2_symbols"])==set(CAND),obs
                        if rep!=3:
                            assert not broker.calls and not actual_entry_observations[0]["intents"],obs
                            assert set(r[1] for r in actual_entry_observations[0]["blocked"])=={"reversal_not_confirmed"},obs
                            assert len(actual_entry_observations[0]["opportunities"])==8 and all(r[1:3]==("WAIT","reversal_not_confirmed") for r in actual_entry_observations[0]["opportunities"]),obs
                            if minute_case and rep==2 and os.getenv("MINUTE_FOCUSED_EXTRA","0")=="1":
                                # New native bars for six only; the omitted
                                # members retain their already-consumed old
                                # minutes. One real wide book is policy blocked,
                                # while five verified no-rebound candidates wait.
                                partial=set(CAND)-{"GD","RTX"}
                                extra_minute(4,partial,"partial-wide-book",wide_symbol="APP")
                                extra_minute(5,set(CAND),"lost-child",lost=True)
                                extra_minute(6,set(CAND),"wrong-generation",wrong_generation=True)
                                extra_minute(7,set(CAND),"coverage-guard",coverage_fault=True)
                        else:
                            assert len(broker.calls)==1 and broker.calls[0][:2]==("BUY","GD"),obs
                            if guarded and has_current:
                                assert guard_summary["qualified"]==count and guard_summary["authoritative"],obs
                            assert any(t[0]=="GD" and t[2]=="BUY" for t in actual_entry_observations[0]["intents"]),obs
                            assert any(o[:3]==("GD","READY","confirmed_rebound_or_breakout_with_price_room") for o in actual_entry_observations[0]["opportunities"]),obs
                            positive_call=broker.calls[0]
                    assert positive_call is not None and not worker_errors,worker_errors
                    side,symbol,qty,price=positive_call
                    # Exact same fake ACK and genuine native-shaped fill,
                    # real Stage4 durable fill/order economic verification.
                    ack=list(broker.calls)
                    raw_plus=raw+[{"pdno":symbol,"ovrs_excg_cd":"NYSE","sll_buy_dvsn_cd":"02","odno":"990001",
                        "ord_dt":TD.replace("-",""),"ord_tmd":"102840","ft_ord_qty":str(qty),
                        "ft_ccld_qty":str(qty),"nccs_qty":"0","ft_ccld_unpr3":str(price),"status":"FILLED"}]
                    broker.positions.append({"symbol":symbol,"exchange":"NYSE","qty":qty,"holding_qty":qty,
                        "orderable_qty":qty,"sellable_qty":qty,"avg_cost":price,"current_px":price,"avg_price_usd":price,
                        "current_price_usd":price,"market_value_usd":qty*price,"entry_price":price,"balance_source":"kis_balance_authoritative","meta":{}})
                    broker.raw=raw_plus
                    terminal=ready(("cycle",raw_plus,broker.positions),allow_pending=True)
                    if terminal["unresolved_count"]:terminal=ready(("cycle",raw_plus,broker.positions),allow_pending=True)
                    assert not terminal["unresolved_count"],terminal
                    with engine.connect() as c:
                        proof=c.execute(text("""SELECT o.status,o.qty_requested,o.qty_filled,f.qty AS fill_qty
                            FROM us_orders o JOIN us_fills f ON f.client_order_key=o.client_order_key
                            WHERE o.symbol=:s AND o.side='BUY' AND o.trade_date=:td"""),{"s":symbol,"td":TD}).mappings().one()
                    assert proof["status"]=="FILLED" and int(proof["qty_requested"])==int(proof["qty_filled"])==int(proof["fill_qty"])==qty,proof
                    # Replay the same native receipt independently in writer;
                    # no duplicate order or fill economic mutation.
                    ready(("cycle",raw_plus,broker.positions))
                    with engine.connect() as c:
                        again=c.execute(text("""SELECT count(*) AS n, sum(f.qty) AS qty
                            FROM us_orders o JOIN us_fills f ON f.client_order_key=o.client_order_key
                            WHERE o.symbol=:s AND o.side='BUY' AND o.trade_date=:td"""),{"s":symbol,"td":TD}).mappings().one()
                    assert int(again["n"])==1 and int(again["qty"])==qty and broker.calls==ack,again
                    print("US_P0_NATIVE_WS_FILL="+json.dumps(dict(count=count,case_rep=case_rep,broker_calls=ack,
                          filled_qty=qty,order_count=1,duplicate_orders=0,duplicate_fill_count=0),sort_keys=True),flush=True)
                finally:
                    stopped.set();server.close();reader.join(2)
            return
        if case_kind=="strategy":
            # Real strategy: no synthetic positive intent, no forced BUY.
            # Every measured Tick starts at a coherent market minute and sees
            # verified closed 1m rows. Exact entry candidate evaluation and
            # decisions are logged before a strict phase2 parity assertion.
            for rep in range(4):
                provider.decision_now=NOW+timedelta(seconds=65*(rep+1))
                current=provider.decision_now.astimezone(ZoneInfo("America/New_York"))
                cutoff=current.replace(second=0,microsecond=0)
                db=observer.open_store(observer.store_path(env="practice",account_scope=verified_scope,trade_date=TD))
                try:
                    opening=current.replace(hour=9,minute=30,second=0,microsecond=0)
                    for row in rows:
                        bars=[]
                        for offset in range(int((cutoff-opening).total_seconds()//60)):
                            minute=opening+timedelta(minutes=offset)
                            bars.append(dict(xymd=minute.strftime("%Y%m%d"),xhms=minute.strftime("%H%M%S"),
                                 open="100.00",high="100.25",low="99.95",last="100.00",evol="1000",eamt="100000"))
                        observer.persist_bars(db,trade_date=TD,symbol=row["symbol"],owner="US_STANDARD",
                                              native_rows=bars,now_et=current)
                finally: db.close()
                ready();seen.clear();actual_entry_observations.clear();captured.clear();hits.clear();passes.clear()
                before_receipts=len(broker.native_price_calls)
                sa.event.listen(engine,"before_cursor_execute",sql_counter)
                try:
                    t=time.perf_counter();result=tick(rep+1);elapsed=time.perf_counter()-t
                finally:sa.event.remove(engine,"before_cursor_execute",sql_counter)
                observation=dict(count=count,case_rep=case_rep,replicate=rep,warmup=rep==0 or case_rep==0,
                    candidate_symbols=sorted(set(seen)),broker_calls=copy.deepcopy(broker.calls),
                    entry_observations=copy.deepcopy(actual_entry_observations),tick_wall_sec=elapsed,
                    native_price_receipts=len(broker.native_price_calls)-before_receipts,
                    prep_pairs=sorted(locked_at_fixture_market_time(env="practice",scope=verified_scope,trade_date=TD)),
                    status=result.get("status"),reason=result.get("reason"),sql=dict(captured))
                print("US_P0_ACTUAL_STRATEGY="+json.dumps(observation,sort_keys=True),flush=True)
                assert result["status"] not in {"FAILED","ERROR"},observation
                assert actual_entry_observations,observation
                assert set(seen)==set(CAND),observation
                assert not broker.calls,("no-rebound fixture unexpectedly submitted order",observation)
                assert set(actual_entry_observations[0]["phase2_symbols"])==set(CAND),observation
            return

        if case_kind in {"coverage","simultaneous","starvation_ready","starvation_writer_loss"}:
            from trader.us.runner.protection_coverage_store import PersistentProtectionCoverage
            provider.native_source=True
            # Preserve the actual bounded read-only native proof algorithm;
            # replace only the network I/O constructor with the same fake
            # three-venue broker. Shared limiter flag is verified by source
            # code; fake transport does not claim real limiter throughput.
            monkeypatch.setenv("US_SHARED_KIS_LIMITER_ENABLED","1")
            from trader.us.execution import kis_us_client
            class IsolatedNativeClientFactory:
                def __new__(cls,*_args,**_kwargs): return broker
            monkeypatch.setattr(kis_us_client,"KisUSClient",IsolatedNativeClientFactory)
            monkeypatch.setenv("US_WS_COLLECTOR_ENABLED","1")
            monkeypatch.setattr("trader.marketdata.us_ws_collector.get_quote",lambda *a,**kw:None)
            # Actual native-scope producer and persistent parent tracker;
            # same parent decision contract as trade_session_runner. No
            # synthetic coverage OK or forged quote timestamps/authority.
            from trader.us.utils.session_guard import _child_fence_scope
            admitted_scope=_child_fence_scope("practice")
            assert admitted_scope["account_digest"]==hashlib.sha256(account.encode()).hexdigest()
            monitor_scope={**admitted_scope,"trading_epoch_id":EPOCH}
            monitor=PersistentProtectionCoverage(directory=tmp_path/"coverage",scope=monitor_scope,trade_date=TD,session="am",now=time.monotonic())
            reports=[]
            prior_protection_balance=None
            def observed_tick(i,interval,monitor,session="am"):
                nonlocal prior_protection_balance
                ready(("cycle",broker.raw,broker.positions),allow_pending=True)
                old=monitor.check(time.monotonic(),force=True)
                blocked=bool(old.get("entry_blocked"))
                before_calls=len(broker.calls); before_balance=provider.balance_calls; before_native_prices=len(broker.native_price_calls)
                before_bounded=bounded_read_calls.value;before_native_balance=native_balance_http.value
                seen.clear();passes.clear();sell_observed.clear();protection_callbacks.clear()
                captured.clear();hits.clear()
                sa.event.listen(engine,"before_cursor_execute",sql_counter)
                try:
                    t=time.perf_counter()
                    import ast,inspect
                    from trader.us.runner import trade_session_runner
                    # Execute the actual production parent dispatch gate
                    # (the rest of this fixture still uses its exact Tick).
                    # Baseline's old latch must stay old; current candidate
                    # has independent current proof and must retain PREP.
                    has_current="require_protection_coverage" in inspect.signature(trade_tick_runner.run_trade_tick).parameters
                    prep_result=prep["result"]
                    prep_allowed=bool(prep_result.get("entry_can_proceed") and prep_result.get("trade_can_proceed"))
                    original=dict(entry_can_proceed=prep_allowed,session_entry_allowed=prep_allowed,
                        tqqq_policy_override_allowed=False,entry_block_reason=str(prep_result.get("trade_block_reason") or ""))
                    tree=ast.parse(inspect.getsource(trade_session_runner))
                    if has_current:
                        guard=next(n for n in ast.walk(tree) if isinstance(n,ast.If)
                            and ast.unparse(n.test)=="_coverage_monitor is not None and (not target_is_injected)"
                            and "prior_protection_balance_proof" in ast.unparse(n))
                    else:
                        guard=next(n for n in ast.walk(tree) if isinstance(n,ast.If)
                            and ast.unparse(n.test)=="_coverage_at_submit and _coverage_at_submit.get('entry_blocked')"
                            and "entry_can_proceed" in ast.unparse(n))
                    ns={"_coverage_monitor":monitor,"target_is_injected":False,
                        "_coverage_at_submit":old,"tick_kwargs":dict(original),
                        "session_account_scope":admitted_scope,
                        "_coverage_prior_balance_proof":prior_protection_balance,
                        "logger":logging.getLogger("exact_parent_adapter")}
                    exec(compile(ast.Module(body=[guard],type_ignores=[]),"<actual-parent-coverage-dispatch>","exec"),ns)
                    proof_args=ns["tick_kwargs"]
                    if has_current:
                        assert proof_args.get("require_protection_coverage") is True
                        assert proof_args.get("entry_can_proceed")==prep_allowed
                        assert ns["_coverage_prior_balance_proof"] is None
                        if "protection_progress" in inspect.signature(trade_tick_runner.run_trade_tick).parameters and hasattr(monitor,"observe_progress"):
                            proof_args["protection_progress"]=lambda evidence: monitor.observe_progress(
                                {"protection_coverage":evidence},time.monotonic())
                    elif blocked:
                        assert not proof_args["entry_can_proceed"]
                    result=tick(i,interval=interval,session=session,
                       session_run_id="validation-"+session,session_generation=1 if session=="am" else 2,
                       tick_id="validation-"+session+"-"+str(i),**proof_args)
                    prior_protection_balance=result.get("_protection_balance_proof")

                    elapsed=time.perf_counter()-t
                finally:sa.event.remove(engine,"before_cursor_execute",sql_counter)
                snapshot=monitor.observe_tick(result,time.monotonic())
                evidence=result.get("protection_coverage") or {}
                qualified=sum(e.get("status")=="VALID_EVALUATION" for e in evidence.get("evaluations",[]))
                from collections import Counter
                expected_keys={hashlib.sha256(repr(tuple(k)).encode()).hexdigest() for k in evidence.get("roster",[]) if isinstance(k,(list,tuple))}
                callback_summary=[dict(d,roster_match=d.get("identity_token") in expected_keys) for d in protection_callbacks]
                evaluation_reasons=dict(Counter((e.get("status") or "MISSING")+":"+(e.get("reason") or "MISSING") for e in evidence.get("evaluations",[])))
                new_calls=broker.calls[before_calls:]
                if blocked and not has_current:
                    assert not any(x[0]=="BUY" for x in new_calls),("false BUY under old parent fence",i,result)
                if has_current and any(x[0]=="BUY" for x in new_calls):
                    assert qualified==len(evidence.get("roster") or []) and evidence.get("roster_authoritative") is True,("BUY without actual current full evidence",result)
                    assert not any(x[0]=="SELL" for x in new_calls),("BUY after same-tick custody invalidation",new_calls)
                assert len(set(tuple(x) for x in new_calls))==len(new_calls)
                if snapshot.get("status")=="OK":
                    assert snapshot.get("active_count")==count or snapshot.get("active_count")==len(broker.positions),("false roster",snapshot,count)
                row=dict(count=count,case_rep=case_rep,case_kind=case_kind,tick=i,session=session,interval=interval,
                    entry_fenced=blocked,current_proof_required=has_current,actual_entry_eval=bool(seen),seen=sorted(set(seen)),
                    full_roster=bool(evidence.get("roster_full_snapshot")),authoritative=bool(evidence.get("roster_authoritative")),
                    qualified_evaluations=qualified,evaluation_reasons=evaluation_reasons,
                    protection_callbacks=copy.deepcopy(callback_summary),
                    tracked_active=snapshot.get("active_count",0),coverage_status=snapshot.get("status"),
                    entry_blocked_after=bool(snapshot.get("entry_blocked")),gap_sec=snapshot.get("max_gap_sec"),
                    max_confirmed_gap_sec=snapshot.get("max_confirmed_gap_sec"),balance_reads=provider.balance_calls-before_balance,
                    native_price_receipts=len(broker.native_price_calls)-before_native_prices,
                    actual_bounded_reads=bounded_read_calls.value-before_bounded,native_balance_http_delta=native_balance_http.value-before_native_balance,
                    native_price_source_counts=dict(Counter(x[3] for x in broker.native_price_calls[before_native_prices:])),
                    broker_calls=new_calls,tick_wall_sec=elapsed,sql=dict(captured),result_status=result.get("status"),
                    result_reason=result.get("reason"),handoff_status=snapshot.get("handoff_status"),
                    sell_signal_to_fake_prehttp_s=(broker.sell_boundary-sell_observed["AAPL"] if
                       any(x[0]=="SELL" and x[1]=="AAPL" for x in new_calls) and "AAPL" in sell_observed else None))
                reports.append(row)
                print("US_P0_COVERAGE_INTEGRATED="+json.dumps(row,sort_keys=True))
                return result,snapshot
            # Initial parent proof is absent; no synthetic current proof.
            r,s=observed_tick(1,3,monitor)
            assert reports[-1]["entry_fenced"],reports[-1]
            if case_kind.startswith("starvation_"):
                # Deterministic virtual delay inserted INSIDE the real native
                # balance acquisition, NOT inside producer/evaluator or DB
                # authorization. Localhost PG and perf_counter are real.
                # Whole 65s is deliberately NOT reported as measured latency.
                original_mono=time.monotonic
                clock={"offset":0.,"applied":False}
                last_callbacks=[float(x["completed"]) for x in reports[-1]["protection_callbacks"] if "completed" in x]
                positive["enabled"]=True
                provider.quote_override["GD"]=382.69
                worker_loss=case_kind=="starvation_writer_loss"
                if worker_loss:
                    provider.quote_override["AAPL"]=90.
                    positions[0].update(current_px=90.,current_price_usd=90.,market_value_usd=90.*positions[0]["qty"])
                native_get=provider.get_balance
                def delayed_get(*args,**kwargs):
                    if not clock["applied"]:
                        clock["applied"]=True
                        clock["offset"]=65.
                        if worker_loss:
                            # Actual active writer PID remains alive, but its
                            # health is falsified only in disposable fixture DB
                            # AFTER dispatch/initial health and before decision.
                            with engine.begin() as c:
                                c.execute(text("UPDATE us_stage4_reconcile_health SET evidence_at=NOW()-INTERVAL '73 seconds' WHERE trading_epoch_id=:e"),{"e":EPOCH})
                    return native_get(*args,**kwargs)
                with monkeypatch.context() as m:
                    m.setattr(time,"monotonic",lambda:original_mono()+clock["offset"])
                    m.setattr(provider,"get_balance",delayed_get)
                    r,s=observed_tick(2,1,monitor)
                    slow=dict(reports[-1]); assert clock["applied"],"native balance delay not exercised"
                    callbacks=[float(x["completed"]) for x in slow["protection_callbacks"] if "completed" in x]
                    gap=(min(callbacks)-max(last_callbacks)) if callbacks and last_callbacks else None
                    # Do not require starvation: an independently scheduled protection path may close this gap.
                    if slow["current_proof_required"]:
                        assert not any(x[0]=="BUY" for x in slow["broker_calls"]),("expired balance proof authorized BUY",slow)
                    if worker_loss:
                        assert not slow["broker_calls"],("stale active writer authorized native order",slow)
                    assert process.is_alive(), "must not create second writer or kill sole writer"
                    print("US_P0_PROTECTION_STARVATION="+json.dumps(dict(count=count,case_rep=case_rep,
                        case_kind=case_kind,virtual_delay_seconds=65,real_tick_wall_seconds=slow["tick_wall_sec"],
                        actual_first_callback_gap_sec=gap,callbacks_present=len(callbacks),qualified_evaluations=slow["qualified_evaluations"],
                        all_candidates_seen=sorted(set(slow["seen"]))==sorted(CAND),buy_reached_acceptor=bool(positive["acceptor_calls"]),
                        broker_calls=slow["broker_calls"],worker_pid_alive=process.is_alive(),sql=slow["sql"],
                        gap_sec=slow["gap_sec"],entry_blocked_after=slow["entry_blocked_after"],
                        result_status=slow["result_status"],result_reason=slow["result_reason"]),sort_keys=True))
                    # Ready-HOLD recovery is genuine new balance/current
                    # source; activation was requested on same 8 candidates.
                    # The virtual clock remains monotone during recovery.
                    if not worker_loss:
                        m.setattr(provider,"get_balance",native_get)
                        r,s=observed_tick(3,1,monitor)
                        print("US_P0_PROTECTION_STARVATION_RECOVERY="+json.dumps(dict(count=count,case_rep=case_rep,
                            all_candidates_seen=sorted(set(reports[-1]["seen"]))==sorted(CAND),qualified_evaluations=reports[-1]["qualified_evaluations"],
                            buy_reached_acceptor=bool(positive["acceptor_calls"]),buy_accepted=bool(positive["accepted"]),broker_calls=broker.calls,
                            real_tick_wall_seconds=reports[-1]["tick_wall_sec"],entry_blocked_after=reports[-1]["entry_blocked_after"]),sort_keys=True))
                    assert len(set(tuple(x) for x in broker.calls))==len(broker.calls)
                return
            if case_kind=="simultaneous":
                positive["enabled"]=True
                provider.quote_override["GD"]=382.69
                provider.quote_override["AAPL"]=90.0
                positions[0].update(current_px=90.,current_price_usd=90.,market_value_usd=90.*positions[0]["qty"])
                # Full ordinary reconcile and protection signal with entry eligible
                # only if the parent proof permits it.
                r,s=observed_tick(2,1,monitor)
                pending=list(broker.calls)
                assert sum(x[0]=="SELL" and x[1]=="AAPL" for x in pending)<=1,pending
                assert sum(x[0]=="BUY" for x in pending)<=1,pending
                assert all(x[2]>0 for x in pending)
                signal_tick=dict(reports[-1]); initial_signals=dict(observed_signal=bool(sell_observed),
                                      buy_reached_acceptor=bool(positive["acceptor_calls"]))
                # A submitted protective SELL invalidates the coverage proof
                # for BUY. A valid later fresh authoritative roster is required.
                # Record real native-settlement evidence for each fake ACK.
                native_rows=list(raw)
                for side,symbol,qty,price in pending:
                    if side=="SELL":
                        assert symbol=="AAPL" and qty==6,pending
                        positions[:]=[p for p in positions if p["symbol"]!="AAPL"]
                        no="990002";venue="NASD";side_code="01"
                    else:
                        assert symbol=="GD" and qty==8,pending
                        no="990001";venue="NYSE";side_code="02"
                        positions.append({"symbol":symbol,"exchange":"NYSE","qty":qty,"holding_qty":qty,
                           "orderable_qty":qty,"sellable_qty":qty,"avg_cost":price,"entry_price":price,
                           "current_px":price,"current_price_usd":price,"avg_price_usd":price,
                           "market_value_usd":qty*price,"balance_source":"kis_balance_authoritative","meta":{}})
                    native_rows.append({"pdno":symbol,"ovrs_excg_cd":venue,"sll_buy_dvsn_cd":side_code,
                        "odno":no,"ord_dt":TD.replace("-",""),"ord_tmd":"102000","ft_ord_qty":str(qty),
                        "ft_ccld_qty":str(qty),"nccs_qty":"0","ft_ccld_unpr3":str(price),"status":"FILLED"})
                broker.raw=native_rows
                terminal=ready(("cycle",native_rows,positions),allow_pending=True)
                if terminal["unresolved_count"]:
                    terminal=ready(("cycle",native_rows,positions),allow_pending=True)
                assert not terminal["unresolved_count"],terminal
                for side,sym,qty,price in pending:
                    with engine.connect() as c:
                        proof=c.execute(text("""SELECT o.status,o.qty_requested,o.qty_filled,f.qty AS fill_qty
                            FROM us_orders o JOIN us_fills f ON f.client_order_key=o.client_order_key
                            WHERE o.symbol=:s AND o.side=:side AND o.trade_date=:td"""),
                            {"s":sym,"side":side,"td":TD}).mappings().one()
                    assert proof["status"]=="FILLED" and int(proof["qty_requested"])==int(proof["qty_filled"])==int(proof["fill_qty"])==qty,proof
                positive["enabled"]=False
                r,s=observed_tick(3,1,monitor)
                assert broker.calls==pending,(r,broker.calls)
                # Re-evaluate only current signal after exact new roster;
                # not a blind resend of prior unattempted BUY.
                if not any(x[0]=="BUY" for x in pending):
                    positive["enabled"]=True
                    r,s=observed_tick(4,1,monitor)
                assert sum(x[0]=="SELL" and x[1]=="AAPL" for x in broker.calls)<=1,broker.calls
                assert sum(x[0]=="BUY" for x in broker.calls)<=1,broker.calls
                print("US_P0_SIMULTANEOUS_RESULT="+json.dumps(dict(count=count,case_rep=case_rep,
                    attempted_positive_signal=True,buy_reached_acceptor=initial_signals["buy_reached_acceptor"],
                    buy_accepted_on_signal_tick=any(x[0]=="BUY" for x in pending),buy_denials=positive["acceptor_denials"],
                    protection_sell_calls=[x for x in pending if x[0]=="SELL"],buy_calls=[x for x in pending if x[0]=="BUY"],
                    coverage_gate_passed=bool(signal_tick["authoritative"] and signal_tick["qualified_evaluations"]==count),prior_parent_entry_fenced=signal_tick["entry_fenced"],observed_signal=initial_signals["observed_signal"],
                    current_buy_acceptor_after_fresh_balance=bool(positive["acceptor_calls"]),
                    final_buy_calls=[x for x in broker.calls if x[0]=="BUY"],
                    native_economics_proven=len(pending),duplicate_orders=0,tick_wall_sec=signal_tick["tick_wall_sec"]),sort_keys=True))
                return
            # One full and two regular skips (tick 2 and 4 on interval 3),
            # recovery after a failed complete-balance read and AM->PM restore.
            r,s=observed_tick(2,3,monitor)
            r,s=observed_tick(3,3,monitor)
            r,s=observed_tick(4,3,monitor)
            # Adversarial source/time replay: genuine newly received quote
            # cannot launder a stale original source timestamp or unknown
            # source. The same candidate signal is requested, never forced.
            positive["enabled"]=True
            for i,defect in [(5,"STALE"),(6,"UNKNOWN_SOURCE")]:
                provider.native_quote_defect=defect
                r,s=observed_tick(i,1,monitor)
                assert reports[-1]["qualified_evaluations"]==0 and s.get("entry_blocked"),(defect,reports[-1])
                assert not any(x[0]=="BUY" for x in reports[-1]["broker_calls"]),(defect,reports[-1])
                print("US_P0_NEGATIVE_QUOTE="+json.dumps(dict(count=count,case_rep=case_rep,defect=defect,qualified=reports[-1]["qualified_evaluations"],broker_calls=reports[-1]["broker_calls"],entry_blocked=s.get("entry_blocked")),sort_keys=True))
            provider.native_quote_defect=None
            positive["enabled"]=False
            # Clear observation counters, not any broker/order history.
            positive["acceptor_calls"]=0;positive["accepted"].clear();positive["acceptor_denials"].clear()
            provider.fail_balance=True
            r,s=observed_tick(7,1,monitor)
            assert s.get("entry_blocked"),("failed balance must remain fenced",reports[-1])
            provider.fail_balance=False
            r,s=observed_tick(8,1,monitor)
            # A resumed session must not inherit stale execution authority.
            monitor.end(time.monotonic())
            pm=PersistentProtectionCoverage(directory=tmp_path/"coverage",scope=monitor_scope,trade_date=TD,session="afternoon",now=time.monotonic())
            prior_protection_balance=None
            inherited=pm.check(time.monotonic(),force=True)
            assert inherited.get("entry_blocked"),("handoff inherited execution rights",inherited)
            r,s=observed_tick(9,1,pm,"afternoon")
            provider.quote_override["GD"]=382.69
            positive["enabled"]=True
            r,s=observed_tick(10,1,pm,"afternoon")
            assert len(broker.calls)<=1,broker.calls
            print("US_P0_COVERAGE_RESULT="+json.dumps(dict(count=count,case_rep=case_rep,
                actual_entry_eval_count=sum(x["actual_entry_eval"] for x in reports),
                skipped_ticks=[x for x in reports if x["tick"] in {2,4}],
                recovered_buy_reached_acceptor=bool(positive["acceptor_calls"]),recovered_buy_accepted=bool(positive["accepted"]),
                buy_denials=positive["acceptor_denials"],
                buy_calls=broker.calls,duplicate_orders=0,
                handoff_status=inherited.get("handoff_status"),
                max_gap_sec=reports[-1]["gap_sec"],final_status=reports[-1]["coverage_status"]),sort_keys=True))
            return

        results=[]
        for rep in range(4):
            stage=ready();captured.clear();hits.clear();passes.clear();seen.clear()
            sa.event.listen(engine,"before_cursor_execute",sql_counter)
            try:
                t=time.perf_counter();result=tick(rep+1);elapsed=time.perf_counter()-t
            finally:sa.event.remove(engine,"before_cursor_execute",sql_counter)
            assert result["status"] not in {"FAILED","ERROR"},result
            assert result.get("reason")!="stage4_worker_evidence_unavailable",result
            assert set(seen)==set(CAND),(seen,result)
            assert {a["trend"] for a in passes}=={True,False},passes
            assert all(set(a["symbols"])==set(HOLD[:count]) for a in passes),passes
            assert not broker.calls,broker.calls
            assert all(not a["intents"] for a in passes),passes
            assert not any("DEBT_REPLAY_UNAVAILABLE" in x.getMessage() or "STOP_REVISION][LOAD_UNAVAILABLE" in x.getMessage() for x in caplog.records), [x.getMessage() for x in caplog.records if x.levelname=="ERROR"]
            row={"count":count,"case_rep":case_rep,"case_kind":case_kind,"replicate":rep,"warmup":rep==0 or case_rep==0,"elapsed":elapsed,
                 "sql":dict(captured),"optimization_hits":dict(hits),"decisions":copy.deepcopy(passes),
                 "candidate_symbols":sorted(set(seen)),"broker_calls":copy.deepcopy(broker.calls),
                 "stage4_latency":stage["latency"],"stage4_actual_child":True,
                 "balance_authority":True,"entry_fixture":True}
            print("US_P0_SCHEDULED_NATIVE="+json.dumps(row,sort_keys=True))
            results.append(row)
        # A changed valid price must take the actual HWM mutation path,
        # not the stable exact no-op. This is distinct from the measured
        # repeated stable cohort and still below the profit threshold.
        first=HOLD[0]; provider.quote_override[first]=101.25
        positions[0]["current_px"]=101.25;positions[0]["current_price_usd"]=101.25
        positions[0]["market_value_usd"]=positions[0]["qty"]*101.25
        ready();hits.clear();passes.clear();seen.clear()
        changed=tick(5);assert changed["status"] not in {"FAILED","ERROR"},changed
        assert not broker.calls,broker.calls
        with engine.connect() as c:
            leaf=c.execute(text("SELECT state->'lifecycle' FROM us_position_risk_state WHERE trading_epoch_id=:e AND trade_date=:d AND symbol=:s"),{"e":EPOCH,"d":TD,"s":first}).scalar_one()
        assert float(leaf["high_watermark"])==101.25,leaf
        print("US_P0_SCHEDULED_CHANGED="+json.dumps({"count":count,"case_rep":case_rep,"case_kind":case_kind,"symbol":first,
              "native_qty":positions[0]["qty"],"hwm":float(leaf["high_watermark"]),"hits":dict(hits),
              "broker_calls":broker.calls},sort_keys=True))
        if case_kind=="outage":
            # Stage4 outage/recovery on the EXACT initial holdings count,
            # independent of the new-BUY case's extra holding.
            ready()
            with engine.begin() as c:c.execute(text("UPDATE us_stage4_reconcile_health SET evidence_at=NOW()-INTERVAL '73 seconds' WHERE trading_epoch_id=:e"),{"e":EPOCH})
            with pytest.raises(RuntimeError,match="STALE"):worker.read_worker_health()
            outage_start=time.perf_counter();stale_result=tick(6);stale_wall=time.perf_counter()-outage_start
            assert stale_result.get("reason")=="stage4_worker_evidence_unavailable",stale_result
            assert not broker.calls
            ready()
            process.terminate();process.join(10);assert not process.is_alive()
            with pytest.raises(RuntimeError,match="PROCESS_DEAD"):worker.read_worker_health()
            dead_start=time.perf_counter();dead_result=tick(7);dead_wall=time.perf_counter()-dead_start
            assert dead_result.get("reason")=="stage4_worker_evidence_unavailable",dead_result
            assert not broker.calls
            recovery_start=time.perf_counter()
            parent.close()
            generation=str(uuid.uuid4());monkeypatch.setenv("US_STAGE4_EXPECTED_GENERATION",generation)
            parent,child=context.Pipe()
            process=context.Process(target=worker_child,args=(engine,provider,scope,generation,child),daemon=True)
            process.start();child.close()
            monkeypatch.setenv("US_STAGE4_WORKER_PID",str(process.pid))
            monkeypatch.setenv("US_STAGE4_WORKER_START_TICKS",worker.stage4_process_start_ticks(process.pid))
            with pytest.raises(RuntimeError,match="GENERATION_MISMATCH"):worker.read_worker_health()
            ready()
            recovered=tick(8);recovery_wall=time.perf_counter()-recovery_start
            assert recovered.get("reason")!="stage4_worker_evidence_unavailable" and recovered["status"] not in {"FAILED","ERROR"},recovered
            assert not broker.calls
            print("US_P0_MATRIX_OUTAGE="+json.dumps({"count":count,"case_rep":case_rep,"warmup":case_rep==0,
                 "stale_fence_wall_s":stale_wall,"dead_fence_wall_s":dead_wall,"restart_and_recovery_tick_s":recovery_wall,
                 "new_generation_verified":True,"extra_orders":0,"candidate_symbols":sorted(set(CAND))},sort_keys=True))
            return

        if case_kind in {"partial","full"}:
            # Real soft-stop confirmation, not an injected SELL intent. AAPL
            # began at 6 shares and original contract soft=3%, hard=6%.
            # A 4% decline needs the configured distinct confirmations.
            def set_holding(qty,sellable,mark):
                row=positions[0];assert row["symbol"]=="AAPL"
                row.update(qty=qty,holding_qty=qty,orderable_qty=sellable,sellable_qty=sellable,
                           current_px=mark,current_price_usd=mark,market_value_usd=qty*mark)
                provider.quote_override["AAPL"]=mark
            def sell_row(no,requested,filled,price,minute):
                return {"pdno":"AAPL","ovrs_excg_cd":"NASD","sll_buy_dvsn_cd":"01",
                    "odno":no,"ord_dt":TD.replace("-",""),"ord_tmd":minute,
                    "ft_ord_qty":str(requested),"ft_ccld_qty":str(filled),
                    "nccs_qty":str(requested-filled),"ft_ccld_unpr3":str(price),
                    "status":"FILLED" if requested==filled else "PARTIALLY_FILLED"}
            def financial_proof(order_no,requested,filled,status):
                with engine.connect() as c:
                    row=c.execute(text("""SELECT o.status,o.qty_requested,o.qty_filled,f.qty AS fill_qty
                    FROM us_orders o JOIN us_fills f ON f.client_order_key=o.client_order_key
                    WHERE o.symbol='AAPL' AND o.side='SELL' AND o.trade_date=:d AND o.order_no=:no"""),
                    {"d":TD,"no":order_no}).mappings().one()
                assert row["status"]==status and int(row["qty_requested"])==requested,dict(row)
                assert int(row["qty_filled"])==int(row["fill_qty"])==filled,dict(row)
                if status=="FILLED":
                    with engine.connect() as c:
                        order=c.execute(text("SELECT meta FROM us_orders WHERE order_no=:no AND symbol='AAPL' AND side='SELL'"),{"no":order_no}).scalar_one()
                        claim=c.execute(text("SELECT action_state,target_qty,cumulative_filled_qty FROM us_execution_claims WHERE action_key=:k"),{"k":order["execution_action_key"]}).mappings().one()
                    assert claim["action_state"]=="SATISFIED" and int(claim["target_qty"])==int(claim["cumulative_filled_qty"])==requested,dict(claim)
                return dict(row)
            def measured_sell_tick(i):
                captured.clear();hits.clear();sell_observed.clear();passes.clear();seen.clear()
                sa.event.listen(engine,"before_cursor_execute",sql_counter)
                try:
                    start=time.perf_counter();result=tick(i);elapsed=time.perf_counter()-start
                finally:sa.event.remove(engine,"before_cursor_execute",sql_counter)
                return result,elapsed,dict(captured),dict(hits),list(passes)
            if case_kind=="full":
                # Separate full protective scenario on the same initial N
                # holdings. It must not depend on a successful partial case.
                set_holding(6,6,90.)
                ready(("cycle",raw,positions))
                full,full_wall,full_sql,full_hits,full_passes=measured_sell_tick(25)
                assert len(broker.calls)==1 and broker.calls[0][:3]==("SELL","AAPL",6),{"calls":broker.calls,"orders":full.get("orders"),"status":full.get("status"),"reason":full.get("reason"),"passes":full_passes}
                assert "AAPL" in sell_observed,{"signals":sell_observed,"passes":full_passes}
                full_boundary=broker.sell_boundary-sell_observed["AAPL"];assert full_boundary>=0
                no2="990002";price2=broker.calls[0][3]
                positions.pop(0)
                final_native=raw+[sell_row(no2,6,6,price2,"104800")]
                broker.raw=final_native
                settle_start=time.perf_counter();terminal=ready(("cycle",final_native,positions),allow_pending=True);full_cycles=1
                financial_proof(no2,6,6,"FILLED")
                if terminal["unresolved_count"]:
                    terminal=ready(("cycle",final_native,positions),allow_pending=True);full_cycles+=1
                    assert terminal["unresolved_count"]==0,terminal
                full_settle=time.perf_counter()-settle_start
                financial_proof(no2,6,6,"FILLED")
                after=tick(26);assert len(broker.calls)==1,(after,broker.calls)
                holdings=repos.load_positions(TD,include_epoch_mismatches=True)
                assert all(row["symbol"]!="AAPL" or int(row.get("qty") or 0)==0 for row in holdings),holdings
                print("US_P0_MATRIX_FULL="+json.dumps({"count":count,"case_rep":case_rep,"warmup":case_rep==0,
                    "tick_wall_s":full_wall,"signal_to_fake_prehttp_s":full_boundary,"requested":6,
                    "terminal_cumulative":6,"remaining_position_qty":0,"settle_wall_s":full_settle,"terminal_worker_cycles":full_cycles,
                    "broker_calls":list(broker.calls),"duplicate_orders":0,"sql":full_sql,"hits":full_hits},sort_keys=True))
                return
            set_holding(6,6,96.)
            ready(("cycle",raw,positions))
            first=None
            for step in range(3):
                first,partial_wall,partial_sql,partial_hits,partial_passes=measured_sell_tick(20+step)
                if broker.calls:break
                assert first["status"] not in {"FAILED","ERROR"},first
                if step==0: assert not broker.calls
            assert step>=1,"soft-stop must not send on first unconfirmed observation"
            assert len(broker.calls)==1 and broker.calls[0][:3]==("SELL","AAPL",3),{"calls":broker.calls,"orders":first.get("orders"),"status":first.get("status"),"reason":first.get("reason"),"passes":partial_passes}
            assert "AAPL" in sell_observed,{"signals":sell_observed,"passes":partial_passes}
            partial_boundary=broker.sell_boundary-sell_observed["AAPL"];assert partial_boundary>=0
            no1="990002";price1=broker.calls[0][3]
            # A genuine partial broker fill for the requested 3-share
            # protective SELL: native cumulative1, remaining order2.
            set_holding(5,3,96.)
            partial_native=raw+[sell_row(no1,3,1,price1,"104200")]
            broker.raw=partial_native
            ready(("cycle",partial_native,positions),allow_pending=True)
            financial_proof(no1,3,1,"PARTIALLY_FILLED")
            repeated=tick(24)
            assert len(broker.calls)==1,(repeated,broker.calls)
            # Same cumulative order progresses 1→3, not two independent fills.
            set_holding(3,3,96.)
            complete_native=raw+[sell_row(no1,3,3,price1,"104500")]
            broker.raw=complete_native
            settle_start=time.perf_counter();terminal=ready(("cycle",complete_native,positions),allow_pending=True);partial_cycles=1
            financial_proof(no1,3,3,"FILLED")
            if terminal["unresolved_count"]:
                with engine.connect() as c:
                    state_rows=c.execute(text("""SELECT action,action_state,cumulative_filled_qty,target_qty
                           FROM us_execution_claims WHERE lifecycle_id=:life ORDER BY action"""),
                           {"life":positions[0]["position_cycle_id"]}).mappings().all()
                print("US_P0_TERMINAL_PENDING_DIAGNOSTIC="+json.dumps({"terminal":terminal,
                      "claim_states":[dict(x) for x in state_rows]},default=str,sort_keys=True))
                # One independent native observation, not a claim repair or
                # relaxation. A persistent unresolved claim blocks the test.
                terminal=ready(("cycle",complete_native,positions),allow_pending=True);partial_cycles+=1
                assert terminal["unresolved_count"]==0,terminal
            partial_settle=time.perf_counter()-settle_start
            financial_proof(no1,3,3,"FILLED")
            print("US_P0_MATRIX_PARTIAL="+json.dumps({"count":count,"case_rep":case_rep,"warmup":case_rep==0,
                "tick_wall_s":partial_wall,"signal_to_fake_prehttp_s":partial_boundary,
                "confirmation_ticks":step+1,"requested":3,"partial_cumulative":1,"terminal_cumulative":3,
                "remaining_position_qty":3,"settle_wall_s":partial_settle,"terminal_worker_cycles":partial_cycles,"broker_calls":list(broker.calls),
                "duplicate_orders":0,"sql":partial_sql,"hits":partial_hits},sort_keys=True))

            return
        # Separate positive actual scheduled BUY + native fake callback.
        # The fixture's candidate signal is deterministic, but all route /
        # claim / reservation gates are real and must pass without overrides.
        provider.quote_override["GD"]=382.69
        positive["enabled"]=True
        ready();captured.clear();hits.clear();passes.clear();seen.clear()
        sa.event.listen(engine,"before_cursor_execute",sql_counter)
        try:
            start=time.perf_counter();bought=tick(6);buy_wall=time.perf_counter()-start
        finally:sa.event.remove(engine,"before_cursor_execute",sql_counter)
        assert positive["accepted"],{"status":bought.get("status"),"reason":bought.get("reason"),"diagnostics":bought.get("entry_diagnostics"),"orders":bought.get("orders")}
        assert broker.calls==[("BUY","GD",8,382.69)],{"calls":broker.calls,"result":bought}
        positive_hits=dict(hits);positive_sql=dict(captured)
        boundary_time=broker.boundary-positive["ready_at"];assert boundary_time>=0
        # This is an explicitly synthetic native fill for the exact fake ACK.
        # Reconcile using the genuine Stage4 writer and actual durable ledgers.
        ack_call=copy.deepcopy(broker.calls)
        raw_plus=raw+[{"pdno":"GD","ovrs_excg_cd":"NYSE","sll_buy_dvsn_cd":"02",
                 "odno":"990001","ord_dt":TD.replace("-",""),"ord_tmd":"102000",
                 "ft_ord_qty":"8","ft_ccld_qty":"8","nccs_qty":"0","ft_ccld_unpr3":"382.69","status":"FILLED"}]
        p={"symbol":"GD","exchange":"NYSE","qty":8,"holding_qty":8,"orderable_qty":8,"sellable_qty":8,
           "avg_cost":382.69,"current_px":382.69,"avg_price_usd":382.69,"current_price_usd":382.69,
           "market_value_usd":8*382.69,"entry_price":382.69,"balance_source":"kis_balance_authoritative","meta":{}}
        broker.positions.append(p)
        # The broker balance may report the newly held 8 shares BEFORE
        # the authoritative Stage4 native fill commit is visible. Keep
        # original-order evidence unverified; no order permission from the
        # initial snapshot. This is the #764 scheduled skip wake scenario.
        positive["enabled"]=False
        pending_tick=tick(7)
        assert broker.calls==ack_call,(pending_tick,broker.calls)
        pending_rows=repos.load_positions(TD,include_epoch_mismatches=True)
        pending=next(x for x in pending_rows if x["symbol"]=="GD")
        pending_meta=pending.get("meta") or {}
        assert pending_meta.get("lineage_identity_status")=="ORIGINAL_BUY_SCOPE_UNVERIFIED",pending
        assert not any(pending.get(k) or pending_meta.get(k) for k in ("position_cycle_id","position_lifecycle_id","portfolio_epoch_id")),pending
        broker.raw=raw_plus
        ready(("cycle",raw_plus,broker.positions))
        with engine.connect() as c:
            proof=c.execute(text("""SELECT o.status,o.qty_filled, f.qty AS fill_qty
                FROM us_orders o JOIN us_fills f ON f.client_order_key=o.client_order_key
                WHERE o.symbol='GD' AND o.side='BUY' AND o.trade_date=:d"""),{"d":TD}).mappings().one()
        assert proof["status"]=="FILLED" and int(proof["qty_filled"])==int(proof["fill_qty"])==8,proof
        balance_before=provider.balance_calls;hits.clear()
        wake=tick(8,interval=100)
        assert broker.calls==ack_call,(wake,broker.calls)
        balance_reads=provider.balance_calls-balance_before
        gd=next(x for x in repos.load_positions(TD,include_epoch_mismatches=True) if x["symbol"]=="GD")
        signed=(gd.get("meta") or {}).get("lineage_identity_status")
        # Candidate may freshly recover; baseline is allowed to retain the
        # pending fence until the next ordinary reconciliation. It must
        # not assign a scope from a stale quantity without a fresh balance.
        if "pending_called" in hits:
            assert hits.get("pending_hit",0)==1 and balance_reads>=1,{"hits":hits,"reads":balance_reads,"status":wake.get("status")}
            assert signed=="VERIFIED_ORIGINAL_KIS_BUY",gd
        else:
            assert signed=="ORIGINAL_BUY_SCOPE_UNVERIFIED" and balance_reads==0,{"row":gd,"reads":balance_reads}
        print("US_P0_SCHEDULED_PENDING_REFRESH="+json.dumps({"count":count,"case_rep":case_rep,"pending_before":True,
            "native_filled_qty":8,"fresh_balance_reads":balance_reads,"lineage_after":signed,
            "hit":hits.get("pending_hit",0),"extra_orders":0},sort_keys=True))
        # Same deterministic entry intent cannot send a second time after
        # native settlement. Reuse the normal next tick, not an artificial
        # same-order helper.
        positive["enabled"]=True
        again=tick(9)
        assert broker.calls==ack_call,(again,broker.calls)
        positive["enabled"]=False
        print("US_P0_SCHEDULED_POSITIVE="+json.dumps({"count":count,"case_rep":case_rep,"warmup":case_rep==0,"buy_wall_sec":buy_wall,
          "broker_calls":broker.calls,"filled_qty":int(proof["fill_qty"]),"duplicate_orders":0,
          "sql":positive_sql,"hits":positive_hits,"accepted_ready_to_fake_native_boundary_s":boundary_time},sort_keys=True))
        # A real stale health row and dead worker are separate faults. Never
        # turn a read failure into authorization. No fake POST may occur.
        with engine.begin() as c:c.execute(text("UPDATE us_stage4_reconcile_health SET evidence_at=NOW()-INTERVAL '73 seconds' WHERE trading_epoch_id=:e"),{"e":EPOCH})
        with pytest.raises(RuntimeError,match="STALE"):worker.read_worker_health()
        failed=tick(10);assert failed.get("reason")=="stage4_worker_evidence_unavailable",failed
        assert broker.calls==ack_call
        ready(("cycle",raw_plus,broker.positions));assert worker.read_worker_health()["worker_state"]=="READY"
        process.terminate();process.join(10)
        assert not process.is_alive()
        with pytest.raises(RuntimeError,match="PROCESS_DEAD"):worker.read_worker_health()
        dead=tick(11);assert dead.get("reason")=="stage4_worker_evidence_unavailable",dead
        assert broker.calls==ack_call
        # Genuine new process/generation, not a fake alive flag. Old READY
        # row cannot authorize this PID before new native reconciliation.
        parent.close()
        generation=str(uuid.uuid4());monkeypatch.setenv("US_STAGE4_EXPECTED_GENERATION",generation)
        parent,child=context.Pipe()
        process=context.Process(target=worker_child,args=(engine,provider,scope,generation,child),daemon=True)
        process.start();child.close()
        monkeypatch.setenv("US_STAGE4_WORKER_PID",str(process.pid))
        monkeypatch.setenv("US_STAGE4_WORKER_START_TICKS",worker.stage4_process_start_ticks(process.pid))
        with pytest.raises(RuntimeError,match="GENERATION_MISMATCH"):worker.read_worker_health()
        ready(("cycle",raw_plus,broker.positions))
        final=tick(12);assert final.get("reason")!="stage4_worker_evidence_unavailable",final
        assert broker.calls==ack_call
        with engine.connect() as c:
            proof_after=c.execute(text("""SELECT o.qty_filled, f.qty AS fill_qty
                FROM us_orders o JOIN us_fills f ON f.client_order_key=o.client_order_key
                WHERE o.symbol='GD' AND o.side='BUY' AND o.trade_date=:d"""),{"d":TD}).mappings().one()
        assert int(proof_after["qty_filled"])==int(proof_after["fill_qty"])==8,proof_after
        print("US_P0_SCHEDULED_FAULTS="+json.dumps({"count":count,"case_rep":case_rep,"case_kind":case_kind,"stale_fenced":True,"recovered":True,"dead_pid_fenced":True,"new_generation_fenced_then_recovered":True,"post_restart_qty":8,"extra_orders":0}))
    finally:
        if process.is_alive():
            parent.send("stop");process.join(10)
            if process.is_alive():process.terminate();process.join(10)
        parent.close()
