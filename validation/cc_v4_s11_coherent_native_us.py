"""Independent NEW same-date synthetic native-shaped source proof, never operation.
Actual producer/scoring/rotation/risk/frozen lock/entry/contract methods run unchanged.
Only external source endpoint, fixture clock, isolated DB/path are modeled.
"""
import os,sys,json,hashlib,math,time,ast,ipaddress
from datetime import datetime,date,timedelta
from pathlib import Path
from copy import deepcopy
from tempfile import TemporaryDirectory
from contextlib import closing
from types import SimpleNamespace
from zoneinfo import ZoneInfo
from collections import Counter
from urllib.parse import urlsplit
assert os.getenv("GITHUB_ACTIONS")=="true" and os.getenv("KIS_ENV")=="practice" and os.getenv("DRY_RUN")=="1" and os.getenv("ALLOW_REAL_ORDER")=="0" and os.getenv("S11_DISPOSABLE_PG")=="1"
root=Path.cwd();assert (root/".git").is_file()
CODE="206e2604104f1d5dd9d1e824fb200cf9ad9238f2"
assert os.getenv("US_PINNED_CODE_SHA")==CODE
DB="postgresql+psycopg2://fixture:fixture@127.0.0.1:5432/s11_coherent"
assert os.getenv("S11_PG_URL")==DB
def audit(event,args):
    if event=="subprocess.Popen":
        executable,argv,cwd,_=args
        if str(executable)=="git" and list(argv)==["git","rev-parse","HEAD"] and (cwd is None or Path(cwd).resolve()==root):return
        raise RuntimeError("unexpected process")
    if event in {"socket.connect","socket.connect_ex","socket.getaddrinfo","socket.sendto","os.system","os.exec","os.spawn","os.posix_spawn"}:
        raise RuntimeError("no network or process beyond disposable PG (C driver)")
    if event=="sqlite3.connect":
        loc=os.fsdecode(args[0])
        if loc!=":memory:" and not Path(loc).resolve().is_relative_to(Path(os.environ["TMPDIR"]).resolve()):
            raise RuntimeError("only disposable observer SQLite")
sys.addaudithook(audit)
import pytest,requests,sqlalchemy as sa
from sqlalchemy import text
def deny(*a,**k):raise AssertionError("Unexpected actual HTTP/order persistence")
requests.sessions.Session.request=deny
def canonical(v):return json.dumps(v,sort_keys=True,separators=(",",":"),ensure_ascii=True,default=str)
def digest(v):return hashlib.sha256(canonical(v).encode()).hexdigest()
NY=ZoneInfo("America/New_York");DAY="2026-11-24";NOW=datetime(2026,11,24,10,5,tzinfo=NY)
PREP_TIME=NOW.replace(hour=8,minute=30)
def initialize():
    engine=sa.create_engine(DB,connect_args={"options":"-csearch_path=public"})
    with engine.begin() as db:
        dbname,role,addr,port=db.execute(text("select current_database(),current_user,host(inet_server_addr()),inet_server_port()")).one()
        assert (dbname,role,port)==("s11_coherent","fixture",5432)
        ip=ipaddress.IPv4Address(addr)
        assert ip.is_loopback or any(ip in ipaddress.IPv4Network(net) for net in ("10.0.0.0/8","172.16.0.0/12","192.168.0.0/16"))
        assert db.execute(text("select count(*) from information_schema.tables where table_schema='public'")).scalar_one()==0
        db.execute(text("CREATE SCHEMA coherent_s11"))
    engine.dispose()
    db=sa.create_engine(DB,connect_args={"options":"-csearch_path=coherent_s11,public"})
    with db.begin() as c:
        for name in ("0038_us_agent_tables.sql","0039_us_prep_locked_watchlist_contract.sql"):
            c.exec_driver_sql((root/"migrations"/name).read_text())
        migration=(root/"migrations/0052_unified_trading_epoch.sql").read_text()
        prefix=migration.split("INSERT INTO trading_epochs(",1)[0]
        assert "CREATE TABLE IF NOT EXISTS trading_epochs" in prefix
        c.exec_driver_sql(prefix)
        for table in ("us_order_intents","us_orders","us_fills","us_positions"):
            line="ALTER TABLE "+table+" ADD COLUMN IF NOT EXISTS trading_epoch_id TEXT;"
            assert migration.count(line)==1
            c.exec_driver_sql(line)
        c.execute(text("INSERT INTO trading_epochs(trading_epoch_id,env,account_id,started_at,status,reason) VALUES (:epoch,'practice',:account,:at,'ACTIVE','isolated synthetic S11 fixture only')"),
                  dict(epoch="coherent-s11-epoch",account="practice:00000000:00",at=PREP_TIME))
    return db

def main():
    from trader.us import prep_contract as pc,path_contract,runtime_paths,market_calendar
    from trader.us.entry_timing import opening_observer as obs,opportunity
    from trader.us.db import repos
    from trader.db import trading_epoch as epoch_module
    from trader.us import universe_builder as universe, candidate_pool_builder as cp, watchlist_builder as wb
    from trader.us.market_state_overlay import evaluate_us_market_state
    from trader.us.final30_quality import verify_us_final30_scored_rows,has_verified_positive_atr
    from trader.us.pb1.us_explain import validate_tradable_us_entry_style,normalize_us_entry_style
    from trader.us.score_columns import canonicalize_us_watchlist_row,validate_us_entry_provenance_contract
    from trader.us.data_provider import normalize_daily_rows
    from trader.us.pb1.us_entry_engine import generate_entry_intents
    from trader.us.execution.order_router import route_order
    from trader.us.entry_exit_contract import verify_us_entry_exit_contract
    from trader.us.decision_evidence_5w1h import verify_decision_evidence
    from trader.account_state import get_account_key
    assert market_calendar.is_us_trading_day(date.fromisoformat(DAY))
    from trader.us import config as cfg
    assert str(cfg.CANO)=="00000000" and str(cfg.ACNT_PRDT_CD)=="00" and get_account_key()=="practice:00000000:00"
    all_days=[];d=date.fromisoformat(DAY)-timedelta(days=1)
    while len(all_days)<261:
        if market_calendar.is_us_trading_day(d):all_days.append(d)
        d-=timedelta(days=1)
    all_days.reverse()
    assert all_days[-1]==market_calendar.previous_completed_us_session(DAY)
    # Independent generated synthetic source vector, NOT past real marks.
    # 60 distinct names / six nontech groups to exercise cap-clean selection.
    groups=("industrial","financial","healthcare","staples","energy","utilities")
    symbols=[("SYN"+chr(65+i)+chr(65+j),sector,i*10+j) for i,sector in enumerate(groups) for j in range(10)]
    assert len({s for s,_,_ in symbols})==60
    def make_daily(idx,candidate):
        rows=[]
        for i,dt in enumerate(all_days):
            if candidate:
                # Center final price100; trend + pullback from real computed MA,
                # no score/ATR/strategy flags set by hand.
                close=100-(260-i)*(.08+.001*idx)+.2*math.sin((i-260)*.39)
                volume=2200000+10000*idx+(200000 if i>=256 else 0)
            else:
                v=.00065+.000019*(idx%13)
                close=100*((1+v)**(i-260));volume=5500000
            close=round(close,5)
            rows.append(dict(xymd=dt.strftime("%Y%m%d"),open=str(round(close-.2,5)),high=str(round(close+.9,5)),
                             low=str(round(close-1.05,5)),clos=str(close),tvol=str(volume),tamt=str(round(close*volume,2))))
        return rows
    raw_daily={sym:make_daily(idx,True) for sym,_,idx in symbols}
    benchmarks=set(["SPY","QQQ","SMH","DIA","IWM","RSP","XLK","XLI","XLF","XLV","XLP","XLU","XLE"])|set(wb.AI_BASKET_SYMBOLS)
    for idx,sym in enumerate(sorted(benchmarks)):raw_daily[sym]=make_daily(idx,False)
    daily={sym:normalize_daily_rows(sym,rows) for sym,rows in raw_daily.items()}
    assert all(len(rows)==261 and all(r["open"]>0 and r["high"]>=r["close"]>=r["low"]>0 and r["volume"]>0 for r in rows) for rows in daily.values())
    dynamic=[]
    for sym,sector,idx in symbols:
        bars=daily[sym][-260:];atr,status=universe._compute_atr_pct(bars,sym,return_status=True)
        price=universe._extract_latest_close(bars);vol=universe._compute_avg_volume(bars);dv=universe._compute_avg_dollar_volume(bars)
        assert status=="OK" and math.isfinite(atr) and 0<atr<.20 and price==100 and vol>0 and dv>0
        dynamic.append(dict(symbol=sym,exchange="NASDAQ",asset_type="stock",source_tags=[sector],price=price,
                            avg_volume_20d=vol,avg_dollar_volume_20d=dv,history_days=len(bars),atr_pct=atr,atr_status=status))
    class Provider:
        def __init__(self):self.daily_reads=[];self.quote_reads=[];self.quotes={}
        def get_completed_daily_prices(self,symbol,exchange,*,trade_date,required_bars,allow_http_sync):
            assert trade_date in (DAY,all_days[-1].isoformat()) and required_bars==260
            prior=market_calendar.previous_completed_us_session(trade_date)
            selected=[r for r in daily[symbol] if r["date"]<trade_date.replace("-","")][-required_bars:]
            assert len(selected)==required_bars and selected[-1]["date"]==prior.strftime("%Y%m%d")
            self.daily_reads.append((symbol,exchange,trade_date,selected[-1]["date"]));return deepcopy(selected)
        def get_daily_prices(self,symbol,exchange,count=260,as_of_date=None):
            limit=str(as_of_date or DAY).replace("-","")
            return deepcopy([r for r in daily[symbol] if r["date"]<=limit][-count:])
        def get_current_price(self,symbol,exchange):
            self.quote_reads.append((symbol,exchange));return deepcopy(self.quotes.get(symbol,{"last":0,"source":"FIXTURE_NO_OBSERVATION"}))
    provider=Provider();report=dict(date=DAY,cohort_input=len(dynamic),daily_completed_rows_per_candidate_request=260,daily_source_rows_per_symbol=261,native_daily_inputs_digest=digest(raw_daily),
            data_synthetic=True,real_kis_authenticated=False,formal_acceptance=False,operating_action=False,broker_calls=0,original_order_persistence_calls=0)
    engine=initialize()
    try:
        with TemporaryDirectory(prefix="s11-coherent-") as td,pytest.MonkeyPatch.context() as m:
            temp=Path(td);m.setattr(repos,"_get_engine_or_none",lambda:engine);m.setattr(epoch_module,"get_engine",lambda:engine)
            m.setattr(repos,"save_order_intent",deny)
            m.setattr(obs,"_US_PROJECT_ROOT",temp)
            # Inject only fixture clock at source adapter. Preserve actual expiry,
            # immutable PREP and canonical conditions; no production time reset.
            m.setattr(obs,"time",SimpleNamespace(time=lambda:NOW.timestamp(),monotonic=time.monotonic,sleep=time.sleep))
            m.setenv("US_RUN_MANIFEST_DIR",str(temp/"revision"))
            for name in ("US_LOCKED_PREP_UNIVERSE_ENABLED","US_INDEPENDENT_MOMENTUM_BREAKOUT_ENABLED",
                         "US_MINERVINI_VCP_PROOF_ENABLED","US_VCP_PREBREAKOUT_ARMING_ENABLED","US_FOUR_FAMILY_FAIR_ARBITRATION_ENABLED",
                         "US_ENTRY_OPPORTUNITY_APPROVED","TRADING_EPOCH_ENFORCE"):m.setenv(name,"1")
            m.setenv("US_ENTRY_OPPORTUNITY_MODE","ENFORCE")
            # Real scope, active epoch from actual PG; no source/lock proof patch.
            scope=obs.resolve_locked_scope(env="practice")
            assert scope.endswith(":coherent-s11-epoch")
            m.setenv("US_ENTRY_WINDOW_SCOPE",scope)
            # Real scoring and independent family arbitration + market regime.
            pool=cp.build_us_candidate_pool(trade_date=DAY,as_of_date=all_days[-1].isoformat(),env="practice",dynamic_universe=dynamic,provider=provider)
            report["candidate_pool"]={k:pool.get(k) for k in ("status","selected_count","strict_count","relaxed_count","fallback_count")}
            assert pool["selected_count"]>=50 and not str(pool["status"]).startswith("ERROR"),report
            rot=wb._build_rotation_context(provider,pool["rows"],all_days[-1].isoformat())
            overlay=evaluate_us_market_state(trade_date=DAY,provider=provider,rotation_context=rot,
                prep_result={"rotation_regime":rot["rotation_regime"],"rotation_context":rot},positions=[],account_snapshot={},now=PREP_TIME)
            watch=wb.build_us_watchlist(trade_date=DAY,as_of_date=all_days[-1].isoformat(),env="practice",candidate_pool=pool["rows"],
                                       provider=provider,market_regime_constraints=overlay)
            rows=watch["final30_scored"];n=len(rows)
            valid=verify_us_final30_scored_rows(rows,required_rows=n,source="synthetic_native_cohort",practice_degraded=(20<=n<25))
            report["provider_completed_read_dates"]=sorted(set((x[2],x[3]) for x in provider.daily_reads))
            report.update(final_count=n,rotation=watch["rotation_regime"],market_state=overlay["market_state"],market_regime=overlay["market_regime"],
                overlay_permits_entry=overlay["allow_new_buy"],cluster_counts=watch["final30_cluster_counts"],cap_violations=watch["cap_violations"],
                final_quality=valid,selected_styles=dict(Counter(r["entry_style_selected"] for r in rows)),final30_digest=digest(rows))
            if n<20 or not valid["ok"] or not watch["cluster_contract_ok"] or watch["cap_violations"]:
                return {**report,"result":"ACTUAL_PREP_COHORT_UNPROVEN","signed":None}
            assert all(has_verified_positive_atr(r) and r["atr_status"]=="OK" and validate_tradable_us_entry_style(r["entry_style_selected"])[0] for r in rows)
            assert all(r["entry_signal_proof_source"]=="completed_daily_ohlcv" and r["independent_entry_contract_v1"] is True
                       and r["entry_style_selected"] in r["independent_eligible_entry_styles"] for r in rows)
            # Isolated files; use actual contract/manifest writer and immutable
            # PREP priority publisher/reader without replacing qualification.
            base=temp/"native";base.mkdir();scored_path=base/"final30.json";contract_path=base/"prep_contract.json"
            for mod in (pc,path_contract,runtime_paths):m.setattr(mod,"us_prep_contract_path",lambda _day:contract_path)
            m.setattr(path_contract,"us_final30_scored_path",lambda _day:scored_path)
            m.setattr(pc,"us_signals_prep_contract_path",lambda:base/"signals_prep.json")
            m.setattr(pc,"us_signals_latest_prep_contract_path",lambda:base/"latest_prep.json")
            m.setattr(path_contract,"us_signals_latest_prep_contract_path",lambda:base/"latest_prep.json")
            scored_path.write_text(json.dumps(dict(trade_date=DAY,env="practice",final30_scored=rows),allow_nan=False))
            watch["market_state_overlay"]=overlay
            contract=pc.build_us_prep_contract(trade_date=DAY,env="practice",status="OK",
                 dynamic_universe_result={"filtered_count":len(dynamic)},candidate_pool_result=pool,watchlist_result=watch,
                 validation=valid,paths={"final30_scored":str(scored_path),"prep_contract":str(contract_path)})
            contract["run_id"]="coherent-s11-fixture-run"
            assert contract["run_revision"]==CODE,contract["run_revision"]
            report["prep"]={k:contract.get(k) for k in ("contract_ok","entry_can_proceed","exit_can_proceed","trade_block_reason","final30_trade_ready","effective_max_new_positions","effective_capital_scale")}
            saved=pc.save_us_prep_contract(contract);assert saved["ok"],saved
            assert repos.load_us_prep_entry_admission_snapshot(symbols=[r["symbol"] for r in rows],trade_date=DAY)=={"held":set(),"pending":set()}
            stats=obs.publish_prep_collection_priority(env="practice",scope=scope,trade_date=DAY,rows=rows,contract=contract,now_epoch=PREP_TIME.timestamp())
            locked=obs.locked_prep_entry_pairs(env="practice",scope=scope,trade_date=DAY)
            report["locked_pairs"]=sorted(locked);report["lock_stats"]={k:stats.get(k) for k in ("hot","warm","cold")}
            if not contract["entry_can_proceed"] or not locked:return {**report,"result":"ACTUAL_PREP_ENTRY_BLOCKED","signed":None}
            assert len(locked)==8 and stats["hot"]==stats["warm"]==4
            # Evaluate exact legacy_entries transformation from original PREP
            # runner AST, no hand-supplied strategy proof or field override.
            ast_tree=ast.parse((root/"trader/us/runner/prep_runner.py").read_text())
            nodes=[node.value for node in ast.walk(ast_tree) if isinstance(node,ast.Assign) and any(isinstance(t,ast.Name) and t.id=="legacy_entries" for t in node.targets)]
            assert len(nodes)==1 and isinstance(nodes[0],ast.ListComp)
            legacy=eval(compile(ast.Expression(nodes[0]),"<original-prep-legacy-entries>","eval"),{"final30_scored":rows,"run_id":contract["run_id"]})
            db_saved=repos.clear_and_save_locked_us_watchlist(legacy,DAY,contract["run_id"],contract["status"])
            assert db_saved["saved_count"]==n,db_saved
            loaded=repos.load_locked_us_watchlist(DAY,min_count=20);assert len(loaded)==n
            preflight=validate_us_entry_provenance_contract(loaded);report["locked_provenance_ok"]=preflight["ok"]
            if not preflight["ok"]:return {**report,"result":"ACTUAL_LOCKED_PROVENANCE_BLOCK","signed":None,"preflight":preflight}
            readback=[canonicalize_us_watchlist_row(r) for r in loaded]
            # Pick existing ranked Pullback winner BEFORE creating minute vector.
            # If no Pullback in actual locked set, no family forced.
            ranked=sorted([r for r in rows if r["symbol"] in {s for s,_ in locked} and r["entry_style_selected"]=="pb1_pullback" and r.get("pullback_pass") is True],key=lambda r:r["rank_final30"])
            if not ranked:return {**report,"result":"NO_LOCKED_PULLBACK_WINNER","signed":None}
            target=ranked[0];sym=target["symbol"];exchange=target["exchange"]
            assert target["pullback_pass"] is True
            # Coherent synthetic intraday reversal off the same 100 close:
            # prepared candidate symbol, exchange, day and account/epoch are
            # bound at fixture transport boundary. No original output injected.
            open_at=NOW.replace(hour=9,minute=30)
            native_rows=[]
            for i in range(34):
                at=open_at+timedelta(minutes=i)
                close=round(100-.18*i if i<30 else 95.1+.3*(i-30),4)
                native_rows.append(dict(xymd=at.strftime("%Y%m%d"),xhms=at.strftime("%H%M%S"),open=str(round(close-.1,4)),
                    high=str(round(close+.15,4)),low=str(round(close-.25,4)),last=str(close),evol="200",eamt=str(round(close*200,4))))
            p=obs.store_path(env="practice",account_scope=scope,trade_date=DAY)
            with closing(obs.open_store(p)) as ob:
                assert obs.persist_bars(ob,trade_date=DAY,symbol=sym,owner="US_STANDARD",native_rows=native_rows,now_et=NOW,observation_id="coherent-s11-native-minute-observation",observed_epoch=NOW.timestamp()-1)==34
                bars=obs.load_bars(ob,trade_date=DAY,symbol=sym);assert len(bars)==34
            wire=dict(market="US",symbol=sym,requested_symbol=sym,source_identity="KIS_WS_PARSED_SYMBOL",exchange=exchange,source="KIS_WEBSOCKET_COLLECTOR",last=96.05,bid=96.0,ask=96.05,
                age_sec=1.0,collector_generation="fixture-native-generation",source_at=(NOW-timedelta(seconds=2)).isoformat(),
                native_local_date=(NOW-timedelta(seconds=2)).strftime("%Y%m%d"),native_local_time=(NOW-timedelta(seconds=2)).strftime("%H%M%S"),
                native_kst_date=(NOW-timedelta(seconds=2)).astimezone(ZoneInfo("Asia/Seoul")).strftime("%Y%m%d"),native_kst_time=(NOW-timedelta(seconds=2)).astimezone(ZoneInfo("Asia/Seoul")).strftime("%H%M%S"),
                received_at=NOW.timestamp()-1,scope_sha256=hashlib.sha256(scope.encode()).hexdigest())
            provider.quotes[sym]=wire
            report.update(target=sym,target_rank=target["rank_final30"],selected_style=target["entry_style_selected"],
              original_target_row_digest=digest(target),native_rows=native_rows,native_quote=wire,native_minute_digest=digest(native_rows),
              source_scope_fixture_only=True,native_minute_fixture_observed_at=(NOW-timedelta(seconds=1)).isoformat())
            cap=50000*float(contract["effective_capital_scale"])
            slots=int(contract["effective_max_new_positions"])
            # Shared actual risk policy gate, no forced candidate permission.
            from trader.us.market_state_overlay import resolve_market_state_entry_block_reason
            blocked=resolve_market_state_entry_block_reason(symbol=sym,cluster=target["theme_cluster"],trend_score=target["trend_score"],
                score_final=target["score_final"],rank_final30=target["rank_final30"],position_state="NOT_HELD",overlay=overlay)
            report["market_target_block"]=blocked
            if blocked:return {**report,"result":"ACTUAL_MARKET_RISK_BLOCK","signed":None}
            kwargs=dict(tickers=None,provider=provider,sold_today=set(),available_cash_usd=50000,position_count=0,capital_usd_cap=cap,
                         now=NOW,max_new_entries=1,watchlist_entries=readback,current_position_symbols=set(),available_new_slots=slots)
            diagnostics={}
            actual_timing=[]; actual_executable=[]
            original_timing=opportunity.evaluate_price_opportunity
            original_price=opportunity.select_us_executable_buy_price
            def observe_timing(**k):
                value=original_timing(**k);actual_timing.append((deepcopy(k),deepcopy(value)));return value
            def observe_price(**k):
                value=original_price(**k);actual_executable.append((deepcopy(k),value));return value
            # Trace exact input/output only; no return substitution, no gates
            # mocked, original source computes all verdicts and prices.
            with pytest.MonkeyPatch.context() as traces:
                traces.setattr(opportunity,"evaluate_price_opportunity",observe_timing)
                traces.setattr(opportunity,"select_us_executable_buy_price",observe_price)
                intents=generate_entry_intents(**kwargs,diagnostics=diagnostics)
            report["generator"]={"intents":len(intents),"price_opportunities":diagnostics.get("price_opportunity"),"blocked":diagnostics.get("blocked"),"quote_reads":provider.quote_reads}
            assert all(intent["symbol"]==sym for intent in intents)
            # only observe final signed signal via existing route, never actual
            # order persistence, order gateway or final runtime callback.
            if not intents:return {**report,"result":"ACTUAL_GENERATOR_NO_INTENT","signed":None}
            assert len(intents)==1 and len(actual_timing)==len(actual_executable)==1
            inputs,actual_advisory=actual_timing[0]
            price_inputs,price_result=actual_executable[0]
            assert inputs["verified_bars"]==bars and inputs["quote"]==wire and inputs["trade_date"]==DAY and inputs["now_et"]==NOW
            assert actual_advisory["state"]=="READY" and actual_advisory["broker_authorized"] is False
            # Verify exact JSON transfer does not change the actual source
            # outcome or threshold/result before V4 comparison.
            replay=json.loads(canonical(inputs))
            replay["now_et"]=datetime.fromisoformat(replay["now_et"])
            if replay.get("feature_scope") is not None:replay["feature_scope"]=tuple(replay["feature_scope"])
            assert original_timing(**replay)==actual_advisory
            assert original_price(**json.loads(canonical(price_inputs)))==price_result
            report["actual_advisory_input"]=inputs;report["actual_advisory_output"]=actual_advisory
            report["actual_advisory_input_digest"]=digest(inputs)
            report["actual_executable_input"]=price_inputs;report["actual_executable_output"]=price_result
            report["actual_executable_input_digest"]=digest(price_inputs)
            intent=intents[0];timing=intent["meta"]["us_entry_opportunity_v1"]
            assert timing["state"]=="READY" and timing["mode"]=="ENFORCE",timing
            routed=route_order(intent,signal_only=True,current_position_symbols=set(),allowed_symbols={s for s,_ in locked})
            report["router_status"]=routed["status"]
            if routed["status"]!="SIGNAL_ONLY":return {**report,"result":"ACTUAL_SIGNAL_ROUTER_BLOCK","signed":None}
            signed=routed["intent"];meta=signed["meta"];ev=meta["entry_decision_evidence_5w1h"];policy=meta["entry_exit_contract"]
            assert verify_decision_evidence(ev) and verify_us_entry_exit_contract(policy) and policy["entry_provenance"]["entry_decision_evidence_5w1h"]==ev
            assert ev["who"]["code_sha"]==CODE and ev["how"]["sizing"]["qty"]==signed["qty"] and meta["entry_exit_contract_sha256"]==policy["sha256"]
            assert policy["entry_provenance"]["us_entry_opportunity_v1"]["evidence_sha256"]==timing["evidence_sha256"]
            with engine.connect() as c:
                for table in ("us_orders","us_order_intents","us_fills","us_positions"):
                    assert c.execute(text("SELECT count(*) FROM "+table)).scalar_one()==0
            report.update(result="ACTUAL_COHERENT_SIGNED_SIGNAL_ONLY",signed=policy,decision_5w1h=ev,qty=signed["qty"],limit=signed["limit_price"],native_timing=timing,
               runtime_final_acceptor_exercised=False,order_rows=0,raw_quote_provenance_authentication=False)
            return report
    finally:
        try:
            with engine.connect() as c:
                for table in ("us_orders","us_order_intents","us_fills","us_positions"):
                    assert c.execute(text("SELECT count(*) FROM "+table)).scalar_one()==0
        finally:engine.dispose()
if __name__=="__main__":
    print("S11_COHERENT_NATIVE_US="+canonical(main()),flush=True)
