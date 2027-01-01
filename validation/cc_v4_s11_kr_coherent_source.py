"""S11 coherent synthetic KR PREP -> actual native timing comparison (no trade).
Fixture data are new synthetic OHLCV/quotes, not historical KIS or account proof.
Only actual original scoring/selection/lock/native geometry source is exercised.
"""
import os, sys, json, math, hashlib, ipaddress
from datetime import datetime,date,timedelta
from pathlib import Path
from collections import Counter
from zoneinfo import ZoneInfo
from types import SimpleNamespace

assert os.environ["GITHUB_ACTIONS"]=="true" and os.environ["DRY_RUN"]=="1" and os.environ["ALLOW_REAL_ORDER"]=="0" and os.environ["KIS_ENV"]=="practice"
MODE=sys.argv[1]; OUT=Path(sys.argv[2]); ROOT=Path(os.environ["RUNNER_TEMP"]).resolve()
COHORT=os.environ["KR_S11_SYNTHETIC_COHORT"]; assert COHORT in {"A","B"}
assert OUT.resolve().is_relative_to(ROOT)
KST=ZoneInfo("Asia/Seoul"); DAY=date(2026,11,24); ASOF=date(2026,11,23)
NOW=datetime(2026,11,24,9,46,5,tzinfo=KST); OPEN=NOW.replace(hour=9,minute=0,second=0); CLOSE=OPEN.replace(hour=15,minute=30)
DA="206e2604104f1d5dd9d1e824fb200cf9ad9238f2"; SCOPE="practice:12345678:01"; EPOCH="11111111-1111-4111-8111-111111111111"
URL="postgresql+psycopg://postgres:postgres@127.0.0.1:5432/cc_v4_isolated"
def guard(e,a):
    if e in {"socket.connect","socket.connect_ex","socket.getaddrinfo","socket.sendto","subprocess.Popen","os.system","os.exec","os.spawn","os.posix_spawn"}:
        raise RuntimeError("no Python socket/process allowed")
sys.addaudithook(guard)
import requests
def no_http(*a,**k):raise AssertionError("unexpected HTTP")
requests.sessions.Session.request=no_http
def canonical(x):return json.dumps(x,sort_keys=True,separators=(",",":"),allow_nan=False,ensure_ascii=True)
def sha(x):return hashlib.sha256(canonical(x).encode()).hexdigest()
def frame_native(code,base):
    # Synthetic local receipt is independently declared at original fixture creation,
    # not reconstructed from a stored historical source. All minutes complete.
    base=int(round(base/50))*50
    assert base>=10000
    step=50 if base>=20000 else 10
    bars=[];meta=[]
    for i in range(46):
        t=OPEN+timedelta(minutes=i)
        # Same relative local rebound for every selected symbol; no strategy-specific
        # favorable path selection. The actual engine may return WAIT/UNKNOWN.
        c=base+(step*(i-42) if i>=43 else 0)
        # Predeclared B raw microstructure cases, independent of the selected
        # family or setup result: even/odd code has wide/narrow reference;
        # odd B final two closes equal. All locked vectors are retained.
        bwide=COHORT=="B" and int(code)%2==0
        bhold=COHORT=="B" and int(code)%2==1
        if bhold and i==45:c=base+2*step
        width=.024 if bwide else (.020 if bhold else .012)
        hi=base+max(6*step,int(base*width/step)*step) if i<30 else base+max(4*step,int(base*.008/step)*step)
        lo=base-step if i<42 else base
        vol=10000 if i<30 else (800 if i>=44 else 1000)
        bars.append(dict(date=t.strftime("%Y%m%d"),time=t.strftime("%H%M%S"),timestamp=t.isoformat(),open=c,high=max(hi,c),low=min(lo,c),close=c,volume=vol,
                         _kis_http_observation_id=hashlib.sha256((code+":"+str(i)).encode()).hexdigest()[:32]))
        meta.append(dict(sequence=i+1,observed_at=(t+timedelta(minutes=1,seconds=1)).isoformat()))
    ask=base+(2 if COHORT=="B" and int(code)%2==1 else 3)*step
    quote=dict(market="KR",symbol=code,requested_symbol=code,source="KIS_WEBSOCKET",source_identity="KIS_WS_PARSED_SYMBOL",shared_generation="synthetic-kr-ws",
               stck_bsop_date=NOW.strftime("%Y%m%d"),stck_cntg_hour=(NOW-timedelta(seconds=1)).strftime("%H%M%S"),
               received_at=NOW.timestamp(),last=ask,bid=ask-step,ask=ask)
    return bars,meta,quote

def da():
    import sqlalchemy as sa
    import pandas as pd
    from trader.db.schema import schema_for_engine
    from trader.db.repos import load_price_daily, DerivedMinerviniRepo, WatchlistRepo
    from trader.minervini import compute as mc
    from trader.watchlist_builder import WatchlistBuilder
    from trader.contracts.final30_contract import assert_final30_contract
    from trader.kr import artifacts as art,entry_priority_queue as pq,opening_bar_contract as ob
    from trader.kr.entry_opportunity_v2 import validate_live_quote
    from trader.time_utils import resolve_krx_trading_day_strict,resolve_prev_krx_trading_day
    from trader.pb1_engine import PB1Engine,PB1_REQUIRE_VOLUME,PB1_MIN_CANDLES
    from trader.utils.json_sanitize import to_jsonable
    engine=sa.create_engine(URL)
    # Only the fixed disposable Actions service. No external DSN accepted.
    with engine.connect() as c:
        db,user,addr,port=c.execute(sa.text("select current_database(),current_user,inet_server_addr()::text,inet_server_port()")).one()
        assert db=="cc_v4_isolated" and user=="postgres" and port==5432 and ipaddress.ip_address(addr.split('/')[0]).is_private
        assert not sa.inspect(c).get_table_names()
    schema=schema_for_engine(engine);schema.metadata.create_all(engine)
    def no_orders():
        with engine.connect() as c:
            for table in (schema.orders,schema.fills,schema.positions):
                assert c.execute(sa.select(sa.func.count()).select_from(table)).scalar_one()==0
            for table in schema.metadata.tables.values():
                if table.name in {"order_intents","execution_claims","execution_attempts","order_submission_attempts"}:
                    assert c.execute(sa.select(sa.func.count()).select_from(table)).scalar_one()==0
    try:
        assert resolve_prev_krx_trading_day(DAY)==ASOF and resolve_krx_trading_day_strict(DAY)[0]=="OPEN"
        days=[];d=ASOF
        while len(days)<260:
            if resolve_krx_trading_day_strict(d)[0]=="OPEN":days.append(d)
            d-=timedelta(days=1)
        days=list(reversed(days));assert days[-1]==ASOF and all(x<DAY for x in days)
        codes=[f"{700000+i:06d}" for i in range(1,121)]
        benchmarks=list(dict.fromkeys((mc.RS_BENCHMARK_KOSPI,mc.RS_BENCHMARK_KOSDAQ)))
        assert not set(codes)&set(benchmarks)
        def shape(code,i):
            n=codes.index(code)+1 if code in codes else 0
            daily=10000+n*15
            # Distinct, positive, cap-clean raw price paths across peers.
            p=daily*(1+(0.0030+0.000012*n)*i)+(90+2*n)*math.sin(i*.29+n*.17)
            if COHORT=="A":
                if n and n%3==0 and i>=250:p*=1-.006*(i-249)
                if n and n%3==1 and i==259:p*=1.04
            else:
                # New independent raw paths only, fixed before execution.
                # Group0: earlier recent uptrend + short late drawdown;
                # group1: original breakout shock; group2: accelerating trend.
                # No score, proof, style, rank, winner or threshold assignment.
                if n and n%3==0 and i>=200:p*=1+.0065*(min(i,254)-199)
                if n and n%3==0 and i>=255:p*=1-.008*(i-254)
                if n and n%3==1 and i==259:p*=1.04
                if n and n%3==2 and i>=200:p*=1+.007*(i-199)
            if not n:p=10000*(1+.0006*i)
            px=int(round(p/10))*10
            v=800000+1700*n+(i%13)*2000
            if n and n%3==0 and i>=(250 if COHORT=="A" else 255):v=int(v*.55)
            if n and n%3==1 and i==259:v=int(v*2.2)
            hi=px+max(40,int(px*.008/10)*10);lo=px-max(40,int(px*.008/10)*10)
            return dict(market="KOSPI",code=code,date=days[i],open=px,high=hi,low=lo,close=px,volume=v,value=px*v,source="SYNTHETIC_S11_OFFLINE")
        with engine.begin() as c:
            for code in codes+benchmarks:c.execute(schema.price_daily.insert(),[shape(code,i) for i in range(260)])
            c.execute(schema.trading_epochs.insert().values(trading_epoch_id=EPOCH,env="practice",account_id=SCOPE,status="ACTIVE",reason="S11 synthetic offline only",started_at=OPEN.replace(hour=7,minute=30),created_at=OPEN.replace(hour=7,minute=30)))
        n=mc.compute_and_store_derived_minervini(engine=engine,symbols=codes,env="practice",as_of=ASOF,lookback_days=520,symbol_markets={x:"KOSPI" for x in codes})
        assert n==120,n
        derived=DerivedMinerviniRepo(engine).load_derived(env="practice",as_of=ASOF,allow_fallback=False)
        assert len(derived)==120 and all(str(x["as_of"])[:10]==str(ASOF) and float(x["atr_pct"] or 0)>0 for x in derived)
        def provider(code,count=260,days=None,**kw):
            size=int(days or count)
            rows=load_price_daily(engine,code,ASOF-timedelta(days=1040),ASOF)
            assert len(rows)==260 and rows[-1]["date"]==ASOF.strftime("%Y%m%d")
            return pd.DataFrame(rows[-size:]),{"source":"SYNTHETIC_LOCAL_DB"}
        members=[dict(code=x,name="SYNTHETIC_"+x,market="KOSPI",meta_json={"market_cap":2_000_000_000_000}) for x in codes]
        repo=WatchlistRepo(engine)
        builder=WatchlistBuilder(ohlcv_provider=provider,minervini_config={},env="practice",repo=repo)
        rows=builder.build(members=members,as_of=ASOF)
        print("KR_S11_PREP_COUNTS",dict(cohort=COHORT,derived=n,pool=len(builder.last_bundle["pool120"]),top=len(builder.last_bundle["top50"]),final=len(rows),contract_failures=builder.last_bundle.get("contract_failures")))
        assert len(builder.last_bundle["pool120"])==120 and len(builder.last_bundle["top50"])==50 and len(rows)==30
        assert not builder.last_bundle.get("contract_failures")
        # The original producer assigns ranks and canonical hashes; no scores/styles patched.
        rows=to_jsonable(rows)
        rows,info=assert_final30_contract(rows,as_of=str(ASOF),env="practice",source="s11-original-generated",require_count=30)
        repo.save_watchlist(env="practice",strategy="pb1_watchlist_final_scored",as_of=ASOF,members=rows)
        db_rows,used=repo.load_watchlist_scored(env="practice",as_of=ASOF,allow_latest_fallback=False,require_exact_rows=30,require_scored=True,fail_if_missing=True)
        assert used==ASOF and len(db_rows)==30
        bycode={r["code"]:r for r in rows};assert set(bycode)=={r["code"] for r in db_rows}
        for r in db_rows:
            original=bycode[r["code"]]
            assert str(r["entry_style_selected"]).upper()==str(original["entry_style_selected"]).upper()
            assert abs(float(r["score_final"])-float(original["score_final"]))<1e-6
        tmp=ROOT/"kr-s11-synthetic"
        tmp.mkdir(exist_ok=True);art.ROOT=tmp;pq.repo_root=lambda:tmp
        # Explicit synthetic publication clock, not host Jan wall time.
        class FixturePublicationClock(datetime):
            @classmethod
            def now(cls,tz=None):
                t=OPEN.replace(hour=8,minute=0)
                return t.astimezone(tz) if tz else t.replace(tzinfo=None)
        art.datetime=FixturePublicationClock
        # External broker account authentication absent. Exact local fixture
        # provenance is checked, not represented as operating eligibility.
        pq._current_sha=lambda:DA
        def local_epoch(**kw):
            assert kw["account_scope"]==SCOPE
            with engine.connect() as c:return str(c.execute(sa.select(schema.trading_epochs.c.trading_epoch_id).where(schema.trading_epochs.c.account_id==SCOPE,schema.trading_epochs.c.env=="practice",schema.trading_epochs.c.status=="ACTIVE")).scalar_one())
        pq._verified_active_epoch=local_epoch
        art.publish_kr_prep_artifacts_atomic(trade_date=DAY,expected_as_of=ASOF,actual_as_of=ASOF,env="practice",final30_rows=rows,db_exact_rows=len(db_rows),metadata={"prep_run_id":"s11-synthetic-prep"})
        validated=art.validate_kr_prep_artifact_files_only(trade_date=DAY,expected_as_of=ASOF,env="practice");assert validated.ok
        pub=pq.publish_prep_collection(date=str(DAY),account_scope=SCOPE,now=OPEN.replace(hour=8,minute=10),prep_run_id="s11-synthetic-prep",eligibility_proof={"verified":True,"is_order_authorization":False,"reason":"SYNTHETIC_EMPTY_LOCAL_ACCOUNT_ONLY","excluded_codes":[]})
        assert pub["state"]=="PREP_COLLECTION_PUBLISHED" and len(pub["hot"])==5 and len(pub["warm"])==5
        lock=pq.load_prep_collection(date=str(DAY),account_scope=SCOPE,now=NOW)
        assert lock and lock["universe_hash"]==pub["universe_hash"]
        # Use exact artifact/repository produced candidate fields, no synthetic
        # approved style or setup result. No final sizing/submit.
        p=PB1Engine.__new__(PB1Engine);p.env="practice";p.require_volume=PB1_REQUIRE_VOLUME
        p._precomputed_final30_map=bycode
        p._precomputed_derived_map={r["symbol"]:r for r in derived}
        p._precomputed_universe_map={str(r["code"]):r for r in builder.last_bundle["universe_scored"]}
        locked_codes=pub["hot"]+pub["warm"]
        native={code:frame_native(code,float(bycode[code]["close"])) for code in locked_codes}
        p.phase="entry";p.min_candles=int(PB1_MIN_CANDLES);p._now_kst=NOW
        p._data_metrics={};p._current_price_cache={};p._balance_price_map={};p.price_fetch_count=0;p.askbid_fail_count=0;p.price_allowed=True
        p._load_universe=lambda:members
        # Same local DB OHLCV source at original short-daily provider boundary;
        # actual candidate method performs its own feature fill, merge, and setup.
        daily_source_calls=[];quote_source_calls=[]
        def fetch_daily(code,days=60,**kw):
            daily_source_calls.append((code,days));return provider(code,days=days,**kw)
        def quote_snapshot(code,market="J",**kw):
            assert code in native;quote_source_calls.append(code);return dict(native[code][2])
        p._fetch_daily=fetch_daily;p._get_price_snapshot_cached=quote_snapshot;p.kis=SimpleNamespace()
        candidates=p._compute_candidates_from_codes(locked_codes)
        assert len(candidates)==10 and [c.code for c in candidates]==locked_codes
        print("KR_S11_ACTUAL_CANDIDATE_PRODUCER",canonical(dict(cohort=COHORT,daily_source_calls=daily_source_calls,quote_source_calls=quote_source_calls,actual_setup_count=sum(c.setup_ok for c in candidates),setup_reasons=[(c.code,c.reasons) for c in candidates])))
        vectors=[]
        for candidate in candidates:
            code=candidate.code
            assert pq.locked_new_entry_reason(date=str(DAY),account_scope=SCOPE,code=code,now=NOW) is None
            cell=bycode[code];raw,meta,quote=native[code]
            mapped=candidate.features
            style=str(mapped["entry_style_selected"]).upper()
            assert style==str(cell["entry_style_selected"]).upper()
            # Exact original PB1 pre-submit timing normalization. Keep raw
            # selected style for setup evaluation and never invent a winner.
            timing_style="ENTRY_"+style if style in {"PULLBACK","MOMENTUM","BREAKOUT"} else style
            setup,reasons=bool(candidate.setup_ok),list(candidate.reasons)
            proof=ob.save_opening_proof(env="practice",account_scope=SCOPE,code=code,now=NOW,raw_bars=raw,vwap=None,vwap_source="UNKNOWN")
            stored=ob.load_opening_proof(env="practice",account_scope=SCOPE,code=code,now=NOW)
            assert stored and len(stored["bars"])==46 and not stored["source_conflicts"]
            # No authenticated intraday trigger is invented; source geometry
            # cannot establish the original final BUY/management contract.
            pivot=mapped.get("pivot") # same exact original pre-submit input
            args=dict(style=timing_style,rows=stored["bars"],now=NOW,vwap=None,vwap_verified=False,pivot=pivot,trigger_ok=False,setup_ok=bool(setup),order_price=float(quote["ask"]))
            legacy=ob.evaluate_price_aware_entry(**args)
            assert ob.active_entry_policy("practice")=="US_ALIGNED_V2"
            assert os.getenv("KR_PB1_ADAPTIVE_ENTRY_V3_ENABLED")=="1"
            proof_args=dict(env="practice",account_scope=SCOPE,code=code,now=NOW,style=timing_style,setup_ok=bool(setup),trigger_ok=False,pivot=pivot,order_price=float(quote["ask"]))
            active=ob.evaluate_proof_for_candidate(**proof_args)
            # Actual explicit rollback mode, not a renamed launcher default.
            os.environ["KR_PB1_ADAPTIVE_ENTRY_V3_ENABLED"]="0"
            try:active_v2=ob.evaluate_proof_for_candidate(**proof_args)
            finally:os.environ["KR_PB1_ADAPTIVE_ENTRY_V3_ENABLED"]="1"
            live=None
            if active.get("entry_policy")=="US_ALIGNED_V2" and active.get("state")=="READY_SHADOW":
                live=validate_live_quote(code=code,timing=active,quote=quote,now=NOW,order_price=float(quote["ask"]))
            if timing_style in ob.STYLES:
                assert legacy["state"]!="NOT_APPLICABLE" and active["state"]!="NOT_APPLICABLE"
            vectors.append(dict(code=code,tier="HOT" if code in pub["hot"] else "WARM",style=style,timing_style=timing_style,setup=bool(setup),setup_reasons=reasons,raw=raw,fixture_metadata=meta,stored=stored["bars"],quote=quote,pivot=pivot,legacy=legacy,active=active,active_v2=active_v2,live=live))
        cold=next(x for x in bycode if x not in pub["hot"]+pub["warm"])
        assert pq.locked_new_entry_reason(date=str(DAY),account_scope=SCOPE,code=cold,now=NOW)=="KR_PREP_LOCK_OUTSIDE_HOT_WARM"
        assert pq.locked_new_entry_reason(date=str(DAY),account_scope=SCOPE,code=pub["hot"][0],now=OPEN.replace(minute=29))=="KR_PREP_LOCK_OPENING_30MIN"
        assert pq.load_prep_collection(date=str(DAY),account_scope=SCOPE,now=NOW+timedelta(minutes=1))["universe_hash"]==lock["universe_hash"]
        payload=to_jsonable(dict(cohort=COHORT,day=str(DAY),asof=str(ASOF),now=NOW.isoformat(),scope=SCOPE,epoch=EPOCH,derived=120,final=30,locked=10,source_contract_hash=info["contract_hash"],actual_candidate_producer=True,daily_source_calls=daily_source_calls,quote_source_calls=quote_source_calls,vectors=vectors,synthetic=True,operating_authority=False))
        OUT.write_text(canonical(payload))
        print("KR_S11_DA_ORIGINAL",canonical(dict(cohort=COHORT,hash=sha(payload),active_v3_geometry_count=sum(x["active"].get("entry_engine_revision")=="V3" for x in vectors),active_ready_count=sum(x["active"]["state"]=="READY_SHADOW" for x in vectors),styles=dict(Counter(x["style"] for x in vectors)),setup=sum(x["setup"] for x in vectors),setup_reasons=[(x["code"],x["setup_reasons"]) for x in vectors],states=[(x["style"],x["timing_style"],x["setup"],x["legacy"]["state"],x["active"]["state"],x["active"].get("entry_policy"),x["legacy"].get("reason"),x["active"].get("reason"),x["active_v2"]["state"],x["active_v2"].get("reason")) for x in vectors],no_orders=True)))
    finally:
        no_orders();engine.dispose()

def v4():
    from trader.compact_core_v4.decision_events import Scope,Lane
    from trader.compact_core_v4.completed_bars import IncrementalBarWindow
    from trader.compact_core_v4.decision_inputs import BoundDecisionInput
    from trader.compact_core_v4.native_bar_adapter import adapt_verified_bar
    from trader.compact_core_v4.native_quote_adapter import adapt_native_quote
    from trader.compact_core_v4.kr_entry_advisory import evaluate_kr_entry_advisory
    p=json.loads(OUT.read_text());assert p["cohort"]==COHORT and p["synthetic"] and not p["operating_authority"] and len(p["vectors"])==10
    scope=Scope("KR",SCOPE,DAY,EPOCH);source="KIS_FHKST03010200"
    results=[]
    for x in p["vectors"]:
        code=x["code"];win=IncrementalBarWindow(scope,code,source,"synthetic-native-local-observation",session_open=OPEN,recent_limit=30)
        for row,m in zip(x["stored"],x["fixture_metadata"]):
            b=adapt_verified_bar(row,scope=scope,symbol=code,source=source,generation="synthetic-native-local-observation",local_sequence=m["sequence"],observed_at=datetime.fromisoformat(m["observed_at"]),session_open=OPEN,session_close=CLOSE,verified_native_scope=True)
            assert b is not None and win.add(b)=="ADDED"
        assert win.snapshot().count==46
        q=adapt_native_quote(x["quote"],scope=scope,symbol=code,expected_generation="synthetic-kr-ws",local_sequence=1)
        assert q is not None
        item=BoundDecisionInput(Lane.ENTRY,b.event,bar=b,window=win.snapshot())
        d=evaluate_kr_entry_advisory(item,quote=q,now=NOW,style=x["timing_style"],vwap=None,vwap_verified=False,pivot=x["pivot"],trigger_ok=False,setup_ok=x["setup"],order_price=float(q.ask),native_price_field="ask")
        assert d==x["legacy"],(code,d,x["legacy"])
        results.append(dict(code=code,style=x["style"],timing_style=x["timing_style"],setup=x["setup"],common_v1_equal=True,legacy_state=d["state"],legacy_reason=d.get("reason"),active_state=x["active"]["state"],active_reason=x["active"].get("reason"),active_policy=x["active"].get("entry_policy"),active_revision=x["active"].get("entry_engine_revision"),active_signal_variant=x["active"].get("signal_variant"),active_v2_rollback_state=x["active_v2"]["state"],active_v2_rollback_reason=x["active_v2"].get("reason"),native_live_quote_state=(x["live"] or {}).get("state"),authoritative_order=False))
    print("KR_S11_V4_COMPARISON",canonical(dict(cohort=COHORT,input_hash=sha(p),vectors=results,common_v1_equal=len(results),active_policy_equivalence_claim=False,account_sizing_submit_unproven=True,order_authority=False)))

if MODE=="da":da()
elif MODE=="v4":v4()
else:raise AssertionError(MODE)
