"""Actual original native daily GET history in a network-fenced fake source.

Raw response capture occurs in the actual requests.get callback, before the
native history method deduplicates dates. No real API, DB, token or order.
"""
from contextlib import ExitStack
from dataclasses import replace
from datetime import date,datetime,timedelta,timezone
from decimal import Decimal as D
from hashlib import sha256
from time import perf_counter_ns
from statistics import mean,median
from unittest.mock import patch
import copy,json,os,unittest
import requests

from trader.us.execution.kis_us_client import KisUSClient
from trader.us.market_calendar import previous_completed_us_session,regular_close_time_for_date,us_calendar_supported_years,is_us_trading_day
from trader.compact_core_v4.decision_events import Scope
from trader.compact_core_v4.us_tp1_prior_daily import (freeze_captured_page,project_original_prior,
    read_prior_feature,AdjustmentWitness,RAW_BASIS,NY)
from trader.compact_core_v4.us_tp1_policy_review import first_tp_review,ReviewScope,FirstObservation,freeze_new_cycle_review
from trader.us.entry_exit_contract import build_us_entry_exit_contract

OWNER="a"*64
BASIS="b"*64
SOURCE="c"*64
NOW=datetime(2026,12,30,15,0,1,tzinfo=timezone.utc)

def row(day,close="115.00",**changes):
    return dict(xymd=day.strftime("%Y%m%d"),high="120.00",low="100.00",clos=close,
                open="110.00",tvol="1000")|changes

class Response:
    headers={}
    def __init__(self,data):self.data=data
    def raise_for_status(self):pass
    def json(self):return copy.deepcopy(self.data)

class NativeSource:
    def __init__(self,*,scope,now):
        self.scope=scope;self.now=now;self.calls=[]
    def enter(self,stack):
        # Original HTTP is enabled only inside a synthetic callback scope.
        # Global runner audit rejects all actual sockets / external requests.
        stack.enter_context(patch.dict(os.environ,dict(KIS_HTTP_BLOCK="0",OFFLINE_MODE="0",US_OFFLINE_MODE="0",
            US_SHARED_KIS_LIMITER_ENABLED="0",US_KIS_DAILY_CACHE_TTL_SEC="60",US_PREP_RECOVERY_RUN="0")))
        self.client=KisUSClient(env="practice")
        stack.enter_context(patch.object(self.client,"get_access_token",return_value="fixture-token"))
        stack.enter_context(patch.object(requests,"get",side_effect=self.fake))
    def fake(self,url,*,headers,params,timeout):
        sym=params["SYMB"];d=params["BYMD"]
        assert url.endswith("/quotations/dailyprice") and params["GUBN"]=="0" and params["MODP"]=="0"
        assert headers["authorization"]=="Bearer fixture-token" and 0<timeout<=10
        payload={"rt_cd":"0","output2":copy.deepcopy(self.mapping[d])}
        p=freeze_captured_page(scope=self.scope,symbol=sym,exchange=self.exchange,owner_digest=OWNER,
            request_id=f"fixture-read-{len(self.calls)+1}",captured_at=self.capture_at,url=url,tr_id=headers["tr_id"],
            params=dict(params),raw_response=payload)
        self.calls.append(p);return Response(payload)
    def history(self,symbol,rows_by_date,*,capture_at=None,required=2,max_pages=2):
        self.mapping=rows_by_date;self.exchange="NASDAQ";self.capture_at=capture_at or self.now
        start=len(self.calls);prior=previous_completed_us_session(self.scope.trading_date)
        result=self.client.get_us_daily_price_history(symbol,"NASDAQ",as_of_date=prior.strftime("%Y%m%d"),
                 required_bars=required,max_pages=max_pages)
        return result,tuple(self.calls[start:]),self.client.last_daily_pages,required,max_pages

def advisory(scope,symbol,now,prior=None,prior_close=None):
    with patch.dict(os.environ,dict(US_SWING_EXIT_MODE="V3_ACTIVE_PRACTICE",US_SWING_V3_DEPLOY_APPROVED="1",KIS_ENV="practice")):
        old=build_us_entry_exit_contract(dict(symbol=symbol,strategy_owner="US_STANDARD",position_action="NEW_POSITION_BUY",entry_style_selected="entry_pullback"))
    ss=ReviewScope(scope.account,scope.epoch,symbol,"fixture-buy-cycle","fixture-buy-life")
    r=freeze_new_cycle_review(base_contract=old,scope=ss,new_position_action="NEW_POSITION_BUY",mode="SELECTIVE")
    dt=previous_completed_us_session(scope.trading_date)
    o=FirstObservation(ss,r.digest,"fixture-native-quote","d"*64,now,now-timedelta(seconds=1),now,
         D("103.50"),D("100.00"),10,10,BASIS,dt,prior_close,timedelta(seconds=5),"NOT_TRIGGERED","CLEAR",True,True,True)
    return first_tp_review(review=r,base_contract=old,observation=o,prior_daily=prior)

def context(scope,symbol,now):
    day=previous_completed_us_session(scope.trading_date)
    b=AdjustmentWitness(scope,symbol,day,RAW_BASIS,RAW_BASIS,RAW_BASIS,True,BASIS,SOURCE,now)
    return day,b

def project(scope,symbol,now,capture,**changes):
    result,pages,count,required,max_pages=capture
    day,b=context(scope,symbol,now)
    args=dict(scope=scope,symbol=symbol,exchange="NASDAQ",expected_owner_digest=OWNER,
        pages=pages,expected_page_digests=tuple(p.digest for p in pages),
        native_history_rows=result,native_page_count=count,native_required_bars=required,native_max_pages=max_pages,
        source_run_complete=True,verified_original_source=True,basis=b,expected_basis_digest=b.digest(),now=now)
    return project_original_prior(**(args|changes))

def read(f,scope,symbol,now,**changes):
    return read_prior_feature(**(dict(feature=f,scope=scope,symbol=symbol,exchange="NASDAQ",expected_owner_digest=OWNER,
        expected_feature_digest=f.digest,expected_basis_identity=BASIS,now=now)|changes))

class PriorDailyNative(unittest.TestCase):
    def setUp(self):self.scope=Scope("US","fixture-account",date(2026,12,30),"fixture-epoch");self.now=NOW
    def map(self,scope=None):
        d,_=context(scope or self.scope,"XYZ",self.now);prev=previous_completed_us_session(d)
        return {d.strftime("%Y%m%d"):[row(d),row(prev,"113.00")]}
    def test_exact_old_source_reuse_cache_and_full_no_blacklist(self):
        with ExitStack() as stack:
            n=NativeSource(scope=self.scope,now=self.now);n.enter(stack)
            for symbol in ("XYZ","GILD"):
                before=len(n.calls);cap=n.history(symbol,self.map())
                self.assertEqual((1,1),(len(cap[1]),cap[2]))
                f=project(self.scope,symbol,self.now,cap);self.assertIsNotNone(f)
                bar,close=read(f,self.scope,symbol,self.now)
                self.assertEqual((D("120"),D("100"),D("115"),BASIS),
                    (bar.high,bar.low,bar.close,bar.basis))
                self.assertEqual(16,close.astimezone(NY).hour)
                self.assertEqual(7,advisory(self.scope,symbol,self.now,bar,close).target_qty)
                # Same history cache returns rows without a second GET; the
                # original feature remains valid, but no new capture is minted.
                again=n.history(symbol,self.map())
                self.assertEqual(0,len(again[1]));self.assertIsNone(project(self.scope,symbol,self.now,again))
                self.assertEqual((bar,close),read(f,self.scope,symbol,self.now))
                self.assertEqual(before+1,len(n.calls));self.assertIsNone(read(f,self.scope,symbol,self.now+timedelta(days=1)))
            # Same synthetic code as source; no historical result claimed.
            print("PRIOR_NATIVE_REUSE",dict(gets=len(n.calls),output_unit="one_prior_OHLC",warm_gets=0,raw_source_auth="fixture"),flush=True)

    def test_actual_native_dedup_conflict_and_invalid_source_fallback(self):
        day,_=context(self.scope,"XYZ",self.now);key=day.strftime("%Y%m%d")
        cases=(
          ("DUP",[row(day),row(day,"114.00")]),("ALIAS",[row(day,close="115.00",ovrs_nmix_hgpr="121.00")]),
          ("DATE",[row(day,date="2026-12-28")]),("MISSING",[row(day,high="")]),
          ("FLAT",[row(day,close="100.00",high="100.00")]),("NO_PRIOR",[row(previous_completed_us_session(day))]),
          ("FUTURE",[row(self.scope.trading_date)]))
        with ExitStack() as stack:
            n=NativeSource(scope=self.scope,now=self.now);n.enter(stack)
            for symbol,rows in cases:
                cap=n.history(symbol,{key:rows},max_pages=1)
                self.assertEqual(1,len(cap[1]))
                if symbol=="DUP":
                    # Native history old dedupe demonstrably loses first row.
                    self.assertEqual(1,len(cap[0]));self.assertEqual("114.00",cap[0][0]["clos"])
                self.assertIsNone(project(self.scope,symbol,self.now,cap),symbol)
            cap=n.history("GOOD",self.map(),max_pages=1);f=project(self.scope,"GOOD",self.now,cap)
            self.assertIsNotNone(f)
            p=cap[1][0];raw=json.loads(p.response_body);raw["output2"][0]["clos"]="114.00"
            bad=replace(p,response_body=json.dumps(raw,sort_keys=True,separators=(",",":"),ensure_ascii=False))
            bad=replace(bad,digest=bad.computed_digest())
            self.assertIsNone(project(self.scope,"GOOD",self.now,cap,pages=(bad,)))
            day,b=context(self.scope,"GOOD",self.now)
            for change in (dict(continuity_proven=False),dict(quote_price_basis="ADJUSTED"),dict(symbol="WRONG")):
                bb=replace(b,**change)
                self.assertIsNone(project(self.scope,"GOOD",self.now,cap,basis=bb,expected_basis_digest=bb.digest()))
            self.assertIsNone(project(self.scope,"GOOD",self.now,cap,verified_original_source=False))
            self.assertIsNone(project(self.scope,"GOOD",self.now,cap,source_run_complete=False))
            self.assertIsNone(read(f,self.scope,"GOOD",self.now,expected_basis_identity="d"*64))
            self.assertIsNone(read(f,self.scope,"GOOD",self.now,expected_owner_digest="d"*64))
            self.assertIsNone(read(replace(f,close=D("119")),self.scope,"GOOD",self.now,expected_feature_digest=f.digest))
            self.assertEqual(2,advisory(self.scope,"GOOD",self.now,None,None).target_qty)
            req=json.loads(p.request_body);req["params"]["MODP"]="1"
            altered=replace(p,request_body=json.dumps(req,sort_keys=True,separators=(",",":"),ensure_ascii=False))
            altered=replace(altered,digest=altered.computed_digest())
            self.assertIsNone(project(self.scope,"GOOD",self.now,cap,pages=(altered,),expected_page_digests=(altered.digest,)))

    def test_prior_official_early_close_multi_page_and_clock(self):
        scope=Scope("US","fixture-account",date(2026,12,28),"fixture-epoch")
        now=datetime(2026,12,28,15,0,1,tzinfo=timezone.utc)
        d,_=context(scope,"XYZ",now);self.assertEqual(date(2026,12,24),d)
        older=previous_completed_us_session(d);mapping={d.strftime("%Y%m%d"):[row(d)],
            (d-timedelta(days=1)).strftime("%Y%m%d"):[row(older,"113.00")]}
        with ExitStack() as stack:
            n=NativeSource(scope=scope,now=now);n.enter(stack)
            cap=n.history("XYZ",mapping);self.assertEqual((2,2),(len(cap[1]),cap[2]))
            f=project(scope,"XYZ",now,cap);self.assertIsNotNone(f)
            self.assertEqual(13,read(f,scope,"XYZ",now)[1].astimezone(NY).hour)
            self.assertIsNone(project(scope,"XYZ",now,cap,pages=cap[1][:1],expected_page_digests=(cap[1][0].digest,)))
            # Same raw later response falsely includes target after BYMD moved back.
            badmap=mapping|{(d-timedelta(days=1)).strftime("%Y%m%d"):[row(d,"114.00"),row(older)]}
            bad=n.history("DUPPAGE",badmap)
            self.assertEqual(2,len(bad[1]));self.assertIsNone(project(scope,"DUPPAGE",now,bad))
        with ExitStack() as stack:
            n=NativeSource(scope=self.scope,now=self.now);n.enter(stack)
            prior,_=context(self.scope,"XYZ",self.now);official=datetime.combine(prior,regular_close_time_for_date(prior),NY)
            cap=n.history("EARLY",self.map(),capture_at=official-timedelta(seconds=1))
            self.assertIsNone(project(self.scope,"EARLY",self.now,cap))
            cap=n.history("FUTCLOCK",self.map(),capture_at=self.now+timedelta(seconds=1))
            self.assertIsNone(project(self.scope,"FUTCLOCK",self.now,cap))
        # The first supported trading day cannot certify a previous session
        # in an unsupported calendar year from the native weekday heuristic.
        earliest=date(min(us_calendar_supported_years()),1,1)
        while not is_us_trading_day(earliest):earliest+=timedelta(days=1)
        prior=previous_completed_us_session(earliest);self.assertNotIn(prior.year,us_calendar_supported_years())
        s=Scope("US","fixture-account",earliest,"fixture-epoch")
        dt=datetime.combine(earliest,datetime.min.time(),NY)+timedelta(hours=10)
        with ExitStack() as stack:
            n=NativeSource(scope=s,now=dt);n.enter(stack)
            cap=n.history("YEARBOUND",{prior.strftime("%Y%m%d"):[row(prior)]},required=1,max_pages=1)
            self.assertEqual(1,len(cap[1]));self.assertIsNone(project(s,"YEARBOUND",dt,cap))

    def test_prepared_source_reuse_held_and_eight_candidates_cost(self):
        nload=int(os.environ["CC_V4_TP1_LOAD"]);symbols=[f"S{i:02}" for i in range(nload+8)]
        projected=[];repeated=[];features=[]
        with ExitStack() as stack:
            n=NativeSource(scope=self.scope,now=self.now);n.enter(stack)
            for s in symbols:
                cap=n.history(s,self.map());t=perf_counter_ns();f=project(self.scope,s,self.now,cap);projected.append((perf_counter_ns()-t)/1e6)
                self.assertIsNotNone(f);features.append((s,f))
            count=len(n.calls);self.assertEqual(nload+8,count)
            for _ in range(20):
                for s,f in features:
                    t=perf_counter_ns();r=read(f,self.scope,s,self.now);repeated.append((perf_counter_ns()-t)/1e6)
                    self.assertIsNotNone(r)
            self.assertEqual(count,len(n.calls))
        def stat(a):
            aa=sorted(a);return tuple(round(x,4) for x in (mean(a),median(a),aa[(95*len(aa)+99)//100-1],max(a)))
        print("US_TP1_PRIOR_SOURCE_COST",dict(holdings=nload,candidates=8,native_fake_GET=count,
            added_GET=0,project_ms_mean_p50_p95_max=stat(projected),read_samples=len(repeated),
            read_ms_mean_p50_p95_max=stat(repeated),orders=0,scope="fixture_not_operating"),flush=True)
