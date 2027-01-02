"""Actual original KR V3 native daily source fake HTTP, later completed day.
No authenticated market prices, no network, no order or DB in this test.
"""
from copy import deepcopy
from dataclasses import replace
from datetime import datetime,date,time,timedelta,timezone
from types import SimpleNamespace
from zoneinfo import ZoneInfo
import json,unittest
import pytest
from test_kr_pb1_kis_http_audit import _api
from trader import kis_wrapper as kw
from trader.kr import us_v3_runner_active as runner
from trader.compact_core_v4.decision_events import Scope
from kr_tp1_future_runner_source_fixture import FixtureSessionCalendar,capture_future_runner,verify_source,CALENDAR_NOTICE,BASE,TR,digest

KST=ZoneInfo("Asia/Seoul")

def calendar(scope):
    ds=[];d=date(2026,12,28)
    while len(ds)<35:
        if d.weekday()<5 and d!=date(2026,12,25):ds.append(d)
        d-=timedelta(days=1)
    return FixtureSessionCalendar(scope,date(2026,12,24),tuple(sorted(ds)),date(2026,12,28),
        datetime.combine(date(2026,12,28),time(15,30),KST),CALENDAR_NOTICE)

def payload(cal,symbol):
    rows=[]
    for d in reversed(cal.completed_dates):
        # Entire deterministic mock source. Previous Dec23 high26 agrees
        # with earlier isolated KEEP25 fixture; later Dec28 high33 arises
        # only in a distinct completed session, never on entry day.
        hi,lo,cl,op=(26,24,25,25)
        if d==date(2026,12,24):hi,lo,cl,op=(29,24,28,25)
        if d==cal.post_entry_date:hi,lo,cl,op=(33,29,32,29)
        rows.append(dict(stck_bsop_date=d.strftime("%Y%m%d"),stck_hgpr=str(hi),stck_lwpr=str(lo),stck_clpr=str(cl),stck_oprc=str(op)))
    # Forming current-day high deliberately excessive; original adapter and
    # strict capture must exclude it completely.
    rows.insert(0,dict(stck_bsop_date=cal.scope.trading_date.strftime("%Y%m%d"),stck_hgpr="100",
        stck_lwpr="29",stck_clpr="29",stck_oprc="29"))
    return dict(rt_cd="0",msg_cd="0",output1=dict(stck_shrn_iscd=symbol),output2=rows)

def fake_api(mp,scope,body,*,cont="D",raw=None):
    api=_api(mp,body=body)
    mp.setenv("KIS_ENV","practice");mp.setenv("KR_SHARED_HTTP_BUDGET_ENABLED","0");mp.setenv("KIS_HTTP_ENABLED","1")
    mp.setattr(kw,"API_BASE_URL",BASE)
    # This is the exact unrelated fictive account string in original native
    # scratch gateway Scope; no real account or credentials.
    api.CANO=scope.account.split(":")[1];api.ACNT_PRDT_CD=scope.account.split(":")[2]
    api._headers=lambda tr:{"tr_id":tr}
    bytes_=json.dumps(body,separators=(",",":"),ensure_ascii=True).encode() if raw is None else raw
    api.session.request.return_value=SimpleNamespace(status_code=200,text="",content=bytes_,headers={"tr_cont":cont},
        json=lambda:deepcopy(body))
    assert api._safe_request.__func__ is kw.KisAPI._safe_request
    return api

class KRFutureRunnerNativeSourceFixture(unittest.TestCase):
    def setUp(self):
        self.scope=Scope("KR","practice:fake:01",date(2026,12,29),"epoch")
        self.now=datetime(2026,12,29,1,0,tzinfo=timezone.utc)
        self.cal=calendar(self.scope);self.symbol="005930";self.cycle="newA"
    def tearDown(self):runner._NATIVE_CACHE.clear()
    def test_actual_native_future_completed_daily_capture(self):
        self.assertTrue(self.cal.valid())
        with pytest.MonkeyPatch.context() as mp:
            body=payload(self.cal,self.symbol);api=fake_api(mp,self.scope,body)
            runner._NATIVE_CACHE.clear()
            source=capture_future_runner(api,scope=self.scope,symbol=self.symbol,cycle=self.cycle,calendar=self.cal,clock=lambda:self.now,api_module=kw)
            self.assertIsNotNone(source);self.assertTrue(verify_source(source,scope=self.scope,symbol=self.symbol,cycle=self.cycle,entry_date=self.cal.entry_date))
            self.assertEqual(1,api.session.request.call_count)
            self.assertEqual("0",api.session.request.call_args.kwargs["params"]["fid_org_adj_prc"])
            rows=source.proof.rows
            self.assertEqual((35,"2026-12-28",33.0),(len(rows),max(x["date"] for x in rows),max(x["high"] for x in rows)))
            self.assertEqual(26.0,next(x["high"] for x in rows if x["date"]=="2026-12-23"))
            for _ in range(100):
                self.assertTrue(verify_source(source,scope=self.scope,symbol=self.symbol,cycle=self.cycle,entry_date=self.cal.entry_date))
            self.assertEqual(1,api.session.request.call_count)
            # No source capture may relabel already cached old response.
            with self.assertRaises(ValueError):capture_future_runner(api,scope=self.scope,symbol=self.symbol,cycle=self.cycle,calendar=self.cal,
                clock=lambda:self.now,api_module=kw)
            self.assertEqual(1,api.session.request.call_count)
        print("KR_FUTURE_NATIVE_DAILY_SOURCE_FIXTURE",json.dumps(dict(entry="2026-12-24",post_entry_completed="2026-12-28",
            current_session="2026-12-29",actual_native_fake_http_get=1,current_forming_high_excluded=True,source_authority=False,
            protection_rechecks=100,additional_gets=0),sort_keys=True))

    def test_original_adapter_shape_cannot_fake_later_completed_source(self):
        with pytest.MonkeyPatch.context() as mp:
            base=payload(self.cal,self.symbol)
            cases=[]
            foreign=deepcopy(base);foreign["output1"]["stck_shrn_iscd"]="000660";cases.append((foreign,"D"))
            no_post=deepcopy(base);no_post["output2"]=[r for r in no_post["output2"] if r["stck_bsop_date"]!="20261228"];cases.append((no_post,"D"))
            duplicate=deepcopy(base);duplicate["output2"].append(dict(duplicate["output2"][1]));cases.append((duplicate,"D"))
            future=deepcopy(base);future["output2"][0]["stck_bsop_date"]="20261230";cases.append((future,"D"))
            cases.append((base,"M"))
            for body,cont in cases:
                runner._NATIVE_CACHE.clear();api=fake_api(mp,self.scope,body,cont=cont)
                self.assertIsNone(capture_future_runner(api,scope=self.scope,symbol=self.symbol,cycle=self.cycle,
                    calendar=self.cal,clock=lambda:self.now,api_module=kw))
                self.assertEqual(1,api.session.request.call_count)
                self.assertFalse(runner._NATIVE_CACHE)
            runner._NATIVE_CACHE.clear()
            api=fake_api(mp,self.scope,base)
            self.assertFalse(replace(self.cal,completed_dates=(self.cal.completed_dates[0]-timedelta(days=7),)+self.cal.completed_dates[1:]).valid())
            # Original native _safe_request parses once, then original loader
            # consumes .json() again. Mutate raw and metadata only on second
            # parse, after native return, and return substituted bars. Frozen
            # bytes from native return cannot certify the substitution.
            response=api.session.request.return_value;calls=[]
            substituted=deepcopy(base);substituted["output2"][1]["stck_hgpr"]="34"
            def mutate_after_return():
                calls.append(True)
                if len(calls)>1:
                    response.content=json.dumps(substituted,separators=(",",":")).encode()
                    response.headers={"tr_cont":"M"}
                    response._nullim_http_request_id="e"*32
                    return deepcopy(substituted)
                return deepcopy(base)
            response.json=mutate_after_return
            self.assertIsNone(capture_future_runner(api,scope=self.scope,symbol=self.symbol,cycle=self.cycle,
                calendar=self.cal,clock=lambda:self.now,api_module=kw))
            self.assertGreaterEqual(len(calls),2);self.assertFalse(runner._NATIVE_CACHE)
            runner._NATIVE_CACHE.clear()
            api=fake_api(mp,self.scope,base)
            source=capture_future_runner(api,scope=self.scope,symbol=self.symbol,cycle=self.cycle,calendar=self.cal,
                clock=lambda:self.now,api_module=kw)
            self.assertIsNotNone(source)
            self.assertFalse(verify_source(replace(source,observed=source.started-timedelta(seconds=1)),scope=self.scope,
                symbol=self.symbol,cycle=self.cycle,entry_date=self.cal.entry_date))
            self.assertFalse(verify_source(source,scope=self.scope,symbol=self.symbol,cycle=self.cycle,entry_date=date(2026,12,23)))
        print("KR_FUTURE_NATIVE_DAILY_NEGATIVES",json.dumps(dict(malformed_raw_cases=5,stale_or_restamped_rejected=True,
            actual_live_source=False),sort_keys=True))
