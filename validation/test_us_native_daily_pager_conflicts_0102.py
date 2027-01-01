"""Actual original DA native-shaped DAILYPRICE GET pager → original prewarm/cache.
Synthetic account list and market/receipt clock, true fake transport boundary only.
No real authentication/order, no operating cache.
"""
import copy, hashlib, json, os, sys, tempfile
from collections import defaultdict
from contextlib import redirect_stdout
from datetime import datetime,date,timedelta,timezone
from io import StringIO
from pathlib import Path
from unittest.mock import patch
import requests
from trader.us.execution import kis_us_client as kmod
from trader.us.pb1 import v3_atr_readonly_cache as cache
from trader.us.pb1.swing_runner_exit_v3 import chandelier_from_verified_completed_bars
from trader.us.market_calendar import is_us_trading_day
from scripts import us_prewarm_v3_atr_readonly as producer

assert os.environ["GITHUB_ACTIONS"]=="true" and os.environ["ALLOW_REAL_ORDER"]=="0"
def guard(e,a):
    if e in {"socket.connect","socket.connect_ex","socket.getaddrinfo","socket.sendto","subprocess.Popen","os.system","os.exec","os.spawn","os.posix_spawn"}:raise RuntimeError("NO_EXTERNAL_IO")
sys.addaudithook(guard)
DAY="2026-11-05";NOW=datetime(2026,11,5,14,tzinfo=timezone.utc)
SYMBOLS=("PG","REGN")
def canon(x):return json.dumps(x,sort_keys=True,separators=(",",":"),allow_nan=False)
def digest(x):return hashlib.sha256(canon(x).encode()).hexdigest()
days=[];d=date.fromisoformat(DAY)-timedelta(days=1)
while len(days)<80:
    if is_us_trading_day(d):days.append(d)
    d-=timedelta(days=1)
days.reverse()
def row(i,*,changed=False):
    # Changed recent high/low/close remains individually sane and within the
    # actual cache's corporate-action bounds, yet changes actual Wilder ATR.
    px,high,low=("94","110","93") if changed else ("100","101","99")
    return dict(xymd=days[i].strftime("%Y%m%d"),open=px,high=high,low=low,clos=px,tvol="1000")
def clean_rows():return [row(i) for i in range(80)]
def pages(case):
    first=[row(i) for i in range(79,39,-1)]
    second=[row(i) for i in range(39,-1,-1)]
    if case=="coherent_overlap":second.insert(0,row(40))
    if case=="conflict_overlap":second.insert(0,row(40,changed=True))
    if case=="coherent_same_page":first.insert(1,row(79))
    if case=="conflict_same_page":first.insert(1,row(79,changed=True))
    return [first,second]
class Response:
    def __init__(self,payload):
        self.body=copy.deepcopy(payload);self.headers={};self.status_code=200
        self.text=canon(self.body);self.url="https://fixture.invalid"
    def raise_for_status(self):return None
    def json(self):return copy.deepcopy(self.body)
class FixedClock(datetime):
    @classmethod
    def now(cls,tz=None):
        return NOW.astimezone(tz) if tz else NOW.replace(tzinfo=None)
def deny(*a,**k):raise AssertionError("no external network/auth/order")
class Source:
    def __init__(self,case):
        a=object.__new__(kmod.KisUSClient);a._offline=False;a._tick_context=None;a._stage_deadline=None
        a._base_url="https://fixture.invalid";a.stats=defaultdict(int);a.stats["by_api"]={}
        a._build_headers=lambda tr:{"tr_id":tr};a._apply_rate_limit=lambda *a,**k:None
        a._response_cache={};a.env="practice";a._stage_max_attempts=1
        self.a=a;self.calls=[];self.balance_calls=[];self.histories={};self.pages={s:pages(case if s=="REGN" else "clean") for s in SYMBOLS}
        self.raw_history=a.get_us_daily_price_history
        def history(symbol,exchange,**kw):
            assert kw==dict(as_of_date=days[-1].strftime("%Y%m%d"),required_bars=80,max_pages=6)
            result=self.raw_history(symbol,exchange,**kw)
            assert a.last_daily_pages==2
            self.histories[symbol]=copy.deepcopy(result)
            return result
        a.get_us_daily_price_history=history
        def balance(*,force_refresh):
            assert force_refresh is True;self.balance_calls.append(1)
            # Read-only fixture account roster; not actual account GET/authentication.
            return dict(balance_complete=True,balance_authoritative=True,output1=[
                dict(ovrs_pdno="REGN",ovrs_excg_cd="NASD",ovrs_cblc_qty="5"),
                dict(ovrs_pdno="PG",ovrs_excg_cd="NYSE",ovrs_cblc_qty="5"),
                dict(ovrs_pdno="TQQQ",ovrs_excg_cd="NASD",ovrs_cblc_qty="9")])
        a.get_us_balance=balance
    def transport(self,url,*,headers,params,timeout,**kw):
        assert url=="https://fixture.invalid/uapi/overseas-price/v1/quotations/dailyprice"
        symbol=params["SYMB"];assert symbol in SYMBOLS
        index=sum(x["symbol"]==symbol for x in self.calls)
        assert index<2
        bymd=(days[-1] if index==0 else days[40]-timedelta(days=1)).strftime("%Y%m%d")
        expected=dict(AUTH="",EXCD="NAS" if symbol=="REGN" else "NYS",SYMB=symbol,GUBN="0",BYMD=bymd,MODP="0")
        assert headers=={"tr_id":"HHDFS76240000"} and params==expected and timeout>0
        body=dict(rt_cd="0",output2=self.pages[symbol][index])
        self.calls.append(dict(symbol=symbol,index=index,raw=copy.deepcopy(body["output2"]),params=copy.deepcopy(params),sha=digest(body)))
        return Response(body)
def expected_chandelier(rows):
    return chandelier_from_verified_completed_bars(rows,decision_date=DAY)
artifact={}
for case in ("clean","coherent_overlap","conflict_overlap","coherent_same_page","conflict_same_page"):
    origin=Source(case)
    direct=[]
    for s in SYMBOLS:
        original=clean_rows()
        raw=[r for page in origin.pages[s] for r in page]
        try:
            parsed,latest=cache.normalize_kis_completed_bars(raw,symbol=s,decision_date=DAY)
            outcome="ACCEPTED"
        except ValueError as exc:
            assert "DUPLICATE_BAR_CONFLICT" in str(exc)
            outcome="DUPLICATE_BAR_CONFLICT"
        direct.append(outcome)
    assert direct==["ACCEPTED","DUPLICATE_BAR_CONFLICT" if case.startswith("conflict") else "ACCEPTED"]
    with tempfile.TemporaryDirectory() as tmp:
        root=Path(tmp);output=StringIO()
        # Prove original public offline guard still denies, then confine exact
        # native daily GET to fake HTTP for this disposable source fixture.
        with patch.object(requests,"get",side_effect=origin.transport),patch.object(requests,"post",side_effect=deny),patch.object(requests.Session,"request",side_effect=deny):
            try:origin.a.get_us_daily_price("REGN","NASDAQ")
            except RuntimeError as exc:assert "OFFLINE_BLOCK" in str(exc)
            else:raise AssertionError("original offline guard did not fire")
            assert not origin.calls and origin.a._offline
            origin.a._offline=False
            with patch.object(kmod,"kis_http_block_enabled",return_value=False),patch.object(kmod,"KisUSClient",side_effect=lambda env:origin.a if env=="practice" else deny()),patch.object(cache,"_ROOT",root),patch.object(cache,"datetime",FixedClock),patch.object(sys,"argv",["prewarm","--trade-date",DAY,"--confirm-practice-readonly"]),redirect_stdout(output):
                assert producer.main()==0
        result=json.loads(output.getvalue().splitlines()[-1]);assert result["status"]=="COMPLETE" and result["verified"]==2 and result["checked"]==2
        assert result["orders_submitted"]==result["cancels_submitted"]==0
        assert len(origin.calls)==4 and len(origin.balance_calls)==1 and [c["symbol"] for c in origin.calls]==["PG","PG","REGN","REGN"]
        records={}
        for s in SYMBOLS:
            path=root/"runtime"/"us-v3-atr"/DAY/(s+".json")
            envelope=json.loads(path.read_text())
            loaded=cache.load_verified_kis_daily_cache(symbol=s,decision_date=DAY,root=root,now=NOW)
            assert loaded==envelope["bars"] and len(loaded)==80 and len(origin.histories[s])==80
            assert tuple(x["trade_date"] for x in loaded)==tuple(d.isoformat() for d in days)
            original,_=cache.normalize_kis_completed_bars(clean_rows(),symbol=s,decision_date=DAY)
            correct=expected_chandelier(original);actual=expected_chandelier(loaded)
            changed=s=="REGN" and case.startswith("conflict")
            assert correct["valid"] and actual["valid"] and ((actual["atr14"]!=correct["atr14"])==changed)
            idx=40 if case=="conflict_overlap" else 79
            assert (loaded[idx]["high"],loaded[idx]["low"],loaded[idx]["close"])==((110.,93.,94.) if changed else (101.,99.,100.))
            records[s]=dict(envelope=envelope,source_chandelier=actual,clean_chandelier=correct,changed=changed,raw=origin.pages[s])
        artifact[case]=records
        print("DA_DAILY_PAGER_DUPLICATE "+canon(dict(case=case,arm=sys.argv[1],raw_direct=direct,pages=len(origin.calls),verified=result["verified"],balance_fixture=len(origin.balance_calls),regn_atr=records["REGN"]["source_chandelier"]["atr14"],clean_atr=records["REGN"]["clean_chandelier"]["atr14"],regn_stop=records["REGN"]["source_chandelier"]["stop"],healthy_atr=records["PG"]["source_chandelier"]["atr14"],orders=0,auth=False)),flush=True)
Path(sys.argv[2]).write_text(canon(artifact),encoding="utf-8")
