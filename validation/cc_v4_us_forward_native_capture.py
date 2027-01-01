"""US forward-only native-shaped fake GET→actual original minute store.
Separate host receipt and declared simulated exchange observation clocks.
No historical backfill, authenticated source, broker/order authority.
"""
import copy,json,hashlib,os,sys,re
from collections import defaultdict
from datetime import datetime,timedelta,timezone,date
from decimal import Decimal
from pathlib import Path
from time import monotonic_ns
from unittest.mock import patch
from uuid import UUID
from zoneinfo import ZoneInfo
import requests
from trader.us.execution.kis_us_client import KisUSClient
from trader.us.entry_timing import opening_observer as store
from trader.us.entry_timing.opportunity import normalize_bars,evaluate_price_opportunity

assert os.environ["GITHUB_ACTIONS"]=="true" and os.environ["ALLOW_REAL_ORDER"]=="0"
def guard(e,a):
    if e in {"socket.connect","socket.connect_ex","socket.getaddrinfo","socket.sendto","subprocess.Popen","os.system","os.exec","os.spawn","os.posix_spawn"}:raise RuntimeError("NO_EXTERNAL_IO")
sys.addaudithook(guard)
NY=ZoneInfo("America/New_York");DAY="2026-12-24";OPEN=datetime(2026,12,24,9,30,tzinfo=NY);SOURCE="KIS_OVERSEAS_1M";GEN="fixture-us-forward-20261224"
ACCOUNT="practice:fake:01";SYMBOLS=tuple("USR"+str(i).zfill(2) for i in range(8))
def canon(x):return json.dumps(x,sort_keys=True,separators=(",",":"),allow_nan=False)
def sha(x):return hashlib.sha256(canon(x).encode()).hexdigest()
def raw(i):
    t=OPEN+timedelta(minutes=i);p=Decimal(109) if i<30 else Decimal(100)+Decimal(i%8)/10
    return dict(xymd=t.strftime("%Y%m%d"),xhms=t.strftime("%H%M%S"),open=str(p),
        high=str(p+Decimal(".05")),low=str(p-Decimal(".10")),last=str(p),evol="100",eamt=str(p*100))
def body(indices):return dict(rt_cd="0",output2=[raw(i) for i in indices])
def shape(row,code):
    if type(row) is not dict or any(type(row.get(k)) is not str for k in ("xymd","xhms","open","high","low","last","evol","eamt")):return False
    if row["xymd"]!="20261224" or not re.fullmatch("[0-9]{6}",row["xhms"]):return False
    if "symb" in row and row["symb"]!=code:return False
    try:
        t=datetime.strptime(row["xymd"]+row["xhms"],"%Y%m%d%H%M%S").replace(tzinfo=NY)
        v=[Decimal(row[k]) for k in ("open","high","low","last","evol","eamt")]
        return all(x.is_finite() and x>0 for x in v) and t.second==0 and OPEN<=t<OPEN+timedelta(minutes=38) and v[4]==v[4].to_integral_value()
    except (ValueError,ArithmeticError):return False
def minute(row):return datetime.strptime(row["xymd"]+row["xhms"],"%Y%m%d%H%M%S").replace(tzinfo=NY)
class Response:
    def __init__(self,payload,cont):
        self.body=copy.deepcopy(payload);self.headers={"tr_cont":cont};self.status_code=200;self.text=canon(self.body);self.url="https://fixture.invalid"
    def raise_for_status(self):return None
    def json(self):return copy.deepcopy(self.body)
def deny(*a,**k):raise AssertionError("no external network/auth/order")
class Origin:
    def __init__(self):
        a=object.__new__(KisUSClient);a._offline=False;a._tick_context=None;a._stage_deadline=None
        a._base_url="https://fixture.invalid";a.stats=defaultdict(int);a.stats["by_api"]={}
        a._build_headers=lambda tr:{"tr_id":tr};a._apply_rate_limit=lambda *a,**k:None
        self.api=a;self.ctx=None;self.calls=0;self.active=True;self.last=None
    def transport(self,url,*,headers,params,timeout,**kw):
        code,payload,cont,now=self.ctx
        expected={"AUTH":"","EXCD":"NAS","SYMB":code,"NMIN":"1","PINC":"0","NEXT":"","NREC":"120","FILL":"","KEYB":""}
        assert url.endswith("/uapi/overseas-price/v1/quotations/inquire-time-itemchartprice")
        assert headers["tr_id"]=="HHDFS76950200" and params==expected and timeout
        self.calls+=1
        response=Response(payload,cont)
        self.last=dict(ordinal=self.calls,request={"symbol":code,"params":copy.deepcopy(params),"tr_id":headers["tr_id"],
            "endpoint":"inquire-time-itemchartprice"},raw=copy.deepcopy(response.body),raw_sha256=sha(response.body),
            host_utc=datetime.now(timezone.utc).isoformat(),host_monotonic_ns=monotonic_ns(),
            host_clock_domain="actual_local_host",synthetic_observed=now.isoformat(),simulation=True,auth=False,authority=False,cont=cont)
        return response
    def read(self,code,payload,now,cont=""):
        if not self.active:return None,None
        self.ctx=(code,payload,cont,now);before=self.calls
        p=self.api.get_us_intraday_1m_page(code,"NASDAQ")
        assert self.calls==before+1 and p["rows"]==payload["output2"]
        r=copy.deepcopy(self.last);r["id"]=p["observation_id"];r["requested_at"]=p["requested_at"].isoformat();r["observed_epoch"]=p["observed_epoch"];r["next_key"]=p["next_key"]
        assert UUID(r["id"]).version==4 and p["requested_at"]<=datetime.fromisoformat(r["host_utc"])<=datetime.fromtimestamp(p["observed_epoch"],timezone.utc)
        return r,p
class Stream:
    def __init__(self,base,code):
        self.code=code;self.path=store.store_path(env="practice",account_scope=ACCOUNT,trade_date=DAY,base=base)
        self.records=[];self.receipts=[];self.seen={};self.ids=set();self.debt=False
    def feed(self,r,p,now):
        if r is None or self.debt:return "UNPROVEN"
        if r["id"] in self.ids:return "REPLAY"
        self.ids.add(r["id"])
        if r["request"]["symbol"]!=self.code or r["cont"] or p["next_key"] or not p["rows"] or any(not shape(x,self.code) for x in p["rows"]):
            self.debt=True;return "UNPROVEN"
        rows=p["rows"];mins=[minute(x) for x in rows]
        if mins!=sorted(set(mins),reverse=True) or any(t+timedelta(minutes=1)>now for t in mins):
            self.debt=True;return "UNPROVEN"
        # Use actual original store even for a valid-shaped conflict/late
        # response. A completed row's original clock is never reconstructed.
        db=store.open_store(self.path)
        try:
            changed=store.persist_bars(db,trade_date=DAY,symbol=self.code,owner="US_STANDARD",native_rows=rows,now_et=now,
                observation_id=r["id"],observed_epoch=now.timestamp())
            visible=store.load_bars(db,trade_date=DAY,symbol=self.code)
            conflicts=db.execute("select count(*) from bar_conflicts where trade_date=? and symbol=? and status='UNRESOLVED'",(DAY,self.code)).fetchone()[0]
            stored=dict((x[0],(x[1],x[2])) for x in db.execute("select minute_et,row_json,observed_utc from verified_bars where trade_date=? and symbol=? and owner='US_STANDARD' and source='KIS_OVERSEAS_1M'",(DAY,self.code)).fetchall())
            assert not store.load_bars(db,trade_date=DAY,symbol=self.code,owner="TQQQ_INFINITE")
        finally:db.close()
        new=[(i,x,t) for i,(x,t) in enumerate(zip(rows,mins)) if t.isoformat() not in self.seen]
        if conflicts or any(sha(x)!=self.seen[t.isoformat()] for x,t in zip(rows,mins) if t.isoformat() in self.seen):
            self.debt=True;return "CONFLICT"
        if not new:
            assert changed==0
            return "UNCHANGED"
        if len(new)!=1 or new[0][2]!=OPEN+timedelta(minutes=len(self.records)) or changed!=1:
            self.debt=True;return "GAP_OR_BACKFILL"
        i,x,t=new[0];key=t.isoformat();assert i==0
        assert len(visible)==len(self.records)+1 and visible[-1]["time_et"]==key
        native=normalize_bars([x],trade_date=DAY,now_et=now)
        assert len(native)==1 and native[0]==visible[-1]==json.loads(stored[key][0])
        assert datetime.fromisoformat(stored[key][1])>=datetime.fromisoformat(r["host_utc"])
        # Exact typed adapter: no source values created, integer volume proven.
        b=dict(time_et=key,open=x["open"],high=x["high"],low=x["low"],close=x["last"],volume=int(x["evol"]),turnover=x["eamt"])
        assert all(Decimal(str(native[0][a]))==Decimal(str(b[a])) for a in ("open","high","low","close","volume","turnover"))
        self.seen[key]=sha(x);self.receipts.append(r)
        self.records.append(dict(row=b,raw_index=i,raw_sha256=sha(x),receipt_id=r["id"],seq=len(self.records),
            simulated_observed=now.isoformat(),store_observed_utc=stored[key][1],store_row_sha256=sha(native[0])))
        return "ADDED"
def main():
    root=Path(os.environ["RUNNER_TEMP"])/"us-forward-store";root.mkdir(exist_ok=True)
    origin=Origin();streams=[Stream(root/"valid",code) for code in SYMBOLS]
    # Preserve and actually exercise the original offline guard before the
    # narrowly scoped replacement used only by this guarded fake transport.
    try:origin.read(SYMBOLS[0],body([0]),OPEN+timedelta(minutes=1))
    except RuntimeError as exc:assert "[US_CLIENT][OFFLINE_BLOCK]" in str(exc)
    else:raise AssertionError("original offline gate did not deny")
    assert origin.calls==0 and origin.api._offline is True
    origin.api._offline=False
    with patch.object(requests,"get",side_effect=origin.transport),patch.object(requests,"post",side_effect=deny),patch.object(requests.sessions.Session,"request",side_effect=deny),patch("trader.us.execution.kis_us_client.kis_http_block_enabled",return_value=False):
        for i in range(38):
            now=OPEN+timedelta(minutes=i+1)
            for st in streams:
                r,p=origin.read(st.code,body(range(i,-1,-1)),now)
                assert st.feed(r,p,now)=="ADDED"
                assert st.feed(r,p,now)=="REPLAY"
        assert origin.calls==304
        adverse={}
        def fresh(label):return Stream(root/label,"USRTEST")
        def feed(st,indices,now,*,payload=None,code=None,cont=""):
            r,p=origin.read(code or st.code,payload or body(indices),now,cont)
            return st.feed(r,p,now)
        n=OPEN+timedelta(minutes=4)
        st=fresh("late");adverse["late"]=feed(st,[1,0],n);assert adverse["late"]=="GAP_OR_BACKFILL"
        st=fresh("gap");assert feed(st,[0],OPEN+timedelta(minutes=1))=="ADDED"
        adverse["gap"]=feed(st,[2,0],n);assert adverse["gap"]=="GAP_OR_BACKFILL"
        assert feed(st,[2,1,0],n)=="UNPROVEN"
        st=fresh("correction");assert feed(st,[0],OPEN+timedelta(minutes=1))=="ADDED"
        bad=body([1,0]);bad["output2"][1]["high"]="115"
        adverse["correction"]=feed(st,[1,0],n,payload=bad);assert adverse["correction"]=="CONFLICT"
        st=fresh("foreign");adverse["foreign"]=feed(st,[0],n,code="OTHER");assert adverse["foreign"]=="UNPROVEN"
        st=fresh("continuation");adverse["continuation"]=feed(st,[0],n,cont="M");assert adverse["continuation"]=="UNPROVEN"
        st=fresh("malformed");bad=body([0]);bad["output2"][0]["xhms"]="999999"
        adverse["malformed"]=feed(st,[0],n,payload=bad);assert adverse["malformed"]=="UNPROVEN"
        st=fresh("future");adverse["future"]=feed(st,[0],OPEN);assert adverse["future"]=="UNPROVEN"
        assert origin.calls==314
        before=origin.calls;origin.active=False
        assert origin.read("USR00",body([0]),n)==(None,None) and origin.calls==before
    output=dict(scope=dict(account=ACCOUNT,day=DAY,source=SOURCE,generation=GEN,epoch="epoch"),streams=[
        dict(symbol=s.code,records=s.records,receipts=s.receipts) for s in streams],adverse=adverse,calls=origin.calls,positive=304,
        retired_gets=0,synthetic=True,authenticated_live=False,authority=False)
    Path(os.environ["US_FORWARD_FILE"]).write_text(canon(output))
    print("US_FORWARD_CAPTURE "+canon(dict(positive=304,physical_fake_get=origin.calls,adverse=adverse,host_clock_separate=True,auth=False)),flush=True)
if __name__=="__main__":main()
