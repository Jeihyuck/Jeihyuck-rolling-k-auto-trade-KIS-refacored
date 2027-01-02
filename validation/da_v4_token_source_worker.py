"""Actual source-layer benchmark only, synthetic KIS transport; no order or auth."""
import copy,hashlib,json,math,os,sys,tempfile,time,logging,uuid
from pathlib import Path
from datetime import datetime,timezone,timedelta
def audit(e,a):
    if e in {"socket.connect","socket.connect_ex","socket.getaddrinfo","socket.sendto","subprocess.Popen","os.system","os.exec","os.spawn","os.posix_spawn","sqlite3.connect"}:raise RuntimeError("external operation prohibited")
sys.addaudithook(audit)
import requests
from unittest.mock import patch
from trader.us.execution import kis_us_client as mod
from trader.us.execution.kis_us_registry import get_tr_info,TOKEN_PATH
from trader.us.execution.kis_us_client import KisUSClient
from tests.us.test_us_price_aware_opening_entry_20261029 import sample_native_rows
assert os.environ["GITHUB_ACTIONS"]=="true" and os.environ["ALLOW_REAL_ORDER"]=="0"
root=Path(os.environ["TOKEN_SOURCE_TREE"]).resolve()
module_path=Path(mod.__file__).resolve()
assert module_path==root/"trader/us/execution/kis_us_client.py"
raw=module_path.read_bytes();blob=hashlib.sha1(("blob "+str(len(raw))+chr(0)).encode()+raw).hexdigest()
assert blob==os.environ["TOKEN_EXPECTED_BLOB"]
arm=os.environ["TOKEN_ARM"]
assert arm in ("old","fixed")
assert os.environ["US_BALANCE_EXCHANGES"]=="NASD,NYSE,AMEX"
logging.getLogger().setLevel(logging.WARNING)
VENUES=("NASD","NYSE","AMEX")
HOLDINGS=("GD","APP","ZS","LSCC","PANW","DHR","TMO","PG","REGN","AMGN","MSFT","AAPL","IBM","HON","RTX")
CANDIDATES=("MA","ICE","V","CME","NOC","ORCL","ADBE","CRM")
DAY="20261028"
BARS=sample_native_rows(30)
assert len(BARS)==30 and [r["xhms"] for r in BARS]==[(datetime(2026,10,28,9,30)+timedelta(minutes=i)).strftime("%H%M%S") for i in range(30)]
assert all(r["xymd"]==DAY for r in BARS)
def canonical(v):return json.dumps(v,sort_keys=True,separators=(",",":"),allow_nan=False)
def digest(v):return hashlib.sha256(canonical(v).encode()).hexdigest()
def client():
    c=KisUSClient(env="practice",offline=True)
    c._offline=False
    c._assert_not_offline=lambda *_:None
    c._apply_rate_limit=lambda *_a,**_k:None
    c._stage_max_attempts=1
    c._base_url="https://broker.invalid";c._cano="fixture";c._acnt_prdt_cd="00"
    c._app_key="source-fixture-key";c._app_secret="source-fixture-secret"
    return c
class Response:
    status_code=200
    def __init__(self,data):self.data=data;self.headers={"tr_cont":"D"}
    def raise_for_status(self):pass
    def json(self):return copy.deepcopy(self.data)
def phase(c,n,phase):
    assert not c._response_cache
    holdings=HOLDINGS[:n]
    all_symbols=holdings+CANDIDATES
    listings={s:VENUES[i%3] for i,s in enumerate(holdings)}
    listings.update({s:VENUES[i%3] for i,s in enumerate(CANDIDATES)})
    rows={s:{"ovrs_pdno":s,"ovrs_excg_cd":listings[s],"ovrs_cblc_qty":str(i+1),"ord_psbl_qty":str(i+1),"pchs_avg_pric":"100","now_pric2":"101"} for i,s in enumerate(holdings)}
    quotes={s:{"last":str(100+i),"bid":str(99.99+i),"ask":str(100.01+i)} for i,s in enumerate(all_symbols)}
    requests_seen=[];raw_seen=[];counts={"token":0,"balance":0,"price":0,"minute":0}
    def headers_ok(h,tr):
        assert h["appkey"]=="source-fixture-key" and h["appsecret"]=="source-fixture-secret"
        assert h["authorization"]=="Bearer source-fixture-token" and h["tr_id"]==tr
    def post(url,**kw):
        assert url=="https://broker.invalid"+TOKEN_PATH and kw["json"]=={"grant_type":"client_credentials","appkey":"source-fixture-key","appsecret":"source-fixture-secret"}
        counts["token"]+=1
        return Response({"access_token":"source-fixture-token"})
    def get(url,*,headers,params,timeout):
        assert isinstance(timeout,(float,int)) and 0<timeout<=10
        if url=="https://broker.invalid"+get_tr_info("us_balance")["path"]:
            headers_ok(headers,"VTTS3012R");v=params["OVRS_EXCG_CD"]
            assert v in VENUES and params["CANO"]=="fixture" and params["ACNT_PRDT_CD"]=="00"
            assert params["CTX_AREA_FK200"]==params["CTX_AREA_NK200"]=="" and params["TR_CRCY_CD"]=="USD"
            d={"rt_cd":"0","output1":[rows[s] for s in holdings if listings[s]==v],"output2":{}}
            label=("balance",v);counts["balance"]+=1
        elif url=="https://broker.invalid"+get_tr_info("us_price")["path"]:
            headers_ok(headers,get_tr_info("us_price")["tr_id"])
            s=params["SYMB"];assert s in all_symbols and params["EXCD"]==c._resolve_quote_excd(listings[s])
            assert params["AUTH"]==""
            d={"rt_cd":"0","output":quotes[s]};label=("price",s);counts["price"]+=1
        else:
            assert url=="https://broker.invalid/uapi/overseas-price/v1/quotations/inquire-time-itemchartprice"
            headers_ok(headers,"HHDFS76950200")
            s=params["SYMB"];assert s in CANDIDATES and params["EXCD"]==c._resolve_quote_excd(listings[s])
            assert params=={"AUTH":"","EXCD":params["EXCD"],"SYMB":s,"NMIN":"1","PINC":"0","NEXT":"","NREC":"30","FILL":"","KEYB":""}
            d={"rt_cd":"0","output2":BARS};label=("minute",s);counts["minute"]+=1
        requests_seen.append((label,headers["tr_id"],digest(params)))
        raw_seen.append((label,digest(d)))
        return Response(d)
    # Instrumentation and fake transport identical across arms, wall/CPU both.
    with patch.object(requests,"get",side_effect=get),patch.object(requests,"post",side_effect=post),patch.object(requests.sessions.Session,"request",side_effect=AssertionError("external HTTP")):
        start=time.perf_counter_ns();cpu=time.process_time_ns()
        raw_balance=c.get_us_balance(force_refresh=True)
        prices=[c.get_us_price(s,listings[s],max_quote_age_sec=5) for s in all_symbols]
        pages=[c.get_us_intraday_1m_page(s,listings[s],count=30,deadline_monotonic=time.monotonic()+5) for s in CANDIDATES]
        wall_ms=(time.perf_counter_ns()-start)/1e6;cpu_ms=(time.process_time_ns()-cpu)/1e6
    # Exact native original output and complete source sequence after measured boundary.
    assert raw_balance["balance_complete"] is True and raw_balance["balance_authoritative"] is True
    assert raw_balance["queried_exchanges"]==list(VENUES) and not raw_balance["failed_exchanges"]
    expected_balance=[rows[s] for v in VENUES for s in holdings if listings[s]==v]
    assert raw_balance["output1"]==expected_balance and raw_balance["raw_count"]==n
    qualified_prices=[]
    for s,p in zip(all_symbols,prices):
        assert p["rt_cd"]=="0" and p["output"]==quotes[s] and p["_quote_quality"]=="FRESH" and p["_quote_source"]=="KIS_LIVE"
        assert type(p["_quote_asof_epoch"]) is float and p["_quote_asof_epoch"]>0 and p["_quote_age_sec"]==0.0
        qualified_prices.append({k:v for k,v in p.items() if k!="_quote_asof_epoch"})
    identities=[];qualified_pages=[]
    for p in pages:
        assert p["rows"]==BARS and p["next_key"]==""
        assert p["requested_at"].tzinfo is not None and p["requested_at"].timestamp()<=p["observed_epoch"]
        assert uuid.UUID(p["observation_id"]).version==4
        identities.append(p["observation_id"]);qualified_pages.append({"rows":p["rows"],"next_key":p["next_key"]})
    assert len(set(identities))==8
    assert counts=={"token":1 if phase=="cold" else 0,"balance":3,"price":n+8,"minute":8}
    assert [x[0] for x in requests_seen]==[("balance",v) for v in VENUES]+[("price",s) for s in all_symbols]+[("minute",s) for s in CANDIDATES]
    assert math.isfinite(wall_ms) and wall_ms>0 and math.isfinite(cpu_ms) and cpu_ms>0
    return dict(phase=phase,wall_ms=wall_ms,cpu_ms=cpu_ms,counts=counts,request_sha=digest(requests_seen),
        raw_sha=digest(raw_seen),result_sha=digest([raw_balance,qualified_prices,qualified_pages]),holding_count=n,candidate_count=8,bar_rows=240)
def run(n):
    assert n in (5,10,15)
    with tempfile.TemporaryDirectory(dir=os.environ["TMPDIR"],prefix="source-token-fixture-") as d:
        before=Path.cwd();os.chdir(d)
        try:
            mod._TOKEN_CACHE={"access_token":None,"expires_at":None} if arm=="old" else {}
            cold=phase(client(),n,"cold")
            warm=phase(client(),n,"warm")
            for fld in ("request_sha","raw_sha","result_sha","holding_count","candidate_count","bar_rows"):
                assert cold[fld]==warm[fld],(fld,cold,warm)
            return {"cold":cold,"warm":warm,"arm":arm,"blob":blob,"broker_authenticated":False,"order_authority":False}
        finally:os.chdir(before)
print("TOKEN_READY "+canonical({"arm":arm,"blob":blob,"module":str(module_path)}),flush=True)
for line in sys.stdin:
    req=json.loads(line)
    if req=="STOP":break
    assert type(req) is dict and type(req["load"]) is int
    print("TOKEN_RESULT "+canonical({"pair":req["pair"],**run(req["load"])}),flush=True)
