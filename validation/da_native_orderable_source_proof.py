"""Isolated DA native balance page-shape and read-only quantity diagnostics."""
import copy,json,os,time
from types import SimpleNamespace
from unittest.mock import patch
import requests
from trader.us.execution.kis_us_client import KisUSClient
from trader.us.data_provider import normalize_us_balance
from trader.us.runner.protection_balance_observation import native_quantities
from trader.us.execution.order_router import _get_broker_position
from trader.us.execution.us_sell_qty_guard import resolve_sell_qty
assert os.environ["GITHUB_ACTIONS"]=="true" and os.environ["ALLOW_REAL_ORDER"]=="0"
VENUES=("NASD","NYSE","AMEX")
def row(sym="A",venue="NASD",qty="10",orderable="3"):
    return dict(ovrs_pdno=sym,ovrs_excg_cd=venue,ovrs_cblc_qty=qty,ord_psbl_qty=orderable,pchs_avg_pric="100")
peer=row("B","NYSE","4","4")
def body(output):return {"rt_cd":"0","output1":output,"output2":{}}
def plan(rows):return {"NASD":[body(rows)],"NYSE":[body([peer])],"AMEX":[body([])]}
def client():
    c=KisUSClient(env="practice",offline=True)
    c._assert_not_offline=lambda *a:None
    c._build_headers=lambda tr:{"tr_id":tr}
    c._apply_rate_limit=lambda *a,**kw:None
    c._base_url="https://broker.invalid"
    c._cano="fixture";c._acnt_prdt_cd="00"
    c._stage_max_attempts=1
    return c
class R:
    def __init__(self,d):
        self.d=copy.deepcopy(d)
        self.headers={"tr_cont":self.d.pop("__cont","D")}
    def raise_for_status(self):pass
    def json(self):return copy.deepcopy(self.d)

from dataclasses import dataclass,asdict
from hashlib import sha256
import re,uuid,threading
SYMS=("ovrs_pdno","pdno","PDNO","symbol","item_cd","prdt_code")
EXCH=("ovrs_excg_cd","tr_mket_name","exchange","excd")
HOLD=("ovrs_cblc_qty","cblc_qty","hldg_qty","qty")
ORDER=("ord_psbl_qty","sll_psbl_qty","sellable_qty","orderable_qty")
VENUE_ALIASES={"NASD":"NASD","NASDAQ":"NASD","NYSE":"NYSE","AMEX":"AMEX"}
TTL=2_000_000_000
def encode(v):return json.dumps(v,sort_keys=True,separators=(",",":"),allow_nan=False)
def digest(s):return sha256(s.encode()).hexdigest()
def keys(row,aliases):
    return [row[k] for k in aliases if k in row]
def symbol(v):
    if type(v) is not str or not re.fullmatch(r"[A-Z][A-Z0-9.-]{0,11}",v):raise ValueError
    return v
def venue(v):
    if type(v) is not str or v not in VENUE_ALIASES:raise ValueError
    return VENUE_ALIASES[v]
def integer(v):
    if type(v) is int and 0<=v<=10**12:return v
    if type(v) is str and re.fullmatch(r"[0-9]{1,13}",v) and int(v)<=10**12:return int(v)
    raise ValueError
def agree(values,convert):
    if not values:raise ValueError
    result={convert(v) for v in values}
    if len(result)!=1:raise ValueError
    return result.pop()
@dataclass(frozen=True)
class Page:
    venue:str
    request_cursor:tuple
    status:int
    continuation:str
    receipt_ns:int
    body:str
    digest:str
@dataclass(frozen=True)
class Capture:
    context:str
    generation:str
    start:int
    end:int
    pages:tuple
    complete:bool
class Source:
    def __init__(self,c):
        self.client=c
        self.context=uuid.uuid4().hex
        self.thread=threading.get_ident()
        self.latest=None
    def scope(self):
        c=self.client
        return (c._env,c._cano,c._acnt_prdt_cd,c._base_url,self.context)
    def capture(self,p,*,force=True,clock=time.monotonic_ns):
        self.latest=None
        assert self.thread==threading.get_ident()
        current=self.scope();index={v:0 for v in VENUES};pages=[];calls=[];pending=[];returned=[]
        start=clock();gen=uuid.uuid4().hex
        original=self.client._get
        def get(url,*,headers,params,timeout):
            assert url=="https://broker.invalid/uapi/overseas-stock/v1/trading/inquire-balance" and headers=={"tr_id":"VTTS3012R"}
            assert params["CANO"]=="fixture" and params["ACNT_PRDT_CD"]=="00" and params["TR_CRCY_CD"]=="USD"
            v=params["OVRS_EXCG_CD"];n=index[v];index[v]+=1
            cur=(params["CTX_AREA_FK200"],params["CTX_AREA_NK200"])
            calls.append((v,cur));d=p[v][n]
            if isinstance(d,Exception):raise d
            resp=R(d);resp.status_code=200
            body_text=encode(resp.d)
            pending.append((resp,Page(v,cur,resp.status_code,resp.headers["tr_cont"],clock(),body_text,digest(body_text))))
            return resp
        def observed(path,headers,params,**kw):
            before=len(pending);out=original(path,headers,params,**kw)
            assert path=="/uapi/overseas-stock/v1/trading/inquire-balance"
            assert len(pending)==before+1
            resp,page=pending[-1];raw=json.loads(page.body)
            assert resp.status_code==page.status==200 and raw.get("rt_cd")=="0" and out.get("rt_cd")=="0"
            assert ("output1" in raw)==("output1" in out) and raw.get("output1")==out.get("output1")
            assert out.get("_response_meta",{}).get("tr_cont","")==page.continuation
            pages.append(page);returned.append(out)
            return out
        with patch.object(self.client,"_get",side_effect=observed),patch.object(requests,"get",side_effect=get),patch.object(requests,"post",side_effect=AssertionError("no POST")),patch.object(requests.sessions.Session,"request",side_effect=AssertionError("no external HTTP")):
            raw=self.client.get_us_balance(force_refresh=force)
        end=clock()
        cap=Capture(digest(encode(current)),gen,start,end,tuple(pages),force is True and raw["balance_complete"] is True)
        self.latest=cap
        return cap,raw,calls,returned
    def verify(self,cap,target,*,expected_route_venue=None,client=None,context=None,now=None):
        now=time.monotonic_ns() if now is None else now
        if type(cap) is not Capture or cap is not self.latest or (client is not None and client is not self.client) or (context is not None and context!=self.context):return None
        if self.thread!=threading.get_ident() or cap.context!=digest(encode(self.scope())) or not cap.complete:return None
        return inspect(cap,target,now,expected_route_venue=expected_route_venue)
def inspect(cap,target,now,*,expected_route_venue=None):
    try:
        symbol(target)
        expected_route=venue(expected_route_venue)
        if not re.fullmatch("[0-9a-f]{32}",cap.generation):return None
        if any(type(x) is not int for x in (cap.start,cap.end,now)) or not (0<cap.start<=cap.end<=now and now-cap.start<=TTL):return None
        by={v:[] for v in VENUES};previous=cap.start
        if len(cap.pages)>30:return None
        for p in cap.pages:
            if p.venue not in by or p.status!=200 or type(p.status) is not int or type(p.receipt_ns) is not int or not previous<=p.receipt_ns<=cap.end:return None
            previous=p.receipt_ns
            if digest(p.body)!=p.digest:return None
            b=json.loads(p.body)
            if b.get("rt_cd")!="0" or type(b.get("output1")) is not list or any(type(r) is not dict for r in b["output1"]):return None
            by[p.venue].append((p,b))
        if tuple(p.venue for p in cap.pages)!=tuple(v for v in VENUES for _ in by[v]):return None
        seen=[]
        for v in VENUES:
            seq=by[v];cursor=("","")
            if not 1<=len(seq)<=10:return None
            for i,(p,b) in enumerate(seq):
                if p.request_cursor!=cursor:return None
                cont=p.continuation
                if cont not in ("D","E","M","F",""):return None
                def cursor_field(names):
                    raw=keys(b,names)
                    if not raw:return ""
                    def cv(x):
                        if type(x) is not str:raise ValueError
                        return x.strip()
                    return agree(raw,cv)
                fk=cursor_field(("ctx_area_fk200","CTX_AREA_FK200"));nk=cursor_field(("ctx_area_nk200","CTX_AREA_NK200"))
                nxt=(fk.strip(),nk.strip())
                terminal=cont in ("D","E") or (cont=="" and nxt==("",""))
                if terminal!=(i==len(seq)-1) or (not terminal and (nxt==cursor or nxt==("",""))):return None
                cursor=nxt
                for r in b["output1"]:
                    # Unknown symbol can be any target. Contradictory explicit
                    # aliases deny each named target without assuming peers.
                    names=[symbol(x) for x in keys(r,SYMS)]
                    if not names:return None
                    if target not in names:continue
                    if set(names)!={target}:return None
                    rv=agree(keys(r,EXCH),venue)
                    if rv!=v:return None
                    h=agree(keys(r,HOLD),integer)
                    o=agree(keys(r,ORDER),integer)
                    if o>h:return None
                    seen.append((v,h,o,encode(r)))
        if not seen or len(set(seen))!=1 or seen[0][0]!=expected_route:return None
        return tuple(seen[0][:3])
    except (ValueError,TypeError,KeyError,AttributeError):return None
artifacts=[]
def case(name,p,expected,peer_expected=("NYSE",4,4),count=3):
    s=Source(client());cap,raw,calls,returned=s.capture(p)
    got=s.verify(cap,"A",expected_route_venue="NASD");healthy=s.verify(cap,"B",expected_route_venue="NYSE")
    assert (got,healthy,len(calls))==(expected,peer_expected,count),(name,got,healthy,len(calls),raw)
    print("DA_ORDERABLE_SOURCE "+encode(dict(case=name,target=got,healthy_peer=healthy,gets=len(calls),generic_complete=raw["balance_complete"],broker_authenticated=False,order_authority=False)),flush=True)
    artifacts.append(dict(case=name,capture=asdict(cap),source_sha256=digest(encode(asdict(cap))),target={"A":got,"B":healthy},synthetic=True,broker_authenticated=False,order_authority=False))
    return s,cap,raw,returned
case("valid",plan([row()]),("NASD",10,3))
case("explicit_orderable_zero",plan([row(orderable="0")]),("NASD",10,0))
case("explicit_holding_zero",plan([row(qty="0",orderable="0")]),("NASD",0,0))
case("absent",plan([]),None)
case("all_explicit_empty",{v:[body([])] for v in VENUES},None,None)
case("all_explicit_zero",{"NASD":[body([row(qty="0",orderable="0")])],"NYSE":[body([row("B","NYSE","0","0")])],"AMEX":[body([])]},("NASD",0,0),("NYSE",0,0))
case("same_venue_coherent_duplicate",plan([row(),row()]),("NASD",10,3))
case("same_venue_conflict",plan([row(orderable="8"),row(orderable="2")]),None)
r=row();r["ovrs_item_name"]="Different";case("same_venue_nonidentical",plan([row(),r]),None)
for k,value in (("sll_psbl_qty","1"),("sellable_qty","1"),("hldg_qty","9"),("pdno","C"),("exchange","NYSE")):
    r=row();r[k]=value;case("alias_conflict_"+k,plan([r]),None)
r=row();r.update(pdno="A",exchange="NASDAQ",hldg_qty=10,sellable_qty=3);case("coherent_aliases",plan([r]),("NASD",10,3))
for k in ("ord_psbl_qty","ovrs_cblc_qty","ovrs_excg_cd","ovrs_pdno"):
    r=row();r.pop(k);case("missing_"+k,plan([r]),None,None if k=="ovrs_pdno" else ("NYSE",4,4))
for o in (True,3.5,"3.0","-1","11","garbage",None):
    case("bad_orderable_"+repr(o),plan([row(orderable=o)]),None)
case("wrong_venue",plan([row(venue="AMEX")]),None)
p=plan([row()]);p["NYSE"][0]["output1"].append(row("A","NYSE","5","2"));case("cross_venue",p,None)
for val in (None,False,0,"",{},[row(),None]):
    case("malformed_"+type(val).__name__,plan(val),None,None)
p=plan([]);p["NASD"][0].pop("output1");case("missing_page_output",p,None,None)
p=plan([]);p["NASD"]=[dict(body([row()]),__cont="M",ctx_area_fk200="page1"),dict(body([row()]),__cont="E")]
case("coherent_multipage",p,("NASD",10,3),count=4)
p=plan([]);p["NASD"]=[dict(body([row()]),__cont="M",ctx_area_fk200="page1",CTX_AREA_FK200="wrong"),dict(body([row()]),__cont="E")]
case("conflicting_raw_cursor_alias",p,None,None,count=4)
p=plan([row()]);p["NASD"][0]["ctx_area_fk200"]=False
case("malformed_falsy_raw_cursor",p,None,None)
p=plan([]);p["NASD"]=[dict(body([row()]),__cont="M",ctx_area_fk200="page1"),dict(body([row()]),__cont="M",ctx_area_fk200="page1")]
case("stalled_multipage",p,None,None,count=4)
s,cap,raw,returned=case("immutable_pre_tag",plan([row()]),("NASD",10,3))
# Legacy raw objects remain mutable; the frozen receipt does not.
returned[0]["output1"][0]["ord_psbl_qty"]="9"
raw["raw_by_exchange"]["NASD"]["output1"][0]["ord_psbl_qty"]="8"
assert s.verify(cap,"A",expected_route_venue="NASD")==("NASD",10,3)
assert s.verify(cap,"A",expected_route_venue="NASD",client=client()) is None and s.verify(cap,"A",expected_route_venue="NASD",context="wrong") is None
assert s.verify(cap,"A",expected_route_venue="NASD",now=cap.start-1) is None and s.verify(cap,"A",expected_route_venue="NASD",now=cap.start+TTL+1) is None
assert s.verify(None,"A",expected_route_venue="NASD") is None
assert s.verify(cap,"A",expected_route_venue="NYSE") is None and s.verify(cap,"A") is None
for field,new in (("_env","real"),("_cano","other"),("_acnt_prdt_cd","01")):
    prev=getattr(s.client,field);setattr(s.client,field,new)
    try:assert s.verify(cap,"A",expected_route_venue="NASD") is None
    finally:setattr(s.client,field,prev)
results=[]
t=threading.Thread(target=lambda:results.append(s.verify(cap,"A",expected_route_venue="NASD")));t.start();t.join(2)
assert not t.is_alive() and results==[None]
r=row();r.pop("ovrs_excg_cd")
s2,cap2,raw2,_=case("actual_outer_tag_not_native",plan([r]),None)
assert raw2["raw_by_exchange"]["NASD"]["output1"][0]["ovrs_excg_cd"]=="NASD" and "ovrs_excg_cd" not in json.loads(cap2.pages[0].body)["output1"][0]
old=cap
fresh,_,calls,_=s.capture(plan([row(orderable="2")]))
assert len(calls)==3 and s.verify(old,"A",expected_route_venue="NASD") is None and s.verify(fresh,"A",expected_route_venue="NASD")==("NASD",10,2)
cached,_,calls,_=s.capture(plan([row(orderable="7")]),force=False)
assert len(calls)==0 and s.verify(cached,"A",expected_route_venue="NASD") is None and s.verify(fresh,"A",expected_route_venue="NASD") is None
# Deliberately malformed clocks are local fixture observations only.
s3=Source(client());vals=iter([100,99,101,102,103])
backward,_,calls,_=s3.capture(plan([row()]),clock=lambda:next(vals))
assert len(calls)==3 and s3.verify(backward,"A",expected_route_venue="NASD",now=104) is None
print("DA_ORDERABLE_BOUNDARY "+encode(dict(pre_outer_tag=True,immutable_raw=True,wrong_client=True,wrong_context=True,wrong_thread=True,wrong_current_account_env_product=True,wrong_expected_venue=True,synthetic_context_only=True,backward=True,stale=True,superseded=True,cached_unknown=True,absent_unknown=True,broker_authenticated=False,order_authority=False)),flush=True)

# Synthetic fake response artifact only: no request account/raw auth or real data.
from pathlib import Path
out=Path(os.environ["TMPDIR"])/"da_native_orderable_synthetic_receipts.json"
out.write_text(encode({"source_commit":"206e2604104f1d5dd9d1e824fb200cf9ad9238f2","scope":"synthetic-fixture-only","cases":artifacts,"broker_authenticated":False,"order_authority":False}),encoding="utf8")
print("DA_ORDERABLE_ARTIFACT "+encode(dict(cases=len(artifacts),sha256=digest(out.read_text()),synthetic=True)),flush=True)
