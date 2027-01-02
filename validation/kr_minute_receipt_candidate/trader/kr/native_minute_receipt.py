"""Private local KR minute HTTP receipt. Not broker auth or order permission."""
from dataclasses import dataclass
from datetime import datetime, timezone, timedelta
from hashlib import sha256
import hmac,json,os,re,secrets,time,uuid
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo

_FIELD="_kis_minute_receipt_v2"
_PATH="/uapi/domestic-stock/v1/quotations/inquire-time-itemchartprice"
_TR="FHKST03010200"
_KST=ZoneInfo("Asia/Seoul")
_MAX_BODY=512*1024
_MAX_RECEIPT=16*1024
# A per-process local proof domain, never a credential/broker attestation.
# Do not reuse the inherited parent domain after fork.
_DOMAIN=(os.getpid(),uuid.uuid4().hex,secrets.token_bytes(32))

def _domain():
    global _DOMAIN
    pid=os.getpid()
    if _DOMAIN[0]!=pid:
        _DOMAIN=(pid,uuid.uuid4().hex,secrets.token_bytes(32))
    return _DOMAIN

def _clock_now():
    return datetime.now(timezone.utc),time.monotonic_ns()

def _sample():
    owner=_domain()
    utc,mono=_clock_now()
    if (type(utc) is not datetime or utc.tzinfo is None or utc.utcoffset() is None
            or type(mono) is not int or mono<0):raise ValueError("clock")
    return owner[1],utc.astimezone(timezone.utc).isoformat(),mono

def _plain(value,depth=0):
    if depth>32:return False
    if type(value) in (str,int,float,bool,type(None)):return True
    if type(value) is list:return all(_plain(v,depth+1) for v in value)
    if type(value) is dict:return all(type(k) is str and _plain(v,depth+1) for k,v in value.items())
    return False

def _dump(value,limit=_MAX_BODY):
    if not _plain(value):raise ValueError("native JSON")
    s=json.dumps(value,sort_keys=True,separators=(",",":"),ensure_ascii=True,allow_nan=False)
    if len(s)>limit:raise ValueError("native JSON size")
    return s

def _sha(value,limit=_MAX_BODY):
    return sha256(_dump(value,limit).encode("ascii")).hexdigest()

def _hex(v,n):
    return type(v) is str and len(v)==n and re.fullmatch("[0-9a-f]+",v) is not None

def _request(api,method,url,kwargs):
    env=getattr(api,"env",None);cano=getattr(api,"CANO",None);product=getattr(api,"ACNT_PRDT_CD",None)
    if (type(env) is not str or env!="practice" or type(cano) is not str or not re.fullmatch(r"[0-9]{8}",cano)
            or type(product) is not str or not re.fullmatch(r"[0-9]{2}",product)
            or method.upper()!="GET"):return None
    u=urlsplit(url);p=kwargs.get("params");h=kwargs.get("headers")
    if (u.scheme!="https" or not u.hostname or u.username is not None or u.password is not None
            or u.path!=_PATH or u.query or u.fragment
            or type(p) is not dict or type(h) is not dict or h.get("tr_id")!=_TR
            or set(p)!={"fid_cond_mrkt_div_code","fid_input_iscd","fid_input_hour_1","fid_pw_data_incu_yn","fid_etc_cls_code"}
            or p.get("fid_cond_mrkt_div_code")!="J" or p.get("fid_pw_data_incu_yn")!="Y"
            or p.get("fid_etc_cls_code")!=""):return None
    code=p.get("fid_input_iscd");anchor=p.get("fid_input_hour_1")
    if (type(code) is not str or not re.fullmatch(r"[0-9]{6}",code)
            or type(anchor) is not str or not re.fullmatch(r"[0-9]{6}",anchor)):return None
    datetime.strptime(anchor,"%H%M%S")
    return (sha256(f"{env}:{cano}:{product}".encode()).hexdigest(),code,anchor,
            sha256(url.encode()).hexdigest(),_sha(p),_TR)

@dataclass(frozen=True)
class _Request:
    scope:tuple
    ident:str
    start:tuple

@dataclass(frozen=True)
class _Return:
    request:_Request
    end:tuple

@dataclass(frozen=True)
class _ResponseReceipt:
    returned:_Return
    body_sha:str

def begin_request(api,method,url,kwargs,ident):
    try:
        req=_request(api,method,url,kwargs)
        if req is None or not _hex(ident,32):return None
        return _Request(req,ident,_sample())
    except (ValueError,TypeError,AttributeError,ArithmeticError,RecursionError):return None

def note_return(req,api,method,url,kwargs):
    if type(req) is not _Request:return None
    try:
        end=_sample()
        if (_request(api,method,url,kwargs)!=req.scope or end[0]!=req.start[0]
                or end[2]<req.start[2] or datetime.fromisoformat(end[1])<datetime.fromisoformat(req.start[1])):return None
        return _Return(req,end)
    except (ValueError,TypeError,AttributeError,ArithmeticError,RecursionError):return None

def seal_response(returned,status,body):
    if type(returned) is not _Return:return None
    try:
        if (type(status) is not int or status!=200 or type(body) is not dict
                or body.get("rt_cd")!="0" or type(body.get("output2")) is not list
                or not 1<=len(body["output2"])<=120):return None
        return _ResponseReceipt(returned,_sha(body))
    except (ValueError,TypeError,ArithmeticError,RecursionError):return None

def match_response(receipt,body,ident):
    try:
        if (type(receipt) is _ResponseReceipt and receipt.returned.request.ident==ident
                and receipt.returned.end[0]==_domain()[1] and receipt.body_sha==_sha(body)):return receipt
    except (ValueError,TypeError,AttributeError,ArithmeticError,RecursionError):pass
    return None

def row_receipt(receipt,row):
    if type(receipt) is not _ResponseReceipt:return None
    try:
        req=receipt.returned.request;end=receipt.returned.end
        account,code,anchor,url_sha,params_sha,tr=req.scope
        if req.ident!=row.get("_kis_http_observation_id") or end[0]!=_domain()[1]:return None
        payload=dict(v=2,domain=end[0],id=req.ident,account_sha=account,code=code,anchor=anchor,
            path=_PATH,tr=tr,url_sha=url_sha,params_sha=params_sha,body_sha=receipt.body_sha,
            row_sha=_sha(row,_MAX_RECEIPT),start_at=req.start[1],start_mono=req.start[2],
            receipt_at=end[1],receipt_mono=end[2])
        p=_dump(payload,_MAX_RECEIPT)
        mac=hmac.new(_domain()[2],p.encode("ascii"),sha256).hexdigest()
        return _dump(dict(p=payload,mac=mac),_MAX_RECEIPT)
    except (ValueError,TypeError,AttributeError,ArithmeticError,RecursionError):return None

def verify_row_receipt(raw,*,account_scope,code,session_date,now,minute_start):
    """Read exact current local domain only; no caller timestamp inference."""
    try:
        if type(raw) is not dict or type(account_scope) is not str or not re.fullmatch(r"practice:[0-9]{8}:[0-9]{2}",account_scope):return None
        wire=raw.get(_FIELD)
        if type(wire) is not str or not 0<len(wire)<=_MAX_RECEIPT:return None
        envelope=json.loads(wire)
        if type(envelope) is not dict or set(envelope)!={"p","mac"} or _dump(envelope,_MAX_RECEIPT)!=wire:return None
        p=envelope["p"];mac=envelope["mac"]
        if type(p) is not dict or set(p)!={"v","domain","id","account_sha","code","anchor","path","tr","url_sha","params_sha","body_sha","row_sha","start_at","start_mono","receipt_at","receipt_mono"}:return None
        owner=_domain()
        expected=hmac.new(owner[2],_dump(p,_MAX_RECEIPT).encode("ascii"),sha256).hexdigest()
        if not _hex(mac,64) or not hmac.compare_digest(mac,expected):return None
        if (type(p["v"]) is not int or p["v"]!=2 or p["domain"]!=owner[1] or not _hex(p["id"],32)
                or p["id"]!=raw.get("_kis_http_observation_id") or p["code"]!=code or p["path"]!=_PATH or p["tr"]!=_TR
                or p["account_sha"]!=sha256(account_scope.encode()).hexdigest()
                or any(not _hex(p[k],64) for k in ("url_sha","params_sha","body_sha","row_sha"))
                or p["row_sha"]!=_sha({k:v for k,v in raw.items() if k!=_FIELD},_MAX_RECEIPT)):return None
        start=datetime.fromisoformat(p["start_at"]);end=datetime.fromisoformat(p["receipt_at"])
        if (start.tzinfo is None or end.tzinfo is None or start.utcoffset()!=timezone.utc.utcoffset(None)
                or end.utcoffset()!=timezone.utc.utcoffset(None)
                or start.isoformat()!=p["start_at"] or end.isoformat()!=p["receipt_at"]
                or now.tzinfo is None or minute_start.tzinfo is None
                or start.astimezone(_KST).date()!=session_date or end.astimezone(_KST).date()!=session_date
                or not minute_start+timedelta(minutes=1)<=start<=end<=now
                or type(p["start_mono"]) is not int or type(p["receipt_mono"]) is not int
                or not 0<=p["start_mono"]<=p["receipt_mono"]):return None
        return p
    except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,RecursionError):return None
