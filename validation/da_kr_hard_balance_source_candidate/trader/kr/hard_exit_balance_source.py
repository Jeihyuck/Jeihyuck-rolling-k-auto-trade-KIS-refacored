"""Isolated DA selected hard-exit *source* evidence only.

No order/claim/settlement authority. Private same-instance/process witness of
actual original native practice balance pages. Generic source and return
contracts unchanged; missing proof is UNKNOWN for any future selected path.
"""
from __future__ import annotations
from collections import OrderedDict
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import datetime,timezone
from decimal import Decimal,InvalidOperation
from hashlib import sha256
from threading import get_ident
from urllib.parse import urlsplit
from uuid import uuid4
import json,os,time

MAX_PAGES=20
MAX_PAGE_BYTES=256*1024
MAX_BOOK_BYTES=1024*1024
MAX_ROWS=1024
MAX_ACCOUNTS=64
MAX_AGE_S=20.0
PATH="/uapi/domestic-stock/v1/trading/inquire-balance"
_SCOPE_FIELDS={"AFHR_FLPR_YN":"N","UNPR_YN":"N","UNPR_DVSN":"01","FUND_STTL_ICLD_YN":"N",
    "FNCG_AMT_AUTO_RDPT_YN":"N","PRCS_DVSN":"01","OFL_YN":"N","INQR_DVSN":"02"}
_ACTIVE=ContextVar("kr_private_balance_capture",default=None)
# These are accessed ONLY under original kis_wrapper._KR_BALANCE_PROBE_LOCK.
_generations=OrderedDict()
_pid=os.getpid()
_nonce=uuid4().hex
_serial=0

def canonical(x):
    return json.dumps(x,sort_keys=True,separators=(",",":"),ensure_ascii=True,allow_nan=False).encode("ascii")

def digest(b):return sha256(b).hexdigest()
def _plain_digits(v,n):
    return type(v) is str and len(v)==n and v.isascii() and v.isdigit()
def _account_key(api):
    if str(getattr(api,"env","") or "").lower()!="practice":return None
    vals=[getattr(api,"CANO",None),getattr(api,"ACNT_PRDT_CD",None)]
    if any(type(v) is not str or len(v)>64 for v in vals):return None
    cano,product=("".join(ch for ch in v if ch.isascii() and ch.isdigit()) for v in vals)
    if not _plain_digits(cano,8) or not _plain_digits(product,2):return None
    return digest(f"practice:{cano}:{product}".encode("ascii"))
def _scope(api,base_url):
    if getattr(api,"env",None)!="practice":return None
    cano=getattr(api,"CANO",None);product=getattr(api,"ACNT_PRDT_CD",None)
    if not _plain_digits(cano,8) or not _plain_digits(product,2) or type(base_url) is not str:return None
    u=urlsplit(base_url)
    if u.scheme!="https" or not u.hostname or u.username or u.password or u.path or u.query or u.fragment:return None
    return (cano,product,base_url+PATH,_account_key(api))
def _ensure_process_locked():
    global _pid,_nonce,_serial
    if _pid!=os.getpid():
        _pid=os.getpid();_nonce=uuid4().hex;_serial=0;_generations.clear()
def advance_locked(api):
    try:return _advance_locked(api)
    except Exception:
        _generations.clear();return None
def _advance_locked(api):
    global _serial
    _ensure_process_locked();_serial+=1
    if str(getattr(api,"env","") or "").lower()!="practice":return None
    key=_account_key(api)
    if key is None:
        _generations.clear();return None
    stamp=(_nonce,_serial)
    _generations[key]=stamp;_generations.move_to_end(key)
    while len(_generations)>MAX_ACCOUNTS:_generations.popitem(last=False)
    return stamp
def generation_current_locked(account,stamp):
    _ensure_process_locked()
    return stamp is not None and _generations.get(account)==stamp

@dataclass(frozen=True)
class _Request:
    capture:object
    rid:str
    cursor:tuple
    tr_id:str
    params:tuple
    started_at:datetime
    started_mono:float
@dataclass(frozen=True)
class _Return:
    request:_Request
    response:object
    status:int
    header:str
    raw:bytes
    received_at:datetime
    received_mono:float
@dataclass(frozen=True)
class _Accepted:
    rid:str
    raw_digest:str
    cursor:tuple
    next_cursor:tuple
    header:str
    received_at:datetime
    received_mono:float
    payload:bytes
@dataclass
class _Capture:
    owner:object
    scope:tuple
    thread:int
    invalidation:int
    generation:tuple|None=None
    last:_Return|None=None
    pages:list|None=None
    size:int=0
    invalid:bool=False
    def __post_init__(self):self.pages=[]
@dataclass(frozen=True)
class _Witness:
    account_sha:str
    scope_digest:str
    generation:tuple
    invalidation:int
    body_digest:str
    fetched_at:datetime
    earliest_at:datetime
    latest_at:datetime
    earliest_mono:float
    latest_mono:float
    page_ids:tuple
    page_sha:tuple
@dataclass(frozen=True)
class _ReturnedPair:
    normal:object
    raw:object
    witness:_Witness
@dataclass(frozen=True)
class _RunnerLink:
    snapshot:object
    witness:_Witness
@dataclass(frozen=True)
class HardExitBalanceProof:
    """One exact target row from complete native pages. No whole-roster
    quantity/absence claim and NOT an order permit."""
    account_sha:str
    scope_digest:str
    generation:tuple
    invalidation:int
    body_digest:str
    fetched_at:str
    earliest_at:str
    latest_at:str
    page_ids:tuple
    page_sha:tuple
    symbol:str
    holding:int
    orderable:int
    row_sha:str

def begin(api,base_url,invalidation):
    try:
        scope=_scope(api,base_url)
        active=_ACTIVE.get()
        if active is not None:active.invalid=True
        cap=_Capture(api,scope,get_ident(),invalidation) if scope is not None else None
        return cap,_ACTIVE.set(cap)
    except Exception:
        return None,_ACTIVE.set(None)
def end(token):_ACTIVE.reset(token)
def admit_locked(api,base_url,generation):
    cap=_ACTIVE.get()
    if cap is not None and cap.owner is api and cap.thread==get_ident():
        try:
            if cap.scope!=_scope(api,base_url) or generation is None:cap.invalid=True
            else:cap.generation=generation
        except Exception:cap.invalid=True

def before_transport(api,base_url,method,url,kwargs,rid):
    cap=_ACTIVE.get()
    if cap is None or cap.invalid or cap.owner is not api or cap.thread!=get_ident():return None
    # Calls such as token renewal are not balance evidence.
    try:
        if method.upper()!="GET" or not url.endswith(PATH):return None
        if cap.scope!=_scope(api,base_url) or url!=cap.scope[2] or cap.generation is None:raise ValueError
        p=kwargs.get("params");headers=kwargs.get("headers")
        if type(p) is not dict or not isinstance(headers,dict):raise ValueError
        expected=dict(_SCOPE_FIELDS,CANO=cap.scope[0],ACNT_PRDT_CD=cap.scope[1],
            CTX_AREA_FK100=p.get("CTX_AREA_FK100"),CTX_AREA_NK100=p.get("CTX_AREA_NK100"))
        if set(p)!=set(expected) or any(type(p[k]) is not str or p[k]!=expected[k] for k in expected):raise ValueError
        tr=headers.get("tr_id")
        if type(tr) is not str or not tr or type(rid) is not str or len(rid)!=32:raise ValueError
        cap.last=None
        return _Request(cap,rid,(p["CTX_AREA_FK100"],p["CTX_AREA_NK100"]),tr,tuple(sorted(p.items())),
            datetime.now(timezone.utc),time.monotonic())
    except Exception:
        cap.invalid=True;return None

def after_transport(req,response,kwargs):
    if req is None:return
    cap=req.capture
    try:
        if _ACTIVE.get() is not cap or get_ident()!=cap.thread or cap.invalid:raise ValueError
        received_at=datetime.now(timezone.utc);received_mono=time.monotonic()
        p=kwargs.get("params")
        if type(p) is not dict or tuple(sorted(p.items()))!=req.params:raise ValueError
        # Capture actual successful response bytes before original json(),
        # logging callbacks or response-object metadata attachment. Never
        # retain app keys, tokens, request headers or whole raw body in logs.
        raw=response.content
        if type(raw) is not bytes or not 0<len(raw)<=MAX_PAGE_BYTES:
            cap.last=None;return
        status=response.status_code
        if type(status) is not int:raise ValueError
        header=response.headers.get("tr_cont")
        if type(header) is not str:header=""
        cap.last=_Return(req,response,status,header.strip(),raw,received_at,received_mono)
    except Exception:
        cap.last=None

def _strict_object(pairs):
    out={}
    for k,v in pairs:
        if k in out:raise ValueError
        out[k]=v
    return out
def _reject_constant(v):raise ValueError
def _native_cursor(body,key,uppercase):
    value=body.get(key)
    if type(value) is not str or len(value)>1024:raise ValueError
    if uppercase in body and (type(body[uppercase]) is not str or body[uppercase].strip()!=value.strip()):raise ValueError
    return value.strip()

def accept_page(api,base_url,response,payload,tr,fk,nk):
    cap=_ACTIVE.get()
    if cap is None or cap.owner is not api or cap.thread!=get_ident() or cap.invalid:return
    try:
        if type(payload) is not dict or str(payload.get("rt_cd"))!="0":return
        ret=cap.last;cap.last=None
        if (ret is None or ret.response is not response or ret.request.capture is not cap
            or cap.scope!=_scope(api,base_url) or ret.request.tr_id!=tr or ret.request.cursor!=(fk,nk)
            or getattr(response,"_nullim_http_request_id",None)!=ret.request.rid
            or not 200<=ret.status<300 or ret.received_mono<ret.request.started_mono
            or ret.received_at<ret.request.started_at):raise ValueError
        body=json.loads(ret.raw,object_pairs_hook=_strict_object,parse_constant=_reject_constant)
        if type(body) is not dict or canonical(body)!=canonical(payload) or body.get("rt_cd")!="0":raise ValueError
        if type(body.get("output1")) is not list or any(type(row) is not dict for row in body["output1"]):raise ValueError
        nxt=(_native_cursor(body,"ctx_area_fk100","CTX_AREA_FK100"),_native_cursor(body,"ctx_area_nk100","CTX_AREA_NK100"))
        if bool(nxt[0] or nxt[1])!=(ret.header in ("M","F")) or ret.header not in ("M","F","D","E"):raise ValueError
        if (not cap.pages and (fk,nk)!=("","")) or (cap.pages and (cap.pages[-1].next_cursor!=(fk,nk)
                or cap.pages[-1].header not in ("M","F") or ret.received_mono<cap.pages[-1].received_mono
                or ret.received_at<cap.pages[-1].received_at)):raise ValueError
        if any(x.rid==ret.request.rid or x.cursor==(fk,nk) for x in cap.pages):raise ValueError
        cap.size+=len(ret.raw)
        if len(cap.pages)>=MAX_PAGES or cap.size>MAX_BOOK_BYTES:raise ValueError
        cap.pages.append(_Accepted(ret.request.rid,digest(ret.raw),(fk,nk),nxt,ret.header,ret.received_at,ret.received_mono,canonical(body)))
    except Exception:cap.invalid=True

def finish(cap,api,base_url,snap,normalized,cache_at,invalidation):
    """Called under original cache publication lock after exact native return."""
    try:
        if (cap is None or cap.invalid or cap.owner is not api or cap.thread!=get_ident()
            or cap.scope!=_scope(api,base_url) or cap.invalidation!=invalidation
            or not generation_current_locked(cap.scope[3],cap.generation) or not cap.pages
            or cap.pages[-1].next_cursor!=("","") or cap.pages[-1].header not in ("D","E")
            or any(x.header not in ("M","F") for x in cap.pages[:-1])):return None
        rows=[];summary=None
        for pg in cap.pages:
            body=json.loads(pg.payload)
            rows.extend(body["output1"])
            if summary is None and body.get("output2") is not None:summary=body["output2"]
        if len(rows)>MAX_ROWS:return None
        expected={"output1":rows,"output2":summary,"ctx_area_fk100":"","ctx_area_nk100":"","rt_cd":"0","_kr_native_book_complete":True}
        if canonical(snap)!=canonical(expected):return None
        sr=summary[0] if type(summary) is list and summary else summary
        if type(sr) is not dict or not sr:return None
        expected["output2"]=sr
        if canonical(normalized)!=canonical(expected):return None
        first=cap.pages[0];last=cap.pages[-1]
        if not _age(first.received_at,first.received_mono) or not isinstance(cache_at,datetime) or cache_at.tzinfo is None:return None
        return _Witness(cap.scope[3],digest(canonical(cap.scope)),cap.generation,invalidation,digest(canonical(normalized)),
            cache_at,first.received_at,last.received_at,first.received_mono,last.received_mono,
            tuple(x.rid for x in cap.pages),tuple(x.raw_digest for x in cap.pages))
    except Exception:return None

def _age(earliest_at,earliest_mono):
    wall=(datetime.now(timezone.utc)-earliest_at).total_seconds();mono=time.monotonic()-earliest_mono
    return 0<=wall<=MAX_AGE_S and 0<=mono<=MAX_AGE_S

def witness_current_locked(api,base_url,w,probe_active):
    try:
        scope=_scope(api,base_url)
        return (type(w) is _Witness and scope is not None and not probe_active and w.account_sha==scope[3]
            and w.scope_digest==digest(canonical(scope)) and generation_current_locked(w.account_sha,w.generation)
            and w.invalidation==getattr(api,"_balance_invalidation_version",0)
            and w.fetched_at==getattr(api,"_balance_cache_at",None)
            and w.body_digest==digest(canonical(getattr(api,"_balance_cache",None))) and _age(w.earliest_at,w.earliest_mono))
    except Exception:return False
def make_return_locked(api,base_url,w,normal,raw,probe_active):
    try:
        if not witness_current_locked(api,base_url,w,probe_active):return None
        # Exact normalized body; the raw pair is the already captured original
        # merged body (the two differ only in summary normalization).
        if digest(canonical(normal))!=w.body_digest:return None
        raw_norm=dict(raw);summary=raw_norm.get("output2")
        raw_norm["output2"]=summary[0] if type(summary) is list and summary else summary
        if digest(canonical(raw_norm))!=w.body_digest:return None
        return _ReturnedPair(normal,raw,w)
    except Exception:return None
def take_pair_locked(api,base_url,pair,normal,raw,source,probe_active):
    try:
        if (source!="api" or type(pair) is not _ReturnedPair or pair.normal is not normal or pair.raw is not raw
            or not witness_current_locked(api,base_url,pair.witness,probe_active)):return None
        # Re-verify exact pair before caller copy/attestation; no restamp.
        if make_return_locked(api,base_url,pair.witness,normal,raw,probe_active) is None:return None
        return pair.witness
    except Exception:return None
def bind_runner_locked(api,base_url,w,snapshot,source,verified_at,probe_active):
    try:
        if (source!="api" or not witness_current_locked(api,base_url,w,probe_active)
            or verified_at!=w.fetched_at or snapshot.get("_kr_verified_fresh_at_kst")!=w.fetched_at.isoformat()):return None
        raw=dict(snapshot);raw.pop("_kr_verified_fresh_at_kst")
        if digest(canonical(raw))!=w.body_digest:return None
        return _RunnerLink(snapshot,w)
    except Exception:return None

def _quantity(v):
    if type(v) not in (str,int):raise ValueError
    if type(v) is str and (not v or len(v)>24 or not v.isascii() or not v.isdigit()):raise ValueError
    q=int(v)
    if not 0<=q<=2**31-1:raise ValueError
    return q
def _symbol(v):
    if type(v) is not str or not _plain_digits(v,6):raise ValueError
    return v

def target_locked(api,base_url,link,snapshot,source,symbol,probe_active):
    # Revocation only for an observed mutation/loss of the SAME original
    # linked source. A foreign object or target-specific invalid quantity
    # cannot revoke an independent sibling's exact valid proof.
    if source!="api" or type(link) is not _RunnerLink or link.snapshot is not snapshot:return None,False
    try:
        w=link.witness
        if not witness_current_locked(api,base_url,w,probe_active):return None,True
        if snapshot.get("_kr_verified_fresh_at_kst")!=w.fetched_at.isoformat():return None,True
        raw=dict(snapshot);raw.pop("_kr_verified_fresh_at_kst")
        if digest(canonical(raw))!=w.body_digest:return None,True
    except Exception:return None,True
    try:
        symbol=_symbol(symbol);matching=[]
        for row in raw["output1"]:
            code=_symbol(row.get("pdno"))
            for name in ("code","stck_shrn_iscd","symbol"):
                if name in row and _symbol(row[name])!=code:raise ValueError
            if code==symbol:matching.append(row)
        if len(matching)!=1:return None,False
        row=matching[0];holding=_quantity(row["hldg_qty"]);orderable=_quantity(row["ord_psbl_qty"])
        for name,value in (("qty",holding),("quantity",holding),("orderable_qty",orderable)):
            if name in row and _quantity(row[name])!=value:return None,False
        if not 0<=orderable<=holding:return None,False
        return HardExitBalanceProof(w.account_sha,w.scope_digest,w.generation,w.invalidation,w.body_digest,
            w.fetched_at.isoformat(),w.earliest_at.isoformat(),w.latest_at.isoformat(),w.page_ids,w.page_sha,
            symbol,holding,orderable,digest(canonical(row))),False
    except Exception:return None,False
