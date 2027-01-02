"""Isolated source prerequisite; actual original DA KR HTTP/pager/runner.
No order/claim/position, authentication or real network. Existing original
make_api local transport/gate fixture; actual response bytes and headers.
"""
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
from datetime import datetime,timezone
from threading import Event,get_ident
from time import monotonic,sleep
import json,os
import requests
from requests.structures import CaseInsensitiveDict
import pytest
from trader import kis_wrapper as kw
from trader.pb1_runner import get_balance_state,BALANCE_STATE_OK,BALANCE_STATE_UNKNOWN
from trader.time_utils import now_kst
from tests.kr.test_kr_balance_retry_bound import make_api
from trader.kr import hard_exit_balance_source as proof

N=int(os.environ["KR_HARD_SOURCE_LOAD"]);MODE=os.environ["KR_HARD_SOURCE_MODE"]
SYMS=tuple(f"{123450+i:06d}" for i in range(N));TARGET,SIBLING=SYMS[:2]
CANDIDATES=tuple(f"{223450+i:06d}" for i in range(8))

def api_new(monkeypatch,cano="12345678"):
    api,_=make_api(monkeypatch);api.CANO=cano
    api._headers=lambda tr,*a,**k:{"tr_id":tr,"custtype":"P","content-type":"application/json"}
    api._balance_cache=None;api._balance_cache_at=None;api._balance_invalidation_version=0
    return api

def rows():
    return [dict(pdno=s,hldg_qty="10",ord_psbl_qty="3" if s==TARGET else "10",pchs_avg_pric="100") for s in SYMS]

def payload(rows,*,cursor=("",""),summary=None,**extra):
    return dict(rt_cd="0",output1=rows,output2=summary or {"ord_psbl_cash":"1000"},
        ctx_area_fk100=cursor[0],ctx_area_nk100=cursor[1])|extra

def response(body,header="D",*,raw=None,status=200):
    r=requests.Response();r.status_code=status;r.encoding="utf-8"
    r._content=(json.dumps(body,separators=(",",":"),ensure_ascii=True).encode("ascii") if raw is None else raw)
    r.headers=CaseInsensitiveDict({"tr_cont":header} if header is not None else {})
    r.url=kw.API_BASE_URL+"/uapi/domestic-stock/v1/trading/inquire-balance"
    return r

def pages(book=None):
    book=rows() if book is None else book
    split=min(5,len(book)-1)
    return [response(payload(book[:split],cursor=("FK-A","NK-A")),"M"),
            response(payload(book[split:],summary={"ord_psbl_cash":"999"}),"D")]

def install(api,pg):
    api.session.request.reset_mock();api.session.request.side_effect=list(pg)

def fetch(api):
    return get_balance_state(kis=api,now=now_kst())
def current(api,snapshot,source,code=TARGET):
    return api._current_hard_exit_balance_proof(snapshot,source,code)
def count(api,total,cursors=None):
    assert api.session.request.call_count==total
    calls=api.session.request.call_args_list
    assert all(c.args[0]=="GET" and c.args[1].endswith("/uapi/domestic-stock/v1/trading/inquire-balance") for c in calls)
    if cursors is not None:assert [(c.kwargs["params"]["CTX_AREA_FK100"],c.kwargs["params"]["CTX_AREA_NK100"]) for c in calls]==cursors

def exact(api,state,snap,source):
    assert state==BALANCE_STATE_OK and source=="api"
    assert snap["_kr_native_book_complete"] is True and snap["_kr_verified_fresh_at_kst"]==api._balance_cache_at.isoformat()
    p=current(api,snap,source);other=current(api,snap,source,SIBLING)
    assert type(p) is proof.HardExitBalanceProof and (p.holding,p.orderable)==(10,3)
    assert type(other) is proof.HardExitBalanceProof and (other.holding,other.orderable)==(10,10)
    assert p.generation==other.generation and len(p.page_ids)==len(set(p.page_ids))==2==len(p.page_sha)
    assert all(len(x)==32 for x in p.page_ids) and all(len(x)==64 for x in p.page_sha)
    assert all(current(api,snap,source,c) is None for c in CANDIDATES)
    assert current(api,deepcopy(snap),source) is None and current(api,snap,"wrapper_cache") is None
    return p

def good(api):
    install(api,pages());result=fetch(api);p=exact(api,*result);count(api,2,[("",""),("FK-A","NK-A")]);return result,p

def generic(api,book,pg,*,peer=True):
    install(api,pg);state,snap,source=fetch(api)
    assert state==BALANCE_STATE_OK and source=="api" and snap["output1"]==book
    assert current(api,snap,source) is None
    if peer:
        row=current(api,snap,source,SIBLING);assert row is not None and (row.holding,row.orderable)==(10,10)
    else:assert current(api,snap,source,SIBLING) is None
    return snap

def test_actual_native_hard_balance_source(monkeypatch):
    assert N in (5,10,15)
    if MODE=="clean":
        api=api_new(monkeypatch);(st,snap,source),p=good(api)
        private_w=api._hard_balance_runner_link.witness
        forged_copy=deepcopy(snap);api._bind_hard_balance_runner_snapshot(private_w,forged_copy,source,api._balance_cache_at)
        assert current(api,forged_copy,source) is None and current(api,snap,source)==p
        # Copy, fresh marker/body mutation and exact old cache read never mint
        # a new source. Cached generic original data remains byte-equivalent.
        modified=deepcopy(snap);modified["output1"][0]["ord_psbl_qty"]="7"
        assert current(api,modified,source) is None
        raw_original=snap["output1"][0]["ord_psbl_qty"];snap["output1"][0]["ord_psbl_qty"]="7"
        assert current(api,snap,source) is None; snap["output1"][0]["ord_psbl_qty"]=raw_original
        assert current(api,snap,source,SIBLING) is None  # observed same-source mutation revokes
        cache=fetch(api)
        assert cache[0]==BALANCE_STATE_OK and cache[2]=="wrapper_cache" and cache[1]==snap
        assert current(api,cache[1],cache[2]) is None and current(api,snap,source) is None;count(api,2)
        api.invalidate_balance_cache(reason="isolated-new-source")
        (st,new,source),q=good(api)
        assert p.generation!=q.generation and p.page_ids!=q.page_ids and p.body_digest==q.body_digest
        assert current(api,snap,source) is None
        # Natural actual elapsed age, no caller or source restamp.
        started=monotonic()
        while monotonic()-started<20.03:sleep(.05)
        assert current(api,new,source) is None;count(api,2)
        install(api,pages());fresh,q2=None,None
        fresh=fetch(api);q2=exact(api,*fresh);count(api,2)
        assert q2.generation!=q.generation
        return emit("clean_fresh_cache_aged_refetch",calls=6)
    if MODE=="rows":
        bad=[]
        for kind in ("missing","bool","fraction","negative","greater","alias","quantity_alias","duplicate","same_duplicate","code_alias"):
            book=rows()
            if kind=="missing":book[0].pop("ord_psbl_qty")
            elif kind=="bool":book[0]["ord_psbl_qty"]=True
            elif kind=="fraction":book[0]["ord_psbl_qty"]="3.5"
            elif kind=="negative":book[0]["ord_psbl_qty"]="-1"
            elif kind=="greater":book[0]["ord_psbl_qty"]="11"
            elif kind=="alias":book[0]["orderable_qty"]="7"
            elif kind=="quantity_alias":book[0]["quantity"]="9"
            elif kind=="duplicate":book.append(book[0]|{"ord_psbl_qty":"7"})
            elif kind=="same_duplicate":book.append(dict(book[0]))
            elif kind=="code_alias":book[0]["code"]=SIBLING
            api=api_new(monkeypatch)
            generic(api,book,pages(book),peer=kind!="code_alias");count(api,2)
            bad.append(kind)
        # Target-only qualification: an ambiguous other symbol is NOT
        # whole-account quantity authority. The exact target remains readable,
        # while the ambiguous sibling cannot obtain its own selected proof.
        book=rows();book.append(book[1]|{"ord_psbl_qty":"2"})
        api=api_new(monkeypatch);install(api,pages(book));st,snap,src=fetch(api)
        assert st==BALANCE_STATE_OK and snap["output1"]==book
        target=current(api,snap,src);assert target is not None and (target.holding,target.orderable)==(10,3)
        assert current(api,snap,src,SIBLING) is None;count(api,2)
        return emit("row_faults_target_only",faults=bad+["ambiguous_other_symbol"],calls=22)
    if MODE=="pages":
        bad=[]
        for kind in ("absent_header","unknown_header","more_without_cursor","terminal_with_cursor","missing_cursor","numeric_rt","duplicate_raw_key","invalid_second_shape"):
            api=api_new(monkeypatch);book=rows()
            if kind=="absent_header":pg=[response(payload(book),None)]
            elif kind=="unknown_header":pg=[response(payload(book),"X")]
            elif kind=="more_without_cursor":pg=[response(payload(book),"M")]
            elif kind=="terminal_with_cursor":pg=pages(book);pg[0].headers["tr_cont"]="D"
            elif kind=="missing_cursor":
                body=payload(book);body.pop("ctx_area_nk100");pg=[response(body)]
            elif kind=="numeric_rt":pg=[response(payload(book,rt_cd=0))]
            elif kind=="duplicate_raw_key":
                body=payload(book);raw=json.dumps(body,separators=(",",":")).encode("ascii")
                raw=raw.replace(b'"ord_psbl_qty":"3"',b'"ord_psbl_qty":"3","ord_psbl_qty":"7"',1)
                book=deepcopy(book);book[0]["ord_psbl_qty"]="7";pg=[response(body,raw=raw)]
            else:
                pg=pages(book);pg[-1]=response(dict(rt_cd="0",output1=None,output2={"ord_psbl_cash":"1000"},ctx_area_fk100="",ctx_area_nk100=""))
            if kind=="invalid_second_shape":
                install(api,pg);st,s,src=fetch(api);assert (st,s,src)==(BALANCE_STATE_UNKNOWN,None,None);count(api,2)
            else:
                generic(api,book,pg,peer=False);count(api,len(pg))
            bad.append(kind)
        return emit("page_faults",faults=bad,calls=10)
    if MODE=="generation":
        a=api_new(monkeypatch);b=api_new(monkeypatch)
        (st,s1,src),p1=good(a)
        (st,s2,src),p2=good(b)
        assert p1.generation!=p2.generation and p1.body_digest==p2.body_digest
        assert current(a,s1,src) is None
        a.invalidate_balance_cache(reason="isolated-cross-instance-invalidate")
        assert current(b,s2,src) is None
        # Global selected generation invalidation does not alter the original
        # generic OTHER instance cache. Its old cached bytes remain data only.
        cached=fetch(b)
        assert cached[0]==BALANCE_STATE_OK and cached[2]=="wrapper_cache" and cached[1]==s2
        assert current(b,cached[1],cached[2]) is None;count(b,2)
        b.invalidate_balance_cache(reason="isolated-explicit-fresh-other-instance")
        (st,s3,src),p3=good(b)
        with kw._KR_BALANCE_PROBE_LOCK:
            assert proof.generation_current_locked(p3.account_sha,p3.generation)
        # Actual original invalidation of other accounts (no GET) exercises
        # bounded map eviction. A fresh generation for original account cannot
        # revive any old proof, even identical body.
        for i in range(proof.MAX_ACCOUNTS+1):
            foreign=api_new(monkeypatch,str(22000000+i))
            foreign.invalidate_balance_cache(reason="isolated-generation-eviction")
        assert current(b,s3,src) is None
        b.invalidate_balance_cache(reason="isolated-current-recreate")
        (st,s4,src),p4=good(b)
        assert p4.generation not in (p1.generation,p2.generation,p3.generation) and current(b,s3,src) is None
        return emit("cross_instance_invalidation_eviction",calls=8,evicted=proof.MAX_ACCOUNTS+1)
    if MODE=="publication":
        a=api_new(monkeypatch);b=api_new(monkeypatch)
        install(a,pages());install(b,pages())
        returned=Event();release=Event();original=a.inquire_balance_all
        def pause_after_probe(*args,**kwargs):
            result=original(*args,**kwargs)
            returned.set();assert release.wait(5);return result
        a.inquire_balance_all=pause_after_probe
        with ThreadPoolExecutor(max_workers=1) as pool:
            f=pool.submit(fetch,a)
            try:
                assert returned.wait(5)
                b_result=fetch(b);bp=exact(b,*b_result)
            finally:release.set()
            old=f.result(timeout=10)
        assert old[0]==BALANCE_STATE_OK and old[2]=="api"
        assert old[1]["output1"]==b_result[1]["output1"]
        assert current(a,old[1],old[2]) is None and current(b,b_result[1],b_result[2])==bp
        count(a,2);count(b,2)
        return emit("actual_lease_release_publication_race",calls=4)
    if MODE=="return_race":
        a=api_new(monkeypatch);install(a,pages())
        before=Event();release=Event();original=a.get_balance_cached;main=get_ident()
        def pause_after_return(*args,**kwargs):
            result=original(*args,**kwargs)
            if get_ident()!=main:
                before.set();assert release.wait(5)
            return result
        a.get_balance_cached=pause_after_return
        with ThreadPoolExecutor(max_workers=1) as pool:
            f=pool.submit(fetch,a)
            try:
                assert before.wait(5);count(a,2)
                a.invalidate_balance_cache(reason="isolated-new-generation-after-return")
                install(a,pages());new=fetch(a);np=exact(a,*new)
            finally:release.set()
            old=f.result(timeout=10)
        assert old[0]==BALANCE_STATE_OK and old[2]=="api" and old[1]["output1"]==new[1]["output1"]
        assert current(a,old[1],old[2]) is None and current(a,new[1],new[2])==np
        count(a,2)
        return emit("actual_runner_copy_return_race",calls=4)
    if MODE=="inflight":
        a=api_new(monkeypatch);b=api_new(monkeypatch)
        (st,old,src),p=good(a)
        native_enter=Event();release=Event()
        pgs=pages()
        def physical(*args,**kwargs):
            native_enter.set();assert release.wait(5);return pgs.pop(0)
        b.session.request.reset_mock();b.session.request.side_effect=physical
        with ThreadPoolExecutor(max_workers=1) as pool:
            f=pool.submit(fetch,b)
            try:
                assert native_enter.wait(5)
                assert current(a,old,src) is None
                b.invalidate_balance_cache(reason="isolated-inflight-invalidation")
            finally:release.set()
            result=f.result(timeout=10)
        assert result==(BALANCE_STATE_UNKNOWN,None,None) and current(a,old,src) is None
        count(b,2)
        return emit("actual_inflight_and_invalidation",calls=4)
    raise AssertionError(MODE)

def emit(result,**fields):
    print("DA_KR_HARD_BALANCE_SOURCE "+json.dumps(dict(case=MODE,result=result,holds=N,candidates=len(CANDIDATES),
        source_auth=False,whole_book_quantity_authority=False,order_authority=False,actual_orders=0,production=False,**fields),sort_keys=True))
