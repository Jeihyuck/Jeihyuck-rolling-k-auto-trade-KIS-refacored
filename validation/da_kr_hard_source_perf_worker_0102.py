"""Exact actual original DA KR source-only workload; not full Tick."""
import os,sys,json,hashlib,time,logging
from pathlib import Path
import requests,pytest
from requests.structures import CaseInsensitiveDict

logging.disable(logging.CRITICAL)
def guard(e,a):
    if e in {"socket.connect","socket.connect_ex","socket.getaddrinfo","socket.sendto","subprocess.Popen","os.system","os.exec","os.spawn","os.posix_spawn"}:raise RuntimeError("no external network/process")
sys.addaudithook(guard)
requests.sessions.Session.request=lambda *a,**k: (_ for _ in ()).throw(AssertionError("no real HTTP"))

from trader import kis_wrapper as kw
from trader import pb1_runner as runner
from trader.time_utils import now_kst
from tests.kr.test_kr_balance_retry_bound import make_api

ARM=os.environ["SOURCE_ARM"];N=int(os.environ["SOURCE_LOAD"])
def blob(p):
    b=p.read_bytes();return hashlib.sha1(b"blob "+str(len(b)).encode()+b"\0"+b).hexdigest()
root=Path(os.environ["SOURCE_ROOT"])
assert Path(kw.__file__).resolve()==root/"trader/kis_wrapper.py" and blob(Path(kw.__file__))==os.environ["SOURCE_CLIENT_BLOB"]
assert Path(runner.__file__).resolve()==root/"trader/pb1_runner.py" and blob(Path(runner.__file__))==os.environ["SOURCE_RUNNER_BLOB"]
assert ARM in ("old","selected") and N in (5,10,15)
if ARM=="selected":
    from trader.kr import hard_exit_balance_source as src
    assert Path(src.__file__).resolve()==root/"trader/kr/hard_exit_balance_source.py" and blob(Path(src.__file__))==os.environ["SOURCE_HELPER_BLOB"]
else:assert not (root/"trader/kr/hard_exit_balance_source.py").exists()
syms=tuple(f"{123450+i:06d}" for i in range(N));target=syms[0]
book=[dict(pdno=s,hldg_qty="10",ord_psbl_qty="3" if s==target else "10",pchs_avg_pric="100") for s in syms]
def response(rows,head,cursor,summary):
    data=dict(rt_cd="0",output1=rows,output2=summary,ctx_area_fk100=cursor[0],ctx_area_nk100=cursor[1])
    r=requests.Response();r.status_code=200;r.encoding="utf-8"
    r._content=json.dumps(data,separators=(",",":"),ensure_ascii=True).encode("ascii")
    r.headers=CaseInsensitiveDict({"tr_cont":head});r.url=kw.API_BASE_URL+"/uapi/domestic-stock/v1/trading/inquire-balance"
    return r
def pages():
    split=min(5,len(book)-1)
    return [response(book[:split],"M",("FK-A","NK-A"),{"ord_psbl_cash":"1000"}),
        response(book[split:],"D",("",""),{"ord_psbl_cash":"999"})]
def stable(s):
    d=dict(s);d.pop("_kr_verified_fresh_at_kst")
    return hashlib.sha256(json.dumps(d,sort_keys=True,separators=(",",":"),ensure_ascii=True).encode()).hexdigest()
def timed(call):
    c=time.process_time_ns();w=time.perf_counter_ns();value=call()
    return value,{"wall_ms":(time.perf_counter_ns()-w)/1e6,"cpu_ms":(time.process_time_ns()-c)/1e6}
with pytest.MonkeyPatch.context() as mp:
    api,_=make_api(mp);api._headers=lambda tr,*a,**k:{"tr_id":tr,"custtype":"P","content-type":"application/json"}
    api._balance_cache=None;api._balance_cache_at=None;api._balance_invalidation_version=0
    api.session.request.side_effect=pages()+pages()
    def get():return runner.get_balance_state(kis=api,now=now_kst())
    cold,cold_ms=timed(get)
    assert cold[0]==runner.BALANCE_STATE_OK and cold[2]=="api" and api.session.request.call_count==2
    lookup=[]
    if ARM=="selected":
        o,ms=timed(lambda:api._current_hard_exit_balance_proof(cold[1],cold[2],target))
        assert o is not None and (o.holding,o.orderable)==(10,3);lookup.append(ms)
    warm,warm_ms=timed(get)
    assert warm[0]==runner.BALANCE_STATE_OK and warm[2]=="wrapper_cache" and api.session.request.call_count==2
    if ARM=="selected":assert api._current_hard_exit_balance_proof(warm[1],warm[2],target) is None
    def invalidated():
        api.invalidate_balance_cache(reason="isolated-perf-current-source")
        return get()
    fresh,fresh_ms=timed(invalidated)
    assert fresh[0]==runner.BALANCE_STATE_OK and fresh[2]=="api" and api.session.request.call_count==4
    if ARM=="selected":
        o,ms=timed(lambda:api._current_hard_exit_balance_proof(fresh[1],fresh[2],target))
        assert o is not None and (o.holding,o.orderable)==(10,3);lookup.append(ms)
    body=[stable(x[1]) for x in (cold,warm,fresh)];assert len(set(body))==1
    trace=[(c.args[0],c.kwargs["params"]["CTX_AREA_FK100"],c.kwargs["params"]["CTX_AREA_NK100"]) for c in api.session.request.call_args_list]
    assert trace==[("GET","",""),("GET","FK-A","NK-A")]*2
print("DA_KR_HARD_SOURCE_PERF "+json.dumps(dict(arm=ARM,holds=N,candidates=8,body=body,trace=trace,gets=4,
    timing=dict(cold=cold_ms,warm=warm_ms,invalidated=fresh_ms),selected_lookup=lookup,source_auth=False,actual_orders=0),sort_keys=True))
