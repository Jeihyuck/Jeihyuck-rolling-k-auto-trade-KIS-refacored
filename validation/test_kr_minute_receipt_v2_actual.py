"""Validation-only DA numeric practice receipt chronology. No real HTTP/auth/orders."""
from contextlib import ExitStack
from copy import deepcopy
from datetime import datetime,timedelta,timezone
import json,os,re,time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch
from trader import kis_wrapper as kw
from trader.kr import kis_shared_http_budget as shared
from trader.kr import opening_bar_contract as ob
from trader.kr import native_minute_receipt as receipt
from trader.account_state import get_account_key

DAY="20261224";ACCOUNT="practice:00000000:01";POS="005930";BAD="000660"
OPEN=datetime(2026,12,24,9,0,tzinfo=ob.KST)
MINUTE=(OPEN+timedelta(minutes=37)).isoformat()
MODE=os.environ.get("KR_RECEIPT_MODE","main")

def native_row(i,close=None):
    p=(40 if i<35 else 20+i%8)*1000
    c=p if close is None else close
    return dict(stck_bsop_date=DAY,stck_cntg_hour=(OPEN+timedelta(minutes=i)).strftime("%H%M%S"),
        stck_prpr=str(c),cntg_vol=str(100 if i<30 else 180),stck_oprc=str(p),
        stck_hgpr=str(max(p,c)+100),stck_lwpr=str(min(p-1000,c)))

class Source:
    def __init__(self,root):
        self.root=root;root.mkdir(parents=True,exist_ok=True)
        self.cache=root/"proof";self.cache.mkdir(exist_ok=True)
        self.base=OPEN+timedelta(minutes=45 if MODE=="restart" else 38,seconds=5)
        self.start=time.monotonic()
        self.calls=[];self.ids=set();self.queue=[]
        self.api=object.__new__(kw.KisAPI);a=self.api
        a.env="practice";a.CANO="00000000";a.ACNT_PRDT_CD="01"
        a._safe_attempts=1;a._safe_max_seconds=18.;a._safe_backoff_base=1.2;a._safe_backoff_cap=8.
        a._limiter=SimpleNamespace(wait=lambda *x,**k:None)
        a._headers=lambda tr:{"tr_id":tr}
        a._rate_limit_safe_enabled=lambda:False
        a._wait_for_http_gap=lambda *x,**k:None;a._wait_before_data_request=lambda *x,**k:None
        a.session=SimpleNamespace(request=self.get)
        assert get_account_key(env="practice",kis=a)==get_account_key(env="practice")==ACCOUNT
    def clock(self):return self.base+timedelta(seconds=time.monotonic()-self.start)
    def sample(self):return self.clock().astimezone(timezone.utc),time.monotonic_ns()
    def get(self,method,url,**kwargs):
        assert method=="GET" and url.endswith("/uapi/domestic-stock/v1/quotations/inquire-time-itemchartprice")
        code,hour,rows,mutation=self.queue.pop(0)
        p=kwargs["params"];assert p["fid_input_iscd"]==code and p["fid_input_hour_1"]==hour and p["fid_cond_mrkt_div_code"]=="J"
        body=dict(rt_cd="0",output2=deepcopy(rows));calls=[0]
        def parse():
            calls[0]+=1
            d=deepcopy(body)
            if mutation and calls[0]>1:d["output2"][0]["cntg_vol"]="999"
            return d
        resp=SimpleNamespace(status_code=200,text=json.dumps(body),content=json.dumps(body,sort_keys=True,separators=(",",":")).encode("utf-8"),
            headers={},json=parse,raise_for_status=lambda:None)
        assert not hasattr(resp,"_nullim_http_request_id")
        self.calls.append((code,time.monotonic()))
        return resp
    def fetch(self,code,rows,*,qualified=True,mutation=False,conflict=None):
        hour=self.clock().strftime("%H%M%S")
        self.queue.append((code,hour,rows,mutation))
        before=len(self.calls)
        actual=self.api.get_intraday_candles_today(code,start_hhmm=hour,attempts=1)
        assert len(self.calls)==before+1 and len(actual)==len(rows) and not self.queue
        ids={r["_kis_http_observation_id"] for r in actual};assert len(ids)==1
        ident=ids.pop();assert re.fullmatch("[0-9a-f]{32}",ident) and ident not in self.ids;self.ids.add(ident)
        for row in actual:
            if not qualified:
                assert "_kis_minute_receipt_v2" not in row;continue
            norm=ob.clean_completed_bars([row],self.clock())
            assert len(norm)==1
            p=receipt.verify_row_receipt(row,account_scope=ACCOUNT,code=code,session_date=OPEN.date(),
                now=self.clock(),minute_start=datetime.fromisoformat(norm[0]["timestamp"]),normalized_bar=norm[0])
            assert p is not None and p["id"]==ident
            if conflict is not None:assert p["full_response_conflict"] is conflict
        return actual
    def path(self,code):return self.cache/(code+".json")
    def save(self,code,rows,*,now=None,scope=ACCOUNT,env="practice",legacy=False):
        now=now or self.clock()
        f=ob._save_opening_proof_legacy if legacy else ob.save_opening_proof
        r=f(env=env,account_scope=scope,code=code,now=now,raw_bars=rows,vwap=19000,vwap_source="KIS_NATIVE_WEIGHTED_AVG")
        d=ob.load_opening_proof(env=env,account_scope=scope,code=code,now=now,max_age_seconds=None)
        assert d is not None
        return r,d
    def load(self,code):return ob.load_opening_proof(env="practice",account_scope=ACCOUNT,code=code,now=self.clock(),max_age_seconds=None)
    def select_cache(self,name):
        self.cache=self.root/name;self.cache.mkdir(exist_ok=True)
    def entry(self,code):
        return ob.evaluate_proof_for_candidate(env="practice",account_scope=ACCOUNT,code=code,now=self.clock(),style="ENTRY_PULLBACK",
            setup_ok=True,trigger_ok=True,pivot=40000,order_price=25000)
    def initial(self,code):
        a=self.fetch(code,[native_row(i) for i in range(30)])
        b=self.fetch(code,[native_row(i) for i in range(30,38)])
        _,d=self.save(code,a+b)
        assert len(d["bars"])==38 and not d["source_conflicts"]
        assert d["receipt_scope_sha256_v2"] and len(d["receipt_observation_highwater_v2"])==38
        return a+b
    def one(self,code,close,**kw):return self.fetch(code,[native_row(37,close)],**kw)
    def conflict(self,code,rows,count,*,candidate=None,old_close=25000):
        _,d=self.save(code,rows)
        assert MINUTE in d["source_conflicts"]
        q=d["conflict_observations"][MINUTE]
        assert q["stable_native_reads"]==count
        if candidate is not None:assert q["candidate"]["close"]==candidate
        assert next(x["close"] for x in d["bars"] if x["timestamp"]==MINUTE)==old_close
        return q,d
    def setup_debt(self,code=POS):
        orig=self.one(code,25000);self.save(code,orig)
        change=self.one(code,24000);self.conflict(code,change,1,candidate=24000)
        return orig,change

def main(src):
    initial={};checks={}
    for code in (POS,BAD):
        initial[code]=src.initial(code)
        a=src.entry(code);assert a["state"]=="READY_SHADOW" and a["not_order_authorization"] is True
        same=src.one(code,25000);_,d=src.save(code,same);assert not d["source_conflicts"]
        assert src.entry(code)==a
    # Independent fresh clean proof cap residual: old valid reader stays
    # ready if a too-large signed conflicted subset aborts before persistence.
    src.select_cache("cap-clean")
    src.initial(POS);src.initial(BAD)
    assert src.entry(POS)["state"]=="READY_SHADOW" and src.entry(BAD)["state"]=="READY_SHADOW"
    actual_conflict=src.fetch(POS,[native_row(37,23000),native_row(37,22000)],conflict=True)
    cleanbytes=src.path(POS).read_bytes()
    try:src.save(POS,[actual_conflict[0]]*17)
    except ValueError as e:assert str(e)=="KR_MINUTE_RECEIPT_INPUT_LIMIT"
    else:raise AssertionError("cap should deny")
    assert src.path(POS).read_bytes()==cleanbytes and src.entry(POS)["state"]=="READY_SHADOW"
    same=src.one(BAD,25000);src.save(BAD,same)
    assert src.entry(BAD)["state"]=="READY_SHADOW"
    src.select_cache("proof")
    checks["cap_abort_old_clean_reader_can_remain_ready"]=True
    olda=src.one(POS,24000);src.conflict(POS,olda,1,candidate=24000)
    a=src.one(BAD,24000);src.conflict(BAD,a,1,candidate=24000)
    b=src.one(BAD,24000);src.conflict(BAD,b,1,candidate=24000)
    c=src.one(BAD,24000);src.conflict(BAD,c,1,candidate=24000)
    fast=src.calls[-1][1]-src.calls[-3][1];assert 0<=fast<10
    time.sleep(61.1)
    src.conflict(POS,olda,1,candidate=24000)
    pb=src.one(POS,24000);src.conflict(POS,pb,2,candidate=24000)
    n=len(src.calls);src.conflict(BAD,b,1,candidate=24000);assert len(src.calls)==n
    time.sleep(61.1)
    pc=src.one(POS,24000);_,d=src.save(POS,pc)
    assert MINUTE not in d["source_conflicts"] and d["resolved_source_conflicts"][-1]["confirmed_native_reads"]==3
    assert next(x["close"] for x in d["bars"] if x["timestamp"]==MINUTE)==24000
    n=len(src.calls);src.conflict(BAD,c,1,candidate=24000);assert len(src.calls)==n
    # True historical spaced receipts cannot clear a newer correction.
    new=src.one(POS,23000);src.conflict(POS,new,1,candidate=23000,old_close=24000)
    for cached in (olda,pb,pc):
        src.conflict(POS,cached,1,candidate=23000,old_close=24000)
    checks["pre_contradiction_cache_denied"]=True
    # Full immutable response has two contradictory rows. A selected subset
    # still carries original source conflict; cap cannot hide that debt.
    conflict=src.fetch(POS,[native_row(37,23000),native_row(37,22000)],conflict=True)
    subset=[conflict[0]]
    q,d=src.conflict(POS,subset,0,old_close=24000)
    assert q["intra_pass_conflict"]
    before=src.path(POS).read_bytes()
    try:src.save(POS,subset*17)
    except ValueError as e:assert str(e)=="KR_MINUTE_RECEIPT_INPUT_LIMIT"
    else:raise AssertionError("cap should deny")
    assert src.path(POS).read_bytes()==before
    src.conflict(POS,new,0,old_close=24000)
    checks["full_response_subset_debt_and_cap_preserved"]=True
    # Same numeric account + case alias cannot enter legacy v1/downgrade.
    before=src.path(BAD).read_bytes()
    _,d=src.save(BAD,b,env="Practice")
    assert d["conflict_observations"][MINUTE]["stable_native_reads"]==1 and d["receipt_observation_highwater_v2"]
    before=src.path(BAD).read_bytes()
    try:src.save(BAD,c,env="real")
    except ValueError as e:assert str(e)=="KR_MINUTE_PRACTICE_SCOPE_UNPROVEN"
    else:raise AssertionError("mismatched practice account accepted")
    assert src.path(BAD).read_bytes()==before
    checks["scope_alias_no_downgrade"]=True
    # Mutable response after original sealed body: generic parsed row still
    # returned, but never signs the changed source.
    m=src.fetch(BAD,[native_row(37,24000)],qualified=False,mutation=True)
    assert m[0]["volume"]==999
    src.conflict(BAD,m,0) # unknown different candidate preserves debt, new denial boundary
    checks["mutable_response_unqualified"]=True
    # Wrong full local account hash and mutated parsed row do not qualify.
    src.select_cache("wrong-scope")
    other="practice:11111111:01"
    src.save(POS,initial[POS],scope=other)
    _,wrong=src.save(POS,olda,scope=other)
    assert wrong["conflict_observations"][MINUTE]["stable_native_reads"]==0
    src.select_cache("mutated-row")
    orig,change=src.setup_debt()
    badraw=deepcopy(change);badraw[0]["volume"]=999
    q,_=src.conflict(POS,badraw,0)
    checks["wrong_scope_and_mutated_row_denied"]=True
    # Explicit legacy historic proof generated by the unchanged old writer
    # on a distinct disposable path, not an upgrade of old counted UUIDs.
    src.select_cache("legacy-debt")
    t=src.base
    src.save(POS,initial[POS],now=t,legacy=True)
    src.save(POS,olda,now=t+timedelta(seconds=1),legacy=True)
    _,legacy=src.save(POS,pb,now=t+timedelta(seconds=62),legacy=True)
    assert legacy["conflict_observations"][MINUTE]["stable_native_reads"]==2
    fresh=src.one(POS,24000);q,_=src.conflict(POS,fresh,0)
    assert q["legacy_confirmation"]["stable_native_reads"]==2
    fresh2=src.one(POS,24000);q,_=src.conflict(POS,fresh2,1)
    assert q["legacy_confirmation"]["stable_native_reads"]==2
    checks["legacy_count_not_upgraded"]=True
    # Unreadable and future prior proof bytes not overwritten.
    src.select_cache("unreadable");orig,_=src.setup_debt()
    f=src.path(POS);raw=f.read_bytes();f.write_bytes(raw+b"invalid");badbytes=f.read_bytes()
    try:src.save(POS,orig)
    except ValueError as e:assert str(e)=="KR_MINUTE_EXISTING_PROOF_UNPROVEN"
    else:raise AssertionError("corrupt proof overwritten")
    assert f.read_bytes()==badbytes
    src.select_cache("future");orig,_=src.setup_debt()
    f=src.path(POS);before=f.read_bytes()
    try:src.save(POS,orig,now=src.clock()-timedelta(seconds=10))
    except ValueError as e:assert str(e)=="KR_MINUTE_EXISTING_PROOF_UNPROVEN"
    else:raise AssertionError("future proof overwritten")
    assert f.read_bytes()==before
    checks["unreadable_future_no_overwrite"]=True
    # Invalid local wall/monotonic chronology cannot mint a receipt.
    for broken in ("wall","mono"):
        src.select_cache("clock-"+broken);orig,_=src.setup_debt()
        start_wall,start_mono=src.sample();k=[0]
        def broken_clock():
            k[0]+=1
            if k[0]==1:return start_wall,start_mono
            return (start_wall-timedelta(seconds=1),start_mono+1) if broken=="wall" else (start_wall+timedelta(seconds=1),start_mono-1)
        with patch.object(receipt,"_clock_now",broken_clock):
            raw=src.one(POS,23000,qualified=False)
        src.conflict(POS,raw,0)
    checks["bad_wall_mono_no_receipt"]=True
    # Actual fork rotates process-local receipt domain; old signed receipt
    # cannot be re-qualified and fresh source after denial barrier is needed.
    src.select_cache("fork");orig,change=src.setup_debt()
    parent_domain=receipt._domain()[1]
    pid=os.fork()
    if pid==0:
        try:
            src.conflict(POS,change,0)
            f=src.one(POS,24000);src.conflict(POS,f,0)
            f=src.one(POS,24000);src.conflict(POS,f,1)
            os._exit(0)
        except BaseException:
            import traceback;traceback.print_exc();os._exit(1)
    _,status=os.waitpid(pid,0);assert os.WIFEXITED(status) and os.WEXITSTATUS(status)==0
    q=src.load(POS)["conflict_observations"][MINUTE];assert q["stable_native_reads"]==1 and q["receipt_confirmation_v2"]["domain"]!=parent_domain
    checks["actual_fork_old_domain_denied"]=True
    # Independent subsequent interpreter restart fixture retains exact old
    # signed source row and unresolved proof, not a new restamped source.
    src.select_cache("restart");orig,change=src.setup_debt()
    (src.root/"restart-input.json").write_text(json.dumps(change,sort_keys=True))
    print("KR_MINUTE_RECEIPT_V2_MAIN "+json.dumps(dict(fast_span=fast,native_gets=len(src.calls),
        distinct_parent_ids=len(src.ids),true_spaced_resolved=True,cached_fast_stayed_quarantined=True,healthy_entry=True,
        checks=checks,auth=False,orders=0),sort_keys=True))

def restart(src):
    src.select_cache("restart")
    change=json.loads((src.root/"restart-input.json").read_text())
    q,_=src.conflict(POS,change,0)
    f=src.one(POS,24000);src.conflict(POS,f,0)
    f=src.one(POS,24000);src.conflict(POS,f,1)
    print("KR_MINUTE_RECEIPT_V2_RESTART "+json.dumps(dict(old_domain_denied=True,new_actual_first_barrier=True,
        next_fresh_count=1,conflict_retained=True,native_gets=len(src.calls),auth=False,orders=0),sort_keys=True))

if __name__=="__main__":
    root=Path(os.environ["KR_RECEIPT_TEST_ROOT"])
    src=Source(root)
    gate=SimpleNamespace(acquire=lambda **k:0.0,set_global_cooldown=lambda *a,**k:None)
    with ExitStack() as st:
        st.enter_context(patch.dict(os.environ,{"KIS_DATA_RETRY_MAX":"1","PB1_KIS_RATE_LIMIT_SAFE":"0","STRATEGY_MODE":"",
            "DIAG_KIS_CALLS_ENABLED":"1","FORCE_HTTP":"1","KR_PB1_OBSERVER_ONLY":"0","KR_KIS_NATIVE_HTTP_AUDIT":"1",
            "KR_PB1_ENTRY_OPPORTUNITY_POLICY":"LEGACY_V1"},clear=False))
        st.enter_context(patch.object(kw,"get_kis_gate",lambda:gate))
        st.enter_context(patch.object(kw,"_breaker_check",lambda *a,**k:(False,None)))
        st.enter_context(patch.object(kw,"_breaker_record_temp_failure",lambda *a,**k:None))
        st.enter_context(patch.object(kw,"_breaker_record_success",lambda *a,**k:None))
        st.enter_context(patch.object(kw,"kis_http_allowed",lambda *a,**k:True))
        st.enter_context(patch.object(shared,"enabled",lambda *a,**k:False))
        st.enter_context(patch.object(ob,"_evidence_file",lambda env,account_scope,code,now:src.path(code)))
        st.enter_context(patch.object(receipt,"_clock_now",src.sample))
        (restart if MODE=="restart" else main)(src)
