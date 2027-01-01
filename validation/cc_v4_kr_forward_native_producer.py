"""Validation-only continuous forward KR fake HTTP source provenance.

Actual original client and original minute artifact, not live KIS. Synthetic
market clock is stamped at the actual fake return; real host UTC/monotonic
recorded separately. No authentication, current source authority or order.
"""
import os,sys,json,hashlib,base64,re,copy,time
from pathlib import Path
from datetime import datetime,date,timedelta,timezone
from zoneinfo import ZoneInfo
from decimal import Decimal
from types import SimpleNamespace
from threading import get_ident
from contextlib import ExitStack
from unittest.mock import patch
import requests
assert os.environ["GITHUB_ACTIONS"]=="true" and os.environ["DRY_RUN"]=="1" and os.environ["ALLOW_REAL_ORDER"]=="0" and os.environ["KIS_ENV"]=="practice"
MODE=sys.argv[1];BASELINE=Path(sys.argv[2]); FORWARD=Path(sys.argv[3]); ORIGIN=Path(sys.argv[4])
ROOT=Path(os.environ["RUNNER_TEMP"]).resolve()
assert all(p.resolve().is_relative_to(ROOT) for p in (BASELINE,FORWARD,ORIGIN))
COHORT=os.environ["KR_S11_SYNTHETIC_COHORT"];assert COHORT in {"A","B"}
KST=ZoneInfo("Asia/Seoul");DAY=date(2026,11,24);NOW=datetime(2026,11,24,9,46,5,tzinfo=KST)
OPEN=NOW.replace(hour=9,minute=0,second=0);CLOSE=OPEN.replace(hour=15,minute=30)
ACCOUNT="practice:12345678:01";EPOCH="11111111-1111-4111-8111-111111111111";SOURCE="KIS_FHKST03010200";GEN="synthetic-native-local-observation"
BIND=dict(market="KR",env="practice",account=ACCOUNT,epoch=EPOCH,date=str(DAY),source=SOURCE,owner="synthetic-fake-http-owner",generation=GEN,term=1)
def canonical(x):return json.dumps(x,sort_keys=True,separators=(",",":"),allow_nan=False,ensure_ascii=True)
def digest(x):return hashlib.sha256(canonical(x).encode()).hexdigest()
def bytes_sha(x):return hashlib.sha256(x).hexdigest()
def uuid4_hex(x):return type(x) is str and re.fullmatch("[0-9a-f]{12}4[0-9a-f]{3}[89ab][0-9a-f]{15}",x) is not None
def guard(e,a):
    if e in {"socket.connect","socket.connect_ex","socket.getaddrinfo","socket.sendto","subprocess.Popen","os.system","os.exec","os.spawn","os.posix_spawn"}:raise RuntimeError("no external transport/process")
sys.addaudithook(guard)
from trader.kr import opening_bar_contract as ob
from trader.kr.entry_opportunity_v2 import validate_live_quote

def stamp(raw):
    d=raw["stck_bsop_date"];t=raw["stck_cntg_hour"]
    if type(d) is not str or type(t) is not str or re.fullmatch("[0-9]{8}",d) is None or re.fullmatch("[0-9]{6}",t) is None:raise ValueError("native clock")
    at=datetime.strptime(d+t,"%Y%m%d%H%M%S").replace(tzinfo=KST)
    if at.date()!=DAY or at.second:raise ValueError("native minute scope")
    return at

def raw_native(row,code):
    return dict(stck_bsop_date=row["date"].replace("-",""),stck_cntg_hour=row["time"],
                stck_prpr=str(row["close"]),cntg_vol=str(row["volume"]),stck_oprc=str(row["open"]),
                stck_hgpr=str(row["high"]),stck_lwpr=str(row["low"]),stck_shrn_iscd=code)
def row_shape(row,code):
    if type(row) is not dict or row.get("stck_shrn_iscd")!=code:return False
    if any(k in row and row[k]!=code for k in ("pdno","stck_shrn_iscd")):return False
    try:
        stamp(row);o,h,l,c,v=(Decimal(row[k]) for k in ("stck_oprc","stck_hgpr","stck_lwpr","stck_prpr","cntg_vol"))
        return all(x.is_finite() for x in (o,h,l,c,v)) and 0<l<=min(o,c)<=max(o,c)<=h and v>0 and v==v.to_integral_value()
    except (KeyError,TypeError,ValueError,ArithmeticError):return False
def parsed_rows(body,rid):
    # Exact independently checked transformation of the bounded synthetic
    # original response. Not a new provider or a fabricated observation.
    rows=[]
    for r in body["output2"]:
        rows.append(dict(time=r["stck_cntg_hour"],price=float(r["stck_prpr"]),volume=float(r["cntg_vol"]),
                         _kis_http_observation_id=rid,date=r["stck_bsop_date"],open=float(r["stck_oprc"]),
                         high=float(r["stck_hgpr"]),low=float(r["stck_lwpr"]),close=float(r["stck_prpr"])))
    return sorted(rows,key=lambda x:x["time"])
def exact_ohlcv(left,right):
    return all(Decimal(str(left[k]))==Decimal(str(right[k])) for k in ("open","high","low","close","volume"))

class FakeResponse:
    def __init__(self,body):
        self.body=copy.deepcopy(body);self.headers={};self.status_code=200;self.text=canonical(body);self.url="https://fixture.invalid"
    def raise_for_status(self):return None
    def json(self):return copy.deepcopy(self.body)

class FakeOrigin:
    """Private synthetic source owner. Actual client response object binding,
    no trust in caller-provided receipt, auth or scope hash alone."""
    def __init__(self):
        from trader import kis_wrapper as kw
        self.kw=kw;self.owner_thread=get_ident();self.active=True;self.generation=GEN
        self.arrivals=[];self.ids=set();self.objects=[];self.calls=[];self.rate_calls=[]
        self.virtual_now=None;self.request=None;self.pending=None;self.last_host_mono=-1;self.last_host_utc=None
        api=object.__new__(kw.KisAPI);self.api=api
        api.env="practice";api.CANO="fixture-not-account";api.ACNT_PRDT_CD="fixture"
        api._safe_attempts=1;api._safe_max_seconds=18.;api._safe_backoff_base=1.;api._safe_backoff_cap=1.
        api._limiter=SimpleNamespace(wait=lambda *a,**k:self.rate_calls.append("intraday"))
        api._rate_limit_safe_enabled=lambda:False;api._wait_for_http_gap=lambda *a,**k:None
        api._wait_before_data_request=lambda *a,**k:None
        api._headers=lambda tr_id:{"tr_id":tr_id}
        def deny(*a,**k):raise AssertionError("no auth/order/other network")
        api.refresh_token=deny;api._reset_session=deny
        api.session=SimpleNamespace(request=self.fake_transport)
        self.stack=ExitStack();self.stack.enter_context(patch.object(requests,"get",side_effect=deny))
        self.stack.enter_context(patch.object(requests,"post",side_effect=deny))
        self.stack.enter_context(patch.object(requests.sessions.Session,"request",side_effect=deny))
        gate=SimpleNamespace(acquire=lambda **k:0.,set_global_cooldown=lambda *a,**k:None)
        for name,val in (("get_kis_gate",lambda:gate),("_breaker_check",lambda *a,**k:(False,None)),
                         ("_breaker_record_success",lambda *a,**k:None),("_breaker_record_temp_failure",lambda *a,**k:None)):
            self.stack.enter_context(patch.object(kw,name,val))
        self.stack.enter_context(patch.dict(os.environ,{"FORCE_HTTP":"1","DIAG_KIS_CALLS_ENABLED":"1","KR_SHARED_HTTP_BUDGET_ENABLED":"0","KR_KIS_NATIVE_HTTP_AUDIT":"0"}))
    def close(self):self.stack.close()
    def current(self):return self.active and self.generation==GEN and get_ident()==self.owner_thread
    def fake_transport(self,method,url,*,headers,params,timeout,**kw):
        x=self.request
        assert method=="GET" and url.endswith("/quotations/inquire-time-itemchartprice")
        assert headers["tr_id"]=="FHKST03010200" and set(headers).issubset({"tr_id","tr_cont","accept","Connection"})
        assert params["fid_input_iscd"]==x["symbol"] and params["fid_input_hour_1"]==x["cursor"]
        assert params=={"fid_cond_mrkt_div_code":"J","fid_input_iscd":x["symbol"],"fid_input_hour_1":x["cursor"],"fid_pw_data_incu_yn":"Y","fid_etc_cls_code":""} and timeout
        resp=x.get("reuse") or FakeResponse(x["body"])
        # Stamp two DISTINCT clock domains at actual fake return, before
        # original client's parsing. Simulated clock was supplied at call.
        host_utc=datetime.now(timezone.utc);host_mono=time.monotonic_ns()
        assert host_mono>self.last_host_mono and (self.last_host_utc is None or host_utc>=self.last_host_utc)
        self.last_host_mono=host_mono;self.last_host_utc=host_utc
        fresh_object=all(resp is not y for y in self.objects)
        self.objects.append(resp)
        self.calls.append((x["symbol"],x["cursor"],x["kind"]))
        entry=dict(binding=BIND,symbol=x["symbol"],cursor=x["cursor"],wire_order=len(self.arrivals)+1,
                   tr_id=headers["tr_id"],method=method,native_path=url.split("/quotations/")[-1],request_market=params["fid_cond_mrkt_div_code"],request_fields=dict(params),
                   actual_http_status=resp.status_code,raw_body=copy.deepcopy(resp.body),raw_body_digest=digest(resp.body),
                   host_receipt_utc=host_utc.isoformat(),host_monotonic_ns=host_mono,host_clock_domain="CI_HOST_UTC_MONOTONIC",simulated_receipt_at=self.virtual_now.isoformat(),simulated_clock_domain="SYNTHETIC_KRX_FIXTURE",
                   synthetic=True,broker_authenticated=False,order_authority=False,kind=x["kind"],fresh_fake_response_identity=fresh_object)
        if x["kind"]=="owner-lost":self.active=False;self.generation="synthetic-retired-generation"
        self.arrivals.append(entry);self.pending=(resp,entry)
        return resp
    def read(self,code,now,body,kind="forward",reuse=None,cursor=None):
        assert self.pending is None
        if not self.current():return "SOURCE_OWNER_FENCED_BEFORE_GET",None,None,None
        cursor=cursor or now.strftime("%H%M%S")
        self.virtual_now=now;self.request=dict(symbol=code,cursor=cursor,kind=kind,body=body,reuse=reuse)
        before=len(self.calls);started=self.current()
        try:
            try:out=self.api.get_intraday_candles_today(code,start_hhmm=cursor,attempts=1)
            except (RuntimeError,self.kw.KisTemporaryError,self.kw.KisPermanentError,self.kw.DataEmptyError):out=None
            assert len(self.calls)==before+1 and self.pending is not None
            resp,e=self.pending
            rid=getattr(resp,"_nullim_http_request_id",None);e["response_id"]=rid
            e["parsed_digest"]=digest(out) if out is not None else None
            if not started or not self.current():return "SOURCE_OWNER_FENCED",e,out,resp
            if not e["fresh_fake_response_identity"]:return "REUSED_FAKE_RESPONSE_OBJECT",e,out,resp
            if out is None or e["actual_http_status"]!=200 or e["raw_body"].get("rt_cd")!="0":return "NATIVE_CLIENT_REJECTED",e,out,resp
            if not uuid4_hex(rid) or rid in self.ids:return "NATIVE_RESPONSE_ID_UNPROVEN",e,out,resp
            self.ids.add(rid)
            rows=e["raw_body"].get("output2")
            if type(rows) is not list or not rows or len(rows)>30 or not all(row_shape(r,code) for r in rows):return "RAW_NATIVE_SCOPE_OR_SHAPE_UNPROVEN",e,out,resp
            if len({stamp(r) for r in rows})!=len(rows):return "RAW_NATIVE_DUPLICATE_OR_CONFLICT",e,out,resp
            if parsed_rows(e["raw_body"],rid)!=out:return "ORIGINAL_PARSER_MISMATCH",e,out,resp
            e["qualified_shape"]=True
            return "ORIGINAL_RESPONSE_CAPTURED",e,out,resp
        finally:self.pending=None;self.request=None

class Stream:
    """Only genuinely forward first-seen original observations, not historical
    page sorting. Source proof domain deliberately narrower than old storage."""
    def __init__(self,code):
        self.code=code;self.records={};self.receipts=[];self.blocked=False;self.last_clock=None
    def ingest(self,status,receipt,out,now):
        self.receipts.append(copy.deepcopy(receipt))
        if self.blocked:return "FORWARD_DEBT_RETAINED"
        if status!="ORIGINAL_RESPONSE_CAPTURED":
            self.blocked=True;return status
        if self.last_clock is not None and now<self.last_clock:
            self.blocked=True;return "SIMULATED_SOURCE_CLOCK_REGRESSION"
        self.last_clock=now
        # Original native cleaner determines completed state; actual native
        # store receives original client parsed rows and actual minted ID.
        complete=ob.clean_completed_bars(out,now)
        saved=ob.save_opening_proof(env="practice",account_scope=ACCOUNT,code=self.code,now=now,raw_bars=out,vwap=None,vwap_source="UNKNOWN")
        if saved["source_conflicts"]:
            self.blocked=True;return "ORIGINAL_STORE_QUARANTINE"
        original={stamp(r).isoformat():(i,r) for i,r in enumerate(receipt["raw_body"]["output2"])}
        parsed={datetime.strptime(r["date"]+r["time"],"%Y%m%d%H%M%S").replace(tzinfo=KST).isoformat():r for r in out}
        new=[]
        for r in complete:
            key=r["timestamp"]
            if key in self.records:
                if not exact_ohlcv(r,self.records[key]["raw"]):
                    self.blocked=True;return "ORIGINAL_FIRST_ROW_CONTRADICTION"
            else:new.append(r)
        if not new:return "FORWARD_NO_NEW_COMPLETION"
        expected=OPEN+timedelta(minutes=len(self.records))
        if len(new)!=1 or datetime.fromisoformat(new[0]["timestamp"])!=expected:
            self.blocked=True;return "LATE_START_OR_GAP_UNPROVEN"
        r=new[0];key=r["timestamp"];index,wire=original[key]
        actual=dict(parsed[key],timestamp=key)
        assert exact_ohlcv(actual,r) and actual["_kis_http_observation_id"]==receipt["response_id"]
        self.records[key]=dict(raw=actual,sequence=len(self.records)+1,observed_at=receipt["simulated_receipt_at"],
                               wire_order=receipt["wire_order"],raw_index=index,response_id=receipt["response_id"],raw_row_digest=digest(wire),
                               receipt_body_digest=receipt["raw_body_digest"],host_receipt_utc=receipt["host_receipt_utc"],host_monotonic_ns=receipt["host_monotonic_ns"])
        return "FORWARD_FIRST_COMPLETION_RETAINED"

def capture():
    prior=json.loads(BASELINE.read_text());assert len(prior["vectors"])==10 and prior["cohort"]==COHORT and prior["synthetic"]
    origin=FakeOrigin();streams={};new=copy.deepcopy(prior);adverse=[]
    try:
        # Actual source stream from opening. For each simulated minute, one
        # original GET per symbol, <=30 raw latest-first rows; repeated
        # history retained without assigning a new arrival to old rows.
        for i in range(46):
            at=OPEN+timedelta(minutes=i+1,seconds=1)
            for x in new["vectors"]:
                code=x["code"];st=streams.setdefault(code,Stream(code))
                raw=[raw_native(r,code) for r in x["raw"][max(0,i-29):i+1]][::-1]
                status,receipt,out,_=origin.read(code,at,dict(rt_cd="0",output2=raw))
                assert st.ingest(status,receipt,out,at)=="FORWARD_FIRST_COMPLETION_RETAINED"
        fwd_count=len(origin.calls);assert fwd_count==460 and len(origin.rate_calls)==460
        witness={}
        for x in new["vectors"]:
            code=x["code"];st=streams[code];records=list(st.records.values())
            assert not st.blocked and len(records)==len(st.receipts)==46
            art=ob.load_opening_proof(env="practice",account_scope=ACCOUNT,code=code,now=NOW)
            raw_bytes=ob._evidence_file("practice",ACCOUNT,code,NOW).read_bytes()
            assert art==json.loads(raw_bytes) and art["bars"]==x["stored"] and not art["source_conflicts"]
            assert all(exact_ohlcv(a["raw"],b) and a["raw"]["timestamp"]==b["timestamp"] for a,b in zip(records,x["raw"]))
            assert all(a["observed_at"]==b["observed_at"] and a["sequence"]==b["sequence"] for a,b in zip(records,x["fixture_metadata"]))
            x["raw"]=[a["raw"] for a in records];x["fixture_metadata"]=[dict(sequence=a["sequence"],observed_at=a["observed_at"]) for a in records]
            detail=dict(binding=BIND,code=code,records=records,receipts=st.receipts,artifact_b64=base64.b64encode(raw_bytes).decode(),artifact_bytes_sha=bytes_sha(raw_bytes),artifact_sha=art["sha256"],synthetic=True,authenticated=False,order_authority=False)
            witness[code]=detail;x["forward_origin_digest"]=digest(detail);x["native_artifact_sha"]=art["sha256"];x["native_artifact_bytes_sha"]=bytes_sha(raw_bytes)
            # Actual original public policy must produce same original verdict
            # with actual retained source receipt IDs and full store.
            for adaptive,label in (("1","active"),("0","active_v2")):
                with patch.dict(os.environ,{"KR_PB1_ENTRY_OPPORTUNITY_POLICY":"US_ALIGNED_V2","KR_PB1_ADAPTIVE_ENTRY_V3_ENABLED":adaptive}):
                    verdict=ob.evaluate_proof_for_candidate(env="practice",account_scope=ACCOUNT,code=code,now=NOW,style=x["timing_style"],setup_ok=x["setup"],trigger_ok=False,pivot=x["pivot"],order_price=float(x["quote"]["ask"]))
                assert verdict==x[label],(code,label)
        # Unrelated proof/control symbols. All source facts below are new
        # synthetic observations from actual fake original transport.
        template=prior["vectors"][0]["raw"]
        def get_rows(code,indices):return dict(rt_cd="0",output2=[raw_native(template[i],code) for i in indices])
        def run(st,indices,now,kind="adverse",body=None,reuse=None,cursor=None):
            status,receipt,out,resp=origin.read(st.code,now,body or get_rows(st.code,indices),kind,reuse=reuse,cursor=cursor)
            result=st.ingest(status,receipt,out,now)
            return result,receipt,out,resp
        # Real late raw pages latest-first, preserve actual wire ordinals.
        late=Stream("790001");r1=run(late,list(range(45,15,-1)),NOW,"late-start")
        assert r1[0]=="LATE_START_OR_GAP_UNPROVEN" and not late.records
        r2=run(late,list(range(15,-1,-1)),NOW+timedelta(seconds=1),"late-backfill",cursor="091500")
        assert r2[0]=="FORWARD_DEBT_RETAINED" and r2[2] is not None and not late.records
        late_proof=dict(receipts=[r1[1],r2[1]],parsed=[r1[2],r2[2]],actual_rows=46,status=r2[0])
        adverse.append(("late-start-two-pages",r2[0]))
        gap=Stream("790002");assert run(gap,[0],OPEN+timedelta(minutes=1,seconds=1))[0]=="FORWARD_FIRST_COMPLETION_RETAINED"
        status,*_=run(gap,[2,0],OPEN+timedelta(minutes=3,seconds=1),"gap")
        assert status=="LATE_START_OR_GAP_UNPROVEN"
        status,*_=run(gap,[2,1,0],OPEN+timedelta(minutes=3,seconds=2),"gap-late-fill")
        assert status=="FORWARD_DEBT_RETAINED" and len(gap.records)==1;adverse.append(("gap-late-fill",status))
        changed=Stream("790003");r=run(changed,[0],OPEN+timedelta(minutes=1,seconds=1));assert r[0]=="FORWARD_FIRST_COMPLETION_RETAINED"
        first=copy.deepcopy(changed.records);body=get_rows(changed.code,[1,0]);body["output2"][1]["cntg_vol"]=str(int(body["output2"][1]["cntg_vol"])+1)
        status,*_=run(changed,[1,0],OPEN+timedelta(minutes=2,seconds=1),"changed-repeat",body=body)
        assert status=="ORIGINAL_STORE_QUARANTINE" and changed.records==first
        actual=ob.load_opening_proof(env="practice",account_scope=ACCOUNT,code=changed.code,now=OPEN+timedelta(minutes=2,seconds=1))
        assert actual["source_conflicts"]==[OPEN.isoformat()];adverse.append(("changed-repeat",status))
        sibling=Stream("790024");assert run(sibling,[0],OPEN+timedelta(minutes=1,seconds=1),"healthy-sibling-after-quarantine")[0]=="FORWARD_FIRST_COMPLETION_RETAINED"
        assert run(sibling,[1,0],OPEN+timedelta(minutes=2,seconds=1),"healthy-sibling-next")[0]=="FORWARD_FIRST_COMPLETION_RETAINED" and len(sibling.records)==2
        assert changed.blocked and changed.records==first;adverse.append(("healthy-unrelated-after-quarantine","TWO_EXACT_FIRST_RECORDS"))
        reused=Stream("790004");r=run(reused,[0],OPEN+timedelta(minutes=1,seconds=1))
        first=copy.deepcopy(reused.records);status,*_=run(reused,[0],OPEN+timedelta(minutes=1,seconds=2),"reused-response",reuse=r[3])
        assert status=="REUSED_FAKE_RESPONSE_OBJECT" and reused.records==first;adverse.append(("reused-response-object",status))
        for n,kind in enumerate(("foreign-symbol","missing-symbol","wrong-date","wrong-clock","malformed-ohcl","native-reject","duplicate-minute"),start=5):
            st=Stream(f"790{n:03d}");body=get_rows(st.code,[0]);row=body["output2"][0]
            if kind=="foreign-symbol":row["stck_shrn_iscd"]="999999"
            if kind=="missing-symbol":row.pop("stck_shrn_iscd")
            if kind=="wrong-date":row["stck_bsop_date"]="20261123"
            if kind=="wrong-clock":row["stck_cntg_hour"]="999999"
            if kind=="malformed-ohcl":row.pop("stck_hgpr")
            if kind=="native-reject":body["rt_cd"]="1"
            if kind=="duplicate-minute":body["output2"].append(copy.deepcopy(row))
            status,*_=run(st,[0],OPEN+timedelta(minutes=1,seconds=1),kind,body=body)
            assert status in {"RAW_NATIVE_SCOPE_OR_SHAPE_UNPROVEN","NATIVE_CLIENT_REJECTED","RAW_NATIVE_DUPLICATE_OR_CONFLICT"} and not st.records
            adverse.append((kind,status))
        incomplete=Stream("790020");status,*_=run(incomplete,[1,0],OPEN+timedelta(minutes=1,seconds=1),"incomplete-latest")
        assert status=="FORWARD_FIRST_COMPLETION_RETAINED" and list(incomplete.records)==[OPEN.isoformat()]
        adverse.append(("incomplete-latest-not-admitted","ONLY_COMPLETED_ROW0"))
        repeated=Stream("790021");r=run(repeated,[0],OPEN+timedelta(minutes=1,seconds=1));first=copy.deepcopy(repeated.records)
        status,*_=run(repeated,[0],OPEN+timedelta(minutes=1,seconds=2),"fresh-repeat")
        assert status=="FORWARD_NO_NEW_COMPLETION" and repeated.records==first
        adverse.append(("fresh-identical-repeat",status))
        clocked=Stream("790022");assert run(clocked,[0],OPEN+timedelta(minutes=1,seconds=1))[0]=="FORWARD_FIRST_COMPLETION_RETAINED"
        status,*_=run(clocked,[0],OPEN+timedelta(minutes=1),"clock-regression")
        assert status=="SIMULATED_SOURCE_CLOCK_REGRESSION";adverse.append(("simulated-clock-regression",status))
        fenced=Stream("790023");status,*_=run(fenced,[0],OPEN+timedelta(minutes=1,seconds=1),"owner-lost")
        assert status=="SOURCE_OWNER_FENCED" and not fenced.records;adverse.append(("owner-lost-after-return",status))
        count=len(origin.calls)
        denied=origin.read(fenced.code,OPEN+timedelta(minutes=2,seconds=1),get_rows(fenced.code,[1,0]),"owner-already-retired")
        assert denied==("SOURCE_OWNER_FENCED_BEFORE_GET",None,None,None) and len(origin.calls)==count
        adverse.append(("owner-retired-before-read",denied[0]))
        # Unrelated exact original source from earlier forward roster retained.
        assert all(len(st.records)==46 and not st.blocked for st in streams.values())
        assert len(origin.calls)==len(origin.rate_calls) and len(origin.arrivals)==len(origin.calls)
        total=len(origin.calls);assert total==460+24,(total,adverse)
        new["forward_origin_kind"]="ACTUAL_ORIGINAL_FAKE_GET_RETURN_SYNTHETIC_CLOCK"
        new["forward_origin_authenticated"]=False
        FORWARD.write_text(canonical(new))
        ORIGIN.write_text(canonical(dict(cohort=COHORT,binding=BIND,baseline_hash=digest(prior),forward_hash=digest(new),symbols=witness,
            late_proof=late_proof,adverse=adverse,forward_gets=fwd_count,total_gets=total,broker_authenticated=False,order_authority=False)))
        print("KR_FORWARD_ORIGINAL_CAPTURE",canonical(dict(cohort=COHORT,forward_gets=460,total_gets=total,first_records=460,adverse=adverse,source_authenticated=False,order_authority=False,host_clock_separate=True,synthetic_market_clock=True)))
    finally:origin.close()

def verify():
    from trader.compact_core_v4.decision_events import Scope
    # Exact held #851 pure adapter inspection, not runtime integration.
    from trader.compact_core_v4.owned_native_minute_entry import IsolatedOwnedNativeMinuteEntry,NativeMinuteBatch,NativeMinuteRecord,_Symbol
    assert BASELINE.stat().st_size<=4_000_000 and FORWARD.stat().st_size<=6_000_000 and ORIGIN.stat().st_size<=30_000_000
    original=json.loads(BASELINE.read_text());new=json.loads(FORWARD.read_text());origin=json.loads(ORIGIN.read_text())
    proof_path=Path(sys.argv[5]);assert proof_path.resolve().is_relative_to(ROOT) and proof_path.stat().st_size<=20_000_000
    proof=json.loads(proof_path.read_text());assert proof["baseline_hash"]==digest(new)
    original_proofs={e["source_row"]["code"]:e for e in proof["envelopes"] if e["revision"]==1}
    assert digest(original)==origin["baseline_hash"] and digest(new)==origin["forward_hash"] and origin["binding"]==BIND
    assert not origin["broker_authenticated"] and not origin["order_authority"]
    scope=Scope("KR",ACCOUNT,DAY,EPOCH);worker=IsolatedOwnedNativeMinuteEntry.__new__(IsolatedOwnedNativeMinuteEntry)
    worker._scope=scope;worker._source=SOURCE;worker._open=OPEN;worker._close=CLOSE
    old_by={x["code"]:x for x in original["vectors"]};seen_ids=set();all_receipts=[]
    def verify_receipt(receipt,code,i):
        synthetic=OPEN+timedelta(minutes=i+1,seconds=1)
        assert receipt["binding"]==BIND and receipt["symbol"]==code and receipt["tr_id"]=="FHKST03010200" and receipt["method"]=="GET" and receipt["request_market"]=="J"
        assert receipt["native_path"]=="inquire-time-itemchartprice" and receipt["request_fields"]=={"fid_cond_mrkt_div_code":"J","fid_input_iscd":code,"fid_input_hour_1":synthetic.strftime("%H%M%S"),"fid_pw_data_incu_yn":"Y","fid_etc_cls_code":""}
        assert receipt["synthetic"] is True and receipt["broker_authenticated"] is False and receipt["order_authority"] is False and receipt["kind"]=="forward"
        assert receipt["fresh_fake_response_identity"] is True and receipt["qualified_shape"] is True and receipt["actual_http_status"]==200 and receipt["raw_body"]["rt_cd"]=="0"
        assert uuid4_hex(receipt["response_id"]) and receipt["raw_body_digest"]==digest(receipt["raw_body"])
        assert receipt["host_clock_domain"]=="CI_HOST_UTC_MONOTONIC" and receipt["simulated_clock_domain"]=="SYNTHETIC_KRX_FIXTURE" and type(receipt["host_monotonic_ns"]) is int and receipt["host_monotonic_ns"]>0
        assert type(receipt["host_receipt_utc"]) is str and receipt["host_receipt_utc"].endswith("+00:00")
        host=datetime.fromisoformat(receipt["host_receipt_utc"]);assert host.utcoffset()==timedelta(0) and host.date()!=DAY
        assert receipt["simulated_receipt_at"]==synthetic.isoformat() and receipt["cursor"]==synthetic.strftime("%H%M%S")
        native=receipt["raw_body"]["output2"];assert type(native) is list and len(native)==min(30,i+1) and all(row_shape(r,code) for r in native)
        assert [stamp(r) for r in native]==[OPEN+timedelta(minutes=j) for j in range(i,max(-1,i-30),-1)]
        assert receipt["parsed_digest"]==digest(parsed_rows(receipt["raw_body"],receipt["response_id"]))
        return native
    for x in new["vectors"]:
        code=x["code"];old=old_by[code];w=origin["symbols"][code]
        assert digest(w)==x["forward_origin_digest"] and w["binding"]==BIND and len(w["records"])==len(w["receipts"])==46
        assert w["artifact_sha"]==x["native_artifact_sha"] and w["artifact_bytes_sha"]==x["native_artifact_bytes_sha"]
        art_bytes=base64.b64decode(w["artifact_b64"],validate=True);assert bytes_sha(art_bytes)==w["artifact_bytes_sha"]
        art=json.loads(art_bytes);body={k:v for k,v in art.items() if k!="sha256"}
        assert bytes_sha(json.dumps(body,ensure_ascii=False,sort_keys=True,separators=(",",":")).encode())==art["sha256"] and art["sha256"]==w["artifact_sha"]
        assert art["bars"]==x["stored"]==old["stored"] and not art["source_conflicts"]
        assert original_proofs[code]["artifact_bytes_sha"]==w["artifact_bytes_sha"] and original_proofs[code]["artifact_b64"]==w["artifact_b64"] and original_proofs[code]["source_row"]==x
        raw_records=[]
        for i,(rec,receipt) in enumerate(zip(w["records"],w["receipts"])):
            all_receipts.append(receipt)
            native=verify_receipt(receipt,code,i)
            assert receipt["binding"]==BIND and receipt["symbol"]==code and receipt["tr_id"]=="FHKST03010200" and receipt["method"]=="GET" and receipt["request_market"]=="J"
            assert receipt["fresh_fake_response_identity"] and receipt["qualified_shape"] and receipt["actual_http_status"]==200 and receipt["raw_body"]["rt_cd"]=="0"
            rid=receipt["response_id"];assert uuid4_hex(rid) and rid not in seen_ids;seen_ids.add(rid)
            assert receipt["raw_body_digest"]==digest(receipt["raw_body"])
            native=receipt["raw_body"]["output2"];assert 1<=len(native)<=30 and all(row_shape(r,code) for r in native) and len({stamp(r) for r in native})==len(native)
            assert receipt["parsed_digest"]==digest(parsed_rows(receipt["raw_body"],rid))
            synthetic=OPEN+timedelta(minutes=i+1,seconds=1)
            assert receipt["simulated_receipt_at"]==synthetic.isoformat() and receipt["cursor"]==synthetic.strftime("%H%M%S")
            host=datetime.fromisoformat(receipt["host_receipt_utc"]);assert host.utcoffset()==timedelta(0) and host.date()!=DAY
            assert rec["sequence"]==i+1 and rec["observed_at"]==receipt["simulated_receipt_at"] and rec["wire_order"]==receipt["wire_order"] and rec["raw_index"]==0 and rec["response_id"]==rid
            assert rec["raw_row_digest"]==digest(native[0]) and rec["receipt_body_digest"]==receipt["raw_body_digest"] and rec["host_receipt_utc"]==receipt["host_receipt_utc"] and rec["host_monotonic_ns"]==receipt["host_monotonic_ns"]
            assert rec["raw"]==x["raw"][i] and rec["raw"]["_kis_http_observation_id"]==rid and rec["raw"]["timestamp"]==(OPEN+timedelta(minutes=i)).isoformat()
            assert rec["raw"]==dict(parsed_rows(receipt["raw_body"],rid)[-1],timestamp=rec["raw"]["timestamp"])
            assert exact_ohlcv(rec["raw"],old["raw"][i]) and x["fixture_metadata"][i]==dict(sequence=i+1,observed_at=rec["observed_at"])
            # Repeated prior raw rows still point at their own first actual
            # receipt record; no new occurrence overwrites original identity.
            for prior_raw in native[1:]:
                index=int((stamp(prior_raw)-OPEN).total_seconds()/60);assert 0<=index<i
                prior=w["records"][index]
                assert prior["response_id"]!=rid and all(Decimal(prior_raw[k])==Decimal(str(prior["raw"][p])) for k,p in (("stck_oprc","open"),("stck_hgpr","high"),("stck_lwpr","low"),("stck_prpr","close"),("cntg_vol","volume")))
            raw_records.append(NativeMinuteRecord(canonical(rec["raw"]),rec["sequence"],datetime.fromisoformat(rec["observed_at"]),True))
        b=NativeMinuteBatch(scope,code,SOURCE,GEN,None,tuple(raw_records),True,True)
        status,bars=worker._make_bars(_Symbol(),code,b,NOW);assert status=="NATIVE_MINUTE_VALIDATED" and len(bars)==46
        assert [x.event.sequence for x in bars]==list(range(1,47))
        assert (x["style"],x["setup"],x["active"],x["active_v2"],x["legacy"],x["live"])==(old["style"],old["setup"],old["active"],old["active_v2"],old["legacy"],old["live"])
    all_receipts.sort(key=lambda r:r["wire_order"])
    assert len(all_receipts)==len(seen_ids)==460 and [r["wire_order"] for r in all_receipts]==list(range(1,461))
    assert all(a["host_monotonic_ns"]<b["host_monotonic_ns"] and datetime.fromisoformat(a["host_receipt_utc"])<=datetime.fromisoformat(b["host_receipt_utc"]) for a,b in zip(all_receipts,all_receipts[1:]))
    # Actual late original pages with chronological sort only, preserving
    # original per-wire ordinal/observed identities; held #851 rejects.
    late=origin["late_proof"];rows=[];ordinal=0
    for receipt,parsed in zip(late["receipts"],late["parsed"]):
        native=receipt["raw_body"]["output2"];rid=receipt["response_id"];assert parsed_rows(receipt["raw_body"],rid)==parsed
        parsed_by={r["time"]:r for r in parsed}
        for n in native:
            ordinal+=1;at=stamp(n);raw=dict(parsed_by[n["stck_cntg_hour"]],timestamp=at.isoformat())
            rows.append((at,NativeMinuteRecord(canonical(raw),ordinal,datetime.fromisoformat(receipt["simulated_receipt_at"]),True)))
    assert len(rows)==46;rows.sort(key=lambda p:p[0])
    # Adversarial caller flags set True despite no qualified forward source;
    # even that cannot overcome actual immutable wire sequence mismatch.
    b=NativeMinuteBatch(scope,"790001",SOURCE,GEN,None,tuple(r for _,r in rows),True,True)
    status,bars=worker._make_bars(_Symbol(),"790001",b,NOW+timedelta(seconds=1))
    assert status in {"MINUTE_REBUILD_REQUIRED","MINUTE_SOURCE_UNVERIFIED"} and bars is None,(status,bars)
    # Independent verifier must deny even coherent re-digested metadata;
    # caller hash alone is not accepted fixture-origin evidence.
    first_code=new["vectors"][0]["code"];w=origin["symbols"][first_code];tamper=[]
    for label,fn in (("native-path",lambda r:r.update(native_path="foreign-endpoint")),("request-scope",lambda r:r["request_fields"].update(fid_input_iscd="999999")),
                   ("synthetic-marker",lambda r:r.update(synthetic=False)),("auth-marker",lambda r:r.update(broker_authenticated=True)),("order-marker",lambda r:r.update(order_authority=True)),
                   ("uuid-version",lambda r:r.update(response_id="0"*32)),("host-mono-type",lambda r:r.update(host_monotonic_ns="1")),("host-clock-domain",lambda r:r.update(host_clock_domain="SYNTHETIC_KRX_FIXTURE")),
                   ("raw-page-order",lambda r:r["raw_body"]["output2"].reverse())):
        changed=copy.deepcopy(w);receipt=changed["receipts"][1];fn(receipt)
        receipt["raw_body_digest"]=digest(receipt["raw_body"]);receipt["parsed_digest"]=digest(parsed_rows(receipt["raw_body"],receipt["response_id"]))
        coherent_digest=digest(changed);assert coherent_digest!=new["vectors"][0]["forward_origin_digest"]
        try:verify_receipt(receipt,first_code,1)
        except AssertionError:tamper.append(label)
        else:raise AssertionError("coherent receipt metadata accepted "+label)
    assert len(tamper)==9
    print("KR_FORWARD_V4_SOURCE_PURE",canonical(dict(cohort=COHORT,source_records=460,actual_851_pure_full_batches=10,late_original_raw_records=46,late_851_status=status,late_adversarial_flags_only=True,independent_coherent_tamper_denied=tamper,original_source_auth=False,queue_or_order_authority=False,adverse=origin["adverse"])))

if MODE=="capture":capture()
elif MODE=="verify":verify()
else:raise AssertionError(MODE)
