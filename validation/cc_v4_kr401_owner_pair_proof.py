"""Validation-only two-clock pair receipt. Exact d232 native WS gate and
original lower book GET to known fake source. No product, real auth, DB, order,
shared-store publication or permission. No cache/price refresh/retry."""
import copy,hashlib,json,os,re,sys,time
from contextlib import ExitStack
from dataclasses import dataclass
from datetime import date,datetime,timedelta,timezone
from decimal import Decimal
from pathlib import Path
from threading import Event,Lock,Thread,get_ident
from types import SimpleNamespace
from unittest.mock import patch
from zoneinfo import ZoneInfo
import requests
assert os.environ["GITHUB_ACTIONS"]=="true" and os.environ["DRY_RUN"]=="1" and os.environ["ALLOW_REAL_ORDER"]=="0"
KST=ZoneInfo("Asia/Seoul");DAY=date(2026,11,26);NOW=datetime(2026,11,26,10,42,22,tzinfo=KST)
CODE="251970";SIB="005930";KODEX="122630";PATH="/uapi/domestic-stock/v1/quotations/inquire-asking-price-exp-ccn";TR="VHKST01010200"
BASE=Path(sys.argv[1]);assert BASE.resolve().is_relative_to(Path(os.environ["RUNNER_TEMP"]).resolve())
BASELINE=json.loads(BASE.read_text());assert len(BASELINE)==20
def guard(e,a):
    if e in {"socket.connect","socket.connect_ex","socket.getaddrinfo","socket.sendto","subprocess.Popen","os.system","os.exec","os.spawn","os.posix_spawn","sqlite3.connect"}:raise RuntimeError("no external transport/process/DB")
sys.addaudithook(guard)
from trader import kis_wrapper as kw
from trader.kr import executable_quote as eq
from trader.kr import entry_opportunity_v2 as ep
from trader.compact_core_v4.decision_events import Scope
from trader.compact_core_v4.native_ws_ingress import NativeWSIngress,NativeSubscription
from trader.compact_core_v4.ws_owner import WSOwner,WSPhase,ScopedWSOwner
from trader.compact_core_v4.shared_quotes import QuoteSnapshot
def canon(x):return json.dumps(x,sort_keys=True,separators=(",",":"),allow_nan=False)
def sha(x):return hashlib.sha256(x.encode()).hexdigest()
def digest(x):return sha(canon(x))
def deny(*a,**k):raise AssertionError("no live request, new auth, DB or order")
def ack(code):return canon({"header":{"tr_id":"H0STCNT0","tr_key":code},"body":{"rt_cd":"0","msg1":""}})
def frame(code=CODE,bid=0,ask=0,last=80100):
    f=[code,"104221",str(last),"2","100","0.14","79900","79900","80400","79800",str(ask),str(bid),"25","123456"]+["0"]*32
    f[33]="20261126";assert len(f)==46
    return "0|H0STCNT0|1|"+"^".join(f)
def body(**row):
    r=dict(stck_shrn_iscd=CODE,stck_bsop_date="20261126",aspr_acpt_hour="104222",bidp1="80100",askp1="80200");r.update(row)
    return dict(rt_cd="0",output1=r,output2={"antc_cnpr":"99999"})
def receipt_shape(raw,code):
    # Strict fixture origin domain, not a general live response parser.
    if type(raw) is not dict or set(raw)!={"rt_cd","output1","output2"} or raw["rt_cd"]!="0" or type(raw["output1"]) is not dict or type(raw["output2"]) is not dict:return False
    if not set(raw["output1"])<={"stck_shrn_iscd","pdno","symbol","stck_bsop_date","aspr_acpt_hour","bidp1","askp1"} or set(raw["output2"])!={"antc_cnpr"}:return False
    row=raw["output1"]
    if any(type(v) is not str or len(v)>64 for v in [*row.values(),*raw["output2"].values()]):return False
    if row.get("stck_shrn_iscd")!=code or any(row[k]!=code for k in ("pdno","symbol") if k in row):return False
    return row.get("stck_bsop_date")=="20261126" and type(row.get("aspr_acpt_hour")) is str and re.fullmatch("[0-9]{6}",row["aspr_acpt_hour"]) is not None
def exact_body(value,text):
    try:return canon(value)==text
    except (TypeError,ValueError,OverflowError,RecursionError):return False
def uuid4_hex(x):return type(x) is str and re.fullmatch("[0-9a-f]{12}4[0-9a-f]{3}[89ab][0-9a-f]{15}",x) is not None
def pristine_timing(now):return dict(state="READY_SHADOW",entry_policy="US_ALIGNED_V2",latest_bar_ts=(NOW-timedelta(seconds=142)).isoformat(),reference_price=80100,max_entry_price=80300)
class Clock:
    # Explicit synthetic KRX time anchored to actual monotonic elapsed.
    def __init__(self):self.base=time.monotonic_ns();self.offset=0.
    def sample(self):return NOW+timedelta(seconds=(time.monotonic_ns()-self.base)/1e9+self.offset)
    def advance(self,seconds):self.offset+=seconds
class Wire:
    def __init__(self,raw,*,status=200):self.body=copy.deepcopy(raw);self.headers={};self.status_code=status;self.text=canon(raw);self.url="https://fixture.invalid"+PATH
    def json(self):return copy.deepcopy(self.body)
    def raise_for_status(self):return None
@dataclass(frozen=True)
class Capture:
    response: Wire
    raw_text: str
    raw_sha: str
    request_text: str
    status: int
    receipt: datetime
    host: datetime
    mono: int
    clock_domain: str
@dataclass(frozen=True)
class Pair:
    original_quote: QuoteSnapshot
    owner: WSOwner
    book_symbol: str
    request_path: str
    request_tr: str
    request_id: str
    request_body: str
    book_raw_body: str
    book_body_sha256: str
    host_started_utc: datetime
    host_started_monotonic_ns: int
    host_receipt_utc: datetime
    host_monotonic_ns: int
    host_returned_utc: datetime
    host_returned_monotonic_ns: int
    host_clock_domain: str
    book_started: datetime
    book_received: datetime
    book_native: datetime
    book_bid: Decimal
    book_ask: Decimal
    original_quote_policy_state: str
    original_quote_policy_reason: str
    synthetic: bool=True
    order_authority: bool=False
    broker_authenticated: bool=False

class World:
    def __init__(self,*,code=CODE,bid=0,ask=0,env="practice",scope="synthetic-practice-scope",raw=None,http=200,delay=.2,budget=7.,cutoff=None):
        self.code=code;self.bound_code=code;self.env=env;self.clock=Clock();self.raw=body() if raw is None else raw;self.http=http;self.delay=delay;self.budget=budget
        self.cutoff=cutoff or NOW.replace(hour=15,minute=5,second=0)
        self.gate=ScopedWSOwner();self.scope=Scope("KR",scope,DAY,"fixture-epoch")
        self.owner=WSOwner(self.scope,"fixture-actual-local-owner","fixture-g1",1)
        self.flags=dict(phase=WSPhase.TRADE_AM,subscriber_enabled=True,native_network_allowed=True,verified_owner=True)
        assert self.gate.acquire(self.owner,**self.flags)
        self.ingress=NativeWSIngress(self.gate,self.owner,[NativeSubscription(code),NativeSubscription(SIB)] if code!=SIB else [NativeSubscription(SIB)])
        for c in {code,SIB}:assert self.ingress.record_sent(self.owner,"H0STCNT0",c) and self.ingress.ingest(self.owner,ack(c),received_at=NOW).status=="ACK"
        self.q,=self.ingress.ingest(self.owner,frame(code,bid,ask),received_at=NOW).quotes
        self.native_frame=frame(code,bid,ask);self.live=True;self.thread=get_ident();self.slot=Lock()
        self.calls=[];self.auth_attempts=0;self.reset_attempts=0;self.header_attempts=0
        self.receipts=[];self.seen_ids=set();self.pending=None;self._capture=None;self.fixed_wire=None;self.last_host=None;self.last_host_mono=None
        self.on_headers=lambda:None;self.on_return=lambda:None;self.on_capture=lambda:None;self.after_validator=lambda:None;self.before_final_guard=lambda:None
        self.api=object.__new__(kw.KisAPI);a=self.api;a.env=env;a.CANO="fixture";a.ACNT_PRDT_CD="fixture"
        a._safe_attempts=1;a._safe_max_seconds=18.;a._safe_backoff_base=1.;a._safe_backoff_cap=1.
        a._limiter=SimpleNamespace(wait=lambda *a,**k:None)
        a._rate_limit_safe_enabled=lambda:False;a._wait_for_http_gap=lambda *a,**k:None;a._wait_before_data_request=lambda *a,**k:None
        def headers(tr):
            self.header_attempts+=1;self.on_headers();return {"tr_id":tr}
        def noauth():
            self.auth_attempts+=1;raise RuntimeError("fixture refresh deny")
        def noreset():
            self.reset_attempts+=1;raise RuntimeError("fixture reset deny")
        a._headers=headers;a.refresh_token=noauth;a._reset_session=noreset;a.get_price_snapshot=deny;a.get_price_quote=deny
        a.session=SimpleNamespace(request=self.transport)
        self.client=a;self.bound_owner=self.owner;self.bound_scope=self.scope;self.bound_account=(a.CANO,a.ACNT_PRDT_CD)
    def context(self):
        stack=ExitStack()
        for fn in ("get","post"):stack.enter_context(patch.object(requests,fn,side_effect=deny))
        stack.enter_context(patch.object(requests.sessions.Session,"request",side_effect=deny))
        quota=SimpleNamespace(acquire=lambda **k:0.,set_global_cooldown=lambda *a,**k:None)
        for k,v in (("get_kis_gate",lambda:quota),("_breaker_check",lambda *a,**k:(False,None)),("_breaker_record_success",lambda *a,**k:None),("_breaker_record_temp_failure",lambda *a,**k:None)):
            stack.enter_context(patch.object(kw,k,v))
        stack.enter_context(patch.dict(os.environ,{"FORCE_HTTP":"1","DIAG_KIS_CALLS_ENABLED":"1","KR_SHARED_HTTP_BUDGET_ENABLED":"0","KR_KIS_NATIVE_HTTP_AUDIT":"0"}))
        stack.enter_context(patch.object(kw.time,"time",lambda:self.clock.sample().timestamp()))
        return stack
    def current_locked(self,code,now):
        if (not self.live or self.api is not self.client or self.api.env!="practice" or self.env!="practice" or get_ident()!=self.thread
            or self.owner is not self.bound_owner or self.scope is not self.bound_scope or (self.api.CANO,self.api.ACNT_PRDT_CD)!=self.bound_account
            or self.owner.scope is not self.scope or not self.gate.is_current(self.owner) or code!=self.code or code!=self.bound_code or code==KODEX or now.date()!=DAY or not NOW-timedelta(seconds=10)<=now<self.cutoff):return None
        return self.gate.read(self.scope,code,now=now,max_source_age=timedelta(seconds=5),max_observed_age=timedelta(seconds=5),require_two_sided=False,require_exchange_clock=True)
    def latest(self,code,now):
        with self.gate._lock:return self.current_locked(code,now)
    def stop(self):
        with self.gate._lock:self.live=False
    def push(self,*,code=None,bid=0,ask=0,last=80100,received=None):
        code=code or self.code
        q,=self.ingress.ingest(self.owner,frame(code,bid,ask,last),received_at=received or self.clock.sample()).quotes
        return q
    def transport(self,method,url,*,headers,params,timeout,**kwarg):
        assert method=="GET" and url.endswith(PATH) and headers["tr_id"]==TR
        assert params=={"fid_cond_mrkt_div_code":"J","fid_input_iscd":self.code} and timeout==(.8,1.2)
        assert self.pending is not None
        # Synthetic local source authenticates only this test callback. No
        # actual credentials or live transport. Recheck at admission.
        expected=self.pending["q"]
        if self.latest(self.code,self.clock.sample())!=expected:raise RuntimeError("fixture owner fenced before fake GET")
        resp=self.fixed_wire or Wire(self.raw,status=self.http)
        fresh=all(resp is not x for x in self.receipts);self.receipts.append(resp)
        self.calls.append((method,PATH,TR,dict(params),timeout))
        self.clock.advance(self.delay)
        # Physical fake callback (including an actual blocked source) must
        # unwind before the immutable receipt clocks are sampled.
        self.on_return()
        at=self.clock.sample();host=datetime.now(timezone.utc);mono=time.monotonic_ns()
        request=(method,PATH,TR,dict(params),timeout);raw_text=canon(resp.body)
        assert len(raw_text)<=4096 # exact finite synthetic source payload domain
        self._capture=Capture(resp,raw_text,sha(raw_text),canon(request),resp.status_code,at,host,mono,"CI_HOST_UTC_MONOTONIC")
        self.pending.update(response=resp,raw=copy.deepcopy(resp.body),receipt=at,host=host,mono=mono,fresh=fresh,raw_status=resp.status_code,
                            clock_domain="CI_HOST_UTC_MONOTONIC",request=request)
        self.on_capture() # hostile fixture mutation only; no normal work after capture
        return resp
    def read(self,*,symbol=None,order_price=80200):
        code=symbol or self.code
        if not self.slot.acquire(False):return "SOURCE_SLOT_BUSY",None
        try:
            start=self.clock.sample();wall_start=time.monotonic()
            q=self.latest(code,start)
            if q is None:return "SOURCE_UNAVAILABLE",None
            if q.has_two_sided_quote:return "NATIVE_COMPLETE",q
            if self.budget<2.5:return "BUDGET_UNAVAILABLE",None
            if len(self.receipts)>=64:return "FIXTURE_RECEIPT_CAP",None
            if q.native_cumulative_volume is None or q.native_weighted_average is None:return "PRICE_UNPROVEN",None
            if q.bid is not None and q.ask is not None:return "NATIVE_BOOK_CONTRADICTORY",None
            if q.event.scope!=self.scope or q.event.generation!=self.owner.generation or q.event.source_id!=self.owner.source_id or q.event.symbol!=code:return "SOURCE_UNAVAILABLE",None
            src=q.event.source_at.astimezone(KST)
            price=dict(source="KIS_WEBSOCKET",source_identity="KIS_WS_PARSED_SYMBOL",symbol=code,requested_symbol=code,market="KR",
                       last=float(q.last),bid=None if q.bid is None else float(q.bid),ask=None if q.ask is None else float(q.ask),
                       received_at=q.event.observed_at.timestamp(),stck_bsop_date=src.strftime("%Y%m%d"),stck_cntg_hour=src.strftime("%H%M%S"),
                       acml_vol=float(q.native_cumulative_volume),wghn_avrg_stck_prc=float(q.native_weighted_average))
            if not eq.verified_price(price,code,now=start.timestamp()):return "PRICE_UNPROVEN",None
            h=self.api._headers(kw._pick_tr("practice","ORDERBOOK")[0])
            started=self.clock.sample()
            if h!={"tr_id":TR} or self.latest(code,started)!=q or started<start or self.budget-(time.monotonic()-wall_start)<2.5:return "SOURCE_UNAVAILABLE_BEFORE_GET",None
            self.pending={"q":q};self.api._kr_stage_deadline=wall_start+self.budget
            host_started=datetime.now(timezone.utc);mono_started=time.monotonic_ns()
            try:
                response=self.api._safe_request("GET",kw.normalize_base_url(kw.API_BASE_URL)+PATH,headers=h,params={"fid_cond_mrkt_div_code":"J","fid_input_iscd":code},
                    timeout=(.8,1.2),endpoint="inquire-asking-price-exp-ccn",kr_read_attempt_cap=1)
            except (RuntimeError,kw.KisTemporaryError,kw.KisPermanentError,kw.KisAuthError,requests.RequestException):
                return "NATIVE_READ_UNAVAILABLE",None
            returned=self.clock.sample();p=self.pending;host_returned=datetime.now(timezone.utc);mono_returned=time.monotonic_ns();capture=self._capture
            if (type(capture) is not Capture or capture.response is not response or capture.status!=200 or capture.raw_sha!=sha(capture.raw_text)
                or not p.get("fresh") or p.get("response") is not response or type(response.status_code) is not int or response.status_code!=200 or p.get("raw_status")!=200
                or not exact_body(response.body,capture.raw_text) or not exact_body(p.get("raw"),capture.raw_text)):
                return "RECEIPT_IDENTITY_UNPROVEN",None
            expected_request=("GET",PATH,TR,{"fid_cond_mrkt_div_code":"J","fid_input_iscd":code},(.8,1.2))
            if p.get("request")!=expected_request or capture.request_text!=canon(expected_request):return "REQUEST_SCOPE_UNPROVEN",None
            ph=p.get("host");pm=p.get("mono")
            if (p.get("clock_domain")!="CI_HOST_UTC_MONOTONIC" or capture.clock_domain!="CI_HOST_UTC_MONOTONIC" or ph!=capture.host or pm!=capture.mono or type(ph) is not datetime or ph.tzinfo is not timezone.utc or type(pm) is not int
                or not host_started<=ph<=host_returned or not 0<mono_started<=pm<=mono_returned or mono_returned-mono_started>2_500_000_000
                or (self.last_host is not None and ph<self.last_host) or (self.last_host_mono is not None and pm<=self.last_host_mono)):
                return "HOST_RECEIPT_UNPROVEN",None
            self.last_host=ph;self.last_host_mono=pm
            rid=getattr(response,"_nullim_http_request_id",None)
            if not uuid4_hex(rid) or rid in self.seen_ids:return "RECEIPT_IDENTITY_UNPROVEN",None
            self.seen_ids.add(rid)
            receipt=capture.receipt;raw=json.loads(capture.raw_text)
            if p.get("receipt")!=receipt:return "RECEIPT_IDENTITY_UNPROVEN",None
            if not receipt_shape(raw,code):return "RAW_BOOK_UNPROVEN",None
            if not started<=receipt<=returned or (returned-started).total_seconds()>2.5 or self.latest(code,returned)!=q:return "SOURCE_OR_CLOCK_CHANGED_AFTER_GET",None
            value=eq.compose_orderbook(price,response,code=code,started=started.timestamp(),received=receipt.timestamp())
            if value is None or not eq.valid_book_supplement(value,code,now=returned.timestamp()):return "ORIGINAL_BOOK_UNPROVEN",None
            if value["last"]!=float(q.last) or value["received_at"]!=q.event.observed_at.timestamp() or value["stck_cntg_hour"]!=src.strftime("%H%M%S") or value["acml_vol"]!=float(q.native_cumulative_volume) or value["wghn_avrg_stck_prc"]!=float(q.native_weighted_average):return "PRICE_RESTAMP_DENIED",None
            if any(prev is not None and prev!=Decimal(str(value[name])) for name,prev in (("bid",q.bid),("ask",q.ask))):return "NATIVE_PRESENT_SIDE_CONTRADICTORY",None
            assessment=ep.validate_live_quote(code=code,timing=pristine_timing(returned),quote=value,now=returned,order_price=order_price)
            self.after_validator()
            # All variable validation/body hashing outside the gate. Original
            # independent clocks become immutable separate fields, never a q.
            raw_text=capture.raw_text;book_sha=capture.raw_sha;request_text=canon(expected_request[3])
            book_native=datetime.fromtimestamp(value["book_native_timestamp"],KST)
            bid=Decimal(str(value["bid"]));ask=Decimal(str(value["ask"]))
            # Recheck unchanged raw actual response, original policy under
            # current time, then post-validator and post-lock time.
            if self._capture is not capture or not exact_body(response.body,raw_text) or not exact_body(p.get("raw"),raw_text) or response is not p["response"] or getattr(response,"_nullim_http_request_id",None)!=rid:return "RECEIPT_IDENTITY_UNPROVEN",None
            validated_at=self.clock.sample()
            if validated_at<returned:return "FINAL_CLOCK_UNPROVEN",None
            final_assessment=ep.validate_live_quote(code=code,timing=pristine_timing(validated_at),quote=value,now=validated_at,order_price=order_price)
            self.before_final_guard()
            # Actual local publisher lock, no clock callback, DB or transport.
            # Latest full immutable quote equality (not is_event_current floor).
            with self.gate._lock:
                observed=self.clock.sample()
                if self.current_locked(code,observed)!=q:return "FINAL_SOURCE_UNAVAILABLE",None
                if self._capture is not capture or not exact_body(response.body,raw_text) or not exact_body(p.get("raw"),raw_text) or response.status_code!=200 or getattr(response,"_nullim_http_request_id",None)!=rid:return "RECEIPT_IDENTITY_UNPROVEN",None
                if p.get("request")!=expected_request or p.get("host")!=ph or p.get("mono")!=pm or p.get("clock_domain")!="CI_HOST_UTC_MONOTONIC":return "RECEIPT_IDENTITY_UNPROVEN",None
                effective=self.clock.sample()
                if not validated_at<=observed<=effective<self.cutoff or time.monotonic()-wall_start>self.budget:return "FINAL_CLOCK_UNPROVEN",None
                if not (timedelta(0)<=effective-q.event.source_at<=timedelta(seconds=5) and timedelta(0)<=effective-q.event.observed_at<=timedelta(seconds=5)
                     and timedelta(0)<=effective-receipt<=timedelta(seconds=5) and timedelta(seconds=-1)<=effective-book_native<=timedelta(seconds=6)
                     and timedelta(0)<=effective-(NOW-timedelta(seconds=142))<=timedelta(seconds=180)):return "FINAL_CLOCK_UNPROVEN",None
                if final_assessment["state"]=="UNKNOWN" or assessment["state"]!=final_assessment["state"] or assessment["reason"]!=final_assessment["reason"]:return "ORIGINAL_POLICY_UNPROVEN",None
                # No cache and no mutation of original SharedQuoteStore.
                return "PAIR_READ_ONLY",Pair(q,self.owner,code,PATH,TR,rid,request_text,raw_text,book_sha,host_started,mono_started,ph,pm,host_returned,mono_returned,"CI_HOST_UTC_MONOTONIC",started,receipt,book_native,bid,ask,final_assessment["state"],final_assessment["reason"])
        finally:
            self.pending=None;self._capture=None;self.slot.release()

results=[]
def run(name,world,expected,*,gets=1,auth=0,order_price=80200,post=None,expected_state=None,baseline=None):
    with world.context():
        result,proof=world.read(order_price=order_price)
        assert result==expected,(name,result,expected)
        assert len(world.calls)==gets and world.auth_attempts==auth and world.reset_attempts==0,(name,world.calls,world.auth_attempts,world.reset_attempts)
        if baseline is not None:
            assert world.native_frame==baseline["frame"] and digest(world.raw)==baseline["book_payload_sha"]
        if result=="PAIR_READ_ONLY":
            assert type(proof) is Pair and proof.original_quote is world.q and not proof.original_quote.has_two_sided_quote
            assert proof.owner is world.owner and proof.synthetic and not proof.order_authority and not proof.broker_authenticated
            assert proof.book_symbol==world.code and proof.book_bid>0 and proof.book_ask>=proof.book_bid
            assert proof.book_body_sha256==sha(proof.book_raw_body) and uuid4_hex(proof.request_id)
            assert proof.host_clock_domain=="CI_HOST_UTC_MONOTONIC" and proof.host_started_utc<=proof.host_receipt_utc<=proof.host_returned_utc and 0<proof.host_started_monotonic_ns<=proof.host_monotonic_ns<=proof.host_returned_monotonic_ns
            assert proof.book_received>proof.original_quote.event.observed_at and proof.book_native!=proof.original_quote.event.source_at
            assert proof.original_quote_policy_state==expected_state
            assert world.gate.read(world.scope,world.code,now=world.clock.sample(),max_source_age=timedelta(seconds=5),max_observed_age=timedelta(seconds=5),require_two_sided=True) is None
            assert world.gate.read(world.scope,world.code,now=world.clock.sample(),max_source_age=timedelta(seconds=5),max_observed_age=timedelta(seconds=5),require_two_sided=False) is world.q
        elif result=="NATIVE_COMPLETE":assert proof is world.q and proof.has_two_sided_quote
        else:assert proof is None
        if post:post(world,proof)
    results.append(dict(name=name,status=result,fake_gets=gets,auth_attempted=auth,policy_state=expected_state))

# Exactly same prior selected raw vectors, with original source fields retained.
for n,bid,ask in [("valid-both-missing",0,0),("valid-ask-missing",80100,0),("valid-bid-missing",0,80200)]:
    r=next(x for x in BASELINE if x["name"]==n);assert r["after"]=="READY"
    run(n,World(bid=bid,ask=ask),"PAIR_READ_ONLY",expected_state="READY",baseline=r)
run("native-complete",World(bid=80100,ask=80200),"NATIVE_COMPLETE",gets=0)
run("native-complete-zero-book-budget",World(bid=80100,ask=80200,budget=0),"NATIVE_COMPLETE",gets=0)
w=World(bid=80100,ask=80200);w.receipts=[object() for _ in range(64)];run("native-complete-synthetic-receipt-cap",w,"NATIVE_COMPLETE",gets=0)
for n,raw in [("crossed",body(bidp1="80300")),("nonfinite",body(askp1="NaN")),("missing-clock",body(aspr_acpt_hour=None)),("old-clock",body(aspr_acpt_hour="104200")),("future-clock",body(aspr_acpt_hour="104230")),("foreign-symbol",body(pdno="012750")),("foreign-day",body(stck_bsop_date="20261125")),("missing-symbol",body(stck_shrn_iscd="")),("native-reject",dict(rt_cd="1",output1=body()["output1"],output2=body()["output2"])),("non-string-clock",body(aspr_acpt_hour=104222))]:
    expected="ORIGINAL_BOOK_UNPROVEN" if n in {"crossed","nonfinite","old-clock","future-clock"} else "RAW_BOOK_UNPROVEN"
    run(n,World(raw=raw),expected)
run("spread-wait",World(raw=body(bidp1="79800")),"PAIR_READ_ONLY",expected_state="WAIT")
run("cap-wait",World(raw=body(askp1="80350")),"PAIR_READ_ONLY",expected_state="WAIT",order_price=80350)
run("present-side-contradiction",World(bid=80050),"NATIVE_PRESENT_SIDE_CONTRADICTORY")
run("slow-book",World(delay=2.6),"SOURCE_OR_CLOCK_CHANGED_AFTER_GET")
run("stale-price-return",World(delay=5.2),"SOURCE_OR_CLOCK_CHANGED_AFTER_GET")
run("budget-denied",World(budget=1.),"BUDGET_UNAVAILABLE",gets=0)
run("real-denied",World(env="real"),"SOURCE_UNAVAILABLE",gets=0)
run("kodex-denied",World(code=KODEX),"SOURCE_UNAVAILABLE",gets=0)
for status in (401,403):
    run("http-"+str(status),World(http=status),"NATIVE_READ_UNAVAILABLE",auth=1)
run("http-302",World(http=302),"RECEIPT_IDENTITY_UNPROVEN")
w=World();w.stop();run("retired-before-read",w,"SOURCE_UNAVAILABLE",gets=0)
w=World();w.on_headers=w.stop;run("retired-before-fake-get",w,"SOURCE_UNAVAILABLE_BEFORE_GET",gets=0)
w=World();bare=frame().replace("^79900^79900^","^0^79900^",1);q,=w.ingress.ingest(w.owner,bare,received_at=NOW).quotes;assert q.native_weighted_average is None;run("missing-native-vwap",w,"PRICE_UNPROVEN",gets=0)
w=World();w.on_return=w.stop;run("retired-during-read",w,"SOURCE_OR_CLOCK_CHANGED_AFTER_GET")
w=World()
def successor():
    assert w.gate.retire(w.owner,verified_disconnect=True)
    new=WSOwner(w.scope,"fixture-new-owner","fixture-g2",2);assert w.gate.acquire(new,**w.flags)
    ingress=NativeWSIngress(w.gate,new,[NativeSubscription(w.code)])
    assert ingress.record_sent(new,"H0STCNT0",w.code) and ingress.ingest(new,ack(w.code),received_at=w.clock.sample()).status=="ACK"
    q,=ingress.ingest(new,frame(w.code),received_at=w.clock.sample()).quotes
    assert q.event.generation=="fixture-g2"
w.on_return=successor;run("generation-replaced-during-read",w,"SOURCE_OR_CLOCK_CHANGED_AFTER_GET")
w=World();w.owner=WSOwner(Scope("KR","foreign-scope",DAY,"fixture-epoch"),"foreign-owner","foreign-gen",2);run("foreign-owner-before-read",w,"SOURCE_UNAVAILABLE",gets=0)
w=World();w.client=object();run("wrong-client-before-read",w,"SOURCE_UNAVAILABLE",gets=0)
w=World();sibling=w.push(code=SIB);assert sibling.event.symbol==SIB;w.code=SIB;run("wrong-selected-symbol-before-read",w,"SOURCE_UNAVAILABLE",gets=0)
w=World();w.on_return=lambda:setattr(w.api,"CANO","foreign-fixture");run("source-account-changed-during-read",w,"SOURCE_OR_CLOCK_CHANGED_AFTER_GET")
w=World();w.on_return=lambda:w.push(last=80050);run("newer-mark-during-read",w,"SOURCE_OR_CLOCK_CHANGED_AFTER_GET")
w=World();w.on_return=lambda:w.push(received=NOW);run("newer-same-mark-and-clocks-during-read",w,"SOURCE_OR_CLOCK_CHANGED_AFTER_GET")
w=World();w.on_return=lambda:w.gate.revoke_subscription(w.owner,w.code);run("ack-revoked-during-read",w,"SOURCE_OR_CLOCK_CHANGED_AFTER_GET")
w=World();w.on_return=lambda:w.clock.advance(-3);run("clock-regressed-during-read",w,"SOURCE_OR_CLOCK_CHANGED_AFTER_GET")
w=World();w.on_capture=lambda:w.pending.update(host=datetime.now(timezone.utc)-timedelta(seconds=1));run("host-clock-regressed",w,"HOST_RECEIPT_UNPROVEN")
w=World();w.on_capture=lambda:w.pending.update(mono="invalid");run("host-monotonic-malformed",w,"HOST_RECEIPT_UNPROVEN")
w=World();w.on_capture=lambda:w.pending.update(mono=1);run("host-monotonic-outside-bracket",w,"HOST_RECEIPT_UNPROVEN")
w=World();w.on_capture=lambda:w.pending.update(request=("GET",PATH,TR,{"fid_cond_mrkt_div_code":"J","fid_input_iscd":SIB},(.8,1.2)));run("request-receipt-foreign-symbol",w,"REQUEST_SCOPE_UNPROVEN")
w=World();w.on_capture=lambda:setattr(w.pending["response"],"body",body(bidp1="80000"));run("mutated-response-after-capture",w,"RECEIPT_IDENTITY_UNPROVEN")
w=World();w.after_validator=lambda:w.push(received=NOW);run("newer-same-mark-and-clocks-during-validator",w,"FINAL_SOURCE_UNAVAILABLE")
w=World();w.before_final_guard=lambda:w.clock.advance(4.1);run("late-final-guard",w,"FINAL_SOURCE_UNAVAILABLE")
w=World();w.before_final_guard=lambda:setattr(w.pending["response"],"body",body(bidp1="80000"));run("response-changed-final",w,"RECEIPT_IDENTITY_UNPROVEN")
w=World()
def coherent_change():
    w.pending["raw"]["output1"]["bidp1"]="80000"
    w.pending["response"].body["output1"]["bidp1"]="80000"
    assert w.pending["raw"]==w.pending["response"].body and w._capture.raw_text!=canon(w.pending["raw"])
w.after_validator=coherent_change;run("coherent-response-and-mutable-copy-changed-after-validator",w,"RECEIPT_IDENTITY_UNPROVEN")
w=World(cutoff=NOW+timedelta(seconds=.4));w.before_final_guard=lambda:w.clock.advance(.4);run("cutoff-final-guard",w,"FINAL_SOURCE_UNAVAILABLE")
w=World();w.before_final_guard=lambda:w.clock.advance(-.05);run("regressed-final-clock",w,"FINAL_CLOCK_UNPROVEN")
# Real elapsed time after a true original final validator and while waiting
# for the actual local publisher lock, near the exact native age boundary.
w=World(delay=.01);w.clock.advance(3.85);validator=ep.validate_live_quote;two=[0]
def slow_final(**kwargs):
    result=validator(**kwargs);two[0]+=1
    if two[0]==2:time.sleep(.21)
    return result
with patch.object(ep,"validate_live_quote",slow_final):
    run("real-final-validator-near-native-ttl",w,"FINAL_SOURCE_UNAVAILABLE")
assert two[0]==2
w=World(delay=.01);w.clock.advance(3.85);held=Event();workers=[]
def guard_wait():
    def hold():
        with w.gate._lock:held.set();time.sleep(.21)
    worker=Thread(target=hold);workers.append(worker);worker.start();assert held.wait(2)
w.before_final_guard=guard_wait;run("real-final-guard-near-native-ttl",w,"FINAL_SOURCE_UNAVAILABLE")
for worker in workers:worker.join(2);assert not worker.is_alive()
# One actual response object cannot be requalified if the original wrapper
# attaches a new UUID on second GET in the no-cache read-only prototype.
w=World();w.fixed_wire=Wire(w.raw)
def replay(world,proof):
    status,again=world.read();assert status=="RECEIPT_IDENTITY_UNPROVEN" and again is None and len(world.calls)==2
    assert getattr(world.fixed_wire,"_nullim_http_request_id")!=proof.request_id
run("reused-response-object",w,"PAIR_READ_ONLY",expected_state="READY",post=replay)
results[-1]["fake_gets"]=2
# Real blocked fake callback and independent sibling native publication/read.
ready=Event();release=Event();finished=Event();box={}
def worker():
    w=World();box["world"]=w
    def block():box["blocked_at"]=time.monotonic_ns();ready.set();assert release.wait(5)
    w.on_return=block
    try:
        with w.context():box["result"]=w.read()
    except BaseException as e:box["error"]=e
    finally:finished.set()
t=Thread(target=worker);t.start()
try:
    assert ready.wait(5) and not finished.is_set();w=box["world"]
    # No owner/publisher lock is retained across actual source callback.
    sibling=w.push(code=SIB,bid=80000,ask=80100)
    assert w.gate.read(w.scope,SIB,now=w.clock.sample(),max_source_age=timedelta(seconds=5),max_observed_age=timedelta(seconds=5),require_two_sided=True) is sibling
    assert w.read()==("SOURCE_SLOT_BUSY",None) and len(w.calls)==1 and not finished.is_set()
finally:
    time.sleep(.16);box["released_at"]=time.monotonic_ns();release.set();t.join(6)
assert not t.is_alive()
if "error" in box:raise box["error"]
assert box["result"][0]=="PAIR_READ_ONLY" and box["result"][1].original_quote is w.q and len(w.calls)==1
assert box["result"][1].host_monotonic_ns>=box["released_at"] and box["released_at"]-box["blocked_at"]>=150_000_000
results.append(dict(name="blocked-book-independent-native-sibling",status="PAIR_READ_ONLY",fake_gets=1,auth_attempted=0,sibling_native_progress=True,competing_GETs=0))
print("KR401_OWNER_PAIR "+canon(dict(cases=len(results),fake_gets=sum(x["fake_gets"] for x in results),auth_attempted=sum(x["auth_attempted"] for x in results),synthetic=True,broker_authenticated=False,order_authority=False,db=False,cache=False,store_publication=False,results=results)))
