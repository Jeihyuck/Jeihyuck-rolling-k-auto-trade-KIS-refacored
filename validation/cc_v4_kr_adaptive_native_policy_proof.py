"""Validation-only KR active policy proof. No product imports this module.

Source producer uses exact prior coherent synthetic fixture output and the actual
original scoped artifact reader/store. The private verifier invokes the actual
existing original policy via its actual loader, never authorizes an order.
"""
import os,sys,json,hashlib,base64,re,copy,time,tempfile
from pathlib import Path
from datetime import datetime,date,timedelta
from zoneinfo import ZoneInfo
from decimal import Decimal
from dataclasses import dataclass
from threading import RLock
from collections import Counter

assert os.environ["GITHUB_ACTIONS"]=="true" and os.environ["DRY_RUN"]=="1" and os.environ["ALLOW_REAL_ORDER"]=="0" and os.environ["KIS_ENV"]=="practice"
MODE=sys.argv[1]; SIG=Path(sys.argv[2]); OUT=Path(sys.argv[3]); ROOT=Path(os.environ["RUNNER_TEMP"]).resolve()
assert SIG.resolve().is_relative_to(ROOT) and OUT.resolve().is_relative_to(ROOT)
KST=ZoneInfo("Asia/Seoul"); DAY=date(2026,11,24); NOW=datetime(2026,11,24,9,46,5,tzinfo=KST)
OPEN=NOW.replace(hour=9,minute=0,second=0); CLOSE=OPEN.replace(hour=15,minute=30)
SCOPE="practice:12345678:01";EPOCH="11111111-1111-4111-8111-111111111111"
COHORT=os.environ["KR_S11_SYNTHETIC_COHORT"];assert COHORT in {"A","B"}
GEN="synthetic-kr-ws";BAR_GEN="synthetic-native-local-observation";TERM=1
SOURCE="KIS_FHKST03010200";QUOTE_SOURCE="KR_WS_SHARED"
BINDING=dict(market="KR",env="practice",account=SCOPE,epoch=EPOCH,date=DAY.isoformat(),owner="synthetic-fixture-only",term=TERM,bar_generation=BAR_GEN,quote_generation=GEN,entry_start=OPEN.replace(minute=30).isoformat(),entry_end=OPEN.replace(hour=10).isoformat(),mode="ENFORCE",approved="1")
POLICIES={"V1":("LEGACY_V1","0"),"V2":("US_ALIGNED_V2","0"),"V3":("US_ALIGNED_V2","1")}
def guard(event,args):
    if event in {"socket.connect","socket.connect_ex","socket.getaddrinfo","socket.sendto","subprocess.Popen","os.system","os.exec","os.spawn","os.posix_spawn"}:raise RuntimeError("no Python transport or process")
sys.addaudithook(guard)
import requests
def no_http(*a,**k):raise AssertionError("unexpected HTTP")
requests.sessions.Session.request=no_http
from trader.kr import opening_bar_contract as ob
from trader.kr.entry_opportunity_v2 import validate_live_quote
def canonical(x):return json.dumps(x,sort_keys=True,separators=(",",":"),allow_nan=False,ensure_ascii=True)
def digest(x):return hashlib.sha256(canonical(x).encode()).hexdigest()
def byte_digest(x):return hashlib.sha256(x).hexdigest()
def aware(value):
    if type(value) is not str:raise ValueError("clock type")
    d=datetime.fromisoformat(value)
    if d.tzinfo is None or d.utcoffset() is None:raise ValueError("naive clock")
    return d
def set_policy(name):
    policy,adaptive=POLICIES[name]
    os.environ["KR_PB1_ENTRY_OPPORTUNITY_POLICY"]=policy
    os.environ["KR_PB1_ADAPTIVE_ENTRY_V3_ENABLED"]=adaptive
    os.environ["KR_PB1_ENTRY_TIMING_MODE"]="ENFORCE"
    os.environ["KR_PB1_ENTRY_TIMING_APPROVED"]="1"
def flags(name):
    p,a=POLICIES[name]
    return ob.active_entry_policy("practice")==p and os.getenv("KR_PB1_ADAPTIVE_ENTRY_V3_ENABLED")==a and os.getenv("KR_PB1_ENTRY_TIMING_MODE")=="ENFORCE" and os.getenv("KR_PB1_ENTRY_TIMING_APPROVED")=="1"
def actual_policy(x,now,name):
    set_policy(name);assert flags(name)
    d=ob.evaluate_proof_for_candidate(env="practice",account_scope=SCOPE,code=x["code"],now=now,style=x["timing_style"],setup_ok=x["setup"],trigger_ok=False,pivot=x["pivot"],order_price=float(x["quote"]["ask"]))
    q=None
    if d.get("state")=="READY_SHADOW" and d.get("entry_policy")=="US_ALIGNED_V2":
        q=validate_live_quote(code=x["code"],timing=d,quote=x["quote"],now=now,order_price=float(x["quote"]["ask"]))
    assert flags(name)
    return dict(geometry=d,quote=q)

def produce():
    original=json.loads(SIG.read_text());assert original["synthetic"] and original["cohort"]==COHORT and original["actual_candidate_producer"]
    assert len(original["vectors"])==10 and original["scope"]==SCOPE and original["epoch"]==EPOCH
    envelopes=[];manifest={}
    def capture(x,now,revision,kind,original_observation=None):
        # Actual saved source bytes; no historical provenance regenerated.
        p=ob._evidence_file("practice",SCOPE,x["code"],now)
        raw=p.read_bytes();art=ob.load_opening_proof(env="practice",account_scope=SCOPE,code=x["code"],now=now)
        assert art==json.loads(raw)
        assert art["bars"]==x["stored"],"canonical accepted rows changed"
        label=x["code"]+":"+kind
        results={name:actual_policy(x,now,name) for name in POLICIES}
        if kind=="original":
            assert results["V3"]["geometry"]==x["active"] and results["V3"]["quote"]==x["live"]
            assert results["V2"]["geometry"]==x["active_v2"]
        e=dict(synthetic=True,source_authenticated=False,operating_authority=False,order_authority=False,cohort=COHORT,label=label,binding=BINDING,
               revision=revision,now=now.isoformat(),source=SOURCE,artifact_b64=base64.b64encode(raw).decode(),artifact_bytes_sha=byte_digest(raw),
               source_row=x,correction_observation=original_observation)
        manifest[label]=dict(envelope_digest=digest(e),expected=results,artifact_sha=art["sha256"],revision=revision)
        envelopes.append(e)
        return results
    for x in original["vectors"]:
        capture(x,NOW,1,"original")
    # Exact native original correction/store negative controls, only in B
    # where there are naturally qualified positive results. Two distinct
    # symbols, preserve every original proof before mutating private fixture.
    if COHORT=="B":
        ready=[x for x in original["vectors"] if x["setup"] and x["active"]["state"]=="READY_SHADOW"]
        assert len(ready)==7
        for kind,x,idx in (("quarantine-relevant",ready[0],45),("quarantine-old-post",ready[1],30)):
            raw=copy.deepcopy(x["raw"][idx]);raw["volume"]+=1
            raw["_kis_http_observation_id"]=hashlib.sha256((x["code"]+":"+kind).encode()).hexdigest()[:32]
            observed=NOW+timedelta(seconds=1)
            saved=ob.save_opening_proof(env="practice",account_scope=SCOPE,code=x["code"],now=observed,raw_bars=[raw],vwap=None,vwap_source="UNKNOWN")
            assert raw["timestamp"] in saved["source_conflicts"]
            results=capture(x,observed,2,kind,dict(raw=raw,sequence=47,observed_at=observed.isoformat()))
            if kind=="quarantine-relevant":assert results["V3"]["geometry"]["state"]!="READY_SHADOW"
            else:assert results["V3"]["geometry"]["state"]=="READY_SHADOW"
    OUT.write_text(canonical(dict(baseline_hash=digest(original),cohort=COHORT,envelopes=envelopes)))
    OUT.with_suffix(".manifest.json").write_text(canonical(dict(baseline_hash=digest(original),cohort=COHORT,source_commit="206e2604104f1d5dd9d1e824fb200cf9ad9238f2",entries=manifest)))
    print("KR_ADAPTIVE_ORIGINAL_ENVELOPES",canonical(dict(cohort=COHORT,n=len(envelopes),baseline_hash=digest(original),actual_original_geometry=[(e["label"],manifest[e["label"]]["expected"]["V3"]["geometry"]["state"]) for e in envelopes],source_authenticated=False,order_authority=False)))

class Unavailable(Exception):pass
def need(ok,reason):
    if not ok:raise Unavailable(reason)
def unavailable(reason):
    return dict(status="NATIVE_SOURCE_PROOF_UNAVAILABLE",reason=reason,operating_authority=False,order_authority=False,source_authenticated=False)

def validate():
    from trader.compact_core_v4.decision_events import Scope,ClockSource
    from trader.compact_core_v4.native_bar_adapter import adapt_verified_bar
    from trader.compact_core_v4.native_quote_adapter import adapt_native_quote
    from trader.compact_core_v4.shared_quotes import SharedQuoteStore
    scope=Scope("KR",SCOPE,DAY,EPOCH)
    assert SIG.stat().st_size<=4_000_000 and OUT.stat().st_size<=20_000_000 and OUT.with_suffix(".manifest.json").stat().st_size<=2_000_000
    baseline=json.loads(SIG.read_text());pack=json.loads(OUT.read_text());manifest=json.loads(OUT.with_suffix(".manifest.json").read_text())
    assert digest(baseline)==pack["baseline_hash"]==manifest["baseline_hash"] and pack["cohort"]==manifest["cohort"]==COHORT
    all_env=pack["envelopes"];bylabel={e["label"]:e for e in all_env};entries=manifest["entries"]
    assert len(bylabel)==len(all_env)==len(entries)==(12 if COHORT=="B" else 10)
    original_bycode={x["code"]:x for x in baseline["vectors"]}
    private_root=ROOT/"kr-adaptive-proof-private";private_root.mkdir(exist_ok=True)

    def normalized_quote(x,sequence=1):
        return adapt_native_quote(x["quote"],scope=scope,symbol=x["code"],expected_generation=GEN,local_sequence=sequence)

    class Current:
        """Private synthetic test owner. Actual shared store, not durable or
        authenticated runtime ownership. Every test mutation uses this guard."""
        def __init__(self,e,name,expected_digest=None):
            self.guard=RLock();self.store=SharedQuoteStore();self.owner=GEN;self.term=TERM
            self.policy=name;self.revision=e["revision"];self.expected_digest=expected_digest or digest(e)
            self.raw_quote_digest=digest(e["source_row"]["quote"]);self.raw_quote_sequence=1;self.synthetic_clock_delta=timedelta(0)
            self.q=normalized_quote(e["source_row"])
            assert self.store.activate(scope,QUOTE_SOURCE,GEN,TERM)
            if self.q is not None:assert self.store.publish(self.q)
        def current(self,e,name,q,now):
            actual_digest=digest(e);raw_digest=digest(e["source_row"]["quote"])
            with self.guard:
                return (self.owner==GEN and self.term==TERM and self.policy==name and self.revision==e["revision"]
                        and self.expected_digest==actual_digest and self.raw_quote_digest==raw_digest and q is not None and self.raw_quote_sequence==q.event.sequence and self.store.read(scope,QUOTE_SOURCE,e["source_row"]["code"],now=now,
                        max_source_age=timedelta(seconds=15),max_observed_age=timedelta(seconds=15),require_two_sided=True,require_exchange_clock=True)==q)
        def final_current(self,e,name,q,now,start_mono,art,verdict,final_quote):
            # Compute all fixed operands before the current lock. Sample
            # actual elapsed time only after acquiring both current guards
            # and after the original final validator/cleanup has returned.
            actual_digest=digest(e);raw_digest=digest(e["source_row"]["quote"])
            source_stamp=aware(art["as_of"]);latest=aware(art["bars"][-1]["timestamp"])
            window_start=aware(BINDING["entry_start"]);window_end=aware(BINDING["entry_end"])
            quote_raw=e["source_row"]["quote"];book_bounds=None
            if verdict["quote"] is not None and verdict["quote"]["state"]=="READY" and "book_source" in quote_raw:
                from trader.kr.executable_quote import MAX_AGE
                book_bounds=(float(quote_raw["book_received_at"]),float(quote_raw["book_native_timestamp"]),float(quote_raw["received_at"]),MAX_AGE)
            with self.guard:
                need(self.owner==GEN and self.term==TERM and self.policy==name and self.revision==e["revision"]
                     and self.expected_digest==actual_digest and self.raw_quote_digest==raw_digest and self.raw_quote_sequence==q.event.sequence,"CURRENT_PROOF_SUPERSEDED")
                actual=self.store.read(scope,QUOTE_SOURCE,e["source_row"]["code"],now=now,max_source_age=timedelta(seconds=15),max_observed_age=timedelta(seconds=15),require_two_sided=True,require_exchange_clock=True)
                need(actual==q,"CURRENT_PROOF_SUPERSEDED")
                elapsed=time.monotonic_ns()-start_mono;need(elapsed>=0,"FINAL_CLOCK_REGRESSION")
                effective=now+timedelta(seconds=elapsed/1e9)+self.synthetic_clock_delta
                need(window_start<=effective<window_end,"FINAL_RUNTIME_ENTRY_WINDOW")
                need(timedelta(0)<=effective-source_stamp<=timedelta(seconds=180) and timedelta(0)<=effective-latest<=timedelta(seconds=180),"FINAL_SOURCE_STALE")
                need(timedelta(0)<=effective-q.event.source_at<=timedelta(seconds=15) and timedelta(0)<=effective-q.event.observed_at<=timedelta(seconds=15),"FINAL_NATIVE_QUOTE_STALE")
                if book_bounds is not None:
                    br,bn,qr,limit=book_bounds;ts=effective.timestamp()
                    # Same already-verified original book identity; only
                    # elapsed clocks need recheck after final sampling.
                    need(0<=ts-br<=limit and -1<=ts-bn<=limit+1 and 0<=ts-qr<=limit,"FINAL_NATIVE_BOOK_STALE")
                if verdict["quote"] is not None:
                    need(final_quote is not None and (final_quote["state"],final_quote["reason"])==(verdict["quote"]["state"],verdict["quote"]["reason"]),"FINAL_LIVE_QUOTE_SUPERSEDED")
        def newer_quote(self,e):
            with self.guard:
                x=copy.deepcopy(e["source_row"]);x["quote"]["ask"]+=50;x["quote"]["last"]+=50
                q=normalized_quote(x,sequence=2);assert q and self.store.publish(q)
                self.raw_quote_digest=digest(x["quote"]);self.raw_quote_sequence=2
        def newer_raw_metadata(self,e):
            with self.guard:
                x=copy.deepcopy(e["source_row"]);x["quote"].update(book_source="KIS_REST_ORDERBOOK_OUTPUT1",book_source_identity="SUPERSEDED_RAW_BOOK")
                q=normalized_quote(x);assert q==self.q and digest(x["quote"])!=self.raw_quote_digest
                self.raw_quote_digest=digest(x["quote"])
        def advance_clock(self,seconds):
            with self.guard:self.synthetic_clock_delta+=timedelta(seconds=seconds)
        def effective_now(self,now,start_mono):
            elapsed=time.monotonic_ns()-start_mono;need(elapsed>=0,"FINAL_CLOCK_REGRESSION")
            with self.guard:delta=self.synthetic_clock_delta
            return now+timedelta(seconds=elapsed/1e9)+delta
        def newer_owner(self):
            with self.guard:
                self.term+=1;self.owner="synthetic-new-generation"
                assert self.store.activate(scope,QUOTE_SOURCE,self.owner,self.term)
        def newer_source(self):
            with self.guard:self.revision+=1
        def policy_change(self):
            with self.guard:self.policy="V1" if self.policy!="V1" else "V3"

    def source_validate(e,expected,now):
        # Strict isolated input bound. No result/authority cache, no external I/O.
        need(len(canonical(e).encode())<=2_000_000,"SOURCE_ENVELOPE_SIZE")
        need(digest(e)==expected,"SOURCE_ENVELOPE_DIGEST")
        need(e.get("synthetic") is True and e.get("source_authenticated") is False and e.get("operating_authority") is False and e.get("order_authority") is False,"FIXTURE_MARKER")
        need(e["binding"]==BINDING and e["source"]==SOURCE and e["cohort"]==COHORT,"SOURCE_SCOPE")
        need(type(e["revision"]) is int and e["revision"]>=1,"SOURCE_REVISION")
        need(aware(e["now"])<=now,"SOURCE_CLOCK")
        need(aware(BINDING["entry_start"])<=now<aware(BINDING["entry_end"]),"RUNTIME_ENTRY_WINDOW")
        x=e["source_row"];code=x["code"]
        need(code in original_bycode and x["style"]==original_bycode[code]["style"] and x["timing_style"]==original_bycode[code]["timing_style"] and x["setup"] is original_bycode[code]["setup"] and x["pivot"]==original_bycode[code]["pivot"],"ORIGINAL_SETUP_SCOPE")
        need(type(e["artifact_b64"]) is str and len(e["artifact_b64"])<=1_400_000,"ARTIFACT_SIZE")
        raw=base64.b64decode(e["artifact_b64"],validate=True);need(len(raw)<=1_000_000 and byte_digest(raw)==e["artifact_bytes_sha"],"ARTIFACT_BYTES")
        art=json.loads(raw)
        allowed={"version","env","code","as_of","trade_date","source","bars","vwap","vwap_source","source_conflicts","conflict_observations","resolved_source_conflicts","sha256"}
        need(type(art) is dict and set(art)==allowed and art["source"]==SOURCE and art["env"]=="practice" and art["code"]==code and art["trade_date"]==str(DAY),"ARTIFACT_SCOPE")
        body={k:v for k,v in art.items() if k!="sha256"}
        need(byte_digest(json.dumps(body,ensure_ascii=False,sort_keys=True,separators=(",",":")).encode())==art["sha256"],"ARTIFACT_BODY_DIGEST")
        stamp=aware(art["as_of"]);need(timedelta(0)<=now-stamp<=timedelta(seconds=180),"SOURCE_STALE")
        need(art["vwap"] is None and art["vwap_source"]=="UNKNOWN","SOURCE_VWAP_UNPROVEN")
        need(type(art["bars"]) is list and 1<=len(art["bars"])<=390 and art["bars"]==x["stored"],"ORIGINAL_STORED_ROWS")
        need(type(x["raw"]) is list and type(x["fixture_metadata"]) is list and len(x["raw"])==len(x["fixture_metadata"])==len(art["bars"]),"ORIGINAL_OBSERVATION_RECEIPTS")
        accepted={};ids=set();previous_obs=None
        for raw_bar,meta in zip(x["raw"],x["fixture_metadata"]):
            need(set(meta)=={"sequence","observed_at"} and type(meta["sequence"]) is int and meta["sequence"]==len(accepted)+1,"ORIGINAL_LOCAL_SEQUENCE")
            observed=aware(meta["observed_at"])
            need(previous_obs is None or observed>previous_obs,"ORIGINAL_LOCAL_CLOCK_ORDER");previous_obs=observed
            rid=raw_bar.get("_kis_http_observation_id")
            need(type(rid) is str and re.fullmatch("[0-9a-f]{32}",rid) is not None and rid not in ids,"ORIGINAL_RESPONSE_ID");ids.add(rid)
            b=adapt_verified_bar(raw_bar,scope=scope,symbol=code,source=SOURCE,generation=BAR_GEN,local_sequence=meta["sequence"],observed_at=observed,session_open=OPEN,session_close=CLOSE,verified_native_scope=True)
            need(b is not None and observed<=stamp and b.event.source_at<=observed,"ORIGINAL_BAR_CLOCK")
            key=b.start.astimezone(KST).isoformat();need(key not in accepted,"ORIGINAL_BAR_DUPLICATE")
            accepted[key]=b
        need(list(accepted)==[r["timestamp"] for r in art["bars"]],"ORIGINAL_BAR_SET")
        for r in art["bars"]:
            b=accepted[r["timestamp"]]
            need(r["date"]==str(DAY) and r["time"]==b.start.astimezone(KST).strftime("%H%M%S"),"STORED_NATIVE_CLOCK")
            need(all(Decimal(str(r[k]))==getattr(b,k) for k in ("open","high","low","close")) and Decimal(str(r["volume"]))==Decimal(str(b.volume)),"STORED_NATIVE_OHLCV")
        latest=aware(art["bars"][-1]["timestamp"])
        need(timedelta(0)<=now-latest<=timedelta(seconds=180),"LATEST_COMPLETED_BAR_STALE")
        conflicts=art["source_conflicts"];observations=art["conflict_observations"]
        need(type(conflicts) is list and type(observations) is dict and set(conflicts)==set(observations) and art["resolved_source_conflicts"]==[],"ORIGINAL_CONFLICT_PROVENANCE")
        correction=e["correction_observation"]
        if conflicts:
            need(len(conflicts)==1 and type(correction) is dict and set(correction)=={"raw","sequence","observed_at"},"ORIGINAL_QUARANTINE_OBSERVATION")
            c=correction["raw"];co=aware(correction["observed_at"]);key=conflicts[0]
            rid=c.get("_kis_http_observation_id")
            need(type(rid) is str and re.fullmatch("[0-9a-f]{32}",rid) is not None and rid not in ids and correction["sequence"]==len(accepted)+1 and previous_obs<co<=stamp and c["timestamp"]==key,"ORIGINAL_QUARANTINE_RESPONSE")
            cleaned=ob.clean_completed_bars([c],co)
            original=ob.clean_completed_bars([r for r in art["bars"] if r["timestamp"]==key],stamp)
            o=observations[key]
            need(len(cleaned)==len(original)==1 and cleaned[0]==o["candidate"] and original[0]==o["original"] and o["counted_http_observation_ids"]==[rid] and o["stable_native_reads"]==1 and aware(o["last_observed_at"])==co,"ORIGINAL_QUARANTINE_LINK")
        else:need(correction is None,"UNBOUND_CORRECTION")
        return x,raw,art

    def evaluate(e,state,name,now,expected,hook=None,loader_hook=None,final_hook=None):
        start=time.perf_counter_ns();cpu=time.process_time_ns();start_mono=time.monotonic_ns()
        try:
            need(name in POLICIES,"POLICY_UNSUPPORTED")
            x,raw,art=source_validate(e,expected,now)
            q=normalized_quote(x);need(q is not None,"NATIVE_QUOTE_INVALID")
            need(state.current(e,name,q,now),"CURRENT_SOURCE_OWNER_QUOTE_UNPROVEN")
            # Unique private immutable copy: actual existing loader reads the
            # exact artifact. Test-only instrumentation attests returned body
            # during that actual call, not merely file bytes around it.
            with tempfile.TemporaryDirectory(dir=private_root) as private:
                old_runtime=os.environ.get("TRADER_RUNTIME_DIR")
                original_loader=ob.load_opening_proof;reads=[]
                original_env={k:os.environ.get(k) for k in ("KR_PB1_ENTRY_OPPORTUNITY_POLICY","KR_PB1_ADAPTIVE_ENTRY_V3_ENABLED","KR_PB1_ENTRY_TIMING_MODE","KR_PB1_ENTRY_TIMING_APPROVED")}
                try:
                    os.environ["TRADER_RUNTIME_DIR"]=private
                    path=ob._evidence_file("practice",SCOPE,x["code"],now);path.parent.mkdir(parents=True,exist_ok=True);path.write_bytes(raw)
                    set_policy(name);need(flags(name),"FROZEN_POLICY_UNPROVEN")
                    def verified_reader(**kw):
                        need(kw.get("env")=="practice" and kw.get("account_scope")==SCOPE and kw.get("code")==x["code"] and kw.get("now")==now,"ACTUAL_LOADER_SCOPE")
                        if loader_hook:loader_hook("before",path)
                        actual=original_loader(**kw)
                        if loader_hook:loader_hook("after",path)
                        reads.append(actual)
                        need(actual==art,"ACTUAL_LOADER_BODY")
                        return actual
                    ob.load_opening_proof=verified_reader
                    verdict=actual_policy(x,now,name)
                    need(len(reads)==1 and reads[0]==art,"ACTUAL_LOADER_READ_UNPROVEN")
                    if hook:hook(state)
                    effective=state.effective_now(now,start_mono)
                    need(flags(name) and path.read_bytes()==raw,"CURRENT_PROOF_SUPERSEDED")
                    final_quote=None
                    if verdict["quote"] is not None:
                        final_quote=validate_live_quote(code=x["code"],timing=verdict["geometry"],quote=x["quote"],now=effective,order_price=float(x["quote"]["ask"]))
                    if final_hook:final_hook(state)
                finally:
                    ob.load_opening_proof=original_loader
                    if old_runtime is None:os.environ.pop("TRADER_RUNTIME_DIR",None)
                    else:os.environ["TRADER_RUNTIME_DIR"]=old_runtime
                    for k,v in original_env.items():
                        if v is None:os.environ.pop(k,None)
                        else:os.environ[k]=v
            result=dict(status="DIAGNOSTIC_ONLY",geometry=verdict["geometry"],quote=verdict["quote"],operating_authority=False,order_authority=False,source_authenticated=False)
            state.final_current(e,name,q,now,start_mono,art,verdict,final_quote)
            return result
        except (Unavailable,ValueError,TypeError,KeyError,AttributeError,ArithmeticError,OverflowError,OSError) as exc:
            return unavailable(str(exc) if isinstance(exc,Unavailable) else "MALFORMED_SOURCE_PROOF")
        finally:
            durations.append(((time.perf_counter_ns()-start)/1e6,(time.process_time_ns()-cpu)/1e6))

    durations=[];counts=Counter();results=[]
    for e in all_env:
        label=e["label"];expected=entries[label];assert digest(e)==expected["envelope_digest"] and e["revision"]==expected["revision"]
        for name in POLICIES:
            s=Current(e,name);now=aware(e["now"])
            result=evaluate(e,s,name,now,expected["envelope_digest"])
            assert result["status"]=="DIAGNOSTIC_ONLY",(label,name,result)
            assert result["geometry"]==expected["expected"][name]["geometry"] and result["quote"]==expected["expected"][name]["quote"]
            assert not result["order_authority"] and not result["source_authenticated"] and not result["operating_authority"]
            counts[(name,e["revision"],result["geometry"]["state"])]+=1
            results.append((label,name,result["geometry"]["state"],result["geometry"].get("reason"),(result["quote"] or {}).get("state")))
    # Use a naturally qualified positive in B, a genuine WAIT/INVALID in A.
    target=next(e for e in all_env if e["revision"]==1 and (COHORT=="A" or entries[e["label"]]["expected"]["V3"]["geometry"]["state"]=="READY_SHADOW"))
    now=aware(target["now"]);expected=entries[target["label"]]["envelope_digest"];negative=[]
    def check(label,e=None,state=None,t=None,expected_digest=None,hook=None,loader_hook=None,final_hook=None):
        e=target if e is None else e;t=now if t is None else t
        if expected_digest is None:expected_digest=digest(e)
        if state is None:state=Current(e,"V3",expected_digest)
        result=evaluate(e,state,"V3",t,expected_digest,hook=hook,loader_hook=loader_hook,final_hook=final_hook)
        assert result["status"]=="NATIVE_SOURCE_PROOF_UNAVAILABLE" and not result["order_authority"],(label,result)
        negative.append((label,result["reason"]))
    def altered(fn):
        e=copy.deepcopy(target);fn(e);return e
    check("caller-changed-original-digest",altered(lambda e:e["source_row"]["fixture_metadata"].pop()),expected_digest=expected)
    check("missing-per-row-observation",altered(lambda e:e["source_row"]["fixture_metadata"].pop()))
    check("foreign-account",altered(lambda e:e["binding"].update(account="practice:99999999:01")))
    check("foreign-epoch",altered(lambda e:e["binding"].update(epoch="foreign")))
    check("foreign-symbol-quote",altered(lambda e:e["source_row"]["quote"].update(requested_symbol="999999")))
    check("foreign-quote-generation",altered(lambda e:e["source_row"]["quote"].update(shared_generation="foreign")))
    check("wrong-native-date",altered(lambda e:e["source_row"]["raw"][0].update(date="20261123")))
    check("future-observation",altered(lambda e:e["source_row"]["fixture_metadata"][0].update(observed_at=(now+timedelta(seconds=1)).isoformat())))
    check("duplicate-original-response",altered(lambda e:e["source_row"]["raw"][1].update(_kis_http_observation_id=e["source_row"]["raw"][0]["_kis_http_observation_id"])))
    check("wrong-local-sequence",altered(lambda e:e["source_row"]["fixture_metadata"][1].update(sequence=1)))
    check("crossed-quote",altered(lambda e:e["source_row"]["quote"].update(bid=e["source_row"]["quote"]["ask"]+100)))
    check("stale-quote",t=now+timedelta(seconds=20))
    check("stale-artifact",t=now+timedelta(seconds=181))
    check("outside-entry-window",t=OPEN.replace(hour=10))
    check("same-clock-new-quote-during-eval",hook=lambda state:state.newer_quote(target))
    check("same-normalized-quote-raw-book-during-eval",hook=lambda state:state.newer_raw_metadata(target))
    check("actual-near-source-quote-expiry",t=now+timedelta(seconds=13.9),hook=lambda state:time.sleep(.25))
    assert negative[-1][1]=="FINAL_NATIVE_QUOTE_STALE"
    # Real lock wait after the original final validator, not before it.
    from threading import Thread,Event
    holder=[]
    def hold_final_guard(state):
        entered=Event()
        def worker():
            with state.guard:entered.set();time.sleep(.25)
        thread=Thread(target=worker);thread.start();holder.append(thread);assert entered.wait(2)
    check("actual-final-current-guard-delay",t=now+timedelta(seconds=13.9),final_hook=hold_final_guard)
    holder[-1].join();assert negative[-1][1]=="FINAL_NATIVE_QUOTE_STALE"
    check("final-source-expiry",hook=lambda state:state.advance_clock(181))
    assert negative[-1][1]=="FINAL_SOURCE_STALE"
    check("final-entry-cutoff",hook=lambda state:state.advance_clock((OPEN.replace(hour=10)-now).total_seconds()))
    assert negative[-1][1]=="FINAL_RUNTIME_ENTRY_WINDOW"
    check("owner-new-generation-during-eval",hook=lambda state:state.newer_owner())
    check("source-revision-during-eval",hook=lambda state:state.newer_source())
    check("frozen-policy-drift-during-eval",hook=lambda state:state.policy_change())
    # True file ABA: original actual load reads different valid body between
    # unchanged surrounding bytes. Attested actual returned body must deny.
    old_bytes=base64.b64decode(target["artifact_b64"]);other=json.loads(old_bytes)
    other["vwap"]=123.;other["vwap_source"]="KIS_NATIVE_WEIGHTED_AVG";other.pop("sha256")
    other["sha256"]=byte_digest(json.dumps(other,ensure_ascii=False,sort_keys=True,separators=(",",":")).encode())
    replacement=canonical(other).encode()
    def aba(phase,path):path.write_bytes(replacement if phase=="before" else old_bytes)
    check("actual-loader-file-aba",loader_hook=aba)
    assert negative[-1]==("actual-loader-file-aba","ACTUAL_LOADER_BODY")
    assert all(reason=="CURRENT_PROOF_SUPERSEDED" for label,reason in negative if label.endswith("during-eval"))
    # Exact immutable fixture re-read with current synthetic owner vs missing
    # original provenance after restart. This is not an OS/live owner takeover.
    restart=json.loads(canonical(target));s=Current(restart,"V3")
    assert evaluate(restart,s,"V3",now,expected)["status"]=="DIAGNOSTIC_ONLY"
    check("reopen-missing-provenance",altered(lambda e:e["source_row"].pop("fixture_metadata")))
    # Same code & current native-shaped source but original live-book proof
    # contradiction: geometry may remain ready, actual live validator denies.
    if COHORT=="B":
        # Actual second original native quote validator delayed after it
        # computes. Later final current sample must deny the aged source.
        original_validator=globals()["validate_live_quote"];calls=[]
        def delayed_final_validator(**kw):
            result=original_validator(**kw);calls.append(1)
            if len(calls)==2:time.sleep(.25)
            return result
        globals()["validate_live_quote"]=delayed_final_validator
        try:check("actual-final-native-validator-delay",t=now+timedelta(seconds=13.9))
        finally:globals()["validate_live_quote"]=original_validator
        assert len(calls)==2 and negative[-1][1]=="FINAL_NATIVE_QUOTE_STALE"
        wrong_book=altered(lambda e:e["source_row"]["quote"].update(book_source="KIS_REST_ORDERBOOK_OUTPUT1",book_source_identity="WRONG"))
        r=evaluate(wrong_book,Current(wrong_book,"V3"),"V3",now,digest(wrong_book))
        assert r["status"]=="DIAGNOSTIC_ONLY" and r["geometry"]["state"]=="READY_SHADOW" and r["quote"]["state"]!="READY" and not r["order_authority"],r
        too_high=altered(lambda e:e["source_row"]["quote"].update(ask=e["source_row"]["quote"]["ask"]+1000,last=e["source_row"]["quote"]["ask"]+1000))
        r=evaluate(too_high,Current(too_high,"V3"),"V3",now,digest(too_high))
        assert r["status"]=="DIAGNOSTIC_ONLY" and r["geometry"]["state"]!="READY_SHADOW" and not r["order_authority"],r
        original_ready=entries[target["label"]]["expected"]["V3"]["geometry"]
        cap=float(original_ready["max_entry_price"])
        # Direct original live-check cap control is separate from fresh
        # recomputation above. It does not reuse geometry for authority.
        qcap=validate_live_quote(code=target["source_row"]["code"],timing=original_ready,quote=target["source_row"]["quote"],now=now,order_price=cap+50)
        assert qcap["state"]=="WAIT" and qcap["reason"]=="ORDER_PRICE_ABOVE_CONFIRMED_CAP",qcap
        negative.extend([("original-wrong-book-source","LIVE_QUOTE_DENIED"),("fresh-native-price-above-cap","GEOMETRY_DENIED"),("original-live-price-cap","ORDER_PRICE_ABOVE_CONFIRMED_CAP")])
    assert len(negative)==(29 if COHORT=="B" else 25),negative
    assert counts[("V3",1,"READY_SHADOW")]==(7 if COHORT=="B" else 0)
    assert counts[("V2",1,"READY_SHADOW")]==(3 if COHORT=="B" else 0)
    vals=[q[0] for q in durations];print("KR_ADAPTIVE_PROOF_RESULTS",canonical(dict(cohort=COHORT,baseline_hash=pack["baseline_hash"],original_vectors=10,exact_policy_comparisons=len(results),results=results,negative=negative,local_cost_ms=dict(calls=len(vals),mean=sum(vals)/len(vals),max=max(vals)),source_authenticated=False,operating_authority=False,order_authority=False)))

if MODE=="produce":produce()
elif MODE=="validate":validate()
else:raise AssertionError(MODE)
