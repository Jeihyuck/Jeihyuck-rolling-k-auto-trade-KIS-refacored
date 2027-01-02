"""Actual fake-native KR minute HTTP chronology; IDs minted by original _safe_request."""
from contextlib import ExitStack
from copy import deepcopy
from datetime import datetime,timedelta
from hashlib import sha256
import json,os,re,sys,time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from trader import kis_wrapper as kw
from trader.kr import kis_shared_http_budget as shared
from trader.kr import opening_bar_contract as ob

TARGETS=("005930","000660");DAY="20261224";ACCOUNT="practice:fake:01"
MARKET_BASE=datetime(2026,12,24,9,38,5,tzinfo=ob.KST)
OPEN=MARKET_BASE.replace(hour=9,minute=0,second=0)
START=time.monotonic()
def clock():return MARKET_BASE+timedelta(seconds=time.monotonic()-START)

def raw_row(i,correction=False):
    p=(40 if i<35 else 20+i%8)*1000
    c=p-1000 if correction else p
    return dict(stck_bsop_date=DAY,stck_cntg_hour=(OPEN+timedelta(minutes=i)).strftime("%H%M%S"),
        stck_prpr=str(c),cntg_vol=str(100 if i<30 else 180),stck_oprc=str(p),
        stck_hgpr=str(p+100),stck_lwpr=str(p-1000))

def main():
    dest=Path(os.environ["KR_MINUTE_CAPTURE"]);dest.parent.mkdir(parents=True,exist_ok=True)
    cache=dest.parent/"proof";cache.mkdir()
    calls=[];all_ids=set();captures={};checks={}
    queue=[]
    api=object.__new__(kw.KisAPI);api.env="practice";api.CANO="00000000";api.ACNT_PRDT_CD="01"
    api._safe_attempts=1;api._safe_max_seconds=18.0;api._safe_backoff_base=1.2;api._safe_backoff_cap=8.0
    api._limiter=SimpleNamespace(wait=lambda *a,**k:None)
    api._headers=lambda tr:{"tr_id":tr}
    api._rate_limit_safe_enabled=lambda:False
    api._wait_for_http_gap=lambda *a,**k:None;api._wait_before_data_request=lambda *a,**k:None
    def fake_get(method,url,**kwargs):
        assert method=="GET" and url.endswith("/uapi/domestic-stock/v1/quotations/inquire-time-itemchartprice")
        assert queue
        code,hour,rows=queue.pop(0)
        params=kwargs.get("params")
        assert params["fid_input_iscd"]==code and params["fid_input_hour_1"]==hour
        assert params["fid_cond_mrkt_div_code"]=="J"
        body={"rt_cd":"0","output2":deepcopy(rows)}
        resp=SimpleNamespace(status_code=200,text=json.dumps(body),headers={},json=lambda:deepcopy(body),raise_for_status=lambda:None)
        assert not hasattr(resp,"_nullim_http_request_id")
        calls.append(dict(code=code,hour=hour,count=len(rows),at=clock().isoformat(),mono=time.monotonic()-START))
        return resp
    api.session=SimpleNamespace(request=fake_get)
    gate=SimpleNamespace(acquire=lambda **k:0.0,set_global_cooldown=lambda *a,**k:None)
    def fetch(label,code,indices,correction=False):
        raw=[raw_row(i,correction and i==37) for i in indices]
        hour=(OPEN+timedelta(minutes=max(indices)+1)).strftime("%H%M%S")
        queue.append((code,hour,raw))
        before=len(calls)
        rows=api.get_intraday_candles_today(code,start_hhmm=hour,attempts=1)
        after=clock()
        assert len(calls)==before+1 and not queue and len(rows)==len(raw)
        ids={r.get("_kis_http_observation_id") for r in rows}
        assert len(ids)==1
        rid=ids.pop()
        assert isinstance(rid,str) and re.fullmatch("[0-9a-f]{32}",rid) and rid not in all_ids
        all_ids.add(rid)
        assert calls[-1]["code"]==code
        clean=ob.clean_completed_bars(rows,after)
        assert len(clean)==len(rows)
        timestamps={datetime.fromisoformat(b["timestamp"]).strftime("%H%M%S"):b["timestamp"] for b in clean}
        canonical=[dict(r,timestamp=timestamps[r["time"]]) for r in rows]
        captures[label]=dict(code=code,rows=rows,canonical_rows=canonical,receipt_observed_at=after.isoformat(),http_mono=calls[-1]["mono"])
        return rows
    def proof_save(code,rows):
        now=clock()
        r=ob.save_opening_proof(env="practice",account_scope=ACCOUNT,code=code,now=now,raw_bars=rows,
            vwap=19000,vwap_source="KIS_NATIVE_WEIGHTED_AVG")
        disk=ob.load_opening_proof(env="practice",account_scope=ACCOUNT,code=code,now=now,max_age_seconds=None)
        assert disk is not None
        return r,disk,now
    minute=raw_row(37)["stck_cntg_hour"]
    key=(OPEN+timedelta(minutes=37)).isoformat()
    def bar(d):
        return next(x for x in d["bars"] if x["time"]==minute)
    def conflict(label,code,rows,expected,*,resolved=False):
        r,d,now=proof_save(code,rows)
        state=d["conflict_observations"].get(key)
        if resolved:
            assert r["source_conflicts"]==[] and state is None
            h=d["resolved_source_conflicts"][-1]
            assert h["confirmed_native_reads"]==3 and h["distinct_http_responses"]==3
            assert bar(d)["close"]==24000
            checks[label]=dict(conflict=False,stable=3,close=bar(d)["close"],asof=now.isoformat(),
                first_seen=h["first_seen"],resolved_at=h["resolved_at"],resolution=h["resolution"])
        else:
            assert key in r["source_conflicts"] and key in d["source_conflicts"] and state is not None
            assert state["stable_native_reads"]==expected and bar(d)["close"]==25000
            checks[label]=dict(conflict=True,stable=state["stable_native_reads"],close=bar(d)["close"],asof=now.isoformat(),
                unverified_replay=state["unverified_native_replay"],last_counted=state["last_counted_at"])
        return now

    with ExitStack() as st:
        st.enter_context(patch.dict(os.environ,{"KIS_DATA_RETRY_MAX":"1","PB1_KIS_RATE_LIMIT_SAFE":"0","STRATEGY_MODE":"",
            "DIAG_KIS_CALLS_ENABLED":"1","FORCE_HTTP":"1","KR_PB1_OBSERVER_ONLY":"0","KR_KIS_NATIVE_HTTP_AUDIT":"1"},clear=False))
        st.enter_context(patch.object(kw,"get_kis_gate",lambda:gate))
        st.enter_context(patch.object(kw,"_breaker_check",lambda *a,**k:(False,None)))
        st.enter_context(patch.object(kw,"_breaker_record_temp_failure",lambda *a,**k:None))
        st.enter_context(patch.object(kw,"_breaker_record_success",lambda *a,**k:None))
        st.enter_context(patch.object(kw,"kis_http_allowed",lambda *a,**k:True))
        st.enter_context(patch.object(shared,"enabled",lambda *a,**k:False))
        st.enter_context(patch.object(ob,"_evidence_file",lambda env,account_scope,code,now:cache/(code+".json")))
        for code in TARGETS:
            first=fetch(code+"-initial-a",code,range(0,30))
            second=fetch(code+"-initial-b",code,range(30,38))
            r,d,now=proof_save(code,first+second)
            assert not r["source_conflicts"] and len(d["bars"])==38 and bar(d)["close"]==25000
            same=fetch(code+"-coherent",code,[37])
            r,d,now=proof_save(code,same)
            assert not r["source_conflicts"] and len(d["bars"])==38 and bar(d)["close"]==25000
            checks[code+"-coherent"]=dict(conflict=False,stable=0,close=bar(d)["close"],asof=now.isoformat())
        # True spaced original recovery and distinct-too-fast cached IDs
        # run together on real elapsed wall time. Synthetic market anchor is
        # explicit and every response has its own actual boundary ID/clock.
        pos=TARGETS[0];bad=TARGETS[1]
        a=fetch(pos+"-correction-a",pos,[37],True)
        conflict("true-initial",pos,a,1)
        bad_a=fetch(bad+"-correction-a",bad,[37],True)
        conflict("cached-initial",bad,bad_a,1)
        bad_b=fetch(bad+"-correction-b-too-fast",bad,[37],True)
        conflict("cached-fast-b",bad,bad_b,1)
        bad_c=fetch(bad+"-correction-c-too-fast",bad,[37],True)
        conflict("cached-fast-c",bad,bad_c,1)
        actual_fast_span=captures[bad+"-correction-c-too-fast"]["http_mono"]-captures[bad+"-correction-a"]["http_mono"]
        assert 0<=actual_fast_span<10
        # Same already-counted response replay does not advance the durable debt.
        time.sleep(61.1)
        conflict("same-id-replay",pos,a,1)
        # Real later completed native minute while old correction remains
        # quarantined; the existing DA persisted debt cannot evaporate.
        for code in TARGETS:
            later=fetch(code+"-next-after-conflict",code,[38])
            r,d,now=proof_save(code,later)
            assert key in r["source_conflicts"] and bar(d)["close"]==25000
            checks[code+"-next-after-conflict"]=dict(conflict=True,stable=d["conflict_observations"][key]["stable_native_reads"],close=bar(d)["close"],asof=now.isoformat())
        pos_b=fetch(pos+"-correction-b-spaced",pos,[37],True)
        conflict("true-second",pos,pos_b,2)
        before=len(calls)
        conflict("cached-replay-b-late",bad,bad_b,2)
        assert len(calls)==before
        time.sleep(61.1)
        pos_c=fetch(pos+"-correction-c-spaced",pos,[37],True)
        conflict("true-final",pos,pos_c,3,resolved=True)
        before=len(calls)
        conflict("cached-replay-c-late",bad,bad_c,3,resolved=True)
        assert len(calls)==before
        true_intervals=[captures[pos+"-correction-b-spaced"]["http_mono"]-captures[pos+"-correction-a"]["http_mono"],
            captures[pos+"-correction-c-spaced"]["http_mono"]-captures[pos+"-correction-b-spaced"]["http_mono"]]
        assert min(true_intervals)>=60
        # Preserve exact raw rows and first HTTP observation clock for V4
        # detached diagnostics; IDs are synthetic but original minted.
        envelope=dict(kind="KR_SYNTHETIC_ACTUAL_HTTP_MINUTE_CHRONOLOGY",account=ACCOUNT,day=DAY,
            captures=captures,checks=checks,actual_fast_span=actual_fast_span,true_intervals=true_intervals,
            native_fake_get_count=len(calls),distinct_actual_http_ids=len(all_ids),actual_auth=False,real_orders=0)
        dest.write_text(json.dumps(envelope,sort_keys=True,separators=(",",":")))
        print("KR_NATIVE_MINUTE_HTTP_CHRONOLOGY "+json.dumps(dict(actual_fast_span=actual_fast_span,true_intervals=true_intervals,
            actual_fake_gets=len(calls),distinct_ids=len(all_ids),same_id_debt_preserved=True,
            cached_distinct_replay_resolved=True,checks=checks,raw_sha256=sha256(dest.read_bytes()).hexdigest(),auth=False,real_orders=0),sort_keys=True))
if __name__=="__main__":main()
