"""Validation-only exact original DA native fake HTTP correction while old KR BUY callback is active."""
from contextlib import ExitStack
from datetime import datetime,timedelta,timezone
from hashlib import sha256
import json,os,re,time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch
from trader import kis_wrapper as kw
from trader.kr import kis_shared_http_budget as shared,opening_bar_contract as ob
from trader.account_state import get_account_key
SYMBOLS=("005930","005931","005932","005933","005934","005935","005936","005937")
DAY="20261224";ACCOUNT="practice:00000000:01"
OPEN=datetime(2026,12,24,9,0,tzinfo=ob.KST)
def native_row(i,correction=False):
    p=40 if i<30 else 20+i%8
    c=p-1 if correction else p
    return dict(stck_bsop_date=DAY,stck_cntg_hour=(OPEN+timedelta(minutes=i)).strftime("%H%M%S"),
        stck_prpr=str(c),cntg_vol=str(100 if i<30 else 180),stck_oprc=str(p),
        stck_hgpr=str(p+.1),stck_lwpr=str(p-1))
def canonical(v):return json.dumps(v,sort_keys=True,separators=(",",":"),allow_nan=False)
def main():
    a=object.__new__(kw.KisAPI);a.env="practice";a.CANO="00000000";a.ACNT_PRDT_CD="01"
    assert get_account_key(env="practice",kis=a)==get_account_key(env="practice")==ACCOUNT
    a._safe_attempts=1;a._safe_max_seconds=18.;a._safe_backoff_base=1.2;a._safe_backoff_cap=8.
    a._limiter=SimpleNamespace(wait=lambda *x,**k:None);a._headers=lambda tr:{"tr_id":tr}
    a._rate_limit_safe_enabled=lambda:False;a._wait_for_http_gap=lambda *x,**k:None;a._wait_before_data_request=lambda *x,**k:None
    phase_base=OPEN+timedelta(minutes=38,seconds=5);phase_start=time.monotonic()
    def clock():return phase_base+timedelta(seconds=time.monotonic()-phase_start)
    queue=[];bound=[];ids=set();caps={s:{} for s in SYMBOLS}
    def fake(method,url,**kwarg):
        assert method=="GET" and url.endswith("/uapi/domestic-stock/v1/quotations/inquire-time-itemchartprice")
        code,hour,rows=queue.pop(0);p=kwarg["params"]
        assert p==dict(fid_input_iscd=code,fid_input_hour_1=hour,fid_cond_mrkt_div_code="J",fid_pw_data_incu_yn="Y",fid_etc_cls_code="")
        assert kwarg["headers"]["tr_id"]=="FHKST03010200"
        body=canonical(dict(rt_cd="0",output2=rows));b=body.encode("utf-8")
        response=SimpleNamespace(status_code=200,text=body,content=b,headers={},json=lambda:json.loads(b),raise_for_status=lambda:None)
        assert not hasattr(response,"_nullim_http_request_id")
        # Actual fake transport boundary separately from synthetic market time.
        bound.append(dict(code=code,hour=hour,params=dict(p),tr_id=kwarg["headers"]["tr_id"],endpoint="/uapi/domestic-stock/v1/quotations/inquire-time-itemchartprice",raw_body=body,raw_sha256=sha256(b).hexdigest(),
            actual_monotonic_ns=time.monotonic_ns(),host_return_utc=datetime.now(timezone.utc).isoformat(),
            market_boundary_at=clock().isoformat(),response=response))
        return response
    a.session=SimpleNamespace(request=fake)
    gate=SimpleNamespace(acquire=lambda **k:0.0,set_global_cooldown=lambda *a,**k:None)
    def fetch(label,symbol,indices,correction=False):
        hour=clock().strftime("%H%M%S");native=[native_row(i,correction and i==37) for i in indices]
        queue.append((symbol,hour,native));count=len(bound)
        original=a.get_intraday_candles_today(symbol,start_hhmm=hour,attempts=1)
        observation=clock();assert len(bound)==count+1 and not queue and len(original)==len(native)
        witness=bound[-1];response=witness.pop("response")
        assert witness["raw_sha256"]==sha256(response.content).hexdigest() and json.loads(response.content)["output2"]==native
        row_ids={r["_kis_http_observation_id"] for r in original};assert len(row_ids)==1
        rid=row_ids.pop();assert re.fullmatch("[0-9a-f]{32}",rid) and rid not in ids and response._nullim_http_request_id==rid
        ids.add(rid)
        clean=ob.clean_completed_bars(original,observation);assert len(clean)==len(original)
        stamps={datetime.fromisoformat(x["timestamp"]).strftime("%H%M%S"):x["timestamp"] for x in clean}
        rows=[dict(r,timestamp=stamps[r["time"]]) for r in original]
        assert len(rows)==len(native) and all(r["date"]==DAY for r in rows)
        assert all(datetime.fromisoformat(r["timestamp"])+timedelta(minutes=1)<=datetime.fromisoformat(witness["market_boundary_at"]) for r in rows)
        caps[symbol][label]=dict(**witness,id=rid,original_observed_at=observation.isoformat(),source_ordinal=count+1,
            original_parser_rows=original,canonical_rows=rows)
    with ExitStack() as st:
        st.enter_context(patch.dict(os.environ,{"KIS_DATA_RETRY_MAX":"1","PB1_KIS_RATE_LIMIT_SAFE":"0","STRATEGY_MODE":"",
            "DIAG_KIS_CALLS_ENABLED":"1","FORCE_HTTP":"1","KR_PB1_OBSERVER_ONLY":"0","KR_KIS_NATIVE_HTTP_AUDIT":"1"},clear=False))
        for k,f in (("get_kis_gate",lambda:gate),("_breaker_check",lambda *a,**k:(False,None)),
            ("_breaker_record_temp_failure",lambda *a,**k:None),("_breaker_record_success",lambda *a,**k:None),
            ("kis_http_allowed",lambda *a,**k:True)):st.enter_context(patch.object(kw,k,f))
        st.enter_context(patch.object(shared,"enabled",lambda *a,**k:False))
        for s in SYMBOLS:
            fetch("initial-a",s,range(30));fetch("initial-b",s,range(30,38))
        # Physical elapsed 6.2s, one continuous synthetic KST clock from
        # the initial source. Original source observations are never restamped.
        time.sleep(6.2)
        fetch("correction",SYMBOLS[0],[37],correction=True)
    assert len(bound)==len(ids)==17
    target_initial=caps[SYMBOLS[0]]["initial-b"]
    correction=caps[SYMBOLS[0]]["correction"]
    assert correction["id"]!=target_initial["id"] and correction["actual_monotonic_ns"]-target_initial["actual_monotonic_ns"]>=6_000_000_000
    assert correction["canonical_rows"][0]["close"]==24.0 and target_initial["canonical_rows"][-1]["close"]==25.0
    assert all(a["actual_monotonic_ns"]<b["actual_monotonic_ns"] for a,b in zip(bound,bound[1:]))
    out=dict(kind="EXACT_ORIGINAL_DA_FAKE_KR_SOURCE_DEBT_BASELINE_V1",actual_broker_auth=False,orders=0,session_clock="CONTINUOUS_SYNTHETIC_KST_ANCHORED_MONOTONIC",
        account=ACCOUNT,epoch="epoch",day=DAY,source="KIS_FHKST03010200",generation="fixture-actual-kr-source-debt",symbols=SYMBOLS,
        captures=caps,native_gets=len(bound),distinct_ids=len(ids))
    path=Path(os.environ["KR_SOURCE_DEBT_CAPTURE"]);path.write_text(canonical(out))
    print("KR_SOURCE_DEBT_CAPTURE "+canonical(dict(native_gets=len(bound),ids=len(ids),symbols=8,actual_correction_interval=(correction["actual_monotonic_ns"]-target_initial["actual_monotonic_ns"])/1e9,raw_body_sha256=sha256(path.read_bytes()).hexdigest(),auth=False)))
if __name__=="__main__":main()
