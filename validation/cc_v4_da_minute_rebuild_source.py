"""Actual original DA source stores on newly coherent synthetic native-shaped rows.
No operating source/credentials/order. Fixture observations emulate independent
responses; timestamps and IDs explicitly synthetic, not KIS authentication.
"""
from datetime import datetime,timedelta,timezone,date
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch
from zoneinfo import ZoneInfo
from hashlib import sha256
import json,os,sys
from trader.us.entry_timing import opening_observer as us
from trader.us.entry_timing.opportunity import evaluate_price_opportunity
from trader.kr import opening_bar_contract as kr

assert all(Path(m.__file__).resolve().is_relative_to(Path(os.environ["DA_TREE"]).resolve()) for m in (us,kr))
N=int(os.environ["CC_V4_MINUTE_LOAD"]);path=Path(os.environ["CC_V4_MINUTE_WITNESS"])
root=path.parent.resolve()
assert path.resolve().is_relative_to(root) and root.is_relative_to(Path(os.environ["RUNNER_TEMP"]).resolve())
assert Path(os.environ["TRADER_RUNTIME_DIR"]).resolve().is_relative_to(root)
scope="practice:fake:01:epoch"
THRESHOLDS=dict(min_opening_bars=30,min_rr=1.5,max_stop_distance=.025,max_spread=.003,max_chase=.008)
PREP=dict(breakout_pivot_price=100.2,timing_target_reference=110)
def stamp(opening,i):return opening+timedelta(minutes=i)
def price(market,i,prior=False):
    px=Decimal(109 if market=="US" else 110) if i<30 else Decimal(100)+Decimal(i%8)/10
    return px+(Decimal(2) if prior and i==3 else Decimal(0))
def raw(market,opening,i,prior=False,response=None):
    at=stamp(opening,i);px=price(market,i,prior)
    if market=="US":return dict(xymd=at.strftime("%Y%m%d"),xhms=at.strftime("%H%M%S"),
        open=str(px),high=str(px+Decimal(".05")),low=str(px-Decimal(".1")),last=str(px),evol="100",eamt=str(px*100))
    out=dict(date=at.date().isoformat(),time=at.strftime("%H%M%S"),open=str(px),high=str(px+Decimal(".04")),
        low=str(px-Decimal(".04")),close=str(px),volume=100 if i<30 else 180)
    if response is not None:out["_kis_http_observation_id"]=response
    return out
def canonical(v):return json.dumps(v,sort_keys=True,separators=(",",":"),allow_nan=False,ensure_ascii=False)
def decision(market,opening,now,rows):
    i=int((now-opening).total_seconds()/60)-1;px=price(market,i)
    if market=="US":
        return evaluate_price_opportunity(style="ENTRY_PULLBACK",trade_date=opening.date().isoformat(),now_et=now,
            verified_bars=rows,quote=dict(last=float(px),bid=float(px-Decimal(".01")),ask=float(px+Decimal(".01")),
                source="KIS_WEBSOCKET_COLLECTOR",age_sec=0.),prep=PREP,**THRESHOLDS)
    return kr.evaluate_price_aware_entry(rows=rows,style="ENTRY_PULLBACK",now=now,vwap=99.,
        vwap_verified=True,pivot=110.,trigger_ok=True,setup_ok=True,order_price=float(px))
def scenario(market,day,symbol,kind):
    zone=ZoneInfo("America/New_York" if market=="US" else "Asia/Seoul")
    opening=datetime.combine(day,datetime.min.time(),tzinfo=zone).replace(hour=(9 if day!=date(2027,1,4) else 10),
                                                                         minute=30 if market=="US" else 0)
    day_text=day.isoformat();stages=[];seq=0;latest={}
    if market=="US":store=us.store_path(env="practice",account_scope=scope,trade_date=day_text,base=root/"us")
    def run(indices,n,response,prior=False):
        nonlocal seq
        now=stamp(opening,n)
        rows=[raw(market,opening,i,prior,response) for i in indices]
        # Fixture clock used only at the US store's local receipt timestamp.
        # Strategy evaluation and native exchange clocks remain original code.
        class FixtureReceiptClock(datetime):
            @classmethod
            def now(cls,tz=None):return now.astimezone(tz) if tz else now.replace(tzinfo=None)
        if market=="US":
            with patch.object(us,"datetime",FixtureReceiptClock):
                db=us.open_store(store)
                try:
                    changed=us.persist_bars(db,trade_date=day_text,symbol=symbol,owner="US_STANDARD",native_rows=rows,
                        now_et=now,observation_id=response,observed_epoch=now.timestamp())
                finally:db.close()
            # Actual fresh independent connection to original store.
            db=us.open_store(store)
            try:
                visible=us.load_bars(db,trade_date=day_text,symbol=symbol)
                wrong=us.load_bars(db,trade_date=(day-timedelta(days=1)).isoformat(),symbol=symbol)
                assert wrong==[] and us.load_bars(db,trade_date=day_text,symbol=symbol,owner="TQQQ_INFINITE")==[]
                conflict=db.execute("select minute_et,original_row_json,incoming_row_json,status from bar_conflicts where trade_date=? and symbol=? and owner='US_STANDARD' order by minute_et,incoming_sha256",(day_text,symbol)).fetchall()
                repair=db.execute("select minute_et,candidate_json,first_epoch,last_epoch,response_ids_json from bar_repair_candidate where trade_date=? and symbol=? and owner='US_STANDARD'",(day_text,symbol)).fetchall()
                history=db.execute("select minute_et,resolved_epoch,original_row_json,accepted_row_json,response_ids_json from bar_conflict_resolution_history where trade_date=? and symbol=? and owner='US_STANDARD'",(day_text,symbol)).fetchall()
                original_records=db.execute("select minute_et,row_json,observed_utc from verified_bars where trade_date=? and symbol=? and owner='US_STANDARD' and source='KIS_OVERSEAS_1M' order by minute_et",(day_text,symbol)).fetchall()
            finally:db.close()
            d=decision(market,opening,now,visible);proof=dict(changed=changed,conflict=conflict,repair=repair,history=history,records=original_records)
            conflict_count=sum(x[3]=="UNRESOLVED" for x in conflict)
        else:
            changed=kr.save_opening_proof(env="practice",account_scope=scope,code=symbol,now=now,raw_bars=rows,
                vwap=99.,vwap_source="KIS_NATIVE_WEIGHTED_AVG")
            proof=kr.load_opening_proof(env="practice",account_scope=scope,code=symbol,now=now)
            assert proof is not None and proof["sha256"]==changed["sha256"]
            assert kr.load_opening_proof(env="practice",account_scope=scope,code=symbol,now=now+timedelta(seconds=181)) is None
            assert kr.load_opening_proof(env="practice",account_scope=scope,code=symbol,now=now-timedelta(days=1)) is None
            visible=proof["bars"]
            conflict_count=len(proof["source_conflicts"])
            args=dict(env="practice",account_scope=scope,code=symbol,now=now,style="ENTRY_PULLBACK",
                setup_ok=True,trigger_ok=True,pivot=110.,order_price=float(price(market,n-1)))
            d=decision(market,opening,now,visible)
            # Preserve both actual original policy paths as read-only outputs;
            # default fixture V1 is not a claim about operating WSL profile.
            with patch.dict(os.environ,{"KR_PB1_ENTRY_OPPORTUNITY_POLICY":"LEGACY_V1"}):
                original_v1=kr.evaluate_proof_for_candidate(**args)
            with patch.dict(os.environ,{"KR_PB1_ENTRY_OPPORTUNITY_POLICY":"US_ALIGNED_V2"}):
                original_v2=kr.evaluate_proof_for_candidate(**args)
            proof=dict(artifact=proof,original_v1_verdict=original_v1,original_v2_verdict=original_v2)
        # Explicit fixture input observations (not synthesized from bar start).
        # Preserve original order and original response ID; new accepted
        # correction carries later observation, unchanged rows retain their
        # original metadata. DA KR store itself lacks per-row observed time/sequence.
        for i in indices:
            if latest.get(str(i),{}).get("response")==response:continue
            seq+=1
            latest[str(i)]=dict(seq=seq,observed_at=now.isoformat(),response=response,prior=prior and i==3)
        stages.append(dict(now=now.isoformat(),rows=visible,conflicts=conflict_count,proof=proof,decision=d,
                           fixture_observations=dict(latest),incoming_indices=indices,response=response))
    if kind=="gap":
        run([i for i in range(45) if i not in (3,42)],45,"a"*32)
        run([3,42,45],46,"b"*32)
        assert len(stages[0]["rows"])==43 and len(stages[1]["rows"])==46 and stages[-1]["conflicts"]==0
    elif kind=="correction":
        run(list(range(43)),43,"a"*32,prior=True)
        # Same response repeated one minute later; never counts twice.
        run([3,43],44,"b"*32);run([3,43],45,"b"*32)
        run([3,44,45],46,"c"*32);run([3,46],47,"d"*32)
        assert [s["conflicts"] for s in stages]==[0,1,1,1,0]
        if market=="US":
            assert [len(json.loads(s["proof"]["repair"][0][-1])) for s in stages[1:4]]==[1,1,2]
            assert len(stages[-1]["proof"]["history"])==1 and len(json.loads(stages[-1]["proof"]["history"][0][-1]))==3
        else:
            assert [next(iter(s["proof"]["artifact"]["conflict_observations"].values()))["stable_native_reads"] for s in stages[1:4]]==[1,1,2]
            assert stages[-1]["proof"]["artifact"]["resolved_source_conflicts"][-1]["distinct_http_responses"]==3
        assert len(stages[-1]["rows"])==47
    else:
        run(list(range(46)),46,"a"*32)
        assert len(stages[-1]["rows"])==46 and stages[-1]["conflicts"]==0
    last=stages[-1]
    return dict(market=market,day=day_text,symbol=symbol,kind=kind,opening=opening.isoformat(),
        stages=stages,final_sha256=sha256(canonical(last["rows"]).encode()).hexdigest())
items=[]
for market in ("KR","US"):
    for i in range(N):
        symbol=str(100000+i) if market=="KR" else "USR"+str(i).zfill(2)
        items.append(scenario(market,date(2026,12,24),symbol,"gap" if i==0 else "correction" if i==1 else "healthy"))
# Actual delayed KR opening clock source at Jan4 (one extra scoped fixture).
items.append(scenario("KR",date(2027,1,4),"200001","gap"))
out=dict(n=N,source_sha="206e2604104f1d5dd9d1e824fb200cf9ad9238f2",synthetic=True,account_scope=scope,items=items)
path.write_text(canonical(out),encoding="utf-8")
print("DA_NATIVE_MINUTE_REBUILD_SOURCE",dict(n=N,items=len(items),witness_sha256=sha256(path.read_bytes()).hexdigest(),
    cases=[(x["market"],x["day"],x["kind"],[(len(s["rows"]),s["conflicts"],s["decision"]["state"],s["decision"]["reason"]) for s in x["stages"]]) for x in items if x["kind"]!="healthy"],
    kr_policy_cases=[(x["day"],x["kind"],[(s["proof"]["original_v1_verdict"]["state"],s["proof"]["original_v1_verdict"]["reason"],s["proof"]["original_v2_verdict"]["state"],s["proof"]["original_v2_verdict"]["reason"]) for s in x["stages"]]) for x in items if x["market"]=="KR" and x["kind"]!="healthy"]),flush=True)
