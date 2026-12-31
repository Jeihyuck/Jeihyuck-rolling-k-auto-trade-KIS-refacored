"""S11 independent-source offline shadow evidence, not a release/practice gate.

Only synthetic native-shaped immutable inputs. Run exact Dual-Agent and V4
interpreters in separate detached checkouts. All comparisons are non-order;
full runtime, authenticated PREP, holdings/cash, actual practice, and timing
acceptance remain unavailable.
"""
import ast,hashlib,json,math,os,sys
from datetime import date,datetime,timedelta
from decimal import Decimal
from pathlib import Path
from copy import deepcopy
from zoneinfo import ZoneInfo

# No sockets, subprocess/exec, DB connections, broker transport or live order.
# Python bytecode writes disabled by command line. Only the outer CI shell
# writes local stdout result files to its disposable runner directory.
def guard(event,args):
    if event.startswith(("socket.","subprocess.","os.exec","os.spawn","sqlite3.connect")):
        raise RuntimeError("shadow forbidden "+event)
    if event in {"os.system","os.fork","os.posix_spawn","os.remove","os.rename","os.rmdir","os.mkdir","os.chmod","os.symlink"}:
        raise RuntimeError("shadow forbidden "+event)
    if event=="open" and len(args)>=3:
        flags=args[2]
        if isinstance(flags,int) and flags&(os.O_WRONLY|os.O_RDWR|os.O_CREAT|os.O_TRUNC|os.O_APPEND):
            raise RuntimeError("shadow filesystem mutation forbidden")
sys.addaudithook(guard)
ROOT=Path.cwd()
sys.path.insert(0,str(ROOT))

def canonical(x):
    return json.dumps(x,sort_keys=True,separators=(",",":"),ensure_ascii=True,allow_nan=False,
        default=lambda v:v.isoformat() if isinstance(v,(date,datetime)) else str(v) if isinstance(v,Decimal) else (_ for _ in ()).throw(TypeError(type(v))))
def digest(x):return hashlib.sha256(canonical(x).encode()).hexdigest()
def plain(x):return json.loads(canonical(x))

def source_file(module,path):
    assert Path(module.__file__).resolve()==(ROOT/path).resolve(),(module.__file__,path)
    return module

def v4_vectors():
    sys.path.insert(0,str(ROOT/"tests/compact_core_v4"))
    from test_entry_comparison import PairedNativeEntry
    from test_us_entry_advisory import build,PREP,THRESHOLDS
    from trader.compact_core_v4.native_bar_adapter import adapt_verified_bar
    from trader.compact_core_v4.entry_comparison import compare_us_entry
    from test_us_hard_stop_protection import fixture,original_hard_stop
    from test_us_prep_selector import rows_for,run,lock_for,CONSTRAINTS,SCOPE
    from trader.compact_core_v4.decision_events import Scope,ClockSource,DecisionEvent,EventKind,Lane,DecisionWorkset,plan_replay
    from trader.compact_core_v4.decision_payload import encode,decode
    from trader.compact_core_v4.native_quote_adapter import adapt_native_quote
    from trader.compact_core_v4.us_native_trade_clock import native_us_trade_clock
    from trader.compact_core_v4.kr_entry_advisory import evaluate_kr_entry_advisory
    from trader.compact_core_v4.us_entry_advisory import evaluate_us_entry_advisory
    from trader.compact_core_v4.us_hard_stop_protection import evaluate_us_hard_stop
    from trader.compact_core_v4.us_atr_evidence import build_us_atr_pool
    from trader.compact_core_v4.us_prep_selector import bind_selected_us_prep
    from trader.compact_core_v4.prep_workset import build_workset
    import trader.compact_core_v4.native_us_final30_quality as qnative
    import trader.us.final30_quality as qlegacy
    from trader.compact_core_v4.operational_parity import review_inventory
    source_file(qnative,"trader/compact_core_v4/native_us_final30_quality.py")
    source_file(qlegacy,"trader/us/final30_quality.py")
    vectors=[];results={}
    def add(kind,key,data,result):
        v=dict(kind=kind,key=key,data=plain(data));v["input_digest"]=digest(v)
        vectors.append(v);results[key]=plain(result)
    # Source fixtures retain exact complete native-shaped rows, no resampling.
    # Use independently specified synthetic raw exchange and receipt clocks in
    # US fixture (one second apart) through real native dual-clock adapter.
    for market in ("KR","US"):
        for n,gap in ((30,()),(38,()),(120,()),(120,(3,117)),(240,()),(365,()),(390,())):
            if market=="KR":compare,item,kwargs=PairedNativeEntry().fixture(market,n,gap)
            else:
                # Regular US fixture day, not Dec24 early-close. Pure price
                # opportunity parity is not a trading-session eligibility gate.
                item,q,now,rows=build(Scope("US","fake",date(2026,12,23),"epoch"),n,gap)
                start=datetime(2026,12,23,9,30,tzinfo=ZoneInfo("America/New_York"))
                full=[]
                for r in rows:
                    at=datetime.fromisoformat(r["time_et"])
                    full.append(adapt_verified_bar(r,scope=item.event.scope,symbol=item.event.symbol,source=item.event.source_id,
                        generation=item.event.generation,local_sequence=int((at-start).total_seconds()//60),observed_at=at+timedelta(minutes=1),
                        session_open=start,session_close=start+timedelta(minutes=390),verified_native_scope=True))
                compare=compare_us_entry
                kwargs=dict(full_bars=tuple(full),session_open=start,quote=q,now=now,prep=PREP,thresholds=THRESHOLDS,
                    verified_quote_owner=True,max_quote_age=timedelta(seconds=15))
            for style in ("ENTRY_PULLBACK","ENTRY_MOMENTUM","ENTRY_BREAKOUT"):
                args=dict(kwargs);q=args["quote"];now=args["now"];bars=args["full_bars"]
                if market=="US":
                    source=now-timedelta(seconds=1);kst=source.astimezone(ZoneInfo("Asia/Seoul"))
                    proof=native_us_trade_clock(exchange="NASDAQ",local_day=source.strftime("%Y%m%d"),local_time=source.strftime("%H%M%S"),
                        kst_day=kst.strftime("%Y%m%d"),kst_time=kst.strftime("%H%M%S"))
                    assert proof is not None
                    q=adapt_native_quote(dict(market="US",symbol=item.event.symbol,requested_symbol=item.event.symbol,
                        source_identity="KIS_WS_PARSED_SYMBOL",source="KIS_WEBSOCKET_COLLECTOR",exchange="NASDAQ",collector_generation=q.event.generation,
                        received_at=now.timestamp(),last=str(q.last),bid=str(q.bid),ask=str(q.ask),us_native_clock=proof),
                        scope=item.event.scope,symbol=item.event.symbol,expected_generation=q.event.generation,local_sequence=q.event.sequence,expected_exchange="NASDAQ")
                    assert q is not None and q.event.clock_source is ClockSource.NATIVE_EXCHANGE
                    assert (q.event.observed_at-q.event.source_at).total_seconds()==1
                    args["quote"]=q
                # Independent local S11 helper proves same original complete
                # stream; its baseline import is still local, not current DA.
                paired=compare(decode(*encode(item)),style=style,**args)
                assert paired.identical,paired.differences
                keys={k:v for k,v in args.items() if k not in ("full_bars","session_open")}
                if market=="KR":
                    full=[]
                    for b in bars:
                        at=b.start.astimezone(ZoneInfo("Asia/Seoul"))
                        full.append(dict(date=at.date().isoformat(),time=at.strftime("%H%M%S"),open=str(b.open),high=str(b.high),
                            low=str(b.low),close=str(b.close),volume=b.volume))
                    native=dict(rows=full,style=style,**{k:v for k,v in keys.items() if k not in ("quote","native_price_field")})
                    candidate=evaluate_kr_entry_advisory(item,style=style,**keys)
                else:
                    ny=ZoneInfo("America/New_York")
                    full=[dict(time_et=b.start.astimezone(ny).isoformat(),open=float(b.open),high=float(b.high),low=float(b.low),close=float(b.close),
                        volume=float(b.volume),turnover=None if b.turnover is None else float(b.turnover)) for b in bars]
                    native=dict(style=style,trade_date=item.event.scope.trading_date.isoformat(),now_et=now,verified_bars=full,
                        quote=dict(last=float(q.last),bid=float(q.bid),ask=float(q.ask),source="KIS_WEBSOCKET_COLLECTOR",
                        age_sec=(now-q.event.observed_at).total_seconds()),prep=keys["prep"],**keys["thresholds"])
                    candidate=evaluate_us_entry_advisory(item,style=style,**keys)
                key=f"{market}_ENTRY_{n}_{len(gap)}_{style}"
                add(market+"_ENTRY",key,dict(native=native,payload_digest=encode(item)[1],
                    quote_clock=q.event.clock_source.value,quote_source=q.event.source_at.isoformat(),quote_observed=q.event.observed_at.isoformat(),
                    local_pair_equal=True,full_bar_count=len(bars)),candidate)
    scope=Scope("US","fake",date(2026,12,24),"epoch")
    # Exact original native hard-stop branch, not unsafe import of whole
    # evaluate_exit routing. No order execution, side effects or account calls.
    for threshold in ("0.06","0.08"):
        for mark in (90,92,93.999999,94,94.000001,97,100,120):
            for orderable in (0,3,10):
                item,args=fixture(scope,mark,orderable,threshold)
                candidate=evaluate_us_hard_stop(item,**args)
                local=original_hard_stop(100.0,float(mark),10,orderable,float(threshold))
                result=dict(qty=candidate.sell_qty,pnl_pct=candidate.pnl_pct if candidate.sell_qty else None,
                    exit_type="hard_stop_loss" if candidate.sell_qty else None)
                assert result["qty"]==(local["qty"] if local else 0)
                add("US_HARD_EXIT",f"HARD_{threshold}_{mark}_{orderable}",dict(entry=100.,price=float(mark),quantity=10,
                    orderable=orderable,threshold=float(threshold),contract=args["position"]["entry_exit_contract"]["sha256"],
                    payload_digest=encode(item)[1]),result)
    # Actual candidate authority is a separate lock/workset projection; do
    # not equate native Final30 quality with real BUY authorization.
    for label,n,good,mode in (("valid8",8,8,"normal"),("valid20",20,20,"normal"),("valid21",21,21,"normal"),
            ("valid30",30,30,"normal"),("zero30",30,29,"normal"),("negative30",30,30,"negative"),
            ("bad_status30",30,30,"status"),("missing30",30,30,"missing"),
            ("mixed211",211,21,"normal"),("risk_off30",30,30,"risk_off"),("duplicate30",30,30,"duplicate")):
        _,rows=rows_for(n,good)
        if mode=="negative":rows[-1]["atr_pct"]=-.01
        elif mode=="status":rows[-1]["atr_status"]="INCOMPLETE_COMPLETED_SESSIONS"
        elif mode=="missing":rows[-1].pop("atr_pct")
        elif mode=="duplicate":rows[-1]["symbol"]=rows[0]["symbol"]
        for i,r in enumerate(rows):r["rank_final30"]=i+1
        # Direct current-source quality is defined for the supplied ranked
        # roster; 211 is a source pool, not a valid Final30 roster.
        if n<=30:
            raw=deepcopy(rows)
            qargs=dict(required_rows=n,source="S11_SHADOW_IDENTICAL",practice_degraded=True)
            new=qnative.verify_us_final30_scored_rows(deepcopy(raw),**qargs)
            legacy=qlegacy.verify_us_final30_scored_rows(deepcopy(raw),required_rows=n,source="S11_SHADOW_IDENTICAL")
            add("FINAL30_QUALITY",label+"_raw",dict(rows=raw,args=qargs),new)
            results[label+"_legacy_diagnostic"]=dict(ok=legacy["ok"],errors=legacy["errors"])
        before=digest(rows)
        try:
            pool=build_us_atr_pool(SCOPE,[dict(symbol=r["symbol"],atr_pct=r.get("atr_pct"),atr_status=r["atr_status"]) for r in rows],
                source_digest="a"*64,verified_source=True)
            risk=CONSTRAINTS|dict(market_regime="RISK_OFF",allow_new_buy=False) if mode=="risk_off" else CONSTRAINTS
            roster=run(pool,rows,constraints=risk)
            lock=bind_selected_us_prep(pool,roster,lock_for(roster)).entry_lock
            work=build_workset(scope=SCOPE,pb1_holdings=frozenset({"TMO"}),infinite_holdings=frozenset({"TQQQ"}),
                verified_position_ownership=True,prep=lock)
            authority=dict(final=len(roster.final_symbols),eligible_atr=roster.atr_valid_candidate_count,
                candidate_quality=roster.candidate_quality_ok,observation=len(lock.hot+lock.warm),entries=len(work.workset.entry_candidates),
                held=len(work.workset.pb1_holdings),dedicated=len(work.workset.infinite_holdings),prep_state=work.prep_state)
            qargs=dict(required_rows=len(roster.final30_scored),source="S11_SHADOW_IDENTICAL",practice_degraded=roster.cluster_contract["cluster_contract_ok"])
            final=list(roster.final30_scored)
            selected_quality=qnative.verify_us_final30_scored_rows(deepcopy(final),**qargs)
            add("FINAL30_QUALITY",label+"_selected",dict(rows=final,args=qargs),selected_quality)
        except ValueError:
            authority=dict(final=0,eligible_atr=0,candidate_quality=False,observation=0,entries=0,held=None,dedicated=None,prep_state="INPUT_REJECTED")
        assert digest(rows)==before
        results[label+"_candidate_authority"]=authority
    assert results["valid8_candidate_authority"]["entries"]==0
    assert results["valid20_candidate_authority"]["entries"]==8
    assert results["valid30_candidate_authority"]["entries"]==8
    assert results["risk_off30_candidate_authority"]["entries"]==0
    assert results["mixed211_candidate_authority"]["eligible_atr"]==21
    assert results["duplicate30_candidate_authority"]["entries"]==0
    # Existing finite event router is not an executed parity or practice runner.
    now=datetime(2026,12,24,15,tzinfo=ZoneInfo("UTC"))
    work=DecisionWorkset(scope,frozenset({"TMO"}),frozenset({"TQQQ"}),frozenset({"A","B"}),frozenset({"A"}))
    events=tuple(DecisionEvent(scope,s,k,"synthetic", "g",i,now,now) for i,(s,k) in enumerate(
        (("TMO",EventKind.QUOTE),("TQQQ",EventKind.QUOTE),("A",EventKind.MINUTE_COMPLETED),("B",EventKind.MINUTE_COMPLETED))))
    replay=plan_replay(events,work)
    assert (len(replay.pb1_protection),len(replay.infinite_protection),len(replay.entry_evaluation))==(1,1,1)
    inventory=json.loads((ROOT/"docs/compact_core_v4/dual_agent_pr_inventory.json").read_text())
    snap=inventory["snapshot"]
    inv=review_inventory(inventory,expected_source_sha=snap["source_sha"],expected_merged_pr_ids=snap["source_pr_ids"])
    changed=False
    try:review_inventory(inventory,expected_source_sha="206e2604104f1d5dd9d1e824fb200cf9ad9238f2",expected_merged_pr_ids=snap["source_pr_ids"])
    except ValueError:changed=True
    assert changed and not inv.coverage_ready
    return dict(vectors=vectors,results=results,input_digest=digest(vectors),gate=dict(
        approved_inventory_source=snap["source_sha"],inventory_rows=inv.source_pr_count,inventory_outstanding=len(inv.outstanding_prs),
        independent_current_source_rejected=True,only_route_wakeups=True,practice_evidence=False,s11_complete=False,s12_ready=False,order_calls=0))


def da_vectors(v4):
    import trader.kr.opening_bar_contract as kr
    import trader.us.entry_timing.opportunity as us
    import trader.us.final30_quality as quality
    from trader.us.pb1.protective_stop_threshold import hard_stop_reached
    import trader.us.pb1.protective_stop_threshold as threshold
    source_file(kr,"trader/kr/opening_bar_contract.py")
    source_file(us,"trader/us/entry_timing/opportunity.py")
    source_file(quality,"trader/us/final30_quality.py")
    source_file(threshold,"trader/us/pb1/protective_stop_threshold.py")
    p=ROOT/"trader/us/pb1/us_exit_engine.py"
    f=next(n for n in ast.parse(p.read_text()).body if isinstance(n,ast.FunctionDef) and n.name=="evaluate_exit")
    branch=next(n for n in f.body if isinstance(n,ast.If) and isinstance(n.test,ast.Call) and
        isinstance(n.test.func,ast.Name) and n.test.func.id=="hard_stop_reached" and ast.unparse(n.test)=="hard_stop_reached(pnl_pct, cfg['hard_stop'])")
    pnl=next(n for n in f.body if isinstance(n,ast.Assign) and any(isinstance(t,ast.Name) and t.id=="pnl_pct" for t in n.targets))
    clamp=next(n for n in ast.walk(f) if isinstance(n,ast.Assign) and ast.unparse(n)=="exit_qty = min(raw_qty, orderable_qty)")
    fn=ast.parse("def original(): pass").body[0];fn.body=[clamp,ast.parse("qty = exit_qty").body[0],pnl,branch,ast.Return(value=ast.Constant(None))]
    code=compile(ast.fix_missing_locations(ast.Module(body=[fn],type_ignores=[])),str(p),"exec")
    result={}
    assert digest(v4["vectors"])==v4["input_digest"]
    for vector in v4["vectors"]:
        assert digest({k:v for k,v in vector.items() if k!="input_digest"})==vector["input_digest"]
        x=deepcopy(vector["data"]);kind=vector["kind"]
        if kind=="KR_ENTRY":
            args=x["native"];args["now"]=datetime.fromisoformat(args["now"])
            value=kr.evaluate_price_aware_entry(**args)
        elif kind=="US_ENTRY":
            args=x["native"];args["now_et"]=datetime.fromisoformat(args["now_et"])
            value=us.evaluate_price_opportunity(**args)
        elif kind=="US_HARD_EXIT":
            ep,px,qty,orderable,hard=x["entry"],x["price"],x["quantity"],x["orderable"],x["threshold"]
            g=dict(entry_price=ep,current_price=px,raw_qty=qty,orderable_qty=orderable,cfg={"hard_stop":hard},hard_stop_reached=hard_stop_reached,
                _emit_exit=lambda **kw:kw,symbol="TMO",exchange="NASDAQ",EXIT_HARD_STOP_LOSS="hard_stop_loss",
                unrealized_pnl_usd=(px-ep)*orderable,now=None,max_price=ep)
            exec(code,g)
            old=g["original"]() if orderable>0 else None
            value=dict(qty=old["qty"] if old else 0,pnl_pct=old["pnl_pct"] if old else None,exit_type=old["exit_type"] if old else None)
        elif kind=="FINAL30_QUALITY":
            value=quality.verify_us_final30_scored_rows(deepcopy(x["rows"]),**x["args"])
        else:raise AssertionError(kind)
        result[vector["key"]]=plain(value)
    return dict(input_digest=v4["input_digest"],results=result,order_calls=0,independent_current_source=True,
        hard_exit_is_exact_ast_branch_not_whole_engine=True)


def report(approved,validated,da):
    assert approved["input_digest"]==validated["input_digest"]==da["input_digest"]
    assert approved["vectors"]==validated["vectors"]
    assert approved["results"]==validated["results"],"validated/adopted selected-path behavior drift"
    assert not approved["gate"]["s11_complete"] and not validated["gate"]["s12_ready"]
    groups={};diff=[]
    for v in approved["vectors"]:
        key=v["key"];kind=v["kind"];a=approved["results"][key];b=da["results"][key]
        g=groups.setdefault(kind,dict(count=0,matched=0,mismatched=0))
        g["count"]+=1
        if a==b:g["matched"]+=1
        else:
            g["mismatched"]+=1
            diff.append(dict(key=key,input_digest=v["input_digest"],fields=sorted(k for k in a.keys()|b.keys() if a.get(k)!=b.get(k)),
                v4_state=a.get("state",a.get("ok",a.get("qty"))),da_state=b.get("state",b.get("ok",b.get("qty")))))
    authority={k:v for k,v in approved["results"].items() if k.endswith("_candidate_authority")}
    legacy={k:v for k,v in approved["results"].items() if k.endswith("_legacy_diagnostic")}
    selected_legacy={k:v["ok"] for k,v in legacy.items()}
    print("V4_S11_INDEPENDENT_SHADOW="+canonical(dict(input_digest=approved["input_digest"],groups=groups,differences=diff,
        candidate_authority=authority,legacy_quality_diagnostic_only=selected_legacy,approved_validated_equal=True,gate=approved["gate"],
        synthetic_native_shaped_only=True,actual_practice=False,order_calls=0,not_full_strategy_or_runtime=True)))
    # This is a diagnostic baseline. Differences are intentionally reported,
    # not masked as equality nor made into automatic practice acceptance.
    assert groups and sum(g["count"] for g in groups.values())==len(approved["vectors"])


if __name__=="__main__":
    arm=sys.argv[1]
    if arm=="v4":print(canonical(v4_vectors()))
    elif arm=="da":print(canonical(da_vectors(json.loads(Path(sys.argv[2]).read_text()))))
    elif arm=="report":report(*(json.loads(Path(p).read_text()) for p in sys.argv[2:5]))
    else:raise AssertionError(arm)
