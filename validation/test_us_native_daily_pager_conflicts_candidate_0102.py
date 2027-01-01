"""Exact prewarm candidate controls, default history preserved; all source I/O fake/local."""
from pathlib import Path
# Reuse exact source fixture definitions, never execute its old-result assertions.
p=Path(__file__).with_name("test_us_native_daily_pager_conflicts_0102.py")
exec(compile(p.read_text().split("artifact={}")[0],str(p),"exec"))
ARM=sys.argv[1]
FIXED=ARM.startswith("fixed")
assert ARM in ("old_da","fixed_da","old_v4","fixed_v4")
def extra_pages(case):
    if case in ("clean","coherent_overlap","conflict_overlap","coherent_same_page","conflict_same_page"):
        return pages(case)
    first,second=pages("clean")
    if case in ("alias_coherent","alias_conflict","earlier_malformed"):
        dupe=row(79)
        if case=="alias_coherent":dupe.update(date=days[79].isoformat(),stck_bsop_date=days[79].strftime("%Y%m%d"),bas_dt=days[79].isoformat(),trad_dvsn="01")
        if case=="alias_conflict":dupe.update(date=days[78].isoformat())
        if case=="earlier_malformed":
            first[0]["high"]="bad"
        first.insert(1,dupe)
    elif case=="partial_duplicate":
        first[:0]=[dict(row(79),xymd="20261105"),dict(row(79,changed=True),xymd="20261105")]
    elif case=="outside_retained":
        d=days[0]-timedelta(days=1)
        while not is_us_trading_day(d):d-=timedelta(days=1)
        older=d.strftime("%Y%m%d")
        second.extend([dict(row(0),xymd=older),dict(row(0,changed=True),xymd=older)])
    elif case=="cap480":
        return [[row(i) for i in range(79-j*8,71-j*8,-1) for _ in range(10)] for j in range(6)]
    else:raise AssertionError(case)
    return [first,second]
class CandidateSource(Source):
    def __init__(self,case,symbols=SYMBOLS):
        super().__init__("clean")
        self.symbols=tuple(symbols);self.pages={s:extra_pages(case if s=="REGN" or s.startswith("B") else "clean") for s in symbols}
        self.expected_bymd={}
        def history(symbol,exchange,**kw):
            expected=dict(as_of_date=days[-1].strftime("%Y%m%d"),required_bars=80,max_pages=6)
            if FIXED:expected["atr_decision_date"]=DAY
            assert kw==expected
            try:
                result=self.raw_history(symbol,exchange,**kw)
                assert self.a.last_daily_pages==len(self.pages[symbol])
                self.histories[symbol]=copy.deepcopy(result)
                return result
            except Exception as exc:
                self.histories[symbol]=type(exc).__name__
                raise
        self.a.get_us_daily_price_history=history
        def balance(*,force_refresh):
            assert force_refresh is True;self.balance_calls.append(1)
            return dict(balance_complete=True,balance_authoritative=True,output1=[
                dict(ovrs_pdno=s,ovrs_excg_cd="NYSE" if s=="PG" else "NASD",ovrs_cblc_qty="5") for s in symbols]+[
                dict(ovrs_pdno="TQQQ",ovrs_excg_cd="NASD",ovrs_cblc_qty="9")])
        self.a.get_us_balance=balance
    def transport(self,url,*,headers,params,timeout,**kw):
        assert url=="https://fixture.invalid/uapi/overseas-price/v1/quotations/dailyprice"
        symbol=params["SYMB"];assert symbol in self.symbols
        index=sum(x["symbol"]==symbol for x in self.calls)
        assert index<len(self.pages[symbol])
        bymd=self.expected_bymd.get(symbol,days[-1].strftime("%Y%m%d"))
        expected=dict(AUTH="",EXCD="NYS" if symbol=="PG" else "NAS",SYMB=symbol,GUBN="0",BYMD=bymd,MODP="0")
        assert headers=={"tr_id":"HHDFS76240000"} and params==expected and timeout>0
        body=dict(rt_cd="0",output2=self.pages[symbol][index])
        visible=body["output2"][:80]
        earliest=min(datetime.strptime(x["xymd"],"%Y%m%d").date() for x in visible)
        self.expected_bymd[symbol]=(earliest-timedelta(days=1)).strftime("%Y%m%d")
        self.calls.append(dict(symbol=symbol,index=index,raw=copy.deepcopy(body["output2"]),params=copy.deepcopy(params),sha=digest(body)))
        return Response(body)
def producer_run(origin,root,*,offline_control=True):
    output=StringIO()
    with patch.object(requests,"get",side_effect=origin.transport),patch.object(requests,"post",side_effect=deny),patch.object(requests.Session,"request",side_effect=deny):
        if offline_control:
            try:origin.a.get_us_daily_price("REGN","NASDAQ")
            except RuntimeError as exc:assert "OFFLINE_BLOCK" in str(exc)
            else:raise AssertionError("offline guard")
            assert not origin.calls
            origin.a._offline=False
        with patch.object(kmod,"kis_http_block_enabled",return_value=False),patch.object(kmod,"KisUSClient",side_effect=lambda env:origin.a if env=="practice" else deny()),patch.object(cache,"_ROOT",root),patch.object(cache,"datetime",FixedClock),patch.object(sys,"argv",["prewarm","--trade-date",DAY,"--confirm-practice-readonly"]),redirect_stdout(output):
            assert producer.main()==0
    result=json.loads(output.getvalue().splitlines()[-1])
    assert result["checked"]==len(origin.symbols) and result["orders_submitted"]==result["cancels_submitted"]==0 and origin.balance_calls==[1]
    assert len(origin.calls)==sum(len(x) for x in origin.pages.values())
    return result
def filename(root,s):return root/"runtime"/"us-v3-atr"/DAY/(s+".json")
def read_result(root,s):
    path=filename(root,s)
    if not path.exists():return None
    e=json.loads(path.read_text());loaded=cache.load_verified_kis_daily_cache(symbol=s,decision_date=DAY,root=root,now=NOW)
    assert e["bars"]==loaded and loaded
    return e
if len(sys.argv)>3 and sys.argv[3]=="cost":
    # Single source/whole prewarm window; actual fsync and original fake GET.
    # All setup is outside measured boundary; no operating Tick/network claim.
    import time
    n=int(sys.argv[4]);slot=int(sys.argv[5]);mode=sys.argv[6]
    assert n in (5,10,15) and mode in ("clean","coherent_overlap")
    symbols=tuple("B"+str(i).zfill(2) for i in range(n))
    origin=CandidateSource(mode,symbols)
    with tempfile.TemporaryDirectory() as tmp:
        root=Path(tmp);m=time.perf_counter_ns();cpu=time.process_time_ns()
        result=producer_run(origin,root,offline_control=False)
        elapsed=(time.perf_counter_ns()-m)/1e6;cp=(time.process_time_ns()-cpu)/1e6
        assert result["verified"]==n and len(origin.calls)==2*n
        envelopes=[read_result(root,s) for s in symbols]
        assert all(len(e["bars"])==80 for e in envelopes)
        print("ATR_PAGER_COST "+canon(dict(arm=ARM,n=n,slot=slot,mode=mode,whole_ms=elapsed,cpu_ms=cp,
            fake_get=len(origin.calls),cache_count=n,result_sha=digest(envelopes),auth=False,orders=0)),flush=True)
    sys.exit(0)
cases=("clean","coherent_overlap","conflict_overlap","coherent_same_page","conflict_same_page",
       "alias_coherent","alias_conflict","earlier_malformed","partial_duplicate","outside_retained","cap480")
failures=("conflict_overlap","conflict_same_page","alias_conflict","earlier_malformed")
artifact={}
for case in cases:
    with tempfile.TemporaryDirectory() as tmp:
        root=Path(tmp);origin=CandidateSource(case)
        result=producer_run(origin,root)
        bad=FIXED and case in failures
        assert result["verified"]==(1 if bad else 2)
        assert result["status"]==("COMPLETE_WITH_QUARANTINE" if bad else "COMPLETE")
        sibling=read_result(root,"PG");target=read_result(root,"REGN")
        assert sibling and len(sibling["bars"])==80
        assert (target is None)==bad
        if target:
            count=79 if case=="partial_duplicate" else 48 if case=="cap480" else 80
            assert len(target["bars"])==count,(case,len(target["bars"]))
            actual=expected_chandelier(target["bars"]);assert actual["valid"]
            if case=="cap480":assert len(origin.histories["REGN"])==(480 if FIXED else 48)
        else:actual=None
        if bad:
            if case=="alias_conflict":assert origin.histories["REGN"]=="KisUSClientError"
            else:assert isinstance(origin.histories["REGN"],list) and len(origin.histories["REGN"])==81
        if case in ("clean","coherent_overlap","coherent_same_page","alias_coherent","outside_retained"):
            assert expected_chandelier(target["bars"])["atr14"]==2
        artifact[case]=dict(PG=sibling,REGN=target)
        print("ATR_PAGER_SOURCE "+canon(dict(arm=ARM,case=case,verified=result["verified"],fake_get=len(origin.calls),
             target_rows=None if target is None else len(target["bars"]),atr=None if actual is None else actual["atr14"],
             target_visible=len(origin.histories["REGN"]) if isinstance(origin.histories["REGN"],list) else 0,auth=False,orders=0)),flush=True)
# Original default general daily history remains byte-equivalent even when the
# raw conflict is present; the new safety behavior is reserved to ATR prewarm.
with tempfile.TemporaryDirectory() as tmp:
    origin=CandidateSource("conflict_overlap")
    with patch.object(requests,"get",side_effect=origin.transport),patch.object(requests,"post",side_effect=deny),patch.object(requests.Session,"request",side_effect=deny),patch.object(kmod,"kis_http_block_enabled",return_value=False):
        out=origin.raw_history("REGN","NASDAQ",as_of_date=days[-1].strftime("%Y%m%d"),required_bars=80,max_pages=6)
        assert len(out)==80 and len(origin.calls)==2 and out[40]==row(40,changed=True)
        if FIXED:
            before=len(origin.calls)
            for delta in (dict(required_bars=79),dict(max_pages=7),dict(stop_at_date=DAY),dict(as_of_date="20261103")):
                kw=dict(as_of_date=days[-1].strftime("%Y%m%d"),required_bars=80,max_pages=6,atr_decision_date=DAY);kw.update(delta)
                try:origin.raw_history("REGN","NASDAQ",**kw)
                except kmod.KisUSClientError as exc:assert "ATR_DUPLICATE_SCOPE" in str(exc)
                else:raise AssertionError("unbounded opt-in")
            assert len(origin.calls)==before
    print("ATR_PAGER_DEFAULT "+canon(dict(arm=ARM,rows=len(out),fake_get=len(origin.calls),sha=digest(out),auth=False,orders=0)),flush=True)
# Failed fresh source publication never modifies a previous independently valid
# same-day cache; the original loader accepts it (explicit remaining policy).
with tempfile.TemporaryDirectory() as tmp:
    root=Path(tmp);good=CandidateSource("clean");producer_run(good,root)
    t=filename(root,"REGN");before=t.read_bytes();prior=read_result(root,"REGN")
    bad=CandidateSource("conflict_overlap");result=producer_run(bad,root)
    after=t.read_bytes();now=read_result(root,"REGN")
    assert (after==before)==FIXED
    assert (now==prior)==FIXED
    assert result["verified"]==(1 if FIXED else 2)
    print("ATR_PAGER_PRIOR_CACHE "+canon(dict(arm=ARM,prior_unchanged=after==before,loader_accepts=bool(now),fresh_verified=result["verified"],fake_get=len(good.calls)+len(bad.calls),auth=False,orders=0)),flush=True)
Path(sys.argv[2]).write_text(canon(artifact),encoding="utf-8")
