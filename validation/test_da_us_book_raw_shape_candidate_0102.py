"""Exact DA source certificate candidate validation; fake HTTP only, no recovery/DB/POST."""
from copy import deepcopy
from datetime import datetime,timezone
from hashlib import sha256
from contextlib import ExitStack
from unittest.mock import patch
from time import perf_counter_ns,process_time_ns
import importlib.util,sys,os,json,random,statistics,math
import requests
import pytest
from trader.us.execution import kis_us_client as clientmod
from trader.us.data_provider import USDataProvider
from trader.us.execution.fills import get_fills_today
from trader.us.execution.historical_tp_resolution import assess,digest,EVIDENCE
from tests.us.test_us_historical_tp_completion_20261119 import candidate,witnesses,SCOPE,DAY
import trader.account_state as accounts
MISSING="__MISSING__"

def order(symbol="HCA",number="0000047288",day=DAY):
    return dict(odno=number,pdno=symbol,ovrs_excg_cd="NASD",sll_buy_dvsn_cd="01",
        ft_ord_qty="1",ft_ccld_qty="1",nccs_qty="0",ft_ccld_unpr3="102.50",ord_dt=day.replace("-",""),ord_tmd="233500")

class Response:
    def __init__(self,body,cont):self._body=body;self.headers={"tr_cont":cont};self.status_code=200
    def json(self):return deepcopy(self._body)
    def raise_for_status(self):pass

class Wire:
    """Known synthetic account and body, actual original client/provider methods."""
    def __init__(self,outputs,mod=clientmod,bad_cont=False):
        self.outputs=outputs;self.mod=mod;self.bad_cont=bad_cont;self.calls=[];self.context=ExitStack()
        c=self.client=object.__new__(mod.KisUSClient);c._offline=False;c._env="practice";c.env="practice"
        c._cano="fixture-cano";c._acnt_prdt_cd="01";c._base_url="https://synthetic.invalid"
        c._build_headers=lambda tr:{"tr_id":tr};c._request_budget=lambda:2.;c._apply_rate_limit=lambda *a,**k:None
        c._stage_max_attempts=1;c.stats={}
        c._last_us_fills_query_evidence={"complete":True,"query_id":"prior-unrelated"}
    def __enter__(self):
        with pytest.raises(RuntimeError,match="OFFLINE_BLOCK"):self.client.get_us_fills_today(DAY)
        self.client._offline=False
        def deny(*a,**k):raise AssertionError("non-fixture call denied")
        self.context.enter_context(patch.object(clientmod,"kis_http_block_enabled",return_value=False))
        if self.mod is not clientmod:self.context.enter_context(patch.object(self.mod,"kis_http_block_enabled",return_value=False))
        self.context.enter_context(patch.object(requests,"get",side_effect=self.fake_get))
        self.context.enter_context(patch.object(requests,"post",side_effect=deny))
        self.context.enter_context(patch.object(requests.Session,"request",side_effect=deny))
        self.context.enter_context(patch.object(accounts,"get_account_key",return_value="synthetic-account-fixture"))
        self.provider=USDataProvider(offline=False,env="practice");self.provider._client=self.client
        assert not self.provider._offline
        return self
    def __exit__(self,*args):return self.context.__exit__(*args)
    def fake_get(self,url,*,headers,params,timeout):
        assert url=="https://synthetic.invalid/uapi/overseas-stock/v1/trading/inquire-ccnl"
        assert headers["tr_id"]=="VTTS3035R" and timeout==2.
        assert params["PDNO"]==params["OVRS_EXCG_CD"]=="" and params["SLL_BUY_DVSN"]==params["CCLD_NCCS_DVSN"]=="00"
        assert params["ORD_STRT_DT"]=="20261104" and params["ORD_END_DT"]=="20261105"
        ix=len(self.calls)%len(self.outputs)
        if ix:
            assert headers["tr_cont"]=="N" and params["CTX_AREA_NK200"]==params["CTX_AREA_FK200"]=="NEXT"+str(ix)
        else:
            assert params["CTX_AREA_NK200"]==params["CTX_AREA_FK200"]=="" and "tr_cont" not in headers
        cont="D" if ix==len(self.outputs)-1 else "M"
        if self.bad_cont and ix==len(self.outputs)-1:cont="?"
        cursor="" if cont=="D" else "NEXT"+str(ix+1)
        body=dict(rt_cd="0",ctx_area_nk200=cursor,ctx_area_fk200=cursor)
        output=self.outputs[ix]
        if output!=MISSING:body["output"]=output
        self.calls.append((cont,params["CTX_AREA_NK200"]))
        return Response(body,cont)
    def query(self):
        q=self.client._last_us_fills_query_evidence
        assert isinstance(q,dict) and q["query_id"]!="prior-unrelated"
        return q
    def prove(self,snap):
        assert snap["status"]=="OK" and snap["rows_sha256"]==digest(snap["rows"])
        assert snap["scope"]["account_id"]==sha256(b"synthetic-account-fixture").hexdigest() and "broker_account_no" not in snap["scope"]
        scope=SCOPE|dict(account_id=snap["scope"]["account_id"],raw_account="synthetic-account-fixture")
        return assess(candidate(),snap,witnesses(),scope,now=datetime.fromisoformat(snap["observed_at"]))

BAD=[("missing",MISSING),("null",None),("false",False),("zero",0),("empty-string",""),
    ("empty-dict",{}),("mixed-nondict",[None,False,7,"unknown raw record"]),
    ("mixed-valid-and-nondict",[order("PG","29"),None]),("truthy-string","unknown raw record")]
CASES=[]
for name,shape in BAD:
    for pos in range(3):
        pages=[[order()],[order()],[]];pages[pos]=shape
        expected_rows=[r for ix,rows in enumerate(([order()],[order()],[])) if ix!=pos for r in rows]
        if name=="mixed-valid-and-nondict":
            expected_rows=[]
            for ix in range(3):
                expected_rows.extend([order("PG","29")] if ix==pos else ([order()] if ix<2 else []))
        CASES.append((name+"-"+str(pos),pages,expected_rows,True,True))
CASES+= [
    ("explicit-empty-terminal",[[order()],[order()],[]],[order(),order()],False,True),
    ("coherent-repeated",[[order()],[order()],[order()]],[order(),order(),order()],False,True),
    ("valid-single-dict",[[order()],order("PG","29"),[]],[order(),order("PG","29")],False,True),
    ("valid-cross-session",[[order()],[order("KO","30","2026-11-05")],[]],[order()],False,True),
    ("actual-target-sell",[[order()],[order("KO","31")],[]],[order(),order("KO","31")],False,False),
    ("retained-empty-dict-row",[[order()],[{}],[]],[order(),{}],False,False),
    ("explicit-all-empty",[[],[],[]],[],False,False),
]
@pytest.mark.parametrize("name,pages,expected_rows,bad,expected_absence",CASES,ids=[x[0] for x in CASES])
def test_current_and_historical(name,pages,expected_rows,bad,expected_absence):
    fixed=os.environ["SHAPE_ARM"]=="fixed"
    with Wire(pages) as w:
        raw=w.client.get_us_fills_today(DAY);direct=deepcopy(w.query())
        assert raw==expected_rows
        rows=w.provider.get_today_orders(DAY);generic=deepcopy(w.query())
        assert [r["raw"] for r in rows]==expected_rows
        assert direct["query_id"]!=generic["query_id"] and direct["complete"]==generic["complete"]==(not (fixed and bad))
        assert direct["pages"]==generic["pages"]==len(pages)
        assert direct["filtered_rows"]==generic["filtered_rows"]==len(expected_rows)
        hit=w.provider.get_fills_by_order_no("47288","HCA",DAY,order_book_snapshot=rows)
        if expected_rows:assert hit is not None and hit["filled_qty"]==1 and hit["avg_price"]==102.5
        else:assert hit is None
        current=get_fills_today(w.provider,trade_date=DAY)
        assert current["status"]=="OK"
        assert [r["raw"] for r in current["fills"]]==[r for r in expected_rows if r]
        for v in current["fills"]:
            assert v["filled_at"] is None and v["broker_executed_at"] is None
            assert v["fill_evidence_type"]=="KIS_ORDER_CUMULATIVE_ACTUAL"
        prior=w.query()["query_id"];snap=w.provider.get_original_day_order_snapshot(DAY);q=w.query()
        assert q["query_id"]!=prior and q["complete"]==(not(fixed and bad))
        assert q["pages"]==len(pages) and q["filtered_rows"]==len(expected_rows)
        if fixed and bad:
            assert snap=={"status":"UNAVAILABLE","reason":"ORIGINAL_DAY_QUERY_NOT_COMPLETE"};absence=False;why=snap["reason"]
        else:
            proof=w.prove(snap);absence=proof["verified"];why=proof["reason"]
            assert absence is expected_absence
            if absence:assert why==EVIDENCE
        assert len(w.calls)==len(pages)*4
        stable=dict(raw=raw,rows=rows,hit=hit,fills=[(x["symbol"],x["order_no"],x["qty"],x["price"],x["fill_evidence_type"],x["raw"]) for x in current["fills"]],
            call_trace=w.calls,metadata={k:v for k,v in q.items() if k not in ("query_id","complete")})
    print("US_BOOK_SHAPE_FIXED_CASE "+json.dumps(dict(arm=os.environ["SHAPE_ARM"],name=name,bad=bad,
        complete=q["complete"],absence=absence,reason=why,rows=len(raw),fake_gets=len(w.calls),stable_digest=digest(stable),
        order_authority=False)),flush=True)

def test_original_query_error_and_prior_complete_not_reused():
    with Wire([[order()],[order()],[]]) as w:
        prior=w.provider.get_original_day_order_snapshot(DAY)
        assert prior["status"]=="OK" and w.query()["complete"] is True
        prior_id=w.query()["query_id"];w.bad_cont=True
        with pytest.raises(clientmod.KisUSClientError,match="unknown tr_cont"):
            w.provider.get_original_day_order_snapshot(DAY)
        assert w.query()["query_id"]!=prior_id and w.query()["complete"] is False and len(w.calls)==6
    with Wire([[order()],123,[]]) as w:
        with pytest.raises(TypeError):
            w.provider.get_original_day_order_snapshot(DAY)
        assert w.query()["complete"] is False and len(w.calls)==2
    print("US_BOOK_SHAPE_QUERY_ERROR "+json.dumps(dict(arm=os.environ["SHAPE_ARM"],old_complete_not_reused=True,truthy_scalar_original_error=True,
        fake_gets=8,order_authority=False)),flush=True)

def load_candidate(path):
    name="trader.us.execution._isolated_candidate_kis_us_client"
    spec=importlib.util.spec_from_file_location(name,path);assert spec and spec.loader
    mod=importlib.util.module_from_spec(spec);sys.modules[name]=mod;spec.loader.exec_module(mod)
    assert os.path.realpath(mod.__file__)==os.path.realpath(path)
    return mod

def benchmark():
    n=int(os.environ["BOOK_LOAD"]);alt=load_candidate(os.environ["CANDIDATE_FILE"])
    records=[order()]+[order("SYM"+str(i),str(100+i)) for i in range(n+7)]
    pages=[records[:n],records[n:n+4],records[n+4:]]
    assert len(records)==n+8 and all(pages)
    modules={"old":clientmod,"fixed":alt};rows=[]
    def run(arm):
        with Wire(pages,modules[arm]) as w:
            started=perf_counter_ns();cpu=process_time_ns()
            current=w.provider.get_today_orders(DAY)
            lookups=[w.provider.get_fills_by_order_no(r["order_no"],r["symbol"],DAY,order_book_snapshot=current) for r in current]
            fills=get_fills_today(w.provider,trade_date=DAY)
            snap=w.provider.get_original_day_order_snapshot(DAY);proof=w.prove(snap)
            elapsed=(perf_counter_ns()-started)/1e6;cpu=(process_time_ns()-cpu)/1e6
            assert len(current)==len(lookups)==len(fills["fills"])==len(records) and all(x["filled_qty"]==1 for x in lookups)
            assert proof["verified"] is True and proof["reason"]==EVIDENCE and len(w.calls)==9
            stable=digest([current,lookups,[(x["symbol"],x["qty"],x["price"],x["raw"]) for x in fills["fills"]],snap["rows_sha256"],w.calls])
            return dict(arm=arm,wall_ms=elapsed,cpu_ms=cpu,digest=stable,fake_gets=len(w.calls))
    # Fixed warmups and balanced pseudorandom paired block order.
    for arms in (("old","fixed"),("fixed","old")):
        for a in arms:run(a)
    schedule=[("old","fixed")]*15+[("fixed","old")]*15
    random.Random(20270102+n).shuffle(schedule)
    for idx,arms in enumerate(schedule):
        pair=[run(a) for a in arms]
        assert pair[0]["digest"]==pair[1]["digest"] and pair[0]["fake_gets"]==pair[1]["fake_gets"]
        for x in pair:rows.append(dict(n=n,slot=idx,**x))
    assert len(rows)==60 and len({x["digest"] for x in rows})==1
    for x in rows:print("US_BOOK_SHAPE_BENCH_ROW "+json.dumps(x),flush=True)
    summary={}
    for field in ("wall_ms","cpu_ms"):
        p={a:[x[field] for x in rows if x["arm"]==a] for a in modules}
        def stats(v):return dict(mean=statistics.mean(v),p95=sorted(v)[math.ceil(.95*len(v))-1],max=max(v))
        summary[field]={a:stats(v) for a,v in p.items()}
    passed=all(d["fixed"][k]<=d["old"][k] for d in summary.values() for k in ("mean","p95","max"))
    print("US_BOOK_SHAPE_BENCH "+json.dumps(dict(n=n,records=len(records),pairs=30,stats=summary,strict_pass=passed,
        no_order_authority=True)),flush=True)
    assert passed
