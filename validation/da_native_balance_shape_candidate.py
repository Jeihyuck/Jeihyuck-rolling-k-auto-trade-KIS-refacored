"""Isolated DA native balance page-shape and read-only quantity diagnostics."""
import copy,json,os,time
from types import SimpleNamespace
from unittest.mock import patch
import requests
from trader.us.execution.kis_us_client import KisUSClient
from trader.us.data_provider import normalize_us_balance
from trader.us.runner.protection_balance_observation import native_quantities
from trader.us.execution.order_router import _get_broker_position
from trader.us.execution.us_sell_qty_guard import resolve_sell_qty
assert os.environ["GITHUB_ACTIONS"]=="true" and os.environ["ALLOW_REAL_ORDER"]=="0"
VENUES=("NASD","NYSE","AMEX")
FIXED=os.environ["SHAPE_ARM"]=="fixed"
def row(sym="A",venue="NASD",qty="10",orderable="3"):
    return dict(ovrs_pdno=sym,ovrs_excg_cd=venue,ovrs_cblc_qty=qty,ord_psbl_qty=orderable,pchs_avg_pric="100")
peer=row("B","NYSE","4","4")
def body(output):return {"rt_cd":"0","output1":output,"output2":{}}
def plan(rows):return {"NASD":[body(rows)],"NYSE":[body([peer])],"AMEX":[body([])]}
def client():
    c=KisUSClient(env="practice",offline=True)
    c._assert_not_offline=lambda *a:None
    c._build_headers=lambda tr:{"tr_id":tr}
    c._apply_rate_limit=lambda *a,**kw:None
    c._base_url="https://broker.invalid"
    c._cano="fixture";c._acnt_prdt_cd="00"
    c._stage_max_attempts=1
    return c
class R:
    def __init__(self,d):
        self.d=copy.deepcopy(d)
        self.headers={"tr_cont":self.d.pop("__cont","D")}
    def raise_for_status(self):pass
    def json(self):return copy.deepcopy(self.d)
def read(c,p,*,context=False):
    calls=[];indexes={v:0 for v in VENUES}
    def get(url,*,headers,params,timeout):
        assert url=="https://broker.invalid/uapi/overseas-stock/v1/trading/inquire-balance",url
        assert headers=={"tr_id":"VTTS3012R"}
        v=params["OVRS_EXCG_CD"];assert v in VENUES
        assert params["TR_CRCY_CD"]=="USD" and params["CANO"]=="fixture"
        calls.append((v,params["CTX_AREA_FK200"],params["CTX_AREA_NK200"]))
        n=indexes[v];indexes[v]+=1
        d=p[v][n]
        if isinstance(d,Exception):raise d
        return R(d)
    with patch.object(requests,"get",side_effect=get),patch.object(requests,"post",side_effect=AssertionError("no POST")),patch.object(requests.sessions.Session,"request",side_effect=AssertionError("no external HTTP")):
        if context:
            ctx=SimpleNamespace(sell_balance_snapshot=None,count=lambda *a:None)
            a=_get_broker_position(c,"A",ctx);b=_get_broker_position(c,"B",ctx)
            raw=ctx.sell_balance_snapshot["raw_balance"]
            norm=ctx.sell_balance_snapshot
        else:
            raw=c.get_us_balance(force_refresh=True);norm=normalize_us_balance(raw)
            a=next((x for x in norm["positions"] if x["symbol"]=="A"),{})
            b=next((x for x in norm["positions"] if x["symbol"]=="B"),{})
        n=len(calls)
        cached=c.get_us_balance(force_refresh=False) if raw["balance_complete"] else None
        assert len(calls)==n
        if cached is not None:assert cached==raw
    return raw,norm,a,b,calls
def qty(p):return (p.get("qty"),p.get("orderable_qty"))
def run(name,p,expect_complete,expect_strict,expect_a):
    raw,norm,a,b,calls=read(client(),p,context=True)
    strict=native_quantities(norm)
    malformed=name in {"null","false","zero","string","missing_output1","singleton_dict","mixed_list","early_malformed"}
    if FIXED and malformed:expect_complete=False;expect_strict=None
    assert (raw["balance_complete"],strict,qty(a))==(expect_complete,expect_strict,expect_a),(name,raw,strict,qty(a))
    assert qty(b)==(4,4) and len(calls)==(4 if name=="early_malformed" else 3),(name,calls,b)
    # Do not invoke actual route or missing-position fallback. This helper
    # receives a nonempty normalized position only, not order authority.
    resolved=resolve_sell_qty({"symbol":"A","qty":10,"partial_exit_allowed":True},a)[0] if a else None
    healthy=resolve_sell_qty({"symbol":"B","qty":4,"partial_exit_allowed":True},b)[0]
    assert healthy==4
    print("DA_BALANCE_NATIVE_CASE "+json.dumps(dict(case=name,complete=raw["balance_complete"],strict_holdings=strict,
        a_holding_orderable=qty(a),readonly_resolved_qty=resolved,healthy_peer=healthy,gets=len(calls),real_orders=0),sort_keys=True),flush=True)
    return raw
for name,val in (("empty_list",[]),("null",None),("false",False),("zero",0),("string","not-a-roster")):
    run(name,plan(val),True,{"B":4},(None,None))
p=plan([]);p["NASD"][0].pop("output1");run("missing_output1",p,True,{"B":4},(None,None))
run("singleton_dict",plan(row()),True,{"A":10,"B":4},(10,3))
run("mixed_list",plan([row(),None]),True,None,(10,3))
p=plan([]);p["NASD"]=[dict(body(None),__cont="M",ctx_area_fk200="page1"),body([row()])]
run("early_malformed",p,True,{"A":10,"B":4},(10,3))
run("coherent_duplicate",plan([row(),row()]),True,{"A":10,"B":4},(10,3))
run("same_venue_orderable_conflict",plan([row(orderable="8"),row(orderable="2")]),True,None,(10,8))
r=row();r["sll_psbl_qty"]="1";run("conflicting_orderable_alias",plan([r]),True,{"A":10,"B":4},(10,3))
r=row();r.pop("ord_psbl_qty");run("missing_orderable",plan([r]),True,{"A":10,"B":4},(10,10))
run("invalid_orderable",plan([row(orderable="garbage")]),True,{"A":10,"B":4},(10,10))
r=row();r.pop("ovrs_cblc_qty");run("missing_holding",plan([r]),True,None,(3,3))
run("invalid_holding",plan([row(qty="garbage")]),True,None,(None,None))
p=plan([row()]);p["NYSE"][0]["output1"].append(row("A","NYSE","5","2"))
run("distinct_declared_venues",p,True,{"A":15,"B":4},(15,3))
run("request_declared_mismatch",plan([row(venue="AMEX")]),True,{"A":10,"B":4},(10,3))
# Existing partial cursor failure must not replace a last good generic cache.
c=client();good,_,_,_,_=read(c,plan([row()]))
p=plan([]);p["NASD"]=[dict(body([row()]),__cont="M",ctx_area_fk200="page1"),dict(body([row()]),__cont="M",ctx_area_fk200="page1")]
partial,norm,a,b,calls=read(c,p)
assert not partial["balance_complete"] and native_quantities(norm) is None and qty(b)==(4,4) and len(calls)==4
assert c.get_us_balance(force_refresh=False)==good
assert c._stage_deadline is None and c._stage_max_attempts==1
print("DA_BALANCE_PARTIAL_CURSOR "+json.dumps(dict(gets=len(calls),complete=False,cache_preserved=True,healthy_peer=qty(b),real_orders=0)),flush=True)
# Actual successful multi-page list+cursor witness and legacy cache with
# no source-side witness; current forced malformed cannot replace good.
p=plan([]);p["NASD"]=[dict(body([row()]),__cont="M",ctx_area_fk200="page1"),dict(body([row()]),__cont="E")]
c=client();good,norm,a,b,calls=read(c,p)
assert good["balance_complete"] and native_quantities(norm)=={"A":10,"B":4} and len(calls)==4
if FIXED:
    assert good["raw_by_exchange"]["NASD"]["native_balance_page_shapes"]==((1,True,1,"CONTINUE"),(2,True,1,"TERMINAL_E"))
legacy=copy.deepcopy(good)
for val in legacy["raw_by_exchange"].values():val.pop("native_balance_page_shapes",None)
assert native_quantities(normalize_us_balance(legacy))==(None if FIXED else {"A":10,"B":4})
bad=plan(None)
forced,nn,_,_,cc=read(c,bad)
assert forced["balance_complete"] is (not FIXED) and len(cc)==3
if FIXED:assert c.get_us_balance(force_refresh=False)==good
# Explicit native zero requires all three actual empty lists; no legacy zero.
empty={v:[body([])] for v in VENUES};raw,norm,_,_,cc=read(client(),empty)
assert raw["balance_complete"] and native_quantities(norm)=={} and len(cc)==3
from trader.us.runner.protection_balance_observation import make_proof,reusable_proof
scope=dict(account_digest="synthetic",epoch="epoch",session_generation=1)
marker=["synthetic-marker"]
proof=make_proof(norm,[],scope,marker,started=10,received=11,now=11,source="NATIVE_FULL_RECONCILE")
assert proof["v"]==(2 if FIXED else 1)
assert reusable_proof(proof,[],scope,marker,now=20)==proof
assert reusable_proof(proof,[],scope,["changed"],now=20) is None
assert reusable_proof(proof,[],scope,marker,now=41) is None
assert (reusable_proof(dict(proof,v=1),[],scope,marker,now=20) is None)==FIXED
if FIXED:
    for mutate in (
        lambda x:x["raw_by_exchange"]["NASD"].pop("native_balance_page_shapes"),
        lambda x:x["raw_by_exchange"]["NASD"].update(native_balance_page_shapes=True),
        lambda x:x["raw_by_exchange"]["NASD"].update(native_balance_page_shapes=((1,True,0,"CONTINUE"),)),
        lambda x:x["raw_by_exchange"]["NASD"].update(native_balance_page_shapes=((1,True,1,"TERMINAL_D"),)),
    ):
        bad=copy.deepcopy(raw);mutate(bad);assert native_quantities(normalize_us_balance(bad)) is None
print("DA_BALANCE_SHAPE_TRANSITION "+json.dumps(dict(arm=os.environ["SHAPE_ARM"],multi_gets=4,forced_gets=3,empty_gets=3,
        legacy_source_unknown=FIXED,old_prior_reuse_denied=FIXED,explicit_zero=True,cache_preserved=FIXED,real_orders=0),sort_keys=True),flush=True)

# Narrow current source/consumer performance only, same explicit synthetic
# holding roster and eight read-only candidate lookups. Not integrated engine.
import statistics
symbols=["DHR","PG","REGN","TMO","GD","APP","ZS","LSCC","PANW","AAPL","MSFT","V","MA","JPM","COST"]
for n in (5,10,15):
    samples=[]
    roster=symbols[:n];candidates=roster[:4]+["EXAA","EXBB","EXCC","EXDD"]
    p={"NASD":[body([row(x,"NASD","10","10") for x in roster])],"NYSE":[body([])],"AMEX":[body([])]}
    for i in range(12):
        c=client();start=time.perf_counter_ns()
        raw,norm,_,_,calls=read(c,p)
        assert native_quantities(norm)==dict.fromkeys(roster,10)
        ctx=SimpleNamespace(sell_balance_snapshot=norm,count=lambda *a:None)
        with patch.object(requests,"get",side_effect=AssertionError("no extra GET")):
            assert all(qty(_get_broker_position(c,x,ctx))==(10,10) for x in roster)
            assert [bool(_get_broker_position(c,x,ctx)) for x in candidates]==[True]*4+[False]*4
        elapsed=(time.perf_counter_ns()-start)/1e6
        assert len(calls)==3;samples.append(elapsed)
    values=sorted(samples[2:])
    print("DA_BALANCE_SHAPE_SOURCE_PERF "+json.dumps(dict(arm=os.environ["SHAPE_ARM"],holdings=n,candidate_lookups=8,
        retained=10,raw_ms=samples,mean_ms=statistics.mean(values),p50_ms=statistics.median(values),p95_ms=values[-1],
        fake_gets_per_sample=3,order_authority=False,whole_engine=False)),flush=True)
