"""Exact DA source integrity diagnostic: no DB writes, no orders, fake HTTP only."""
from copy import deepcopy
from datetime import datetime
from hashlib import sha256
from unittest.mock import patch
import requests
import pytest
from trader.us.execution import kis_us_client as clientmod
from trader.us.data_provider import USDataProvider
from trader.us.execution.historical_tp_resolution import assess,digest,EVIDENCE
from tests.us.test_us_historical_tp_completion_20261119 import candidate,witnesses,SCOPE,DAY
import trader.account_state as accounts

def order(symbol="HCA",number="0000047288",day=DAY):
    return dict(odno=number,pdno=symbol,ovrs_excg_cd="NASD",sll_buy_dvsn_cd="01",
        ft_ord_qty="1",ft_ccld_qty="1",nccs_qty="0",ft_ccld_unpr3="102.50",ord_dt=day.replace("-",""),ord_tmd="233500")

def page(output,cont="D"):
    body=dict(rt_cd="0",ctx_area_nk200="NEXT" if cont=="M" else "",ctx_area_fk200="NEXT" if cont=="M" else "")
    if output!="__MISSING__":body["output"]=output
    return body,cont

class Response:
    def __init__(self,body,cont):self._body=body;self.headers={"tr_cont":cont};self.status_code=200
    def json(self):return deepcopy(self._body)
    def raise_for_status(self):pass

CASES=[
    ("clean-empty-terminal",[],True),
    ("clean-coherent-duplicate",[order()],True),
    ("clean-dict-terminal",order(symbol="PG",number="22"),True),
    ("clean-cross-session",[order(symbol="KO",number="23",day="2026-11-05")],True),
    ("actual-target-sell",[order(symbol="KO",number="24")],False),
    ("retained-malformed-dict",[{}],False),
    ("missing-output","__MISSING__",True),
    ("null-output",None,True),
    ("false-output",False,True),
    ("zero-output",0,True),
    ("empty-string-output","",True),
    ("mixed-nondict",[None,False,7,"unknown raw record"],True),
    ("truthy-string-output","unknown raw record",True),
]
@pytest.mark.parametrize("mode,second,expected",CASES)
def test_actual_paged_book(mode,second,expected):
    c=object.__new__(clientmod.KisUSClient);c._offline=False;c._env="practice";c.env="practice"
    c._cano="fixture-cano";c._acnt_prdt_cd="01";c._base_url="https://synthetic.invalid"
    c._build_headers=lambda tr:{"tr_id":tr};c._request_budget=lambda:2.;c._apply_rate_limit=lambda *a,**k:None
    c._stage_max_attempts=1;c.stats={}
    c._last_us_fills_query_evidence={"complete":True,"query_id":"prior-unrelated"}
    with pytest.raises(RuntimeError,match="OFFLINE_BLOCK"):c.get_us_fills_today(DAY)
    c._offline=False
    bodies=[page([order()],"M"),page(second)]
    calls=[];raw_shape=[]
    def fake_get(url,*,headers,params,timeout):
        assert url=="https://synthetic.invalid/uapi/overseas-stock/v1/trading/inquire-ccnl"
        assert headers["tr_id"]=="VTTS3035R" and timeout==2.
        assert params["PDNO"]==params["OVRS_EXCG_CD"]=="" and params["SLL_BUY_DVSN"]==params["CCLD_NCCS_DVSN"]=="00"
        assert params["ORD_STRT_DT"]=="20261104" and params["ORD_END_DT"]=="20261105"
        if calls:
            assert headers["tr_cont"]=="N" and params["CTX_AREA_NK200"]==params["CTX_AREA_FK200"]=="NEXT"
        else:assert params["CTX_AREA_NK200"]==params["CTX_AREA_FK200"]==""
        body,cont=bodies[len(calls)];calls.append((cont,params["CTX_AREA_NK200"]))
        raw_shape.append(type(body.get("output")).__name__ if "output" in body else "missing")
        return Response(body,cont)
    def deny(*a,**k):raise AssertionError("non-fixture call denied")
    with patch.object(clientmod,"kis_http_block_enabled",return_value=False),patch.object(requests,"get",side_effect=fake_get), \
         patch.object(requests,"post",side_effect=deny),patch.object(requests.Session,"request",side_effect=deny), \
         patch.object(accounts,"get_account_key",return_value="synthetic-account-fixture"):
        provider=USDataProvider(offline=False,env="practice");provider._client=c
        assert not provider._offline
        snap=provider.get_original_day_order_snapshot(DAY)
    assert len(calls)==2 and snap["status"]=="OK"
    query=snap["query"];assert query["complete"] is True and query["pages"]==2 and query["query_id"]!="prior-unrelated"
    assert query["raw_rows"]==sum(1 if isinstance(b.get("output"),dict) else sum(isinstance(x,dict) for x in (b.get("output") or [])) for b,_ in bodies)
    assert snap["rows_sha256"]==digest(snap["rows"])
    assert snap["scope"]["account_id"]==sha256(b"synthetic-account-fixture").hexdigest() and "broker_account_no" not in snap["scope"]
    scope=SCOPE|dict(account_id=snap["scope"]["account_id"],raw_account="synthetic-account-fixture")
    proof=assess(candidate(),snap,witnesses(),scope,now=datetime.fromisoformat(snap["observed_at"]))
    assert proof["verified"] is expected
    if expected:
        assert proof["reason"]==EVIDENCE and "NOT_A_PRE_HTTP_CERTIFICATE" in proof["meaning"]
    elif mode=="actual-target-sell":
        assert proof["reason"]=="BROKER_SELL_PRESENT_REQUIRES_ORIGINAL_ATTRIBUTION"
    else:assert proof["reason"]=="ORIGINAL_DAY_ROW_SCOPE_OR_QUANTITY_UNVERIFIED"
    import json
    print("US_ORIGINAL_BOOK_NATIVE_SHAPE "+json.dumps(dict(mode=mode,query_complete=query["complete"],raw_shape=raw_shape,
        retained_raw_rows=query["raw_rows"],normalized_rows=len(snap["rows"]),actual_absence_proof=proof["verified"],
        reason=proof["reason"],fake_gets=len(calls),order_authority=False)),flush=True)
