"""Read-only actual DA historical ACK current custody provider, synthetic source only."""
import copy,json,os
from unittest.mock import patch
import requests
from trader.us.execution.kis_us_client import KisUSClient
from trader.us.data_provider import USDataProvider
from trader.us.execution.historical_tp_resolution import digest
assert os.environ["GITHUB_ACTIONS"]=="true" and os.environ["ALLOW_REAL_ORDER"]=="0"
assert os.environ["CANO"]=="00000000" and os.environ["ACNT_PRDT_CD"]=="01"
ARM=os.environ["SHAPE_ARM"];assert ARM in ("old","fixed")
provider=USDataProvider(offline=False,env="practice")
assert not provider._offline and provider._tick_context is None
client=KisUSClient(env="practice",offline=False)
assert not client._offline
client._base_url="https://broker.invalid"
client._cano=os.environ["CANO"];client._acnt_prdt_cd=os.environ["ACNT_PRDT_CD"]
client._build_headers=lambda tr:{"tr_id":tr}
client._apply_rate_limit=lambda *a,**kw:None
client._stage_max_attempts=1
provider._client=client
class R:
    headers={"tr_cont":"D"}
    def __init__(self,body):self.body=copy.deepcopy(body)
    def raise_for_status(self):pass
    def json(self):return copy.deepcopy(self.body)
def body(rows):return {"rt_cd":"0","output1":rows,"output2":{}}
row=dict(ovrs_pdno="A",ovrs_excg_cd="NASD",ovrs_cblc_qty="10",ord_psbl_qty="3",pchs_avg_pric="100")
def run(name,nasd,expected):
    calls=[]
    def get(url,*,headers,params,timeout):
        assert url=="https://broker.invalid/uapi/overseas-stock/v1/trading/inquire-balance"
        assert headers=={"tr_id":"VTTS3012R"} and params["CANO"]=="00000000" and params["ACNT_PRDT_CD"]=="01"
        v=params["OVRS_EXCG_CD"];calls.append(v)
        return R(nasd if v=="NASD" else body([]))
    with patch.object(requests,"get",side_effect=get),patch.object(requests,"post",side_effect=AssertionError("no POST")),patch.object(requests.sessions.Session,"request",side_effect=AssertionError("no HTTP session")):
        result=provider.get_historical_ack_current_custody_snapshot("2026-10-28")
    assert calls==["NASD","NYSE","AMEX"] and result["status"]==expected,(name,calls,result)
    if expected=="OK":
        assert result["scope"]["verified"] is True and result["scope"]["env"]=="practice"
        assert result["raw_sha256"]==digest(result["raw"])
    else:assert result=={"status":"UNAVAILABLE"}
    print("DA_ACK_CUSTODY_SHAPE "+json.dumps(dict(arm=ARM,case=name,status=result["status"],fake_gets=len(calls),
        synthetic=True,broker_authenticated=False,order_authority=False,real_orders=0)),flush=True)
    return result
good=run("valid_list",body([row]),"OK")
for name,b in (("missing_output1",{"rt_cd":"0","output2":{}}),("null",body(None)),
               ("singleton_dict",body(row)),("mixed_list",body([row,None]))):
    run(name,b,"UNAVAILABLE" if ARM=="fixed" else "OK")
    if ARM=="fixed":assert client.get_us_balance(force_refresh=False)==good["raw"]
run("explicit_zero",body([]),"OK")
# This is a local fixture invoking the actual original provider provenance
# code: no real credential, no authenticated operating data or order.
