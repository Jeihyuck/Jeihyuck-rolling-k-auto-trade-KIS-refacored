"""Isolated actual existing fcntl env lock holder/waiter. Dummy source only.
No private credential/token/digest/path logging, real auth/network/order."""
import os,copy,json,time,fcntl
from pathlib import Path
from unittest.mock import patch
import requests
from trader.us.execution import kis_us_client as km
assert os.environ["GITHUB_ACTIONS"]=="true" and os.environ["ALLOW_REAL_ORDER"]=="0"
assert os.environ["CANO"]=="00000000" and os.environ["ACNT_PRDT_CD"]=="01"
kind=os.environ["TOKEN_LOCK_KIND"];role=os.environ["TOKEN_LOCK_ROLE"];tree=os.environ["TOKEN_LOCK_TREE"]
assert kind in ("same","different") and role in ("holder","waiter") and tree in ("DA","V4")
root=Path(os.environ["RUNNER_TEMP"]).resolve();here=Path.cwd().resolve()
assert here.parent==root and here.name==f"token-lock-{tree}-{kind}"
assert not km._TOKEN_CACHE
who="B" if kind=="different" and role=="waiter" else "A"
dummy={k:(f"fixture-lock-app-{k}",f"fixture-lock-secret-{k}",f"fixture-lock-token-{k}") for k in ("A","B")}
client=km.KisUSClient(env="practice",offline=False)
client._base_url="https://broker.invalid";client._cano="00000000";client._acnt_prdt_cd="01"
client._app_key,client._app_secret,_=dummy[who]
client._apply_rate_limit=lambda *a,**kw:None;client._stage_max_attempts=1
holder_ready=here/"holder_native_token_entered";waiter_waited=here/"waiter_actual_flock_eagain"
def until(path):
    deadline=time.monotonic()+8
    while not path.exists():
        assert time.monotonic()<deadline,"controlled actual lock boundary not reached"
        time.sleep(.01)
posts=[];gets=[];blocks=[];acquired=[]
class R:
    status_code=200
    headers={"tr_cont":"D"}
    def __init__(self,body):self.body=copy.deepcopy(body)
    def raise_for_status(self):pass
    def json(self):return copy.deepcopy(self.body)
def post(url,*,json,timeout):
    assert url=="https://broker.invalid"+km.TOKEN_PATH and json.get("grant_type")=="client_credentials"
    assert (json.get("appkey"),json.get("appsecret"))==dummy[who][:2],"wrong synthetic owner pair"
    posts.append(True)
    if role=="holder":
        assert not holder_ready.exists()
        holder_ready.touch()
        until(waiter_waited)
    else:
        assert kind=="different" and waiter_waited.exists()
        owner_a=km._TokenOwner("practice","https://broker.invalid",*dummy["A"][:2])
        assert km._read_token_file(owner_a) is not None,"first owner had not published before second issuance"
    return R({"access_token":dummy[who][2]})
def get(url,*,headers,params,timeout):
    assert url=="https://broker.invalid/uapi/overseas-stock/v1/trading/inquire-balance"
    match=(headers.get("appkey"),headers.get("appsecret"),headers.get("authorization"))==(dummy[who][0],dummy[who][1],"Bearer "+dummy[who][2])
    assert match,"wrong current credential bearer"
    assert params["CANO"]=="00000000" and params["ACNT_PRDT_CD"]=="01"
    gets.append(params["OVRS_EXCG_CD"])
    rows=[{"ovrs_pdno":"A","ovrs_excg_cd":"NASD","ovrs_cblc_qty":"10","ord_psbl_qty":"3","pchs_avg_pric":"100"}] if gets[-1]=="NASD" else []
    return R({"rt_cd":"0","output1":rows,"output2":{}})
orig_flock=fcntl.flock
def observed_flock(fd,op):
    try:
        result=orig_flock(fd,op)
        if op & fcntl.LOCK_NB:acquired.append(time.perf_counter_ns())
        return result
    except BlockingIOError:
        assert role=="waiter" and op & fcntl.LOCK_NB
        blocks.append(time.perf_counter_ns())
        waiter_waited.touch()
        raise
if role=="waiter":until(holder_ready)
with patch.object(fcntl,"flock",side_effect=observed_flock),patch.object(requests,"post",side_effect=post),patch.object(requests,"get",side_effect=get),patch.object(requests.sessions.Session,"request",side_effect=AssertionError("no external HTTP")):
    result=client.get_us_balance(force_refresh=True)
assert result["balance_complete"] and result["balance_authoritative"] and gets==["NASD","NYSE","AMEX"]
assert len(posts)==(0 if role=="waiter" and kind=="same" else 1)
assert len(acquired)==1
if role=="waiter":assert blocks and acquired[0]>blocks[0]
else:assert not blocks and holder_ready.exists() and waiter_waited.exists()
print("US_TOKEN_ACTUAL_FLOCK "+json.dumps(dict(tree=tree,kind=kind,role=role,token_issuances=len(posts),fake_gets=len(gets),
    actual_eagain=len(blocks),actual_wait_ms=(acquired[0]-blocks[0])/1e6 if blocks else 0,
    bearer_match=True,auth=False,orders=0,synthetic=True),sort_keys=True),flush=True)
