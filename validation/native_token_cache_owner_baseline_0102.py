"""Original native US token cache credential ownership, synthetic only.
No actual credential/authentication/network, token value logging or order.
All private files under new explicit disposable workflow directory."""
import os,copy,json
from pathlib import Path
from unittest.mock import patch
from hashlib import sha256
import requests
from trader.us.execution import kis_us_client as km
from trader.us.data_provider import USDataProvider
assert os.environ["GITHUB_ACTIONS"]=="true" and os.environ["ALLOW_REAL_ORDER"]=="0"
assert os.environ["CANO"]=="00000000" and os.environ["ACNT_PRDT_CD"]=="01"
phase=os.environ["TOKEN_FIXTURE_PHASE"];tree=os.environ["TOKEN_FIXTURE_TREE"]
assert phase in ("memory","file_same","file_foreign","independent") and tree in ("DA","V4")
p=Path.cwd().resolve();root=Path(os.environ["RUNNER_TEMP"]).resolve()
assert p.parent==root and p.name in (f"native-token-{tree}-shared",f"native-token-{tree}-independent")
assert km._TOKEN_CACHE["access_token"] is None and km._TOKEN_CACHE["expires_at"] is None
paths=km._token_cache_paths("practice")
assert all((p/x).resolve().is_relative_to(p) for x in paths)
file=paths[0]
assert file.exists()==(phase in ("file_same","file_foreign"))
# Entirely dummy credentials/tokens. Never emit a value or raw header.
dummy={k:(f"fixture-app-{k}",f"fixture-secret-{k}",f"fixture-token-{k}") for k in ("A","B")}
def identify(headers):
    keys=[k for k,(app,secret,token) in dummy.items() if headers.get("appkey")==app and headers.get("appsecret")==secret]
    assert len(keys)==1,"unexpected synthetic app credential"
    return keys[0]
posts=[];gets=[]
class R:
    status_code=200
    headers={"tr_cont":"D"}
    def __init__(self,body):self.body=copy.deepcopy(body)
    def raise_for_status(self):pass
    def json(self):return copy.deepcopy(self.body)
def post(url,*,json,timeout):
    assert url=="https://broker.invalid"+km.TOKEN_PATH,"non-token POST denied"
    assert json.get("grant_type")=="client_credentials"
    who=identify(json);posts.append(who)
    return R({"access_token":dummy[who][2]})
def get(url,*,headers,params,timeout):
    assert url=="https://broker.invalid/uapi/overseas-stock/v1/trading/inquire-balance"
    assert headers.get("tr_id")=="VTTS3012R"
    assert params["CANO"]=="00000000" and params["ACNT_PRDT_CD"]=="01"
    assert params["OVRS_EXCG_CD"] in ("NASD","NYSE","AMEX")
    who=identify(headers)
    matched=headers.get("authorization")=="Bearer "+dummy[who][2]
    gets.append((who,matched))
    if not matched:
        # Deliberate isolated fake broker rejects the inconsistent header.
        # This is not a claim of how actual KIS handles a token mismatch.
        return R({"rt_cd":"1","msg_cd":"FIXTURE_AUTH_MISMATCH","msg1":"synthetic source credential mismatch"})
    rows=[{"ovrs_pdno":"A","ovrs_excg_cd":"NASD","ovrs_cblc_qty":"10","ord_psbl_qty":"3","pchs_avg_pric":"100"}] if params["OVRS_EXCG_CD"]=="NASD" else []
    return R({"rt_cd":"0","output1":rows,"output2":{}})
def run(name,who,*,expect_match,new_token):
    client=km.KisUSClient(env="practice",offline=False);assert not client._offline
    client._base_url="https://broker.invalid";client._cano="00000000";client._acnt_prdt_cd="01"
    client._app_key,client._app_secret,_=dummy[who]
    client._apply_rate_limit=lambda *a,**kw:None;client._stage_max_attempts=1
    provider=USDataProvider(env="practice",offline=False);provider._client=client
    oldp=len(posts);oldg=len(gets)
    with patch.object(requests,"post",side_effect=post),patch.object(requests,"get",side_effect=get),patch.object(requests.sessions.Session,"request",side_effect=AssertionError("no external HTTP")):
        before=provider.get_order_lookup_provenance("2026-12-24")
        result=client.get_us_balance(force_refresh=True)
        after=provider.get_order_lookup_provenance("2026-12-24")
    same_local=before==after and before.get("verified") is True and before.get("env")=="practice"
    assert same_local and before.get("account_id")==sha256(b"practice:00000000:01").hexdigest()
    assert len(posts)-oldp==new_token and len(gets)-oldg==3
    assert all(k==who and m is expect_match for k,m in gets[oldg:]),"unexpected synthetic bearer match boolean"
    assert result["balance_complete"] is expect_match and result["balance_authoritative"] is expect_match
    assert len(result["output1"])==(1 if expect_match else 0)
    assert file.exists()
    contents=json.loads(file.read_text())
    assert set(contents)=={"access_token","expires_at"},"unexpected original private cache shape"
    print("US_TOKEN_CACHE_OWNER_BASELINE "+json.dumps(dict(tree=tree,phase=phase,case=name,token_issuances=len(posts)-oldp,
        fake_balance_gets=len(gets)-oldg,bearer_matches_current_dummy_credential=expect_match,
        generic_balance_complete=result["balance_complete"],same_local_account_scope=same_local,
        original_env_only_file_cache=True,synthetic=True,real_auth=False,real_orders=0),sort_keys=True),flush=True)
if phase=="memory":
    run("first_A","A",expect_match=True,new_token=1)
    run("same_A_memory","A",expect_match=True,new_token=0)
    run("different_B_memory","B",expect_match=False,new_token=0)
elif phase=="file_same":run("same_A_new_process_file","A",expect_match=True,new_token=0)
elif phase=="file_foreign":run("different_B_new_process_file","B",expect_match=False,new_token=0)
else:
    run("fresh_B_private_file","B",expect_match=True,new_token=1)
    run("same_B_memory","B",expect_match=True,new_token=0)
