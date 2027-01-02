"""Original native US token cache credential ownership, synthetic only.
No actual credential/authentication/network, token value logging or order.
All private files under new explicit disposable workflow directory."""
import os,copy,json,time
from pathlib import Path
from unittest.mock import patch
from hashlib import sha256
import requests
from trader.us.execution import kis_us_client as km
from trader.us.data_provider import USDataProvider
assert os.environ["GITHUB_ACTIONS"]=="true" and os.environ["ALLOW_REAL_ORDER"]=="0"
assert os.environ["CANO"]=="00000000" and os.environ["ACNT_PRDT_CD"]=="01"
phase=os.environ["TOKEN_FIXTURE_PHASE"];tree=os.environ["TOKEN_FIXTURE_TREE"]
assert phase in ("memory","seed_A_file","file_same","file_foreign","file_B_same","legacy","concurrent","special") and tree in ("DA","V4")
p=Path.cwd().resolve();root=Path(os.environ["RUNNER_TEMP"]).resolve()
assert p.parent==root and p.name.startswith(f"native-token-{tree}-")
assert not km._TOKEN_CACHE
paths=km._token_cache_paths("practice")
assert all((p/x).resolve().is_relative_to(p) for x in paths)
legacy_file=paths[0]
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
special_action=None
special_saved=None
active_client=None

def post(url,*,json,timeout):
    global special_action
    assert url=="https://broker.invalid"+km.TOKEN_PATH,"non-token POST denied"
    assert json.get("grant_type")=="client_credentials"
    who=identify(json);posts.append(who)
    if phase=="concurrent":
        import time
        time.sleep(.15)
    if special_action=="mutate":
        special_action=None
        active_client._app_key,active_client._app_secret,_=dummy["B"]
    elif special_action in ("surrogate_token","control_token"):
        action=special_action;special_action=None
        return R({"access_token":"BADTOKEN"+("\ud800" if action=="surrogate_token" else "\r\n")})
    elif special_action in ("same_fallback","foreign_fallback","timeout_no_fallback"):
        action=special_action;special_action=None
        if action!="timeout_no_fallback":
            target,data=special_saved
            tmp=target.with_suffix(".fixturetmp")
            fd=os.open(tmp,os.O_CREAT|os.O_EXCL|os.O_WRONLY,0o600)
            with os.fdopen(fd,"wb") as stream:stream.write(data)
            os.replace(tmp,target)
        if action=="timeout_no_fallback":raise requests.exceptions.ReadTimeout("synthetic tokenP timeout")
        raise RuntimeError("controlled fake token endpoint fault")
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
def client_for(who):
    client=km.KisUSClient(env="practice",offline=False);assert not client._offline
    client._base_url="https://broker.invalid";client._cano="00000000";client._acnt_prdt_cd="01"
    client._app_key,client._app_secret,_=dummy[who]
    client._apply_rate_limit=lambda *a,**kw:None;client._stage_max_attempts=1
    return client
def run(name,who,*,new_token):
    client=client_for(who);expect_match=True
    provider=USDataProvider(env="practice",offline=False);provider._client=client
    oldp=len(posts);oldg=len(gets);started=time.perf_counter_ns()
    with patch.object(requests,"post",side_effect=post),patch.object(requests,"get",side_effect=get),patch.object(requests.sessions.Session,"request",side_effect=AssertionError("no external HTTP")):
        before=provider.get_order_lookup_provenance("2026-12-24")
        result=client.get_us_balance(force_refresh=True)
        after=provider.get_order_lookup_provenance("2026-12-24")
    same_local=before==after and before.get("verified") is True and before.get("env")=="practice"
    assert same_local and before.get("account_id")==sha256(b"practice:00000000:01").hexdigest()
    assert (new_token is None or len(posts)-oldp==new_token) and len(gets)-oldg==3
    assert all(k==who and m is expect_match for k,m in gets[oldg:]),"unexpected synthetic bearer match boolean"
    assert result["balance_complete"] is expect_match and result["balance_authoritative"] is expect_match
    assert len(result["output1"])==(1 if expect_match else 0)
    owner=client._capture_token_owner();file=km._scoped_token_path(owner)
    assert file.exists() and file.stat().st_mode & 0o077==0
    contents=json.loads(file.read_text())
    assert set(contents)=={"v","owner","access_token","expires_at"} and contents["v"]==2 and contents["owner"]==owner.key,"unexpected scoped private cache shape"
    print("US_TOKEN_CACHE_OWNER_FIXED "+json.dumps(dict(tree=tree,phase=phase,case=name,elapsed_ms=(time.perf_counter_ns()-started)/1e6,token_issuances=len(posts)-oldp,
        fake_balance_gets=len(gets)-oldg,bearer_matches_current_dummy_credential=expect_match,
        generic_balance_complete=result["balance_complete"],same_local_account_scope=same_local,
        scoped_private_cache=True,synthetic=True,real_auth=False,real_orders=0),sort_keys=True),flush=True)
if phase=="memory":
    run("first_A","A",new_token=1);run("same_A_memory","A",new_token=0);run("different_B_memory","B",new_token=1);run("same_B_memory","B",new_token=0)
elif phase=="seed_A_file":run("seed_A_file","A",new_token=1)
elif phase=="file_same":run("same_A_new_process_file","A",new_token=0)
elif phase=="file_foreign":run("different_B_new_process_file","B",new_token=1)
elif phase=="file_B_same":run("same_B_new_process_file","B",new_token=0)
elif phase=="legacy":
    from datetime import datetime,timedelta
    assert not legacy_file.exists()
    fd=os.open(legacy_file,os.O_CREAT|os.O_EXCL|os.O_WRONLY,0o600)
    with os.fdopen(fd,"w") as f:json.dump({"access_token":dummy["B"][2],"expires_at":(datetime.utcnow()+timedelta(hours=23)).isoformat()},f)
    saved=legacy_file.read_bytes()
    run("legacy_unbound_ignored","A",new_token=1);run("legacy_same_A_reuse","A",new_token=0)
    assert legacy_file.read_bytes()==saved
elif phase=="concurrent":run("same_A_concurrent_process","A",new_token=None)
else:
    from datetime import datetime,timedelta
    run("special_A_initial","A",new_token=1);run("special_B_initial","B",new_token=1)
    ca,cb=client_for("A"),client_for("B")
    oa,ob=ca._capture_token_owner(),cb._capture_token_owner()
    pa,pb=km._scoped_token_path(oa),km._scoped_token_path(ob)
    saved_a,saved_b=pa.read_bytes(),pb.read_bytes()
    def rewrite(path,data):
        fd=os.open(path.with_suffix(".fixturetmp"),os.O_CREAT|os.O_EXCL|os.O_WRONLY,0o600)
        with os.fdopen(fd,"wb") as stream:stream.write(data)
        os.replace(path.with_suffix(".fixturetmp"),path)
    for name,edit in (("expired",{"expires_at":(datetime.utcnow()-timedelta(hours=1)).isoformat()}),
                      ("wrong_owner",{"owner":ob.key}),("wrong_version",{"v":1}),("malformed",None),
                      ("malformed_unicode_token",{"access_token":"BADTOKEN\ud800"}),
                      ("malformed_control_token",{"access_token":"BADTOKEN\r\n"})):
        km._TOKEN_CACHE.clear()
        body=json.loads(saved_a);data=b"not-json" if edit is None else json.dumps(body|edit).encode()
        rewrite(pa,data)
        run(name,"A",new_token=1)
        saved_a=pa.read_bytes()
    # Additional actual nonregular/size/private-permission controls:
    # use only the fixture scoped path; the current valid B target and
    # original unkeyed file are never modified by a wrong-path read.
    for name in ("fifo","symlink","oversize","nonprivate"):
        km._TOKEN_CACHE.clear();pa.unlink()
        if name=="fifo":os.mkfifo(pa,0o600)
        elif name=="symlink":pa.symlink_to(pb.resolve())
        elif name=="oversize":rewrite(pa,b"x"*(km._MAX_TOKEN_CACHE_BYTES+1))
        else:
            rewrite(pa,saved_a);pa.chmod(0o644)
        assert pb.read_bytes()==saved_b
        run(name,"A",new_token=1)
        assert pb.read_bytes()==saved_b and not pa.is_symlink()
        saved_a=pa.read_bytes()
    def header_case(name,action,*,expect,restore=None,timeout_block=False):
        global special_action,special_saved,active_client
        km._TOKEN_CACHE.clear()
        # This is the fixture's exact private newly issued file, not the
        # retained original unkeyed or a user's file. Move to test-only
        # backup to force original token issuance; restore exact prior
        # genuine synthetic source bytes only during controlled failure.
        if pa.exists():pa.unlink()
        active_client=client_for("A");special_action=action;special_saved=(pa,restore) if restore is not None else None
        if timeout_block:active_client._sleep_with_budget=lambda seconds:False
        before=len(posts);before_get=len(gets);ok=False;error_type=None
        with patch.object(requests,"post",side_effect=post),patch.object(requests,"get",side_effect=get),patch.object(requests.sessions.Session,"request",side_effect=AssertionError("no HTTP")):
            try:
                headers=active_client._build_headers("VTTS3012R")
                ok=(identify(headers)=="A" and headers["authorization"]=="Bearer "+dummy["A"][2])
            except km.KisUSClientError as exc:
                error_type=type(exc).__name__
                assert "BADTOKEN" not in str(exc) and "BADTOKEN" not in repr(exc),"raw malformed token leaked"
        assert ok is expect and len(posts)-before==1 and len(gets)==before_get
        assert special_action is None
        print("US_TOKEN_CACHE_OWNER_ADVERSE "+json.dumps(dict(tree=tree,case=name,matched=ok,error=error_type,token_endpoint_calls=1,fake_gets=0,auth=False,orders=0),sort_keys=True),flush=True)
    header_case("same_key_prior_actual_file_fallback","same_fallback",expect=True,restore=saved_a)
    header_case("foreign_key_file_no_fallback","foreign_fallback",expect=False,restore=saved_b)
    header_case("timeout_budget_no_fallback","timeout_no_fallback",expect=False,timeout_block=True)
    header_case("credential_changed_during_token_issuance","mutate",expect=False)
    header_case("malformed_native_surrogate_token","surrogate_token",expect=False)
    header_case("malformed_native_control_token","control_token",expect=False)
    assert not pa.exists()
    malformed_owner=0
    for field,value in (("_app_key","BADOWNER\ud800"),("_app_secret","BADOWNER\ud800"),
                        ("_app_key","BADOWNER\r\n"),("_base_url","BADOWNER\ud800")):
        c=client_for("A");setattr(c,field,value)
        with patch.object(requests,"post",side_effect=AssertionError("no token POST")),patch.object(requests,"get",side_effect=AssertionError("no GET")):
            try:c._build_headers("VTTS3012R");raise AssertionError("malformed owner accepted")
            except km.KisUSClientError as exc:
                assert str(exc)=="US_TOKEN_OWNER_UNPROVEN" and "BADOWNER" not in repr(exc),"raw owner leaked"
                malformed_owner+=1
    assert malformed_owner==4
    print("US_TOKEN_CACHE_OWNER_PRIVACY "+json.dumps(dict(tree=tree,malformed_owner_denied=malformed_owner,malformed_token_denied=True,sanitized=True,auth=False,orders=0)),flush=True)
    # A valid token endpoint response cannot publish into memory if the
    # exact private scoped file commit fails. Sanitize even an OS error
    # containing the opaque path; no raw owner/path/token in the error.
    c=client_for("A");owner=c._capture_token_owner();before=len(posts)
    with patch.object(km.os,"replace",side_effect=OSError("synthetic private path "+str(pa))),patch.object(requests,"post",side_effect=post),patch.object(requests,"get",side_effect=AssertionError("no GET")):
        try:c._build_headers("VTTS3012R");raise AssertionError("cache write failure accepted")
        except km.KisUSClientError as exc:assert str(exc)=="US_TOKEN_CACHE_WRITE_FAILED" and exc.__cause__ is None
    assert len(posts)==before+1 and not pa.exists() and owner.key not in km._TOKEN_CACHE
    # Deliberately fail the original env lock open; no token endpoint.
    c=client_for("A");before=len(posts)
    with patch.object(km,"_token_cache_paths",return_value=(legacy_file,p/"nonexistent-parent"/"lock")),patch.object(requests,"post",side_effect=AssertionError("no token POST")):
        try:c._build_headers("VTTS3012R");raise AssertionError("lock failure accepted")
        except km.KisUSClientError as exc:assert str(exc)=="US_TOKEN_CACHE_LOCK_FAILED" and exc.__cause__ is None
    assert len(posts)==before
    print("US_TOKEN_CACHE_OWNER_FILE_FAILURE "+json.dumps(dict(tree=tree,write_denied=True,lock_denied=True,sanitized=True,auth=False,orders=0)),flush=True)
    c=client_for("A")
    with patch.dict(os.environ,{"KIS_HTTP_BLOCK":"1"}),patch.object(requests,"post",side_effect=AssertionError("no token request")),patch.object(requests,"get",side_effect=AssertionError("no GET")):
        try:c._build_headers("VTTS3012R");raise AssertionError("offline bypass")
        except RuntimeError as exc:assert "offline" in str(exc).lower() or "http" in str(exc).lower()
    print("US_TOKEN_CACHE_OWNER_OFFLINE "+json.dumps(dict(tree=tree,blocked=True,auth=False,orders=0)),flush=True)
