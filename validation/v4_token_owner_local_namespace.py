"""Validation only: NEW original native fake GET, exact shared local account
namespace and current independent V4 writer. NOT KIS authentication, order
permission, broker current date proof or source poll/operating integration."""
import os,copy,json,time,uuid,threading,re
from dataclasses import dataclass,asdict
from datetime import date,datetime,timezone
from hashlib import sha256
from pathlib import Path
from unittest.mock import patch
import requests
import sqlalchemy as sa
from trader.account_state import get_account_key
from trader.us.execution.kis_us_client import KisUSClient
from trader.us.data_provider import USDataProvider
from trader.compact_core_v4.decision_events import Scope
from trader.compact_core_v4.reservation_gateway import IsolatedReservationGateway
from trader.compact_core_v4.recovery_sources import OriginalBalance,CustodyRow,balance_rows_digest

assert os.environ["GITHUB_ACTIONS"]=="true" and os.environ["ALLOW_REAL_ORDER"]=="0"
assert os.environ["CANO"]=="00000000" and os.environ["ACNT_PRDT_CD"]=="01"
ARM=os.environ["V4_TOKEN_ARM"];assert ARM in ("old","fixed")
assert Path.cwd().resolve()==Path(os.environ["RUNNER_TEMP"]).resolve()/("v4-local-token-"+ARM)
dummy={k:(f"fixture-v4-app-{k}",f"fixture-v4-secret-{k}",f"fixture-v4-token-{k}") for k in ("A","B")}
from trader.us.execution import kis_us_client as km
from hashlib import sha1
module=Path(km.__file__).resolve()
assert module==Path(os.environ["TOKEN_SOURCE_ROOT"]).resolve()/"trader/us/execution/kis_us_client.py"
data=module.read_bytes()
assert sha1(b"blob "+str(len(data)).encode()+b"\0"+data).hexdigest()==os.environ["TOKEN_SOURCE_BLOB"]
token_calls=[]
# Exact independently reviewed validation pure parser from 6930: execute
# immutable data-shape definitions only, never its top-level prior capture,
# tests, source context or artifact. New actual source request below.
raw=(Path(os.environ["GITHUB_WORKSPACE"])/"validation/da_native_orderable_source_proof.py").read_text()
VENUES=("NASD","NYSE","AMEX")
start=raw.index("from dataclasses import dataclass,asdict")
end=raw.index("class Source:")
a=raw.index("def inspect(cap,target,now,")
b=raw.index("artifacts=[]",a)
exec(compile(raw[start:end]+raw[a:b],"<exact-6930-pure-validator>","exec"))
scope=Scope("US",get_account_key(env="practice"),date(2026,12,24),"fixture-current-epoch")
assert scope.account=="practice:00000000:01"
account=sha256(scope.account.encode()).hexdigest()
foreign=Scope("US",get_account_key(env="practice",cano="00000001",product_code="01"),scope.trading_date,scope.epoch)
other=sha256(foreign.account.encode()).hexdigest()
engine=sa.create_engine("postgresql+psycopg2://postgres:postgres@127.0.0.1:5432/cc_v4_isolated")
u=engine.url;assert (u.host,u.port,u.database,u.username)==("127.0.0.1",5432,"cc_v4_isolated","postgres")
with engine.connect() as db:
    import ipaddress
    name,role,host,port=db.execute(sa.text("SELECT current_database(),current_user,host(inet_server_addr()),inet_server_port()")).one()
    assert (name,role,port)==("cc_v4_isolated","postgres",5432)
    ip=ipaddress.ip_address(host);assert ip.version==4 and (ip.is_loopback or any(ip in ipaddress.ip_network(x) for x in ("10.0.0.0/8","172.16.0.0/12","192.168.0.0/16")))
    assert sa.inspect(db).get_table_names()==[]
g=IsolatedReservationGateway(engine);g.metadata.create_all(engine)
with engine.begin() as db:
    db.execute(g.writer.insert(),[dict(market="US",account=account,epoch=scope.epoch,term=1),
                                  dict(market="US",account=other,epoch=scope.epoch,term=1)])

def writer(s):
    key=dict(market=s.market,account=sha256(s.account.encode()).hexdigest())
    with engine.connect() as db:
        db.exec_driver_sql("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        row=db.execute(sa.select(g.writer).where(g._where(g.writer,key))).mappings().one_or_none()
        return (row["market"],row["account"],row["epoch"],row["term"]) if row else None
def current(s,term):
    return (s.market,sha256(s.account.encode()).hexdigest(),s.epoch,term)
def scope_digest(s,term,provider_scope):
    return digest(encode([s.market,sha256(s.account.encode()).hexdigest(),s.epoch,s.trading_date.isoformat(),term,
        provider_scope["env"],provider_scope["account_id"],provider_scope["account_product_code"]]))
@dataclass(frozen=True)
class LocalBinding:
    scope_hash:str
    epoch:str
    trade_date:str
    term:int
    context_digest:str
    source_digest:str
def binding_current(b,s,term):
    return (type(b) is LocalBinding and (b.scope_hash,b.epoch,b.trade_date,b.term)==
        (sha256(s.account.encode()).hexdigest(),s.epoch,s.trading_date.isoformat(),term)
        and writer(s)==current(s,term))
def local_matches(p,s):
    return bool(p.get("verified") is True and p.get("market")==s.market and p.get("env")=="practice"
        and p.get("account_id")==sha256(s.account.encode()).hexdigest()
        and p.get("account_product_code")=="01" and p.get("query_trade_date")==s.trading_date.isoformat())

class R:
    status_code=200
    headers={"tr_cont":"D"}
    def __init__(self,body):self.body=copy.deepcopy(body)
    def raise_for_status(self):pass
    def json(self):return copy.deepcopy(self.body)
def rawrow(symbol,venue,qty,orderable):
    return {"ovrs_pdno":symbol,"ovrs_excg_cd":venue,"ovrs_cblc_qty":str(qty),"ord_psbl_qty":str(orderable),"pchs_avg_pric":"100"}
def make_client(credential):
    p=USDataProvider(offline=False,env="practice");assert not p._offline
    c=KisUSClient(env="practice",offline=False);assert not c._offline and c._env=="practice"
    c._base_url="https://broker.invalid";c._cano=os.environ["CANO"];c._acnt_prdt_cd=os.environ["ACNT_PRDT_CD"]
    c._app_key,c._app_secret,_=dummy[credential]
    c._apply_rate_limit=lambda *a,**kw:None;c._stage_max_attempts=1
    p._client=c;assert p._tick_context is None
    return p,c
def run(name,s,term,*,fault=None):
    credential="B" if name=="different_credential" else "A"
    provider,client=make_client(credential)
    if fault=="wrong_cano":client._cano="00000001"
    if fault=="wrong_product":client._acnt_prdt_cd="02"
    if fault=="wrong_env":client._env="real"
    count=[];pages=[];pending=[];matches=[];result=None;capture=None;proof=None;token_before=len(token_calls)
    pre=provider.get_order_lookup_provenance(s.trading_date.isoformat());before=writer(s)
    returned=None;binding=None
    if not local_matches(pre,s):
        status="SOURCE_LOCAL_NAMESPACE_UNPROVEN"
    elif before!=current(s,term):
        status="WRITER_BEFORE_UNPROVEN"
    else:
        local_context=scope_digest(s,term,pre);start_ns=time.monotonic_ns();start_utc=datetime.now(timezone.utc)
        original=client._get
        def post(url,*,json,timeout):
            assert url=="https://broker.invalid"+km.TOKEN_PATH and json.get("grant_type")=="client_credentials"
            who=[k for k,(app,secret,token) in dummy.items() if (json.get("appkey"),json.get("appsecret"))==(app,secret)]
            assert len(who)==1,"unexpected synthetic credential"
            token_calls.append(who[0]);return R({"access_token":dummy[who[0]][2]})
        def get(url,*,headers,params,timeout):
            assert url=="https://broker.invalid/uapi/overseas-stock/v1/trading/inquire-balance"
            assert headers.get("tr_id")=="VTTS3012R" and params["TR_CRCY_CD"]=="USD"
            match=(headers.get("appkey"),headers.get("appsecret"),headers.get("authorization"))==(dummy[credential][0],dummy[credential][1],"Bearer "+dummy[credential][2])
            matches.append(match)
            v=params["OVRS_EXCG_CD"];cur=(params["CTX_AREA_FK200"],params["CTX_AREA_NK200"])
            assert v in VENUES and cur==("","")
            count.append((v,params["CANO"],params["ACNT_PRDT_CD"]))
            rows={"NASD":[rawrow("A","NASD",10,3)],"NYSE":[rawrow("B","NYSE",4,4)],"AMEX":[]}[v]
            if fault=="malformed_page" and v=="NASD":rows=None
            if fault=="alias_conflict" and v=="NASD":rows[0]["sll_psbl_qty"]="1"
            if fault=="missing_declared_venue" and v=="NASD":rows[0].pop("ovrs_excg_cd")
            if fault=="rotate_term" and v=="NASD":
                # Independent actual writer update while source callback
                # runs; pre-read connection is already closed.
                with engine.begin() as db:
                    assert db.execute(g.writer.update().where(g._where(g.writer,dict(market="US",account=account)),g.writer.c.term==term).values(term=term+1)).rowcount==1
            if fault=="product_changed" and v=="NASD":client._acnt_prdt_cd="02"
            resp=R({"rt_cd":"0","output1":rows,"output2":{}} if match else {"rt_cd":"1","msg_cd":"FIXTURE_TOKEN_OWNER","msg1":"synthetic bearer mismatch"})
            body=encode(resp.body)
            pending.append(Page(v,cur,200,"D",time.monotonic_ns(),body,digest(body)))
            return resp
        def observed(path,headers,params,**kw):
            n=len(pending);out=original(path,headers,params,**kw)
            assert len(pending)==n+1 and path=="/uapi/overseas-stock/v1/trading/inquire-balance"
            p=pending[-1];b=json.loads(p.body);assert out.get("rt_cd")=="0" and out.get("output1")==b["output1"]
            assert out["_response_meta"]["tr_cont"]==p.continuation
            pages.append(p);return out
        with patch.object(client,"_get",side_effect=observed),patch.object(requests,"get",side_effect=get),patch.object(requests,"post",side_effect=post),patch.object(requests.sessions.Session,"request",side_effect=AssertionError("no HTTP")):
            returned=client.get_us_balance(force_refresh=True)
        end_ns=time.monotonic_ns();end_utc=datetime.now(timezone.utc)
        capture=Capture(local_context,uuid.uuid4().hex,start_ns,end_ns,tuple(pages),returned["balance_complete"] is True)
        post=provider.get_order_lookup_provenance(s.trading_date.isoformat());after=writer(s)
        if not local_matches(post,s) or post!=pre or any(c!=(v,"00000000","01") for c in count for v in (c[0],)):
            status="SOURCE_LOCAL_NAMESPACE_CHANGED"
        elif after!=before or after!=current(s,term):
            status="WRITER_CHANGED_AFTER_SOURCE"
        else:
            assert capture.context==scope_digest(s,term,post) and tuple(x[0] for x in count)==VENUES
            aa=inspect(capture,"A",time.monotonic_ns(),expected_route_venue="NASD")
            bb=inspect(capture,"B",time.monotonic_ns(),expected_route_venue="NYSE")
            if aa!=("NASD",10,3) or bb!=("NYSE",4,4):
                status="STRICT_RAW_ROSTER_UNPROVEN"
            else:
                rows=(CustodyRow("A",aa[1],aa[2]),CustodyRow("B",bb[1],bb[2]))
                # These exact fields are locally bound before/after this NEW
                # actual synthetic source. Keep source unverified; never use
                # the provider's local verified label as broker authentication.
                proof=OriginalBalance(s.market,sha256(s.account.encode()).hexdigest(),s.epoch,s.trading_date,end_utc,
                    "fixture_unverified_local_namespace",False,True,True,rows,balance_rows_digest(rows))
                assert not proof.verified(market=s.market,account_scope=account,epoch=s.epoch,trade_date=s.trading_date,started=start_utc,ended=end_utc)
                binding=LocalBinding(sha256(s.account.encode()).hexdigest(),s.epoch,s.trading_date.isoformat(),term,
                    local_context,digest(encode(asdict(capture))))
                assert binding_current(binding,s,term)
                status="LOCAL_NAMESPACE_AND_WRITER_ONLY"
    assert all(x is None or x=="00000000" for v,x,y in count)
    assert len(count) in (0,3)
    print("V4_LOCAL_BALANCE_TOKEN_NAMESPACE "+encode(dict(case=name,status=status,arm=ARM,token_issuances=len(token_calls)-token_before,all_current_dummy_headers_match=all(matches) if matches else None,fake_gets=len(count),scope_hash=sha256(s.account.encode()).hexdigest(),
        writer_before=before,writer_after=writer(s),term=term,local_proof_only=proof is not None,typed_digest=proof.rows_sha256 if proof else None,
        source_capture_digest=digest(encode(asdict(capture))) if capture else None,
        generic_complete=returned["balance_complete"] if returned is not None else None,broker_authenticated=False,order_authority=False,real_orders=0)),flush=True)
    return status,proof,binding

try:
    expected={
        "valid":("LOCAL_NAMESPACE_AND_WRITER_ONLY",True),
        "different_credential":(("STRICT_RAW_ROSTER_UNPROVEN",False) if ARM=="old" else ("LOCAL_NAMESPACE_AND_WRITER_ONLY",True)),
        "return_to_A":("LOCAL_NAMESPACE_AND_WRITER_ONLY",True),
        "wrong_cano":("SOURCE_LOCAL_NAMESPACE_UNPROVEN",False),
        "wrong_product":("SOURCE_LOCAL_NAMESPACE_UNPROVEN",False),
        "wrong_env":("SOURCE_LOCAL_NAMESPACE_UNPROVEN",False),
        "foreign_scope":("SOURCE_LOCAL_NAMESPACE_UNPROVEN",False),
        "stale_term":("WRITER_BEFORE_UNPROVEN",False),
        "malformed_page":("STRICT_RAW_ROSTER_UNPROVEN",False),
        "alias_conflict":("STRICT_RAW_ROSTER_UNPROVEN",False),
        "missing_declared_venue":("STRICT_RAW_ROSTER_UNPROVEN",False),
        "product_changed":("SOURCE_LOCAL_NAMESPACE_CHANGED",False),
        "rotate_term":("WRITER_CHANGED_AFTER_SOURCE",False),
        "old_term1_after_rotation":("WRITER_BEFORE_UNPROVEN",False),
        "fresh_term2":("LOCAL_NAMESPACE_AND_WRITER_ONLY",True),
    }
    original_binding=None
    for name,(want,has) in expected.items():
        s=foreign if name=="foreign_scope" else scope
        term=2 if name in ("stale_term","fresh_term2") else 1
        fault=name if name not in ("valid","different_credential","return_to_A","foreign_scope","stale_term","old_term1_after_rotation","fresh_term2") else None
        status,proof,binding=run(name,s,term,fault=fault)
        assert (status,proof is not None)==(want,has),(name,status)
        if name=="valid":original_binding=binding
        if name=="fresh_term2":
            assert original_binding is not None and not binding_current(original_binding,scope,1) and not binding_current(original_binding,scope,2)
            assert binding_current(binding,scope,2) and binding.source_digest!=original_binding.source_digest
            print("V4_LOCAL_BALANCE_TOKEN_OLD_TERM "+encode(dict(old_term=1,current_term=2,old_binding_denied=True,new_independent_binding=True,broker_authenticated=False,order_authority=False)),flush=True)
    assert writer(scope)==current(scope,2) and writer(foreign)==current(foreign,1)
    assert len(token_calls)==(1 if ARM=="old" else 2)
    with engine.connect() as db:
        for t in (g.actions,g.attempts,g.reservations,g.custody,g.ack_bindings,g.receipts,g.dispatch_journal,g.balance_poll_state):
            assert db.execute(sa.select(sa.func.count()).select_from(t)).scalar_one()==0,t.name
finally:
    g.metadata.drop_all(engine);engine.dispose()
