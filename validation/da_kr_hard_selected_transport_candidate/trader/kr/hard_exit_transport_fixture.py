"""Validation-only selected second KR physical fake order boundary.
No real authentication, default activation, source/transport atomicity, or
operating migration. Local actual wrapper bytes before the fake transport.
"""
from __future__ import annotations
from contextlib import contextmanager
from trader.kr.hard_exit_transport_context import ACTIVE as _ACTIVE
from dataclasses import dataclass
from datetime import datetime,timezone
from hashlib import sha256
from threading import get_ident
import json,os,time
import sqlalchemy as sa
from trader.kr.hard_exit_residual_fixture import SelectedResidual,Permit,need,rowone,leg_arms,ack_receipts,_aware
from trader.kr.hard_exit_logical_initial_fixture import _canonical,_digest

_META=sa.MetaData()
physical_receipts=sa.Table("validation_da_hard_second_physical_receipts",_META,
    sa.Column("token",sa.String,primary_key=True),sa.Column("scope",sa.String(64),nullable=False),
    sa.Column("action_key",sa.String(64),nullable=False),sa.Column("attempt_id",sa.String,nullable=False),
    sa.Column("order_id",sa.String,nullable=False),sa.Column("client_key",sa.String,nullable=False),
    sa.Column("request_id",sa.String(32),nullable=False,unique=True),sa.Column("request_sha",sa.String(64),nullable=False),
    sa.Column("tr_id",sa.String,nullable=False),sa.Column("hash_sha",sa.String(64)),
    sa.Column("started_at",sa.String,nullable=False),sa.Column("returned_at",sa.String,nullable=False),
    sa.Column("http_status",sa.Integer,nullable=False),sa.Column("raw",sa.LargeBinary,nullable=False),
    sa.Column("digest",sa.String(64),nullable=False,unique=True),sa.Column("ack_digest",sa.String(64)),
    sa.Column("status",sa.String,nullable=False),sa.CheckConstraint("status IN ('PENDING','APPLIED')"))
_URL="https://openapivts.koreainvestment.com:29443/uapi/domestic-stock/v1/trading/order-cash"
_PATH="/uapi/domestic-stock/v1/trading/order-cash"
_TR="VTTC0011U"

def _strict(data):
    need(type(data) is bytes and 0<len(data)<=65536,"PHYSICAL_BYTES")
    def pairs(items):
        out={}
        for key,value in items:
            need(key not in out,"PHYSICAL_DUPLICATE_JSON")
            out[key]=value
        return out
    def invalid(_):raise ValueError("nonfinite")
    out=json.loads(data.decode("utf-8"),object_pairs_hook=pairs,parse_constant=invalid)
    need(type(out) is dict,"PHYSICAL_OBJECT")
    return out

def _body(api,code):
    return dict(CANO=api.CANO,ACNT_PRDT_CD=api.ACNT_PRDT_CD,PDNO=code,SLL_TYPE="01",
        ORD_QTY="7",ORD_DVSN="01",ORD_UNPR="0",EXCG_ID_DVSN_CD="KRX")

def _receipt_digest(row):
    return _digest(tuple(row[k] for k in ("token","scope","action_key","attempt_id","order_id","client_key",
        "request_id","request_sha","tr_id","hash_sha","started_at","returned_at","http_status"))+(bytes(row["raw"]).hex(),))

def _outer_projection(row,code):
    from trader.kis_wrapper import _attach_order_execution_meta
    need(row["http_status"]==200,"PHYSICAL_HTTP_STATUS")
    raw=_strict(bytes(row["raw"]))
    need(raw.get("rt_cd")=="0" and type(raw.get("output")) is dict
        and not set(raw)&{"_order_execution","submitted_qty","requested_qty","_diag_stub","_stub","_kis_disabled"},"PHYSICAL_RAW_ACK")
    odno=raw["output"].get("ODNO")
    need(type(odno) is str and odno.isascii() and odno.isdigit() and len(odno)==10 and int(odno)>0,"PHYSICAL_ODNO")
    result=_attach_order_execution_meta(raw,side="SELL",code=code,requested_qty=7,submitted_qty=7,sellable_qty=7,kis_env="practice")
    need(result["_order_execution"]==dict(side="SELL",code=code,requested_qty=7,submitted_qty=7,sellable_qty=7,accepted=True,broker_order_id=odno),
        "PHYSICAL_EXECUTION_PROJECTION")
    return result

@dataclass
class _Invocation:
    mode:object
    runtime:object
    permit:Permit
    api:object
    thread:int
    hash_started:bool=False
    hash_done:bool=False
    request_bytes:bytes|None=None
    hash_sha:str|None=None
    header_snapshot:tuple|None=None
    attempted:bool=False
    entered:bool=False
    receipt_digest:str|None=None

    def current(self,api):
        need(_ACTIVE.get() is self and api is self.api and self.runtime.kis is api
            and getattr(api,"_validation_da_second_transport",None) is self and self.thread==get_ident()
            and self.permit.mode is self.mode and self.permit.used and self.permit.plan.runtime is self.runtime,"PHYSICAL_OWNER")

    def before_hash(self,api,body,tr_id,is_sell):
        from trader import kis_wrapper as kw
        self.current(api);need(not self.hash_started,"PHYSICAL_HASH_ONCE");self.hash_started=True
        need(api.env=="practice" and kw.API_BASE_URL.rstrip("/")==_URL.removesuffix(_PATH)
            and type(api.CANO) is str and api.CANO.isascii() and api.CANO.isdigit() and len(api.CANO)==8
            and type(api.ACNT_PRDT_CD) is str and api.ACNT_PRDT_CD.isascii() and api.ACNT_PRDT_CD.isdigit() and len(api.ACNT_PRDT_CD)==2
            and is_sell is True and tr_id==_TR and type(body) is dict and body==_body(api,self.mode.code),"PHYSICAL_HASH_BODY")
        self.request_bytes=kw._json_dumps(body).encode("utf-8")
        self.mode._validate_plan(self.permit.plan,self.runtime)

    def after_hash(self,api,body,tr_id,hk):
        from trader import kis_wrapper as kw
        self.current(api)
        need(self.hash_started and not self.hash_done and tr_id==_TR and
            kw._json_dumps(body).encode("utf-8")==self.request_bytes and body==_body(api,self.mode.code),"PHYSICAL_HASH_LINK")
        optional=(api.env=="practice" and kw.API_BASE_URL.rstrip("/")==_URL.removesuffix(_PATH)
            and os.getenv("KR_PRACTICE_ORDER_HASHKEY_REQUIRED","0")=="0")
        need((optional and hk is None) or (not optional and type(hk) is str and 0<len(hk)<=512
            and hk.isascii() and hk.isprintable() and " " not in hk),"PHYSICAL_HASH_RESULT")
        self.hash_sha=None if hk is None else sha256(hk.encode("ascii")).hexdigest()
        self.hash_done=True

    def capture_headers(self,api,headers):
        self.current(api)
        need(self.hash_done and self.header_snapshot is None and type(headers) is dict
            and all(type(k) is str and type(v) is str for k,v in headers.items()),"PHYSICAL_HEADERS_CAPTURE")
        # Only invocation-local exact equality, no credential persistence or log.
        self.header_snapshot=tuple(sorted(headers.items()))

    def check_headers(self,kwargs):
        headers=kwargs["headers"]
        need(type(headers) is dict and all(type(k) is str and type(v) is str for k,v in headers.items())
            and self.header_snapshot is not None and tuple(sorted(headers.items()))==self.header_snapshot
            and headers.get("tr_id")==_TR and headers.get("custtype")=="P"
            and (headers.get("content-type") or "").startswith("application/json")
            and ((self.hash_sha is None and "hashkey" not in headers) or
                (self.hash_sha is not None and type(headers.get("hashkey")) is str
                 and headers["hashkey"].isascii() and sha256(headers["hashkey"].encode("ascii")).hexdigest()==self.hash_sha)),"PHYSICAL_EXACT_HEADERS")

    def physical(self,api,method,url,timeout,kwargs,rid):
        from trader import kis_wrapper as kw
        from trader.config import get_live_gate_status_fresh
        from trader.kr.session_stop import check_native_http_stop
        self.current(api);need(not self.attempted,"PHYSICAL_ONE_USE");self.attempted=True
        need(self.hash_done and method=="POST" and url==_URL and type(rid) is str and len(rid)==32
            and all(k in "0123456789abcdef" for k in rid) and type(kwargs) is dict and set(kwargs)=={"headers","data"}
            and type(kwargs["data"]) is bytes and kwargs["data"]==self.request_bytes
            and _strict(kwargs["data"])==_body(api,self.mode.code),"PHYSICAL_EXACT_BODY")
        self.check_headers(kwargs)
        # Same original selected writer, new fresh lock/current prueba only
        # after physical wrapper balance sizing/hashkey/quota/rate waits.
        self.mode.recheck_physical(self.runtime,self.permit)
        gate=get_live_gate_status_fresh(reason="kis_order_cash")
        need(gate.allow_live_gate and not gate.force_block_live and not self.runtime._resolve_exit_submit_gate_reasons(code=self.mode.code),"PHYSICAL_CURRENT_GATE")
        kw._assert_orders_allowed("order_cash")
        need(os.getenv("NO_TRADE","0")!="1" and os.getenv("KR_FILL_EVIDENCE_READER_ONLY")!="1","PHYSICAL_NO_TRADE")
        kw._assert_practice_krx_year_end_order_open(api.env,method,_PATH)
        need(kw._order_block_reason(kw.now_kst()) is None,"PHYSICAL_SESSION")
        check_native_http_stop(environment=api.env,method=method,path=_PATH,native_boundary=True,monotonic=time.monotonic)
        need(type(kwargs) is dict and set(kwargs)=={"headers","data"} and kwargs["data"]==self.request_bytes
            and _strict(kwargs["data"])==_body(api,self.mode.code),"PHYSICAL_BODY_RECHECK")
        self.check_headers(kwargs)
        self.mode._validate_plan(self.permit.plan,self.runtime)
        # No DB/source locks across existing I/O; residual scheduling/race
        # interval between last local predicate and function entry remains.
        started=datetime.now(timezone.utc).isoformat();self.entered=True
        try:
            response=api.session.request(method,url,timeout=timeout,**kwargs)
        except Exception:
            raise kw.KisOrderOutcomeUnknown("DA_SELECTED_PHYSICAL_RESULT_UNKNOWN") from None
        returned=datetime.now(timezone.utc).isoformat()
        raw=response.content
        need(type(raw) is bytes and len(raw)<=65536 and type(response.status_code) is int,"PHYSICAL_RESPONSE_CAPTURE")
        row=dict(token=self.permit.token,scope=self.mode.scope_sha,action_key=self.permit.identity.action_key,
            attempt_id=self.permit.claim.attempt_id,order_id=self.permit.order_id,client_key=self.permit.plan.client,
            request_id=rid,request_sha=sha256(self.request_bytes).hexdigest(),tr_id=_TR,hash_sha=self.hash_sha,
            started_at=started,returned_at=returned,http_status=response.status_code,raw=raw)
        digest=_receipt_digest(row)
        with self.mode.engine.begin() as c:
            self.mode.writer_budget(c)
            insert=c.execute(sa.insert(physical_receipts).values(**row,digest=digest,status="PENDING"))
            need(insert.rowcount==1,"PHYSICAL_RECEIPT_INSERT")
        self.receipt_digest=digest
        return response

class SelectedTransport(SelectedResidual):
    def __init__(self,engine,*,scratch_root,position,account,book):
        need(os.environ.get("DA_HARD_TRANSPORT_FIXTURE")=="1","PHYSICAL_SCRATCH_ONLY")
        super().__init__(engine,scratch_root=scratch_root,position=position,account=account,book=book)
        _META.create_all(engine)
        self._physical_permit=None

    def arm_second(self,runtime,plan,claim,order_id):
        need(self._physical_permit is None,"PHYSICAL_MINT_ONCE")
        permit=super().arm_second(runtime,plan,claim,order_id)
        # Only the exact object minted after the actual committed original
        # selected arm is accepted; fabricated dataclass copies and process
        # reconstruction cannot enter this fixture route.
        self._physical_permit=permit
        return permit

    @contextmanager
    def physical_invocation(self,runtime,permit):
        need(type(permit) is Permit and permit is self._physical_permit and permit.mode is self and permit.plan.runtime is runtime and permit.used
            and not permit.ack_captured and not permit.physical_started and _ACTIVE.get() is None
            and getattr(runtime.kis,"_validation_da_second_transport",None) is None,"PHYSICAL_INVOCATION")
        # Burn the permit itself before any invocation, not merely a context
        # flag. No later failed/denied/unknown path can re-enter with this token.
        permit.physical_started=True
        inv=_Invocation(self,runtime,permit,runtime.kis,get_ident())
        token=_ACTIVE.set(inv);runtime.kis._validation_da_second_transport=inv
        try:yield
        finally:
            if getattr(runtime.kis,"_validation_da_second_transport",None) is inv:
                del runtime.kis._validation_da_second_transport
            _ACTIVE.reset(token)

    def recheck_physical(self,runtime,permit):
        need(type(permit) is Permit and permit is self._physical_permit and permit.mode is self and permit.used and permit.physical_started,"PHYSICAL_USED")
        self._validate_plan(permit.plan,runtime)
        with self.engine.begin() as c:
            self._scope_locks(c,permit.identity);self._lock_rows(c,permit.identity,permit.order_id)
            leg=self._own_pending_matrix(c,permit.plan,permit.claim,permit.order_id,unresolved=True)
            arm=rowone(c,sa.select(leg_arms).where(leg_arms.c.action_key==permit.identity.action_key),"PHYSICAL_ARM")
            need(arm["token"]==permit.token and arm["attempt_id"]==permit.claim.attempt_id and arm["leg_sha"]==leg["body_sha"]
                and arm["state"]=="POSSIBLE_SEND","PHYSICAL_ARM_BIND")
            need(c.execute(sa.select(physical_receipts.c.token).where(physical_receipts.c.token==permit.token)).scalar_one_or_none() is None,"PHYSICAL_PRIOR_RECEIPT")
            self._validate_plan(permit.plan,runtime)
        self._validate_plan(permit.plan,runtime)

    def _physical_row(self,c,token,*,lock=False):
        from trader import kis_wrapper as kw
        from types import SimpleNamespace
        account=self.account.split(":")
        need(len(account)==3 and account[0]=="practice" and len(account[1])==8 and len(account[2])==2
            and all(x.isascii() and x.isdigit() for x in account[1:]),"PHYSICAL_ACCOUNT_SCOPE")
        expected=_body(SimpleNamespace(CANO=account[1],ACNT_PRDT_CD=account[2]),self.code)
        expected_sha=sha256(kw._json_dumps(expected).encode("utf-8")).hexdigest()
        query=sa.select(physical_receipts).where(physical_receipts.c.token==token)
        if lock:query=query.with_for_update(nowait=True)
        row=rowone(c,query,"PHYSICAL_RECEIPT")
        need(row["scope"]==self.scope_sha and row["digest"]==_receipt_digest(row)
            and row["tr_id"]==_TR and row["request_sha"]==expected_sha
            and _aware(row["started_at"])<=_aware(row["returned_at"]),"PHYSICAL_RECEIPT_BIND")
        return row

    def capture_ack(self,runtime,permit,response):
        outer_return_at=datetime.now(timezone.utc).isoformat()
        inv=_ACTIVE.get()
        need(type(inv) is _Invocation and inv.mode is self and inv.runtime is runtime and inv.permit is permit
            and permit is self._physical_permit and permit.physical_started and inv.entered and inv.receipt_digest is not None,"PHYSICAL_ACK_WITHOUT_RECEIPT")
        # Call original typed projection on immutable actual returned raw bytes;
        # do not authorize rejection or a fabricated outer wrapper return.
        with self.engine.connect() as c:
            row=self._physical_row(c,permit.token)
            need(row["digest"]==inv.receipt_digest and row["status"]=="PENDING" and row["ack_digest"] is None
                and _canonical(_outer_projection(row,self.code))==_canonical(response),"PHYSICAL_OUTER_ACK")
        return super()._capture_ack_at(runtime,permit,response,outer_return_at)

    def verify_physical_ack(self,c,permit,digest,odno,response):
        need(permit is self._physical_permit and permit.physical_started,"PHYSICAL_ACK_OWNER")
        row=self._physical_row(c,permit.token,lock=True)
        raw=rowone(c,sa.select(ack_receipts).where(ack_receipts.c.digest==digest),"PHYSICAL_OUTER_RECEIPT")
        arm=rowone(c,sa.select(leg_arms).where(leg_arms.c.action_key==permit.identity.action_key),"PHYSICAL_ARM_ACK")
        need(row["status"]=="PENDING" and row["ack_digest"] is None and row["action_key"]==permit.identity.action_key
            and row["attempt_id"]==permit.claim.attempt_id and row["order_id"]==permit.order_id
            and row["client_key"]==permit.plan.client and _canonical(_outer_projection(row,self.code))==_canonical(response)
            and raw["raw_body"]==_canonical(response) and response["output"]["ODNO"]==odno
            and _aware(arm["armed_at"])<=_aware(row["started_at"])<=_aware(row["returned_at"])<=_aware(raw["observed_at"]),"PHYSICAL_ACK_LINK")

    def complete_physical_ack(self,c,permit,digest):
        need(permit is self._physical_permit and permit.physical_started,"PHYSICAL_ACK_OWNER")
        result=c.execute(sa.update(physical_receipts).where(physical_receipts.c.token==permit.token,
            physical_receipts.c.status=="PENDING",physical_receipts.c.ack_digest.is_(None)).values(status="APPLIED",ack_digest=digest))
        need(result.rowcount==1,"PHYSICAL_ACK_CAS")

    def historical_physical_ack(self,c,leg,arm,ack,order):
        row=self._physical_row(c,arm["token"])
        p=_outer_projection(row,self.code)
        need(row["status"]=="APPLIED" and row["ack_digest"]==ack["digest"] and row["action_key"]==leg["action_key"]
            and row["attempt_id"]==leg["attempt_id"] and row["order_id"]==leg["order_id"] and row["client_key"]==leg["client_key"]
            and _canonical(p)==ack["raw_body"] and p["output"]["ODNO"]==order["kis_odno"]
            and _aware(arm["armed_at"])<=_aware(row["started_at"])<=_aware(row["returned_at"])<=_aware(ack["observed_at"]),"PHYSICAL_HISTORY")
