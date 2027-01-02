"""Validation-only durable KR source read/debt and event fence. No broker auth."""
from dataclasses import dataclass
from contextlib import contextmanager
from datetime import datetime,timezone,timedelta
from hashlib import sha256
from math import isfinite
from threading import Lock
from time import monotonic_ns
from uuid import uuid4
import json,re
import sqlalchemy as sa
from .decision_events import Scope,Lane
from .durable_decision_inbox import IsolatedDurableDecisionInbox
from .decision_payload import encode,event_identity,decode
from .decision_inputs import bind_completed_bar
from .native_minute_overlap_diagnostic import _Page,_Stage,_canonical,_loads,_sha,_aware,KST
from .completed_bars import MINUTE

class SourceDebtUnproven(Exception):
    """Escapes the whole economic transaction so all candidate DML rolls back."""
def _lock_busy(exc):
    orig=getattr(exc,"orig",None)
    return getattr(orig,"pgcode",None)=="55P03" or getattr(orig,"sqlstate",None)=="55P03"
def _bounded(c):
    # Source-only short transactions. Existing tighter timeouts stay tighter.
    c.execute(sa.text("""SELECT set_config('lock_timeout',
        (CASE WHEN setting::integer=0 THEN 25 ELSE least(25,setting::integer) END)::text||'ms',true)
        FROM pg_settings WHERE name='lock_timeout'"""))
    c.execute(sa.text("""SELECT set_config('statement_timeout',
        (CASE WHEN setting::integer=0 THEN 75 ELSE least(75,setting::integer) END)::text||'ms',true)
        FROM pg_settings WHERE name='statement_timeout'"""))
def _hex(v,n=64):return type(v) is str and re.fullmatch(f"[0-9a-f]{{{n}}}",v) is not None
def source_mode_key(scope):return IsolatedDurableDecisionInbox.key(scope,Lane.ENTRY)
def source_evidence(base,witness):
    if not _hex(base) or not _hex(witness):raise SourceDebtUnproven()
    return _sha(_canonical(["KR_SOURCE_DEBT_FIXTURE_V1",base,witness]))
def _scope(scope):
    return dict(market=scope.market,account_sha256=_sha(scope.account),epoch=scope.epoch,trade_date=scope.trading_date.isoformat())
@dataclass(frozen=True)
class _ReadTicket:
    symbol:str;nonce:str;read_token:str;read_seq:int;revision:int;generation:str
@dataclass(frozen=True)
class _Witness:
    symbol:str;identity:str;event_digest:str;digest:str;canonical_body:str
@dataclass(frozen=True)
class _CashRequest:
    connection:object
    transaction:object
    claim:object
    witness:_Witness
    action_key:str
    attempt_id:str
    client_key:str
    qty:int
    writer_term:int
@dataclass(frozen=True)
class _RawCapture:
    ticket:_ReadTicket
    symbol:str
    params:str
    raw:bytes
    response:object
    ordinal:int
    mono:int
    host_at:datetime
    market_boundary:datetime

class _DynamicFixtureCaptureCatalog:
    """Finite actual LOCAL FAKE transport capture only, never an auth boundary."""
    def __init__(self,scope,symbols,generation="fixture-actual-kr-source-debt"):
        if (not isinstance(scope,Scope) or scope.market!="KR" or not isinstance(symbols,frozenset) or len(symbols)!=8
                or not all(type(s) is str and re.fullmatch("[0-9]{6}",s) for s in symbols)):
            raise ValueError("exact local fixture scope")
        self._scope=scope;self._source="KIS_FHKST03010200";self._generation=generation
        self.symbols=symbols;self._guard=Lock();self._ordinal=0;self._pages={};self._pending={};self._debt=None
    def bind(self,debt):
        if self._debt is not None or debt.scope!=self._scope or debt.source_generation!=self._generation:
            raise ValueError("fixture already bound")
        self._debt=debt
    def capture_raw(self,ticket,symbol,*,params,tr_id,url,raw,response,market_boundary):
        # Called from actual fake session.request, not from returned rows or at save.
        if (self._debt is None or self._debt.ticket(symbol) is not ticket or type(ticket) is not _ReadTicket
                or symbol!=ticket.symbol or symbol not in self.symbols or tr_id!="FHKST03010200"
                or not url.endswith("/uapi/domestic-stock/v1/quotations/inquire-time-itemchartprice")
                or type(params) is not dict or set(params)!={"fid_cond_mrkt_div_code","fid_input_iscd","fid_input_hour_1","fid_pw_data_incu_yn","fid_etc_cls_code"}
                or params["fid_cond_mrkt_div_code"]!="J" or params["fid_input_iscd"]!=symbol
                or params["fid_pw_data_incu_yn"]!="Y" or params["fid_etc_cls_code"]!=""
                or type(params["fid_input_hour_1"]) is not str or re.fullmatch("[0-9]{6}",params["fid_input_hour_1"]) is None
                or type(raw) is not bytes or not 0<len(raw)<=65536 or getattr(response,"content",None)!=raw
                or getattr(response,"status_code",None)!=200 or not _aware(market_boundary)):
            raise ValueError("unproven actual local fake capture")
        with self._guard:
            if self._ordinal>=128:raise ValueError("fixture capture cap; no complete session claim")
            self._ordinal+=1
            cap=_RawCapture(ticket,symbol,_canonical(params),raw,response,self._ordinal,monotonic_ns(),datetime.now(timezone.utc),market_boundary)
            self._pending[cap.ordinal]=cap
        return cap
    def finish_capture(self,cap,parsed,observed,record_cls):
        if (type(cap) is not _RawCapture or self._debt.ticket(cap.symbol) is not cap.ticket
                or cap.response.content!=cap.raw or cap.response.status_code!=200 or not _aware(observed)
                or observed<cap.market_boundary or observed.astimezone(KST).date()!=self._scope.trading_date):
            raise ValueError("unproven actual fake parser observation")
        pid=getattr(cap.response,"_nullim_http_request_id",None)
        if not _hex(pid,32):raise ValueError("missing original native UUID")
        body=_loads(cap.raw.decode("utf-8"))
        if type(body) is not dict or body.get("rt_cd")!="0" or type(body.get("output2")) is not list or type(parsed) is not list:
            raise ValueError("unproven actual native body")
        raw=body["output2"]
        if not 1<=len(raw)==len(parsed)<=30:raise ValueError("partial fake native page")
        rows=[];last=None
        from trader.kr.opening_bar_contract import clean_completed_bars
        cleaned=clean_completed_bars(parsed,observed)
        if len(cleaned)!=len(parsed):raise ValueError("native parser membership gap")
        stamps={datetime.fromisoformat(x["timestamp"]).strftime("%H%M%S"):x["timestamp"] for x in cleaned}
        for n,p in zip(raw,parsed):
            if (type(n) is not dict or set(n)!={"stck_bsop_date","stck_cntg_hour","stck_prpr","cntg_vol","stck_oprc","stck_hgpr","stck_lwpr"}
                    or not all(type(v) is str for v in n.values()) or n["stck_bsop_date"]!=self._scope.trading_date.strftime("%Y%m%d")):
                raise ValueError("unproven original native row")
            start=datetime.strptime(n["stck_bsop_date"]+n["stck_cntg_hour"],"%Y%m%d%H%M%S").replace(tzinfo=KST)
            o,h,l,px,v=(float(n[k]) for k in ("stck_oprc","stck_hgpr","stck_lwpr","stck_prpr","cntg_vol"))
            if (not all(isfinite(x) and x>0 for x in (o,h,l,px,v)) or not v.is_integer()
                    or not l<=min(o,px)<=max(o,px)<=h or start.second or start+MINUTE>cap.market_boundary
                    or last is not None and start<=last):
                raise ValueError("unproven full actual native row")
            last=start
            expected=dict(time=n["stck_cntg_hour"],price=px,volume=v,_kis_http_observation_id=pid,date=n["stck_bsop_date"],open=o,high=h,low=l,close=px)
            if _canonical(p)!=_canonical(expected) or stamps.get(p["time"])!=start.isoformat():
                raise ValueError("original parser row membership mismatch")
            rows.append(_canonical(dict(expected,timestamp=start.isoformat())))
        page=_Page(pid,cap.symbol,cap.ordinal,cap.mono,cap.host_at,observed,sha256(cap.raw).hexdigest(),tuple(rows),cap.ticket.read_token)
        with self._guard:
            if self._pending.get(cap.ordinal) is not cap or pid in self._pages:raise ValueError("capture replay")
            del self._pending[cap.ordinal];self._pages[pid]=page
        return tuple(record_cls(row,page.sequence(i),page.observed_at,True) for i,row in enumerate(page.rows))
    def ticket_pages(self,ticket):
        if self._debt.ticket(ticket.symbol) is not ticket:return None
        with self._guard:
            return (tuple(p for p in self._pages.values() if p.read_token==ticket.read_token and p.symbol==ticket.symbol),
                any(c.ticket is ticket for c in self._pending.values()))
    def verify(self,record,symbol):
        raw=_loads(record.raw_json)
        if type(raw) is not dict:return None
        pid=raw.get("_kis_http_observation_id")
        if not _hex(pid,32):return None
        with self._guard:p=self._pages.get(pid)
        if p is None or p.symbol!=symbol or record.original_observed_at!=p.observed_at:return None
        idx=record.sequence-p.ordinal*32
        if not 0<=idx<len(p.rows) or record.raw_json!=p.rows[idx] or _canonical(raw)!=p.rows[idx]:return None
        return raw,p,idx

def source_tables(md):
    """Empty validation-only metadata; no production schema or migration."""
    names=("cc_v4_iso_kr_minute_source_mode","cc_v4_iso_kr_minute_source_debt","cc_v4_iso_kr_minute_source_event")
    if all(n in md.tables for n in names):return tuple(md.tables[n] for n in names)
    if any(n in md.tables for n in names):raise ValueError("partial source metadata")
    mode=sa.Table(names[0],md,sa.Column("lane_key",sa.String(64),primary_key=True),
        sa.Column("market",sa.String,nullable=False),sa.Column("account_sha256",sa.String(64),nullable=False),
        sa.Column("epoch",sa.String,nullable=False),sa.Column("trade_date",sa.String,nullable=False),
        sa.Column("nonce",sa.String(32),nullable=False),sa.Column("mode",sa.String,nullable=False),
        sa.Column("source_generation",sa.String,nullable=False))
    state=sa.Table("cc_v4_iso_kr_minute_source_debt",md,
        sa.Column("lane_key",sa.String(64),primary_key=True),sa.Column("symbol",sa.String,primary_key=True),
        sa.Column("market",sa.String,nullable=False),sa.Column("account_sha256",sa.String(64),nullable=False),
        sa.Column("epoch",sa.String,nullable=False),sa.Column("trade_date",sa.String,nullable=False),
        sa.Column("source_id",sa.String,nullable=False),sa.Column("source_generation",sa.String,nullable=False),
        sa.Column("writer_term",sa.Integer,nullable=False),sa.Column("owner_id",sa.String,nullable=False),
        sa.Column("owner_generation",sa.String,nullable=False),sa.Column("owner_term",sa.Integer,nullable=False),
        sa.Column("nonce",sa.String(32),nullable=False),sa.Column("state",sa.String,nullable=False),
        sa.Column("read_seq",sa.Integer,nullable=False),sa.Column("read_token",sa.String(32),nullable=False),
        sa.Column("revision",sa.Integer,nullable=False),sa.Column("plan_digest",sa.String(64)),
        sa.Column("reason",sa.String,nullable=False))
    links=sa.Table("cc_v4_iso_kr_minute_source_event",md,
        sa.Column("identity",sa.String(64),primary_key=True),sa.Column("lane_key",sa.String(64),nullable=False),
        sa.Column("symbol",sa.String,nullable=False),sa.Column("event_digest",sa.String(64),nullable=False),
        sa.Column("nonce",sa.String(32),nullable=False),sa.Column("revision",sa.Integer,nullable=False),
        sa.Column("body",sa.JSON,nullable=False),sa.Column("witness_digest",sa.String(64),nullable=False))

    return mode,state,links

def scope_mode_present(c,table,key):
    return c.execute(sa.select(table.c.lane_key).where(table.c.lane_key==key)).first() is not None

class _SourceDebtDiagnostic:
    """Exact selected owned KR fixture. Source row-only pre-read CAS, no real orders."""
    def __init__(self,source):
        from .owned_native_minute_entry import IsolatedOwnedNativeMinuteEntry
        from .kr_session_runtime import IsolatedKRSessionRuntime
        # Keep exact private fixture selector, no caller supplied source authority.
        if (type(source) is not IsolatedOwnedNativeMinuteEntry or type(source._rt) is not IsolatedKRSessionRuntime
                or source._owner is not None or source._scope.market!="KR" or type(source._overlap_catalog) is not _DynamicFixtureCaptureCatalog
                or source._rt._gateway.engine.dialect.name!="postgresql"):
            raise ValueError("exact fresh isolated KR source fixture required")
        self.source=source;self.rt=source._rt;self.scope=source._scope;self.engine=self.rt._gateway.engine
        self.generation=source._overlap_catalog._generation;self.source_id=source._source;self.source_generation=self.generation
        self.nonce=uuid4().hex;self.key=self.rt._inbox.key(self.scope,Lane.ENTRY)
        self.md=self.rt._gateway.metadata;self.mode,self.state,self.links=source_tables(self.md)
        self._mode_active=False
        self._continuation=None;self._guard=Lock();self._tickets={};self._pending_reads=set();self._staged_commits={};self._local_current={};self._local_links={};self._cash_requests={};self._owner_token=None;self._owner_bound=None
        self._fixture_after_begin_commit=None
        self._fixture_after_complete_commit=None
    def _mode_fields(self):return dict(lane_key=self.key,**_scope(self.scope),nonce=self.nonce,mode="KR_SOURCE_DEBT_FIXTURE_V1",source_generation=self.generation)
    def _mode_current(self,c):
        row=c.execute(sa.select(self.mode).where(self.mode.c.lane_key==self.key)).mappings().one_or_none()
        return row is not None and all(row[k]==v for k,v in self._mode_fields().items())
    def activate(self):
        if self._mode_active or self.source._owner is not None:return False
        try:
            with self.engine.begin() as c:
                _bounded(c)
                if scope_mode_present(c,self.mode,self.key):return False
                e=self.rt._inbox.events
                if c.execute(sa.select(e.c.id).where(e.c.lane_key==self.key).limit(1)).first():return False
                c.execute(self.mode.insert().values(**self._mode_fields()))
            self._mode_active=True;return True
        except (sa.exc.SQLAlchemyError,RuntimeError):return False
    def attach(self):
        # Explicit disposable fixture only; no schema create or alteration here.
        if not self._mode_active or self.source._owner is not None or getattr(self.source,"_source_debt",None) is not None:
            raise ValueError("already bound")
        if self.rt._buy._source_debt_fence is not None or self.rt._buy_fence._source_debt_fence is not None or self.rt._cash_gate._source_debt_fence is not None:
            raise ValueError("bound guard")
        self.source._overlap_catalog.bind(self)
        self.source._source_debt=self;self.rt._buy._source_debt_fence=self;self.rt._buy_fence._source_debt_fence=self;self.rt._cash_gate._source_debt_fence=self
    def ticket(self,symbol):
        with self._guard:return self._tickets.get(symbol)
    def _owner_fields(self,owner,*,bind=False):
        if owner is None or self.source._owner is not owner or not self.source._current(owner):return None
        w=owner._bridge._supervisor.owner
        if w.scope!=self.scope:return None
        token=owner._driver_token
        if token is None:return None
        fields=dict(owner_id=w.owner_id,owner_generation=w.generation,owner_term=w.term)
        with self._guard:
            if self._owner_bound is None and bind:self._owner_bound=dict(fields);self._owner_token=token
            if self._owner_token is not token or self._owner_bound!=fields:return None
        return dict(_scope(self.scope),source_id=self.source_id,source_generation=self.generation,
            writer_term=self.rt._writer_term,nonce=self.nonce,**fields)
    def _where(self,symbol):
        return sa.and_(self.state.c.lane_key==self.key,self.state.c.symbol==symbol)
    def _row(self,c,symbol,*,share=False,exclusive=False):
        q=sa.select(self.state).where(self._where(symbol))
        if share:q=q.with_for_update(read=True,nowait=True)
        elif exclusive:q=q.with_for_update(nowait=True)
        return c.execute(q).mappings().one_or_none()
    @staticmethod
    def _matches(row,fields):return row is not None and fields is not None and all(row[k]==v for k,v in fields.items())
    def begin(self,owner,st,symbol):
        fields=self._owner_fields(owner,bind=True)
        if fields is None or symbol not in self.source._names or st.blocked:return "MINUTE_SOURCE_OWNER_UNPROVEN",None
        with self._guard:
            if symbol in self._tickets:return "MINUTE_SOURCE_MARKER_BUSY",None
        token=uuid4().hex;ticket=None
        try:
            with self.engine.begin() as c:
                _bounded(c)
                if not self._mode_current(c):return "MINUTE_SOURCE_MARKER_UNPROVEN",None
                old=self._row(c,symbol,exclusive=True)
                if old is None:
                    if st.window is not None or st.overlap_index:return "MINUTE_SOURCE_MARKER_UNPROVEN",None
                    e=self.rt._inbox.events
                    if c.execute(sa.select(e.c.id).where(e.c.lane_key==self.key,e.c.symbol==symbol).limit(1)).first():
                        return "MINUTE_SOURCE_PRIOR_HISTORY_UNPROVEN",None
                    seq=1;rev=0
                    c.execute(self.state.insert().values(lane_key=self.key,symbol=symbol,**fields,state="READING",
                        read_seq=seq,read_token=token,revision=rev,plan_digest=None,reason="ACTUAL_SOURCE_READ_PENDING"))
                else:
                    if not self._matches(old,fields) or old["state"]!="CURRENT" or old["revision"]!=len(st.overlap_index):
                        return "MINUTE_SOURCE_MARKER_UNPROVEN",None
                    seq=old["read_seq"]+1;rev=old["revision"]
                    changed=c.execute(self.state.update().where(self._where(symbol),self.state.c.read_token==old["read_token"],
                        self.state.c.read_seq==old["read_seq"],self.state.c.nonce==self.nonce,self.state.c.state=="CURRENT").values(
                        state="READING",read_seq=seq,read_token=token,reason="ACTUAL_SOURCE_READ_PENDING"))
                    if changed.rowcount!=1:raise SourceDebtUnproven()
                ticket=_ReadTicket(symbol,self.nonce,token,seq,rev,self.generation)
            # Simulated unknown postcommit response only fixture; no callback
            # under DB lock. Never invoke real/fake source on uncertain commit.
            if self._fixture_after_begin_commit is not None:self._fixture_after_begin_commit(ticket)
        except (sa.exc.SQLAlchemyError,SourceDebtUnproven,RuntimeError) as exc:
            return ("MINUTE_SOURCE_MARKER_BUSY" if _lock_busy(exc) else "MINUTE_SOURCE_MARKER_UNPROVEN"),None
        if self._owner_fields(owner)!=fields:return "MINUTE_SOURCE_OWNER_UNPROVEN",None
        with self._guard:
            self._tickets[symbol]=ticket;self._pending_reads.add(ticket.read_token)
        return "MINUTE_SOURCE_READING",ticket
    def clear_local(self,ticket):
        with self._guard:
            if self._tickets.get(ticket.symbol) is ticket:
                self._tickets.pop(ticket.symbol);self._pending_reads.discard(ticket.read_token);self._staged_commits.pop(ticket.read_token,None)
        if self._continuation is not None:self._continuation.signal(ticket)
    def commit_local(self,owner,ticket):
        # Only after the original private window/index publication. Source row
        # may be CURRENT already, but economic guard denies while pending.
        fields=self._owner_fields(owner)
        if fields is None:return False
        with self._guard:
            staged=self._staged_commits.get(ticket.read_token)
            if self._tickets.get(ticket.symbol) is not ticket or ticket.read_token not in self._pending_reads or staged is None:return False
            current,links=staged;known=dict(self._local_links.get(ticket.symbol,{}))
            if any(w.identity in known for w in links) or len(known)+len(links)>390:return False
            known.update((w.identity,w) for w in links)
            self._local_links[ticket.symbol]=known;self._local_current[ticket.symbol]=current;self._pending_reads.remove(ticket.read_token)
        if self._continuation is not None:self._continuation.signal(ticket)
        return True
    @contextmanager
    def cash_request(self,c,claim,witness,identity,attempt_id,client_key,qty,writer_term):
        if c.engine is not self.engine or not c.in_transaction() or claim.scope!=self.scope or claim.lane is not Lane.ENTRY or type(witness) is not _Witness:
            raise SourceDebtUnproven()
        req=_CashRequest(c,c.get_transaction(),claim,witness,identity.action_key,attempt_id,client_key,qty,writer_term)
        with self._guard:self._cash_requests[id(req)]=req
        try:yield req
        finally:
            with self._guard:self._cash_requests.pop(id(req),None)
    def consume_cash(self,c,req,scope,identity,symbol,attempt_id,client_key,qty,writer_term):
        if type(req) is not _CashRequest:return False
        with self._guard:
            if self._cash_requests.get(id(req)) is not req:return False
            self._cash_requests.pop(id(req))
        return (c is req.connection and c.get_transaction() is req.transaction and c.in_transaction()
            and scope==self.scope==req.claim.scope and req.claim.lane is Lane.ENTRY
            and symbol==req.claim.item.event.symbol==req.witness.symbol and req.claim.identity==req.witness.identity
            and encode(req.claim.item)[1]==req.witness.event_digest and identity.action_key==req.action_key
            and (attempt_id,client_key,qty,writer_term)==(req.attempt_id,req.client_key,req.qty,req.writer_term)
            and self._mode_current(c))
    def _ticket_row(self,c,owner,ticket):
        fields=self._owner_fields(owner)
        if not self._mode_current(c):raise SourceDebtUnproven()
        old=self._row(c,ticket.symbol,exclusive=True)
        if not self._matches(old,fields) or (old["state"],old["read_seq"],old["read_token"],old["revision"])!=("READING",ticket.read_seq,ticket.read_token,ticket.revision):
            raise SourceDebtUnproven()
        return old,fields
    def attest_reading(self,ticket):
        # Fixture's actual fake transport calls this read-only after begin
        # success; ensures no GET happened before durable READING CAS.
        if type(ticket) is not _ReadTicket or self.ticket(ticket.symbol) is not ticket:return False
        with self.engine.connect() as c:
            row=self._row(c,ticket.symbol)
            return row is not None and (row["state"],row["nonce"],row["read_token"],row["read_seq"])==("READING",ticket.nonce,ticket.read_token,ticket.read_seq)
    def reject(self,owner,ticket,status):
        if type(ticket) is not _ReadTicket or self.ticket(ticket.symbol) is not ticket:return False
        known=status=="MINUTE_REBUILD_REQUIRED"
        try:
            with self.engine.begin() as c:
                _bounded(c);fields=self._owner_fields(owner)
                if not self._mode_current(c):raise SourceDebtUnproven()
                old=self._row(c,ticket.symbol,exclusive=True)
                if (not self._matches(old,fields) or old["read_token"]!=ticket.read_token or old["read_seq"]!=ticket.read_seq
                        or old["state"] not in ("READING","CURRENT") or old["revision"]<ticket.revision):
                    raise SourceDebtUnproven()
                changed=c.execute(self.state.update().where(self._where(ticket.symbol),self.state.c.nonce==ticket.nonce,
                    self.state.c.state==old["state"],self.state.c.read_token==ticket.read_token).values(
                    state="BLOCKED" if known else "UNPROVEN",reason=status))
                if changed.rowcount!=1:raise SourceDebtUnproven()
            return True
        except (SourceDebtUnproven,sa.exc.SQLAlchemyError,RuntimeError):return False
    def complete(self,owner,ticket,stage,staged):
        if type(ticket) is not _ReadTicket or self.ticket(ticket.symbol) is not ticket or type(stage) is not _Stage:return False
        try:
            revision=len(stage.index)
            if revision!=ticket.revision+len(stage.bars) or not 1<=revision<=390 or stage.high is None:
                return False
            logical=dict(index=[[at.isoformat(),m.semantic,m.original,m.last] for at,m in stage.index],
                high=[stage.high.sequence,stage.high.observed_at.isoformat(),stage.high.ordinal,stage.high.mono,stage.high.page_id])
            plan_digest=_sha(_canonical(logical))
            packets=();new_links=[]
            if staged is not None:
                _,packets,opening=staged
                if opening:packets=packets[-1:]
            with self.engine.begin() as c:
                _bounded(c);old,fields=self._ticket_row(c,owner,ticket)
                for b,win in packets:
                    for item in bind_completed_bar(b,win,self.rt._workset):
                        ident=event_identity(item);_,digest=encode(item)
                        body=dict(version="KR_SOURCE_DEBT_FIXTURE_V1",lane_key=self.key,symbol=ticket.symbol,
                            identity=ident,event_digest=digest,bar_start=b.start.isoformat(),
                            original_observed_at=b.event.observed_at.isoformat(),revision=revision,plan_digest=plan_digest,**fields)
                        body_text=_canonical(body);witness=_sha(body_text)
                        new_links.append(_Witness(ticket.symbol,ident,digest,witness,body_text))
                        # Immutable exact event link, before original durable
                        # offer (no lane lock while source row is owned).
                        if c.execute(sa.select(self.links.c.identity).where(self.links.c.identity==ident)).first():
                            raise SourceDebtUnproven()
                        c.execute(self.links.insert().values(identity=ident,lane_key=self.key,symbol=ticket.symbol,event_digest=digest,
                            nonce=ticket.nonce,revision=revision,body=body,witness_digest=witness))
                changed=c.execute(self.state.update().where(self._where(ticket.symbol),self.state.c.nonce==ticket.nonce,
                    self.state.c.state=="READING",self.state.c.read_token==ticket.read_token).values(
                    state="CURRENT",revision=revision,plan_digest=plan_digest,reason="QUALIFIED_LOCAL_SOURCE_PLAN"))
                if changed.rowcount!=1:raise SourceDebtUnproven()
            if self._fixture_after_complete_commit is not None:self._fixture_after_complete_commit(ticket)
            if self._owner_fields(owner)!=fields:return False
            with self._guard:self._staged_commits[ticket.read_token]=((ticket.read_seq,ticket.read_token,revision,plan_digest),tuple(new_links))
            return True
        except (SourceDebtUnproven,sa.exc.SQLAlchemyError,RuntimeError,ValueError,TypeError,KeyError,ArithmeticError):return False
    def _witness(self,c,item,identity,event_digest,*,lock=False):
        e=item.event;symbol=e.symbol
        if (e.scope!=self.scope or item.lane is not Lane.ENTRY or item.bar is None or item.window is None
                or e.source_id!=self.source_id or e.generation!=self.generation or event_identity(item)!=identity
                or encode(item)[1]!=event_digest):return None
        owner=self.source._owner;fields=self._owner_fields(owner)
        if fields is None or not self.source._valid_entry(symbol,identity,event_digest) or not self._mode_current(c):return None
        row=self._row(c,symbol,share=lock)
        if (not self._matches(row,fields) or row["state"]!="CURRENT" or type(row["revision"]) is not int
                or not 1<=row["revision"]<=390 or not _hex(row["plan_digest"])):return None
        with self._guard:
            active=self._tickets.get(symbol)
            if active is not None and active.read_token in self._pending_reads:return None
            if self._local_current.get(symbol)!=(row["read_seq"],row["read_token"],row["revision"],row["plan_digest"]):return None
            local_link=self._local_links.get(symbol,{}).get(identity)
            if local_link is None:return None
        link=c.execute(sa.select(self.links).where(self.links.c.identity==identity,self.links.c.lane_key==self.key,
            self.links.c.symbol==symbol,self.links.c.event_digest==event_digest,self.links.c.nonce==self.nonce)).mappings().one_or_none()
        if link is None or type(link["revision"]) is not int or not 1<=link["revision"]<=row["revision"]:return None
        body=link["body"]
        expected=dict(version="KR_SOURCE_DEBT_FIXTURE_V1",lane_key=self.key,symbol=symbol,identity=identity,event_digest=event_digest,
            revision=link["revision"],bar_start=item.bar.start.isoformat(),original_observed_at=e.observed_at.isoformat(),**fields)
        if (type(body) is not dict or set(body)!=set(expected)|{"plan_digest"}
                or any(body[k]!=v for k,v in expected.items()) or not _hex(body["plan_digest"])
                or not _hex(link["witness_digest"]) or _sha(_canonical(body))!=link["witness_digest"]
                or self._owner_fields(owner)!=fields or not self.source._valid_entry(symbol,identity,event_digest)):return None
        actual=_Witness(symbol,identity,event_digest,link["witness_digest"],_canonical(body))
        with self._guard:
            active=self._tickets.get(symbol)
            if active is not None and active.read_token in self._pending_reads:return None
            if self._local_current.get(symbol)!=(row["read_seq"],row["read_token"],row["revision"],row["plan_digest"]):return None
            if actual!=local_link or self._local_links.get(symbol,{}).get(identity)!=local_link:return None
        return actual
    def snapshot_claim(self,claim):
        try:
            if claim.scope!=self.scope or claim.lane is not Lane.ENTRY:return None
            with self.engine.connect() as c:
                return self._witness(c,claim.item,claim.identity,encode(claim.item)[1])
        except (sa.exc.SQLAlchemyError,ValueError,TypeError,KeyError,AttributeError):return None
    def hold_claim(self,c,claim,witness):
        try:
            if type(witness) is not _Witness or claim.scope!=self.scope or claim.lane is not Lane.ENTRY:return False
            return (self._witness(c,claim.item,claim.identity,encode(claim.item)[1],lock=True)==witness
                and (self._continuation is None or self._continuation.post_cash_ok(c,claim,witness)))
        except (sa.exc.SQLAlchemyError,ValueError,TypeError,KeyError,AttributeError) as exc:raise SourceDebtUnproven() from exc
    def hold_attempt(self,c,p):
        try:
            if p.scope!=self.scope or p.identity.strategy_owner!="PB1":return False
            o=self.rt._buy.outcomes;e=self.rt._inbox.events;r=self.rt._cash_gate.reserved
            row=c.execute(sa.select(o.c.identity,o.c.digest,o.c.native_source_debt_digest.label("outcome_digest"),
                r.c.native_source_debt_digest.label("reserve_digest"),e.c.payload).select_from(o.join(e,e.c.identity==o.c.identity)
                .join(r,r.c.attempt_id==o.c.attempt_id)).where(o.c.attempt_id==p.attempt_id,o.c.action_key==p.identity.action_key,
                    e.c.lane_key==self.key,e.c.symbol==p.symbol,e.c.state=="DONE",e.c.digest==o.c.digest,
                    r.c.action_key==o.c.action_key,r.c.symbol==p.symbol,r.c.market=="KR",r.c.account==p.identity.account_id,
                    r.c.epoch==self.scope.epoch,r.c.writer_term==p.writer_term)).mappings().one_or_none()
            if row is None or not _hex(row["outcome_digest"]) or row["outcome_digest"]!=row["reserve_digest"]:return False
            item=decode(row["payload"],row["digest"])
            if item.event.symbol!=p.symbol:return False
            witness=self._witness(c,item,row["identity"],row["digest"],lock=True)
            return witness is not None and witness.digest==row["outcome_digest"]
        except (sa.exc.SQLAlchemyError,ValueError,TypeError,KeyError,AttributeError) as exc:raise SourceDebtUnproven() from exc
