"""Validation-only KR overlap source proof kernel. No producer/auth/order authority."""
from dataclasses import dataclass
from datetime import datetime,timedelta
from hashlib import sha256
from math import isfinite
from types import MappingProxyType
from decimal import Decimal
from zoneinfo import ZoneInfo
import json,re
from .completed_bars import IncrementalBarWindow,MINUTE
from .decision_events import ClockSource
from .native_bar_adapter import adapt_verified_bar

KST=ZoneInfo("Asia/Seoul")
def _canonical(v):return json.dumps(v,sort_keys=True,separators=(",",":"),allow_nan=False)
def _sha(v):return sha256(v.encode("utf-8")).hexdigest()
def _unique(pairs):
    out={}
    for key,value in pairs:
        if key in out:raise ValueError("duplicate original native minute field")
        out[key]=value
    return out
def _loads(raw):return json.loads(raw,object_pairs_hook=_unique)
def _aware(v):return isinstance(v,datetime) and v.tzinfo is not None and v.utcoffset() is not None
def _date(value):
    if type(value) is not str:raise ValueError("unproven capture clock")
    result=datetime.fromisoformat(value)
    if not _aware(result) or result.isoformat()!=value:raise ValueError("unproven capture clock")
    return result

@dataclass(frozen=True)
class _Page:
    id:str;symbol:str;ordinal:int;mono:int;host_at:datetime;observed_at:datetime;raw_sha:str;rows:tuple[str,...]
    read_token:str|None=None
    def sequence(self,index):return self.ordinal*32+index

class _FixtureCaptureCatalog:
    """Finite exact synthetic FAKE HTTP capture only, never trusted broker input."""
    def __init__(self,raw_payload,scope):
        p=_loads(raw_payload)
        if (type(p) is not dict or p.get("kind")!="EXACT_ORIGINAL_DA_FAKE_KR_OVERLAP_CAPTURE_V1"
                or p.get("actual_broker_auth") is not False or p.get("orders")!=0
                or p.get("session_clock")!="EXPLICIT_SYNTHETIC_PHASES"
                or scope.market!="KR" or p.get("account")!=scope.account or p.get("epoch")!=scope.epoch
                or p.get("day")!=scope.trading_date.strftime("%Y%m%d") or p.get("source")!="KIS_FHKST03010200"
                or p.get("generation")!="fixture-actual-kr-overlap" or type(p.get("symbols")) is not list
                or len(p["symbols"])!=8 or len(set(p["symbols"]))!=8
                or type(p.get("captures")) is not dict or set(p["captures"])!=set(p["symbols"])):
            raise ValueError("exact synthetic capture fixture only")
        pages={};labels={};order=[]
        for symbol in p["symbols"]:
            if type(symbol) is not str or re.fullmatch(r"[0-9]{6}",symbol) is None:raise ValueError("bad source symbol")
            captures=p["captures"][symbol]
            if type(captures) is not dict or set(captures)!={"initial-a","initial-b","overlap","next","evicted","correction","later","stop"}:
                raise ValueError("bad fixture capture set")
            for label,c in captures.items():
                if (type(c) is not dict or c.get("code")!=symbol or type(c.get("id")) is not str
                        or re.fullmatch(r"[0-9a-f]{32}",c["id"]) is None or c["id"] in pages
                        or type(c.get("source_ordinal")) is not int or c["source_ordinal"]<=0
                        or type(c.get("actual_monotonic_ns")) is not int or c["actual_monotonic_ns"]<=0
                        or type(c.get("raw_body")) is not str or _sha(c["raw_body"])!=c.get("raw_sha256")):
                    raise ValueError("unproven original source page")
                params=c.get("params")
                if (c.get("tr_id")!="FHKST03010200" or c.get("endpoint")!="/uapi/domestic-stock/v1/quotations/inquire-time-itemchartprice"
                        or type(params) is not dict or set(params)!={"fid_cond_mrkt_div_code","fid_input_iscd","fid_input_hour_1","fid_pw_data_incu_yn","fid_etc_cls_code"}
                        or params.get("fid_cond_mrkt_div_code")!="J" or params.get("fid_pw_data_incu_yn")!="Y"
                        or params.get("fid_etc_cls_code")!="" or params.get("fid_input_iscd")!=symbol
                        or params.get("fid_input_hour_1")!=c.get("hour") or re.fullmatch(r"[0-9]{6}",c["hour"]) is None):
                    raise ValueError("unproven original native request")
                boundary=_date(c["market_boundary_at"]);obs=_date(c["original_observed_at"]);host=_date(c["host_return_utc"])
                if not boundary<=obs or boundary.astimezone(KST).date()!=scope.trading_date or obs.astimezone(KST).date()!=scope.trading_date:
                    raise ValueError("unproven market observation")
                body=_loads(c["raw_body"])
                if type(body) is not dict or body.get("rt_cd")!="0" or type(body.get("output2")) is not list or not 1<=len(body["output2"])<=30:
                    raise ValueError("unproven source body")
                native=body["output2"];original=c.get("original_parser_rows");rows=c.get("canonical_rows")
                if type(original) is not list or type(rows) is not list or len(native)!=len(original) or len(native)!=len(rows):
                    raise ValueError("incomplete source body")
                checked=[];last=None
                for raw,parsed,canonical in zip(native,original,rows):
                    if (type(raw) is not dict or type(parsed) is not dict or type(canonical) is not dict
                            or set(raw)!={"stck_bsop_date","stck_cntg_hour","stck_prpr","cntg_vol","stck_oprc","stck_hgpr","stck_lwpr"}
                            or not all(type(x) is str for x in raw.values()) or raw["stck_bsop_date"]!=p["day"]):
                        raise ValueError("unproven fixture native fields")
                    start=datetime.strptime(raw["stck_bsop_date"]+raw["stck_cntg_hour"],"%Y%m%d%H%M%S").replace(tzinfo=KST)
                    px=float(raw["stck_prpr"]);volume=float(raw["cntg_vol"]);o=float(raw["stck_oprc"]);h=float(raw["stck_hgpr"]);l=float(raw["stck_lwpr"])
                    if (not all(isfinite(x) and x>0 for x in (px,volume,o,h,l)) or not volume.is_integer()
                            or not l<=min(o,px)<=max(o,px)<=h or start.second or start+MINUTE>boundary or start+MINUTE>obs
                            or last is not None and start<=last):
                        raise ValueError("unproven completed native source")
                    last=start
                    expected=dict(time=raw["stck_cntg_hour"],price=px,volume=volume,_kis_http_observation_id=c["id"],
                        date=raw["stck_bsop_date"],open=o,high=h,low=l,close=px)
                    if _canonical(parsed)!=_canonical(expected) or _canonical(canonical)!=_canonical(dict(expected,timestamp=start.isoformat())):
                        raise ValueError("native row/index membership mismatch")
                    checked.append(_canonical(canonical))
                page=_Page(c["id"],symbol,c["source_ordinal"],c["actual_monotonic_ns"],host,obs,c["raw_sha256"],tuple(checked))
                pages[page.id]=page;labels[(symbol,label)]=page;order.append(page)
        order.sort(key=lambda x:x.ordinal)
        if (len(order)!=64 or p.get("native_gets")!=64 or p.get("distinct_ids")!=64
                or [x.ordinal for x in order]!=list(range(1,65))
                or any(a.mono>=b.mono or a.host_at>b.host_at for a,b in zip(order,order[1:]))):
            raise ValueError("source capture ordering unproven")
        self._scope=scope;self._source=p["source"];self._generation=p["generation"]
        self._pages=MappingProxyType(pages);self._labels=MappingProxyType(labels)
    @property
    def symbols(self):return frozenset(s for s,_ in self._labels)
    def records(self,symbol,label,record_cls):
        p=self._labels[(symbol,label)]
        return tuple(record_cls(row,p.sequence(i),p.observed_at,True) for i,row in enumerate(p.rows))
    def verify(self,record,symbol):
        raw=_loads(record.raw_json)
        if type(raw) is not dict:return None
        pid=raw.get("_kis_http_observation_id")
        if type(pid) is not str:return None
        p=self._pages.get(pid)
        if p is None or p.symbol!=symbol or record.original_observed_at!=p.observed_at:return None
        idx=record.sequence-p.ordinal*32
        if not 0<=idx<len(p.rows) or record.raw_json!=p.rows[idx] or _canonical(raw)!=p.rows[idx]:return None
        return raw,p,idx

@dataclass(frozen=True)
class _MinuteProof:
    semantic:str
    original:str
    last:str
@dataclass(frozen=True)
class _High:
    sequence:int;observed_at:datetime;ordinal:int;mono:int;page_id:str
@dataclass(frozen=True)
class _Stage:
    bars:tuple
    index:tuple
    high:_High|None
    coherent:int
    exact:int
def _semantic(raw,b):
    r={k:v for k,v in raw.items() if k!="_kis_http_observation_id"}
    e=b.event
    return _sha(_canonical([r,e.scope.market,e.scope.account,e.scope.trading_date.isoformat(),e.scope.epoch,e.symbol,
        e.source_id,e.generation,e.kind.value,e.clock_source.value,b.start.isoformat(),e.source_at.isoformat(),
        str(b.open),str(b.high),str(b.low),str(b.close),b.volume,None if b.turnover is None else str(b.turnover)]))
def _identity(semantic,record,page,idx):
    return _sha(_canonical([semantic,record.raw_json,record.sequence,record.original_observed_at.isoformat(),
        page.id,page.ordinal,page.mono,page.raw_sha,idx]))
def plan(source,st,symbol,batch,now,batch_cls,record_cls):
    """Original native batch constraints, plus private actual fixture membership. No state writes."""
    catalog=source._overlap_catalog
    after=st.last.start if st.last is not None else None
    if (type(batch) is not batch_cls or batch.scope!=source._scope or batch.symbol!=symbol
            or batch.source_id!=source._source or type(batch.generation) is not str or not batch.generation
            or len(batch.generation)>128 or batch.after_start!=after or batch.original_pages_complete is not True or batch.verified_native_scope is not True
            or not isinstance(batch.rows,tuple) or len(batch.rows)>(390 if after is None else 30)):
        return "MINUTE_SOURCE_UNVERIFIED",None
    if st.blocked or st.generation is not None and batch.generation!=st.generation:
        return "MINUTE_REBUILD_REQUIRED",None
    if batch.generation!=catalog._generation:return "MINUTE_SOURCE_UNVERIFIED",None
    original_index=dict(st.overlap_index);index=dict(original_index);high=st.overlap_high;new=[];seen=set();prev=None
    old_last=st.last;last=old_last;expected=source._open if last is None else last.start+MINUTE
    debt=getattr(source,"_source_debt",None);ticket=None;ticket_pages=None
    if debt is not None:
        ticket=debt.ticket(symbol);captured=None if ticket is None else catalog.ticket_pages(ticket)
        if captured is None:return "MINUTE_SOURCE_UNVERIFIED",None
        ticket_pages,unfinished=captured
        # Every actual complete physical page acquired under this ticket is
        # inspected, even if the callback omitted a whole conflicting page.
        for page in ticket_pages:
            for page_idx,text in enumerate(page.rows):
                page_raw=_loads(text)
                pb=adapt_verified_bar(page_raw,scope=source._scope,symbol=symbol,source=source._source,generation=batch.generation,
                    local_sequence=page.sequence(page_idx),observed_at=page.observed_at,session_open=source._open,
                    session_close=source._close,verified_native_scope=True)
                if pb is None:return "MINUTE_SOURCE_UNVERIFIED",None
                known=original_index.get(pb.start)
                if known is not None and known.semantic!=_semantic(page_raw,pb):return "MINUTE_REBUILD_REQUIRED",None
        if unfinished or not ticket_pages:return "MINUTE_SOURCE_UNVERIFIED",None
    page_members={};fresh=set();coherent=exact=0
    for record in batch.rows:
        if (type(record) is not record_cls or record.completed is not True
                or type(record.sequence) is not int or record.sequence<0 or not _aware(record.original_observed_at)
                or record.original_observed_at>now or type(record.raw_json) is not str or len(record.raw_json)>8192):
            return "MINUTE_SOURCE_UNVERIFIED",None
        matched=catalog.verify(record,symbol)
        if matched is None:return "MINUTE_SOURCE_UNVERIFIED",None
        raw,page,idx=matched;page_members.setdefault(page.id,(page,[]))[1].append(idx)
        if any(k in raw and raw[k] is not True for k in ("complete","completed","is_complete","is_final")):
            return "MINUTE_SOURCE_UNVERIFIED",None
        b=adapt_verified_bar(raw,scope=source._scope,symbol=symbol,source=source._source,generation=batch.generation,
            local_sequence=record.sequence,observed_at=record.original_observed_at,session_open=source._open,
            session_close=source._close,verified_native_scope=True)
        if b is None or b.event.clock_source is not ClockSource.NATIVE_EXCHANGE or b.start in seen or prev is not None and b.start<=prev:
            return "MINUTE_SOURCE_UNVERIFIED",None
        prev=b.start;seen.add(b.start)
        semantic=_semantic(raw,b);ident=_identity(semantic,record,page,idx);prior=index.get(b.start)
        if debt is not None and (prior is None or ident not in (prior.original,prior.last)):
            if ticket is None or page.read_token!=ticket.read_token:return "MINUTE_SOURCE_UNVERIFIED",None
        if old_last is not None and b.start<=old_last.start:
            if prior is None or prior.semantic!=semantic:return "MINUTE_REBUILD_REQUIRED",None
            if ident in (prior.original,prior.last):
                exact+=1;continue
        else:
            if prior is not None or b.start!=expected:return "MINUTE_GAP_UNVERIFIED",None
            if last is not None and (b.event.sequence<=last.event.sequence or b.event.observed_at<last.event.observed_at):
                return "MINUTE_REBUILD_REQUIRED",None
        if high is not None:
            if record.sequence<=high.sequence or record.original_observed_at<high.observed_at or page.ordinal<high.ordinal:
                return "MINUTE_REBUILD_REQUIRED",None
            if page.ordinal==high.ordinal:
                if page.id!=high.page_id or page.mono!=high.mono or page.observed_at!=high.observed_at:
                    return "MINUTE_REBUILD_REQUIRED",None
            elif page.mono<=high.mono or page.observed_at<=high.observed_at or page.id==high.page_id:
                return "MINUTE_REBUILD_REQUIRED",None
        high=_High(record.sequence,page.observed_at,page.ordinal,page.mono,page.id)
        # Exact independently captured fixture membership of a fresh record gives
        # this local diagnostic the immutable whole fake-native capture.
        # A caller cannot hide a positively contradictory old record by
        # selecting only coherent members of that same actual capture.
        if page.id not in fresh:
            for page_idx,text in enumerate(page.rows):
                page_raw=_loads(text)
                page_bar=adapt_verified_bar(page_raw,scope=source._scope,symbol=symbol,source=source._source,generation=batch.generation,
                    local_sequence=page.sequence(page_idx),observed_at=page.observed_at,session_open=source._open,
                    session_close=source._close,verified_native_scope=True)
                if page_bar is None:return "MINUTE_SOURCE_UNVERIFIED",None
                known=original_index.get(page_bar.start)
                if known is not None and known.semantic!=_semantic(page_raw,page_bar):
                    return "MINUTE_REBUILD_REQUIRED",None
        fresh.add(page.id)
        if prior is not None:
            index[b.start]=_MinuteProof(prior.semantic,prior.original,ident);coherent+=1
        else:
            if len(index)>=390:return "MINUTE_SOURCE_UNVERIFIED",None
            index[b.start]=_MinuteProof(semantic,ident,ident);new.append(b);last=b;expected+=MINUTE
    # Every newly-considered capture must retain ALL original completed
    # records. Exact already indexed replays may be subsets, not fresh proof.
    if debt is not None and fresh!={p.id for p in ticket_pages}:return "MINUTE_SOURCE_UNVERIFIED",None
    for pid in fresh:
        page,indices=page_members[pid]
        if tuple(indices)!=tuple(range(len(page.rows))):return "MINUTE_SOURCE_UNVERIFIED",None
    return "NATIVE_MINUTE_VALIDATED",_Stage(tuple(new),tuple(sorted(index.items())),high,coherent,exact)

def clone_window(win,scope,symbol,source,generation,opening):
    """Copy only original bounded decision window and totals; no history cache."""
    fresh=IncrementalBarWindow(scope,symbol,source,generation,session_open=opening,recent_limit=8)
    if win is None:return fresh
    with win._lock:
        fresh._recent.extend(win._recent);fresh._recent_by_start=dict(win._recent_by_start)
        fresh._opening=dict(win._opening);fresh._count=win._count;fresh._volume=win._volume
        fresh._turnover=win._turnover;fresh._last=win._last;fresh._gap=win._gap
    return fresh
