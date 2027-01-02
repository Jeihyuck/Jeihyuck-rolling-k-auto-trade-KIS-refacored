"""Owned isolated original completed-minute producer, never a trading policy.

Native source records retain the independent original observation clock and
the source generation; only the existing adapter creates CompletedBar.
Startup/restart history rebuilds the bounded window, never replays historical
orders. Exact old durable native entry payloads must agree with the rebuild.
A missing/corrected source is explicit, not synthesized from WS prices.
"""
from dataclasses import dataclass
from datetime import datetime,timedelta,time
from math import isfinite
from threading import Lock
from time import monotonic
from zoneinfo import ZoneInfo
import json
import sqlalchemy as sa

from .completed_bars import IncrementalBarWindow,MINUTE
from .decision_events import Lane,ClockSource,Scope
from .decision_inputs import bind_completed_bar
from .decision_payload import encode,event_identity
from .native_bar_adapter import adapt_verified_bar
from .kr_session_runtime import IsolatedKRSessionRuntime
from .us_prepared_session import IsolatedPreparedUSSessionRuntime


@dataclass(frozen=True)
class NativeMinuteRecord:
    raw_json:str
    sequence:int
    original_observed_at:datetime
    completed:bool


@dataclass(frozen=True)
class NativeMinuteBatch:
    scope:Scope
    symbol:str
    source_id:str
    generation:str
    after_start:datetime|None
    rows:tuple[NativeMinuteRecord,...]
    original_pages_complete:bool
    verified_native_scope:bool


def _unique_object(pairs):
    out={}
    for key,value in pairs:
        if key in out:raise ValueError("duplicate original native minute field")
        out[key]=value
    return out


def _aware(v):return isinstance(v,datetime) and v.tzinfo is not None and v.utcoffset() is not None


class _Symbol:
    def __init__(self):
        self.window=None;self.last=None;self.generation=None;self.pending=[]
        self.blocked=False;self.due=0.;self.active=False;self.calls=0
        self.status="NOT_STARTED";self.history_only=0;self.offered=0;self.filtered=0
        self.validated={}
        # Validation-only optional KR coherent-source state; not durable authority.
        self.overlap_index=();self.overlap_high=None;self.overlap_coherent=0;self.overlap_exact=0


class IsolatedOwnedNativeMinuteEntry:
    """Bounded independent original-read workers; no production connection.

    Source callback is synchronous, explicitly isolated and already verified
    by its native collector. This kernel does not claim broker authentication.
    Its result is accepted only while this exact started local owner is alive.
    No lock is held across source or policy callbacks; a blocked minute source
    does not stall the receiver, protection/receipt lanes, or ENTRY consumer.
    """
    def __init__(self,*,runtime,read_minutes,evaluate_entry,workers=2,interval=10.,clock=monotonic):
        if (type(runtime) not in (IsolatedKRSessionRuntime,IsolatedPreparedUSSessionRuntime)
                or runtime._gateway.engine.dialect.name!="postgresql" or not callable(read_minutes)
                or not callable(evaluate_entry) or not callable(clock)
                or type(workers) is not int or not 1<=workers<=4
                or type(interval) not in (int,float) or not isfinite(interval) or not 5<=interval<=30):
            raise ValueError("exact isolated source and bounded entry workers required")
        names=tuple(sorted(runtime._workset.observation_candidates))
        if not names or len(names)>30 or not runtime._workset.entry_candidates<=frozenset(names):
            raise ValueError("bounded frozen observation roster required")
        self._rt=runtime;self._read=read_minutes;self._evaluate=evaluate_entry
        self._workers=min(workers,len(names));self._interval=float(interval);self._clock=clock
        self._scope=runtime._scope;self._names=names
        self._gate=runtime._entry if self._scope.market=="KR" else runtime._gate
        self._source="KIS_FHKST03010200" if self._scope.market=="KR" else "KIS_OVERSEAS_1M"
        self._open=(self._gate.window.market_open if self._scope.market=="KR" else
            datetime.combine(self._scope.trading_date,time(9,30),ZoneInfo("America/New_York")))
        self._close=self._gate.window.market_close
        self._owner=None;self._guard=Lock();self._states={s:_Symbol() for s in names};self._cursor=0
        self._overlap_catalog=None;self._source_debt=None

    def _enable_overlap_fixture(self,catalog):
        """Validation-only explicit exact synthetic catalogue; no normal source opt-in."""
        from .native_minute_overlap_diagnostic import _FixtureCaptureCatalog
        from .native_minute_source_debt_diagnostic import _DynamicFixtureCaptureCatalog
        with self._guard:
            if (type(catalog) not in (_FixtureCaptureCatalog,_DynamicFixtureCaptureCatalog) or self._scope.market!="KR"
                    or catalog._scope!=self._scope or catalog._source!=self._source
                    or catalog.symbols!=frozenset(self._names) or self._owner is not None
                    or self._overlap_catalog is not None or any(s.window is not None or s.active for s in self._states.values())):
                raise ValueError("exact fresh synthetic overlap fixture only")
            self._overlap_catalog=catalog

    def _bind(self,owner):
        with self._guard:
            if self._owner is not None or owner._rt is not self._rt:return False
            self._owner=owner;return True

    def _current(self,owner):
        return owner is self._owner and owner._owned_balance_active()

    def _entry_current(self,owner):
        return self._current(owner) and self._gate.window.allows(self._scope,Lane.ENTRY,self._gate.clock())

    def _old_entries(self,symbol):
        # Startup only. Existing exact durable same-date entry rows are
        # reconstructible from original history. Unknown source or excess
        # rows is not a replay proof. No writes, never reuses order authority.
        rt=self._rt;e=rt._inbox.events;k=rt._inbox.key(self._scope,Lane.ENTRY)
        with rt._gateway.engine.connect() as db:
            rows=db.execute(sa.select(e).where(e.c.lane_key==k,e.c.symbol==symbol)
                .order_by(e.c.id).limit(391)).mappings().all()
        if len(rows)>390:return None
        return {r["identity"]:r["digest"] for r in rows}

    def _make_bars(self,st,symbol,batch,now):
        if self._overlap_catalog is not None:
            from .native_minute_overlap_diagnostic import plan
            return plan(self,st,symbol,batch,now,NativeMinuteBatch,NativeMinuteRecord)
        after=st.last.start if st.last is not None else None
        if (type(batch) is not NativeMinuteBatch or batch.scope!=self._scope or batch.symbol!=symbol
                or batch.source_id!=self._source or not isinstance(batch.generation,str) or not batch.generation
                or len(batch.generation)>128 or batch.after_start!=after
                or batch.original_pages_complete is not True or batch.verified_native_scope is not True
                or not isinstance(batch.rows,tuple) or len(batch.rows)>(390 if after is None else 30)):
            return "MINUTE_SOURCE_UNVERIFIED",None
        if st.generation is not None and batch.generation!=st.generation:return "MINUTE_REBUILD_REQUIRED",None
        retained={}
        if st.window is not None:
            w=st.window.snapshot();retained={b.start:b for b in (*w.opening_bars,*w.recent_bars)}
        expected=self._open if st.last is None else st.last.start+MINUTE
        last=st.last;new=[];seen=set();prev=None
        for record in batch.rows:
            if (type(record) is not NativeMinuteRecord or record.completed is not True
                    or type(record.sequence) is not int or record.sequence<0
                    or not _aware(record.original_observed_at) or record.original_observed_at>now
                    or not isinstance(record.raw_json,str) or len(record.raw_json)>8192):
                return "MINUTE_SOURCE_UNVERIFIED",None
            try:raw=json.loads(record.raw_json,object_pairs_hook=_unique_object)
            except (ValueError,TypeError):return "MINUTE_SOURCE_UNVERIFIED",None
            if (not isinstance(raw,dict) or any(k in raw and raw[k] is not True
                    for k in ("complete","completed","is_complete","is_final"))):
                return "MINUTE_SOURCE_UNVERIFIED",None
            b=adapt_verified_bar(raw,scope=self._scope,symbol=symbol,source=self._source,generation=batch.generation,
                local_sequence=record.sequence,observed_at=record.original_observed_at,session_open=self._open,
                session_close=self._close,verified_native_scope=True)
            if b is None or b.event.clock_source is not ClockSource.NATIVE_EXCHANGE or b.start in seen or prev is not None and b.start<=prev:
                return "MINUTE_SOURCE_UNVERIFIED",None
            prev=b.start;seen.add(b.start)
            if st.last is not None and b.start<=st.last.start:
                if retained.get(b.start)!=b:return "MINUTE_REBUILD_REQUIRED",None
                continue
            if b.start!=expected:return "MINUTE_GAP_UNVERIFIED",None
            if last is not None and (b.event.sequence<=last.event.sequence or b.event.observed_at<last.event.observed_at):
                return "MINUTE_REBUILD_REQUIRED",None
            new.append(b);last=b;expected+=MINUTE
        return "NATIVE_MINUTE_VALIDATED",tuple(new)

    def _stage_overlap(self,st,symbol,batch,stage):
        """Stage every original window/pending delta. No live state or DB writes."""
        from .native_minute_overlap_diagnostic import _Stage,clone_window
        if type(stage) is not _Stage:return "MINUTE_SOURCE_UNVERIFIED",None,None
        if not stage.bars:return "MINUTE_NO_NEW_COMPLETION",None,None
        opening=st.window is None
        win=clone_window(st.window,self._scope,symbol,self._source,batch.generation,self._open)
        prior=self._old_entries(symbol) if opening else {}
        if prior is None:return "MINUTE_REBUILD_REQUIRED",None,None
        reconstructed={};packets=[]
        for b in stage.bars:
            if win.add(b)!="ADDED":return "MINUTE_REBUILD_REQUIRED",None,None
            snapshot=win.snapshot()
            if opening and prior:
                for item in bind_completed_bar(b,snapshot,self._rt._workset):
                    ident=event_identity(item)
                    if ident in prior:reconstructed[ident]=encode(item)[1]
            packets.append((b,snapshot))
        if opening and prior:
            # Even byte-equivalent old durable reconstruction cannot prove
            # the new acquisition saw all later correction debt. Refuse local
            # index/validated activation; default #851 reconstruction unchanged.
            return "MINUTE_REBUILD_REQUIRED",None,reconstructed==prior
        return "MINUTE_WINDOW_UPDATED",(win,tuple(packets),opening),None

    def _apply_overlap(self,st,symbol,batch,stage):
        from .native_minute_overlap_diagnostic import _Stage
        if type(stage) is not _Stage:return "MINUTE_SOURCE_UNVERIFIED"
        owner=self._owner
        if owner is None or not self._current(owner):return "MINUTE_OWNER_FENCED"
        token=owner._driver_token
        status,staged,_=self._stage_overlap(st,symbol,batch,stage)
        if status not in ("MINUTE_WINDOW_UPDATED","MINUTE_NO_NEW_COMPLETION"):return status
        if not self._current(owner):return "MINUTE_OWNER_FENCED"
        if self._source_debt is not None:
            ticket=self._source_debt.ticket(symbol)
            if ticket is None or not self._source_debt.complete(owner,ticket,stage,staged):
                return "MINUTE_SOURCE_MARKER_UNPROVEN"
            if not self._current(owner):return "MINUTE_OWNER_FENCED"
        # Existing stop transition owns driver guard. Order is driver→source;
        # never call a clock, gate, DB, offer, callback or nested owner guard.
        with owner._guard:
            if (owner._state!="ACTIVE_THREADS" or owner._stop.is_set() or token is None
                    or owner._driver_token is not token):
                return "MINUTE_OWNER_FENCED"
            with self._guard:
                if self._owner is not owner or not st.active or st.blocked:return "MINUTE_OWNER_FENCED"
                if staged is not None:
                    win,packets,opening=staged
                    st.window=win;st.generation=batch.generation;st.last=stage.bars[-1]
                    if opening:
                        st.history_only+=len(packets)-1;packets=packets[-1:]
                    st.pending.extend(packets)
                st.overlap_index=stage.index;st.overlap_high=stage.high
                st.overlap_coherent+=stage.coherent;st.overlap_exact+=stage.exact
        if self._source_debt is not None and not self._source_debt.commit_local(owner,ticket):
            with self._guard:st.blocked=True
            return "MINUTE_SOURCE_MARKER_UNPROVEN"
        return status

    def _overlap_fixture_health(self,symbol):
        with self._guard:
            st=self._states[symbol]
            return dict(index=st.overlap_index,high=st.overlap_high,coherent=st.overlap_coherent,exact=st.overlap_exact)

    def _apply(self,st,symbol,batch,bars):
        if self._overlap_catalog is not None:
            return self._apply_overlap(st,symbol,batch,bars)
        if not bars:return "MINUTE_NO_NEW_COMPLETION"
        opening=st.window is None
        win=st.window if not opening else IncrementalBarWindow(self._scope,symbol,self._source,batch.generation,
            session_open=self._open,recent_limit=8 if self._scope.market=="KR" else 15)
        prior=self._old_entries(symbol) if opening else {}
        if prior is None:return "MINUTE_REBUILD_REQUIRED"
        reconstructed={};packets=[]
        for b in bars:
            if win.add(b)!="ADDED":return "MINUTE_REBUILD_REQUIRED"
            snapshot=win.snapshot()
            if opening and prior:
                for item in bind_completed_bar(b,snapshot,self._rt._workset):
                    ident=event_identity(item)
                    if ident in prior:reconstructed[ident]=encode(item)[1]
            packets.append((b,snapshot))
        if opening and reconstructed!=prior:return "MINUTE_REBUILD_REQUIRED"
        st.window=win;st.generation=batch.generation;st.last=bars[-1]
        if opening:
            with self._guard:st.validated.update(reconstructed)
        # Startup/restart builds all historical observations; only the last
        # original completed minute is a newly actionable wake. It is passed
        # to the unchanged native timing/entry policy, never a BUY decision.
        if opening:
            st.history_only+=len(packets)-1
            packets=packets[-1:]
        st.pending.extend(packets)
        return "MINUTE_WINDOW_UPDATED"

    def _flush(self,owner,st):
        while st.pending:
            if not self._current(owner):return "MINUTE_OWNER_FENCED"
            b,w=st.pending[0]
            status=self._rt.offer_bars(((b,w),))
            if status==():
                st.filtered+=1;st.pending.pop(0);continue
            if status in (("QUEUED",),("DUPLICATE",)):
                for item in bind_completed_bar(b,w,self._rt._workset):
                    ident=event_identity(item)
                    with self._guard:st.validated[ident]=encode(item)[1]
                if status==("QUEUED",):st.offered+=1
                st.pending.pop(0);owner._wake_lane(Lane.ENTRY);continue
            if status==("IDENTITY_CONFLICT",):
                with self._guard:st.blocked=True
                return "MINUTE_REBUILD_REQUIRED"
            return "MINUTE_ENTRY_OFFER_"+str(status[0] if len(status)==1 else "UNPROVEN")
        return "MINUTE_ALL_ADMITTED_OR_OBSERVATION"

    def step(self,owner):
        if not self._current(owner):return "MINUTE_OWNER_FENCED"
        start=self._clock();now=self._gate.clock()
        if type(start) not in (int,float) or not isfinite(start) or not _aware(now):
            return "MINUTE_CLOCK_UNPROVEN"
        if not self._open+MINUTE<=now<self._close:return "MINUTE_OUTSIDE_REGULAR_COMPLETIONS"
        with self._guard:
            selected=None
            for _ in self._names:
                symbol=self._names[self._cursor];self._cursor=(self._cursor+1)%len(self._names)
                st=self._states[symbol]
                if not st.active and not st.blocked and start>=st.due:
                    st.active=True;selected=(symbol,st);break
        if selected is None:return "MINUTE_NOT_DUE"
        symbol,st=selected;status="MINUTE_SOURCE_UNVERIFIED";read_ticket=None
        try:
            if st.pending:
                status=self._flush(owner,st);return status
            if not self._current(owner):status="MINUTE_OWNER_FENCED";return status
            if self._source_debt is not None:
                status,read_ticket=self._source_debt.begin(owner,st,symbol)
                if read_ticket is None:return status
                if not self._current(owner):status="MINUTE_OWNER_FENCED";return status
            st.calls+=1
            result=self._read(self._scope,symbol,st.last.start if st.last is not None else None)
            if not self._current(owner):status="MINUTE_OWNER_FENCED_AFTER_RETURN";return status
            current=self._gate.clock()
            if not _aware(current) or current<now or current>=self._close:
                status="MINUTE_CLOCK_OR_SESSION_FENCED";return status
            status,bars=self._make_bars(st,symbol,result,current)
            if bars is not None:
                status=self._apply(st,symbol,result,bars)
                if status=="MINUTE_WINDOW_UPDATED":
                    if self._overlap_catalog is not None and not self._current(owner):
                        status="MINUTE_OWNER_FENCED";return status
                    if st.validated:owner._wake_lane(Lane.ENTRY)
                    status=self._flush(owner,st)
            if status=="MINUTE_REBUILD_REQUIRED":
                with self._guard:st.blocked=True
            return status
        except (ValueError,TypeError,KeyError,ArithmeticError,AttributeError,sa.exc.SQLAlchemyError):
            status="MINUTE_SOURCE_UNVERIFIED";return status
        finally:
            if read_ticket is not None:
                if status in ("MINUTE_REBUILD_REQUIRED","MINUTE_SOURCE_UNVERIFIED","MINUTE_GAP_UNVERIFIED","MINUTE_SOURCE_MARKER_UNPROVEN"):
                    with self._guard:st.blocked=True
                    self._source_debt.reject(owner,read_ticket,status)
                self._source_debt.clear_local(read_ticket)
            end=self._clock()
            with self._guard:
                st.status=status;st.active=False
                st.due=end+self._interval if type(end) in (int,float) and isfinite(end) and end>=start else float("inf")

    def _valid_entry(self,symbol,identity,digest):
        with self._guard:
            st=self._states.get(symbol)
            return st is not None and not st.blocked and st.validated.get(identity)==digest

    def pending_head(self,owner):
        """Do not claim an unproved historic source; preserve existing FIFO.

        A read-only hint, not order authority. The claimed exact payload is
        checked again after the unchanged native runtime claim.
        """
        if not self._entry_current(owner):return "ENTRY_OWNER_OR_SESSION_FENCED"
        rt=self._rt;e=rt._inbox.events;k=rt._inbox.key(self._scope,Lane.ENTRY)
        with rt._gateway.engine.connect() as db:
            row=db.execute(sa.select(e).where(e.c.lane_key==k,e.c.state.in_(("PENDING","CLAIMED")))
                .order_by(sa.case((e.c.state=="CLAIMED",0),else_=1),e.c.id).limit(1)).mappings().one_or_none()
        if row is None:return "ENTRY_NO_PENDING"
        try:item=rt._inbox._verified_row(row,self._scope,Lane.ENTRY)
        except (ValueError,TypeError,KeyError,AttributeError):return "ENTRY_PENDING_SOURCE_UNPROVEN"
        if (item.event.source_id==self._source and item.event.clock_source is ClockSource.NATIVE_EXCHANGE
                and self._scope.market=="US" and hasattr(rt._buy,"expiries")):
            # The existing #834 exact no-send stale retirement owns all
            # economic checks and claim disposition. Never infer from age
            # alone: only let its normal runtime claim inspect the old head.
            from .us_entry_expiry import native_entry_expired
            if native_entry_expired(item,self._gate.clock()):return "ENTRY_EXACT_EXPIRED_HEAD_REVIEW"
        if row["state"]=="CLAIMED":return "ENTRY_ACTIVE_CLAIM_REVIEW_REQUIRED"
        if (item.event.source_id==self._source and item.event.clock_source is ClockSource.NATIVE_EXCHANGE
                and self._gate.prior_session_item(item)):
            return "ENTRY_EXACT_PRIOR_SESSION_REVIEW"
        return ("ENTRY_NATIVE_HEAD_VERIFIED" if self._valid_entry(row["symbol"],row["identity"],row["digest"])
                else "ENTRY_PENDING_SOURCE_UNPROVEN")

    def evaluate(self,owner,claim):
        if not self._entry_current(owner):return "ENTRY_OWNER_OR_SESSION_FENCED"
        if (claim.lane is not Lane.ENTRY or claim.scope!=self._scope
                or claim.item.event.source_id!=self._source or claim.item.event.clock_source is not ClockSource.NATIVE_EXCHANGE
                or claim.item.event.symbol not in self._rt._workset.entry_candidates
                or not self._valid_entry(claim.item.event.symbol,claim.identity,encode(claim.item)[1])):
            return "ENTRY_NATIVE_SOURCE_UNPROVEN"
        # Existing policy callback and native handoff/gateway remain unique.
        # Its return is never reported as authorized/fill/terminal success.
        if not self._entry_current(owner) or not self._valid_entry(claim.item.event.symbol,claim.identity,encode(claim.item)[1]):
            return "ENTRY_NATIVE_SOURCE_FENCED_BEFORE_CALLBACK"
        self._evaluate(claim)
        return "ENTRY_CALLBACK_RETURNED_NOT_ORDER_PROOF"

    def health(self):
        with self._guard:
            return {s:dict(status=v.status,calls=v.calls,active=v.active,
                completed_count=v.window.snapshot().count if v.window is not None else 0,
                pending=len(v.pending),history_only=v.history_only,offered=v.offered,filtered=v.filtered,
                rebuild_required=v.blocked,original_observed_at=v.last.event.observed_at.isoformat() if v.last is not None else None)
                    for s,v in self._states.items()}
