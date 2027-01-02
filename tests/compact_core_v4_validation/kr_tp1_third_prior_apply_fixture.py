"""Validation-only immutable prior-prefix redundancy inside selected native
third PENDING receipt's actual pre-economic-DML callback. Never caches own
reservation/application/evidence/finalizer, never crosses native mutation,
connection, transaction, callback or process. No product/authority.
"""
from contextlib import contextmanager
from contextvars import ContextVar
from copy import deepcopy
from dataclasses import asdict
from threading import get_ident
from unittest.mock import patch
import sqlalchemy as sa
from trader.settlement.core import preview_decision,SettlementConflict
from trader.compact_core_v4.decision_payload import encode
from kr_tp1_selective_fake_execution_fixture import need
from kr_tp1_third_final_fixture import KRThirdFinalFixture,SelectedThirdReceipt,SelectedThirdSettlement,THIRD_SPEC
from kr_tp1_second_partial_cancel_fixture import KRSecondPartialCancelFixture
from kr_tp1_third_snapshot_fixture import tables,refs,source_state
from tp1_common_exact_raw_fingerprint import _primitive,_normalized_columns,_fingerprint_rows
from tp1_common_orderless_continuation import digest
from kr_tp1_typed_raw_union_fixture import FreshTypedUnion

ORIGINAL_DRAIN=SelectedThirdReceipt.drain_sell
REPORT=ContextVar("kr_prior_prefix_report",default=None)
FAULT=ContextVar("kr_prior_prefix_fault",default=None)
USE_FRESH_UNION=ContextVar("kr_prior_prefix_fresh_raw_union",default=False)

def exact_source_refs(m):
    registry=m.e.registry;p=m.second.prior
    position=m.fx.position
    need(getattr(position,"__self__",None) is m.fx and getattr(position,"__func__",None) is not None)
    # Same callback objects and original historical adapter source. Exact
    # bound self/function, not a fresh bound-method wrapper identity.
    def retained(x):
        # Exact object identities plus source_state canonical contents.
        return (x.cap,x.cancel,x.balance,x.cutoff,x.closed,x.acks,x.books)+tuple(
            v for mapping in (x.closed,x.acks,x.books) for _,v in sorted(mapping.items()))
    return refs(m)+(m.receipts,m.receipts.sell,m.atomic_apply,m.second.third_prior,p._retry_prior,
        registry.verify_historical_buy,registry.verify_historical_target,registry.verify_historical_prior,
        position.__self__,position.__func__,m.second.partial_cap,m.second.cancel2)+retained(m)+retained(m.second)

class PrefixWindow:
    def __init__(self,receipt,receipt_digest):
        m=receipt.x;self.m=m;self.receipt=receipt;self.receipt_digest=receipt_digest
        need(type(m) is KRThirdFinalFixture and type(m.second) is KRSecondPartialCancelFixture
            and type(receipt) is SelectedThirdReceipt and type(receipt.sell) is SelectedThirdSettlement
            and m.receipts is receipt and m.manager is m and m.atomic_apply.get() is None)
        self.g=m.g;self.engine=m.g.engine;self.prior=m.second.prior
        self.original=self.prior.verify_cancelled;self.original_record=self.g.claims.record_observation
        self.objects=exact_source_refs(m);self.tables=tables(m)
        need(len({t.name for t,_ in self.tables})==len(self.tables))
        self.columns=tuple(_normalized_columns(t) for t,_ in self.tables)
        self.owner=get_ident();self.ctx=None;self.conn=None;self.tx=None;self.nested=None
        self.entry=None;self.reading=False;self.disabled=False;self.final_guard=False
        self.use_fresh_union=USE_FRESH_UNION.get();need(type(self.use_fresh_union) is bool)
        self.projection=None;self.projection_anchor=None;self.fused_reads=0
        self.reads=0;self.checks=0;self.hits=0;self.outside=0;self.post_dml=0;self.first_dmls=0
        self.sqlite_locks=tuple((t,t.update().where(self.g._where(t,k)).values({col:t.c[col]}))
            for t,k,col in ((self.g.writer,m.account,"term"),(self.g.custody,m.physical,"holding")))

    def active_context(self,c):
        m=self.m;ctx=m.atomic_apply.get()
        need(ctx is not None and type(ctx) is tuple and len(ctx)==5 and ctx[0] is c and ctx[1] is THIRD_SPEC
            and ctx[2]==self.receipt_digest and ctx[3].requested_qty==ctx[3].cumulative_qty==2
            and ctx[4]==preview_decision(ctx[3]) and ctx[4].qty_delta==2
            and self.receipt.sell.receipt_call.get()==(m.identity,m.symbol,THIRD_SPEC.attempt)
            and self.m._installed and get_ident()==self.owner and c.engine is self.engine and c.in_transaction()
            and c.get_transaction() is not None)
        if self.ctx is None:
            self.ctx=ctx;self.conn=c;self.tx=c.get_transaction();self.nested=c.get_nested_transaction()
        current_refs=exact_source_refs(m)
        need(ctx is self.ctx and c is self.conn and c.get_transaction() is self.tx
            and c.get_nested_transaction() is self.nested and len(current_refs)==len(self.objects)
            and all(a is b for a,b in zip(current_refs,self.objects)))
        return ctx

    def is_original_lock(self,conn,ctx,executemany):
        compiled=getattr(ctx,"compiled",None);stmt=getattr(compiled,"statement",None)
        return (conn is self.conn and conn.dialect.name=="sqlite" and not executemany
            and getattr(stmt,"is_update",False) is True
            and type(getattr(ctx,"compiled_parameters",None)) is list and len(ctx.compiled_parameters)==1
            and any(getattr(stmt,"table",None) is t and stmt.compare(expected,compare_values=True)
                and ctx.compiled_parameters[0]==expected.compile(dialect=conn.dialect).params
                for t,expected in self.sqlite_locks))

    def observe(self,conn,cursor,statement,parameters,ctx,executemany):
        if self.m.atomic_apply.get() is None:return
        verb=statement.lstrip().split(None,1)[0].upper() if statement.strip() else ""
        if verb=="SELECT":return
        # Original writer/custody lock shape only; all other in-window DML
        # is denied. Native economic mutations after the exact final guard
        # are forwarded untouched, but no retained prefix survives them.
        self.active_context(conn)
        if self.is_original_lock(conn,ctx,executemany):return
        if self.reading or not self.final_guard:
            self.entry=None;self.disabled=True
            raise ValueError("KR_PRIOR_PREFIX_PRE_ECONOMIC_DML_DENIED")
        self.entry=None;self.disabled=True;self.first_dmls+=1

    def raw_guard(self,c):
        self.active_context(c);need(self.reading and not self.disabled)
        m=self.m;g=self.g
        latest=tables(m)
        need(len(latest)==len(self.tables) and all(a is b and n==v for (a,n),(b,v) in zip(latest,self.tables))
            and tuple(_normalized_columns(t) for t,_ in latest)==self.columns)
        # Re-read actual original writer, physical custody and all bounded
        # roots. Own rows are not a cached proof: they are an anti-orphan /
        # mutation guard, and original local_retry still validates them
        # independently on every chain invocation.
        h=m.locked(c);need(h is not None and h["holding"]==2 and h["orderable"]==2)
        # Exact original fixture position callback is invoked BEFORE final
        # raw reads. A persistent raw mutation in that callback must be
        # visible to the table fingerprint. Reuse only these copied inputs
        # for the callback-free retained-source comparison after last SELECT.
        positions=deepcopy([m.fx.position(i) for i in (0,2,3,5,10)])
        source_before=source_state(m,captured_positions=positions)
        parts=[];fused=None;fused_fps=None
        if self.use_fresh_union:
            # Schema-only known table plan, compiled lazily INSIDE the
            # measured original apply guard. Every guard reads fresh rows
            # from one independently validated statement, never a row cache.
            if self.projection is None:
                self.projection=FreshTypedUnion(self.engine,self.tables)
                q=self.projection;self.projection_anchor=(q,q.statement,q.plans,q.slot_types,q.slot_keys)
            q=self.projection
            need(type(q) is FreshTypedUnion and q.engine is self.engine and q.tables is self.tables
                and all(a is b for a,b in zip((q,q.statement,q.plans,q.slot_types,q.slot_keys),self.projection_anchor)))
            fused,fused_fps=q.read(c,latest,with_fingerprints=True);self.fused_reads+=1
            need(set(fused)==set(fused_fps)=={t.name for t,_ in latest})
        for (t,bound),(cols,pk) in zip(latest,self.columns):
            rows=fused[t.name] if self.use_fresh_union else [dict(x) for x in c.execute(sa.select(t).limit(bound+1)).mappings().all()]
            need(len(rows)<=bound)
            if t is g.custody:
                key={k:h[k] for k in pk}
                need([x for x in rows if all(x[k]==v for k,v in key.items())]==[dict(h)])
            if t is g.writer:
                w=[x for x in rows if all(x[k]==v for k,v in m.account.items())]
                need(len(w)==1 and w[0]["epoch"]==m.scope.epoch and w[0]["term"]==1)
            if t is g.binding:
                owner=[x for x in rows if all(x[k]==v for k,v in m.physical.items())]
                need(len(owner)==1 and owner[0]["epoch"]==m.scope.epoch and owner[0]["owner"]=="PB1"
                    and owner[0]["lifecycle"]==m.identity.lifecycle_id)
            # Fused reader calls the identical original type-tagged
            # _fingerprint_rows on each reconstructed complete table.
            fp=fused_fps[t.name] if self.use_fresh_union else _fingerprint_rows(rows,cols,pk,t.name)
            parts.append((t.name,len(rows),fp))
        self.active_context(c)
        need(source_state(m,captured_positions=positions)==source_before)
        self.reads+=1
        return tuple(parts),source_before,dict(h)

    def projection_key(self,c,cap,source):
        self.active_context(c);m=self.m;second=m.second
        prior=self.prior._retry_prior.get();third=second.third_prior.get()
        need(cap is second.cap and source is second.cancel and prior is not None and third is not None
            and prior[0] is third[0] is c and type(prior[2]) is tuple and type(third[2]) is tuple)
        p,item,r,j=prior[1]
        def keys(xs):
            out=[]
            for t,k,v in xs:
                need(any(t is a for a,_ in self.tables) and type(k) is str and k in t.c and type(v) is str)
                out.append((t.name,k,v))
            need(len(set(out))==len(out));return tuple(out)
        # Exact fresh original _retry_prior and third_prior projections,
        # no caller-supplied broad exclusions; canonical all original inputs.
        return digest(_primitive(dict(cap=asdict(cap),cancel=asdict(source),first_link=(p,encode(item),dict(r),dict(j)),
            prior_exclusions=keys(prior[2]),third_exclusions=keys(third[2]),current_action=dict(third[1]))))

    def verify(self,c,cap,source):
        ctx=self.m.atomic_apply.get()
        if ctx is None:
            self.outside+=1
            if self.final_guard:self.post_dml+=1
            return self.original(c,cap,source)
        self.active_context(c)
        if self.disabled:
            self.post_dml+=1
            return self.original(c,cap,source)
        need(not self.reading and not self.final_guard)
        self.reading=True
        try:
            if self.entry is None:
                prior=self.prior._retry_prior.get();third=self.m.second.third_prior.get()
                key=self.projection_key(c,cap,source);before=self.raw_guard(c)
                result=self.original(c,cap,source);self.checks+=1
                after=self.raw_guard(c)
                need(before==after and self.projection_key(c,cap,source)==key
                    and self.prior._retry_prior.get() is prior and self.m.second.third_prior.get() is third)
                self.entry=(key,after,deepcopy(result),cap,source)
                return result
            hook=FAULT.get()
            if hook is not None:hook(c,self.m,"BEFORE_REPEATED_PRIOR_PROOF")
            prior=self.prior._retry_prior.get();third=self.m.second.third_prior.get()
            key=self.projection_key(c,cap,source);raw=self.raw_guard(c)
            need(key==self.entry[0] and raw==self.entry[1] and cap is self.entry[3] and source is self.entry[4]
                and self.prior._retry_prior.get() is prior and self.m.second.third_prior.get() is third)
            self.hits+=1
            # Never return any own current third proof, reservation, receipt
            # or economics. Exact original first terminal result only.
            return deepcopy(self.entry[2])
        finally:self.reading=False

    def record(self,identity,**kw):
        ctx=self.m.atomic_apply.get()
        if ctx is None:return self.original_record(identity,**kw)
        c=kw.get("_conn");self.active_context(c)
        need(not self.reading and not self.disabled and not self.final_guard and self.entry is not None
            and identity==self.m.identity and kw.get("attempt_id")==THIRD_SPEC.attempt
            and kw.get("state")=="FILLED" and kw.get("cumulative_filled_qty")==2 and kw.get("authoritative") is True)
        # Last independent full raw/source guard under the already locked
        # original writer, before original economic claim DML. The original
        # current own checks, base and all original writes are not changed.
        self.reading=True
        try:
            hook=FAULT.get()
            if hook is not None:hook(c,self.m,"BEFORE_LAST_PRE_ECONOMIC_GUARD")
            need(self.raw_guard(c)==self.entry[1])
        finally:self.reading=False
        self.final_guard=True;self.entry=None;self.disabled=True
        return self.original_record(identity,**kw)

    def report(self):
        return dict(original_prior_checks_in_apply=self.checks,reused_prior_only=self.hits,
            outside_original_checks=self.outside,post_dml_original_checks=self.post_dml,raw_guards=self.reads,
            final_pre_economic_guard=self.final_guard,native_nonlock_dml_after_guard=self.first_dmls,
            fresh_union_enabled=self.use_fresh_union,fresh_union_reads=self.fused_reads,
            projection_schema_only=True,no_previous_raw_row_reuse=True,no_own_proof_cache=True,no_cross_mutation_cache=True,no_replay_cache=True)

def optimized_drain(receipt,receipt_digest,**kw):
    m=receipt.x
    # Prospective cold receipt variant uses original exact implementation;
    # no reused proof in receipt-only child or live/default path.
    if type(receipt) is not SelectedThirdReceipt or type(receipt.sell) is not SelectedThirdSettlement:
        return ORIGINAL_DRAIN(receipt,receipt_digest,**kw)
    window=PrefixWindow(receipt,receipt_digest)
    sa.event.listen(m.g.engine,"before_cursor_execute",window.observe)
    try:
        with patch.object(window.prior,"verify_cancelled",new=window.verify),patch.object(m.g.claims,"record_observation",new=window.record):
            return ORIGINAL_DRAIN(receipt,receipt_digest,**kw)
    finally:
        sa.event.remove(m.g.engine,"before_cursor_execute",window.observe)
        window.entry=None;window.projection=None;window.projection_anchor=None
        report=REPORT.get()
        if report is not None:report.append(window.report())

@contextmanager
def installed(report=None,*,fault=None,use_fresh_union=False):
    need(REPORT.get() is None and FAULT.get() is None and USE_FRESH_UNION.get() is False and type(use_fresh_union) is bool)
    t=REPORT.set(report);f=FAULT.set(fault);u=USE_FRESH_UNION.set(use_fresh_union)
    try:
        with patch.object(SelectedThirdReceipt,"drain_sell",new=optimized_drain):
            yield
    finally:USE_FRESH_UNION.reset(u);FAULT.reset(f);REPORT.reset(t)
