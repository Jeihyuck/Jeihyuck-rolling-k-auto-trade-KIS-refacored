"""Explicit isolated KR same-writer pure callback-group optimization.
One complete original market proof, full raw DB+source guard before/after,
no proof reuse across a native mutation, writer transaction or connection.
Not a production cache, MVCC snapshot, external ABA or execution authority.
"""
from contextlib import ExitStack,contextmanager
from contextvars import ContextVar
from dataclasses import asdict,is_dataclass
from datetime import timedelta
from unittest.mock import patch
import sqlalchemy as sa
from trader.settlement.schema import applications,evidence
from trader.compact_core_v4.decision_payload import encode,_event
from kr_tp1_selective_fake_execution_fixture import need
from kr_tp1_third_final_fixture import KRThirdFinalFixture
from kr_tp1_second_partial_cancel_fixture import KRSecondPartialCancelFixture
from tp1_common_exact_raw_fingerprint import _primitive,_normalized_columns,_fingerprint_rows
from tp1_common_orderless_continuation import dump,digest
from tp1_common_verified_kr_fixture_tuple import audit_verified_kr_second_fixture_tuple,audit_verified_kr_third_fixture_tuple
import kr_tp1_third_final_fixture as native

ORIGINAL_INITIAL=KRThirdFinalFixture.initial
ORIGINAL_TERMINAL=KRThirdFinalFixture.read_terminal
ACTIVE=ContextVar("kr_exact_pure_callback_window",default=None)
FAULT=ContextVar("kr_isolated_snapshot_fault",default=None)

def tables(m):
    g=m.g;rt=m.rt;cash=rt._cash_gate;second=m.second
    # Entire bounded validation fixture, not a production account scan.
    # Include all actual original roots, ownership, source/clock state,
    # full prior/own raw sidecars and otherwise empty specialized roots.
    return ((g.writer,4),(g.custody,128),(g.binding,128),(g.balance_poll_state,8),
        (g.actions,12),(g.attempts,16),(g.reservations,16),(g.ack_bindings,16),(g.dispatch_journal,16),
        (g.receipts,64),(g.cancel_proofs,16),(g.local_no_send,8),(g.recovery_cursor,16),
        (g.tqqq_cancel_proofs,8),(g.tqqq_exit_proofs,8),(g.us_runner_proofs,8),(g.us_runner_quote_refresh,8),
        (g.us_order_clocks,8),(cash.cash,8),(cash.reserved,16),(cash.slot_budget,16),(cash.slot_claims,16),
        (cash.cash_refreshes,16),(cash.sell_cash_refreshes,16),(rt._buy.outcomes,16),(rt._sell.outcomes,16),
        (rt._inbox.lanes,32),(rt._inbox.symbols,256),(rt._inbox.events,256),(applications,32),(evidence,128),
        (m.e.registry.native_enrollment,4),(m.e.registry.targets,4),(m.e.bindings,4),
        (second.prior.cancel_source,4),(second.bindings,4),(second.cancel_sidecar,4),(m.bindings,4))

def optional(value):
    if value is None:return None
    need(is_dataclass(value))
    return asdict(value)

def source_state(m,*,captured_positions=None):
    s=m.second;fx=m.fx
    # Full provided in-memory dataclass contents including raw book/ACK
    # mappings, immutable cutoff bodies and original observed/custody cap.
    # Known original historical policy inputs also bound; no repr/coercion.
    def capture(x):
        return dict(cap=optional(x.cap),cancel=optional(x.cancel),balance=optional(x.balance),cutoff=optional(x.cutoff),
            closed={k:optional(v) for k,v in x.closed.items()},acks={k:optional(v) for k,v in x.acks.items()},
            books={k:optional(v) for k,v in x.books.items()})
    b=fx.original_buy;bc=b.context;q=bc.quote
    data=dict(third=capture(m),second=capture(s),second_partial=optional(s.partial_cap),second_cancel=optional(s.cancel2),
        admission=m.admission,scope=asdict(m.scope),identity=asdict(m.identity),now=fx.now,base=fx.base,
        positions=([fx.position(i) for i in (0,2,3,5,10)] if captured_positions is None else captured_positions),
        fixture_original_buy=dict(status=b.status,receipt_digest=b.receipt_digest,candidate_sha=b.candidate_sha,
            enrollment_digest=b.enrollment_digest,verified_qty=b.verified_applied_qty,verified_notional=b.verified_applied_notional,
            binding_json=b.binding_json,price_basis=b.price_basis,order_authorized=b.order_authorized,
            context=dict(identity=asdict(bc.identity),symbol=bc.symbol,item=encode(bc.item),
                bar_event_id=bc.bar_event_id,bar_event_digest=bc.bar_event_digest,
                quote=dict(event=_event(q.event),last=q.last,bid=q.bid,ask=q.ask,native_cumulative_volume=q.native_cumulative_volume,
                    native_weighted_average=q.native_weighted_average),
                style=bc.style,decision_at=bc.decision_at,
                max_quote_age=(bc.max_quote_age.days,bc.max_quote_age.seconds,bc.max_quote_age.microseconds),
                native_evidence_preimage=bc.native_evidence_preimage,native_evidence=bc.native_evidence,
                native_kr_buy_proof=bc.native_kr_buy_proof,attempt_id=bc.attempt_id,client_key=bc.client_key,
                requested_qty=bc.requested_qty,verified_quote_owner=bc.verified_quote_owner,order_authorized=bc.order_authorized)))
    return digest(_primitive(data))

def refs(m):
    s=m.second;e=m.e;fx=m.fx;rt=m.rt;g=m.g;registry=e.registry
    need(s.e is e and s.fx is fx and s.g is g and s.rt is rt and e.g is g and e.rt is rt and e.fx is fx
        and fx.rt is rt and fx.g is g and registry.runtime is rt and registry.g is g and registry.inbox is rt._inbox
        and fx.probe.table is registry.native_enrollment
        and s.scope==m.scope==e.scope==fx.scope and s.identity==m.identity==e.identity and s.symbol==m.symbol==e.symbol==fx.symbol
        and s.account==m.account and s.physical==m.physical
        and s.prior.e is e and s.prior.g is g)
    return (m,g,rt,rt._cash_gate,rt._inbox,e,registry,s,s.prior,fx,fx.ws_gate,fx.ws_owner,fx.probe,
        fx.probe.table,registry.native_enrollment,fx.original_buy,fx.original_buy.context)

class RawWindow:
    def __init__(self,m,c,phase):
        need(type(m) is KRThirdFinalFixture and type(m.second) is KRSecondPartialCancelFixture
            and c.engine is m.g.engine and c.in_transaction() and c.get_transaction() is not None
            and c.dialect.name in ("postgresql","sqlite") and ACTIVE.get() is None
            and phase in ("INITIAL","TERMINAL"))
        self.m=m;self.c=c;self.phase=phase;self.root=c.get_transaction();self.nested=c.get_nested_transaction()
        self.objects=refs(m);self.tables=tables(m)
        need(len({t.name for t,_ in self.tables})==len(self.tables))
        self.keys=tuple(_normalized_columns(t) for t,_ in self.tables)
        self.before=None;self.mutation_seen=False;self.finished=False
        self.sqlite_locks=tuple((t,t.update().where(m.g._where(t,k)).values({col:t.c[col]}))
            for t,k,col in ((m.g.writer,m.account,"term"),(m.g.custody,m.physical,"holding")))
        def no_mutation(conn,cursor,statement,parameters,context,executemany):
            # Reject every non-SELECT operation on this fixture engine
            # during the read-only callback group, even attempted same-txn
            # update+restore. No claim about external raw DBAPI/ABA.
            verb=statement.lstrip().split(None,1)[0].upper() if statement.strip() else ""
            if verb!="SELECT":
                # The exact original SQLite lock is a no-op self-assignment,
                # not an economic DML. Preserve only its exact table/key/
                # update shape on this same original connection.
                compiled=getattr(context,"compiled",None);stmt=getattr(compiled,"statement",None)
                original_lock=(conn is self.c and conn.dialect.name=="sqlite" and not executemany
                    and getattr(stmt,"is_update",False) is True
                    and type(getattr(context,"compiled_parameters",None)) is list and len(context.compiled_parameters)==1
                    and any(getattr(stmt,"table",None) is t and stmt.compare(expected,compare_values=True)
                        and context.compiled_parameters[0]==expected.compile(dialect=conn.dialect).params
                        for t,expected in self.sqlite_locks))
                if not original_lock:
                    self.mutation_seen=True
                    raise ValueError("KR_RAW_WINDOW_DML_DENIED")
        self.observer=no_mutation

    def __enter__(self):
        self.token=ACTIVE.set(self)
        sa.event.listen(self.c.engine,"before_cursor_execute",self.observer)
        try:self.before=self.read()
        except BaseException:
            sa.event.remove(self.c.engine,"before_cursor_execute",self.observer);ACTIVE.reset(self.token)
            raise
        return self

    def __exit__(self,*exc):
        sa.event.remove(self.c.engine,"before_cursor_execute",self.observer)
        ACTIVE.reset(self.token)

    def read(self):
        m=self.m;c=self.c
        need(ACTIVE.get() is self and not self.mutation_seen and c.engine is m.g.engine and c.in_transaction()
            and c.get_transaction() is self.root and c.get_nested_transaction() is self.nested
            and all(a is b for a,b in zip(refs(m),self.objects)))
        latest=tables(m)
        need(len(latest)==len(self.tables) and all(a is b and n==v for (a,n),(b,v) in zip(latest,self.tables))
            and tuple(_normalized_columns(t) for t,_ in latest)==self.keys)
        h=m.locked(c) # exact original writer, then physical custody and owner
        g=m.g
        need(h is not None and h["holding"]==h["orderable"]==(2 if self.phase=="INITIAL" else 0))
        fingerprints=[]
        for (t,bound),(cols,pk) in zip(latest,self.keys):
            rows=[dict(x) for x in c.execute(sa.select(t).limit(bound+1)).mappings().all()]
            need(len(rows)<=bound)
            if t is g.custody:
                # Physical custody read above is independently checked in
                # full unfiltered exact table snapshot.
                key={k:h[k] for k in pk}
                need([x for x in rows if all(x[k]==v for k,v in key.items())]==[dict(h)])
            if t is g.writer:
                wr=[x for x in rows if all(x[k]==v for k,v in m.account.items())]
                need(len(wr)==1 and wr[0]["epoch"]==m.scope.epoch and wr[0]["term"]==1)
            if t is g.binding:
                owner=[x for x in rows if all(x[k]==v for k,v in m.physical.items())]
                need(len(owner)==1 and owner[0]["epoch"]==m.scope.epoch and owner[0]["owner"]=="PB1"
                    and owner[0]["lifecycle"]==m.identity.lifecycle_id)
            if t is g.balance_poll_state:
                # Independently bind the very same current account-generation
                # row already validated by the original native proof. No
                # later SQL or cached generation granted.
                polls=[x for x in rows if all(x[k]==v for k,v in m.account.items())];bp=h["account_source_proof"]
                need(len(polls)==1 and type(bp) is dict and polls[0]["verified_token"]==bp["source_token"]
                    and polls[0]["verified_source_digest"]==bp["source_digest"] and polls[0]["failures"]==0
                    and polls[0]["next_ms"]==0 and polls[0]["active_token"] is None)
            fingerprints.append((t.name,len(rows),_fingerprint_rows(rows,cols,pk,t.name)))
        return tuple(fingerprints),source_state(m),dict(h)

    def finish(self,*,claim=None):
        need(not self.finished and self.before is not None)
        after=self.read()
        need(not self.mutation_seen and after==self.before)
        self.finished=True
        # Callback-free final source clock and original local quote/session
        # checks after last SQL. Original native admission/arm/dispatch
        # remains unmodified. Terminal historical proof never restamps quote.
        h=after[2]
        if self.phase=="INITIAL":
            need(self.m.raw_balance_current(h,2))
            if claim is not None:
                need(self.m.current(claim.item,claim.item.event.observed_at+timedelta(seconds=5),h))
        else:need(self.m.raw_balance_current(h,0))

def same_args(actual,expected):
    return type(actual) is tuple and type(expected) is tuple and len(actual)==len(expected) and all(
        a is b for a,b in zip(actual,expected))

def optimized_initial(m,c,claim=None):
    actual=m.second.remaining_evidence;seen=[];used=[]
    with RawWindow(m,c,"INITIAL") as guard:
        def first(conn):
            need(conn is c and ACTIVE.get() is guard and not seen)
            v=actual(conn) # exact actual original complete native proof once
            seen.append(v);return v
        def pure(**kw):
            need(ACTIVE.get() is guard and len(seen)==1 and not used)
            root,first,second,proof,action,custody=seen[0]
            legs=kw["legs"]
            need(type(legs) is tuple and same_args(legs,(first,second)) and same_args(
                (kw["root"],kw["second_proof"],kw["action"],kw["custody"]),(root,proof,action,custody)))
            hook=FAULT.get()
            if hook is not None:hook(c,m,"INITIAL")
            used.append(True)
            # Same original pure native-kind predicate. Exact equality-only
            # callbacks replace duplicate native re-reads, after real proof.
            return audit_verified_kr_second_fixture_tuple(seen[0])
        with patch.object(m.second,"remaining_evidence",new=first),patch.object(native,"audit_kr_native_second_cancelled_terminal_fixture",new=pure):
            result=ORIGINAL_INITIAL(m,c,claim)
        need(used==[True] and len(seen)==1)
        guard.finish(claim=claim)
        return result

def optimized_terminal(m):
    actual=m.terminal_evidence;seen=[];used=[];windows=[]
    # The original public diagnostic opens its own writer transaction.
    # Bind only inside its actual first native callback, finish before the
    # original transaction returns. No new transaction or stale cache.
    with ExitStack() as stack:
        def first(c):
            need(not seen and not windows)
            guard=stack.enter_context(RawWindow(m,c,"TERMINAL"));windows.append(guard)
            v=actual(c);seen.append(v);return v
        def pure(**kw):
            need(len(seen)==len(windows)==1 and not used)
            guard=windows[0];need(ACTIVE.get() is guard)
            root,first,second,third,sp,tp,act,custody=seen[0]
            legs=kw["legs"]
            need(type(legs) is tuple and same_args(legs,(first,second,third)) and same_args(
                (kw["root"],kw["second_proof"],kw["third_proof"],kw["action"],kw["custody"]),(root,sp,tp,act,custody)))
            hook=FAULT.get()
            if hook is not None:hook(guard.c,m,"TERMINAL")
            used.append(True)
            answer=audit_verified_kr_third_fixture_tuple(seen[0])
            guard.finish()
            return answer
        stack.enter_context(patch.object(m,"terminal_evidence",new=first))
        stack.enter_context(patch.object(native,"audit_kr_native_third_full_terminal_fixture",new=pure))
        result=ORIGINAL_TERMINAL(m)
        if result.status=="TARGET_ECONOMICS_REACHED_AUDIT_ONLY":
            need(used==[True] and len(windows)==1 and windows[0].finished)
        return result

@contextmanager
def installed():
    # Explicit validation-only class method substitution. Native class type,
    # source, preIO, receive/apply, retry claim and all original code unchanged.
    with patch.object(KRThirdFinalFixture,"initial",new=optimized_initial),patch.object(KRThirdFinalFixture,"read_terminal",new=optimized_terminal):
        yield

@contextmanager
def inject_fault(hook):
    # Scratch negative controls only; no production callback/config hook.
    need(FAULT.get() is None)
    token=FAULT.set(hook)
    try:yield
    finally:FAULT.reset(token)
