"""Validation-only observation of exact positive native TP1 third boundaries.

No new DB query, no algorithm change, no SQL parameters/raw values, no tracing
or GC tuning. Nested callback timings inclusive/non-additive.
"""
from contextlib import ExitStack
from functools import wraps
from unittest.mock import patch
from time import perf_counter_ns
from collections import Counter
import re
import gc
from tp1_common_typed_contract_bridge import TypedNativeTargetRegistry
from us_tp1_completion_once_0102 import Terminal3CompletionRawContext
import sqlalchemy as sa
from trader.settlement.schema import applications,evidence
from trader.compact_core_v4.us_standard_tp1_third_fixture import USStandardTP1ThirdFixture
from trader.compact_core_v4.us_standard_tp1_second_fixture import USStandardTP1SecondFixture
from trader.compact_core_v4.us_standard_tp1_native_fixture import USStandardTP1FixtureRoute
from us_tp1_completion_audit import USCompletionFixture
from tp1_common_terminal2_raw_prefix import Terminal2RawPrefixContext
from trader.compact_core_v4.reservation_gateway import IsolatedReservationGateway
from trader.compact_core_v4.decision_reservation_handoff import IsolatedDecisionReservationHandoff

class ThirdBoundaryProfiler:
    def __init__(self):self.boundaries={}
    def measure(self,fixture,name,invoke):
        if name in self.boundaries:raise AssertionError("duplicate profile boundary")
        engine=fixture.engine
        names={x.name for x in fixture.g.metadata.tables.values()}
        names.update((applications.name,evidence.name))
        rt=fixture.runtime
        for table in (rt._inbox.events,rt._buy.outcomes,rt._sell.outcomes,rt._cash_gate.cash,rt._cash_gate.reserved,rt._cash_gate.cash_refreshes):names.add(table.name)
        for attr in ("cancel_source_table","registry","probe"):
            o=getattr(fixture,attr,None)
            if attr=="registry" and o is not None:names.update((o.targets.name,o.native_enrollment.name))
            elif attr=="probe" and o is not None:names.add(o.table.name)
            elif o is not None:names.add(o.name)
        pattern=re.compile(r"\b(?:"+"|".join(re.escape(x) for x in sorted(names,key=len,reverse=True))+r")\b",re.IGNORECASE)
        sql_ops=Counter();tables=Counter();sql_ns=Counter();callbacks=Counter();callback_ns=Counter();pending={}
        def op_name(context,statement):
            obj=getattr(getattr(context,"compiled",None),"statement",None)
            for attr,label in (("is_select","SELECT"),("is_insert","INSERT"),("is_update","UPDATE"),("is_delete","DELETE")):
                if getattr(obj,attr,False) is True:return label
            match=re.match(r"\s*([A-Za-z]+)",statement)
            label=match.group(1).upper() if match is not None else "GENERIC"
            return label if label in {"SELECT","INSERT","UPDATE","DELETE","WITH","SET","SHOW","BEGIN","COMMIT","ROLLBACK","SAVEPOINT","RELEASE"} else "GENERIC"
        def before(conn,cursor,statement,parameters,context,executemany):
            label=op_name(context,statement);sql_ops[label]+=1
            for tab in set(x.lower() for x in pattern.findall(statement)):tables[tab]+=1
            key=id(context)
            if key in pending:raise AssertionError("duplicate cursor context")
            pending[key]=(label,perf_counter_ns())
        def after(conn,cursor,statement,parameters,context,executemany):
            label,started=pending.pop(id(context))
            sql_ns[label]+=perf_counter_ns()-started
        specs=(
            (TypedNativeTargetRegistry,("_native_projection","_verified_target")),
            (Terminal3CompletionRawContext,("read",)),
            (USStandardTP1ThirdFixture,("_build","_clean_read","_signal","_prior_fingerprint","_project","_active","_own_book","verify_reservation","verify_preio","receipt_base","completed")),
            (USStandardTP1SecondFixture,("_root","_first_leg","_root_storage","_prefix","_active_inventory","_closed_book","_account","terminal_second","terminal_second_extended","_same_locked_second","stored")),
            (USStandardTP1FixtureRoute,("_read","_quote_current","_capture_historical_context","validate_reservation","verify_preio","final_source_current","handoff_source_current")),
            (USCompletionFixture,("root","_anchor","_linked","_inventory","_source_current")),
            (Terminal2RawPrefixContext,("read",)),
            (IsolatedReservationGateway,("_locked","reserve_sell")),
            (IsolatedDecisionReservationHandoff,("reserve_then_complete",)),
        )
        def wrapped(cls,method):
            fn=getattr(cls,method);key=cls.__name__+"."+method
            @wraps(fn)
            def delegate(instance,*args,**kwargs):
                callbacks[key]+=1;started=perf_counter_ns()
                try:return fn(instance,*args,**kwargs)
                finally:callback_ns[key]+=perf_counter_ns()-started
            return delegate
        gc_start={};gc_count=Counter();gc_ns=Counter()
        def observe_gc(phase,info):
            generation=info["generation"]
            if phase=="start":gc_start[generation]=perf_counter_ns()
            elif phase=="stop":
                started=gc_start.pop(generation,None)
                if started is not None:
                    gc_count[generation]+=1;gc_ns[generation]+=perf_counter_ns()-started
        with ExitStack() as stack:
            if name=="done":
                gc.callbacks.append(observe_gc);stack.callback(gc.callbacks.remove,observe_gc)
            for cls,methods in specs:
                for method in methods:stack.enter_context(patch.object(cls,method,wrapped(cls,method)))
            sa.event.listen(engine,"before_cursor_execute",before);stack.callback(sa.event.remove,engine,"before_cursor_execute",before)
            sa.event.listen(engine,"after_cursor_execute",after);stack.callback(sa.event.remove,engine,"after_cursor_execute",after)
            started=perf_counter_ns()
            result=invoke()
            elapsed=perf_counter_ns()-started
        if pending:raise AssertionError("uncounted cursor result")
        self.boundaries[name]=dict(wall_ms=round(elapsed/1e6,3),sql_count=sum(sql_ops.values()),sql_by_op=dict(sorted(sql_ops.items())),
            sql_cursor_ms=round(sum(sql_ns.values())/1e6,3),sql_cursor_by_op_ms={k:round(v/1e6,3) for k,v in sorted(sql_ns.items())},
            gc_collections=dict(sorted(gc_count.items())),gc_ms={str(k):round(v/1e6,3) for k,v in sorted(gc_ns.items())},
            table_mentions=dict(sorted(tables.items())),callback_count=dict(sorted(callbacks.items())),
            callback_inclusive_ms={k:round(v/1e6,3) for k,v in sorted(callback_ns.items())})
        return result
