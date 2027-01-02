"""Instrumented validation-only object-lifetime diagnostic for native TP1 DONE.

No GC settings changed, forced collection, DEBUG_SAVEALL or strong references
to candidate objects across collection. Observations perturb allocations and
are not performance measurements. Birth means tracked SQLAlchemy object
observed absent immediately before and present immediately after one exact
source call; intermediate allocations and untrackable/nonweakref objects are
not attributed to that call. Censored weakref deaths during GC are exact
object-lifetime evidence, not an accounting of gc's collected counter.
"""
from contextlib import contextmanager, ExitStack
from collections import Counter
from functools import wraps
from threading import get_ident
from time import perf_counter_ns,thread_time_ns
from unittest.mock import patch
import gc,weakref

from us_tp1_third_paired_profiler import ThirdBoundaryProfiler
from tp1_common_typed_contract_bridge import TypedNativeTargetRegistry
from trader.compact_core_v4.us_standard_tp1_third_fixture import USStandardTP1ThirdFixture


def _type_metadata(t):
    # Some tracked extension/metaclass types expose descriptors instead of
    # literal module/qualname strings. Never stringify or execute those.
    try:module=type.__getattribute__(t,"__module__")
    except (AttributeError,TypeError):module=None
    try:qualname=type.__getattribute__(t,"__qualname__")
    except (AttributeError,TypeError):qualname=None
    return (module if type(module) is str else None,qualname if type(qualname) is str else None)


def _typename(x):
    module,qualname=_type_metadata(type(x))
    return (module if module is not None else "<nontext-module>")+"."+(qualname if qualname is not None else "<nontext-qualname>")


def _sa_name(x):
    module,qualname=_type_metadata(type(x))
    return module+"."+qualname if module is not None and qualname is not None and module.startswith("sqlalchemy.") else None


def _sa_ids():
    # Temporary list only. No actual object reference returned or retained.
    return {id(x) for x in gc.get_objects() if _sa_name(x) is not None}


def _tracked_ids():
    # A type/ID census is only disappearance from the *tracked list*, not
    # exact death: untracking and ID reuse are possible. Never save objects.
    return {id(x):_typename(x) for x in gc.get_objects()}


def _counts(xs):
    return dict(sorted(Counter(xs).items()))


@contextmanager
def observe_allocations(*,variant):
    if variant not in ("B","C"):raise ValueError("exact B or C")
    # Deliberately nontext module descriptor: do not invoke, stringify or
    # attribute it to SQLAlchemy. Real extension type discovered in prior run.
    class NonTextModule:
        __module__=property(lambda self: (_ for _ in ()).throw(AssertionError("observer must not invoke descriptor")))
    assert _sa_name(NonTextModule()) is None and _typename(NonTextModule()).startswith("<nontext-module>.")
    state=(gc.isenabled(),gc.get_threshold(),tuple(gc.callbacks),gc.get_debug())
    if not state[0]:raise AssertionError("original enabled GC required")
    observed={};calls=[];events=[];open_gc={};scopes=[];errors=[];main=get_ident()
    # Limit diagnostic evidence, never mutate actual expression or results.
    MAX_REFS=120000
    label=["before_measured_boundaries"];project_stack=[];done_projects=[];observer_depth=[0]

    def current_scope():return scopes[-1] if scopes else None

    def register_after(before,phase,call_id,graph_root_ids=()):
        new=Counter();tracked=Counter();no_weak=Counter();direct=[]
        graph_root_ids=set(graph_root_ids)
        for obj in gc.get_objects():
            name=_sa_name(obj)
            if name is None:continue
            k=id(obj)
            if k in before:continue
            new[name]+=1
            prior=observed.get(k)
            if prior is not None and prior[0]() is not None:
                # Globally first observed birth only; never re-label nested
                # call or same unchanged object.
                continue
            try:ref=weakref.ref(obj)
            except TypeError:
                no_weak[name]+=1;continue
            if len(observed)>=MAX_REFS and k not in observed:raise AssertionError("bounded diagnostic references")
            observed[k]=(ref,phase,call_id,name,k in graph_root_ids)
            tracked[name]+=1
            if k in graph_root_ids:direct.append(name)
        # The local loop variable/list dies before any result is returned.
        return dict(new_visible_by_exact_type=dict(sorted(new.items())),
            first_weakref_observed_by_type=dict(sorted(tracked.items())),
            nonweakref_by_type=dict(sorted(no_weak.items())),
            direct_new_template_root_types=sorted(direct))

    def around(phase,fn,*,template=False):
        @wraps(fn)
        def wrapped(*a,**k):
            # The broad all-source census previously timed out after 10/12.
            # Observe births only in actual statement-template construction;
            # other original native calls retain timing/counts, no census.
            before=None
            if template:
                observer_depth[0]+=1
                try:before=_sa_ids()
                finally:observer_depth[0]-=1
            call_id=len(calls)+1
            row=dict(id=call_id,phase=phase,boundary=label[0]);calls.append(row)
            scopes.append(call_id)
            start=perf_counter_ns();cpu=thread_time_ns()
            try:
                result=fn(*a,**k)
                row["original_wall_ms"]=(perf_counter_ns()-start)/1e6
                row["original_thread_cpu_ms"]=(thread_time_ns()-cpu)/1e6
                roots=()
                if template:
                    roots=tuple(id(x) for x in (result.first,*result.flags,
                        result.target_seed_statement,result.receipt_seed_statement,result.projection_statement))
                if template:
                    observer_depth[0]+=1
                    try:row.update(register_after(before,phase,call_id,roots))
                    finally:observer_depth[0]-=1
                else:
                    row.update(new_visible_by_exact_type={},first_weakref_observed_by_type={},nonweakref_by_type={},direct_new_template_root_types=[])
                return result
            finally:
                assert scopes.pop()==call_id
        return wrapped

    def on_gc(phase,info):
        if get_ident()!=main or info.get("generation")!=2:return
        if phase=="start":
            if open_gc:errors.append("overlapping gen2");return
            # Census first; timestamp after observer bookkeeping so interval
            # excludes the largest start-observer cost.
            census=_tracked_ids() if label[0]=="done" and project_stack and observer_depth[0]==0 else None
            # Retain exact weakref object and labels, not just an id which a
            # destructor might reuse. No referent retained across collection.
            alive=tuple(entry for entry in observed.values() if entry[0]() is not None)
            open_gc.update(census=census,alive=alive,boundary=label[0],scope=current_scope(),
                project=project_stack[-1] if project_stack else None,observer_snapshot_active=observer_depth[0]>0,
                start=perf_counter_ns(),cpu=thread_time_ns())
        elif phase=="stop":
            stop=perf_counter_ns();cpu=thread_time_ns()
            if not open_gc:errors.append("missing gen2 start");return
            # Compare exact weakref objects independent of possibly reused IDs.
            gone=[entry for entry in open_gc["alive"] if entry[0]() is None]
            former=open_gc["census"]
            now=_tracked_ids() if former is not None else None
            disappeared=[ty for k,ty in former.items() if now.get(k)!=ty] if former is not None else []
            events.append(dict(boundary=open_gc["boundary"],source_scope=open_gc["scope"],done_project=open_gc["project"],observer_snapshot_active=open_gc["observer_snapshot_active"],
                observer_interval_wall_ms=(stop-open_gc["start"])/1e6,
                observer_interval_thread_cpu_ms=(cpu-open_gc["cpu"])/1e6,
                collected=info["collected"],uncollectable=info["uncollectable"],
                observed_weakrefs_alive_before=len(open_gc["alive"]),known_weakref_deaths_during=len(gone),
                weakref_deaths_by_birth_phase=_counts(e[1] for e in gone),
                weakref_deaths_by_birth_call=_counts(str(e[2]) for e in gone),
                weakref_deaths_by_exact_type=_counts(e[3] for e in gone),
                direct_template_root_weakref_deaths=_counts(e[3] for e in gone if e[4]),
                tracked_list_census_performed=former is not None,
                tracked_list_id_type_disappearance_count=len(disappeared) if former is not None else None,
                tracked_list_id_type_disappearance_top40=Counter(disappeared).most_common(40)))
            open_gc.clear()

    original_measure=ThirdBoundaryProfiler.measure
    @wraps(original_measure)
    def measured(instance,fixture,name,invoke):
        old=label[0];label[0]=name
        try:return original_measure(instance,fixture,name,invoke)
        finally:label[0]=old

    original_project=USStandardTP1ThirdFixture._project
    @wraps(original_project)
    def projected(instance,c,proof,phase,*a,**k):
        if label[0]!="done":return original_project(instance,c,proof,phase,*a,**k)
        index=len(done_projects)+1;done_projects.append(index);project_stack.append(index)
        try:return original_project(instance,c,proof,phase,*a,**k)
        finally:assert project_stack.pop()==index

    gc.callbacks.append(on_gc)
    output={}
    try:
        with ExitStack() as stack:
            stack.enter_context(patch.object(ThirdBoundaryProfiler,"measure",measured))
            stack.enter_context(patch.object(USStandardTP1ThirdFixture,"_project",projected))
            stack.enter_context(patch.object(TypedNativeTargetRegistry,"_native_projection",
                around("original_native_projection",TypedNativeTargetRegistry._native_projection)))
            if variant=="C":
                from tp1_common_us_statement_template import USNativeStatementTemplate
                from tp1_common_us_read_projection import USNativeReadProjection
                descriptor=USNativeStatementTemplate.__dict__["build"]
                assert isinstance(descriptor,classmethod)
                stack.enter_context(patch.object(USNativeStatementTemplate,"build",
                    classmethod(around("statement_template_build",descriptor.__func__,template=True))))
                stack.enter_context(patch.object(USNativeReadProjection,"__init__",
                    around("native_projection_init",USNativeReadProjection.__init__)))
                stack.enter_context(patch.object(USNativeReadProjection,"revalidate",
                    around("native_projection_revalidate",USNativeReadProjection.revalidate)))
            yield output
    finally:
        gc.callbacks.remove(on_gc)
        assert state==(gc.isenabled(),gc.get_threshold(),tuple(gc.callbacks),gc.get_debug())
        assert not open_gc and not scopes and not errors and not project_stack and observer_depth[0]==0
        assert done_projects==[1,2,3,4]
        assert calls
        output.update(dict(variant=variant,calls=calls,gen2_events=events,done_projects=done_projects,
            exact_weakrefs_still_alive=sum(e[0]() is not None for e in observed.values()),
            retained_identity_slots=len(observed),total_first_weakref_observations=sum(sum(c.get("first_weakref_observed_by_type",{}).values()) for c in calls),gc_configuration_unchanged=True,
            tracked_list_disappearance_is_not_death=True,source_birth_is_after_call_observation_not_total_allocations=True,
            known_deaths_not_total_gc_collected=True,observer_perturbs_timing=True,
            observer_snapshot_gc_not_source_attribution=True,
            birth_capture_scope="statement_template_build_only",
            tracked_list_census_scope="actual_done_project_only",
            previous_timeout=53299126849,
            diagnostic_only=True,no_performance_acceptance=True))
