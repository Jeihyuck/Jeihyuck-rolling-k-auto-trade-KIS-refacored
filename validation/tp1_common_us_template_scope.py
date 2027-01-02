"""Validation-only exact original writer-bound SQL expression scope.

Holds a single existing USNativeStatementTemplate, never source rows, native
seed values, projection/verification results, decisions, proof or authority.
Only explicit original read-only fixture method/outer proof scopes may bind;
all original source queries and independent final revalidation remain fresh.
"""
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from threading import get_ident
from tp1_common_us_statement_template import USNativeStatementTemplate,_tables
from tp1_common_typed_contract_bridge import TypedNativeTargetRegistry

LABELS=frozenset(("second_verify_preio","third_verify_preio","third_completed","orderless_locked"))

class ScopedTemplateError(ValueError):
    pass


def require(ok):
    if not ok:raise ScopedTemplateError("exact same original isolated graph-only scope")


@dataclass
class _BoundGraph:
    c:object
    root:object
    nested:object
    runtime:object
    registry:object
    gateway:object
    cash:object
    en:object
    target:object
    tables:tuple
    label:str
    thread_id:int
    template:USNativeStatementTemplate|None=None
    active:bool=True

    @classmethod
    def bind(cls,c,*,runtime,registry,label):
        g=runtime._gateway;cash=runtime._cash_gate
        require(label in LABELS and type(registry) is TypedNativeTargetRegistry
            and registry.runtime is runtime and registry.g is g and registry.inbox is runtime._inbox
            and c.engine is g.engine and c.in_transaction() and c.get_transaction() is not None)
        en=registry.native_enrollment;target=registry.targets
        return cls(c,c.get_transaction(),c.get_nested_transaction(),runtime,registry,g,cash,en,target,
            _tables(runtime,en,target)+(g.cancel_proofs,),label,get_ident())

    def validate(self,c,*,runtime,registry,enrollment_table,target_table):
        g=runtime._gateway;cash=runtime._cash_gate
        current=_tables(runtime,enrollment_table,target_table)+(g.cancel_proofs,)
        require(self.active and self.thread_id==get_ident() and self.c is c and self.root is c.get_transaction()
            and self.nested is c.get_nested_transaction() and c.in_transaction() and c.engine is g.engine
            and self.runtime is runtime and self.registry is registry and self.gateway is g and self.cash is cash
            and type(registry) is TypedNativeTargetRegistry and registry.runtime is runtime and registry.g is g
            and registry.inbox is runtime._inbox and self.en is enrollment_table is registry.native_enrollment
            and self.target is target_table is registry.targets
            and len(self.tables)==len(current) and all(a is b for a,b in zip(self.tables,current)))

    def acquire(self,c,*,runtime,registry,enrollment_table,target_table):
        self.validate(c,runtime=runtime,registry=registry,enrollment_table=enrollment_table,target_table=target_table)
        built=self.template is None
        if built:
            self.template=USNativeStatementTemplate.build(c,runtime=runtime,
                enrollment_table=enrollment_table,target_table=target_table)
        self.template.validate(c,runtime=runtime,enrollment_table=enrollment_table,target_table=target_table)
        return self.template,built

    def close(self):
        # Clear the expression graph and runtime/transaction refs even if a
        # diagnostic caller accidentally retains the scope object.
        self.active=False;self.template=None
        self.c=self.root=self.nested=self.runtime=self.registry=self.gateway=self.cash=self.en=self.target=None
        self.tables=()


class ScopedUSGraphPool:
    """One fixture-local ContextVar, no cross-call template or authority."""

    def __init__(self):
        self._current=ContextVar("validation_us_writer_graph_only",default=None)

    @property
    def active(self):return self._current.get() is not None

    @contextmanager
    def scope(self,c,*,runtime,registry,label):
        require(self._current.get() is None)
        try:bound=_BoundGraph.bind(c,runtime=runtime,registry=registry,label=label)
        except (AttributeError,TypeError,KeyError) as exc:raise ScopedTemplateError("exact graph scope binding unproven") from exc
        token=self._current.set(bound)
        try:yield bound
        finally:
            bound.close()
            self._current.reset(token)

    def acquire(self,c,*,runtime,registry,enrollment_table,target_table):
        bound=self._current.get()
        if bound is None:
            # Exact prior one graph per callback remains the default and in
            # all other original fixture paths; never reuse out of scope.
            return USNativeStatementTemplate.build(c,runtime=runtime,
                enrollment_table=enrollment_table,target_table=target_table),True
        try:return bound.acquire(c,runtime=runtime,registry=registry,
            enrollment_table=enrollment_table,target_table=target_table)
        except (AttributeError,TypeError,KeyError) as exc:raise ScopedTemplateError("exact graph scope context unproven") from exc
