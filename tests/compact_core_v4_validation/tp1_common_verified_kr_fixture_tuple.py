"""Validation-only pure comparator over already verified actual KR tuples.

This module does NOT independently establish native source, writer/custody,
or order authority. Its market caller must hold the exact original writer
and custody, independently verify the whole actual original source once,
compare full bounded raw inventory before and after in that same transaction,
and perform final callback-free current source/session/clock checks. Never
substitute these equality comparators for those checks, use across original
state mutation/connection/transaction, or route to reserve/send.
"""
from trader.execution_state import SemanticActionIdentity
from tp1_common_orderless_continuation import (StageTargetRoot,StageAttemptTerminalAudit,StageActionAudit,
    ContinuationCustodyAudit,ContinuationAudit,audit_kr_native_second_cancelled_terminal_fixture,
    audit_kr_native_third_full_terminal_fixture)


def _same_objects(actual,expected):
    # This is deliberately identity comparison, not caller-defined equality
    # or a native source verification callback. Original audit passes these
    # exact dataclass instances back into its pure callback contract.
    return type(actual) is tuple and type(expected) is tuple and len(actual)==len(expected) and all(a is b for a,b in zip(actual,expected))


def _base_shape(root,legs,action,custody):
    return (type(root) is StageTargetRoot and type(root.identity) is SemanticActionIdentity and type(legs) is tuple
        and all(type(x) is StageAttemptTerminalAudit for x in legs)
        and type(action) is StageActionAudit and type(custody) is ContinuationCustodyAudit
        and root.identity.market=="KR" and root.identity.strategy_owner=="PB1"
        and root.identity.env=="practice")


def audit_verified_kr_second_fixture_tuple(values):
    """Exact independently verified original (root,first,second,proof,action,custody).

    Pure, no native-source callback repeated; actual market proof remains a
    mandatory separate precondition, not created by a matching tuple.
    """
    bad=lambda:ContinuationAudit("VERIFIED_KR_SECOND_FIXTURE_TUPLE_UNPROVEN")
    try:
        if type(values) is not tuple or len(values)!=6:return bad()
        root,first,second,proof,action,custody=values;legs=(first,second)
        if not _base_shape(root,legs,action,custody):return bad()
        from kr_tp1_second_partial_cancel_fixture import KRSecondPartialProof
        if type(proof) is not KRSecondPartialProof:return bad()
        return audit_kr_native_second_cancelled_terminal_fixture(root=root,legs=legs,action=action,custody=custody,second_proof=proof,
            verify_root=lambda r:r is root,
            verify_attempt=lambda r,l:r is root and any(l is x for x in legs),
            verify_current=lambda r,ls,a,h:_same_objects((r,ls,a,h),(root,legs,action,custody)),
            verify_actual_second_proof=lambda r,f,s,p:_same_objects((r,f,s,p),(root,first,second,proof)))
    except (ImportError,ValueError,TypeError,KeyError,AttributeError,ArithmeticError,RuntimeError):return bad()


def audit_verified_kr_third_fixture_tuple(values):
    """Exact independently verified original (root,first,second,third,proof2,proof3,action,custody).

    Full third only; previous exact actual-kind audit still checks original
    first2 + second1 + third2, immutable target5, explicit current0 and no
    fourth. No new proof or stage authorization.
    """
    bad=lambda:ContinuationAudit("VERIFIED_KR_THIRD_FIXTURE_TUPLE_UNPROVEN")
    try:
        if type(values) is not tuple or len(values)!=8:return bad()
        root,first,second,third,proof2,proof3,action,custody=values;legs=(first,second,third)
        if not _base_shape(root,legs,action,custody):return bad()
        from kr_tp1_second_partial_cancel_fixture import KRSecondPartialProof
        from kr_tp1_third_final_fixture import KRThirdFinalProof
        if type(proof2) is not KRSecondPartialProof or type(proof3) is not KRThirdFinalProof:return bad()
        return audit_kr_native_third_full_terminal_fixture(root=root,legs=legs,action=action,custody=custody,
            second_proof=proof2,third_proof=proof3,
            verify_root=lambda r:r is root,
            verify_attempt=lambda r,l:r is root and any(l is x for x in legs),
            verify_current=lambda r,ls,a,h:_same_objects((r,ls,a,h),(root,legs,action,custody)),
            verify_actual_second_proof=lambda r,f,s,p:_same_objects((r,f,s,p),(root,first,second,proof2)),
            verify_actual_third_proof=lambda r,f,s,t,p,q:_same_objects((r,f,s,t,p,q),(root,first,second,third,proof2,proof3)))
    except (ImportError,ValueError,TypeError,KeyError,AttributeError,ArithmeticError,RuntimeError):return bad()
