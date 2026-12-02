"""P0 regression: CREATED-only broker proofs precede SUBMITTED observation.

The native callback is the real ordering boundary. This checks source control
flow without any real KIS calls or broker/database credentials. Native _post
and account reservation contract behavior are covered by their own tests.
"""
from __future__ import annotations

import ast
import inspect
import textwrap

from trader.us.execution import order_router


def _native_boundary_calls():
    tree = ast.parse(textwrap.dedent(inspect.getsource(order_router.route_order)))
    boundary = next(n for n in ast.walk(tree)
                    if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef))
                    and n.name == "_mark_broker_submit_boundary")
    observed = []
    for node in ast.walk(boundary):
        if not isinstance(node, ast.Call):
            continue
        func = node.func
        if isinstance(func, ast.Name):
            name = func.id
        elif isinstance(func, ast.Attribute):
            name = func.attr
        else:
            continue
        observed.append((name, node.lineno, node))
    return observed


def test_native_submit_claim_does_not_invalidate_created_authority():
    calls = _native_boundary_calls()
    submitted = [(line, node) for name, line, node in calls
                 if name == "_record_claim_observation" and node.args
                 and isinstance(node.args[0], ast.Constant)
                 and node.args[0].value == "SUBMITTED"]
    assert len(submitted) == 1
    persisted_at, _ = submitted[0]
    for guarded in ("assert_reserved_submit_authority",
                    "verify_us_tp_claim_stage_at_http_boundary",
                    "_assert_tp_post_quote_submit_authority"):
        checks = [line for name, line, _ in calls if name == guarded]
        assert checks, f"native callback lost {guarded} check"
        assert max(checks) < persisted_at, (
            f"{guarded} runs after SUBMITTED and can self-fence CREATED"
        )


def test_native_callback_persists_claim_after_final_quote_proof():
    calls = _native_boundary_calls()
    line_groups = {name: [line for actual, line, _ in calls if actual == name]
                   for name in ("_record_claim_observation",
                                "_assert_tp_post_quote_submit_authority",
                                "_tp_live_quote_threshold_proven",
                                "broker_submit_allowed")}
    submitted_at = min(line_groups["_record_claim_observation"])
    assert max(line_groups["_tp_live_quote_threshold_proven"]) < submitted_at
    assert max(line_groups["_assert_tp_post_quote_submit_authority"]) < submitted_at
    assert max(line_groups["broker_submit_allowed"]) > submitted_at


def test_reservation_still_fences_only_created_attempt():
    source = inspect.getsource(
        __import__("trader.us.execution.account_authority",
                   fromlist=["AccountExecutionAuthority"]).AccountExecutionAuthority
        .assert_reserved_submit_authority
    )
    assert '"attempt_state":"CREATED"' in source or '"attempt_state": "CREATED"' in source
    assert '"attempt_state":"SUBMITTED"' not in source
