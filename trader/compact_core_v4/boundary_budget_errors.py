"""Separate native PostgreSQL budget timeouts from shutdown and failure.

SQLSTATE 57014 includes explicit query cancellation, and 55P03 includes
non-timeout lock denial. Neither SQLSTATE alone proves elapsed budget.
An unknown or localized diagnostic is deliberately propagated, never
converted into an apparently normal deferred recovery result.
"""
import sqlalchemy as sa


_TIMEOUT_PRIMARY = {
    "57014": "canceling statement due to statement timeout",
    "55P03": "canceling statement due to lock timeout",
}


def is_native_budget_timeout(exc):
    if not isinstance(exc, sa.exc.DBAPIError) or exc.connection_invalidated:
        return False
    state = getattr(exc.orig, "sqlstate", None) or getattr(exc.orig, "pgcode", None)
    expected = _TIMEOUT_PRIMARY.get(state)
    primary = getattr(getattr(exc.orig, "diag", None), "message_primary", None)
    return expected is not None and primary == expected
