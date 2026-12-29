"""Independent boundary recovery budget (dual-agent #533).

One deadline shared across a boundary batch. Not a protective-order deadline.
Never interrupt a different writer or infer that a timed-out order is terminal.
"""
from dataclasses import dataclass
import math
import time


class RecoveryBudgetExpired(RuntimeError):
    pass


@dataclass
class BoundaryRecoveryBudget:
    deadline: float
    clock: object = time.monotonic
    stage: str = "start"

    def __post_init__(self):
        if type(self.deadline) not in (int, float) or not math.isfinite(self.deadline):
            raise ValueError("finite deadline required")
        if not callable(self.clock):
            raise ValueError("clock required")

    @classmethod
    def start(cls, phase, *, clock=time.monotonic):
        # Original #533 settlement boundary contract, not a new trade TTL.
        if phase not in ("AM_START", "CLOSE"):
            raise ValueError("unknown recovery boundary")
        return cls(clock() + (45.0 if phase == "CLOSE" else 10.0), clock)

    def require(self, stage, *, reserve=0.0):
        self.stage = stage
        remaining = self.deadline - self.clock() - reserve
        if not math.isfinite(remaining) or remaining <= 0:
            raise RecoveryBudgetExpired(stage)
        return remaining

    def prepare(self, conn, stage, *, reserve=0.0):
        remaining = self.require(stage, reserve=reserve)
        if conn.dialect.name == "postgresql":
            from sqlalchemy import text
            millis = int(remaining * 1000)
            if millis < 1:
                raise RecoveryBudgetExpired(stage)
            conn.execute(text("""
                SELECT set_config('statement_timeout',
                    LEAST(CAST(:ms AS int),COALESCE(NULLIF(
                        (SELECT setting::int FROM pg_settings WHERE name='statement_timeout'),0),
                        CAST(:ms AS int)))::text,true),
                       set_config('lock_timeout',
                    LEAST(CAST(:ms AS int),COALESCE(NULLIF(
                        (SELECT setting::int FROM pg_settings WHERE name='lock_timeout'),0),
                        CAST(:ms AS int)))::text,true)
            """), {"ms": str(millis)})
            self.require(stage, reserve=reserve)


def receipt_lock_config(lock_timeout_ms):
    """Return a transaction-local PG lock cap, never change pool defaults.

    This bounds an individual economic-transaction lock wait, not the whole
    worker or connection acquisition. Normal receipt/decision paths pass None.
    A tighter existing lock timeout is never relaxed. SQLite uses its existing
    busy policy; no connection-level PRAGMA changes are made.
    """
    if lock_timeout_ms is None:
        return None
    if type(lock_timeout_ms) is not int or not 1 <= lock_timeout_ms <= 5000:
        raise ValueError("bounded receipt lock wait required")
    def prepare(conn):
        if conn.dialect.name == "postgresql":
            from sqlalchemy import text
            conn.execute(text("""
                SELECT set_config('lock_timeout',
                    LEAST(CAST(:ms AS int),COALESCE(NULLIF(
                        (SELECT setting::int FROM pg_settings WHERE name='lock_timeout'),0),
                        CAST(:ms AS int)))::text,true)
            """), {"ms": str(lock_timeout_ms)})
    return prepare
