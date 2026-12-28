"""Single monotonic deadline for boundary-only protective stop settlement.

Never cancel an active economic writer in another thread. A PostgreSQL local
statement/lock timeout is scoped to the transaction owned by the caller.
Pool checkout and the existing position snapshot's internal SQL remain
separate residual latency; check again before issuing work after checkout.
"""
from dataclasses import dataclass
import math
import time
from sqlalchemy import text


class StopSettlementBudgetExpired(RuntimeError):
    pass


@dataclass
class StopSettlementBudget:
    deadline: float
    stage: str = "start"

    def __post_init__(self):
        if type(self.deadline) not in (int,float) or not math.isfinite(self.deadline):
            raise ValueError("invalid stop settlement deadline")

    def require(self, stage: str, *, reserve: float=0.0) -> float:
        self.stage=stage
        remaining=self.deadline-time.monotonic()-reserve
        if remaining<=0:
            raise StopSettlementBudgetExpired(stage)
        return remaining

    def prepare(self, conn, stage: str, *, reserve: float=0.0) -> None:
        remaining=self.require(stage,reserve=reserve)
        if getattr(getattr(conn,"dialect",None),"name",None)=="postgresql":
            # SET LOCAL via set_config inside the caller's existing transaction;
            # never alter server or pooled connection defaults.
            millis=int(remaining*1000)
            if millis<1:
                raise StopSettlementBudgetExpired(stage)
            conn.execute(text("""
                SELECT set_config('statement_timeout',
                    LEAST(CAST(:ms AS int),COALESCE(NULLIF(
                        (SELECT setting::int FROM pg_settings WHERE name='statement_timeout'),0),
                        CAST(:ms AS int)))::text,true),
                       set_config('lock_timeout',
                    LEAST(CAST(:ms AS int),COALESCE(NULLIF(
                        (SELECT setting::int FROM pg_settings WHERE name='lock_timeout'),0),
                        CAST(:ms AS int)))::text,true)
            """),{"ms":str(millis)})
            self.require(stage,reserve=reserve)
