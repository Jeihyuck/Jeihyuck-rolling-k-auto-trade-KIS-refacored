"""Process/session-local observation of KR PB1 balance recovery and exit gap.

Audit only: no broker/DB/strategy imports, position or price data, order
authority, retries or timing controls. All values come from one monotonic
clock. A native balance proof and actual complete holding evaluations are
different evidence. Unobserved prior evaluation and incomplete passes remain
unresolved, not a successful recovery.
"""
from dataclasses import dataclass
import logging
import math
from typing import Any

logger = logging.getLogger(__name__)


def _valid_time(value):
    return isinstance(value, (float, int)) and not isinstance(value, bool) and math.isfinite(value)


def _elapsed(later, earlier):
    return round(later-earlier, 3) if _valid_time(later) and _valid_time(earlier) and later>=earlier else "UNOBSERVED"


def broker_pb1_holding_count(snapshot):
    """Conservative coverage count from original holdings, excluding KR_INFINITE.

    Never infer a missing/invalid quantity or silently collapse duplicate
    source rows. This is observational only and not an ownership proof.
    """
    if not isinstance(snapshot,dict) or not isinstance(snapshot.get("output1"),list):
        return None
    held=set();seen=set()
    for row in snapshot["output1"]:
        if not isinstance(row,dict):
            return None
        code=str(row.get("pdno") or "").strip()
        qty=str(row.get("hldg_qty", "")).strip()
        if len(code)!=6 or not code.isascii() or not code.isdigit() or code in seen:
            return None
        if not qty or not qty.isascii() or not qty.isdigit():
            return None
        seen.add(code)
        if int(qty)>0 and code!="122630":
            held.add(code)
    return len(held)


@dataclass
class KRBalanceRecoveryAudit:
    session_kind: str
    tick_index: int = 0
    run_id: str = "UNOBSERVED"
    verified: bool = False
    native: bool = False
    observed_at: float | None = None
    first_skip_at: float | None = None
    skipped: int = 0
    first_recovery_at: float | None = None
    first_holding_at: float | None = None
    last_complete_at: float | None = None
    maximum_complete_gap: float | None = None
    planned: int | None = None
    expected: int | None = None
    completed: bool = False
    consecutive_skips: int = 0
    maximum_consecutive_skips: int = 0
    tick_skipped: bool = False

    def start_tick(self, *, index):
        self.tick_index=index
        self.run_id="UNOBSERVED"
        self.verified=False
        self.native=False
        self.observed_at=None
        self.planned=None
        self.expected=None
        self.first_holding_at=None
        self.completed=False
        self.tick_skipped=False

    def _emit(self,event,**values):
        fields={
            "session_kind":self.session_kind,"tick_index":self.tick_index,
            "run_id":self.run_id,"skipped_balance_ticks":self.skipped,
            "order_authorization":0,**values}
        logger.info("[KR_BALANCE_RECOVERY][%s] %s", event,
                    " ".join(f"{k}={v}" for k,v in fields.items()))

    def balance_seen(self, *, run_id, observed_at, verified, native, expected=None):
        self.run_id=str(run_id or "UNOBSERVED")
        self.verified=bool(verified and _valid_time(observed_at))
        self.native=bool(native and self.verified)
        self.expected=expected if self.native and type(expected) is int and expected>=0 else None
        self.observed_at=observed_at if self.verified else None
        if self.skipped and self.native and self.first_recovery_at is None:
            self.first_recovery_at=observed_at
        if self.skipped:
            self._emit("BALANCE_SEEN",verified=int(self.verified),native=int(self.native),
                       since_first_skip_sec=_elapsed(observed_at,self.first_skip_at),
                       recovery_state="NATIVE_BALANCE_SEEN" if self.first_recovery_at is not None else "UNVERIFIED")

    def balance_skip(self, *, observed_at):
        if self.tick_skipped:
            return
        self.tick_skipped=True
        if self.first_skip_at is None:
            self.first_skip_at=observed_at
        self.skipped+=1
        self.consecutive_skips+=1
        self.maximum_consecutive_skips=max(self.maximum_consecutive_skips,self.consecutive_skips)
        self._emit("SKIP",since_last_complete_sec=_elapsed(observed_at,self.last_complete_at),
                   since_first_skip_sec=_elapsed(observed_at,self.first_skip_at))

    def exit_pass_start(self, *, run_id, planned, observed_at):
        if str(run_id)!=self.run_id or not isinstance(planned,int) or planned<0:
            return
        self.planned=planned
        self._emit("EXIT_PASS_ENTER",planned=planned,expected_original=self.expected,
                   native_balance_seen=int(self.native),
                   balance_seen_to_pass_sec=_elapsed(observed_at,self.observed_at))

    def holding_evaluation_start(self, *, run_id, observed_at):
        if str(run_id)!=self.run_id or not self.planned or self.first_holding_at is not None:
            return
        self.first_holding_at=observed_at
        self._emit("FIRST_HOLDING_EVAL",native_balance_seen=int(self.native),
                   balance_seen_to_eval_sec=_elapsed(observed_at,self.observed_at),
                   first_recovery_to_eval_sec=_elapsed(observed_at,self.first_recovery_at),
                   since_last_complete_sec=_elapsed(observed_at,self.last_complete_at))

    def exit_pass_complete(self, *, run_id, evaluated, observed_at):
        if str(run_id)!=self.run_id or self.planned is None:
            return
        # Empty scope and missing evaluated holdings cannot prove protection.
        # A stale/precheck-only balance is not a native recovery witness.
        self.completed=bool(self.native and self.planned>0 and evaluated==self.planned==self.expected
                            and self.first_holding_at is not None and _valid_time(observed_at))
        previous_gap=_elapsed(observed_at,self.last_complete_at)
        if self.completed and isinstance(previous_gap,(int,float)):
            self.maximum_complete_gap=max(self.maximum_complete_gap or 0.,previous_gap)
        self._emit("EXIT_PASS_RESULT",planned=self.planned,evaluated=evaluated,expected_original=self.expected,
                   native_balance_seen=int(self.native),
                   state=("COMPLETE" if self.completed else "NO_HOLDINGS_OBSERVED" if self.planned==0 else "UNVERIFIED_OR_INCOMPLETE"),
                   balance_seen_to_exit_complete_sec=_elapsed(observed_at,self.observed_at),
                   first_recovery_to_complete_sec=_elapsed(observed_at,self.first_recovery_at),
                   prior_complete_gap_sec=previous_gap,
                   maximum_complete_gap_sec=self.maximum_complete_gap if self.maximum_complete_gap is not None else "UNOBSERVED",
                   gap_lower_bound_sec=_elapsed(observed_at,self.first_skip_at))
        if self.completed:
            self.last_complete_at=observed_at
            if self.skipped and self.first_recovery_at is not None:
                self.first_recovery_at=None
                self.first_skip_at=None
                self.skipped=0

    def finish_tick(self, *, result_status, observed_at):
        if not self.tick_skipped:
            self.consecutive_skips=0
        if self.skipped and not self.completed:
            self._emit("STILL_PENDING",result_status=str(result_status or "UNOBSERVED"),
                       actual_holding_eval_seen=int(self.first_holding_at is not None),
                       gap_lower_bound_sec=_elapsed(observed_at,self.first_skip_at),
                       prior_complete_gap_sec=_elapsed(observed_at,self.last_complete_at))

    def finish_session(self, *, result_status, observed_at):
        self._emit("SESSION_RESULT",result_status=str(result_status or "UNOBSERVED"),
                   maximum_consecutive_skips=self.maximum_consecutive_skips,
                   maximum_complete_gap_sec=self.maximum_complete_gap if self.maximum_complete_gap is not None else "UNOBSERVED",
                   pending_gap_lower_bound_sec=_elapsed(observed_at,self.first_skip_at),
                   last_complete_to_end_sec=_elapsed(observed_at,self.last_complete_at))


def observe_balance_recovery(audit, event: str, **kwargs: Any) -> None:
    """Best effort only: never turn a telemetry failure into trade failure."""
    if audit is None:
        return
    try:
        getattr(audit,event)(**kwargs)
    except Exception:
        logger.warning("[KR_BALANCE_RECOVERY][AUDIT_FAILED] event=%s action=NO_POLICY_CHANGE",event)
