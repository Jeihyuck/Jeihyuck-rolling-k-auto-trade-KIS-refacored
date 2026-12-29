"""Session monotonic clock: event evaluations never consume future slots.

No order, DB, quote or scheduler side effect. A normal (including coincident
native-minute) child can consume only a slot that has actually arrived.
Overdue slots collapse into one current evaluation; protected event children
do not consume ordinary slots. Retry/supervisor/protection waits are distinct.
"""
from dataclasses import dataclass
import math


@dataclass(frozen=True)
class SlotDecision:
    consumed: bool
    skipped: int
    slot_index: int | None


class SessionCadence:
    def __init__(self, anchor, interval):
        if not math.isfinite(anchor) or not math.isfinite(interval) or interval<=0:
            raise ValueError("finite positive cadence required")
        self.anchor=float(anchor)
        self.interval=float(interval)
        self.next_index=0
        self.regular_started=0
        self.event_started=0
        self.protection_started=0
        self.skipped=0

    def begin(self, now, *, focused=False, protective=False):
        if not math.isfinite(now) or now<self.anchor:
            raise ValueError("monotonic session clock invalid")
        if protective:
            self.protection_started+=1
            return SlotDecision(False,0,None)
        if focused:self.event_started+=1
        due=self.anchor+self.next_index*self.interval
        if now<due:
            return SlotDecision(False,0,None)
        index=max(self.next_index,math.floor((now-self.anchor)/self.interval))
        skipped=index-self.next_index
        self.next_index=index+1
        self.skipped+=skipped
        self.regular_started+=1
        return SlotDecision(True,skipped,index)

    def delay(self, now, *, verified_exit_only=False):
        if not math.isfinite(now) or now<self.anchor:
            raise ValueError("monotonic session clock invalid")
        remaining=min(self.interval,max(0.0,self.anchor+self.next_index*self.interval-now))
        # The previously proven sole legacy writer remains in SELL-only
        # mode; when no price event arrives promptly, re-evaluate on a
        # separate bounded recovery cadence. This never grants BUY authority.
        if verified_exit_only:return min(remaining,15.0)
        return remaining


def verified_legacy_exit_only(*, env, reconcile_mode, fallback, child_unreaped):
    """Do not mistake arbitrary LEGACY configuration for verified handoff."""
    return (env=="practice" and reconcile_mode=="LEGACY" and fallback is True
            and not child_unreaped)


def protection_tail_allowed(*, reconcile_mode, verified_exit_only):
    # New tail remains SELL-only. Ordinary LEGACY mode and unknown writer
    # takeover cannot use it; only existing supervised confirmed handoff.
    return reconcile_mode=="WORKER" or verified_exit_only is True
