"""Ordered evaluation-only safety stream; no DB, broker or routing authority."""
from __future__ import annotations


class OrderedSafetyDecisionStream:
    """Evaluate each ready snapshot once; publish decisions only on completion.

    The canonical caller still owns intent arbitration and all submissions.
    A duplicate/missing/reordered/partial callback cannot produce an
    apparently complete batch. Keep an object reference until finish.
    """
    def __init__(self,evaluate,on_finish=None):
        self._evaluate=evaluate
        self._on_finish=on_finish
        self._items=[]
        self._ids=set()
        self._complete=False

    def observe(self,snapshot):
        if self._complete or id(snapshot) in self._ids:
            raise RuntimeError("US_SAFETY_STREAM_DUPLICATE_OR_CLOSED")
        self._ids.add(id(snapshot))
        decisions=self._evaluate([snapshot])
        if not isinstance(decisions,list):
            raise RuntimeError("US_SAFETY_STREAM_DECISIONS_INVALID")
        self._items.append((snapshot,decisions))

    def finish(self,snapshots):
        if self._complete or len(self._items)!=len(snapshots) or any(
                observed is not actual for (observed,_),actual in zip(self._items,snapshots)):
            raise RuntimeError("US_SAFETY_STREAM_INCOMPLETE_OR_REORDERED")
        self._complete=True
        if self._on_finish is not None:
            self._on_finish()
        return [intent for _,decisions in self._items for intent in decisions]
