"""Mid-child read-only recovery trigger; never grants writer or order rights."""
from __future__ import annotations
import math


class ActiveWriterReadOnlyWatch:
    """Bounded parent health probes while the sole trading child is running."""
    def __init__(self, clock, *, probe_interval=15.0):
        self.clock=clock
        self.interval=max(15.,float(probe_interval))
        self.next_probe=clock()+self.interval
        self.unverified=False

    @staticmethod
    def current_coverage_due(coverage):
        if not isinstance(coverage,dict):return False
        active=coverage.get('active_count',0)
        gap=coverage.get('current_max_gap_sec')
        unknown=coverage.get('unknown_input_gap_sec')
        def due(value):
            return isinstance(value,(float,int)) and not isinstance(value,bool) and math.isfinite(value) and value>=30.
        return bool((type(active) is int and active>0 and due(gap)) or (coverage.get('status')=='UNKNOWN_INPUT' and due(unknown)))

    def needs_observer(self, worker, probe):
        try:
            if worker is None or worker.poll() is not None:
                self.unverified=True
                return True
        except Exception:
            self.unverified=True
            return True
        now=self.clock()
        if now>=self.next_probe:
            self.next_probe=now+self.interval
            try:
                # Caller uses the existing bounded health/OS identity probe.
                # A failed result is only an observation trigger, not failover.
                probe()
                self.unverified=False
            except Exception:
                self.unverified=True
        return self.unverified
