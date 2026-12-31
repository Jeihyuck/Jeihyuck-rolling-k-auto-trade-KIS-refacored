"""Mid-child read-only recovery trigger; never grants writer or order rights."""
from __future__ import annotations


class ActiveWriterReadOnlyWatch:
    """Bounded parent health probes while the sole trading child is running."""
    def __init__(self, clock, *, probe_interval=15.0):
        self.clock=clock
        self.interval=max(15.,float(probe_interval))
        self.next_probe=clock()+self.interval
        self.unverified=False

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
