"""Durable *observational* coverage across same-boot session owners."""
from __future__ import annotations
from pathlib import Path
import json
import logging
import os
from .protection_coverage import ProtectionCoverageTracker

logger=logging.getLogger(__name__)


class PersistentProtectionCoverage:
    """No broker/DB side effect, no inherited authority; account/day fenced."""
    def __init__(self, *, directory, trade_date, scope, session, now, boot_id=None):
        self.directory=Path(directory)
        self.trade_date=str(trade_date)
        self.scope=dict(scope)
        self.session=str(session)
        self.boot_id=boot_id
        if boot_id is None:
            try:self.boot_id=Path("/proc/sys/kernel/random/boot_id").read_text().strip()
            except OSError:self.boot_id=""
        digest=str(self.scope.get("account_digest") or "")
        if (self.scope.get("env")!="practice" or len(digest)!=64
                or any(c not in "0123456789abcdef" for c in digest)
                or self.session not in ("am","afternoon")):
            raise ValueError("verified practice coverage scope required")
        self.path=self.directory/f"{digest}.{self.session}.json"
        self.tracker=ProtectionCoverageTracker(now)
        self._last_saved=now-15
        self._last_checked=now-5
        self._last_signal=None
        self._result=None
        self.persistence_failed=False
        self.handoff="NEW_UNVERIFIED"
        if self.boot_id:
            candidates=[]
            for owner in (("am","afternoon") if self.session=="afternoon" else ("am",)):
                path=self.directory/f"{digest}.{owner}.json"
                try:
                    payload=json.loads(path.read_text())
                    if (payload.get("boot_id")==self.boot_id
                            and payload.get("trade_date")==self.trade_date
                            and payload.get("scope")==self.scope
                            and payload.get("session")==owner):
                        state=payload["state"]
                        if 0<=state["last_observation"]<=now:
                            candidates.append(state)
                except (OSError, ValueError, TypeError, KeyError, AttributeError):
                    continue
            if candidates:
                self.tracker=ProtectionCoverageTracker.restore(
                    max(candidates,key=lambda x:x["last_observation"]),now)
                self.handoff=("SAME_BOOT_OBSERVED" if self.tracker.started<now
                              else "RESTORE_UNVERIFIED")

    def _persist(self,now):
        try:
            self.directory.mkdir(parents=True,exist_ok=True)
            tmp=self.path.with_suffix(self.path.suffix+f".{os.getpid()}.tmp")
            tmp.write_text(json.dumps(dict(boot_id=self.boot_id,trade_date=self.trade_date,
                scope=self.scope,session=self.session,state=self.tracker.export_state()),
                sort_keys=True,allow_nan=False),encoding="utf-8")
            os.replace(tmp,self.path)
            self.persistence_failed=False
            self._last_saved=now
        except (OSError,ValueError,TypeError):
            self.persistence_failed=True
            logger.error("[US_PROTECTION_COVERAGE][STATE_SAVE_FAILED] authority=UNVERIFIED")

    def _publish(self,snapshot,now,*,force=False):
        signal=(snapshot.get("status"),snapshot.get("entry_blocked"),
                len(snapshot.get("active_violations") or []))
        change=signal!=self._last_signal
        if force or change or now-self._last_saved>=15:
            self._persist(now)
        snapshot=dict(snapshot,handoff_status=self.handoff,
                      persistence_status="FAILED" if self.persistence_failed else "OK")
        if self.persistence_failed:snapshot["entry_blocked"]=True
        if change:
            logger.warning("[US_PROTECTION_COVERAGE][STATUS] status=%s entry_blocked=%s "
                "max_observed_gap_sec=%s active_violations=%s",
                snapshot.get("status"),snapshot.get("entry_blocked"),
                snapshot.get("max_gap_sec"),len(snapshot.get("active_violations") or []))
            self._last_signal=signal
        self._last_checked=now
        self._result=snapshot
        return snapshot

    def check(self,now,*,force=False):
        if self._result is not None and not force and now-self._last_checked<5:
            return self._result
        return self._publish(self.tracker.snapshot(now),now,force=force)

    def observe_progress(self,result,now):
        """Durable status updates while child runs, no per-symbol forced rewrite."""
        return self._publish(self.tracker.observe_tick(result,now),now)

    def observe_tick(self,result,now):
        return self._publish(self.tracker.observe_tick(result,now),now,force=True)

    def end(self,now):
        # Persist the still-open gap across AM/PM before reporting the
        # session boundary. PM restore never inherits execution authority.
        prior=self.check(now,force=True)
        if self.session=="am":return prior
        final=dict(self.tracker.close(now),handoff_status=self.handoff,
                   persistence_status=prior["persistence_status"])
        # Closing the observational tracker does not cure a failed durable
        # handoff write. Keep the safety failure visible in PM as in AM.
        if prior["persistence_status"]=="FAILED":
            final["entry_blocked"]=True
        return final
