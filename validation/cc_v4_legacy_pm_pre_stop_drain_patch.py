"""Validation-only pre-stop legacy drain after exact #868 + validated phase patch."""
import ast,pathlib,sys,hashlib
root=pathlib.Path(sys.argv[1]).resolve()
p=root/"trader/compact_core_v4/owned_legacy_v2_observer.py"
old=p.read_text();s=old
def edit(a,b):
    global s
    assert s.count(a)==1,a
    s=s.replace(a,b)
edit("from threading import Lock,current_thread","from threading import Event,Lock,current_thread")
edit("        self._calls=0;self._active_symbol=None;self._completed={}",
    "        self._calls=0;self._active_symbol=None;self._completed={}\n        self._phase_sealed=Event();self._phase_step_active=False")
edit("    def _active_at(self,owner,*,started):",'''    def seal_phase_drain(self,owner):
        """Seal only the exact old history lane, not protection or receipts.

        No callback/DB/clock while holding the guard. A previously admitted
        step may unwind physically; no new history admission after seal.
        """
        if owner is not self._owner or owner._legacy_observer is not self:
            return "LEGACY_PHASE_OWNER_UNPROVEN"
        if not self._guard.acquire(blocking=False):return "LEGACY_PHASE_DRAIN_PENDING"
        try:
            self._phase_sealed.set()
            return "LEGACY_PHASE_DRAIN_PENDING" if self._phase_step_active else "LEGACY_PHASE_DRAIN_CLEAR"
        finally:self._guard.release()

    def _active_at(self,owner,*,started):''')
edit("        if owner is not self._owner or owner._threads.get(\"legacy_v2_observer\") is not current_thread():return None",
    "        if self._phase_sealed.is_set() or owner is not self._owner or owner._threads.get(\"legacy_v2_observer\") is not current_thread():return None")
edit("        if not sup.gate.is_current(sup.owner) or owner._stop.is_set():return None",
    "        if not sup.gate.is_current(sup.owner) or owner._stop.is_set() or self._phase_sealed.is_set():return None")
edit("    def step(self,owner):\n        if self._active_at(owner,started=monotonic()) is None:return \"LEGACY_OWNER_FENCED\"",
'''    def step(self,owner):
        if owner is not self._owner or owner._threads.get("legacy_v2_observer") is not current_thread():
            return "LEGACY_OWNER_FENCED"
        with self._guard:
            if self._phase_sealed.is_set():return "LEGACY_OWNER_FENCED"
            if self._phase_step_active:return "LEGACY_PHASE_STEP_BUSY"
            self._phase_step_active=True
        try:return self._step(owner)
        finally:
            with self._guard:self._phase_step_active=False

    def _step(self,owner):
        if self._active_at(owner,started=monotonic()) is None:return "LEGACY_OWNER_FENCED"''')
edit('''            if self._completed.get(symbol)==route:return "LEGACY_SAME_NATIVE_EVENT"
            self._active_symbol=symbol;self._calls+=1''','''            if self._phase_sealed.is_set():return "LEGACY_OWNER_FENCED"
            if self._completed.get(symbol)==route:return "LEGACY_SAME_NATIVE_EVENT"
            self._active_symbol=symbol''')
edit("            evidence=self._read(self._rt._scope,symbol)\n            if type(evidence)",
'''            # Last admission check: a seal before this point prevents a
            # physical history call and is not counted as one. An already
            # admitted call may still physically unwind; never pretend to
            # cancel it or start the PM owner until this whole step ends.
            with self._guard:
                admitted=not self._phase_sealed.is_set()
                if admitted:self._calls+=1
            if not admitted:return self._record(symbol,"LEGACY_SOURCE_SUPERSEDED")
            evidence=self._read(self._rt._scope,symbol)
            if self._phase_sealed.is_set():return self._record(symbol,"LEGACY_SOURCE_SUPERSEDED")
            if type(evidence)''')
edit("        except Exception:\n            return self._record(symbol,\"LEGACY_HISTORY_BOOK_UNPROVEN\")",
    "        except Exception:\n            return self._record(symbol,\"LEGACY_SOURCE_SUPERSEDED\" if self._phase_sealed.is_set() else \"LEGACY_HISTORY_BOOK_UNPROVEN\")")
edit('''                            if (owner._stop.is_set() or not self._rt._protection_gate.window.allows(self._rt._scope,Lane.PB1_PROTECTION,final)''',
'''                            if (self._phase_sealed.is_set() or owner._stop.is_set() or not self._rt._protection_gate.window.allows(self._rt._scope,Lane.PB1_PROTECTION,final)''')
edit('''            return dict(history_callbacks=self._calls,active_symbol=self._active_symbol,observations=data,''',
'''            return dict(history_callbacks=self._calls,active_symbol=self._active_symbol,observations=data,
                phase_sealed=self._phase_sealed.is_set(),phase_step_active=self._phase_step_active,''')
ast.parse(s);p.write_text(s)
print("LEGACY_PM_DRAIN_OBSERVER",hashlib.sha256(old.encode()).hexdigest(),hashlib.sha256(s.encode()).hexdigest(),flush=True)
p=root/"trader/compact_core_v4/owned_us_phase_handoff.py";old=p.read_text();s=old
edit('''            if not old._finish_stop_bookkeeping(deadline):return "PM_OLD_BOUNDARY_DRAIN_PENDING"
            return "PM_OLD_BOUNDARY_DRAIN_CLEAR"''','''            legacy=old._legacy_observer
            legacy_status="LEGACY_PHASE_DRAIN_CLEAR" if legacy is None else legacy.seal_phase_drain(old)
            if legacy_status=="LEGACY_PHASE_OWNER_UNPROVEN":return "PM_OLD_OWNER_UNPROVEN"
            if not old._finish_stop_bookkeeping(deadline):return "PM_OLD_BOUNDARY_DRAIN_PENDING"
            if legacy_status!="LEGACY_PHASE_DRAIN_CLEAR":return "PM_OLD_LEGACY_DRAIN_PENDING"
            return "PM_OLD_BOUNDARY_DRAIN_CLEAR"''')
ast.parse(s);p.write_text(s)
print("LEGACY_PM_DRAIN_PHASE",hashlib.sha256(old.encode()).hexdigest(),hashlib.sha256(s.encode()).hexdigest(),flush=True)
