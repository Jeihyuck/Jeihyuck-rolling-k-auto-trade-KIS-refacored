"""Validation-only additive phase seal for exact shared SELL book source."""
import ast,pathlib,sys,hashlib
root=pathlib.Path(sys.argv[1]).resolve()
def edit(a,b):
    global s
    assert s.count(a)==1,a
    s=s.replace(a,b)
p=root/"trader/compact_core_v4/owned_native_balance_cadence.py";old=p.read_text();s=old
edit('        self._zero_source_enabled=zero_source_enabled;self._zero_status="NOT_STARTED" if zero_source_enabled else "DISABLED"',
'''        self._zero_source_enabled=zero_source_enabled;self._zero_status="NOT_STARTED" if zero_source_enabled else "DISABLED"
        self._sell_book_phase_sealed=False;self._sell_book_phase_step_active=False''')
edit('''    def _book_owner(self,owner):
        return (self._sell_book_source is not None and owner is self._owner and owner._rt is self._rt''',
'''    def seal_sell_book_phase_drain(self,owner):
        """Seal only the old exact original-book lane and its admitted pair.

        No external clock, DB, wait or source callback under guard. An already
        admitted original book/account callback must physically return; the
        old normal balance, protection and receipt workers remain eligible.
        """
        if owner is not self._owner or owner._balance_cadence is not self:
            return "SELL_BOOK_PHASE_OWNER_UNPROVEN"
        if not self.sell_book_enabled:return "SELL_BOOK_PHASE_DRAIN_CLEAR"
        if not self._guard.acquire(blocking=False):return "SELL_BOOK_PHASE_DRAIN_PENDING"
        try:
            self._sell_book_phase_sealed=True;self._sell_book_ready=None
            return ("SELL_BOOK_PHASE_DRAIN_PENDING" if self._sell_book_phase_step_active or self._sell_account_active
                else "SELL_BOOK_PHASE_DRAIN_CLEAR")
        finally:self._guard.release()

    def _book_owner(self,owner):
        return (not self._sell_book_phase_sealed and self._sell_book_source is not None and owner is self._owner and owner._rt is self._rt''')
edit('''    def step_sell_book(self,owner):
        """Only exact spawned source lane; never holds the balance lease."""
        if not self._book_owner(owner):return "SELL_BOOK_SESSION_FENCED"''',
'''    def step_sell_book(self,owner):
        """Only exact spawned source lane; never holds the balance lease."""
        if not self._book_owner(owner):return "SELL_BOOK_SESSION_FENCED"
        with self._guard:
            if self._sell_book_phase_sealed:return "SELL_BOOK_SESSION_FENCED"
            if self._sell_book_phase_step_active:return "SELL_BOOK_PHASE_STEP_BUSY"
            self._sell_book_phase_step_active=True
        try:return self._step_sell_book(owner)
        finally:
            with self._guard:self._sell_book_phase_step_active=False

    def _step_sell_book(self,owner):
        if not self._book_owner(owner):return "SELL_BOOK_SESSION_FENCED"''')
edit('''                            if self._notice!=notice or self._sell_account_active:return "SELL_BOOK_RECHECK"
                            self._sell_book_calls+=1''',
'''                            if self._sell_book_phase_sealed:return "SELL_BOOK_PHASE_SUPERSEDED"
                            if self._notice!=notice or self._sell_account_active:return "SELL_BOOK_RECHECK"
                            # Last original source admission. A subsequent
                            # seal must wait this exact active step, not
                            # pretend to cancel a callback or open a successor.
                            self._sell_book_calls+=1''')
edit('''            self._sell_book_ready=ready;self._sell_book_status=status''',
'''            if self._sell_book_phase_sealed:ready=None;status="SELL_BOOK_PHASE_SUPERSEDED"
            self._sell_book_ready=ready;self._sell_book_status=status''')
edit('''        with self._guard:ready=self._sell_book_ready;notice=self._notice''',
'''        with self._guard:
            if self._sell_book_phase_sealed:return None
            ready=self._sell_book_ready;notice=self._notice''')
edit('''            if (ready is not self._sell_book_ready or notice!=self._notice or self._sell_account_active):return None''',
'''            if (self._sell_book_phase_sealed or ready is not self._sell_book_ready or notice!=self._notice
                    or self._sell_account_active):return None''')
edit('''                ready=self._take_sell_book(owner) if self._sell_book_source is not None else None
                if ready is None:''',
'''                ready=self._take_sell_book(owner) if self._sell_book_source is not None else None
                if ready is not None:
                    with self._guard:
                        if self._sell_book_phase_sealed:
                            self._sell_account_active=False;ready=None
                # Already admitted pairs retain their active marker until
                # actual return, but a seal before admission falls back
                # only to the existing ordinary balance source.
                if ready is None:''')
edit('''                zero_custody_status=self._zero_status,''',
'''                zero_custody_status=self._zero_status,sell_book_phase_sealed=self._sell_book_phase_sealed,
                sell_book_phase_step_active=self._sell_book_phase_step_active,sell_book_account_active=self._sell_account_active,''')
ast.parse(s);p.write_text(s);print("PM_BOOK_PHASE_BALANCE",hashlib.sha256(old.encode()).hexdigest(),hashlib.sha256(s.encode()).hexdigest(),flush=True)
for name in ("owned_intraday_sell_cash.py","us_owned_zero_custody.py"):
    p=root/"trader/compact_core_v4"/name;old=p.read_text();s=old
    if name=="owned_intraday_sell_cash.py":
        edit("exact=exact and self.ctx.cadence._sell_account_active and self.ctx.cadence._notice==self.receipt_notice",
             "exact=exact and not self.ctx.cadence._sell_book_phase_sealed and self.ctx.cadence._sell_account_active and self.ctx.cadence._notice==self.receipt_notice")
    else:
        edit("exact=exact and self.ctx.cadence._sell_account_active and self.ctx.cadence._notice==self.pair.ready.receipt_notice",
             "exact=exact and not self.ctx.cadence._sell_book_phase_sealed and self.ctx.cadence._sell_account_active and self.ctx.cadence._notice==self.pair.ready.receipt_notice")
    edit("and d._protection_gate().window.allows(self.ctx.rt._scope,Lane.PB1_PROTECTION,end) and not d._stop.is_set())",
         "and d._protection_gate().window.allows(self.ctx.rt._scope,Lane.PB1_PROTECTION,end) and not d._stop.is_set() and not self.ctx.cadence._sell_book_phase_sealed)")
    ast.parse(s);p.write_text(s);print("PM_BOOK_PHASE_PROOF",name,hashlib.sha256(old.encode()).hexdigest(),hashlib.sha256(s.encode()).hexdigest(),flush=True)
p=root/"trader/compact_core_v4/owned_us_phase_handoff.py";old=p.read_text();s=old
edit("legacy_history_books=None):","legacy_history_books=None,sell_book=None,sell_cash_account=None):")
edit('''                or old._kodex_terminal_cash_cadence is not None or not old._owned_balance_active()):''',
'''                or (old._balance_cadence is None and (sell_book is not None or sell_cash_account is not None))
                or (old._balance_cadence is not None and (sell_book is not old._balance_cadence._sell_book_source
                    or sell_cash_account is not old._balance_cadence._sell_cash_source))
                or old._kodex_terminal_cash_cadence is not None or not old._owned_balance_active()):''')
edit("        self._legacy_history_books=legacy_history_books",
     "        self._legacy_history_books=legacy_history_books\n        self._sell_book=sell_book;self._sell_cash_account=sell_cash_account")
edit('''            if legacy_status=="LEGACY_PHASE_OWNER_UNPROVEN":return "PM_OLD_OWNER_UNPROVEN"
            if not old._finish_stop_bookkeeping(deadline):return "PM_OLD_BOUNDARY_DRAIN_PENDING"
            if legacy_status!="LEGACY_PHASE_DRAIN_CLEAR":return "PM_OLD_LEGACY_DRAIN_PENDING"
            return "PM_OLD_BOUNDARY_DRAIN_CLEAR"''',
'''            if legacy_status=="LEGACY_PHASE_OWNER_UNPROVEN":return "PM_OLD_OWNER_UNPROVEN"
            balance=old._balance_cadence
            book_status="SELL_BOOK_PHASE_DRAIN_CLEAR" if balance is None else balance.seal_sell_book_phase_drain(old)
            if book_status=="SELL_BOOK_PHASE_OWNER_UNPROVEN":return "PM_OLD_OWNER_UNPROVEN"
            if not old._finish_stop_bookkeeping(deadline):return "PM_OLD_BOUNDARY_DRAIN_PENDING"
            if legacy_status!="LEGACY_PHASE_DRAIN_CLEAR":return "PM_OLD_LEGACY_DRAIN_PENDING"
            if book_status!="SELL_BOOK_PHASE_DRAIN_CLEAR":return "PM_OLD_SELL_BOOK_DRAIN_PENDING"
            return "PM_OLD_BOUNDARY_DRAIN_CLEAR"''')
edit('''            balance=IsolatedOwnedNativeBalanceCadence(runtime=rt,read_balance=self._balance,interval=b._interval,
                initial_delay=b._initial_delay,clock=b._clock,initial_pb1_capacity_per_symbol=b._initial_pb1_capacity_per_symbol)''',
'''            if b._sell_book_source is not self._sell_book or b._sell_cash_source is not self._sell_cash_account:return False
            # Fresh exact cadence/owner; no cached AM book, cash, notice or
            # zero marker is carried in memory. Explicit callbacks only.
            balance=IsolatedOwnedNativeBalanceCadence(runtime=rt,read_balance=self._balance,interval=b._interval,
                initial_delay=b._initial_delay,clock=b._clock,initial_pb1_capacity_per_symbol=b._initial_pb1_capacity_per_symbol,
                zero_source_enabled=b._zero_source_enabled,read_sell_book=self._sell_book,read_sell_cash=self._sell_cash_account)''')
ast.parse(s);p.write_text(s);print("PM_BOOK_PHASE_CONTROLLER",hashlib.sha256(old.encode()).hexdigest(),hashlib.sha256(s.encode()).hexdigest(),flush=True)
