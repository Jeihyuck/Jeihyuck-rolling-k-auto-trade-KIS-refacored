"""Validation-only additive #859 phase hook for exact existing legacy observer."""
import ast,pathlib,sys,hashlib
root=pathlib.Path(sys.argv[1]).resolve()
p=root/"trader/compact_core_v4/owned_us_phase_handoff.py"
old=p.read_text();s=old
def edit(a,b):
    global s
    assert s.count(a)==1,a
    s=s.replace(a,b)
edit("from .owned_native_balance_cadence import IsolatedOwnedNativeBalanceCadence",
    "from .owned_native_balance_cadence import IsolatedOwnedNativeBalanceCadence\nfrom .owned_legacy_v2_observer import IsolatedOwnedLegacyV2Observer")
edit("read_boundary_balance,read_original,terminal_book=None,terminal_cash=None,tqqq_book=None,tqqq_cash=None):",
    "read_boundary_balance,read_original,terminal_book=None,terminal_cash=None,tqqq_book=None,tqqq_cash=None,legacy_history_books=None):")
edit('                or (old._tqqq_terminal_cash_cadence is not None)!=(callable(tqqq_book) and callable(tqqq_cash))',
    '''                or (old._tqqq_terminal_cash_cadence is not None)!=(callable(tqqq_book) and callable(tqqq_cash))
                or old._legacy_observer is None and legacy_history_books is not None
                or old._legacy_observer is not None and (type(old._legacy_observer) is not IsolatedOwnedLegacyV2Observer
                    or old._balance_cadence is None or old._legacy_observer._balance is not old._balance_cadence
                    or not callable(legacy_history_books) or legacy_history_books is not old._legacy_observer._read)''')
edit("        self._tqqq_book=tqqq_book;self._tqqq_cash=tqqq_cash",
    "        self._tqqq_book=tqqq_book;self._tqqq_cash=tqqq_cash\n        self._legacy_history_books=legacy_history_books")
edit("        balance=terminal=tqqq=None","        balance=terminal=tqqq=legacy=None")
edit("        if old._terminal_cash_cadence is not None:",
    '''        if old._legacy_observer is not None:
            o=old._legacy_observer
            if balance is None or o._read is not self._legacy_history_books:
                return False
            # New exact owner binding, empty source cache, new original
            # observations only. The original query callable is explicit;
            # the returned AM balance/history or old owner is never carried.
            legacy=IsolatedOwnedLegacyV2Observer(runtime=rt,balance_cadence=balance,
                read_history_books=self._legacy_history_books,interval=o._interval,clock=o._clock)
        if old._terminal_cash_cadence is not None:''')
edit("balance_cadence=balance,terminal_cash_cadence=terminal,tqqq_terminal_cash_cadence=tqqq,minute_entry=minute)",
    "balance_cadence=balance,terminal_cash_cadence=terminal,tqqq_terminal_cash_cadence=tqqq,minute_entry=minute,legacy_observer=legacy)")
ast.parse(s);p.write_text(s)
print("LEGACY_PM_SOURCE_PATCH",hashlib.sha256(old.encode()).hexdigest(),hashlib.sha256(s.encode()).hexdigest(),flush=True)
