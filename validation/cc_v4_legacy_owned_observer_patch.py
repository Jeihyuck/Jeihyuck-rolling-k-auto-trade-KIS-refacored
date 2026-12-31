"""Detached validation-only exact source patch; no remote or operation writes."""
import ast,hashlib,pathlib,sys
root=pathlib.Path(sys.argv[1]).resolve()
def require(ok,label):
    if not ok:raise ValueError(label)
def replace(s,a,b):
    require(s.count(a)==1,"exact patch anchor: "+a[:120])
    return s.replace(a,b)
def patch(path,edit):
    p=root/path;old=p.read_text();new=edit(old)
    ast.parse(new);require(new!=old,str(path));p.write_text(new)
    print("LEGACY_SOURCE_PATCH",str(path),hashlib.sha256(old.encode()).hexdigest(),hashlib.sha256(new.encode()).hexdigest(),flush=True)
def cadence(s):
    s=replace(s,'from .balance_poll import AccountCustodyRefreshResult','from .balance_poll import AccountCustodyRefreshResult,IsolatedBalancePoll\nfrom .recovery_sources import OriginalBalance')
    s=replace(s,'        self._initial_pb1_capacity_per_symbol=initial_pb1_capacity_per_symbol','        self._initial_pb1_capacity_per_symbol=initial_pb1_capacity_per_symbol\n        self._legacy_observer=None;self._legacy_balance=None')
    s=replace(s,'    def _source_clock(self):','''    def _register_legacy_observer(self,observer,owner):
        from .owned_legacy_v2_observer import IsolatedOwnedLegacyV2Observer
        with self._guard:
            if (type(observer) is not IsolatedOwnedLegacyV2Observer or self._legacy_observer is not None
                    or owner is not self._owner or self._rt._scope.market!="US" or observer._rt is not self._rt):
                return False
            self._legacy_observer=observer;return True

    def _legacy_observation_source(self,observer,owner):
        # Immutable original source from this exact account callback.
        # No timestamp reset, new GET, or custody authority.
        with self._guard:
            if observer is not self._legacy_observer or owner is not self._owner:return None
            return self._legacy_balance

    def _source_clock(self):''')
    s=replace(s,'            self._notice+=1','            self._notice+=1\n            self._legacy_balance=None')
    s=replace(s,'            def read(scope):','            raw=[]\n            def read(scope):')
    s=replace(s,'                value=self._source(scope)\n                return value if owner._owned_balance_active() else None','''                value=self._source(scope)
                if not owner._owned_balance_active():return None
                with self._guard:
                    if self._legacy_observer is not None:raw.append(value)
                return value''')
    s=replace(s,'                    result=self._rt.refresh_pb1_balance_source(read_balance=read,_owned_admission=(self,owner))','''                    result=self._rt.refresh_pb1_balance_source(read_balance=read,_owned_admission=(self,owner))
                    # Zero ordinary holdings never calls the original source
                    # in the existing custody handoff. A registered missing-
                    # only read-only observer uses that SAME physical poll
                    # once, with no per-symbol custody installation.
                    with self._guard:legacy=self._legacy_observer
                    if (type(result) is AccountCustodyRefreshResult and result.source_status=="BALANCE_NO_ORDINARY_HOLDINGS"
                            and not raw and legacy is not None and owner._owned_balance_active()
                            and any(legacy._missing_only(s) for s in self._rt.verified_workset.holding_proof.legacy_unbound_symbols)):
                        polled=IsolatedBalancePoll(self._rt._gateway,self._rt._gate.clock).poll(
                            scope=self._rt._scope,writer_term=self._rt._writer_term,read_balance=read)
                        result=AccountCustodyRefreshResult(polled.status,retry_after_seconds=polled.retry_after_seconds,
                            new_holding_admissions=result.new_holding_admissions,source_observed_at=(polled.balance.observed_at if polled.balance is not None else None),
                            source_token=polled.source_token)''')
    s=replace(s,'                if valid_source:\n                    self._hints=dict(result.snapshots);self._observed=result.source_observed_at;self._token=result.source_token','''                if valid_source:
                    self._hints=dict(result.snapshots);self._observed=result.source_observed_at;self._token=result.source_token
                    self._legacy_balance=((result.source_token,raw[0]) if self._notice==notice and len(raw)==1
                        and type(raw[0]) is OriginalBalance and raw[0].observed_at==result.source_observed_at else None)''')
    s=replace(s,'                    self._hints={};self._observed=None;self._token=None','                    self._hints={};self._observed=None;self._token=None;self._legacy_balance=None')
    return s

def driver(s):
    import re
    s=replace(s,'from .owned_native_balance_cadence import IsolatedOwnedNativeBalanceCadence','from .owned_native_balance_cadence import IsolatedOwnedNativeBalanceCadence\nfrom .owned_legacy_v2_observer import IsolatedOwnedLegacyV2Observer')
    tree=ast.parse(s)
    cls=next(x for x in tree.body if isinstance(x,ast.ClassDef) and x.name=="_IsolatedOwnedProtectionDriver")
    init=next(x for x in cls.body if isinstance(x,ast.FunctionDef) and x.name=="__init__")
    lines=s.splitlines(keepends=True);header="".join(lines[init.lineno-1:init.body[0].lineno-1])
    require(header.rstrip().endswith("):") and "legacy_observer" not in header,"constructor")
    s=replace(s,header,header.rstrip()[:-2]+",legacy_observer=None):\n")
    s=replace(s,'                or type(interval) not in (int,float) or not isfinite(interval) or not .01<=interval<=5','''                or legacy_observer is not None and (self._market!="US" or type(legacy_observer) is not IsolatedOwnedLegacyV2Observer
                    or legacy_observer._rt is not rt or legacy_observer._balance is not balance_cadence)
                or type(interval) not in (int,float) or not isfinite(interval) or not .01<=interval<=5''')
    s=replace(s,'        if balance_cadence is not None and not balance_cadence._bind(self):\n            raise ValueError("one balance cadence per owned driver")','''        if balance_cadence is not None and not balance_cadence._bind(self):
            raise ValueError("one balance cadence per owned driver")
        self._legacy_observer=legacy_observer
        if legacy_observer is not None and not legacy_observer._bind(self):
            raise ValueError("one US missing-only legacy observer per owned driver")''')
    s=replace(s,'            if self._balance_cadence is not None:\n                steps["native_balance"]=lambda:self._balance_cadence.step(self)','''            if self._balance_cadence is not None:
                steps["native_balance"]=lambda:self._balance_cadence.step(self)
            if self._legacy_observer is not None:
                steps["legacy_v2_observer"]=lambda:self._legacy_observer.step(self)''')
    s=replace(s,'        balance=self._balance_cadence.health() if self._balance_cadence is not None else None','''        balance=self._balance_cadence.health() if self._balance_cadence is not None else None
        legacy=self._legacy_observer.health() if self._legacy_observer is not None else None''')
    s=replace(s,'protection_status=statuses,balance_cadence=balance,','protection_status=statuses,balance_cadence=balance,legacy_v2_observer=legacy,')
    return s

patch("trader/compact_core_v4/owned_native_balance_cadence.py",cadence)
patch("trader/compact_core_v4/isolated_us_session_driver.py",driver)
module=pathlib.Path(__file__).with_name("owned_legacy_v2_observer.py").read_text();ast.parse(module)
p=root/"trader/compact_core_v4/owned_legacy_v2_observer.py";require(not p.exists(),"observer already exists");p.write_text(module)
