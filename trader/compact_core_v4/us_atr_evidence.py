"""US PREP ATR evidence, separated from observation and custody protection.

Pure isolated producer boundary. Preserve native ranking/sector/Risk-Off
policies; do not force a minimum count or fabricate a positive ATR. A source
witness is an explicitly supplied test attestation, not broker authentication.
"""
from dataclasses import dataclass,field,replace
from types import MappingProxyType
from decimal import Decimal
import hashlib
import math
import re
from .decision_events import Scope
from .decision_payload import _dump,_scope
from .prep_workset import PrepLockEvidence


def _symbol(value):
    return isinstance(value,str) and bool(re.fullmatch(r"[A-Z0-9.\-]{1,16}",value))


def _value(raw):
    if isinstance(raw,bool) or not isinstance(raw,(str,int,float,Decimal)):
        return None
    try:
        n=float(str(raw).replace(",",""))
    except (ValueError,TypeError,ArithmeticError,OverflowError):
        return None
    return n if math.isfinite(n) and n>0 else None


@dataclass(frozen=True)
class ATRRow:
    symbol: str
    value: float | None
    status: str | None

    @property
    def valid(self):
        return self.value is not None and self.status in (None,"","OK")


@dataclass(frozen=True)
class USATRPool:
    scope: Scope
    source_digest: str
    rows: tuple[ATRRow,...]
    verified_source: bool
    _rows_by_symbol: object=field(init=False,repr=False,compare=False)
    _valid_symbols: tuple[str,...]=field(init=False,repr=False,compare=False)

    def __post_init__(self):
        if (not isinstance(self.scope,Scope) or self.scope.market!="US"
                or self.verified_source is not True
                or not isinstance(self.source_digest,str) or not re.fullmatch(r"[0-9a-f]{64}",self.source_digest)
                or not isinstance(self.rows,tuple)
                or any(not isinstance(r,ATRRow) or not _symbol(r.symbol)
                       or (r.value is not None and (type(r.value) is not float or _value(r.value)!=r.value))
                       or (r.status is not None and not isinstance(r.status,str)) for r in self.rows)
                or len({r.symbol for r in self.rows})!=len(self.rows)):
            raise ValueError("unproven ATR source pool")
        object.__setattr__(self,"_rows_by_symbol",MappingProxyType({r.symbol:r for r in self.rows}))
        object.__setattr__(self,"_valid_symbols",tuple(r.symbol for r in self.rows if r.valid))

    @property
    def valid_symbols(self):
        return self._valid_symbols


def build_us_atr_pool(scope,ranked_rows,*,source_digest,verified_source):
    """Keep input order, expose only verified positive rows to native selector."""
    if not isinstance(ranked_rows,(tuple,list)):
        raise ValueError("explicit native ranked rows required")
    rows=[]
    for r in ranked_rows:
        if not isinstance(r,dict) or not _symbol(r.get("symbol")):
            raise ValueError("invalid native symbol")
        status=r.get("atr_status")
        rows.append(ATRRow(r["symbol"],_value(r.get("atr_pct")),
                           status if status is None or isinstance(status,str) else "INVALID_STATUS"))
    return USATRPool(scope,source_digest,tuple(rows),verified_source)


@dataclass(frozen=True)
class USATRSelection:
    pool: USATRPool
    final_symbols: tuple[str,...]
    source_lock: PrepLockEvidence
    _entry_lock: PrepLockEvidence=field(init=False,repr=False,compare=False)
    _rank: object=field(init=False,repr=False,compare=False)
    _digest: str=field(init=False,repr=False,compare=False)

    def __post_init__(self):
        if (not isinstance(self.pool,USATRPool) or not isinstance(self.source_lock,PrepLockEvidence)
                or self.pool.scope!=self.source_lock.scope or self.source_lock.verified_native_lock is not True
                or not isinstance(self.source_lock.native_lock_digest,str)
                or not re.fullmatch(r"[0-9a-f]{64}",self.source_lock.native_lock_digest)
                or not isinstance(self.source_lock.hot,tuple) or not isinstance(self.source_lock.warm,tuple)
                or any(not _symbol(s) for s in self.source_lock.hot+self.source_lock.warm)
                or not isinstance(self.source_lock.entry_candidates,frozenset)
                or not self.source_lock.entry_candidates<=set(self.source_lock.hot+self.source_lock.warm)
                or not isinstance(self.final_symbols,tuple) or len(self.final_symbols)>30
                or any(not _symbol(s) for s in self.final_symbols) or len(set(self.final_symbols))!=len(self.final_symbols)
                or not set(self.final_symbols)<=self.pool._rows_by_symbol.keys()):
            raise ValueError("unproven native ATR selection")

        # A selector choosing any invalid final row is a failed quality
        # contract. Keep all observation members, never force entry count.
        final=set(self.final_symbols)
        allowed=self.source_lock.entry_candidates
        if not final or not final<=set(self.pool.valid_symbols) or not allowed<=final:
            allowed=frozenset()
        object.__setattr__(self,"_entry_lock",replace(self.source_lock,entry_candidates=allowed))
        object.__setattr__(self,"_rank",MappingProxyType({s:i+1 for i,s in enumerate(self.final_symbols)}))
        # Calculate the full native evidence digest only once at PREP freeze.
        # Each intraday decision uses constant-size symbol/rank lookups.
        digest=hashlib.sha256(_dump(["US_PREP_ATR_V1",_scope(self.pool.scope),self.pool.source_digest,
            self.source_lock.native_lock_digest,self.source_lock.hot,self.source_lock.warm,
            sorted(self.source_lock.entry_candidates),self.final_symbols,
            [(r.symbol,r.value,r.status) for r in self.pool.rows]]).encode()).hexdigest()
        object.__setattr__(self,"_digest",digest)

    @property
    def entry_lock(self):
        return self._entry_lock

    def verify_candidate(self,prep_lock,candidate,required_count):
        """Bind native selector rank, ATR evidence and frozen entry membership."""
        if (prep_lock!=self.entry_lock or not isinstance(candidate,dict)
                or type(required_count) is not int or required_count!=len(self.final_symbols)):
            return None
        symbol=candidate.get("symbol")
        if symbol not in prep_lock.entry_candidates or symbol not in self._rank:
            return None
        row=self.pool._rows_by_symbol.get(symbol)
        status=candidate.get("atr_status")
        if (row is None or not row.valid or row.value!=_value(candidate.get("atr_pct"))
                or row.status!=status or candidate.get("rank_final30")!=self._rank[symbol]):
            return None
        return self._digest
