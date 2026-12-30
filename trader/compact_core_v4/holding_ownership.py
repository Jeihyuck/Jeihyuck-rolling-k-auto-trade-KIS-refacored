"""S05 verified physical holding / strategy-owner boundary.

Broker/ledger scope proof is an input contract supplied by the native adapters,
not inferred from a symbol or balance. Diagnostic only; no DB repair or orders.
"""
from dataclasses import dataclass
from .decision_events import Scope


@dataclass(frozen=True)
class BrokerHolding:
    scope: Scope
    symbol: str
    quantity: int
    orderable: int


@dataclass(frozen=True)
class OwnershipWitness:
    scope: Scope
    symbol: str
    owner: str
    cycle_id: str
    quantity: int
    # A mirror is not ordinary ownership, and can be ignored only when its
    # exact dedicated-cycle relationship was independently proved upstream.
    mirror_of_cycle: str|None=None
    mirror_proven: bool=False


@dataclass(frozen=True)
class ProvenHolding:
    symbol: str
    owner: str
    cycle_id: str
    quantity: int
    orderable: int


@dataclass(frozen=True)
class HoldingProof:
    scope: Scope
    account_proven: bool
    proven: tuple[ProvenHolding,...]
    blocked: tuple[tuple[str,str],...]
    # Only lack of a current executable lifecycle, not an owner conflict.
    # These symbols remain blocked for all economic paths; an independent
    # original V2 witness may supply read-only protective observation.
    legacy_unbound_symbols: frozenset[str]=frozenset()

    @property
    def pb1_symbols(self):
        return frozenset(r.symbol for r in self.proven if r.owner in {"PB1","US_STANDARD"})

    @property
    def infinite_symbols(self):
        return frozenset(r.symbol for r in self.proven if r.owner in {"KR_INFINITE","TQQQ_INFINITE"})


def _qty(n):return type(n) is int and n>=0


def _valid_symbol(market,symbol):
    if market=="KR":return len(symbol)==6 and symbol.isascii() and symbol.isdigit()
    return symbol==symbol.upper() and len(symbol)<=16 and all(c.isascii() and (c.isalnum() or c in ".-") for c in symbol)


def _owner(market,symbol):
    if market=="KR":return "KR_INFINITE" if symbol=="122630" else "PB1"
    return "TQQQ_INFINITE" if symbol=="TQQQ" else "US_STANDARD"


def verify_holdings(*,scope:Scope,broker_rows:tuple[BrokerHolding,...],ledger_rows:tuple[OwnershipWitness,...],
                    broker_snapshot_complete:bool,ledger_scope_verified:bool)->HoldingProof:
    """Reject unknown account evidence globally; isolate known symbol conflicts.

    Native adapter must supply full broker pagination and exact scoped active
    ownership rows, including mirrors/conflicts. No unknown holding is simply
    dropped as zero. Verified other symbols can remain available for protection.
    """
    if not isinstance(scope,Scope) or not isinstance(broker_rows,tuple) or not isinstance(ledger_rows,tuple):
        raise ValueError("immutable scoped source rows required")
    if broker_snapshot_complete is not True or ledger_scope_verified is not True:
        return HoldingProof(scope,False,(),(("*","ACCOUNT_SOURCE_UNPROVEN"),))
    if any(not isinstance(r,BrokerHolding) or r.scope!=scope or not isinstance(r.symbol,str) or not r.symbol for r in broker_rows) or any(not isinstance(r,OwnershipWitness) or r.scope!=scope or not isinstance(r.symbol,str) or not r.symbol for r in ledger_rows):
        return HoldingProof(scope,False,(),(("*","MIXED_OR_UNKNOWN_SCOPE"),))
    broker={};ledger={}
    for r in broker_rows:broker.setdefault(r.symbol,[]).append(r)
    for r in ledger_rows:ledger.setdefault(r.symbol,[]).append(r)
    proven=[];blocked=[];legacy_unbound=set()
    for symbol in sorted(set(broker)|set(ledger)):
        if not _valid_symbol(scope.market,symbol):
            blocked.append((symbol,"INVALID_SYMBOL_IDENTITY"));continue
        b=broker.get(symbol,[]);l=ledger.get(symbol,[])
        if len(b)>1:
            blocked.append((symbol,"DUPLICATE_PHYSICAL_ROWS"));continue
        if not b:
            if l:blocked.append((symbol,"LEDGER_WITHOUT_BROKER_HOLDING"))
            continue
        q=b[0]
        if not _qty(q.quantity) or not _qty(q.orderable) or q.orderable>q.quantity:
            blocked.append((symbol,"INVALID_BROKER_QUANTITY"));continue
        if q.quantity==0:
            if l:blocked.append((symbol,"LEDGER_WITH_ZERO_PHYSICAL_HOLDING"))
            continue
        owner=_owner(scope.market,symbol)
        direct=[r for r in l if r.mirror_of_cycle is None]
        if len(direct)!=1 or direct[0].owner!=owner or not isinstance(direct[0].cycle_id,str) or not direct[0].cycle_id or direct[0].mirror_proven:
            if (scope.market=="US" and owner=="US_STANDARD"
                    and (not l or (len(l)==1 and l[0].owner==owner
                        and l[0].cycle_id in (None,"") and l[0].mirror_of_cycle is None
                        and l[0].mirror_proven is False and _qty(l[0].quantity)
                        and l[0].quantity==q.quantity))):
                legacy_unbound.add(symbol)
            blocked.append((symbol,"OWNER_OR_LIFECYCLE_UNPROVEN"));continue
        owned=direct[0]
        if not _qty(owned.quantity) or owned.quantity!=q.quantity:
            blocked.append((symbol,"BROKER_LEDGER_QUANTITY_MISMATCH"));continue
        mirrors=[r for r in l if r.mirror_of_cycle is not None]
        # Only the explicitly proved KR KODEX PB1 mirror is allowed, never
        # duplicated, reclassified, or summed into the dedicated owner quantity.
        if mirrors and not (scope.market=="KR" and symbol=="122630" and len(mirrors)==1
                and mirrors[0].owner=="PB1" and mirrors[0].mirror_proven is True
                and mirrors[0].mirror_of_cycle==owned.cycle_id and isinstance(mirrors[0].cycle_id,str)
                and mirrors[0].cycle_id and mirrors[0].cycle_id!=owned.cycle_id and _qty(mirrors[0].quantity)
                and mirrors[0].quantity==q.quantity):
            blocked.append((symbol,"UNPROVEN_OWNERSHIP_MIRROR"));continue
        proven.append(ProvenHolding(symbol,owner,owned.cycle_id,q.quantity,q.orderable))
    return HoldingProof(scope,True,tuple(proven),tuple(blocked),frozenset(legacy_unbound))


@dataclass(frozen=True)
class VerifiedWorkset:
    holding_proof: HoldingProof
    prep_result: object


def build_verified_workset(proof:HoldingProof,prep)->VerifiedWorkset:
    """Keep unresolved symbol evidence beside the workset; never lose it."""
    from .prep_workset import build_workset
    if not isinstance(proof,HoldingProof) or not proof.account_proven:
        raise ValueError("account ownership proof unverified")
    result=build_workset(scope=proof.scope,pb1_holdings=proof.pb1_symbols,infinite_holdings=proof.infinite_symbols,verified_position_ownership=True,prep=prep)
    return VerifiedWorkset(proof,result)
