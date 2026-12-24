"""S05 shared frozen observation vs entry contract (read-only adapter).

Uses exact native lock output supplied by the existing market-specific reader.
A source hash/verified assertion here is not independent proof of that reader;
no disk/DB read, ranking, refill, or entry permission is manufactured.
"""
from dataclasses import dataclass
from .decision_events import DecisionWorkset, Scope


@dataclass(frozen=True)
class PrepLockEvidence:
    scope: Scope
    hot: tuple[str,...]
    warm: tuple[str,...]
    entry_candidates: frozenset[str]
    native_lock_digest: str
    verified_native_lock: bool


@dataclass(frozen=True)
class WorksetResult:
    workset: DecisionWorkset
    prep_state: str


def _valid_symbol(market,symbol):
    if not isinstance(symbol,str) or not symbol or symbol.strip()!=symbol:return False
    if market=="KR":return len(symbol)==6 and symbol.isascii() and symbol.isdigit() and symbol!="122630"
    return symbol==symbol.upper() and symbol!="TQQQ" and len(symbol)<=16 and all(c.isascii() and (c.isalnum() or c in ".-") for c in symbol)


def build_workset(*,scope:Scope,pb1_holdings:frozenset[str],infinite_holdings:frozenset[str],
                  verified_position_ownership:bool,prep:PrepLockEvidence|None)->WorksetResult:
    """Protection independent of missing/invalid PREP and Risk-Off entry set.

    Holdings are supplied from verified same-scope native ownership evidence;
    this does not allow quantity/ownership inference from candidate data.
    A valid underfilled observation lock can have zero entry candidates.
    """
    if verified_position_ownership is not True:
        raise ValueError("native holding ownership unproven")
    empty=DecisionWorkset(scope,pb1_holdings,infinite_holdings,frozenset(),frozenset())
    if prep is None:return WorksetResult(empty,"PREP_MISSING_OBSERVATION_EMPTY")
    if not isinstance(prep,PrepLockEvidence) or prep.scope!=scope or prep.verified_native_lock is not True or not isinstance(prep.native_lock_digest,str) or len(prep.native_lock_digest)!=64 or any(c not in "0123456789abcdef" for c in prep.native_lock_digest):return WorksetResult(empty,"PREP_UNVERIFIED_OBSERVATION_EMPTY")
    cap=5 if scope.market=="KR" else 4
    if not isinstance(prep.hot,tuple) or not isinstance(prep.warm,tuple) or len(prep.hot)>cap or len(prep.warm)>cap:
        return WorksetResult(empty,"PREP_TIER_CAP_INVALID")
    rows=prep.hot+prep.warm
    if any(not _valid_symbol(scope.market,s) for s in rows) or len(set(rows))!=len(rows):return WorksetResult(empty,"PREP_MEMBER_INVALID")
    observations=frozenset(rows)
    if not isinstance(prep.entry_candidates,frozenset) or not prep.entry_candidates<=observations:
        return WorksetResult(empty,"PREP_ENTRY_NOT_SUBSET")
    # No minimum candidate count, no spread/refill. Explicit disallowed entry
    # results remain empty even when observation candidates are available.
    state="PREP_OBSERVATION_ONLY" if observations and not prep.entry_candidates else "PREP_VERIFIED"
    return WorksetResult(DecisionWorkset(scope,pb1_holdings,infinite_holdings,observations,prep.entry_candidates),state)
