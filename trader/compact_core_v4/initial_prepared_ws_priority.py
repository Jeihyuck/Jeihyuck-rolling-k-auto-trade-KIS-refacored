"""Optional first prepared US subscription priority proof. No order authority.

Reads existing exact complete account evidence and physical owner/custody once
per snapshot, no account writer lock or source call. Missing or changed source
leaves original unsent roster intact. Only the initial socket can consume it.
"""
from dataclasses import dataclass
from datetime import datetime,timedelta
from time import monotonic
from hashlib import sha256
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import sqlalchemy as sa

from .holding_ownership import HoldingProof,ProvenHolding
from .recovery_sources import CustodyRow,balance_rows_digest
from .balance_custody_evidence import account_source_digest,account_balance_current
from .us_prepared_protection import BALANCE_AGE
from .ws_retry import HoldingSubscriptionPriority
from .durable_ws_owner import _CommittedPriorityPredecessor
from .decision_events import Lane

NY=ZoneInfo('America/New_York')

MAX_HELD=40
MAX_ROWS=128

@dataclass(frozen=True)
class _CurrentPriority:
    proof:HoldingProof
    term:int
    token:str
    digest:str
    observed:datetime
    physical:tuple

def _aware(v):
    return isinstance(v,datetime) and v.utcoffset() is not None

def _holding_proof(runtime):
    expected=runtime.verified_workset.holding_proof
    if (type(expected) is not HoldingProof or expected.scope!=runtime._scope
            or expected.account_proven is not True or expected.blocked or expected.legacy_unbound_symbols
            or type(expected.proven) is not tuple or not 0<len(expected.proven)<=MAX_HELD
            or runtime.verified_workset.prep_result.workset!=runtime._workset):
        return None
    held=set()
    for p in expected.proven:
        if (type(p) is not ProvenHolding or not isinstance(p.symbol,str) or not p.symbol
                or p.symbol in held or not isinstance(p.cycle_id,str) or not p.cycle_id
                or p.owner!=("TQQQ_INFINITE" if p.symbol=="TQQQ" else "US_STANDARD")
                or type(p.quantity) is not int or type(p.orderable) is not int
                or not 0<=p.orderable<=p.quantity<=2**31-1 or p.quantity==0):
            return None
        held.add(p.symbol)
    if (expected.pb1_symbols!=runtime._workset.pb1_holdings
            or expected.infinite_symbols!=runtime._workset.infinite_holdings):
        return None
    return expected

def _read_current(runtime,supervisor):
    """One coherent SELECT, no lock acquisition of account/custody rows."""
    try:
        expected=_holding_proof(runtime)
        scope=runtime._scope;g=runtime._gateway;term=runtime._writer_term
        clock=runtime._protection_gate.clock
        if (expected is None or scope.market!="US" or not scope.account.startswith("practice:") or type(term) is not int or term<1
                or g.engine.dialect.name!="postgresql"):
            return None
        account=sha256(scope.account.encode()).hexdigest()
        w,p,c,b=g.writer,g.balance_poll_state,g.custody,g.binding
        registry=supervisor.registry;owner=supervisor.owner
        if owner.scope!=scope or registry.engine is not g.engine:return None
        fp=registry._fingerprint(supervisor.credential_fingerprint)
        owner_token=registry.token(owner);own,cred=registry.owners,registry.credentials
        same=lambda x,y:sa.and_(x.c.market==y.c.market,x.c.account==y.c.account)
        # Include all positive physical rows, including duplicates/missing
        # bindings. Never prefilter to the expected symbols or choose one owner.
        # Exact original durable registry owner AND credential token in the
        # same bounded snapshot (never call an unbounded optional is_current).
        base=w.join(p,same(w,p)).join(own,sa.and_(own.c.key==registry.key(scope),
            own.c.active.is_(True),own.c.term==owner.term,own.c.token==owner_token,
            own.c.credential_fingerprint==fp)).join(cred,sa.and_(cred.c.fingerprint==fp,
            cred.c.token==owner_token)).outerjoin(c,sa.and_(same(w,c),c.c.holding>0)).outerjoin(
            b,sa.and_(same(b,c),b.c.symbol==c.c.symbol,b.c.epoch==scope.epoch))
        stmt=sa.select(w.c.epoch,w.c.term,p.c.failures,p.c.next_ms,p.c.active_token,p.c.lease_until_ms,
            p.c.verified_token,p.c.verified_source_digest,p.c.verified_roster,
            c.c.symbol,c.c.snapshot_id,c.c.holding,c.c.orderable,c.c.uncertain,c.c.revision,c.c.account_source_proof,
            b.c.owner,b.c.lifecycle).select_from(base).where(w.c.market=="US",w.c.account==account).limit(MAX_HELD+1)
        started=clock();start_mono=monotonic()
        if not _aware(started) or started.astimezone(NY).date()!=scope.trading_date:return None
        with g.engine.connect() as db:
            # Optional startup read must not wait indefinitely on a SQL
            # statement/DDL; no account writer lock, never change global policy.
            db.exec_driver_sql("SET TRANSACTION READ ONLY")
            # Preserve any already configured tighter connection cap.
            db.exec_driver_sql("""SELECT
                set_config('statement_timeout', (SELECT
                    CASE WHEN setting::int>0 THEN LEAST(setting::int,75) ELSE 75 END
                    FROM pg_settings WHERE name='statement_timeout')::text || 'ms', true),
                set_config('lock_timeout', (SELECT
                    CASE WHEN setting::int>0 THEN LEAST(setting::int,25) ELSE 25 END
                    FROM pg_settings WHERE name='lock_timeout')::text || 'ms', true)""")
            rows=db.execute(stmt).mappings().all()
        now=clock();end_mono=monotonic()
        if (end_mono<start_mono or not _aware(now) or now<started or now.astimezone(NY).date()!=scope.trading_date
                or not runtime._protection_gate.window.allows(scope,Lane.PB1_PROTECTION,now) or _holding_proof(runtime)!=expected
                or len(rows)!=len(expected.proven) or len(rows)>MAX_HELD):
            return None
        source=rows[0]
        if (source["epoch"]!=scope.epoch or source["term"]!=term or source["failures"]!=0
                or source["next_ms"]!=0 or source["active_token"] is not None or source["lease_until_ms"] is not None
                or not isinstance(source["verified_roster"],dict)):
            return None
        roster=source["verified_roster"]
        if set(roster)!={"observed","rows_sha256","rows"}:return None
        at=datetime.fromisoformat(roster["observed"])
        if not _aware(at) or at.astimezone(NY).date()!=scope.trading_date or not at<=started<=now<at+BALANCE_AGE or started+timedelta(seconds=end_mono-start_mono)>=at+BALANCE_AGE:return None
        token=source["verified_token"];digest=source["verified_source_digest"]
        if account_source_digest(scope,term,token,roster["observed"],roster["rows_sha256"])!=digest:return None
        raw=roster["rows"]
        if (not isinstance(raw,list) or len(raw)>MAX_ROWS or any(not isinstance(x,list) or len(x)!=3
                or not isinstance(x[0],str) or not x[0] or type(x[1]) is not int or type(x[2]) is not int
                or not 0<=x[2]<=x[1]<=2**31-1 for x in raw)):
            return None
        native=tuple(CustodyRow(*x) for x in raw)
        if len({x.symbol for x in native})!=len(native) or balance_rows_digest(native)!=roster["rows_sha256"]:return None
        hp={p.symbol:p for p in expected.proven}
        if sorted((x.symbol,x.holding,x.orderable) for x in native if x.holding>0)!=sorted(
                (p.symbol,p.quantity,p.orderable) for p in hp.values()):return None
        if {row["symbol"] for row in rows}!=set(hp):return None
        physical=[]
        for row in rows:
            p=hp[row["symbol"]]
            if (row["uncertain"] is not False or (row["holding"],row["orderable"],row["owner"],row["lifecycle"])!=
                    (p.quantity,p.orderable,p.owner,p.cycle_id) or type(row["revision"]) is not int
                    or not isinstance(row["snapshot_id"],str) or not row["snapshot_id"]):
                return None
            if p.owner=="US_STANDARD":
                csource=row["account_source_proof"]
                if (not row["snapshot_id"].startswith("account-balance-") or not isinstance(csource,dict)
                        or csource.get("source_token")!=token or csource.get("source_digest")!=digest
                        or csource.get("observed")!=roster["observed"] or csource.get("rows_sha256")!=roster["rows_sha256"]
                        or any(type(csource.get(k)) is not int for k in ("revision","holding","orderable","term"))
                        or not account_balance_current(row,scope,SimpleNamespace(
                            strategy_owner=p.owner,lifecycle_id=p.cycle_id),term,lambda:now)):
                    return None
            physical.append((p.symbol,p.owner,p.cycle_id,p.quantity,p.orderable,row["snapshot_id"],row["revision"]))
        final=clock();finish_mono=monotonic()
        if (not _aware(final) or not now<=final<at+BALANCE_AGE or finish_mono<end_mono
                or started+timedelta(seconds=finish_mono-start_mono)>=at+BALANCE_AGE):return None
        return _CurrentPriority(expected,term,token,digest,at,tuple(sorted(physical)))
    except (ValueError,TypeError,AttributeError,KeyError,ArithmeticError,OSError,RuntimeError,sa.exc.SQLAlchemyError):
        return None

def _untouched(p):
    return (p._clock is None and p._pending is None and not p._faulted
            and not any((p._sent,p._acked,p._sent_at,p._attempts,p._retry_after)))

def _empty_initial(supervisor):
    return (supervisor._running and supervisor._claimed and not supervisor._terminated
            and _untouched(supervisor.pump))

def _valid_predecessor(supervisor,witness):
    owner=supervisor.owner
    if owner.term==1:return witness is None
    if type(witness) is not _CommittedPriorityPredecessor:return False
    prior=witness.prior;registry=supervisor.registry
    return (witness.current==owner and witness.credential_fingerprint==supervisor.credential_fingerprint
            and witness.current_token==registry.token(owner) and witness.prior_token==registry.token(prior)
            and witness.prior_generation_hash==sha256(prior.generation.encode()).hexdigest()
            and prior.generation!=owner.generation and prior.term+1==owner.term
            and (prior.scope.market,prior.scope.account,prior.scope.epoch)==
                (owner.scope.market,owner.scope.account,owner.scope.epoch)
            and prior.scope.trading_date<owner.scope.trading_date)

def apply_first_prepared_priority(runtime,supervisor,bridge,*,predecessor=None):
    """Existing #704 hint before any sent slot: first owner or committed prior-date predecessor.

    The two current read-only snapshots are not economic authority and do not
    claim atomicity after the final snapshot and before a later send. Local
    guards prohibit concurrent send/priority mutation while restoring the
    untouched unsent roster on a failed optional hint.
    """
    unavailable=lambda:HoldingSubscriptionPriority("HOLDINGS_SOURCE_UNPROVEN")
    try:
        if (not _valid_predecessor(supervisor,predecessor) or supervisor.owner.scope!=runtime._scope
                or supervisor.registry.engine is not runtime._gateway.engine
                or bridge._supervisor is not supervisor or bridge._runtime is not runtime
                or runtime._gateway.engine.dialect.name!="postgresql"):
            return unavailable()
        p=supervisor.pump;clock=runtime._protection_gate.clock
        with supervisor._guard,p._lock:
            if not _empty_initial(supervisor):return unavailable()
            # If the existing unsent order cannot improve using the frozen
            # hint, no optional database read is necessary.
            expected=_holding_proof(runtime)
            if expected is None:return unavailable()
            held={x.symbol for x in expected.proven}
            roster=p.ingress._wanted
            ordered=tuple(k for k in p._roster if roster[k].symbol in held)+tuple(
                k for k in p._roster if roster[k].symbol not in held)
            if ordered[:p._capacity]==p.keys:return HoldingSubscriptionPriority("PRIORITY_ALREADY_ORDERED_NO_SOURCE_CHECK")
            start=clock();start_mono=monotonic()
            if not _aware(start):return unavailable()
            first=_read_current(runtime,supervisor)
            if first is None or not first.observed<=start<first.observed+BALANCE_AGE:return unavailable()
            original=(p.keys,p.excess)
            try:
                result=p.prioritize_holdings(supervisor.owner,first.proof)
                if result.status not in ("PRIORITY_APPLIED","PRIORITY_UNCHANGED"):return result
                post=_read_current(runtime,supervisor)
                current=supervisor.gate.is_current(supervisor.owner)
                end=clock();end_mono=monotonic()
                if (post==first and current and _empty_initial(supervisor) and _aware(end)
                        and first.observed<=start<=end<first.observed+BALANCE_AGE
                        and end.astimezone(NY).date()==runtime._scope.trading_date
                        and runtime._protection_gate.window.allows(runtime._scope,Lane.PB1_PROTECTION,end)
                        and end_mono>=start_mono
                        and start+timedelta(seconds=end_mono-start_mono)<first.observed+BALANCE_AGE):
                    return result
            except (ValueError,TypeError,AttributeError,KeyError,ArithmeticError,OSError,RuntimeError,sa.exc.SQLAlchemyError):
                pass
            # Same local guards, no physical send/retry state. Never undo a
            # later claimed/sent subscription or another owner's roster.
            if _untouched(p):
                p.keys,p.excess=original
            return unavailable()
    except (ValueError,TypeError,AttributeError,KeyError,ArithmeticError,OSError,RuntimeError,sa.exc.SQLAlchemyError):
        return unavailable()
