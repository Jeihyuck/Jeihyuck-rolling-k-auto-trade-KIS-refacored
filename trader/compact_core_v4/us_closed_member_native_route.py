"""Exact closed-member admission suppression for the isolated US prepared route.

No positive HOLD, economic update, membership change, or order permission.
A shared per-symbol try-lock serializes only native advisory admission and
zero tombstone install. A known zero still needs complete fresh exact proof.
"""
from datetime import datetime,timedelta
from hashlib import sha256
from time import monotonic
import sqlalchemy as sa
from .decision_events import Lane,ClockSource
from .decision_payload import event_identity
from .balance_custody_evidence import account_source_digest
from .recovery_sources import CustodyRow,balance_rows_digest
from .us_owned_zero_custody import _before,_idle,verify_closed_member
from .us_prepared_protection import BALANCE_AGE

CLOSED="EXACT_CLOSED_MEMBER_NOT_ROUTED"
DEFERRED="CLOSED_MEMBER_ROUTE_DEFERRED"
NORMAL="NORMAL_ADVISORY"

class _ClosedProofBudget(RuntimeError):pass


def symbol_guard(db,scope,symbol):
    # PostgreSQL shared lock namespace is separate from the existing lane
    # term guard. Both callsites TRY, never wait or invert lane→writer.
    if db.dialect.name!="postgresql":return False
    from .durable_decision_inbox import IsolatedDurableDecisionInbox
    key=IsolatedDurableDecisionInbox.key(scope,Lane.PB1_PROTECTION)
    n=int.from_bytes(sha256(("CC_V4_CLOSED_MEMBER_ROUTE:"+key+":"+symbol).encode()).digest()[:8],"big",signed=True)
    return db.execute(sa.select(sa.func.pg_try_advisory_xact_lock(sa.literal(n,type_=sa.BigInteger)))).scalar_one() is True


class ClosedMemberNativeRoute:
    def __init__(self,rt):
        from .us_prepared_session import IsolatedPreparedUSSessionRuntime
        if type(rt) is not IsolatedPreparedUSSessionRuntime:raise ValueError("exact prepared US runtime required")
        self.rt=rt
        self._supervisor=None

    def bind(self,supervisor):
        from .isolated_ws_supervisor import IsolatedNativeSocketSupervisor
        if (type(supervisor) is not IsolatedNativeSocketSupervisor or supervisor.owner.scope!=self.rt._scope
                or supervisor.registry.engine is not self.rt._gateway.engine):
            self._supervisor=None
            return False
        self._supervisor=supervisor
        return True

    def sample(self,item):
        e=item.event
        if (e.scope!=self.rt._scope or item.lane is not Lane.PB1_PROTECTION
                or e.source_id!="US_WS_COLLECTOR" or e.clock_source is not ClockSource.NATIVE_EXCHANGE
                or _before(self.rt,e.symbol) is None):return None
        try:
            start=monotonic();now=self.rt._protection_gate.clock()
            return (now,start)
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,RuntimeError):return None

    def check(self,db,inbox,item,sampled):
        rt=self.rt;e=item.event;g=rt._gateway
        # Other generic, historical, TQQQ and KR advisory paths unchanged.
        if (inbox is not rt._inbox or db.engine is not g.engine or e.scope!=rt._scope
                or item.lane is not Lane.PB1_PROTECTION or e.source_id!="US_WS_COLLECTOR"
                or e.clock_source is not ClockSource.NATIVE_EXCHANGE or db.dialect.name!="postgresql"):
            return NORMAL
        before=_before(rt,e.symbol)
        if before is None:return NORMAL
        sample,begin=sampled if sampled is not None else (None,0.)
        physical=dict(market="US",account=rt.receipts.account,symbol=e.symbol)
        account={k:v for k,v in physical.items() if k!="symbol"}
        # No global lane row is held during the candidate proof. All
        # actual native admissions take the same per-symbol try-lock before
        # their normal lane transaction. Positive siblings never need writer.
        if not symbol_guard(db,e.scope,e.symbol):return DEFERRED
        # This inexpensive lookup is only a hint to enter the strict
        # writer-locked path. The symbol guard also fences a simultaneous
        # zero installation between the hint and normal event insertion.
        row=db.execute(sa.select(g.custody.c.holding,g.custody.c.orderable,g.custody.c.uncertain,
            g.custody.c.account_source_proof).where(g._where(g.custody,physical))).one_or_none()
        if (row is None or row.holding!=0 or row.orderable!=0 or row.uncertain is not False
                or not isinstance(row.account_source_proof,dict)
                or not isinstance(row.account_source_proof.get("closed_member"),dict)):
            return NORMAL
        if sampled is None or self._supervisor is None:return NORMAL
        supervisor=self._supervisor
        # Keep ordinary replay/conflict semantics on exact existing identity.
        if db.execute(sa.select(inbox.events.c.identity).where(
                inbox.events.c.identity==event_identity(item))).first():return NORMAL
        if monotonic()-begin>.075:return DEFERRED
        try:
            with db.begin_nested() as sp:
                # Never wait behind another account operation. Limit each
                # optional SQL statement; the local elapsed check between
                # statements also stops a many-query proof from consuming an
                # unbounded active writer budget. This is NOT a wall SLA if
                # the Python thread, socket or DB driver itself stalls.
                db.execute(sa.text("SELECT set_config('statement_timeout', "
                    "(SELECT CASE WHEN setting::int=0 THEN 25 ELSE least(setting::int,25) END::text "
                    " FROM pg_settings WHERE name='statement_timeout'), true)"))
                budget_start=monotonic()
                def remaining(conn,cursor,statement,parameters,context,executemany):
                    if monotonic()-budget_start>.075:raise _ClosedProofBudget()
                def prove():
                    writer=db.execute(sa.select(g.writer).where(g._where(g.writer,account)).with_for_update(nowait=True)).mappings().one_or_none()
                    if writer is None or writer["epoch"]!=e.scope.epoch or writer["term"]!=rt._writer_term:return NORMAL
                    lane_key=inbox.key(e.scope,Lane.PB1_PROTECTION)
                    if not inbox.us_pb1_term_guard(db,lane_key,shared=True):return DEFERRED
                    lane=db.execute(sa.select(inbox.lanes.c.term,inbox.lanes.c.symbol_capacity,
                        sa.exists(sa.select(inbox.symbols.c.symbol).where(inbox.symbols.c.lane_key==lane_key,
                            inbox.symbols.c.symbol==e.symbol)).label("member")).where(inbox.lanes.c.key==lane_key)).one_or_none()
                    if (lane is None or type(lane.term) is not int or lane.term!=rt._writer_term
                            or type(lane.symbol_capacity) is not int or lane.symbol_capacity<1 or lane.member is not True):return NORMAL
                    source=db.execute(sa.select(g.balance_poll_state).where(g._where(g.balance_poll_state,account))).mappings().one_or_none()
                    # Physical read in progress: do not create new debt against a
                    # previously exact zero solely because refresh is in flight.
                    if source is not None and any(source[k] is not None for k in ("active_token","lease_until_ms",
                        "physical_token","physical_epoch","physical_term","physical_kind","physical_process_owner")):
                        return DEFERRED
                    if not _idle(source):return NORMAL
                    roster=source["verified_roster"]
                    if not isinstance(roster,dict) or set(roster)!={"observed","rows_sha256","rows"}:return NORMAL
                    at=datetime.fromisoformat(roster["observed"])
                    if (not isinstance(sample,datetime) or sample.utcoffset() is None or at.utcoffset() is None
                            or not at<=sample<at+BALANCE_AGE
                            or account_source_digest(e.scope,rt._writer_term,source["verified_token"],roster["observed"],
                                roster["rows_sha256"])!=source["verified_source_digest"] or not isinstance(roster["rows"],list)
                            or any(not isinstance(x,list) or len(x)!=3 or not isinstance(x[0],str) or not x[0]
                                or type(x[1]) is not int or type(x[2]) is not int or not 0<=x[2]<=x[1]<=2**31-1
                                for x in roster["rows"])):
                        return NORMAL
                    native=tuple(CustodyRow(*x) for x in roster["rows"])
                    if len({x.symbol for x in native})!=len(native) or balance_rows_digest(native)!=roster["rows_sha256"]:
                        return NORMAL
                    if not verify_closed_member(db,rt,before,source,native):
                        # The legacy verifier folds SQL errors into False. An
                        # aborted PG savepoint must be deferred, not mistaken
                        # for a definitive malformed proof and inserted.
                        db.execute(sa.select(sa.literal(1)))
                        return NORMAL
                    if db.execute(sa.select(inbox.events.c.identity).where(
                            inbox.events.c.identity==event_identity(item))).first():return NORMAL
                    # The immutable actual native publisher binding is checked
                    # after all SQL. No external clock under the publisher lock.
                    exact=(self._supervisor is supervisor and rt._native_quote_fence.current(e)
                        and supervisor.owner.generation==e.generation and supervisor.owner.scope==e.scope)
                    if not exact:return NORMAL
                    # Existing credential→owner NOWAIT guard, after local source
                    # check; no subsequent caller clock or publisher lock.
                    if not supervisor.registry.locked_current(db,supervisor.owner,
                            credential_fingerprint=supervisor.credential_fingerprint):return NORMAL
                    elapsed=monotonic()-begin
                    if elapsed>.100:return DEFERRED
                    end=sample+timedelta(seconds=max(0.,elapsed))
                    if (not exact or not at<=end<at+BALANCE_AGE or not e.source_at<=e.observed_at<=end
                            or end-e.source_at>timedelta(seconds=5) or end-e.observed_at>timedelta(seconds=5)
                            or not rt._protection_gate.window.allows(e.scope,Lane.PB1_PROTECTION,end)):
                        return NORMAL
                    return CLOSED
                sa.event.listen(db,"before_cursor_execute",remaining)
                try:
                    result=prove()
                finally:
                    # Remove before savepoint release/rollback; cleanup
                    # must never be blocked by an expired diagnostic budget.
                    sa.event.remove(db,"before_cursor_execute",remaining)
                if result!=CLOSED:sp.rollback()
                return result
        except _ClosedProofBudget:
            return DEFERRED
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):
            return NORMAL
        except sa.exc.SQLAlchemyError:
            return DEFERRED
