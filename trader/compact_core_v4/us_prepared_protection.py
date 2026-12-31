"""Prepared US_STANDARD BUY consumes original full-roster protection proof.

No scheduler or live transport: this is the isolated product entry gate. The
same writer transaction that reserves/arms/sends re-reads bounded current
proof. TQQQ is explicitly excluded from ordinary protection evaluation, but
its physical holding remains in the original full account roster checked by
native policy/risk; its dedicated order path is not touched. Legacy unresolved
ownership is never promoted to an executable position.
"""
from dataclasses import dataclass,replace
from datetime import datetime,timedelta,timezone
from hashlib import sha256
from types import SimpleNamespace

import sqlalchemy as sa

from .balance_custody_evidence import account_balance_current,account_source_digest
from .decision_events import Lane,ClockSource
from .decision_payload import _dump,encode,decode,event_identity
from .holding_ownership import HoldingProof
from .recovery_sources import CustodyRow,balance_rows_digest

PROTECTION_DENIED="US_PROTECTION_COVERAGE_UNPROVEN"
QUOTE_AGE=timedelta(seconds=5)
PROTECTION_AGE=timedelta(seconds=60)
BALANCE_AGE=timedelta(seconds=30)


class PreparedProtectionUnproven(RuntimeError):
    """Rollback a not-yet-committed entry reservation; never infer no-send."""


def _digest(body):return sha256(_dump(body).encode()).hexdigest()


def _aware(at):return isinstance(at,datetime) and at.tzinfo is not None and at.utcoffset() is not None


def build_hold_coverage(runtime,claim,position,custody,runner_evidence,reason,completed):
    """Only called inside exact canonical HOLD completion under writer/custody lock."""
    event=claim.item.event
    if (claim.lane is not Lane.PB1_PROTECTION or event.clock_source is not ClockSource.NATIVE_EXCHANGE
            or event.source_id!="US_WS_COLLECTOR" or not runtime._native_quote_fence.current(event)
            or not claim.item.quote.has_two_sided_quote
            or not _aware(completed) or not event.source_at<=event.observed_at<=completed
            or completed-event.source_at>QUOTE_AGE or completed-event.observed_at>QUOTE_AGE):
        return None
    source=custody["account_source_proof"]
    if not isinstance(source,dict):return None
    try:
        body=dict(kind="US_STANDARD_HOLD_COVERAGE_V1",event_id=claim.identity,event_digest=encode(claim.item)[1],
            account=sha256(claim.scope.account.encode()).hexdigest(),epoch=claim.scope.epoch,date=claim.scope.trading_date.isoformat(),
            symbol=event.symbol,clock_source=event.clock_source.value,lifecycle=position["position_cycle_id"],native_lifecycle=position["position_lifecycle_id"],
            portfolio=position["portfolio_epoch_id"],contract=runner_evidence["contract_sha"],reason=reason,
            writer_term=runtime._writer_term,lane_term=claim.term,completed_at=completed.isoformat(),
            source_token=source["source_token"],source_digest=source["source_digest"],source_observed=source["observed"],
            snapshot=custody["snapshot_id"],revision=custody["revision"],holding=custody["holding"],orderable=custody["orderable"])
        return body,_digest(body)
    except (ValueError,TypeError,KeyError,ArithmeticError):return None


def _active_protection(table):
    # Unstarted PENDING input is not a contradictory decision. A started
    # or requeued ordinary evaluation, or a verified urgent claim, has not
    # yet established that no protective order is required.
    return sa.or_(table.c.state=="CLAIMED",sa.and_(table.c.state=="PENDING",
        sa.or_(table.c.urgent_hard.is_(True),table.c.us_protection_started.is_(True))))


@dataclass(frozen=True)
class _CoverageCurrent:
    checked_at:datetime
    balance_deadline:datetime
    protection_deadline:datetime
    events:tuple
    proof_rows:tuple
    closed_symbols:tuple=()
    def deadlines_current(self,now):
        # No lock or query: use the actual post-publisher-read clock.
        if not _aware(now):return False
        start,actual,balance,protection=(x.astimezone(timezone.utc) for x in
            (self.checked_at,now,self.balance_deadline,self.protection_deadline))
        return start<=actual<balance and actual<=protection

    def live(self,runtime,db=None):
        if not (self.deadlines_current(runtime._protection_gate.clock())
                and all(runtime._native_quote_fence.current(e) for e in self.events)
                and self.deadlines_current(runtime._protection_gate.clock())):
            return False
        if db is not None and (self.events or self.closed_symbols):
            # A later evaluation may start independently while the writer
            # is held. Re-read just before final decision; no inbox lock.
            # A later generic completion also cannot hide an older proof.
            inbox=runtime._inbox;e=inbox.events
            newer=sa.or_(sa.false(),*(sa.and_(e.c.symbol==symbol,e.c.id>rowid,
                       e.c.state.in_(("NO_ORDER","DONE"))) for symbol,rowid in self.proof_rows))
            if db.execute(sa.select(e.c.id).where(e.c.lane_key==inbox.key(runtime._scope,Lane.PB1_PROTECTION),
                    e.c.symbol.in_(tuple(x.symbol for x in self.events)+self.closed_symbols),
                    sa.or_(_active_protection(e),newer)).limit(1)).first() is not None:
                return False
            # Do not authorize on a pre-query clock if SQL itself stalls.
            return self.live(runtime)
        return True


class IsolatedPreparedUSProtectionGate:
    """Read the scoped complete source and only each symbol's latest completion.

    Caller holds the account writer. No write, API, fallback or privilege
    enlargement. Missing/old/partial/ambiguous inputs block only new BUY;
    existing dedicated/protective lanes and receipt recovery continue.
    """
    def __init__(self,runtime):
        self.runtime=runtime

    def current(self,db,holdings,term):
        rt=self.runtime;scope=rt._scope;g=rt._gateway;inbox=rt._inbox
        clock=rt._protection_gate.clock
        now=clock()
        expected=rt.verified_workset.holding_proof
        from .us_prepared_quantity_rebind import changed_quantities,verify_reduction
        if (not _aware(now) or type(term) is not int or term!=rt._writer_term
                or not isinstance(holdings,HoldingProof) or holdings.scope!=scope or not holdings.account_proven or holdings.blocked
                or expected.blocked
                or not holdings.pb1_symbols<=rt._workset.pb1_holdings):
            return None
        closed=rt._workset.pb1_holdings-holdings.pb1_symbols
        if any(s=="TQQQ" for s in closed) or expected.pb1_symbols!=rt._workset.pb1_holdings:return None
        changes=changed_quantities(replace(expected,proven=tuple(p for p in expected.proven if p.symbol not in closed)),holdings)
        if changes is None:return None
        account=dict(market="US",account=sha256(scope.account.encode()).hexdigest())
        poll=g.balance_poll_state;lane_key=inbox.key(scope,Lane.PB1_PROTECTION)
        try:
            if (holdings.pb1_symbols or closed) and not inbox.us_pb1_term_guard(db,lane_key,shared=True):return None
            source=db.execute(sa.select(poll,sa.select(inbox.lanes.c.term).where(
                inbox.lanes.c.key==lane_key).scalar_subquery().label("coverage_lane_term")).where(
                g._where(poll,account))).mappings().one_or_none()
            if (source is None or source["failures"]!=0 or source["active_token"] is not None
                    or not isinstance(source["verified_roster"],dict)):
                return None
            roster=source["verified_roster"]
            if set(roster)!={"observed","rows_sha256","rows"}:return None
            at=datetime.fromisoformat(roster["observed"])
            if not _aware(at) or not at<=now<at+BALANCE_AGE:return None
            if account_source_digest(scope,term,source["verified_token"],roster["observed"],roster["rows_sha256"])!=source["verified_source_digest"]:
                return None
            if (not isinstance(roster["rows"],list) or any(not isinstance(x,list) or len(x)!=3
                    or not isinstance(x[0],str) or not x[0] or type(x[1]) is not int or type(x[2]) is not int
                    or not 0<=x[2]<=x[1]<=2**31-1 for x in roster["rows"])):
                return None
            native=tuple(CustodyRow(*x) for x in roster["rows"])
            if len({x.symbol for x in native})!=len(native) or balance_rows_digest(native)!=roster["rows_sha256"]:
                return None
            hp={p.symbol:p for p in holdings.proven}
            if len(hp)!=len(holdings.proven) or sorted((x.symbol,x.holding,x.orderable) for x in native if x.holding>0)!=sorted(
                    (p.symbol,p.quantity,p.orderable) for p in hp.values()):
                return None
            # Closed startup members stay in the immutable workset and
            # entry exclusions. Only a verified terminal tombstone plus the
            # exact fresh explicit zero row can remove the HOLD requirement.
            if closed:
                from .us_owned_zero_custody import verify_closed_member
                if not all(verify_closed_member(db,rt,p,source,native) for p in expected.proven if p.symbol in closed):
                    return None
            # Bounded positive custody rows. The correlated top-one indexed
            # proof query never scans all historical events or trusts an old
            # caller/parent aggregate. Duplicate owners become duplicate rows
            # and are rejected below.
            inv,b,e=g.custody,g.binding,inbox.events
            older=e.alias("coverage_latest")
            latest=sa.select(older.c.id).where(older.c.lane_key==lane_key,
                older.c.symbol==inv.c.symbol,older.c.state.in_(("NO_ORDER","DONE"))).order_by(older.c.id.desc()).limit(1).correlate(inv).scalar_subquery()
            urgent=e.alias("coverage_urgent")
            binding_on=sa.and_(b.c.market==inv.c.market,b.c.account==inv.c.account,b.c.symbol==inv.c.symbol,b.c.epoch==scope.epoch)
            phys=lambda t:sa.and_(t.c.market==inv.c.market,t.c.account==inv.c.account,t.c.symbol==inv.c.symbol)
            sell,buy,receipt,a=g.reservations,rt._cash_gate.reserved,g.receipts,g.actions
            rows=db.execute(sa.select(inv,b.c.owner.label("coverage_owner"),b.c.lifecycle.label("coverage_lifecycle"),
                e.c.id.label("coverage_row_id"),e.c.identity.label("coverage_event_id"),e.c.digest.label("coverage_event_digest"),
                e.c.payload.label("coverage_event_payload"),e.c.coverage_proof,e.c.coverage_digest,e.c.no_order_reason,
                sa.exists(sa.select(urgent.c.id).where(urgent.c.lane_key==lane_key,urgent.c.symbol==inv.c.symbol,
                    _active_protection(urgent))).label("coverage_evaluation_pending"),
                sa.exists(sa.select(inbox.symbols.c.symbol).where(
                    inbox.symbols.c.lane_key==lane_key,inbox.symbols.c.symbol==inv.c.symbol)).label("coverage_member"),
                sa.exists(sa.select(sell.c.attempt_id).where(phys(sell),sell.c.terminal.is_(False))).label("coverage_sell_pending"),
                sa.exists(sa.select(buy.c.attempt_id).where(phys(buy),buy.c.terminal.is_(False))).label("coverage_buy_pending"),
                sa.exists(sa.select(receipt.c.digest).where(phys(receipt),receipt.c.state.in_(("PENDING","CONFLICT")))).label("coverage_receipt_pending"),
                sa.exists(sa.select(a.c.action_key).where(a.c.env=="practice",a.c.market=="US",a.c.account_id==inv.c.account,
                    a.c.strategy_owner==b.c.owner,a.c.lifecycle_id==b.c.lifecycle,
                    sa.or_(a.c.active_attempt_id.is_not(None),a.c.action_state.in_(("IN_FLIGHT","UNCERTAIN"))))).label("coverage_action_pending")
            ).select_from(inv.outerjoin(b,binding_on).outerjoin(e,e.c.id==latest)).where(
                g._where(inv,account),inv.c.holding>0)).mappings().all()
            if len(rows)!=len(hp) or len({r["symbol"] for r in rows})!=len(rows):return None
            if set(r["symbol"] for r in rows)!=set(hp):return None
            events=[];proof_rows=[];deadline=now+PROTECTION_AGE
            for row in rows:
                symbol=row["symbol"];p=hp[symbol]
                if (row["uncertain"] or (row["holding"],row["orderable"],row["coverage_owner"],row["coverage_lifecycle"])!=
                        (p.quantity,p.orderable,p.owner,p.cycle_id)):
                    return None
                if p.owner=="TQQQ_INFINITE" and symbol=="TQQQ":
                    # Physical roster proof is mandatory, PB1 coverage only
                    # for US_STANDARD. No claim about TQQQ protection state.
                    continue
                if p.owner!="US_STANDARD" or symbol=="TQQQ" or symbol not in holdings.pb1_symbols:return None
                if not row["coverage_member"] or any(row[k] for k in ("coverage_evaluation_pending","coverage_sell_pending","coverage_buy_pending","coverage_receipt_pending","coverage_action_pending")):
                    return None
                csource=row["account_source_proof"]
                if (not isinstance(row["snapshot_id"],str) or not row["snapshot_id"].startswith("account-balance-")
                        or p.orderable!=p.quantity or not isinstance(csource,dict) or csource.get("source_token")!=source["verified_token"]
                        or csource.get("source_digest")!=source["verified_source_digest"]
                        or csource.get("observed")!=roster["observed"] or not account_balance_current(
                            row,scope,SimpleNamespace(strategy_owner=p.owner,lifecycle_id=p.cycle_id),term,clock)):
                    return None
                body=row["coverage_proof"]
                if not isinstance(body,dict) or _digest(body)!=row["coverage_digest"]:return None
                expected_fields=dict(kind="US_STANDARD_HOLD_COVERAGE_V1",event_id=row["coverage_event_id"],
                    event_digest=row["coverage_event_digest"],account=account["account"],epoch=scope.epoch,date=scope.trading_date.isoformat(),
                    symbol=symbol,clock_source=ClockSource.NATIVE_EXCHANGE.value,lifecycle=p.cycle_id,reason=row["no_order_reason"],writer_term=term,
                    lane_term=source["coverage_lane_term"],source_token=source["verified_token"],source_digest=source["verified_source_digest"],
                    source_observed=roster["observed"],snapshot=row["snapshot_id"],revision=row["revision"],holding=p.quantity,orderable=p.orderable)
                if (any(body.get(k)!=v for k,v in expected_fields.items())
                        or type(body.get("lane_term")) is not int or body["lane_term"]<1
                        or any(type(body.get(k)) is not int for k in ("writer_term","revision","holding","orderable"))
                        or body["reason"] not in ("US_NATIVE_PROTECTION_HOLD","US_NATIVE_PROTECTION_ONE_SHARE")
                        or any(not isinstance(body.get(k),str) or not body[k] for k in ("native_lifecycle","portfolio","contract"))):
                    return None
                item=decode(row["coverage_event_payload"],row["coverage_event_digest"]);event=item.event
                completed=datetime.fromisoformat(body["completed_at"])
                if (item.lane is not Lane.PB1_PROTECTION or event_identity(item)!=body["event_id"]
                        or event.scope!=scope or event.symbol!=symbol or event.source_id!="US_WS_COLLECTOR"
                        or item.quote is None or not item.quote.has_two_sided_quote or event.clock_source is not ClockSource.NATIVE_EXCHANGE
                        or not _aware(completed) or not event.source_at<=event.observed_at<=completed<=now
                        or completed-event.source_at>QUOTE_AGE or completed-event.observed_at>QUOTE_AGE
                        or now-completed>PROTECTION_AGE or not rt._native_quote_fence.current(event)):
                    return None
                if type(row["coverage_row_id"]) is not int:return None
                if symbol in changes:
                    before,after=changes[symbol]
                    if not verify_reduction(db,rt,before,after,row,body,event,completed):return None
                events.append(event);proof_rows.append((symbol,row["coverage_row_id"]))
                deadline=min(deadline,completed+PROTECTION_AGE)
            if len(events)!=len(holdings.pb1_symbols):return None
            result=_CoverageCurrent(now,at+BALANCE_AGE,deadline,tuple(events),tuple(proof_rows),tuple(sorted(closed)))
            return result if result.live(rt) else None
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,sa.exc.SQLAlchemyError):
            return None
