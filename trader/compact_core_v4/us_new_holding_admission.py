"""Owned US native BUY-to-PB1 roster bridge; no new broker or order authority."""
from dataclasses import dataclass,replace
from datetime import date,datetime,timedelta
from decimal import Decimal
from threading import current_thread
from time import monotonic
from math import isfinite
import sqlalchemy as sa

from trader.execution_state import SemanticActionIdentity
from .decision_events import Lane
from .settlement_inbox import _digest
from .buy_cash_gate import _micros
from .original_ack_identity import original_ack_aliases
from .balance_poll import AccountCustodyRefreshResult,IsolatedBalancePoll,refresh_pb1_custody_from_account
from .balance_custody_evidence import account_balance_current,account_source_digest
from .recovery_sources import CustodyRow,balance_rows_digest

def _sha(value):
    return isinstance(value,str) and len(value)==64 and all(x in "0123456789abcdef" for x in value)

@dataclass(frozen=True)
class NativeAdmissionContext:
    token:str
    observed:datetime
    rt:object
    cadence:object
    owner:object
    def _exact_worker(self):
        from .owned_native_balance_cadence import IsolatedOwnedNativeBalanceCadence
        from .isolated_us_session_driver import IsolatedUSSessionDriver
        return (type(self.cadence) is IsolatedOwnedNativeBalanceCadence
            and type(self.owner) is IsolatedUSSessionDriver and self.owner._rt is self.rt
            and self.owner._balance_cadence is self.cadence and self.cadence._rt is self.rt
            and self.cadence._owner is self.owner and self.cadence._admission_thread is current_thread()
            and self.owner._threads.get("native_balance") is current_thread() and self.cadence._active.locked())

    def active(self):
        # Exact current cadence thread, not a caller-supplied permission.
        try:return self._exact_worker() and self.owner._owned_balance_active()
        except Exception:return False

    def _local_current(self):
        """Final local owner/worker snapshot, deliberately no caller clock."""
        if not self._exact_worker():return False
        owner=self.owner
        with owner._guard:
            token=owner._driver_token
            if owner._state!="ACTIVE_THREADS" or token is None or owner._stop.is_set():return False
        with owner._coordinator._lock:
            if (token is not owner._coordinator._driver_token or owner._coordinator.bridge is not owner._bridge
                    or owner._coordinator.supervisor is not owner._bridge._supervisor):return False
        supervisor=owner._bridge._supervisor
        return not owner._stop.is_set() and supervisor.gate.is_current(supervisor.owner)

    def fresh(self,observed):
        """Conservatively include elapsed local-lock/caller-clock time.

        Last arbitrary source clock precedes final local ownership checks;
        no new caller clock following the measured effective timestamp.
        This is a local linearization, not a global atomic socket/DB claim.
        """
        try:
            if not self._local_current():return False
            started=monotonic()
            sampled=self.owner._source_clock()
            exact=self._local_current()
            end=monotonic();elapsed=end-started
            if (not exact or not isinstance(sampled,datetime) or sampled.tzinfo is None or sampled.utcoffset() is None
                    or not isfinite(elapsed) or elapsed<0):return False
            effective=sampled+timedelta(seconds=elapsed)
            return (observed<=effective<observed+timedelta(seconds=30)
                and self.owner._protection_gate().window.allows(self.rt._scope,Lane.PB1_PROTECTION,effective)
                and not self.owner._stop.is_set())
        except (ValueError,TypeError,AttributeError,ArithmeticError):return False

def _candidate_query(rt,symbols):
    g=rt._gateway;scope=rt._scope;account=rt.receipts.account
    r=rt._cash_gate.reserved;a=g.actions;m=rt._cash_gate.native_us_terminal_cash
    # Include every ordinary current-day scoped attempt, even when not
    # terminal; marker-only selection must not conceal ambiguous peers.
    source=r.join(a,r.c.action_key==a.c.action_key).outerjoin(m,m.c.attempt_id==r.c.attempt_id)
    q=sa.select(r.c.symbol,r.c.attempt_id,r.c.client_key,r.c.action_key,r.c.terminal,r.c.qty,r.c.filled_qty,
        m.c.receipt_digest,m.c.source_digest,m.c.proof_digest,
        sa.func.count().over(partition_by=r.c.symbol).label("n"),
        sa.func.row_number().over(partition_by=r.c.symbol,order_by=r.c.attempt_id).label("rn")).select_from(source).where(
        r.c.market=="US",r.c.account==account,r.c.epoch==scope.epoch,r.c.symbol.in_(tuple(sorted(symbols))),
        r.c.infinite_trade_date.is_(None),a.c.env=="practice",a.c.market=="US",a.c.account_id==account,
        a.c.trading_epoch_id==scope.epoch,a.c.trade_date==scope.trading_date,a.c.strategy_owner=="US_STANDARD",
        a.c.action=="ENTRY",a.c.action_instance.is_(None)).subquery()
    return sa.select(q).where(q.c.rn==1).order_by(q.c.symbol)

def _discover(rt,candidates):
    proofs={};statuses={};g=rt._gateway
    if not candidates:return proofs,statuses
    if len(candidates)>8:return proofs,{"*":"US_NEW_HOLDING_CANDIDATE_BOUND_UNPROVEN"}
    with g.engine.connect() as db:
        rows=db.execute(_candidate_query(rt,candidates)).mappings().all()
    for row in rows:
        sym=row["symbol"]
        if row["n"]!=1:
            statuses[sym]="US_NEW_HOLDING_AMBIGUOUS_TERMINAL_EVIDENCE";continue
        if row["terminal"] is not True or row["qty"]!=row["filled_qty"] or row["qty"]<=0:
            statuses[sym]="US_NEW_HOLDING_BUY_NOT_TERMINAL";continue
        if not all(_sha(row[k]) for k in ("receipt_digest","source_digest","proof_digest")):
            statuses[sym]="US_NEW_HOLDING_NATIVE_CASH_UNPROVEN";continue
        proofs[sym]=dict(row)
    return proofs,statuses

def _lane_capacity(rt,configured):
    lane=rt._inbox.lanes;key=rt._inbox.key(rt._scope,Lane.PB1_PROTECTION)
    with rt._gateway.engine.connect() as db:
        row=db.execute(sa.select(lane.c.term,lane.c.symbol_capacity).where(lane.c.key==key)).one_or_none()
    if row is None:return configured if not rt._workset.pb1_holdings else None
    return row.symbol_capacity if row.term==rt._writer_term and type(row.symbol_capacity) is int and 0<row.symbol_capacity<=2_147_483_647 and (configured is None or configured==row.symbol_capacity) else None

def native_terminal_marker_current(db,rt,ident,symbol,attempt,client,digest,reserve,term,ack):
    """Exact persisted native terminal cash and original BUY economic lineage."""
    g=rt._gateway;scope=rt._scope;m=rt._cash_gate.native_us_terminal_cash;j=rt._cash_gate.cash_refreshes
    marker=db.execute(sa.select(m).where(m.c.attempt_id==attempt)).mappings().one_or_none()
    journal=db.execute(sa.select(j).where(j.c.attempt_id==attempt)).mappings().one_or_none()
    expected=dict(market="US",account=ident.account_id,epoch=scope.epoch,symbol=symbol,action_key=ident.action_key)
    if (marker is None or journal is None or any(marker[k]!=v for k,v in expected.items())
            or any(reserve[k]!=v for k,v in expected.items()) or reserve["client_key"]!=client
            or reserve["terminal"] is not True or any(type(reserve[k]) is not int for k in ("qty","filled_qty"))
            or reserve["qty"]<=0 or reserve["qty"]!=reserve["filled_qty"]
            or reserve["currency"]!="USD" or reserve["native_kr_order_required"] is not False
            or reserve["native_tqqq_buy_proof"] is not None or reserve["infinite_trade_date"] is not None
            or type(marker["writer_term"]) is not int or type(reserve["writer_term"]) is not int
            or not 0<reserve["writer_term"]<=marker["writer_term"]<=term
            or marker["receipt_digest"]!=digest
            or not all(_sha(marker[k]) for k in ("receipt_digest","source_digest","proof_digest"))
            or not isinstance(marker["snapshot_id"],str) or not marker["snapshot_id"]
            or any(journal[k]!=marker[k] for k in ("market","account","snapshot_id","proof_digest"))
            or not isinstance(journal["previous_snapshot_id"],str) or not journal["previous_snapshot_id"]
            or journal["previous_snapshot_id"]==journal["snapshot_id"]):
        return False
    body=marker["proof_body"]
    if (not isinstance(body,dict) or set(body)!={"action","symbol","attempt_id","proof","native_us_terminal"}
            or body["native_us_terminal"]!="US_NATIVE_TERMINAL_BUY_CASH_V1" or body["action"]!=ident.action_key
            or body["symbol"]!=symbol or body["attempt_id"]!=attempt or _digest(body)!=marker["proof_digest"]):
        return False
    proof=body["proof"]
    if (not isinstance(proof,dict) or set(proof)!={"previous_snapshot_id","snapshot_id","revision","writer_term",
            "broker_order_no","exchange","currency","debit","fee","spendable","source_digest",
            "authoritative","spendable_after_debit_before_local_reserves"}
            or proof["previous_snapshot_id"]!=journal["previous_snapshot_id"] or proof["snapshot_id"]!=marker["snapshot_id"]
            or type(proof["revision"]) is not int or proof["revision"]<0
            or type(proof["writer_term"]) is not int or proof["writer_term"]!=marker["writer_term"]
            or proof["source_digest"]!=marker["source_digest"] or proof["currency"]!="USD"
            or proof["authoritative"] is not True or proof["spendable_after_debit_before_local_reserves"] is not True
            or proof["exchange"]!=ack["exchange"] or proof["broker_order_no"] not in original_ack_aliases("US",ack["broker_order_no"])
            or any(not isinstance(proof[k],str) for k in ("debit","fee","spendable"))):
        return False
    try:
        amounts=tuple(Decimal(proof[k]) for k in ("debit","fee","spendable"))
        if (any(not v.is_finite() or v<0 for v in amounts)
                or _micros(amounts[0],"USD")!=reserve["filled_cost_micros"]):return False
        # Preserve original decimal geometry, not floating reconstruction.
        for n in amounts:_micros(n,"USD")
    except (ValueError,TypeError,ArithmeticError):return False
    candidate=db.execute(_candidate_query(rt,{symbol})).mappings().one_or_none()
    if (candidate is None or candidate["n"]!=1 or candidate["attempt_id"]!=attempt or candidate["receipt_digest"]!=digest
            or candidate["client_key"]!=client or candidate["action_key"]!=ident.action_key
            or candidate["terminal"] is not True or candidate["qty"]!=candidate["filled_qty"]):
        return False
    physical=dict(market="US",account=ident.account_id,symbol=symbol)
    for table in (g.reservations,rt._cash_gate.reserved):
        if db.execute(sa.select(table.c.attempt_id).where(g._where(table,physical),table.c.terminal.is_(False)).limit(1)).first():return False
    a=g.actions
    if db.execute(sa.select(a.c.action_key).where(a.c.env=="practice",a.c.market=="US",a.c.account_id==ident.account_id,
            a.c.trading_epoch_id==scope.epoch,a.c.strategy_owner=="US_STANDARD",a.c.lifecycle_id==ident.lifecycle_id,
            sa.or_(a.c.active_attempt_id.is_not(None),a.c.action_state.in_(("IN_FLIGHT","UNCERTAIN")))).limit(1)).first():return False
    return True

def current_native_holding(db,rt,ident,symbol,custody,ctx):
    """Read exact current original roster under the account writer lock."""
    scope=rt._scope;term=rt._writer_term;clock=rt._protection_gate.clock;g=rt._gateway
    now=clock()
    if (not ctx.active() or not rt._protection_gate.window.allows(scope,Lane.PB1_PROTECTION,now)
            or not str(custody["snapshot_id"]).startswith("account-balance-") or custody["uncertain"] is not False
            or any(type(custody[k]) is not int for k in ("revision","holding","orderable"))
            or not 0<custody["orderable"]<=custody["holding"]
            or not account_balance_current(custody,scope,ident,term,clock,conn=db,gateway=g)):
        return False
    proof=custody["account_source_proof"]
    account=dict(market="US",account=ident.account_id)
    row=db.execute(sa.select(g.balance_poll_state).where(g._where(g.balance_poll_state,account))).mappings().one_or_none()
    if (row is None or row["failures"]!=0 or row["next_ms"]!=0 or row["active_token"] is not None
            or row["verified_token"]!=ctx.token or proof.get("source_token")!=ctx.token
            or not isinstance(row["verified_roster"],dict)):return False
    roster=row["verified_roster"]
    if set(roster)!={"observed","rows_sha256","rows"}:return False
    observed=datetime.fromisoformat(roster["observed"])
    if (observed!=ctx.observed or not observed<=now<observed+timedelta(seconds=30)
            or proof.get("observed")!=roster["observed"] or proof.get("rows_sha256")!=roster["rows_sha256"]):return False
    source=account_source_digest(scope,term,ctx.token,roster["observed"],roster["rows_sha256"])
    if source!=row["verified_source_digest"] or source!=proof.get("source_digest"):return False
    if (not isinstance(roster["rows"],list) or any(not isinstance(x,list) or len(x)!=3
            or not isinstance(x[0],str) or not x[0] or type(x[1]) is not int or type(x[2]) is not int
            or not 0<=x[2]<=x[1]<=2_147_483_647 for x in roster["rows"])):return False
    native=tuple(CustodyRow(*x) for x in roster["rows"])
    if len({x.symbol for x in native})!=len(native) or balance_rows_digest(native)!=roster["rows_sha256"]:return False
    matches=[x for x in native if x.symbol==symbol]
    return (len(matches)==1 and (matches[0].holding,matches[0].orderable)==(custody["holding"],custody["orderable"])
        and ctx.fresh(observed))

def _admit(rt,proof,snapshot,capacity,ctx):
    from .us_prepared_roster import activate_settled_pb1_holding
    g=rt._gateway;digest=proof["receipt_digest"]
    with g.engine.connect() as db:
        row=db.execute(sa.select(g.receipts).where(g.receipts.c.digest==digest)).mappings().one_or_none()
    if row is None or row["state"]!="APPLIED" or _digest(row["body"])!=digest:return "US_NEW_HOLDING_NATIVE_RECEIPT_UNPROVEN"
    body=row["body"];data=dict(body["identity"]);data["trade_date"]=date.fromisoformat(data["trade_date"])
    ident=SemanticActionIdentity(**data)
    if ident.action_key!=proof["action_key"] or body["attempt_id"]!=proof["attempt_id"] or body["symbol"]!=proof["symbol"]:
        return "US_NEW_HOLDING_NATIVE_RECEIPT_UNPROVEN"
    return activate_settled_pb1_holding(rt,identity=ident,symbol=proof["symbol"],attempt_id=proof["attempt_id"],
        client_key=proof["client_key"],receipt_digest=digest,custody_snapshot_id=snapshot,
        capacity_per_symbol=capacity,term=rt._writer_term,_native_admission=ctx)

def refresh_owned_us_holdings(rt,*,read_balance,cadence,owner):
    """Refresh and admit exact settled BUY on the same one account GET."""
    scope=rt._scope;clock=rt._gate.clock;work=rt._workset
    proofs={};statuses={};capacity=None
    context=NativeAdmissionContext("",None,rt,cadence,owner)
    def discover():
        nonlocal proofs,statuses,capacity
        if not context.active():return frozenset()
        try:
            if rt._prepared is None or not rt._protection_gate.window.allows(scope,Lane.PB1_PROTECTION,clock()):
                return frozenset()
            candidates=work.entry_candidates-work.pb1_holdings-{"TQQQ"}
            hp=rt.verified_workset.holding_proof
            if not hp.account_proven or any(s=="*" for s,_ in hp.blocked):return frozenset()
            candidates=candidates-{s for s,_ in hp.blocked}
            proofs,statuses=_discover(rt,candidates)
            if proofs:
                capacity=_lane_capacity(rt,cadence._initial_pb1_capacity_per_symbol)
                if capacity is None:
                    statuses.update({s:"US_NEW_HOLDING_LANE_CAPACITY_UNPROVEN" for s in proofs});proofs={}
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,sa.exc.SQLAlchemyError):
            proofs={};statuses={"*":"US_NEW_HOLDING_DISCOVERY_UNPROVEN"}
        return frozenset(proofs)
    if not context.active():return AccountCustodyRefreshResult("BALANCE_SESSION_FENCED")
    additional=None
    if work.entry_candidates-work.pb1_holdings-{"TQQQ"}:
        if work.pb1_holdings:
            additional=discover
        else:
            _,_,_,denied=IsolatedBalancePoll(rt._gateway,clock)._preview_read(scope,rt._writer_term)
            if denied is not None:return AccountCustodyRefreshResult(denied.status,retry_after_seconds=denied.retry_after_seconds)
            work=replace(work,pb1_holdings=discover())
    result=refresh_pb1_custody_from_account(gateway=rt._gateway,custody_refresh=rt._custody_refresh,workset=work,
        writer_term=rt._writer_term,clock=clock,read_balance=read_balance,_additional_symbols=additional,_owned_zero=(rt,cadence,owner) if cadence._zero_source_enabled else None)
    snapshots=dict(result.snapshots);outcomes=dict(result.outcomes)
    ctx=NativeAdmissionContext(result.source_token,result.source_observed_at,rt,cadence,owner)
    for symbol,proof in sorted(proofs.items()):
        snapshot=snapshots.get(symbol)
        if not ctx.active():status="US_NEW_HOLDING_OWNER_FENCED"
        elif snapshot is None or outcomes.get(symbol)!="CUSTODY_REFRESHED_NO_ORDER_AUTHORITY":
            status="US_NEW_HOLDING_"+outcomes.get(symbol,result.source_status)
        else:
            try:status=_admit(rt,proof,snapshot,capacity,ctx)
            except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,sa.exc.SQLAlchemyError):
                status="US_NEW_HOLDING_EVIDENCE_UNPROVEN"
        statuses[symbol]=status
        # Do not present an unadmitted candidate as a protection hint.
        if status!="US_NEW_HOLDING_PROTECTION_ADMITTED":snapshots.pop(symbol,None)
    return replace(result,snapshots=tuple(sorted(snapshots.items())),new_holding_admissions=tuple(sorted(statuses.items())))
