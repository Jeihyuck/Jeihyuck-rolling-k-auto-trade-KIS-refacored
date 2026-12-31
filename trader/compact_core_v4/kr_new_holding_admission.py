"""Exact native PB1 BUY-to-protection roster bridge, isolated only.

A durable applied receipt is not fresh broker custody and a PREP candidate
is not a holding. Both must be independently proved before adding a symbol
to its ordinary protection lane; never infer or release an economic order.
"""
from dataclasses import replace
from datetime import date
from decimal import Decimal
import sqlalchemy as sa
from sqlalchemy.dialects import sqlite,postgresql
from trader.execution_state import SemanticActionIdentity
from trader.settlement.core import ExactKRCumulativeBuyObservation,SettlementConflict
from .decision_events import Lane
from .settlement_inbox import _digest
from .balance_poll import refresh_pb1_custody_from_account,IsolatedBalancePoll,AccountCustodyRefreshResult
from .balance_custody_evidence import account_balance_current


def _receipt(runtime,digest):
    g=runtime._gateway;rr=g.receipts
    with g.engine.connect() as c:
        row=c.execute(sa.select(rr).where(rr.c.digest==digest,rr.c.state=="APPLIED",
            rr.c.market=="KR",rr.c.account==runtime.receipts.account)).mappings().one_or_none()
    if row is None:return None
    body=row["body"];identity=dict(body["identity"]);identity["trade_date"]=date.fromisoformat(identity["trade_date"])
    ident=SemanticActionIdentity(**identity)
    symbol=body["symbol"];attempt=body["attempt_id"]
    o=dict(body["observation"]);o["broker_trade_date"]=date.fromisoformat(o["broker_trade_date"])
    for key in ("execution_price","cumulative_notional"):o[key]=Decimal(o[key])
    obs=ExactKRCumulativeBuyObservation(**o)
    if (_digest(body)!=digest or row["attempt_id"]!=attempt or row["symbol"]!=symbol
            or ident.env!="practice" or ident.market!="KR" or ident.account_id!=runtime.receipts.account
            or ident.trading_epoch_id!=runtime._scope.epoch or ident.trade_date!=runtime._scope.trading_date
            or ident.strategy_owner!="PB1" or ident.action!="BUY_ENTRY:ENTRY" or ident.action_instance is not None
            or symbol=="122630" or symbol not in runtime._workset.entry_candidates
            or obs.cumulative_qty!=obs.requested_qty or obs.requested_qty<=0):return None
    runtime.receipts._linked_buy(identity=ident,symbol=symbol,attempt_id=attempt,client_key=obs.client_order_key)
    # Reuse the native ledger's exact terminal proof (economic application,
    # native original ACK/book, journal, action, terminal cash + no peers).
    if not runtime.receipts.buy._exact_closed_pb1_replay(ident,symbol,attempt,obs,body,digest,row["native_kr_book_proof"]):
        return None
    return row,ident,obs


class _Denied(Exception):
    pass


class _Ambiguous(_Denied):
    pass


def admit_committed_pb1_buy(runtime,*,digest,read_balance,capacity_per_symbol):
    """Refresh one exact newly filled symbol, then add its independent lane.

    A crash between the refresh and lane registration is safe: repeat with
    the same retained receipt and a new original complete balance. Neither
    a partial/in-flight BUY nor an unproved current owner can enter this path.
    The returned status is route admission only, not sell permission.
    """
    if (not isinstance(digest,str) or len(digest)!=64 or not callable(read_balance)
            or type(capacity_per_symbol) is not int or not 1<=capacity_per_symbol<=2_147_483_647):
        return "KR_NEW_HOLDING_EVIDENCE_UNPROVEN"
    try:
        proof=_receipt(runtime,digest)
        if proof is None:return "KR_NEW_HOLDING_EVIDENCE_UNPROVEN"
        row,ident,obs=proof
        scope=runtime._scope;symbol=row["symbol"];g=runtime._gateway;inbox=runtime._inbox
        clock=runtime._protection.clock;term=runtime._writer_term
        if not runtime._protection.window.allows(scope,Lane.PB1_PROTECTION,clock()):
            return "KR_NEW_HOLDING_SESSION_FENCED"
        # Refresh exactly this known filled symbol through the existing
        # account-read lease/revision/binding/debt/freshness checks. Keep the
        # frozen PREP and all pre-existing holdings untouched.
        temporary=replace(runtime._workset,pb1_holdings=frozenset({symbol}))
        refreshed=refresh_pb1_custody_from_account(gateway=g,custody_refresh=runtime._custody_refresh,
            workset=temporary,writer_term=term,clock=clock,read_balance=read_balance)
        if refreshed.outcomes!=((symbol,"CUSTODY_REFRESHED_NO_ORDER_AUTHORITY"),):
            return "KR_NEW_HOLDING_"+(refreshed.outcomes[0][1] if refreshed.outcomes else refreshed.source_status)
        snapshot=refreshed.snapshots[0][1]
        return _admit_refreshed_pb1_buy(runtime,proof=proof,snapshot=snapshot,
            capacity_per_symbol=capacity_per_symbol)
    except (_Denied,SettlementConflict,ValueError,TypeError,KeyError,AttributeError,ArithmeticError,sa.exc.SQLAlchemyError):
        return "KR_NEW_HOLDING_EVIDENCE_UNPROVEN"


def _admit_refreshed_pb1_buy(runtime,*,proof,snapshot,capacity_per_symbol,require_unique=False):
    """Same exact locked admission after the already-verified account read."""
    row,ident,obs=proof
    digest=row["digest"]
    scope=runtime._scope;symbol=row["symbol"];g=runtime._gateway;inbox=runtime._inbox
    clock=runtime._protection.clock;term=runtime._writer_term
    try:
        p=dict(market="KR",account=ident.account_id,symbol=symbol)
        key=inbox.key(scope,Lane.PB1_PROTECTION)
        with g.engine.begin() as c:
            # Use the existing lane lock and same writer/custody fence as
            # handoff. The optional initially-empty lane is inserted in
            # this transaction and rolled back on any invalidating proof.
            ins=sqlite.insert if c.dialect.name=="sqlite" else postgresql.insert
            c.execute(ins(inbox.lanes).values(key=key,term=term,capacity=capacity_per_symbol,
                symbol_capacity=capacity_per_symbol).on_conflict_do_nothing(index_elements=["key"]))
            lane=inbox._lock(c,key)
            writer=g._locked(c,g.writer,{k:v for k,v in p.items() if k!="symbol"},"term")
            custody=g._locked(c,g.custody,p,"revision")
            if (lane is None or lane["term"]!=term or lane["symbol_capacity"]!=capacity_per_symbol
                    or writer is None or writer["term"]!=term or writer["epoch"]!=scope.epoch
                    or custody is None or custody["snapshot_id"]!=snapshot or custody["uncertain"] is not False
                    or not 0<custody["holding"]<=obs.cumulative_qty or not 0<=custody["orderable"]<=custody["holding"]
                    or not account_balance_current(custody,scope,ident,term,clock,conn=c,gateway=g)):
                raise _Denied()
            if require_unique:
                # Recheck the exact discovery candidate under the same
                # writer/custody lock; a concurrent same-day peer must not
                # be hidden behind a previously valid source snapshot.
                candidate=c.execute(_candidate_projection(runtime,{symbol})).mappings().one_or_none()
                if (candidate is None or candidate["n"]!=1 or candidate["digest"]!=digest
                        or candidate["terminal"] is not True or candidate["filled_qty"]!=candidate["qty"]):
                    raise _Ambiguous()
            b=g.binding
            owners=c.execute(sa.select(b.c.owner,b.c.lifecycle).where(g._where(b,{**p,"epoch":scope.epoch}))).all()
            if owners!=[("PB1",ident.lifecycle_id)]:raise _Denied()
            receipt=c.execute(sa.select(g.receipts).where(g.receipts.c.digest==digest)).mappings().one_or_none()
            r=runtime._cash_gate.reserved
            buy=c.execute(sa.select(r).where(r.c.attempt_id==row["attempt_id"])).mappings().one_or_none()
            if (receipt is None or dict(receipt)!=dict(row) or buy is None or buy["terminal"] is not True
                    or buy["action_key"]!=ident.action_key or buy["filled_qty"]!=obs.requested_qty
                    or buy["filled_cost_micros"]!=int(obs.cumulative_notional*1_000_000)):
                raise _Denied()
            for table in (g.reservations,r):
                if c.execute(sa.select(table.c.attempt_id).where(g._where(table,p),table.c.terminal.is_(False)).limit(1)).first():
                    raise _Denied()
            if c.execute(sa.select(g.receipts.c.digest).where(g._where(g.receipts,p),
                    g.receipts.c.state.in_(("PENDING","CONFLICT"))).limit(1)).first():raise _Denied()
            a=g.actions
            if c.execute(sa.select(a.c.action_key).where(a.c.env=="practice",a.c.market=="KR",a.c.account_id==ident.account_id,
                    a.c.strategy_owner=="PB1",a.c.lifecycle_id==ident.lifecycle_id,
                    sa.or_(a.c.active_attempt_id.is_not(None),a.c.action_state.in_(("IN_FLIGHT","UNCERTAIN")))).limit(1)).first():
                raise _Denied()
            members=set(c.execute(sa.select(inbox.symbols.c.symbol).where(inbox.symbols.c.lane_key==key)).scalars())
            # A blank newly created lane has one reserved slot; an existing
            # lane must retain exactly the member-based capacity contract.
            if not (runtime._workset.pb1_holdings-{symbol})<=members:
                raise _Denied()
            if lane["capacity"]!=capacity_per_symbol*max(len(members),1):raise _Denied()
            if symbol not in members:
                capacity=capacity_per_symbol*(len(members)+1)
                if capacity>2_147_483_647:raise _Denied()
                c.execute(inbox.symbols.insert().values(lane_key=key,symbol=symbol))
                c.execute(inbox.lanes.update().where(inbox.lanes.c.key==key).values(capacity=capacity))
            if (not runtime._protection.window.allows(scope,Lane.PB1_PROTECTION,clock())
                    or not account_balance_current(custody,scope,ident,term,clock,conn=c,gateway=g)):raise _Denied()
        # Only after durable registration. Do not prune other held symbols,
        # modify the PREP candidates, or reclassify the dedicated sleeve.
        with runtime._new_holding_lock:
            runtime._workset=replace(runtime._workset,pb1_holdings=runtime._workset.pb1_holdings|{symbol})
        return "KR_NEW_HOLDING_PROTECTION_ADMITTED"
    except _Ambiguous:
        return "KR_NEW_HOLDING_AMBIGUOUS_TERMINAL_EVIDENCE"
    except (_Denied,SettlementConflict,ValueError,TypeError,KeyError,AttributeError,ArithmeticError,sa.exc.SQLAlchemyError):
        return "KR_NEW_HOLDING_EVIDENCE_UNPROVEN"

def _candidate_projection(runtime,candidates):
    """Bounded row/count projection shared by discovery and locked replay."""
    g=runtime._gateway;scope=runtime._scope;r=runtime._cash_gate.reserved;a=g.actions;rr=g.receipts
    account=runtime.receipts.account
    def txt(value):return sa.cast(value.as_string(),sa.Text)
    obs=rr.c.body["observation"];ident=rr.c.body["identity"]
    source=r.join(a,r.c.action_key==a.c.action_key).outerjoin(rr,sa.and_(
        rr.c.attempt_id==r.c.attempt_id,rr.c.market=="KR",rr.c.account==account,
        rr.c.symbol==r.c.symbol,rr.c.state=="APPLIED",
        txt(obs["side"])=="BUY",txt(ident["trade_date"])==scope.trading_date.isoformat(),
        txt(obs["cumulative_qty"])==sa.cast(r.c.qty,sa.Text)))
    grouped=sa.select(r.c.symbol,r.c.terminal,r.c.filled_qty,r.c.qty,rr.c.digest,
        sa.func.count().over(partition_by=r.c.symbol).label("n"),
        sa.func.row_number().over(partition_by=r.c.symbol,order_by=(r.c.attempt_id,rr.c.digest)).label("ordinal")
        ).select_from(source).where(
        r.c.market=="KR",r.c.account==account,r.c.epoch==scope.epoch,r.c.symbol.in_(sorted(candidates)),
        r.c.native_kr_order_required.is_(True),r.c.infinite_trade_date.is_(None),
        a.c.env=="practice",a.c.market=="KR",a.c.account_id==account,
        a.c.trading_epoch_id==scope.epoch,a.c.trade_date==scope.trading_date,a.c.strategy_owner=="PB1",
        a.c.action=="BUY_ENTRY:ENTRY",a.c.action_instance.is_(None)).subquery()
    return sa.select(grouped).where(grouped.c.ordinal==1).order_by(grouped.c.symbol)


def _discover_terminal_candidates(runtime):
    """One bounded projection; never use a receipt count as ownership.

    The pre-proven frozen ordinary entry set is at most HOT5+WARM5.
    Each symbol has one projected row with its exact candidate-row count;
    one ambiguous symbol cannot starve any other. Every local candidate
    still goes through the existing complete native terminal proof.
    """
    candidates=runtime._workset.entry_candidates-runtime._workset.pb1_holdings-{"122630"}
    if not candidates:return {},{}
    if len(candidates)>10:return {},{"*":"KR_NEW_HOLDING_CANDIDATE_BOUND_UNPROVEN"}
    g=runtime._gateway
    with g.engine.connect() as db:
        projected=db.execute(_candidate_projection(runtime,candidates)).mappings().all()
    proofs={};statuses={}
    for row in projected:
        symbol=row["symbol"]
        if row["n"]!=1:
            statuses[symbol]="KR_NEW_HOLDING_AMBIGUOUS_TERMINAL_EVIDENCE";continue
        if row["terminal"] is not True or row["filled_qty"]!=row["qty"]:
            statuses[symbol]="KR_NEW_HOLDING_BUY_NOT_TERMINAL";continue
        if not row["digest"]:
            statuses[symbol]="KR_NEW_HOLDING_NATIVE_RECEIPT_MISSING";continue
        try:
            proof=_receipt(runtime,row["digest"])
        except (SettlementConflict,ValueError,TypeError,KeyError,AttributeError,ArithmeticError,sa.exc.SQLAlchemyError):
            proof=None
        if proof is None:
            statuses[symbol]="KR_NEW_HOLDING_EVIDENCE_UNPROVEN";continue
        proofs[symbol]=proof
    return proofs,statuses


def _lane_capacity(runtime,configured):
    """Reuse the current durable quota; an empty lane needs explicit config."""
    inbox=runtime._inbox;scope=runtime._scope
    if configured is not None and (type(configured) is not int or not 1<=configured<=2_147_483_647):
        return None
    with inbox.engine.connect() as db:
        row=db.execute(sa.select(inbox.lanes.c.term,inbox.lanes.c.symbol_capacity).where(
            inbox.lanes.c.key==inbox.key(scope,Lane.PB1_PROTECTION))).one_or_none()
    if row is None:
        return configured if not runtime._workset.pb1_holdings else None
    if (row.term!=runtime._writer_term or type(row.symbol_capacity) is not int or row.symbol_capacity<1
            or configured is not None and configured!=row.symbol_capacity):return None
    return row.symbol_capacity


def refresh_pb1_balance_and_admit(runtime,*,read_balance,capacity_per_symbol=None):
    """Automatic admission in the existing isolated account-balance worker.

    Previously held symbols remain available even when a new candidate's
    receipt, owner, capacity or balance is missing. No new poll loop or order.
    With existing holdings discovery runs only after the existing read lease
    is held, before the single original account read/revision capture.
    """
    if not callable(read_balance):raise ValueError("exact isolated account read required")
    proofs={};statuses={};capacity=None
    clock=runtime._protection.clock;scope=runtime._scope
    work=runtime._workset
    def discover():
        nonlocal capacity,proofs,statuses
        try:
            if not runtime._protection.window.allows(scope,Lane.PB1_PROTECTION,clock()):return frozenset()
            proofs,statuses=_discover_terminal_candidates(runtime)
            if proofs:
                capacity=_lane_capacity(runtime,capacity_per_symbol)
                if capacity is None:
                    statuses.update({symbol:"KR_NEW_HOLDING_LANE_CAPACITY_UNPROVEN" for symbol in proofs})
                    proofs={}
        except (SettlementConflict,ValueError,TypeError,KeyError,AttributeError,ArithmeticError,sa.exc.SQLAlchemyError):
            proofs={};statuses={"*":"KR_NEW_HOLDING_DISCOVERY_UNPROVEN"}
        return frozenset(proofs)
    additional=None
    if work.entry_candidates-work.pb1_holdings-{"122630"}:
        if work.pb1_holdings:
            additional=discover
        else:
            # No known holdings means the original worker would do no GET.
            # Respect the same single-read circuit preview before discovery,
            # then establish actual local terminal evidence. The normal poll
            # revalidates the preview/lease if an eligible first holding exists.
            _,_,_,denied=IsolatedBalancePoll(runtime._gateway,clock)._preview_read(scope,runtime._writer_term)
            if denied is not None:
                return AccountCustodyRefreshResult(denied.status,retry_after_seconds=denied.retry_after_seconds)
            work=replace(work,pb1_holdings=discover())
    result=refresh_pb1_custody_from_account(gateway=runtime._gateway,custody_refresh=runtime._custody_refresh,
        workset=work,writer_term=runtime._writer_term,clock=clock,read_balance=read_balance,
        _additional_symbols=additional)
    snapshots=dict(result.snapshots);outcomes=dict(result.outcomes)
    for symbol,proof in sorted(proofs.items()):
        snapshot=snapshots.get(symbol)
        if snapshot is not None and outcomes.get(symbol)=="CUSTODY_REFRESHED_NO_ORDER_AUTHORITY":
            statuses[symbol]=_admit_refreshed_pb1_buy(runtime,proof=proof,snapshot=snapshot,
                capacity_per_symbol=capacity,require_unique=True)
        else:
            statuses[symbol]="KR_NEW_HOLDING_"+outcomes.get(symbol,result.source_status)
    return replace(result,new_holding_admissions=tuple(sorted(statuses.items())))
