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
from .balance_poll import refresh_pb1_custody_from_account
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
                    or not account_balance_current(custody,scope,ident,term,clock)):
                raise _Denied()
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
                    or not account_balance_current(custody,scope,ident,term,clock)):raise _Denied()
        # Only after durable registration. Do not prune other held symbols,
        # modify the PREP candidates, or reclassify the dedicated sleeve.
        with runtime._new_holding_lock:
            runtime._workset=replace(runtime._workset,pb1_holdings=runtime._workset.pb1_holdings|{symbol})
        return "KR_NEW_HOLDING_PROTECTION_ADMITTED"
    except (_Denied,SettlementConflict,ValueError,TypeError,KeyError,AttributeError,ArithmeticError,sa.exc.SQLAlchemyError):
        return "KR_NEW_HOLDING_EVIDENCE_UNPROVEN"
