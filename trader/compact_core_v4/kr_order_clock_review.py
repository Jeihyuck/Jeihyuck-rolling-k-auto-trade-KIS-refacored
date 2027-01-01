"""Optional isolated KR order-clock review, never an execution-time or order proof.

Only retained original cumulative receipts can qualify a native order clock.
The original raw PB1 SELL row is deliberately not persisted. Neither local
submit/ACK times nor evidence observation timestamps substitute for it or for
an execution timestamp. No activity or CLOSE fields are changed.
"""
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from hashlib import sha256
from zoneinfo import ZoneInfo

import sqlalchemy as sa
from trader.execution_state import SemanticActionIdentity
from trader.settlement.core import (SettlementConflict, ExactKRCumulativeBuyObservation,
    ExactKRCumulativeSellObservation, canonical_settlement_key, _evidence_id)
from trader.settlement.schema import applications, evidence
from .decision_events import Scope, Lane
from .durable_decision_inbox import IsolatedDurableDecisionInbox
from .kr_receipt_runtime import IsolatedKRReceiptRuntime
from .kr_ack_evidence import _digest as kr_buy_digest
from .reservation_gateway import IsolatedReservationGateway
from .buy_cash_gate import IsolatedBuyCashGate
from .settlement_inbox import _digest
from .kr_buy_native_amount import verify_linked_native_buy_book
from .kr_sell_native_amount import verify_native_kr_book_proof, verify_kodex_original_sell
from .kr_ack_evidence import KRSubmitIntent, freeze_buy_intent
from .original_ack_identity import receipt_ack_matches

KST=ZoneInfo("Asia/Seoul")
_MAX_RECEIPTS=128
_MAX_ATTEMPTS=15

@dataclass(frozen=True)
class KRClockQuality:
    attempt_id: str
    side: str | None = None
    order_clock_available: bool = False
    native_order_clock: datetime | None = None
    native_execution_timestamp: datetime | None = None
    execution_time_quality: str = "EXECUTION_TIMESTAMP_UNPROVEN"
    reason: str = "RETAINED_ORIGINAL_UNPROVEN"


def _require(ok):
    if not ok:raise ValueError("retained order-clock proof unproven")


def _hex(value):
    return isinstance(value,str) and len(value)==64 and all(c in "0123456789abcdef" for c in value)


def _same(row,**expected):
    return all(row[k]==v for k,v in expected.items())


def _one(conn,table,**expected):
    return conn.execute(sa.select(table).filter_by(**expected)).mappings().one()


def _absent(conn,table,condition):
    return conn.execute(sa.select(sa.literal(1)).select_from(table).where(condition).limit(1)).first() is None


def _identity(body):
    i=dict(body);i["trade_date"]=date.fromisoformat(i["trade_date"])
    return SemanticActionIdentity(**i)


def _read(conn,g,buy,scope,attempt,account,receipt_runtime,receipt_rows):
    physical=dict(market="KR",account=account)
    # Opposite-side reservations on the exact attempt are contradictory.
    sides=[]
    for side,table in (("BUY",buy.reserved),("SELL",g.reservations)):
        r=conn.execute(sa.select(table).where(table.c.attempt_id==attempt)).mappings().one_or_none()
        if r is not None:sides.append((side,r))
    _require(len(sides)==1)
    side,r=sides[0]
    _require(_same(r,**physical) and r["native_economics_mode"]=="KR_EXACT_CUMULATIVE_V1")
    symbol,client,action=r["symbol"],r["client_key"],r["action_key"]
    qty=r["qty"] if side=="BUY" else r["requested"]
    fill=r["filled_qty"] if side=="BUY" else r["filled"]
    _require(type(qty) is int and type(fill) is int and 0<fill<=qty and bool(client))
    a=_one(conn,g.actions,action_key=action)
    t=_one(conn,g.attempts,attempt_id=attempt)
    ident=SemanticActionIdentity(env=a["env"],market=a["market"],account_id=a["account_id"],
        trading_epoch_id=a["trading_epoch_id"],strategy_owner=a["strategy_owner"],lifecycle_id=a["lifecycle_id"],
        action=a["action"],action_instance=a["action_instance"],trade_date=a["trade_date"])
    _require(ident.action_key==action and _same(a,env="practice",market="KR",account_id=account,
        trading_epoch_id=scope.epoch,trade_date=scope.trading_date,claim_conflicts=0)
        and a["action"].startswith("BUY_ENTRY:" if side=="BUY" else "SELL:")
        and _same(t,action_key=action,client_order_key=client,requested_qty=qty,cumulative_filled_qty=fill,authoritative=True,
            attempt_state="FILLED" if fill==qty else "PARTIALLY_FILLED"))
    owner=ident.strategy_owner
    _require((owner=="PB1" and symbol!="122630") or
        (owner=="KR_INFINITE" and symbol=="122630" and side=="SELL"))
    _one(conn,g.binding,**physical,epoch=scope.epoch,owner=owner,lifecycle=ident.lifecycle_id,symbol=symbol)
    k=_one(conn,g.ack_bindings,attempt_id=attempt)
    j=_one(conn,g.dispatch_journal,attempt_id=attempt)
    _require(_same(k,**physical,symbol=symbol,side=side,client_key=client,trade_date=scope.trading_date)
        and _hex(k["native_receipt_digest"]) and _hex(k["proof_digest"])
        and _same(j,action_key=action,writer_term=r["writer_term"])
        and _hex(j["token_digest"]) and j["status"] in ("POSSIBLE_SEND","FAKE_ACK_LOST","FAKE_ACK_OBSERVED"))
    _require(_absent(conn,g.ack_bindings,sa.and_(g.ack_bindings.c.attempt_id!=attempt,
        g.ack_bindings.c.market=="KR",g.ack_bindings.c.account==account,
        sa.or_(g.ack_bindings.c.client_key==client,sa.and_(g.ack_bindings.c.trade_date==scope.trading_date,
            g.ack_bindings.c.exchange==k["exchange"],g.ack_bindings.c.broker_order_no==k["broker_order_no"]))))
        and _absent(conn,g.dispatch_journal,sa.and_(g.dispatch_journal.c.attempt_id!=attempt,
            g.dispatch_journal.c.token_digest==j["token_digest"]))
        and _absent(conn,g.local_no_send,sa.or_(g.local_no_send.c.attempt_id==attempt,
            g.local_no_send.c.action_key==action))
        and _absent(conn,g.cancel_proofs,g.cancel_proofs.c.attempt_id==attempt))
    intent=j["kr_native_intent"]
    submitted=datetime.fromisoformat(intent["submitted_at"])
    ack=datetime.fromisoformat(k["native_received_at"])
    _require(submitted.utcoffset() is not None and ack.utcoffset() is not None and submitted<=ack
        and submitted.astimezone(KST).date()==ack.astimezone(KST).date()==scope.trading_date)
    if side=="BUY":
        expected=freeze_buy_intent({n:v for n,v in intent.items() if n!="submitted_at"},
            identity=ident,symbol=symbol,attempt_id=attempt,client_key=client,requested_qty=qty,submitted_at=submitted)
    else:
        expected=KRSubmitIntent(intent["portfolio_epoch_id"],intent["order_type"],submitted).freeze(
            identity=ident,symbol=symbol,attempt_id=attempt,client_key=client,requested_qty=qty)
    _require(intent==expected and ident.action_instance is None)
    # Revalidate the exact original durable advisory and event in this same
    # snapshot. Do not call a receipt wrapper that opens another connection.
    own,other=(receipt_runtime.buy_outcomes,receipt_runtime.outcomes) if side=="BUY" else (
        receipt_runtime.outcomes,receipt_runtime.buy_outcomes)
    o=_one(conn,own,attempt_id=attempt)
    _require(_same(o,action_key=action,client_key=client,qty=qty))
    ev=_one(conn,receipt_runtime.events,identity=o["identity"])
    lane=Lane.ENTRY if side=="BUY" else (Lane.INFINITE_PROTECTION if owner=="KR_INFINITE" else Lane.PB1_PROTECTION)
    _require(_same(ev,state="DONE",digest=o["digest"],symbol=symbol,token=None,term=None,no_order_reason=None,
        lane_key=IsolatedDurableDecisionInbox.key(scope,lane)))
    IsolatedDurableDecisionInbox._verified_row(ev,scope,lane)
    _require(_absent(conn,other,sa.or_(other.c.attempt_id==attempt,other.c.action_key==action,
        other.c.identity==o["identity"])))
    if side=="BUY":
        proof=o["native_kr_buy_proof"]
        _require(r["native_kr_order_required"] is True and r["native_infinite_buy_proof"] is None
            and o["price_micros"]==r["price_micros"] and kr_buy_digest(proof)==o["native_kr_buy_digest"]
            and proof["evidence"]==o["native_evidence"] and proof["event_id"]==o["identity"]
            and proof["event_digest"]==o["digest"] and proof["price_micros"]==o["price_micros"]
            and freeze_buy_intent(proof,identity=ident,symbol=symbol,attempt_id=attempt,
                client_key=client,requested_qty=qty,submitted_at=submitted)==intent)
    else:
        IsolatedKRReceiptRuntime._validate_sell_link(dict(o,kr_native_intent=intent,token_digest=j["token_digest"]),
            identity=ident,symbol=symbol,attempt_id=attempt,client_key=client,infinite=owner=="KR_INFINITE")
    # Single bounded indexed report inventory, never a per-attempt JSON
    # history scan. The exact SQL attempt anchor is global; physical account
    # rows independently catch conflicting immutable body/client anchors.
    receipts=[]
    for rr in receipt_rows:
        body=rr["body"]
        if rr["attempt_id"]==attempt:
            receipts.append(rr)
            continue
        if rr["market"]!="KR" or rr["account"]!=account:
            continue
        _require(isinstance(body,dict))
        ob=body.get("observation")
        _require(isinstance(ob,dict))
        if (body.get("attempt_id")==attempt or ob.get("client_order_key")==client
                or _identity(body["identity"]).action_key==action):
            receipts.append(rr)
    _require(0<len(receipts)<=_MAX_RECEIPTS)
    ids=set();clocks=set();observations=[]
    for rr in receipts:
        body=rr["body"]
        _require(_same(rr,**physical,symbol=symbol,attempt_id=attempt,state="APPLIED") and _digest(body)==rr["digest"]
            and body["symbol"]==symbol and body["attempt_id"]==attempt and _identity(body["identity"])==ident)
        o=dict(body["observation"]);o["broker_trade_date"]=date.fromisoformat(o["broker_trade_date"])
        o["execution_price"]=Decimal(o["execution_price"]);o["cumulative_notional"]=Decimal(o["cumulative_notional"])
        obs=(ExactKRCumulativeBuyObservation if side=="BUY" else ExactKRCumulativeSellObservation)(**o)
        _require(_same(o,env="practice",market="KR",account_scope=account,trading_epoch_id=scope.epoch,
            strategy_owner=owner,position_cycle_id=ident.lifecycle_id,client_order_key=client,
            broker_trade_date=scope.trading_date,exchange=k["exchange"],side=side,requested_qty=qty,
            evidence_type="KIS_ORDER_CUMULATIVE_ACTUAL",currency="KRW",execution_qty=None)
            and receipt_ack_matches(k,obs))
        p=rr["native_kr_book_proof"]
        if side=="BUY":
            _require(verify_linked_native_buy_book(p,identity=ident,symbol=symbol,obs=obs,ack=k,intent=intent))
        elif owner=="KR_INFINITE":
            _require(verify_kodex_original_sell(p,body=body,ack=k,intent=intent,obs=obs))
        else:
            _require(verify_native_kr_book_proof(p,body=body))
        if "row" in p["data"]:
            raw=p["data"]["row"]
            d,s=raw["ord_dt"],raw["ord_tmd"]
            _require(type(d) is str and type(s) is str and len(d)==8 and len(s)==6 and d.isascii()
                and s.isascii() and d.isdecimal() and s.isdecimal())
            clocks.add(datetime.strptime(d+s,"%Y%m%d%H%M%S").replace(tzinfo=KST))
        eid=_evidence_id(obs);_require(eid not in ids);ids.add(eid);observations.append(obs)
    amounts={}
    for obs in observations:
        _require(amounts.setdefault(obs.cumulative_qty,obs.cumulative_notional)==obs.cumulative_notional)
    ordered=sorted(amounts)
    _require(all(amounts[a]<amounts[b] for a,b in zip(ordered,ordered[1:])))
    last=max(observations,key=lambda x:x.cumulative_qty)
    key=canonical_settlement_key(last)
    _require(last.cumulative_qty==fill and all(canonical_settlement_key(o)==key for o in observations))
    app=_one(conn,applications,settlement_key=key)
    exact_scope=dict(env="practice",market="KR",account_scope=account,trading_epoch_id=scope.epoch,
        strategy_owner=owner,position_cycle_id=ident.lifecycle_id,client_order_key=client,
        broker_trade_date=scope.trading_date,exchange=k["exchange"],side=side,currency="KRW")
    _require(_same(app,**exact_scope,requested_qty=qty,applied_qty=fill,priced_qty=fill,
        applied_notional=last.cumulative_notional,price_status="CONFIRMED",
        settlement_status="SETTLED" if fill==qty else "PARTIALLY_SETTLED")
        and app["last_evidence_id"] in {_evidence_id(o) for o in observations if
            o.cumulative_qty==fill and o.cumulative_notional==last.cumulative_notional})
    es=conn.execute(sa.select(evidence).where(evidence.c.settlement_key==key).limit(_MAX_RECEIPTS+1)).mappings().all()
    _require(len(es)==len(ids) and {e["evidence_id"] for e in es}==ids)
    by_id={_evidence_id(o):o for o in observations}
    for e in es:
        o=by_id[e["evidence_id"]]
        _require(_same(e,**exact_scope,broker_order_no=o.broker_order_no,evidence_type=o.evidence_type,
            evidence_digest=o.evidence_digest,confirmed_cumulative_qty=o.cumulative_qty,execution_qty=None)
            and e["execution_price"] is not None
            and abs(e["execution_price"]-o.execution_price)<=Decimal("0.000000005"))
    if not clocks:
        return KRClockQuality(attempt,side,reason="ORIGINAL_ORDER_CLOCK_NOT_RETAINED")
    _require(len(clocks)==1)
    return KRClockQuality(attempt,side,True,clocks.pop(),reason="RETAINED_NATIVE_ORDER_CLOCK")


def inspect_kr_clock_quality(gateway,buy_gate,*,scope,attempt_ids,receipt_runtime):
    """Separate bounded diagnostic call. No default call sites or write path.

    Scope is the supplied isolated KR day/epoch and hashed account, not a
    claim of current broker authorization. The bounded physical account and\n    exact SQL attempt inventory cannot certify arbitrary unlinked foreign\n    bodies. On contradiction/unknown in any requested attempt, no attempt is\n    qualified. A retained native ACK digest is
    historical linkage, not independently re-authenticated native transport.
    """
    if (not isinstance(gateway,IsolatedReservationGateway) or not isinstance(buy_gate,IsolatedBuyCashGate)
        or buy_gate.g is not gateway or not isinstance(scope,Scope) or scope.market!="KR"
        or type(attempt_ids) is not tuple or len(attempt_ids)>_MAX_ATTEMPTS
        or any(type(i) is not str or not i for i in attempt_ids) or len(set(attempt_ids))!=len(attempt_ids)):
        raise ValueError("bounded exact isolated KR attempt manifest required")
    if not isinstance(receipt_runtime,IsolatedKRReceiptRuntime) or receipt_runtime.g is not gateway:
        raise ValueError("exact isolated receipt runtime required")
    if not attempt_ids:return ()
    g=gateway
    account=sha256(scope.account.encode()).hexdigest()
    unavailable=tuple(KRClockQuality(i) for i in attempt_ids)
    if receipt_runtime.scope!=scope:return unavailable
    try:
        with g.engine.connect() as conn:
            tx=conn.begin()
            try:
                if conn.dialect.name=="postgresql":
                    conn.execute(sa.text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"))
                elif conn.dialect.name=="sqlite":
                    # Explicit BEGIN establishes a consistent SELECT snapshot
                    # even with sqlite3 legacy transaction control.
                    conn.exec_driver_sql("BEGIN")
                else:return unavailable
                rec=g.receipts
                # Existing account/state and attempt/state indexes support
                # these SQL anchors without global JSON
                # searching. Include EVERY state; an unknown state can be
                # contradictory too. No result on scope overflow.
                receipt_rows=conn.execute(sa.select(rec).where(sa.or_(
                    rec.c.attempt_id.in_(attempt_ids),
                    sa.and_(rec.c.market=="KR",rec.c.account==account)
                )).limit(_MAX_RECEIPTS+1)).mappings().all()
                if len(receipt_rows)>_MAX_RECEIPTS:
                    return tuple(KRClockQuality(i,reason="RECEIPT_SCOPE_CAP") for i in attempt_ids)
                out=[]
                for i in attempt_ids:
                    try:out.append(_read(conn,g,buy_gate,scope,i,account,receipt_runtime,receipt_rows))
                    except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,
                            SettlementConflict,sa.exc.NoResultFound,sa.exc.MultipleResultsFound):
                        return unavailable
                return tuple(out)
            finally:tx.rollback()
    except sa.exc.SQLAlchemyError:return unavailable
