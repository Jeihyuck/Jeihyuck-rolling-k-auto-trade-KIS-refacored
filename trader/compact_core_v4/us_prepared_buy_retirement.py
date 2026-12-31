"""Exact local never-armed prepared US BUY recovery, isolated engine only.

A new verified minute and current native opportunity may retire a prior local
intent whose source generation or executable geometry no longer matches.
Nothing here represents a broker cancellation/fill. The existing full risk
snapshot refresh and normal cash/quote/coverage checks still gate new BUY.
"""
from dataclasses import dataclass
from datetime import datetime,timedelta
from hashlib import sha256
import json
import sqlalchemy as sa

from .decision_events import Lane
from .decision_payload import _dump,_scope,decode,event_identity
from .local_no_send import pretrade_no_send_conflict
from .us_prepared_buy_quote import IsolatedPreparedUSBuyQuoteGate,PreparedUSBuyQuoteProof,_link

REASON="US_PREPARED_BUY_NEVER_ARMED_SUPERSEDED"
RETIRED="US_PREPARED_BUY_RETIRED_RISK_REFRESH_REQUIRED"
RISK_REFRESH_REQUIRED="US_PREPARED_BUY_RISK_REFRESH_REQUIRED"
RISK_REFRESH_UNPROVEN="US_PREPARED_BUY_RISK_REFRESH_UNPROVEN"


def _hash(x):return sha256(_dump(x).encode()).hexdigest()


def _scope_key(scope,ident):return dict(market="US",account=ident.account_id)


def _scope_valid(gate,scope,ident,symbol,term,buy):
    return (type(gate) is IsolatedPreparedUSBuyQuoteGate and gate.runtime._cash_gate is buy
        and gate.runtime._buy._prepared_buy_quote is gate and gate.runtime._scope==scope
        and scope.market=="US" and ident.env=="practice" and ident.market=="US"
        and ident.account_id==sha256(scope.account.encode()).hexdigest()
        and ident.trading_epoch_id==scope.epoch and ident.trade_date==scope.trading_date
        and ident.strategy_owner=="US_STANDARD" and ident.action=="ENTRY" and ident.action_instance is None
        and symbol in gate.runtime._workset.entry_candidates and symbol!="TQQQ"
        and type(term) is int and term==gate.runtime._writer_term)


def _exact_row(row,expected):
    return row is not None and all(row[k]==v for k,v in expected.items())


def _external_conflict(c,g,ident,symbol,attempt_id,client_key):
    if pretrade_no_send_conflict(c,g,identity=ident,attempt_id=attempt_id,client_key=client_key):return True
    a,t=g.actions,g.attempts
    ack,receipt,cancel,dispatch=g.ack_bindings,g.receipts,g.cancel_proofs,g.dispatch_journal
    scoped=lambda table:sa.and_(table.c.market==ident.market,table.c.account==ident.account_id)
    buy_res=g.metadata.tables.get("cc_v4_iso_buy_cash_reservation")
    if buy_res is None:return True
    def number_matches(left,right):
        # The existing US_STANDARD native receipt accepts only bounded ASCII
        # positive numeric presentation aliases. Opaque identifiers stay exact.
        def digits(value):
            rest=value
            for digit in "0123456789":rest=sa.func.replace(rest,digit,"")
            return sa.and_(sa.func.length(value).between(1,20),rest=="",sa.func.ltrim(value,"0")!="")
        return sa.or_(left==right,sa.and_(a.c.strategy_owner=="US_STANDARD",digits(left),digits(right),
            sa.func.ltrim(left,"0")==sa.func.ltrim(right,"0")))

    def associated(table,r,side):
        requested=r.c.qty if side=="BUY" else r.c.requested
        source=t.join(a,t.c.action_key==a.c.action_key).join(r,sa.and_(r.c.attempt_id==t.c.attempt_id,
            r.c.action_key==t.c.action_key,r.c.client_key==t.c.client_order_key,r.c.market==a.c.market,
            r.c.account==a.c.account_id,requested==t.c.requested_qty))
        clauses=[t.c.attempt_id==table.c.attempt_id,a.c.env==ident.env,a.c.market==ident.market,
            a.c.account_id==ident.account_id,r.c.market==table.c.market,r.c.account==table.c.account]
        if "epoch" in r.c:clauses.append(r.c.epoch==a.c.trading_epoch_id)
        if "symbol" in table.c:clauses.append(r.c.symbol==table.c.symbol)
        if "trade_date" in table.c:clauses.append(a.c.trade_date==table.c.trade_date)
        if table is ack:
            clauses.extend((table.c.side==side,table.c.client_key==t.c.client_order_key))
        else:
            # A relevant receipt/cancel must be associated with the exact
            # original scoped attempt ACK, not any other action's client.
            original=ack.alias("retire_associated_ack_"+side.lower())
            source=source.join(original,sa.and_(original.c.attempt_id==t.c.attempt_id,
                original.c.market==r.c.market,original.c.account==r.c.account,original.c.symbol==r.c.symbol,
                original.c.client_key==t.c.client_order_key,original.c.trade_date==a.c.trade_date,
                original.c.side==side))
            if table is receipt:
                i,o=table.c.body["identity"],table.c.body["observation"]
                clauses.extend((table.c.body["attempt_id"].as_string()==t.c.attempt_id,
                    table.c.body["symbol"].as_string()==r.c.symbol,
                    i["env"].as_string()==a.c.env,i["market"].as_string()==a.c.market,
                    i["account_id"].as_string()==a.c.account_id,i["trading_epoch_id"].as_string()==a.c.trading_epoch_id,
                    i["strategy_owner"].as_string()==a.c.strategy_owner,i["lifecycle_id"].as_string()==a.c.lifecycle_id,
                    i["action"].as_string()==a.c.action,
                    i["action_instance"].as_string().is_not_distinct_from(a.c.action_instance),
                    i["trade_date"].as_string()==sa.cast(a.c.trade_date,sa.String),
                    o["env"].as_string()==a.c.env,o["market"].as_string()==a.c.market,
                    o["account_scope"].as_string()==a.c.account_id,o["trading_epoch_id"].as_string()==a.c.trading_epoch_id,
                    o["strategy_owner"].as_string()==a.c.strategy_owner,o["position_cycle_id"].as_string()==a.c.lifecycle_id,
                    o["client_order_key"].as_string()==t.c.client_order_key,o["side"].as_string()==side,
                    o["requested_qty"].as_integer()==requested,o["broker_trade_date"].as_string()==sa.cast(a.c.trade_date,sa.String),
                    o["exchange"].as_string()==original.c.exchange,
                    number_matches(o["broker_order_no"].as_string(),original.c.broker_order_no)))
            else:clauses.append(original.c.exchange==table.c.exchange)
        return sa.exists(sa.select(t.c.attempt_id).select_from(source).where(*clauses))
    def orphan(table):
        # All identity, physical reservation and original client links must
        # belong to the same attempt/action. A separate scoped action and an
        # independently associated reservation are not sufficient proof.
        return ~sa.or_(associated(table,buy_res,"BUY"),associated(table,g.reservations,"SELL"))
    checks=(
        sa.exists(sa.select(dispatch.c.attempt_id).where(dispatch.c.action_key==ident.action_key)),
        sa.exists(sa.select(ack.c.attempt_id).where(scoped(ack),sa.or_(
            ack.c.client_key==client_key,sa.and_(ack.c.symbol==symbol,orphan(ack))))),
        sa.exists(sa.select(receipt.c.digest).where(scoped(receipt),sa.or_(
            receipt.c.body["observation"]["client_order_key"].as_string()==client_key,
            sa.and_(receipt.c.symbol==symbol,orphan(receipt))))),
        # Cancel records have no symbol/client field. An unbound account/day
        # cancel cannot be declared unrelated to this initial BUY.
        sa.exists(sa.select(cancel.c.attempt_id).where(scoped(cancel),cancel.c.trade_date==ident.trade_date,orphan(cancel))))
    return bool(c.execute(sa.select(sa.or_(*checks))).scalar_one())


def _hex(value):
    return isinstance(value,str) and len(value)==64 and all(c in "0123456789abcdef" for c in value)


def _risk_chain(c,buy,scope,term,body,admission,now):
    """Strict durable post-retirement full-projection chain, no inferred reset."""
    from .entry_risk_refresh import _time
    g=buy.g;key=dict(market="US",account=sha256(scope.account.encode()).hexdigest())
    old=body["budget"];previous=body["slot"]["digest"];retired=datetime.fromisoformat(body["checked_at"])
    if previous==admission.digest:return False
    if (not _exact_row(old,{**key,"epoch":scope.epoch,"digest":previous})
            or retired.tzinfo is None or retired.utcoffset() is None or retired>now):return False
    expected=old;prev_time=_time(old["snapshot_at"]);seen=set();table=buy.risk_refreshes
    if prev_time>retired:return False
    first=True
    while previous!=admission.digest:
        if previous in seen:return False
        seen.add(previous)
        row=c.execute(sa.select(table).where(g._where(table,{**key,"previous_digest":previous}))).mappings().one_or_none()
        if row is None:return False
        raw=row["transition_payload"]
        if not isinstance(raw,str) or sha256(raw.encode()).hexdigest()!=row["transition_digest"]:return False
        transition=json.loads(raw)
        if not isinstance(transition,list) or len(transition)!=3 or transition[0]!="RISK_REFRESH_TRANSITION_V1" or transition[1]!=expected:return False
        source_raw=transition[2]
        if not isinstance(source_raw,str) or sha256(source_raw.encode()).hexdigest()!=row["proof_digest"]:return False
        proof=json.loads(source_raw)
        if (not isinstance(proof,list) or len(proof)!=14 or proof[0]!="RISK_REFRESH_V1" or proof[1]!=_scope(scope)
                or proof[2]!=previous or proof[3]!=row["new_digest"] or not _hex(proof[3])
                or proof[3] in seen or type(proof[4]) is not int or not 0<proof[4]<=2**31-1
                or not _hex(proof[5]) or not _hex(proof[7]) or type(proof[8]) is not int or proof[8]!=term
                or not isinstance(proof[9],str) or not proof[9] or type(proof[10]) is not int or proof[10]<0
                or not isinstance(proof[11],list) or any(not isinstance(x,list) or len(x)!=3 or not isinstance(x[0],str)
                    or not x[0] or not isinstance(x[1],str) or not x[1] or type(x[2]) is not int or x[2]<0 for x in proof[11])
                or len({x[0] for x in proof[11]})!=len(proof[11])
                or not isinstance(proof[12],list) or any(not isinstance(x,str) or not x for x in proof[12])
                or len(set(proof[12]))!=len(proof[12]) or not isinstance(proof[13],str) or not proof[13].strip()):return False
        next_time=_time(proof[6])
        if not prev_time<next_time<=now or first and next_time<=retired:return False
        expected={**key,"epoch":scope.epoch,"digest":proof[3],"capacity":proof[4],"exposure_digest":proof[5],
            "snapshot_at":proof[6],"holdings_digest":proof[7]}
        previous=proof[3];prev_time=next_time;first=False
    budget=c.execute(sa.select(buy.slot_budget).where(g._where(buy.slot_budget,key))).mappings().one_or_none()
    return (not first and budget is not None and dict(budget)==expected and
        _exact_row(budget,dict(digest=admission.digest,capacity=admission.capacity,
            exposure_digest=admission.exposure.digest,snapshot_at=admission.snapshot_at,holdings_digest=admission.holdings_digest)))


def _old_proof(c,gate,ident,r):
    rt=gate.runtime;o,e=rt._buy.outcomes,rt._inbox.events
    row=c.execute(sa.select(o,e.c.payload.label("event_payload"),e.c.digest.label("event_digest"),
        e.c.symbol.label("event_symbol")).select_from(o.join(e,e.c.identity==o.c.identity)).where(
        o.c.attempt_id==r["attempt_id"],o.c.action_key==ident.action_key,e.c.state=="DONE",
        e.c.digest==o.c.digest,e.c.symbol==r["symbol"])).mappings().one_or_none()
    if not _exact_row(row,dict(client_key=r["client_key"],qty=r["qty"],price_micros=r["price_micros"],
                                fee_micros=r["fee_micros"],currency=r["currency"])):return None
    item=decode(row["event_payload"],row["event_digest"])
    proof=PreparedUSBuyQuoteProof(row["native_us_buy_proof"],row["native_us_buy_digest"],item)
    data=gate._read(proof)
    if (data is None or item.lane is not Lane.ENTRY or item.event.scope!=rt._scope
            or item.event.symbol!=r["symbol"] or event_identity(item)!=row["identity"]
            or data["timing"][1]!=row["digest"] or _hash(data["timing"])!=row["native_evidence"]):return None
    link=data["link"]
    if not all(isinstance(link.get(k),str) and link[k] for k in ("cash_snapshot_id","custody_snapshot_id","slot_digest")):
        return None
    if link!=_link(identity=ident,attempt_id=r["attempt_id"],client_key=r["client_key"],qty=r["qty"],
        price_micros=r["price_micros"],fee_micros=r["fee_micros"],currency=r["currency"],
        writer_term=r["writer_term"],cash_snapshot_id=link["cash_snapshot_id"],
        custody_snapshot_id=link["custody_snapshot_id"],slot_digest=link["slot_digest"],symbol=r["symbol"]):
        return None
    return proof,data,row["identity"],row["digest"]


def _change(old,data):
    same_owner=old["owner"]==data["owner"]
    generation=(data["owner"]["term"]>old["owner"]["term"]
        and data["owner"]["generation"]!=old["owner"]["generation"])
    geometry=("structural_stop_reference","structural_target_reference","max_entry_price")
    changed=(old["link"]["price_micros"]!=data["link"]["price_micros"] or
        any(old["timing"][12].get(k)!=data["timing"][12].get(k) for k in geometry))
    return "GENERATION" if generation else "GEOMETRY" if same_owner and changed else None


def _audit_fresh_source(gate,old_data,body,item):
    """Original historical retirement evidence, never current order authority."""
    fresh=PreparedUSBuyQuoteProof(body["fresh_payload"],body["fresh_proof"],item)
    data=gate._read(fresh)
    if data is None or _change(old_data,data)!=body["change"]:return False
    link=data["link"];old=old_data["link"]
    if (data["timing"][1]!=body["fresh_event_digest"] or data["owner"]!=body["fresh_owner"]
            or not _exact_row(link,dict(attempt_id=body["fresh_attempt"],client_key=body["fresh_client"],
                action_key=old["action_key"],qty=old["qty"],market="US",env="practice",
                account=old["account"],epoch=old["epoch"],owner=old["owner"],date=old["date"],
                lifecycle=old["lifecycle"],action="ENTRY",writer_term=old["writer_term"],symbol=old["symbol"],
                cash_snapshot_id=old["cash_snapshot_id"],custody_snapshot_id=old["custody_snapshot_id"]))):
        return False
    raw=body["fresh_check_payload"]
    if not isinstance(raw,str) or sha256(raw.encode()).hexdigest()!=body["fresh_check"]:return False
    check=json.loads(raw)
    if not _exact_row(check,dict(kind="US_PREPARED_BUY_CURRENT_QUOTE_V1",original_proof=fresh.digest,
            owner=data["owner"],checked_at=body["checked_at"],limit_micros=link["price_micros"])):return False
    event=check["quote"][0]
    if (not isinstance(event,list) or len(event)!=9 or event[:5]!=data["timing"][2][:5]
            or event[8]!="NATIVE_EXCHANGE"):return False
    source,receipt,checked=map(datetime.fromisoformat,(event[6],event[7],check["checked_at"]))
    age=min(timedelta(seconds=5),timedelta(seconds=data["max_quote_age_seconds"]))
    deadline=datetime.fromisoformat(body["policy_deadline"])
    return (all(t.tzinfo is not None and t.utcoffset() is not None for t in (source,receipt,checked,deadline))
            and source<=receipt<=checked<=deadline and checked-source<=age and checked-receipt<=age)


@dataclass(frozen=True)
class _Lineage:
    action:object
    latest:object
    reservation:object
    original:tuple
    prior_audit:object


def _lineage(c,gate,ident,symbol,term,qty,*,active):
    rt=gate.runtime;scope=rt._scope;buy=rt._cash_gate;g=buy.g
    key=_scope_key(scope,ident);physical={**key,"symbol":symbol}
    if not _scope_valid(gate,scope,ident,symbol,term,buy):return None
    if not _exact_row(g._locked(c,g.writer,key,"term"),dict(epoch=scope.epoch,term=term)):return None
    custody=g._locked(c,g.custody,physical,"holding")
    if not _exact_row(custody,dict(holding=0,orderable=0,uncertain=False)):return None
    if c.execute(sa.select(g.receipts.c.digest).where(g._where(g.receipts,physical),
        g.receipts.c.state.in_(("PENDING","CONFLICT"))).limit(1)).first():return None
    if c.execute(sa.select(g.reservations.c.attempt_id).where(g._where(g.reservations,physical),
        g.reservations.c.terminal.is_(False)).limit(1)).first():return None
    bound=c.execute(sa.select(g.binding.c.symbol).where(g._where(g.binding,{**key,"epoch":scope.epoch,
        "owner":ident.strategy_owner,"lifecycle":ident.lifecycle_id}))).scalar_one_or_none()
    if bound!=symbol:return None
    a=c.execute(sa.select(g.actions).where(g.actions.c.action_key==ident.action_key).with_for_update()).mappings().one_or_none()
    if not _exact_row(a,dict(env="practice",market="US",account_id=ident.account_id,
        trading_epoch_id=scope.epoch,strategy_owner=ident.strategy_owner,lifecycle_id=ident.lifecycle_id,
        action="ENTRY",action_instance=None,trade_date=scope.trading_date,target_qty=qty,filled_qty_before_attempt=0)):
        return None
    ts=c.execute(sa.select(g.attempts).where(g.attempts.c.action_key==ident.action_key)
        .order_by(g.attempts.c.attempt_no).with_for_update()).mappings().all()
    rs=c.execute(sa.select(buy.reserved).where(buy.reserved.c.action_key==ident.action_key)
        .with_for_update()).mappings().all()
    audits=c.execute(sa.select(g.local_no_send).where(g.local_no_send.c.action_key==ident.action_key)).mappings().all()
    rmap={r["attempt_id"]:r for r in rs};amap={r["attempt_id"]:r for r in audits}
    if (not ts or [t["attempt_no"] for t in ts]!=list(range(1,len(ts)+1))
            or set(rmap)!={t["attempt_id"] for t in ts}
            or set(amap)!={t["attempt_id"] for t in (ts[:-1] if active else ts)}):return None
    latest=ts[-1]
    if active:
        if (a["active_attempt_id"]!=latest["attempt_id"] or a["action_state"]!="IN_FLIGHT"
                or a["cumulative_filled_qty"] not in (None,0) or a["remaining_target_qty"] not in (None,qty)):return None
        # No other active physical reservation can be hidden by an old action.
        pending=c.execute(sa.select(buy.reserved.c.attempt_id).where(g._where(buy.reserved,physical),
            buy.reserved.c.terminal.is_(False))).scalars().all()
        if pending!=[latest["attempt_id"]]:return None
    elif not _exact_row(a,dict(active_attempt_id=None,action_state="OPEN",cumulative_filled_qty=0,remaining_target_qty=qty)):
        return None
    prev_source=None;previous_audit=None;original=None
    for t in ts:
        aid=t["attempt_id"];r=rmap[aid];is_active=active and aid==latest["attempt_id"]
        if (not _exact_row(r,{**physical,"epoch":scope.epoch,"writer_term":term,"qty":qty,
                "client_key":t["client_order_key"],"filled_qty":0,"filled_cost_micros":0,"currency":"USD",
                "native_economics_mode":None,"native_kr_order_required":False,"native_infinite_buy_proof":None,
                "native_tqqq_buy_proof":None,"infinite_trade_date":None,"terminal":not is_active})
                or r["reserved_micros"]!=r["qty"]*r["price_micros"]+r["fee_micros"]
                or not _exact_row(t,dict(action_key=ident.action_key,requested_qty=qty,
                    cumulative_filled_qty=None,authoritative=not is_active,
                    attempt_state="CREATED" if is_active else "ABANDONED_PRE_SUBMIT"))
                or _external_conflict(c,g,ident,symbol,aid,r["client_key"])
                or c.execute(sa.select(buy.cash_refreshes.c.attempt_id).where(buy.cash_refreshes.c.attempt_id==aid)).first()
                or c.execute(sa.select(g.reservations.c.attempt_id).where(g.reservations.c.attempt_id==aid)).first()):
            return None
        original=_old_proof(c,gate,ident,r)
        if original is None:return None
        p,data,event_id,event_digest=original
        if prev_source is not None and p.item.event.source_at<=prev_source:return None
        if previous_audit is not None:
            expected_source=datetime.fromisoformat(previous_audit["fresh_source_at"])
            if (p.item.event.source_at<expected_source or p.item.event.source_at==expected_source
                    and (event_id,event_digest,aid,r["client_key"])!=(previous_audit["fresh_event"],
                    previous_audit["fresh_event_digest"],previous_audit["fresh_attempt"],previous_audit["fresh_client"])):
                return None
        prev_source=p.item.event.source_at
        if not is_active:
            audit=amap[aid];body=audit["us_buy_no_send_proof"]
            if (not _exact_row(audit,{**physical,"epoch":scope.epoch,"lifecycle":ident.lifecycle_id,
                    "client_key":r["client_key"],"trade_date":scope.trading_date,"writer_term":term,
                    "requested":qty,"reason":REASON,"broker_submit":False,"order_http_attempted":False})
                    or not isinstance(body,dict) or _hash(body)!=audit["us_buy_no_send_digest"]
                    or body.get("old_proof")!=p.digest or body.get("old_event")!=event_id
                    or body.get("old_event_digest")!=event_digest or body.get("old_link")!=data["link"]
                    or body.get("reserved_micros")!=r["reserved_micros"]
                    or not _exact_row(body.get("budget"),{**key,"epoch":scope.epoch,"digest":data["link"]["slot_digest"]})
                    or not _exact_row(body.get("slot"),{**key,"epoch":scope.epoch,"attempt_id":aid,
                        "digest":data["link"]["slot_digest"],"notional_micros":qty*r["price_micros"]})
                    or c.execute(sa.select(buy.slot_claims.c.attempt_id).where(
                        buy.slot_claims.c.attempt_id==aid)).first()):return None
            # The recorded triggering fresh minute itself must still be
            # original durable evidence, not an orphan/mutated time marker.
            e=rt._inbox.events
            event=c.execute(sa.select(e.c.payload,e.c.digest).where(e.c.identity==body["fresh_event"],
                e.c.lane_key==rt._inbox.key(scope,Lane.ENTRY),e.c.symbol==symbol)).one_or_none()
            if event is None or event.digest!=body["fresh_event_digest"]:return None
            fresh_item=decode(event.payload,event.digest)
            if (fresh_item.lane is not Lane.ENTRY or fresh_item.event.scope!=scope or fresh_item.event.symbol!=symbol
                    or event_identity(fresh_item)!=body["fresh_event"]
                    or fresh_item.event.source_at.isoformat()!=body["fresh_source_at"]
                    or fresh_item.event.source_at<=p.item.event.source_at
                    or body["fresh_attempt"]==aid or body["fresh_client"]==r["client_key"]
                    or not _audit_fresh_source(gate,data,body,fresh_item)):return None
            previous_audit=body
    return _Lineage(a,latest,rmap[latest["attempt_id"]],original,amap.get(latest["attempt_id"]))


@dataclass(frozen=True)
class PreparedUSBuyRetry:
    gate:object
    claim:object
    proof:PreparedUSBuyQuoteProof
    prior_attempt:str
    prior_digest:str
    new_link:dict
    policy_deadline:datetime


def _fresh_matches(gate,claim,proof,admission,kwargs):
    return gate.matches_reservation(proof,claim,slot_admission=admission,**kwargs)


def _newer(source,claim,link,audit=None):
    if claim.item.event.source_at<=source:return False
    if audit is None:return True
    old=datetime.fromisoformat(audit["fresh_source_at"])
    if claim.item.event.source_at<old:return False
    if claim.item.event.source_at==old:
        return (claim.identity==audit["fresh_event"] and _hash_event(claim)==audit["fresh_event_digest"]
                and link["attempt_id"]==audit["fresh_attempt"] and link["client_key"]==audit["fresh_client"])
    return True


def _hash_event(claim):
    from .decision_payload import encode
    return encode(claim.item)[1]


def recover_prepared_buy(c,gate,claim,proof,admission,holdings,policy_deadline,**kwargs):
    """Only on an actual blocked prepared reserve, with lane + writer locked."""
    mutating=False
    try:
        rt=gate.runtime;g=rt._gateway;buy=rt._cash_gate
        ident=kwargs["identity"];term=kwargs["writer_term"];qty=kwargs["qty"];symbol=claim.item.event.symbol
        if (not _scope_valid(gate,claim.scope,ident,symbol,term,buy)
                or not isinstance(policy_deadline,datetime) or policy_deadline.tzinfo is None or policy_deadline.utcoffset() is None
                or rt._gate.clock()>policy_deadline
                or not _fresh_matches(gate,claim,proof,admission,kwargs)):return None
        data=gate._read(proof);link=data["link"]
        lineage=_lineage(c,gate,ident,symbol,term,qty,active=True)
        if lineage is None:
            lineage=_lineage(c,gate,ident,symbol,term,qty,active=False)
            if lineage is None:return None
            old=lineage.original[0];audit=lineage.prior_audit
            if (not _newer(old.item.event.source_at,claim,link,audit["us_buy_no_send_proof"])
                    or link["attempt_id"]==lineage.latest["attempt_id"] or link["client_key"]==lineage.reservation["client_key"]):
                return None
            body=audit["us_buy_no_send_proof"]
            budget=c.execute(sa.select(buy.slot_budget.c.digest).where(
                g._where(buy.slot_budget,_scope_key(claim.scope,ident)))).scalar_one_or_none()
            if body["slot"]["digest"]==admission.digest or budget!=admission.digest:return RISK_REFRESH_REQUIRED
            if not _risk_chain(c,buy,claim.scope,term,body,admission,rt._gate.clock()):
                return RISK_REFRESH_UNPROVEN
            return PreparedUSBuyRetry(gate,claim,proof,lineage.latest["attempt_id"],audit["us_buy_no_send_digest"],link,policy_deadline)
        r=lineage.reservation;old,old_data,old_id,old_digest=lineage.original
        if (not _newer(old.item.event.source_at,claim,link) or link["attempt_id"]==r["attempt_id"]
                or link["client_key"]==r["client_key"] or old_data["link"]["cash_snapshot_id"]!=link["cash_snapshot_id"]
                or old_data["link"]["custody_snapshot_id"]!=link["custody_snapshot_id"]):return None
        # Genuine changed native source or exact executable geometry; time
        # passing alone is never sufficient retirement evidence.
        change=_change(old_data,data)
        if change is None or gate.live(old):return None
        key=_scope_key(claim.scope,ident)
        slot=c.execute(sa.select(buy.slot_claims).where(buy.slot_claims.c.attempt_id==r["attempt_id"])
            .with_for_update()).mappings().one_or_none()
        budget=c.execute(sa.select(buy.slot_budget).where(g._where(buy.slot_budget,key))).mappings().one_or_none()
        if (not _exact_row(slot,{**key,"epoch":claim.scope.epoch,"digest":old_data["link"]["slot_digest"],
                "notional_micros":qty*r["price_micros"]})
                or not isinstance(slot["cluster"],str) or not slot["cluster"]
                or not _exact_row(budget,dict(epoch=claim.scope.epoch,digest=slot["digest"]))):return None
        protection=rt._prepared_protection.current(c,holdings,term)
        check=gate.live(proof)
        if protection is None or not check or not protection.live(rt,c):return None
        check=gate.still_current(check,proof,coverage=protection)
        if (not check or not protection.deadlines_current(check.checked_at)
                or check.checked_at>policy_deadline
                or not rt._gate.window.allows(claim.scope,Lane.ENTRY,check.checked_at)):return None
        body=dict(old_proof=old.digest,old_event=old_id,old_event_digest=old_digest,old_link=old_data["link"],
            reserved_micros=r["reserved_micros"],slot=dict(slot),budget=dict(budget),fresh_event=claim.identity,
            fresh_event_digest=kwargs["event_digest"],fresh_source_at=claim.item.event.source_at.isoformat(),
            fresh_attempt=link["attempt_id"],fresh_client=link["client_key"],fresh_proof=proof.digest,
            fresh_payload=proof.payload,fresh_owner=data["owner"],fresh_check=check.digest,
            fresh_check_payload=check.payload,checked_at=check.checked_at.isoformat(),
            policy_deadline=policy_deadline.isoformat(),change=change)
        # Same transaction and exact writer. The slot was never a real order;
        # immutable audit retains its entire economics, not a terminal fill.
        mutating=True
        g.claims.abandon_created_before_submit(ident,attempt_id=r["attempt_id"],_conn=c)
        c.execute(g.local_no_send.insert().values(attempt_id=r["attempt_id"],**key,symbol=symbol,
            epoch=claim.scope.epoch,lifecycle=ident.lifecycle_id,action_key=ident.action_key,
            client_key=r["client_key"],trade_date=claim.scope.trading_date,writer_term=term,requested=qty,
            reason=REASON,broker_submit=False,order_http_attempted=False,
            us_buy_no_send_proof=body,us_buy_no_send_digest=_hash(body)))
        changed=c.execute(buy.reserved.update().where(buy.reserved.c.attempt_id==r["attempt_id"],
            buy.reserved.c.terminal.is_(False)).values(terminal=True))
        released=c.execute(buy.slot_claims.delete().where(buy.slot_claims.c.attempt_id==r["attempt_id"],
            buy.slot_claims.c.digest==slot["digest"]))
        if changed.rowcount!=1 or released.rowcount!=1:raise RuntimeError("exact no-send release lost; rollback")
        return RETIRED
    except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):
        if mutating:raise
        return None


def authorize_prepared_retry(c,buy,retry,*,scope,identity,symbol,attempt_id,client_key,qty,price_micros,
                             fee_micros,currency,writer_term,cash_snapshot_id,custody_snapshot_id,admission):
    """No caller boolean can enable retry; recheck exact durable lineage."""
    if type(retry) is not PreparedUSBuyRetry:return False
    gate=retry.gate
    try:
        if (not _scope_valid(gate,scope,identity,symbol,writer_term,buy)
                or not isinstance(retry.policy_deadline,datetime) or retry.policy_deadline.tzinfo is None
                or gate.runtime._gate.clock()>retry.policy_deadline):return False
        lineage=_lineage(c,gate,identity,symbol,writer_term,qty,active=False)
        if lineage is None:return False
        audit=lineage.prior_audit;old=lineage.original[0];link=retry.new_link
        if (lineage.latest["attempt_id"]!=retry.prior_attempt or audit["us_buy_no_send_digest"]!=retry.prior_digest
                or attempt_id==retry.prior_attempt or client_key==lineage.reservation["client_key"]
                or link!=_link(identity=identity,attempt_id=attempt_id,client_key=client_key,qty=qty,
                    price_micros=price_micros,fee_micros=fee_micros,currency=currency,writer_term=writer_term,
                    cash_snapshot_id=cash_snapshot_id,custody_snapshot_id=custody_snapshot_id,
                    slot_digest=admission.digest,symbol=symbol)
                or not _newer(old.item.event.source_at,retry.claim,link,audit["us_buy_no_send_proof"])):return False
        data=gate._read(retry.proof)
        if data is None or data["link"]!=link or retry.proof.item!=retry.claim.item:return False
        e=gate.runtime._inbox.events;k=gate.runtime._inbox.key(scope,Lane.ENTRY)
        row=c.execute(sa.select(e).where(e.c.lane_key==k,e.c.identity==retry.claim.identity)).mappings().one_or_none()
        if not _exact_row(row,dict(state="CLAIMED",token=retry.claim.token,term=retry.claim.term,
                digest=_hash_event(retry.claim),symbol=symbol)):return False
        # New client key cannot be borrowed from another order, even across
        # the same account's prior epochs/owners.
        if _external_conflict(c,buy.g,identity,symbol,attempt_id,client_key):return False
        if not _risk_chain(c,buy,scope,writer_term,audit["us_buy_no_send_proof"],admission,gate.runtime._gate.clock()):return False
        check=gate.live(retry.proof)
        return bool(check and check.checked_at<=retry.policy_deadline)
    except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):
        return False
