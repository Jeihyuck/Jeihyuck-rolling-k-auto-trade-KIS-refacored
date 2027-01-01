"""Bounded read-only retained native TQQQ history for risk-off no-order only.

No order, repair, cash, custody or coverage authority. Prior fully filled
single-attempt native observations are checked against the original durable
receipt/economic rows; partial-cancellation/retry and overlarge history stay
unproven on this new optional no-order disposition.
"""
from dataclasses import asdict,fields
from datetime import date
from decimal import Decimal
from hashlib import sha256
import re
import sqlalchemy as sa

from trader.execution_state import SemanticActionIdentity
from trader.settlement.core import SettlementConflict,SettlementObservation,canonical_settlement_key,_evidence_id
from trader.settlement.schema import applications,evidence
from .decision_payload import _dump,decode,event_identity
from .settlement_inbox import _digest
from .buy_settlement_inbox import buy_receipt_body
from .original_ack_identity import original_ack_aliases,original_ack_filter,original_ack_matches,receipt_ack_matches
from .tqqq_exit_ledger import ACTION,INITIAL_STAGES

# A diagnostic proof may not turn an unbounded historical account scan into
# a new safety dependency. Overflow remains CLAIMED, with no partial proof.
_MAX_RECEIPTS=128
_SCOPE=("env","market","account_scope","trading_epoch_id","strategy_owner","position_cycle_id",
        "client_order_key","broker_trade_date","exchange","side","currency")
_JOURNAL={"POSSIBLE_SEND","FAKE_ACK_LOST","FAKE_ACK_OBSERVED"}


def _hex64(value):
    return isinstance(value,str) and re.fullmatch("[0-9a-f]{64}",value) is not None


def _row(row,table):
    return {col.name:row[col] for col in table.c}


def _scalar_record(value,kind):
    return (type(value) is dict and set(value)=={field.name for field in fields(kind)}
            and all(v is None or type(v) is bool or type(v) is int and abs(v)<=2**62
                    or type(v) is str and len(v)<=4096 for v in value.values()))


def _identity_dict(ident):
    result=asdict(ident);result["trade_date"]=ident.trade_date.isoformat();return result


def _bound_event_row(row,proof,identity,attempt,client,qty,side):
    """Exact original projected outcome and native advisory, not new authority."""
    if (row["side"]!=side or row["out_attempt_id"]!=attempt or row["out_identity"]!=proof["event_id"]
        or row["out_digest"]!=proof["event_digest"] or row["out_action_key"]!=identity.action_key
        or row["out_client_key"]!=client or row["out_qty"]!=qty or row["event_state"]!="DONE"
        or row["event_symbol"]!="TQQQ" or row["event_digest"]!=proof["event_digest"]
        or row["event_token"] is not None or row["event_term"] is not None):return False
    item=decode(row["event_payload"],row["event_digest"]);scope=item.event.scope
    return (event_identity(item)==proof["event_id"] and item.event.symbol=="TQQQ" and
        item.event.scope.trading_date==identity.trade_date and item.event.scope.market=="US"
        and item.event.scope.epoch==identity.trading_epoch_id
        and sha256(scope.account.encode()).hexdigest()==identity.account_id and proof["scope"]==[
            "US",scope.account,identity.trade_date.isoformat(),identity.trading_epoch_id])


def _batched_original_links(db,runtime,groups):
    """Fresh bounded links in the existing writer transaction, never cached.

    Every same-action ordinal is included; both BUY and SELL outcomes retain
    their side and every attempt/action/event anchor. Exact row cardinality is
    checked before indexing; missing, duplicate, opposite or orphan links deny.
    No cancel/no-transport marker can be used as positive native history.
    """
    if not groups:return True
    by_attempt={}
    for group in groups:
        attempt=group["attempt"];ident=group["identity"];proof=group["proof_data"]
        if attempt in by_attempt or not _hex64(proof["event_id"]) or not _hex64(proof["event_digest"]):return False
        by_attempt[attempt]=group
    attempts=tuple(by_attempt);actions=tuple(group["identity"].action_key for group in groups)
    events=tuple(group["proof_data"]["event_id"] for group in groups);n=len(attempts)
    if n>_MAX_RECEIPTS or len(set(actions))!=n or len(set(events))!=n:return False
    g=runtime._gateway;t=g.attempts
    ordinals=db.execute(sa.select(t.c.action_key,t.c.attempt_id).where(t.c.action_key.in_(actions)).limit(n+1)).all()
    if len(ordinals)!=n or {tuple(x) for x in ordinals}!={(group["identity"].action_key,group["attempt"]) for group in groups}:return False

    e=runtime._inbox.events
    def side_rows(o,side):
        return sa.select(sa.literal(side).label("side"),
            *(o.c[k].label("out_"+k) for k in ("identity","digest","action_key","attempt_id","client_key","qty")),
            *(e.c[k].label("event_"+k) for k in ("state","symbol","digest","token","term","payload"))
            ).select_from(o.outerjoin(e,e.c.identity==o.c.identity)).where(sa.or_(
                o.c.attempt_id.in_(attempts),o.c.action_key.in_(actions),o.c.identity.in_(events)))
    # UNION ALL is essential: do not deduplicate contradictory cross-side or
    # repeated rows, including an exact old event with a wrong attempt/action.
    rows=db.execute(sa.union_all(side_rows(runtime._buy.outcomes,"BUY"),
        side_rows(runtime._sell.outcomes,"SELL")).limit(n+1)).mappings().all()
    if len(rows)!=n:return False
    seen=set()
    for row in rows:
        attempt=row["out_attempt_id"];group=by_attempt.get(attempt)
        if group is None or attempt in seen or not _bound_event_row(row,group["proof_data"],group["identity"],
            attempt,group["client"],group["qty"],group["side"]):return False
        seen.add(attempt)
    if seen!=set(attempts):return False
    cancel=g.cancel_proofs;local=g.local_no_send
    return not db.execute(sa.select(sa.or_(
        sa.exists(sa.select(1).select_from(cancel).where(cancel.c.attempt_id.in_(attempts))),
        sa.exists(sa.select(1).select_from(local).where(local.c.attempt_id.in_(attempts)))
    ))).scalar_one()


def _original_proof_data(runtime,row,identity,attempt,qty,side,account):
    """Verify the exact existing raw native proof/body within fresh joined rows."""
    g=runtime._gateway;buy=runtime._cash_gate
    r=_row(row,buy.reserved if side=="BUY" else g.reservations);j=_row(row,g.dispatch_journal)
    if (j["attempt_id"]!=attempt or j["action_key"]!=identity.action_key or j["writer_term"]!=r["writer_term"]
        or j["status"] not in _JOURNAL or not _hex64(j["token_digest"])
        or not isinstance(j["snapshot_id"],str) or not j["snapshot_id"] or j["kr_native_intent"] is not None):return False
    if side=="BUY":
        proof=r["native_tqqq_buy_proof"];refresh=_row(row,buy.cash_refreshes)
        if (identity.action!="TQQQ_INFINITE_BUY" or identity.action_instance!=identity.trade_date.isoformat()
            or r["infinite_trade_date"]!=identity.trade_date or r["epoch"]!=identity.trading_epoch_id
            or r["currency"]!="USD" or r["native_kr_order_required"] is not False or r["native_infinite_buy_proof"] is not None
            or not isinstance(proof,dict) or proof.get("kind")!="TQQQ_NATIVE_BUY_V1"
            or refresh["attempt_id"]!=attempt or refresh["market"]!="US" or refresh["account"]!=account
            or not _hex64(refresh["proof_digest"]) or not refresh["snapshot_id"] or not refresh["previous_snapshot_id"]):return False
        p=proof["data"]
        if (p["symbol"]!="TQQQ" or p["price_micros"]!=r["price_micros"] or p["fee_micros"]!=r["fee_micros"]
            or p["custody_snapshot_id"]!=j["snapshot_id"] or p["qty"]!=qty):return False
    else:
        stage=_row(row,g.tqqq_exit_proofs);proof=stage["payload"]
        if (identity.action!=ACTION or not isinstance(proof,dict) or stage["attempt_id"]!=attempt
            or stage["market"]!="US" or stage["account"]!=account or stage["epoch"]!=identity.trading_epoch_id
            or stage["cycle"]!=identity.lifecycle_id or stage["stage_group"]!=identity.action_instance
            or stage["proof_digest"]!=proof["digest"]):return False
        p=proof["data"]
        if (p["group"]!=identity.action_instance or p["stage"] not in INITIAL_STAGES|{"TP2"}
            or p["group"]!=("TP1" if p["stage"].startswith("TP1") else p["stage"])
            or p["qty"]!=qty or type(p["holding"]) is not int or p["holding"]<qty
            or p.get("retry_parent") is not None or p.get("partial_parent") is not None):return False
    if (len(_dump(p))>65_536 or proof["digest"]!=sha256(_dump(p).encode()).hexdigest() or p["identity"]!=_identity_dict(identity)
        or p["qty"]!=qty):return False
    return p


def risk_off_history_proven(db,runtime,physical):
    """Read the exact associated APPLIED receipts and economic evidence fresh.

    The calling lane/writer/cash/custody locks already exclude canonical
    economic writes. No source result is reused after this transaction.
    """
    g=runtime._gateway;buy=runtime._cash_gate;rr=g.receipts;a=g.actions;t=g.attempts
    b=buy.reserved;r=g.reservations;k=g.ack_bindings;j=g.dispatch_journal;f=buy.cash_refreshes;s=g.tqqq_exit_proofs
    account=physical["account"]
    owner=sa.and_(a.c.env=="practice",a.c.market=="US",a.c.account_id==account,a.c.strategy_owner=="TQQQ_INFINITE")
    anchor=sa.select(t.c.attempt_id).select_from(t.join(a,t.c.action_key==a.c.action_key)).where(owner)
    src=(rr.outerjoin(t,t.c.attempt_id==rr.c.attempt_id).outerjoin(a,a.c.action_key==t.c.action_key)
         .outerjoin(b,b.c.attempt_id==rr.c.attempt_id).outerjoin(r,r.c.attempt_id==rr.c.attempt_id)
         .outerjoin(k,k.c.attempt_id==rr.c.attempt_id).outerjoin(j,j.c.attempt_id==rr.c.attempt_id)
         .outerjoin(f,f.c.attempt_id==rr.c.attempt_id).outerjoin(s,s.c.attempt_id==rr.c.attempt_id))
    rows=db.execute(sa.select(rr,t,a,b,r,k,j,f,s).select_from(src).where(sa.or_(
        g._where(rr,physical),rr.c.attempt_id.in_(anchor))).limit(_MAX_RECEIPTS+1)).mappings().all()
    if len(rows)>_MAX_RECEIPTS:return False
    by_key={};attempt_keys={};alias_checks=[]
    try:
        for row in rows:
            rec=_row(row,rr);action=_row(row,a);attempt_row=_row(row,t);ack=_row(row,k)
            body=rec["body"]
            if (rec["state"]!="APPLIED" or rec["native_kr_book_proof"] is not None
                or any(rec[x]!=v for x,v in physical.items()) or not isinstance(body,dict)
                or set(body)!={"identity","symbol","attempt_id","observation"}
                or not _scalar_record(body["identity"],SemanticActionIdentity)
                or not _scalar_record(body["observation"],SettlementObservation)
                or type(body["symbol"]) is not str or type(body["attempt_id"]) is not str
                or len(body["attempt_id"])>4096 or _digest(body)!=rec["digest"]):return False
            i=dict(body["identity"]);i["trade_date"]=date.fromisoformat(i["trade_date"]);ident=SemanticActionIdentity(**i)
            q=dict(body["observation"]);q["broker_trade_date"]=date.fromisoformat(q["broker_trade_date"]);q["execution_price"]=Decimal(q["execution_price"])
            obs=SettlementObservation(**q);attempt=rec["attempt_id"];side=obs.side
            if (body!=buy_receipt_body(ident,"TQQQ",attempt,obs) or ident.env!="practice" or ident.market!="US"
                or ident.account_id!=account or ident.strategy_owner!="TQQQ_INFINITE"
                or obs.env!=ident.env or obs.market!=ident.market or obs.account_scope!=ident.account_id
                or obs.trading_epoch_id!=ident.trading_epoch_id or obs.strategy_owner!=ident.strategy_owner
                or obs.position_cycle_id!=ident.lifecycle_id or obs.broker_trade_date!=ident.trade_date
                or obs.currency!="USD" or obs.exchange!="NASD" or obs.evidence_type!="KIS_ORDER_CUMULATIVE_ACTUAL"
                or obs.execution_qty is not None or type(obs.requested_qty) is not int or type(obs.cumulative_qty) is not int
                or not 0<obs.cumulative_qty<=obs.requested_qty or obs.execution_price is None):return False
            expected_action=dict(env=ident.env,market=ident.market,account_id=ident.account_id,
                trading_epoch_id=ident.trading_epoch_id,strategy_owner=ident.strategy_owner,lifecycle_id=ident.lifecycle_id,
                action=ident.action,action_instance=ident.action_instance,trade_date=ident.trade_date,action_key=ident.action_key,
                action_state="SATISFIED",active_attempt_id=None,claim_conflicts=0,target_qty=obs.requested_qty,
                cumulative_filled_qty=obs.requested_qty,remaining_target_qty=0,filled_qty_before_attempt=0)
            if any(action[k]!=v for k,v in expected_action.items()):return False
            expected_attempt=dict(attempt_id=attempt,action_key=ident.action_key,client_order_key=obs.client_order_key,
                attempt_no=1,attempt_state="FILLED",authoritative=True,requested_qty=obs.requested_qty,cumulative_filled_qty=obs.requested_qty)
            if any(attempt_row[k]!=v for k,v in expected_attempt.items()):return False
            reservation=_row(row,b if side=="BUY" else r);wrong=_row(row,r if side=="BUY" else b)
            if (wrong["attempt_id"] is not None or any(reservation[x]!=v for x,v in physical.items())
                or reservation["attempt_id"]!=attempt or reservation["action_key"]!=ident.action_key
                or reservation["client_key"]!=obs.client_order_key or reservation["terminal"] is not True
                or reservation["native_economics_mode"] is not None
                or reservation["qty" if side=="BUY" else "requested"]!=obs.requested_qty
                or reservation["filled_qty" if side=="BUY" else "filled"]!=obs.requested_qty):return False
            if (ack["attempt_id"]!=attempt or ack["side"]!=side or ack["symbol"]!="TQQQ"
                or not receipt_ack_matches(ack,obs) or not ack["proof_digest"]):return False
            key=canonical_settlement_key(obs);eid=_evidence_id(obs)
            group=by_key.get(key)
            if group is None:
                if attempt in attempt_keys:return False
                data=_original_proof_data(runtime,row,ident,attempt,obs.requested_qty,side,account)
                if type(data) is not dict:return False
                group=dict(attempt=attempt,obs=[],ids={},reservation=reservation,side=side,
                    proof_data=data,identity=ident,client=obs.client_order_key,qty=obs.requested_qty)
                by_key[key]=group;attempt_keys[attempt]=key
                if len(original_ack_aliases(obs.market,obs.broker_order_no))>1:
                    alias_checks.append((attempt,dict(market="US",account=account,trade_date=ident.trade_date,
                        exchange=obs.exchange,broker_order_no=obs.broker_order_no)))
            if group["attempt"]!=attempt or (eid in group["ids"] and group["ids"][eid]!=obs):return False
            group["ids"][eid]=obs;group["obs"].append(obs)
        # All current physical receipt/action checks above still precede
        # complete link proof. Every link association is freshly read within
        # the same caller writer transaction, no results survive the call.
        if not _batched_original_links(db,runtime,list(by_key.values())):return False
        if alias_checks:
            peer=db.execute(sa.select(k).where(sa.or_(*(original_ack_filter(k,key) for _,key in alias_checks))).limit(_MAX_RECEIPTS+1)).mappings().all()
            if len(peer)>_MAX_RECEIPTS or any(row["attempt_id"]!=attempt and original_ack_matches(row,key)
                    for attempt,key in alias_checks for row in peer):return False

        # Complete associated durable economics, including orphan rows with
        # no matching receipt and wrong scoped columns under a retained key.
        def econ_rows(table):
            return db.execute(sa.select(table).where(sa.or_(sa.and_(table.c.env=="practice",table.c.market=="US",
                table.c.account_scope==account,table.c.strategy_owner=="TQQQ_INFINITE"),table.c.settlement_key.in_(tuple(by_key)))
                ).limit(_MAX_RECEIPTS+1)).mappings().all()
        apps=econ_rows(applications);evs=econ_rows(evidence)
        if len(apps)>_MAX_RECEIPTS or len(evs)>_MAX_RECEIPTS:return False
        amap={x["settlement_key"]:x for x in apps};emap={x["evidence_id"]:x for x in evs}
        if set(amap)!=set(by_key) or set(emap)!={eid for group in by_key.values() for eid in group["ids"]}:return False
        for key,group in by_key.items():
            scope=group["obs"][0];app=amap[key];res=group["reservation"];side=group["side"]
            totals={};full_ids=set()
            for eid,obs in group["ids"].items():
                e=emap[eid]
                if (canonical_settlement_key(obs)!=key or any(e[f]!=getattr(obs,f) for f in _SCOPE)
                    or e["settlement_key"]!=key or e["broker_order_no"]!=obs.broker_order_no
                    or e["evidence_type"]!=obs.evidence_type or e["evidence_digest"]!=obs.evidence_digest
                    or e["confirmed_cumulative_qty"]!=obs.cumulative_qty or e["execution_price"]!=obs.execution_price
                    or e["execution_qty"] is not None):return False
                amount=Decimal(obs.cumulative_qty)*obs.execution_price
                if obs.cumulative_qty in totals and totals[obs.cumulative_qty]!=amount:return False
                totals[obs.cumulative_qty]=amount
                if obs.cumulative_qty==obs.requested_qty:full_ids.add(eid)
            if not full_ids or app["last_evidence_id"] not in full_ids:return False
            requested=scope.requested_qty;gross=totals[requested]
            prevq=0;preva=Decimal(0)
            for qty,amount in sorted(totals.items()):
                if amount<=preva:return False
                if side=="BUY" and (amount-preva)*1_000_000>res["price_micros"]*(qty-prevq):return False
                prevq=qty;preva=amount
            if (any(app[f]!=getattr(scope,f) for f in _SCOPE) or app["requested_qty"]!=requested
                or app["applied_qty"]!=requested or app["priced_qty"]!=requested or app["applied_notional"]!=gross
                or app["price_status"]!="CONFIRMED" or app["settlement_status"]!="SETTLED"
                or (side=="BUY" and (gross*1_000_000!=res["filled_cost_micros"] or gross*1_000_000!=int(gross*1_000_000)))):return False
        return True
    except (SettlementConflict,ValueError,TypeError,KeyError,AttributeError,ArithmeticError,RecursionError):
        return False
