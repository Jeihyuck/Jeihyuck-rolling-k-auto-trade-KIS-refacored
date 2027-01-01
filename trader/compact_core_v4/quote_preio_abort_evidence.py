"""Opt-in isolated diagnostic only: an exact locally consumed KR permit
reached its explicit native quote deadline fence before fake transport.
No existing journal/claim/reservation state transition or authority.
"""
from dataclasses import dataclass
from datetime import datetime,timedelta
from hashlib import sha256
from zoneinfo import ZoneInfo
import sqlalchemy as sa

from .decision_payload import encode,event_identity,_dump
from .decision_events import ClockSource,Lane
from .kr_pb1_native_proposal import kr_proof_digest
from .durable_decision_inbox import IsolatedDurableDecisionInbox
from trader.execution_state import SemanticActionIdentity

KST=ZoneInfo("Asia/Seoul")
def _digest(v):return sha256(_dump(v).encode()).hexdigest()
def _hex(s):return type(s) is str and len(s)==64 and all(c in "0123456789abcdef" for c in s)
def _clock(now,scope):
    return isinstance(now,datetime) and now.tzinfo is not None and now.utcoffset() is not None and now.astimezone(KST).date()==scope.trading_date

@dataclass(frozen=True)
class QuoteAbortArm:
    gate: object
    owner: object
    event_id: str
    payload: str
    event_digest: str
    deadline: datetime
    sampled_at: datetime
    outcome_proof_digest: str
    native_intent_digest: str
    client: str
    qty: int

def _outcome(conn,fence,permit,client):
    o=fence._native_outcomes
    rows=conn.execute(sa.select(o).where(sa.or_(o.c.attempt_id==permit.attempt_id,
        o.c.action_key==permit.identity.action_key,o.c.client_key==client)).limit(2)).mappings().all()
    if len(rows)!=1:return None
    row=rows[0];p=row["native_kr_proof"]
    if (row["attempt_id"]!=permit.attempt_id or row["action_key"]!=permit.identity.action_key or row["client_key"]!=client
            or not isinstance(p,dict) or p.get("kind")!="KR_PB1_NATIVE_PROTECTION_V2"
            or p.get("symbol")!=permit.symbol or p.get("cycle")!=permit.identity.lifecycle_id
            or p.get("action_key")!=permit.identity.action_key or p.get("event_id")!=row["identity"]
            or p.get("event_digest")!=row["digest"] or p.get("qty")!=row["qty"]
            or p.get("quote_deadline") is None or datetime.fromisoformat(p["quote_deadline"])!=permit.kr_quote_deadline
            or not _hex(row["native_kr_proof_digest"]) or kr_proof_digest(p)!=row["native_kr_proof_digest"]):return None
    return row

def _event_row(conn,fence,permit,item,eid,payload,ed):
    ev=fence._native_events
    row=conn.execute(sa.select(ev).where(ev.c.identity==eid)).mappings().one_or_none()
    return (item.lane is Lane.PB1_PROTECTION and row is not None
        and row["identity"]==eid and row["lane_key"]==IsolatedDurableDecisionInbox.key(permit.scope,Lane.PB1_PROTECTION)
        and row["symbol"]==permit.symbol and row["state"]=="DONE" and row["token"] is None and row["term"] is None and row["no_order_reason"] is None
        and row["payload"]==payload and row["digest"]==ed)

def capture_arm(conn,fence,permit,t,linked,native_intent,now):
    """Exact linked body at successful arm; optional metadata, not a new gate."""
    try:
        if (permit.scope.market!="KR" or permit.identity.strategy_owner!="PB1" or permit.symbol=="122630"
                or permit.kr_quote_deadline is None or permit.kr_expected_custody is None or not _clock(now,permit.scope)
                or linked is None or not isinstance(native_intent,dict)):return None
        item,deadline=linked;e=item.event
        if (deadline!=permit.kr_quote_deadline or not _clock(deadline,permit.scope) or now>deadline
                or e.clock_source is not ClockSource.NATIVE_EXCHANGE or e.source_id!="KR_WS_SHARED"
                or e.scope!=permit.scope or e.symbol!=permit.symbol or item.quote is None
                or e.source_at>now or e.observed_at>now):return None
        payload,ed=encode(item);eid=event_identity(item)
        if not _event_row(conn,fence,permit,item,eid,payload,ed):return None
        client=t["client_order_key"];qty=t["requested_qty"]
        row=_outcome(conn,fence,permit,client)
        if (row is None or row["identity"]!=eid or row["digest"]!=ed or row["qty"]!=qty):return None
        native=fence._native;age=deadline-min(e.source_at,e.observed_at)
        if not timedelta(0)<age<=timedelta(seconds=30):return None
        # Same existing fence/gate lock hierarchy, no external clocks or DB
        # operations under this guard; only exact arm-time local observation.
        with native._guard:
            if native._bound is None:return None
            gate,owner=native._bound
            if (owner.scope!=permit.scope or owner.generation!=e.generation or owner.source_id!=e.source_id
                    or not gate.is_event_current(owner,e)):return None
            current=gate.read(permit.scope,permit.symbol,now=now,max_source_age=age,max_observed_age=age,
                require_two_sided=False,require_exchange_clock=True)
            if current!=item.quote:return None
        return QuoteAbortArm(gate,owner,eid,payload,ed,deadline,now,row["native_kr_proof_digest"],_digest(native_intent),client,qty)
    except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):
        return None

def record_expired(conn,fence,permit,t,custody,j,now):
    """Only called by exact issued-permit dispatch, before any fake request.
    The root transaction retains existing writer/custody/claim/journal locks.
    A diagnostic row never changes POSSIBLE_SEND or any action/quantity.
    """
    try:
        arm=permit.quote_abort_arm;g=fence.g;ident=permit.identity;scope=permit.scope
        if (not isinstance(arm,QuoteAbortArm) or not _clock(now,scope) or now<=arm.deadline or now<arm.sampled_at
                or permit.kr_quote_deadline!=arm.deadline or scope.market!="KR" or ident.strategy_owner!="PB1"
                or ident.env!="practice" or ident.market!="KR" or ident.account_id!=sha256(scope.account.encode()).hexdigest()
                or ident.trading_epoch_id!=scope.epoch or ident.trade_date!=scope.trading_date or not ident.action.startswith("SELL:")
                or permit.symbol=="122630" or t["attempt_id"]!=permit.attempt_id or t["action_key"]!=ident.action_key
                or t["attempt_state"]!="UNRESOLVED" or t["attempt_no"]!=1 or t["authoritative"] is not False
                or t["cumulative_filled_qty"] is not None or t["client_order_key"]!=arm.client or t["requested_qty"]!=arm.qty
                or custody["uncertain"] is not False or custody["snapshot_id"]!=permit.snapshot_id
                or (custody["holding"],custody["orderable"])!=permit.kr_expected_custody
                or j["attempt_id"]!=permit.attempt_id or j["action_key"]!=ident.action_key or j["writer_term"]!=permit.writer_term
                or j["snapshot_id"]!=permit.snapshot_id or j["status"]!="POSSIBLE_SEND"
                or j["token_digest"]!=sha256(permit.token.encode()).hexdigest() or not _hex(j["token_digest"])
                or not isinstance(j["kr_native_intent"],dict) or _digest(j["kr_native_intent"])!=arm.native_intent_digest):return False
        # Same exact captured linked event body and deadline, never a
        # changed/rehashed native original proof or replacement quote.
        linked=fence._native.linked_item(conn,fence._native_outcomes,fence._native_events,
            identity=ident,attempt_id=permit.attempt_id,symbol=permit.symbol)
        if linked is None:return False
        item,deadline=linked;e=item.event
        if (deadline!=arm.deadline or event_identity(item)!=arm.event_id or encode(item)!=(arm.payload,arm.event_digest)
                or not _event_row(conn,fence,permit,item,arm.event_id,arm.payload,arm.event_digest)):return False
        row=_outcome(conn,fence,permit,arm.client)
        if row is None or row["identity"]!=arm.event_id or row["digest"]!=arm.event_digest or row["qty"]!=arm.qty or row["native_kr_proof_digest"]!=arm.outcome_proof_digest:return False
        a=g.actions;ta=g.attempts;r=g.reservations;account=ident.account_id;attempt=permit.attempt_id;key=ident.action_key;client=arm.client
        actual=conn.execute(sa.select(a).where(a.c.action_key==key)).mappings().one_or_none()
        expected=dict(env=ident.env,account_id=account,market="KR",trading_epoch_id=scope.epoch,strategy_owner="PB1",
            lifecycle_id=ident.lifecycle_id,action=ident.action,action_instance=ident.action_instance,trade_date=scope.trading_date,
            target_qty=arm.qty,cumulative_filled_qty=None,remaining_target_qty=None,filled_qty_before_attempt=0,
            active_attempt_id=attempt,action_state="UNCERTAIN",claim_conflicts=0)
        if actual is None or any(actual[k]!=v for k,v in expected.items()):return False
        rr=conn.execute(sa.select(r).where(r.c.attempt_id==attempt)).mappings().one_or_none()
        expected_r=dict(attempt_id=attempt,market="KR",account=account,symbol=permit.symbol,action_key=key,
            writer_term=permit.writer_term,client_key=client,requested=arm.qty,filled=0,terminal=False,native_economics_mode=None)
        if rr is None or any(rr[k]!=v for k,v in expected_r.items()):return False
        binding=conn.execute(sa.select(g.binding.c.owner,g.binding.c.lifecycle).where(
            g.binding.c.market=="KR",g.binding.c.account==account,g.binding.c.epoch==scope.epoch,g.binding.c.symbol==permit.symbol).limit(2)).all()
        if binding!=[("PB1",ident.lifecycle_id)]:return False
        if conn.execute(sa.select(ta.c.attempt_id).where(ta.c.action_key==key).limit(2)).scalars().all()!=[attempt]:return False
        if conn.execute(sa.select(ta.c.attempt_id).select_from(ta.join(a,a.c.action_key==ta.c.action_key)).where(
            ta.c.attempt_id!=attempt,ta.c.client_order_key==client,a.c.env=="practice",a.c.market=="KR",a.c.account_id==account).limit(1)).first():return False
        def exists(tab,pred):return sa.exists(sa.select(sa.literal(1)).select_from(tab).where(pred))
        def client_scope(tab):return sa.and_(tab.c.market=="KR",tab.c.account==account,tab.c.client_key==client)
        conflicts=[exists(r,sa.and_(r.c.attempt_id!=attempt,sa.or_(r.c.action_key==key,client_scope(r)))),
            exists(g.dispatch_journal,sa.and_(g.dispatch_journal.c.attempt_id!=attempt,sa.or_(g.dispatch_journal.c.action_key==key,g.dispatch_journal.c.token_digest==j["token_digest"]))),
            exists(g.ack_bindings,sa.or_(g.ack_bindings.c.attempt_id==attempt,client_scope(g.ack_bindings))),
            exists(g.cancel_proofs,g.cancel_proofs.c.attempt_id==attempt),
            exists(g.tqqq_cancel_proofs,g.tqqq_cancel_proofs.c.attempt_id==attempt),
            exists(g.local_no_send,sa.or_(g.local_no_send.c.attempt_id==attempt,g.local_no_send.c.action_key==key,client_scope(g.local_no_send)))]
        rec=g.receipts;si=rec.c.body["identity"]
        # Contradiction-only prefilter: canonical .strip() equality necessarily
        # contains the exact normalized account/epoch/lifecycle substring.
        # Do not approximate Python enum normalization in SQL, nor filter by
        # trade_date: the actual SemanticActionIdentity key omits it.
        # Overcap or malformed same-root body cannot prove absence.
        possible=conn.execute(sa.select(rec.c.body).where(
            si["account_id"].as_string().contains(account.strip(),autoescape=True),
            si["trading_epoch_id"].as_string().contains(scope.epoch.strip(),autoescape=True),
            si["lifecycle_id"].as_string().contains(ident.lifecycle_id.strip(),autoescape=True)).limit(129)).scalars().all()
        if len(possible)>128:return False
        for raw in possible:
            body_identity=raw["identity"]
            body_key=SemanticActionIdentity(**{k:body_identity[k] for k in (
                "env","market","account_id","trading_epoch_id","strategy_owner","lifecycle_id","action")},
                action_instance=body_identity.get("action_instance")).action_key
            if body_key==key:return False
        conflicts.append(exists(rec,sa.or_(rec.c.attempt_id==attempt,rec.c.body["attempt_id"].as_string()==attempt,
            sa.and_(rec.c.market=="KR",rec.c.account==account,rec.c.body["observation"]["client_order_key"].as_string()==client),
            sa.and_(rec.c.body["identity"]["market"].as_string()=="KR",rec.c.body["identity"]["account_id"].as_string()==account,rec.c.body["observation"]["client_order_key"].as_string()==client))))
        buy=g.metadata.tables.get("cc_v4_iso_buy_cash_reservation")
        bo=fence._native_events.metadata.tables.get("cc_v4_iso_buy_advisory")
        if buy is None or bo is None:return False
        conflicts.extend([exists(buy,sa.or_(buy.c.attempt_id==attempt,buy.c.action_key==key,client_scope(buy))),
            exists(bo,sa.or_(bo.c.attempt_id==attempt,bo.c.action_key==key,bo.c.identity==arm.event_id,bo.c.client_key==client))])
        from trader.settlement.schema import applications,evidence
        for tab in (applications,evidence):
            conflicts.append(exists(tab,sa.and_(tab.c.env=="practice",tab.c.market=="KR",tab.c.account_scope==account,tab.c.client_order_key==client)))
        proof=g.quote_abort_witnesses
        conflicts.append(exists(proof,proof.c.attempt_id==attempt))
        if conn.execute(sa.select(sa.or_(*conflicts))).scalar_one():return False
        # Final sample of *local* original owner and accepted event. No gate
        # lock spans SQL; do not assert physical/durable native owner retirement.
        final_now=fence._session.clock()
        if (not _clock(final_now,scope) or final_now<now or not fence._session.window.allows(scope,Lane.PB1_PROTECTION,final_now)):return False
        native=fence._native
        with native._guard:
            if (native._bound is None or native._bound[0] is not arm.gate or native._bound[1]!=arm.owner
                    or not arm.gate.is_event_current(arm.owner,e)):return False
        body=dict(version="ISOLATED_KR_LOCAL_QUOTE_DEADLINE_V1",diagnostic_only=True,transport_invoked=False,
            order_authority=False,original_journal_status="POSSIBLE_SEND",reason="FINAL_KR_QUOTE_FENCED",
            market=scope.market,account=account,epoch=scope.epoch,trade_date=scope.trading_date.isoformat(),symbol=permit.symbol,
            attempt_id=attempt,action_key=key,client_key=client,qty=arm.qty,writer_term=permit.writer_term,snapshot_id=permit.snapshot_id,
            token_digest=j["token_digest"],event_id=arm.event_id,event_digest=arm.event_digest,event_payload=arm.payload,
            native_kr_proof_digest=arm.outcome_proof_digest,native_intent_digest=arm.native_intent_digest,
            deadline=arm.deadline.isoformat(),arm_sample=arm.sampled_at.isoformat(),expiry_sample=now.isoformat(),final_sample=final_now.isoformat(),
            owner_id=arm.owner.owner_id,owner_generation=arm.owner.generation,owner_term=arm.owner.term,
            local_owner_sample_only=True)
    except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):
        return False
    # Exact locked journal CAS; no UPDATE of any original record.
    jt=g.dispatch_journal
    insert=proof.insert().from_select(["attempt_id","body","digest"],sa.select(jt.c.attempt_id,
        sa.literal(body,type_=sa.JSON),sa.literal(_digest(body))).where(
        jt.c.attempt_id==attempt,jt.c.status=="POSSIBLE_SEND",jt.c.action_key==key,jt.c.writer_term==permit.writer_term,
        jt.c.snapshot_id==permit.snapshot_id,jt.c.token_digest==j["token_digest"]))
    result=conn.execute(insert)
    if result.rowcount!=1:raise RuntimeError("isolated diagnostic quote abort journal changed")
    return True
