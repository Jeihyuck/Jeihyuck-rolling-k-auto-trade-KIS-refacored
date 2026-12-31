"""Exact isolated US PB1 old physical generation advisory retirement.

Only a currently owned, fresh native successor and a previously registered
different generation can retire an exact advisory. No order, cash, custody,
claim, stage or economic proof is changed. Unknown/linked history remains fenced; the one exact settled native BUY
history is shared with roster admission. No waiting or gathering on the normal quote path.
"""
from datetime import date,datetime,timedelta
from decimal import Decimal
from hashlib import sha256
from time import monotonic
from types import SimpleNamespace
import sqlalchemy as sa

from .decision_events import ClockSource,EventKind,Lane
from .decision_payload import encode,event_identity
from .durable_decision_inbox import DurableDecisionClaim
from .balance_custody_evidence import account_balance_current,account_source_digest
from .recovery_sources import CustodyRow,balance_rows_digest
from trader.settlement.schema import applications,evidence
from trader.settlement.core import SettlementObservation,SettlementConflict,canonical_settlement_key,_evidence_id
from trader.execution_state import SemanticActionIdentity
from .settlement_inbox import _digest
from .original_ack_identity import original_ack_aliases
from .us_prepared_roster import verify_settled_buy_lineage,_RosterUnproven

REASON="US_PB1_NATIVE_GENERATION_RETIRED_NOT_EVALUATED"
MAX_READY=4
CRITICAL_BUDGET=.100


class _RetirementUnproven(Exception):
    pass


def _require(value):
    if not value:raise _RetirementUnproven()


def _fresh_successor(bridge,symbol):
    """Current local native source snapshot, not global atomicity."""
    rt=bridge._runtime;s=bridge._supervisor
    if symbol not in rt._workset.pb1_holdings or symbol=="TQQQ":return None
    started=monotonic()
    now=rt._protection_gate.clock()
    if not isinstance(now,datetime) or now.tzinfo is None or now.utcoffset() is None:return None
    if not rt._protection_gate.window.allows(rt._scope,Lane.PB1_PROTECTION,now):return None
    quote=s.gate.read(rt._scope,symbol,now=now,max_source_age=timedelta(seconds=5),
        max_observed_age=timedelta(seconds=5),require_two_sided=True)
    if quote is None:return None
    event=quote.event
    if (event.scope!=rt._scope or event.symbol!=symbol or event.kind is not EventKind.QUOTE
            or event.source_id!="US_WS_COLLECTOR" or event.generation!=s.owner.generation
            or event.clock_source is not ClockSource.NATIVE_EXCHANGE or not quote.has_two_sided_quote
            or not bridge._current(event) or not rt._native_quote_fence.current(event)):
        return None
    effective=now+timedelta(seconds=max(0.,monotonic()-started))
    if (not rt._protection_gate.window.allows(rt._scope,Lane.PB1_PROTECTION,effective)
            or not event.source_at<=event.observed_at<=effective
            or effective-event.source_at>timedelta(seconds=5)
            or effective-event.observed_at>timedelta(seconds=5)):
        return None
    return quote,effective


def _old_fenced(bridge,event,successor):
    s=bridge._supervisor
    if event.generation!=s.owner.generation:
        return not bridge._current(event) and event.generation!=successor.event.generation
    # Same-physical-session subscription re-ACK can establish a new exact
    # sequence floor. A mere false current() without that proof is unknown.
    gate=s.gate;scope=s.owner.scope
    with gate._lock:
        floor=gate._sequence_floor.get(scope,{}).get(event.symbol)
        return (gate._active.get(scope)==s.owner and event.symbol in gate._acks.get(scope,{})
            and event.symbol not in gate._awaiting_trade.get(scope,set())
            and type(floor) is int and event.sequence<floor<=successor.event.sequence
            and not gate.is_event_current(s.owner,event)
            and gate.is_event_current(s.owner,successor.event))


def _locked_owner(db,bridge):
    s=bridge._supervisor;reg=s.registry;scope=s.owner.scope
    token=reg.token(s.owner);key=reg.key(scope);cred=s.credential_fingerprint
    # Same credential -> owner ordering as native registry acquire/retire.
    credential=db.execute(sa.select(reg.credentials.c.token).where(
        reg.credentials.c.fingerprint==cred).with_for_update(read=True,nowait=True)).scalar_one_or_none()
    row=db.execute(sa.select(reg.owners).where(reg.owners.c.key==key).with_for_update(read=True,nowait=True)).mappings().one_or_none()
    return credential==token and row is not None and row["active"] is True and row["term"]==s.owner.term and row["token"]==token and row["credential_fingerprint"]==cred


def _custody_cycle(db,rt,symbol,account):
    g=rt._gateway;scope=rt._scope;physical={**account,"symbol":symbol}
    row=db.execute(sa.select(g.custody).where(g._where(g.custody,physical)).with_for_update(nowait=True)).mappings().one_or_none()
    binding=db.execute(sa.select(g.binding.c.owner,g.binding.c.lifecycle).where(g._where(g.binding,{**physical,"epoch":scope.epoch}))).all()
    _require(row is not None and row["uncertain"] is False and row["holding"]>0
        and row["holding"]==row["orderable"] and len(binding)==1 and binding[0].owner=="US_STANDARD"
        and isinstance(binding[0].lifecycle,str) and bool(binding[0].lifecycle)
        and isinstance(row["snapshot_id"],str) and row["snapshot_id"].startswith("account-balance-"))
    life=binding[0].lifecycle
    proof=row["account_source_proof"]
    _require(isinstance(proof,dict) and all(type(proof.get(k)) is int for k in ("term","revision","holding","orderable"))
        and account_balance_current(row,scope,SimpleNamespace(strategy_owner="US_STANDARD",lifecycle_id=life),
                                    rt._writer_term,rt._protection_gate.clock))
    source=db.execute(sa.select(g.balance_poll_state).where(g._where(g.balance_poll_state,account))).mappings().one_or_none()
    _require(source is not None and source["failures"]==0 and source["next_ms"]==0 and all(source.get(k) is None for k in
        ("active_token","lease_until_ms","physical_token","physical_epoch","physical_term","physical_kind","physical_process_owner")))
    roster=source["verified_roster"]
    _require(isinstance(roster,dict) and set(roster)=={"observed","rows_sha256","rows"} and isinstance(roster["rows"],list)
        and all(isinstance(x,list) and len(x)==3 and isinstance(x[0],str) and x[0]
            and type(x[1]) is int and type(x[2]) is int and 0<=x[2]<=x[1]<=2**31-1 for x in roster["rows"]))
    native=tuple(CustodyRow(*x) for x in roster["rows"])
    _require(len({x.symbol for x in native})==len(native) and balance_rows_digest(native)==roster["rows_sha256"]
        and roster["observed"]==proof["observed"] and roster["rows_sha256"]==proof["rows_sha256"]
        and source["verified_token"]==proof["source_token"] and source["verified_source_digest"]==proof["source_digest"]
        and account_source_digest(scope,rt._writer_term,proof["source_token"],proof["observed"],proof["rows_sha256"])==proof["source_digest"]
        and [(x.holding,x.orderable) for x in native if x.symbol==symbol]==[(row["holding"],row["orderable"])])
    return life,row


def _foreign_outcome_bound(db,rt,row,event,side):
    """An unrelated client-key collision is not evidence of current debt.

    The other account must be established by the exact event, semantic
    action, attempt, physical reservation and possible-send journal, not by
    a self-consistent foreign-looking event alone. Never touch these rows.
    """
    from .decision_payload import decode
    g=rt._gateway;actual=rt._scope
    item=decode(event["payload"],event["digest"]);scope=item.event.scope
    lane=Lane.ENTRY if side=="BUY" else Lane.PB1_PROTECTION
    kind=EventKind.MINUTE_COMPLETED if side=="BUY" else EventKind.QUOTE
    if not (scope.market=="US" and scope.account!=actual.account and item.lane is lane and item.event.kind is kind
            and event_identity(item)==row["identity"] and event["symbol"]==item.event.symbol
            and event["lane_key"]==rt._inbox.key(scope,lane) and event["digest"]==row["digest"]
            and event["state"]=="DONE" and event["token"] is None and event["term"] is None):
        return False
    account=sha256(scope.account.encode()).hexdigest()
    action=db.execute(sa.select(g.actions).where(g.actions.c.action_key==row["action_key"])).mappings().one_or_none()
    attempt=db.execute(sa.select(g.attempts).where(g.attempts.c.attempt_id==row["attempt_id"])).mappings().one_or_none()
    table=rt._cash_gate.reserved if side=="BUY" else g.reservations
    reserve=db.execute(sa.select(table).where(table.c.attempt_id==row["attempt_id"])).mappings().one_or_none()
    journal=db.execute(sa.select(g.dispatch_journal).where(g.dispatch_journal.c.attempt_id==row["attempt_id"])).mappings().one_or_none()
    if action is None or attempt is None or reserve is None or journal is None:return False
    if not (action["env"]=="practice" and action["market"]=="US" and action["account_id"]==account
            and action["trading_epoch_id"]==scope.epoch and action["trade_date"]==scope.trading_date
            and action["strategy_owner"]=="US_STANDARD" and isinstance(action["lifecycle_id"],str) and action["lifecycle_id"]
            and (action["action"]=="ENTRY" if side=="BUY" else isinstance(action["action"],str) and action["action"].startswith("SELL:"))):
        return False
    ident=SemanticActionIdentity(action["env"],account,action["market"],scope.epoch,action["strategy_owner"],
        action["lifecycle_id"],action["action"],scope.trading_date,action_instance=action["action_instance"])
    qty=reserve["qty"] if side=="BUY" else reserve["requested"]
    if not (ident.action_key==row["action_key"]==attempt["action_key"]==reserve["action_key"]==journal["action_key"]
            and attempt["client_order_key"]==row["client_key"]==reserve["client_key"]
            and type(qty) is int and qty>0 and qty==attempt["requested_qty"]==row["qty"]
            and (reserve["market"],reserve["account"],reserve["symbol"])==("US",account,item.event.symbol)
            and (side!="BUY" or reserve["epoch"]==scope.epoch and reserve["currency"]==row["currency"]=="USD"
                and reserve["price_micros"]==row["price_micros"] and reserve["fee_micros"]==row["fee_micros"])
            and type(reserve["writer_term"]) is int and reserve["writer_term"]==journal["writer_term"]
            and journal["status"] in ("POSSIBLE_SEND","FAKE_ACK_LOST","FAKE_ACK_OBSERVED")):
        return False
    bound=db.execute(sa.select(g.binding.c.symbol).where(g._where(g.binding,
        dict(market="US",account=account,epoch=scope.epoch,owner=action["strategy_owner"],lifecycle=action["lifecycle_id"])))).all()
    return bound==[(item.event.symbol,)]


def _exact_single_settled_buy(db,rt,symbol,account,life,qty,bindings,reserves,acks,receipts,actions,apps,evs,markers):
    """Narrow proof: one unchanged current ordinary full native BUY only.

    Reuse the exact #853 admission lineage and verify every retained
    receipt/economic row, not just the latest. Multiple/foreign cycles,
    other actions, partial cash, SELLs, cancellation or orphan stays
    unproven. This historical proof never grants new custody or authority.
    """
    g=rt._gateway;scope=rt._scope;physical={**account,"symbol":symbol}
    _require(len(bindings)==len(reserves)==len(acks)==len(actions)==len(apps)==len(markers)==1
        and bindings[0]["epoch"]==scope.epoch and bindings[0]["owner"]=="US_STANDARD"
        and bindings[0]["lifecycle"]==life)
    reserve=reserves[0];ack=acks[0];action=actions[0];attempt_id=reserve["attempt_id"]
    ident=SemanticActionIdentity("practice",account["account"],"US",scope.epoch,
        "US_STANDARD",life,"ENTRY",scope.trading_date)
    _require(type(qty) is int and qty>0 and reserve["qty"]==qty and reserve["filled_qty"]==qty
        and reserve["terminal"] is True and reserve["action_key"]==ident.action_key
        and action["action_key"]==ident.action_key and ack["attempt_id"]==attempt_id)
    attempts=db.execute(sa.select(g.attempts).where(g.attempts.c.action_key==ident.action_key)).mappings().all()
    _require(len(attempts)==1 and attempts[0]["attempt_id"]==attempt_id)
    _require(db.execute(sa.select(g.cancel_proofs.c.attempt_id).where(
        g.cancel_proofs.c.attempt_id==attempt_id).limit(1)).first() is None)
    # Exactly one original BUY outcome and its durable native completed
    # minute advisory. A deleted/corrupt event or cross-action orphan is
    # not a known history even if the economic marker still exists.
    out=rt._buy.outcomes;events=rt._inbox.events
    linked=db.execute(sa.select(out).where(sa.or_(out.c.action_key==ident.action_key,
        out.c.attempt_id==attempt_id,out.c.client_key==reserve["client_key"])).limit(17)).mappings().all()
    _require(1<=len(linked)<=16)
    ours=[]
    for row in linked:
        event=db.execute(sa.select(events).where(events.c.identity==row["identity"])).mappings().one_or_none()
        _require(event is not None)
        if (row["action_key"],row["attempt_id"])==(ident.action_key,attempt_id):
            ours.append((row,event));continue
        _require(row["action_key"]!=ident.action_key and row["attempt_id"]!=attempt_id
            and row["client_key"]==reserve["client_key"] and _foreign_outcome_bound(db,rt,row,event,"BUY"))
    _require(len(ours)==1)
    row,event=ours[0]
    sell=rt._sell.outcomes
    related=db.execute(sa.select(sell).where(sa.or_(sell.c.action_key==ident.action_key,
        sell.c.attempt_id==attempt_id,sell.c.client_key==reserve["client_key"])).limit(17)).mappings().all()
    _require(len(related)<=16)
    for other in related:
        _require(other["action_key"]!=ident.action_key and other["attempt_id"]!=attempt_id
            and other["client_key"]==reserve["client_key"])
        foreign=db.execute(sa.select(events).where(events.c.identity==other["identity"])).mappings().one_or_none()
        _require(foreign is not None and _foreign_outcome_bound(db,rt,other,foreign,"SELL"))
    item=rt._inbox._verified_row(event,scope,Lane.ENTRY)
    _require(event["lane_key"]==rt._inbox.key(scope,Lane.ENTRY) and event["state"]=="DONE"
        and event["token"] is None and event["term"] is None and event["digest"]==row["digest"]
        and item.event.symbol==symbol and item.event.kind is EventKind.MINUTE_COMPLETED
        and row["client_key"]==reserve["client_key"] and row["currency"]==reserve["currency"]
        and row["qty"]==reserve["qty"] and row["price_micros"]==reserve["price_micros"]
        and row["fee_micros"]==reserve["fee_micros"])
    slot=rt._cash_gate.slot_claims
    slot_row=db.execute(sa.select(slot).where(slot.c.attempt_id==attempt_id)).mappings().one_or_none()
    if slot_row is not None:
        _require(slot_row["market"]=="US" and slot_row["account"]==account["account"] and slot_row["epoch"]==scope.epoch
            and isinstance(slot_row["digest"],str) and len(slot_row["digest"])==64
            and ((slot_row["cluster"] is None and slot_row["notional_micros"] is None)
                 or (isinstance(slot_row["cluster"],str) and bool(slot_row["cluster"])
                     and type(slot_row["notional_micros"]) is int
                     and slot_row["notional_micros"]==qty*reserve["price_micros"])))
    _require(markers[0]["attempt_id"]==attempt_id)
    digest=markers[0]["receipt_digest"]
    _require(isinstance(digest,str) and len(digest)==64)
    _,_,_,_,full,app,_=verify_settled_buy_lineage(db,rt,identity=ident,symbol=symbol,attempt_id=attempt_id,
        client_key=reserve["client_key"],receipt_digest=digest,expected_qty=qty,term=rt._writer_term,require_native=True)
    # Every actual historical partial/full receipt has exactly one matching
    # economic evidence row. A coherent orphan or unpriced application never
    # gets inferred as harmless merely from terminal action status.
    _require(1<=len(receipts)<=16 and len(evs)==len(receipts) and apps[0]["settlement_key"]==app["settlement_key"])
    # Unknown same-client economic lineage in any other physical cycle is
    # still unresolved. A valid current marker cannot hide it.
    for t,known,key in ((applications,apps,"settlement_key"),(evidence,evs,"evidence_id")):
        actual=set(db.execute(sa.select(t.c[key]).where(t.c.market=="US",
            t.c.account_scope==account["account"],t.c.client_order_key==reserve["client_key"]).limit(17)).scalars())
        _require(actual=={x[key] for x in known})
    by_evidence={e["evidence_id"]:e for e in evs}
    _require(len(by_evidence)==len(evs))
    aliases=original_ack_aliases("US",ack["broker_order_no"])
    fields=("env","market","account_scope","trading_epoch_id","strategy_owner","position_cycle_id",
        "client_order_key","broker_trade_date","exchange","side","currency","evidence_type","execution_qty")
    seen=set()
    for row in receipts:
        _require(row["attempt_id"]==attempt_id and row["state"]=="APPLIED" and _digest(row["body"])==row["digest"])
        body=row["body"];raw_identity=dict(body["identity"]);raw_identity["trade_date"]=date.fromisoformat(raw_identity["trade_date"])
        raw=dict(body["observation"]);raw["broker_trade_date"]=date.fromisoformat(raw["broker_trade_date"]);raw["execution_price"]=Decimal(raw["execution_price"])
        obs=SettlementObservation(**raw)
        _require(SemanticActionIdentity(**raw_identity)==ident and body["symbol"]==symbol and body["attempt_id"]==attempt_id
            and obs.side=="BUY" and obs.requested_qty==qty and type(obs.requested_qty) is int
            and type(obs.cumulative_qty) is int and 0<obs.cumulative_qty<=qty and obs.broker_order_no in aliases
            and obs.execution_price.is_finite() and obs.execution_price>0
            and canonical_settlement_key(obs)==app["settlement_key"]
            and all(getattr(obs,k)==getattr(full,k) for k in fields))
        eid=_evidence_id(obs);e=by_evidence.get(eid)
        _require(e is not None and eid not in seen and e["settlement_key"]==app["settlement_key"]
            and e["evidence_digest"]==obs.evidence_digest and e["broker_order_no"] in aliases
            and e["execution_price"]==obs.execution_price and e["confirmed_cumulative_qty"]==obs.cumulative_qty
            and all(e[k]==getattr(obs,k) for k in fields))
        seen.add(eid)
    return seen==set(by_evidence)


def _no_economic_link(db,rt,symbol,account,life,qty,ids,*,allow_settled_history=True):
    """Exact absent event link; all physical history must be absent or proven."""
    g=rt._gateway;physical={**account,"symbol":symbol}
    # Full lineage recovery still keeps the original explicit table checks.
    # The absence-only path queries both tables directly inside the existing
    # caller savepoint; a missing table is an unproved DB result, never absent.
    if allow_settled_history:
        for t in (applications,evidence):
            if not sa.inspect(db).has_table(t.name):return False
    def exists(t,*conditions):
        return sa.exists(sa.select(sa.literal(1)).select_from(t).where(*conditions))
    checks=[exists(rt._sell.outcomes,rt._sell.outcomes.c.identity.in_(ids)),
        exists(rt._buy.outcomes,rt._buy.outcomes.c.identity.in_(ids)),
        exists(g.reservations,g._where(g.reservations,physical)),
        exists(g.local_no_send,g._where(g.local_no_send,physical)),
        exists(g.dispatch_journal,~exists(g.attempts,g.attempts.c.attempt_id==g.dispatch_journal.c.attempt_id)),
        exists(g.attempts,~exists(g.actions,g.actions.c.action_key==g.attempts.c.action_key)),
        exists(g.cancel_proofs,g._where(g.cancel_proofs,account),~exists(g.attempts,g.attempts.c.attempt_id==g.cancel_proofs.c.attempt_id))]
    # Account-scoped journals/slots without their exact BUY reservation
    # cannot be assigned to another symbol by guessing.
    cash=rt._cash_gate;reserve_table=cash.reserved
    for table in (cash.cash_refreshes,cash.slot_claims):
        checks.append(exists(table,g._where(table,account),~exists(reserve_table,
            reserve_table.c.attempt_id==table.c.attempt_id,reserve_table.c.market==table.c.market,
            reserve_table.c.account==table.c.account)))
    if not allow_settled_history:
        # For untouched rows we cannot accept *any* history. All original
        # absence predicates and binding cardinality/geometry can be read
        # in one MVCC statement under the same exact writer/lane/owner
        # transaction. No historical row becomes a positive proof, and no
        # result or source is cached across transactions.
        binding=g.binding
        bound=g._where(binding,physical)
        lives=sa.select(binding.c.lifecycle).where(bound)
        limited=lives.limit(17).subquery()
        binding_count=sa.select(sa.func.count()).select_from(limited).scalar_subquery()
        invalid=[binding.c.lifecycle.is_(None),binding.c.lifecycle==""]
        if db.dialect.name=="sqlite":
            invalid.append(sa.func.typeof(binding.c.lifecycle)!="text")
        ev=rt._inbox.events
        entry,protect=(rt._inbox.key(rt._scope,lane) for lane in (Lane.ENTRY,Lane.PB1_PROTECTION))
        checks.extend([
            ~binding_count.between(1,16),
            exists(binding,bound,sa.or_(*invalid)),
            exists(g.actions,g.actions.c.market=="US",g.actions.c.account_id==account["account"],g.actions.c.lifecycle_id.in_(lives)),
            exists(applications,applications.c.market=="US",applications.c.account_scope==account["account"],applications.c.position_cycle_id.in_(lives)),
            exists(evidence,evidence.c.market=="US",evidence.c.account_scope==account["account"],evidence.c.position_cycle_id.in_(lives)),
            exists(reserve_table,g._where(reserve_table,physical)),
            exists(g.ack_bindings,g._where(g.ack_bindings,physical)),
            exists(g.receipts,g._where(g.receipts,physical)),
            exists(cash.native_us_terminal_cash,g._where(cash.native_us_terminal_cash,physical)),
        ])
        for out,lane in ((rt._buy.outcomes,entry),(rt._sell.outcomes,protect)):
            checks.append(sa.exists(sa.select(sa.literal(1)).select_from(out.join(ev,out.c.identity==ev.c.identity))
                .where(ev.c.lane_key==lane,ev.c.symbol==symbol)))
        return not any(db.execute(sa.select(*checks)).one())
    if any(db.execute(sa.select(*checks)).one()):return False
    # Preserve old/foreign physical cycle debt, including an action lacking
    # any reservation or receipt. Scope binding is not inferred from status.
    bindings=db.execute(sa.select(g.binding).where(g._where(g.binding,physical)).limit(17)).mappings().all()
    _require(1<=len(bindings)<=16 and all(isinstance(r["lifecycle"],str) and r["lifecycle"] for r in bindings))
    lives={r["lifecycle"] for r in bindings}
    actions=db.execute(sa.select(g.actions).where(g.actions.c.market=="US",
        g.actions.c.account_id==account["account"],g.actions.c.lifecycle_id.in_(lives)).limit(17)).mappings().all()
    apps=db.execute(sa.select(applications).where(applications.c.market=="US",
        applications.c.account_scope==account["account"],applications.c.position_cycle_id.in_(lives)).limit(17)).mappings().all()
    evs=db.execute(sa.select(evidence).where(evidence.c.market=="US",
        evidence.c.account_scope==account["account"],evidence.c.position_cycle_id.in_(lives)).limit(17)).mappings().all()
    reserves=db.execute(sa.select(rt._cash_gate.reserved).where(g._where(rt._cash_gate.reserved,physical)).limit(2)).mappings().all()
    acks=db.execute(sa.select(g.ack_bindings).where(g._where(g.ack_bindings,physical)).limit(2)).mappings().all()
    receipts=db.execute(sa.select(g.receipts).where(g._where(g.receipts,physical)).limit(17)).mappings().all()
    markers=db.execute(sa.select(cash.native_us_terminal_cash).where(g._where(cash.native_us_terminal_cash,physical)).limit(2)).mappings().all()
    events=rt._inbox.events
    entry,protect=(rt._inbox.key(rt._scope,lane) for lane in (Lane.ENTRY,Lane.PB1_PROTECTION))
    current_buy=db.execute(sa.select(rt._buy.outcomes.c.attempt_id).select_from(
        rt._buy.outcomes.join(events,rt._buy.outcomes.c.identity==events.c.identity)).where(
        events.c.lane_key==entry,events.c.symbol==symbol).limit(2)).scalars().all()
    current_sell=db.execute(sa.select(rt._sell.outcomes.c.attempt_id).select_from(
        rt._sell.outcomes.join(events,rt._sell.outcomes.c.identity==events.c.identity)).where(
        events.c.lane_key==protect,events.c.symbol==symbol).limit(1)).scalars().all()
    _require(not current_sell and current_buy==[row["attempt_id"] for row in reserves])
    if not (actions or apps or evs or reserves or acks or receipts or markers):return True
    return allow_settled_history and _exact_single_settled_buy(db,rt,symbol,account,life,qty,bindings,reserves,acks,receipts,actions,apps,evs,markers)


class _UntouchedPreclaimUnproven(Exception):
    pass


class IsolatedUSNativePreclaim:
    """Classify exact untouched retired-generation advisory before claim.

    This never evaluates a price nor grants positive HOLD, custody or order
    evidence. A current same-symbol quote is deliberately not required for
    an untouched invalid old physical generation with no economic lineage.
    Started, urgent, malformed, linked or unproved rows remain claims.
    """

    def __init__(self,bridge):
        from .native_quote_runtime_bridge import IsolatedNativeQuoteRuntimeBridge
        if type(bridge) is not IsolatedNativeQuoteRuntimeBridge:
            raise ValueError("exact owned native bridge required")
        self.bridge=bridge

    def retire_locked(self,db,owner,row,item,*,advance_cursor=False):
        b=self.bridge;rt=b._runtime;g=rt._gateway;scope=rt._scope;s=b._supervisor
        old=item.event;symbol=old.symbol
        if (type(advance_cursor) is not bool or scope.market!="US" or symbol=="TQQQ" or symbol not in rt._workset.pb1_holdings
                or rt._inbox.engine is not g.engine or s.registry.engine is not g.engine
                or db.dialect.name not in ("postgresql","sqlite")
                or old.scope!=scope or old.kind is not EventKind.QUOTE or old.source_id!="US_WS_COLLECTOR"
                or old.clock_source is not ClockSource.NATIVE_EXCHANGE or old.generation==s.owner.generation
                or row["state"]!="PENDING" or row["token"] is not None or row["term"] is not None
                or row["urgent_hard"] is not False or row["us_protection_started"] is not False
                or row["no_order_reason"] is not None or row["coverage_proof"] is not None or row["coverage_digest"] is not None
                or item.quote is None or not item.quote.has_two_sided_quote):
            return None
        started=monotonic()
        # Local pacing hint only. Unknown evidence must not cause a full
        # SQL proof attempt every worker cadence; no wait and no proof reuse.
        with b._lock:
            previous=b._stale_preclaim_backoff.get(symbol)
            if previous is not None and previous[:2]==(row["identity"],s.owner.generation) and started<previous[2]:
                return previous[3]
        def deferred(reason):
            if reason not in ("BUDGET","SQLSTATE_55P03","SQLSTATE_57014","SQLSTATE_40001","SQLSTATE_40P01"):
                with b._lock:b._stale_preclaim_backoff[symbol]=(row["identity"],s.owner.generation,monotonic()+1.,reason)
            return reason
        inbox=rt._inbox;e=inbox.events;key=inbox.key(scope,Lane.PB1_PROTECTION)
        account=dict(market="US",account=sha256(scope.account.encode()).hexdigest())
        def local_current():
            start=monotonic();now=rt._protection_gate.clock()
            if not isinstance(now,datetime) or now.tzinfo is None or now.utcoffset() is None:return False
            exact=(s.gate.is_current(s.owner) and not b._current(old) and not rt._native_quote_fence.current(old)
                and old.generation!=s.owner.generation and symbol in rt._workset.pb1_holdings)
            effective=now+timedelta(seconds=max(0.,monotonic()-start))
            return exact and rt._protection_gate.window.allows(scope,Lane.PB1_PROTECTION,effective)
        def need(value,reason):
            if not value:raise _UntouchedPreclaimUnproven(reason)
        def within_budget():
            need(monotonic()-started<=CRITICAL_BUDGET,"BUDGET")
        try:
            # Failed/busy proof rolls back only the optional nested work.
            # Keep a truly untouched candidate PENDING on uncertainty;
            # do not issue a started token just because a proof was busy.
            with db.begin_nested():
                if db.dialect.name=="postgresql":
                    db.execute(sa.select(sa.func.set_config("lock_timeout","10ms",True),
                                         sa.func.set_config("statement_timeout","50ms",True)))
                    writer=db.execute(sa.select(g.writer).where(g._where(g.writer,account)).with_for_update(nowait=True)).mappings().one_or_none()
                else:writer=g._locked(db,g.writer,account,"term")
                need(owner["key"]==key and type(owner["term"]) is int and owner["term"]>0
                    and writer is not None and writer["term"]==rt._writer_term and writer["epoch"]==scope.epoch
                    and row["lane_key"]==key and event_identity(item)==row["identity"] and local_current(),"OWNER_OR_SCOPE")
                within_budget()
                need(_locked_owner(db,b),"DURABLE_OWNER")
                within_budget()
                reg=s.registry
                need(db.execute(sa.select(reg.generations.c.generation_key).where(
                    reg.generations.c.key==reg.key(scope),
                    reg.generations.c.generation_key==sha256(old.generation.encode()).hexdigest())).scalar_one_or_none() is not None,"GENERATION_UNKNOWN")
                binding=db.execute(sa.select(g.binding.c.owner,g.binding.c.lifecycle).where(
                    g._where(g.binding,{**account,"symbol":symbol,"epoch":scope.epoch}))).all()
                need(len(binding)==1 and binding[0].owner=="US_STANDARD"
                    and isinstance(binding[0].lifecycle,str) and binding[0].lifecycle,"BINDING_UNKNOWN")
                physical=db.execute(sa.select(g.balance_poll_state).where(g._where(g.balance_poll_state,account))).mappings().one_or_none()
                need(physical is None or all(physical.get(k) is None for k in (
                    "active_token","lease_until_ms","physical_token","physical_epoch","physical_term","physical_kind","physical_process_owner")),"PHYSICAL_SOURCE_ACTIVE")
                need(_no_economic_link(db,rt,symbol,account,binding[0].lifecycle,-1,(row["identity"],),
                    allow_settled_history=False),"ECONOMIC_OR_MARKER_UNKNOWN")
                need(local_current(),"OWNER_OR_SCOPE");within_budget()
                update=e.update().where(e.c.id==row["id"],e.c.lane_key==key,e.c.symbol==symbol,
                    e.c.identity==row["identity"],e.c.payload==row["payload"],e.c.digest==row["digest"],
                    e.c.state=="PENDING",e.c.token.is_(None),e.c.term.is_(None),
                    e.c.urgent_hard.is_(False),e.c.us_protection_started.is_(False),e.c.no_order_reason.is_(None),
                    e.c.coverage_proof.is_(None),e.c.coverage_digest.is_(None)).values(
                    state="QUOTE_EXPIRED",no_order_reason=REASON)
                lane=inbox.lanes
                if advance_cursor and db.dialect.name=="postgresql":
                    # Same one-statement cursor+event atomicity as the
                    # ordinary rotating PG claim; no extra round trip.
                    retired=update.returning(e.c.id).cte("expired_untouched_advisory")
                    advanced=db.execute(lane.update().where(lane.c.key==key,lane.c.term==owner["term"],
                        sa.exists(sa.select(retired.c.id))).values(last_claimed_symbol=symbol)
                        .returning(lane.c.key)).scalar_one_or_none()
                    need(advanced==key,"EVENT_OR_CURSOR_CAS")
                else:
                    need(db.execute(update).rowcount==1,"EVENT_OR_CURSOR_CAS")
                    if advance_cursor:
                        need(db.execute(lane.update().where(lane.c.key==key,lane.c.term==owner["term"])
                            .values(last_claimed_symbol=symbol)).rowcount==1,"EVENT_OR_CURSOR_CAS")
                need(local_current(),"OWNER_OR_SCOPE");within_budget()
            with b._lock:b._stale_preclaim_backoff.pop(symbol,None)
            return True
        except _UntouchedPreclaimUnproven as exc:return deferred(str(exc))
        except sa.exc.DBAPIError as exc:
            code=getattr(exc.orig,"sqlstate",None) or getattr(exc.orig,"pgcode",None)
            return deferred("SQLSTATE_"+code if code in ("55P03","57014","40001","40P01") else "DB_UNPROVEN")
        except (_RetirementUnproven,_RosterUnproven,SettlementConflict,ValueError,TypeError,AttributeError,KeyError,ArithmeticError,sa.exc.SQLAlchemyError):
            return deferred("PROOF_UNPROVEN")


def retire_old_us_native(bridge,symbol,claim=None):
    """Return number of exact retired rows; zero means no proof/no writes."""
    rt=bridge._runtime;g=rt._gateway;inbox=rt._inbox;scope=rt._scope;s=bridge._supervisor
    if (scope.market!="US" or symbol=="TQQQ" or symbol not in rt._workset.pb1_holdings
            or s.registry.engine is not g.engine or inbox.engine is not g.engine
            or g.engine.dialect.name!="postgresql"):
        return 0
    if claim is not None and (not isinstance(claim,DurableDecisionClaim) or claim.scope!=scope
            or claim.lane is not Lane.PB1_PROTECTION or claim.item.event.symbol!=symbol):return 0
    started=monotonic()
    try:
        initial=_fresh_successor(bridge,symbol)
        _require(initial is not None)
        lane=inbox.key(scope,Lane.PB1_PROTECTION);e=inbox.events
        account=dict(market="US",account=sha256(scope.account.encode()).hexdigest())
        with g.engine.begin() as db:
            db.execute(sa.select(sa.func.set_config("lock_timeout","10ms",True),
                                 sa.func.set_config("statement_timeout","50ms",True)))
            l=db.execute(sa.select(inbox.lanes).where(inbox.lanes.c.key==lane).with_for_update(nowait=True)).mappings().one_or_none()
            _require(l is not None and (claim is None or l["term"]==claim.term))
            writer=db.execute(sa.select(g.writer).where(g._where(g.writer,account)).with_for_update(nowait=True)).mappings().one_or_none()
            _require(writer is not None and writer["epoch"]==scope.epoch and writer["term"]==rt._writer_term)
            if claim is None:
                _require(db.execute(sa.select(e.c.id).where(e.c.lane_key==lane,e.c.symbol==symbol,
                    sa.or_(e.c.state=="CLAIMED",sa.and_(e.c.state=="PENDING",e.c.urgent_hard.is_(True)))).limit(1)).first() is None)
                raw=db.execute(sa.select(e).where(e.c.lane_key==lane,e.c.symbol==symbol,e.c.state=="PENDING").order_by(e.c.id).limit(MAX_READY).with_for_update(nowait=True)).mappings().all()
            else:
                payload,digest=encode(claim.item)
                raw=db.execute(sa.select(e).where(e.c.lane_key==lane,e.c.identity==claim.identity,
                    e.c.symbol==symbol,e.c.state=="CLAIMED",e.c.token==claim.token,e.c.term==claim.term,
                    e.c.payload==payload,e.c.digest==digest).with_for_update(nowait=True)).mappings().all()
                _require(len(raw)==1)
            rows=[];old_generations=set();old_events=[]
            for row in raw:
                item=inbox._verified_row(row,scope,Lane.PB1_PROTECTION);old=item.event
                if old.generation==s.owner.generation and bridge._current(old):
                    if claim is not None:return 0
                    break
                if claim is None and (row["urgent_hard"] is not False or row["us_protection_started"] is not False):
                    break
                _require(old.scope==scope and old.symbol==symbol and old.kind is EventKind.QUOTE
                    and old.source_id=="US_WS_COLLECTOR" and old.clock_source is ClockSource.NATIVE_EXCHANGE
                    and item.quote is not None and item.quote.has_two_sided_quote and _old_fenced(bridge,old,initial[0])
                    and row["no_order_reason"] is None and row["coverage_proof"] is None and row["coverage_digest"] is None
                    and event_identity(item)==row["identity"])
                rows.append(row);old_events.append(old)
                if old.generation!=s.owner.generation:old_generations.add(sha256(old.generation.encode()).hexdigest())
            if not rows:return 0
            _require(_locked_owner(db,bridge))
            reg=s.registry;history=set(db.execute(sa.select(reg.generations.c.generation_key).where(
                reg.generations.c.key==reg.key(scope),reg.generations.c.generation_key.in_(old_generations))).scalars())
            _require(history==old_generations)
            life,custody=_custody_cycle(db,rt,symbol,account)
            _require(_no_economic_link(db,rt,symbol,account,life,custody["holding"],tuple(r["identity"] for r in rows)))
            current=_fresh_successor(bridge,symbol)
            _require(current is not None and all(_old_fenced(bridge,old,current[0]) for old in old_events)
                and monotonic()-started<=CRITICAL_BUDGET)
            predicates=[]
            for row in rows:
                exact=[e.c.id==row["id"],e.c.lane_key==lane,e.c.symbol==symbol,e.c.identity==row["identity"],
                    e.c.payload==row["payload"],e.c.digest==row["digest"],e.c.state==row["state"],
                    e.c.token==row["token"],e.c.term==row["term"],e.c.urgent_hard==row["urgent_hard"],
                    e.c.us_protection_started==row["us_protection_started"],e.c.coverage_proof.is_(None),
                    e.c.coverage_digest.is_(None),e.c.no_order_reason.is_(None)]
                predicates.append(sa.and_(*exact))
            result=db.execute(e.update().where(sa.or_(*predicates)).values(
                state="QUOTE_EXPIRED",no_order_reason=REASON,token=None,term=None))
            _require(result.rowcount==len(rows))
            final_started=monotonic()
            final=_fresh_successor(bridge,symbol)
            _require(final is not None and all(_old_fenced(bridge,old,final[0]) for old in old_events))
            # Include even local generation-lock wait in the last source age.
            # No arbitrary clock or external I/O after this conservative sample.
            at=final[1]+timedelta(seconds=max(0.,monotonic()-final_started))
            ev=final[0].event
            _require(ev.source_at<=ev.observed_at<=at and at-ev.source_at<=timedelta(seconds=5)
                and at-ev.observed_at<=timedelta(seconds=5) and rt._protection_gate.window.allows(scope,Lane.PB1_PROTECTION,at)
                and account_balance_current(custody,scope,SimpleNamespace(strategy_owner="US_STANDARD",lifecycle_id=life),
                rt._writer_term,lambda:at) and monotonic()-started<=CRITICAL_BUDGET)
            return len(rows)
    except (_RetirementUnproven,_RosterUnproven,SettlementConflict,ValueError,TypeError,AttributeError,KeyError,ArithmeticError,sa.exc.SQLAlchemyError):
        return 0
