"""Exact one-time fresh re-evaluation of an unarmed native US Runner reservation.

Original decision and stage proof stay immutable. No retry/new semantic claim,
no release of a POSSIBLE_SEND, no real transport. Refresh is a separately
linked event and requires the same native action, quantity and policy inputs.
"""
from datetime import datetime,timedelta
import sqlalchemy as sa

from .decision_events import Lane,EventKind
from trader.execution_state import SemanticActionIdentity
from .decision_payload import encode,decode,event_identity
from .us_runner_native_proposal import propose_us_runner,digest,_sha
from .us_runner_stage_ledger import read_runner_stages,linked_runner_current,is_runner_action


def effective_quote(conn,g,*,identity,attempt_id,original,events,original_data):
    """Read the one immutable refresh witness, or the original exact quote."""
    table=g.us_runner_quote_refresh
    row=conn.execute(sa.select(table).where(table.c.attempt_id==attempt_id)).mappings().one_or_none()
    if row is None:return original
    try:
        item,deadline=original
        d=row["proof"]["data"]
        if (not _sha(d["policy_digest"]) or d["action_key"]!=identity.action_key
                or row["proof"]["digest"]!=digest(d) or row["original_digest"]!=digest(original_data)
                or row["event_id"]!=d["event_id"] or d["event_id"]==original_data["event_id"]):
            return None
        mutable={"event_id","event_digest","quote_deadline","policy_digest"}
        if {k:v for k,v in d.items() if k not in mutable}!={k:v for k,v in original_data.items() if k not in mutable}:
            return None
        event=conn.execute(sa.select(events).where(events.c.identity==row["event_id"])).mappings().one_or_none()
        from .durable_decision_inbox import IsolatedDurableDecisionInbox
        if (event is None or event["state"]!="DONE" or event["digest"]!=d["event_digest"]
                or event["lane_key"]!=IsolatedDurableDecisionInbox.key(item.event.scope,Lane.PB1_PROTECTION)
                or event["symbol"]!=item.event.symbol or event["token"] is not None or event["term"] is not None
                or event["no_order_reason"]!="US_RUNNER_REFRESH_LINKED"):return None
        new=decode(event["payload"],event["digest"]);new_deadline=datetime.fromisoformat(d["quote_deadline"])
        if (event_identity(new)!=d["event_id"] or new.event.scope!=item.event.scope
                or new.event.symbol!=item.event.symbol or new.lane is not Lane.PB1_PROTECTION
                or new.event.kind is not EventKind.QUOTE or new.event.source_id!="US_WS_COLLECTOR"
                or item.event.source_id!="US_WS_COLLECTOR" or new.quote is None
                or not item.event.source_at<new.event.source_at<=new.event.observed_at<=new_deadline
                or new.event.observed_at<=deadline
                or new_deadline-new.event.source_at>deadline-item.event.source_at):return None
        return new,new_deadline
    except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):return None


def refresh_unarmed_runner(runtime,claim,*,identity,attempt_id,custody_snapshot_id,holdings,position,
                           evidence,max_quote_age,native_price_field,daily=None):
    """Re-evaluate from an exact newly claimed native quote. No arm/send here."""
    denied="US_RUNNER_REFRESH_UNPROVEN"
    if (not isinstance(identity,SemanticActionIdentity) or not is_runner_action(identity) or not runtime._valid_claim(claim)
            or claim.lane is not Lane.PB1_PROTECTION or claim.item.event.source_id!="US_WS_COLLECTOR"
            or not isinstance(max_quote_age,timedelta) or max_quote_age<=timedelta(0)
            or not runtime._native_quote_fence.current(claim.item.event)):return denied
    g=runtime._gateway;inbox=runtime._inbox;events=inbox.events;outcomes=runtime._sell.outcomes
    symbol=claim.item.event.symbol;scope=claim.scope;clock=runtime._protection_gate.clock
    account=dict(market="US",account=identity.account_id);physical={**account,"symbol":symbol}
    lane=inbox.key(scope,claim.lane);payload,ed=encode(claim.item)
    try:
        with g.engine.begin() as conn:
            owner=inbox._lock(conn,lane)
            if owner is None or owner["term"]!=claim.term:return denied
            exact=(events.c.identity==claim.identity,events.c.lane_key==lane,events.c.state=="CLAIMED",
                   events.c.token==claim.token,events.c.term==claim.term,events.c.digest==ed,events.c.payload==payload)
            if conn.execute(sa.select(events.c.identity).where(*exact)).first() is None:return denied
            writer=g._locked(conn,g.writer,account,"term");custody=g._locked(conn,g.custody,physical,"revision")
            if (writer is None or writer["epoch"]!=scope.epoch or writer["term"]!=runtime._writer_term
                    or custody is None or custody["uncertain"] or custody["snapshot_id"]!=custody_snapshot_id
                    or identity.trading_epoch_id!=scope.epoch or identity.trade_date!=scope.trading_date):return denied
            from .balance_custody_evidence import account_balance_current
            if not account_balance_current(custody,scope,identity,runtime._writer_term,clock):return denied
            reservations=g.reservations
            r=conn.execute(sa.select(reservations).where(reservations.c.attempt_id==attempt_id).with_for_update()).mappings().one_or_none()
            if (r is None or r["action_key"]!=identity.action_key or r["writer_term"]!=runtime._writer_term
                    or any(r[k]!=v for k,v in physical.items()) or r["filled"]!=0 or r["terminal"]):return denied
            # The writer lock serializes against arm/dispatch/receipt, and the
            # old attempt must still be CREATED with no possible-send journal.
            t=conn.execute(sa.select(g.attempts).where(g.attempts.c.attempt_id==attempt_id).with_for_update()).mappings().one_or_none()
            if (t is None or t["action_key"]!=identity.action_key or t["attempt_state"]!="CREATED"
                    or t["authoritative"] is not False or t["cumulative_filled_qty"] is not None
                    or t["client_order_key"]!=r["client_key"] or t["requested_qty"]!=r["requested"]):return denied
            for table in (g.dispatch_journal,g.ack_bindings,g.receipts,g.cancel_proofs,g.us_runner_quote_refresh):
                if conn.execute(sa.select(table.c.attempt_id).where(table.c.attempt_id==attempt_id)).first():return denied
            from trader.settlement.schema import applications,evidence as economic_evidence
            for ledger in (applications,economic_evidence):
                if conn.execute(sa.select(ledger.c.settlement_key).where(ledger.c.env=="practice",ledger.c.market=="US",
                        ledger.c.account_scope==identity.account_id,ledger.c.client_order_key==r["client_key"]).limit(1)).first():
                    return denied
            if conn.execute(sa.select(g.receipts.c.digest).where(g._where(g.receipts,physical),
                    g.receipts.c.state.in_(("PENDING","CONFLICT"))).limit(1)).first():return denied
            old=runtime._native_quote_fence.linked_item(conn,outcomes,events,identity=identity,attempt_id=attempt_id,symbol=symbol)
            if old is None:return denied
            item,deadline=old;now=clock()
            if (item.event.source_id!="US_WS_COLLECTOR" or not isinstance(deadline,datetime)
                    or not deadline<claim.item.event.observed_at<=now
                    or claim.item.event.source_at<=item.event.source_at
                    or max_quote_age>deadline-item.event.source_at):return denied
            # All old non-time stage checks still hold. Evaluate the old
            # historical witness at its own timestamp, never as current quote.
            if not linked_runner_current(conn,g,scope=scope,identity=identity,symbol=symbol,
                    attempt_id=attempt_id,custody=custody,outcomes=outcomes,events=events,now=item.event.observed_at):return denied
            old_p=conn.execute(sa.select(g.us_runner_proofs.c.payload).where(
                g.us_runner_proofs.c.attempt_id==attempt_id)).scalar_one()["data"]
            stage=read_runner_stages(conn,g,scope=scope,symbol=symbol,cycle=identity.lifecycle_id,
                native_lifecycle=old_p["native_lifecycle"],portfolio_epoch=old_p["portfolio_epoch"],
                contract_sha=identity.action_instance,outcomes=outcomes,events=events,exclude_action_key=identity.action_key)
            proposed=propose_us_runner(claim.item,holdings=holdings,position=position,evidence=evidence,stage=stage,
                now=now,max_quote_age=max_quote_age,native_price_field=native_price_field,daily=daily)
            if proposed.proof is None:return denied
            p=proposed.proof;new=p.payload();mutable={"event_id","event_digest","quote_deadline","policy_digest"}
            if (p.identity!=identity or p.qty!=t["requested_qty"]
                    or {k:v for k,v in new["data"].items() if k not in mutable}!={k:v for k,v in old_p.items() if k not in mutable}):
                return denied
            if not (runtime._valid_claim(claim) and runtime._native_quote_fence.current(claim.item.event)
                    and clock()<=datetime.fromisoformat(p.quote_deadline)
                    and account_balance_current(custody,scope,identity,runtime._writer_term,clock)):return denied
            conn.execute(g.us_runner_quote_refresh.insert().values(attempt_id=attempt_id,event_id=claim.identity,
                proof=new,original_digest=digest(old_p)))
            if conn.execute(events.update().where(*exact).values(state="DONE",token=None,term=None,
                    no_order_reason="US_RUNNER_REFRESH_LINKED")).rowcount!=1:
                raise RuntimeError("isolated refresh event changed")
            if not runtime._native_quote_fence.current(claim.item.event) or clock()>datetime.fromisoformat(p.quote_deadline):
                raise RuntimeError("isolated refresh source changed")
        return "US_RUNNER_REFRESH_LINKED_NOT_DISPATCH_AUTHORIZED"
    except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,RuntimeError,sa.exc.SQLAlchemyError):
        return denied
