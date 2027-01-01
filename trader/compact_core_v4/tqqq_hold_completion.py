"""Protection-only TQQQ advisory completion; never a native order outcome."""
from datetime import timedelta
from copy import deepcopy
from dataclasses import asdict
from decimal import Decimal
from hashlib import sha256
import sqlalchemy as sa

from trader.us.infinite.models import Action,Status
from .decision_payload import encode
from .decision_events import Lane,ClockSource
from .tqqq_exit_ledger import first_exit


class _NoOrderFenceChanged(Exception):
    pass


def _risk_off_unresolved_query(runtime,claim,account,physical):
    """Extra negative proof for the narrow active-window risk-off disposition.

    No historical state is repaired. Other HOLD reasons keep their original
    query path. A terminal row is not enough if its scoped attempt/ACK links
    contradict it; unknown history remains fenced.
    """
    g=runtime._gateway;a=g.actions;t=g.attempts
    buy=runtime._cash_gate.reserved;sell=g.reservations
    ack=g.ack_bindings;rec=g.receipts;j=g.dispatch_journal
    scope=sa.and_(a.c.env=="practice",a.c.market=="US",a.c.account_id==account["account"],
                   a.c.strategy_owner=="TQQQ_INFINITE")
    # This new disposition only understands fully settled positive history.
    # Prior zero/cancel/no-send/retry history without an independent exact
    # completed-history proof remains CLAIMED, not inferred from an enum.
    terminal_actions=("SATISFIED",)
    terminal_attempts=("FILLED",)
    valid_attempt=sa.and_(a.c.action_state.in_(terminal_actions),a.c.claim_conflicts==0,a.c.active_attempt_id.is_(None),
                          t.c.attempt_state.in_(terminal_attempts),t.c.authoritative.is_(True),
                          t.c.client_order_key.is_not(None),t.c.client_order_key!="")
    joined=t.join(a,t.c.action_key==a.c.action_key)

    def matches(table):
        terms=[g._where(table,physical),table.c.attempt_id==t.c.attempt_id,
               table.c.action_key==a.c.action_key,table.c.client_key==t.c.client_order_key,table.c.terminal.is_(True)]
        if table is buy:terms.append(buy.c.epoch==a.c.trading_epoch_id)
        return sa.and_(*terms)
    def terminal_reservation(table):
        return sa.exists(sa.select(1).select_from(joined).where(scope,valid_attempt,matches(table))).correlate(table)
    def has_receipt(table):
        return sa.exists(sa.select(1).select_from(rec).where(g._where(rec,physical),rec.c.attempt_id==table.c.attempt_id,rec.c.state=="APPLIED")).correlate(table)
    def linked(side):
        rb=sa.exists(sa.select(1).select_from(buy).where(matches(buy))).correlate(t,a)
        rs=sa.exists(sa.select(1).select_from(sell).where(matches(sell))).correlate(t,a)
        return sa.or_(sa.and_(side=="BUY",rb,~rs),sa.and_(side=="SELL",rs,~rb))
    valid_ack=sa.exists(sa.select(1).select_from(joined).where(scope,valid_attempt,
        t.c.attempt_id==ack.c.attempt_id,t.c.client_order_key==ack.c.client_key,a.c.trade_date==ack.c.trade_date,
        linked(ack.c.side))).correlate(ack)
    valid_receipt=sa.exists(sa.select(1).select_from(joined.join(ack,ack.c.attempt_id==t.c.attempt_id)).where(
        scope,valid_attempt,t.c.attempt_id==rec.c.attempt_id,t.c.client_order_key==ack.c.client_key,
        a.c.trade_date==ack.c.trade_date,g._where(ack,physical),linked(ack.c.side))).correlate(rec)
    valid_journal_terminal=sa.exists(sa.select(1).select_from(joined).where(scope,valid_attempt,
        t.c.attempt_id==j.c.attempt_id,a.c.action_key==j.c.action_key)).correlate(j)
    valid_journal_ack=sa.exists(sa.select(1).select_from(joined.join(ack,ack.c.attempt_id==t.c.attempt_id)).where(
        scope,valid_attempt,t.c.attempt_id==j.c.attempt_id,a.c.action_key==j.c.action_key,
        g._where(ack,physical),t.c.client_order_key==ack.c.client_key,a.c.trade_date==ack.c.trade_date,linked(ack.c.side))).correlate(j)
    predicates=[
        sa.exists(sa.select(1).select_from(table).where(table.c.identity==claim.identity))
        for table in (runtime._sell.outcomes,runtime._buy.outcomes)]
    predicates.extend((
        sa.exists(sa.select(1).select_from(a).where(scope,sa.or_(a.c.action_state.notin_(terminal_actions),a.c.claim_conflicts!=0,
            ~sa.exists(sa.select(1).select_from(t).where(t.c.action_key==a.c.action_key)).correlate(a)))),
        # Reverse anchor: an authoritative FILLED flag cannot be its own
        # proof of transport or economics. Every associated attempt must
        # have a physical APPLIED receipt, independently verified below.
        sa.exists(sa.select(1).select_from(joined).where(scope,sa.or_(~valid_attempt,
            t.c.cumulative_filled_qty<=0,~has_receipt(t)))),
        sa.exists(sa.select(1).select_from(sell).where(g._where(sell,physical),sa.or_(~terminal_reservation(sell),sa.and_(sell.c.filled>0,~has_receipt(sell))))),
        sa.exists(sa.select(1).select_from(buy).where(g._where(buy,physical),sa.or_(~terminal_reservation(buy),sa.and_(buy.c.filled_qty>0,~has_receipt(buy))))),
        sa.exists(sa.select(1).select_from(ack).where(g._where(ack,physical),~valid_ack)),
        sa.exists(sa.select(1).select_from(rec).where(g._where(rec,physical),sa.or_(rec.c.state!="APPLIED",~valid_receipt))),
        sa.exists(sa.select(1).select_from(j.join(a,j.c.action_key==a.c.action_key)).where(scope,sa.or_(
            ~valid_journal_terminal,sa.and_(j.c.status!="PROVEN_NO_TRANSPORT_BALANCE",~valid_journal_ack)))),
    ))
    return sa.select(sa.or_(*predicates))


def complete_protection_only_hold(runtime,claim,*,native,state,position,prior,decision,
                                  custody_snapshot_id,max_quote_age,writer_term,retry,buy_witness=None,max_cash_age=None,holdings=None):
    """Retire just the evaluated native quote after exact no-SELL evidence.

    Normal dedicated BUY evaluation still owns the same lane during its
    original window unless independently proven deterministic WAIT also.
    Uncertain/partial/prior-order cases stay CLAIMED. This
    records no decision outcome, order, reservation or economic mutation.
    """
    event=claim.item.event
    risk_off=(decision.native_action,decision.native_reason)==(Action.BLOCK,"defense_risk_off_wait")
    # Only the observed initial-stage active-cycle BOTH block. No generic
    # BLOCK/WAIT, receipt-proxy health, or prior-stage expansion.
    if risk_off and (buy_witness is None or event.clock_source is not ClockSource.NATIVE_EXCHANGE
                     or prior.status!="TQQQ_FIRST_EXIT_ABSENT"):return False
    reason={
        (Action.WAIT,"price_above_buy_premium"):"US_TQQQ_PROTECTION_PRICE_WAIT",
        (Action.BLOCK,"tqqq_effective_regime_entry_block"):"US_TQQQ_PROTECTION_ENTRY_BLOCK",
    }.get((decision.native_action,decision.native_reason))
    if risk_off:reason="US_TQQQ_NATIVE_RISK_OFF_BLOCK_BOTH"
    if (reason is None or decision.native_qty!=0 or decision.advisory_sell_qty!=0
            or claim.lane is not Lane.INFINITE_PROTECTION or event.symbol!="TQQQ"
            or event.source_id!="US_WS_COLLECTOR" or retry is not None
            or native["state"].status is not Status.ACTIVE or state.status is not Status.ACTIVE
            or native["pending_buy"] is not False or native["pending_sell"] is not False
            or native["config"].allow_sell is not True or position.qty<=0
            or position.qty!=position.orderable_qty or position.average_price<=0
            or prior.status not in ("TQQQ_FIRST_EXIT_ABSENT","TQQQ_FIRST_EXIT_VERIFIED")
            or prior.status=="TQQQ_FIRST_EXIT_VERIFIED" and prior.residual!=position.qty):
        return False
    # A verified earlier TP1 is not proof that a newer order is absent.
    # The native adapter normalizes the stage for evaluation; keep original
    # caller recovery markers as independent no-order fences.
    original_metadata=native["state"].metadata
    if (not isinstance(original_metadata,dict)
            or original_metadata.get("pending_profit_stage")
            or str(original_metadata.get("profit_stage") or "NONE").upper()
               not in ("NONE","TP1_FILLED","TP1_DEFENSE_FILLED","TP1_REBOUND_FILLED")
            or (prior.status=="TQQQ_FIRST_EXIT_ABSENT"
                and str(state.metadata.get("profit_stage") or "NONE").upper()!="NONE")):
        return False

    active=buy_witness is not None
    if active:
        from .tqqq_native_buy import TQQQBuyWitness, witness_digest, propose_tqqq_native_buy, _micros, _canonical
        from trader.us.infinite.risk_adapter import effective_regime
        from .tqqq_protection import evaluate_tqqq_protection
        if (not isinstance(buy_witness,TQQQBuyWitness) or not isinstance(max_cash_age,timedelta)
                or max_cash_age<=timedelta(0)):return False
        try:
            if risk_off and type(buy_witness) is not TQQQBuyWitness:return False
            w=deepcopy(buy_witness)
            if risk_off:native_snapshot=deepcopy(native)
            if (w.state!=state or w.config!=native["config"] or w.position!=position
                or w.overlay!=native["overlay"] or w.scope!=claim.scope or w.custody_snapshot_id!=custody_snapshot_id
                or w.config.enabled is not True or w.config.real_order is not True or w.config.allow_buy is not True
                or w.pending_buy is not False or w.pending_sell is not False or w.pending_buy_notional!=Decimal(0)
                or w.daily_filled!=Decimal(0) or native["daily_filled_buy_notional"]!=0
                or native["trading_sessions"] is not None
                or w.overlay.get("entry_can_proceed") is not True or w.overlay.get("exit_can_proceed") is not True
                or w.state.metadata.get("recovery_accounting_uncertain")
                or witness_digest(w)!=w.native_source_digest):return False
            expected_cash=_micros(w.orderable_cash,"USD")
            overlay=deepcopy(w.overlay)
            regime,mult,reserve,entry,_=effective_regime(overlay)
            if (regime,mult,reserve,entry)!=(native["effective_regime_name"],native["buy_multiplier"],
                native["regime_reserve_permission"],native["entry_allowed"]) or overlay!=w.overlay:return False
            if evaluate_tqqq_protection(claim.item,scope=claim.scope,**(deepcopy(native)|{"state":deepcopy(state)}))!=decision:return False
            proposal=propose_tqqq_native_buy(claim.item,scope=claim.scope,now=runtime._gate.clock(),holdings=holdings,witness=w,
                fee_buffer=Decimal(0),max_quote_age=max_quote_age,max_cash_age=max_cash_age,
                native_price_field=native["native_price_field"],verified_quote_owner=True)
            expected=("TQQQ_NATIVE_BLOCK","BLOCK","defense_risk_off_wait",0,None) if risk_off else (
                "TQQQ_NATIVE_WAIT","WAIT","price_above_buy_premium",0,None)
            if (proposal.status,proposal.native_action,proposal.native_reason,proposal.native_qty,proposal.proof)!=expected:return False
            if not risk_off:reason="US_TQQQ_NATIVE_PRICE_WAIT_BOTH"
            # Preserve the validated immutable witness for all subsequent
            # locked checks; never read caller-mutable state again.
            state=w.state
            position=w.position
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):return False

    def current():
        now=runtime._protection_gate.clock()
        return (runtime._valid_claim(claim)
                and runtime._gate.allows_buy(claim.scope,infinite=True)==active
                and (not active or timedelta(0)<=now-w.observed_at<=max_cash_age)
                and (not risk_off or native==native_snapshot and buy_witness==w)
                and runtime._native_quote_fence.current(event)
                and timedelta(0)<=now-event.source_at<=max_quote_age
                and timedelta(0)<=now-event.observed_at<=max_quote_age)

    if not current():return False
    inbox=runtime._inbox;g=runtime._gateway
    key=inbox.key(claim.scope,claim.lane);payload,digest=encode(claim.item)
    account=dict(market="US",account=sha256(claim.scope.account.encode()).hexdigest())
    custody_key={**account,"symbol":"TQQQ"}
    try:
        # Pure query construction outside the account writer. Every result is
        # still read in the fresh locked transaction; no row/evidence cache.
        if risk_off:
            from .tqqq_risk_off_history import risk_off_history_proven
            unresolved=_risk_off_unresolved_query(runtime,claim,account,custody_key)
        else:unresolved=None
        with inbox.engine.begin() as db:
            # Match the reservation lock order: lane, account writer, custody.
            owner=inbox._lock(db,key)
            if owner is None or owner["term"]!=claim.term:return False
            writer=g._locked(db,g.writer,account,"term")
            if writer is None or writer["epoch"]!=claim.scope.epoch or writer["term"]!=writer_term:return False
            if active:
                cash=g._locked(db,runtime._cash_gate.cash,account,"spendable_micros")
                if (cash is None or cash["uncertain"] is not False or cash["epoch"]!=claim.scope.epoch
                    or cash["currency"]!="USD" or cash["snapshot_id"]!=w.cash_snapshot_id
                    or cash["spendable_micros"]!=expected_cash):return False
                if db.execute(sa.select(g.custody.c.symbol).where(g._where(g.custody,account),
                        g.custody.c.uncertain_reason=="CANCEL_IDENTITY_CONFLICT").limit(1)).first():return False
            holding=g._locked(db,g.custody,custody_key,"revision")
            if (holding is None or holding["uncertain"] is not False
                    or holding["snapshot_id"]!=custody_snapshot_id
                    or (holding["holding"],holding["orderable"])!=(position.qty,position.orderable_qty)):
                return False
            binding=g.binding
            owners=db.execute(sa.select(binding.c.owner,binding.c.lifecycle).where(
                g._where(binding,{**custody_key,"epoch":claim.scope.epoch}))).all()
            if owners!=[("TQQQ_INFINITE",state.cycle_id)]:return False
            for reservations in (g.reservations,runtime._cash_gate.reserved):
                if db.execute(sa.select(reservations.c.attempt_id).where(
                        g._where(reservations,custody_key),reservations.c.terminal.is_(False)).limit(1)).first():
                    return False
            if active:
                if db.execute(sa.select(g.receipts.c.digest).where(g._where(g.receipts,custody_key),
                        g.receipts.c.state.in_(("PENDING","CONFLICT"))).limit(1)).first():return False
                reserved=runtime._cash_gate.reserved
                if db.execute(sa.select(reserved.c.attempt_id).where(g._where(reserved,custody_key),
                        reserved.c.infinite_trade_date==claim.scope.trading_date).limit(1)).first():return False
                from .tqqq_cycle_settlement import ready_tqqq_predecessor
                table=runtime._cash_gate.tqqq_cycle_state
                cycle_key={**account,"epoch":claim.scope.epoch,"cycle":state.cycle_id}
                materialized=db.execute(sa.select(table.c.state).where(g._where(table,cycle_key)).with_for_update()).one_or_none()
                if materialized is not None:
                    exact_state=_canonical(asdict(w.state))
                    retained=deepcopy(materialized[0])
                    # Existing settlement stores these two native amounts as
                    # decimal strings. Compare exact integer micros; every
                    # other policy/state field must match without inference.
                    for field in ("core_filled_notional","reserve_filled_notional"):
                        retained[field]=_micros(Decimal(str(retained[field])),"USD")
                        exact_state[field]=_micros(Decimal(str(exact_state[field])),"USD")
                    if retained!=exact_state:return False
                    proof_data=dict(identity=dict(account_id=account["account"],trading_epoch_id=claim.scope.epoch,lifecycle_id=state.cycle_id),
                        scope=[claim.scope.market,claim.scope.account,claim.scope.trading_date.isoformat(),claim.scope.epoch],
                        holding=position.qty,core_before_micros=_micros(Decimal(str(state.core_filled_notional)),"USD"),
                        reserve_before_micros=_micros(Decimal(str(state.reserve_filled_notional)),"USD"),
                        core_cap_micros=_micros(Decimal(str(w.config.core_capital_usd)),"USD"),
                        cycle_after=_canonical(asdict(state)),custody_snapshot_id=custody_snapshot_id,
                        broker_average_price_exact=str(Decimal(str(position.average_price))))
                    if ready_tqqq_predecessor(db,runtime._cash_gate,proof_data=proof_data,
                        stage_tables=(runtime._sell.outcomes,inbox.events)) is None:return False
            # A damaged/recovering claim can outlive its reservation. Do not
            # infer no pending broker state merely from empty reservation rows.
            a=g.actions
            if db.execute(sa.select(a.c.action_key).where(
                    a.c.env=="practice",a.c.market=="US",a.c.account_id==account["account"],
                    a.c.strategy_owner=="TQQQ_INFINITE",sa.or_(a.c.active_attempt_id.is_not(None),
                    a.c.action_state.in_(("IN_FLIGHT","UNCERTAIN")))).limit(1)).first():
                return False
            if risk_off and (db.execute(unresolved).scalar_one() is not False or not risk_off_history_proven(db,runtime,custody_key)):return False
            if first_exit(db,g,scope=claim.scope,cycle=state.cycle_id,
                          outcomes=runtime._sell.outcomes,events=inbox.events)!=prior:return False
            e=inbox.events
            if not current():return False
            result=db.execute(e.update().where(e.c.lane_key==key,e.c.identity==claim.identity,
                e.c.symbol=="TQQQ",e.c.token==claim.token,e.c.term==claim.term,
                e.c.state=="CLAIMED",e.c.digest==digest,e.c.payload==payload).values(
                state="NO_ORDER",no_order_reason=reason,token=None,term=None))
            if not current():raise _NoOrderFenceChanged()
            return result.rowcount==1
    except (_NoOrderFenceChanged,sa.exc.SQLAlchemyError,ValueError,TypeError,KeyError,AttributeError,ArithmeticError):
        return False
