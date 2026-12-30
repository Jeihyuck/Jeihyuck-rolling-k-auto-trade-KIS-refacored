"""Exact KODEX active-cycle joint native no-order advisory completion."""
from copy import deepcopy
from datetime import timedelta
from decimal import Decimal
from hashlib import sha256
import sqlalchemy as sa

from .decision_payload import encode, event_identity
from .decision_events import Lane
from .kr_infinite_protection import propose_kr_infinite_first_exit
from .kr_infinite_exit_ledger import read_kr_infinite_first_exit
from .kr_infinite_add import propose_kr_infinite_add, _micros
from .balance_custody_evidence import account_balance_current
from trader.execution_state import SemanticActionIdentity


class _FenceChanged(RuntimeError):
    pass


def complete_price_wait(rt,claim,*,native,attempt_id,client_order_key,writer_term,
                        cash_snapshot_id,custody_snapshot_id,fee_buffer):
    """Exact imported/previous-day price WAIT only."""
    return _complete_exact_wait(rt,claim,native=native,attempt_id=attempt_id,client_order_key=client_order_key,
        writer_term=writer_term,cash_snapshot_id=cash_snapshot_id,custody_snapshot_id=custody_snapshot_id,
        fee_buffer=fee_buffer,daily_limit=False)


def complete_daily_buy_limit_wait(rt,claim,*,native,attempt_id,client_order_key,writer_term,
                                  cash_snapshot_id,custody_snapshot_id,fee_buffer):
    """Exact today's terminal BUY + independently proven no-SELL/no-BUY."""
    return _complete_exact_wait(rt,claim,native=native,attempt_id=attempt_id,client_order_key=client_order_key,
        writer_term=writer_term,cash_snapshot_id=cash_snapshot_id,custody_snapshot_id=custody_snapshot_id,
        fee_buffer=fee_buffer,daily_limit=True)


def _complete_exact_wait(rt,claim,*,native,attempt_id,client_order_key,writer_term,
                         cash_snapshot_id,custody_snapshot_id,fee_buffer,daily_limit):
    """Retire only the exact two-sided no-action quote, not an economic order."""
    expected_reason="DAILY_BUY_LIMIT" if daily_limit else "PRICE_ABOVE_NORMAL_AVG"
    no_order_reason="KR_INF_NATIVE_DAILY_BUY_LIMIT_BOTH" if daily_limit else "KR_INF_NATIVE_PRICE_WAIT_BOTH"
    try:
        args=deepcopy(native);w=args["witness"];p=w.position;s=w.state;c=args["cash_witness"]
        event=claim.item.event
        if (claim.lane is not Lane.INFINITE_PROTECTION or event.symbol!="122630"
                or args.get("new_cycle") is not None or args["native_price_field"]!="last"
                or args["market_state"]!="KR_NORMAL" or p.qty<=0 or p.qty!=p.orderable_qty
                or args["config"].enabled is not True or w.pending_buy is not False or w.pending_sell is not False
                or (daily_limit and s.last_buy_date!=claim.scope.trading_date)
                or args["verified_quote_owner"] is not True or not all(isinstance(v,str) and v for v in
                    (attempt_id,client_order_key,cash_snapshot_id,custody_snapshot_id))
                or event_identity(claim.item)!=claim.identity):return False
        def current():
            now=rt._protection.clock()
            return (rt._valid_claim(claim) and rt._entry.allows(rt._scope,entry=True)
                    and rt._native_quote_fence.current(event)
                    and timedelta(0)<=now-event.source_at<=args["max_quote_age"]
                    and timedelta(0)<=now-event.observed_at<=args["max_quote_age"]
                    and timedelta(0)<=now-c.observed_at<=args["max_cash_age"])
        if not current():return False
        def exact_buy_wait():
            q=propose_kr_infinite_add(claim.item,now=rt._entry.clock(),
                cash_snapshot_id=cash_snapshot_id,custody_snapshot_id=custody_snapshot_id,
                fee_buffer=fee_buffer,session_open=rt._entry.window.market_open,**args)
            return (q.status,q.native_reason,q.proof)==("KR_INF_ADD_NATIVE_WAIT",expected_reason,None)
        if not exact_buy_wait():return False
        inbox=rt._inbox;g=rt._gateway;buy=rt._cash_gate
        key=inbox.key(claim.scope,claim.lane);payload,digest=encode(claim.item)
        account=dict(market="KR",account=sha256(claim.scope.account.encode()).hexdigest())
        physical={**account,"symbol":"122630"}
        with inbox.engine.begin() as db:
            lane=inbox._lock(db,key)
            if lane is None or lane["term"]!=claim.term:return False
            writer=g._locked(db,g.writer,account,"term")
            if writer is None or writer["epoch"]!=claim.scope.epoch or writer["term"]!=writer_term:return False
            cash=g._locked(db,buy.cash,account,"spendable_micros")
            custody=g._locked(db,g.custody,physical,"holding")
            if (cash is None or cash["uncertain"] is not False or cash["epoch"]!=claim.scope.epoch
                    or cash["currency"]!="KRW" or cash["snapshot_id"]!=cash_snapshot_id
                    or cash["spendable_micros"]!=_micros(c.orderable_cash,"KRW")
                    or custody is None or custody["uncertain"] is not False
                    or custody["snapshot_id"]!=custody_snapshot_id
                    or (custody["holding"],custody["orderable"])!=(p.qty,p.orderable_qty)):return False
            ident=SemanticActionIdentity("practice",account["account"],"KR",claim.scope.epoch,
                    "KR_INFINITE",s.cycle_id,"SELL:KR_INFINITE:INITIAL_EXIT",claim.scope.trading_date)
            if not account_balance_current(custody,claim.scope,ident,writer_term,rt._protection.clock):return False
            owners=db.execute(sa.select(g.binding.c.owner,g.binding.c.lifecycle).where(
                g._where(g.binding,{**physical,"epoch":claim.scope.epoch}))).all()
            if owners!=[("KR_INFINITE",s.cycle_id)]:return False
            for table in (g.reservations,buy.reserved):
                if db.execute(sa.select(table.c.attempt_id).where(g._where(table,physical),table.c.terminal.is_(False)).limit(1)).first():return False
            if db.execute(sa.select(g.receipts.c.digest).where(g._where(g.receipts,physical),
                    g.receipts.c.state.in_(("PENDING","CONFLICT"))).limit(1)).first():return False
            actions=g.actions;t=g.attempts
            if db.execute(sa.select(t.c.attempt_id).where(t.c.attempt_id==attempt_id)).first():return False
            if db.execute(sa.select(t.c.attempt_id).select_from(t.join(actions,t.c.action_key==actions.c.action_key)).where(
                actions.c.env=="practice",actions.c.market=="KR",actions.c.account_id==account["account"],
                t.c.client_order_key==client_order_key).limit(1)).first():return False
            if db.execute(sa.select(actions.c.action_key).where(
                    actions.c.env=="practice",actions.c.market=="KR",actions.c.account_id==account["account"],
                    actions.c.strategy_owner=="KR_INFINITE",sa.or_(actions.c.active_attempt_id.is_not(None),
                    actions.c.action_state.in_(("IN_FLIGHT","UNCERTAIN")))).limit(1)).first():return False
            for outcome in (rt._sell.outcomes,rt._buy.outcomes):
                if db.execute(sa.select(outcome.c.identity).where(outcome.c.identity==claim.identity)).first():return False
            # Imported active cycles have no local unit materialization. A
            # locally materialized unit needs the existing exact predecessor
            # proof and identical state, not a caller-only freshness flag.
            units=buy.kr_infinite_units
            if daily_limit:
                from .kr_infinite_unit_state import read_same_day_terminal_unit_for_wait
                today=read_same_day_terminal_unit_for_wait(db,buy,scope=claim.scope,cycle=s.cycle_id,
                    cash_snapshot_id=cash_snapshot_id,kr_stage_tables=(rt._sell.outcomes,inbox.events))
                if (today is None or today["state"]!=s or today["portfolio_epoch"]!=w.portfolio_epoch_id
                        or (today["holding"],today["orderable"])!=(p.qty,p.orderable_qty)):return False
            elif db.execute(sa.select(units.c.unit_no).where(g._where(units,
                dict(account,epoch=claim.scope.epoch,cycle=s.cycle_id))).limit(1)).first():
                from .kr_infinite_unit_state import read_ready_prior_unit
                prior=read_ready_prior_unit(db,buy,scope=claim.scope,cycle=s.cycle_id,
                    kr_stage_tables=(rt._sell.outcomes,inbox.events))
                if (prior is None or prior["state"]!=s or prior["portfolio_epoch"]!=w.portfolio_epoch_id
                        or (prior["holding"],prior["orderable"])!=(p.qty,p.orderable_qty)):return False
            initial=read_kr_infinite_first_exit(db,g,scope=claim.scope,cycle=s.cycle_id,
                    outcomes=rt._sell.outcomes,events=inbox.events)
            if initial.status!="KR_INF_INITIAL_EXIT_ABSENT":return False
            no_sell=propose_kr_infinite_first_exit(claim.item,now=rt._protection.clock(),**{
                k:args[k] for k in ("holdings","witness","config","market_state","native_price_field",
                                    "max_quote_age","verified_quote_owner")})
            if (no_sell.status,no_sell.proof)!=("KR_INF_NATIVE_PROTECTION_NOT_TRIGGERED",None):return False
            if daily_limit and getattr(no_sell,"exact_no_sell",False) is not True:return False
            if not current():return False
            e=inbox.events
            result=db.execute(e.update().where(e.c.lane_key==key,e.c.identity==claim.identity,e.c.symbol=="122630",
                e.c.token==claim.token,e.c.term==claim.term,e.c.state=="CLAIMED",e.c.digest==digest,e.c.payload==payload
                ).values(state="NO_ORDER",no_order_reason=no_order_reason,token=None,term=None))
            if not current():raise _FenceChanged()
            return result.rowcount==1
    except (_FenceChanged,sa.exc.SQLAlchemyError,ValueError,TypeError,KeyError,AttributeError,ArithmeticError):
        return False
