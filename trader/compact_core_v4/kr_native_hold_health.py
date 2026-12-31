"""Strict ordinary KR PB1 first-TP threshold HOLD health, never order authority.

This does not promote generic KR NO_ORDER, soft-confirmation waiting, shadow
TP, quantity floors, runner, KODEX or historical unsettled stages. Only the
existing active native policy and actual current original broker custody can
seal this optional historical diagnostic. Failure leaves the old disposition.
"""
from copy import deepcopy
from datetime import datetime,timedelta
from decimal import Decimal
from hashlib import sha256
from math import isfinite
from time import monotonic
from types import SimpleNamespace

import sqlalchemy as sa

from trader.kr.paper_stop36_policy import SOFT_PCT,HARD_PCT
from trader.kr.us_standard_profit_parity import STAGES as NATIVE_TP_STAGES,verified_contract
from .decision_events import Lane,ClockSource
from .decision_payload import encode
from .kr_pb1_native_proposal import kr_proof_digest
from .kr_stop_protection import evaluate_kr_stop_protection
from .kr_tp_protection import evaluate_kr_tp_protection
from .kr_tp_stage_ledger import read_stage_ledger
from .balance_custody_evidence import account_balance_current,account_source_digest

KIND="KR_PB1_NATIVE_THRESHOLD_HOLD_HEALTH_V1"
REASON="KR_NATIVE_PROTECTION_NOT_TRIGGERED"
HEALTH="CANONICAL_KR_PB1_THRESHOLD_HOLD_RECORDED"


def _event(claim):
    e=claim.item.event
    return (claim.scope.market=="KR" and claim.lane is Lane.PB1_PROTECTION and e.symbol!="122630"
            and e.scope==claim.scope and e.source_id=="KR_WS_SHARED" and e.clock_source is ClockSource.NATIVE_EXCHANGE
            and claim.item.quote is not None and claim.item.quote.has_two_sided_quote)


def _sha(v):
    return isinstance(v,str) and len(v)==64 and all(c in "0123456789abcdef" for c in v)


def _text(v):return isinstance(v,str) and bool(v.strip())


def _positive(v):
    return type(v) in (int,float) and isfinite(v) and v>0


def _seed(claim,inputs):
    """Freeze and independently reproduce the pure, narrow native first TP."""
    try:
        if (not _event(claim) or inputs["verified_quote_owner"] is not True
                or inputs["verified_native_policy"] is not True or inputs["verified_stage_state"] is not True
                or inputs["unresolved_sell"] is not False or inputs["other_safety_exit"] is not False
                or inputs["stage_states"]!={} or inputs.get("runner_daily") is not None):return None
        n=deepcopy(inputs);pos=n["position"];contract=n["contract"]
        if not verified_contract(contract) or contract["activation_mode"]!="ACTIVE_PRACTICE":return None
        event=claim.item.event;owners=[x for x in n["holdings"].proven if x.symbol==event.symbol and x.owner=="PB1"]
        if len(owners)!=1 or any(s in ("*",event.symbol) for s,_ in n["holdings"].blocked):return None
        h=owners[0]
        if (type(h.quantity) is not int or type(h.orderable) is not int or not 0<h.orderable==h.quantity
                or not all(_text(pos[k]) for k in ("position_cycle_id","position_lifecycle_id","portfolio_epoch_id"))):return None
        stop=evaluate_kr_stop_protection(claim.item,holdings=n["holdings"],position=pos,
            native_mark=n["native_mark"],native_price_field=n["native_price_field"],native_tick_id=n["native_tick_id"])
        if (not stop.native.eligible or stop.native.reason!="PAPER_STOP_NO_TRIGGER"
                or stop.native.hard_touched or stop.native.soft_confirmed or stop.advisory_sell_qty!=0):return None
        tp=evaluate_kr_tp_protection(claim.item,scope=claim.scope,position_cycle_id=h.cycle_id,contract=contract,
            stage_states={},authoritative_position=True,holding_qty=h.quantity,orderable_qty=h.orderable,
            verified_entry_price=pos["avg_buy_price"],native_decision_price=n["native_mark"],
            native_price_field=n["native_price_field"],unresolved_sell=False)
        if (tp.action,tp.reason,tp.stage,tp.target_qty)!=("HOLD","TP_THRESHOLD_NOT_MET","TP1",0):return None
        return n,h,kr_proof_digest(pos),stop.native.effective_hard_stop
    except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):return None


def _guard(rt,db,claim,h,account):
    g=rt._gateway;inv,b,sell,buy,receipts,actions=g.custody,g.binding,g.reservations,rt._cash_gate.reserved,g.receipts,g.actions
    physical=account|{"symbol":claim.item.event.symbol}
    binding=g._where(b,physical|{"epoch":claim.scope.epoch})
    # Account writer already serializes all economic writers. This read is
    # scoped, never scans broad order history or uses cached outcomes.
    stmt=sa.select(inv,
        sa.select(sa.func.count()).select_from(b).where(binding).scalar_subquery().label("owner_count"),
        sa.select(sa.func.count()).select_from(b).where(binding,b.c.owner=="PB1",b.c.lifecycle==h.cycle_id).scalar_subquery().label("owner_exact"),
        sa.exists(sa.select(sell.c.attempt_id).where(g._where(sell,physical),sell.c.terminal.is_(False))).label("sell_active"),
        sa.exists(sa.select(buy.c.attempt_id).where(g._where(buy,physical),buy.c.terminal.is_(False))).label("buy_active"),
        sa.exists(sa.select(receipts.c.digest).where(g._where(receipts,physical),receipts.c.state.in_(("PENDING","CONFLICT")))).label("receipt_pending"),
        sa.exists(sa.select(actions.c.action_key).where(actions.c.env=="practice",actions.c.market=="KR",
            actions.c.account_id==account["account"],actions.c.lifecycle_id==h.cycle_id,
            sa.or_(actions.c.active_attempt_id.is_not(None),actions.c.action_state.in_(("IN_FLIGHT","UNCERTAIN"))))).label("action_active"),
        sa.exists(sa.select(rt._sell.outcomes.c.identity).where(rt._sell.outcomes.c.identity==claim.identity)).label("sell_linked"),
        sa.exists(sa.select(rt._buy.outcomes.c.identity).where(rt._buy.outcomes.c.identity==claim.identity)).label("buy_linked")
        ).where(g._where(inv,physical)).with_for_update(of=inv)
    return db.execute(stmt).mappings().one_or_none()


class _Expired(Exception):pass


_LOCK_CONTENDED=object()
_MAX_LOCK_ATTEMPTS=3
_RETRY_BUDGET_SECONDS=.050


def complete_native_threshold_hold(rt,claim,*,native,writer_term,custody_snapshot_id,verified_fresh_custody):
    """Optional exact proof update, otherwise the former generic NO_ORDER.

    PostgreSQL uses a shared lane-term fence and read-only account writer
    guard, never an exclusive lane lock during the optional proof. Exact
    event completion remains CAS. Bounded PostgreSQL
    timeouts are diagnostic only: transient pre-write lock refusal may
    retry at most three independent current-proof attempts; otherwise no proof. Do not wait for unrelated recovery before a SELL.
    """
    if verified_fresh_custody is not True or not _text(custody_snapshot_id) or not custody_snapshot_id.startswith("account-balance-"):
        return False
    seed=_seed(claim,native)
    if seed is None:return False
    frozen,h,pos_digest,hard=seed
    inbox=rt._inbox;g=rt._gateway;e=inbox.events;clock=rt._protection.clock
    event=claim.item.event;age=frozen["max_quote_age"]
    if not isinstance(age,timedelta) or age<=timedelta(0):return False
    def current():
        now=clock()
        return (rt._valid_claim(claim) and rt._native_quote_fence.current(event)
            and event.source_at<=event.observed_at<=now and now-event.source_at<=age and now-event.observed_at<=age)
    if not current():return False
    account=dict(market="KR",account=sha256(claim.scope.account.encode()).hexdigest())
    key=inbox.key(claim.scope,claim.lane);payload,digest=encode(claim.item)
    exact=(e.c.lane_key==key,e.c.identity==claim.identity,e.c.symbol==event.symbol,e.c.token==claim.token,
        e.c.term==claim.term,e.c.state=="CLAIMED",e.c.digest==digest,e.c.payload==payload,e.c.urgent_hard.is_(False))
    def attempt():
        wrote=False
        try:
            with inbox.engine.begin() as db:
                if db.dialect.name=="postgresql":
                    db.execute(sa.select(sa.func.set_config("lock_timeout","10ms",True),sa.func.set_config("statement_timeout","50ms",True)))
                if db.dialect.name=="postgresql":
                    if not inbox.kr_pb1_term_guard(db,key,shared=True):return False
                    lane=db.execute(sa.select(inbox.lanes).where(inbox.lanes.c.key==key)).mappings().one_or_none()
                else:lane=inbox._lock(db,key)
                if lane is None or lane["term"]!=claim.term:return False
                if db.execute(sa.select(e.c.identity).where(*exact)).first() is None:return False
                if db.dialect.name=="postgresql":
                    # A read-only proof shares the writer guard with other
                    # symbol proofs. Every economic writer still needs its
                    # existing exclusive row lock; no mutation is authorized.
                    writer=db.execute(sa.select(g.writer).where(g._where(g.writer,account)).with_for_update(read=True)).mappings().one_or_none()
                else:writer=g._locked(db,g.writer,account,"term")
                if writer is None or writer["term"]!=writer_term or writer["epoch"]!=claim.scope.epoch:return False
                custody=_guard(rt,db,claim,h,account)
                if (custody is None or custody["uncertain"] is not False
                        or custody["snapshot_id"]!=custody_snapshot_id or (custody["holding"],custody["orderable"])!=(h.quantity,h.orderable)
                        or custody["owner_count"]!=1 or custody["owner_exact"]!=1
                        or any(custody[k] for k in ("sell_active","buy_active","receipt_pending","action_active","sell_linked","buy_linked"))):
                    return False
                ident=SimpleNamespace(strategy_owner="PB1",lifecycle_id=h.cycle_id)
                if not account_balance_current(custody,claim.scope,ident,writer_term,clock,conn=db,gateway=g):return False
                pos=frozen["position"];contract=frozen["contract"]
                ledger=read_stage_ledger(db,g,scope=claim.scope,symbol=event.symbol,cycle=h.cycle_id,
                    native_lifecycle=pos["position_lifecycle_id"],portfolio_epoch=pos["portfolio_epoch_id"],
                    contract_sha=contract["sha256"],outcomes=rt._sell.outcomes,events=e,include_runner=contract.get("runner_version")=="US_V3")
                if ledger.status!="KR_NATIVE_STAGE_LEDGER_VERIFIED" or ledger.states!={} or ledger.next_stage!="TP1" or not _sha(ledger.digest):return False
                source=custody["account_source_proof"]
                observed=datetime.fromisoformat(source["observed"])
                def proof_current():
                    return (native==frozen and current() and observed<=clock()<observed+timedelta(seconds=30))
                if not proof_current():return False
                now=clock()
                body=dict(kind=KIND,event_id=claim.identity,event_digest=digest,account=account["account"],
                    epoch=claim.scope.epoch,date=claim.scope.trading_date.isoformat(),symbol=event.symbol,
                    clock_source=event.clock_source.value,source_at=event.source_at.isoformat(),observed_at=event.observed_at.isoformat(),
                    completed_at=now.isoformat(),max_age_s=age.total_seconds(),writer_term=writer_term,lane_term=claim.term,
                    cycle=h.cycle_id,native_lifecycle=pos["position_lifecycle_id"],portfolio_epoch=pos["portfolio_epoch_id"],
                    holding=h.quantity,orderable=h.orderable,snapshot=custody_snapshot_id,revision=custody["revision"],
                    balance_observed=source["observed"],source_token=source["source_token"],source_digest=source["source_digest"],
                    rows_sha256=source["rows_sha256"],contract_sha=contract["sha256"],position_digest=pos_digest,stage_digest=ledger.digest,
                    stage="TP1",stop_reason="PAPER_STOP_NO_TRIGGER",tp_reason="TP_THRESHOLD_NOT_MET",native_qty=0,
                    native_tick_id=frozen["native_tick_id"],native_price_field=frozen["native_price_field"],
                    native_mark=str(Decimal(str(frozen["native_mark"]))),entry_price=float(pos["avg_buy_price"]),
                    hard_stop=float(hard),reason=REASON)
                stored=kr_proof_digest(body)
                if not valid_native_threshold_hold(body,stored,claim,writer_term,REASON,digest):return False
                wrote=True
                result=db.execute(e.update().where(*exact).values(state="NO_ORDER",no_order_reason=REASON,token=None,term=None,
                    coverage_proof=body,coverage_digest=stored))
                if not proof_current():raise _Expired()
                return result.rowcount==1
        except sa.exc.DBAPIError as exc:
            # Only an exact PostgreSQL lock refusal before any proof write
            # can be retried. The context rolled back/released all locks.
            state=getattr(exc.orig,"pgcode",None) or getattr(exc.orig,"sqlstate",None)
            return _LOCK_CONTENDED if not wrote and state=="55P03" else False
        except (_Expired,ValueError,TypeError,KeyError,AttributeError,ArithmeticError,sa.exc.SQLAlchemyError):
            return False

    # A short contention refusal is not missing native evidence. Retry
    # only independent rolled-back lock failures before proof write. The
    # original strategy outcome and fallback are otherwise unchanged.
    # No sleep while any lock is held; max attempts and retry-start budget
    # are separate from the existing 10ms lock / 50ms statement limits.
    started=monotonic()
    for index in range(_MAX_LOCK_ATTEMPTS):
        if index:
            if (monotonic()-started>=_RETRY_BUDGET_SECONDS or native!=frozen or not current()
                    or monotonic()-started>=_RETRY_BUDGET_SECONDS):return False
        result=attempt()
        if result is not _LOCK_CONTENDED:return result
    return False

def valid_native_threshold_hold(body,stored,claim,term,reason,digest):
    """Historical diagnostic only; no current custody or execution authority."""
    try:
        event=claim.item.event
        if (not _event(claim) or not isinstance(body,dict) or kr_proof_digest(body)!=stored
                or body["kind"]!=KIND or reason!=REASON or body["reason"]!=reason
                or body["event_id"]!=claim.identity or body["event_digest"]!=digest
                or body["account"]!=sha256(claim.scope.account.encode()).hexdigest()
                or body["epoch"]!=claim.scope.epoch or body["date"]!=claim.scope.trading_date.isoformat()
                or body["symbol"]!=event.symbol or body["clock_source"]!=event.clock_source.value
                or body["source_at"]!=event.source_at.isoformat() or body["observed_at"]!=event.observed_at.isoformat()
                or body["writer_term"]!=term or body["lane_term"]!=claim.term
                or type(body["writer_term"]) is not int or type(body["lane_term"]) is not int
                or type(body["holding"]) is not int or type(body["orderable"]) is not int
                or not 0<body["orderable"]==body["holding"] or type(body["native_qty"]) is not int or body["native_qty"]!=0
                or type(body["revision"]) is not int or body["revision"]<0 or not _positive(body["max_age_s"])
                or not all(_text(body[k]) for k in ("cycle","native_lifecycle","portfolio_epoch","snapshot","native_tick_id"))
                or not body["snapshot"].startswith("account-balance-")
                or not all(_sha(body[k]) for k in ("contract_sha","position_digest","stage_digest","source_digest","rows_sha256"))
                or body["stage"]!="TP1" or body["stop_reason"]!="PAPER_STOP_NO_TRIGGER" or body["tp_reason"]!="TP_THRESHOLD_NOT_MET"
                or body["native_price_field"] not in ("bid","last")):return False
        mark=Decimal(body["native_mark"]);px=getattr(claim.item.quote,body["native_price_field"])
        entry=body["entry_price"];hard=body["hard_stop"]
        if (not mark.is_finite() or mark<=0 or mark!=px or not _positive(entry) or not _positive(hard)
                or not entry*(1-HARD_PCT/100)<=hard<entry or float(mark)<=hard
                or float(mark)<=entry*(1-SOFT_PCT/100)
                or float(mark)/entry-1+1e-12>=NATIVE_TP_STAGES[0][1]):return False
        expected=kr_proof_digest([claim.scope.market,claim.scope.account,claim.scope.epoch,event.symbol,body["cycle"],
            body["native_lifecycle"],body["portfolio_epoch"],body["contract_sha"],[]])
        if body["stage_digest"]!=expected or body["source_digest"]!=account_source_digest(claim.scope,term,
                body["source_token"],body["balance_observed"],body["rows_sha256"]):return False
        now=datetime.fromisoformat(body["completed_at"]);balance=datetime.fromisoformat(body["balance_observed"])
        age=timedelta(seconds=body["max_age_s"])
        return (event.source_at<=event.observed_at<=now and now-event.source_at<=age
                and now-event.observed_at<=age and balance<=now<balance+timedelta(seconds=30))
    except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):return False
