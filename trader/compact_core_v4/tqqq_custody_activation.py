"""Independent TQQQ READY activation only after exact fresh broker custody.

Fixture witness must bind a complete broker balance and the local revision.
No actual KIS balance access, no inferred trades, and no order authority.
"""
from dataclasses import dataclass
from decimal import Decimal
from hashlib import sha256
import sqlalchemy as sa
from .decision_events import Scope
from .decision_payload import _dump,_scope
from .tqqq_cycle_settlement import state_digest


@dataclass(frozen=True)
class TQQQBalanceWitness:
    scope:Scope
    cycle:str
    previous_snapshot_id:str
    new_snapshot_id:str
    expected_revision:int
    holding:int
    orderable:int
    broker_average_price:Decimal
    source_digest:str
    complete_original_balance:bool


def balance_digest(w):
    return sha256(_dump([_scope(w.scope),w.cycle,w.previous_snapshot_id,w.new_snapshot_id,
        w.expected_revision,w.holding,w.orderable,str(w.broker_average_price),w.complete_original_balance]).encode()).hexdigest()


def valid_balance(w,scope,previous,new,revision,holding,orderable):
    return (isinstance(w,TQQQBalanceWitness) and w.scope==scope and scope.market=="US" and
        w.complete_original_balance is True and isinstance(w.cycle,str) and bool(w.cycle) and
        (w.previous_snapshot_id,w.new_snapshot_id,w.expected_revision,w.holding,w.orderable)==(previous,new,revision,holding,orderable)
        and isinstance(w.broker_average_price,Decimal) and w.broker_average_price.is_finite() and w.broker_average_price>0
        and w.source_digest==balance_digest(w))


def activate_tqqq_custody(c,buy,w,*,stage_tables=None):
    key=dict(market="US",account=sha256(w.scope.account.encode()).hexdigest(),epoch=w.scope.epoch,cycle=w.cycle)
    t=buy.tqqq_cycle_state
    row=c.execute(sa.select(t).where(buy.g._where(t,key)).with_for_update()).mappings().one_or_none()
    if row is None or row["state_digest"]!=state_digest(row) or row["filled_qty"]<=0:
        return False
    binding=c.execute(sa.select(buy.g.binding.c.symbol).where(buy.g._where(buy.g.binding,
        dict(market="US",account=key["account"],epoch=key["epoch"],owner="TQQQ_INFINITE",lifecycle=key["cycle"])))).scalar_one_or_none()
    if binding!="TQQQ":return False
    r=c.execute(sa.select(buy.reserved).where(buy.reserved.c.attempt_id==row["attempt_id"])).mappings().one_or_none()
    try:
        if (r is None or row["reservation_proof_digest"]!=r["native_tqqq_buy_proof"]["digest"]
            or (r["filled_qty"],r["filled_cost_micros"])!=(row["filled_qty"],row["filled_cost_micros"])):
            return False
        state=dict(row["state"]);meta=dict(state["metadata"])
        if row["holding"]!=w.holding:
            from datetime import date
            from .tqqq_exit_ledger import first_exit
            # Attributed BUY accounting remains intact. This projection is
            # reduced only by a proven, terminal original TP1 after the last
            # native BUY and its already completed cash settlement.
            if (not isinstance(stage_tables,tuple) or len(stage_tables)!=2 or not row["custody_proven"]
                or not r["terminal"] or state["status"] not in ("ACTIVE","RESERVE")
                or meta.get("post_tp1_exit_digest") is not None or not 0<w.holding<row["holding"]):
                return False
            paid=c.execute(sa.select(buy.cash_refreshes.c.attempt_id).where(buy.cash_refreshes.c.attempt_id==row["attempt_id"])).scalar_one_or_none()
            if paid is None:return False
            prior=first_exit(c,buy.g,scope=w.scope,cycle=w.cycle,outcomes=stage_tables[0],events=stage_tables[1])
            if (prior.status!="TQQQ_FIRST_EXIT_VERIFIED" or prior.residual!=w.holding or prior.residual+prior.qty!=row["holding"]
                or prior.day<date.fromisoformat(state["last_buy_date"])):return False
            from .decision_payload import decode,event_identity
            buy_proof=r["native_tqqq_buy_proof"]["data"];ev=stage_tables[1]
            buy_event=c.execute(sa.select(ev).where(ev.c.identity==buy_proof["event_id"],ev.c.digest==buy_proof["event_digest"],ev.c.state=="DONE")).mappings().one_or_none()
            if buy_event is None:return False
            buy_item=decode(buy_event["payload"],buy_event["digest"])
            if event_identity(buy_item)!=buy_proof["event_id"] or buy_item.event.symbol!="TQQQ" or buy_item.event.observed_at>=prior.observed_at:return False
            meta.update(profit_stage=prior.stage+"_FILLED",pending_profit_stage=None,tp1_sold_qty=prior.qty,
                post_tp1_exit_digest=prior.digest,post_tp1_residual=w.holding,settled_ledger_qty=w.holding)
        if state["status"]=="READY":
            state["status"]="ACTIVE"
            meta.pop("ready_activation_pending_broker_balance",None)
            meta["ready_activation_proof"]="CURRENT_CYCLE_KIS_ACTUAL_FILL_AND_BROKER_BALANCE"
        meta.update(broker_qty=w.holding,broker_average_price=float(w.broker_average_price),
            broker_average_price_exact=str(w.broker_average_price),broker_balance_source_digest=w.source_digest,
            broker_balance_snapshot_id=w.new_snapshot_id,recovery_accounting_uncertain=False)
        state["metadata"]=meta
        values=dict(row)|dict(state=state,custody_proven=True,holding=w.holding)
        digest=state_digest(values)
    except (KeyError,TypeError,ValueError,ArithmeticError):return False
    c.execute(t.update().where(buy.g._where(t,key)).values(state=state,custody_proven=True,holding=w.holding,state_digest=digest))
    return True
