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


def activate_tqqq_custody(c,buy,w):
    key=dict(market="US",account=sha256(w.scope.account.encode()).hexdigest(),epoch=w.scope.epoch,cycle=w.cycle)
    t=buy.tqqq_cycle_state
    row=c.execute(sa.select(t).where(buy.g._where(t,key)).with_for_update()).mappings().one_or_none()
    if row is None or row["state_digest"]!=state_digest(row) or row["holding"]!=w.holding or row["filled_qty"]<=0:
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
        if state["status"]=="READY":
            state["status"]="ACTIVE"
            meta.pop("ready_activation_pending_broker_balance",None)
            meta["ready_activation_proof"]="CURRENT_CYCLE_KIS_ACTUAL_FILL_AND_BROKER_BALANCE"
        meta.update(broker_qty=w.holding,broker_average_price=float(w.broker_average_price),
            broker_average_price_exact=str(w.broker_average_price),broker_balance_source_digest=w.source_digest,
            broker_balance_snapshot_id=w.new_snapshot_id,recovery_accounting_uncertain=False)
        state["metadata"]=meta
        values=dict(row)|dict(state=state,custody_proven=True)
        digest=state_digest(values)
    except (KeyError,TypeError,ValueError,ArithmeticError):return False
    c.execute(t.update().where(buy.g._where(t,key)).values(state=state,custody_proven=True,state_digest=digest))
    return True
