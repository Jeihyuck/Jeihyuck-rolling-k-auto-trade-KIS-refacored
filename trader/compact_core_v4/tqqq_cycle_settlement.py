"""Atomic isolated TQQQ cycle accounting from confirmed cumulative BUY fills.

Native repository reconciles cycle attributed BUY cost into core then reserve,
and records last attributed fill price. KIS INQUIRE_CCNL is cumulative, not an
individual execution time/price; preserve the exact delta rational explicitly.
Fresh broker balance is still required to activate a READY cycle and to permit
a subsequent BUY. No fabricated broker quantity or production state.
"""
from copy import deepcopy
from decimal import Decimal
from hashlib import sha256
import sqlalchemy as sa
from trader.settlement.core import SettlementConflict
from .decision_payload import _dump


def state_digest(values):
    return sha256(_dump([values[k] for k in ("attempt_id","filled_qty","filled_cost_micros","core_micros",
        "reserve_micros","holding","fill_complete","custody_proven","state","reservation_proof_digest")]).encode()).hexdigest()


def advance_tqqq_cycle(c,buy,*,identity,res,custody,obs,total,delta_qty,delta_cost,tqqq_stage_tables=None):
    t=buy.tqqq_cycle_state
    key=dict(market="US",account=identity.account_id,epoch=identity.trading_epoch_id,cycle=identity.lifecycle_id)
    try:
        payload=res["native_tqqq_buy_proof"];p=payload["data"];digest=sha256(_dump(p).encode()).hexdigest()
        ident=p["identity"]
        if (payload["kind"]!="TQQQ_NATIVE_BUY_V1" or payload["digest"]!=digest
            or identity.strategy_owner!="TQQQ_INFINITE" or identity.action!="TQQQ_INFINITE_BUY"
            or ident["account_id"]!=identity.account_id or ident["trading_epoch_id"]!=identity.trading_epoch_id
            or ident["lifecycle_id"]!=identity.lifecycle_id or ident["action_instance"]!=identity.action_instance
            or ident["trade_date"]!=identity.trade_date.isoformat() or p["symbol"]!="TQQQ"
            or p["qty"]!=res["qty"] or p["price_micros"]!=res["price_micros"]
            or p["fee_micros"]!=res["fee_micros"] or p["cycle_after"]["cycle_id"]!=identity.lifecycle_id
            or type(p["core_cap_micros"]) is not int or not 0<p["core_cap_micros"]<=p["cycle_cap_micros"]
            or p["core_before_micros"]<0 or p["reserve_before_micros"]<0
            or p["core_before_micros"]+p["reserve_before_micros"]!=p["cycle_committed_micros"]
            or p["cycle_committed_micros"]+total>p["cycle_cap_micros"]
            or p["daily_committed_micros"]+total>p["daily_cap_micros"]
            or custody["holding"]!=p["holding"]+res["filled_qty"]
            or res["filled_qty"]+delta_qty!=obs.cumulative_qty or res["filled_cost_micros"]+delta_cost!=total):
            raise ValueError("TQQQ linked fill proof mismatch")
        if p.get("completed_cycle") is not None:
            from datetime import date
            from .decision_events import Scope
            from .tqqq_cycle_close import linked_successor_history
            ps=p["scope"];scope=Scope(ps[0],ps[1],date.fromisoformat(ps[2]),ps[3])
            if (scope.market!=identity.market or sha256(scope.account.encode()).hexdigest()!=identity.account_id
                or scope.trading_date!=identity.trade_date or scope.epoch!=identity.trading_epoch_id
                or not isinstance(tqqq_stage_tables,tuple) or len(tqqq_stage_tables)!=2
                or not linked_successor_history(c,buy,scope=scope,identity=identity,attempt_id=res["attempt_id"],data=p,
                    outcomes=tqqq_stage_tables[0],events=tqqq_stage_tables[1])):
                raise ValueError("TQQQ previous close or successor changed")
        row=c.execute(sa.select(t).where(buy.g._where(t,key)).with_for_update()).mappings().one_or_none()
        if row is None:
            if res["filled_qty"] or res["filled_cost_micros"] or p.get("prior_state_digest") is not None:raise ValueError("TQQQ missing cumulative predecessor")
            state=deepcopy(p["cycle_after"])
        elif row["attempt_id"]!=res["attempt_id"]:
            if res["filled_qty"] or res["filled_cost_micros"] or p.get("prior_state_digest")!=row["state_digest"] or ready_tqqq_predecessor(c,buy,proof_data=p,stage_tables=tqqq_stage_tables)!=row["state_digest"]:
                raise ValueError("TQQQ prior native unit proof changed")
            state=deepcopy(p["cycle_after"])
        else:
            if (row["attempt_id"]!=res["attempt_id"] or row["reservation_proof_digest"]!=digest
                or row["state_digest"]!=state_digest(row) or row["filled_qty"]!=res["filled_qty"]
                or row["filled_cost_micros"]!=res["filled_cost_micros"] or row["fill_complete"]
                or row["holding"]!=custody["holding"]):raise ValueError("TQQQ cumulative cycle predecessor mismatch")
            state=deepcopy(row["state"])
        gross=p["core_before_micros"]+p["reserve_before_micros"]+total
        core=min(gross,p["core_cap_micros"]);reserve=gross-core
        # The actual cumulative delta determines the attributed average of that
        # increment; do not call this an individual exchange execution price.
        delta_price=Decimal(delta_cost)/Decimal(delta_qty)/Decimal(1_000_000)
        state["core_filled_notional"]=str(Decimal(core)/Decimal(1_000_000))
        state["reserve_filled_notional"]=str(Decimal(reserve)/Decimal(1_000_000))
        state["last_buy_date"]=identity.trade_date.isoformat()
        if state.get("anchor_price") is None:
            state["anchor_price"]=float(delta_price)
            state.setdefault("metadata",{})["anchor_attributed_delta_ratio"]=[delta_cost,delta_qty]
        m=state.setdefault("metadata",{})
        m.update(last_buy_fill_price=float(delta_price),buy_reference_price=float(delta_price),
            buy_reference_source="ATTRIBUTED_BUY_FILL",last_buy_fill_price_source="KIS_ORDER_CUMULATIVE_DELTA_AVERAGE",
            last_buy_attributed_delta_ratio=[delta_cost,delta_qty],settled_ledger_qty=p["holding"]+obs.cumulative_qty,
            broker_execution_time_status="UNKNOWN_KIS_ORDER_CUMULATIVE",recovery_accounting_uncertain=True)
        if state.get("status")=="READY":m["ready_activation_pending_broker_balance"]=True
        values=dict(attempt_id=res["attempt_id"],filled_qty=obs.cumulative_qty,filled_cost_micros=total,
            core_micros=core,reserve_micros=reserve,holding=p["holding"]+obs.cumulative_qty,
            fill_complete=obs.cumulative_qty==res["qty"],custody_proven=False,state=state,reservation_proof_digest=digest)
        values["state_digest"]=state_digest(values)
    except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError) as exc:
        raise SettlementConflict("TQQQ_NATIVE_CYCLE_FILL_UNPROVEN") from exc
    if row is None:c.execute(t.insert().values(**key,**values))
    else:c.execute(t.update().where(buy.g._where(t,key)).values(**values))


def verified_tqqq_fill_state(c,buy,*,identity,res):
    """Exact attributed cumulative state must match the terminal BUY ledger."""
    t=buy.tqqq_cycle_state
    key=dict(market="US",account=identity.account_id,epoch=identity.trading_epoch_id,cycle=identity.lifecycle_id)
    row=c.execute(sa.select(t).where(buy.g._where(t,key)).with_for_update()).mappings().one_or_none()
    try:
        return (row is not None and row["attempt_id"]==res["attempt_id"] and row["state_digest"]==state_digest(row)
            and row["reservation_proof_digest"]==res["native_tqqq_buy_proof"]["digest"]
            and (row["filled_qty"],row["filled_cost_micros"])==(res["filled_qty"],res["filled_cost_micros"])
            and row["holding"]==res["native_tqqq_buy_proof"]["data"]["holding"]+res["filled_qty"])
    except (TypeError,KeyError,ValueError):return False


def ready_tqqq_predecessor(c,buy,*,proof_data,stage_tables=None):
    """Bounded exact previous daily native BUY ledger, balance and cash proof."""
    p=proof_data;ident=p["identity"]
    key=dict(market="US",account=ident["account_id"],epoch=ident["trading_epoch_id"],cycle=ident["lifecycle_id"])
    t,r,j=buy.tqqq_cycle_state,buy.reserved,buy.cash_refreshes
    row=c.execute(sa.select(t).where(buy.g._where(t,key)).with_for_update()).mappings().one_or_none()
    if row is None:return None
    prior=c.execute(sa.select(r).where(r.c.attempt_id==row["attempt_id"])).mappings().one_or_none()
    terminal=c.execute(sa.select(j.c.proof_digest).where(j.c.attempt_id==row["attempt_id"])).scalar_one_or_none()
    try:
        if (prior is None or not prior["terminal"] or terminal is None or not row["custody_proven"] or
            row["state_digest"]!=state_digest(row) or row["reservation_proof_digest"]!=prior["native_tqqq_buy_proof"]["digest"]
            or p["core_cap_micros"]!=prior["native_tqqq_buy_proof"]["data"]["core_cap_micros"]
            or (row["filled_qty"],row["filled_cost_micros"])!=(prior["filled_qty"],prior["filled_cost_micros"])
            or row["holding"]!=p["holding"] or row["core_micros"]!=p["core_before_micros"] or row["reserve_micros"]!=p["reserve_before_micros"]
            or row["state"]["status"] not in ("ACTIVE","RESERVE") or row["state"]["cycle_id"]!=ident["lifecycle_id"]
            or row["state"]["last_buy_date"]!=p["cycle_after"]["last_buy_date"]
            or row["state"]["anchor_price"]!=p["cycle_after"]["anchor_price"]
            or row["state"]["metadata"].get("last_buy_fill_price")!=p["cycle_after"]["metadata"].get("last_buy_fill_price")
            or row["state"]["metadata"].get("broker_balance_snapshot_id")!=p["custody_snapshot_id"]
            or Decimal(row["state"]["metadata"]["broker_average_price_exact"])!=Decimal(p["broker_average_price_exact"])
            or row["state"]["metadata"].get("recovery_accounting_uncertain") is not False):
            return None
        if row["state"]["metadata"].get("post_tp1_exit_digest") is not None:
            from datetime import date
            from .decision_events import Scope
            from .tqqq_exit_ledger import first_exit
            meta=row["state"]["metadata"]
            if not isinstance(stage_tables,tuple) or len(stage_tables)!=2 or any(meta.get(k)!=p["cycle_after"]["metadata"].get(k) for k in
                ("post_tp1_exit_digest","post_tp1_residual","profit_stage","tp1_sold_qty")):return None
            ps=p["scope"];scope=Scope(ps[0],ps[1],date.fromisoformat(ps[2]),ps[3])
            if scope.market!="US" or scope.epoch!=ident["trading_epoch_id"] or sha256(scope.account.encode()).hexdigest()!=ident["account_id"]:return None
            stage=first_exit(c,buy.g,scope=scope,cycle=ident["lifecycle_id"],outcomes=stage_tables[0],events=stage_tables[1])
            if (stage.status!="TQQQ_FIRST_EXIT_VERIFIED" or stage.digest!=meta["post_tp1_exit_digest"]
                or stage.residual!=meta["post_tp1_residual"] or stage.qty!=meta["tp1_sold_qty"] or stage.stage+"_FILLED"!=meta["profit_stage"]):return None
        if not row["fill_complete"]:
            cancel=buy.g.cancel_proofs
            cr=c.execute(sa.select(cancel.c.filled,cancel.c.cancelled).where(cancel.c.attempt_id==row["attempt_id"])).one_or_none()
            if cr is None or tuple(cr)!=(row["filled_qty"],prior["qty"]-row["filled_qty"]):return None
        return row["state_digest"]
    except (KeyError,TypeError,ValueError,ArithmeticError):return None
