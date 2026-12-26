"""Single owned KODEX unit state, advanced atomically with exact fill delta.

No duplicate order or cash writer. Retain only the current strategy state for
this cycle. Native accounting consumes the actual delta once, including
partial fills; old V1 reservation without original state cannot be promoted.
"""
from dataclasses import asdict,fields
from datetime import date
from decimal import Decimal
import sqlalchemy as sa

from trader.kr.infinite.models import State,Status,OrderIntent,BrokerOrderState
from trader.kr.infinite.accounting import apply_confirmed_fill,validate_invariants
from trader.settlement.core import SettlementConflict
from .kr_infinite_protection import _json
from .kr_pb1_native_proposal import kr_proof_digest


def _decode_state(raw):
    if not isinstance(raw,dict) or set(raw)!={f.name for f in fields(State)}:
        raise ValueError("native strategy state shape")
    d=dict(raw)
    for k in ("cycle_start_date","cycle_complete_date","last_buy_date","last_exit_date"):
        if d[k] is not None:d[k]=date.fromisoformat(d[k])
    for k in ("allocated_capital_krw","unit_krw","core_filled_notional","reserve_filled_notional"):
        d[k]=Decimal(str(d[k]))
    if d["last_buy_price"] is not None:d["last_buy_price"]=float(d["last_buy_price"])
    d["status"]=Status(d["status"])
    return State(**d)


def advance_kr_infinite_unit(conn,buy,*,identity,res,obs,total,delta_qty,delta_cost):
    try:
        payload=res["native_infinite_buy_proof"];data=payload["data"]
        if (payload["kind"]!="KR_INFINITE_NATIVE_ADD_V2" or kr_proof_digest(data)!=payload["digest"]
                or identity.strategy_owner!="KR_INFINITE" or identity.market!="KR" or res["symbol"]!="122630"
                or identity.action!="BUY:KR_INFINITE:UNIT:"+str(data["unit_no"])
                or data["identity"]!=_json(asdict(identity)) or data["qty"]!=res["qty"]):
            raise ValueError("original unit baseline missing")
        key=dict(market="KR",account=identity.account_id,epoch=identity.trading_epoch_id,cycle=identity.lifecycle_id)
        table=buy.kr_infinite_units
        old=conn.execute(sa.select(table).where(buy.g._where(table,key)).with_for_update()).mappings().one_or_none()
        baseline=_decode_state(data["native_state"]);unit=data["unit_no"]
        if (baseline.strategy_id!="KR_INFINITE_V1" or baseline.symbol!="122630" or baseline.cycle_id!=identity.lifecycle_id
                or baseline.units_used!=unit-1 or baseline.status is not Status.ACTIVE):
            raise ValueError("unit baseline identity")
        validate_invariants(baseline,data["holding"])
        if old is None:
            if res["filled_qty"] or res["filled_cost_micros"]:raise ValueError("prior native unit state missing")
            state=baseline
        else:
            if (old["attempt_id"]!=res["attempt_id"] or old["unit_no"]!=unit or old["portfolio_epoch"]!=data["portfolio_epoch_id"]
                    or old["reservation_proof_digest"]!=payload["digest"] or old["terminal"]
                    or old["filled_qty"]!=res["filled_qty"] or old["filled_cost_micros"]!=res["filled_cost_micros"]
                    or kr_proof_digest(old["state"])!=old["state_digest"]):
                raise ValueError("prior native unit state conflict")
            state=_decode_state(old["state"])
            if state.units_used!=unit:raise ValueError("unit progression conflict")
        intent=OrderIntent(0,identity.lifecycle_id,identity.trade_date,
            "RECOVERY" if data["native_reason"]=="RECOVERY_PROBE" else "BUY",res["client_key"],res["qty"],
            broker_order_id=obs.broker_order_no,filled_qty=res["filled_qty"],
            filled_notional_krw=Decimal(res["filled_cost_micros"])/1_000_000,unit_sequence=unit)
        full=obs.cumulative_qty==res["qty"]
        broker=BrokerOrderState("FILLED" if full else "PARTIALLY_FILLED",obs.cumulative_qty,
            Decimal(total)/1_000_000,float(obs.execution_price))
        new,qty,amount=apply_confirmed_fill(state,intent,broker,identity.trade_date)
        reserve=unit>30;total_krw=Decimal(total)/1_000_000
        expected_core=baseline.core_filled_notional+(Decimal(0) if reserve else total_krw)
        expected_reserve=baseline.reserve_filled_notional+(total_krw if reserve else Decimal(0))
        if (qty!=delta_qty or Decimal(str(amount))*1_000_000!=delta_cost or new.units_used!=unit
                or new.core_units_used!=baseline.core_units_used+(0 if reserve else 1)
                or new.reserve_units_used!=baseline.reserve_units_used+(1 if reserve else 0)
                or new.core_filled_notional!=expected_core or new.reserve_filled_notional!=expected_reserve
                or new.last_buy_date!=identity.trade_date
                or new.core_units_used+new.reserve_units_used!=unit
                or Decimal(str(new.filled_notional))!=Decimal(str(baseline.filled_notional))+Decimal(total)/1_000_000
                or not new.metadata.get("fill_balance_pending")):
            raise ValueError("native unit accounting delta conflict")
        validate_invariants(new,data["holding"]+obs.cumulative_qty)
        raw=_json(asdict(new))
        values=dict(portfolio_epoch=data["portfolio_epoch_id"],attempt_id=res["attempt_id"],unit_no=unit,
            filled_qty=obs.cumulative_qty,filled_cost_micros=total,terminal=full,state=raw,
            state_digest=kr_proof_digest(raw),reservation_proof_digest=payload["digest"])
        if old is None:conn.execute(table.insert().values(**key,**values))
        else:conn.execute(table.update().where(buy.g._where(table,key)).values(**values))
    except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError) as exc:
        raise SettlementConflict("KR_INF_NATIVE_UNIT_ACCOUNTING_UNPROVEN") from exc


def verified_terminal_unit(conn,buy,identity,res):
    try:
        payload=res["native_infinite_buy_proof"];data=payload["data"]
        key=dict(market="KR",account=identity.account_id,epoch=identity.trading_epoch_id,cycle=identity.lifecycle_id)
        table=buy.kr_infinite_units
        row=conn.execute(sa.select(table).where(buy.g._where(table,key)).with_for_update()).mappings().one_or_none()
        state=_decode_state(row["state"]);baseline=_decode_state(data["native_state"])
        total=Decimal(res["filled_cost_micros"])/1_000_000;reserve=data["unit_no"]>30
        return (state.cycle_id==baseline.cycle_id==identity.lifecycle_id and state.status is Status.ACTIVE
            and state.last_buy_date==identity.trade_date and state.metadata.get("fill_balance_pending") is True
            and state.core_units_used==baseline.core_units_used+(0 if reserve else 1)
            and state.reserve_units_used==baseline.reserve_units_used+(1 if reserve else 0)
            and state.core_filled_notional==baseline.core_filled_notional+(Decimal(0) if reserve else total)
            and state.reserve_filled_notional==baseline.reserve_filled_notional+(total if reserve else Decimal(0))
            and row["attempt_id"]==res["attempt_id"] and row["portfolio_epoch"]==data["portfolio_epoch_id"]
            and row["unit_no"]==data["unit_no"]==state.units_used and row["terminal"] is True
            and row["filled_qty"]==res["filled_qty"]==res["qty"] and row["filled_cost_micros"]==res["filled_cost_micros"]
            and row["reservation_proof_digest"]==payload["digest"] and kr_proof_digest(row["state"])==row["state_digest"])
    except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):return False
