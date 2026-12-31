"""Single owned KODEX unit state, advanced atomically with exact fill delta.

No duplicate order or cash writer. Retain only the current strategy state for
this cycle. Native accounting consumes the actual delta once, including
partial fills; old V1 reservation without original state cannot be promoted.
"""
from dataclasses import asdict,fields,replace
from datetime import date,datetime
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


def advance_kr_infinite_unit(conn,buy,*,identity,res,obs,total,delta_qty,delta_cost,kr_stage_tables=None):
    try:
        payload=res["native_infinite_buy_proof"];data=payload["data"]
        if (payload["kind"]!="KR_INFINITE_NATIVE_ADD_V2" or kr_proof_digest(data)!=payload["digest"]
                or identity.strategy_owner!="KR_INFINITE" or identity.market!="KR" or res["symbol"]!="122630"
                or identity.action!="BUY:KR_INFINITE:UNIT:"+str(data["unit_no"])
                or data["identity"]!=_json(asdict(identity)) or data["qty"]!=res["qty"]):
            raise ValueError("original unit baseline missing")
        if data.get("completed_cycle") is not None:
            from .decision_events import Scope
            from .kr_infinite_cycle_close import linked_kr_successor_history
            scope=Scope("KR",data["scope"]["account"],identity.trade_date,identity.trading_epoch_id)
            if (not isinstance(kr_stage_tables,tuple) or len(kr_stage_tables)!=2
                or not linked_kr_successor_history(conn,buy,scope=scope,identity=identity,attempt_id=res["attempt_id"],
                    data=data,outcomes=kr_stage_tables[0],events=kr_stage_tables[1])):
                raise ValueError("predecessor original closure conflict")
        key=dict(market="KR",account=identity.account_id,epoch=identity.trading_epoch_id,cycle=identity.lifecycle_id)
        table=buy.kr_infinite_units
        old=conn.execute(sa.select(table).where(buy.g._where(table,key)).with_for_update()).mappings().one_or_none()
        baseline=_decode_state(data["native_state"]);unit=data["unit_no"]
        if (baseline.strategy_id!="KR_INFINITE_V1" or baseline.symbol!="122630" or baseline.cycle_id!=identity.lifecycle_id
                or baseline.units_used!=unit-1 or baseline.status is not (Status.READY if unit==1 else Status.ACTIVE)):
            raise ValueError("unit baseline identity")
        validate_invariants(baseline,data["holding"])
        if old is None:
            if res["filled_qty"] or res["filled_cost_micros"]:raise ValueError("prior native unit state missing")
            state=baseline
        elif old["attempt_id"]!=res["attempt_id"]:
            from .decision_events import Scope
            scope=Scope("KR",data["scope"]["account"],identity.trade_date,identity.trading_epoch_id)
            if (res["filled_qty"] or res["filled_cost_micros"] or not verify_next_kr_unit(conn,buy,scope=scope,proof_payload=payload,kr_stage_tables=kr_stage_tables)):
                raise ValueError("prior unit transition unproven")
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


def verified_terminal_unit(conn,buy,identity,res,kr_stage_tables=None,*,lock=True):
    try:
        payload=res["native_infinite_buy_proof"];data=payload["data"]
        if data.get("completed_cycle") is not None:
            from .decision_events import Scope
            from .kr_infinite_cycle_close import linked_kr_successor_history
            scope=Scope("KR",data["scope"]["account"],identity.trade_date,identity.trading_epoch_id)
            if (not isinstance(kr_stage_tables,tuple) or len(kr_stage_tables)!=2
                or not linked_kr_successor_history(conn,buy,scope=scope,identity=identity,attempt_id=res["attempt_id"],
                    data=data,outcomes=kr_stage_tables[0],events=kr_stage_tables[1])):return False
        key=dict(market="KR",account=identity.account_id,epoch=identity.trading_epoch_id,cycle=identity.lifecycle_id)
        table=buy.kr_infinite_units
        stmt=sa.select(table).where(buy.g._where(table,key))
        row=conn.execute(stmt.with_for_update() if lock else stmt).mappings().one_or_none()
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


def read_ready_prior_unit(conn,buy,*,scope,cycle,kr_stage_tables=None):
    """Exact completed predecessor for BUY: strictly before the new trade date."""
    return _read_proven_terminal_unit(conn,buy,scope=scope,cycle=cycle,
        kr_stage_tables=kr_stage_tables,same_day=False)


def read_same_day_terminal_unit_for_wait(conn,buy,*,scope,cycle,cash_snapshot_id,kr_stage_tables=None):
    """Current-date terminal BUY evidence solely for no-action retirement.

    Do not expose the predecessor digest or next-unit authority. The existing
    new-BUY wrapper retains its strictly-earlier trading-date contract.
    """
    result=_read_proven_terminal_unit(conn,buy,scope=scope,cycle=cycle,
        kr_stage_tables=kr_stage_tables,same_day=True)
    if (result is None or result["state"].last_buy_date!=scope.trading_date
            or result["cash_snapshot_id"]!=cash_snapshot_id):return None
    return {k:result[k] for k in ("state","portfolio_epoch","holding","orderable")}


def _read_proven_terminal_unit(conn,buy,*,scope,cycle,kr_stage_tables,same_day):
    """Bounded exact original receipt/cash/custody proof, no history scan."""
    from hashlib import sha256
    from trader.execution_state import SemanticActionIdentity
    from trader.settlement.core import ExactKRCumulativeBuyObservation,canonical_settlement_key,_evidence_id
    from trader.settlement.schema import applications,evidence
    from types import SimpleNamespace
    from .buy_settlement_inbox import buy_receipt_body
    from .settlement_inbox import _digest
    from .kr_buy_native_amount import verify_linked_native_buy_book
    from .kr_infinite_add import freeze_infinite_buy_intent
    try:
        account=sha256(scope.account.encode()).hexdigest()
        key=dict(market="KR",account=account,epoch=scope.epoch,cycle=cycle);table=buy.kr_infinite_units
        unit=conn.execute(sa.select(table).where(buy.g._where(table,key)).with_for_update()).mappings().one_or_none()
        if unit is None:return None
        r=conn.execute(sa.select(buy.reserved).where(buy.reserved.c.attempt_id==unit["attempt_id"]).with_for_update()).mappings().one_or_none()
        data=r["native_infinite_buy_proof"]["data"]
        if not r["terminal"] or r["filled_qty"]!=r["qty"] or data["scope"]["account"]!=scope.account:
            return None
        ident=SemanticActionIdentity(**(data["identity"]|{"trade_date":date.fromisoformat(data["identity"]["trade_date"])}))
        if (ident.lifecycle_id!=cycle or ident.trading_epoch_id!=scope.epoch or (ident.trade_date!=scope.trading_date if same_day else ident.trade_date>=scope.trading_date)
                or r["action_key"]!=ident.action_key or r["market"]!="KR" or r["account"]!=account
                or r["symbol"]!="122630" or r["epoch"]!=scope.epoch
                or not verified_terminal_unit(conn,buy,ident,r,kr_stage_tables)):
            return None
        cash=conn.execute(sa.select(buy.cash_refreshes).where(buy.cash_refreshes.c.attempt_id==r["attempt_id"])).mappings().one_or_none()
        physical=dict(market="KR",account=account,symbol="122630")
        custody=buy.g._locked(conn,buy.g.custody,physical,"holding")
        if (cash is None or cash["market"]!="KR" or cash["account"]!=account
                or not isinstance(cash["proof_digest"],str) or len(cash["proof_digest"])!=64
                or not cash["snapshot_id"] or cash["snapshot_id"]==cash["previous_snapshot_id"]
                or custody is None or custody["uncertain"] or custody["holding"]!=data["holding"]+r["filled_qty"]):
            return None
        g=buy.g
        if same_day:
            # The new no-action boundary additionally proves the current
            # native full terminal economic action, not merely a closed row.
            action=conn.execute(sa.select(g.actions).where(g.actions.c.action_key==ident.action_key)).mappings().one_or_none()
            attempt=conn.execute(sa.select(g.attempts).where(g.attempts.c.attempt_id==r["attempt_id"])).mappings().one_or_none()
            if (r["native_kr_order_required"] is not True or r["native_economics_mode"]!="KR_EXACT_CUMULATIVE_V1"
                    or r["infinite_trade_date"]!=scope.trading_date or r["currency"]!="KRW"
                    or r["terminal"] is not True or r["filled_qty"]!=r["qty"] or r["qty"]<=0
                    or cash["previous_snapshot_id"]==cash["snapshot_id"] or
                    any(ch not in "0123456789abcdef" for ch in cash["proof_digest"])
                    or action is None or attempt is None
                    or any(action[k]!=v for k,v in dict(env="practice",market="KR",account_id=account,
                        trading_epoch_id=scope.epoch,strategy_owner="KR_INFINITE",lifecycle_id=cycle,
                        action=ident.action,trade_date=scope.trading_date).items())
                    or ident.action_instance is not None or action["action_instance"] is not None
                    or action["action_state"]!="SATISFIED" or action["active_attempt_id"] is not None
                    or action["target_qty"]!=r["qty"] or action["cumulative_filled_qty"]!=r["qty"]
                    or action["remaining_target_qty"]!=0 or attempt["attempt_state"]!="FILLED"
                    or attempt["authoritative"] is not True or attempt["action_key"]!=ident.action_key
                    or attempt["client_order_key"]!=r["client_key"] or attempt["requested_qty"]!=r["qty"]
                    or attempt["cumulative_filled_qty"]!=r["qty"]):return None
        ack=conn.execute(sa.select(g.ack_bindings).where(g.ack_bindings.c.attempt_id==r["attempt_id"])).mappings().one_or_none()
        j=conn.execute(sa.select(g.dispatch_journal).where(g.dispatch_journal.c.attempt_id==r["attempt_id"])).mappings().one_or_none()
        if (ack is None or j is None or j["action_key"]!=ident.action_key or j["writer_term"]!=r["writer_term"]
                or j["status"] not in ("POSSIBLE_SEND","FAKE_ACK_LOST","FAKE_ACK_OBSERVED")
                or ack["market"]!="KR" or ack["account"]!=account or ack["symbol"]!="122630" or ack["side"]!="BUY"
                or ack["client_key"]!=r["client_key"] or ack["trade_date"]!=ident.trade_date or ack["exchange"]!="KRX"
                or freeze_infinite_buy_intent(r["native_infinite_buy_proof"],identity=ident,symbol="122630",
                    attempt_id=r["attempt_id"],client_key=r["client_key"],requested_qty=r["qty"],
                    submitted_at=datetime.fromisoformat(j["kr_native_intent"]["submitted_at"]))!=j["kr_native_intent"]):
            return None
        ns=SimpleNamespace(env="practice",market="KR",account_scope=account,trading_epoch_id=scope.epoch,
            strategy_owner="KR_INFINITE",position_cycle_id=cycle,client_order_key=r["client_key"],
            side="BUY",broker_trade_date=ident.trade_date,exchange="KRX")
        lk=canonical_settlement_key(ns)
        a,b=applications,evidence
        z=conn.execute(sa.select(a,b).select_from(a.outerjoin(b,b.c.evidence_id==a.c.last_evidence_id))
            .where(a.c.settlement_key==lk)).mappings().one_or_none()
        amount=Decimal(r["filled_cost_micros"])/1_000_000
        if (z is None or z[a.c.applied_qty]!=r["qty"] or z[a.c.priced_qty]!=r["qty"] or z[a.c.applied_notional]!=amount
                or (same_day and z[a.c.requested_qty]!=r["qty"])
                or z[a.c.price_status]!="CONFIRMED" or z[a.c.settlement_status]!="SETTLED" or z[a.c.currency]!="KRW"
                or any(z[a.c[col]]!=value for col,value in vars(ns).items())
                or any(z[b.c[col]]!=value for col,value in vars(ns).items())
                or z[b.c.confirmed_cumulative_qty]!=r["qty"] or z[b.c.broker_order_no]!=ack["broker_order_no"]
                or z[b.c.evidence_type]!="KIS_ORDER_CUMULATIVE_ACTUAL" or z[b.c.currency]!="KRW"):
            return None
        obs=ExactKRCumulativeBuyObservation("practice","KR",account,scope.epoch,"KR_INFINITE",cycle,
            r["client_key"],ident.trade_date,"KRX",ack["broker_order_no"],"BUY",r["qty"],r["qty"],
            "KIS_ORDER_CUMULATIVE_ACTUAL",z[b.c.evidence_digest],"KRW",execution_price=amount/r["qty"],cumulative_notional=amount)
        body=buy_receipt_body(ident,"122630",r["attempt_id"],obs);digest=_digest(body)
        rec=conn.execute(sa.select(g.receipts).where(g.receipts.c.digest==digest,g.receipts.c.attempt_id==r["attempt_id"],
            g.receipts.c.state=="APPLIED")).mappings().one_or_none()
        if (z[b.c.evidence_id]!=_evidence_id(obs) or z[b.c.settlement_key]!=lk or rec is None or rec["body"]!=body
                or not verify_linked_native_buy_book(rec["native_kr_book_proof"],identity=ident,symbol="122630",obs=obs,
                    ack=ack,intent=j["kr_native_intent"])):
            return None
        state=_decode_state(unit["state"]);meta=dict(state.metadata)
        meta.pop("fill_balance_pending",None);meta.pop("fill_balance_pending_attempts",None)
        result=dict(state=replace(state,metadata=meta),prior_attempt=r["attempt_id"],prior_unit=unit["unit_no"],
            portfolio_epoch=unit["portfolio_epoch"],holding=custody["holding"],orderable=custody["orderable"],
            proof_digest=kr_proof_digest([unit["state_digest"],digest,cash["proof_digest"],custody["snapshot_id"],custody["revision"]]))
        if same_day:result["cash_snapshot_id"]=cash["snapshot_id"]
        return result
    except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,SettlementConflict):return None


def verify_next_kr_unit(conn,buy,*,scope,proof_payload,kr_stage_tables=None):
    """Verify source economics match the prior completed native unit."""
    try:
        data=proof_payload["data"]
        if proof_payload["kind"]!="KR_INFINITE_NATIVE_ADD_V2" or kr_proof_digest(data)!=proof_payload["digest"]:return False
        prior=read_ready_prior_unit(conn,buy,scope=scope,cycle=data["identity"]["lifecycle_id"],kr_stage_tables=kr_stage_tables)
        if prior is None:return False
        current=_decode_state(data["native_state"]);old=prior["state"]
        # Verified current regime/age may be recomputed by the native caller;
        # allocation, unit counts, cost and last-fill coordinates never change
        # merely because a new trading day has started.
        fields=("strategy_id","symbol","cycle_id","cycle_start_date","allocated_capital_krw","unit_krw",
            "core_filled_notional","reserve_filled_notional","units_used","core_units_used","reserve_units_used",
            "last_buy_date","last_buy_price","last_exit_date","reserve_unlocked","crash_seen","recovery_probe_done")
        return (all(getattr(current,k)==getattr(old,k) for k in fields) and current.status is Status.ACTIVE
            and data["unit_no"]==old.units_used+1 and prior["portfolio_epoch"]==data["portfolio_epoch_id"]
            and data.get("prior_unit_digest")==prior["proof_digest"]
            and data["holding"]==prior["holding"] and data["orderable"]==prior["orderable"]
            and not current.metadata.get("fill_balance_pending") and not current.metadata.get("pending_profit_stage")
            and str(current.metadata.get("profit_stage") or "NONE").upper()=="NONE")
    except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):return False
