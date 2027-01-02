"""Read-only isolated DA historical first-leg proof, no retry/order authority."""
from __future__ import annotations
from dataclasses import dataclass
from datetime import datetime,timedelta,timezone
from decimal import Decimal
from zoneinfo import ZoneInfo
import json
import sqlalchemy as sa
from trader.db.schema import schema_for_engine
from trader.kr.native_cumulative_amount import audit_native_sell_amount,exact_pair,exact_decimal
from trader.reconcile_kis import _verified_kr_cumulative_sell_evidence
from trader.kr.hard_exit_logical_initial_fixture import roots,arms,_canonical,_digest
from trader.kr.hard_exit_balance_source import HardExitBalanceProof
KST=ZoneInfo("Asia/Seoul")
@dataclass(frozen=True)
class PriorNativeLineage:
    action_key:str
    attempt_id:str
    client_key:str
    proof_sha:str
    target:int
    fulfilled:int
    remaining:int
    native_amount:str

def _stamp(value):
    if isinstance(value,str):value=datetime.fromisoformat(value.replace("Z","+00:00"))
    if not isinstance(value,datetime) or value.tzinfo is None:raise ValueError("DATE_UNPROVEN")
    return value
def _idcol(col,value):return sa.cast(col,sa.String)==str(value)
def _current(mode,runtime,proof):
    return (type(proof) is HardExitBalanceProof and runtime.orders_repo.engine is mode.engine
        and runtime.kis._current_hard_exit_balance_proof(runtime._balance_snapshot,runtime._balance_snapshot_source,mode.code)==proof
        and proof.symbol==mode.code and proof.account_sha==mode.scope[1] and proof.holding==proof.orderable>0)
def inspect_prior(mode,runtime,proof,identity,conn):
    """Only selected fixture positive full cumulative leg; no broad generic fallback.

    All reads in exact supplied private transaction, no writes. Current source
    rechecked before/after. PostgreSQL order→subsequent reads only; no claim of
    cross-process source or final physical order atomicity.
    """
    def require(x,reason):
        if not x:raise ValueError(reason)
    try:
        require(conn.engine is mode.engine and conn.in_transaction() and _current(mode,runtime,proof),"SOURCE_CURRENT")
        require(mode.recognizes(identity) and identity.action=="SELL:HARD_STOP:FULL_EXIT" and identity.action_instance is None,"IDENTITY")
        s=schema_for_engine(mode.engine);o=s.orders;f=s.fills;p=s.positions;a=s.execution_claims;t=s.execution_attempts
        root=conn.execute(sa.select(roots).where(roots.c.action_key==identity.action_key)).mappings().one_or_none()
        arm=conn.execute(sa.select(arms).where(arms.c.action_key==identity.action_key)).mappings().one_or_none()
        require(root is not None and arm is not None,"SELECTED_ROOT")
        body=json.loads(root["body"])
        require(_digest(body)==root["body_sha"] and root["scope"]==mode.scope_sha and body["scope"]==list(mode.scope)
            and body["portfolio"]==mode.portfolio and body["code"]==mode.code and body["action"]==identity.action_key
            and body["attempt"]==root["attempt_id"] and body["client"]==root["client_key"] and body["kind"]=="VALIDATION_INITIAL_ONLY"
            and root["target"]==body["target"] and root["physical"]==body["physical"]
            and arm["root_sha"]==root["body_sha"] and arm["attempt_id"]==root["attempt_id"] and arm["state"]=="POSSIBLE_SEND","ROOT_BODY")
        logical,physical=root["target"],root["physical"]
        require(logical>physical>0 and proof.holding==logical-physical,"RESIDUAL")
        historic=body["source"]
        require(historic["account_sha"]==proof.account_sha and historic["scope_digest"]==proof.scope_digest and historic["symbol"]==proof.symbol
            and historic["holding"]==logical and historic["orderable"]==physical
            and historic["generation"]!=list(proof.generation) and not set(historic["page_ids"])&set(proof.page_ids)
            and _stamp(proof.earliest_at)>_stamp(historic["latest_at"]),"NEW_SOURCE")
        epoch=conn.execute(sa.select(s.trading_epochs).where(_idcol(s.trading_epochs.c.trading_epoch_id,mode.epoch),
            s.trading_epochs.c.env=="practice",s.trading_epochs.c.account_id==mode.account,s.trading_epochs.c.status=="ACTIVE")).mappings().one_or_none()
        port=conn.execute(sa.select(s.portfolio_epochs).where(_idcol(s.portfolio_epochs.c.portfolio_epoch_id,mode.portfolio),
            _idcol(s.portfolio_epochs.c.trading_epoch_id,mode.epoch),s.portfolio_epochs.c.env=="practice",
            s.portfolio_epochs.c.account_id==mode.account,s.portfolio_epochs.c.strategy=="pb1_pullback_close",
            s.portfolio_epochs.c.sid==1,s.portfolio_epochs.c.mode==1,s.portfolio_epochs.c.status=="ACTIVE")).mappings().one_or_none()
        require(epoch is not None and port is not None,"ACTIVE_EPOCH")
        order=conn.execute(sa.select(o).where(_idcol(o.c.order_id,body["order_id"])).with_for_update(nowait=True)).mappings().one_or_none()
        require(order is not None,"ORDER_MISSING")
        req=order["request_json"];ack=order["response_json"]
        require(type(req) is dict and type(ack) is dict,"ORDER_REQUEST_SHAPE")
        # Exact original current reconciliation appends these two documented
        # observation keys; never ignore unverified arbitrary fields or legacy.
        obs_keys={"_reconcile_observation","_reconcile_observation_history"}
        require("_reconcile_observation_legacy" not in req and obs_keys.issubset(req),"ORDER_OBSERVATION_SHAPE")
        base_req={k:v for k,v in req.items() if k not in obs_keys}
        require(_digest(base_req)==body["request_sha"]
            and order["client_order_key"]==root["client_key"] and order["env"]=="practice" and order["code"]==mode.code
            and order["strategy"]=="pb1_pullback_close" and order["sid"]==1 and order["mode"]==1 and order["side"]=="SELL"
            and order["market"]=="J" and order["ord_type"]=="MARKET" and str(order["run_id"])==body["run_id"]
            and str(order["position_cycle_id"])==mode.cycle and str(order["portfolio_epoch_id"])==mode.portfolio
            and str(order["trading_epoch_id"])==mode.epoch and order["stage"]=="FULL_EXIT" and order["status"]=="FILLED"
            and order["qty"]==physical and req.get("semantic_action")==identity.action and req.get("strategy_owner")=="PB1"
            and req.get("exit_reason")=="EXIT_HARD_STOP" and req.get("position_lifecycle_id")==mode.cycle,"ORDER_IDENTITY")
        odno=order["kis_odno"]
        require(type(odno) is str and odno.isascii() and odno.isdigit() and int(odno)>0 and order["broker_order_id"]==odno
            and type(ack.get("output")) is dict and ack["output"].get("ODNO")==odno and ack.get("rt_cd")=="0"
            and str(ack.get("source_order_id"))==str(order["order_id"]) and ack.get("source_client_order_key")==root["client_key"],"ACK_IDENTITY")
        # Exact scoped inventory; any other order, application/fill or semantic
        # root in this single-original-SELL selected diagnostic denies.
        other_orders=conn.execute(sa.select(o.c.order_id).where(o.c.env=="practice",sa.or_(
            o.c.client_order_key==root["client_key"],sa.and_(o.c.side=="SELL",_idcol(o.c.position_cycle_id,mode.cycle),_idcol(o.c.trading_epoch_id,mode.epoch)),
            sa.and_(sa.or_(sa.func.ltrim(sa.func.trim(o.c.kis_odno),"0")==odno.lstrip("0"),
                sa.func.ltrim(sa.func.trim(o.c.broker_order_id),"0")==odno.lstrip("0")),_idcol(o.c.trading_epoch_id,mode.epoch))))).scalars().all()
        require(len(other_orders)==1 and str(other_orders[0])==str(order["order_id"]),"ORDER_INVENTORY")
        position=conn.execute(sa.select(p).where(_idcol(p.c.position_id,body["position_id"]),p.c.env=="practice",
            p.c.strategy=="pb1_pullback_close",p.c.sid==1,p.c.mode==1,p.c.market=="J",p.c.code==mode.code,_idcol(p.c.position_cycle_id,mode.cycle),
            _idcol(p.c.portfolio_epoch_id,mode.portfolio),_idcol(p.c.trading_epoch_id,mode.epoch),p.c.status=="OPEN")).mappings().one_or_none()
        require(position is not None and position["qty"]==proof.holding,"POSITION_RESIDUAL")
        when=_stamp(order["submitted_at"]);intent=_stamp(req["order_intent_ts"]);ack_at=_stamp(order["acked_at"])
        day=when.astimezone(KST).strftime("%Y%m%d")
        expected=f"KR_KIS_CUM:{mode.scope[1]}:{day}:{odno}:{mode.code}:SELL"
        fills=conn.execute(sa.select(f).where(sa.or_(_idcol(f.c.order_id,order["order_id"]),
            f.c.broker_fill_id==expected,f.c.trade_id==expected,sa.and_(f.c.env=="practice",f.c.side=="SELL",
            _idcol(f.c.position_cycle_id,mode.cycle),_idcol(f.c.trading_epoch_id,mode.epoch))))).mappings().all()
        require(len(fills)==1,"FILL_INVENTORY");fill=fills[0]
        meta=fill["fill_meta_json"];raw=fill["raw_json"]
        require(type(meta) is dict and type(raw) is dict and type(raw.get("kis_response")) is dict,"FILL_RAW")
        native=raw["kis_response"]
        require(fill["broker_fill_id"]==expected and fill["trade_id"]==expected and fill["qty"]==physical
            and meta.get("evidence_kind")=="KIS_ORDER_CUMULATIVE_EXECUTION" and meta.get("fill_source")=="daily_ccld_order_cumulative"
            and meta.get("has_broker_individual_trade_id") is False and native.get("cncl_yn")=="N"
            and native.get("ord_stat_cd")=="FILLED" and native.get("ord_qty")==str(physical)
            and native.get("pdno")==mode.code and native.get("sll_buy_dvsn_cd")=="01" and native.get("odno")==odno
            and native.get("ord_dt")==day,"NATIVE_IDENTITY")
        history=req["_reconcile_observation_history"];latest=req["_reconcile_observation"]
        require(type(history) is list and len(history)==1 and type(history[0]) is dict and type(latest) is dict,"ORDER_OBSERVATION_HISTORY")
        for obs in (history[0],latest):
            require(set(obs)==set(base_req)|{"kis_row"} and {k:v for k,v in obs.items() if k!="kis_row"}==base_req and type(obs["kis_row"]) is dict,"ORDER_OBSERVATION_BASE")
        require(latest["kis_row"]==native,"ORDER_OBSERVATION_LATEST")
        old_raw=history[0]["kis_row"]
        require(all(old_raw.get(k)==native.get(k) for k in ("pdno","sll_buy_dvsn_cd","odno","ord_dt","ord_tmd","ord_qty","market","cncl_yn"))
            and old_raw.get("ord_stat_cd")=="PARTIAL_FILLED","ORDER_OBSERVATION_PRIOR_SCOPE")
        for observed in (old_raw,native):
            require(all(k not in observed or observed[k]==v for k,v in (("ODNO",odno),("ordno",odno),("code",mode.code),("stck_shrn_iscd",mode.code))),"ORDER_OBSERVATION_ALIAS")
        old_pair=exact_pair(old_raw,physical);new_pair=exact_pair(native,physical)
        require(old_pair is not None and new_pair is not None and 0<old_pair[0]<new_pair[0]==physical and 0<old_pair[1]<new_pair[1],"ORDER_OBSERVATION_MONOTONE")
        for key in ("pdno","sll_buy_dvsn_cd","odno","ord_dt","ord_tmd","ord_qty","tot_ccld_qty","tot_ccld_amt","avg_prvs","cncl_yn","ord_stat_cd"):
            require(ack.get(key)==native.get(key),"RAW_ACK_DISAGREE")
        for key,expected_value in (("ODNO",odno),("ordno",odno),("code",mode.code),("stck_shrn_iscd",mode.code)):
            require(key not in native or native[key]==expected_value,"RAW_ALIAS_DISAGREE")
        native_at=datetime.strptime(native["ord_dt"]+native["ord_tmd"],"%Y%m%d%H%M%S").replace(tzinfo=KST)
        # Native order timestamp only (one-second granularity), not execution
        # time. NEW local fake callback generated it at real callback clock.
        require(intent<=when<=ack_at and intent<native_at+timedelta(seconds=1) and native_at<=when
            and _stamp(proof.earliest_at)>ack_at,"NATIVE_ORDER_CHRONOLOGY")
        pair=exact_pair(native,physical)
        require(pair is not None and pair[0]==physical,"NATIVE_AMOUNT")
        amount=pair[1]
        old_native=_verified_kr_cumulative_sell_evidence(old_raw,source_order=dict(order),side="SELL",trade_date=when.astimezone(KST).date(),kis_odno=odno,env="practice")
        require(old_native is not None and old_native["qty"]==old_pair[0] and old_native["evidence_id"]==expected and exact_decimal(old_native["notional"])==old_pair[1],"ORDER_OBSERVATION_NATIVE_PRIOR")
        prior_native=_verified_kr_cumulative_sell_evidence(native,source_order=dict(order),side="SELL",
            trade_date=when.astimezone(KST).date(),kis_odno=odno,env="practice")
        require(prior_native is not None and prior_native["qty"]==physical and prior_native["evidence_id"]==expected
            and exact_decimal(prior_native["notional"])==amount and ack.get("applied_broker_fill_ids")==[expected],"NATIVE_ORIGINAL_HELPER")
        # Existing exact original read-only audit derives native amount and
        # verifies actual position watermark. No timestamp restamp or fallback.
        audit=audit_native_sell_amount(dict(order)|{"scope_account":epoch["account_id"]},[dict(fill)],dict(position),account=mode.account)
        require(audit.get("reason") is None and audit["qty"]==physical and Decimal(audit["notional"])==amount,"ORIGINAL_AUDIT:"+str(audit.get("reason")))
        acts=conn.execute(sa.select(a).where(a.c.env=="practice",a.c.account_id==mode.scope[1],a.c.market=="KR",
            a.c.trading_epoch_id==mode.epoch,a.c.strategy_owner=="PB1",a.c.lifecycle_id==mode.cycle)).mappings().all()
        require(len(acts)==1,"ACTION_INVENTORY");act=acts[0]
        require(act["action_key"]==identity.action_key and act["action"]==identity.action and act["action_instance"] is None
            and act["target_qty"]==logical and act["cumulative_filled_qty"]==physical and act["remaining_target_qty"]==proof.holding
            and act["active_attempt_id"] is None and act["action_state"]=="PARTIALLY_SATISFIED","ACTION_AGGREGATE")
        tries=conn.execute(sa.select(t).where(sa.or_(t.c.action_key==identity.action_key,t.c.client_order_key==root["client_key"],
            t.c.attempt_id==root["attempt_id"]))).mappings().all()
        require(len(tries)==1,"ATTEMPT_INVENTORY");attempt=tries[0]
        require(attempt["attempt_id"]==root["attempt_id"] and attempt["client_order_key"]==root["client_key"]
            and attempt["action_key"]==identity.action_key and attempt["attempt_no"]==1 and attempt["requested_qty"]==physical
            and attempt["cumulative_filled_qty"]==physical and attempt["attempt_state"]=="FILLED" and attempt["authoritative"] is True,"ATTEMPT_TERMINAL")
        require(_current(mode,runtime,proof),"SOURCE_AFTER_READ")
        digest=_digest(dict(root=root["body_sha"],arm=arm["token"],order=dict(req=req,ack=ack,id=str(order["order_id"]),
            submitted=when.isoformat(),acked=ack_at.isoformat()),fill=dict(id=str(fill["fill_id"]),meta=meta,raw=raw,
            qty=physical,amount=str(amount),fee=str(fill["fee"]),tax=str(fill["tax"])),
            position=dict(id=str(position["position_id"]),qty=position["qty"],meta=position["position_meta"]),
            proof=audit,source=proof.body_digest,act=(logical,physical,proof.holding),attempt=root["attempt_id"]))
        return PriorNativeLineage(identity.action_key,root["attempt_id"],root["client_key"],digest,logical,physical,proof.holding,str(amount)),None
    except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError) as err:
        return None,str(err)[:160]
