"""Read-only TQQQ protective evaluation with exact native cycle proof.

No state recovery, repository writes, broker order, cancellation, or BUY
intent. This observer can request a canonical wake, never authorize SELL.
"""
from __future__ import annotations

from copy import deepcopy
from dataclasses import fields, replace
from datetime import date
from decimal import Decimal, InvalidOperation
import math

from .config import InfiniteConfig
from .models import Action, InfiniteState, PositionSnapshot, Status
from .risk_adapter import effective_regime
from .strategy import evaluate


def _unknown(reason):
    return {"status":"UNKNOWN_INPUT","reason":reason,"strategy_owner":"TQQQ_INFINITE",
            "symbol":"TQQQ","order_authorized":False,"wake_requested":False}


def _decimal(value):
    if isinstance(value,bool):
        raise ValueError("boolean numeric")
    n=Decimal(str(value))
    if not n.is_finite():
        raise ValueError("nonfinite")
    return n


def _qty(value):
    n=_decimal(value)
    if n<0 or n!=n.to_integral_value():
        raise ValueError("quantity")
    return int(n)


def _object(value):
    if not isinstance(value,dict):
        raise ValueError("JSON object required")
    return value


def _number(value):
    token=str(value or "").strip()
    if not token.isascii() or not token.isdigit() or int(token)<=0:
        raise ValueError("broker order number")
    return str(int(token))


def _scope(scope):
    return (scope.get("env")=="practice" and scope.get("market")=="US"
            and bool(scope.get("account_id")) and bool(scope.get("trading_epoch_id")))


def _state_from_row(row):
    values={f.name:row[f.name] for f in fields(InfiniteState) if f.name in row}
    values["status"]=Status(values["status"])
    for key in ("anchor_price","core_filled_notional","reserve_filled_notional"):
        if values.get(key) is not None:
            values[key]=float(values[key])
    values["metadata"]=deepcopy(_object(values["metadata"]))
    return InfiniteState(**values).validate()


def read_native_cycle(engine, scope):
    """Coherent PostgreSQL read-only snapshot. Explicit practice scope only.

    Every original fill is fetched with its intent/order/attempt/claim, even
    when a LEFT join is missing. Unrelated active TQQQ orders remain fences.
    Caller must supply the current authenticated execution-claim scope.
    """
    if not _scope(scope):
        raise ValueError("TQQQ_SCOPE_UNVERIFIED")
    from sqlalchemy import text
    params={"epoch":scope["trading_epoch_id"],"account":scope["account_id"]}
    with engine.connect() as conn:
        # READ ONLY prevents accidental DML; repeatable read prevents a mixed
        # state/fill/pending snapshot from a parallel canonical writer.
        if conn.dialect.name=="postgresql":
            conn=conn.execution_options(isolation_level="REPEATABLE READ")
        with conn.begin():
            if conn.dialect.name=="postgresql":
                conn.execute(text("SET TRANSACTION READ ONLY"))
            states=conn.execute(text("""
                SELECT s.* FROM us_tqqq_infinite_state s
                JOIN trading_epochs e ON e.trading_epoch_id=s.trading_epoch_id
                WHERE s.trading_epoch_id=:epoch AND e.env='practice' AND e.status='ACTIVE'
                    AND s.strategy_id='TQQQ_INFINITE_V3' AND s.symbol='TQQQ'
                LIMIT 2
            """),params).mappings().all()
            if len(states)!=1 or not states[0].get("cycle_id"):
                raise ValueError("TQQQ_NATIVE_STATE_UNVERIFIED")
            state=dict(states[0]); params["cycle"]=state["cycle_id"]
            params["prefix"]="TQQQ_INF_V3:"+state["cycle_id"]+":%"
            # The current exact cycle may coexist with legacy history. Any
            # active same-symbol order/claim in the epoch is conservatively
            # unresolved, regardless of a cached state/profit label.
            pending=conn.execute(text("""
                SELECT 1 FROM us_orders
                WHERE symbol='TQQQ' AND trading_epoch_id=:epoch
                  AND (status IS NULL OR status NOT IN ('FILLED','CANCELLED','REJECTED','EXPIRED'))
                UNION ALL
                SELECT 1 FROM us_execution_claims
                WHERE trading_epoch_id=:epoch AND strategy_owner='TQQQ_INFINITE'
                  AND (action_state IS NULL OR action_state NOT IN ('SATISFIED','ABANDONED','ABANDONED_PRE_SUBMIT'))
                LIMIT 1
            """),params).first()
            rows=conn.execute(text("""
                SELECT f.fill_idempotency_key AS fill_id,f.client_order_key AS fill_key,
                    f.trade_date,f.side,f.qty,f.price_usd,f.order_no AS fill_no,
                    f.account_id AS fill_account,f.meta AS fill_meta,
                    i.client_order_key AS intent_key,i.strategy AS intent_strategy,i.trade_date AS intent_day,
                    i.account_id AS intent_account,i.meta AS intent_meta,
                    o.client_order_key AS order_key,o.order_no AS order_no,o.trade_date AS order_day,
                    o.account_id AS order_account,o.env AS order_env,o.status AS order_status,
                    o.qty_requested,o.qty_filled,o.dry_run,o.meta AS order_meta,
                    a.attempt_id,a.attempt_state,a.authoritative,a.cumulative_filled_qty,
                    c.action_key,c.env AS claim_env,c.market AS claim_market,
                    c.account_id AS claim_account,c.trading_epoch_id AS claim_epoch,
                    c.strategy_owner AS claim_owner,c.lifecycle_id AS claim_cycle,c.action_state,c.trade_date AS claim_day
                FROM us_fills f
                LEFT JOIN us_order_intents i ON i.client_order_key=f.client_order_key
                    AND i.trading_epoch_id=f.trading_epoch_id AND i.symbol=f.symbol AND i.side=f.side
                LEFT JOIN us_orders o ON o.client_order_key=f.client_order_key
                    AND o.trading_epoch_id=f.trading_epoch_id AND o.symbol=f.symbol AND o.side=f.side
                LEFT JOIN us_execution_attempts a ON a.client_order_key=f.client_order_key
                LEFT JOIN us_execution_claims c ON c.action_key=a.action_key
                WHERE f.trading_epoch_id=:epoch AND f.symbol='TQQQ'
                    AND f.client_order_key LIKE :prefix
                ORDER BY f.trade_date, f.filled_at, f.created_at, f.id
                LIMIT 513
            """),params).mappings().all()
            return {"scope":deepcopy(scope),"state":state,"rows":[dict(r) for r in rows],
                    "pending":pending is not None}


def _prove_native_cycle(proof, scope, broker_qty):
    if proof.get("scope")!=scope or proof.get("pending") is not False:
        raise ValueError("scope_or_pending_unverified")
    state_row=_object(proof.get("state"))
    if state_row.get("trading_epoch_id")!=scope["trading_epoch_id"]:
        raise ValueError("state_epoch_conflict")
    state=_state_from_row(state_row)
    if (state.symbol!="TQQQ" or state.strategy_id!="TQQQ_INFINITE_V3" or not state.cycle_id
            or state.status not in {Status.ACTIVE,Status.RESERVE,Status.PAUSED_CRASH,
                                    Status.PAUSED_DRAWDOWN,Status.PAUSED_AGE}
            or state.metadata.get("strategy_owner")!="TQQQ_INFINITE"
            or state.metadata.get("sleeve_id")!="TQQQ_INFINITE"
            or state.metadata.get("recovery_accounting_uncertain") is not False
            or state.metadata.get("trading_epoch_id")!=scope["trading_epoch_id"]
            or state.metadata.get("pending_profit_stage")):
        raise ValueError("state_owner_or_phase_unverified")
    rows=proof.get("rows")
    if not isinstance(rows,list) or not 0<len(rows)<=512:
        raise ValueError("native_rows_missing_or_truncated")
    ids=set(); groups={}; buys=sells=0; paid=Decimal(0); last_stage=None
    for r in rows:
        key=str(r.get("fill_key") or ""); fill_id=str(r.get("fill_id") or "")
        fm=_object(r.get("fill_meta")); im=_object(r.get("intent_meta")); om=_object(r.get("order_meta"))
        q=_qty(r["qty"]); price=_decimal(r["price_usd"]); side=r.get("side")
        if (not key.startswith("TQQQ_INF_V3:"+state.cycle_id+":") or not fill_id or fill_id in ids
                or not q or price<=0 or side not in {"BUY","SELL"}
                or fm.get("fill_evidence_type")!="KIS_ORDER_CUMULATIVE_ACTUAL"
                or fm.get("is_synthetic") is True or fm.get("accounting_active") is False
                or r.get("intent_key")!=key or r.get("order_key")!=key
                or r.get("intent_strategy")!="TQQQ_INFINITE_V3"
                or im.get("strategy_owner")!="TQQQ_INFINITE" or im.get("cycle_id")!=state.cycle_id
                or im.get("position_lifecycle_id")!=state.cycle_id
                or r.get("intent_day")!=r.get("order_day") or r.get("claim_day")!=r.get("order_day")
                or not r.get("order_day") or str(r.get("trade_date"))<str(r.get("order_day"))
                or r.get("order_env")!="practice" or r.get("dry_run") is not False
                or r.get("order_status")!="FILLED" or _number(r["fill_no"])!=_number(r["order_no"])
                or r.get("claim_env")!="practice" or r.get("claim_market")!="US"
                or r.get("claim_account")!=scope["account_id"] or r.get("claim_epoch")!=scope["trading_epoch_id"]
                or r.get("claim_owner")!="TQQQ_INFINITE" or r.get("claim_cycle")!=state.cycle_id
                or r.get("action_state")!="SATISFIED" or not r.get("action_key")
                or not r.get("attempt_id") or r.get("attempt_state")!="FILLED" or r.get("authoritative") is not True
                or any(r.get(k) not in (None,"",scope["account_id"]) for k in ("fill_account","intent_account","order_account"))):
            raise ValueError("native_fill_identity_unverified")
        ids.add(fill_id)
        group_identity=(r["action_key"],r["attempt_id"],_number(r["order_no"]),
                        _qty(r["qty_requested"]),_qty(r["qty_filled"]),_qty(r["cumulative_filled_qty"]),side,r["order_day"])
        old=groups.get(key,(group_identity,0))
        if old[0]!=group_identity:
            raise ValueError("native_order_ambiguous")
        groups[key]=(group_identity,old[1]+q)
        if side=="BUY":
            buys+=q; paid+=q*price
        else:
            sells+=q
            stages={str(m.get("desired_profit_stage") or m.get("profit_stage") or "").upper()
                    for m in (fm,im,om)}
            stages.discard("")
            if len(stages)!=1:
                raise ValueError("native_profit_stage_unverified")
            last_stage=stages.pop().removesuffix("_SUBMITTED").removesuffix("_FILLED")+"_FILLED"
    if any(identity[3] < total or identity[4]!=total or identity[5]!=total
           for identity,total in groups.values()):
        raise ValueError("native_cumulative_quantity_conflict")
    if len({(identity[7],identity[2]) for identity,_ in groups.values()})!=len(groups):
        raise ValueError("native_order_number_duplicate")
    if buys<=0 or buys-sells!=broker_qty or abs(paid-_decimal(state.total_filled_notional))>Decimal("0.01"):
        raise ValueError("native_economic_conflict")
    old_stage=str(state.metadata.get("profit_stage") or "NONE").upper()
    if (last_stage is not None and old_stage!=last_stage) or (last_stage is None and old_stage!="NONE"):
        raise ValueError("native_profit_stage_conflict")
    return state


def observe_tqqq_protection(*, scope: dict, proof: dict, balance: dict,
                            balance_observed_mono: float, quote: dict, overlay: dict,
                            trading_date: date, now_mono: float, now_epoch: float,
                            config: InfiniteConfig | None = None):
    """Read-only canonical exit-first decision on independently verified inputs.

    A positive signal requests rerun of the existing canonical sleeve through
    a separately verified single-writer gate. It is not an order intent.
    """
    try:
        if (not _scope(scope) or balance.get("authenticated_scope")!=scope
                or balance.get("balance_authoritative") is not True
                or balance.get("balance_complete") is not True
                or balance.get("balance_parse_status")!="OK"
                or not math.isfinite(now_mono) or not 0<=now_mono-balance_observed_mono<=30):
            return _unknown("FRESH_ACCOUNT_BALANCE_UNVERIFIED")
        positions=balance.get("positions")
        if not isinstance(positions,list):
            return _unknown("POSITIONS_MISSING")
        if any(not isinstance(p,dict) for p in positions):
            return _unknown("POSITION_ROW_INVALID")
        matches=[p for p in positions if str(p.get("symbol") or "").upper()=="TQQQ"]
        if len(matches)!=1:
            return _unknown("TQQQ_HOLDING_ABSENT_OR_AMBIGUOUS")
        pos=matches[0]
        qty=_qty(pos.get("qty")); orderable=_qty(pos.get("orderable_qty"))
        avg=_decimal(pos.get("avg_price_usd"))
        if not qty or not 0<=orderable<=qty or avg<=0 or pos.get("exchange")!="NASDAQ":
            return _unknown("TQQQ_NATIVE_HOLDING_INVALID")
        if str(quote.get("symbol") or "").upper()!="TQQQ" or quote.get("exchange")!="NASDAQ":
            return _unknown("QUOTE_IDENTITY")
        price=_decimal(quote.get("last"))
        asof=float(quote.get("asof_epoch"))
        if (price<=0 or not math.isfinite(asof) or not math.isfinite(now_epoch)
                or not 0<=now_epoch-asof<=5
                or str(quote.get("quality") or "").upper() not in {"FRESH","FRESH_CACHE"}
                or quote.get("source") not in {"KIS_WEBSOCKET_COLLECTOR","KIS_WEBSOCKET","KIS_LIVE","KIS_CACHE"}
                or quote.get("stale") or quote.get("suspect")):
            return _unknown("QUOTE_UNVERIFIED")
        state=_prove_native_cycle(proof,scope,qty)
        config=config or InfiniteConfig.from_env()
        if not config.enabled or not config.allow_sell or config.symbol!="TQQQ":
            return _unknown("TQQQ_OWNER_PROTECTION_DISABLED")
        # Existing TP2 policy does not need structural overlay; other stages
        # require the same independently verified context used by the sleeve.
        stage=str(state.metadata.get("profit_stage") or "NONE").upper()
        if stage not in {"TP1","TP1_FILLED","TP1_DEFENSE_FILLED","TP1_REBOUND_FILLED"} and str(overlay.get("tqqq_context_quality") or "").lower()!="ok":
            return _unknown("MARKET_CONTEXT_UNVERIFIED")
        # Disable BUY explicitly at the pure evaluator boundary. SELL is
        # evaluated before allow_buy in the existing canonical policy.
        # No fake buying notional, calendar/entry scan or candidate creation.
        local_overlay=deepcopy(overlay)
        regime,multiplier,reserve,_,_=effective_regime(local_overlay)
        decision=evaluate(config=replace(config,allow_buy=False),state=deepcopy(state),position=PositionSnapshot(
            qty=qty,orderable_qty=orderable,average_price=float(avg),price=float(price),exchange="NASDAQ"),
            trading_date=trading_date,pending_buy=False,pending_sell=False,overlay=local_overlay,
            entry_allowed=False,buy_multiplier=multiplier,regime_reserve_permission=reserve,
            effective_regime_name=regime)
        base={"strategy_owner":"TQQQ_INFINITE","symbol":"TQQQ","lifecycle":state.cycle_id,
              "state_version":state.version,"evaluated_mono":now_mono,"order_authorized":False}
        if decision.action==Action.SELL and 0<decision.qty<=orderable:
            return {**base,"status":"VALID_EVALUATION","decision":"SELL_SIGNAL",
                    "reason":decision.reason,"proposed_qty":decision.qty,"wake_requested":True}
        # The canonical evaluator is exit-first. Its buy-only branch can
        # emit BUY even with entry_allowed=False; never export a BUY intent.
        # Unknown or disabled SELL policy is not a successful evaluation.
        if decision.action==Action.BLOCK and decision.reason=="buy_permission_paused":
            return {**base,"status":"VALID_EVALUATION","decision":"HOLD",
                    "reason":"NO_PROTECTIVE_SELL_SIGNAL","wake_requested":False}
        return _unknown("CANONICAL_POLICY_UNVERIFIED:"+str(decision.reason).split(":")[0])
    except (TypeError,ValueError,KeyError,AttributeError,OverflowError,InvalidOperation):
        return _unknown("NATIVE_CYCLE_OR_INPUT_UNVERIFIED")
