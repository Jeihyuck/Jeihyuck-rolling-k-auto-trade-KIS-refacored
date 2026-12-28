"""Strict current-day terminal replay proof for ordinary PB1 economic rows.

A fresh broker row must match the complete durable observation; a status alone
never proves settlement. One joined read checks original fill, position marker,
and authoritative terminal attempt. All other rows use canonical settlement.
This read-only optimization does not grant order authorization.
"""
from __future__ import annotations

from decimal import Decimal, InvalidOperation
import hashlib
import json

from trader.kr.fill_evidence_inbox import native_identity, native_economics, claim_lifecycle


def _obj(v):
    if isinstance(v, str):
        v = json.loads(v)
    return v if isinstance(v, dict) else {}


def _decimal(v):
    if isinstance(v, bool):
        raise ValueError("boolean amount")
    val = Decimal(str(v))
    if not val.is_finite():
        raise ValueError("nonfinite amount")
    return val


def terminal_candidate(order, raw, scope, day, evidence):
    """Reject incomplete/changed/cancelled/special-order proof before DB I/O."""
    try:
        if not order or not evidence or order.get("status") != "FILLED":
            return None
        identity = native_identity(order, scope, day)
        economics = native_economics(raw, identity)
        if (economics is None or economics[0] != identity["requested"]
                or economics[0] != evidence["qty"]
                or economics[1] != _decimal(evidence["notional"])
                or str(raw.get("cncl_yn") or "N").upper() != "N"
                or any(_decimal(raw.get(k) or 0) != 0 for k in (
                    "cncl_cfrm_qty", "rmn_qty", "ord_remn_qty", "nccs_qty"
                ))
                or str(raw.get("ord_stat_cd") or raw.get("ord_stat") or raw.get("status") or "").upper()
                in {"CANCELLED", "CANCELED", "CANCEL", "REJECTED", "PARTIAL_FILLED", "PARTIALLY_FILLED"}):
            return None
        request = _obj(order.get("request_json"))
        response = _obj(order.get("response_json"))
        if (not request or not response
                or response.get("broker_cumulative_evidence_type") != "KIS_ORDER_CUMULATIVE_EXECUTION"
                or str(response.get("source_order_id") or "") != identity["order_id"]
                or response.get("source_client_order_key") != identity["client_order_key"]
                or _decimal(response.get("confirmed_fill_qty")) != economics[0]
                or _decimal(response.get("confirmed_fill_notional")) != economics[1]
                or abs(_decimal(response.get("confirmed_fill_price")) * economics[0] - economics[1]) > Decimal("0.01")
                or response.get("applied_broker_fill_ids") != [evidence["evidence_id"]]
                or any(response.get(k) != v for k, v in raw.items())):
            return None
        # A changed or missing durable observation requires the normal
        # order writer to record/update it. Never drop evidence enrichment.
        from trader.kr.reconcile_order_noop import merge_native_reconcile_observation
        if merge_native_reconcile_observation(
            persisted=order, request={**request, "kis_row": raw}, response=response,
        ) != request:
            return None
        # DAY cancellations and pyramid adds have additional ledgers.
        # Full TP stages may pass only after their own exact FILLED journal
        # and the corresponding position projections are proven below.
        if identity.get("day_v2_cancel"):
            return None
        if identity["side"] == "BUY":
            if (request.get("enforce_entry_contract") is not True
                    or str(order.get("stage") or "").upper() == "PB1-ADD"
                    or str(request.get("entry_reason") or "").upper() == "ENTRY_PYRAMID"
                    or any(request.get(k) for k in (
                        "kr_us_tp_contract", "kr_us_tp_stage", "execution_meta_update", "profit_capture_stage",
                    ))):
                return None
        stage = str(request.get("kr_us_tp_stage") or "").upper()
        contract = request.get("kr_us_tp_contract")
        stage_key = None
        if contract or stage:
            from trader.kr.us_profit_stage_journal import _assert_scope, _key, STAGE_NAMES
            if (not isinstance(contract, dict) or stage not in STAGE_NAMES
                    or contract.get("activation_mode") != "ACTIVE_PRACTICE"
                    or request.get("kr_us_tp_trade_date") != day.isoformat()
                    or raw.get("cncl_yn") != "N"):
                return None
            _assert_scope(contract=contract, account_id=scope.account_key,
                          trading_epoch_id=identity["trading_epoch_id"],
                          position_cycle_id=identity["position_cycle_id"], code=identity["code"])
            stage_key = _key(contract, stage)
        if response.get("promotion_source") == "kis_holdings":
            return None
        return identity, economics, request, response, stage_key
    except (AttributeError, TypeError, ValueError, InvalidOperation, KeyError, OverflowError):
        return None


def _proof_rows(engine, identity, scope, order, day, stage_key):
    import sqlalchemy as sa
    from trader.db.schema import schema_for_engine
    schema = schema_for_engine(engine)
    o, f, p = schema.orders, schema.fills, schema.positions
    a, c, e = schema.execution_attempts, schema.execution_claims, schema.portfolio_epochs
    fields = (
        (o, "o", ("order_id", "status", "request_json", "response_json", "qty", "kis_odno",
                  "client_order_key", "code", "side", "position_cycle_id", "portfolio_epoch_id",
                  "trading_epoch_id", "env", "strategy", "market", "sid", "mode")),
        (f, "f", ("order_id", "code", "side", "env", "market", "kis_odno", "broker_fill_id",
                  "trade_id", "position_cycle_id", "portfolio_epoch_id", "trading_epoch_id",
                  "qty", "price", "raw_json", "fill_meta_json")),
        (p, "p", ("position_cycle_id", "portfolio_epoch_id", "trading_epoch_id", "code", "status",
                  "qty", "position_meta", "entry_meta_json", "exit_policy_family", "avg_buy_price")),
        (a, "a", ("attempt_state", "authoritative", "requested_qty", "cumulative_filled_qty")),
        (c, "c", ("action_state", "action", "active_attempt_id", "remaining_target_qty", "target_qty",
                  "cumulative_filled_qty")),
    )
    columns = [table.c[key].label(prefix + "_" + key) for table, prefix, keys in fields for key in keys]
    joined = (
        o.join(e, e.c.portfolio_epoch_id == o.c.portfolio_epoch_id)
         .join(f, f.c.order_id == o.c.order_id)
         .join(p, sa.and_(p.c.trading_epoch_id == o.c.trading_epoch_id,
             p.c.portfolio_epoch_id == o.c.portfolio_epoch_id,
             p.c.position_cycle_id == o.c.position_cycle_id,
             p.c.env == o.c.env, p.c.strategy == o.c.strategy, p.c.code == o.c.code,
             p.c.sid == o.c.sid, p.c.mode == o.c.mode))
         .join(a, a.c.client_order_key == o.c.client_order_key)
         .join(c, c.c.action_key == a.c.action_key)
    )
    if stage_key is not None:
        j = schema.job_checkpoints
        joined = joined.join(j, j.c.job_key == stage_key)
        columns.append(j.c.payload.label("stage_payload"))
    query = sa.select(*columns).select_from(joined).where(
        o.c.order_id == order["order_id"],
        o.c.env == scope.env, o.c.strategy == "pb1_pullback_close",
        o.c.trading_epoch_id == scope.trading_epoch_id,
        e.c.status == "ACTIVE", e.c.env == scope.env, e.c.strategy == o.c.strategy,
        e.c.account_id == scope.account_key, e.c.trading_epoch_id == scope.trading_epoch_id,
        p.c.status.in_(("OPEN", "CLOSED")),
        c.c.env == scope.env, c.c.market == "KR", c.c.strategy_owner == "PB1",
        c.c.account_id == hashlib.sha256(scope.account_key.encode()).hexdigest(),
        c.c.trading_epoch_id == scope.trading_epoch_id,
        c.c.lifecycle_id == claim_lifecycle(order), c.c.trade_date == day,
    ).limit(2)
    with engine.connect() as conn:
        return list(conn.execute(query).mappings())


def _exact_projection(row, order, raw, proof, evidence, expected_raw, expected_meta):
    identity, (qty, amount), request, response, stage_key = proof
    try:
        # One cumulative fill only; mixed individual fills and duplicates
        # cannot get here. A concurrent provenance change causes a fallback.
        for k in ("order_id", "code", "side", "env", "market", "kis_odno",
                  "position_cycle_id", "portfolio_epoch_id", "trading_epoch_id"):
            if row["o_"+k] is None or str(row["o_"+k]) != str(order[k]) or str(row["f_"+k]) != str(order[k]):
                return False
        if (row["o_status"] != "FILLED" or _obj(row["o_request_json"]) != request
                or _obj(row["o_response_json"]) != response
                or row["o_client_order_key"] != identity["client_order_key"]
                or str(row["o_strategy"]) != "pb1_pullback_close"
                or _decimal(row["o_qty"]) != qty
                or _decimal(row["f_qty"]) != qty
                or str(row["f_broker_fill_id"] or row["f_trade_id"]) != evidence["evidence_id"]
                or _obj(row["f_raw_json"]) != expected_raw
                or _obj(row["f_fill_meta_json"]) != expected_meta
                or _decimal(row["f_price"]) <= 0
                or abs(_decimal(row["f_price"]) * qty - amount) > Decimal("0.01")
                or row["a_attempt_state"] != "FILLED" or row["a_authoritative"] is not True
                or _decimal(row["a_requested_qty"]) != qty
                or _decimal(row["a_cumulative_filled_qty"]) != qty
                or row["c_action_state"] != "SATISFIED" or row["c_active_attempt_id"] is not None
                or _decimal(row["c_remaining_target_qty"]) != 0
                or _decimal(row["c_target_qty"]) != qty
                or _decimal(row["c_cumulative_filled_qty"]) != qty):
            return False
        if request.get("semantic_action") and row["c_action"] != request["semantic_action"]:
            return False
        if any(str(row["p_"+k]) != str(order[k]) for k in (
                "code", "position_cycle_id", "portfolio_epoch_id", "trading_epoch_id")):
            return False
        if _decimal(row["p_qty"]) < 0 or row["p_status"] not in {"OPEN", "CLOSED"}:
            return False
        if identity["side"] == "BUY":
            meta = _obj(row["p_entry_meta_json"])
            marker = _obj(_obj(meta.get("broker_truth_buy_applied_orders")).get(identity["order_id"]))
            if not row["p_exit_policy_family"] or str(row["p_exit_policy_family"]).upper() == "POLICY_MISSING":
                return False
            return _decimal(marker.get("qty")) == qty and _decimal(marker.get("notional")) == amount
        meta = _obj(row["p_position_meta"])
        projection = request.get("execution_meta_update") or {}
        if not isinstance(projection, dict) or any(meta.get(k) != v for k, v in projection.items()):
            return False
        profit_stage = str(request.get("profit_capture_stage") or "").lower()
        if profit_stage:
            if profit_stage not in {"tp1", "tp2", "tp3"} or meta.get("kr_"+profit_stage+"_pending") is not False:
                return False
        if stage_key is not None:
            from trader.kr.us_profit_stage_journal import STAGE_VERSION
            stage = _obj(row["stage_payload"])
            if (stage.get("version") != STAGE_VERSION
                    or stage.get("contract_sha256") != request["kr_us_tp_contract"]["sha256"]
                    or stage.get("stage") != str(request["kr_us_tp_stage"]).upper()
                    or stage.get("client_order_key") != identity["client_order_key"]
                    or stage.get("trade_date") != identity["day"]
                    or str(stage.get("broker_odno") or "") != str(raw["odno"])
                    or stage.get("status") != "FILLED" or stage.get("broker_fill_proven") is not True
                    or stage.get("cancelled_attempts")
                    or _decimal(stage.get("attempt_base_filled_qty", 0)) != 0
                    or _decimal(stage.get("target_qty")) != qty
                    or _decimal(stage.get("attempt_target_qty", qty)) != qty
                    or _decimal(stage.get("attempt_filled_qty")) != qty
                    or _decimal(stage.get("cumulative_filled_qty")) != qty):
                return False
        marker = _obj(_obj(meta.get("sell_execution_reconcile")).get(identity["order_id"]))
        return (_decimal(marker.get("qty_accounted")) == qty
                and _decimal(marker.get("pnl_accounted_qty")) == qty
                and _decimal(marker.get("pnl_accounted_notional")) == amount
                and marker.get("realized_pnl_status") == "CONFIRMED"
                and marker.get("manual_mts_price_provisional") is not True
                and _decimal(row["p_avg_buy_price"]) > 0
                and _decimal(marker.get("cost_basis_at_sell")) == _decimal(row["p_avg_buy_price"]))
    except (AttributeError, TypeError, ValueError, InvalidOperation, KeyError, OverflowError):
        return False


def can_skip_terminal_replay(*, engine, scope, day, order, raw, evidence, expected_raw, expected_meta):
    """Never infer no fill or no exposure. Any proof failure runs original path."""
    proof = terminal_candidate(order, raw, scope, day, evidence)
    if proof is None:
        return False
    rows = _proof_rows(engine, proof[0], scope, order, day, proof[4])
    return len(rows) == 1 and _exact_projection(rows[0], order, raw, proof, evidence, expected_raw, expected_meta)
