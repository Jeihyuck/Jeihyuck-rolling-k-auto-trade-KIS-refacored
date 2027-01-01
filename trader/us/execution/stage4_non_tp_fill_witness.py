"""Exact non-TP native terminal economic receipt and secondary proof.

No new order/claim authority, no mutation of position lifecycle. This is a
separate proof class from the existing TP witness; only the canonical atomic
native order/fill/claim/outbox settlement may create a candidate.
"""
from __future__ import annotations
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from zoneinfo import ZoneInfo
import hashlib
import json
import logging
import os

from sqlalchemy import text
from trader.execution_state import SemanticActionIdentity
from trader.us.utils.order_no import normalize_us_order_no
from trader.us.execution.completed_claim_replay import attempt_eligible, _prior_no_send

logger = logging.getLogger(__name__)

_TYPES = {
    "SOFT_STOP_LOSS": "SOFT_STOP",
    "PERSISTENT_SOFT_STOP_FULL_EXIT": "HARD_STOP",
    "HARD_STOP_LOSS": "HARD_STOP",
    "HARD_STOP_FULL_EXIT": "HARD_STOP",
    "SWING_GIVEBACK_PARTIAL_V3": "PROFIT_DEFENSE_PARTIAL",
}


@dataclass(frozen=True)
class NonTpTerminalScope:
    account_id: str
    trading_epoch_id: str
    portfolio_epoch_id: str
    position_cycle_id: str
    client_order_key: str
    attempt_id: str
    trade_date: str
    symbol: str
    broker_order_no: str
    quantity: int
    kind: str
    stage: str = ""  # no profit capture stage; only SQL projection compatibility


def enabled():
    return os.getenv("US_STAGE4_NON_TP_TERMINAL_WITNESS", "0") == "1"


def classify_order(order, meta):
    """Known native strategy terminal sell class, never a generic reason."""
    if not isinstance(order, dict) or not isinstance(meta, dict):
        return ""
    if (str(meta.get("strategy_owner") or "") != "US_STANDARD"
            or order.get("profit_capture_stage") not in (None, "")
            or meta.get("profit_capture_stage") not in (None, "")
            or order.get("trend_stage") or meta.get("trend_stage")
            or meta.get("forward_management_not_original_buy") is True
            or meta.get("us_legacy_forward_management_version")
            or meta.get("us_v2_v3_forward_handoff")):
        return ""
    types = {str(v).strip().upper() for v in
             (order.get("exit_type"), meta.get("exit_type"), order.get("stop_type"), meta.get("stop_type")) if v not in (None, "")}
    if len(types) != 1:
        return ""
    kind = _TYPES.get(next(iter(types)), "")
    if not kind:
        return ""
    families = {str(v).strip().upper() for v in
                (order.get("exit_family"), meta.get("exit_family")) if v not in (None, "")}
    if families and families != {kind}:
        return ""
    from trader.us.execution.stage4_terminal_fill_witness import _not_secondary_stage
    if kind != "SOFT_STOP" and not _not_secondary_stage(order, meta):
        return ""
    return kind


def source_compatible(scope, record):
    """KIS source may omit strategy; conflicting explicit metadata is not proof."""
    if not isinstance(scope, NonTpTerminalScope) or not isinstance(record, dict):
        return False
    meta = record.get("meta")
    if not isinstance(meta, dict):
        return False
    if (record.get("trend_stage") or meta.get("trend_stage")
            or record.get("profit_capture_stage") not in (None, "")
            or meta.get("profit_capture_stage") not in (None, "")):
        return False
    expected = {"account_id": scope.account_id, "broker_account_hash": scope.account_id,
                "trading_epoch_id": scope.trading_epoch_id, "portfolio_epoch_id": scope.portfolio_epoch_id,
                "position_cycle_id": scope.position_cycle_id, "position_lifecycle_id": scope.position_cycle_id,
                "strategy_owner": "US_STANDARD", "sleeve_id": "US_STANDARD", "env": "practice",
                "trading_env":"practice", "market":"US"}
    if any(str(source[key]) != str(value) for source in (record, meta)
           for key, value in expected.items() if source.get(key) not in (None, "")):
        return False
    if any(src.get("account_key") not in (None, "") and hashlib.sha256(str(src["account_key"]).encode()).hexdigest() != scope.account_id
           for src in (record, meta)):
        return False
    if any(src.get("us_v2_v3_forward_handoff") is not None or src.get("us_legacy_forward_management_version")
           or src.get("forward_management_not_original_buy") is True for src in (record, meta)):
        return False
    families = {str(v).strip().upper() for v in
                (record.get("exit_family"), meta.get("exit_family")) if v not in (None, "")}
    if families and families != {scope.kind}:
        return False
    types = {str(v).strip().upper() for v in
             (record.get("exit_type"), meta.get("exit_type"), record.get("stop_type"), meta.get("stop_type")) if v not in (None, "")}
    if types and (len(types) != 1 or _TYPES.get(next(iter(types))) != scope.kind):
        return False
    if scope.kind != "SOFT_STOP":
        from trader.us.execution.stage4_terminal_fill_witness import _not_secondary_stage
        if not _not_secondary_stage(record, meta):
            return False
    return True


def _contract_symbol_consistent(contract, symbol, cycle):
    # Older signed policy schemas omit explicit symbol; original order scope
    # binds them. If explicit identity exists, reject every contradiction.
    if not isinstance(contract, dict):
        return False
    provenance = contract.get("entry_provenance") or {}
    if not isinstance(provenance, dict):
        return False
    proof = provenance.get("entry_identity_proof") or {}
    if not isinstance(proof, dict):
        return False
    decision = provenance.get("entry_decision_evidence_5w1h")
    digest = provenance.get("entry_decision_evidence_sha256")
    if decision is not None or digest is not None:
        from trader.us.decision_evidence_5w1h import verify_decision_evidence
        if not isinstance(decision, dict) or not verify_decision_evidence(decision):
            return False
        what, who = decision.get("what"), decision.get("who")
        if (not isinstance(what, dict) or not isinstance(who, dict)
                or what.get("symbol") != symbol or what.get("side") != "BUY"
                or what.get("position_lifecycle_id") not in (cycle, "ENTRY:US_STANDARD:"+symbol)
                or not what.get("decision_id") or who.get("strategy_owner") != "US_STANDARD"
                or digest != decision["sha256"]):
            return False
    # A legacy contract without 5W1H remains eligible only via its original
    # typed persisted order scope; absent evidence must never be synthesized.
    return all(str(x).upper() == symbol for x in
               (contract.get("symbol"), provenance.get("symbol"),
                proof.get("symbol"), (decision or {}).get("symbol")) if x not in (None, ""))



def _original_router_identity(order, meta, scope, original):
    """Reconstruct the preclaim router identity, not the claim's self-report."""
    from trader.us.entry_exit_contract import US_SWING_V3_CONTRACT_VERSION, verify_us_entry_exit_contract
    from trader.us.execution.order_router import _semantic_action_identity
    if (not isinstance(meta, dict)
            or any(str(meta.get(k) or "") != str(v) for k,v in {
                "broker_account_hash": scope.account_id, "trading_epoch_id": scope.trading_epoch_id,
                "portfolio_epoch_id": scope.portfolio_epoch_id, "position_cycle_id": scope.position_cycle_id,
                "position_lifecycle_id": scope.position_cycle_id, "strategy_owner": "US_STANDARD",
            }.items())
            or meta.get("us_v2_v3_forward_handoff") or meta.get("us_legacy_forward_management_version")
            or meta.get("forward_management_not_original_buy") is True):
        return None
    if not _contract_symbol_consistent(original, scope.symbol, scope.position_cycle_id):
        return None
    if scope.kind == "PROFIT_DEFENSE_PARTIAL":
        signed = meta.get("v3_signed_entry_contract")
        source_sha = meta.get("source_entry_contract_sha256")
        if (meta.get("source_entry_contract_version") != US_SWING_V3_CONTRACT_VERSION
                or not isinstance(signed, dict) or not verify_us_entry_exit_contract(signed)
                or signed.get("version") != US_SWING_V3_CONTRACT_VERSION
                or signed.get("sha256") != source_sha or original.get("sha256") != source_sha or signed != original
                or not _contract_symbol_consistent(signed, scope.symbol, scope.position_cycle_id)):
            return None
    # Mandatory original epoch above prevents any active-epoch fallback.
    intent = {**order, "meta":meta, "symbol":scope.symbol, "side":"SELL",
              "strategy_owner":"US_STANDARD", "trade_date":scope.trade_date,
              "position_lifecycle_id":scope.position_cycle_id, "position_cycle_id":scope.position_cycle_id,
              "qty":scope.quantity}
    try:
        identity = _semantic_action_identity(intent, account_env="practice")
    except (ValueError, TypeError, KeyError, RuntimeError, OverflowError):
        return None
    if (identity.env != "practice" or identity.market != "US"
            or identity.account_id != scope.account_id or identity.trading_epoch_id != scope.trading_epoch_id
            or identity.strategy_owner != "US_STANDARD" or identity.lifecycle_id != scope.position_cycle_id
            or identity.trade_date != date.fromisoformat(scope.trade_date)):
        return None
    action = identity.action.strip().upper()
    if scope.kind == "PROFIT_DEFENSE_PARTIAL":
        if action != "PROFIT_DEFENSE_PARTIAL" or meta.get("semantic_action") != "PROFIT_DEFENSE_PARTIAL":
            return None
    else:
        # Original canonical STANDARD native loss exits may use exact
        # original reason when no semantic_action is recorded. The router
        # identity recomputes the same key from that original reason, never
        # from a new reason or inferred action. Explicit stable legacy labels
        # remain separate and are never invented for an ordinary position.
        explicit = meta.get("semantic_action")
        allowed = {"SOFT_STOP":{"US_LEGACY_SOFT_STOP_FIRST_PARTIAL","SOFT_STOP"},
                   "HARD_STOP":{"HARD_STOP","US_LEGACY_PERSISTENT_SOFT_STOP_FINAL","US_LEGACY_HARD_STOP_FINAL"}}[scope.kind]
        if explicit not in (None, ""):
            if action not in allowed:
                return None
        elif not isinstance(meta.get("reason"),str) or not meta["reason"].strip() or identity.action != meta["reason"]:
            return None
    if not identity.action:
        return None
    return identity


def _claim_matches(c, scope, action, identity):
    if not isinstance(c, dict) or not isinstance(identity, SemanticActionIdentity):
        return False
    return bool(
        c.get("action_key") == identity.action_key == action
        and str(c.get("action") or "").strip().upper() == identity.action.strip().upper()
        and c.get("action_instance") == identity.action_instance
        and c.get("env") == "practice" and c.get("market") == "US"
        and c.get("strategy_owner") == "US_STANDARD"
        and c.get("account_id") == scope.account_id
        and c.get("trading_epoch_id") == scope.trading_epoch_id
        and c.get("portfolio_epoch_id") == scope.portfolio_epoch_id
        and c.get("position_cycle_id") == c.get("lifecycle_id") == scope.position_cycle_id
        and c.get("trade_date") == scope.trade_date
        and c.get("action_state") == "SATISFIED" and c.get("active_attempt_id") is None
        and c.get("claim_conflicts") == c.get("filled_qty_before_attempt") == 0
        and c.get("target_qty") == c.get("cumulative_filled_qty") == scope.quantity
        and c.get("remaining_target_qty") == 0
    )


def _current_event_consistent(event, scope):
    if not (event.get("client_order_key") == scope.client_order_key
            or event.get("submit_attempt_id") == scope.attempt_id):
        return True
    if (event.get("client_order_key") != scope.client_order_key
            or event.get("submit_attempt_id") not in (None, "", scope.attempt_id)
            or event.get("event_type") in {"BROKER_SUBMIT_ABORTED_PRE_IO", "BROKER_SUBMIT_ABORTED_BEFORE_BOUNDARY"}):
        return False
    expected = {"account_id":scope.account_id, "trading_epoch_id":scope.trading_epoch_id,
                "portfolio_epoch_id":scope.portfolio_epoch_id, "position_cycle_id":scope.position_cycle_id,
                "position_lifecycle_id":scope.position_cycle_id, "symbol":scope.symbol,
                "side":"SELL", "trade_date":scope.trade_date}
    if any(event.get(k) not in (None, "", v) for k,v in expected.items()):
        return False
    for k in ("raw_broker_order_no","canonical_broker_order_no"):
        if event.get(k) not in (None, "") and normalize_us_order_no(event[k]) != normalize_us_order_no(scope.broker_order_no):
            return False
    q = event.get("cumulative_filled_qty")
    if q is not None and (type(q) is not int or not 0 <= q <= scope.quantity):
        return False
    requested = event.get("requested_qty")
    if requested not in (None, 0, scope.quantity):
        return False
    return True


def _native_original_buy_contract(snapshot, meta, scope):
    """Exact historic canonical BUY lineage even after the holding closed.

    The existing router's original SST receipt supplies the native original
    trade day/key and contracted SHA. A fresh SQL digest binds the full BUY
    intent/order/KIS fill rows, not current position or a copied SELL policy.
    """
    from trader.account_state import get_account_key
    from trader.us.original_buy_lineage import select_verified_us_original_buy_scope
    proof_rows = snapshot.get('original_buys', [])
    if not proof_rows or len(proof_rows) >= 51 or not isinstance(meta,dict):
        return None
    receipt = meta.get("us_original_buy_sst_v1")
    if not isinstance(receipt,dict):
        return None
    account = get_account_key(env="practice")
    if not isinstance(account,str) or hashlib.sha256(account.encode()).hexdigest()!=scope.account_id:
        return None
    rows = [json.loads(value) for value in proof_rows]
    source_day, source_key = receipt.get("source_buy_trade_date"), receipt.get("source_buy_client_order_key")
    if not isinstance(source_day,str) or not isinstance(source_key,str) or not source_key:
        return None
    try:
        if date.fromisoformat(source_day).isoformat()!=source_day or source_day > scope.trade_date:
            return None
    except (TypeError,ValueError):
        return None
    anchors=[]
    for name in ("source_buy_orders","source_buy_intents","source_buy_fills"):
        values=snapshot.get(name,[])
        if len(values)!=1:
            return None
        record=json.loads(values[0])
        if (not isinstance(record,dict) or record.get("client_order_key")!=source_key
                or record.get("trade_date")!=source_day or record.get("symbol")!=scope.symbol
                or record.get("side")!="BUY"
                or any(record.get(k)!=v for k,v in {"account_id":scope.account_id,
                    "trading_epoch_id":scope.trading_epoch_id,"portfolio_epoch_id":scope.portfolio_epoch_id,
                    "position_cycle_id":scope.position_cycle_id}.items())):
            return None
        anchors.append(record)
    order,intent,fill = anchors
    fm = fill.get("meta") or {}
    order_meta,intent_meta = order.get("meta") or {},intent.get("meta") or {}
    # Native original BUY may have been committed via the canonical
    # apply_broker_order_observation -> mark_order_filled_by_reconcile path
    # before the later CCNL endpoint tagging. Require that explicit source,
    # or the exact native save_fills source/endpoint; contradictory endpoint
    # or synthetic/unknown native evidence is never a replacement.
    endpoint = fm.get("source_endpoint")
    source = fm.get("source")
    native_provenance = (endpoint in (None,"","KIS_INQUIRE_CCNL")
        and (source in {"broker_order_observation","save_fills_kis_actual"}
             or (endpoint=="KIS_INQUIRE_CCNL" and source in (None,""))))
    if (order.get("env")!="practice" or order_meta.get("env") not in (None,"","practice")
            or intent.get("env") not in (None,"practice") or intent_meta.get("env")!="practice"
            or order.get("dry_run") is not False
            or not order.get("order_no") or fill.get("order_no") != order["order_no"]
            or not native_provenance or fm.get("is_synthetic") is not False
            or fm.get("accounting_active") is False
            or fm.get("fill_evidence_type")!="KIS_ORDER_CUMULATIVE_ACTUAL"):
        return None
    if fill.get("filled_at") is not None:
        try:
            at=datetime.fromisoformat(str(fill["filled_at"]).replace("Z","+00:00"))
            if at.utcoffset() is None or at.astimezone(ZoneInfo("America/New_York")).date().isoformat()!=source_day:
                return None
        except (ValueError,TypeError,OverflowError):
            return None
    if len([r for r in rows if r.get("client_order_key")==source_key]) != 1:
        return None
    identity = {"env":"practice","account_id":account,"trading_epoch_id":scope.trading_epoch_id,
                "portfolio_epoch_id":scope.portfolio_epoch_id,"position_cycle_id":scope.position_cycle_id,
                "position_lifecycle_id":scope.position_cycle_id,"strategy_owner":"US_STANDARD"}
    proved = select_verified_us_original_buy_scope(rows,symbol=scope.symbol,qty=None,identity=identity)
    if not proved or proved.get("client_order_key") != source_key:
        return None
    matched = next(r for r in rows if r.get("client_order_key")==source_key)
    if (matched.get("source_buy_trade_date") != source_day
            or matched.get("order_meta") != order.get("meta")
            or matched.get("intent_meta") != intent.get("meta")
            or matched.get("fill_meta") != fill.get("meta")
            or matched.get("order_no") != order.get("order_no")
            or matched.get("order_qty") != order.get("qty_requested")
            or matched.get("order_filled") != order.get("qty_filled")
            or matched.get("intent_qty") != intent.get("qty")
            or matched.get("fill_qty") != fill.get("qty")):
        return None
    contract = proved["meta"]["entry_exit_contract"]
    sha, version = contract["sha256"], contract["version"]
    if (receipt != {"source_buy_trade_date":source_day,"source_buy_client_order_key":source_key,
                    "source_entry_contract_sha256":sha,"position_cycle_id":scope.position_cycle_id,
                    "portfolio_epoch_id":scope.portfolio_epoch_id}
            or meta.get("source_entry_contract_sha256") != sha or meta.get("source_entry_contract_version") != version
            or meta.get("entry_exit_contract") not in (None,contract)
            or meta.get("entry_exit_contract_sha256") not in (None,"",sha)
            or meta.get("entry_exit_contract_version") not in (None,"",version)):
        return None
    # Original SELL decision binding, when present, must equal the same
    # independently verified original BUY chain. Missing historic diagnostic
    # data can never be fabricated by this no-op proof.
    binding = meta.get("us_original_buy_decision_binding_v1")
    if binding is not None and binding != proved.get("original_buy_decision_binding"):
        return None
    exit_ev = meta.get("exit_decision_evidence_5w1h")
    if exit_ev is not None:
        from trader.us.decision_evidence_5w1h import verify_exit_entry_link
        entry = (contract.get("entry_provenance") or {}).get("entry_decision_evidence_5w1h")
        if (not isinstance(exit_ev,dict) or not isinstance(entry,dict) or not binding
                or not verify_exit_entry_link(exit_ev,entry,original_buy_binding=binding)
                or exit_ev.get("what",{}).get("symbol") != scope.symbol
                or exit_ev.get("what",{}).get("side") != "SELL"
                or exit_ev.get("what",{}).get("position_lifecycle_id") != scope.position_cycle_id):
            return None
    return contract


def legacy_broker_observation_fill(snapshot, scope):
    """A prior native broker-observation commit, not a missing source fallback.

    Only the observed persistent hard-exit class can use this distinct proof.
    The current raw CCNL receipt is separately required by match_capture/
    verify_current_receipts on every cycle, and the unique original atomic
    outbox must attest the same broker-observation source and scope.
    """
    if not isinstance(scope,NonTpTerminalScope) or scope.kind!="HARD_STOP":
        return False
    orders=[json.loads(v) for v in snapshot.get("orders",[])]
    fills=[json.loads(v) for v in snapshot.get("fills",[])]
    active=[f for f in fills if (f.get("meta") or {}).get("accounting_active") is not False]
    if len(orders)!=1 or len(active)!=1:
        return False
    om=orders[0].get("meta") or {}
    fm=active[0].get("meta") or {}
    return (str(om.get("stop_type") or om.get("exit_type") or "").lower()=="persistent_soft_stop_full_exit"
            and fm.get("source_endpoint") in (None,"")
            and fm.get("source")=="broker_order_observation"
            and fm.get("fill_evidence_type")=="KIS_ORDER_CUMULATIVE_ACTUAL" and fm.get("is_synthetic") is False)


def valid_economic_snapshot(row, scope, action, price):
    """Validate complete canonical atomic economics, not soft-stop stage state.

    Secondary lifecycle projection is deliberately separate. The existing
    marker remains required on all unproved open/changed lifecycle inputs.
    """
    from trader.us.execution.stage4_terminal_fill_witness import _scope_matches, _qty, _price
    from trader.us.entry_exit_contract import verify_us_entry_exit_contract
    if (not isinstance(scope, NonTpTerminalScope) or scope.stage != ""
            or scope.kind not in set(_TYPES.values()) or scope.quantity <= 0
            or not all((scope.account_id, scope.trading_epoch_id, scope.portfolio_epoch_id,
                        scope.position_cycle_id, scope.client_order_key, scope.attempt_id,
                        scope.trade_date, scope.symbol, scope.broker_order_no))
            or not row or row["prior_order"] or row["prior_fill"]):
        return False
    # Signed contract verification uses the original canonical JSON number
    # representation; monetary receipt fields use Decimal below.
    if len(row["orders"]) != 1:
        return False
    legacy_source = legacy_broker_observation_fill(row,scope)
    raw_order = json.loads(row["orders"][0])
    raw_meta = raw_order.get("meta") or {}
    row = {**row, **{key: [json.loads(value, parse_float=Decimal) for value in row[key]]
                     for key in ("orders", "fills", "claims", "attempts", "events", "stages")}}
    # No hidden alternate broker/order alias may survive a selective economic no-op.
    if len(row["orders"]) != 1 or row["stages"]:
        return False
    order = row["orders"][0]
    meta = order.get("meta")
    if (not _scope_matches(order, scope) or order.get("env") != "practice"
            or order.get("dry_run") is not False or order.get("symbol") != scope.symbol
            or order.get("side") != "SELL" or order.get("status") != "FILLED"
            or order.get("client_order_key") != scope.client_order_key
            or order.get("order_no") != scope.broker_order_no
            or order.get("trade_date") != scope.trade_date
            or order.get("qty_requested") != scope.quantity
            or order.get("qty_filled") != scope.quantity
            or _price(order.get("avg_price_usd")) != price
            or classify_order(order, meta) != scope.kind):
        return False
    contract = _native_original_buy_contract(row, raw_meta, scope)
    if (not isinstance(contract, dict) or not verify_us_entry_exit_contract(contract)
            or meta.get("execution_action_key") != action
            or meta.get("submit_attempt_id") != scope.attempt_id
            or meta.get("position_lifecycle_id") != scope.position_cycle_id
            or meta.get("source_endpoint") != "KIS_INQUIRE_CCNL"
            or meta.get("is_synthetic") is not False):
        return False
    # Generic read includes numeric same-symbol aliases and cross-epoch/client
    # rows. A conflicting inactive row is also not an exact original receipt.
    if any(not _scope_matches(f, scope) or f.get("trade_date") != scope.trade_date
           or f.get("symbol") != scope.symbol or f.get("side") != "SELL"
           or f.get("client_order_key") != scope.client_order_key
           or f.get("order_no") != scope.broker_order_no for f in row["fills"]):
        return False
    active = [r for r in row["fills"] if (r.get("meta") or {}).get("accounting_active") is not False]
    if len(active) != 1:
        return False
    f = active[0]
    fm = f.get("meta") or {}
    if (not _scope_matches(f, scope) or f.get("trade_date") != scope.trade_date
            or f.get("symbol") != scope.symbol or f.get("side") != "SELL"
            or f.get("client_order_key") != scope.client_order_key
            or f.get("order_no") != scope.broker_order_no
            or f.get("qty") != scope.quantity or _price(f.get("price_usd")) != price
            or fm.get("fill_evidence_type") != "KIS_ORDER_CUMULATIVE_ACTUAL"
            or fm.get("is_synthetic") is not False
            or (fm.get("source_endpoint") != "KIS_INQUIRE_CCNL" and not legacy_source)
            or _qty(fm.get("cumulative_filled_qty")) != scope.quantity
            or _qty(fm.get("requested_qty")) != scope.quantity
            or _qty(fm.get("remaining_qty")) != 0):
        return False
    identity = _original_router_identity(raw_order, raw_meta, scope, contract)
    claims, attempts = row["claims"], row["attempts"]
    if (len(claims) != 1 or not attempts
            or not _claim_matches(claims[0], scope, action, identity)
            or not attempt_eligible(attempts[-1], scope)
            or not all(a.get("action_key") == action for a in attempts)
            or [a["attempt_no"] for a in attempts] != list(range(1, len(attempts)+1))
            or not all(type(a.get("requested_qty")) is int and a["requested_qty"] > 0 for a in attempts)):
        return False
    prior_keys = {a["client_order_key"] for a in attempts[:-1]}
    prior_ids = {a["attempt_id"]: a["client_order_key"] for a in attempts[:-1]}
    if any(e.get("submit_attempt_id") in prior_ids and e.get("client_order_key") != prior_ids[e["submit_attempt_id"]]
           for e in row["events"]):
        return False
    if not _prior_no_send(attempts[:-1], [e for e in row["events"] if e.get("client_order_key") in prior_keys or e.get("submit_attempt_id") in prior_ids], scope):
        return False
    if not all(_current_event_consistent(e, scope) for e in row["events"]):
        return False
    outbox = [e for e in row["events"] if e.get("client_order_key") == scope.client_order_key
              and e.get("event_type") == "ORDER_FILLED"
              and (e.get("payload") or {}).get("settlement_atomic") is True]
    if len(outbox) != 1:
        return False
    e = outbox[0]
    if legacy_source:
        payload=e.get("payload") or {}
        if (payload.get("source")!="broker_order_observation" or payload.get("submit_attempt_provenance")!="ORIGINAL_VERIFIED"
                or any(payload.get(k)!=v for k,v in {"broker_account_hash":scope.account_id,
                     "trading_epoch_id":scope.trading_epoch_id,"portfolio_epoch_id":scope.portfolio_epoch_id,
                     "position_cycle_id":scope.position_cycle_id}.items())):
            return False
    return bool(_scope_matches(e, scope)
        and e.get("trade_date") == scope.trade_date and e.get("symbol") == scope.symbol
        and e.get("side") == "SELL" and e.get("submit_attempt_id") == scope.attempt_id
        and e.get("position_lifecycle_id") == scope.position_cycle_id
        and e.get("raw_broker_order_no") == scope.broker_order_no
        and normalize_us_order_no(e.get("canonical_broker_order_no")) == normalize_us_order_no(scope.broker_order_no)
        and e.get("requested_qty") == e.get("cumulative_filled_qty") == scope.quantity
        and e.get("profit_capture_stage") in (None, "")
        and e["payload"].get("economic_state_committed_visibility") == "POSTGRES_TRANSACTION_COMMIT")


def closed_secondary_indices(proved, *, trade_date, scope):
    """Fresh exact closed-lifecycle proof only, no memory/no state writes.

    An open, missing, ambiguous, other-account or new lifecycle always keeps
    the original guarded secondary projection; do not treat absence as close.
    """
    soft = {i: w.scope for i, w in proved.items()
            if isinstance(w.scope, NonTpTerminalScope) and w.scope.kind == "SOFT_STOP"}
    if not soft:
        return set()
    try:
        from trader.account_state import get_account_key, resolve_env_name
        from trader.us.db.repos import _get_engine_or_none
        if resolve_env_name() != "practice" or scope.get("env") != "practice" or scope.get("market") != "US":
            return set()
        raw_account = get_account_key(env="practice")
        account = hashlib.sha256(raw_account.encode()).hexdigest()
        epoch = scope.get("trading_epoch_id")
        if (not epoch or account != scope.get("account_id")
                or any(w.account_id != account or w.trading_epoch_id != epoch
                       or w.trade_date != trade_date for w in soft.values())):
            return set()
        engine = _get_engine_or_none()
        if engine is None or getattr(engine.dialect, "name", "") != "postgresql":
            return set()
        with engine.begin() as conn:
            rows = conn.execute(text("""
                WITH active AS MATERIALIZED (
                  SELECT trading_epoch_id FROM trading_epochs
                   WHERE env='practice' AND account_id=:raw_account AND status='ACTIVE'
                )
                SELECT symbol, state FROM us_position_risk_state
                 WHERE trading_epoch_id=:epoch AND trade_date=CAST(:td AS date)
                   AND symbol=ANY(:symbols)
                   AND (SELECT COUNT(*) FROM active)=1
                   AND :epoch=(SELECT MIN(trading_epoch_id) FROM active)
            """), {"raw_account": raw_account, "epoch": epoch, "td": trade_date,
                     "symbols": sorted({w.symbol for w in soft.values()})}).mappings().all()
        by_symbol = {r["symbol"]: r["state"] for r in rows}
        if len(by_symbol) != len(rows):
            return set()
        accepted = set()
        for i, w in soft.items():
            state = by_symbol.get(w.symbol)
            life = state.get("lifecycle") if isinstance(state, dict) else None
            if not isinstance(life, dict):
                continue
            try:
                closed_at = datetime.fromisoformat(str(life["closed_at"]).replace("Z", "+00:00"))
                from zoneinfo import ZoneInfo
                if (closed_at.utcoffset() is None
                        or closed_at.astimezone(ZoneInfo("America/New_York")).date().isoformat() != trade_date):
                    continue
            except (KeyError, TypeError, ValueError, OverflowError):
                continue
            if (life.get("is_open") is False and type(life.get("last_seen_qty")) is int
                    and life["last_seen_qty"] == 0 and life.get("closed_trade_date") == trade_date
                    and life.get("account_id") == raw_account and life.get("env") == "practice"
                    and life.get("trading_epoch_id") == epoch
                    and life.get("strategy_owner") == "US_STANDARD"
                    and life.get("identity_status") in (None, "", "IDENTIFIED")
                    and life.get("lifecycle_id") == life.get("position_cycle_id") == w.position_cycle_id
                    and life.get("portfolio_epoch_id") == w.portfolio_epoch_id):
                accepted.add(i)
        return accepted
    except Exception as exc:
        logger.warning("[US_STAGE4][NON_TP_SECONDARY_PROOF_UNAVAILABLE] type=%s", type(exc).__name__)
        return set()


def secondary_required_indices(proved, *, trade_date, scope):
    """Only generic soft receipts may still own a secondary projection."""
    closed = closed_secondary_indices(proved, trade_date=trade_date, scope=scope)
    return {i for i,w in proved.items()
            if isinstance(w.scope, NonTpTerminalScope) and w.scope.kind == "SOFT_STOP" and i not in closed}
