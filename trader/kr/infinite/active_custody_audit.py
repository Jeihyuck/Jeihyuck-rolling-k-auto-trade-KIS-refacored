"""Read-only aggregate corroboration of a KR Infinite ACTIVE buy-only cycle.

No individual KIS execution certification, order authority or mirror repair.
Callers supply complete read-only queries and independently attested scopes.
"""
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
import hashlib

SYMBOL = "122630"
OWNER = "KR_INFINITE"
STRATEGY = "KR_INFINITE_V1"


def _amount(value):
    try:
        num = Decimal(str(value))
        return num if num.is_finite() and num >= 0 else None
    except (InvalidOperation, TypeError, ValueError):
        return None


def _qty(value):
    num = _amount(value)
    return int(num) if num is not None and num == num.to_integral_value() else None


def _day(value):
    try:
        return date.fromisoformat(str(value))
    except (ValueError, TypeError):
        return None


def _scope(value):
    if not isinstance(value, dict) or value.get("market") != "KR" or value.get("env") != "practice":
        return None
    key, epoch = value.get("account_key"), value.get("trading_epoch_id")
    if not isinstance(key, str) or not key.strip() or not isinstance(epoch, str) or not epoch.strip():
        return None
    return key, epoch


def audit_active_buy_only_custody(*, broker_evidence, broker_scope, ledger_scope,
                                  active_states, cycle_intents, pb1_open_positions,
                                  today_pb1_sell_intents, query_complete, claims=None, attempts=None,
                                  allow_mirror_lag_projection=False, observed_now_kst=None):
    """Compare one practice account KIS position to one active buy-only cycle.

    Scopes must be independently attested, never inferred from matching totals.
    query_complete covers all active states, all cycle intents (including
    pending/sell), PB1 open positions and today's PB1 sells for this symbol.
    Optional claim rows corroborate DB state, not original broker executions.
    """
    result = dict(symbol=SYMBOL, policy_owner=OWNER, status="BLOCKED", reason=None,
                  physical_custody_qty=None, broker_orderable_qty=None, broker_cost_krw=None,
                  dedicated_ledger_qty=None, dedicated_ledger_cost_krw=None,
                  pb1_open_row_count=None, pb1_mirror_qty=None,
                  individual_broker_executions_certified=False, exclusive_owner_certified=False,
                  mirror_retirement_authorized=False, updated_rows=0, order_authorization=False)
    def block(reason):
        result["reason"] = reason
        return result

    if allow_mirror_lag_projection and (claims is None or attempts is None):
        return block("COMPLETE_PROJECTED_CLAIM_ATTEMPT_PROOF_REQUIRED")

    if not isinstance(broker_evidence, dict) or (
        broker_evidence.get("source") != "KIS" or broker_evidence.get("state") != "OK"
        or broker_evidence.get("raw_snapshot_available") is not True
    ):
        return block("BROKER_SNAPSHOT_NOT_ATTESTED")
    raw = broker_evidence.get("raw_snapshot")
    if (not isinstance(raw, dict) or raw.get("_diag_stub") or raw.get("_kis_disabled")
            or raw.get("rt_cd", "0") != "0" or not isinstance(raw.get("output1"), list)
            or any(not isinstance(row, dict) for row in raw["output1"])):
        return block("BROKER_SNAPSHOT_INVALID")
    if allow_mirror_lag_projection and (
        str(raw.get("rt_cd")) != "0" or raw.get("_kr_native_book_complete") is not True
        or not raw.get("output2")
        or raw.get("_stub") or any(str(raw.get(k) or "").strip() for k in ("ctx_area_fk100", "ctx_area_nk100", "CTX_AREA_FK100", "CTX_AREA_NK100"))
    ):
        return block("BROKER_FULL_NATIVE_SNAPSHOT_REQUIRED")
    matches = [row for row in raw["output1"] if str(row.get("pdno") or "").lstrip("A") == SYMBOL]
    if len(matches) != 1:
        return block("BROKER_POSITION_NOT_UNIQUE")
    holding, orderable, cost = (_qty(matches[0].get("hldg_qty")), _qty(matches[0].get("ord_psbl_qty")),
                                _amount(matches[0].get("pchs_amt")))
    if holding is None or holding <= 0 or orderable is None or orderable > holding or cost is None:
        return block("BROKER_POSITION_ECONOMICS_INVALID")
    result.update(physical_custody_qty=holding, broker_orderable_qty=orderable, broker_cost_krw=str(cost))
    try:
        checked = datetime.fromisoformat(broker_evidence["checked_at_kst"])
        if checked.utcoffset() is None or checked.utcoffset().total_seconds() != 32400:
            raise ValueError
    except (ValueError, TypeError, KeyError):
        return block("BROKER_SNAPSHOT_DATE_INVALID")
    if allow_mirror_lag_projection and (
        not isinstance(observed_now_kst, datetime) or observed_now_kst.utcoffset() is None
        or not 0 <= (observed_now_kst - checked).total_seconds() <= 20
    ):
        return block("BROKER_SNAPSHOT_NOT_FRESH")
    bs, ls = _scope(broker_scope), _scope(ledger_scope)
    if bs is None or ls is None or bs != ls:
        return block("ACCOUNT_EPOCH_SCOPE_UNPROVEN")
    account_key, epoch = ls
    inputs = (active_states, cycle_intents, pb1_open_positions, today_pb1_sell_intents)
    if query_complete is not True or not all(isinstance(rows, list) for rows in inputs):
        return block("COMPLETE_READ_ONLY_SCOPE_REQUIRED")
    if any(not isinstance(row, dict) for rows in inputs for row in rows):
        return block("MALFORMED_LEDGER_ROWS")
    if len(active_states) != 1:
        return block("ACTIVE_CYCLE_NOT_UNIQUE")
    state = active_states[0]
    cycle = state.get("cycle_id")
    if (not isinstance(cycle, str) or not cycle or state.get("strategy_id") != STRATEGY
            or state.get("symbol") != SYMBOL or state.get("trading_epoch_id") != epoch
            or state.get("status") != "ACTIVE" or state.get("cycle_complete_date") is not None
            or state.get("last_exit_date") is not None):
        return block("ACTIVE_CYCLE_SCOPE_INVALID")
    cycle_start = _day(state.get("cycle_start_date"))
    if allow_mirror_lag_projection and (cycle_start is None or cycle_start > checked.date()):
        return block("ACTIVE_CYCLE_START_UNVERIFIED")
    units = _qty(state.get("units_used"))
    core = _amount(state.get("core_filled_notional"))
    if (units is None or not 1 <= units <= 30 or _qty(state.get("core_units_used")) != units
            or _qty(state.get("reserve_units_used")) != 0 or core is None
            or _amount(state.get("reserve_filled_notional")) != 0 or len(cycle_intents) != units):
        return block("BUY_ONLY_UNIT_HISTORY_UNPROVEN")
    ids, keys, odnos, sequences, action_keys = set(), set(), set(), set(), set()
    total_qty, total_money = 0, Decimal(0)
    units_by_sequence = {}
    for intent in cycle_intents:
        meta = intent.get("metadata")
        identity, key, odno = intent.get("id"), intent.get("idempotency_key"), intent.get("broker_order_id")
        day = _day(intent.get("trade_date"))
        qty, requested = _qty(intent.get("filled_qty")), _qty(intent.get("requested_qty"))
        money, sequence = _amount(intent.get("filled_notional_krw")), _qty(intent.get("unit_sequence"))
        if (
            intent.get("strategy_id") != STRATEGY or intent.get("symbol") != SYMBOL
            or intent.get("cycle_id") != cycle or intent.get("trading_epoch_id") != epoch
            or intent.get("status") != "FILLED" or intent.get("side") != "BUY"
            or not isinstance(meta, dict) or meta.get("strategy_owner") != OWNER
            or ("trading_epoch_id" in meta and meta.get("trading_epoch_id") != epoch)
            or qty is None or qty <= 0 or requested != qty or money is None or money <= 0
            or not isinstance(identity, (str, int)) or not identity or identity in ids
            or not isinstance(key, str) or not key or key in keys
            or not isinstance(odno, str) or len(odno) != 10 or not odno.isascii() or not odno.isdigit()
            or day is None or day > checked.date() or (day, odno) in odnos
            or (allow_mirror_lag_projection and day < cycle_start)
            or sequence is None or sequence in sequences
        ):
            return block("INTENT_SCOPE_OWNER_OR_FILL_CONFLICT")
        action_key = meta.get("execution_claim_action_key")
        if action_key:
            if not isinstance(action_key, str) or action_key in action_keys:
                return block("CLAIM_IDENTITY_CONFLICT")
            action_keys.add(action_key)
        ids.add(identity); keys.add(key); odnos.add((day, odno)); sequences.add(sequence)
        total_qty += qty
        total_money += money
        units_by_sequence[sequence] = (qty, money)

    if sequences != set(range(1, units + 1)) or total_money != core:
        return block("DEDICATED_UNIT_OR_COST_MISMATCH")
    result.update(dedicated_ledger_qty=total_qty, dedicated_ledger_cost_krw=str(total_money))
    if total_qty != holding or total_money != cost:
        return block("BROKER_DEDICATED_AGGREGATE_MISMATCH")
    if today_pb1_sell_intents:
        return block("PB1_SELL_INTENT_CONFLICT")
    if len(pb1_open_positions) != 1:
        return block("PB1_MIRROR_NOT_UNIQUE")
    mirror = pb1_open_positions[0]
    if (str(mirror.get("code") or "").lstrip("A") != SYMBOL
            or mirror.get("status") != "OPEN" or mirror.get("trading_epoch_id") != epoch):
        return block("PB1_MIRROR_AGGREGATE_CONFLICT")
    mirror_qty, mirror_cost = _qty(mirror.get("qty")), _amount(mirror.get("total_cost"))
    mirror_lag = mirror_qty != holding or mirror_cost != cost
    if mirror_lag:
        if not allow_mirror_lag_projection:
            return block("PB1_MIRROR_AGGREGATE_CONFLICT")
        # A lagging read-only import must be an exact historical prefix, not
        # an arbitrary conflicting quantity or a competing PB1 position.
        prefix_qty, prefix_cost = 0, Decimal(0)
        prefixes = set()
        for sequence in range(1, units):
            q, a = units_by_sequence[sequence]
            prefix_qty += q
            prefix_cost += a
            prefixes.add((prefix_qty, prefix_cost))
        if (mirror.get("strategy") != "pb1_pullback_close"
                or mirror.get("position_origin") != "IMPORTED"
                or (mirror_qty, mirror_cost) not in prefixes):
            return block("PB1_MIRROR_NOT_EXACT_LAGGING_PREFIX")
    if allow_mirror_lag_projection and (
        mirror.get("strategy") != "pb1_pullback_close"
        or mirror.get("position_origin") != "IMPORTED"
    ):
        return block("PB1_MIRROR_NOT_IMPORTED")
    result.update(pb1_open_row_count=1, pb1_mirror_qty=mirror_qty)
    if claims is not None:
        if not isinstance(claims, list) or len(claims) != units or len(action_keys) != units:
            return block("CLAIM_COVERAGE_UNPROVEN")
        by_action = {}
        for claim in claims:
            if not isinstance(claim, dict):
                return block("CLAIM_EVIDENCE_INVALID")
            action = claim.get("action_key")
            if not isinstance(action, str) or action not in action_keys or action in by_action:
                return block("CLAIM_IDENTITY_CONFLICT")
            by_action[action] = claim
        for intent in cycle_intents:
            claim = by_action[intent["metadata"]["execution_claim_action_key"]]
            qty = _qty(intent["filled_qty"])
            if (claim.get("strategy_owner") != OWNER or claim.get("trading_epoch_id") != epoch
                    or claim.get("account_id") != hashlib.sha256(account_key.encode()).hexdigest()
                    or claim.get("env") != "practice" or claim.get("market") != "KR"
                    or claim.get("lifecycle_id") != f"{SYMBOL}:{cycle}"
                    or claim.get("action_state") != "SATISFIED"
                    or _qty(claim.get("target_qty")) != qty
                    or _qty(claim.get("cumulative_filled_qty")) != qty
                    or _qty(claim.get("remaining_target_qty")) != 0
                    or (allow_mirror_lag_projection and (
                        _qty(claim.get("claim_conflicts")) != 0 or claim.get("active_attempt_id") is not None
                    ))):
                return block("CLAIM_EVIDENCE_CONFLICT")
    if attempts is not None:
        if claims is None or not isinstance(attempts, list) or len(attempts) != units:
            return block("ATTEMPT_COVERAGE_UNPROVEN")
        by_attempt = {}
        for attempt in attempts:
            if not isinstance(attempt, dict):
                return block("ATTEMPT_EVIDENCE_INVALID")
            ident = attempt.get("attempt_id")
            if not isinstance(ident, str) or not ident or ident in by_attempt:
                return block("ATTEMPT_IDENTITY_CONFLICT")
            by_attempt[ident] = attempt
        matched = set()
        for intent in cycle_intents:
            ident = intent["metadata"].get("execution_submit_attempt_id")
            if not isinstance(ident, str) or ident in matched or ident not in by_attempt:
                return block("ATTEMPT_LINK_UNPROVEN")
            matched.add(ident)
            attempt = by_attempt[ident]
            qty = _qty(intent["filled_qty"])
            if (attempt.get("action_key") != intent["metadata"]["execution_claim_action_key"]
                    or attempt.get("client_order_key") != intent["idempotency_key"]
                    or attempt.get("attempt_state") != "FILLED"
                    or attempt.get("authoritative") is not True
                    or _qty(attempt.get("requested_qty")) != qty
                    or _qty(attempt.get("cumulative_filled_qty")) != qty):
                return block("ATTEMPT_EVIDENCE_CONFLICT")
    if allow_mirror_lag_projection:
        # This is a report projection only. Keep the actual PB1 row and every
        # claim intact. Native fill price is never inferred from aggregate cost.
        result["common_readonly_holding"] = {
            "code": SYMBOL, "owner": OWNER, "qty": holding,
            "physical_custody_count": 1, "broker_orderable_qty": orderable,
            "broker_aggregate_cost_krw": str(cost),
            "dedicated_ledger_cost_krw": str(total_money),
            "mirror_qty": mirror_qty, "mirror_is_lagging_prefix": mirror_lag,
            "individual_fill_price_verified": False,
            "order_authorization": False, "pb1_economic_write": False,
        }
    result.update(status="AGGREGATE_CORROBORATED_ORIGINALS_UNVERIFIED",
                  reason="INDIVIDUAL_KIS_EXECUTIONS_AND_MIRROR_PROVENANCE_NOT_CERTIFIED",
                  claim_evidence="DB_CLAIMS_CORROBORATED" if claims is not None else "NOT_SUPPLIED",
                  attempt_evidence="DB_ATTEMPTS_CORROBORATED" if attempts is not None else "NOT_SUPPLIED",
                  custody_counting="BROKER_PHYSICAL_ONCE_NEVER_ADD_PB1_MIRROR")
    if mirror_lag:
        # Preserve the legacy audit's failure status: reporting the physical
        # holding once is NOT evidence that the imported PB1 row was repaired.
        result.update(status="BLOCKED", reason="PB1_MIRROR_AGGREGATE_CONFLICT")
    return result
