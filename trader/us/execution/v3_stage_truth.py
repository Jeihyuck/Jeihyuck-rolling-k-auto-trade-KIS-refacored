"""Read exact durable v3 stage truth from account-scoped execution claims.

No mutation, claim release, KIS call or terminal-state inference occurs here.
A prior Trading Epoch's identical original portfolio/cycle is considered so
a new session cannot sell the one-time partial again.
"""
from __future__ import annotations

import hashlib
import os
import re

from sqlalchemy import text


V3_ACTIONS = ("PROFIT_DEFENSE_PARTIAL", "RUNNER_FINAL")


def classify_v3_claim_rows(rows: list[dict] | None) -> dict[str, str]:
    if rows is None:
        return {stage: "UNKNOWN" for stage in V3_ACTIONS}
    status = {stage: "NOT_TRIGGERED" for stage in V3_ACTIONS}
    for row in rows:
        action = str(row.get("action") or "").upper()
        state = str(row.get("action_state") or "").upper()
        if action not in status:
            continue
        new = "DONE" if state == "SATISFIED" else "ACTIVE_ORDER" if state in {
            "OPEN", "IN_FLIGHT", "UNCERTAIN", "PARTIALLY_SATISFIED"
        } else "BLOCKED"
        # Any unverified/broker active state is more conservative than DONE,
        # even if contradictory rows are present in two epochs.
        precedence = {"NOT_TRIGGERED": 0, "DONE": 1, "ACTIVE_ORDER": 2, "BLOCKED": 3}
        if precedence[new] > precedence[status[action]]:
            status[action] = new
    return status


def _fresh_scope_query_requested() -> bool:
    return (
        os.getenv("WSL_RUN_MARKET", "").upper() == "US"
        and os.getenv("KIS_ENV", "").lower() == "practice"
        and os.getenv("STRATEGY_ENV", "").lower() == "practice"
        and os.getenv("US_ORDER_ARMED", "0").lower() in {"1", "true", "yes", "on"}
        and os.getenv("US_V3_STAGE_SCOPE_ONE_QUERY_ENABLED", "1") == "1"
    )


def _read_stage_states_with_current_scope(
    engine, *, lifecycle_id: str, position_cycle_id: str,
    portfolio_epoch_id: str, contract_sha: str,
) -> dict[str, str]:
    """One fresh statement proves the exact active account and stage rows.

    The old separate active-epoch lookup and subsequent claim read need two
    checkouts. This read-only statement uses one MVCC observation instead.
    The stage query intentionally spans prior trading epochs for the exact
    same original portfolio/cycle/contract, as before. It grants no execute
    authority and never memoizes between safety and trend evaluations.
    """
    from trader.account_state import get_account_key, resolve_env_name

    if resolve_env_name() != "practice":
        return classify_v3_claim_rows(None)
    raw_account = get_account_key(env="practice")
    if not isinstance(raw_account, str) or not raw_account:
        return classify_v3_claim_rows(None)
    account_hash = hashlib.sha256(raw_account.encode("utf-8")).hexdigest()
    with engine.connect() as conn:
        row = conn.execute(text("""
            WITH active_scope AS (
                SELECT COUNT(*) AS active_count
                  FROM (
                    SELECT trading_epoch_id
                      FROM trading_epochs
                     WHERE env='practice' AND account_id=:raw_account
                       AND status='ACTIVE'
                     LIMIT 2
                  ) AS active
            )
            SELECT scope.active_count, stage_rows.claims
              FROM active_scope AS scope
              LEFT JOIN LATERAL (
                SELECT COALESCE(jsonb_agg(jsonb_build_object(
                    'action', c.action, 'action_state', c.action_state
                )), '[]'::jsonb) AS claims
                  FROM us_execution_claims AS c
                 WHERE scope.active_count=1
                   AND c.env='practice' AND c.market='US'
                   AND c.account_id=:account AND c.strategy_owner='US_STANDARD'
                   AND c.lifecycle_id=:lifecycle AND c.position_cycle_id=:cycle
                   AND c.portfolio_epoch_id=:portfolio
                   AND c.action_instance=:sha
                   AND c.action IN ('PROFIT_DEFENSE_PARTIAL','RUNNER_FINAL')
              ) AS stage_rows ON TRUE
        """), {
            "raw_account": raw_account, "account": account_hash, "lifecycle": lifecycle_id,
            "cycle": position_cycle_id, "portfolio": portfolio_epoch_id, "sha": contract_sha,
        }).mappings().one()
    claims = row.get("claims")
    if row.get("active_count") != 1 or not isinstance(claims, list) or any(
            not isinstance(claim, dict) for claim in claims):
        return classify_v3_claim_rows(None)
    return classify_v3_claim_rows(claims)


def read_v3_lifecycle_stage_states(
    *, lifecycle_id: str, position_cycle_id: str,
    portfolio_epoch_id: str, contract_sha: str,
) -> dict[str, str]:
    unknown = {stage: "UNKNOWN" for stage in V3_ACTIONS}
    if not all((lifecycle_id, position_cycle_id, portfolio_epoch_id)) or not re.fullmatch(
        r"[a-f0-9]{64}", str(contract_sha or "")
    ):
        return unknown
    try:
        from trader.us.db.repos import _get_engine_or_none, _us_execution_claim_scope
        if _fresh_scope_query_requested():
            engine = _get_engine_or_none()
            if engine is None:
                return unknown
            if getattr(getattr(engine, "dialect", None), "name", None) == "postgresql":
                return _read_stage_states_with_current_scope(
                    engine, lifecycle_id=lifecycle_id, position_cycle_id=position_cycle_id,
                    portfolio_epoch_id=portfolio_epoch_id, contract_sha=contract_sha,
                )
        scope = _us_execution_claim_scope()
        if scope.get("env") != "practice" or not scope.get("account_id") or not scope.get("trading_epoch_id"):
            return unknown
        engine = _get_engine_or_none()
        if engine is None:
            return unknown
        with engine.connect() as conn:
            rows = conn.execute(text("""
                SELECT action, action_state FROM us_execution_claims
                 WHERE env='practice' AND market='US'
                   AND account_id=:account AND strategy_owner='US_STANDARD'
                   AND lifecycle_id=:lifecycle AND position_cycle_id=:cycle
                   AND portfolio_epoch_id=:portfolio
                   AND action_instance=:sha
                   AND action IN ('PROFIT_DEFENSE_PARTIAL','RUNNER_FINAL')
            """), {
                "account": scope["account_id"], "lifecycle": lifecycle_id,
                "cycle": position_cycle_id, "portfolio": portfolio_epoch_id,
                "sha": contract_sha,
            }).mappings().all()
        return classify_v3_claim_rows([dict(row) for row in rows])
    except Exception:
        # A DB error can never imply NOT_TRIGGERED.
        return unknown
