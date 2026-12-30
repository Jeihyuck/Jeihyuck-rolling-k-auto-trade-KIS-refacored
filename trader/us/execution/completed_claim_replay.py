"""Fresh locked terminal US TP claim replay proof.

No order permission and no receipt/TP/accounting bypass. The caller has
already reconciled the actual native fill in its economic transaction.
"""
from __future__ import annotations
from dataclasses import dataclass
from typing import Any
from sqlalchemy import text
from trader.us.utils.order_no import normalize_us_order_no


@dataclass(frozen=True)
class USCompletedFillScope:
    account_id: str
    trading_epoch_id: str
    portfolio_epoch_id: str
    position_cycle_id: str
    client_order_key: str
    attempt_id: str
    trade_date: str
    symbol: str
    stage: str
    broker_order_no: str
    quantity: int


def claim_eligible(row: Any, scope: Any, *, state: str, observed_qty: int | None,
                   authoritative: bool) -> bool:
    if not isinstance(scope, USCompletedFillScope) or row is None:
        return False
    return bool(
        scope.stage in {"tp1","tp2","tp3"} and scope.quantity>0
        and all((scope.account_id,scope.trading_epoch_id,scope.portfolio_epoch_id,
                 scope.position_cycle_id,scope.client_order_key,scope.attempt_id,
                 scope.trade_date,scope.symbol,scope.broker_order_no))
        and str(row["env"])=="practice" and str(row["market"])=="US"
        and str(row["strategy_owner"])=="US_STANDARD"
        and str(row["action"]).upper() in {scope.stage.upper(),"TAKE_PROFIT_"+scope.stage.upper()}
        and str(row["account_id"])==scope.account_id
        and str(row["trading_epoch_id"])==scope.trading_epoch_id
        and str(row["portfolio_epoch_id"])==scope.portfolio_epoch_id
        and str(row["position_cycle_id"])==str(row["lifecycle_id"])==scope.position_cycle_id
        and str(row["trade_date"])==scope.trade_date
        and row["action_state"]=="SATISFIED" and row["active_attempt_id"] is None
        and row["claim_conflicts"]==0 and row["filled_qty_before_attempt"]==0
        and state=="FILLED" and authoritative
        and observed_qty==scope.quantity==row["target_qty"]==row["cumulative_filled_qty"]
        and row["remaining_target_qty"]==0
    )


def attempt_eligible(row: Any, scope: USCompletedFillScope) -> bool:
    return bool(row is not None
        and str(row["attempt_id"])==scope.attempt_id
        and str(row["client_order_key"])==scope.client_order_key
        and row["attempt_state"]=="FILLED" and row["authoritative"] is True
        and row["requested_qty"]==row["cumulative_filled_qty"]==scope.quantity)


def _prior_no_send(history, events, scope):
    """Only exact authoritative pre-HTTP abandonment is non-economic NULL."""
    allowed={"BROKER_CLAIM_PREPARED","BROKER_SUBMIT_STARTED",
             "BROKER_SUBMIT_ABORTED_PRE_IO","BROKER_SUBMIT_ABORTED_BEFORE_BOUNDARY"}
    seen=set()
    for attempt in history:
        key=str(attempt.get("client_order_key") or "")
        attempt_id=str(attempt.get("attempt_id") or "")
        if (not key or not attempt_id or key==scope.client_order_key or key in seen
                or attempt.get("attempt_state")!="ABANDONED_PRE_SUBMIT"
                or attempt.get("authoritative") is not True
                or attempt.get("cumulative_filled_qty") not in (None,0)):
            return False
        seen.add(key)
        rows=[e for e in events if e.get("client_order_key")==key]
        aborts=0
        for e in rows:
            payload=e.get("payload")
            if not isinstance(payload,dict):
                return False
            if (str(e.get("submit_attempt_id") or "")!=attempt_id
                    or e.get("raw_broker_order_no") or e.get("canonical_broker_order_no")
                    or e.get("cumulative_filled_qty") not in (None,0)
                    or e.get("requested_qty") not in (None,0,attempt.get("requested_qty"))):
                return False
            kind=e.get("event_type")
            # Typed columns are authoritative; contradictory broker evidence
            # inside the event payload can only make this optimization decline.
            if (any(payload.get(k) not in (None,"") for k in
                    ("broker_order_no","raw_broker_order_no","canonical_broker_order_no","order_no"))
                    or any(payload.get(k) not in (None,"",0,"0") for k in
                           ("cumulative_filled_qty","filled_qty","qty_filled"))
                    or str(payload.get("broker_status") or "").upper() in {
                        "ACK","ACKED","OPEN","FILLED","PARTIALLY_FILLED","CANCELLED",
                        "REJECTED","UNKNOWN","UNRESOLVED",
                    }):
                return False
            scoped={
                "account_id":scope.account_id,"trading_epoch_id":scope.trading_epoch_id,
                "portfolio_epoch_id":scope.portfolio_epoch_id,"position_cycle_id":scope.position_cycle_id,
                "symbol":scope.symbol,"side":"SELL","trade_date":scope.trade_date,
            }
            if any(e.get(k) not in (None,"",v) for k,v in scoped.items()):
                return False
            if kind in {"BROKER_SUBMIT_ABORTED_PRE_IO","BROKER_SUBMIT_ABORTED_BEFORE_BOUNDARY"}:
                if (any(e.get(k)!=v for k,v in scoped.items())
                        or e.get("requested_qty")!=attempt.get("requested_qty")
                        or payload.get("strategy_owner")!="US_STANDARD"):
                    return False
                aborts+=1
            elif kind in allowed:
                continue
            elif kind=="JOURNAL_REPLAY_STARTED" and not payload.get("broker_status"):
                continue
            elif kind=="JOURNAL_REPLAY_UNRESOLVED" and payload.get("broker_status")=="NO_MATCH":
                continue
            else:
                return False
        if aborts!=1:
            return False
    return all(e.get("client_order_key") in seen for e in events)


def _stage_done(rows, scope):
    if len(rows)!=1:
        return False
    r=rows[0]; st=scope.stage
    state=r.get("state") or {}
    meta=state.get("meta") or {}
    by_key=meta.get(st+"_fills_by_order_key") or {}
    return bool(r.get("stage_status")=="DONE"
        and r.get("client_order_key")==scope.client_order_key
        and normalize_us_order_no(r.get("canonical_broker_order_no"))==normalize_us_order_no(scope.broker_order_no)
        and r.get("requested_qty")==r.get("cumulative_filled_qty")==scope.quantity
        and state.get(st+"_done") is True and state.get(st+"_pending") is False
        and meta.get(st+"_qty")==meta.get(st+"_filled_qty")==scope.quantity
        and by_key.get(scope.client_order_key)==scope.quantity)


def fresh_history(conn, *, action_key: str, scope: USCompletedFillScope):
    """Return canonical history facts plus a narrowly verified no-op witness.

    Caller already holds the action and target attempt locks. One fresh
    statement projects every attempt, all prior client-key events (including
    contradictory ones), absence of broker rows/fills, and exact current TP.
    A DB failure is NOT a no-op. Full canonical reconcile still runs when
    the durable proof is incomplete or changed.
    """
    row=conn.execute(text("""
        WITH history AS MATERIALIZED (
            SELECT attempt_id,attempt_no,client_order_key,requested_qty,
                   cumulative_filled_qty,attempt_state,authoritative
              FROM us_execution_attempts WHERE action_key=:action
        ), prior AS (
            SELECT client_order_key FROM history WHERE attempt_id<>:attempt
        )
        SELECT
          ARRAY(SELECT row_to_json(h) FROM
              (SELECT * FROM history ORDER BY attempt_no) h) AS attempts,
          ARRAY(SELECT row_to_json(e) FROM (
              SELECT client_order_key,submit_attempt_id,event_type,raw_broker_order_no,
                     canonical_broker_order_no,cumulative_filled_qty,requested_qty,account_id,
                     trading_epoch_id,portfolio_epoch_id,position_cycle_id,
                     symbol,side,trade_date,payload
                FROM us_order_events WHERE client_order_key IN (SELECT client_order_key FROM prior)
          ) e) AS events,
          EXISTS(SELECT 1 FROM us_orders WHERE client_order_key IN (SELECT client_order_key FROM prior)) AS has_orders,
          EXISTS(SELECT 1 FROM us_fills WHERE client_order_key IN (SELECT client_order_key FROM prior)) AS has_fills,
          ARRAY(SELECT row_to_json(t) FROM (
              SELECT stage_status,client_order_key,canonical_broker_order_no,
                     requested_qty,cumulative_filled_qty,state
                FROM us_profit_capture_lifecycle
               WHERE trade_date=:td AND symbol=:sym AND position_lifecycle_id=:cycle
                 AND stage=:stage AND trading_epoch_id=:epoch
          ) t) AS stages
    """),{"action":action_key,"attempt":scope.attempt_id,"td":scope.trade_date,
          "sym":scope.symbol,"cycle":scope.position_cycle_id,
          "stage":scope.stage,"epoch":scope.trading_epoch_id}).mappings().one()
    attempts=row["attempts"]
    if not attempts or any(not isinstance(a,dict) for a in attempts):
        raise RuntimeError("US_COMPLETED_CLAIM_HISTORY_UNVERIFIED")
    latest=str(attempts[-1]["attempt_id"])
    others=[a for a in attempts if str(a["attempt_id"])!=scope.attempt_id]
    # Same arithmetic as the canonical reconciliation for non-eligible cases.
    # It is NEVER proof of no-send: that requires the separate exact witness.
    known_other=sum(int(a["cumulative_filled_qty"]) for a in others
                    if a["cumulative_filled_qty"] is not None)
    try:
        exact=(latest==scope.attempt_id
               and [a["attempt_no"] for a in attempts]==list(range(1,len(attempts)+1))
               and all(type(a.get("requested_qty")) is int and a["requested_qty"]>0 for a in attempts)
               and len(others)==len(attempts)-1
               and not row["has_orders"] and not row["has_fills"]
               and _prior_no_send(others,row["events"],scope)
               and _stage_done(row["stages"],scope))
    except (TypeError,ValueError,KeyError,AttributeError):
        exact=False
    return latest,bool(others),known_other,bool(exact)
