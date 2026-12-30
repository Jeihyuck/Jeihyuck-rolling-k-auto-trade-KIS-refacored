"""Read-only current KR Infinite custody projection for the common audit.

The canonical PB1 positions table is deliberately NOT updated. Native
broker balance proves the physical account holding; the independent sleeve
ledger, claims and attempts prove the same scoped aggregate. No individual
execution price is inferred.
"""
from __future__ import annotations

from datetime import datetime, time, timedelta
import time as monotonic_clock
from zoneinfo import ZoneInfo

from sqlalchemy import text

from trader.kr.infinite.active_custody_audit import audit_active_buy_only_custody, _qty, _amount


def _block(reason):
    return {"status": "BLOCKED", "reason": reason, "order_authorization": False,
            "updated_rows": 0}


def _current_or_unknown(row, start):
    value = row.get("filled_at") or row.get("created_at")
    try:
        stamp = value if isinstance(value, datetime) else datetime.fromisoformat(str(value))
        return stamp.utcoffset() is None or stamp >= start
    except (TypeError, ValueError):
        return True


def native_practice_account_key(kis):
    """Account identity must come from the actual broker client, not env fallback."""
    cano = str(getattr(kis,"CANO","") or "")
    product = str(getattr(kis,"ACNT_PRDT_CD","") or "")
    if (str(getattr(kis,"env","") or "").lower() != "practice"
            or len(cano) != 8 or not cano.isascii() or not cano.isdigit()
            or len(product) != 2 or not product.isascii() or not product.isdigit()):
        return None
    from trader.account_state import get_account_key
    return get_account_key(env="practice",cano=cano,product_code=product)


def observe_native_kodex_custody(*, broker_snapshot, source, broker_account,
                                 configured_account, original_at, observed_now):
    """One fresh physical balance observation, never a PB1-row fallback."""
    unknown = {"status":"UNKNOWN", "qty":None}
    if (
        source != "api" or not broker_account or broker_account != configured_account
        or "unknown" in str(configured_account).lower()
        or not isinstance(original_at, datetime) or original_at.utcoffset() is None
        or not isinstance(observed_now, datetime) or observed_now.utcoffset() is None
        or not 0 <= (observed_now - original_at).total_seconds() <= 20
        or not isinstance(broker_snapshot,dict)
    ):
        return {**unknown,"reason":"FRESH_SCOPED_BROKER_PROOF_REQUIRED"}
    raw=broker_snapshot
    if (
        str(raw.get("rt_cd")) != "0" or raw.get("_kr_native_book_complete") is not True
        or not raw.get("output2")
        or any(raw.get(k) for k in ("_diag_stub","_stub","_kis_disabled"))
        or any(str(raw.get(k) or "").strip() for k in
               ("ctx_area_fk100","ctx_area_nk100","CTX_AREA_FK100","CTX_AREA_NK100"))
        or not isinstance(raw.get("output1"),list)
    ):
        return {**unknown,"reason":"BROKER_FULL_NATIVE_SNAPSHOT_REQUIRED"}
    seen=set()
    target=None
    for row in raw["output1"]:
        if not isinstance(row,dict):
            return {**unknown,"reason":"BROKER_POSITION_ROW_INVALID"}
        code=str(row.get("pdno") or "").strip().removeprefix("A")
        qty=_qty(row.get("hldg_qty"))
        if len(code)!=6 or not code.isascii() or not code.isdigit() or code in seen or qty is None:
            return {**unknown,"reason":"BROKER_POSITION_IDENTITY_OR_QUANTITY_INVALID"}
        seen.add(code)
        if code=="122630":
            target=row
    if target is None or _qty(target["hldg_qty"])==0:
        return {"status":"BROKER_PHYSICAL_ZERO","qty":0,"reason":"COMPLETE_NATIVE_BALANCE_ZERO"}
    cost=_amount(target.get("pchs_amt"))
    avg=_amount(target.get("pchs_avg_pric"))
    return {"status":"BROKER_PHYSICAL_ONLY","qty":_qty(target["hldg_qty"]),
            "broker_aggregate_cost_krw":str(cost) if cost is not None else None,
            "broker_average_cost_krw":str(avg) if avg is not None else None,
            "native_row":dict(target),"reason":"DEDICATED_LEDGER_NOT_YET_CORROBORATED"}


def read_common_dedicated_holding(*, engine, broker_snapshot, source,
                                  broker_account, configured_account, audited_epoch,
                                  original_at, observed_now):
    """Read complete proof in one READ ONLY repeatable-read database snapshot.

    The broker identity and original response timestamp must be independently
    supplied by the caller. No cache or later report timestamp can establish
    fresh physical custody.
    """
    if (
        source != "api" or not broker_account or broker_account != configured_account
        or "unknown" in str(configured_account).lower()
        or not audited_epoch or not isinstance(original_at, datetime)
        or original_at.utcoffset() is None
        or not isinstance(observed_now, datetime) or observed_now.utcoffset() is None
        or not 0 <= (observed_now - original_at).total_seconds() <= 20
        or getattr(getattr(engine, "dialect", None), "name", None) != "postgresql"
    ):
        return _block("FRESH_SCOPED_BROKER_PROOF_REQUIRED")
    physical = observe_native_kodex_custody(
        broker_snapshot=broker_snapshot, source=source, broker_account=broker_account,
        configured_account=configured_account, original_at=original_at, observed_now=observed_now,
    )
    if physical["status"] != "BROKER_PHYSICAL_ONLY":
        return _block(physical["reason"])
    started = monotonic_clock.monotonic()
    try:
        from trader.db.trading_epoch import active_trading_epoch_id
        with engine.connect().execution_options(isolation_level="REPEATABLE READ") as conn:
            with conn.begin():
                conn.execute(text("SET TRANSACTION READ ONLY"))
                epoch = active_trading_epoch_id(
                    conn, env="practice", account_id=configured_account, required=True,
                )
                if str(epoch) != str(audited_epoch):
                    return _block("ACTIVE_EPOCH_CHANGED")

                def rows(sql, **params):
                    return [dict(row) for row in conn.execute(text(sql),params).mappings().all()]

                states = rows("""
                    SELECT * FROM kr_infinite_state
                    WHERE trading_epoch_id=:epoch AND strategy_id='KR_INFINITE_V1' AND symbol='122630'
                """, epoch=epoch)
                if len(states) != 1:
                    return _block("ACTIVE_CYCLE_NOT_UNIQUE")
                cycle, start_day = states[0].get("cycle_id"), states[0].get("cycle_start_date")
                if not cycle or not start_day:
                    return _block("ACTIVE_CYCLE_SCOPE_INVALID")
                start = datetime.combine(start_day, time.min, ZoneInfo("Asia/Seoul"))
                intents = rows("""
                    SELECT * FROM kr_infinite_order_intents
                    WHERE trading_epoch_id=:epoch AND symbol='122630' AND cycle_id=:cycle
                """, epoch=epoch, cycle=cycle)
                mirrors = rows("""
                    SELECT code,strategy,status,qty,total_cost,position_origin,
                           position_cycle_id,trading_epoch_id
                    FROM positions
                    WHERE env='practice' AND trading_epoch_id=:epoch
                      AND code IN ('122630','A122630') AND status='OPEN'
                """, epoch=epoch)
                older_unresolved = rows("""
                    SELECT id FROM kr_infinite_order_intents WHERE trading_epoch_id=:epoch
                       AND symbol='122630' AND cycle_id<>:cycle
                       AND (status IS NULL OR status NOT IN ('FILLED','CANCELLED','REJECTED','EXPIRED'))
                """, epoch=epoch,cycle=cycle)
                if older_unresolved:
                    return _block("PRIOR_DEDICATED_ORDER_UNRESOLVED")
                common_orders = rows("""
                    SELECT order_id FROM orders WHERE env='practice'
                      AND trading_epoch_id=:epoch AND code IN ('122630','A122630')
                      AND (created_at IS NULL OR created_at>=:start)
                """, epoch=epoch, start=start)
                common_fills = rows("""
                    SELECT filled_at,created_at FROM fills WHERE env='practice'
                      AND trading_epoch_id=:epoch AND code IN ('122630','A122630')
                """, epoch=epoch)
                conflicts = common_orders + [row for row in common_fills if _current_or_unknown(row,start)]
                action_keys = [
                    row["metadata"].get("execution_claim_action_key") for row in intents
                    if isinstance(row.get("metadata"),dict)
                    and isinstance(row["metadata"].get("execution_claim_action_key"),str)
                ]
                claims = rows("""
                    SELECT * FROM execution_claims
                    WHERE action_key = ANY(:keys)
                       OR (trading_epoch_id=:epoch AND lifecycle_id=:life)
                """, keys=action_keys, epoch=epoch, life=f"122630:{cycle}")
                attempts = rows("""
                    SELECT * FROM execution_attempts WHERE action_key = ANY(:keys)
                """, keys=action_keys)
                mirror_cycles = [str(row["position_cycle_id"]) for row in mirrors if row.get("position_cycle_id")]
                conflicts += rows("""
                    SELECT action_key FROM execution_claims
                    WHERE trading_epoch_id=:epoch AND lifecycle_id=ANY(:cycles)
                      AND strategy_owner<>'KR_INFINITE'
                """, epoch=epoch, cycles=mirror_cycles)
        scope = dict(market="KR",env="practice",account_key=configured_account,trading_epoch_id=str(epoch))
        return audit_active_buy_only_custody(
            broker_evidence={"source":"KIS","state":"OK","raw_snapshot_available":True,
                             "checked_at_kst":original_at.astimezone(ZoneInfo("Asia/Seoul")).isoformat(),
                             "raw_snapshot":broker_snapshot},
            broker_scope=scope,ledger_scope=scope,active_states=states,cycle_intents=intents,
            pb1_open_positions=mirrors,today_pb1_sell_intents=conflicts,
            claims=claims,attempts=attempts,query_complete=True,allow_mirror_lag_projection=True,
            observed_now_kst=observed_now + timedelta(seconds=monotonic_clock.monotonic() - started),
        )
    except Exception as exc:
        return _block("COMPLETE_READ_ONLY_PROOF_UNAVAILABLE:" + type(exc).__name__)
