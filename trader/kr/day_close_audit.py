"""Read-only end-of-day frozen DAY V2 obligation audit.

Zero balance is not a fill; this never changes orders, positions or claims.
"""
from datetime import datetime, time, timezone
from decimal import Decimal, InvalidOperation
from zoneinfo import ZoneInfo
from pathlib import PurePath
import traceback
import logging
import os
from trader.kr.day_trade_v2 import frozen_plan
from trader.kr.day_trade_cancel import is_day_v2_sell, persisted_cancel_proof

KST=ZoneInfo("Asia/Seoul")
logger = logging.getLogger(__name__)


class AuditInputError(ValueError):
    """A bounded reason code and field metadata; do not retain input values."""
    def __init__(self, reason, *, field, value, code=None):
        super().__init__(reason)
        self.reason = reason
        self.field = field
        self.value_type = type(value).__name__
        self.code = _safe_code(code)


def _safe_code(code):
    return code if isinstance(code, str) and len(code) == 6 and code.isascii() and code.isdigit() else None


def _diagnostic(exc, *, stage, code=None, field=None, value=None):
    # Frames only: no exception messages, source lines, local variables or
    # raw broker/DB payloads (which may contain account information).
    return {
        "stage": stage,
        "reason": exc.reason if isinstance(exc, AuditInputError) else "KR_DAY_CLOSE_STAGE_FAILED",
        "error_type": type(exc).__name__,
        "field": exc.field if isinstance(exc, AuditInputError) else field,
        "value_type": exc.value_type if isinstance(exc, AuditInputError) else type(value).__name__,
        "code": (exc.code or _safe_code(code)) if isinstance(exc, AuditInputError) else _safe_code(code),
        "stack": [{"file": PurePath(frame.filename).name, "line": frame.lineno, "function": frame.name}
                  for frame in traceback.extract_tb(exc.__traceback__)[-8:]],
    }


def _failure(stage, exc, *, preliminary=None):
    preliminary = preliminary or {}
    return {**preliminary, "day_close_state": "DAY_EXIT_UNVERIFIED",
            "day_close_pending": 1, "day_close_audit_state": "FAILED",
            "day_close_reasons": [*preliminary.get("day_close_reasons", []), "AUDIT_EXECUTION_UNVERIFIED"],
            "day_close_diagnostics": [*preliminary.get("day_close_diagnostics", []),
                                      _diagnostic(exc, stage=stage)]}



def _qty(value, *, code=None, field="qty"):
    try:
        n = Decimal(str(value))
        if not n.is_finite() or n < 0 or n != n.to_integral_value():
            raise ValueError
        return int(n)
    except (ValueError, TypeError, InvalidOperation, OverflowError):
        raise AuditInputError("KR_DAY_CLOSE_INVALID_QUANTITY", field=field, value=value, code=code) from None


def _day(value, *, code=None, field="clock"):
    try:
        at = value if isinstance(value, datetime) else datetime.fromisoformat(str(value))
    except (ValueError, TypeError, OverflowError):
        raise AuditInputError("KR_DAY_CLOSE_INVALID_CLOCK", field=field, value=value, code=code) from None
    if at.tzinfo is None or at.utcoffset() is None:
        raise AuditInputError("KR_DAY_CLOSE_NAIVE_CLOCK", field=field, value=value, code=code)
    return at.astimezone(KST).date()


def _read_balance(raw):
    if (not isinstance(raw,dict) or raw.get("_diag_stub") or raw.get("_stub")
            or raw.get("_source")=="http_disabled_stub"
            or raw.get("rt_cd") not in (None,"0",0)
            or not isinstance(raw.get("output1"),list)
            or not raw.get("output2")):
        raise AuditInputError("KR_DAY_CLOSE_BALANCE_UNVERIFIED", field="balance", value=raw)
    if str(raw.get("ctx_area_fk100") or "").strip() or str(raw.get("ctx_area_nk100") or "").strip():
        raise AuditInputError("KR_DAY_CLOSE_BALANCE_INCOMPLETE", field="pagination", value=raw)
    result, errors, seen = {}, [], set()
    for row in raw["output1"]:
        code = _safe_code(row.get("pdno")) if isinstance(row, dict) else None
        try:
            if not code:
                raise AuditInputError("KR_DAY_CLOSE_BALANCE_IDENTITY", field="pdno", value=row.get("pdno") if isinstance(row, dict) else row)
            if code in seen:
                raise AuditInputError("KR_DAY_CLOSE_BALANCE_DUPLICATE", field="pdno", value=code, code=code)
            seen.add(code)
            result[code] = _qty(row.get("hldg_qty"), code=code, field="hldg_qty")
        except AuditInputError as exc:
            errors.append(exc)
    return result, errors


def holdings_from_full_raw(raw):
    result, errors = _read_balance(raw)
    if errors:
        raise errors[0]
    return result


def _legacy_closed_candidates(positions):
    if os.getenv("KR_DAY_CLOSE_PROVEN_LEGACY_UTC_CLOCK", "1") != "1":
        return []
    candidates = []
    for row in positions:
        closed = row.get("closed_ts")
        if (row.get("code") == "122630" or row.get("status") != "CLOSED"
                or row.get("closed_reason") != "FULL_SELL" or row.get("qty") != 0
                or not isinstance(closed, datetime) or closed.tzinfo is not None):
            continue
        try:
            if frozen_plan(row) is not None:
                candidates.append(row)
        except ValueError:
            # The normal audit must report the invalid frozen contract.
            continue
    return candidates


def _with_proven_legacy_closed_clocks(positions, orders, fills, *, account):
    """Narrow read-only clock representation proof, not new execution proof.

    A legacy TIMESTAMP WITHOUT TIME ZONE may store a UTC wall clock. Do not
    guess UTC on a generic naive clock: only a unique, latest scoped native
    SELL with an exact original amount and existing economic watermark may
    provide its already-persisted aware clock. Timestamp proxy quality stays
    proxy; the separate economic settlement audit remains authoritative.
    """
    from trader.kr.native_cumulative_amount import audit_native_sell_amount, object_value
    normalized = [dict(row) for row in positions]
    proofs = []
    for row in _legacy_closed_candidates(normalized):
        keys = ("env", "code", "position_cycle_id", "portfolio_epoch_id", "trading_epoch_id")
        related = [dict(f) for f in fills if f.get("side") == "SELL"
                   and all(row.get(k) is not None and str(f.get(k)) == str(row[k]) for k in keys)]
        if not related:
            continue
        def aware_at(f):
            at = f.get("filled_at")
            return at if isinstance(at, datetime) and at.tzinfo is not None and at.utcoffset() is not None else None
        if any(aware_at(f) is None for f in related):
            continue
        latest = max(aware_at(f) for f in related)
        final_rows = [f for f in related if aware_at(f) == latest]
        if len(final_rows) != 1 or latest.astimezone(timezone.utc).replace(tzinfo=None) != row["closed_ts"]:
            continue
        final = final_rows[0]
        matching = [dict(o) for o in orders if str(o.get("order_id") or "") == str(final.get("order_id") or "")
                    and o.get("side") == "SELL" and o.get("status") == "FILLED"
                    and all(str(o.get(k) or "") == str(row.get(k) or "") for k in keys)]
        if len(matching) != 1:
            continue
        order = {**matching[0], "scope_account": account}
        if not order.get("kis_odno") or order.get("broker_order_id") != order["kis_odno"]:
            continue
        order_rows = [dict(f) for f in fills if str(f.get("order_id") or "") == str(order["order_id"])]
        check = audit_native_sell_amount(order, order_rows, row, account=account)
        if check.get("reason") is not None or check.get("qty") != order.get("qty"):
            continue
        source = object_value(final.get("fill_meta_json")).get("filled_at_source")
        if source not in ("ORDER_TIME_PROXY", "KIS_EXECUTION_TIMESTAMP"):
            continue
        row["closed_ts"] = latest
        proofs.append({"code": row["code"], "source": source,
                       "rule": "EXACT_PERSISTED_SELL_UTC_CLOCK", "economic_settlement_changed": False})
    return normalized, proofs


def evaluate_obligations(positions,orders,holdings,*,now):
    """Only exact scoped data supplied by audit(); no authorization."""
    unresolved=[]
    codes=set()
    cycles=set()
    diagnostics=[]
    day=_day(now, field="now")
    for pos in positions:
        if pos["code"]=="122630":
            continue
        try:
            plan=frozen_plan(pos)
        except ValueError as exc:
            diagnostics.append(_diagnostic(exc, stage="POSITION_CONTRACT", code=pos.get("code"), field="entry_exit_plan_json", value=pos.get("entry_exit_plan_json")))
            unresolved.append("INVALID_DAY_CONTRACT")
            continue
        if plan is None:
            continue
        try:
            if pos["status"]=="CLOSED" and pos.get("closed_ts") and _day(pos["closed_ts"], code=pos["code"], field="closed_ts")<day:
                continue
            quantity = _qty(pos.get("qty"), code=pos["code"])
        except AuditInputError as exc:
            diagnostics.append(_diagnostic(exc, stage="POSITION"))
            unresolved.append("POSITION_DATA_UNVERIFIED")
            codes.add(pos["code"])
            cycles.add(pos["position_cycle_id"])
            continue
        codes.add(pos["code"])
        cycles.add(pos["position_cycle_id"])
        if pos["status"]!="CLOSED" or quantity!=0:
            unresolved.append("DB_POSITION_NOT_CLOSED:"+pos["code"])
    for order in orders:
        if order["code"]=="122630":
            continue
        req=order.get("request_json") or {}
        if not isinstance(req,dict):
            if order["position_cycle_id"] in cycles:
                unresolved.append("ORDER_REQUEST_INVALID:"+order["code"])
            continue
        try:
            contract=frozen_plan({"entry_exit_plan_json":req.get("entry_exit_plan")})
        except ValueError as exc:
            diagnostics.append(_diagnostic(exc, stage="ORDER_CONTRACT", code=order.get("code"), field="entry_exit_plan", value=req.get("entry_exit_plan")))
            unresolved.append("INVALID_DAY_ORDER_CONTRACT:"+order["code"])
            continue
        if contract is None and order["position_cycle_id"] not in cycles:
            continue
        status=order["status"]
        if status=="FILLED":
            # The economic close audit separately verifies priced fills.
            if order["side"]=="BUY" and order["position_cycle_id"] not in cycles:
                # Ignore old fully closed cycles, but a current BUY without a
                # corresponding DAY position is an unresolved obligation.
                try:
                    source_field = "submitted_at" if order.get("submitted_at") else "created_at"
                    if _day(order.get(source_field), code=order["code"], field=source_field)==day:
                        unresolved.append("BUY_WITHOUT_POSITION:"+order["code"])
                        codes.add(order["code"])
                except AuditInputError as exc:
                    diagnostics.append(_diagnostic(exc, stage="ORDER"))
                    unresolved.append("ORDER_DATE_UNVERIFIED")
                    codes.add(order["code"])
            continue
        if status=="CANCELLED" and is_day_v2_sell(order,req):
            response=order.get("response_json") or {}
            if isinstance(response,dict) and persisted_cancel_proof(order,response) is not None:
                continue
        # A rejected/cancelled BUY or SELL without exact terminal proof is
        # conservatively pending, not a reason to re-submit anything.
        unresolved.append("ORDER_UNPROVEN:"+order["code"])
        codes.add(order["code"])
    if not codes and not unresolved:
        return {"day_close_state":"NOT_APPLICABLE","day_close_pending":0,"day_close_codes":[],
                "day_close_audit_state":"OK", "day_close_diagnostics":[]}
    for code in sorted(codes):
        if holdings is None:
            unresolved.append("BROKER_BALANCE_UNVERIFIED:"+code)
        elif holdings.get(code,0)>0:
            unresolved.append("BROKER_HOLDING_NONZERO:"+code)
    # Observing zero before the closing auction ends is not through-close
    # evidence. Keep the obligation pending until a fresh post-close read.
    if now.astimezone(KST).time()<time(15,30):
        unresolved.append("MARKET_CLOSE_NOT_YET_OBSERVED")
    return {"day_close_state":"DAY_EXIT_PENDING" if unresolved else "DAY_ZERO_OBSERVED",
            "day_close_pending":int(bool(unresolved)), "day_close_codes":sorted(codes),
            "day_close_reasons":unresolved,"day_close_observed_at":now.isoformat(),
            "day_close_audit_state":"PARTIAL" if diagnostics else "OK",
            "day_close_diagnostics":diagnostics}


def _audit(*,engine,kis,env,now):
    from trader.kr.recovery_scope_20261104 import resolve_kr_recovery_scope
    from trader.db.schema import schema_for_engine
    import sqlalchemy as sa
    if env!="practice":
        return {"day_close_state":"NOT_APPLICABLE","day_close_pending":0}
    try:
        _day(now, field="now")
        scope=resolve_kr_recovery_scope(engine=engine,env=env,kis=kis)
        if scope is None:
            raise AuditInputError("KR_DAY_CLOSE_SCOPE_UNPROVEN", field="scope", value=scope)
    except Exception as exc:
        return _failure("SCOPE", exc)
    schema=schema_for_engine(engine)
    def read():
        pe=schema.portfolio_epochs
        with engine.connect() as conn:
            def scoped(table):
                return sa.select(table).join(pe,table.c.portfolio_epoch_id==pe.c.portfolio_epoch_id).where(
                    table.c.env==env,table.c.strategy=="pb1_pullback_close",
                    table.c.trading_epoch_id==scope.trading_epoch_id,
                    pe.c.env==env,pe.c.account_id==scope.account_key,
                    pe.c.strategy=="pb1_pullback_close",pe.c.trading_epoch_id==scope.trading_epoch_id,
                    pe.c.status=="ACTIVE")
            positions=conn.execute(scoped(schema.positions)).mappings().all()
            orders=conn.execute(scoped(schema.orders)).mappings().all()
            candidates = _legacy_closed_candidates(positions)
            fills = []
            if candidates:
                # Only exact same-epoch legacy DAY cycles; no other holdings,
                # accounts, or whole-market history.
                f = schema.fills
                cycles = [p["position_cycle_id"] for p in candidates]
                order_ids = [o["order_id"] for o in orders if o["position_cycle_id"] in cycles and o["side"]=="SELL"]
                fills = conn.execute(sa.select(f).where(sa.or_(
                    sa.and_(f.c.env==env,f.c.trading_epoch_id==scope.trading_epoch_id,
                        f.c.position_cycle_id.in_(cycles),
                        f.c.portfolio_epoch_id.in_([p["portfolio_epoch_id"] for p in candidates])),
                    # Include all rows already linked to these exact order
                    # IDs, even conflicting scope; never hide mixed evidence.
                    f.c.order_id.in_(order_ids),
                )).order_by(f.c.fill_id)).mappings().all()
        return positions,orders,fills
    try:
        original=read()
        positions,orders,fills=original
        positions,proofs=_with_proven_legacy_closed_clocks(
            positions,orders,fills,account=scope.account_key)
        preliminary=evaluate_obligations(positions,orders,None,now=now)
        preliminary["day_close_clock_proofs"]=proofs
    except Exception as exc:
        return _failure("LEDGER_EVALUATION", exc)
    if preliminary["day_close_state"]=="NOT_APPLICABLE":
        if proofs:
            try:
                if resolve_kr_recovery_scope(engine=engine,env=env,kis=kis)!=scope or read()!=original:
                    raise AuditInputError("KR_DAY_CLOSE_LEDGER_CHANGED_DURING_AUDIT", field="ledger", value=positions)
            except Exception as exc:
                return _failure("LEDGER_RECHECK", exc, preliminary=preliminary)
        return preliminary
    if kis is None:
        return {**preliminary, "day_close_state":"DAY_EXIT_UNVERIFIED",
                "day_close_pending":1, "day_close_audit_state":"FAILED"}
    try:
        _,source,raw=kis.get_balance(force=True,return_source=True,return_raw=True)
        if source!="api":
            raise AuditInputError("KR_DAY_CLOSE_BALANCE_NOT_API", field="source", value=source)
        holdings, errors=_read_balance(raw)
    except Exception as exc:
        return _failure("BROKER_BALANCE", exc, preliminary=preliminary)
    if errors:
        report = _failure("BROKER_BALANCE", errors[0], preliminary=preliminary)
        report["day_close_diagnostics"].extend(_diagnostic(exc, stage="BROKER_BALANCE") for exc in errors[1:])
        return report
    try:
        if resolve_kr_recovery_scope(engine=engine,env=env,kis=kis)!=scope:
            raise AuditInputError("KR_DAY_CLOSE_SCOPE_CHANGED", field="scope", value=scope)
    except Exception as exc:
        return _failure("SCOPE_RECHECK", exc, preliminary=preliminary)
    # Read durable state after broker query. A changed order/position must not
    # be silently treated as if it predated the holdings observation.
    try:
        if read()!=original:
            raise AuditInputError("KR_DAY_CLOSE_LEDGER_CHANGED_DURING_AUDIT", field="ledger", value=positions)
        result=evaluate_obligations(positions,orders,holdings,now=datetime.now(KST))
        result["day_close_clock_proofs"]=proofs
        return result
    except Exception as exc:
        return _failure("LEDGER_RECHECK", exc, preliminary=preliminary)


def audit(*, engine, kis, env, now, run_id=None):
    if env != "practice":
        return {"day_close_state":"NOT_APPLICABLE", "day_close_pending":0,
                "day_close_audit_state":"NOT_APPLICABLE"}
    try:
        result = _audit(engine=engine, kis=kis, env=env, now=now)
    except Exception as exc:
        result = _failure("AUDIT_ENTRY", exc)
    # Run ID is supplied only by internal run management; emit a UUID
    # (or omit it) rather than logging any arbitrary caller input.
    from uuid import UUID
    try:
        run_id = str(UUID(str(run_id))) if run_id is not None else None
    except (ValueError, TypeError, AttributeError):
        run_id = None
    result["day_close_run_id"] = run_id
    for detail in result.get("day_close_diagnostics", []):
        logger.warning("[KR_DAY_V2][CLOSE_AUDIT_DIAGNOSTIC] run_id=%s detail=%s", run_id, detail)
    return result
