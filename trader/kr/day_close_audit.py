"""Read-only end-of-day frozen DAY V2 obligation audit.

Zero balance is not a fill; this never changes orders, positions or claims.
"""
from datetime import datetime, time, timedelta
from decimal import Decimal, InvalidOperation
from zoneinfo import ZoneInfo
from trader.kr.day_trade_v2 import frozen_plan
from trader.kr.day_trade_cancel import is_day_v2_sell, persisted_cancel_proof

KST=ZoneInfo("Asia/Seoul")


def _qty(value):
    n=Decimal(str(value))
    if not n.is_finite() or n<0 or n!=n.to_integral_value():
        raise ValueError("KR_DAY_CLOSE_INVALID_QUANTITY")
    return int(n)


def _day(value):
    at=value if isinstance(value,datetime) else datetime.fromisoformat(str(value))
    if at.tzinfo is None:
        raise ValueError("KR_DAY_CLOSE_NAIVE_CLOCK")
    return at.astimezone(KST).date()


def holdings_from_full_raw(raw):
    if (not isinstance(raw,dict) or raw.get("_diag_stub") or raw.get("_stub")
            or raw.get("_source")=="http_disabled_stub"
            or raw.get("rt_cd") not in (None,"0",0)
            or not isinstance(raw.get("output1"),list)
            or not raw.get("output2")
            or str(raw.get("ctx_area_fk100") or "").strip()
            or str(raw.get("ctx_area_nk100") or "").strip()):
        raise ValueError("KR_DAY_CLOSE_BALANCE_UNVERIFIED")
    result={}
    for row in raw["output1"]:
        code=str(row["pdno"])
        if len(code)!=6 or not code.isascii() or not code.isdigit() or code in result:
            raise ValueError("KR_DAY_CLOSE_BALANCE_IDENTITY")
        result[code]=_qty(row["hldg_qty"])
    return result


def evaluate_obligations(positions,orders,holdings,*,now):
    """Only exact scoped data supplied by audit(); no authorization."""
    unresolved=[]
    codes=set()
    cycles=set()
    day=now.astimezone(KST).date()
    for pos in positions:
        if pos["code"]=="122630":
            continue
        try:
            plan=frozen_plan(pos)
        except ValueError:
            unresolved.append("INVALID_DAY_CONTRACT")
            continue
        if plan is None:
            continue
        if pos["status"]=="CLOSED" and pos.get("closed_ts") and _day(pos["closed_ts"])<day:
            continue
        codes.add(pos["code"])
        cycles.add(pos["position_cycle_id"])
        if pos["status"]!="CLOSED" or _qty(pos["qty"])!=0:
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
        except ValueError:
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
                if _day(order.get("submitted_at") or order.get("created_at"))==day:
                    unresolved.append("BUY_WITHOUT_POSITION:"+order["code"])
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
        return {"day_close_state":"NOT_APPLICABLE","day_close_pending":0,"day_close_codes":[]}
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
            "day_close_reasons":unresolved,"day_close_observed_at":now.isoformat()}


def audit(*,engine,kis,env,now):
    from trader.kr.recovery_scope_20261104 import resolve_kr_recovery_scope
    from trader.db.schema import schema_for_engine
    import sqlalchemy as sa
    if env!="practice":
        return {"day_close_state":"NOT_APPLICABLE","day_close_pending":0}
    scope=resolve_kr_recovery_scope(engine=engine,env=env,kis=kis)
    if scope is None:
        raise RuntimeError("KR_DAY_CLOSE_SCOPE_UNPROVEN")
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
        return positions,orders
    positions,orders=read()
    preliminary=evaluate_obligations(positions,orders,None,now=now)
    if preliminary["day_close_state"]=="NOT_APPLICABLE":
        return preliminary
    if kis is None:
        return preliminary
    _,source,raw=kis.get_balance(force=True,return_source=True,return_raw=True)
    if source!="api":
        raise RuntimeError("KR_DAY_CLOSE_BALANCE_NOT_API")
    holdings=holdings_from_full_raw(raw)
    if resolve_kr_recovery_scope(engine=engine,env=env,kis=kis)!=scope:
        raise RuntimeError("KR_DAY_CLOSE_SCOPE_CHANGED")
    # Read durable state after broker query. A changed order/position must not
    # be silently treated as if it predated the holdings observation.
    if read()!=(positions,orders):
        raise RuntimeError("KR_DAY_CLOSE_LEDGER_CHANGED_DURING_AUDIT")
    return evaluate_obligations(positions,orders,holdings,now=datetime.now(KST))
