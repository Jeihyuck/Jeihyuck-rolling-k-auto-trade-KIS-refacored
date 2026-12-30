#!/usr/bin/env python3
"""scripts/generate_portfolio_pnl_report.py

PB1 Portfolio PNL Report 생성기.
- KIS balance output1 → DB positions → DB fills → DB price_daily 순서로 데이터 조합.
- GitHub Actions Summary / artifact 용 Markdown / JSON / CSV 출력.
- 계좌번호, token, app key, secret은 절대 원문 출력하지 않는다.
- KIS price API fallback은 PB1_PNL_PRICE_FALLBACK_LIMIT 이하로만 허용.
"""
from __future__ import annotations

import csv
import json
import logging
import os
import sys
import traceback
from datetime import date, datetime, timezone, timedelta
from pathlib import Path
from typing import Any

# ── stdlib 로깅 설정 ────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
    stream=sys.stdout,
)
logger = logging.getLogger("generate_portfolio_pnl_report")

# ── 경로 설정 ────────────────────────────────────────────────────────
REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT))

from trader.trade_plan import classify_close_action_from_plan, parse_plan_bool

KST = timezone(timedelta(hours=9))
REPORT_DIR = REPO_ROOT / "reports" / "portfolio_pnl"


def _now_kst() -> datetime:
    return datetime.now(KST)


def _mask_account(account_no: str | None, env: str | None) -> str:
    """계좌번호 마스킹. 예: practice:****3616:****"""
    if not account_no:
        return "****"
    masked = account_no[-4:] if len(account_no) >= 4 else "****"
    suffix = "****"
    env_label = str(env or "practice")
    return f"{env_label}:****{masked}:{suffix}"


def _safe_float(v: Any) -> float:
    try:
        return float(v or 0.0)
    except Exception:
        return 0.0


def _safe_int(v: Any) -> int:
    try:
        return int(v or 0)
    except Exception:
        return 0


def _fmt_krw(v: float) -> str:
    val = int(round(v))
    sign = "+" if val >= 0 else ""
    return f"{sign}{val:,}"


def _fmt_pct(v: float) -> str:
    sign = "+" if v >= 0 else ""
    return f"{sign}{v:.2f}%"


def _days_held(entry_date_str: str | None, trade_date: date) -> int:
    if not entry_date_str:
        return 0
    try:
        ed = datetime.fromisoformat(str(entry_date_str)).date()
        return max(0, (trade_date - ed).days)
    except Exception:
        return 0


def _load_engine():
    """DB engine 로드. 실패 시 None 반환."""
    try:
        from trader.db.engine import make_engine
        db_url = os.getenv("PBCORE_DB_URL") or os.getenv("DATABASE_URL")
        if not db_url:
            logger.warning("[PNL_REPORT][DB_SKIP] PBCORE_DB_URL not set")
            return None
        return make_engine()
    except Exception as exc:
        logger.warning("[PNL_REPORT][DB_ENGINE_FAIL] err=%s", exc)
        traceback.print_exc()
        return None


def _load_kis_api():
    """KIS API 인스턴스 로드. 실패 시 None 반환."""
    try:
        from trader.kis_wrapper import KisAPI
        env = os.getenv("KIS_ENV") or os.getenv("STRATEGY_ENV") or "practice"
        kis = KisAPI(env=env)
        return kis
    except Exception as exc:
        logger.warning("[PNL_REPORT][KIS_INIT_FAIL] err=%s", exc)
        return None


def _get_positions_from_db(engine, env: str, trade_date: date) -> list[dict]:
    if engine is None:
        return []
    try:
        from trader.db.repos import PositionsRepo
        repo = PositionsRepo(engine)
        rows = repo.list_positions(env=env, strategy="pb1_watchlist_final")
        return [dict(r) for r in (rows or [])]
    except Exception as exc:
        logger.warning("[PNL_REPORT][DB_POSITIONS_FAIL] err=%s", exc)
        return []


def _get_balance_from_kis(kis) -> dict:
    """KIS 잔고 조회. output1(종목별) + output2(계좌 요약) 반환."""
    if kis is None:
        return {}
    try:
        balance = kis.get_balance()
        return balance or {}
    except Exception as exc:
        logger.warning("[PNL_REPORT][KIS_BALANCE_FAIL] err=%s", exc)
        return {}


def _get_today_orders_from_db(engine, env: str, trade_date: date) -> list[dict]:
    if engine is None:
        return []
    try:
        from trader.db.repos import OrdersRepo

        repo = OrdersRepo(engine)
        rows = repo.list_today_orders(env=env)
        logger.info("[PNL_REPORT][DB_ORDERS][OK] rows=%s", len(rows or []))
        return [dict(r) for r in (rows or [])]
    except Exception as exc:
        logger.warning("[PNL_REPORT][DB_ORDERS_FAIL] err=%s", exc)
        return []


def _get_today_fills_from_db(engine, env: str) -> list[dict]:
    if engine is None:
        return []
    try:
        from trader.db.repos import FillsRepo
        repo = FillsRepo(engine)
        rows = repo.list_today_fills(env=env)
        return [dict(r) for r in (rows or [])]
    except Exception as exc:
        logger.warning("[PNL_REPORT][DB_FILLS_FAIL] err=%s", exc)
        return []


def _get_latest_buy_fill_map(engine, env: str, codes: list[str]) -> dict[str, dict]:
    if engine is None or not codes:
        return {}
    try:
        from trader.db.repos import FillsRepo
        repo = FillsRepo(engine)
        return repo.list_latest_buy_fills_by_codes(env, codes)
    except Exception as exc:
        logger.warning("[PNL_REPORT][DB_LATEST_BUY_FAIL] err=%s", exc)
        return {}


def _holdings_count(balance_rows: list[dict]) -> int:
    count = 0
    for row in balance_rows or []:
        qty = _safe_int((row or {}).get("hldg_qty") or (row or {}).get("qty"))
        ord_psbl_qty = _safe_int((row or {}).get("ord_psbl_qty"))
        if max(qty, ord_psbl_qty) > 0:
            count += 1
    return count


def _fill_meta(fill: dict) -> dict:
    meta = fill.get("fill_meta_json") or {}
    if isinstance(meta, str):
        try:
            meta = json.loads(meta)
        except Exception:
            meta = {}
    return meta if isinstance(meta, dict) else {}


def _get_blocked_orders_from_db(engine, env: str) -> list[dict]:
    """오늘 SKIP된 주문 조회."""
    if engine is None:
        return []
    try:
        from trader.db.repos import LedgerEventsRepo
        repo = LedgerEventsRepo(engine)
        today_start = _now_kst().replace(hour=0, minute=0, second=0, microsecond=0)
        tomorrow = today_start + timedelta(days=1)
        rows = repo.list_events_in_window(
            env=env,
            start_at=today_start,
            end_at=tomorrow,
            event_types=["ORDER_SKIP"],
        )
        logger.info("[PNL_REPORT][DB_BLOCKED][OK] rows=%s", len(rows or []))
        return [dict(r) for r in (rows or [])]
    except Exception as exc:
        logger.warning("[PNL_REPORT][DB_BLOCKED_FAIL] err=%s", exc)
        return []


def _name_for_code(code: str, balance_rows: list[dict], db_positions: list[dict]) -> str:
    """종목명 조회 (balance → DB positions 순)."""
    for row in balance_rows:
        if str(row.get("pdno") or "").zfill(6) == code:
            return str(row.get("prdt_name") or "")
    for pos in db_positions:
        if str(pos.get("code") or "").zfill(6) == code:
            return str(pos.get("name") or "")
    return code


def _build_holdings_pnl(
    balance_rows: list[dict],
    db_positions: list[dict],
    today_fills: list[dict],
    trade_date: date,
    *,
    kodex_native_custody: dict | None = None,
) -> tuple[list[dict], list[str]]:
    """Holdings별 PNL 계산. (holdings_list, data_quality_warnings)"""
    warnings: list[str] = []
    holdings: list[dict] = []
    def report_code(value):
        code = str(value or "").zfill(6)
        return "122630" if kodex_native_custody is not None and code == "A122630" else code
    db_pos_by_code = {report_code(p.get("code")): p for p in db_positions}
    balance_by_code = {report_code(r.get("pdno")): r for r in balance_rows}

    all_codes = sorted(set(list(db_pos_by_code.keys()) + list(balance_by_code.keys())))

    for code in all_codes:
        bal = balance_by_code.get(code, {})
        pos = db_pos_by_code.get(code, {})
        reserved_kodex = code == "122630" and kodex_native_custody is not None
        if reserved_kodex:
            # 122630 is owned by the independent sleeve. The historical PB1
            # imported row is never proof of today's physical holding or plan.
            custody_qty = kodex_native_custody.get("qty")
            if custody_qty is None:
                warnings.append("KODEX_CUSTODY_UNKNOWN:" + str(kodex_native_custody.get("reason") or "UNKNOWN"))
                continue
            if custody_qty == 0:
                continue
            bal = kodex_native_custody.get("native_row") or {}
            pos = {}

        # 수량
        qty = custody_qty if reserved_kodex else _safe_int(bal.get("hldg_qty") or pos.get("qty"))
        if qty <= 0:
            continue

        # 매수 평균가
        avg_buy = _safe_float(bal.get("pchs_avg_pric") or pos.get("avg_buy_price"))
        if reserved_kodex and avg_buy <= 0:
            warnings.append("KODEX_NATIVE_AVERAGE_COST_UNKNOWN")

        # 현재가 (balance prpr 우선)
        current_price = _safe_float(bal.get("prpr") or bal.get("stck_prpr"))
        price_source = "kis_balance_prpr" if current_price > 0 else "unknown"
        if current_price <= 0:
            current_price = _safe_float(pos.get("last_price"))
            price_source = "db_last_price" if current_price > 0 else "unknown"
        if current_price <= 0:
            warnings.append(f"PRICE_SOURCE_DEGRADED:{code}")
            price_source = "degraded"

        # 종목명
        name = str(bal.get("prdt_name") or pos.get("name") or code)

        # PNL 계산 (전통 방식)
        cost_basis = avg_buy * qty
        market_value = current_price * qty
        unrealized_pnl = (current_price - avg_buy) * qty if avg_buy > 0 else 0.0
        pnl_pct = ((current_price - avg_buy) / avg_buy * 100) if avg_buy > 0 else 0.0
        if reserved_kodex:
            native_cost = kodex_native_custody.get("broker_aggregate_cost_krw")
            if native_cost is not None:
                cost_basis = _safe_float(native_cost)
                if cost_basis > 0 and current_price > 0:
                    unrealized_pnl = market_value - cost_basis
                    pnl_pct = unrealized_pnl / cost_basis * 100
            elif avg_buy <= 0:
                warnings.append("KODEX_NATIVE_AGGREGATE_COST_UNKNOWN")

        # 오늘 실현손익 (fill에서 계산)
        today_sell_fills = [
            f for f in today_fills
            if not reserved_kodex and str(f.get("code") or "").zfill(6) == code
            and str(f.get("side") or "").upper() == "SELL"
        ]
        realized_pnl_today = sum(
            (_safe_float(f.get("price")) - avg_buy) * _safe_int(f.get("qty"))
            for f in today_sell_fills
        )

        # ========== entry_date / days_held (우선순위: entry_date → entry_ts → last_fill_at → created_at) ==========
        entry_date = None
        for key in ("entry_date", "entry_ts", "first_buy_fill_at", "last_fill_at", "created_at"):
            value = pos.get(key)
            if value:
                entry_date = str(value)
                break
        
        # entry_date가 없으면 warning
        if not entry_date:
            entry_date = ""
            warnings.append(f"DAYS_HELD_ENTRY_DATE_MISSING:{code}")
        
        days_held = _days_held(entry_date, trade_date)
        rank = _safe_int(bal.get("rank") or pos.get("rank_final30") or 0)
        plan = pos.get("entry_exit_plan_json") or {}
        if isinstance(plan, str):
            try:
                plan = json.loads(plan)
            except Exception:
                plan = {}
        if not isinstance(plan, dict):
            plan = {}
        close_action, close_reason = classify_close_action_from_plan(plan)
        entry_exit_plan_status = "OK" if plan else "POLICY_MISSING"
        if reserved_kodex:
            entry_exit_plan_status = "DEDICATED_SLEEVE_NOT_PB1"
            close_action, close_reason = "DEDICATED_SLEEVE_NOT_PB1", "KODEX independent sleeve; no PB1 plan attribution"
        elif entry_exit_plan_status == "POLICY_MISSING":
            warnings.append(f"POLICY_MISSING:{code}:this position will not be force-sold in close phase because no EntryExitPlan was found")

        holdings.append({
            "rank": rank,
            "code": code,
            "name": name,
            "qty": qty,
            "entry_date": entry_date[:10] if entry_date else "",
            "days_held": days_held,
            "avg_buy": avg_buy,
            "current_price": current_price,
            "cost_basis": cost_basis,
            "market_value": market_value,
            "unrealized_pnl": unrealized_pnl,
            "pnl_pct": pnl_pct,
            "realized_pnl_today": realized_pnl_today,
            "total_pnl": unrealized_pnl + realized_pnl_today,
            "stop_price": _safe_float(pos.get("stop_price")),
            "pivot_price": _safe_float(pos.get("pivot") or pos.get("pivot_price_at_entry")),
            "entry_style": str(pos.get("entry_style_selected") or pos.get("entry_reason") or ""),
            "entry_thesis": str(pos.get("entry_thesis") or plan.get("entry_thesis") or ""),
            "entry_style_selected": str(pos.get("entry_style_selected") or plan.get("entry_style_selected") or ""),
            "entry_reason": str(pos.get("entry_reason") or plan.get("entry_reason") or ""),
            "trade_horizon": str(pos.get("trade_horizon") or plan.get("trade_horizon") or ""),
            "exit_policy": str(pos.get("exit_policy_family") or plan.get("exit_policy_family") or ""),
            "exit_policy_family": str(pos.get("exit_policy_family") or plan.get("exit_policy_family") or ""),
            "eod_action": str(pos.get("eod_action") or plan.get("eod_action") or ""),
            "force_eod_close": parse_plan_bool(pos.get("force_eod_close"), default=parse_plan_bool(plan.get("force_eod_close"), default=False)),
            "initial_stop_price": _safe_float(pos.get("initial_stop_price") or (plan.get("risk_plan") or {}).get("initial_stop")),
            "initial_risk_r": _safe_float(pos.get("initial_risk_r") or (plan.get("risk_plan") or {}).get("risk_R")),
            "max_trading_days": _safe_int(pos.get("max_trading_days") or (plan.get("time_plan") or {}).get("max_trading_days")),
            "policy_source": ("KR_INFINITE_AGGREGATE_PROVEN" if kodex_native_custody.get("dedicated_verified") else "KIS_PHYSICAL_ONLY") if reserved_kodex else str(pos.get("policy_source") or plan.get("policy_source") or ""),
            "policy_version": str(pos.get("policy_version") or plan.get("policy_version") or ""),
            "close_action": close_action,
            "close_reason": close_reason,
            "entry_exit_plan_status": entry_exit_plan_status,
            "last_fill": str(pos.get("last_fill_at") or "")[:8],
            "price_source": price_source,
        })

    # rank 없으면 유저 코드순
    holdings.sort(key=lambda x: (x["rank"] if x["rank"] > 0 else 999, x["code"]))
    for i, h in enumerate(holdings, start=1):
        if h["rank"] == 0:
            h["rank"] = i

    return holdings, warnings


def _build_today_trades(today_orders: list[dict], today_fills: list[dict], balance_rows: list[dict], db_positions: list[dict]) -> list[dict]:
    # [2026-05-27] PNL_TODAY_TRADES_USE_ACTUAL_FILL_PRICE=1: KIS balance pchs_avg_pric 우선
    use_actual_price = str(os.getenv("PNL_TODAY_TRADES_USE_ACTUAL_FILL_PRICE", "1")).strip() in {"1", "true", "yes"}
    balance_by_code: dict[str, dict] = {}
    for row in (balance_rows or []):
        c = str(row.get("pdno") or row.get("code") or "").zfill(6)
        if c:
            balance_by_code[c] = row

    def _actual_fill_price(fill: dict) -> float:
        """실제 체결가 조회: KIS balance pchs_avg_pric → fill.price 순서."""
        if not use_actual_price:
            return _safe_float(fill.get("price"))
        code = str(fill.get("code") or "").zfill(6)
        side = str(fill.get("side") or "").upper()
        bal_row = balance_by_code.get(code)
        if bal_row and side == "BUY":
            avg_price = _safe_float(bal_row.get("pchs_avg_pric") or bal_row.get("avg_buy_price"))
            if avg_price > 0:
                return avg_price
        # fill_meta_json에 실제 체결가가 있으면 사용
        meta = fill.get("fill_meta_json") or {}
        if isinstance(meta, str):
            try:
                meta = json.loads(meta)
            except Exception:
                meta = {}
        if meta.get("avg_fill_px"):
            avg_fill = _safe_float(meta.get("avg_fill_px"))
            if avg_fill > 0:
                return avg_fill
        return _safe_float(fill.get("price"))

    trades = []
    for fill in today_fills:
        code = str(fill.get("code") or "").zfill(6)
        name = _name_for_code(code, balance_rows, db_positions)
        actual_price = _actual_fill_price(fill)
        meta = fill.get("fill_meta_json") or {}
        if isinstance(meta, str):
            try:
                meta = json.loads(meta)
            except Exception:
                meta = {}
        trades.append({
            "time": str(fill.get("filled_at") or "")[:19],
            "side": str(fill.get("side") or "").upper(),
            "code": code,
            "name": name,
            "qty": _safe_int(fill.get("qty")),
            "price": actual_price,
            "price_source": "kis_avg_buy" if use_actual_price else "db_order_price",
            "amount": actual_price * _safe_int(fill.get("qty")),
            "reason": str(meta.get("entry_reason") or ""),
            "order_id": str(fill.get("kis_odno") or fill.get("order_id") or ""),
            "fill_status": "FILL_CONFIRMED",
        })
    for order in today_orders:
        code = str(order.get("code") or "").zfill(6)
        # fill이 이미 있으면 skip
        if any(f.get("code") == code and f.get("side", "").upper() == str(order.get("side") or "").upper() for f in today_fills):
            continue
        name = _name_for_code(code, balance_rows, db_positions)
        meta = order.get("entry_meta_json") or {}
        trades.append({
            "time": str(order.get("submitted_at") or order.get("acked_at") or order.get("created_at") or "")[:19],
            "side": str(order.get("side") or "").upper(),
            "code": code,
            "name": name,
            "qty": _safe_int(order.get("qty")),
            "price": _safe_float(order.get("price")),
            "amount": _safe_float(order.get("price")) * _safe_int(order.get("qty")),
            "reason": str(meta.get("entry_reason") or ""),
            "order_id": str(order.get("kis_odno") or order.get("id") or ""),
            "fill_status": "ACCEPTED_OR_CONFIRMED",
        })
    trades.sort(key=lambda x: x["time"])
    return trades


def _build_blocked_orders(blocked_events: list[dict], balance_rows: list[dict], db_positions: list[dict]) -> list[dict]:
    """blocked/skipped orders를 (code, side, reason) 기준으로 집계한다.

    PB1_REPORT_AGGREGATE_SKIPS=1 (기본값)일 때 집계 테이블 반환.
    원본 이벤트는 PB1_REPORT_SAVE_RAW_SKIP_EVENTS=1일 때 raw 리스트로도 제공.
    """
    import os as _os
    from collections import defaultdict

    aggregate_skips = _os.getenv("PB1_REPORT_AGGREGATE_SKIPS", "1") == "1"

    raw_blocked = []
    for ev in blocked_events:
        payload = ev.get("payload_json") or {}
        if isinstance(payload, str):
            try:
                payload = json.loads(payload)
            except Exception:
                payload = {}
        code = str(ev.get("code") or "").zfill(6)
        name = _name_for_code(code, balance_rows, db_positions)
        reasons = payload.get("reasons") or [ev.get("reason") or "SKIP"]
        reason_str = ", ".join(str(r) for r in reasons)
        # broker reject(BROKER_REJECT / KIS_*) vs internal skip 구분
        is_broker_reject = any(
            str(r).startswith(("BROKER_", "KIS_", "API_FAIL")) for r in reasons
        )
        raw_blocked.append({
            "time": str(ev.get("created_at") or "")[:19],
            "code": code,
            "name": name,
            "side": str(ev.get("side") or "BUY").upper(),
            "reason": reason_str,
            "is_broker_reject": is_broker_reject,
        })

    if not aggregate_skips:
        return raw_blocked

    # 집계: (code, side, reason) → count, first_time, last_time
    agg: dict = defaultdict(lambda: {
        "count": 0,
        "first_time": None,
        "last_time": None,
        "is_broker_reject": False,
    })
    for b in raw_blocked:
        key = (b["code"], b["side"], b["reason"])
        entry = agg[key]
        entry["count"] += 1
        if entry["first_time"] is None or b["time"] < entry["first_time"]:
            entry["first_time"] = b["time"]
        if entry["last_time"] is None or b["time"] > entry["last_time"]:
            entry["last_time"] = b["time"]
        if b["is_broker_reject"]:
            entry["is_broker_reject"] = True
        entry["name"] = b["name"]

    aggregated = []
    for (code, side, reason), v in sorted(agg.items(), key=lambda x: x[1]["count"], reverse=True):
        aggregated.append({
            "code": code,
            "name": v.get("name", ""),
            "side": side,
            "reason": reason,
            "count": v["count"],
            "first_time": v["first_time"],
            "last_time": v["last_time"],
            "is_broker_reject": v["is_broker_reject"],
        })
    return aggregated


def _build_portfolio_summary(
    holdings: list[dict],
    today_fills: list[dict],
    db_positions: list[dict],
    cash: "float | None",
    kis_total_equity: "float | None" = None,
    latest_buy_fill_map: dict[str, dict] | None = None,
    balance_rows: list[dict] | None = None,
) -> dict:
    """
    Portfolio summary 계산. realized_pnl_today는 today_fills 기준 (전량매도 포함).
    kis_total_equity: KIS 공식 순자산금액 (nass_amt 또는 tot_evlu_amt).
      PNL_USE_KIS_OFFICIAL_TOTAL_EQUITY=1일 때 이 값을 total_equity_estimate로 직접 사용한다.
    """
    total_cost = sum(h["cost_basis"] for h in holdings)
    market_value = sum(h["market_value"] for h in holdings)
    unrealized_pnl = sum(h["unrealized_pnl"] for h in holdings)
    unrealized_pnl_pct = (unrealized_pnl / total_cost * 100) if total_cost > 0 else 0.0
    
    # ========== realized_pnl_today 계산: today SELL fills 전체 기준 ==========
    # 전량매도된 종목도 포함하도록 today_fills에서 직접 계산
    db_pos_by_code = {str(p.get("code") or "").zfill(6): p for p in db_positions}
    balance_by_code = {str((row or {}).get("pdno") or (row or {}).get("code") or "").zfill(6): row for row in (balance_rows or [])}
    realized_today = 0.0
    realized_warnings: list[str] = []
    sell_fills_count = 0
    realized_source_counts: dict[str, int] = {}
    all_explicit_zero = True

    # today BUY fills로 avg_buy 직접 계산 (전량매도 후 DB position 없는 경우 대비)
    today_buy_by_code: dict[str, list] = {}
    for f in today_fills:
        if str(f.get("side") or "").upper() != "BUY":
            continue
        c = str(f.get("code") or "").zfill(6)
        today_buy_by_code.setdefault(c, []).append(f)

    for fill in today_fills:
        if str(fill.get("side") or "").upper() != "SELL":
            continue
        sell_fills_count += 1
        code = str(fill.get("code") or "").zfill(6)
        sell_qty = _safe_int(fill.get("qty"))
        sell_price = _safe_float(fill.get("price"))
        meta = _fill_meta(fill)

        source = ""
        explicit_realized = _safe_float(meta.get("realized_pnl"))
        if meta.get("realized_pnl") is not None:
            realized_today += explicit_realized
            source = "fill_realized_pnl"
            if abs(explicit_realized) >= 1:
                all_explicit_zero = False
            realized_source_counts[source] = realized_source_counts.get(source, 0) + 1
            logger.info("[PNL_REPORT][REALIZED][SOURCE] source=%s code=%s realized=%.2f", source, code, explicit_realized)
            continue

        # avg_buy 조회 우선순위: 1) fill.avg_buy_at_sell → 2) DB position → 3) latest buy fill/meta
        # 4) 당일 BUY fills 가중평균 → 5) 현재 KIS balance avg (현재 보유 종목만)
        avg_buy = 0.0
        if _safe_float(meta.get("avg_buy_at_sell")) > 0:
            avg_buy = _safe_float(meta.get("avg_buy_at_sell"))
            source = "fill_avg_buy_at_sell"
        pos = db_pos_by_code.get(code)
        if avg_buy <= 0 and pos:
            avg_buy = _safe_float(pos.get("avg_buy_price"))
            if avg_buy > 0:
                source = "db_position_avg_buy"

        latest_buy_fill = (latest_buy_fill_map or {}).get(code) or {}
        latest_buy_meta = _fill_meta(latest_buy_fill)
        if avg_buy <= 0:
            avg_buy = _safe_float(latest_buy_meta.get("avg_fill_px") or latest_buy_fill.get("price"))
            if avg_buy > 0:
                source = "latest_buy_fill_history"

        if avg_buy <= 0:
            # 전량매도 후 position이 사라졌을 경우 → 당일 BUY fills에서 계산
            buy_fills_for_code = today_buy_by_code.get(code) or []
            if buy_fills_for_code:
                total_buy_qty = sum(_safe_int(f.get("qty")) for f in buy_fills_for_code)
                total_buy_cost = sum(
                    _safe_float(f.get("price")) * _safe_int(f.get("qty"))
                    for f in buy_fills_for_code
                )
                if total_buy_qty > 0:
                    avg_buy = total_buy_cost / total_buy_qty
                    source = "today_buy_fills_weighted_avg"
                    logger.info(
                        "[PNL_REPORT][REALIZED][AVG_BUY_FROM_FILLS] code=%s avg_buy=%.2f "
                        "buy_fills=%s",
                        code, avg_buy, len(buy_fills_for_code),
                    )

        if avg_buy <= 0:
            bal_row = balance_by_code.get(code) or {}
            if _safe_int(bal_row.get("hldg_qty") or bal_row.get("qty")) > 0:
                avg_buy = _safe_float(bal_row.get("pchs_avg_pric") or bal_row.get("avg_buy_price"))
                if avg_buy > 0:
                    source = "kis_current_balance_avg"

        if avg_buy <= 0:
            realized_warnings.append(f"REALIZED_PNL_AVG_BUY_MISSING:{code}")
            logger.warning(
                "[PNL_REPORT][REALIZED][WARN] code=%s reason=AVG_BUY_MISSING_SKIP_REALIZED",
                code,
            )
            all_explicit_zero = False
            continue

        pnl = (sell_price - avg_buy) * sell_qty
        realized_today += pnl
        realized_source_counts[source or "computed_unknown"] = realized_source_counts.get(source or "computed_unknown", 0) + 1
        if abs(pnl) >= 1:
            all_explicit_zero = False
        logger.info("[PNL_REPORT][REALIZED][SOURCE] source=%s code=%s avg_buy=%.2f", source or "computed_unknown", code, avg_buy)

    # realized PNL = 0 인데 SELL fills 있으면 경고
    if sell_fills_count > 0 and abs(realized_today) < 1 and not all_explicit_zero:
        logger.error(
            "[PNL_REPORT][REALIZED][ERROR] reason=REALIZED_PNL_MISSING_DESPITE_SELL_FILLS "
            "sell_fills_count=%s realized_pnl=%.2f warnings=%s",
            sell_fills_count, realized_today, realized_warnings,
        )
        realized_warnings.append("REALIZED_PNL_MISSING_DESPITE_SELL_FILLS")

    if sell_fills_count > 0:
        logger.info(
            "[PNL_REPORT][REALIZED][OK] sell_fills=%s realized_today=%.2f",
            sell_fills_count,
            realized_today,
        )

    logger.info(
        "[PNL_REPORT][REALIZED][SUMMARY] realized_today=%.2f sell_fills=%s warnings=%s",
        realized_today, sell_fills_count, realized_warnings,
    )
    
    total_pnl = unrealized_pnl + realized_today
    winners = sum(1 for h in holdings if h["pnl_pct"] >= 0)
    losers = sum(1 for h in holdings if h["pnl_pct"] < 0)
    best = max(holdings, key=lambda x: x["pnl_pct"], default=None)
    worst = min(holdings, key=lambda x: x["pnl_pct"], default=None)

    # [2026-05-27] PNL_USE_KIS_OFFICIAL_TOTAL_EQUITY: nass_amt를 total_equity로 직접 사용
    # nxdy_excc_amt(익일결제예수금)은 당일 매수금을 미차감 → market_value + cash 합산 시 이중계산 발생
    use_kis_official = str(os.getenv("PNL_USE_KIS_OFFICIAL_TOTAL_EQUITY", "1")).strip() in {"1", "true", "yes"}
    if use_kis_official and kis_total_equity is not None and kis_total_equity > 0:
        total_equity_val = kis_total_equity
        total_equity_source = "kis_official_nass_amt"
    elif cash is not None:
        total_equity_val = market_value + cash
        total_equity_source = "computed_mv_plus_cash"
    else:
        total_equity_val = None
        total_equity_source = "unavailable"
    if total_equity_val is not None:
        logger.info(
            "[PNL_REPORT][TOTAL_EQUITY] total_equity=%.2f source=%s market_value=%.2f cash=%s",
            total_equity_val, total_equity_source, market_value, cash,
        )

    return {
        "total_positions": len(holdings),
        "total_cost": total_cost,
        "market_value": market_value,
        "unrealized_pnl": unrealized_pnl,
        "unrealized_pnl_pct": round(unrealized_pnl_pct, 2),
        "realized_pnl_today": realized_today,
        "sell_fills_count": sell_fills_count,
        "realized_warnings": realized_warnings,
        "realized_source_counts": realized_source_counts,
        "total_pnl": total_pnl,
        "cash": cash,
        "cash_unavailable": cash is None,
        "total_equity_estimate": total_equity_val,
        "total_equity_source": total_equity_source,
        "winners": winners,
        "losers": losers,
        "best_position": f"{best['name']} {_fmt_pct(best['pnl_pct'])}" if best else "",
        "worst_position": f"{worst['name']} {_fmt_pct(worst['pnl_pct'])}" if worst else "",
    }


def _build_markdown(
    runtime: dict,
    summary: dict,
    holdings: list[dict],
    today_trades: list[dict],
    blocked_orders: list[dict],
    data_quality: dict,
) -> str:
    lines: list[str] = []
    lines.append("# PB1 Portfolio PNL Report\n")

    # Runtime Metadata
    lines.append("## Runtime Metadata\n")
    lines.append("| Field | Value |")
    lines.append("|---|---|")
    for k, v in runtime.items():
        lines.append(f"| {k} | {v} |")
    lines.append("")

    # Portfolio Summary
    lines.append("## Portfolio Summary\n")
    lines.append("| Metric | Value |")
    lines.append("|---|---:|")
    lines.append(f"| Total Positions | {summary['total_positions']} |")
    lines.append(f"| Total Cost | {_fmt_krw(summary['total_cost'])} KRW |")
    lines.append(f"| Market Value | {_fmt_krw(summary['market_value'])} KRW |")
    lines.append(f"| Unrealized PNL | {_fmt_krw(summary['unrealized_pnl'])} KRW |")
    lines.append(f"| Unrealized PNL % | {_fmt_pct(summary['unrealized_pnl_pct'])} |")
    lines.append(f"| Realized PNL Today | {_fmt_krw(summary['realized_pnl_today'])} KRW |")
    lines.append(f"| Total PNL | {_fmt_krw(summary['total_pnl'])} KRW |")
    _cash_val = summary["cash"]
    _cash_src = summary.get("cash_source", "unknown")
    _cash_disp = "N/A (unavailable)" if _cash_val is None else f"{_fmt_krw(_cash_val)} KRW"
    lines.append(f"| Cash | {_cash_disp} | source={_cash_src} |")
    _eq = summary["total_equity_estimate"]
    _eq_disp = "N/A" if _eq is None else f"{_fmt_krw(_eq)} KRW"
    lines.append(f"| Total Equity Estimate | {_eq_disp} |")
    lines.append(f"| Winners / Losers | {summary['winners']} / {summary['losers']} |")
    lines.append(f"| Best Position | {summary.get('best_position', '')} |")
    lines.append(f"| Worst Position | {summary.get('worst_position', '')} |")
    lines.append("")

    # PR49 KR Market State Overlay summary (populated when PB1/artifacts include the keys).
    kr = summary.get("kr_market_state_overlay") or summary.get("kr_market_state") or {}
    if not isinstance(kr, dict):
        kr = {"kr_market_state": kr}
    lines.append("## KR Market State Overlay")
    lines.append("")
    lines.append("229200 단일 기준이 아니라 KOSPI/KOSDAQ/KOSPI200/KOSDAQ150 및 섹터 프록시 종합 기준으로 한국장 상태를 표시합니다.")
    lines.append("")
    lines.append("| Field | Value |")
    lines.append("|---|---|")
    lines.append(f"| kr_market_state | {kr.get('kr_market_state') or kr.get('market_state') or 'N/A'} |")
    lines.append(f"| defense_regime | {kr.get('defense_regime', 'N/A')} |")
    lines.append(f"| risk_on_regime | {kr.get('risk_on_regime', 'N/A')} |")
    lines.append(f"| market_state_reasons | {kr.get('market_state_reasons') or kr.get('reasons') or 'N/A'} |")
    lines.append(f"| exposure_multiplier | {kr.get('exposure_multiplier', 'N/A')} |")
    lines.append(f"| effective_budget_before_overlay | {kr.get('effective_budget_before_overlay', 'N/A')} |")
    lines.append(f"| effective_budget_after_overlay | {kr.get('effective_budget_after_overlay', 'N/A')} |")
    lines.append(f"| kospi_1d_return | {(kr.get('index_returns') or {}).get('kospi_1d_return', kr.get('kospi_1d_return', 'N/A'))} |")
    lines.append(f"| kosdaq_1d_return | {(kr.get('index_returns') or {}).get('kosdaq_1d_return', kr.get('kosdaq_1d_return', 'N/A'))} |")
    lines.append(f"| kospi200_1d_return | {(kr.get('index_returns') or {}).get('kospi200_1d_return', kr.get('kospi200_1d_return', 'N/A'))} |")
    lines.append(f"| kosdaq150_1d_return | {(kr.get('index_returns') or {}).get('kosdaq150_1d_return', kr.get('kosdaq150_1d_return', 'N/A'))} |")
    lines.append(f"| rotation_regime | {kr.get('rotation_regime', 'N/A')} |")
    lines.append(f"| sector_leaders | {kr.get('sector_leaders', 'N/A')} |")
    lines.append(f"| sector_laggards | {kr.get('sector_laggards', 'N/A')} |")
    lines.append(f"| sector_proxy_quality | {kr.get('sector_proxy_quality', 'N/A')} |")
    lines.append(f"| final30_cluster_counts | {kr.get('final30_cluster_counts', 'N/A')} |")
    lines.append(f"| final30_high_beta_ratio | {kr.get('final30_high_beta_ratio', 'N/A')} |")
    lines.append(f"| final30_quality_stress | {kr.get('final30_quality_stress', 'N/A')} |")
    lines.append(f"| defense_trim_count | {kr.get('defense_trim_count', 'N/A')} |")
    lines.append(f"| partial_take_profit_count | {kr.get('partial_take_profit_count', 'N/A')} |")
    lines.append(f"| trailing_stop_mode | {kr.get('trailing_stop_mode', 'N/A')} |")
    lines.append(f"| account_loss_kill_switch_triggered | {kr.get('account_loss_kill_switch_triggered', 'N/A')} |")
    lines.append(f"| forbidden_product_block_count | {kr.get('forbidden_product_block_count', 'N/A')} |")
    lines.append("")

    dedicated = summary.get("kr_infinite_physical_custody")
    if isinstance(dedicated,dict):
        audit = (summary.get("kr_infinite_dedicated_audit") or {}).get("common_readonly_holding") or {}
        lines.append("## KODEX 레버리지 독립 보유 증거")
        qty = dedicated.get("qty")
        lines.append(f"- 실제 보유량(KIS): {qty if qty is not None else 'UNKNOWN'} / {dedicated.get('status','UNKNOWN')}")
        if audit:
            lines.append(f"- 독립원장 일치 수량: {audit.get('qty','UNKNOWN')}, 과거 PB1 보유표시: {audit.get('mirror_qty','UNKNOWN')} (합산 금지)")
            lines.append("- 개별 원본 체결단가는 인증되지 않았으며 PB1 원장은 수정하지 않았습니다.")
        else:
            lines.append("- 독립 원장과의 원본 대조 미확정; 과거 PB1 수량을 실제 보유량으로 대체하지 않습니다.")
        lines.append("")

    # Holdings PNL Table
    lines.append("## Holdings PNL Table\n")
    lines.append("| Rank | Code | Name | Qty | Entry Date | Days Held | Avg Buy | Final Price | Cost | Market Value | Unrealized PNL | PNL % | Entry Thesis | Entry Style | Entry Reason | Horizon | Exit Policy | EOD Action | Force EOD | Initial Stop | Initial R | Max Days | Policy Source | Policy Version | Close Action | Close Reason | Plan Status | Last Fill |")
    lines.append("|---:|---|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---|---|---|---|---|---|---:|---:|---:|---:|---|---|---|---|---|---|")
    for h in holdings:
        lines.append(
            f"| {h['rank']} | {h['code']} | {h['name']} | {h['qty']} "
            f"| {h['entry_date']} | {h['days_held']} "
            f"| {int(h['avg_buy']):,} | {int(h['current_price']):,} "
            f"| {int(h['cost_basis']):,} | {int(h['market_value']):,} "
            f"| {_fmt_krw(h['unrealized_pnl'])} | {_fmt_pct(h['pnl_pct'])} "
            f"| {h.get('entry_thesis','')} | {h.get('entry_style_selected',h.get('entry_style',''))} | {h.get('entry_reason','')} "
            f"| {h.get('trade_horizon','')} | {h.get('exit_policy_family',h.get('exit_policy',''))} | {h.get('eod_action','')} | {int(bool(h['force_eod_close'])) if 'force_eod_close' in h else 'N/A'} "
            f"| {format(int(h['initial_stop_price']),',') if 'initial_stop_price' in h else 'N/A'} | {format(int(h['initial_risk_r']),',') if 'initial_risk_r' in h else 'N/A'} | {h.get('max_trading_days','N/A')} "
            f"| {h.get('policy_source','')} | {h.get('policy_version','')} | {h.get('close_action','')} | {h.get('close_reason','')} | {h.get('entry_exit_plan_status','UNKNOWN')} | {h['last_fill']} |"
        )
    if any(str(h.get("entry_exit_plan_status")) == "POLICY_MISSING" for h in holdings):
        lines.append("\n> POLICY_MISSING: this position will not be force-sold in close phase because no EntryExitPlan was found.")
    lines.append("")

    # Today Trade Summary
    if today_trades:
        lines.append("## Today Trade Summary\n")
        lines.append("| Time | Side | Code | Name | Qty | Price | Amount | Reason | Order ID | Fill Status |")
        lines.append("|---|---|---|---|---:|---:|---:|---|---|---|")
        for t in today_trades:
            lines.append(
                f"| {t['time'][:8]} | {t['side']} | {t['code']} | {t['name']} "
                f"| {t['qty']} | {int(t['price']):,} | {int(t['amount']):,} "
                f"| {t['reason']} | {t['order_id']} | {t['fill_status']} |"
            )
        lines.append("")

    # Blocked / Skipped Orders (집계 테이블)
    if blocked_orders:
        # 집계 모드 (count 필드 있음) vs 원본 모드 구분
        is_aggregated = any("count" in b for b in blocked_orders)
        if is_aggregated:
            # 브로커 거절 / 내부 스킵 구분 섹션
            broker_rejects = [b for b in blocked_orders if b.get("is_broker_reject")]
            internal_skips = [b for b in blocked_orders if not b.get("is_broker_reject")]
            total_events = sum(b.get("count", 1) for b in blocked_orders)
            lines.append("## Blocked / Skipped Orders\n")
            lines.append(f"총 집계 종류: {len(blocked_orders)}, 총 이벤트 수: {total_events}")
            lines.append("")
            if broker_rejects:
                lines.append("### Broker Rejections\n")
                lines.append("| Count | Code | Name | Side | Reason | First | Last |")
                lines.append("|---:|---|---|---|---|---|---|")
                for b in broker_rejects:
                    lines.append(
                        f"| {b.get('count', 1)} | {b['code']} | {b.get('name','')} "
                        f"| {b['side']} | {b['reason']} "
                        f"| {str(b.get('first_time') or '')[:8]} "
                        f"| {str(b.get('last_time') or '')[:8]} |"
                    )
                lines.append("")
            if internal_skips:
                lines.append("### Internal Skips\n")
                lines.append("| Count | Code | Name | Side | Reason | First | Last |")
                lines.append("|---:|---|---|---|---|---|---|")
                for b in internal_skips:
                    lines.append(
                        f"| {b.get('count', 1)} | {b['code']} | {b.get('name','')} "
                        f"| {b['side']} | {b['reason']} "
                        f"| {str(b.get('first_time') or '')[:8]} "
                        f"| {str(b.get('last_time') or '')[:8]} |"
                    )
                lines.append("")
        else:
            # 원본 모드 (PB1_REPORT_AGGREGATE_SKIPS=0)
            lines.append("## Blocked / Skipped Orders\n")
            lines.append("| Time | Code | Name | Side | Reason |")
            lines.append("|---|---|---|---|---|")
            for b in blocked_orders:
                lines.append(f"| {str(b.get('time',''))[:8]} | {b['code']} | {b.get('name','')} | {b['side']} | {b['reason']} |")
            lines.append("")

    # Data Quality Warnings
    if data_quality.get("warnings"):
        lines.append("## Data Quality Warnings\n")
        lines.append("| Warning | Detail |")
        lines.append("|---|---|")
        for w in data_quality["warnings"]:
            parts = str(w).split(":", 1)
            key = parts[0]
            detail = parts[1] if len(parts) > 1 else ""
            lines.append(f"| {key} | {detail} |")
        lines.append("")

    return "\n".join(lines)


def _pick_kr_cash_from_balance_output2(output2: dict) -> tuple["float | None", str]:
    """한국장 KIS balance output2에서 현금성 금액을 안전하게 선택한다.

    주의:
    - nxdy_auto_rdpt_amt가 문자열 "0"이면 cash 후보로 쓰면 안 된다.
    - tot_evlu_amt는 총평가금액일 수 있으므로 cash fallback 최후순위로만 사용한다.
    """
    if not isinstance(output2, dict):
        return None, "unavailable"

    priority_keys = [
        "ord_psbl_cash",
        "nrcvb_buy_amt",
        "nxdy_excc_amt",
        "prvs_rcdl_excc_amt",
        "dnca_tot_amt",
    ]

    for key in priority_keys:
        raw = output2.get(key)
        text = str(raw or "").replace(",", "").strip()
        if text in {"", "0", "0.0"}:
            continue
        try:
            value = float(text)
        except Exception:
            continue
        if value > 0:
            return value, f"kis_balance.{key}"

    raw = output2.get("tot_evlu_amt")
    text = str(raw or "").replace(",", "").strip()
    if text not in {"", "0", "0.0"}:
        try:
            value = float(text)
            if value > 0:
                return value, "kis_balance.tot_evlu_amt_fallback"
        except Exception:
            pass

    return None, "unavailable"


def _failure_report(reason: str) -> str:
    return (
        "# PB1 Portfolio PNL Report\n\n"
        "## Report Status\n\n"
        "| Field | Value |\n"
        "|---|---|\n"
        f"| Status | FAILED_TO_GENERATE |\n"
        f"| Reason | {reason} |\n"
        "| Fallback | None |\n"
        "| Action Required | Check PBCORE_DB_URL / DB availability |\n"
    )


def main() -> int:
    enabled = os.getenv("PB1_PNL_REPORT_ENABLED", "1") not in {"0", "false", "False"}
    if not enabled:
        logger.info("[PNL_REPORT][SKIP] PB1_PNL_REPORT_ENABLED=0")
        return 0

    session = os.getenv("PB1_PNL_REPORT_SESSION", "am")
    env = os.getenv("KIS_ENV") or os.getenv("STRATEGY_ENV") or "practice"
    trade_date_str = os.getenv("TRADE_DATE") or _now_kst().strftime("%Y-%m-%d")
    try:
        trade_date = date.fromisoformat(trade_date_str)
    except Exception:
        trade_date = _now_kst().date()

    generated_at = _now_kst().strftime("%Y-%m-%d %H:%M:%S")
    logger.info("[PNL_REPORT][START] session=%s env=%s trade_date=%s", session, env, trade_date)

    try:
        engine = _load_engine()
        kis = _load_kis_api()

        # KIS 잔고 조회. A practice KODEX report must use an original
        # complete broker response, not an old imported PB1 quantity.
        kodex_custody = None
        kodex_projection = None
        if env == "practice":
            from zoneinfo import ZoneInfo
            from trader.account_state import get_account_key
            from trader.db.trading_epoch import active_trading_epoch_id
            from trader.kr.infinite.readonly_custody_projection import (
                observe_native_kodex_custody, read_common_dedicated_holding, native_practice_account_key,
            )
            balance = {}
            try:
                balance, broker_source, raw_balance = kis.get_balance_cached(
                    force=True,return_source=True,return_raw=True,
                )
                original_at = getattr(kis,"_balance_cache_at",None)
                observed_at = datetime.now(ZoneInfo("Asia/Seoul"))
                broker_account = native_practice_account_key(kis)
                configured_account = get_account_key(env="practice")
                kodex_custody = observe_native_kodex_custody(
                    broker_snapshot=raw_balance,source=broker_source,broker_account=broker_account,
                    configured_account=configured_account,original_at=original_at,observed_now=observed_at,
                )
                if kodex_custody["status"] == "BROKER_PHYSICAL_ONLY":
                    try:
                        with engine.connect() as conn:
                            epoch = active_trading_epoch_id(conn,env="practice",account_id=configured_account,required=True)
                        kodex_projection = read_common_dedicated_holding(
                            engine=engine,broker_snapshot=raw_balance,source=broker_source,
                            broker_account=broker_account,configured_account=configured_account,
                            audited_epoch=epoch,original_at=original_at,observed_now=datetime.now(ZoneInfo("Asia/Seoul")),
                        )
                        kodex_custody["dedicated_verified"] = "common_readonly_holding" in kodex_projection
                    except Exception:
                        kodex_projection = {"status":"BLOCKED","reason":"DEDICATED_SCOPE_UNVERIFIED"}
            except Exception as exc:
                logger.warning("[PNL_REPORT][KIS_BALANCE_FAIL] err_type=%s",type(exc).__name__)
                kodex_custody={"status":"UNKNOWN","qty":None,"reason":"ORIGINAL_KIS_BALANCE_UNAVAILABLE"}
        else:
            balance = _get_balance_from_kis(kis)
        balance_output1 = list(balance.get("output1") or [])
        balance_output2 = balance.get("output2") or {}
        if isinstance(balance_output2, list):
            balance_output2 = balance_output2[0] if balance_output2 else {}
        cash, cash_source = _pick_kr_cash_from_balance_output2(balance_output2)
        if cash is None:
            logger.warning("[PNL_REPORT][CASH_UNAVAILABLE] balance_output2=%s", balance_output2)

        # [2026-05-27] KIS 공식 순자산금액(nass_amt)으로 total_equity 직접 계산
        # nass_amt가 없으면 tot_evlu_amt로 fallback
        def _safe_float_from_balance(d: dict, key: str) -> "float | None":
            raw = str(d.get(key) or "").replace(",", "").strip()
            if not raw or raw in {"0", "0.0"}:
                return None
            try:
                v = float(raw)
                return v if v > 0 else None
            except Exception:
                return None

        kis_total_equity = (
            _safe_float_from_balance(balance_output2, "nass_amt")
            or _safe_float_from_balance(balance_output2, "tot_evlu_amt")
        )
        if kis_total_equity:
            logger.info(
                "[PNL_REPORT][KIS_TOTAL_EQUITY] nass_amt=%s tot_evlu_amt=%s selected=%.2f",
                balance_output2.get("nass_amt"),
                balance_output2.get("tot_evlu_amt"),
                kis_total_equity,
            )

        # DB 데이터 조회
        db_positions = _get_positions_from_db(engine, env, trade_date)
        today_orders = _get_today_orders_from_db(engine, env, trade_date)
        today_fills = _get_today_fills_from_db(engine, env)
        blocked_events = _get_blocked_orders_from_db(engine, env)
        latest_buy_fill_map = _get_latest_buy_fill_map(
            engine,
            env,
            sorted({str((fill or {}).get("code") or "").zfill(6) for fill in today_fills if str((fill or {}).get("side") or "").upper() == "SELL"}),
        )

        # Holdings PNL
        holdings, quality_warnings = _build_holdings_pnl(
            balance_output1, db_positions, today_fills, trade_date,
            kodex_native_custody=kodex_custody,
        )

        # Summary
        summary = _build_portfolio_summary(
            holdings,
            today_fills,
            db_positions,
            cash,
            kis_total_equity=kis_total_equity,
            latest_buy_fill_map=latest_buy_fill_map,
            balance_rows=balance_output1,
        )
        summary["cash_source"] = cash_source
        if kodex_custody is not None:
            summary["kr_infinite_physical_custody"] = {
                key:value for key,value in kodex_custody.items() if key!="native_row"
            }
            if kodex_projection is not None:
                summary["kr_infinite_dedicated_audit"] = kodex_projection
            if kodex_custody.get("qty") is None:
                quality_warnings.insert(0,"KODEX_CUSTODY_UNKNOWN:do not use stale PB1 quantity or ledger as current physical holding")
        try:
            overlay_path = Path("artifacts/kr_market_state_overlay.json")
            if overlay_path.exists():
                summary["kr_market_state_overlay"] = json.loads(overlay_path.read_text(encoding="utf-8"))
        except Exception as exc:
            logger.warning("[REPORT][KR_MARKET_STATE][LOAD_FAIL] err=%s", exc)

        # Today trades
        today_trades = _build_today_trades(today_orders, today_fills, balance_output1, db_positions)

        # Blocked orders
        blocked_orders = _build_blocked_orders(blocked_events, balance_output1, db_positions)

        # Data quality
        degraded_count = sum(1 for h in holdings if h.get("price_source") == "degraded")
        db_position_count = sum(1 for row in db_positions if _safe_int((row or {}).get("qty")) > 0)
        kis_position_count = _holdings_count(balance_output1)
        data_quality = {
            "degraded": degraded_count > 0 or bool(summary.get("realized_warnings"))
                        or (kodex_custody is not None and kodex_custody.get("qty") is None),
            "warnings": (quality_warnings + list(summary.get("realized_warnings") or []))[:20],
        }
        if degraded_count > 0:
            data_quality["warnings"].insert(
                0,
                f"PRICE_SOURCE_DEGRADED:{degraded_count} positions used DB latest close instead of KIS balance prpr",
            )
        if db_position_count != kis_position_count:
            logger.error(
                "[PNL_REPORT][POSITION_MISMATCH] db_positions=%s kis_positions=%s severity=ERROR reason=DB_SOFT_CLOSED_WHILE_KIS_HOLDS",
                db_position_count,
                kis_position_count,
            )
            data_quality["degraded"] = True
            data_quality["warnings"].insert(0, f"DB_POSITION_KIS_MISMATCH:db={db_position_count},kis={kis_position_count}")

        # Runtime metadata
        account_no = os.getenv("KIS_ACCOUNT") or os.getenv("KIS_CANO")
        runtime = {
            "Workflow": f"Trade {session.upper()}",
            "Branch": os.getenv("GITHUB_REF_NAME") or "nullim",
            "Commit SHA": (os.getenv("GITHUB_SHA") or "")[:7] or "local",
            "Run ID": os.getenv("GITHUB_RUN_ID") or "local",
            "Run Attempt": os.getenv("GITHUB_RUN_ATTEMPT") or "1",
            "Actor": os.getenv("GITHUB_ACTOR") or "local",
            "Strategy Env": env,
            "KIS Env": env,
            "Session": session,
            "Trade Date": str(trade_date),
            "As Of": str(trade_date - timedelta(days=1)),
            "Account": _mask_account(account_no, env),
            "Report Generated KST": generated_at,
        }

        # Markdown 생성
        md_content = _build_markdown(runtime, summary, holdings, today_trades, blocked_orders, data_quality)

        # JSON 구조
        json_data = {
            "runtime": {k.lower().replace(" ", "_"): v for k, v in runtime.items()},
            "portfolio_summary": summary,
            "holdings": holdings,
            "today_trades": today_trades,
            "blocked_orders": blocked_orders,
            "pending_orders": [],
            "risk_summary": [],
            "data_quality": data_quality,
        }

        # 출력 디렉토리 생성
        dated_dir = REPORT_DIR / str(trade_date) / session
        dated_dir.mkdir(parents=True, exist_ok=True)
        REPORT_DIR.mkdir(parents=True, exist_ok=True)

        # 파일 저장
        def _write(path: Path, content: str) -> None:
            path.write_text(content, encoding="utf-8")
            logger.info("[PNL_REPORT][WRITE] path=%s bytes=%s", path, len(content))

        _write(REPORT_DIR / "latest_portfolio_pnl.md", md_content)
        _write(REPORT_DIR / "latest_portfolio_pnl.json", json.dumps(json_data, ensure_ascii=False, indent=2, default=str))
        _write(dated_dir / "portfolio_pnl.md", md_content)
        _write(dated_dir / "portfolio_pnl.json", json.dumps(json_data, ensure_ascii=False, indent=2, default=str))

        # CSV
        if holdings:
            csv_path = REPORT_DIR / "latest_portfolio_pnl.csv"
            dated_csv = dated_dir / "portfolio_pnl.csv"
            fieldnames = list(holdings[0].keys())
            for p in [csv_path, dated_csv]:
                with open(p, "w", newline="", encoding="utf-8") as f:
                    writer = csv.DictWriter(f, fieldnames=fieldnames)
                    writer.writeheader()
                    writer.writerows(holdings)
            logger.info("[PNL_REPORT][CSV] rows=%s", len(holdings))

        logger.info(
            "[PNL_REPORT][DONE] positions=%s total_cost=%s market_value=%s unrealized_pnl=%s",
            summary["total_positions"],
            int(summary["total_cost"]),
            int(summary["market_value"]),
            int(summary["unrealized_pnl"]),
        )
        return 0

    except Exception as exc:
        logger.error("[PNL_REPORT][ERROR] %s", traceback.format_exc())
        reason = type(exc).__name__ + ":" + str(exc)[:80]
        md_fail = _failure_report(reason)
        REPORT_DIR.mkdir(parents=True, exist_ok=True)
        (REPORT_DIR / "latest_portfolio_pnl.md").write_text(md_fail, encoding="utf-8")
        return 0  # workflow 전체 실패 금지


if __name__ == "__main__":
    sys.exit(main())
