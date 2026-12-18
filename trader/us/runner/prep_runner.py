# -*- coding: utf-8 -*-
"""US Prep Runner — Dual-Agent 구조.

실행 순서:
1. setup logging
2. America/New_York 기준 trade_date 계산
3. save_us_prep_run 시작
4. config/us_universe.yaml manual_seed 로드
5. USDataProvider 초기화
6. build_us_dynamic_universe 실행
7. build_us_candidate_pool 실행
8. build_us_watchlist 실행
9. verify_us_final30_scored_rows 실행
10. final30_scored 저장 (runtime/signals/bot_state mirror)
11. prep_contract 생성 + 저장
12. summary report 생성
13. final status 결정 + finish_us_prep_run 완료

한국장 파일 import 금지:
  from trader.candidate_pool_builder import ...  ← 금지
  from trader.watchlist_builder import ...       ← 금지
  from trader.final30_quality import ...         ← 금지
  from trader.path_contract import ...           ← 금지
  from trader.runtime_paths import ...           ← 금지
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import tempfile
from datetime import datetime
from pathlib import Path

from trader.us.db.repos import (
    save_us_prep_run,
    finish_us_prep_run,
    clear_and_save_locked_us_watchlist,
)

logger = logging.getLogger(__name__)

# Critical ETFs (legacy compat)
CRITICAL_ETFS = {"QQQ", "SPY", "SMH", "SOXX"}


# ── Env helper ────────────────────────────────────────────────────────────────

def _env_true(name: str, default: str = "0") -> bool:
    """환경변수를 boolean으로 읽는다."""
    return str(os.getenv(name, default)).strip().lower() in {"1", "true", "yes", "on"}


def should_bypass_already_prepared_guard(
    *,
    force_rebuild_prep: bool,
    event_name: str,
    confirm_ok: bool,
) -> bool:
    """already_prepared guard를 우회할지 결정한다.

    workflow_dispatch + confirm_ok + force_rebuild_prep 일 때만 True.
    schedule 이벤트에서는 반드시 False.
    """
    return bool(force_rebuild_prep and event_name == "workflow_dispatch" and confirm_ok)


# ── Backward-compat stubs (used by existing tests) ────────────────────────────

def _resolve_final_prep_status(
    provisional_status: str,
    saved_count: int,
    score_nonzero_count: int,
    score_contract_ok: bool,
    has_fatal_error: bool = False,
) -> tuple[str, bool]:
    """Legacy compat stub."""
    if has_fatal_error:
        return "ERROR", True
    if saved_count > 0 and score_nonzero_count == 0:
        return "ERROR", True
    if saved_count > 0 and not score_contract_ok:
        return "ERROR", True
    return provisional_status, False


def _determine_prep_status(
    total_symbols: int,
    locked_unique_count: int,
    data_failed_symbols: set,
    critical_etf_failures: set,
    has_fatal_error: bool,
    min_locked_unique: int = 10,
    target_locked_unique: int = 15,
    warn_on_data_failure: bool = True,
) -> str:
    """Legacy compat stub."""
    if has_fatal_error or total_symbols <= 0:
        return "ERROR"
    if critical_etf_failures:
        return "DEGRADED"
    if locked_unique_count <= 0:
        return "ERROR"
    if locked_unique_count < min_locked_unique:
        return "DEGRADED"
    if warn_on_data_failure and data_failed_symbols:
        return "OK_WITH_WARNINGS"
    if locked_unique_count < target_locked_unique:
        return "OK_WITH_WARNINGS"
    return "OK"


def _save_json_file(path: Path, data: object) -> None:
    """Atomic PREP artifact replacement, including authoritative Final30.

    A reader must never see a half-written Final30 while evaluating the
    frozen immutable collection manifest. CWD-independent absolute paths are
    passed by the existing runtime_paths functions for canonical artifacts.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    encoded = json.dumps(
        data, ensure_ascii=False, indent=2, default=str,
        allow_nan=False,
    )
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w", encoding="utf-8", dir=path.parent,
            prefix=path.name + ".", suffix=".tmp", delete=False,
        ) as stream:
            temporary = Path(stream.name)
            stream.write(encoded)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def _normalize_iso_date(value: object) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    if not text:
        return None
    return text[:10]


def _evaluate_benchmark_daily_gate(
    *,
    daily_sync_summary: dict,
    rotation_context: dict,
    market_state_overlay: dict,
) -> dict:
    """최종 benchmark daily 품질로 신규 매수 gate 여부를 계산한다."""
    required_benchmarks = ("SPY", "QQQ", "SMH")
    quality_map = daily_sync_summary.get("daily_sync_quality_by_symbol") or {}
    context_quality = str(rotation_context.get("benchmark_data_quality") or "").strip().lower()
    context_missing = {
        str(s).upper()
        for s in (rotation_context.get("missing_symbols") or [])
        if str(s).upper()
    }
    allow_new_buy = bool(market_state_overlay.get("allow_new_buy", True))

    symbol_status: dict[str, dict] = {}
    missing_symbols: list[str] = []

    for symbol in required_benchmarks:
        row = quality_map.get(symbol) if isinstance(quality_map, dict) else None
        if not isinstance(row, dict):
            row = {}
        quality = str(row.get("quality") or "UNKNOWN").upper()
        latest_date = _normalize_iso_date(row.get("db_latest") or row.get("latest_date"))
        expected_date = _normalize_iso_date(row.get("expected_latest") or row.get("expected_date"))

        # Backfill 이후 latest==expected and quality=OK면 sync_failed 이력이 있어도 최종 정상으로 본다.
        final_ok = quality == "OK"
        if final_ok and latest_date and expected_date:
            final_ok = latest_date == expected_date

        reason = ""
        if quality != "OK":
            reason = f"quality={quality}"
        elif latest_date and expected_date and latest_date != expected_date:
            reason = f"date_mismatch latest={latest_date} expected={expected_date}"
        elif symbol in context_missing:
            reason = "rotation_context_missing"

        if not final_ok or symbol in context_missing:
            missing_symbols.append(symbol)

        symbol_status[symbol] = {
            "symbol": symbol,
            "quality": quality,
            "latest_date": latest_date,
            "expected_date": expected_date,
            "final_ok": bool(final_ok and symbol not in context_missing),
            "reason": reason,
        }

    final_quality_ok = context_quality == "ok" and not context_missing
    # A context-level stale/unknown benchmark is still a BUY blocker even
    # when each successful sync row claims OK.  Never upgrade a degraded
    # market context to fresh solely because missing_symbols is empty.
    benchmark_daily_failed = bool(missing_symbols or context_quality != "ok")

    # market overlay + rotation context가 최종 OK면 stale sync 실패 이력은 gate 사유에서 제외한다.
    if allow_new_buy and final_quality_ok and not missing_symbols:
        benchmark_daily_failed = False

    return {
        "required_benchmarks": list(required_benchmarks),
        "allow_new_buy": allow_new_buy,
        "benchmark_data_quality": context_quality or ("bad" if benchmark_daily_failed else "ok"),
        "missing_symbols": missing_symbols,
        "symbol_status": symbol_status,
        "benchmark_daily_failed": benchmark_daily_failed,
    }


def _reuse_verified_same_day_prep(*, trade_date: str, env: str,
                                  now_epoch: float | None = None,
                                  base: str = "runtime/private") -> dict | None:
    """Reuse the original independently verified first-day HOT/WARM lock.

    This is called before a new PREP run or any Final30 writes. A prior
    unverified/mismatched lock is never authority for a new BUY. The exact
    canonical entry reader checks the file, frozen tiers, account+Epoch,
    source digest, integrity and session boundary. No fallback to an
    unverified contract, DB or newly selected candidate is permitted here.
    """
    if (env != "practice" or
            os.getenv("US_LOCKED_PREP_UNIVERSE_ENABLED", "0") != "1"):
        return None
    from trader.us.entry_timing.opening_observer import (
        priority_manifest_path, resolve_locked_scope, locked_prep_entry_pairs,
    )
    from trader.us.runtime_paths import us_prep_contract_path
    import hashlib

    scope = resolve_locked_scope(env=env)
    manifest = priority_manifest_path(
        env=env, scope=scope, trade_date=trade_date,
        base=base,
    ).with_suffix(".prep.json")
    if not manifest.is_file():
        return None
    # Both the actual first-PREP artifact and the immutable lock must exist
    # and must pass the production canonical BUY reader.
    checked = locked_prep_entry_pairs(
        env=env, scope=scope, trade_date=trade_date,
        base=base, now_epoch=now_epoch,
    )
    canonical = json.loads(us_prep_contract_path(trade_date).read_text(encoding="utf-8"))
    payload = json.loads(manifest.read_text(encoding="utf-8"))
    frozen = [(r["symbol"], r["exchange"]) for r in
              (payload.get("hot") or []) + (payload.get("warm") or [])]
    if set(frozen) != checked or len(checked) != len(frozen):
        raise ValueError("PREP_LOCK_REUSE_MEMBER_MISMATCH")
    if canonical.get("run_id") != payload.get("prep_run_id"):
        raise ValueError("PREP_LOCK_REUSE_RUN_ID_MISMATCH")
    if str(canonical.get("run_revision") or "") != str(payload.get("source_code_sha") or ""):
        raise ValueError("PREP_LOCK_REUSE_CODE_PIN_MISMATCH")
    digest = hashlib.sha256(json.dumps(
        canonical, sort_keys=True, separators=(",", ":"),
        allow_nan=False,
    ).encode()).hexdigest()
    if digest != payload.get("prep_contract_hash"):
        raise ValueError("PREP_LOCK_REUSE_HASH_MISMATCH")
    # A frozen on-disk manifest is NOT evidence that the corresponding DB
    # PREP run committed or that the watchlist/Code Pin is trade-authoritative.
    # Reuse exactly the existing WSL preflight's read-only multi-source
    # completion gate. Missing DB or an unfinished run must remain EXIT_ONLY;
    # never mark a partial PREP successful merely to avoid re-scoring.
    from trader.us.prep_effective import check_effective_prep_sources
    effective = check_effective_prep_sources(trade_date)
    if (effective.get("ok") is not True
            or str(effective.get("run_id") or "") != str(canonical.get("run_id") or "")):
        raise ValueError("PREP_LOCK_REUSE_DB_COMPLETION_UNVERIFIED")
    if (int(canonical.get("entry_can_proceed", 0) or 0) == 1
            and effective.get("entry_authorized") is not True):
        raise ValueError("PREP_LOCK_REUSE_ENTRY_REVISION_UNVERIFIED")
    logger.info(
        "[US_PREP][FIRST_VALID_LOCK_REUSED] trade_date=%s run_id=%s hot=%d warm=%d "
        "contract_hash=%s new_selection=0",
        trade_date, canonical.get("run_id"), len(payload.get("hot") or []),
        len(payload.get("warm") or []), digest,
    )
    return {
        "status": str(canonical.get("status") or "ERROR"),
        "trade_date": trade_date,
        "run_id": canonical.get("run_id"),
        "run_revision": canonical.get("run_revision"),
        "trade_can_proceed": int(canonical.get("trade_can_proceed", 0) or 0),
        "entry_can_proceed": int(canonical.get("entry_can_proceed", 0) or 0),
        "exit_can_proceed": int(canonical.get("exit_can_proceed", 0) or 0),
        "close_can_proceed": int(canonical.get("close_can_proceed", 0) or 0),
        "trade_block_reason": canonical.get("trade_block_reason", ""),
        "prep_lock_verification": "VERIFIED",
        "prep_lock_reused": True,
        "prep_lock_symbol_count": len(checked),
        "prep_lock_hash": digest,
    }



def _serialize_strict_prep(fn):
    """Keep run_prep source authoritative while serializing WSL entry.

    functools.wraps preserves the original run_prep implementation as the
    introspectable callable for existing preflight/source-invariant tests.
    """
    from functools import wraps

    @wraps(fn)
    def guarded(env: str = "practice", offline: bool = False,
                force_now: str | None = None) -> dict:
        strict_live = (
            env == "practice" and not offline
            and os.getenv("US_LOCKED_PREP_UNIVERSE_ENABLED", "0") == "1"
        )
        # A forced synthetic clock in a live Practice PREP can select a
        # different trade date and bypass the real-date immutable manifest
        # and account/Epoch process lock. Reserve it for OFFLINE replay.
        if strict_live and force_now is not None:
            logger.error(
                "[US_PREP][FORCED_LIVE_TIME_FENCED] "
                "action=BLOCK_NEW_PREP_PRESERVE_SELL"
            )
            return {"status": "ERROR", "stage": "prep_process_lock",
                    "reason": "forced_live_clock_not_allowed",
                    "entry_can_proceed": 0, "exit_can_proceed": 1,
                    "close_can_proceed": 1}
        if not strict_live:
            return fn(env=env, offline=offline, force_now=force_now)
        import fcntl
        from datetime import datetime as _DateTime
        from zoneinfo import ZoneInfo
        date_key = _DateTime.now(ZoneInfo("America/New_York")).date().isoformat()
        try:
            lock_path = _prep_process_lock_path(trade_date=date_key, env=env)
            lock_path.parent.mkdir(parents=True, exist_ok=True)
            fd = os.open(lock_path, os.O_CREAT | os.O_RDWR, 0o600)
        except (OSError, TypeError, ValueError) as exc:
            logger.error("[US_PREP][PROCESS_LOCK_UNAVAILABLE] type=%s",
                         type(exc).__name__)
            return {"status": "ERROR", "stage": "prep_process_lock",
                    "reason": "lock_unavailable", "entry_can_proceed": 0,
                    "exit_can_proceed": 1, "close_can_proceed": 1}
        try:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                logger.warning("[US_PREP][PROCESS_LOCK_HELD] date=%s action=NO_NEW_PREP",
                               date_key)
                return {"status": "ERROR", "stage": "prep_process_lock",
                        "reason": "already_running", "entry_can_proceed": 0,
                        "exit_can_proceed": 1, "close_can_proceed": 1}
            return fn(env=env, offline=offline, force_now=force_now)
        finally:
            os.close(fd)
    return guarded


@_serialize_strict_prep
def run_prep(env: str = "practice", offline: bool = False, force_now: str | None = None) -> dict:
    """Dual-Agent US Prep 실행.

    Universe Discovery Agent (A) + Strategy Scoring Agent (B) 구조.

    Returns:
        {"status": "OK"|"OK_WITH_WARNINGS"|"ERROR", ...}
    """
    logger.info("[US_PREP][START] env=%s offline=%s", env, offline)
    logger.info(
        "[US_PREP][FORCE_NOW] enabled=%s force_now=%s",
        1 if force_now else 0,
        force_now or "",
    )

    # ── force_rebuild_prep env 읽기 ───────────────────────────────────────
    force_rebuild_prep = _env_true("US_FORCE_REBUILD_PREP", "0")
    logger.info(
        "[US_PREP][FORCE_REBUILD] enabled=%s env=%s",
        int(force_rebuild_prep),
        os.getenv("US_FORCE_REBUILD_PREP", "0"),
    )

    # 시간 및 run_id 초기화
    from zoneinfo import ZoneInfo
    _NY_TZ = ZoneInfo("America/New_York")
    if force_now:
        _now = datetime.fromisoformat(force_now).astimezone(_NY_TZ)
    else:
        _now = datetime.now(tz=_NY_TZ)
    trade_date = _now.strftime("%Y-%m-%d")
    as_of_date = trade_date
    logger.info(
        "[US_PREP][DATE_POLICY] trade_date=%s as_of_date=%s source=%s",
        trade_date,
        as_of_date,
        "force_now" if force_now else "now_ny",
    )

    # Reject an incompatible pinned revision *before* the 20+ minute
    # universe/daily-bar PREP. A recoverable bad contract may still enter the
    # existing broker-progress-checked upgrade path at save time; this check
    # never replaces or deletes a manifest or a completed PREP artifact.
    try:
        from trader.us.run_manifest import precheck_prep_revision
        from trader.us.prep_contract import _current_git_commit_sha
        from trader.us.path_contract import load_us_prep_contract
        revision_check = precheck_prep_revision(
            trade_date, _current_git_commit_sha(),
            load_us_prep_contract(trade_date) or {},
        )
    except Exception as exc:
        logger.exception("[US_PREP][REVISION_PREFLIGHT_ERROR] trade_date=%s", trade_date)
        return {
            "status": "ERROR", "stage": "revision_preflight",
            "reason": "revision_preflight_unavailable",
            "error": type(exc).__name__,
        }
    if not revision_check["ok"]:
        logger.error(
            "[US_PREP][REVISION_PREFLIGHT_BLOCKED] trade_date=%s reason=%s "
            "action=preserve_existing_contract",
            trade_date, revision_check["reason"],
        )
        return {
            "status": "ERROR", "stage": "revision_preflight",
            "reason": revision_check["reason"], "trade_date": trade_date,
            "existing_contract_preserved": True,
        }
    logger.info(
        "[US_PREP][REVISION_PREFLIGHT] trade_date=%s reason=%s",
        trade_date, revision_check["reason"],
    )

    # Once the first account+epoch-bound PREP lock is verified, no subsequent
    # PREP recovery/restart can replace its Final30 rows, scored metadata or
    # HOT/WARM tiers. Check this before any new run ID or watchlist write.
    if env == "practice" and not offline and force_now is None:
        try:
            reused = _reuse_verified_same_day_prep(
                trade_date=trade_date, env=env, now_epoch=_now.timestamp(),
            )
        except (OSError, TypeError, ValueError, KeyError) as exc:
            logger.error(
                "[US_PREP][FROZEN_LOCK_REUSE_FAILED] trade_date=%s "
                "type=%s action=BLOCK_NEW_PREP_KEEP_SAFETY",
                trade_date, type(exc).__name__,
            )
            return {
                "status": "ERROR", "stage": "locked_prep_reuse",
                "reason": "verified_original_lock_required",
                "error_type": type(exc).__name__,
                "trade_date": trade_date,
                "existing_contract_preserved": True,
                "entry_can_proceed": 0,
                "exit_can_proceed": 1,
                "close_can_proceed": 1,
            }
        if reused is not None:
            return reused

    # ── already_prepared guard bypass 체크 ───────────────────────────────
    if force_rebuild_prep:
        logger.warning(
            "[US_PREP][CHECK_ALREADY_PREPARED][BYPASS] reason=force_rebuild_prep trade_date=%s",
            trade_date,
        )
    else:
        logger.info("[US_PREP][CHECK_ALREADY_PREPARED][START] trade_date=%s", trade_date)

    # us_agent_runs에 prep run 시작 기록
    run_id = ""
    try:
        run_id = save_us_prep_run(
            trade_date=trade_date,
            agent_name="us_prep",
            mode="prep",
            env=env,
        )
        if not run_id:
            raise RuntimeError("PREP run identity was not persisted")
        logger.info("[US_PREP][RUN_ID] %s", run_id)
    except Exception as exc:
        logger.error("[US_PREP][ERROR] save_us_prep_run failed: %s", exc)
        return {"status": "ERROR", "stage": "prep_run_init", "error": str(exc)}

    # ── 경로 초기화 ────────────────────────────────────────────────────────
    from trader.us.runtime_paths import (
        us_dynamic_universe_path,
        us_candidate_pool_path,
        us_top50_scored_path,
        us_final30_scored_path,
        us_signals_final30_scored_path,
        us_signals_latest_final30_scored_path,
        us_bot_state_final30_path,
        us_bot_state_candidate_pool_path,
        get_us_prep_paths,
    )
    paths = get_us_prep_paths(trade_date)

    # ── 1. manual_seed 로드 ───────────────────────────────────────────────
    try:
        from trader.us.universe import load_universe, get_all_tickers
        load_universe(force=True)
        manual_seed = get_all_tickers()
        logger.info(
            "[US_PREP][MANUAL_SEED] count=%d source=config/us_universe.yaml",
            len(manual_seed),
        )
    except Exception as exc:
        logger.error("[US_PREP][ERROR] manual_seed load failed: %s", exc)
        finish_us_prep_run(run_id, status="ERROR", result=str(exc))
        return {"status": "ERROR", "stage": "manual_seed", "error": str(exc)}

    # ── 2. Data Provider ─────────────────────────────────────────────────
    from trader.us.data_provider import USDataProvider
    provider = USDataProvider(offline=offline, cache_enabled=True)

    # ── 3. Dynamic Universe ───────────────────────────────────────────────
    logger.info("[US_PREP][HEARTBEAT] stage=dynamic_universe status=start")
    try:
        from trader.us.universe_builder import build_us_dynamic_universe
        dynamic_universe_result = build_us_dynamic_universe(
            trade_date=trade_date,
            as_of_date=as_of_date,
            env=env,
            provider=provider,
            manual_seed=manual_seed,
            force_rebuild=True,
        )
        du_count = dynamic_universe_result.get("filtered_count", 0)
        du_status = dynamic_universe_result.get("status", "ERROR")
        logger.info("[US_PREP][HEARTBEAT] stage=dynamic_universe status=done filtered=%d", du_count)

        if du_status == "ERROR" or du_count < 30:
            logger.error("[US_PREP][ERROR] dynamic_universe hard fail count=%d status=%s", du_count, du_status)
            finish_us_prep_run(run_id, status="ERROR", result={"stage": "dynamic_universe", "count": du_count})
            return {"status": "ERROR", "stage": "dynamic_universe", "count": du_count}

        # 저장
        try:
            _save_json_file(us_dynamic_universe_path(trade_date), dynamic_universe_result)
        except Exception as exc:
            logger.warning("[US_PREP][WARN] dynamic_universe save failed: %s", exc)

    except Exception as exc:
        logger.error("[US_PREP][ERROR] dynamic_universe failed: %s", exc)
        finish_us_prep_run(run_id, status="ERROR", result=str(exc))
        return {"status": "ERROR", "stage": "dynamic_universe", "error": str(exc)}

    daily_sync_summary = {"sync_target_count": 0, "sync_ok_count": 0, "sync_failed_count": 0, "sync_failed_symbols": [], "price_data_failed_symbols": [], "exchange_resolution_failed_symbols": [], "open_position_sync_failed_symbols": [], "benchmark_sync_failed_symbols": []}
    try:
        from trader.us.db.repos import load_latest_open_us_position_lifecycles, load_positions
        from trader.us.symbols import resolve_quote_exchange
        benchmark_symbols = {"SPY", "QQQ", "QQQM", "SMH", "SOXX", "DIA", "IWM", "RSP", "XLK", "XLI", "XLF", "XLV", "XLP", "XLU", "XLE"}
        sync_symbols = {str(s.get("symbol") or "").upper() for s in dynamic_universe_result.get("symbols", [])}
        sync_symbols |= benchmark_symbols
        open_position_symbols: set[str] = set()
        open_position_items: list[dict | str] = []
        try:
            position_rows = load_positions(as_of=trade_date) or []
            open_position_items.extend(position_rows)
            open_position_symbols |= {str(p.get("symbol") or "").upper() for p in position_rows}
            sync_symbols |= open_position_symbols
        except Exception:
            pass
        try:
            lifecycle_symbols = set((load_latest_open_us_position_lifecycles(trade_date) or {}).keys())
            open_position_items.extend(lifecycle_symbols)
            open_position_symbols |= lifecycle_symbols
            sync_symbols |= lifecycle_symbols
        except Exception:
            pass
        sync_symbols = {s for s in sync_symbols if s}
        from trader.us.exchange_registry import prepare_exchange_registry
        registry_summary = prepare_exchange_registry(
            dynamic_universe_result=dynamic_universe_result,
            benchmark_symbols=benchmark_symbols,
            open_positions=open_position_items,
        )
        exchange_failed_symbols = set(registry_summary["failed_symbols"])
        dynamic_universe_result["exchange_resolution_failed_symbols"] = sorted(exchange_failed_symbols)
        sync_ok: list[str] = []
        sync_ok_evidence: dict[str, dict] = {}
        sync_failed: list[dict] = []
        # Required benchmark recovery first, then other ETFs and held symbols.
        # A late universe scan must not starve the global entry data gate.
        mandatory_benchmarks = {"SPY", "QQQ", "SMH"}
        for sym in sorted(sync_symbols, key=lambda s: (0 if s in mandatory_benchmarks else 1 if s in benchmark_symbols else 2 if s in open_position_symbols else 3, s)):
            if sym in exchange_failed_symbols:
                failure = next(row for row in registry_summary["failures"] if row["symbol"] == sym)
                sync_failed.append({"symbol": sym, "failure_type": "exchange_resolution", "reason": failure["reason"]})
                continue
            try:
                if hasattr(provider, "get_completed_daily_prices_result"):
                    result = provider.get_completed_daily_prices_result(sym, resolve_quote_exchange(sym), trade_date=trade_date, required_bars=int(os.getenv("US_DAILY_REQUIRED_BARS", "260")), allow_http_sync=True)
                else:
                    rows = provider.get_completed_daily_prices(sym, resolve_quote_exchange(sym), trade_date=trade_date, required_bars=int(os.getenv("US_DAILY_REQUIRED_BARS", "260")), allow_http_sync=True)
                    result = {"quality": "OK" if rows else "INSUFFICIENT_HISTORY", "valid_bar_count": len(rows or []), "db_latest": None, "expected_latest": None}
                if result.get("quality") == "OK":
                    sync_ok.append(sym)
                    # Preserve the actual post-sync completed-bar evidence.
                    # Previously a successful row was flattened to only
                    # {symbol, quality: OK}, deleting db_latest/expected_latest
                    # and preventing the terminal benchmark gate from auditing
                    # whether backfill actually resolved a stale day.
                    sync_ok_evidence[sym] = {
                        "symbol": sym, "quality": "OK",
                        "db_latest": result.get("db_latest"),
                        "expected_latest": result.get("expected_latest"),
                        "valid_bar_count": result.get("valid_bar_count"),
                    }
                else:
                    sync_failed.append({
                        "symbol": sym,
                        "failure_type": "price_data",
                        "quality": result.get("quality"),
                        "valid_bar_count": result.get("valid_bar_count"),
                        "db_latest": result.get("db_latest"),
                        "expected_latest": result.get("expected_latest"),
                    })
            except Exception as exc:
                sync_failed.append({"symbol": sym, "failure_type": "price_data", "reason": str(exc)})
                logger.warning("[US_PREP][DAILY_SYNC][SYMBOL_WARN] symbol=%s err=%s", sym, exc)
        daily_sync_summary = {
            "sync_target_count": len(sync_symbols),
            "sync_ok_count": len(sync_ok),
            "sync_failed_count": len(sync_failed),
            "sync_failed_symbols": [x["symbol"] for x in sync_failed],
            "price_data_failed_symbols": [x["symbol"] for x in sync_failed if x.get("failure_type") == "price_data"],
            "exchange_resolution_failed_symbols": sorted(exchange_failed_symbols),
            "exchange_resolution_failures": registry_summary["failures"],
            "open_position_sync_failed_symbols": [x["symbol"] for x in sync_failed if x["symbol"] in open_position_symbols],
            "benchmark_sync_failed_symbols": [x["symbol"] for x in sync_failed if x["symbol"] in benchmark_symbols],
            "daily_sync_quality_by_symbol": {x["symbol"]: x for x in sync_failed} | sync_ok_evidence,
        }
        logger.info("[US_PREP][DAILY_SYNC] %s", daily_sync_summary)
    except Exception as exc:
        logger.warning("[US_PREP][DAILY_SYNC][WARN] %s", exc)

    # ── 4. Candidate Pool ─────────────────────────────────────────────────
    logger.info("[US_PREP][HEARTBEAT] stage=candidate_pool status=start")
    try:
        from trader.us.candidate_pool_builder import build_us_candidate_pool
        candidate_pool_result = build_us_candidate_pool(
            trade_date=trade_date,
            as_of_date=as_of_date,
            env=env,
            dynamic_universe=dynamic_universe_result["symbols"],
            provider=provider,
            force_rebuild=True,
        )
        cp_count = candidate_pool_result.get("selected_count", 0)
        cp_status = candidate_pool_result.get("status", "ERROR")
        logger.info("[US_PREP][HEARTBEAT] stage=candidate_pool status=done selected=%d", cp_count)

        if cp_status == "ERROR" or str(cp_status).startswith("ERROR_") or cp_count < 50:
            logger.error("[US_PREP][ERROR] candidate_pool hard fail count=%d status=%s", cp_count, cp_status)
            finish_us_prep_run(run_id, status="ERROR", result={"stage": "candidate_pool", "count": cp_count})
            return {"status": "ERROR", "stage": "candidate_pool", "count": cp_count}

        # 저장
        try:
            _save_json_file(us_candidate_pool_path(trade_date), candidate_pool_result)
            _save_json_file(us_bot_state_candidate_pool_path(env, trade_date), candidate_pool_result)
        except Exception as exc:
            logger.warning("[US_PREP][WARN] candidate_pool save failed: %s", exc)

    except Exception as exc:
        logger.error("[US_PREP][ERROR] candidate_pool failed: %s", exc)
        finish_us_prep_run(run_id, status="ERROR", result=str(exc))
        return {"status": "ERROR", "stage": "candidate_pool", "error": str(exc)}

    # ── 5. Market Regime (single source of truth) + Watchlist ──────────────
    try:
        from trader.us.market_state_overlay import evaluate_us_market_state
        from trader.us.watchlist_builder import _build_rotation_context
        prep_rotation_context = _build_rotation_context(provider, candidate_pool_result["rows"], as_of_date)
        market_state_overlay = evaluate_us_market_state(
            trade_date=trade_date,
            provider=provider,
            rotation_context=prep_rotation_context,
            prep_result={"rotation_regime": prep_rotation_context.get("rotation_regime"), "rotation_context": prep_rotation_context},
            positions=[],
            account_snapshot={},
        )
        logger.info("[US_MARKET_STATE][PREP] market_state=%s exposure_multiplier=%s", market_state_overlay.get("market_state"), market_state_overlay.get("exposure_multiplier"))
        logger.info("[US_MARKET_REGIME][PREP] trade_date=%s market_regime=%s risk_score=%s growth_score=%s breadth_score=%s defensive_score=%s capital_scale=%s max_ai_tech_ratio=%s allow_new_buy=%s reasons=%s", trade_date, market_state_overlay.get("market_regime"), market_state_overlay.get("risk_score"), market_state_overlay.get("growth_score"), market_state_overlay.get("breadth_score"), market_state_overlay.get("defensive_score"), market_state_overlay.get("capital_scale"), market_state_overlay.get("max_ai_tech_ratio"), market_state_overlay.get("allow_new_buy"), market_state_overlay.get("regime_reasons"))
    except Exception as exc:
        logger.warning("[US_MARKET_STATE][PREP][WARN] %s", exc)
        market_state_overlay = {"market_state": "NORMAL", "market_regime": "NEUTRAL", "market_regime_version": "us_leading_regime_v1", "defense_regime": "NONE", "risk_on_regime": "NONE", "market_state_reasons": ["MARKET_STATE_OVERLAY_EVAL_FAILED"], "regime_reasons": ["MARKET_STATE_OVERLAY_EVAL_FAILED"], "exposure_multiplier": 1.0, "capital_scale": 0.50, "max_ai_tech_ratio": 0.35, "max_single_cluster_ratio": 0.20, "max_new_positions": 10, "entry_aggressiveness": "normal", "take_profit_mode": "staged_take_profit", "allow_new_buy": True, "allow_add_to_existing": False, "allow_ai_tech_buy": False, "allow_defensive_buy": True, "force_entry_block": False, "trim_required": False, "profit_capture_enabled": True, "trailing_stop_mode": "normal", "trailing_stop_pct": 0.02, "account_loss_kill_switch_triggered": False, "account_loss_kill_switch_level": "NONE", "data_quality": "degraded", "data_quality_warnings": [str(exc)], "forbidden_hedge_symbols": []}

    logger.info("[US_PREP][HEARTBEAT] stage=watchlist_scoring status=start")
    try:
        from trader.us.watchlist_builder import build_us_watchlist
        watchlist_result = build_us_watchlist(
            trade_date=trade_date,
            as_of_date=as_of_date,
            env=env,
            candidate_pool=candidate_pool_result["rows"],
            provider=provider,
            force_rebuild=True,
            market_regime_constraints=market_state_overlay,
        )
        watchlist_result["market_state_overlay"] = market_state_overlay
        watchlist_result["market_regime_constraints"] = market_state_overlay
        wl_final30 = watchlist_result.get("final30_scored_count", 0)
        logger.info("[US_PREP][HEARTBEAT] stage=watchlist_scoring status=done final30=%d", wl_final30)
        logger.info(
            "[US_STRATEGY][SCORED] top50=%d final30=%d",
            watchlist_result.get("top50_count", 0),
            wl_final30,
        )

        if wl_final30 < 30:
            logger.warning("[US_PREP][CLUSTER_CAP][CONTINUE] final30_scored_below_30 count=%d reason=cap_safe_refill", wl_final30)

        # top50 저장
        try:
            _save_json_file(us_top50_scored_path(trade_date), {"trade_date": trade_date, "top50_scored": watchlist_result["top50_scored"]})
        except Exception as exc:
            logger.warning("[US_PREP][WARN] top50_scored save failed: %s", exc)

    except Exception as exc:
        logger.error("[US_PREP][ERROR] watchlist failed: %s", exc)
        finish_us_prep_run(run_id, status="ERROR", result=str(exc))
        return {"status": "ERROR", "stage": "watchlist", "error": str(exc)}

    # ── 6. Final30 Validation ─────────────────────────────────────────────
    try:
        from trader.us.final30_quality import verify_us_final30_scored_rows
        final30_scored = watchlist_result["final30_scored"]

        # close 필드 채우기 (price → close alias)
        for row in final30_scored:
            if "close" not in row or not row.get("close"):
                row["close"] = row.get("price", 0.0)

        cluster_cap_failed_early = bool(watchlist_result.get("cap_violations") or not watchlist_result.get("cluster_contract_ok", True) or wl_final30 < 30)
        validation_required_rows = wl_final30 if cluster_cap_failed_early else 30
        validation = verify_us_final30_scored_rows(
            final30_scored,
            required_rows=validation_required_rows,
            source="US_PREP_CORE_SAVE_INPUT",
            practice_degraded=(
                env == "practice"
                and not watchlist_result.get("cap_violations")
                and watchlist_result.get("cluster_contract_ok", True) is True
            ),
        )
        validation["required_rows_original"] = 30
        validation["required_rows_effective"] = validation_required_rows
        validation["cluster_cap_failed_early"] = cluster_cap_failed_early

        if not validation.get("ok", False):
            if cluster_cap_failed_early:
                logger.warning("[US_PREP][CLUSTER_CAP][VALIDATION_CONTINUE] final30 validation failed but preserving contract artifacts errors=%s", validation.get("errors"))
            else:
                logger.error("[US_PREP][ERROR] final30 contract failed errors=%s", validation.get("errors"))
                finish_us_prep_run(run_id, status="ERROR", result={"stage": "validation", "errors": validation.get("errors", [])})
                return {"status": "ERROR", "stage": "final30_validation", "validation": validation}

    except Exception as exc:
        logger.error("[US_PREP][ERROR] final30 validation failed: %s", exc)
        finish_us_prep_run(run_id, status="ERROR", result=str(exc))
        return {"status": "ERROR", "stage": "final30_validation", "error": str(exc)}

    # ── 7. final30_scored 저장 (runtime/signals/bot_state mirror) ─────────
    try:
        final30_payload = {"trade_date": trade_date, "env": env, "final30_scored": final30_scored, "rotation_context": watchlist_result.get("rotation_context", {}), "final30_cluster_counts": watchlist_result.get("final30_cluster_counts", {})}
        # runtime
        _save_json_file(us_final30_scored_path(trade_date), final30_payload)
        # Verify real canonical disk readback BEFORE cloning mirrors or
        # publishing a HASH-bound HOT/WARM tier for standard BUY.
        readback = json.loads(
            us_final30_scored_path(trade_date).read_text(encoding="utf-8")
        )
        canonical_expected = json.loads(json.dumps(
            final30_payload, ensure_ascii=False, default=str,
            allow_nan=False,
        ))
        if readback != canonical_expected:
            raise ValueError("US_FINAL30_CANONICAL_READBACK_MISMATCH")
        # signals mirror
        _save_json_file(us_signals_final30_scored_path(), final30_payload)
        _save_json_file(us_signals_latest_final30_scored_path(), final30_payload)
        # bot_state mirror
        _save_json_file(us_bot_state_final30_path(env, trade_date), final30_payload)
        logger.info("[US_PREP][FINAL30_SAVED] paths=runtime,signals,bot_state")
    except Exception as exc:
        logger.error("[US_PREP][ERROR] final30_scored save failed: %s", exc)
        finish_us_prep_run(run_id, status="ERROR", result={"stage": "final30_save", "error": str(exc)})
        return {"status": "ERROR", "stage": "final30_save", "error": str(exc)}

    # ── 8. Market State Overlay already computed before watchlist ─────────

    market_state_fields = {
        "market_state": (market_state_overlay or {}).get("market_state", "NORMAL"),
        "market_regime": (market_state_overlay or {}).get("market_regime", "NEUTRAL"),
        "regime_score": (market_state_overlay or {}).get("regime_score", 0),
        "risk_score": (market_state_overlay or {}).get("risk_score", 0),
        "growth_score": (market_state_overlay or {}).get("growth_score", 0),
        "breadth_score": (market_state_overlay or {}).get("breadth_score", 0),
        "defensive_score": (market_state_overlay or {}).get("defensive_score", 0),
        "capital_scale": (market_state_overlay or {}).get("capital_scale", 1.0),
        "max_ai_tech_ratio": (market_state_overlay or {}).get("max_ai_tech_ratio", 0.35),
        "max_single_cluster_ratio": (market_state_overlay or {}).get("max_single_cluster_ratio", 0.20),
        "max_new_positions": (market_state_overlay or {}).get("max_new_positions", 10),
        "entry_aggressiveness": (market_state_overlay or {}).get("entry_aggressiveness", "normal"),
        "take_profit_mode": (market_state_overlay or {}).get("take_profit_mode", "staged_take_profit"),
        "stop_tightening_level": (market_state_overlay or {}).get("stop_tightening_level", "normal"),
        "market_regime_version": (market_state_overlay or {}).get("market_regime_version", "us_leading_regime_v1"),
        "defense_regime": (market_state_overlay or {}).get("defense_regime", "NONE"),
        "risk_on_regime": (market_state_overlay or {}).get("risk_on_regime", "NONE"),
        "market_state_reasons": (market_state_overlay or {}).get("market_state_reasons", []),
        "exposure_multiplier": (market_state_overlay or {}).get("exposure_multiplier", 1.0),
        "allow_new_buy": (market_state_overlay or {}).get("allow_new_buy", True),
        "allow_add_to_existing": (market_state_overlay or {}).get("allow_add_to_existing", False),
        "allow_ai_tech_buy": (market_state_overlay or {}).get("allow_ai_tech_buy", False),
        "allow_defensive_buy": (market_state_overlay or {}).get("allow_defensive_buy", True),
        "force_entry_block": (market_state_overlay or {}).get("force_entry_block", False),
        "trim_required": (market_state_overlay or {}).get("trim_required", False),
        "profit_capture_enabled": (market_state_overlay or {}).get("profit_capture_enabled", True),
        "trailing_stop_mode": (market_state_overlay or {}).get("trailing_stop_mode", "normal"),
        "trailing_stop_pct": (market_state_overlay or {}).get("trailing_stop_pct", 0.02),
        "account_loss_kill_switch_triggered": (market_state_overlay or {}).get("account_loss_kill_switch_triggered", False),
        "account_loss_kill_switch_level": (market_state_overlay or {}).get("account_loss_kill_switch_level", "NONE"),
        "data_quality": (market_state_overlay or {}).get("data_quality", "ok"),
        "data_quality_warnings": (market_state_overlay or {}).get("data_quality_warnings", []),
        "intraday_rebound": (market_state_overlay or {}).get("intraday_rebound"),
        "forbidden_hedge_symbols": (market_state_overlay or {}).get("forbidden_hedge_symbols", []),
    }

    # ── 9. Prep Contract 생성 + 저장 ──────────────────────────────────────
    # runner는 provisional status만 계산하고, 최종 gate/status는 prep_contract를
    # authoritative source로 사용한다. Underfilled final30 정책은 contract에 있다.
    du_warn = du_status == "OK_WITH_WARNINGS"
    cp_warn = cp_status == "OK_WITH_WARNINGS"
    open_position_daily_failed = bool(daily_sync_summary.get("open_position_sync_failed_symbols"))
    benchmark_gate = _evaluate_benchmark_daily_gate(
        daily_sync_summary=daily_sync_summary,
        rotation_context=watchlist_result.get("rotation_context") or {},
        market_state_overlay=watchlist_result.get("market_state_overlay") or market_state_overlay or {},
    )
    benchmark_daily_failed = bool(benchmark_gate.get("benchmark_daily_failed"))
    benchmark_missing_symbols = list(benchmark_gate.get("missing_symbols") or [])
    benchmark_symbol_status = dict(benchmark_gate.get("symbol_status") or {})
    if benchmark_daily_failed:
        logger.warning(
            "[US_PREP][BENCHMARK_DAILY][BLOCK] quality=%s missing_symbols=%s symbol_status=%s",
            benchmark_gate.get("benchmark_data_quality"),
            benchmark_missing_symbols,
            benchmark_symbol_status,
        )
    else:
        logger.info(
            "[US_PREP][BENCHMARK_DAILY][OK] quality=%s required=%s",
            benchmark_gate.get("benchmark_data_quality"),
            benchmark_gate.get("required_benchmarks"),
        )

    if benchmark_daily_failed:
        market_state_overlay = dict(watchlist_result.get("market_state_overlay") or market_state_overlay or {})
        market_state_overlay.update({
            "market_state": "UNKNOWN",
            "market_regime": "UNKNOWN",
            "allow_new_buy": False,
            "allow_add_to_existing": False,
            "force_entry_block": True,
            "capital_scale": 0.0,
            "exposure_multiplier": 0.0,
            "max_new_positions": 0,
        })
        watchlist_result["market_state_overlay"] = dict(market_state_overlay)
        market_state_fields.update({
            "market_state": "UNKNOWN",
            "market_regime": "UNKNOWN",
            "allow_new_buy": False,
            "allow_add_to_existing": False,
            "force_entry_block": True,
            "trade_block_reason": "BENCHMARK_DAILY_DATA_UNAVAILABLE",
            "daily_data_status": "BENCHMARK_DAILY_DATA_UNAVAILABLE",
            "benchmark_data_quality": benchmark_gate.get("benchmark_data_quality"),
            "benchmark_missing_symbols": benchmark_missing_symbols,
            "benchmark_symbol_status": benchmark_symbol_status,
            "capital_scale": 0.0,
            "exposure_multiplier": 0.0,
            "max_new_positions": 0,
        })
        watchlist_result["market_regime"] = "UNKNOWN"
        watchlist_result["allow_new_buy"] = False
        watchlist_result["allow_add_to_existing"] = False
        watchlist_result["force_entry_block"] = True
        validation["trade_block_reason"] = "BENCHMARK_DAILY_DATA_UNAVAILABLE"
    else:
        market_state_fields.update({
            "benchmark_data_quality": benchmark_gate.get("benchmark_data_quality"),
            "benchmark_missing_symbols": benchmark_missing_symbols,
            "benchmark_symbol_status": benchmark_symbol_status,
        })
    if open_position_daily_failed:
        market_state_fields["daily_data_status"] = "DEGRADED_POSITION_DAILY_DATA"
    if du_status == "ERROR" or cp_status == "ERROR":
        provisional_status = "ERROR"
    elif benchmark_daily_failed or open_position_daily_failed or du_warn or cp_warn or daily_sync_summary.get("sync_failed_count", 0):
        provisional_status = "OK_WITH_WARNINGS"
    else:
        provisional_status = "OK"

    try:
        from trader.us.prep_contract import build_us_prep_contract, save_us_prep_contract, save_us_prep_summary
        contract = build_us_prep_contract(
            trade_date=trade_date,
            env=env,
            status=provisional_status,
            dynamic_universe_result=dynamic_universe_result,
            candidate_pool_result=candidate_pool_result,
            watchlist_result=watchlist_result,
            validation=validation,
            paths=paths,
            daily_sync_summary=daily_sync_summary,
        )
        # Bind artifact, locked rows and completed DB run to the same identity.
        contract["run_id"] = run_id
        contract["daily_sync_summary"] = daily_sync_summary
        contract["benchmark_data_quality"] = benchmark_gate.get("benchmark_data_quality")
        contract["benchmark_missing_symbols"] = benchmark_missing_symbols
        contract["benchmark_symbol_status"] = benchmark_symbol_status
        contract["benchmark_daily_failed"] = benchmark_daily_failed
        if benchmark_daily_failed:
            contract["recoverable_contract"] = True
            if str(contract.get("trade_block_reason") or "") in {"", "force_entry_block"}:
                contract["trade_block_reason"] = "BENCHMARK_DAILY_DATA_UNAVAILABLE"

        final_status = contract.get("status", provisional_status)
        trade_can_proceed = int(contract.get("trade_can_proceed", 0) or 0)
        trade_block_reason = contract.get("trade_block_reason", "unknown")
        contract_ok = bool(contract.get("contract_ok", False))
        cluster_contract_ok = bool(contract.get("cluster_contract_ok", False))
        final30_complete = bool(contract.get("final30_complete", False))
        final30_trade_ready = bool(contract.get("final30_trade_ready", False))
        final30_empty = bool(contract.get("final30_empty", False))
        underfilled_final30 = bool(contract.get("underfilled_final30", False))
        underfilled_tier = contract.get("underfilled_tier")
        underfilled_capital_haircut = contract.get("underfilled_capital_haircut")
        effective_capital_scale = contract.get("effective_capital_scale")
        effective_max_new_positions = contract.get("effective_max_new_positions")
        score_nonzero_count = int(contract.get("score_nonzero_count", validation.get("score_nonzero_count", 0)) or 0)
        cap_violations = list(contract.get("cap_violations") or [])

        logger.info(
            "[US_PREP][PERMISSION] trade_can_proceed=%d entry_can_proceed=%d exit_can_proceed=%d close_can_proceed=%d reason=%s",
            trade_can_proceed,
            int(contract.get("entry_can_proceed", 0) or 0),
            int(contract.get("exit_can_proceed", 0) or 0),
            int(contract.get("close_can_proceed", 0) or 0),
            trade_block_reason,
        )

        logger.info(
            "[US_PREP][FINAL_STATUS] final=%s final30=%d score_nonzero=%d contract_ok=%d "
            "trade_can_proceed=%d trade_block_reason=%s underfilled_tier=%s "
            "effective_capital_scale=%s effective_max_new_positions=%s",
            final_status,
            wl_final30,
            score_nonzero_count,
            int(contract_ok),
            trade_can_proceed,
            trade_block_reason,
            underfilled_tier,
            effective_capital_scale,
            effective_max_new_positions,
        )

        contract_save = save_us_prep_contract(contract)
        if not contract_save["ok"]:
            logger.error("[US_PREP][ERROR] prep_contract save failed: %s", contract_save["errors"])
            finish_us_prep_run(run_id, status="ERROR", result={"stage": "contract_save", "errors": contract_save["errors"]})
            return {"status": "ERROR", "stage": "contract_save"}

        save_us_prep_summary(contract)
        logger.info("[US_PREP][CONTRACT_SAVED] paths=%d", len(contract_save["saved_paths"]))

    except Exception as exc:
        logger.error("[US_PREP][ERROR] prep_contract creation failed: %s", exc)
        finish_us_prep_run(run_id, status="ERROR", result=str(exc))
        return {"status": "ERROR", "stage": "prep_contract", "error": str(exc)}

    # ── 10. legacy locked watchlist 저장 (DB, backward compat) ───────────
    # 기존 DB 저장 로직도 유지해 AM/Afternoon tick runner가 DB에서도 읽을 수 있도록 한다
    try:
        legacy_entries = [
            {
                **row,
                "symbol": row.get("symbol"),
                "exchange": row.get("exchange", "NASDAQ"),
                "strategy": row.get("entry_style_selected", "dual_agent"),
                "score": row.get("score_final", 0.0),
                "score_final": row.get("score_final", 0.0),
                "final_score": row.get("score_final", 0.0),
                "scores": {"final": row.get("score_final", 0.0)},
                "reason_json": row.get("reason_json", {}),
                "meta": {
                    **(row.get("meta") or {}),
                    "run_id": run_id,
                    "rank_final30": row.get("rank_final30"),
                    "agent_a_score": row.get("agent_a_score"),
                    "agent_b_score": row.get("agent_b_score"),
                    "theme_cluster": row.get("theme_cluster"),
                    "rotation_regime": row.get("rotation_regime"),
                    "ma20": row.get("ma20"),
                    "ma50": row.get("ma50"),
                    "ma150": row.get("ma150"),
                    "ma200": row.get("ma200"),
                    "ma200_slope": row.get("ma200_slope"),
                    "rs_20d": row.get("rs_20d"),
                    "rs_60d": row.get("rs_60d"),
                    "rs_120d": row.get("rs_120d"),
                    "trend_score": row.get("trend_score"),
                    "daily_bar_count": row.get("daily_bar_count"),
                    "daily_metrics_as_of": row.get("daily_metrics_as_of"),
                    "daily_metrics_source": row.get("daily_metrics_source"),
                    "daily_history_quality": row.get("daily_history_quality"),
                    # Persist the original source proofs across the locked DB
                    # boundary; their absence never grants entry eligibility.
                    "entry_signal_evidence": {
                        "independent_entry_contract_v1": row.get("independent_entry_contract_v1"),
                        "pullback_pass": row.get("pullback_pass"),
                        "pullback_completed_close": row.get("pullback_completed_close"),
                        "momentum_pass": row.get("momentum_pass"),
                        "standalone_momentum_score": row.get("standalone_momentum_score"),
                        "breakout_pass": row.get("breakout_pass"),
                        "breakout_pivot_price": row.get("breakout_pivot_price"),
                        "vcp_pass": row.get("vcp_pass"),
                        "trend_template_pass": row.get("trend_template_pass"),
                        "pivot_price": row.get("pivot_price"),
                        "vcp_evidence_status": row.get("vcp_evidence_status"),
                        "vcp_evidence_as_of": row.get("daily_metrics_as_of"),
                    },
                },
            }
            for row in final30_scored
        ]
        save_result = clear_and_save_locked_us_watchlist(
            entries=legacy_entries,
            trade_date=trade_date,
            run_id=run_id,
            prep_status=final_status,
        )
        saved_count = int(save_result.get("saved_count", 0)) if isinstance(save_result, dict) else 0
        if saved_count != len(final30_scored):
            raise RuntimeError("locked watchlist persistence incomplete")
        logger.info("[US_PREP][LEGACY_WATCHLIST][SAVED] unique=%d", saved_count)
    except Exception as exc:
        logger.error("[US_PREP][ERROR] locked watchlist save failed type=%s", type(exc).__name__)
        finish_us_prep_run(run_id, status="ERROR", result={"stage": "locked_watchlist_save"})
        return {"status": "ERROR", "stage": "locked_watchlist_save", "trade_date": trade_date}

    # ── 11. finish run ────────────────────────────────────────────────────
    result_dict = dict(contract)
    result_dict.update({
        "status": final_status,
        "dynamic_universe_count": contract.get("dynamic_universe_count", du_count),
        "candidate_pool_count": contract.get("candidate_pool_count", cp_count),
        "top50_count": contract.get("top50_count", watchlist_result.get("top50_count", 0)),
        "final30_count": contract.get("final30_count", wl_final30),
        "final30_scored_count": contract.get("final30_scored_count", wl_final30),
        "strategy_funnel": watchlist_result.get("strategy_funnel", {}),
        "score_nonzero_count": contract.get("score_nonzero_count", score_nonzero_count),
        "contract_ok": contract_ok,
        "cluster_contract_ok": cluster_contract_ok,
        "final30_complete": final30_complete,
        "final30_trade_ready": final30_trade_ready,
        "final30_empty": final30_empty,
        "underfilled_final30": underfilled_final30,
        "underfilled_tier": underfilled_tier,
        "underfilled_capital_haircut": underfilled_capital_haircut,
        "effective_capital_scale": effective_capital_scale,
        "effective_max_new_positions": effective_max_new_positions,
        "trade_can_proceed": trade_can_proceed,
        "trade_block_reason": trade_block_reason,
        "watchlist_count": saved_count,
        "locked_count": saved_count,
        "rotation_regime": watchlist_result.get("rotation_regime"),
        "rotation_context": watchlist_result.get("rotation_context", {}),
        "final30_cluster_counts": watchlist_result.get("final30_cluster_counts", {}),
        "final30_ai_tech_ratio": watchlist_result.get("final30_ai_tech_ratio", 0.0),
        "portfolio_cluster_weights": watchlist_result.get("portfolio_cluster_weights", {}),
        "cap_violations": cap_violations,
        "final30_cluster_cap_clean": watchlist_result.get("final30_cluster_cap_clean", cluster_contract_ok),
        "blocked_by_cluster_cap": watchlist_result.get("blocked_by_cluster_cap", []),
        "selected_by_bucket_champion": watchlist_result.get("selected_by_bucket_champion", False),
        "fallback_fill_used": watchlist_result.get("fallback_fill_used", False),
        "fallback_fill_count": watchlist_result.get("fallback_fill_count", 0),
        "fallback_fill_cap_safe": watchlist_result.get("fallback_fill_cap_safe", True),
        "daily_sync_summary": daily_sync_summary,
        **market_state_fields,
    })
    # The account/epoch-scoped locked universe is part of PREP acceptance,
    # not an optional success-colored postscript. Only complete this DB run
    # after the canonical entry readback has validated the persisted lock.
    _strict_locked_prep = (
        env == "practice"
        and os.getenv("US_LOCKED_PREP_UNIVERSE_ENABLED", "0") == "1"
    )
    _prep_lock_verified = False
    result_dict["prep_lock_verification"] = (
        "NOT_REQUIRED" if not _strict_locked_prep else "NOT_VERIFIED"
    )

    if env == "practice" and not offline and not force_now:
        try:
            from trader.us.entry_timing.opening_observer import (
                publish_prep_collection_priority, start_prep_observer,
                locked_prep_entry_pairs, resolve_locked_scope,
            )
            scope = resolve_locked_scope(env=env)
            stats = publish_prep_collection_priority(env=env, scope=scope,
                trade_date=trade_date, rows=final30_scored, contract=contract)
            logger.info("[US_PREP][COLLECTION_PRIORITY] hot=%s warm=%s order_authorization=0",
                        stats["hot"], stats["warm"])
            if _strict_locked_prep:
                # Use the *actual canonical BUY reader*, not file existence or
                # the writer's own returned count, as the readback proof.
                readback = locked_prep_entry_pairs(
                    env=env, scope=scope, trade_date=trade_date,
                )
                expected = int(stats["hot"]) + int(stats["warm"])
                if len(readback) != expected:
                    raise ValueError("PREP_LOCK_READBACK_COUNT_MISMATCH")
                result_dict["prep_lock_verification"] = "VERIFIED"
                result_dict["prep_lock_symbol_count"] = len(readback)
                _prep_lock_verified = True
                logger.info("[US_PREP][LOCK_READBACK_VERIFIED] trade_date=%s hot=%d warm=%d symbols=%d",
                            trade_date, int(stats["hot"]), int(stats["warm"]), len(readback))
            if (not _strict_locked_prep or _prep_lock_verified) and (
                    os.getenv("US_OPENING_OBSERVER_ENABLED", "0") == "1"
                    and os.getenv("US_ENTRY_OPPORTUNITY_MODE", "SHADOW").upper() in {"SHADOW","ENFORCE"}):
                try:
                    child = start_prep_observer(
                        env=env, scope=scope, trade_date=trade_date,
                        rows=final30_scored,
                    )
                    if child is not None:
                        logger.info("[US_PREP][OPENING_OBSERVER_STARTED] pid=%s read_only=1", child.pid)
                except Exception as observer_exc:
                    # A collector process failure must not corrupt or
                    # invalidate the already verified immutable PREP lock.
                    # No fresh native 1m data means DATA_WAIT, not a buy.
                    logger.warning("[US_PREP][OPENING_OBSERVER_START_UNAVAILABLE] "
                                   "type=%s action=DATA_WAIT_KEEP_VERIFIED_LOCK",
                                   type(observer_exc).__name__)
            # P18 independent current-day fill *evidence* receiver.  PREP
            # spawns this read-only daemon before AM so a terminated session
            # cannot destroy already received KIS proof.  Duplicate launchers
            # are excluded by a per-account/epoch/day Linux process lock.
            # The sole PostgreSQL economic writer stays with Stage4.
            try:
                from trader.us.execution.independent_fill_collector import (
                    start_fill_evidence_collector,
                )
                receiver = start_fill_evidence_collector(
                    env=env, trade_date=trade_date,
                )
                if receiver is not None:
                    logger.info(
                        "[US_PREP][FILL_EVIDENCE_READER_START] pid=%s "
                        "order_writer=0 durable_inbox=1",
                        receiver.pid,
                    )
            except Exception as fill_reader_exc:
                logger.warning(
                    "[US_PREP][FILL_EVIDENCE_READER_UNAVAILABLE] type=%s "
                    "action=CONTINUE_PREP_KEEP_ORDER_FENCES",
                    type(fill_reader_exc).__name__,
                )
        except Exception as exc:
            logger.error("[US_PREP][COLLECTION_PRIORITY_UNAVAILABLE] type=%s", type(exc).__name__)
            if _strict_locked_prep:
                # Never report a successful PREP with an unreadable frozen
                # universe. Existing protective SELLs are independent.
                final_status = "ERROR"
                trade_can_proceed = 0
                trade_block_reason = "PREP_LOCK_READBACK_FAILED"
                result_dict.update(
                    status="ERROR", trade_can_proceed=0,
                    trade_block_reason=trade_block_reason,
                    effective_entry_can_proceed=0,
                    prep_lock_verified=False,
                    prep_lock_verification="FAILED",
                    prep_lock_error_type=type(exc).__name__,
                    prep_lock_symbol_count=None,
                )
                logger.error("[US_PREP][LOCK_READBACK_FAILED] trade_date=%s "
                             "type=%s action=BLOCK_STANDARD_NEW_BUY",
                             trade_date, type(exc).__name__)

    if not finish_us_prep_run(run_id=run_id, status=final_status, result=result_dict):
        return {"status": "ERROR", "stage": "prep_run_finish", "trade_date": trade_date}

    logger.info(
        "[US_PREP][FINISH] status=%s final30=%d score_nonzero=%d trade_can_proceed=%d",
        final_status, wl_final30, score_nonzero_count, trade_can_proceed,
    )

    # ── 12. prep_status.json 생성 ─────────────────────────────────────────
    # watchdog, trade-am, trade-afternoon이 prep 성공 여부를 파일로 판단할 수 있도록 저장
    try:
        from trader.us.runner_paths import get_us_prep_paths as _gpp
    except ImportError:
        _gpp = get_us_prep_paths
    try:
        _status_dir = Path(f"runtime/us/prep_status/{trade_date}")
        _status_dir.mkdir(parents=True, exist_ok=True)
        _status_file = _status_dir / "prep_status.json"
        _event_name = os.environ.get("GITHUB_EVENT_NAME", "")
        _workflow_name = os.environ.get("GITHUB_WORKFLOW", "US Trade Prep")
        blocked_statuses = {
            "ERROR",
            "FAILED_CLUSTER_CAP_CONTRACT",
            "FAILED_FINAL30_UNDERFILLED",
            "RISK_OFF_ENTRY_BLOCKED",
            "DEFENSE_CRASH_ENTRY_BLOCKED",
        }
        _status_ok = bool(
            trade_can_proceed == 1
            or (
                final_status in {"OK", "OK_WITH_WARNINGS", "OK_WITH_WARNINGS_CLUSTER_INCOMPLETE"}
                and final_status not in blocked_statuses
            )
        )
        prep_status_payload = {
            "market": "US",
            "as_of": trade_date,
            "trade_date": trade_date,
            **market_state_fields,
            **contract,
            "status": final_status,
            "status_ok": _status_ok,
            "contract_ok": contract_ok,
            "cluster_contract_ok": cluster_contract_ok,
            "final30_complete": final30_complete,
            "final30_trade_ready": final30_trade_ready,
            "final30_empty": final30_empty,
            "underfilled_final30": underfilled_final30,
            "underfilled_tier": underfilled_tier,
            "underfilled_capital_haircut": underfilled_capital_haircut,
            "effective_capital_scale": effective_capital_scale,
            "effective_max_new_positions": effective_max_new_positions,
            "trade_can_proceed": trade_can_proceed,
            "trade_block_reason": trade_block_reason,
            # A failed strict lock must never be mistaken for entry permission
            # from an earlier successful PREP contract snapshot.
            "entry_can_proceed": (
                0 if _strict_locked_prep and not _prep_lock_verified
                else int(contract.get("entry_can_proceed", 0) or 0)
            ),
            "prep_lock_verification": result_dict["prep_lock_verification"],
            "final30_rows": wl_final30,
            "watchlist_rows": saved_count,
            "score_nonzero_count": score_nonzero_count,
            "locked_count": saved_count,
            "run_id": run_id,
            "env": env,
            "event": _event_name,
            "workflow": _workflow_name,
            "daily_sync_summary": daily_sync_summary,
        }
        _save_json_file(_status_file, prep_status_payload)
        logger.info(
            "[US_PREP][PREP_STATUS_JSON][SAVED] path=%s status=%s trade_can_proceed=%s",
            _status_file, final_status, trade_can_proceed,
        )
    except Exception as exc:
        logger.warning("[US_PREP][WARN] prep_status.json save failed: %s", exc)

    result = dict(contract)
    result.update({
        "status": final_status,
        "run_id": run_id,
        "trade_date": trade_date,
        "watchlist_count": saved_count,
        "locked_count": saved_count,
        "trade_can_proceed": trade_can_proceed,
        "trade_block_reason": trade_block_reason,
        "entry_can_proceed": (
            0 if _strict_locked_prep and not _prep_lock_verified
            else int(contract.get("entry_can_proceed", 0) or 0)
        ),
        "prep_lock_verification": result_dict["prep_lock_verification"],
    })
    return result



def _prep_process_lock_path(*, trade_date: str, env: str) -> Path:
    """Account/Epoch-scoped process lock, not an order/market-data lock."""
    from trader.us.entry_timing.opening_observer import (
        priority_manifest_path, resolve_locked_scope,
    )
    scope = resolve_locked_scope(env=env)
    return priority_manifest_path(
        env=env, scope=scope, trade_date=trade_date,
    ).with_suffix(".prep-run.lock")



def _prep_exit_code(result: dict) -> int:
    """Return process exit code for a prep result using contract-authoritative gate."""
    if int(result.get("trade_can_proceed", 0) or 0) == 1:
        return 0
    if result.get("status") in {"OK", "OK_WITH_WARNINGS"}:
        return 0
    return 1


def main() -> None:
    from trader.us.utils.logging_utils import setup_us_logging
    setup_us_logging()
    parser = argparse.ArgumentParser(description="US Dual-Agent Prep Runner")
    parser.add_argument("--env", default="practice")
    parser.add_argument("--offline", action="store_true")
    parser.add_argument("--dry-run", dest="dry_run", action="store_true")
    parser.add_argument("--force-now", dest="force_now", default=None)
    args = parser.parse_args()

    result = run_prep(env=args.env, offline=args.offline, force_now=args.force_now)

    allow_empty_offline = int(os.getenv("US_PREP_ALLOW_EMPTY_WATCHLIST_OFFLINE", "0")) != 0
    if args.offline:
        offline_allowed_statuses = {"OK", "OK_WITH_WARNINGS", "RISK_OFF_ENTRY_BLOCKED", "DEFENSE_CRASH_ENTRY_BLOCKED"}
        if allow_empty_offline:
            offline_allowed_statuses.add("ERROR")
        if result["status"] in offline_allowed_statuses:
            logger.info("[US_PREP][OFFLINE_EXIT] status=%s allowed", result["status"])
            sys.exit(0)

    sys.exit(_prep_exit_code(result))


if __name__ == "__main__":
    main()
