#!/usr/bin/env bash
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "$(readlink -f "${BASH_SOURCE[0]}")")" && pwd -P)"
source "$SCRIPT_DIR/init-session-log.sh"
source "$SCRIPT_DIR/kr-close-failure-classifier.sh"
nullim_init_session_log KR close "close" "${BASH_SOURCE[0]}"
# The KR calendar is advisory only; Windows Task Scheduler owns execution timing.
set +e
nullim_require_trading_day kr "$NULLIM_TRADE_DATE"
trading_day_rc=$?
set -e
if [[ "$trading_day_rc" != 0 ]]; then
  echo "[KR_SESSION][CALENDAR_WARN] rc=$trading_day_rc action=continue"
fi
unset NULLIM_SESSION_FINAL_STATUS NULLIM_SESSION_FINAL_REASON
source "$SCRIPT_DIR/nullim-repo-root.sh"
nullim_resolve_repo_root "${BASH_SOURCE[0]}"
APP_DIR="$NULLIM_RESOLVED_REPO_ROOT"
cd "$APP_DIR"
NULLIM_WRAPPER="${BASH_SOURCE[0]}"
export WSL_RUN_MARKET="KR"
export MARKET="KR"
export WSL_RUN_SESSION="close"
export PB1_SESSION="close"
source scripts/wsl/deploy-preflight.sh
deploy_preflight
if [[ "${NULLIM_PREFLIGHT_ONLY:-0}" == "1" ]]; then exit 0; fi
REPO="$APP_DIR"
cd "$REPO"; mkdir -p runtime runtime/locks
export WSL_RUN_SOURCE="${WSL_RUN_SOURCE:-local-wsl}"
export WSL_RUN_MARKET="KR"
source scripts/wsl/kr-session-lock.sh
lock_file="runtime/locks/kr-close.lock"
if [[ "${LOCK_DELEGATED:-0}" == "1" ]]; then
  echo "[KR_CLOSE][LOCK_DELEGATED] external caller owns duplicate prevention lock=${lock_file}"
else
  source scripts/wsl/session-lock.sh
  set +e
  nullim_session_lock_acquire "${lock_file}" KR "close" "$NULLIM_TRADE_DATE" "$NULLIM_SESSION_LOG"
  lock_rc=$?
  set -e
  case "$lock_rc" in
    0) ;;
    75|76)
      export NULLIM_SESSION_FINAL_STATUS=SKIP_DUPLICATE NULLIM_SESSION_FINAL_REASON=SESSION_LOCK_HELD
      exit 0
      ;;
    *)
      echo "[LOCK][ACQUIRE][FAIL] rc=$lock_rc lock=${LOCK_FILE:-${lock_file:-unknown}}" >&2
      exit "$lock_rc"
      ;;
  esac
fi
if [[ -f .env ]]; then set -a; source .env; set +a; fi
nullim_reassert_repo_root "${BASH_SOURCE[0]}"
APP_DIR="$NULLIM_RESOLVED_REPO_ROOT"
cd "$APP_DIR"
if [[ -f .venv/bin/activate ]]; then source .venv/bin/activate; fi
export TZ=Asia/Seoul
export PYTHONUNBUFFERED=1
export MARKET=KR
export REGION=KR
export TRADING_REGION=KR
export EXCHANGE=KRX
export PB1_MARKET_SCOPE=KRX
export STRATEGY_ENV="${STRATEGY_ENV:-practice}"
export KIS_ENV="${KIS_ENV:-practice}"
# KIS practice capital is explicitly 100m KRW. .env is loaded again after
# deploy preflight; reassert the KR-only contract here so stale 50m .env
# values cannot override preflight. Real account capital remains unchanged.
if [[ "$STRATEGY_ENV" == "practice" && "$KIS_ENV" == "practice" ]]; then
  export PAPER_MAX_CAPITAL_KRW=100000000
  export EXPECTED_PRACTICE_CAPITAL_KRW=100000000
  # 2026-11-11 explicit user-approved KR PB1 profit activation.
  # .env is loaded above: override stale SHADOW/LEGACY only for KIS practice.
  # Real account remains governed by its existing LEGACY policy, unchanged.
  export KR_SWING_US_PROFIT_MODE=ACTIVE_PRACTICE
  export KR_SAMSUNG_EA_AMENDMENT_ENABLED=1
  echo "[KR_PROFIT_PARITY][EFFECTIVE] mode=${KR_SWING_US_PROFIT_MODE} samsung_ea_amendment=${KR_SAMSUNG_EA_AMENDMENT_ENABLED} env=practice"
  echo "[KR_CAPITAL][FINAL] expected=100000000 cap=100000000 session=${WSL_RUN_SESSION:-unknown}"
fi
export KR_ARTIFACT_STRICT="${KR_ARTIFACT_STRICT:-1}"
export KR_BLOCK_LEGACY_ARTIFACT="${KR_BLOCK_LEGACY_ARTIFACT:-1}"
export KR_QUARANTINE_STALE_ARTIFACT="${KR_QUARANTINE_STALE_ARTIFACT:-1}"
export KR_REQUIRE_CANONICAL_PREP_CONTRACT="${KR_REQUIRE_CANONICAL_PREP_CONTRACT:-1}"
export DB_LOCK_TIMEOUT_MS="${DB_LOCK_TIMEOUT_MS:-5000}"
export DB_STATEMENT_TIMEOUT_MS="${DB_STATEMENT_TIMEOUT_MS:-15000}"
export DB_IDLE_IN_TX_SESSION_TIMEOUT_MS="${DB_IDLE_IN_TX_SESSION_TIMEOUT_MS:-15000}"
# Keep the close runner on the same dedicated PB1 lock policy as AM/afternoon.
export DB_LOCK_CONN_LOCK_TIMEOUT_MS="${DB_LOCK_CONN_LOCK_TIMEOUT_MS:-5000}"
export DB_LOCK_CONN_STATEMENT_TIMEOUT_MS="${DB_LOCK_CONN_STATEMENT_TIMEOUT_MS:-15000}"
export DB_LOCK_CONN_IDLE_IN_TX_SESSION_TIMEOUT_MS="${DB_LOCK_CONN_IDLE_IN_TX_SESSION_TIMEOUT_MS:-30000}"
# PB1 holds its xact lock while persistence uses separate connections, so the
# general 30s idle timeout must never release this dedicated lock owner.
export DB_XACT_LOCK_IDLE_IN_TX_SESSION_TIMEOUT_MS="${DB_XACT_LOCK_IDLE_IN_TX_SESSION_TIMEOUT_MS:-0}"
export KR_LOCK_STALE_XACT_SEC="${KR_LOCK_STALE_XACT_SEC:-300}"
export KR_LOCK_TERMINATE_STALE_HOLDER="${KR_LOCK_TERMINATE_STALE_HOLDER:-0}"
export PB1_LOCK_LOG_OWNER_ON_FAIL="${PB1_LOCK_LOG_OWNER_ON_FAIL:-1}"
export LOCK_ACQUIRE_RETRIES="${LOCK_ACQUIRE_RETRIES:-3}"
export LOCK_ACQUIRE_SLEEP_SEC="${LOCK_ACQUIRE_SLEEP_SEC:-0.5}"
export PB1_FINAL30_STRATEGY_KEY="${PB1_FINAL30_STRATEGY_KEY:-pb1_watchlist_final_scored}"
export PB1_UNIVERSE_STRATEGY_KEY="${PB1_UNIVERSE_STRATEGY_KEY:-best_k_meta}"
export PB1_CANDIDATE_POOL_STRATEGY_KEY="${PB1_CANDIDATE_POOL_STRATEGY_KEY:-pb1_candidate_pool}"
export KR_INJECT_CANONICAL_FINAL30="${KR_INJECT_CANONICAL_FINAL30:-1}"
export KIS_BALANCE_SNAPSHOT_TTL_SEC="${KIS_BALANCE_SNAPSHOT_TTL_SEC:-180}"
export KIS_BALANCE_TIMEOUT_SEC="${KIS_BALANCE_TIMEOUT_SEC:-5}"
export KIS_BALANCE_MAX_RETRIES="${KIS_BALANCE_MAX_RETRIES:-2}"
export KIS_BALANCE_BREAKER_COOLDOWN_SEC="${KIS_BALANCE_BREAKER_COOLDOWN_SEC:-30}"
export KR_BALANCE_CACHE_MAX_AGE_SEC="${KR_BALANCE_CACHE_MAX_AGE_SEC:-180}"
export KR_ALLOW_BALANCE_CACHE_FOR_ENTRY="${KR_ALLOW_BALANCE_CACHE_FOR_ENTRY:-0}"
export KR_ALLOW_BALANCE_CACHE_FOR_EXIT="${KR_ALLOW_BALANCE_CACHE_FOR_EXIT:-1}"
export KR_ALLOW_BALANCE_CACHE_FOR_CLOSE="${KR_ALLOW_BALANCE_CACHE_FOR_CLOSE:-1}"

export PB1_SESSION=close WSL_RUN_SESSION=close STRATEGY_MODE=LIVE DRY_RUN=0 DISABLE_LIVE_TRADING=0 LIVE_TRADING_ENABLED=1 KR_LIVE_TRADING_ENABLED=1 KR_ORDER_ARMED=1
export FORCE_PB1_PHASE=exit
export FORCE_MARKET_WINDOW=close
export PB1_ENTRY_ENABLED=0
export PB1_EXIT_ENABLED=1
export PB1_CLOSE_ENABLED=1
export PB1_CLOSE_LIQUIDATION_ENABLED="${PB1_CLOSE_LIQUIDATION_ENABLED:-0}"
export KR_CLOSE_SESSION=1
TODAY_KST="$(TZ=Asia/Seoul date +%F)"
LOG_DIR="runtime/logs/kr/${TODAY_KST}"
mkdir -p "$LOG_DIR"
LOG_FILE="$NULLIM_SESSION_LOG"
LATEST_LINK="runtime/logs/kr/wsl-kr-close.latest.log"
ln -sfn "$(realpath --relative-to="$(dirname "$LATEST_LINK")" "$NULLIM_SESSION_LOG")" "$LATEST_LINK"
{
  echo "[KR_CLOSE][START] ts=$(date -Is) env=$STRATEGY_ENV kis_env=$KIS_ENV session=$PB1_SESSION"
  KR_CLOSE_SESSION_TIMEOUT_SEC="${KR_CLOSE_SESSION_TIMEOUT_SEC:-1800}"
  echo "[KR_CLOSE][EFFECTIVE_ENV] timeout_sec=${KR_CLOSE_SESSION_TIMEOUT_SEC}"
  if [[ "$STRATEGY_ENV" == "practice" && "$KIS_ENV" == "practice" ]]; then
    source scripts/wsl/kr-shared-http-budget-activation.sh
    kr_shared_http_budget_defaults
    echo "[KR_CLOSE][SHARED_HTTP][EFFECTIVE] enabled=${KR_SHARED_HTTP_BUDGET_ENABLED} configured_rps=${KR_SHARED_HTTP_RPS_PRACTICE} broker_quota_certified=0"
  fi
  set +e
  timeout --verbose --kill-after=30s "${KR_CLOSE_SESSION_TIMEOUT_SEC}" python -m trader.kr.runner.trade_session_runner --session close --env "$STRATEGY_ENV"
  rc=$?
  set -e
  if [[ "$rc" -eq 124 || "$rc" -eq 137 ]]; then
    LAST_STAGE_FILE="runtime/state/kr/session_last_stage_close.json"
    LAST_STAGE=""
    if [[ -f "$LAST_STAGE_FILE" ]]; then LAST_STAGE=$(python -c 'import json,sys; print(json.load(open(sys.argv[1],encoding="utf-8")).get("stage", ""))' "$LAST_STAGE_FILE" 2>/dev/null || true); fi
    if [[ "$rc" -eq 124 ]]; then
      export NULLIM_SESSION_FINAL_STATUS=TIMEOUT NULLIM_SESSION_FINAL_REASON=SESSION_TIMEOUT
      reason=SESSION_TIMEOUT
      echo "[KR_CLOSE][TIMEOUT] timeout_sec=${KR_CLOSE_SESSION_TIMEOUT_SEC} last_stage=${LAST_STAGE}"
    else
      export NULLIM_SESSION_FINAL_STATUS=FAILED NULLIM_SESSION_FINAL_REASON=SESSION_KILLED_UNVERIFIED
      reason=SESSION_KILLED_UNVERIFIED
      diag_dir="runtime/diagnostics/kr-exit137-${TODAY_KST}-close-$(date +%s)-${BASHPID}"
      if timeout --kill-after=2s 15s bash "$SCRIPT_DIR/collect-kr-exit137-evidence.sh" "$diag_dir"; then
        echo "[KR_CLOSE][KILL_EVIDENCE][CAPTURED] path=$diag_dir child_rc=$rc"
      else
        echo "[KR_CLOSE][KILL_EVIDENCE][INCOMPLETE] path=$diag_dir child_rc=$rc"
      fi
    fi
    echo "[RUN_SUMMARY][RESULT] market=KR session=close status=FAIL reason=${reason} orders_intent=unknown orders_ack=unknown blocked=0"
  elif [[ "$rc" -ne 0 ]]; then
    HEALTH_DIR="runtime/health"
    mkdir -p "$HEALTH_DIR"
    recent_log="$(tail -n 300 "$LOG_FILE" 2>/dev/null || true)"
    original_rc="$rc"
    IFS=$'\t' read -r reason is_retryable_kis classified_rc classified_status < <(classify_kr_close_failure "$recent_log" "$original_rc")
    if [[ "$is_retryable_kis" -eq 1 ]]; then
      printf '{"status":"RETRYABLE_DEGRADED","completed":0,"retryable":1,"market":"KR","session":"close","date":"%s","reason":"%s","original_exit_code":%s,"exit_code":75,"ts":"%s"}\n' "${TODAY_KST}" "$reason" "$original_rc" "$(date -Is)" > "${HEALTH_DIR}/kr-close-${TODAY_KST}.json"
      echo "[SESSION][TERMINAL] status=RETRYABLE_DEGRADED completed=0 retryable=1 reason=${reason}"
      echo "[RUN_SUMMARY][RESULT] market=KR session=close status=RETRYABLE_DEGRADED reason=${reason} orders_intent=0 orders_ack=0 blocked=0"
      rc="$classified_rc"
    else
      reason="NON_KIS_RUNTIME_FAILURE"
      printf '{"status":"FAIL","completed":0,"retryable":0,"market":"KR","session":"close","date":"%s","reason":"%s","exit_code":%s,"ts":"%s"}\n' "${TODAY_KST}" "$reason" "$original_rc" "$(date -Is)" > "${HEALTH_DIR}/kr-close-${TODAY_KST}.json"
      echo "[SESSION][TERMINAL] status=FAIL completed=0 retryable=0 reason=${reason}"
      echo "[RUN_SUMMARY][RESULT] market=KR session=close status=FAIL reason=${reason} orders_intent=0 orders_ack=0 blocked=0"
      rc="$original_rc"
    fi
  fi
  # Run after the trading child terminates, even if CLOSE reported a nonzero\n  # pending-settlement status. Timeouts/killed children are excluded to avoid\n  # recovery racing a potentially incomplete trading shutdown.
  # Use a separately bounded, no-trade maintenance child; preserve the
  # trading session's exit code even if KIS history is unavailable.
  if [[ "$rc" -ne 124 && "$rc" -ne 137 && "$STRATEGY_ENV" == "practice" && "$KIS_ENV" == "practice" && "${KR_CROSS_DAY_SELL_AUTO_RECONCILE:-1}" == "1" ]]; then
    KR_CROSS_DAY_SELL_MAX_SECONDS="${KR_CROSS_DAY_SELL_MAX_SECONDS:-420}"
    if ! [[ "$KR_CROSS_DAY_SELL_MAX_SECONDS" =~ ^[0-9]+$ ]]; then
      KR_CROSS_DAY_SELL_MAX_SECONDS=420
    fi
    if (( KR_CROSS_DAY_SELL_MAX_SECONDS < 60 )); then KR_CROSS_DAY_SELL_MAX_SECONDS=60; fi
    if (( KR_CROSS_DAY_SELL_MAX_SECONDS > 900 )); then KR_CROSS_DAY_SELL_MAX_SECONDS=900; fi
    echo "[KR_CROSS_DAY_SELL][POST_CLOSE_START] timeout_sec=$KR_CROSS_DAY_SELL_MAX_SECONDS"
    set +e
    timeout --kill-after=15s "$(( KR_CROSS_DAY_SELL_MAX_SECONDS + 25 ))s" \
      env DISABLE_REAL_TRADING=1 NO_TRADE=1 \
      KR_CROSS_DAY_SELL_MAX_SECONDS="$KR_CROSS_DAY_SELL_MAX_SECONDS" \
      python -m scripts.kr_cross_day_sell_reconcile_close
    cross_date_rc=$?
    set -e
    echo "[KR_CROSS_DAY_SELL][POST_CLOSE_DONE] rc=$cross_date_rc"
    if [[ "$cross_date_rc" -ne 0 && "$rc" -eq 0 ]]; then
      # Trading child finished; independent historical settlement did not.
      # Keep scheduler exit code while reporting reconciler debt explicitly.
      export NULLIM_SESSION_FINAL_STATUS=OK_WITH_WARNINGS
      export NULLIM_SESSION_FINAL_REASON=HISTORICAL_SELL_RECONCILIATION_PENDING
      echo "[KR_CLOSE][SETTLEMENT_REPORT][DEGRADED] postclose_rc=$cross_date_rc action=PRESERVE_TRADE_RC_NO_SELL_RETRY"
    fi
  fi
  # One exact incident preview on the operating PC, not an order or repair.
  # Keep today's session pinned; this runs only when the new code is loaded.
  if [[ "$rc" -ne 124 && "$rc" -ne 137 && "$STRATEGY_ENV" == "practice" && "$KIS_ENV" == "practice" ]]; then
    echo "[KR_NANO_HISTORICAL_PREVIEW][POST_CLOSE_START] timeout_sec=180"
    set +e
    timeout --kill-after=10s 180s env KIS_ENV=practice STRATEGY_ENV=practice \
      PB1_SESSION=close WSL_RUN_SESSION=close WSL_RUN_MARKET=KR \
      NO_TRADE=1 DRY_RUN=1 DISABLE_REAL_TRADING=1 \
      KIS_CCLD_EXCG_ID_DVSN_CD=ALL KIS_CCLD_FAIL_OPEN=0 \
      DISABLE_LIVE_TRADING=1 LIVE_TRADING_ENABLED=0 KR_LIVE_TRADING_ENABLED=0 KR_ORDER_ARMED=0 ALLOW_REAL_ORDER=0 \
      python -m scripts.kr_nano_historical_preview_close
    nano_preview_rc=$?
    set -e
    echo "[KR_NANO_HISTORICAL_PREVIEW][POST_CLOSE_DONE] rc=$nano_preview_rc action=REPORT_ONLY_NO_ORDER_OR_DB_CHANGE"
  fi
  # HMM possible-submit evidence only; never authorizes recovery or retry.
  if [[ "$rc" -ne 124 && "$rc" -ne 137 && "$STRATEGY_ENV" == "practice" && "$KIS_ENV" == "practice" ]]; then
    echo "[KR_HMM_HISTORICAL_PREVIEW][POST_CLOSE_START] timeout_sec=180"
    set +e
    timeout --kill-after=10s 180s env KIS_ENV=practice STRATEGY_ENV=practice \
      PB1_SESSION=close WSL_RUN_SESSION=close WSL_RUN_MARKET=KR \
      NO_TRADE=1 DRY_RUN=1 DISABLE_REAL_TRADING=1 \
      KIS_CCLD_EXCG_ID_DVSN_CD=ALL KIS_CCLD_FAIL_OPEN=0 \
      DISABLE_LIVE_TRADING=1 LIVE_TRADING_ENABLED=0 KR_LIVE_TRADING_ENABLED=0 KR_ORDER_ARMED=0 ALLOW_REAL_ORDER=0 \
      python -m scripts.kr_hmm_historical_preview_close
    hmm_preview_rc=$?
    set -e
    echo "[KR_HMM_HISTORICAL_PREVIEW][POST_CLOSE_DONE] rc=$hmm_preview_rc action=REPORT_ONLY_NO_ORDER_OR_DB_CHANGE"
  fi
  # One bounded read-only contract audit after CLOSE; never retries or repairs
  # a historical KIS order and never changes the trading child's result.
  if [[ "${KR_CONTRACT_AUDIT_AFTER_CLOSE:-1}" == "1" && "$rc" -ne 124 && "$rc" -ne 137 ]]; then
    KR_CONTRACT_AUDIT_TIMEOUT_SEC="${KR_CONTRACT_AUDIT_TIMEOUT_SEC:-45}"
    if ! [[ "$KR_CONTRACT_AUDIT_TIMEOUT_SEC" =~ ^[0-9]+$ ]] || (( KR_CONTRACT_AUDIT_TIMEOUT_SEC < 5 || KR_CONTRACT_AUDIT_TIMEOUT_SEC > 90 )); then
      KR_CONTRACT_AUDIT_TIMEOUT_SEC=45
    fi
    audit_file="runtime/health/kr-contract-audit-${TODAY_KST}.json"
    mkdir -p runtime/health
    export KR_CONTRACT_AUDIT_RUN_ID="KR-CLOSE-$(date -u +%Y%m%dT%H%M%S%N)-$BASHPID"
    audit_marker="runtime/health/kr-contract-audit-run-${TODAY_KST}.json"
    printf '{"audit_run_id":"%s","trade_date_kst":"%s","status":"STARTED"}\n' "$KR_CONTRACT_AUDIT_RUN_ID" "$TODAY_KST" > "${audit_marker}.tmp.$BASHPID"
    mv -f -- "${audit_marker}.tmp.$BASHPID" "$audit_marker"
    # A retry must never email a prior success after today's timeout/crash.
    rm -f -- "$audit_file"
    echo "[KR_CONTRACT_AUDIT][AFTER_CLOSE_START] run_id=$KR_CONTRACT_AUDIT_RUN_ID timeout_sec=$KR_CONTRACT_AUDIT_TIMEOUT_SEC output=$audit_file"
    set +e
    timeout --kill-after=5s "${KR_CONTRACT_AUDIT_TIMEOUT_SEC}s" \
      env NO_TRADE=1 DRY_RUN=1 DISABLE_REAL_TRADING=1 \
      python -m scripts.kr_buy_sell_contract_audit --env "$STRATEGY_ENV" --output "$audit_file"
    audit_rc=$?
    set -e
    if [[ "$audit_rc" -eq 0 && ! -s "$audit_file" ]]; then audit_rc=2; fi
    if [[ "$audit_rc" -eq 0 ]]; then audit_marker_status="COMPLETED"; else audit_marker_status="FAILED"; fi
    printf '{"audit_run_id":"%s","trade_date_kst":"%s","status":"%s"}\n' "$KR_CONTRACT_AUDIT_RUN_ID" "$TODAY_KST" "$audit_marker_status" > "${audit_marker}.tmp.$BASHPID"
    mv -f -- "${audit_marker}.tmp.$BASHPID" "$audit_marker"
    echo "[KR_CONTRACT_AUDIT][AFTER_CLOSE_DONE] run_id=$KR_CONTRACT_AUDIT_RUN_ID rc=$audit_rc status=$audit_marker_status report=$audit_file"
    if [[ "$audit_rc" -ne 0 ]]; then
      # The child may have been SIGKILLed before emitting a JSON report.
      # Persist a fresh, explicit failed status using an atomic file replace.
      python - "$audit_file" "$KR_CONTRACT_AUDIT_RUN_ID" "$TODAY_KST" "$audit_rc" <<'PY_KR_CONTRACT_AUDIT_FAIL'
import json, os, sys
from datetime import datetime, timezone
from pathlib import Path
path = Path(sys.argv[1]); run_id, trade_date, rc = sys.argv[2:]
payload = {"version": "KR_BUY_SELL_READONLY_AUDIT_V2",
           "audit_run_id": run_id, "trade_date_kst": trade_date,
           "generated_utc": datetime.now(timezone.utc).isoformat(),
           "audit_status": "AUDIT_FAILED", "status": "AUDIT_FAILED",
           "child_exit_code": int(rc), "account": "REDACTED",
           "orders_submitted": 0, "recovery_applied": False}
tmp = path.with_name(path.name + ".tmp." + str(os.getpid()))
tmp.write_text(json.dumps(payload, ensure_ascii=False) + "\n", encoding="utf-8")
tmp.replace(path)
PY_KR_CONTRACT_AUDIT_FAIL
      echo "[KR_CONTRACT_AUDIT][REPORT_FAILURE] run_id=$KR_CONTRACT_AUDIT_RUN_ID audit_rc=$audit_rc trade_rc=$rc action=REPORT_ONLY_NO_ORDER"
      if [[ "$rc" -eq 0 ]]; then
        export NULLIM_SESSION_FINAL_STATUS=OK_WITH_WARNINGS
        export NULLIM_SESSION_FINAL_REASON=KR_CONTRACT_AUDIT_FAILED
      fi
    fi
  fi
  echo "[KR_CLOSE][EXIT] ts=$(date -Is) exit_code=$rc"
  exit $rc
} >> "$LOG_FILE" 2>&1
