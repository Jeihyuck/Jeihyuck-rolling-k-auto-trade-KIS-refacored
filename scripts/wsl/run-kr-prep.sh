#!/usr/bin/env bash
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "$(readlink -f "${BASH_SOURCE[0]}")")" && pwd -P)"
source "$SCRIPT_DIR/init-session-log.sh"
nullim_init_session_log KR prep "prep" "${BASH_SOURCE[0]}"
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
export WSL_RUN_SESSION="prep"
export PB1_SESSION="prep"
source scripts/wsl/deploy-preflight.sh
deploy_preflight
if [[ "${NULLIM_PREFLIGHT_ONLY:-0}" == "1" ]]; then exit 0; fi
export KR_PB1_VOL_MAX="${KR_PB1_VOL_MAX:-1.25}"
export KR_PB1_VOLU_MAX="${KR_PB1_VOLU_MAX:-1.25}"
export KR_PB1_VOLU_MAX_INTRADAY="${KR_PB1_VOLU_MAX_INTRADAY:-1.25}"
export PB1_VOL_MAX="${PB1_VOL_MAX:-$KR_PB1_VOL_MAX}"
export PB1_VOLU_MAX="${PB1_VOLU_MAX:-$KR_PB1_VOLU_MAX}"
export PB1_VOLU_MAX_INTRADAY="${PB1_VOLU_MAX_INTRADAY:-$KR_PB1_VOLU_MAX_INTRADAY}"
export KR_PREP_AUX_WATCHLIST_TIMEOUT_SEC="${KR_PREP_AUX_WATCHLIST_TIMEOUT_SEC:-20}"
export KR_PREP_AUX_REPORT_TIMEOUT_SEC="${KR_PREP_AUX_REPORT_TIMEOUT_SEC:-30}"
export KR_PREP_AUX_DEFAULT_TIMEOUT_SEC="${KR_PREP_AUX_DEFAULT_TIMEOUT_SEC:-20}"
REPO="$APP_DIR"
cd "$REPO"; mkdir -p runtime runtime/locks
export WSL_RUN_SOURCE="${WSL_RUN_SOURCE:-local-wsl}"
export WSL_RUN_MARKET="KR"
source scripts/wsl/kr-session-lock.sh
LOCK_FILE="runtime/locks/kr-prep.lock"
if [[ "${LOCK_DELEGATED:-0}" == "1" ]]; then
  echo "[KR_PREP][LOCK_DELEGATED] external caller owns duplicate prevention lock=${LOCK_FILE}"
else
  source scripts/wsl/session-lock.sh
  set +e
  nullim_session_lock_acquire "${LOCK_FILE}" KR "prep" "$NULLIM_TRADE_DATE" "$NULLIM_SESSION_LOG"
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
  # Immutable KR PREP requires an authenticated READ-ONLY broker balance.
  # AUTO disables KIS HTTP under STRATEGY_MODE=PREP; explicitly allow data
  # only for this practice PREP while DISABLE_LIVE_TRADING=1/DRY_RUN=1 remains.
  export KR_LOCKED_PREP_UNIVERSE_ENABLED="${KR_LOCKED_PREP_UNIVERSE_ENABLED:-1}"
  export KR_PREP_COLLECTION_PRIORITY_ENABLED=1
  if [[ "$KR_LOCKED_PREP_UNIVERSE_ENABLED" == "1" && "${KIS_HTTP_ENABLED:-AUTO}" == "AUTO" ]]; then
    export KIS_HTTP_ENABLED=1
  fi
  export PAPER_MAX_CAPITAL_KRW=100000000
  export EXPECTED_PRACTICE_CAPITAL_KRW=100000000
  echo "[KR_CAPITAL][FINAL] expected=100000000 cap=100000000 session=${WSL_RUN_SESSION:-unknown}"
fi
export KR_ARTIFACT_STRICT="${KR_ARTIFACT_STRICT:-1}"
export KR_BLOCK_LEGACY_ARTIFACT="${KR_BLOCK_LEGACY_ARTIFACT:-1}"
export KR_QUARANTINE_STALE_ARTIFACT="${KR_QUARANTINE_STALE_ARTIFACT:-1}"
export KR_REQUIRE_CANONICAL_PREP_CONTRACT="${KR_REQUIRE_CANONICAL_PREP_CONTRACT:-1}"
export DB_LOCK_TIMEOUT_MS="${DB_LOCK_TIMEOUT_MS:-5000}"
export DB_STATEMENT_TIMEOUT_MS="${DB_STATEMENT_TIMEOUT_MS:-15000}"
export DB_IDLE_IN_TX_SESSION_TIMEOUT_MS="${DB_IDLE_IN_TX_SESSION_TIMEOUT_MS:-15000}"
export KIS_BALANCE_TIMEOUT_SEC="${KIS_BALANCE_TIMEOUT_SEC:-5}"
export KIS_BALANCE_MAX_RETRIES="${KIS_BALANCE_MAX_RETRIES:-2}"
export KIS_BALANCE_BREAKER_COOLDOWN_SEC="${KIS_BALANCE_BREAKER_COOLDOWN_SEC:-30}"
export KR_BALANCE_CACHE_MAX_AGE_SEC="${KR_BALANCE_CACHE_MAX_AGE_SEC:-180}"
export KR_ALLOW_BALANCE_CACHE_FOR_ENTRY="${KR_ALLOW_BALANCE_CACHE_FOR_ENTRY:-0}"
export KR_ALLOW_BALANCE_CACHE_FOR_EXIT="${KR_ALLOW_BALANCE_CACHE_FOR_EXIT:-1}"
export KR_ALLOW_BALANCE_CACHE_FOR_CLOSE="${KR_ALLOW_BALANCE_CACHE_FOR_CLOSE:-1}"

export PB1_SESSION=prep WSL_RUN_SESSION=prep STRATEGY_MODE=PREP DRY_RUN=1 DISABLE_LIVE_TRADING=1 LIVE_TRADING_ENABLED=0
TODAY_KST="$(TZ=Asia/Seoul date +%F)"
LOG_DIR="runtime/logs/kr/${TODAY_KST}"
mkdir -p "$LOG_DIR"
LOG_FILE="$NULLIM_SESSION_LOG"
LATEST_LINK="runtime/logs/kr/wsl-kr-prep.latest.log"
ln -sfn "$(realpath --relative-to="$(dirname "$LATEST_LINK")" "$NULLIM_SESSION_LOG")" "$LATEST_LINK"
{
NOW_HM="${NOW_HM:-$(TZ=Asia/Seoul date +%H:%M)}"
if [[ "$NOW_HM" < "06:30" || "$NOW_HM" > "08:50" ]]; then
  echo "[KR_PREP][SCHEDULE_GUARD][SHELL] now=$NOW_HM allowed=0 reason=OUTSIDE_PREP_WINDOW window=06:30-08:50"
  if [[ "${ALLOW_KR_PREP_OUTSIDE_WINDOW:-0}" != "1" ]]; then
    echo "[KR_PREP][BLOCKED] reason=OUTSIDE_PREP_WINDOW action=shell_block_no_python"
    exit 2
  fi
  echo "[KR_PREP][SCHEDULE_GUARD][SHELL] now=$NOW_HM allowed=1 reason=OUTSIDE_PREP_WINDOW_ALLOWED window=06:30-08:50"
else
  echo "[KR_PREP][SCHEDULE_GUARD][SHELL] now=$NOW_HM allowed=1 reason=PREP_WINDOW_OK window=06:30-08:50"
fi

  echo "[KR_PREP][START] ts=$(date -Is) env=$STRATEGY_ENV kis_env=$KIS_ENV session=$PB1_SESSION"
  KR_PREP_TIMEOUT_SEC="${KR_PREP_TIMEOUT_SEC:-10800}"
  echo "[KR_PREP][EFFECTIVE_ENV] timeout_sec=${KR_PREP_TIMEOUT_SEC} allow_outside_window=${ALLOW_KR_PREP_OUTSIDE_WINDOW:-0} artifact_strict=${KR_ARTIFACT_STRICT:-1} require_contract=${KR_REQUIRE_CANONICAL_PREP_CONTRACT:-1}"
  set +e
  (
    # The parent shell keeps the session lock. Close the lock fd before exec'ing
    # timeout/python so a hung child cannot keep runtime/locks/kr-prep.lock busy
    # after the wrapper exits or is killed.
    exec 9>&-
    timeout --kill-after=60s "${KR_PREP_TIMEOUT_SEC}" \
      python -m trader.kr.runner.trade_session_runner --session prep --env "$STRATEGY_ENV"
  )
  rc=$?
  set -e
  if [[ "$rc" -eq 124 || "$rc" -eq 137 ]]; then
    LAST_STAGE_FILE="runtime/state/kr/prep_last_stage.json"
    LAST_STAGE=""; LAST_STAGE_TS=""; LAST_STAGE_ASOF=""; LAST_STAGE_ROWS=""; LAST_STAGE_PID=""; LAST_STAGE_ELAPSED=""; CORE_DONE="0"; ARTIFACT_SAVED="0"
    if [[ -f "$LAST_STAGE_FILE" ]]; then
      LAST_STAGE=$(python -c 'import json,sys; p=sys.argv[1]; d=json.load(open(p,encoding="utf-8")); print(d.get("stage", ""))' "$LAST_STAGE_FILE" 2>/dev/null || true)
      LAST_STAGE_TS=$(python -c 'import json,sys; p=sys.argv[1]; d=json.load(open(p,encoding="utf-8")); print(d.get("updated_at", ""))' "$LAST_STAGE_FILE" 2>/dev/null || true)
      LAST_STAGE_ASOF=$(python -c 'import json,sys; p=sys.argv[1]; d=json.load(open(p,encoding="utf-8")); print(d.get("expected_as_of", ""))' "$LAST_STAGE_FILE" 2>/dev/null || true)
      LAST_STAGE_ROWS=$(python -c 'import json,sys; p=sys.argv[1]; d=json.load(open(p,encoding="utf-8")); print(d.get("final30_rows", ""))' "$LAST_STAGE_FILE" 2>/dev/null || true)
      LAST_STAGE_PID=$(python -c 'import json,sys; p=sys.argv[1]; d=json.load(open(p,encoding="utf-8")); print(d.get("pid", ""))' "$LAST_STAGE_FILE" 2>/dev/null || true)
      LAST_STAGE_ELAPSED=$(python -c 'import json,sys; p=sys.argv[1]; d=json.load(open(p,encoding="utf-8")); print(d.get("elapsed_sec_from_start", ""))' "$LAST_STAGE_FILE" 2>/dev/null || true)
      [[ "$LAST_STAGE" == "core_done" ]] && CORE_DONE="1" || true
      [[ "$LAST_STAGE" == "core_artifact_write_saved" || "$LAST_STAGE" == "core_artifact_files_verify_done" || "$LAST_STAGE" == "core_done" ]] && ARTIFACT_SAVED="1" || true
    fi
    PREP_DONE_EXISTS=0; LATEST_CONTRACT_EXISTS=0; RUNTIME_CONTRACT_EXISTS=0
    [[ -f "runtime/kr/watchlist/${TODAY_KST}/prep_done.json" ]] && PREP_DONE_EXISTS=1 || true
    [[ -f "signals/kr/latest_prep_contract.json" ]] && LATEST_CONTRACT_EXISTS=1 || true
    [[ -f "runtime/kr/watchlist/${TODAY_KST}/prep_contract.json" ]] && RUNTIME_CONTRACT_EXISTS=1 || true
    echo "[KR_PREP][TIMEOUT] timeout_sec=${KR_PREP_TIMEOUT_SEC} last_stage=${LAST_STAGE} last_stage_ts=${LAST_STAGE_TS} expected_as_of=${LAST_STAGE_ASOF} final30_rows=${LAST_STAGE_ROWS} pid=${LAST_STAGE_PID} elapsed_sec=${LAST_STAGE_ELAPSED} core_done=${CORE_DONE} artifact_saved=${ARTIFACT_SAVED} prep_done_exists=${PREP_DONE_EXISTS} latest_contract_exists=${LATEST_CONTRACT_EXISTS}"
    echo "[KR_PREP][TIMEOUT][ARTIFACT_STATE] runtime_contract=${RUNTIME_CONTRACT_EXISTS} latest_contract=${LATEST_CONTRACT_EXISTS} prep_done=${PREP_DONE_EXISTS} db_final30_hint=${LAST_STAGE_ROWS}"
  fi
  echo "[KR_PREP][EXIT] ts=$(date -Is) exit_code=$rc"
  # Observed 11/03 PREP exit_code=0 but session-manifest stayed RUNNING.
  # Do not depend on an inherited EXIT trap surviving the full PREP wrapper.
  # The shared finalizer is idempotent; retain the trading child exit code.
  set +e
  nullim_finish_session_log "$rc"
  set -e
  exit "$rc"
} >> "$LOG_FILE" 2>&1
