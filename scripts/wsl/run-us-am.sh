#!/usr/bin/env bash
set -euo pipefail
# Set scope before any Python helper import; US jobs must never load KR providers.
export MARKET_SCOPE="us"
export TRADING_MARKET="us"
export DISABLE_KR_IMPORTS_IN_US="1"
SCRIPT_DIR="$(cd "$(dirname "$(readlink -f "${BASH_SOURCE[0]}")")" && pwd -P)"
source "$SCRIPT_DIR/init-session-log.sh"
nullim_init_session_log US am "am" "${BASH_SOURCE[0]}"
set +e
nullim_require_trading_day us "$NULLIM_TRADE_DATE"
trading_day_rc=$?
set -e
[[ "$trading_day_rc" == 10 ]] && exit 0
[[ "$trading_day_rc" == 0 ]] || exit "$trading_day_rc"
source "$SCRIPT_DIR/nullim-repo-root.sh"
nullim_resolve_repo_root "${BASH_SOURCE[0]}"
APP_DIR="$NULLIM_RESOLVED_REPO_ROOT"
cd "$APP_DIR"
NULLIM_WRAPPER="${BASH_SOURCE[0]}"
export WSL_RUN_MARKET="US"
export MARKET="US"
export WSL_RUN_SESSION="am"
export PB1_SESSION="am"
source scripts/wsl/deploy-preflight.sh
deploy_preflight
if [[ "${NULLIM_PREFLIGHT_ONLY:-0}" == "1" ]]; then exit 0; fi

cd "$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
mkdir -p runtime runtime/locks

if [[ -f .env ]]; then
  set -a
  source .env
  set +a
fi
nullim_reassert_repo_root "${BASH_SOURCE[0]}"
APP_DIR="$NULLIM_RESOLVED_REPO_ROOT"
cd "$APP_DIR"

# .env may carry Korean defaults; pin the process back to US before lock helpers run.
export MARKET_SCOPE="us"
export TRADING_MARKET="us"
export DISABLE_KR_IMPORTS_IN_US="1"

SESSION_NAME="am"
LOCK_FILE="runtime/locks/us-${SESSION_NAME}.lock"
LOG_FILE="$NULLIM_SESSION_LOG"
TRADE_DATE="${US_TRADE_DATE:-$(date -u +%F)}"
PYTHON_BIN="${PYTHON_BIN:-python}"
if [[ -x .venv/bin/python ]]; then PYTHON_BIN=.venv/bin/python; fi
LOCK_RESULT="$(${PYTHON_BIN} -m trader.us.session_lock --market us --session "${SESSION_NAME}" --trade-date "${TRADE_DATE}" --min-interval-sec 60 2>/dev/null)" || lock_rc=$?
lock_rc="${lock_rc:-0}"
if [[ "${lock_rc}" == "10" ]]; then
  export NULLIM_SESSION_FINAL_STATUS=SKIP_DUPLICATE NULLIM_SESSION_FINAL_REASON=SESSION_LOCK_HELD
  echo "[$(date -Is)] [US_SCHEDULER][DUPLICATE_BLOCKED] session=${SESSION_NAME} trade_date=${TRADE_DATE} result=${LOCK_RESULT}" >> "${LOG_FILE}"
  exit 0
elif [[ "${lock_rc}" != "0" ]]; then
  echo "[$(date -Is)] [US_SCHEDULER][LOCK_HELPER_WARN] session=${SESSION_NAME} trade_date=${TRADE_DATE} rc=${lock_rc}" >> "${LOG_FILE}"
fi
if [[ "${LOCK_RESULT}" == *'"reason": "stale_lock_removed"'* ]]; then
  stale_pid="$(printf '%s' "${LOCK_RESULT}" | sed -n 's/.*"stale_pid": \([0-9][0-9]*\).*/\1/p')"
  echo "[$(date -Is)] [US_SCHEDULER][STALE_LOCK_REMOVED] session=${SESSION_NAME} trade_date=${TRADE_DATE} path=runtime/locks/us-${SESSION_NAME}-${TRADE_DATE}.json pid=${stale_pid:-0}" >> "${LOG_FILE}"
fi
source scripts/wsl/session-lock.sh
set +e
nullim_session_lock_acquire "$LOCK_FILE" US "$SESSION_NAME" "$NULLIM_TRADE_DATE" "$LOG_FILE"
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
cleanup() {
  exit_code=$?
  trap - EXIT INT TERM
  nullim_finish_session_log "$exit_code" || true
  exit "$exit_code"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

if [[ "${US_LOCK_ONLY:-0}" == "1" ]]; then
  echo "[$(date -Is)] [US_WSL_LOCK][LOCK_ONLY_DONE] session=${SESSION_NAME} lock=${LOCK_FILE}" >> "$LOG_FILE"
  exit 0
fi

export STRATEGY_ENV="${STRATEGY_ENV:-practice}"
export KIS_ENV="${KIS_ENV:-practice}"
export MARKET="US"
export EXCHANGE="US"
export PB1_MARKET_SCOPE="US"
export WSL_RUN_SOURCE="local-wsl"
export US_RUN_SOURCE="${US_RUN_SOURCE:-WINDOWS_SCHEDULE}"
export WSL_RUN_MARKET="US"
export WSL_RUN_SESSION="am"

export TRADING_REGION="${TRADING_REGION:-US}"
export US_AGENT_ENABLED="${US_AGENT_ENABLED:-1}"
export US_PAPER_TRADING_ENABLED="${US_PAPER_TRADING_ENABLED:-1}"
export LIVE_TRADING_ENABLED="${LIVE_TRADING_ENABLED:-1}"
export US_LIVE_TRADING_ENABLED="${US_LIVE_TRADING_ENABLED:-1}"
export US_ORDER_ARMED="${US_ORDER_ARMED:-1}"
export DRY_RUN="${DRY_RUN:-0}"
export DISABLE_LIVE_TRADING="${DISABLE_LIVE_TRADING:-0}"
export DISABLE_REAL_TRADING="${DISABLE_REAL_TRADING:-0}"
export ALLOW_REAL_ORDER="${ALLOW_REAL_ORDER:-0}"
export US_STRATEGY_ENGINE="${US_STRATEGY_ENGINE:-pb1}"
export US_ENTRY_ENABLED="${US_ENTRY_ENABLED:-1}"
export US_OPENING_BUY_BLOCK_ENABLED="${US_OPENING_BUY_BLOCK_ENABLED:-1}"
export US_OPENING_BUY_BLOCK_MINUTES="${US_OPENING_BUY_BLOCK_MINUTES:-30}"
export US_MARKET_OPEN_ET="${US_MARKET_OPEN_ET:-09:30}"
export US_BUY_START_ET="${US_BUY_START_ET:-10:00}"
export US_EXIT_ENABLED="${US_EXIT_ENABLED:-1}"
export US_DEFAULT_ENTRY_BOOK="${US_DEFAULT_ENTRY_BOOK:-SWING_BOOK}"
export US_DEFAULT_ENTRY_HORIZON="${US_DEFAULT_ENTRY_HORIZON:-SWING_CARRY}"
export US_DEFAULT_EXIT_POLICY="${US_DEFAULT_EXIT_POLICY:-US_SWING_DEFAULT}"
export US_MAX_ORDER_USD="${US_MAX_ORDER_USD:-3500}"
export US_MAX_DAILY_NOTIONAL_USD="${US_MAX_DAILY_NOTIONAL_USD:-30000}"
export US_MAX_POSITIONS="${US_MAX_POSITIONS:-35}"
export US_TREAT_MAX_POSITIONS_AS_OK="${US_TREAT_MAX_POSITIONS_AS_OK:-1}"
export US_EARLY_BLOCK_ENTRY_WHEN_MAX_POSITIONS="${US_EARLY_BLOCK_ENTRY_WHEN_MAX_POSITIONS:-0}"
export US_SESSION_INTERVAL_SEC="${US_SESSION_INTERVAL_SEC:-300}"
export US_WATCHLIST_LOAD_TIMEOUT_SEC="${US_WATCHLIST_LOAD_TIMEOUT_SEC:-20}"
export US_ENTRY_EVAL_TIMEOUT_SEC="${US_ENTRY_EVAL_TIMEOUT_SEC:-120}"
# Preserve the historical default token for compatibility.  Only the complete
# legacy pair is migrated; if either value is a non-240 operator override,
# leave both effective values alone so trade_session_runner's max() respects it.
export US_TICK_TIMEOUT_SEC="${US_TICK_TIMEOUT_SEC:-240}"
export US_TICK_TIMEOUT_MIN_SEC="${US_TICK_TIMEOUT_MIN_SEC:-240}"
# Sep-30 live logs showed 209-237s of mandatory pre-entry work. The 240s
# watchdog left <70s execution-tail reserve on every post-open completed tick.
if [[ "${US_TICK_TIMEOUT_SEC}" == "240" && "${US_TICK_TIMEOUT_MIN_SEC}" == "240" ]]; then
  export US_TICK_TIMEOUT_SEC="360"
  export US_TICK_TIMEOUT_MIN_SEC="360"
fi

# US account capital / capital deployment
export US_PAPER_MAX_CAPITAL_KRW="${US_PAPER_MAX_CAPITAL_KRW:-300000000}"
export US_EXPECTED_PRACTICE_CAPITAL_KRW="${US_EXPECTED_PRACTICE_CAPITAL_KRW:-300000000}"
export US_BUDGET_FX_KRW_PER_USD="${US_BUDGET_FX_KRW_PER_USD:-1450}"
export US_TARGET_POSITION_WEIGHT="${US_TARGET_POSITION_WEIGHT:-0.025}"
export US_MAX_POSITION_WEIGHT="${US_MAX_POSITION_WEIGHT:-0.05}"
export US_TARGET_EXPOSURE_PCT="${US_TARGET_EXPOSURE_PCT:-0.70}"
export US_MAX_EXPOSURE_PCT="${US_MAX_EXPOSURE_PCT:-0.85}"
export US_MIN_CASH_BUFFER_PCT="${US_MIN_CASH_BUFFER_PCT:-0.15}"
export US_CAPITAL_DEPLOYMENT_MODE="${US_CAPITAL_DEPLOYMENT_MODE:-TARGET_WEIGHT_TOPUP}"
export US_ALLOW_ADD_TO_EXISTING="${US_ALLOW_ADD_TO_EXISTING:-1}"
export US_ALLOW_AVERAGING_DOWN="${US_ALLOW_AVERAGING_DOWN:-0}"
export US_ADD_MIN_PNL_PCT="${US_ADD_MIN_PNL_PCT:-0.02}"
export US_MAX_ADD_COUNT_PER_SYMBOL="${US_MAX_ADD_COUNT_PER_SYMBOL:-2}"
export US_FULL_POSITION_ALLOW_ADD_TO_EXISTING="${US_FULL_POSITION_ALLOW_ADD_TO_EXISTING:-1}"
export US_FULL_POSITION_BLOCK_NEW_SYMBOLS="${US_FULL_POSITION_BLOCK_NEW_SYMBOLS:-1}"

export DB_LOCK_TIMEOUT_MS="${DB_LOCK_TIMEOUT_MS:-5000}"
export DB_STATEMENT_TIMEOUT_MS="${DB_STATEMENT_TIMEOUT_MS:-15000}"
export DB_IDLE_IN_TX_SESSION_TIMEOUT_MS="${DB_IDLE_IN_TX_SESSION_TIMEOUT_MS:-15000}"
export KIS_BALANCE_SNAPSHOT_TTL_SEC="${KIS_BALANCE_SNAPSHOT_TTL_SEC:-180}"
export KIS_BALANCE_BREAKER_COOLDOWN_SEC="${KIS_BALANCE_BREAKER_COOLDOWN_SEC:-30}"
export KIS_BALANCE_MAX_RETRIES="${KIS_BALANCE_MAX_RETRIES:-2}"
export KIS_BALANCE_TIMEOUT_SEC="${KIS_BALANCE_TIMEOUT_SEC:-5}"

# Stage 1/2/3 KIS PRACTICE: feature switches default ON for order-capable
# canonical WSL sessions. Explicit operator OFF remains supported.
# These do not authorize trading; existing permission resolver still decides.
source scripts/wsl/us-stage123-paper-defaults.sh
# Practice: opening observer and real BUY timing gate ON by default;
# explicit operator override remains visible and protective SELL is unchanged.
source scripts/wsl/us-entry-timing-paper-defaults.sh
source scripts/wsl/us-swing-v3-paper-defaults.sh
# On practice WSL, a proven dead Stage4 writer can hand over to the existing
# legacy reconciler in EXIT_ONLY mode. Explicit 0 is an immediate rollback.
if [[ "${KIS_ENV:-}" == "practice" ]]; then
  export US_STAGE4_EXIT_ONLY_FALLBACK_ENABLED="${US_STAGE4_EXIT_ONLY_FALLBACK_ENABLED:-1}"
fi
if [[ "${US_STAGE123_PAPER_PROFILE}" == "ON" ]]; then
  if ! "${PYTHON_BIN}" scripts/us_stage123_paper_preflight.py >> "${LOG_FILE}" 2>&1; then
    export NULLIM_SESSION_FINAL_STATUS=FAILED_STAGE123_PREFLIGHT
    export NULLIM_SESSION_FINAL_REASON=ACCOUNT_RESERVATION_SCHEMA_OR_EPOCH_NOT_READY
    echo "[US_STAGE123][PREFLIGHT][BLOCK] session=${SESSION_NAME} reason=SCHEMA_OR_ACCOUNT_SCOPE_UNVERIFIED no_broker_submit=1" >> "${LOG_FILE}"
    exit 43
  fi
fi

# US regular session has no lunch halt; default AM monitoring continues
# through the 13:00 ET handoff. Explicit operator caps remain respected.
max_minutes="${US_AM_MAX_MINUTES:-210}"
interval_sec="${US_SESSION_INTERVAL_SEC:-300}"
run_mode="${US_RUN_MODE:-TRADE}"
# Windows Task Scheduler may retry a failed US session only inside its
# original NY exchange-time window. Never restart into the next session,
# after an early close, or with a mismatched trading date. The existing
# code-pin, broker authority, session lock and Stage4 fences remain active.
if [[ "${NULLIM_SCHEDULER_OWNER:-}" == "WINDOWS_TASK_SCHEDULER" \
      && "${run_mode^^}" == "TRADE" \
      && -z "${US_FORCE_NOW:-}" \
      && "${US_MAX_TICKS:-0}" == "0" \
      && "${US_OFFLINE:-0}" != "1" \
      && "${US_SIGNAL_ONLY:-0}" != "1" ]]; then
  restart_guard_rc=0
  bounded_minutes="$("${PYTHON_BIN}" -m trader.us.runner.session_restart_window \
      --session am --trade-date "$NULLIM_TRADE_DATE" \
      --configured-minutes "$max_minutes")" || restart_guard_rc=$?
  if [[ "$restart_guard_rc" == "10" ]]; then
    export NULLIM_SESSION_FINAL_STATUS=SKIP_SESSION_CUTOFF
    export NULLIM_SESSION_FINAL_REASON=US_ORIGINAL_SESSION_WINDOW_ENDED
    echo "[US_RESTART_GUARD][CUTOFF] session=am no_broker_submit=1" >> "$LOG_FILE"
    exit 0
  elif [[ "$restart_guard_rc" != "0" ]]; then
    export NULLIM_SESSION_FINAL_STATUS=FAILED_RESTART_GUARD
    export NULLIM_SESSION_FINAL_REASON=US_SESSION_WINDOW_UNVERIFIED
    echo "[US_RESTART_GUARD][BLOCK] session=am rc=$restart_guard_rc no_broker_submit=1" >> "$LOG_FILE"
    exit "$restart_guard_rc"
  fi
  max_minutes="$bounded_minutes"
  echo "[US_RESTART_GUARD][BOUNDED] session=am remaining_minutes=$max_minutes" >> "$LOG_FILE"
fi
cmd=("${PYTHON_BIN}" -m trader.us.runner.trade_session_runner --session am --env practice --max-minutes "${max_minutes}" --interval-sec "${interval_sec}" --run-mode "${run_mode}")
if [[ "${US_SIGNAL_ONLY:-0}" == "1" ]]; then
  cmd+=(--signal-only)
fi
if [[ -n "${US_FORCE_NOW:-}" ]]; then
  cmd+=(--force-now "${US_FORCE_NOW}")
fi
if [[ -n "${US_MAX_TICKS:-}" && "${US_MAX_TICKS}" != "0" ]]; then
  cmd+=(--max-ticks "${US_MAX_TICKS}")
fi
if [[ "${US_OFFLINE:-0}" == "1" ]]; then
  cmd+=(--offline)
fi

# AM/Close-only, read-only all-positive-symbol lifecycle diagnostic. Does not
# reconcile old orders, mutate DB, or gate independent protective SELL.
source scripts/wsl/us-lifecycle-readonly-audit.sh
nullim_us_lifecycle_readonly_audit "AM_START"

# Preserve explicit order stops. Diagnostics disclose only allowlisted flags.
# A real TRADE session must not spend minutes evaluating/rerouting orders if
# the shared broker permission resolver already denies *all* submissions.
# Intentional dry-run, signal-only, offline and non-trade sessions continue.
if "${PYTHON_BIN}" scripts/us_order_permission_diagnostic.py --session am --env-file .env --check-trade-start >> "$LOG_FILE" 2>&1; then
  :
else
  startup_gate_rc=$?
  if [[ "$startup_gate_rc" == "42" ]]; then
    export NULLIM_SESSION_FINAL_STATUS=FAILED_ORDER_PERMISSION
    export NULLIM_SESSION_FINAL_REASON=TRADE_START_PERMISSION_DENIED
    echo "[US_ORDER_PERMISSION][STARTUP_BLOCKED] session=am reason=TRADE_START_PERMISSION_DENIED no_broker_submit=1" >> "$LOG_FILE"
  else
    export NULLIM_SESSION_FINAL_STATUS=FAILED_ORDER_PERMISSION_DIAGNOSTIC
    export NULLIM_SESSION_FINAL_REASON=ORDER_PERMISSION_DIAGNOSTIC_FAILED
    echo "[US_ORDER_PERMISSION][STARTUP_ERROR] session=am rc=$startup_gate_rc no_broker_submit=1" >> "$LOG_FILE"
  fi
  exit "$startup_gate_rc"
fi

"${cmd[@]}" >> "$LOG_FILE" 2>&1
