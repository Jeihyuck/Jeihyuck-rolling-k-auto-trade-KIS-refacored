#!/usr/bin/env bash
# Shared KIS practice REST quota only. No strategy or observer settings.
kr_shared_http_budget_defaults() {
  if [[ "${STRATEGY_ENV:-}" != "practice" || "${KIS_ENV:-}" != "practice" ]]; then
    return 0
  fi
  export KR_SHARED_HTTP_BUDGET_ENABLED="${KR_SHARED_HTTP_BUDGET_ENABLED:-1}"
  export KR_SHARED_HTTP_RPS_PRACTICE="${KR_SHARED_HTTP_RPS_PRACTICE:-${KIS_GLOBAL_RPS_PRACTICE:-1.5}}"
  case "$KR_SHARED_HTTP_BUDGET_ENABLED" in
    1)
      if ! python -m trader.kr.kis_shared_http_budget; then
        echo "[KR][MARKET_DATA][DEGRADED] shared HTTP preflight failed; action=EXISTING_LOCAL_LIMITERS_ONLY" >&2
        export KR_SHARED_HTTP_BUDGET_ENABLED=0
      fi ;;
    0) ;;
    *) echo "[KR][MARKET_DATA][CONFIG_ERROR] invalid shared HTTP flag; action=EXISTING_LOCAL_LIMITERS_ONLY" >&2
       export KR_SHARED_HTTP_BUDGET_ENABLED=0 ;;
  esac
}
