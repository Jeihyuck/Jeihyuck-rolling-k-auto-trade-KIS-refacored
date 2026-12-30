# Source in KR WSL AM/PM wrapper immediately before the synchronous timeout.
# No process topology/timer changes. Read both clocks without inferring cause.
kr_record_session_child_start() {
  local session="$1" timeout_sec="$2" stamp
  stamp="$(python -c 'import time; print(time.time_ns(), time.monotonic_ns())' 2>/dev/null || true)"
  read -r KR_CHILD_START_REAL_NS KR_CHILD_START_MONO_NS <<< "$stamp"
  echo "[KR_SESSION_CHILD][WRAPPER_LAUNCH] session=$session wrapper_pid=$BASHPID wrapper_ppid=$PPID realtime_ns=${KR_CHILD_START_REAL_NS:-UNVERIFIED} monotonic_ns=${KR_CHILD_START_MONO_NS:-UNVERIFIED} session_timeout_sec=$timeout_sec kill_after_sec=30 tick_hard_timeout_sec=${PB1_TICK_HARD_TIMEOUT_SEC:-UNVERIFIED} tick_grace_sec=${PB1_SESSION_EXIT_GRACE_SEC:-UNVERIFIED} signal_sender=UNVERIFIED"
}
kr_record_session_child_return() {
  local session="$1" child_rc="$2" stamp end_real end_mono elapsed_wall=UNVERIFIED elapsed_mono=UNVERIFIED
  stamp="$(python -c 'import time; print(time.time_ns(), time.monotonic_ns())' 2>/dev/null || true)"
  read -r end_real end_mono <<< "$stamp"
  if [[ "$end_real" =~ ^[0-9]{15,19}$ && "${KR_CHILD_START_REAL_NS:-}" =~ ^[0-9]{15,19}$ ]]; then
    elapsed_wall=$((end_real - KR_CHILD_START_REAL_NS))
  fi
  if [[ "$end_mono" =~ ^[0-9]{1,19}$ && "${KR_CHILD_START_MONO_NS:-}" =~ ^[0-9]{1,19}$ ]]; then
    elapsed_mono=$((end_mono - KR_CHILD_START_MONO_NS))
  fi
  echo "[KR_SESSION_CHILD][WRAPPER_RETURN] session=$session wrapper_pid=$BASHPID child_rc=$child_rc realtime_ns=${end_real:-UNVERIFIED} monotonic_ns=${end_mono:-UNVERIFIED} elapsed_realtime_ns=$elapsed_wall elapsed_monotonic_ns=$elapsed_mono signal_sender=UNVERIFIED native_exit_cause=UNVERIFIED"
  KR_CHILD_END_REAL_NS="$end_real"
  KR_CHILD_ELAPSED_WALL="$elapsed_wall"
  KR_CHILD_ELAPSED_MONO="$elapsed_mono"
  return 0
}
kr_finalize_session_child_return() {
  local session="$1" child_rc="$2"
  if [[ "${KIS_ENV:-}" == "practice" && "${STRATEGY_ENV:-}" == "practice" && "${LOCK_DELEGATED:-0}" != "1" && "${KR_CHILD_ELAPSED_WALL:-}" =~ ^[0-9]+$ && "${KR_CHILD_ELAPSED_MONO:-}" =~ ^[0-9]+$ ]]; then
    # Child return + inherited lock + marker + identical run metadata are
    # independently rechecked by the finalizer. No timestamp-only cleanup.
    python -m scripts.kr_session_child_run_finalizer --env practice --session "$session" \
      --start-ns "$KR_CHILD_START_REAL_NS" --end-ns "$KR_CHILD_END_REAL_NS" --child-rc "$child_rc" \
      || echo "[KR_SESSION_CHILD][RUN_TERMINALIZE][FAIL] reason=DB_OR_EXACT_SCOPE_UNAVAILABLE child_rc=$child_rc"
  else
    echo "[KR_SESSION_CHILD][RUN_TERMINALIZE][SKIP] reason=NON_PRACTICE_OR_CLOCK_OR_LOCK_UNPROVEN child_rc=$child_rc"
  fi
  return 0
}
