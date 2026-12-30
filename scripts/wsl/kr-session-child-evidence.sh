# Source in KR WSL AM/PM wrapper immediately before the synchronous timeout.
# No process topology/timer changes. Read both clocks without inferring cause.
kr_record_session_child_start() {
  local session="$1" timeout_sec="$2" stamp
  stamp="$(python -c '
import secrets,string,time
from datetime import datetime,timezone
try: boot=time.clock_gettime_ns(time.CLOCK_BOOTTIME)
except (AttributeError,OSError,ValueError): boot="UNVERIFIED"
wall=time.time_ns()
print(wall,time.monotonic_ns(),boot,"".join(secrets.choice(string.ascii_lowercase) for _ in range(16)),datetime.fromtimestamp(wall/1e9,timezone.utc).isoformat())
' 2>/dev/null || true)"
  read -r KR_CHILD_START_REAL_NS KR_CHILD_START_MONO_NS KR_CHILD_START_BOOT_NS KR_CHILD_CLOCK_RUN_KEY KR_CHILD_START_UTC <<< "$stamp"
  export KR_CHILD_CLOCK_RUN_KEY
  echo "[KR_SESSION_CHILD][CLOCK_START] session=$session clock_run_key=${KR_CHILD_CLOCK_RUN_KEY:-UNVERIFIED} observed_utc=${KR_CHILD_START_UTC:-UNVERIFIED} elapsed_wall_sec=0.000 elapsed_monotonic_sec=0.000 boottime_available=$([[ "$KR_CHILD_START_BOOT_NS" =~ ^[0-9]+$ ]] && echo 1 || echo 0)"
  echo "[KR_SESSION_CHILD][WRAPPER_LAUNCH] session=$session wrapper_pid=$BASHPID wrapper_ppid=$PPID realtime_ns=${KR_CHILD_START_REAL_NS:-UNVERIFIED} monotonic_ns=${KR_CHILD_START_MONO_NS:-UNVERIFIED} session_timeout_sec=$timeout_sec kill_after_sec=30 tick_hard_timeout_sec=${PB1_TICK_HARD_TIMEOUT_SEC:-UNVERIFIED} tick_grace_sec=${PB1_SESSION_EXIT_GRACE_SEC:-UNVERIFIED} signal_sender=UNVERIFIED"
}
kr_record_session_child_return() {
  local session="$1" child_rc="$2" stamp end_real end_mono elapsed_wall=UNVERIFIED elapsed_mono=UNVERIFIED
  local end_boot elapsed_boot=UNVERIFIED
  stamp="$(python -c '
import time
try: boot=time.clock_gettime_ns(time.CLOCK_BOOTTIME)
except (AttributeError,OSError,ValueError): boot="UNVERIFIED"
print(time.time_ns(),time.monotonic_ns(),boot)
' 2>/dev/null || true)"
  read -r end_real end_mono end_boot <<< "$stamp"
  if [[ "$end_real" =~ ^[0-9]{15,19}$ && "${KR_CHILD_START_REAL_NS:-}" =~ ^[0-9]{15,19}$ ]]; then
    elapsed_wall=$((end_real - KR_CHILD_START_REAL_NS))
  fi
  if [[ "$end_mono" =~ ^[0-9]{1,19}$ && "${KR_CHILD_START_MONO_NS:-}" =~ ^[0-9]{1,19}$ ]]; then
    elapsed_mono=$((end_mono - KR_CHILD_START_MONO_NS))
  fi
  if [[ "$end_boot" =~ ^[0-9]{1,19}$ && "${KR_CHILD_START_BOOT_NS:-}" =~ ^[0-9]{1,19}$ ]]; then
    elapsed_boot=$((end_boot - KR_CHILD_START_BOOT_NS))
  fi
  python -c '
import sys
from datetime import datetime, timezone
def seconds(n):
    try: return format(int(n)/1e9, ".3f")
    except (ValueError,OverflowError): return "UNVERIFIED"
try: utc=datetime.fromtimestamp(int(sys.argv[6])/1e9,timezone.utc).isoformat()
except (ValueError,OverflowError,OSError): utc="UNVERIFIED"
print("[KR_SESSION_CHILD][CLOCK_RETURN] session="+sys.argv[1]+" clock_run_key="+sys.argv[2]+" elapsed_wall_sec="+seconds(sys.argv[3])+" elapsed_monotonic_sec="+seconds(sys.argv[4])+" elapsed_boottime_sec="+seconds(sys.argv[5])+" observed_utc="+utc+" physical_clock_cause=UNVERIFIED")
' "$session" "${KR_CHILD_CLOCK_RUN_KEY:-UNVERIFIED}" "$elapsed_wall" "$elapsed_mono" "$elapsed_boot" "$end_real" || true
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
