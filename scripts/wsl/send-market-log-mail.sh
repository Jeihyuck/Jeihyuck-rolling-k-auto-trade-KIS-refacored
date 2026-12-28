#!/usr/bin/env bash
set -euo pipefail

EX_USAGE=64
MARKET="${1:-}"
case "$MARKET" in
  kr|us) ;;
  *) echo '[LOG_MAIL][FAIL] reason=MISSING_OR_INVALID_MARKET' >&2; exit "$EX_USAGE" ;;
esac

APP="$(cd "$(dirname "$(readlink -f "${BASH_SOURCE[0]}")")/../.." && pwd -P)"
cd "$APP"
source "$APP/scripts/wsl/resolve-nullim-python.sh"
CALENDAR_PYTHON="$(nullim_resolve_python "$APP")" || {
  echo "[CALENDAR][FAIL] reason=PROJECT_PYTHON_MISSING" >&2
  exit 1
}

KST_RUN_DATE="${NULLIM_KST_RUN_DATE:-$(TZ=Asia/Seoul date +%F)}"
# For US, determine the exchange's most recently COMPLETED trading session.
# Never infer the target date from the existence of previous Close logs.
TRADE_DATE="$KST_RUN_DATE"
if [[ "$MARKET" == us ]]; then
  if [[ -n "${US_TRADE_DATE:-}" ]]; then
    TRADE_DATE="$US_TRADE_DATE"
  else
    TRADE_DATE="$("$CALENDAR_PYTHON" "$APP/scripts/wsl/resolve-us-mail-trade-date.py")" || {
      echo "[LOG_MAIL][FAIL] market=us reason=COMPLETED_US_TRADE_DATE_UNVERIFIED" >&2
      exit 1
    }
    echo "[LOG_MAIL][TRADE_DATE_RESOLVED] market=us trade_date=$TRADE_DATE source=ny_exchange_calendar"
  fi
fi

TS="$(date +%Y%m%d-%H%M%S)"
MAIL_SCRIPT_STARTED_AT_KST="$(TZ=Asia/Seoul date -Is)"
export NULLIM_MAIL_SCRIPT_STARTED_AT_KST="$MAIL_SCRIPT_STARTED_AT_KST"
# This is a measured scheduler-to-WSL *script entry* lag, not proof that the
# Windows trigger fired late. Windows TaskScheduler history resolves that.
if [[ "$MARKET" == kr && "${NULLIM_SCHEDULER_TASK_NAME:-}" == "PB1 KR Mail WSL" ]]; then
  export NULLIM_MAIL_SCHEDULED_KST_HHMM="${NULLIM_MAIL_SCHEDULED_KST_HHMM:-16:00}"
  NULLIM_MAIL_START_LAG_SEC="$(python3 - "$KST_RUN_DATE" "$MAIL_SCRIPT_STARTED_AT_KST" "$NULLIM_MAIL_SCHEDULED_KST_HHMM" <<'PY_MAIL_LAG'
import sys
from datetime import datetime
from zoneinfo import ZoneInfo
try:
    trade, started, clock = sys.argv[1:]
    scheduled = datetime.fromisoformat(trade + "T" + clock + ":00").replace(tzinfo=ZoneInfo("Asia/Seoul"))
    lag = (datetime.fromisoformat(started).astimezone(ZoneInfo("Asia/Seoul")) - scheduled).total_seconds()
    print(max(0, int(lag)))
except (TypeError, ValueError, IndexError):
    print(-1)
PY_MAIL_LAG
)"
  export NULLIM_MAIL_START_LAG_SEC
  echo "[LOG_MAIL][SCHEDULE_LAG] scheduled_kst=$KST_RUN_DATE $NULLIM_MAIL_SCHEDULED_KST_HHMM actual_script_kst=$MAIL_SCRIPT_STARTED_AT_KST lag_sec=$NULLIM_MAIL_START_LAG_SEC source=WSL_ENTRY_NOT_WINDOWS_TRIGGER"
  if [[ "$NULLIM_MAIL_START_LAG_SEC" =~ ^[0-9]+$ ]] && (( NULLIM_MAIL_START_LAG_SEC > 60 )); then
    echo "[LOG_MAIL][LATE_START] lag_sec=$NULLIM_MAIL_START_LAG_SEC policy_threshold_sec=60 action=REPORT_AND_SEND_DEGRADED_IF_NEEDED"
  fi
fi
BRANCH="$(git branch --show-current 2>/dev/null || echo unknown)"
BRANCH="${BRANCH:-unknown}"
BRANCH_SAFE="$(printf %s "$BRANCH" | sed 's/[^A-Za-z0-9._-]/-/g')"
OUT="${NULLIM_LOG_MAIL_OUT:-/tmp/nullim-${BRANCH_SAFE}-${MARKET}-logs-${TS}.tar.gz}"
WARN="${OUT%.tar.gz}.warn"
STAGE="$(mktemp -d "/tmp/nullim-${MARKET}-mail.XXXXXX")"
TRACK="$(mktemp -d "/tmp/nullim-${MARKET}-mail-track.XXXXXX")"
ATTEMPT_GROUP="${NULLIM_MAIL_ATTEMPT_ID:-$(date +%s)-$$}"
PROD_MARKER="runtime/health/${MARKET}-mail-${KST_RUN_DATE}.json"
DRY_MARKER="runtime/health/${MARKET}-mail-dry-run-${KST_RUN_DATE}.json"
READINESS="runtime/health/${MARKET}-mail-readiness-${KST_RUN_DATE}.json"
EXPECTED_LIST="$TRACK/expected.tsv"
INCLUDED_LIST="$TRACK/included.txt"
MISSING_LIST="$TRACK/missing.tsv"
: > "$EXPECTED_LIST"; : > "$INCLUDED_LIST"; : > "$MISSING_LIST"
mkdir -p runtime/health

cleanup() {
  rm -rf "$STAGE" "$TRACK" "$WARN"
  [[ "${NULLIM_MAIL_DRY_RUN:-0}" == 1 || "${NULLIM_KEEP_MAIL_ARCHIVE:-0}" == 1 ]] || rm -f "$OUT"
}
trap cleanup EXIT

fail() {
  local reason="$1" rc="${2:-1}" missing_path="${3:-}" searched_file="${4:-}" marker="$PROD_MARKER"
  [[ "${NULLIM_MAIL_DRY_RUN:-0}" == 1 ]] && marker="$DRY_MARKER"
  python3 - "$marker" "$MARKET" "$TRADE_DATE" "$KST_RUN_DATE" "$reason" "$ATTEMPT_GROUP" "${MAIL_ATTEMPT_COUNT:-0}" "$missing_path" "$searched_file" "${SOURCE_SHA:-}" "${RECIPIENT:-}" <<'PY'
import json,os,sys
from datetime import datetime,timezone
from pathlib import Path
p,m,d,k,r,a,count,missing,searched_file,source_sha,recipient=sys.argv[1:]
data={'status':'UNKNOWN_AFTER_SEND' if r=='UNKNOWN_AFTER_SEND' else 'FAIL','mail_sent':None if r=='UNKNOWN_AFTER_SEND' else False,'mail_delivered':False,'mail_complete':False,'market':m,'trade_date':d,'run_date_kst':k,'failure_reason':r,'mail_attempt_id':a,'attempt_count':int(count),'daily_execution_status':os.getenv('NULLIM_MAIL_DAILY_EXECUTION_STATUS','UNKNOWN'),'mail_script_started_at_kst':os.getenv('NULLIM_MAIL_SCRIPT_STARTED_AT_KST'),'mail_start_lag_sec':int(os.getenv('NULLIM_MAIL_START_LAG_SEC','-1')),'sent_at':datetime.now(timezone.utc).isoformat()}
if source_sha: data['source_evidence_sha256']=source_sha
# SMTP exit 75 means the remote server may already have accepted this
# message. Persist the original dedup identity so the next scheduled run
# cannot send a duplicate after an uncertain outcome.
if recipient: data['recipient']=recipient
if missing: data['missing_path']=missing
if searched_file and Path(searched_file).is_file(): data['searched_paths']=[x for x in Path(searched_file).read_text().splitlines() if x]
Path(p).write_text(json.dumps(data,indent=2)+'\n')
PY
  local searched=""
  [[ -z "$searched_file" || ! -f "$searched_file" ]] || searched="$(paste -sd, "$searched_file")"
  echo "[LOG_MAIL][FAIL] market=$MARKET reason=$reason${missing_path:+ missing_path=$missing_path}${searched:+ searched_paths=$searched}" >&2
  exit "$rc"
}

record_expected() {
  local code="$1" path="$2"
  printf '%s\t%s\n' "$code" "$path" >> "$EXPECTED_LIST"
}

record_included() {
  local path="$1"
  printf '%s\n' "$path" >> "$INCLUDED_LIST"
}

record_missing() {
  local code="$1" path="$2"
  printf '%s\t%s\n' "$code" "$path" >> "$MISSING_LIST"
  echo "[LOG_MAIL][DEGRADED] market=$MARKET code=$code missing_path=$path" >&2
}

collect_path() {
  local code="$1" path="$2"
  record_expected "$code" "$path"
  if [[ -e "$path" ]]; then record_included "$path"; else record_missing "$code" "$path"; fi
}

collect_session_purpose() {
  local purpose="$1" dir="$LOG_ROOT/$purpose" code="REQUIRED_LOG_MISSING_${purpose}"
  record_expected "$code" "$dir"
  if [[ -d "$dir" ]] && find "$dir" -maxdepth 1 -type f -name '*.log' -print -quit | grep -q .; then
    record_included "$dir"
  else
    record_missing "$code" "$dir"
  fi
}

# KR calendar results remain advisory. US calendar remains authoritative for the
# resolved completed trade date.
set +e
TRADING_DAY_JSON="$("$CALENDAR_PYTHON" "$APP/scripts/wsl/check-nullim-trading-day.py" --market "$MARKET" --date "$TRADE_DATE" 2>&1)"
TRADING_DAY_RC=$?
set -e
printf '%s\n' "$TRADING_DAY_JSON"
if [[ "$TRADING_DAY_RC" == 10 ]]; then
  if [[ "$MARKET" == kr ]]; then
    echo "[LOG_MAIL][WARN] reason=MARKET_CLOSED_BUT_PACKAGE_LOGS market=$MARKET trade_date=$TRADE_DATE"
    TRADING_DAY_RC=0
  else
    python3 - "$PROD_MARKER" "$MARKET" "$TRADE_DATE" "$KST_RUN_DATE" <<'PY_CLOSED'
import json,sys
from datetime import datetime,timezone
from pathlib import Path
p,m,d,k=sys.argv[1:]
Path(p).write_text(json.dumps({'status':'SKIPPED_NON_TRADING_DAY','mail_sent':False,'mail_delivered':False,'mail_complete':True,'mail_required':False,'market':m,'trade_date':d,'run_date_kst':k,'reason':'MARKET_HOLIDAY','ok':True,'created_at':datetime.now(timezone.utc).isoformat()},indent=2)+'\n')
PY_CLOSED
    echo "[LOG_MAIL][SKIP] reason=SKIPPED_NON_TRADING_DAY market=$MARKET trade_date=$TRADE_DATE"
    exit 0
  fi
elif [[ "$TRADING_DAY_RC" != 0 ]]; then
  if [[ "$MARKET" == kr ]]; then
    echo "[LOG_MAIL][WARN] reason=CALENDAR_ERROR_FAIL_OPEN market=$MARKET trade_date=$TRADE_DATE"
    TRADING_DAY_RC=0
  else
    echo "[LOG_MAIL][FAIL] reason=CALENDAR_ERROR market=$MARKET trade_date=$TRADE_DATE" >&2
    exit 1
  fi
fi

# Do not wait forever on a stale/active snapshot lock. A consistent archive is a
# hard requirement; missing evidence is not.
mkdir -p runtime/locks
exec {SNAPSHOT_FD}>"runtime/locks/${MARKET}-mail-snapshot.lock"
flock -w "${NULLIM_MAIL_SNAPSHOT_LOCK_TIMEOUT_SEC:-30}" -x "$SNAPSHOT_FD" || fail SNAPSHOT_LOCK_TIMEOUT 75

if [[ "${NULLIM_SKIP_SESSION_ACTIVE_CHECK:-0}" != 1 ]]; then
  for lock in runtime/locks/${MARKET}-*.lock; do
    [[ -e "$lock" ]] || continue
    [[ "$lock" == *-mail-snapshot.lock ]] && continue
    exec {fd}>"$lock"
    flock -n "$fd" || fail SESSION_STILL_RUNNING
    eval "exec ${fd}>&-"
  done
fi

resolve_kr_final30_evidence() {
  local env="$1" trade_date="$2" searched_file="$3"
  local trade_ledger="bot_state/trader_ledger/final30/$env/$trade_date"
  local runtime_final30="runtime/kr/watchlist/$trade_date/final30_scored.json"
  local contract="runtime/kr/watchlist/$trade_date/prep_contract.json"
  local prev_krx_trading_day contract_as_of source_final30 candidate
  local candidates=("$trade_ledger" "$runtime_final30")

  if [[ -f "$contract" ]]; then
    readarray -t contract_values < <(python3 - "$contract" <<'PY_CONTRACT'
import json, sys
try:
    data = json.load(open(sys.argv[1], encoding='utf-8'))
    print(str(data.get('as_of') or '')[:10])
    print(str((data.get('source_paths') or {}).get('final30') or ''))
except Exception:
    print('')
    print('')
PY_CONTRACT
)
    contract_as_of="${contract_values[0]:-}"
    source_final30="${contract_values[1]:-}"
    [[ -z "$contract_as_of" ]] || candidates+=("bot_state/trader_ledger/final30/$env/$contract_as_of")
    if [[ -n "$source_final30" ]]; then
      source_final30="$(python3 - "$APP" "$source_final30" <<'PY_SOURCE_PATH'
from pathlib import Path
import sys
app = Path(sys.argv[1]).resolve()
raw = Path(sys.argv[2])
resolved = raw.resolve() if raw.is_absolute() else (app / raw).resolve()
try:
    relative = resolved.relative_to(app)
except ValueError:
    raise SystemExit(2)
print(relative)
PY_SOURCE_PATH
)" || source_final30=""
      [[ -z "$source_final30" ]] || candidates+=("$source_final30")
    fi
  fi

  prev_krx_trading_day="$("$CALENDAR_PYTHON" - "$trade_date" <<'PY_PREV_KRX'
from datetime import date, timedelta
import sys
from pathlib import Path
ROOT = Path.cwd()
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
from trader.time_utils import resolve_krx_trading_day_strict
trade_date = date.fromisoformat(sys.argv[1])
candidate = trade_date - timedelta(days=1)
skipped = []
for _ in range(14):
    state, source = resolve_krx_trading_day_strict(candidate)
    if state == 'OPEN':
        print(candidate.isoformat())
        raise SystemExit(0)
    skipped.append(f'{candidate.isoformat()}:{state}:{source}')
    candidate -= timedelta(days=1)
raise RuntimeError(f"could not resolve previous KRX trading day before {trade_date.isoformat()}; skipped={','.join(skipped) if skipped else 'none'}")
PY_PREV_KRX
)" || return 2
  candidates+=("bot_state/trader_ledger/final30/$env/$prev_krx_trading_day")
  printf '%s\n' "${candidates[@]}" > "$searched_file"

  for candidate in "${candidates[@]}"; do
    if [[ -f "$candidate" && "$(basename "$candidate")" == final30_scored.json ]] || [[ -d "$candidate" && -f "$candidate/final30_scored.json" ]]; then
      printf '%s\n' "$candidate"
      return 0
    fi
  done
  return 1
}

LOG_ROOT="runtime/logs/$MARKET/$TRADE_DATE"
collect_path REQUIRED_LOG_MISSING "$LOG_ROOT/session-manifest.json"

# The independent 1m observer writes its own root-of-day log rather than
# a session-purpose subdirectory. On Nov16 the AM log documented an active
# observer but the mail archive omitted this sole source-side evidence.
# Include it only when a session actually launched the sidecar; legacy
# sessions without that process retain their existing delivery semantics.
if [[ "$MARKET" == kr ]]; then
  if grep -hF '[KR][ENTRY_TIMING][OBSERVER_LAUNCH]' \
      "$LOG_ROOT/am"/*.log "$LOG_ROOT/afternoon"/*.log \
      2>/dev/null | grep -q .; then
    collect_path REQUIRED_KR_OPENING_OBSERVER_LOG_MISSING \
      "$LOG_ROOT/kr-opening-observer.log"
    echo "[KR][OPENING_OBSERVER][ARCHIVE_EVIDENCE] path=$LOG_ROOT/kr-opening-observer.log source=LAUNCH_CONFIRMED"
  fi
fi

if [[ "$MARKET" == kr ]]; then
  purposes=(prep am afternoon close)
  LEDGER_ENV="${NULLIM_LEDGER_ENV:-${STRATEGY_ENV:-practice}}"
  evidence_groups=("reports/kr_prep/$TRADE_DATE" "runtime/kr/watchlist/$TRADE_DATE" "runtime/kr/session/$TRADE_DATE")
  final30_search_file="$STAGE/kr-final30-searched-paths.txt"
  resolver_rc=0
  final30_evidence="$(resolve_kr_final30_evidence "$LEDGER_ENV" "$TRADE_DATE" "$final30_search_file")" || resolver_rc=$?
  expected_final30="bot_state/trader_ledger/final30/$LEDGER_ENV/$TRADE_DATE/final30_scored.json"
  if [[ "$resolver_rc" == 0 && -n "$final30_evidence" ]]; then
    record_expected REQUIRED_EVIDENCE_MISSING "$final30_evidence"
    record_included "$final30_evidence"
  elif [[ "$resolver_rc" == 2 ]]; then
    # A broken/missing PREP is precisely when the operator needs a log mail.
    # Do not turn missing Final30 or an unavailable previous-day resolver into
    # an SMTP preflight failure. Record the loss as evidence, ship DEGRADED.
    record_missing KRX_PREV_TRADING_DAY_RESOLVE_FAILED "$TRADE_DATE"
    record_missing REQUIRED_EVIDENCE_MISSING "$expected_final30"
  else
    record_missing REQUIRED_EVIDENCE_MISSING "$expected_final30"
  fi
else
  purposes=(prep prep-recovery am-preflight am afternoon close)
  evidence_groups=("reports/us_daily/$TRADE_DATE" "reports/us_prep/$TRADE_DATE" "runtime/us/session_state/$TRADE_DATE" "runtime/us/watchlist/$TRADE_DATE" "reports/us_schedule_health/$TRADE_DATE.json")
fi

# Mail completeness must reflect the *current trade-date* PREP contract, not
# merely the existence of a historical Final30 file. This is report-only:
# missing/failed PREP never grants BUY permission and never blocks log delivery.
if [[ "$MARKET" == kr ]]; then
  kr_contract="runtime/kr/watchlist/$TRADE_DATE/prep_contract.json"
  if [[ ! -f "$kr_contract" ]]; then
    record_missing KR_PREP_CONTRACT_MISSING "$kr_contract"
  else
    kr_contract_result="$(python3 - "$kr_contract" "$TRADE_DATE" <<'PY_KR_CONTRACT'
import json, re, sys
from pathlib import Path
path, trade_date = Path(sys.argv[1]), sys.argv[2]
try:
    data = json.loads(path.read_text(encoding='utf-8'))
    if not isinstance(data, dict):
        raise ValueError('not_object')
    if str(data.get('trade_date') or '')[:10] != trade_date:
        result = 'TRADE_DATE_MISMATCH'
    elif data.get('contract_ok') not in (True, 1) or data.get('trade_can_proceed') not in (True, 1):
        result = 'CONTRACT_NOT_READY'
    elif int(data.get('final30_rows') or data.get('final30_scored_rows') or 0) != 30:
        result = 'FINAL30_ROWS_INVALID'
    else:
        result = 'OK'
except Exception:
    result = 'UNREADABLE'
print(result)
PY_KR_CONTRACT
)" || kr_contract_result="UNREADABLE"
    if [[ "$kr_contract_result" != OK ]]; then
      record_missing "KR_PREP_${kr_contract_result}" "$kr_contract"
    fi
  fi
  kr_prep_summary="reports/kr_prep/$TRADE_DATE/kr_prep_summary.json"
  if [[ -f "$kr_prep_summary" ]]; then
    kr_summary_status="$(python3 - "$kr_prep_summary" <<'PY_KR_SUMMARY'
import json, sys
from pathlib import Path
try:
    data = json.loads(Path(sys.argv[1]).read_text(encoding='utf-8'))
    status = str(data.get('status') or '').strip().upper()
    print('OK' if status == 'OK' else 'NOT_OK')
except Exception:
    print('UNREADABLE')
PY_KR_SUMMARY
)" || kr_summary_status="UNREADABLE"
    if [[ "$kr_summary_status" != OK ]]; then
      record_missing "KR_PREP_SUMMARY_${kr_summary_status}" "$kr_prep_summary"
    fi
  fi
fi

for purpose in "${purposes[@]}"; do collect_session_purpose "$purpose"; done
for item in "${evidence_groups[@]}"; do collect_path REQUIRED_EVIDENCE_MISSING "$item"; done

# 2026-11-12: KR CLOSE produces a read-only BUY→SELL lineage audit.
# Include the exact trade-day file in the regular KR mail evidence archive.
# A missing report is DEGRADED evidence, NEVER a reason to suppress the mail.
if [[ "$MARKET" == kr ]]; then
  KR_CONTRACT_AUDIT_PATH="runtime/health/kr-contract-audit-${TRADE_DATE}.json"
  # This proof is optional for historic/fixture log mail and never changes
  # ordinary session completeness or SMTP delivery status. Missing is logged
  # as audit debt, not silently represented as a successful audit.
  audit_marker="runtime/health/kr-contract-audit-run-${TRADE_DATE}.json"
  audit_valid=0
  if [[ -f "$KR_CONTRACT_AUDIT_PATH" && -f "$audit_marker" ]]; then
    if python3 - "$KR_CONTRACT_AUDIT_PATH" "$audit_marker" "$TRADE_DATE" <<'PY_KR_AUDIT_MARKER'
import json, sys
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo
report_path, marker_path, trade_day = map(str, sys.argv[1:])
try:
    report = json.loads(Path(report_path).read_text(encoding="utf-8"))
    marker = json.loads(Path(marker_path).read_text(encoding="utf-8"))
    run_id = str(report.get("audit_run_id") or "")
    time = datetime.fromisoformat(str(report.get("generated_utc") or ""))
    valid = (
        run_id.startswith("KR-CLOSE-")
        and marker.get("audit_run_id") == run_id
        and marker.get("trade_date_kst") == trade_day
        and report.get("trade_date_kst") == trade_day
        and time.tzinfo is not None
        and time.astimezone(ZoneInfo("Asia/Seoul")).date().isoformat() == trade_day
        and ((marker.get("status") == "COMPLETED" and
              report.get("audit_status") in ("COMPLETED", "COMPLETED_WITH_EVIDENCE_GAPS"))
             or (marker.get("status") == "FAILED" and
                 report.get("audit_status") == "AUDIT_FAILED"))
    )
    raise SystemExit(0 if valid else 2)
except (OSError, ValueError, TypeError, KeyError):
    raise SystemExit(2)
PY_KR_AUDIT_MARKER
    then audit_valid=1; fi
  fi
  if [[ "$audit_valid" == 1 ]]; then
    record_expected KR_CONTRACT_AUDIT_EVIDENCE "$KR_CONTRACT_AUDIT_PATH"
    record_included "$KR_CONTRACT_AUDIT_PATH"
    record_included "$audit_marker"
  else
    echo "[KR_CONTRACT_AUDIT][NOT_VERIFIED] trade_date=$TRADE_DATE reason=missing_stale_or_inconsistent_report_or_run_marker action=MAIL_CONTINUES" >&2
  fi
fi

# An abnormal KR session can leave a partial evidence capture even when
# the 15-second diagnostics budget expires. Archive only the exact same-day,
# same-session file explicitly referenced by that session's own final log.
# Missing or incomplete evidence remains DEGRADED and does not stop delivery.
if [[ "$MARKET" == kr ]]; then
  for diagnostic_purpose in am afternoon close; do
    while IFS=' ' read -r capture_state diag_dir; do
      [[ "$diag_dir" =~ ^runtime/diagnostics/kr-exit137-${TRADE_DATE}-${diagnostic_purpose}-[0-9]+-[0-9]+$ ]] || continue
      evidence_file="$diag_dir/evidence.txt"
      diagnostic_code="KR_EXIT137_EVIDENCE_MISSING_${diagnostic_purpose}"
      record_expected "$diagnostic_code" "$evidence_file"
      # A symlink, directory, or arbitrary diagnostic path must not cause the
      # archive redactor to read outside the intended evidence file.
      if [[ -f "$evidence_file" && -s "$evidence_file" && ! -L "$evidence_file" &&
            ! -L "$diag_dir" && ! -L runtime/diagnostics && ! -L runtime ]]; then
        record_included "$evidence_file"
      else
        record_missing "$diagnostic_code" "$evidence_file"
      fi
      if [[ "$capture_state" == INCOMPLETE ]]; then
        record_missing "KR_EXIT137_CAPTURE_INCOMPLETE_${diagnostic_purpose}" "$evidence_file"
      fi
    done < <(
      grep -hF "[KR_${diagnostic_purpose^^}][KILL_EVIDENCE]" "$LOG_ROOT/$diagnostic_purpose"/*.log 2>/dev/null \
        | sed -nE 's/^.*\[KILL_EVIDENCE\]\[(CAPTURED|INCOMPLETE)\] path=(runtime\/diagnostics\/kr-exit137-[A-Za-z0-9.-]+) child_rc=137$/\1 \2/p' \
        | sort -u || true
    )
  done
fi

# Read exact same-day Stage4 child paths from each session\'s own logs.
# Retain the session-specific missing evidence code for existing mail contracts.
# Run tokens need not contain the session label; guessed glob paths are unsafe.
if [[ "$MARKET" == us ]]; then
  for stage4_purpose in am afternoon; do
    while IFS= read -r worker_path; do
      [[ "$worker_path" == "runtime/logs/us-stage4-worker-${TRADE_DATE}-"* &&
         "$worker_path" == *.log && "$worker_path" != *"/../"* ]] || continue
      collect_path "REQUIRED_STAGE4_WORKER_LOG_MISSING_${stage4_purpose}" "$worker_path"
    done < <(
      grep -hF '[US_STAGE4][CHILD_LOG]' \
        "$LOG_ROOT/$stage4_purpose"/*.log 2>/dev/null \
        | grep -oE 'path=runtime/logs/us-stage4-worker-[A-Za-z0-9._-]+\.log' \
        | sed 's/^path=//' | sort -u || true
    )
  done
fi

MISSING_COUNT="$(wc -l < "$MISSING_LIST" | tr -d ' ')"
INCLUDED_COUNT="$(wc -l < "$INCLUDED_LIST" | tr -d ' ')"
EXPECTED_COUNT="$(wc -l < "$EXPECTED_LIST" | tr -d ' ')"
SESSION_EXPECTED_COUNT="${#purposes[@]}"
SESSION_MISSING_COUNT="$(awk -F '\t' '$1 ~ /^REQUIRED_LOG_MISSING_/ {count++} END {print count+0}' "$MISSING_LIST")"
SESSION_PRESENT_COUNT=$((SESSION_EXPECTED_COUNT - SESSION_MISSING_COUNT))
EVIDENCE_STATUS=OK
(( MISSING_COUNT == 0 )) || EVIDENCE_STATUS=DEGRADED

# Readiness is a pre-mail snapshot. It records incompleteness but does not block delivery.
python3 - "$READINESS" "$MARKET" "$KST_RUN_DATE" "$TRADE_DATE" "$EVIDENCE_STATUS" "$EXPECTED_LIST" "$INCLUDED_LIST" "$MISSING_LIST" <<'PY'
import json,sys
from datetime import datetime,timezone
from pathlib import Path
p,m,k,d,status,expected_path,included_path,missing_path=sys.argv[1:]
def lines(path):
    q=Path(path)
    return q.read_text().splitlines() if q.is_file() else []
def parse_missing(path):
    out=[]
    for line in lines(path):
        code, _, value=line.partition('\t')
        out.append({'code':code,'path':value})
    return out
expected=lines(expected_path); included=lines(included_path); missing=parse_missing(missing_path)
data={'status':'READY' if status=='OK' else 'DEGRADED','market':m,'run_date_kst':k,'trade_date':d,'expected_evidence_count':len(expected),'included_evidence_count':len(included),'required_missing_count':len(missing),'missing_evidence':missing,'created_at':datetime.now(timezone.utc).isoformat()}
Path(p).write_text(json.dumps(data,ensure_ascii=False,indent=2)+'\n')
PY

while IFS= read -r item; do
  [[ -n "$item" ]] || continue
  mkdir -p "$STAGE/$(dirname "$item")"
  cp -a "$item" "$STAGE/$item" || fail STAGING_COPY_FAILED 1 "$item"
done < "$INCLUDED_LIST"
mkdir -p "$STAGE/$(dirname "$READINESS")"
cp -a "$READINESS" "$STAGE/$READINESS" || fail STAGING_COPY_FAILED 1 "$READINESS"

# Deterministic evidence report is part of the evidence digest and archive.
"$CALENDAR_PYTHON" - "$STAGE/mail_evidence_report.json" "$MARKET" "$TRADE_DATE" "$EVIDENCE_STATUS" "$EXPECTED_LIST" "$INCLUDED_LIST" "$MISSING_LIST" "$SESSION_EXPECTED_COUNT" "$SESSION_PRESENT_COUNT" "$APP/scripts/wsl" <<'PY'
import json,sys
from pathlib import Path
out,market,trade,status,expected_path,included_path,missing_path,session_expected,session_present,script_dir=sys.argv[1:]
def lines(path):
    q=Path(path)
    return q.read_text().splitlines() if q.is_file() else []
def parse_expected(path):
    out=[]
    for line in lines(path):
        code, _, value=line.partition('\t')
        out.append({'code':code,'path':value})
    return out
def parse_missing(path): return parse_expected(path)
expected=parse_expected(expected_path); included=lines(included_path); missing=parse_missing(missing_path)
missing_sessions=[item['code'].removeprefix('REQUIRED_LOG_MISSING_') for item in missing if item['code'].startswith('REQUIRED_LOG_MISSING_')]
data={
    'status':status,
    'market':market,
    'trade_date':trade,
    'expected':int(session_expected),
    'present':int(session_present),
    'missing':missing_sessions,
    'expected_session_log_count':int(session_expected),
    'present_session_log_count':int(session_present),
    'missing_session_purposes':missing_sessions,
    'expected_evidence':expected,
    'included_evidence':included,
    'missing_evidence':missing,
    'required_missing_count':len(missing),
    'mail_delivery_policy':'SEND_DEGRADED_WHEN_EVIDENCE_IS_INCOMPLETE',
}
# Report execution success separately from completeness of archived files.
# A successful Close report does not negate FAILED AM/Afternoon trading.
if market == 'us':
    sessions = {}
    for purpose in ('am', 'afternoon'):
        report_path = Path(out).parent / 'reports' / 'us_daily' / trade / purpose / 'us_daily_report.json'
        try:
            report = json.loads(report_path.read_text(encoding='utf-8'))
            sessions[purpose] = {
                'final_status': str(report.get('final_status') or 'UNKNOWN'),
                'reason': str(report.get('reason') or ''),
                'ticks_total': int(report.get('ticks_total') or 0),
                'orders_sent_total': int(report.get('orders_sent_total') or 0),
            }
        except (OSError, ValueError, TypeError):
            sessions[purpose] = {'final_status': 'UNKNOWN', 'reason': 'REPORT_MISSING_OR_INVALID'}
    # A half-day PM wrapper can exit before an engine report exists. Require
    # staged manifest + exact same-session start/cutoff/end corroboration.
    # This changes mail classification only, never execution or archive readiness.
    if sessions['afternoon']['final_status'] == 'UNKNOWN' and not report_path.exists():
        try:
            import re
            from datetime import date, time, datetime
            from zoneinfo import ZoneInfo
            sys.path.insert(0, str(Path(script_dir).resolve().parents[1]))
            from trader.us.market_calendar import (
                is_us_trading_day, regular_close_time_for_date,
                us_calendar_load_error, us_calendar_supported_years,
            )
            day = date.fromisoformat(trade)
            close_time = regular_close_time_for_date(day)
            if (us_calendar_load_error() or day.year not in us_calendar_supported_years()
                    or not is_us_trading_day(day) or close_time > time(13)):
                raise ValueError('NOT_EARLY_CLOSE')
            root = Path(out).parent
            m = json.loads((root / 'runtime/logs/us' / trade / 'session-manifest.json').read_text())
            e = m['sessions']['afternoon']
            rid = e['effective_run_id']
            if (m.get('market') != 'US' or m.get('trade_date_et') != trade
                    or e.get('effective_status') != 'SKIP_SESSION_CUTOFF'
                    or not isinstance(rid, str) or not re.fullmatch(r'[A-Za-z0-9_.-]+', rid)
                    or '..' in rid):
                raise ValueError('MANIFEST_MISMATCH')
            a, = [x for x in e['attempts'] if x.get('run_id') == rid]
            # A previous failed/running afternoon attempt cannot be hidden by
            # a later cutoff-only skip.
            if any(x.get('run_id') != rid and x.get('status') not in
                   ('SKIP_SESSION_CUTOFF', 'SKIPPED_DUPLICATE') for x in e['attempts']):
                raise ValueError('PREVIOUS_ATTEMPT_UNRESOLVED')
            if (a.get('trade_date_et'), a.get('session'), a.get('status'),
                    a.get('reason'), a.get('exit_code')) != (
                    trade, 'afternoon', 'SKIP_SESSION_CUTOFF',
                    'US_ORIGINAL_SESSION_WINDOW_ENDED', 0):
                raise ValueError('ATTEMPT_MISMATCH')
            rel = f'runtime/logs/us/{trade}/afternoon/{rid}.log'
            if a.get('log_file') != rel:
                raise ValueError('LOG_PATH_MISMATCH')
            if type(a.get('exit_code')) is not int:
                raise ValueError('EXIT_CODE_UNVERIFIED')
            started_raw = datetime.fromisoformat(a['started_at'])
            if started_raw.tzinfo is None or started_raw.utcoffset() is None:
                raise ValueError('START_CLOCK_UNVERIFIED')
            started = started_raw.astimezone(ZoneInfo('America/New_York'))
            if started.date() != day or started.time() < close_time:
                raise ValueError('START_BEFORE_CUTOFF')
            logs = (root / rel).read_text().splitlines()
            starts = [i for i, line in enumerate(logs) if line.startswith('[NULLIM_RUN][START] market=US session=afternoon purpose=afternoon ')
                      and f'run_id={rid} ' in line and f'trade_date_et={trade} ' in line]
            ends = [i for i, line in enumerate(logs) if line.startswith(
                f'[NULLIM_RUN][END] run_id={rid} status=SKIP_SESSION_CUTOFF reason=US_ORIGINAL_SESSION_WINDOW_ENDED exit_code=0 ')]
            canonical_cut = '[US_RESTART_GUARD][CUTOFF] session=afternoon no_broker_submit=1'
            # Older runner emitted literal backslash-n followed by the shell
            # marker on one physical line. Accept ONLY this exact observed
            # pair, with the same date/path/attempt/start/end checks above.
            # Never unescape arbitrary archive text; any extra/ambiguous
            # cutoff marker fails closed.
            legacy_cut = ('[US_RESTART_GUARD][CUTOVER] remaining_minutes=0 no_broker_submit=1'
                          + chr(92) + 'n' + canonical_cut)
            cuts = [i for i, line in enumerate(logs) if line in (canonical_cut, legacy_cut)]
            cut_mentions = [i for i, line in enumerate(logs) if '[US_RESTART_GUARD][CUTOFF]' in line]
            if not (len(starts) == len(cuts) == len(cut_mentions) == len(ends) == 1
                    and starts[0] < cuts[0] < ends[0]):
                raise ValueError('LOG_PROOF_MISMATCH')
            sessions['afternoon'] = {
                'final_status': 'SKIP_SESSION_CUTOFF',
                'reason': 'VERIFIED_EARLY_CLOSE_NO_PM_WINDOW',
                'ticks_total': 0, 'orders_sent_total': 0,
            }
        except (ImportError, OSError, KeyError, ValueError, TypeError, AttributeError):
            pass  # Missing or contradictory evidence stays UNKNOWN.
    close_path = Path(out).parent / 'reports' / 'us_daily' / trade / 'close' / 'us_daily_report.json'
    try:
        close = json.loads(close_path.read_text(encoding='utf-8'))
        close_status = str(close.get('status') or 'UNKNOWN')
    except (OSError, ValueError, TypeError):
        close_status = 'UNKNOWN'
    failed = any(v['final_status'].startswith('FAILED') for v in sessions.values())
    unknown = any(v['final_status'] == 'UNKNOWN' for v in sessions.values())
    data['daily_execution_status'] = 'FAILED' if failed else ('UNKNOWN' if unknown else 'COMPLETED')
    data['execution_sessions'] = sessions
    data['close_report_status'] = close_status
    data['close_missing_reason'] = (
        'CLOSE_SESSION_LOG_MISSING' if 'close' in missing_sessions
        else 'CLOSE_REPORT_MISSING_OR_INVALID' if close_status == 'UNKNOWN'
        else None
    )
if market == 'kr':
    # Evidence classifier failures must never suppress the required mail.
    try:
        sys.path.insert(0, script_dir)
        from kr_mail_execution_evidence import collect_kr_execution_status
        data.update(collect_kr_execution_status(Path(out).parent, trade))
    except Exception as exc:
        data.update(
            daily_execution_status="UNKNOWN",
            execution_summary="KR_EXECUTION_CLASSIFIER_UNAVAILABLE",
            execution_summary_error=type(exc).__name__,
        )
Path(out).write_text(json.dumps(data,ensure_ascii=False,indent=2)+'\n')
PY

if [[ -f "$APP/scripts/wsl/redact-log-archive.py" ]]; then
  python3 "$APP/scripts/wsl/redact-log-archive.py" "$STAGE" || fail REDACTION_FAILED
else
  python3 - "$STAGE" <<'PY_REDACT' || fail REDACTION_FAILED
import json,re,sys
from pathlib import Path
root=Path(sys.argv[1]); keys={x.lower() for x in 'CANO ACNT_PRDT_CD APP_KEY APP_SECRET KIS_APP_KEY KIS_APP_SECRET KRX_ID KRX_PW KRX_API_KEY ACCESS_TOKEN SMTP_PASS DATABASE_URL DB_URL authorization token password account recipient message_id'.split()}
email=re.compile(r'[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}')
secret=re.compile(r'(?i)((?:APP_KEY|APP_SECRET|KIS_APP_KEY|KIS_APP_SECRET|KRX_ID|KRX_PW|KRX_API_KEY|ACCESS_TOKEN|SMTP_PASS|DATABASE_URL|DB_URL|CANO|ACNT_PRDT_CD|token|password|account)\s*[=:]\s*)[^\s,"]+')
account=re.compile(r'(?<![\d.])(\d{4})[- ]?\d{4}[- ]?(\d{2,6})(?![\d.])')
url_userinfo=re.compile(r'(?i)\b((?:postgres(?:ql)?|mysql|redis|rediss|amqps?|https?)://)[^\s/@:]+:[^@\s/]+@')
def clean(v):
    if isinstance(v,dict): return {k:'[REDACTED]' if str(k).lower() in keys else clean(x) for k,x in v.items()}
    if isinstance(v,list): return [clean(x) for x in v]
    return v
for p in root.rglob('*'):
    if not p.is_file(): continue
    if p.suffix.lower()=='.json': p.write_text(json.dumps(clean(json.loads(p.read_text())),ensure_ascii=False,indent=2)+'\n')
    elif p.suffix.lower() in {'.log','.txt','.md'}:
        s=p.read_text(errors='replace')
        s=url_userinfo.sub(r'\1[REDACTED_CREDENTIALS]@',s)
        p.write_text(account.sub(r'\1-****-\2',email.sub('[REDACTED_EMAIL]',secret.sub(r'\1[REDACTED]',s))))
PY_REDACT
fi

if [[ -f "$APP/scripts/wsl/validate-json-files.py" ]]; then
  python3 "$APP/scripts/wsl/validate-json-files.py" "$STAGE" || fail INVALID_JSON_AFTER_REDACTION
else
  python3 - "$STAGE" <<'PY_JSON' || fail INVALID_JSON_AFTER_REDACTION
import json,sys
from pathlib import Path
for p in Path(sys.argv[1]).rglob('*.json'): json.load(p.open())
PY_JSON
fi

COMMIT="$(git rev-parse HEAD 2>/dev/null || echo unknown)"
RECIPIENT="${MAIL_TO:-${NAVER_MAIL_TO:-${REPORT_MAIL_TO:-dry-run}}}"
# Digest only immutable included evidence + missing inventory, not generated
# readiness/report timestamps. Identical source reports dedupe across retries.
SOURCE_SHA="$(python3 - "$INCLUDED_LIST" "$MISSING_LIST" <<'PY'
import hashlib,sys
from pathlib import Path
included,missing=map(Path,sys.argv[1:])
h=hashlib.sha256()
for line in sorted(included.read_text().splitlines()):
    root=Path(line)
    paths=sorted(p for p in root.rglob('*') if p.is_file()) if root.is_dir() else [root]
    for p in paths:
        h.update(str(p).encode()+b'\\0')
        h.update(p.read_bytes())
h.update(missing.read_bytes())
print(h.hexdigest())
PY
)"

if [[ "${NULLIM_MAIL_DRY_RUN:-0}" != 1 && "${NULLIM_FORCE_RESEND:-0}" != 1 ]]; then
  IDEMPOTENT_MATCH="$(python3 - "runtime/health" "$MARKET" "$TRADE_DATE" "$RECIPIENT" "$SOURCE_SHA" <<'PY'
import json,sys
from pathlib import Path
root=Path(sys.argv[1]); market,trade,recipient,evidence_sha=sys.argv[2:]
for path in sorted(root.glob(f'{market}-mail-*.json')):
    try:
        data=json.loads(path.read_text())
    except Exception:
        continue
    if (
        data.get('status') in {'OK','DEGRADED','UNKNOWN_AFTER_SEND'}
        and (data.get('mail_sent') is True or data.get('status')=='UNKNOWN_AFTER_SEND')
        and data.get('market') == market
        and data.get('trade_date') == trade
        and data.get('recipient') == recipient
        and data.get('source_evidence_sha256') == evidence_sha
    ):
        print(('UNKNOWN:' if data.get('status')=='UNKNOWN_AFTER_SEND' else 'SENT:')+str(path))
        break
PY
)"
  if [[ "$IDEMPOTENT_MATCH" == UNKNOWN:* ]]; then
    echo "[LOG_MAIL][UNKNOWN_AFTER_SEND_FENCED] market=$MARKET trade_date=$TRADE_DATE prior_marker=${IDEMPOTENT_MATCH#UNKNOWN:}" >&2
    exit 75
  elif [[ "$IDEMPOTENT_MATCH" == SENT:* ]]; then
    echo "[LOG_MAIL][IDEMPOTENT_SKIP] status=$EVIDENCE_STATUS source_evidence_sha256=$SOURCE_SHA prior_marker=${IDEMPOTENT_MATCH#SENT:}"
    exit 0
  fi
fi

python3 - "$STAGE" "$MARKET" "$KST_RUN_DATE" "$TRADE_DATE" "$BRANCH" "$COMMIT" "$ATTEMPT_GROUP" "$SOURCE_SHA" "$EVIDENCE_STATUS" "$EXPECTED_LIST" "$INCLUDED_LIST" "$MISSING_LIST" <<'PY'
import json,os,sys
from datetime import datetime,timezone
from pathlib import Path
stage,market,kst,trade,branch,commit,attempt,source,status,expected_path,included_path,missing_path=sys.argv[1:]
def lines(path):
    p=Path(path); return p.read_text().splitlines() if p.is_file() else []
def parse(path):
    out=[]
    for line in lines(path):
        code,_,value=line.partition('\t'); out.append({'code':code,'path':value})
    return out
expected=parse(expected_path); included=lines(included_path); missing=parse(missing_path)
data={'market':market,'run_date_kst':kst,'trade_date_et':trade,'branch':branch,'commit_sha':commit,'scheduler_owner':'WINDOWS_TASK_SCHEDULER','scheduler_task':os.getenv('NULLIM_SCHEDULER_TASK_NAME','manual'),'archive_created_at':datetime.now(timezone.utc).isoformat(),'evidence_status':status,'required_files':[x['path'] for x in expected],'included_required_files':included,'missing_required_files':[x['path'] for x in missing],'missing_evidence':missing,'required_missing_count':len(missing),'optional_files':[],'source_evidence_sha256':source,'redaction_applied':True,'session_active_at_packaging':False,'mail_attempt_id':attempt,'mail_script_started_at_kst':os.getenv('NULLIM_MAIL_SCRIPT_STARTED_AT_KST'),'mail_scheduled_kst_hhmm':os.getenv('NULLIM_MAIL_SCHEDULED_KST_HHMM'),'mail_start_lag_sec':int(os.getenv('NULLIM_MAIL_START_LAG_SEC','-1'))}
Path(stage,'NULLIM_LOG_ARCHIVE_MANIFEST.json').write_text(json.dumps(data,ensure_ascii=False,indent=2)+'\n')
Path(stage,'NULLIM_LOG_ARCHIVE_MANIFEST.txt').write_text('\n'.join(f'{k}={v}' for k,v in data.items())+'\n')
PY

if [[ -f "$APP/scripts/wsl/validate-json-files.py" ]]; then
  python3 "$APP/scripts/wsl/validate-json-files.py" "$STAGE"
else
  python3 - "$STAGE" <<'PY_JSON'
import json,sys
from pathlib import Path
for p in Path(sys.argv[1]).rglob('*.json'): json.load(p.open())
PY_JSON
fi || fail INVALID_JSON_BEFORE_TAR

if ! tar -C "$STAGE" -czf "$OUT" . 2>"$WARN"; then fail TAR_FAILED; fi
[[ ! -s "$WARN" ]] || fail TAR_WARNING
tar -tzf "$OUT" >/dev/null || fail TAR_VERIFY_FAILED
if ! tar -tzf "$OUT" | grep -F 'NULLIM_LOG_ARCHIVE_MANIFEST.json' >/dev/null; then fail ARCHIVE_MANIFEST_MISSING; fi
SIZE="$(stat -c%s "$OUT")"
MAX=$(( ${NULLIM_MAIL_MAX_ATTACHMENT_MB:-15} * 1024 * 1024 ))
(( SIZE <= MAX )) || fail ARCHIVE_TOO_LARGE
ARCHIVE_SHA="$(sha256sum "$OUT" | awk '{print $1}')"
echo "[LOG_MAIL][ARCHIVE_OK] out=$OUT size=$SIZE evidence_status=$EVIDENCE_STATUS missing_count=$MISSING_COUNT source_sha256=$SOURCE_SHA archive_sha256=$ARCHIVE_SHA"

if [[ "${NULLIM_MAIL_DRY_RUN:-0}" == 1 ]]; then
  python3 - "$DRY_MARKER" "$MARKET" "$TRADE_DATE" "$KST_RUN_DATE" "$SOURCE_SHA" "$ARCHIVE_SHA" "$ATTEMPT_GROUP" "$OUT" "$EVIDENCE_STATUS" "$MISSING_LIST" <<'PY'
import json,sys
from datetime import datetime,timezone
from pathlib import Path
p,m,d,k,source,archive,a,out,status,missing_path=sys.argv[1:]
missing=[]
for line in Path(missing_path).read_text().splitlines():
    code,_,value=line.partition('\t'); missing.append({'code':code,'path':value})
Path(p).write_text(json.dumps({'status':'DRY_RUN','evidence_status':status,'mail_sent':False,'mail_delivered':False,'mail_complete':status=='OK','market':m,'trade_date':d,'run_date_kst':k,'source_evidence_sha256':source,'archive_sha256':archive,'required_missing_count':len(missing),'missing_evidence':missing,'mail_attempt_id':a,'archive':out,'created_at':datetime.now(timezone.utc).isoformat()},indent=2)+'\n')
PY
  echo "[LOG_MAIL][DRY_RUN] market=$MARKET evidence_status=$EVIDENCE_STATUS archive=$OUT marker=$DRY_MARKER"
  exit 0
fi

DAILY_EXECUTION_STATUS="$(python3 - "$STAGE/mail_evidence_report.json" <<'PY_EXECUTION'
import json,sys
report=json.load(open(sys.argv[1],encoding='utf-8'))
print(report.get('daily_execution_status','UNKNOWN'))
PY_EXECUTION
)"
EXECUTION_SUMMARY="$(python3 - "$STAGE/mail_evidence_report.json" <<'PY_EXECUTION_SUMMARY'
import json,sys
report=json.load(open(sys.argv[1],encoding='utf-8'))
print(str(report.get('execution_summary') or ''))
PY_EXECUTION_SUMMARY
)"
export NULLIM_MAIL_DAILY_EXECUTION_STATUS="$DAILY_EXECUTION_STATUS"
EXECUTION_FLAG=""
if [[ "$DAILY_EXECUTION_STATUS" == FAILED ]]; then
  EXECUTION_FLAG="[EXECUTION_FAILED]"
elif [[ "$MARKET" == kr && "$DAILY_EXECUTION_STATUS" == DEGRADED ]]; then
  EXECUTION_FLAG="[EXECUTION_DEGRADED]"
fi
MAIL_LATE_FLAG=""
if [[ "$MARKET" == kr && "${NULLIM_MAIL_START_LAG_SEC:-}" =~ ^[0-9]+$ ]] && (( NULLIM_MAIL_START_LAG_SEC > 60 )); then
  MAIL_LATE_FLAG="[LATE_START]"
fi
if [[ "$EVIDENCE_STATUS" == DEGRADED ]]; then
  SUBJECT="[NULLIM][${MARKET^^}]${MAIL_LATE_FLAG}${EXECUTION_FLAG}[DEGRADED] $TRADE_DATE trading logs"
  MISSING_SUMMARY="$(awk -F '\t' '{printf "%s%s:%s", (NR>1?", ":""), $1, $2}' "$MISSING_LIST")"
  BODY="NULLIM ${MARKET^^} redacted log archive (DEGRADED). execution_status=${DAILY_EXECUTION_STATUS}. ${EXECUTION_SUMMARY}. Missing evidence: ${MISSING_SUMMARY}"
else
  SUBJECT="[NULLIM][${MARKET^^}]${MAIL_LATE_FLAG}${EXECUTION_FLAG} $TRADE_DATE trading logs"
  BODY="NULLIM ${MARKET^^} evidence-verified redacted log archive. execution_status=${DAILY_EXECUTION_STATUS}. ${EXECUTION_SUMMARY}"
fi

mail_rc=1; attempt_count=0; message_id=""; unknown_after_send=0
for attempt_no in 1 2 3; do
  attempt_count="$attempt_no"; MAIL_ATTEMPT_COUNT="$attempt_no"
  echo "[LOG_MAIL][SEND_ATTEMPT] group=$ATTEMPT_GROUP attempt=$attempt_no evidence_status=$EVIDENCE_STATUS started_at_kst=$(TZ=Asia/Seoul date -Is)"
  set +e
  mail_output="$("$APP/scripts/wsl/with-venv.sh" python "$APP/scripts/notify/send_mail_attachment.py" --subject "$SUBJECT" --body "$BODY" --attach "$OUT" --attempt-id "$ATTEMPT_GROUP" 2>&1)"
  mail_rc=$?
  set -e
  printf '%s\n' "$mail_output"
  if [[ "$mail_rc" == 75 ]]; then
    unknown_after_send=1
    break  # Never issue a second SMTP attempt after possible acceptance.
  fi
  if [[ "$mail_rc" == 0 ]]; then
    echo "[LOG_MAIL][SMTP_ACCEPTED] market=$MARKET attempt=$attempt_no accepted_at_kst=$(TZ=Asia/Seoul date -Is)"
    message_id="$(printf '%s\n' "$mail_output" | sed -n 's/^\[MAIL\]\[MESSAGE_ID\] //p' | tail -1)"
    break
  fi
  [[ "$attempt_no" == 1 ]] && sleep "${NULLIM_SMTP_RETRY_SLEEP_1:-30}"
  [[ "$attempt_no" == 2 ]] && sleep "${NULLIM_SMTP_RETRY_SLEEP_2:-120}"
done
if [[ "$mail_rc" != 0 ]]; then
  [[ "$unknown_after_send" == 1 ]] && fail UNKNOWN_AFTER_SEND 75
  fail FAILED_SMTP
fi

python3 - "$PROD_MARKER" "$MARKET" "$TRADE_DATE" "$KST_RUN_DATE" "$SOURCE_SHA" "$ARCHIVE_SHA" "$ATTEMPT_GROUP" "$message_id" "$RECIPIENT" "$OUT" "$attempt_count" "$EVIDENCE_STATUS" "$MISSING_LIST" <<'PY'
import json,os,sys
from datetime import datetime,timezone
from pathlib import Path
p,m,d,k,source,archive,a,msg,recipient,out,count,status,missing_path=sys.argv[1:]
missing=[]
for line in Path(missing_path).read_text().splitlines():
    code,_,value=line.partition('\t'); missing.append({'code':code,'path':value})
data={'status':status,'mail_sent':True,'mail_delivered':False,'delivery_status':'UNCONFIRMED_AFTER_SMTP_ACCEPT','mail_complete':status=='OK','market':m,'trade_date':d,'run_date_kst':k,'source_evidence_sha256':source,'archive_sha256':archive,'required_missing_count':len(missing),'missing_evidence':missing,'mail_attempt_id':a,'message_id':msg or a,'recipient':recipient,'archive':out,'attempt_count':int(count),'daily_execution_status':os.getenv('NULLIM_MAIL_DAILY_EXECUTION_STATUS','UNKNOWN'),'mail_script_started_at_kst':os.getenv('NULLIM_MAIL_SCRIPT_STARTED_AT_KST'),'mail_start_lag_sec':int(os.getenv('NULLIM_MAIL_START_LAG_SEC','-1')),'sent_at':datetime.now(timezone.utc).isoformat()}
Path(p).write_text(json.dumps(data,ensure_ascii=False,indent=2)+'\n')
PY

echo "[LOG_MAIL][OK] market=$MARKET status=$EVIDENCE_STATUS archive=$OUT marker=$PROD_MARKER attempt_count=$attempt_count missing_count=$MISSING_COUNT"
