#!/usr/bin/env bash
# Read-only evidence capture for a KR AM process exit code 137.
# Does NOT invoke broker APIs, sudo, kill, scheduler mutation or DB writes.
set -u -o pipefail
# Individual commands are bounded so a slow Windows query cannot prevent
# earlier evidence from being archived. Caller retains its 15s overall cap.
PARTIAL=0

OUT_DIR="${1:-runtime/diagnostics/kr-exit137-$(date +%Y%m%d-%H%M%S)}"
mkdir -p "$OUT_DIR"
OUT_DIR="$(cd "$OUT_DIR" && pwd -P)"
LOG="$OUT_DIR/evidence.txt"

section() { printf '\n===== %s =====\n' "$1" | tee -a "$LOG"; }
capture() {
  local label="$1"
  shift
  section "$label"
  if timeout --kill-after=1s 2s "$@" >>"$LOG" 2>&1; then
    printf 'captured: %s\n' "$label"
  else
    PARTIAL=1
    printf 'unavailable, timed out or permission denied: %s\n' "$label" | tee -a "$LOG"
  fi
}
: >"$LOG"
printf '[KR_EXIT137][READ_ONLY] captured_at=%s\n' "$(date -Is)" >>"$LOG"
capture "utc and local time" date -Is
capture "uname" uname -a
capture "uptime" uptime
capture "memory" free -h
capture "swap" swapon --show
capture "process rss snapshot (no command args)" ps -eo pid,ppid,stat,rss,comm --sort=-rss
capture "collector cgroup identity" cat /proc/self/cgroup
# cgroup v2 may expose a non-root service cgroup. Sample both the verified
# collector cgroup and the mount root, without attributing counters to a PID.
CGROUP_PATH="$(awk -F: '$1=="0" {print $3; exit}' /proc/self/cgroup 2>/dev/null || true)"
CGROUP_DIR="$(realpath -e "/sys/fs/cgroup${CGROUP_PATH}" 2>/dev/null || true)"
CGROUP_ROOTS=(/sys/fs/cgroup)
if [[ "$CGROUP_DIR" == /sys/fs/cgroup/* && "$CGROUP_DIR" != /sys/fs/cgroup/ ]]; then
  CGROUP_ROOTS+=("$CGROUP_DIR")
fi
for cg in "${CGROUP_ROOTS[@]}"; do
  for name in memory.events memory.events.local memory.max memory.current memory.peak memory.swap.current memory.swap.peak; do
    if [[ -r "$cg/$name" ]]; then
      capture "cgroup $cg/$name" cat "$cg/$name"
    else
      printf 'unavailable: %s/%s\n' "$cg" "$name" >>"$LOG"
    fi
  done
done

section "kernel OOM and kill evidence"
# A failed/forbidden read is not the same as an accessible log with no match.
kernel_filtered() {
  local label="$1"
  shift
  section "$label"
  # Keep stderr separate from match filtering so permission errors survive.
  timeout --kill-after=1s 2s "$@" 2>>"$LOG" \
    | grep -Ei 'out of memory|oom.?kill|killed process|memory cgroup|sigkill' \
    | tail -n 100 >>"$LOG"
  local results=("${PIPESTATUS[@]}")
  if [[ "${results[0]}" != 0 ]]; then
    PARTIAL=1
    printf 'unavailable or timed out: %s (rc=%s)\n' "$label" "${results[0]}" >>"$LOG"
  elif [[ "${results[1]}" == 1 ]]; then
    printf 'available, no matching kernel lines: %s\n' "$label" >>"$LOG"
  fi
}
if command -v journalctl >/dev/null 2>&1; then
  kernel_filtered "journalctl kernel" journalctl --no-pager -k --since "36 hours ago"
else
  PARTIAL=1
  printf 'unavailable: journalctl\n' >>"$LOG"
fi
if command -v dmesg >/dev/null 2>&1; then
  kernel_filtered "dmesg kernel" dmesg -T
else
  PARTIAL=1
  printf 'unavailable: dmesg\n' >>"$LOG"
fi

section "Windows scheduled-task read-only evidence"
if command -v powershell.exe >/dev/null 2>&1; then
  # Standard task names only. Never include task action/command arguments or
  # raw event messages; the event's numeric result/PID and timestamp suffice.
  if ! timeout --kill-after=1s 4s powershell.exe -NoProfile -NonInteractive -Command '
    $ErrorActionPreference = "Continue"
    $tasks = @("PB1 KR Prep WSL","PB1 KR AM WSL","PB1 KR Afternoon WSL","PB1 KR Close WSL")
    Get-ScheduledTask -TaskName $tasks -ErrorAction SilentlyContinue |
      ForEach-Object {
        $i = $_ | Get-ScheduledTaskInfo
        [PSCustomObject]@{TaskName=$_.TaskName; State=$_.State; LastRunTime=$i.LastRunTime;
          LastTaskResult=$i.LastTaskResult; NextRunTime=$i.NextRunTime; NumberOfMissedRuns=$i.NumberOfMissedRuns}
      } | Format-Table -AutoSize
    try {
      Get-WinEvent -FilterHashtable @{LogName="Microsoft-Windows-TaskScheduler/Operational";
        StartTime=(Get-Date).AddHours(-36); Id=100,101,102,111,129,200,201,202,203} -ErrorAction Stop |
        ForEach-Object {
          $event = $_
          $values = @{}
          ([xml]$event.ToXml()).Event.EventData.Data | ForEach-Object { $values[$_.Name] = [string]$_."#text" }
          $task = ([string]$values["TaskName"]).TrimStart("\")
          if ($tasks -contains $task) {
            $result = [string]$values["ResultCode"]; $pidValue = [string]$values["ProcessID"]
            if ($result -notmatch "^(0x[0-9a-fA-F]+|-?[0-9]+)$") { $result = "unknown" }
            if ($pidValue -notmatch "^[0-9]+$") { $pidValue = "unknown" }
            [PSCustomObject]@{TimeCreated=$event.TimeCreated; Id=$event.Id; TaskName=$task;
              ResultCode=$result; ProcessID=$pidValue}
          }
        } | Select-Object -First 100 | Format-Table -AutoSize
    } catch { Write-Output ("Task history unavailable: " + $_.Exception.GetType().Name); exit 2 }
  ' >>"$LOG" 2>&1; then
    PARTIAL=1
    printf 'Windows task history unavailable or timed out.\n' >>"$LOG"
  fi
else
  PARTIAL=1
  printf 'PowerShell unavailable in this environment.\n' >>"$LOG"
fi

section "operator conclusion pending"
printf '%s\n' \
  'Exit 137 alone means the caller observed signal-related 128+9=137.' \
  'OOM, cgroup kill, manual termination, scheduler cancellation, and external timeouts are alternatives.' \
  'Do not declare any one cause without timestamp-matched process, kernel and task evidence.' >>"$LOG"

printf '[KR_EXIT137][EVIDENCE_SAVED] path=%s partial=%s\n' "$LOG" "$PARTIAL"
exit "$PARTIAL"
