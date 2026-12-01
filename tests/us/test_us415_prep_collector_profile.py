"""US415 WSL PREP must launch GET-only minute collection without order arming."""
import os
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
PREP = ROOT / "scripts/wsl/run-us-prep.sh"
PROFILE = ROOT / "scripts/wsl/us-entry-timing-paper-defaults.sh"


def test_prep_wrapper_sources_minute_profile_before_python_and_keeps_parent_ws_off():
    source = PREP.read_text(encoding="utf-8")
    hook = "source scripts/wsl/us-entry-timing-paper-defaults.sh"
    assert source.count(hook) == 1
    assert source.index('export WSL_RUN_SESSION="prep"') < source.index(hook)
    assert source.index(hook) < source.index('export KIS_WS_PRICE_ENABLED="0"')
    assert source.index('export KIS_WS_PRICE_ENABLED="0"') < source.index(
        "-m trader.us.runner.dispatcher --mode prep")


def test_prep_profile_enables_readonly_collection_but_never_arms_broker():
    env = {
        **os.environ, "KIS_ENV": "practice", "US_PAPER_TRADING_ENABLED": "1",
        "WSL_RUN_SESSION": "prep", "US_OFFLINE": "0", "DRY_RUN": "1",
        "US_RUN_MODE": "PREP", "US_ORDER_ARMED": "0",
        "US_ENTRY_OPPORTUNITY_MODE": "SHADOW",
        "US_LIVE_TRADING_ENABLED": "0", "ALLOW_REAL_ORDER": "0",
        "US_OPENING_OBSERVER_ENABLED": "", "US_WS_COLLECTOR_ENABLED": "",
    }
    # Unset optional defaults to exercise the production first-start path.
    for name in ("US_OPENING_OBSERVER_ENABLED", "US_WS_COLLECTOR_ENABLED",
                 "US_LOCKED_PREP_UNIVERSE_ENABLED", "US_OPENING_OBSERVER_BAR_FETCH_ENABLED"):
        env.pop(name, None)
    script = """source scripts/wsl/us-entry-timing-paper-defaults.sh
printf 'FLAGS=%s,%s,%s,%s,%s,%s,%s,%s' "${US_OPENING_OBSERVER_ENABLED}" "${US_OPENING_OBSERVER_BAR_FETCH_ENABLED}" "${US_WS_COLLECTOR_ENABLED}" "${US_LOCKED_PREP_UNIVERSE_ENABLED}" "${US_ORDER_ARMED}" "${ALLOW_REAL_ORDER}" "${US_ENTRY_OPPORTUNITY_MODE}" "${US_ENTRY_OPPORTUNITY_APPROVED}" """
    result = subprocess.run(["bash", "-c", script], cwd=ROOT, env=env,
                            check=True, capture_output=True, text=True)
    assert "FLAGS=1,1,1,1,0,0,ENFORCE,1" in result.stdout


def test_explicit_prep_off_is_respected():
    env = {**os.environ, "KIS_ENV": "practice", "WSL_RUN_SESSION": "prep",
           "US_OFFLINE": "0", "US_OPENING_OBSERVER_ENABLED": "0",
           "US_ENTRY_OPPORTUNITY_MODE": "OFF",
           "US_ORDER_ARMED": "0"}
    result = subprocess.run(["bash", "-c",
        'source scripts/wsl/us-entry-timing-paper-defaults.sh; '
        'printf "OBSERVER=%s,ORDERS=%s,MODE=%s" "$US_OPENING_OBSERVER_ENABLED" "$US_ORDER_ARMED" "$US_ENTRY_OPPORTUNITY_MODE"'],
        cwd=ROOT, env=env, capture_output=True, text=True, check=True)
    assert "OBSERVER=0,ORDERS=0,MODE=OFF" in result.stdout
