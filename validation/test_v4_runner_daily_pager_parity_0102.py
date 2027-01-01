"""Exact approved V4 Runner daily feature consumes actual original fake-source cache bytes.
The source attestation is fixture-only, never a new operating producer or order authority.
"""
import json,os,sys
from datetime import date,datetime,timedelta,timezone
from pathlib import Path
from trader.compact_core_v4.decision_events import Scope
from trader.compact_core_v4.us_runner_daily import build_runner_daily_feature
from trader.us.entry_exit_contract import build_us_entry_exit_contract,US_SWING_V3_CONTRACT_VERSION,verify_us_entry_exit_contract
assert os.environ["GITHUB_ACTIONS"]=="true" and os.environ["ALLOW_REAL_ORDER"]=="0"
def guard(e,a):
    if e in {"socket.connect","socket.connect_ex","socket.getaddrinfo","socket.sendto","subprocess.Popen","os.system","os.exec","os.spawn","os.posix_spawn"}:raise RuntimeError("NO_EXTERNAL_IO")
sys.addaudithook(guard)
DAY=date(2026,11,5);NOW=datetime(2026,11,5,14,tzinfo=timezone.utc)
scope=Scope("US","practice:fixture",DAY,"e")
a,b=[json.loads(Path(p).read_text()) for p in sys.argv[1:]]
assert a==b
assert set(a)=={"clean","coherent_overlap","conflict_overlap","coherent_same_page","conflict_same_page"}
for case,records in a.items():
    assert set(records)=={"PG","REGN"}
    for symbol,r in records.items():
        contract=build_us_entry_exit_contract(dict(symbol=symbol,position_action="NEW_POSITION_BUY",
            strategy_owner="US_STANDARD",book="SWING_BOOK",horizon="SWING_CARRY"))
        assert contract["version"]==US_SWING_V3_CONTRACT_VERSION and verify_us_entry_exit_contract(contract)
        x=dict(scope=scope,symbol=symbol,exchange="NYSE" if symbol=="PG" else "NASDAQ",
            contract=contract,cache=r["envelope"],verified_original_source=True,now=NOW)
        feature=build_runner_daily_feature(**x)
        assert feature and feature.verified and feature.rows_count==80
        observed=feature.evidence(scope,symbol,x["exchange"],contract["sha256"],NOW)
        assert observed==r["source_chandelier"] and ((observed["atr14"]!=r["clean_chandelier"]["atr14"])==r["changed"])
        assert build_runner_daily_feature(**dict(x,verified_original_source=False)) is None
        assert build_runner_daily_feature(**dict(x,now=NOW+timedelta(days=2))) is None
        assert build_runner_daily_feature(**dict(x,exchange="AMEX")) is None
        print("V4_RUNNER_DAILY_PAGER_PARITY "+json.dumps(dict(case=case,symbol=symbol,valid=True,changed=r["changed"],
            atr=observed["atr14"],stop=observed["stop"],two_completed_below_stop=observed["two_completed_below_stop"],
            clean_stop=r["clean_chandelier"]["stop"],clean_two_completed_below_stop=r["clean_chandelier"]["two_completed_below_stop"],auth=False,orders=0),sort_keys=True),flush=True)
