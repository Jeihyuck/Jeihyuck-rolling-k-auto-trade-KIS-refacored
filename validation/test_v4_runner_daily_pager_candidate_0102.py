"""Exact current V4 Runner feature comparison of original and corrected source cache envelopes."""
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
DAY=date(2026,11,5);NOW=datetime(2026,11,5,14,tzinfo=timezone.utc);scope=Scope("US","practice:fixture",DAY,"e")
old_da,fixed_da,old_v4,fixed_v4=[json.loads(Path(p).read_text()) for p in sys.argv[1:]]
assert old_da==old_v4 and fixed_da==fixed_v4 and set(old_da)==set(fixed_da)
bad={"conflict_overlap","conflict_same_page","alias_conflict","earlier_malformed"}
from trader.us.pb1.swing_runner_exit_v3 import chandelier_from_verified_completed_bars
for case in old_da:
    for symbol in ("PG","REGN"):
        old=old_da[case][symbol];fixed=fixed_da[case][symbol]
        rejected=symbol=="REGN" and case in bad
        assert old is not None and (fixed is None)==rejected
        if not rejected:assert old==fixed # exact same file content/SHA
        contract=build_us_entry_exit_contract(dict(symbol=symbol,position_action="NEW_POSITION_BUY",
            strategy_owner="US_STANDARD",book="SWING_BOOK",horizon="SWING_CARRY"))
        assert contract["version"]==US_SWING_V3_CONTRACT_VERSION and verify_us_entry_exit_contract(contract)
        x=dict(scope=scope,symbol=symbol,exchange="NYSE" if symbol=="PG" else "NASDAQ",contract=contract,verified_original_source=True,now=NOW)
        left=build_runner_daily_feature(**x,cache=old);right=build_runner_daily_feature(**x,cache=fixed)
        assert left and left.verified and (right is None)==rejected
        l=left.evidence(scope,symbol,x["exchange"],contract["sha256"],NOW)
        assert l==chandelier_from_verified_completed_bars(old["bars"],decision_date=DAY.isoformat())
        if right:
            r=right.evidence(scope,symbol,x["exchange"],contract["sha256"],NOW);assert r==l
        else:r=None
        assert build_runner_daily_feature(**dict(x,verified_original_source=False),cache=old) is None
        print("ATR_PAGER_V4_CONSUMER "+json.dumps(dict(case=case,symbol=symbol,denied_fresh=rejected,
            old_atr=l["atr14"],new_atr=None if r is None else r["atr14"],old_stop=l["stop"],
            old_two=l["two_completed_below_stop"],new_two=None if r is None else r["two_completed_below_stop"],auth=False,orders=0),sort_keys=True),flush=True)
