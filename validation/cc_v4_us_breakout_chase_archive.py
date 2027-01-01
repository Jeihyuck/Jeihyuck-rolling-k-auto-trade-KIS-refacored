"""Export exact old signed synthetic decisions from untouched approved source.
No persisted historical contracts are mutated; this is a disposable fixture.
"""
import hashlib,json,os
from pathlib import Path
import cc_v4_us_breakout_chase_baseline as b
from trader.us.entry_exit_contract import build_us_entry_exit_contract,verify_us_entry_exit_contract
from trader.us.entry_timing.opportunity import _verify_timing_signal_and_binding
assert b.ARM=="da"
path=Path(os.environ["CHASE_ARCHIVE"]);assert path.resolve().is_relative_to(Path(os.environ["RUNNER_TEMP"]).resolve()) and not path.exists()
legacy=[]
for c in b.rs[:3]:
    check,intent=b.signed(c["d"],float(c["limit"]),c["fresh"])
    assert check==(True,"TIMING_FRESH_PRICE_CONFIRMED")
    intent["entry_style_selected"]="ENTRY_BREAKOUT"
    proof=intent["meta"]["us_entry_opportunity_v1"]
    assert _verify_timing_signal_and_binding(intent,proof) and "breakout_pivot_exact" not in proof["facts"]
    contract=build_us_entry_exit_contract(intent);assert verify_us_entry_exit_contract(contract)
    legacy.append(dict(pivot=c["pivot"],intent=intent,contract=contract,fresh=dict(last=c["fresh"]["last"],bid=c["fresh"]["bid"],ask=c["fresh"]["ask"],received_at=b.NOW.timestamp()+1)))
non_breakout={style:b.decision(style,b.original.sample_quote(),{}) for style in ("ENTRY_PULLBACK","ENTRY_MOMENTUM","ENTRY_VCP","TQQQ_INFINITE")}
raw=b.canonical(dict(synthetic=True,order_authority=False,source_blob="c3ed8b699641274ab6d9c95cff1cadcd4ce4a0b2",legacy=legacy,non_breakout=non_breakout))
path.write_text(raw)
print("BREAKOUT_ARCHIVE_EXACT",hashlib.sha256(path.read_bytes()).hexdigest(),len(legacy),flush=True)
