"""Exact prior 2562 signed malformed boundary comparison, synthetic only."""
import os,sys,json,hashlib
from copy import deepcopy
from decimal import Decimal,InvalidOperation,localcontext
from datetime import datetime
from zoneinfo import ZoneInfo
assert os.environ["GITHUB_ACTIONS"]=="true" and os.environ["DRY_RUN"]=="1" and os.environ["ALLOW_REAL_ORDER"]=="0"
def guard(e,a):
    if e in {"socket.connect","socket.connect_ex","socket.getaddrinfo","socket.sendto","subprocess.Popen","os.system","os.exec","os.spawn","os.posix_spawn"}:raise RuntimeError("no external network or process")
sys.addaudithook(guard)
from trader.us.entry_timing.opportunity import evaluate_price_opportunity,attach_opportunity_proof,pre_submit_timing_check,_verify_timing_signal_and_binding
import test_us_price_aware_opening_entry_20261029 as original
now=datetime(2026,10,28,10,5,tzinfo=ZoneInfo("America/New_York"));day=original.DAY
quote=original.sample_quote(95.76,95.71,95.76)
args=dict(style="ENTRY_BREAKOUT",trade_date=day,now_et=now,verified_bars=original.sample_bars(),quote=quote,
    prep=dict(breakout_pivot_price=95.0,timing_target_reference=100))
d=evaluate_price_opportunity(**args);assert d["state"]=="READY" and d["max_entry_price"]==95.76
fresh=dict(last=95.76,bid=95.71,ask="95.76000000000000001",received_at=now.timestamp()+1)
def signed(dec,price):
    i=dict(symbol="AMGN",side="BUY",strategy_owner="US_STANDARD",position_action="NEW_POSITION_BUY",client_order_key="fixture-breakout",
        position_lifecycle_id="ENTRY:US_STANDARD:AMGN",limit_price=price,meta={})
    attach_opportunity_proof(i,dec,mode="ENFORCE",decision_epoch=now.timestamp())
    assert _verify_timing_signal_and_binding(i,i["meta"]["us_entry_opportunity_v1"])
    return pre_submit_timing_check(i,now_epoch=now.timestamp()+2,fresh_ws_quote=fresh)
assert signed(d,95.76)==(True,"TIMING_FRESH_PRICE_CONFIRMED")
assert evaluate_price_opportunity(**(args|{"quote":quote|{"ask":fresh["ask"]}}))["state"]=="READY"
bad=deepcopy(d);bad.pop("evidence_sha256");bad["max_entry_price"]=1e100
bad["evidence_sha256"]=hashlib.sha256(json.dumps(bad,sort_keys=True,separators=(",",":"),allow_nan=False).encode()).hexdigest()
try:
    signed(bad,1e100)
except InvalidOperation:
    raised=True
else:raised=False
assert raised
tiny=evaluate_price_opportunity(**(args|dict(quote=original.sample_quote(95.50,95.45,95.50),prep=dict(breakout_pivot_price=95.5,timing_target_reference=100),max_chase=5e-324)))
assert tiny["state"]=="READY"
with localcontext() as ctx:
    ctx.prec=768
    exact=Decimal("95.5")*(Decimal(1)+Decimal(str(5e-324)))
assert Decimal(tiny["facts"]["breakout_chase_ceiling_exact"])<exact
print("BREAKOUT_PRIOR_MALFORMED",json.dumps(dict(synthetic=True,raw_ask_above_confirmed=True,raw_ask_above_ready=True,huge_price_quantize_exception=True,
    tiny_chase_product_rounded=True,actual_orders=0),sort_keys=True),flush=True)
