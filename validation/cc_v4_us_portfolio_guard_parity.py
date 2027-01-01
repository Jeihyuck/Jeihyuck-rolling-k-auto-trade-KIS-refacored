"""#390 distinct signed US portfolio-giveback source baseline, no order authority.

Both original/current pure functions see identical immutable synthetic
fixture inputs. The original PG lifecycle/native-boundary fixtures are
separate existing tests; this baseline never creates a new guard episode or
uses the current V4 generic reservation path for a portfolio action.
"""
import os,sys,json,hashlib,copy
from datetime import datetime,timedelta
from decimal import Decimal
from pathlib import Path
from dataclasses import replace
import unittest
assert os.environ["GITHUB_ACTIONS"]=="true" and os.environ["ALLOW_REAL_ORDER"]=="0" and os.environ["DRY_RUN"]=="1"
assert os.environ.get("US_PORTFOLIO_GUARD_ACTIVE","0")=="0"
def guard(e,a):
    if e in {"socket.connect","socket.connect_ex","socket.getaddrinfo","socket.sendto","subprocess.Popen","os.system","os.exec","os.spawn","os.posix_spawn"}:raise RuntimeError("NO_REAL_NETWORK_OR_PROCESS")
sys.addaudithook(guard)
from trader.us.portfolio_profit_guard import (
    verify_portfolio_policy,verified_sleeve_pnl,triggered_stage,plan_verified_guard_sell,policy_digest,
)
import test_us_20261123_portfolio_profit_guard_policy_math as math_fixture
FILE=Path(os.environ["PORT_GUARD_BASELINE"]);assert FILE.resolve().is_relative_to(Path(os.environ["RUNNER_TEMP"]).resolve())
MODE=os.environ["PORT_GUARD_MODE"]
def canon(x):return json.dumps(x,sort_keys=True,separators=(",",":"),allow_nan=False,default=str)
def sha(s):return hashlib.sha256(s.encode()).hexdigest()
def marker(m,x):print(m+" "+canon(x),flush=True)

def original_inputs():
    # Exact checked-in original `math_fixture` synthetic signed policy and
    # native-shaped economics. All input choices explicitly fixture-defined;
    # no operating HMAC key, broker receipts or current portfolio inferred.
    policy=math_fixture._policy()
    fills=[math_fixture._fill("KO","BUY",10,"100","101"),
        math_fixture._fill("KO","SELL",5,"110","102"),
        math_fixture._fill("PG","BUY",2,"50","103"),
        math_fixture._fill("PG","SELL",2,"60","104")]
    snapshots=[]
    for label,mark in (("hwm","106"),("stage1","101"),("stage2","95")):
        snapshots.append(dict(label=label,positions=[math_fixture._position(qty=5,mark=mark)]))
    # Original math/priority fixtures use an explicit frozen reference,
    # independent from current executable bid. This is a predeclared synthetic
    # mathematical vector, not a new durable episode or native authority.
    positions=[
        {**math_fixture._position("KO",qty=10,mark="70"),"position_cycle_id":"ko-cycle","verified_entry_usd":"100"},
        {**math_fixture._position("PG",qty=6,mark="100"),"position_cycle_id":"pg-cycle","verified_entry_usd":"95"},
        {**math_fixture._position("TQQQ",qty=50,mark="100"),"position_cycle_id":"tqqq-cycle","verified_entry_usd":"120","strategy_owner":"TQQQ_INFINITE"},
    ]
    return dict(synthetic=True,broker_authenticated=False,order_authority=False,policy=policy,fills=fills,snapshots=snapshots,
        scope=dict(account=math_fixture.ACCOUNT,epoch=math_fixture.EPOCH,portfolio=math_fixture.PORT,stamp=math_fixture.STAMP.isoformat()),
        plan=dict(positions=positions,reference_exposure="1600",prices={"ko-cycle":"100","pg-cycle":"100","tqqq-cycle":"100"}))

def suite(x):
    scope=x["scope"];stamp=datetime.fromisoformat(scope["stamp"])
    assert x["synthetic"] and not x["broker_authenticated"] and not x["order_authority"]
    def verify(doc,**kw):
        return verify_portfolio_policy(doc,signing_key=math_fixture.KEY,account_hash=scope["account"],trading_epoch_id=scope["epoch"],
            portfolio_epoch_id=scope["portfolio"],now_utc=stamp,**kw)
    body,proof=verify(x["policy"]);assert proof==policy_digest(x["policy"])
    def pnl(fills,positions,**override):
        args=dict(snapshot_at=stamp,account_hash=scope["account"],trading_epoch_id=scope["epoch"],quote_ttl_sec=Decimal("5"),
            max_skew_sec=Decimal("3"),broker_full_balance_verified=True,broker_cash_ledger_complete=True,cash_events=[])|override
        return verified_sleeve_pnl(fills,positions,**args)
    rows=[];hwm=None
    for s in x["snapshots"]:
        value,amounts=pnl(x["fills"],s["positions"])
        assert value==pnl(list(reversed(x["fills"])),s["positions"])[0]
        if hwm is None:hwm=value
        stage=triggered_stage(pnl=value,hwm=hwm,policy=body)
        rows.append(dict(label=s["label"],pnl=str(value),hwm=str(hwm),stage=stage,amounts=amounts))
    assert [(r["label"],r["pnl"],r["stage"]) for r in rows]==[("hwm","100",0),("stage1","75",1),("stage2","45",2)]
    p=x["plan"]
    def plan(pos,stage,credited="0",excluded=(),prices=None):
        return plan_verified_guard_sell(pos,policy=body,stage_no=stage,reference_exposure_usd=Decimal(p["reference_exposure"]),
            already_reduced_usd=Decimal(credited),excluded_symbols=set(excluded),episode_reference_prices=p["prices"] if prices is None else prices)
    pos=p["positions"];stage1=plan(pos,1);stage2=plan(pos,2,credited="300")
    assert len(stage1)==1 and stage1[0]["symbol"]=="KO" and stage1[0]["qty"]==3 and stage1[0]["planned_reduced_usd"]=="300"
    assert len(stage2)==1 and stage2[0]["symbol"]=="KO" and stage2[0]["qty"]==2 and stage2[0]["planned_reduced_usd"]=="200"
    assert plan(pos,1,credited="320")==[]
    pending=copy.deepcopy(pos);pending[0]["unresolved_sell"]=True
    p2=plan(pending,1,excluded={"KO"});assert p2 and all(z["symbol"]=="PG" for z in p2)
    assert plan([pos[-1]],1)==[]
    denied={}
    def reject(name,fn):
        try:fn()
        except ValueError as e:denied[name]=str(e)
        else:raise AssertionError("unexpected allow: "+name)
    reject("signature",lambda:verify(x["policy"]|{"activation_profit_usd":"1"}))
    reject("scope",lambda:verify_portfolio_policy(x["policy"],signing_key=math_fixture.KEY,account_hash="e"*64,
        trading_epoch_id=scope["epoch"],portfolio_epoch_id=scope["portfolio"],now_utc=stamp))
    reject("expiry",lambda:verify_portfolio_policy(x["policy"],signing_key=math_fixture.KEY,account_hash=scope["account"],
        trading_epoch_id=scope["epoch"],portfolio_epoch_id=scope["portfolio"],now_utc=stamp+timedelta(days=3)))
    reject("balance",lambda:pnl(x["fills"],x["snapshots"][1]["positions"],broker_full_balance_verified=False))
    reject("cash",lambda:pnl(x["fills"],x["snapshots"][1]["positions"],broker_cash_ledger_complete=False))
    stale=[x["snapshots"][1]["positions"][0]|{"quote_asof_utc":(stamp-timedelta(seconds=8)).isoformat()}]
    reject("stale",lambda:pnl(x["fills"],stale))
    reject("quantity",lambda:pnl(x["fills"],[x["snapshots"][1]["positions"][0]|{"holding_qty":6}]))
    reject("duplicate",lambda:pnl(x["fills"]+x["fills"][:1],x["snapshots"][1]["positions"]))
    reject("source",lambda:pnl([x["fills"][0]|{"is_synthetic":True}]+x["fills"][1:],x["snapshots"][1]["positions"]))
    reject("wrong_owner",lambda:pnl(x["fills"]+[x["fills"][0]|{"symbol":"TQQQ","strategy_owner":"TQQQ_INFINITE"}],x["snapshots"][1]["positions"]))
    reject("missing_frozen_reference",lambda:plan(pos,1,prices={"pg-cycle":"100"}))
    assert len(denied)==11
    return dict(policy_sha=proof,rows=rows,stage1=stage1,stage2=stage2,excluded=p2,credited_target_satisfied=True,tqqq_excluded=True,denied=denied)

def structural_v4():
    # Separate actual current isolated V4 runtime object and schema inventory.
    # No claim, reservation, guard action or generic handoff is invoked.
    import sqlalchemy as sa
    from trader.compact_core_v4.us_session_runtime import IsolatedUSSessionRuntime
    from trader.compact_core_v4.buy_preio_fence import IsolatedBuyPreIOFence
    import test_us_session_runtime as original
    class Control(original.MandatoryProtectionRuntime):
        def readonly(self):
            self.start();rt=self.runtime
            assert isinstance(rt,IsolatedUSSessionRuntime) and isinstance(rt._buy_fence,IsolatedBuyPreIOFence)
            public=[n for n in dir(rt) if not n.startswith("_")]
            guard_methods=[n for n in public if "portfolio_guard" in n or "giveback" in n or "portfolio_profit" in n]
            assert not guard_methods
            assert not any("portfolio_guard" in n or "portfolio_profit" in n for n in self.g.metadata.tables)
            assert not any("portfolio_guard" in n or "portfolio_profit" in n for n in rt.metadata.tables)
            # The original generic per-symbol gate exposes ordinary methods,
            # never a signed all-holdings episode/reentry authority.
            assert all(hasattr(rt,n) for n in ("reserve_hard_stop","reserve_soft_stop","reserve_native_runner","reserve_verified_entry","arm_buy","arm_sell"))
            for tab in (self.g.actions,self.g.attempts,self.g.reservations,self.buy.reserved,self.g.dispatch_journal,
                self.g.ack_bindings,self.g.receipts,rt._sell.outcomes,rt._buy.outcomes):
                assert self.count(tab)==0,tab.name
            marker("PORT_GUARD_CURRENT_V4_STRUCTURE",dict(backend=self.engine.dialect.name,explicit_default_off=True,
                guard_methods=guard_methods,guard_tables=0,no_guard_episode=True,no_action=True,no_entry_block_test=True,
                no_generic_route_used=True,no_authority=True,ordinary_routes_retained=True))
    t=Control();t.setUp()
    try:t.readonly()
    finally:t.tearDown();t.doCleanups()

if MODE=="da":
    x=original_inputs();result=suite(x);raw=canon(dict(inputs=x,results=result))
    assert not FILE.exists();FILE.write_text(raw);FILE.with_suffix(".sha256").write_text(sha(raw))
    marker("PORT_GUARD_ORIGINAL_PURE",dict(archive=sha(raw),result=result,synthetic=True,no_order=True))
else:
    assert MODE=="v4"
    raw=FILE.read_text();assert sha(raw)==FILE.with_suffix(".sha256").read_text();x=json.loads(raw)
    actual=suite(x["inputs"]);assert canon(actual)==canon(x["results"])
    marker("PORT_GUARD_CURRENT_V4_PURE",dict(archive=sha(raw),exact_same_inputs_and_results=True,synthetic=True,no_order=True))
    structural_v4()
