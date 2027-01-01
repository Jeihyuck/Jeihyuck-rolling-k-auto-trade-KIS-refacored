"""Independently verify synthetic US forward manifest, exact held pure adapter
then approved direct durable advisories. No #851 worker/apply, entry order or auth.
"""
import copy,json,hashlib,os,sys,unittest,re
from datetime import datetime,timedelta,date,timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from uuid import UUID
from zoneinfo import ZoneInfo
import sqlalchemy as sa
from trader.compact_core_v4.decision_events import Scope,DecisionWorkset,Lane
from trader.compact_core_v4.native_bar_adapter import adapt_verified_bar
from trader.compact_core_v4.completed_bars import IncrementalBarWindow
from trader.us.entry_timing.opportunity import normalize_bars

def canon(x):return json.dumps(x,sort_keys=True,separators=(",",":"),allow_nan=False)
def sha(x):return hashlib.sha256(canon(x).encode()).hexdigest()
def guard(e,a):
    if e in {"socket.connect","socket.connect_ex","socket.getaddrinfo","socket.sendto","subprocess.Popen","os.system","os.exec","os.spawn","os.posix_spawn"}:raise RuntimeError("NO_EXTERNAL_IO")
sys.addaudithook(guard)
NY=ZoneInfo("America/New_York");OPEN=datetime(2026,12,24,9,30,tzinfo=NY);CLOSE=OPEN.replace(hour=13,minute=0)
def stamp(row):
    assert type(row["xymd"]) is type(row["xhms"]) is str and re.fullmatch("[0-9]{8}",row["xymd"]) and re.fullmatch("[0-9]{6}",row["xhms"])
    return datetime.strptime(row["xymd"]+row["xhms"],"%Y%m%d%H%M%S").replace(tzinfo=NY)
def validate_row(code,r,q,i,seen):
    now=OPEN+timedelta(minutes=i+1)
    assert r["request"]==dict(symbol=code,params=dict(AUTH="",EXCD="NAS",SYMB=code,NMIN="1",PINC="0",NEXT="",NREC="120",FILL="",KEYB=""),
        tr_id="HHDFS76950200",endpoint="inquire-time-itemchartprice")
    assert r["simulation"] is True and r["auth"] is r["authority"] is False and r["cont"]==r["next_key"]==""
    assert UUID(r["id"]).version==4 and q["receipt_id"]==r["id"] and q["raw_index"]==0 and q["seq"]==i
    assert r["host_clock_domain"]=="actual_local_host" and type(r["host_monotonic_ns"]) is int and r["host_monotonic_ns"]>0
    assert datetime.fromisoformat(r["requested_at"])<=datetime.fromisoformat(r["host_utc"])<=datetime.fromtimestamp(r["observed_epoch"],timezone.utc)
    assert datetime.fromisoformat(q["store_observed_utc"])>=datetime.fromisoformat(r["host_utc"])
    assert datetime.fromisoformat(r["synthetic_observed"])==datetime.fromisoformat(q["simulated_observed"])==now
    raw=r["raw"]["output2"];assert r["raw"]["rt_cd"]=="0" and sha(r["raw"])==r["raw_sha256"]
    assert len(raw)==i+1 and [stamp(x) for x in raw]==[OPEN+timedelta(minutes=j) for j in range(i,-1,-1)]
    for x in raw[1:]:assert seen[stamp(x).isoformat()]==sha(x)
    x=raw[0];assert sha(x)==q["raw_sha256"] and ("symb" not in x or x["symb"]==code)
    normalized=normalize_bars([x],trade_date="2026-12-24",now_et=now)
    assert len(normalized)==1 and sha(normalized[0])==q["store_row_sha256"]
    b=q["row"];assert b["time_et"]==stamp(x).isoformat()
    assert type(b["volume"]) is int and Decimal(b["volume"])==Decimal(x["evol"])
    for k,rawkey in (("open","open"),("high","high"),("low","low"),("close","last"),("turnover","eamt")):
        assert Decimal(b[k])==Decimal(x[rawkey])==Decimal(str(normalized[0][k]))
    return {stamp(x).isoformat():sha(x)}
def bar_repr(b):
    return [b.event.symbol,b.start.isoformat(),b.event.source_at.isoformat(),b.event.observed_at.isoformat(),b.event.sequence,
        str(b.open),str(b.high),str(b.low),str(b.close),b.volume,None if b.turnover is None else str(b.turnover)]
def read():
    data=json.loads(Path(os.environ["US_FORWARD_FILE"]).read_text())
    assert data["synthetic"] is True and data["authenticated_live"] is data["authority"] is False and data["positive"]==304 and len(data["streams"])==8
    assert data["retired_gets"]==0 and len(data["adverse"])==7
    s=Scope("US",data["scope"]["account"],date.fromisoformat(data["scope"]["day"]),data["scope"]["epoch"])
    assert s.account=="practice:fake:01" and s.epoch=="epoch"
    allr=[];ids=set()
    for st in data["streams"]:
        seen={}
        assert len(st["records"])==len(st["receipts"])==38
        for i,(r,q) in enumerate(zip(st["receipts"],st["records"])):
            assert r["id"] not in ids;ids.add(r["id"]);allr.append(r)
            seen.update(validate_row(st["symbol"],r,q,i,seen))
        assert len(seen)==38
    order=sorted(allr,key=lambda x:x["ordinal"])
    assert [r["ordinal"] for r in order]==list(range(1,305))
    assert all(a["host_monotonic_ns"]<=b["host_monotonic_ns"] and datetime.fromisoformat(a["host_utc"])<=datetime.fromisoformat(b["host_utc"]) for a,b in zip(order,order[1:]))
    # Independently reject coherent metadata edits in same source validator.
    st=data["streams"][0];r=st["receipts"][0];q=st["records"][0]
    for mutation in ({"auth":True},{"cont":"M"},{"host_clock_domain":"foreign"},{"ordinal":-1},{"request":r["request"]|{"endpoint":"foreign"}}):
        if "ordinal" in mutation:continue # global full-manifest ordinal check, not single row
        try:validate_row(st["symbol"],r|mutation,q,0,{})
        except (AssertionError,ValueError,KeyError,TypeError):pass
        else:raise AssertionError("coherent receipt metadata accepted")
    return data,s
def held():
    from trader.compact_core_v4.owned_native_minute_entry import NativeMinuteRecord,NativeMinuteBatch,IsolatedOwnedNativeMinuteEntry
    data,s=read();source=data["scope"]["source"];gen=data["scope"]["generation"];allbars={}
    for st in data["streams"]:
        context=SimpleNamespace(_scope=s,_source=source,_open=OPEN,_close=CLOSE)
        state=SimpleNamespace(last=None,generation=None,window=None)
        records=tuple(NativeMinuteRecord(canon(x["row"]),x["seq"],datetime.fromisoformat(x["simulated_observed"]),True) for x in st["records"])
        batch=NativeMinuteBatch(s,st["symbol"],source,gen,None,records,True,True)
        status,bars=IsolatedOwnedNativeMinuteEntry._make_bars(context,state,st["symbol"],batch,OPEN+timedelta(minutes=38))
        assert status=="NATIVE_MINUTE_VALIDATED" and len(bars)==38
        # Removing first row/generation/proof never qualifies.
        for bad in (NativeMinuteBatch(s,st["symbol"],source,gen,None,records[1:],True,True),
                    NativeMinuteBatch(s,st["symbol"],source,gen,None,records,False,True)):
            status,got=IsolatedOwnedNativeMinuteEntry._make_bars(context,state,st["symbol"],bad,OPEN+timedelta(minutes=38))
            assert got is None and status!="NATIVE_MINUTE_VALIDATED"
        allbars[st["symbol"]]=[bar_repr(b) for b in bars]
    Path(os.environ["US_FORWARD_HELD"]).write_text(canon(allbars))
    print("US_FORWARD_HELD "+canon(dict(symbols=len(allbars),rows=sum(map(len,allbars.values())),sha=sha(allbars),pure_only=True,authority=False)),flush=True)
def current():
    from trader.compact_core_v4.decision_payload import event_identity
    from trader.compact_core_v4.preio_fence import FakeTransport
    from trader.settlement.schema import applications,evidence
    from test_us_session_runtime import MandatoryProtectionRuntime,ack,receipt,at
    data,s=read();expected=json.loads(Path(os.environ["US_FORWARD_HELD"]).read_text());source=data["scope"]["source"];gen=data["scope"]["generation"]
    t=MandatoryProtectionRuntime();t.setUp()
    try:
        t.start(day=s.trading_date);assert t.us==s
        symbols=frozenset(x["symbol"] for x in data["streams"])
        t.work=DecisionWorkset(s,t.work.pb1_holdings,t.work.infinite_holdings,symbols,symbols)
        t.runtime=t.reopen();t.now=OPEN+timedelta(minutes=38)
        with t.engine.begin() as c:
            k=t.runtime._inbox.key(s,Lane.ENTRY)
            assert c.execute(sa.select(sa.func.count()).select_from(t.runtime._inbox.events)).scalar_one()==0
            assert c.execute(t.runtime._inbox.lanes.update().where(t.runtime._inbox.lanes.c.key==k).values(capacity=8)).rowcount==1
        for st in data["streams"]:
            w=IncrementalBarWindow(s,st["symbol"],source,gen,session_open=OPEN,recent_limit=15);bars=[]
            for x in st["records"]:
                b=adapt_verified_bar(x["row"],scope=s,symbol=st["symbol"],source=source,generation=gen,
                    local_sequence=x["seq"],observed_at=datetime.fromisoformat(x["simulated_observed"]),session_open=OPEN,
                    session_close=CLOSE,verified_native_scope=True)
                assert b is not None and w.add(b)=="ADDED";bars.append(b)
            assert [bar_repr(b) for b in bars]==expected[st["symbol"]]
            snap=w.snapshot();assert snap.opening_complete and not snap.coverage_has_gap
            assert t.runtime.offer_bars(((bars[-1],snap),))==("QUEUED",)
            assert t.runtime.offer_bars(((bars[-1],snap),))==("DUPLICATE",)
        claim=t.runtime.claim_next(Lane.ENTRY,term=1);assert claim.status=="CLAIMED"
        assert t.count(t.buy.reserved)==0
        # Existing independent native hard-stop remains available with held
        # ENTRY advisory. No BUY evaluate/size/dispatch or synthetic authority.
        c,args,r=t.put_hard()
        assert t.runtime.reserve_hard_stop(c,**args,**r).status=="LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED"
        p=t.runtime.arm_sell(identity=r["identity"],symbol="A",attempt_id=r["attempt_id"],writer_term=1,
            custody_snapshot_id="snap",verified_fresh_quote=True)
        f=FakeTransport("lost_ack");assert t.runtime.dispatch_sell_fake(p,f,verified_fresh_quote=True)=="FAKE_ACK_LOST"
        assert t.runtime.dispatch_sell_fake(p,f,verified_fresh_quote=True)=="PERMIT_INVALID_OR_SPENT"
        assert ack(t.runtime,r["identity"],"A",r["attempt_id"],r["client_order_key"],"fixture-broker","SELL")=="ACK_BOUND_NO_DISPATCH"
        for q in (4,10):
            obs=receipt(r["identity"],r["client_order_key"],"fixture-broker","SELL",10,q,"93")
            d=t.runtime.receipts.receive(identity=r["identity"],symbol="A",attempt_id=r["attempt_id"],observation=obs,authoritative_fill=True)
            assert t.runtime.receipts.drain(d)==t.runtime.receipts.drain(d)=="APPLIED"
        with t.engine.connect() as c:
            a=c.execute(sa.select(applications.c.applied_qty,applications.c.applied_notional)).one()
            assert a==(10,Decimal(930))
            k=t.runtime._inbox.key(s,Lane.ENTRY)
            states=c.execute(sa.select(t.runtime._inbox.events.c.state).where(t.runtime._inbox.events.c.lane_key==k)).scalars().all()
        assert sorted(states)==["CLAIMED"]+["PENDING"]*7 and t.count(t.buy.reserved)==0
        print("US_FORWARD_CURRENT "+canon(dict(backend=t.engine.dialect.name,rows=304,advisory=8,claimed=1,pending=7,
            entry_orders=0,protection_fake=len(f.requests),protection_qty=10,protection_gross="930",duplicate=0,source_sha256=sha(expected),
            network=0,authority_from_minute=False)),flush=True)
    finally:t.tearDown();t.doCleanups()
if __name__=="__main__":{"held":held,"current":current}[sys.argv[1]]()
