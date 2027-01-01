"""Actual V4 exact native multi-subscribed bundle baseline/correction fixture."""
import os,sys,json
from decimal import Decimal
from datetime import timedelta
from test_isolated_ws_supervisor import SupervisorTest,ack,trade
from trader.compact_core_v4.native_ws_ingress import NativeSubscription
def guard(e,a):
    if e in {"socket.connect","socket.connect_ex","socket.getaddrinfo","socket.sendto","subprocess.Popen","os.system","os.exec","os.spawn","os.posix_spawn"}:raise RuntimeError("NO_EXTERNAL_IO")
sys.addaudithook(guard)
assert os.environ["GITHUB_ACTIONS"]=="true" and os.environ["ALLOW_REAL_ORDER"]=="0"
arm=sys.argv[1];assert arm in ("old","candidate")
for order in ("bad-first","bad-last"):
    p=SupervisorTest("test_actual_frame_path_timeout_retry_no_unproven_trade");p.setUp()
    try:
        subs=[NativeSubscription("AAPL","NASDAQ"),NativeSubscription("ZZZZ","NASDAQ"),NativeSubscription("IBM","NYSE"),NativeSubscription("AMEXX","AMEX")]
        s=p.make(subs=subs);assert s.start(**p.flags)
        tick=0.
        for sub in subs:
            tick+=1
            key=s.send_step(now_mono=tick);assert key==sub.key("US")
            assert p.feed(s,ack(key),tick+.1).status=="ACK"
        def r(first,second,px=203.5):
            f=[first,second]+trade(("HDFSCNT0","DNASAAPL")).split("|",3)[-1].split("^")[1:]
            f[11]=str(px);f[15]=str(px-.1);f[16]=str(px+.1)
            return f
        def bundle(rows):
            assert len(set(map(len,rows)))==1
            return "0|HDFSCNT0|"+str(len(rows))+"|"+"^".join(x for f in rows for x in f)
        def read(symbol):
            return p.gate.read(p.scope,symbol,**p.fresh)
        tick+=1
        q=p.feed(s,bundle([r("DNAS","AAPL"),r("DNAS","ZZZZ"),r("DNYS","IBM"),r("DAMS","AMEXX")]),tick)
        assert q.status=="TRADE" and len(q.quotes)==4
        old={sub.symbol:read(sub.symbol) for sub in subs}
        assert all(x and x.last==Decimal("203.5") for x in old.values())
        # Explicit venue and explicit full-ticker conflicts, valid NYSE sibling.
        bad=[r("DNASAAPL","DNYS"+"AAPL",211),r("DNASAAPL","DNASZZZZ",212),r(" dnasAAPL","DNYS"+"AAPL",213),r("DAMS","DNASAMEXX",214)]
        good=[r("DNYS","DNYSIBM",205)]
        tick+=1;q=p.feed(s,bundle(bad+good if order=="bad-first" else good+bad),tick)
        # Old rejects full conflicting ticker/invalid first wire prefix at ingress,
        # but accepted explicit venue aliases in otherwise correct first field.
        assert {x.event.symbol for x in q.quotes}==({"AAPL","IBM","AMEXX"} if arm=="old" else {"IBM"})
        assert read("ZZZZ")==old["ZZZZ"] and read("IBM").last==Decimal(205)
        if arm=="candidate":assert read("AAPL")==old["AAPL"] and read("AMEXX")==old["AMEXX"]
        else:assert read("AAPL").last==Decimal(211) and read("AMEXX").last==Decimal(214)
        tick+=1;q=p.feed(s,bundle([r("DNASAAPL","AAPL",206),r("DNAS","DNASZZZZ",207),r("DAMS","DAMSAMEXX",208)]),tick)
        assert len(q.quotes)==3 and {read(x).last for x in ("AAPL","ZZZZ","AMEXX")}=={Decimal(206),Decimal(207),Decimal(208)}
        assert all(read(x.symbol).event.source_at==old[x.symbol].event.source_at and read(x.symbol).event.observed_at==old[x.symbol].event.observed_at for x in subs)
        assert s.stop()
        print("US695_PAIR_DUAL "+json.dumps(dict(arm=arm,order=order,prior_unchanged=arm=="candidate",healthy=205,recovered=[206,207,208],auth=False,orders=0)),flush=True)
    finally:p.tearDown()
