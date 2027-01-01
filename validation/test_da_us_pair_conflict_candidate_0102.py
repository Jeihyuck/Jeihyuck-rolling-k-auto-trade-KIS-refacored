"""Exact original DA #695/#820 collector path; synthetic raw native frames only."""
import asyncio,os,sys,json
from datetime import datetime,timezone
from unittest.mock import patch
from test_us_20261229_ws_pair_miss_evidence import USCollectorPairMissEvidence
from test_us_native_ws_source_clock_20261231 import native_frame
from trader.marketdata.us_native_trade_clock import proven_native_us_collector_quote
from trader.marketdata import us_ws_collector as collector

def guard(e,a):
    if e in {"socket.connect","socket.connect_ex","socket.getaddrinfo","socket.sendto","subprocess.Popen","os.system","os.exec","os.spawn","os.posix_spawn"}:raise RuntimeError("NO_EXTERNAL_IO")
sys.addaudithook(guard)
assert os.environ["GITHUB_ACTIONS"]=="true" and os.environ["ALLOW_REAL_ORDER"]=="0"
now=datetime(2026,1,5,14,30,1,tzinfo=timezone.utc).timestamp()
arm=sys.argv[1]
assert arm in ("old","candidate")
for label,fields_prefix,expected in (
    ("helper",["DNASREGN"],True),("plain",["DNAS","REGN"],True),
    ("same",["DNAS","DNASREGN"],True),("same_full",["DNASREGN","DNASREGN"],True),
    ("wrong",["DNYSREGN"],False),("wrong_legacy",["DNYS","REGN"],False),
    ("conflict_prefix",["DNAS","DNYSREGN"],True),
    ("conflict_full",["DNASREGN","DNYSREGN"],True),
    ("ticker_conflict",["DNASREGN","DNASZZZZ"],False),
):
    if arm=="candidate" and label.startswith("conflict_"):expected=False
    p=USCollectorPairMissEvidence("test_known_wrong_exchange_fails_closed_in_both_single_and_batch")
    p.setUp()
    try:
        svc=p.service
        svc._connected.set();svc._connection_generation="wire-generation-one"
        # Exact original collector reply creates requested pair; native ACK via actual message parser.
        with patch("trader.marketdata.kis_ws_price.time.time",return_value=now):
            q,reason=p.quote();assert q is None and reason=="SUBSCRIBE_PENDING"
            key=(svc.US_TR_ID,"DNASREGN")
            asyncio.run(svc._handle_message(None,json.dumps(dict(header=dict(tr_id=key[0],tr_key=key[1]),body=dict(rt_cd="0")))))
            assert key in svc._broker_subscriptions_acked and p.quote()==(None,"NO_FIRST_QUOTE")
            fields=fields_prefix+native_frame()[1:]
            assert len(fields)==(26 if len(fields_prefix)==2 else 25)
            asyncio.run(svc._handle_message(None,"0|HDFSCNT0|1|"+"^".join(fields)))
            quote,reason=p.quote()
            many=collector.get_quotes_many([("REGN","NASDAQ")],env="practice")
            original_ipc=collector._send_request
            with patch.object(collector,"_send_request",side_effect=lambda env,payload,timeout_sec,total_budget=False:original_ipc(env,payload,timeout_sec=timeout_sec)):
                strict=collector.get_quotes_many([("REGN","NASDAQ")],env="practice",require_native_clock=True)
            assert (("REGN","NASDAQ") in strict)==expected
            assert (quote is not None)==expected and (("REGN","NASDAQ") in many)==expected,(label,reason,many)
            if expected:
                assert reason=="OK" and quote["symbol"]=="REGN" and quote["exchange"]=="NASDAQ"
                assert quote["received_at"]==now and quote["native_exchange_epoch"]==now-1
                assert proven_native_us_collector_quote(quote,symbol="REGN",exchange="NASDAQ",
                    expected_collector_generation="g",expected_connection_generation="wire-generation-one",now_epoch=now)
            else:
                assert reason==("NO_FIRST_QUOTE" if label=="ticker_conflict" or label.startswith("conflict_") else "EXCHANGE_MISMATCH"),(label,reason)
            print("DA695_PAIR_CANDIDATE "+json.dumps(dict(arm=arm,case=label,accepted=expected,reason=reason,
                prefix=fields_prefix,actual_pair=(None if quote is None else [quote["symbol"],quote["exchange"]]),
                native_clock_proven=expected,ipc=len(p.ipc_calls),auth=False,orders=0)),flush=True)
    finally:p.doCleanups()

# Two simultaneous subscribed pairs and same-width mixed bundles. Positive source
# snapshot remains immutable on a rejected record; invalid record is not a
# current source refresh nor permission to erase prior accepted observations.
def ack_and_request(p,symbol,exchange,prefix):
    assert p.quote(symbol=symbol,exchange=exchange)==(None,"SUBSCRIBE_PENDING")
    key=(p.service.US_TR_ID,prefix+symbol)
    asyncio.run(p.service._handle_message(None,json.dumps(dict(header=dict(tr_id=key[0],tr_key=key[1]),body=dict(rt_cd="0")))))
    assert key in p.service._broker_subscriptions_acked
    assert p.quote(symbol=symbol,exchange=exchange)==(None,"NO_FIRST_QUOTE")
def row(prefix,px=101):
    f=prefix+native_frame()[1:]
    shift=1 if len(prefix)==2 else 0
    f[10+shift]=str(px);f[14+shift]=str(px-.1);f[15+shift]=str(px+.1)
    return f
def bundle(p,rows):
    assert len(set(map(len,rows)))==1
    asyncio.run(p.service._handle_message(None,"0|HDFSCNT0|"+str(len(rows))+"|"+"^".join(x for f in rows for x in f)))
def fresh_fixture():
    p=USCollectorPairMissEvidence("test_known_wrong_exchange_fails_closed_in_both_single_and_batch")
    p.setUp();p.service._connected.set();p.service._connection_generation="wire-generation-one"
    return p
for order in ("bad-first","bad-last"):
    p=fresh_fixture()
    try:
        with patch("trader.marketdata.kis_ws_price.time.time",return_value=now):
            ack_and_request(p,"REGN","NASDAQ","DNAS")
            ack_and_request(p,"ZZZZ","NASDAQ","DNAS")
            ack_and_request(p,"PG","NYSE","DNYS")
            bundle(p,[row(["DNAS","REGN"]),row(["DNAS","ZZZZ"]),row(["DNYS","PG"])])
            r0,_=p.quote();z0,_=p.quote("ZZZZ");p0,_=p.quote("PG","NYSE")
            assert r0["last"]==z0["last"]==p0["last"]==101
            # Explicit ticker conflict with both symbols subscribed to same venue.
            bad=[row(["DNASREGN","DNASZZZZ"],111),row(["DNASREGN","DNYSREGN"],112)]
            good=[row(["DNYS","DNYSPG"],103)]
            bundle(p,bad+good if order=="bad-first" else good+bad)
            r1,_=p.quote();z1,_=p.quote("ZZZZ");p1,_=p.quote("PG","NYSE")
            assert p1["last"]==103 and p1["exchange"]=="NYSE"
            if arm=="candidate": assert r1==r0 and z1==z0
            else: assert (r1["last"],z1["last"])==(112,111)
            # Coherent full and plain legacy pairs retain behavior; newer genuine row only.
            bundle(p,[row(["DNASREGN","REGN"],104),row(["DNAS","DNASZZZZ"],105)])
            r2,_=p.quote();z2,_=p.quote("ZZZZ")
            assert (r2["last"],z2["last"])==(104,105)
            assert all(q["native_exchange_epoch"]==now-1 and q["received_at"]==now for q in (r1,z1,p1,r2,z2))
            print("DA695_PAIR_DUAL "+json.dumps(dict(arm=arm,order=order,prior_unchanged=(r1==r0 and z1==z0),healthy=103,recovered=[104,105],auth=False,orders=0)),flush=True)
    finally:p.doCleanups()
# Noncanonical first field already falls back to explicit second venue in DA;
# normalized first used for contradiction-only rejection, never a new venue.
for first in (" dnasREGN","dnasREGN"," DNASREGN "):
    p=fresh_fixture()
    try:
        with patch("trader.marketdata.kis_ws_price.time.time",return_value=now):
            ack_and_request(p,"REGN","NYSE","DNYS")
            bundle(p,[row([first,"DNYSREGN"],111)])
            q,reason=p.quote(exchange="NYSE")
            if arm=="old":assert q and q["last"]==111 and q["exchange"]=="NYSE"
            else:assert q is None and reason=="NO_FIRST_QUOTE"
            bundle(p,[row(["DNYS","REGN"],104)])
            assert p.quote(exchange="NYSE")[0]["last"]==104
            print("DA695_PAIR_NONCANONICAL "+json.dumps(dict(arm=arm,first=first,accepted=q is not None,recovered=104,auth=False,orders=0)),flush=True)
    finally:p.doCleanups()
