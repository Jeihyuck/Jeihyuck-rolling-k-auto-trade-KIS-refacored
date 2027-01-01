"""Actual native DA collector normal path latency only; synthetic source, no network."""
import asyncio,os,sys,json,hashlib
from time import perf_counter_ns,process_time_ns
from datetime import datetime,timezone
from unittest.mock import patch
from test_us_20261229_ws_pair_miss_evidence import USCollectorPairMissEvidence
from test_us_native_ws_source_clock_20261231 import native_frame
from trader.marketdata import us_ws_collector as collector
def guard(e,a):
    if e in {"socket.connect","socket.connect_ex","socket.getaddrinfo","socket.sendto","subprocess.Popen","os.system","os.exec","os.spawn","os.posix_spawn"}:raise RuntimeError("NO_EXTERNAL_IO")
sys.addaudithook(guard)
assert os.environ["GITHUB_ACTIONS"]=="true" and os.environ["ALLOW_REAL_ORDER"]=="0"
n=int(sys.argv[1]);arm=sys.argv[2];slot=int(sys.argv[3]);assert n in (5,10,15) and arm in ("old","candidate")
p=USCollectorPairMissEvidence("test_known_wrong_exchange_fails_closed_in_both_single_and_batch");p.setUp()
try:
    s=p.service;s._connected.set();s._connection_generation="wire-generation-one"
    now=datetime(2026,1,5,14,30,1,tzinfo=timezone.utc).timestamp()
    pairs=[("H%02d"%i,"NASDAQ" if i%2==0 else "NYSE") for i in range(n)]+[("C%02d"%i,"AMEX" if i%2==0 else "NASDAQ") for i in range(8)]
    prefixes={"NASDAQ":"DNAS","NYSE":"DNYS","AMEX":"DAMS"}
    with patch("trader.marketdata.kis_ws_price.time.time",return_value=now):
        for symbol,ex in pairs:
            assert p.quote(symbol,ex)==(None,"SUBSCRIBE_PENDING")
            key=(s.US_TR_ID,prefixes[ex]+symbol)
            asyncio.run(s._handle_message(None,json.dumps(dict(header=dict(tr_id=key[0],tr_key=key[1]),body=dict(rt_cd="0")))))
        original_ipc=collector._send_request
        with patch.object(collector,"_send_request",side_effect=lambda env,payload,timeout_sec,total_budget=False:original_ipc(env,payload,timeout_sec=timeout_sec)):
            def one():
                for mode in (0,1,2):
                    rows=[]
                    for sym,ex in pairs:
                        prefix=prefixes[ex]
                        fields=([prefix+sym] if mode==0 else [prefix,sym] if mode==1 else [prefix,prefix+sym])+native_frame()[1:]
                        rows.append(fields)
                    for start in range(0,len(rows),16):
                        chunk=rows[start:start+16]
                        asyncio.run(s._handle_message(None,"0|HDFSCNT0|"+str(len(chunk))+"|"+"^".join(x for f in chunk for x in f)))
                    combined={}
                    for start in range(0,len(pairs),16):
                        part=pairs[start:start+16]
                        combined.update(collector.get_quotes_many(part,env="practice",require_native_clock=True))
                    assert set(combined)==set(pairs)
                    for pair in pairs:
                        q,st=p.quote(*pair);assert st=="OK" and q["native_exchange_epoch"]==now-1
                        assert q["last"]==combined[pair]["last"]==101
                return [(sym,ex,combined[(sym,ex)]["last"],combined[(sym,ex)]["native_exchange_epoch"],combined[(sym,ex)]["received_at"]) for sym,ex in pairs]
            initial=one()
            before=len(p.ipc_calls);start=perf_counter_ns();cpu=process_time_ns()
            for _ in range(20):assert one()==initial
            wall=(perf_counter_ns()-start)/1e6;cpu=(process_time_ns()-cpu)/1e6
            print("DA695_PAIR_COST "+json.dumps(dict(n=n,arm=arm,slot=slot,wall_ms=wall,cpu_ms=cpu,
                ipc=len(p.ipc_calls)-before,rows=len(pairs)*3*20,result_sha=hashlib.sha256(json.dumps(initial).encode()).hexdigest(),
                auth=False,orders=0)),flush=True)
finally:p.doCleanups()
