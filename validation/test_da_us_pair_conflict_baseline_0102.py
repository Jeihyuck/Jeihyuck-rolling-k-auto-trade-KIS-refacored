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
for label,fields_prefix,expected in (
    ("helper",["DNASREGN"],True),("plain",["DNAS","REGN"],True),
    ("same",["DNAS","DNASREGN"],True),("same_full",["DNASREGN","DNASREGN"],True),
    ("wrong",["DNYSREGN"],False),("wrong_legacy",["DNYS","REGN"],False),
    ("conflict_prefix",["DNAS","DNYSREGN"],True),
    ("conflict_full",["DNASREGN","DNYSREGN"],True),
    ("ticker_conflict",["DNASREGN","DNASZZZZ"],False),
):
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
                assert reason==("NO_FIRST_QUOTE" if label=="ticker_conflict" else "EXCHANGE_MISMATCH"),(label,reason)
            print("DA695_PAIR_BASELINE "+json.dumps(dict(case=label,accepted=expected,reason=reason,
                prefix=fields_prefix,actual_pair=(None if quote is None else [quote["symbol"],quote["exchange"]]),
                native_clock_proven=expected,ipc=len(p.ipc_calls),auth=False,orders=0)),flush=True)
    finally:p.doCleanups()
