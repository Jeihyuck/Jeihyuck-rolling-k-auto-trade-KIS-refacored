"""Actual bounded AF_UNIX collector + PG risk snapshot replay; no native orders."""
from __future__ import annotations
from contextlib import contextmanager
from datetime import datetime,timezone
from zoneinfo import ZoneInfo
from threading import Thread,Event
import json,socket,time,statistics
import pytest
import sqlalchemy as sa
from copy import deepcopy
from trader.marketdata.us_native_trade_clock import native_us_trade_clock
from trader.us.data_provider import USDataProvider
from trader.us.pb1.us_exit_engine import prepare_exit_position_snapshots,generate_exit_intents
from trader.us.runner.protection_coverage import ProtectionCoverageEvidence
from tests.us.test_us_atomic_hwm_noop import fixture_db,seed,pos,persisted,comparable,NOW,SYMS,OLD


def native_wire(sym,price,when,*,generation="collector-one",connection="connection-one",
                exchange="NASDAQ",receive=None):
    utc=datetime.fromtimestamp(when,timezone.utc)
    local=utc.astimezone(ZoneInfo("America/New_York"))
    kst=utc.astimezone(ZoneInfo("Asia/Seoul"))
    native=native_us_trade_clock(exchange=exchange,local_day=local.strftime("%Y%m%d"),
         local_time=local.strftime("%H%M%S"),kst_day=kst.strftime("%Y%m%d"),kst_time=kst.strftime("%H%M%S"))
    return dict(native,market="US",symbol=sym,exchange=exchange,last=price,
          bid=price-.01,ask=price+.01,source="KIS_WEBSOCKET_COLLECTOR",
          source_identity="KIS_WS_PARSED_SYMBOL",quality="fresh",received_at=receive or when+.1,
          ws_connection_generation=connection,collector_generation=generation)


def original_quote(sym,price,*,seconds=8):
    native=native_wire(sym,price,int(time.time())-seconds)
    return dict(native,last=str(price),asof_epoch=native["received_at"],
              native_quote_symbol=sym,native_quote_exchange=native["exchange"],
              native_quote_source_identity=native["source_identity"])


@contextmanager
def collector(tmp_path,monkeypatch,prices,*,mutate=lambda q:q,delay=0):
    from trader.marketdata import us_ws_collector as ws
    address=tmp_path/"test.sock"
    address.unlink(missing_ok=True)
    sock=socket.socket(socket.AF_UNIX,socket.SOCK_STREAM)
    sock.bind(str(address));sock.listen(32);sock.settimeout(.01)
    stop=Event();seen=[]
    monkeypatch.setattr(ws,"socket_path",lambda *a:address)
    monkeypatch.setattr(ws,"_account_identity",lambda *a:"fixture")
    monkeypatch.setattr(ws,"enabled",lambda:True)
    def serve():
        while not stop.is_set():
            try:
                conn,_=sock.accept()
            except (OSError,TimeoutError):continue
            with conn:
                conn.settimeout(.1)
                try:
                    raw=b""
                    while b"\n" not in raw:
                        part=conn.recv(4096)
                        if not part:break
                        raw+=part
                    req=json.loads(raw)
                    symbol=req["symbol"];seen.append(symbol)
                    assert req["cmd"]=="QUOTE"
                    now=time.time()
                    q=mutate(native_wire(symbol,prices[symbol],int(now)-1,receive=now))
                    if delay:time.sleep(delay)
                    conn.sendall((json.dumps({"status":"OK","quote":q,"generation":q["collector_generation"]})+"\n").encode())
                except (OSError,KeyError,ValueError):pass
    thread=Thread(target=serve,daemon=True);thread.start()
    try:yield seen
    finally:stop.set();thread.join(1);sock.close();address.unlink(missing_ok=True)


def provider(monkeypatch):
    p=USDataProvider(offline=False,env="practice")
    monkeypatch.setattr(p,"_offline",False)
    monkeypatch.setattr(p,"_get_client",lambda:pytest.fail("No KIS client or REST in refresh"))
    return p


@pytest.mark.parametrize("mutation", [
    {"ws_connection_generation":"wrong"},{"collector_generation":"wrong"},
    {"native_exchange_time_source":"RECEIPT"},{"native_local_time":None},
    {"bid":9999},{"exchange":"NYSE"},{"symbol":"WRONG"},
    {"native_exchange_epoch":1},
])
def test_stale_original_cannot_be_upgraded_by_bad_native_proof(tmp_path,monkeypatch,mutation):
    p=provider(monkeypatch)
    original=original_quote("AAA",100)
    with collector(tmp_path,monkeypatch,{"AAA":110},mutate=lambda q:dict(q,**mutation)) as seen:
        chosen,proof=p.refresh_native_exit_quote(original,"AAA","NASDAQ",monotonic_deadline=time.monotonic()+.05)
        assert chosen is original and proof is None
        assert seen==["AAA"]


def test_bounded_refresh_no_relabel_missing_proof_and_new_price(tmp_path,monkeypatch):
    p=provider(monkeypatch);original=original_quote("AAA",100)
    with collector(tmp_path,monkeypatch,{"AAA":95}) as seen:
        chosen,proof=p.refresh_native_exit_quote(original,"AAA","NASDAQ",monotonic_deadline=time.monotonic()+.05)
        assert float(chosen["last"])==95 and proof is not None
        assert chosen["asof_epoch"]==proof["received_at"] and chosen["native_exchange_epoch"]<chosen["asof_epoch"]
        assert seen==["AAA"]
        for original_bad in (dict(original,native_exchange_epoch=None),dict(original,source="KIS_LIVE")):
            keep,no=p.refresh_native_exit_quote(original_bad,"AAA","NASDAQ",monotonic_deadline=time.monotonic()+.05)
            assert keep is original_bad and no is None
        assert seen==["AAA"]
    with collector(tmp_path,monkeypatch,{"AAA":95},delay=.15) as seen:
        start=time.monotonic()
        keep,no=p.refresh_native_exit_quote(original,"AAA","NASDAQ",monotonic_deadline=start+.05)
        assert keep is original and no is None and time.monotonic()-start<.12
        assert seen==["AAA"]



def native_orders_fixture(engine):
    # Empty but present authoritative order table, not an exception-driven
    # fallback. No order is ever created in this replay.
    with engine.begin() as conn:
        conn.execute(sa.text("""CREATE TABLE us_orders (
            id TEXT PRIMARY KEY,symbol TEXT,side TEXT,trade_date DATE,status TEXT,
            dry_run BOOLEAN,trading_epoch_id TEXT,updated_at TIMESTAMPTZ,created_at TIMESTAMPTZ
        )"""))

def dist(values):
    x=sorted(values)
    return dict(mean=statistics.mean(x),p50=statistics.median(x),p95=x[(95*len(x)+99)//100-1],max=max(x))


def test_actual_pg_snapshot_and_protection_policy_replay(tmp_path,monkeypatch):
    for k,v in {"WSL_RUN_MARKET":"US","KIS_ENV":"practice","US_ORDER_ARMED":"1",
                 "US_SHARED_KIS_LIMITER_ENABLED":"1","US_EXIT_QUOTE_PREFETCH_ENABLED":"1",
                 "US_EXIT_QUOTE_PREFETCH_WORKERS":"4","US_EXIT_READY_FIRST_ENABLED":"0"}.items():
        monkeypatch.setenv(k,v)
    monkeypatch.setattr("trader.us.protective_stop_obligation.record_confirmed_stop",lambda *a,**k:True)
    with fixture_db() as (engine,_):
        native_orders_fixture(engine)
        monkeypatch.setenv("US_EXIT_QUOTE_PREFETCH_ENABLED","1")  # fixture defaults to nonprefetch
        for n in (5,10,15):
            symbols=SYMS[:n];prices={s:(121.5,113,99.5,92.5,96.5)[i%5] for i,s in enumerate(symbols)}
            p=provider(monkeypatch)
            def original_reader(symbol,exchange,**kw):
                quote=original_quote(symbol,prices[symbol])
                assert exchange=="NASDAQ"
                return quote
            monkeypatch.setattr(p,"get_isolated_exit_quote",original_reader)
            observed={False:[],True:[]};counts=[]
            with collector(tmp_path,monkeypatch,prices) as seen:
                for rep in range(22):
                    pair={}
                    for enabled in ((False,True) if rep%2==0 else (True,False)):
                        monkeypatch.setenv("US_EXIT_NATIVE_WS_REFRESH_ENABLED","1" if enabled else "0")
                        seed(engine,symbols,high=120.0)
                        start=time.monotonic();before=len(seen)
                        rows=[dict(pos(s),exchange="NASDAQ",opened_at=OLD) for s in symbols]
                        ro=ProtectionCoverageEvidence(rows,authoritative=True,observed_mono=start,env="practice",full_roster=True)
                        snaps=prepare_exit_position_snapshots(rows,p,NOW)
                        decisions=[]
                        def observe(row,outcome,when):
                            decisions.append((row["symbol"],outcome))
                            ro.evaluated(row,outcome=outcome,completed_mono=when,now_epoch=time.time())
                        intents=generate_exit_intents([],provider=None,now=NOW,prepared_snapshots=snaps,
                             include_trend_time=False,on_protection_evaluated=observe)
                        elapsed=(time.monotonic()-start)*1000
                        result=ro.result()
                        native_proofs=sum(bool(r["exit_quote_evidence"].get("native_clock_proof")) for r in snaps)
                        pair[enabled]=(persisted(engine),[comparable(r) for r in snaps],decisions,
                                      [(i["symbol"],i.get("qty"),i.get("exit_type"),i.get("exit_reason")) for i in intents],
                                      native_proofs,len(seen)-before,elapsed)
                        if rep:
                            observed[enabled].append(elapsed)
                            if enabled:counts.append((native_proofs,len(seen)-before))
                    old,new=pair[False],pair[True]
                    assert old[:4]==new[:4]  # unchanged prices: risk/position/strategy decisions identical
                    assert old[3], "actual existing SELL intent must survive both paths"
                    assert old[4:6]==(0,0)
                    # Shared prefetch cohort is preserved: no refresh while
                    # any original quote is unresolved. Once resolved, all
                    # later holding observations may use the eligible IPC.
                    assert 0<new[4]==new[5]<=n
                    assert new[5]>0
                print("US_NATIVE_REFRESH_ACTUAL_IPC_PG",dict(holdings=n,pairs=21,
                     baseline=dist(observed[False]),candidate=dist(observed[True]),
                     paired_added_ms=dist([b-a for a,b in zip(observed[False],observed[True])]),
                     counts=counts))


def test_retained_receipt_only_never_upgrades_native_coverage():
    row=pos("AAA")
    now=time.time()
    row.update(resolved_current_price=100,resolved_entry_price=100,
        exit_quote_evidence=dict(price=100,source="KIS_WEBSOCKET_COLLECTOR",quality="fresh",
                                 asof_epoch=now-.10,native_clock_required=True,native_clock_proof=None))
    observer=ProtectionCoverageEvidence([row],authoritative=True,observed_mono=1,env="practice",full_roster=True)
    observer.evaluated(row,outcome="HOLD",completed_mono=2,now_epoch=now)
    assert observer.result()["evaluations"][0]["status"]=="UNKNOWN_INPUT"
    row["exit_quote_evidence"]["native_clock_proof"]=native_wire("AAA",100,int(now)-1,receive=now-.10)
    observer.evaluated(row,outcome="HOLD",completed_mono=3,now_epoch=now)
    assert observer.result()["evaluations"][-1]["status"]=="VALID_EVALUATION"
    observer.evaluated(row,outcome="HOLD",completed_mono=4,now_epoch=now+7)
    assert observer.result()["evaluations"][-1]["status"]=="UNKNOWN_INPUT"


def test_changed_native_price_reaches_exact_existing_policy_once(tmp_path,monkeypatch):
    for k,v in {"US_SHARED_KIS_LIMITER_ENABLED":"1","US_EXIT_QUOTE_PREFETCH_WORKERS":"2",
                "US_EXIT_READY_FIRST_ENABLED":"0"}.items():monkeypatch.setenv(k,v)
    monkeypatch.setattr("trader.us.protective_stop_obligation.record_confirmed_stop",lambda *a,**k:True)
    # Select already-complete Futures deterministically for changed-price
    # acceptance. The separate real concurrent fixture exercises cohort
    # and timeout behavior; policy and native IPC here still execute.
    from concurrent.futures import Future
    class EagerExecutor:
        def __init__(self,**kwargs):pass
        def submit(self,fn,*a,**kw):
            result=Future()
            try:result.set_result(fn(*a,**kw))
            except Exception as exc:result.set_exception(exc)
            return result
        def shutdown(self,**kw):pass
    monkeypatch.setattr("concurrent.futures.ThreadPoolExecutor",EagerExecutor)
    with fixture_db() as (engine,_):
        native_orders_fixture(engine)
        monkeypatch.setenv("US_EXIT_QUOTE_PREFETCH_ENABLED","1")
        symbols=SYMS[:2]
        prices={s:92.5 for s in symbols}
        p=provider(monkeypatch)
        pair={}
        with collector(tmp_path,monkeypatch,prices) as seen:
            for enabled in (False,True):
                monkeypatch.setenv("US_EXIT_NATIVE_WS_REFRESH_ENABLED","1" if enabled else "0")
                seed(engine,symbols,high=120.0)
                monkeypatch.setattr(p,"get_isolated_exit_quote",
                    lambda symbol,exchange,**kw:original_quote(symbol,100 if enabled else prices[symbol]))
                rows=[dict(pos(s),opened_at=OLD) for s in symbols]
                snaps=prepare_exit_position_snapshots(rows,p,NOW)
                intents=generate_exit_intents([],provider=None,now=NOW,prepared_snapshots=snaps,include_trend_time=False)
                pair[enabled]=(persisted(engine),[comparable(r) for r in snaps],
                    [(i["symbol"],i.get("qty"),i.get("exit_type"),i.get("exit_reason")) for i in intents])
                assert all(r["resolved_current_price"]==92.5 for r in snaps)
            assert pair[False]==pair[True] and pair[False][2]
            assert seen==symbols


def test_pending_quote_cohort_never_spends_refresh_budget(tmp_path,monkeypatch):
    for k,v in {"WSL_RUN_MARKET":"US","KIS_ENV":"practice","US_ORDER_ARMED":"1",
                "US_SHARED_KIS_LIMITER_ENABLED":"1","US_EXIT_QUOTE_PREFETCH_ENABLED":"1",
                "US_EXIT_QUOTE_PREFETCH_WORKERS":"2","US_EXIT_QUOTE_PREFETCH_DEADLINE_SEC":".2",
                "US_EXIT_READY_FIRST_ENABLED":"0","US_EXIT_NATIVE_WS_REFRESH_ENABLED":"1"}.items():
        monkeypatch.setenv(k,v)
    monkeypatch.setattr("trader.us.stop_policy_revision.attach_approved_revisions",lambda p:p)
    p=provider(monkeypatch);release=Event()
    def reader(symbol,exchange,**kw):
        if symbol=="SLOW":release.wait(1)
        return original_quote(symbol,100)
    monkeypatch.setattr(p,"get_isolated_exit_quote",reader)
    positions=[dict(symbol=s,exchange="NASDAQ",entry_price=0,strategy_owner="US_STANDARD")
               for s in ("FAST","SLOW")]
    with collector(tmp_path,monkeypatch,{"FAST":95,"SLOW":95}) as seen:
        try:snaps=prepare_exit_position_snapshots(positions,p,NOW)
        finally:release.set()
        assert [r["symbol"] for r in snaps]==["FAST"]
        assert not seen
        assert snaps[0]["resolved_current_price"]==100
        assert snaps[0]["exit_quote_evidence"]["native_clock_required"] is True
        assert snaps[0]["exit_quote_evidence"]["native_clock_proof"] is None


@pytest.mark.parametrize("count",[5,10,15,16])
def test_strict_native_batch_actual_parser_ipc_size_and_negatives(tmp_path,monkeypatch,count):
    """Genuine native HDFSCNT0 wire and actual _handle/_reply/get_quotes_many.
    No native network/account/order. Exact proof compared with legacy client.
    """
    import asyncio,uuid
    from trader.marketdata import kis_ws_price,us_ws_collector as ws
    from trader.marketdata.us_native_trade_clock import proven_native_us_collector_quote
    symbols=("AAPL MSFT NVDA AMZN GOOGL META TSLA AMD MRVL QCOM AVGO ORCL CRM IBM INTC GD").split()[:count]
    pairs=[(s,"NASDAQ" if s!="GD" else "NYSE") for s in symbols]
    for key,val in {"KIS_WS_PRICE_TEST_ENABLE":"1","KIS_WS_PRICE_ENABLED":"1",
          "KIS_HTTP_ENABLED":"1","US_KIS_HTTP_ENABLED":"1","STRATEGY_MODE":"LIVE","US_WS_COLLECTOR_ENABLED":"1"}.items():
        monkeypatch.setenv(key,val)
    for key in ("KIS_EXPLICIT_OFFLINE","DIAG_KIS_CALLS_ENABLED","MINERVINI_ONLY","US_PREP_SCAN_NO_WS"):
        monkeypatch.delenv(key,raising=False)
    service=kis_ws_price.KisWebSocketPriceService()
    service._connected.set();connection="W"*128;service._connection_generation=connection;generation="C"*128
    monkeypatch.setattr(service,"_ensure_started",lambda:None)
    monkeypatch.setattr(ws,"_account_identity",lambda *a:"fixture")
    addr=tmp_path/"native-batch.sock"
    monkeypatch.setattr(ws,"socket_path",lambda *a:addr)
    sock=socket.socket(socket.AF_UNIX,socket.SOCK_STREAM);sock.bind(str(addr));sock.listen(32);sock.settimeout(.05)
    stopped=Event();sizes=[];requests=[];failures=[]
    actual_reply=ws._reply
    def observed_reply(req,**kw):
        response=actual_reply(req,**kw)
        requests.append(dict(req));sizes.append(len(json.dumps(response,separators=(",",":"),default=str).encode())+1)
        return response
    monkeypatch.setattr(ws,"_reply",observed_reply)
    def serve():
        while not stopped.is_set():
            try:conn,_=sock.accept()
            except (OSError,TimeoutError):continue
            try:
                with conn:ws._handle(conn,env="practice",generation=generation,service=service)
            except (OSError,ValueError,TypeError,RuntimeError) as exc:failures.append(type(exc).__name__)
    thread=Thread(target=serve,daemon=True);thread.start()
    async def publish(epoch):
        utc=datetime.fromtimestamp(epoch,timezone.utc)
        local=utc.astimezone(ZoneInfo("America/New_York"));kst=utc.astimezone(ZoneInfo("Asia/Seoul"))
        frames=[]
        for i,(symbol,exchange) in enumerate(pairs):
            assert service.subscribe_us(symbol,exchange)
            key=service.us_subscription_key(symbol,exchange)
            await service._handle_message(None,json.dumps({"header":{"tr_id":service.US_TR_ID,"tr_key":key},"body":{"rt_cd":"0"}}))
            px=100.+i/100
            row=[key,"4",local.strftime("%Y%m%d"),local.strftime("%Y%m%d"),local.strftime("%H%M%S"),
                 kst.strftime("%Y%m%d"),kst.strftime("%H%M%S"),str(px),str(px+.25),str(px-.05),
                 str(px),"2","0","0",str(px-.01),str(px+.01)]
            row+=["0"]*(25-len(row));frames.append("^".join(row))
        await service._handle_message(None,"0|"+service.US_TR_ID+"|"+str(len(frames))+"|"+"^".join(frames))
    try:
        elapsed={False:[],True:[]};strict_sizes=[]
        # Same raw quotes, same requested identities and prices. Native
        # strict adds provenance bytes and may cost more; record all samples.
        for rep in range(11):
            asyncio.run(publish(time.time()))
            for strict in ((False,True) if rep%2==0 else (True,False)):
                t=time.perf_counter()
                q=ws.get_quotes_many(pairs,env="practice",max_age_sec=5,require_native_clock=strict,timeout_sec=.2)
                wall=time.perf_counter()-t
                assert set(q)==set(pairs) and wall<.2,(len(q),wall)
                if strict:
                    assert all(proven_native_us_collector_quote(row,symbol=key[0],exchange=key[1],
                        expected_collector_generation=generation,expected_connection_generation=connection) for key,row in q.items())
                    assert sizes[-1]<=16384;strict_sizes.append(sizes[-1])
                    assert requests[-1]["require_native_clock"] is True
                else:
                    assert "require_native_clock" not in requests[-1] and sizes[-1]<=8192
                    assert all(set(row)=={"last","received_at","stale","suspect","source","collector_generation"} for row in q.values())
                if rep:elapsed[strict].append(wall*1000)
        asyncio.run(publish(time.time()-20))
        old=ws.get_quotes_many(pairs,env="practice",max_age_sec=5)
        assert len(old)==count and not ws.get_quotes_many(pairs,env="practice",max_age_sec=5,require_native_clock=True)
        service._connection_generation=""
        asyncio.run(publish(time.time()))
        assert not ws.get_quotes_many(pairs,env="practice",max_age_sec=5,require_native_clock=True)
        service._connection_generation=connection
        asyncio.run(publish(time.time()))
        read=service.get_us_quote_with_status;calls=[0]
        def mixed(*a,**kw):
            q=read(*a,**kw);calls[0]+=1
            if calls[0]==2:service._connection_generation="new-connection"
            return q
        with monkeypatch.context() as m:
            m.setattr(service,"get_us_quote_with_status",mixed)
            assert not ws.get_quotes_many(pairs,env="practice",max_age_sec=5,require_native_clock=True)
        assert calls[0]>=2
        service._connection_generation="X"*129
        asyncio.run(publish(time.time()))
        assert not ws.get_quotes_many(pairs,env="practice",max_age_sec=5,require_native_clock=True)
        service._connection_generation=connection
        asyncio.run(publish(time.time()))
        assert len(ws.get_quotes_many(pairs,env="practice",max_age_sec=5,require_native_clock=True))==count
        assert not failures,failures
        print("US_NATIVE_STRICT_BATCH="+json.dumps(dict(count=count,legacy=dist(elapsed[False]),strict=dist(elapsed[True]),
              max_strict_bytes=max(strict_sizes),stale_native_rejected=count,unknown_generation_rejected=count,
              mixed_generation_rejected=count,oversize_generation_rejected=True),sort_keys=True))
    finally:
        stopped.set();sock.close();thread.join(1)


@pytest.mark.parametrize("mode",["truncated","slow_partial","malformed","oversize","legacy_reply"])
def test_strict_native_batch_old_or_partial_ipc_never_proves_native(tmp_path,monkeypatch,mode):
    from trader.marketdata import us_ws_collector as ws
    addr=tmp_path/"bad-batch.sock";sock=socket.socket(socket.AF_UNIX,socket.SOCK_STREAM)
    sock.bind(str(addr));sock.listen(1)
    monkeypatch.setattr(ws,"socket_path",lambda *a:addr)
    monkeypatch.setattr(ws,"_account_identity",lambda *a:"fixture")
    monkeypatch.setattr(ws,"enabled",lambda:True)
    legacy=dict(status="OK",generation="g",quotes=[dict(symbol="AAA",exchange="NASDAQ",
                quote=dict(last=100,received_at=time.time(),stale=False,suspect=False))])
    def serve():
        try:
            with sock.accept()[0] as conn:
                conn.recv(4096)
                if mode in {"truncated","slow_partial"}:
                    conn.sendall(b'{"status":"OK"')
                    if mode=="slow_partial":time.sleep(.15)
                elif mode=="malformed":conn.sendall(b'{not-json}'+bytes([10]))
                elif mode=="oversize":conn.sendall(b'X'*16385+bytes([10]))
                else:conn.sendall(json.dumps(legacy).encode()+bytes([10]))
        except OSError:pass
        finally:sock.close()
    thread=Thread(target=serve,daemon=True);thread.start()
    try:
        t=time.perf_counter()
        assert ws.get_quotes_many([("AAA","NASDAQ")],env="practice",max_age_sec=5,require_native_clock=True,timeout_sec=.05)=={}
        elapsed=time.perf_counter()-t
        assert elapsed<.2,elapsed
        print("US_NATIVE_STRICT_BATCH_INVALID="+json.dumps(dict(mode=mode,elapsed_sec=elapsed)))
    finally:thread.join(1)


def test_legacy_batch_keeps_existing_transport_call_shape(monkeypatch):
    from trader.marketdata import us_ws_collector as ws
    monkeypatch.setattr(ws,"enabled",lambda:True)
    calls=[]
    def legacy_send(env,payload,*,timeout_sec):
        calls.append((env,payload,timeout_sec))
        return {"status":"OK","generation":"legacy","quotes":[{"symbol":"AAA","exchange":"NASDAQ",
            "quote":{"last":100,"received_at":time.time(),"stale":False,"suspect":False}}]}
    monkeypatch.setattr(ws,"_send_request",legacy_send)
    quote=ws.get_quotes_many([("AAA","NASDAQ")],env="practice",max_age_sec=5)
    assert quote[("AAA","NASDAQ")]["last"]==100
    assert len(calls)==1 and "require_native_clock" not in calls[0][1]
