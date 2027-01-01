"""DA actual independent collector path with contradictory native aliases, no economics.
Synthetic HTTP, synthetic scope/code-pin/ACK wake, actual collector loop/flock/inbox.
"""
from copy import deepcopy
from datetime import datetime,timezone
from types import SimpleNamespace
from contextlib import contextmanager,ExitStack
from unittest.mock import patch
from pathlib import Path
import json,requests,pytest
from trader.us.execution import kis_us_client as clientmod
from trader.us import data_provider as providermod
from trader.us.execution import independent_fill_collector as collector
from trader.us.execution import fill_evidence_inbox as inbox
from trader.us.execution import stage4_code_integrity as codepin
from trader.us.execution import authoritative_reconcile_worker as worker
from trader.us.db import repos
from trader.us.utils.order_no import normalize_us_order_no
DAY="2026-11-04"
ACCOUNT="synthetic-account";EPOCH="synthetic-epoch"
SCOPE=inbox.identity_key(env="practice",account_id=ACCOUNT,epoch_id=EPOCH,trade_date=DAY)
EXACT_SHA="206e2604104f1d5dd9d1e824fb200cf9ad9238f2"

def raw_target():
    return dict(odno="00000123",pdno="TGT",ovrs_excg_cd="NASD",sll_buy_dvsn_cd="01",
        ft_ord_qty="4",ft_ccld_qty="1",nccs_qty="3",ft_ccld_unpr3="93.25",ord_dt="20261104",ord_tmd="233500")

def sibling():
    return raw_target()|dict(odno="00000456",pdno="HEALTHY",ft_ord_qty="2",ft_ccld_qty="2",nccs_qty="0")

CASES=[
 ("coherent",dict(order_no="123",symbol="TGT",side="SELL",exchange="NASD",requested_qty=4,filled_qty=1,remaining_qty=3,avg_price="93.25"),()),
 ("filled",dict(filled_qty=2,remaining_qty=2),("qty","remaining")),
 ("requested",dict(requested_qty=5,remaining_qty=4),("requested","remaining")),
 ("side",dict(side="BUY"),("side",)),
 ("order",dict(order_no="987"),("order",)),
 ("ticker",dict(symbol="OTHER"),("symbol",)),
 ("venue",dict(exchange="NYSE"),("exchange",)),
 ("avg-price",dict(avg_price="94.00"),("price",)),
 ("date",dict(trade_date="20261103"),("date",)),
 ("unknown-native-side",dict(sll_buy_dvsn_cd="99"),("side",)),
]
def projection_normalized(row):
    return dict(order=normalize_us_order_no(row["order_no"]),symbol=row["symbol"],side=row["side"],
        exchange=row["exchange"],qty=row["filled_qty"],requested=row["requested_qty"],
        remaining=row["remaining_qty"],price=row["avg_price"],date=str(row["trade_date"]).replace("-",""))

def projection_fill(row):
    return dict(order=normalize_us_order_no(row["order_no"]),symbol=row["symbol"],side=row["side"],
        exchange=row["exchange"],qty=row["cumulative_filled_qty"],requested=row["requested_qty"],
        remaining=row["remaining_qty"],price=row["avg_price_usd"],date=str(row["raw"].get("ord_dt")).replace("-",""))

class Response:
    def __init__(self,body,cont):self.body=body;self.status_code=200;self.headers={"tr_cont":cont}
    def raise_for_status(self):pass
    def json(self):return deepcopy(self.body)

class VirtualTime:
    def __init__(self):self.value=0.
    def monotonic(self):return self.value
    def sleep(self,seconds):self.value+=seconds

class FixedMarket(datetime):
    @classmethod
    def now(cls,tz=None):
        d=datetime(2026,11,4,15,0,tzinfo=timezone.utc)
        return d.astimezone(tz) if tz else d.replace(tzinfo=None)

class NoDatabase:
    @contextmanager
    def connect(self):
        yield "synthetic-read-only-ack-hint"

def create_client():
    c=object.__new__(clientmod.KisUSClient);c._offline=False;c._env="practice";c.env="practice"
    c._cano="fixture-cano";c._acnt_prdt_cd="01";c._base_url="https://synthetic.invalid"
    c._build_headers=lambda tr_id:{"tr_id":tr_id};c._apply_rate_limit=lambda *a,**k:None
    c._request_budget=lambda:2.;c._stage_max_attempts=1;c.stats={}
    return c

class ActualWire:
    def __init__(self,raw):
        self.raw=deepcopy(raw);self.calls=[];self.context=ExitStack();self.client=create_client()
    def __enter__(self):
        with pytest.raises(RuntimeError,match="OFFLINE_BLOCK"):self.client.get_us_fills_today(DAY)
        self.client._offline=False
        def deny(*a,**k):raise AssertionError("non-fixture transport denied")
        self.context.enter_context(patch.object(clientmod,"kis_http_block_enabled",return_value=False))
        self.context.enter_context(patch.object(requests,"get",side_effect=self.get))
        self.context.enter_context(patch.object(requests,"post",side_effect=deny))
        self.context.enter_context(patch.object(requests.Session,"request",side_effect=deny))
        self.provider=providermod.USDataProvider(offline=False,env="practice");self.provider._client=self.client
        return self
    def __exit__(self,*args):return self.context.__exit__(*args)
    def get(self,url,*,headers,params,timeout):
        assert url=="https://synthetic.invalid/uapi/overseas-stock/v1/trading/inquire-ccnl"
        assert headers["tr_id"]=="VTTS3035R" and timeout==2.
        assert params["PDNO"]==params["OVRS_EXCG_CD"]=="" and params["SLL_BUY_DVSN"]==params["CCLD_NCCS_DVSN"]=="00"
        assert params["ORD_STRT_DT"]=="20261104" and params["ORD_END_DT"]=="20261105"
        part=len(self.calls)%2
        if part:
            assert headers["tr_cont"]=="N" and params["CTX_AREA_NK200"]==params["CTX_AREA_FK200"]=="NEXT"
        else:assert params["CTX_AREA_NK200"]==params["CTX_AREA_FK200"]=="" and "tr_cont" not in headers
        cont="M" if part==0 else "D";cursor="NEXT" if part==0 else ""
        body=dict(rt_cd="0",output=[deepcopy(self.raw if part==0 else sibling())],
            ctx_area_nk200=cursor,ctx_area_fk200=cursor)
        self.calls.append((part,inbox.hashlib.sha256(json.dumps(body,sort_keys=True,separators=(",",":")).encode()).hexdigest()))
        return Response(body,cont)
def actual_collect(path,raw):
    # This is the actual original run_collector loop, not a reconstructed
    # enqueue. External code pin, owner scope and read-only ACK hint are
    # controlled fixture witnesses, not actual authenticated runtime proofs.
    with ActualWire(raw) as w,ExitStack() as stack:
        clock=VirtualTime();pin=[];scope_checks=[];ack_checks=[]
        def get_scope():
            scope_checks.append(1);return dict(account_id=ACCOUNT,trading_epoch_id=EPOCH)
        def code_pin(*,trade_date,expected_sha):
            assert trade_date==DAY and expected_sha==EXACT_SHA
            pin.append(expected_sha);return expected_sha
        def ack_count(*,conn,scope,trade_date):
            assert conn=="synthetic-read-only-ack-hint" and scope["account_id"]==ACCOUNT and trade_date==DAY
            ack_checks.append(1);return 1
        stack.enter_context(patch.dict("os.environ",dict(US_SHARED_KIS_LIMITER_ENABLED="1",US_RECONCILE_WORKER_MODE="WORKER",US_SIGNAL_ONLY="0",US_CODE_SHA=EXACT_SHA)))
        stack.enter_context(patch.object(codepin,"assert_stage4_worker_code_pin",side_effect=code_pin))
        stack.enter_context(patch.object(repos,"_us_execution_claim_scope",side_effect=get_scope))
        stack.enter_context(patch.object(repos,"_get_engine_or_none",return_value=NoDatabase()))
        stack.enter_context(patch.object(worker,"read_scoped_ack_count",side_effect=ack_count))
        stack.enter_context(patch.object(collector,"inbox_path",return_value=path))
        stack.enter_context(patch.object(collector,"time",clock))
        stack.enter_context(patch.object(collector,"datetime",FixedMarket))
        stack.enter_context(patch.object(providermod,"USDataProvider",return_value=w.provider))
        assert collector.collector_should_run(env="practice",trade_date=DAY,now=FixedMarket.now(timezone.utc))
        assert collector.run_collector(env="practice",trade_date=DAY,expected_scope=SCOPE,poll_sec=5,max_runtime_sec=1)==0
        assert len(w.calls)==2 and len(scope_checks)==2 and len(pin)==2 and len(ack_checks)==1
        return w.calls
def read_pending(path):
    db=inbox.connect_inbox(path)
    try:
        assert inbox.pending_evidence_count(db)==1
        row=db.execute("SELECT digest,identity_key,payload,settled_state,committed_at_utc FROM broker_evidence").fetchone()
        assert row[1]==SCOPE and row[3]=="PENDING" and row[4] is None
        return row
    finally:db.close()
def see_without_commit(path,row):
    db=inbox.connect_inbox(path);seen=[]
    try:
        result=inbox.drain_verified_snapshots(db,scope_key=SCOPE,persist=lambda rows:(seen.extend(rows) or {"status":"UNVERIFIED"}))
        assert result["status"]=="SETTLEMENT_UNVERIFIED" and result["settled"]==0 and result["remaining"]==1
        assert inbox.pending_evidence_count(db)==1 and len(seen)==2
        assert all(v["filled_at"] is None and v["broker_executed_at"] is None for v in seen)
        assert db.execute("SELECT digest,identity_key,payload,settled_state,committed_at_utc FROM broker_evidence").fetchone()==row
        return seen
    finally:db.close()

@pytest.mark.parametrize("mode,extra,expected",CASES,ids=[x[0] for x in CASES])
def test_original_receipt_alias_disagreement(tmp_path,mode,extra,expected):
    raw=raw_target()|extra
    # Two actual read-only consumers receive the identical native fake body.
    with ActualWire(raw) as w:
        normalized=w.provider.get_today_orders(DAY)
        assert len(normalized)==2 and [x["raw"] for x in normalized]==[raw,sibling()]
        trace=w.calls.copy()
        found=w.provider.get_fills_by_order_no(normalized[0]["order_no"],normalized[0]["symbol"],DAY,
            order_book_snapshot=normalized)
        assert found is not None and len(w.calls)==2
        if mode=="unknown-native-side":
            assert normalized[0]["normalization_result"]=="quarantined"
        else:assert normalized[0]["normalization_result"]=="normalized"
    firstpath=tmp_path/"bad-first.sqlite3"
    assert actual_collect(firstpath,raw)==trace
    badfirst=read_pending(firstpath);stored=json.loads(badfirst[2]);assert len(stored)==2
    assert [x["raw"] for x in stored]==[raw,sibling()]
    assert all(x["fill_evidence_type"]=="KIS_ORDER_CUMULATIVE_ACTUAL" for x in stored)
    seen=see_without_commit(firstpath,badfirst)
    a,b=projection_normalized(normalized[0]),projection_fill(seen[0])
    delta=tuple(k for k in a if a[k]!=b[k])
    assert set(delta)==set(expected)
    assert projection_normalized(normalized[1])==projection_fill(seen[1])
    assert stored[0]["meta"]["is_synthetic"] is False # label only, fixture origin not authenticated
    # Genuine original collector restart with prior clean row, then contradictory
    # raw metadata but same fill economics. Original digest intentionally
    # excludes raw payload, so subsequent duplicate does not store it.
    cleanpath=tmp_path/"clean-first.sqlite3"
    clean_trace=actual_collect(cleanpath,raw_target())
    clean=read_pending(cleanpath);assert json.loads(clean[2])[0]["raw"]==raw_target()
    assert actual_collect(cleanpath,raw)==trace
    after=read_pending(cleanpath);assert after==clean
    assert badfirst[0]==clean[0] and len(clean_trace)==2
    seen2=see_without_commit(cleanpath,after);assert seen2[0]["raw"]==raw_target()
    print("US_RECEIPT_ALIAS_BASELINE "+json.dumps(dict(mode=mode,disagreement=delta,order_status_projection=a,
        collector_projection=b,actual_collector_runs=3,full_fake_gets=8,raw_contradiction_stored_first=bool(expected),raw_payload_retained_first=True,
        raw_change_deduped_after_clean=True,pending_after_reopen=1,economic_callback_success=0,order_authority=False)),flush=True)
