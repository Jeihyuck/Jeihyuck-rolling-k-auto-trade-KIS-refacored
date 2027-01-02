"""Actual native KIS _safe_request boundary with synthetic/fake HTTP only.

No live source, operating account, orders, database, real clock/calendar or
corporate action authority. Source-owner/market proof dates are synthetic;
wall timing is measured independently of the market fixture.
"""
from copy import deepcopy
from dataclasses import replace
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
import json
from statistics import mean, median
from threading import Event, Thread
from time import perf_counter
from types import SimpleNamespace
from zoneinfo import ZoneInfo
import pytest

from test_kr_pb1_kis_http_audit import _api
from trader import kis_wrapper as kw
from trader.kr import us_v3_runner_active as runner
from trader.kr.us_standard_profit_parity import build_new_swing_parity_contract
from trader.compact_core_v4.decision_events import Scope, DecisionWorkset
from trader.compact_core_v4.decision_inputs import bind_quote
from trader.compact_core_v4.native_quote_adapter import adapt_native_quote
from trader.compact_core_v4.kr_selective_tp1_review import (
    KRPreTP1StopHistory, freeze_new_kr_selective_tp1_review, review_kr_selective_tp1,
)
from trader.compact_core_v4.kr_tp1_native_prior_source import (
    KRTP1DayBasis, IsolatedKRTP1PriorSource, _raw_response,
)

DAY=date(2026,9,29);PREV=date(2026,9,28)
NOW=datetime(2026,9,29,0,tzinfo=timezone.utc)
CLOSE=datetime(2026,9,28,6,30,tzinfo=timezone.utc)
SCOPE=Scope("KR","practice:987654321:01",DAY,"isolated-epoch")
SYMBOL="005930";PEER="000660"
UNITS=(100,1000000)
ACTION=("00","0.00","N","")  # synthetic externally qualified metadata; no live code interpretation
BASE="https://openapivts.koreainvestment.com:29443"


def basis(symbol=SYMBOL,**changes):
    return KRTP1DayBasis(**(dict(scope=SCOPE,symbol=symbol,prior_trade_date=PREV,
        completed_session_close_at=CLOSE,calendar_digest="a"*64,calendar_verified=True,
        prior_share_unit=UNITS,current_share_unit=UNITS,prior_action_fields=ACTION,
        basis_authority_digest="b"*64,no_unit_or_corporate_change_verified=True)|changes))


def payload(symbol=SYMBOL,high=76100):
    r=dict(stck_bsop_date=PREV.strftime("%Y%m%d"),stck_oprc="74000",stck_hgpr=str(high),
        stck_lwpr="73000",stck_clpr="75000",flng_cls_code=ACTION[0],prtt_rate=ACTION[1],
        mod_yn=ACTION[2],revl_issu_reas=ACTION[3])
    h=dict(stck_shrn_iscd=symbol,stck_prdy_oprc=r["stck_oprc"],stck_prdy_hgpr=r["stck_hgpr"],
        stck_prdy_lwpr=r["stck_lwpr"],stck_prdy_clpr=r["stck_clpr"],
        stck_fcam=str(UNITS[0]),lstn_stcn=str(UNITS[1]))
    return dict(rt_cd="0",msg_cd="0",output1=h,output2=[r])


def response(body,*,raw=None,headers=None,response_type=SimpleNamespace):
    content=json.dumps(body,separators=(",",":"),ensure_ascii=True).encode() if raw is None else raw
    return response_type(status_code=200,text="",content=content,headers={"tr_cont":"D"} if headers is None else headers,
                         json=lambda: deepcopy(body))


def make_api(mp,body):
    api=_api(mp,body=body)
    mp.setenv("KIS_ENV","practice");mp.setenv("KR_SHARED_HTTP_BUDGET_ENABLED","0")
    mp.setenv("KIS_HTTP_ENABLED","1")
    mp.setattr(kw,"API_BASE_URL",BASE)
    # The fake session boundary has no credentials. Actual _safe_request,
    # native attempt UUID and response handling remain from current source.
    api._headers=lambda tr:{"tr_id":tr}
    api.session.request.return_value=response(body)
    assert api._safe_request.__func__ is kw.KisAPI._safe_request
    return api


def make_source(api,*,symbols=frozenset((SYMBOL,PEER)),clock=lambda:NOW):
    token=object()
    return IsolatedKRTP1PriorSource(kis=api,scope=SCOPE,owner=token,generation="synthetic-g1",
                                 allowed_symbols=symbols,clock=clock),token


def policy(mp,prior,*,bid=78100,symbol=SYMBOL,current_basis=None):
    buy_scope=replace(SCOPE,trading_date=PREV)
    mp.setenv("KR_SWING_US_PROFIT_MODE","ACTIVE_PRACTICE");mp.setenv("KIS_ENV","practice")
    base=build_new_swing_parity_contract(strategy_owner="PB1",exit_policy_family="SWING_STAGED_EXIT",
        trade_horizon="SWING",position_action="NEW_POSITION_BUY",account_id=SCOPE.account,
        trading_epoch_id=SCOPE.epoch,position_cycle_id="cycle",runner_version="US_V3",code=symbol)
    candidate=freeze_new_kr_selective_tp1_review(base=base,buy_scope=buy_scope,environment="practice",
        symbol=symbol,cycle="cycle",entry_style="ENTRY_PULLBACK",original_buy_event_digest="d"*64,
        original_buy_event_at=datetime(2026,9,28,0,tzinfo=timezone.utc),explicitly_selected=True)
    now=NOW+timedelta(seconds=1)
    q=adapt_native_quote(dict(market="KR",symbol=symbol,requested_symbol=symbol,
         source_identity="KIS_WS_PARSED_SYMBOL",source="KIS_WEBSOCKET",shared_generation="g",
         received_at=now.timestamp(),last=bid,bid=bid,ask=bid+100,stck_bsop_date=DAY.strftime("%Y%m%d"),
         stck_cntg_hour=now.astimezone(ZoneInfo("Asia/Seoul")).strftime("%H%M%S")),
         scope=SCOPE,symbol=symbol,expected_generation="g",local_sequence=1)
    assert q is not None
    item=bind_quote(q,DecisionWorkset(SCOPE,frozenset((symbol,)),frozenset(("122630",)),frozenset()))[0]
    stop=KRPreTP1StopHistory(SCOPE,symbol,"cycle",now,True,"e"*64,True,())
    return review_kr_selective_tp1(item,scope=SCOPE,position_cycle_id="cycle",contract=base,candidate=candidate,
        stage_states={},authoritative_position=True,holding_qty=33,orderable_qty=33,verified_entry_price=73000,
        native_decision_price=bid,native_price_field="bid",unresolved_sell=False,priority_clear=True,
        verified_stage_state=True,verified_quote_owner=True,now=now,max_quote_age=timedelta(seconds=5),
        stop_history=stop,prior_daily=prior,expected_prior_date=PREV,current_price_basis_digest=current_basis)


def test_existing_native_adjusted_runner_cache_does_not_establish_prior_tp1_proof(monkeypatch):
    original=payload("999999")
    # Old runner source accepts a recent history rather than the exact last
    # official trading date. Use 24 distinct prior weekdays, deliberately no
    # exact PREV row, with foreign response summary.
    rows=[];d=PREV-timedelta(days=1)
    while len(rows)<24:
        if d.weekday()<5:
            r=deepcopy(original["output2"][0]);r["stck_bsop_date"]=d.strftime("%Y%m%d");rows.append(r)
        d-=timedelta(days=1)
    original["output2"]=rows
    api=make_api(monkeypatch,original);runner._NATIVE_CACHE.clear()
    try:
        bars,src=runner.load_kr_kis_native_completed_daily(kis=api,code=SYMBOL,today=DAY)
        assert src=="kis" and len(bars)==24
        assert max(b["date"] for b in bars)<PREV.isoformat()
        old_call=api.session.request.call_args.kwargs["params"]
        assert old_call["fid_org_adj_prc"]=="0"
        actual_old_response=api.session.request.return_value
        assert len(actual_old_response._nullim_http_request_id)==32
        old_cached=runner.load_kr_kis_native_completed_daily(kis=api,code=SYMBOL,today=DAY)
        assert old_cached==(bars,"kis") and api.session.request.call_count==1
        source,token=make_source(api)
        assert source.read(owner=token,scope=SCOPE,symbol=SYMBOL,basis=basis(),now=NOW) is None
        assert policy(monkeypatch,bars,current_basis=basis().digest()).classification=="FALLBACK"
        with pytest.raises(ValueError,match="ORIGINAL_REQUEST_UNPROVEN"):
            _raw_response(actual_old_response,scope=SCOPE,basis=basis(),symbol=SYMBOL,request=old_call,
                          started=NOW,observed=NOW,generation="synthetic-g1")
        # Even an actual fresh native GET with an old/foreign-shaped response
        # cannot turn it into the exact candidate source.
        assert source.capture(owner=token,phase="PREP",basis=basis())!="KR_TP1_SOURCE_CAPTURED"
        assert api.session.request.call_count==2
        assert api.session.request.call_args.kwargs["params"]["fid_org_adj_prc"]=="1"
        assert source.read(owner=token,scope=SCOPE,symbol=SYMBOL,basis=basis(),now=NOW) is None
    finally:
        runner._NATIVE_CACHE.clear()


def test_exact_original_native_source_into_actual_policy_and_no_protection_tick_get(monkeypatch):
    api=make_api(monkeypatch,payload());s,t=make_source(api)
    b=basis()
    assert s.capture(owner=t,phase="PREP",basis=b)=="KR_TP1_SOURCE_CAPTURED"
    assert api.session.request.call_count==1
    call=api.session.request.call_args
    assert call.args[:2]==("GET",BASE+"/uapi/domestic-stock/v1/quotations/inquire-daily-itemchartprice")
    assert call.kwargs["params"]==dict(fid_cond_mrkt_div_code="J",fid_input_iscd=SYMBOL,
             fid_input_date_1="20260928",fid_input_date_2="20260928",fid_org_adj_prc="1",fid_period_div_code="D")
    proof=s.read(owner=t,scope=SCOPE,symbol=SYMBOL,basis=b,now=NOW)
    assert proof is not None and proof.high==Decimal(76100) and proof.observed_at==NOW
    assert proof.price_basis_digest==b.digest()
    rec=s._captured[SYMBOL];assert rec.request_id==api.session.request.return_value._nullim_http_request_id
    assert policy(monkeypatch,proof,current_basis=b.digest()).classification=="KEEP25"
    full=policy(monkeypatch,proof,bid=76100,current_basis=b.digest())
    assert full.classification=="FULL" and full.target_qty==33 and not full.order_authorized
    assert policy(monkeypatch,proof,current_basis="f"*64).classification=="FALLBACK"
    for _ in range(100):
        assert s.read(owner=t,scope=SCOPE,symbol=SYMBOL,basis=b,now=NOW)==proof
    assert s.capture(owner=t,phase="PROTECTION_TICK",basis=b)=="KR_TP1_SOURCE_INPUT_UNPROVEN"
    assert s.capture(owner=t,phase="SESSION_BOOT",basis=b)=="KR_TP1_SOURCE_ALREADY_ATTEMPTED"
    assert api.session.request.call_count==1


@pytest.mark.parametrize("mutation",[
    "foreign_symbol","missing_summary","missing_prior","future_date","duplicate_date",
    "bad_ohlc","wrong_summary_prior","share_unit_conflict","raw_action_conflict",
    "action_missing","unknown_cont","cursor","bad_rt","duplicate_json_key","raw_missing",
    "native_id_missing","mutated_request",
])
def test_native_adverse_source_never_changes_legacy_target(monkeypatch,mutation):
    b=payload();headers={"tr_cont":"D"};raw=None;rtype=SimpleNamespace
    if mutation=="foreign_symbol":b["output1"]["stck_shrn_iscd"]="999999"
    elif mutation=="missing_summary":b.pop("output1")
    elif mutation=="missing_prior":b["output2"]=[]
    elif mutation=="future_date":b["output2"][0]["stck_bsop_date"]=DAY.strftime("%Y%m%d")
    elif mutation=="duplicate_date":b["output2"].append(deepcopy(b["output2"][0]))
    elif mutation=="bad_ohlc":b["output2"][0]["stck_hgpr"]="72999"
    elif mutation=="wrong_summary_prior":b["output1"]["stck_prdy_hgpr"]="76101"
    elif mutation=="share_unit_conflict":b["output1"]["lstn_stcn"]="500000"
    elif mutation=="raw_action_conflict":b["output2"][0]["prtt_rate"]="200.00"
    elif mutation=="action_missing":b["output2"][0].pop("mod_yn")
    elif mutation=="unknown_cont":headers={"tr_cont":"M"}
    elif mutation=="cursor":b["ctx_area_nk100"]="next"
    elif mutation=="bad_rt":b["rt_cd"]="1";b["msg_cd"]="UNKNOWN"
    elif mutation=="duplicate_json_key":
        raw=json.dumps(b,separators=(",",":")).replace('"rt_cd":"0"','"rt_cd":"1","rt_cd":"0"',1).encode()
    elif mutation=="raw_missing":raw=b""
    elif mutation=="native_id_missing":
        class NoNativeID(SimpleNamespace):
            def __setattr__(self,key,value):
                if key=="_nullim_http_request_id":raise AttributeError("not retained")
                super().__setattr__(key,value)
        rtype=NoNativeID
    api=make_api(monkeypatch,b)
    r=response(b,raw=raw,headers=headers,response_type=rtype)
    if mutation=="mutated_request":
        def native(*a,**kw):
            kw["params"]["fid_org_adj_prc"]="0"
            return r
        api.session.request.side_effect=native
    else:api.session.request.return_value=r
    api._safe_attempts=4  # candidate read cap remains one actual attempt
    s,t=make_source(api);w=basis()
    status=s.capture(owner=t,phase="PREP",basis=w)
    assert status!="KR_TP1_SOURCE_CAPTURED",(mutation,status)
    assert api.session.request.call_count<=1
    p=s.read(owner=t,scope=SCOPE,symbol=SYMBOL,basis=w,now=NOW)
    assert p is None
    review=policy(monkeypatch,p,current_basis=w.digest())
    assert (review.classification,review.target_qty,review.order_authorized)==("FALLBACK",8,False)
    assert s.capture(owner=t,phase="SESSION_BOOT",basis=w)=="KR_TP1_SOURCE_ALREADY_ATTEMPTED"
    assert api.session.request.call_count<=1


def test_unauth_calendar_unit_scope_preclose_and_owner_mismatch_denied_without_get(monkeypatch):
    api=make_api(monkeypatch,payload());s,t=make_source(api);w=basis()
    for adverse in (replace(w,calendar_verified=False),replace(w,no_unit_or_corporate_change_verified=False),
                    replace(w,current_share_unit=(100,2000000)),replace(w,basis_authority_digest="invalid"),
                    replace(w,scope=replace(SCOPE,epoch="different")),replace(w,prior_trade_date=DAY)):
        assert s.capture(owner=t,phase="PREP",basis=adverse)=="KR_TP1_SOURCE_INPUT_UNPROVEN"
    assert s.capture(owner=object(),phase="PREP",basis=w)=="KR_TP1_SOURCE_INPUT_UNPROVEN"
    api.CANO="wrong"
    assert s.capture(owner=t,phase="PREP",basis=w)=="KR_TP1_SOURCE_INPUT_UNPROVEN"
    api.CANO="987654321"
    monkeypatch.setenv("KIS_ENV","real")
    assert s.capture(owner=t,phase="PREP",basis=w)=="KR_TP1_SOURCE_INPUT_UNPROVEN"
    monkeypatch.setenv("KIS_ENV","practice")
    old_source,old_token=make_source(api,clock=lambda:CLOSE-timedelta(seconds=1))
    assert old_source.capture(owner=old_token,phase="PREP",basis=w)=="KR_TP1_SOURCE_PRE_CLOSE_OR_WRONG_DAY"
    assert api.session.request.call_count==0
    assert s.capture(owner=t,phase="PREP",basis=w)=="KR_TP1_SOURCE_CAPTURED"
    assert s.read(owner=t,scope=SCOPE,symbol=SYMBOL,basis=replace(w,basis_authority_digest="f"*64),now=NOW) is None
    assert s.read(owner=t,scope=replace(SCOPE,trading_date=DAY+timedelta(days=1)),symbol=SYMBOL,basis=w,now=NOW) is None
    assert s.read(owner=t,scope=SCOPE,symbol=SYMBOL,basis=w,now=NOW-timedelta(seconds=1)) is None
    api.ACNT_PRDT_CD="02"
    assert s.read(owner=t,scope=SCOPE,symbol=SYMBOL,basis=w,now=NOW) is None
    api.ACNT_PRDT_CD="01"
    assert s.invalidate(owner=t,symbol=SYMBOL) is True
    assert s.read(owner=t,scope=SCOPE,symbol=SYMBOL,basis=w,now=NOW) is None
    assert s.capture(owner=t,phase="SESSION_BOOT",basis=w)=="KR_TP1_SOURCE_OWNER_STOPPED"
    assert api.session.request.call_count==1


def test_paused_real_source_does_not_block_healthy_read_and_stop_invalidates(monkeypatch):
    api=make_api(monkeypatch,payload(PEER));s,t=make_source(api)
    pb=basis(PEER);target=basis()
    assert s.capture(owner=t,phase="PREP",basis=pb)=="KR_TP1_SOURCE_CAPTURED"
    entered=Event();release=Event();result=[]
    def fake_native(*a,**kw):
        entered.set()
        assert release.wait(2)
        return response(payload())
    api.session.request.side_effect=fake_native
    worker=Thread(target=lambda:result.append(s.capture(owner=t,phase="SESSION_BOOT",basis=target)))
    worker.start()
    try:
        assert entered.wait(2)
        assert s.read(owner=t,scope=SCOPE,symbol=SYMBOL,basis=target,now=NOW) is None
        peer=s.read(owner=t,scope=SCOPE,symbol=PEER,basis=pb,now=NOW)
        assert peer is not None
        assert s.capture(owner=t,phase="SESSION_BOOT",basis=target)=="KR_TP1_SOURCE_WORKER_BUSY"
        assert policy(monkeypatch,peer,symbol=PEER,current_basis=pb.digest()).classification=="KEEP25"
        assert s.invalidate(owner=t,symbol=SYMBOL) is True
    finally:
        release.set();worker.join(3)
    assert not worker.is_alive()
    assert result==["KR_TP1_SOURCE_OWNER_OR_RECEIPT_UNPROVEN"]
    assert s.read(owner=t,scope=SCOPE,symbol=SYMBOL,basis=target,now=NOW) is None
    assert s.read(owner=t,scope=SCOPE,symbol=PEER,basis=pb,now=NOW)==peer
    assert s.stop(t) is True
    assert s.read(owner=t,scope=SCOPE,symbol=PEER,basis=pb,now=NOW) is None
    assert api.session.request.call_count==2


@pytest.mark.parametrize("n",[5,10,15])
def test_precaptured_load_read_only_get_counts_and_descriptive_timing(monkeypatch,n):
    symbols=frozenset(f"{i+1:06d}" for i in range(n));api=make_api(monkeypatch,payload())
    def fake_native(*a,**kw):
        return response(payload(kw["params"]["fid_input_iscd"]))
    api.session.request.side_effect=fake_native
    s,t=make_source(api,symbols=symbols);w={x:basis(x) for x in symbols}
    begin=perf_counter()
    for sym in sorted(symbols):
        assert s.capture(owner=t,phase="PREP",basis=w[sym])=="KR_TP1_SOURCE_CAPTURED"
    boot_ms=(perf_counter()-begin)*1000
    assert api.session.request.call_count==n
    assert len({r.request_id for r in s._captured.values()})==n
    samples=[]
    for _ in range(30):
        start=perf_counter()
        for sym in sorted(symbols):
            assert s.read(owner=t,scope=SCOPE,symbol=sym,basis=w[sym],now=NOW) is not None
        samples.append((perf_counter()-start)*1000)
    assert api.session.request.call_count==n
    ordered=sorted(samples)
    p95=ordered[(len(ordered)*95+99)//100-1]
    print(f"KR_TP1_SOURCE_DIAGNOSTIC n={n} boot_fake_GETs={n} boot_wall_ms={boot_ms:.4f} "
          f"read_GETs=0 read30_mean_ms={mean(samples):.4f} p50_ms={median(samples):.4f} "
          f"p95_ms={p95:.4f} max_ms={max(samples):.4f}")
