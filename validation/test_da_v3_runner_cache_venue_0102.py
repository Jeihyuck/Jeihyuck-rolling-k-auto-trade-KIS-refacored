"""Original DA V3 Runner cache/venue read-only actual consumer baseline.
Synthetic account, lifecycle and market time; original fake native daily GET and cache.
No native order, actual account authorization, or operating data.
"""
from pathlib import Path
p=Path(__file__).with_name("test_us_native_daily_pager_conflicts_0102.py")
exec(compile(p.read_text().split("artifact={}")[0],str(p),"exec"))
from trader.us.entry_exit_contract import build_us_entry_exit_contract,verify_us_entry_exit_contract,US_SWING_V3_CONTRACT_VERSION
from trader.us.pb1 import swing_runner_exit_v3 as runner
from trader.us.execution import v3_stage_truth as stages
from trader.us.db import repos
from trader.us.symbols import normalize_us_exchange
import sqlalchemy as sa
def native_row(i):
    # Coherent one high in an actual daily bar, not a duplicate/corrupt pager case.
    result=row(i)
    if i==40:result.update(high="110")
    return result
class VenueSource(Source):
    def __init__(self,venue):
        super().__init__("clean");self.venue=venue
        self.pages["REGN"]=[[native_row(i) for i in range(79,39,-1)],[native_row(i) for i in range(39,-1,-1)]]
        def balance(*,force_refresh):
            assert force_refresh is True;self.balance_calls.append(1)
            return dict(balance_complete=True,balance_authoritative=True,output1=[
                dict(ovrs_pdno="PG",ovrs_excg_cd="NYSE",ovrs_cblc_qty="5"),
                dict(ovrs_pdno="REGN",ovrs_excg_cd=venue,ovrs_cblc_qty="5"),
                dict(ovrs_pdno="TQQQ",ovrs_excg_cd="NASD",ovrs_cblc_qty="9")])
        self.a.get_us_balance=balance
    def transport(self,url,*,headers,params,timeout,**kw):
        assert url=="https://fixture.invalid/uapi/overseas-price/v1/quotations/dailyprice"
        symbol=params["SYMB"];assert symbol in SYMBOLS
        index=sum(x["symbol"]==symbol for x in self.calls);assert index<2
        bymd=(days[-1] if index==0 else days[40]-timedelta(days=1)).strftime("%Y%m%d")
        expected=dict(AUTH="",EXCD="NYS" if symbol=="PG" or self.venue=="NYSE" else "NAS",SYMB=symbol,GUBN="0",BYMD=bymd,MODP="0")
        assert headers=={"tr_id":"HHDFS76240000"} and params==expected and timeout>0
        body=dict(rt_cd="0",output2=self.pages[symbol][index])
        self.calls.append(dict(symbol=symbol,index=index,params=copy.deepcopy(params),sha=digest(body)))
        return Response(body)
def run_source(origin,root,*,expect_valid):
    output=StringIO()
    with patch.object(requests,"get",side_effect=origin.transport),patch.object(requests,"post",side_effect=deny),patch.object(requests.Session,"request",side_effect=deny):
        try:origin.a.get_us_daily_price("REGN","NASDAQ")
        except RuntimeError as exc:assert "OFFLINE_BLOCK" in str(exc)
        else:raise AssertionError("original offline guard")
        assert not origin.calls
        origin.a._offline=False
        with patch.object(kmod,"kis_http_block_enabled",return_value=False),patch.object(kmod,"KisUSClient",side_effect=lambda env:origin.a if env=="practice" else deny()),patch.object(cache,"_ROOT",root),patch.object(cache,"datetime",FixedClock),patch.object(sys,"argv",["prewarm","--trade-date",DAY,"--confirm-practice-readonly"]),redirect_stdout(output):
            status=producer.main()
    result=json.loads(output.getvalue().splitlines()[-1])
    assert origin.balance_calls==[1] and result["orders_submitted"]==result["cancels_submitted"]==0
    if expect_valid:
        assert status==0 and result["status"]=="COMPLETE" and result["checked"]==2 and result["verified"]==2 and len(origin.calls)==4
    else:assert status==43 and result["status"]=="NO_ATR_CACHE" and not origin.calls
    return result
def filename(root,s):return root/"runtime"/"us-v3-atr"/DAY/(s+".json")
def envelope(root,s):
    p=filename(root,s)
    return json.loads(p.read_text()) if p.exists() else None
def position(symbol,exchange):
    life=symbol+"-life"
    p=dict(symbol=symbol,exchange=exchange,position_lifecycle_id=life,position_cycle_id=life,portfolio_epoch_id="portfolio",
           strategy_owner="US_STANDARD",book="SWING_BOOK",horizon="SWING_CARRY",position_action="NEW_POSITION_BUY",qty=5,orderable_qty=5,entry_price=100,
           high_watermark=104,high_watermark_lifecycle_id=life,high_watermark_source="us_position_risk_state",high_watermark_at=(NOW-timedelta(seconds=1)).isoformat(),
           trend=dict(lifecycle_id=life,last_daily_update_trade_date=DAY,trend_data_quality="ok",daily_history_quality="OK",trend_state="HEALTHY"))
    contract=build_us_entry_exit_contract(p)
    assert contract["version"]==US_SWING_V3_CONTRACT_VERSION and verify_us_entry_exit_contract(contract)
    return p,contract
account="fixture-opaque-practice-hash"
engine=sa.create_engine("sqlite://")
with engine.begin() as conn:
    # Minimal disposable schema of columns the exact original read-only query
    # uses; not a reproduction of complete operating DB or real account identity.
    conn.exec_driver_sql("CREATE TABLE us_execution_claims (env TEXT, market TEXT, account_id TEXT, strategy_owner TEXT, lifecycle_id TEXT, position_cycle_id TEXT, portfolio_epoch_id TEXT, action_instance TEXT, action TEXT, action_state TEXT)")
    conn.exec_driver_sql("INSERT INTO us_execution_claims VALUES ('practice','US','foreign','US_STANDARD','REGN-life','REGN-life','portfolio','foreign-sha','RUNNER_FINAL','IN_FLIGHT')")
queries=[]
@sa.event.listens_for(engine,"before_cursor_execute")
def observe(conn,cursor,stmt,params,ctx,many):queries.append(stmt)
def actual_consumer(root,symbol,exchange):
    pos,contract=position(symbol,exchange)
    original=copy.deepcopy(pos)
    before=len(queries)
    with patch.object(cache,"_ROOT",root),patch.object(repos,"_get_engine_or_none",return_value=engine),patch.object(repos,"_us_execution_claim_scope",return_value=dict(env="practice",account_id=account,trading_epoch_id="e")):
        decision=runner.evaluate_v3_from_position(position=pos,current_price=102,now=NOW,contract=contract)
    assert pos==original and len(queries)==before+1 and "SELECT action, action_state FROM us_execution_claims" in queries[-1]
    return decision,contract
cases=[
    ("correct","NASD","NASDAQ","normal",True),
    ("wrong_explicit_source","NYSE","NASDAQ","normal",True),
    ("writer_empty_source","NASD","NASDAQ","empty",True),
    ("writer_malformed_source","NASD","NASDAQ","malformed",True),
    ("unknown_position","NASD",None,"normal",True),
    ("malformed_position","NASD","BOGUS","normal",True),
    ("coherent_position_alias","NASD","NASD","normal",True),
    ("corrupt_digest","NASD","NASDAQ","bad_sha",False),
    ("absent_cache","NASD","NASDAQ","absent",False),
]
artifact={}
for case,source_venue,position_exchange,mode,expect_r3 in cases:
    with tempfile.TemporaryDirectory() as tmp:
        root=Path(tmp);origin=VenueSource(source_venue);run_source(origin,root,expect_valid=True)
        if mode in ("empty","malformed"):
            # Direct original writer seam with the actual coherent native GET
            # payload. The normal launcher rejects unknown roster venue.
            bad="" if mode=="empty" else "MALFORMED"
            cache.write_verified_kis_daily_cache(raw_rows=origin.histories["REGN"],symbol="REGN",exchange=bad,decision_date=DAY,root=root,now=NOW)
        elif mode=="bad_sha":
            d=envelope(root,"REGN");d["exchange"]="NYSE";filename(root,"REGN").write_text(json.dumps(d))
        elif mode=="absent":filename(root,"REGN").unlink()
        target=envelope(root,"REGN");sibling=envelope(root,"PG")
        direct=cache.load_verified_kis_daily_cache(symbol="REGN",decision_date=DAY,root=root,now=NOW)
        assert bool(direct)==expect_r3
        d,contract=actual_consumer(root,"REGN",position_exchange)
        pg,pg_contract=actual_consumer(root,"PG","NYSE")
        assert pg["action"]=="HOLD" and pg["reason"]=="V3_RUNNER_HOLD" and pg["atr_data_quality"]=="KIS_COMPLETED_VERIFIED"
        assert (d["action"]=="SELL")==expect_r3
        if expect_r3:assert d["reason"]=="R3_TWO_CLOSES_CHANDELIER" and d["stage"]=="RUNNER_FINAL" and d["qty"]==5 and d["atr_data_quality"]=="KIS_COMPLETED_VERIFIED"
        else:assert d["reason"]=="V3_RUNNER_HOLD" and d["atr_data_quality"]=="KIS_COMPLETED_CACHE_MISSING_OR_STALE"
        if case=="wrong_explicit_source":
            # Exact ordinary stage gate independently blocks even this bad
            # advisory. Fixture INSERT/DELETE are isolated, not product actions.
            with engine.begin() as conn:
                conn.execute(sa.text("INSERT INTO us_execution_claims VALUES ('practice','US',:account,'US_STANDARD','REGN-life','REGN-life','portfolio',:sha,'RUNNER_FINAL','IN_FLIGHT')"),dict(account=account,sha=contract["sha256"]))
            blocked,_=actual_consumer(root,"REGN",position_exchange)
            assert blocked["action"]=="HOLD" and blocked["reason"]=="FINAL_STAGE_ALREADY_ACTIVE_OR_UNVERIFIED"
            with engine.begin() as conn:
                conn.execute(sa.text("DELETE FROM us_execution_claims WHERE account_id=:account"),dict(account=account))
        try:canonical=normalize_us_exchange(position_exchange)
        except (ValueError,TypeError,AttributeError):canonical=None
        # A missing venue must not be synthesized via any normalization default.
        if not isinstance(position_exchange,str) or not position_exchange:canonical=None
        if canonical not in ("NASDAQ","NYSE","AMEX"):canonical=None
        artifact[case]=dict(cache=target,sibling=sibling,position_exchange=position_exchange,canonical=canonical,
            da_action=d["action"],da_reason=d["reason"],da_atr=d["atr14"],da_stop=d["chandelier_stop"],
            actual_source_exchange=None if target is None else target["exchange"],contract=contract,sibling_contract=pg_contract)
        print("DA_RUNNER_CACHE_VENUE "+canon(dict(case=case,cache_venue=artifact[case]["actual_source_exchange"],position_venue=position_exchange,canonical=canonical,
            direct_loader=bool(direct),actual_action=d["action"],actual_reason=d["reason"],actual_atr=d["atr14"],sibling=pg["reason"],source_get=len(origin.calls),orders=0,auth=False)),flush=True)
for venue in ("","BOGUS"):
    with tempfile.TemporaryDirectory() as tmp:
        root=Path(tmp);s=VenueSource(venue);run_source(s,root,expect_valid=False)
        assert not list(root.rglob("*.json"))
        print("DA_RUNNER_ROSTER_VENUE "+canon(dict(venue=venue,source_get=0,cache=False,orders=0,auth=False)),flush=True)
with engine.connect() as c:
    assert c.exec_driver_sql("SELECT account_id FROM us_execution_claims").scalars().all()==["foreign"]
engine.dispose()
Path(sys.argv[1]).write_text(canon(artifact),encoding="utf-8")
