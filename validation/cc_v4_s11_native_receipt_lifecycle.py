"""Independent cross-source native receipt-lifecycle comparison (validation-only).

Runs actual V4 full ordinary KR/US fixture paths, captures their exact raw KR
books and normalized US cumulative observations, then replays those same
immutable economic inputs through current Dual-Agent native builders + actual
isolated PostgreSQL shared writer. No operating order, DB, credentials or cash
authorization. DA native production projection/cash/complete decision chain
is not inferred from the test projection; report missing common adapters.
"""
from __future__ import annotations
import os,sys,json,hashlib
from pathlib import Path
from datetime import date,datetime
from decimal import Decimal
from dataclasses import asdict,is_dataclass
from contextlib import ExitStack
from unittest.mock import patch
from copy import deepcopy

ROOT=Path.cwd()
sys.path.insert(0,str(ROOT))
sys.path.insert(0,str(ROOT/"tests/compact_core_v4_db"))
assert os.getenv("GITHUB_ACTIONS")=="true" and os.getenv("V4_DISPOSABLE_CI_SCHEMA")=="1"
assert os.getenv("KIS_ENV")=="practice" and os.getenv("ALLOW_REAL_ORDER")=="0" and os.getenv("DRY_RUN")=="1"

def audit(event,args):
    if event in {"subprocess.Popen","os.system","socket.sendto"}:
        raise RuntimeError("External process/transport prohibited")
    if event in {"socket.connect","socket.connect_ex"}:
        addr=args[1]
        if not (isinstance(addr,tuple) and addr[:2]==("127.0.0.1",5432)):
            raise RuntimeError("Only dedicated local PG permitted")
    if event=="socket.getaddrinfo" and args[0] not in {"127.0.0.1","localhost"}:
        raise RuntimeError("No outside DNS")
sys.addaudithook(audit)
import sqlalchemy as sa
from trader.settlement.schema import applications,metadata,evidence

URL="postgresql+psycopg2://postgres:postgres@127.0.0.1:5432/cc_v4_isolated"

def plain(x):
    def default(v):
        if isinstance(v,(datetime,date)):return v.isoformat()
        if isinstance(v,Decimal):return str(v)
        if is_dataclass(v):return asdict(v)
        if isinstance(v,(set,frozenset)):return sorted(v)
        if hasattr(v,"value"):return v.value
        raise TypeError(type(v))
    return json.loads(json.dumps(x,sort_keys=True,ensure_ascii=True,allow_nan=False,default=default))
def canonical(x):return json.dumps(plain(x),sort_keys=True,separators=(",",":"),ensure_ascii=True,allow_nan=False)
def digest(x):return hashlib.sha256(canonical(x).encode()).hexdigest()

def reset():
    engine=sa.create_engine(URL)
    try:
        with engine.begin() as db:
            actual=db.exec_driver_sql("SELECT current_database(),current_user,inet_server_addr()::text,inet_server_port()").one()
            from ipaddress import ip_address
            assert actual[0]=="cc_v4_isolated" and actual[1]=="postgres" and ip_address(actual[2].split("/")[0]).is_private and actual[3]==5432,actual
            db.exec_driver_sql("DROP SCHEMA public CASCADE")
            db.exec_driver_sql("CREATE SCHEMA public")
    finally:engine.dispose()

def app_for(db,obs):
    a=applications.c
    row=db.execute(sa.select(applications).where(a.market==obs["market"],a.account_scope==obs["account_scope"],
        a.trading_epoch_id==obs["trading_epoch_id"],a.client_order_key==obs["client_order_key"],a.side==obs["side"])).mappings().one()
    return plain({k:row[k] for k in ("market","strategy_owner","side","requested_qty","applied_qty","applied_notional","priced_qty","price_status","settlement_status")})

def contains_key(x,key):
    if isinstance(x,dict):return key in x or any(contains_key(y,key) for y in x.values())
    if isinstance(x,list):return any(contains_key(y,key) for y in x)
    if isinstance(x,str) and x[:1] in ("{","["):
        try:return contains_key(json.loads(x),key)
        except (ValueError,TypeError):pass
    return False

def contains_value(x,value):
    if isinstance(x,dict):return any(contains_value(y,value) for y in x.values())
    if isinstance(x,list):return any(contains_value(y,value) for y in x)
    if isinstance(x,str):
        if x==value:return True
        if x[:1] in ("{","["):
            try:return contains_value(json.loads(x),value)
            except (ValueError,TypeError):pass
    return False

def v4_case(market,n):
    from trader.compact_core_v4.kr_receipt_runtime import IsolatedKRReceiptRuntime as KR
    from trader.compact_core_v4.us_receipt_runtime import IsolatedUSReceiptRuntime as US
    from trader.compact_core_v4.kr_session_runtime import IsolatedKRSessionRuntime
    from trader.compact_core_v4.us_session_runtime import IsolatedUSSessionRuntime
    from test_kr_new_holding_admission import KRBuyProtectionBridge
    from test_us_prepared_lifecycle import PreparedLifecycle
    if market=="KR":
        t=KRBuyProtectionBridge("test_actual_filled_candidate_protection_reopen_and_single_sell")
        execute=t.test_actual_filled_candidate_protection_reopen_and_single_sell
    else:
        t=PreparedLifecycle("test_full_lifecycle_5")
        execute=lambda:t.exercise(n)
    reset();t.setUp()
    receipts={};steps=[];decisions=[];proofs=[]
    def wrap_receive(original,kind):
        def inner(obj,*a,**kw):
            v=original(obj,*a,**kw)
            with obj.engine.connect() as db:
                row=dict(db.execute(sa.select(obj.g.receipts).where(obj.g.receipts.c.digest==v)).mappings().one())
            body=plain(row["body"])
            r=dict(receipt_digest=v,body=body,symbol=row["symbol"],attempt_id=row["attempt_id"],
                raw_account=obj.scope.account,raw_book=plain(kw["book"]) if kind=="KR" else None,
                native_proof=plain(row.get("native_kr_book_proof")))
            if v in receipts:assert receipts[v]==r
            else:receipts[v]=r
            return v
        return inner
    def wrap_drain(original):
        def inner(obj,dg,*a,**kw):
            ret=original(obj,dg,*a,**kw)
            if dg not in receipts:return ret
            row=receipts[dg];obs=row["body"]["observation"];symbol=row["symbol"]
            g=obj.g;cash_table=t.buy.cash
            with obj.engine.connect() as db:
                app=app_for(db,obs)
                custody=db.execute(sa.select(g.custody).where(g.custody.c.market==market,g.custody.c.account==obs["account_scope"],
                    g.custody.c.symbol==symbol)).mappings().one()
                cash=db.execute(sa.select(cash_table).where(cash_table.c.market==market,cash_table.c.account==obs["account_scope"])).mappings().one()
                state=db.execute(sa.select(g.receipts.c.state).where(g.receipts.c.digest==dg)).scalar_one()
            assert ret=="APPLIED" and state=="APPLIED"
            steps.append(dict(receipt_digest=dg,side=obs["side"],cumulative_qty=obs["cumulative_qty"],application=app,
                custody=plain({k:custody[k] for k in ("holding","orderable","uncertain")}),
                cash=plain({k:cash[k] for k in ("spendable_micros","uncertain")})))
            return ret
        return inner
    def wrap_sell(original):
        def inner(obj,cl,**kw):
            result=original(obj,cl,**kw)
            if result.status=="LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED":
                ident=kw.get("identity",getattr(result,"identity",None))
                with obj._gateway.engine.connect() as db:
                    res=db.execute(sa.select(obj._gateway.reservations).where(obj._gateway.reservations.c.attempt_id==kw["attempt_id"])).mappings().one()
                mark=kw.get("native_mark",float(getattr(cl.item.quote,kw["native_price_field"])))
                pos=deepcopy(kw["position"])
                decisions.append(dict(side="SELL",qty=res["requested"],semantic_action=ident.action,mark=mark,
                    position=plain(pos),native_tick_id=kw.get("native_tick_id"),event_source=cl.item.event.source_at.isoformat(),
                    event_observed=cl.item.event.observed_at.isoformat(),policy_contract=plain(kw.get("contract",pos.get("entry_exit_contract"))),
                    native_policy_context_supplied_externally=True))
            return result
        return inner
    def wrap_cash(original,tag):
        def inner(obj,*a,**kw):
            p=kw.get("proof",a[0] if a else None)
            source=kw.get("source")
            ret=original(obj,*a,**kw)
            if str(ret).startswith("CASH_REFRESHED") or str(ret).startswith("SELL_CASH_REFRESHED"):
                proofs.append(dict(kind=tag,result=ret,proof=plain(p),source=plain(source)))
            return ret
        return inner
    try:
        with ExitStack() as stack:
            if market=="KR":
                for name in ("receive_buy","receive_sell"):stack.enter_context(patch.object(KR,name,wrap_receive(getattr(KR,name),"KR")))
                for name in ("drain_buy","drain_sell"):stack.enter_context(patch.object(KR,name,wrap_drain(getattr(KR,name))))
                stack.enter_context(patch.object(IsolatedKRSessionRuntime,"reserve_pb1_protection",wrap_sell(IsolatedKRSessionRuntime.reserve_pb1_protection)))
                for name in ("refresh_buy_cash","refresh_sell_cash"):stack.enter_context(patch.object(IsolatedKRSessionRuntime,name,wrap_cash(getattr(IsolatedKRSessionRuntime,name),name)))
            else:
                stack.enter_context(patch.object(US,"receive",wrap_receive(US.receive,"US")))
                stack.enter_context(patch.object(US,"drain",wrap_drain(US.drain)))
                stack.enter_context(patch.object(IsolatedUSSessionRuntime,"reserve_hard_stop",wrap_sell(IsolatedUSSessionRuntime.reserve_hard_stop)))
                for name in ("refresh_buy_cash","refresh_sell_cash"):stack.enter_context(patch.object(IsolatedUSSessionRuntime,name,wrap_cash(getattr(IsolatedUSSessionRuntime,name),name)))
            execute()
        assert len(receipts)==4 and len(decisions)==1 and len(proofs)==2,(len(receipts),len(decisions),len(proofs))
        assert [r["body"]["observation"]["side"] for r in receipts.values()]==["BUY","BUY","SELL","SELL"]
        assert [r["body"]["observation"]["cumulative_qty"] for r in receipts.values()]==[1,2,1,2]
        with t.engine.connect() as db:
            e=t.rt if market=="KR" else t.runtime
            buy_out=plain([dict(x) for x in db.execute(sa.select(e._buy.outcomes)).mappings().all()])
            buy_res=plain([dict(x) for x in db.execute(sa.select(t.buy.reserved)).mappings().all()])
            buy_dispatch=plain([dict(x) for x in db.execute(sa.select(t.g.dispatch_journal).where(t.g.dispatch_journal.c.attempt_id==next(iter(receipts.values()))["attempt_id"])).mappings().all()])
            buy_records=dict(outcomes=buy_out,reservations=buy_res,dispatch=buy_dispatch,
                original_buy_receipts=[r for r in receipts.values() if r["body"]["observation"]["side"]=="BUY"])
            final_apps=plain([dict(x) for x in db.execute(sa.select(applications.c.side,applications.c.applied_qty,applications.c.applied_notional)
                .where(applications.c.market==market).order_by(applications.c.side)).mappings().all()])
            # Final broker cash is explicit input; never synthesize from proceeds.
            final_cash=plain(dict(db.execute(sa.select(t.buy.cash.c.spendable_micros,t.buy.cash.c.uncertain)
                .where(t.buy.cash.c.market==market)).mappings().one()))
            final_qty=plain(dict(db.execute(sa.select(t.g.custody.c.holding,t.g.custody.c.orderable,t.g.custody.c.uncertain)
                .where(t.g.custody.c.market==market,t.g.custody.c.symbol==receipts[next(iter(receipts))]["symbol"])).mappings().one()))
            sends=db.execute(sa.select(sa.func.count()).select_from(t.g.dispatch_journal)).scalar_one()
        assert sends==2 and final_qty["holding"]==0 and final_qty["orderable"]==0 and not final_cash["uncertain"]
        contract_present=contains_key(buy_records,"entry_exit_contract") or contains_key(buy_records,"entry_exit_contract_sha256")
        sell_contract=decisions[0]["policy_contract"]
        sell_contract_hash=sell_contract.get("sha256") if isinstance(sell_contract,dict) else None
        original_sell_hash_present=isinstance(sell_contract_hash,str) and contains_value(buy_records,sell_contract_hash)
        return dict(market=market,load=n,receipt_order=list(receipts.values()),steps=steps,decisions=decisions,cash_proofs=proofs,
            final_apps=final_apps,final_cash=final_cash,final_qty=final_qty,dispatch_journal_count=sends,
            original_buy_record_contains_exit_contract_key=contract_present,original_buy_record_contains_actual_sell_contract_hash=original_sell_hash_present,
            original_buy_record_keys={k:[sorted(v.keys()) for v in vs] for k,vs in buy_records.items()},
            original_buy_record_digest=digest(buy_records),v4_full_fixture_proven=True,actual_broker=False,duplicate=0)
    finally:t.tearDown()

def v4_capture():
    rows=[v4_case("KR",2),v4_case("US",5)]
    return dict(cases=rows,input_digest=digest(rows),fixture_source="actual V4 full native-shaped lifecycle",no_actual_broker=True)

def da_replay(inputs):
    import trader.reconcile_kis as kr
    import trader.settlement.kr_cutover as kcut
    import trader.settlement.us_cutover as ucut
    from trader.settlement.release_gate import SettlementReleaseDecision
    from trader.kr.paper_stop36_policy import evaluate_kr_pb1_paper_stop36
    from tests.test_shared_settlement_postgres import _projection_callback
    assert digest(inputs["cases"])==inputs["input_digest"]
    results=[]
    for case in inputs["cases"]:
        reset();engine=sa.create_engine(URL)
        metadata.create_all(engine)
        projection=sa.Table("s11_test_settlement_projection",sa.MetaData(),sa.Column("settlement_key",sa.Text,primary_key=True),
            sa.Column("qty",sa.Integer,nullable=False),sa.Column("notional",sa.Numeric(24,8),nullable=False))
        projection.create(engine)
        apply=_projection_callback(projection)
        market=case["market"];seen=[];replayed=[]
        release=SettlementReleaseDecision(market=market,status="READY_FOR_CONTROLLED_SWITCH",writer_allowed=True,missing=())
        def no_legacy():raise AssertionError("unexpected legacy writer in isolated controlled shared-ledger test")
        with patch.object(kr,"get_account_key",side_effect=lambda **_:raw_account),patch.object(kcut,"get_account_key",side_effect=lambda **_:raw_account),patch.object(ucut,"get_account_key",side_effect=lambda **_:raw_account):
            for r in case["receipt_order"]:
                o=r["body"]["observation"];raw_account=r["raw_account"]
                assert hashlib.sha256(raw_account.encode()).hexdigest()==o["account_scope"]
                side=o["side"];broker_day=date.fromisoformat(o["broker_trade_date"])
                if market=="KR":
                    assert r["raw_book"] is not None and len(r["raw_book"]["rows"])==1
                    row=r["raw_book"]["rows"][0];raw_order=row["odno"]
                    source=dict(env="practice",code=r["symbol"],side=side,kis_odno=raw_order,strategy="pb1_pullback_close",
                        strategy_owner=o["strategy_owner"],position_cycle_id=o["position_cycle_id"],trading_epoch_id=o["trading_epoch_id"],
                        client_order_key=o["client_order_key"],qty=o["requested_qty"],market=o["exchange"])
                    fn=kr._verified_kr_cumulative_buy_evidence if side=="BUY" else kr._verified_kr_cumulative_sell_evidence
                    native=fn(deepcopy(row),source_order=source,side=side,trade_date=broker_day,kis_odno=raw_order,env="practice")
                    assert native is not None,(market,side,row)
                    assert Decimal(str(native["notional"]))==Decimal(row["tot_ccld_amt"])==Decimal(o["cumulative_notional"])
                    proof=kr._kr_atomic_execution_evidence(cumulative_buy_evidence=native if side=="BUY" else None,
                        cumulative_sell_evidence=native if side=="SELL" else None,filled_price=native["avg_price"],filled_qty=native["qty"])
                    obs=kcut.build_kr_broker_observation(order=source,request_json=dict(strategy_owner=o["strategy_owner"]),
                        broker_trade_date=broker_day,requested_qty=o["requested_qty"],cumulative_qty=native["qty"],
                        evidence_digest=o["evidence_digest"],**proof)
                    route=kcut.route_kr_settlement
                else:
                    # Common source supplied by V4's actual normalized US
                    # cumulative witness; raw broker page not present.
                    source=dict(env="practice",side=side,order_no=o["broker_order_no"],exchange=o["exchange"],
                        qty_requested=o["requested_qty"],client_order_key=o["client_order_key"],trading_epoch_id=o["trading_epoch_id"],
                        meta=dict(strategy_owner=o["strategy_owner"],position_lifecycle_id=o["position_cycle_id"]))
                    obs=ucut.build_us_broker_observation(order=source,trade_date=o["broker_trade_date"],cumulative_qty=o["cumulative_qty"],
                        broker_fill_price=Decimal(o["execution_price"]),evidence_digest=o["evidence_digest"])
                    route=ucut.route_us_settlement
                # All normalized fields same except exact KR notional field
                # not supported by DA's base observation and accepted ODNO
                # leading-zero representations.
                current=plain(obs)
                for k,v in o.items():
                    if k=="cumulative_notional":continue
                    if k=="execution_price":assert Decimal(current[k])==Decimal(v);continue
                    if k=="broker_order_no" and market=="KR":
                        assert str(current[k]).lstrip("0")==str(v).lstrip("0");continue
                    assert current.get(k)==v,(k,current.get(k),v)
                result=route(engine=engine,observation=obs,release=release,apply_atomic_economic_delta=apply,apply_legacy=no_legacy)
                assert result.mode=="ATOMIC_SETTLEMENT"
                with engine.connect() as db:
                    app=app_for(db,o)
                    n=db.execute(sa.select(sa.func.count()).select_from(evidence)).scalar_one()
                    pr=dict(db.execute(sa.select(projection).where(projection.c.settlement_key==result.atomic_decision.settlement_key)).mappings().one())
                assert (pr["qty"],pr["notional"])==(app["applied_qty"],Decimal(app["applied_notional"]))
                vs=next(x["application"] for x in case["steps"] if x["receipt_digest"]==r["receipt_digest"])
                assert app==vs,(market,side,app,vs)
                again=route(engine=engine,observation=obs,release=release,apply_atomic_economic_delta=apply,apply_legacy=no_legacy)
                assert again.atomic_decision.qty_delta==0 and again.atomic_decision.notional_delta==Decimal(0)
                with engine.connect() as db:
                    assert db.execute(sa.select(sa.func.count()).select_from(evidence)).scalar_one()==n
                    assert app_for(db,o)==app
                    assert dict(db.execute(sa.select(projection).where(projection.c.settlement_key==result.atomic_decision.settlement_key)).mappings().one())==pr
                seen.append(dict(side=side,cumulative_qty=o["cumulative_qty"],raw_kr=market=="KR",
                    applied=app,decision_qty_delta=result.atomic_decision.qty_delta,decision_notional_delta=str(result.atomic_decision.notional_delta),
                    duplicate_delta0=True,actual_da_test_projection_qty=pr["qty"],actual_da_test_projection_notional=str(pr["notional"])))
                replayed.append(obs)
        # Actual source-derived decision quantity for KR from identical
        # external position/tick evidence. US full original signed BUY contract
        # and pending-order reader differ; do not manufacture equivalent state.
        d=case["decisions"][0]
        if market=="KR":
            stop=evaluate_kr_pb1_paper_stop36(deepcopy(d["position"]),mark=d["mark"],env="practice",
                strategy_owner="pb1_pullback_close",tick_id=d["native_tick_id"])
            assert stop.eligible and stop.hard_touched and stop.sell_qty==d["qty"]
            parity=dict(kr_hard_native_qty_equal=True,qty=stop.sell_qty,scope="same supplied original position/tick, not original DA broker routing")
        else:parity=dict(kr_hard_native_qty_equal=None,scope="US original durable BUY contract/pending-order adapter not common")
        with engine.connect() as db:
            apps=plain([dict(x) for x in db.execute(sa.select(applications.c.side,applications.c.applied_qty,applications.c.applied_notional)
                .where(applications.c.market==market).order_by(applications.c.side)).mappings().all()])
            assert apps==case["final_apps"],(apps,case["final_apps"])
            assert sum((1 if a["side"]=="BUY" else -1)*a["applied_qty"] for a in apps)==0
            pr_rows=db.execute(sa.select(projection.c.qty,projection.c.notional)).all()
            assert sorted(pr_rows)==sorted((a["applied_qty"],Decimal(a["applied_notional"])) for a in apps)
            assert len(pr_rows)==2
        results.append(dict(market=market,load=case["load"],applications=apps,steps=seen,economic_equivalent=True,
            v4_actual_final_custody=case["final_qty"],da_derived_ledger_net_qty=0,da_orderable_qty_not_attested=True,
            v4_actual_cash=case["final_cash"],da_native_cash_not_attested=True,decisions=parity,
            v4_original_buy_record_contains_exit_contract_key=case["original_buy_record_contains_exit_contract_key"],
            v4_original_buy_record_contains_actual_sell_contract_hash=case["original_buy_record_contains_actual_sell_contract_hash"],
            da_full_buy_router_admission_not_replayed=True,da_projection_is_existing_pg_test_callback=True,
            normalized_us_receipt_not_raw_native_page=market=="US",duplicate_delta0_count=len(replayed)))
        projection.drop(engine);metadata.drop_all(engine);engine.dispose()
    return dict(input_digest=inputs["input_digest"],results=results,native_practice=False,no_operating_authority=True)

def report(approved,validated,da_a,da_b):
    for d,v in ((da_a,approved),(da_b,validated)):assert d["input_digest"]==v["input_digest"]
    assert [r["applications"] for r in da_a["results"]]==[r["applications"] for r in da_b["results"]]
    assert all(x["economic_equivalent"] for r in (da_a,da_b) for x in r["results"])
    print("V4_S11_NATIVE_RECEIPT_LIFECYCLE="+canonical(dict(approved_input_digest=approved["input_digest"],
        validated_input_digest=validated["input_digest"],approved=da_a["results"],validated=da_b["results"],
        full_same_input_production_lifecycle=False,missing_common_adapters=["DA actual BUY router admission and original signed contract lineage",
            "DA current authoritative holdings/orderable and spendable cash proof to V4 isolated kernel",
            "US raw native order pages rather than normalized original receipt"],
        actual_practice=False,operating_action=False,formal_acceptance=False)))

if __name__=="__main__":
    if sys.argv[1]=="capture":print(canonical(v4_capture()))
    elif sys.argv[1]=="replay":print(canonical(da_replay(json.loads(Path(sys.argv[2]).read_text()))))
    elif sys.argv[1]=="report":report(*(json.loads(Path(p).read_text()) for p in sys.argv[2:6]))
    else:raise AssertionError("validation only")
