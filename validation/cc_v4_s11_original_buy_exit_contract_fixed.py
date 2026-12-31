"""Actual original native BUY contract before dispatch and restored after restart."""
from cc_v4_s11_original_buy_exit_contract import (reset,claim_state,KRBuyProtectionBridge,PreparedLifecycle,
    IsolatedKRSessionRuntime,IsolatedReservationGateway,IsolatedBuyCashGate,quote,verify_holdings,BrokerHolding,OwnershipWitness,Lane,sa)
from trader.compact_core_v4.original_buy_contract import OriginalBuyContractInput,read_original_terminal_contract,source_commitment
from trader.compact_core_v4.us_prepared_session import IsolatedPreparedUSSessionRuntime
from trader.kr.us_standard_profit_parity import build_new_swing_parity_contract
from trader.db.repos import _kr_buy_entry_contract_hash,KR_BUY_ENTRY_CONTRACT_VERSION
from trader.us.entry_exit_contract import build_us_entry_exit_contract
from unittest.mock import patch
from datetime import timedelta
from decimal import Decimal
from copy import deepcopy
from contextlib import ExitStack
import json,os

def capture_input(rt,claim,inputs,policy=None):
    ident=inputs["identity"];symbol=claim.item.event.symbol
    kr=ident.market=="KR"
    life="native-life-newA" if kr else "life"
    portfolio="portfolio-A" if kr else "portfolio"
    setup=inputs["policy_witness"] if kr else policy["original_setup_witness"]
    preflight=setup if kr else policy["final_preflight_witness"]
    source=dict(symbol=symbol,account_scope=ident.account_id,trading_epoch_id=ident.trading_epoch_id,
        position_cycle_id=ident.lifecycle_id,strategy_owner=ident.strategy_owner,trade_date=ident.trade_date.isoformat(),
        position_action="NEW_POSITION_BUY",requested_qty=inputs["qty"],client_order_key=inputs["client_order_key"],
        balance_snapshot_id=inputs["custody_snapshot_id"],entry_style_selected=inputs["style"],
        position_lifecycle_id=life,portfolio_epoch_id=portfolio,original_setup_witness=setup,final_preflight_witness=preflight)
    if kr:
        # Explicit original fixture setup, not inferred from receipt or SELL.
        plan=dict(entry_style_selected=inputs["style"],exit_policy_family="SWING_STAGED_EXIT",trade_horizon="SWING",
            risk_plan=dict(risk_R=1.5,initial_stop=23.0))
        source["entry_exit_plan"]=plan
        parity=build_new_swing_parity_contract(strategy_owner="PB1",exit_policy_family="SWING_STAGED_EXIT",
            trade_horizon="SWING",position_action="NEW_POSITION_BUY",account_id=rt._scope.account,
            trading_epoch_id=rt._scope.epoch,position_cycle_id=ident.lifecycle_id,runner_version="US_V2",code=symbol)
        signed=dict(entry_exit_plan=plan,pre_order_holding_qty=0,requested_qty=inputs["qty"],submitted_qty=inputs["qty"],
            balance_snapshot_id=inputs["custody_snapshot_id"],client_order_key=inputs["client_order_key"],
            position_cycle_id=ident.lifecycle_id,portfolio_epoch_id=portfolio,trading_epoch_id=ident.trading_epoch_id,
            entry_contract_version=KR_BUY_ENTRY_CONTRACT_VERSION,kr_us_profit_contract=parity,entry_meta={"kr_us_profit_contract":deepcopy(parity)})
        signed["entry_contract_sha256"]=_kr_buy_entry_contract_hash(signed)
    else:
        source.update(book="SWING_BOOK",horizon="SWING_CARRY",entry_strategy="us_pb1",strategy="us_pb1")
        signed=build_us_entry_exit_contract(source)
    commitment=source_commitment(source,signed)
    source["original_setup_witness"]=commitment
    if kr:source["final_preflight_witness"]=commitment
    return OriginalBuyContractInput.capture(source=source,original_signed=signed),signed,commitment

def one(db,t,**kw):return db.execute(sa.select(t).where(sa.and_(*(t.c[k]==v for k,v in kw.items())))).mappings().one()
def assert_before_fake(rt,attempt):
    g=rt._gateway
    with g.engine.connect() as db:
        out=one(db,rt._buy.outcomes,attempt_id=attempt);res=one(db,rt._cash_gate.reserved,attempt_id=attempt)
        assert out["original_contract_digest"]==res["original_contract_digest"]
        assert len(out["original_contract_digest"])==64 and out["original_contract_body"] is not None
        assert db.execute(sa.select(g.dispatch_journal.c.attempt_id).where(g.dispatch_journal.c.attempt_id==attempt)).first() is None
    return out["original_contract_digest"]

def wrapped_reserve(original,records,kr=False):
    def run(rt,claim,**kwargs):
        policy=kwargs.get("policy")
        mode={"KR_SWING_US_PROFIT_MODE":"ACTIVE_PRACTICE","KIS_ENV":"practice"} if kr else {
            "US_SWING_EXIT_MODE":"V3_ACTIVE_PRACTICE","US_SWING_V3_DEPLOY_APPROVED":"1","KIS_ENV":"practice","US_HARD_STOP_PCT":"0.06"}
        # Existing strategy guard rejects intentionally invalid policies first.
        if not kr and (policy["session_execution_mode"]=="EXIT_ONLY" or policy["prep_contract"].get("cluster_contract_ok") is False):
            return original(rt,claim,**kwargs)
        with patch.dict(os.environ,mode):
            capture,signed,commitment=capture_input(rt,claim,kwargs,policy)
            # Initially the actual old native setup witness is only a label:
            # supplying a signed body without independently binding that
            # original raw contract into admission must not certify it.
            assert original(rt,claim,**(kwargs|{"original_buy_contract":capture})).status=="ORIGINAL_BUY_CONTRACT_UNPROVEN"
            # Explicit fixture source commitment provided BEFORE the original
            # verified native setup admission; not derived at SELL or restart.
            if kr:kwargs["policy_witness"]=commitment
            else:policy["original_setup_witness"]=commitment
            source=json.loads(capture.source_json);source["position_cycle_id"]="FOREIGN"
            bad=OriginalBuyContractInput.capture(source=source,original_signed=signed)
            assert original(rt,claim,**(kwargs|{"original_buy_contract":bad})).status=="ORIGINAL_BUY_CONTRACT_UNPROVEN"
            source=json.loads(capture.source_json);source["position_lifecycle_id"]="OTHER-NATIVE-LIFE"
            bad=OriginalBuyContractInput.capture(source=source,original_signed=signed)
            assert original(rt,claim,**(kwargs|{"original_buy_contract":bad})).status=="ORIGINAL_BUY_CONTRACT_UNPROVEN"
            source=json.loads(capture.source_json);changed=deepcopy(signed)
            if kr:
                source["entry_exit_plan"]["risk_plan"]["initial_stop"]=22.0
                changed["entry_exit_plan"]=source["entry_exit_plan"]
                changed["entry_contract_sha256"]=_kr_buy_entry_contract_hash(changed)
            else:
                source["min_hold_minutes"]=1
                changed=build_us_entry_exit_contract(source)
                assert changed!=signed
            same_witness_alternate=OriginalBuyContractInput.capture(source=source,original_signed=changed)
            assert original(rt,claim,**(kwargs|{"original_buy_contract":same_witness_alternate})).status=="ORIGINAL_BUY_CONTRACT_UNPROVEN"
            result=original(rt,claim,**(kwargs|{"original_buy_contract":capture}))
            assert result.status=="LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",result
            dg=assert_before_fake(rt,kwargs["attempt_id"])
            replay=original(rt,claim,**(kwargs|{"original_buy_contract":capture}))
            assert replay.status=="ALREADY_LINKED_NO_DISPATCH",replay
            records.append(dict(digest=dg,identity=kwargs["identity"],input=capture,signed=signed))
            return result
    return run

def arm_wrapper(original):
    def arm(rt,**kwargs):
        res=rt._cash_gate.reserved;g=rt._gateway
        with g.engine.connect() as db:
            r=one(db,res,attempt_id=kwargs["attempt_id"]);dg=r["original_contract_digest"]
        if dg is not None:
            # Losing only one independent commitment cannot arm.
            with g.engine.begin() as db:
                db.execute(res.update().where(res.c.attempt_id==kwargs["attempt_id"]).values(original_contract_digest=None))
            try:assert original(rt,**kwargs) is None
            finally:
                with g.engine.begin() as db:
                    db.execute(res.update().where(res.c.attempt_id==kwargs["attempt_id"]).values(original_contract_digest=dg))
        p=original(rt,**kwargs)
        if dg is not None and p is not None:
            assert p.original_contract_digest==dg
            with g.engine.connect() as db:assert one(db,g.dispatch_journal,attempt_id=kwargs["attempt_id"])["original_contract_digest"]==dg
        return p
    return arm

def full_receipt(rt,attempt):
    g=rt._gateway
    with g.engine.connect() as db:
        rr=db.execute(sa.select(g.receipts).where(g.receipts.c.attempt_id==attempt)).mappings().all()
    matches=[r for r in rr if r["body"]["observation"]["cumulative_qty"]==r["body"]["observation"]["requested_qty"]]
    assert len(matches)==1
    return matches[0]["digest"]

def resolve(rt,records,symbol,*,faults=False):
    original=records[0];identity=original["identity"];dg=full_receipt(rt,"a")
    f=lambda:read_original_terminal_contract(rt,identity=identity,symbol=symbol,attempt_id="a",receipt_digest=dg)
    got=f();assert got is not None,"original native terminal resolver did not prove contract"
    assert got["original_signed"]==original["signed"] and got["marker_digest"]==original["digest"]
    if faults:
        g=rt._gateway;o=rt._buy.outcomes;j=g.dispatch_journal
        with g.engine.connect() as db:
            row=one(db,o,attempt_id="a");body=row["original_contract_body"];original_shot=one(db,j,attempt_id="a")["snapshot_id"]
        bad=deepcopy(body);bad["source"]["position_cycle_id"]="WRONG"
        for table,changes,restore in ((o,{"original_contract_body":bad},{"original_contract_body":body}),
            (o,{"original_contract_digest":None},{"original_contract_digest":original["digest"]}),
            (j,{"original_contract_digest":"0"*64},{"original_contract_digest":original["digest"]}),
            (j,{"snapshot_id":"foreign-snapshot"},{"snapshot_id":original_shot})):
            with g.engine.begin() as db:db.execute(table.update().where(table.c.attempt_id=="a").values(**changes))
            try:assert f() is None
            finally:
                with g.engine.begin() as db:db.execute(table.update().where(table.c.attempt_id=="a").values(**restore))
        assert read_original_terminal_contract(rt,identity=identity,symbol=symbol,attempt_id="a",receipt_digest="0"*64) is None
        b=g.binding
        with g.engine.begin() as db:db.execute(b.insert().values(market=identity.market,account=identity.account_id,
            epoch=identity.trading_epoch_id,owner=identity.strategy_owner,lifecycle="COMPETING",symbol=symbol))
        try:assert f() is None
        finally:
            with g.engine.begin() as db:db.execute(b.delete().where(b.c.lifecycle=="COMPETING"))
        from trader.settlement.schema import evidence
        with g.engine.begin() as db:
            r=one(db,g.receipts,digest=dg);orphan=dict(r);orphan["attempt_id"]="ORPHAN";orphan["digest"]="f"*64
            db.execute(g.receipts.insert().values(**orphan))
        try:assert f() is None
        finally:
            with g.engine.begin() as db:db.execute(g.receipts.delete().where(g.receipts.c.digest=="f"*64))
        with g.engine.begin() as db:
            v=dict(db.execute(sa.select(evidence).where(evidence.c.market==identity.market,evidence.c.account_scope==identity.account_id,
                evidence.c.position_cycle_id==identity.lifecycle_id).limit(1)).mappings().one())
            v["evidence_id"]="foreign-evidence-same-settlement"
            db.execute(evidence.insert().values(**v))
        try:assert f() is None
        finally:
            with g.engine.begin() as db:db.execute(evidence.delete().where(evidence.c.evidence_id=="foreign-evidence-same-settlement"))
        assert f()==got
    return got

def kr():
    reset();t=KRBuyProtectionBridge("test_actual_filled_candidate_protection_reopen_and_single_sell");t.setUp();records=[]
    try:
        with patch.object(IsolatedKRSessionRuntime,"reserve_verified_entry",wrapped_reserve(IsolatedKRSessionRuntime.reserve_verified_entry,records,True)),patch.object(IsolatedKRSessionRuntime,"arm_buy",arm_wrapper(IsolatedKRSessionRuntime.arm_buy)):
            t.init()
        part,_=t.receipt()
        assert read_original_terminal_contract(t.rt,identity=records[0]["identity"],symbol="005930",attempt_id="a",receipt_digest=part) is None
        assert t.admit(part)=="KR_NEW_HOLDING_EVIDENCE_UNPROVEN"
        final,book=t.receipt(True);assert t.admit(final)=="KR_NEW_HOLDING_EVIDENCE_UNPROVEN"
        t.cash_refresh(book);assert t.admit(final)=="KR_NEW_HOLDING_PROTECTION_ADMITTED"
        t.engine.dispose();t.g=IsolatedReservationGateway(t.engine);t.buy=IsolatedBuyCashGate(t.g);t.rt=t.connect()
        assert t.admit(final)=="KR_NEW_HOLDING_PROTECTION_ADMITTED"
        got=resolve(t.rt,records,"005930",faults=True)
        assert got["verified_original_entry_price"]=="24.50000000" or Decimal(got["verified_original_entry_price"])==Decimal("24.5")
        plan=got["original_signed"]["entry_exit_plan"]
        hp=verify_holdings(scope=t.scope,broker_rows=(BrokerHolding(t.scope,"005930",2,2),),
            ledger_rows=(OwnershipWitness(t.scope,"005930","PB1","newA",2),),broker_snapshot_complete=True,ledger_scope_verified=True)
        position=dict(env="practice",strategy="pb1_pullback_close",status="OPEN",position_origin="SYSTEM",position_book="SWING_BOOK",
            exit_policy_family=plan["exit_policy_family"],code="005930",position_cycle_id="newA",position_lifecycle_id=got["position_lifecycle_id"],
            portfolio_epoch_id=got["portfolio_epoch_id"],trading_epoch_id=t.scope.epoch,avg_buy_price=float(got["verified_original_entry_price"]),
            stop_price_at_entry=plan["risk_plan"]["initial_stop"],qty=2,orderable_qty=2,position_meta={},entry_exit_plan_json=plan)
        rt=t.rt;g=t.g
        with g.engine.connect() as db:shot=one(db,g.custody,market="KR",account=t.account,symbol="005930")["snapshot_id"]
        q=quote(t.scope,"005930",t.now,30,1)
        assert rt.offer_quote(q)==("QUEUED",)
        claim=rt.claim_next(Lane.PB1_PROTECTION,term=1).claim
        # Turn mutable policy mode off after restart. Exact original signed
        # contract, not any current config/builder, determines profitable TP.
        with patch.dict(os.environ,{"KR_SWING_US_PROFIT_MODE":"LEGACY"}):
            result=rt.reserve_pb1_protection(claim,holdings=hp,position=position,contract=got["contract"],stage_states={},
                native_tick_id="tp-tick",native_mark=float(q.bid),native_price_field="bid",max_quote_age=timedelta(seconds=30),
                verified_quote_owner=True,verified_native_policy=True,verified_stage_state=True,unresolved_sell=False,other_safety_exit=False,
                order_type="MARKET",attempt_id="tp-sell",client_order_key="tp-sell",writer_term=1,custody_snapshot_id=shot,verified_fresh_custody=True)
        assert result.status=="LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED" and result.qty==1,result
        assert claim_state(rt,claim)==dict(event="DONE",sell_reservations=1,sends=1)
        return dict(market="KR",original_persisted_before_fake=True,restored_after_restart=True,selected_qty=1,
            original_fill_qty=2,entry_cost="49",duplicate_buy_dispatch0=True,hard_policy_unchanged=True,negative_faults=13,explicit_original_setup_commitment=True,operating_source_authenticated=False)
    finally:t.tearDown()

def us(n):
    import test_us_prepared_lifecycle as lf
    reset();t=PreparedLifecycle("test_full_lifecycle_5");t.setUp();records=[];checks=[]
    old=lf.hard_fixture
    def source_fixture(scope,mark=93.0,orderable=10,threshold="0.06",qty=10,symbol="TMO",cycle="cycle"):
        if cycle!="newAMGN":return old(scope,mark,orderable,threshold,qty,symbol,cycle)
        got=resolve(t.runtime,records,symbol,faults=not checks)
        checks.append(got["marker_digest"])
        # Exactly the same existing native evidence/position structure, but
        # no external SELL-time contract builder for this newly bought member.
        entry=float(got["verified_original_entry_price"]);contract=got["contract"]
        pos=dict(symbol=symbol,strategy_owner="US_STANDARD",position_cycle_id=cycle,
            position_lifecycle_id=got["position_lifecycle_id"],portfolio_epoch_id=got["portfolio_epoch_id"],
            trading_epoch_id=scope.epoch,qty=qty,orderable_qty=orderable,entry_price=entry,entry_exit_contract=contract)
        ev=dict(scope=scope,symbol=symbol,position_cycle_id=cycle,position_lifecycle_id=got["position_lifecycle_id"],
            portfolio_epoch_id=got["portfolio_epoch_id"],contract_sha=contract["sha256"],verified_original_snapshot=True,
            verified_no_stop_revision=True,verified_entry_price=entry,verified_quote_owner=True,native_price_field="bid")
        return None,dict(holdings=t.holdings(True),position=pos,evidence=ev,now=t.now,max_quote_age=timedelta(seconds=5),native_price_field="bid")
    try:
        with patch.object(IsolatedPreparedUSSessionRuntime,"reserve_verified_entry",wrapped_reserve(IsolatedPreparedUSSessionRuntime.reserve_verified_entry,records)),patch.object(IsolatedPreparedUSSessionRuntime,"arm_buy",arm_wrapper(IsolatedPreparedUSSessionRuntime.arm_buy)),patch.object(lf,"hard_fixture",source_fixture):
            t.exercise(n)
        assert len(records)==1 and len(checks)>=2 and all(x==records[0]["digest"] for x in checks)
        return dict(market="US",load=n,original_persisted_before_fake=True,restored_after_restart=True,
            original_full_native_fixture_buy_sell_close_pass=True,duplicate_dispatch0=True,original_contract_reads=len(checks),negative_faults=12,explicit_original_setup_commitment=True,operating_source_authenticated=False)
    finally:t.tearDown()

if __name__=="__main__":
    from os import getenv
    n=int(getenv("S11_CONTRACT_LOAD","5"))
    print("S11_ORIGINAL_BUY_EXIT_CONTRACT_FIXED="+json.dumps([kr(),us(n)],sort_keys=True))
