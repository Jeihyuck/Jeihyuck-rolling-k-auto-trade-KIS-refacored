"""Real disposable PostgreSQL authority/lifetime checks for snapshot lock reuse."""
from __future__ import annotations
import hashlib,json,os,time
from pathlib import Path
import pytest
import sqlalchemy as sa
from sqlalchemy import text
from tests.us.test_us_postgres_integration_real import amgn_pg_engine
from trader.us.db import repos

def ms():return time.perf_counter_ns()/1_000_000
def test_transaction_bound_epoch_proof_and_concurrent_close(amgn_pg_engine,monkeypatch):
    from trader.us.original_buy_lineage import (_lock_snapshot_active_epoch,_locked_snapshot_epoch_account,
        load_verified_us_original_buy_scope)
    from trader.db.schema import schema_for_engine
    from trader.account_state import get_account_key
    import trader.account_state as account_state
    monkeypatch.setenv("US_SNAPSHOT_LOCKED_ACTIVE_EPOCH_REUSE_ENABLED","1")
    e=amgn_pg_engine;epoch="e3d79991-73aa-425d-971b-cbb80c7e9c10"
    assert e.url.host in {"127.0.0.1","localhost"} and e.url.database=="us_ci_amgn_original_buy_proof"
    for k,v in {"KIS_ENV":"practice","STRATEGY_ENV":"practice","CANO":"00000000","ACNT_PRDT_CD":"01","WSL_RUN_MARKET":"US"}.items():
        monkeypatch.setenv(k,v)
    account=get_account_key(env="practice")
    schema_for_engine(e).trading_epochs.create(e,checkfirst=True)
    with e.begin() as c:
        c.execute(text("INSERT INTO trading_epochs(trading_epoch_id,env,account_id,status,reason) VALUES (:e,'practice',:a,'ACTIVE','ISOLATED_LOCK_PROOF')"),{"e":epoch,"a":account})
    with e.begin() as c:
        with c.begin_nested():
            proof=_lock_snapshot_active_epoch(c,epoch)
        assert _locked_snapshot_epoch_account(proof,c,epoch)==account
        assert _locked_snapshot_epoch_account(proof,c,"foreign") is None
        assert _locked_snapshot_epoch_account(proof,c,epoch,expected_account="foreign") is None
        assert _locked_snapshot_epoch_account(object(),c,epoch) is None
        with pytest.raises(RuntimeError,match="US_SNAPSHOT_ACTIVE_EPOCH_UNVERIFIED"):
            _lock_snapshot_active_epoch(c,"")
        with e.begin() as other:
            assert _locked_snapshot_epoch_account(proof,other,epoch) is None
            identity={"env":"practice","account_id":account,"trading_epoch_id":epoch,"strategy_owner":"US_STANDARD"}
            assert load_verified_us_original_buy_scope(symbol="PG",trade_date="2026-12-29",qty=3,identity=identity,conn=other,_snapshot_epoch_proof=proof) is None
            # PostgreSQL SHARE lock must survive the acquisition SAVEPOINT.
            with pytest.raises(sa.exc.DBAPIError) as blocked:
                with other.begin_nested():
                    other.execute(text("SET LOCAL lock_timeout='100ms'"))
                    other.execute(text("UPDATE trading_epochs SET status='ENDED' WHERE trading_epoch_id=:e"),{"e":epoch})
            assert getattr(blocked.value.orig,"pgcode",None)=="55P03" or getattr(blocked.value.orig,"sqlstate",None)=="55P03"
        with monkeypatch.context() as drift:
            drift.setattr(account_state,"get_account_key",lambda **kw:"practice:foreign-account")
            assert _locked_snapshot_epoch_account(proof,c,epoch) is None
        assert _locked_snapshot_epoch_account(proof,c,epoch)==account
    assert _locked_snapshot_epoch_account(proof,c,epoch) is None
    # Existing canonical epoch close, before new proof, must reject the actual
    # authoritative persistence path promptly rather than fall back to a
    # stale epoch. All DML here only disposable PostgreSQL.
    with e.connect() as other:
        tx=other.begin()
        try:
            other.execute(text("UPDATE trading_epochs SET status='ENDED' WHERE trading_epoch_id=:e"),{"e":epoch})
            before=ms()
            with pytest.raises(sa.exc.DBAPIError) as blocked:
                repos.save_position_snapshot([{"symbol":"PG","exchange":"NYSE","qty":3,"avg_cost":100.,"current_px":101.}],
                    trade_date="2026-12-29",balance_fetch_status="OK",balance_parse_status="OK",
                    authoritative_positions=True,preserve_previous_positions=False)
            assert getattr(blocked.value.orig,"pgcode",None)=="55P03" or getattr(blocked.value.orig,"sqlstate",None)=="55P03"
            assert ms()-before<2000.,"NOWAIT must not block on epoch rollover"
        finally:tx.rollback()
    with e.connect() as c:
        assert c.execute(text("SELECT count(*) FROM us_positions WHERE symbol='PG'")).scalar_one()==0
    # Once actual epoch has ended, lock cannot be minted and persisted qty
    # cannot be given a surviving practice transaction's authority.
    with e.begin() as c:
        c.execute(text("UPDATE trading_epochs SET status='ENDED' WHERE trading_epoch_id=:e"),{"e":epoch})
    with e.begin() as c:
        with pytest.raises(RuntimeError,match="US_SNAPSHOT_ACTIVE_EPOCH_CHANGED"):
            _lock_snapshot_active_epoch(c,epoch)
    with pytest.raises(RuntimeError,match="US_SNAPSHOT_ACTIVE_EPOCH_UNVERIFIED|US_SNAPSHOT_ACTIVE_EPOCH_CHANGED|ACTIVE_TRADING_EPOCH_MISSING"):
        repos.save_position_snapshot([{"symbol":"PG","exchange":"NYSE","qty":3,"avg_cost":100.,"current_px":101.}],
            trade_date="2026-12-29",balance_fetch_status="OK",balance_parse_status="OK",
            authoritative_positions=True,preserve_previous_positions=False)
    with e.connect() as c:
        assert c.execute(text("SELECT count(*) FROM us_positions WHERE symbol='PG'")).scalar_one()==0


@pytest.mark.parametrize("enabled",(False,True),ids=("original","locked_proof"))
def test_authoritative_snapshot_original_scope_and_stale_close(amgn_pg_engine,monkeypatch,enabled):
    from trader.account_state import get_account_key
    from trader.db.schema import schema_for_engine
    from trader.us.entry_exit_contract import build_us_entry_exit_contract,verify_us_entry_exit_contract
    from trader.us.original_buy_lineage import load_verified_us_original_buy_scope
    e=amgn_pg_engine
    assert e.url.host in {"127.0.0.1","localhost"} and e.url.database=="us_ci_amgn_original_buy_proof"
    for k,v in {"KIS_ENV":"practice","STRATEGY_ENV":"practice","CANO":"00000000","ACNT_PRDT_CD":"01",
        "WSL_RUN_MARKET":"US","TRADING_REGION":"US","US_SWING_EXIT_MODE":"LEGACY_V2",
        "US_SWING_V3_DEPLOY_APPROVED":"0","US_SNAPSHOT_LOCKED_ACTIVE_EPOCH_REUSE_ENABLED":"1" if enabled else "0"}.items():
        monkeypatch.setenv(k,v)
    account=get_account_key(env="practice");broker_hash=hashlib.sha256(account.encode()).hexdigest()
    epoch="e3d79991-73aa-425d-971b-cbb80c7e9c10";portfolio="f6f8b13e-10d9-481f-8f0d-8987be0946c0"
    cycle="isolated-original-cycle";key="isolated-original-order";order_no="100001";day="2026-12-29"
    contract=build_us_entry_exit_contract({"symbol":"AMGN","strategy_owner":"US_STANDARD","sleeve_id":"US_STANDARD",
       "position_action":"NEW_POSITION_BUY","entry_style_selected":"ENTRY_PULLBACK","book":"SWING_BOOK",
       "horizon":"SWING_CARRY","exit_policy":"US_SWING_DEFAULT","entry_strategy":"us_pb1"})
    assert verify_us_entry_exit_contract(contract)
    meta={"position_action":"NEW_POSITION_BUY","env":"practice","strategy_owner":"US_STANDARD","sleeve_id":"US_STANDARD",
       "broker_account_hash":broker_hash,"trading_epoch_id":epoch,"portfolio_epoch_id":portfolio,"position_cycle_id":cycle,
       "position_lifecycle_id":cycle,"entry_exit_contract":contract,"entry_exit_contract_sha256":contract["sha256"],
       "entry_exit_contract_version":contract["version"],"pre_order_holding_qty":0,"book":"SWING_BOOK",
       "horizon":"SWING_CARRY","exit_policy":"US_SWING_DEFAULT"}
    schema=schema_for_engine(e)
    schema.trading_epochs.create(e,checkfirst=True);schema.portfolio_epochs.create(e,checkfirst=True)
    with e.begin() as c:
        c.execute(text("INSERT INTO trading_epochs(trading_epoch_id,env,account_id,status,reason) VALUES (:e,'practice',:a,'ACTIVE','ISOLATED_SNAPSHOT')"),{"e":epoch,"a":account})
        c.execute(text("""INSERT INTO portfolio_epochs(portfolio_epoch_id,trading_epoch_id,env,account_id,sid,mode,strategy,status,reason)
          VALUES (:p,:e,'practice',:a,0,0,'US_STANDARD','ACTIVE','ISOLATED_SNAPSHOT')"""),{"e":epoch,"a":account,"p":portfolio})
        c.execute(text("ALTER TABLE us_orders ADD COLUMN IF NOT EXISTS env TEXT"))
        args={"day":day,"key":key,"e":epoch,"a":broker_hash,"p":portfolio,"cy":cycle,"meta":json.dumps(meta),"no":order_no}
        c.execute(text("""INSERT INTO us_order_intents(trade_date,client_order_key,symbol,exchange,side,qty,
           strategy,status,trading_epoch_id,account_id,portfolio_epoch_id,position_cycle_id,meta)
           VALUES (:day,:key,'AMGN','NASDAQ','BUY',6,'us_pb1','SENT',:e,:a,:p,:cy,CAST(:meta AS jsonb))"""),args)
        c.execute(text("""INSERT INTO us_orders(trade_date,client_order_key,symbol,exchange,side,qty_requested,qty_filled,
           order_no,status,trading_epoch_id,account_id,portfolio_epoch_id,position_cycle_id,meta,dry_run,env)
           VALUES (:day,:key,'AMGN','NASDAQ','BUY',6,0,:no,'ACK',:e,:a,:p,:cy,CAST(:meta AS jsonb),FALSE,'practice')"""),args)
    assert repos._active_us_epoch(required=True)==epoch
    for cumulative in (2,6):
        filled=repos.mark_order_filled_by_reconcile(order_no=order_no,client_order_key=key,symbol="AMGN",side="BUY",
          filled_qty=cumulative,requested_qty=6,cumulative_filled_qty=cumulative,avg_price_usd=100.,trade_date=day,
          evidence_type="KIS_ORDER_CUMULATIVE_ACTUAL",source="fills_by_order_no",
          meta={**meta,"fill_evidence_type":"KIS_ORDER_CUMULATIVE_ACTUAL","cumulative_filled_qty":cumulative})
        assert filled["status"]=="OK",filled
    def raw(symbol,qty,px):
        return {"symbol":symbol,"exchange":"NASDAQ","qty":qty,"avg_cost":100.,"current_px":px,
            "orderable_qty":qty,"balance_source":"kis_balance_authoritative","meta":{}}
    kwargs={"trade_date":day,"balance_fetch_status":"OK","balance_parse_status":"OK","authoritative_positions":True,"preserve_previous_positions":False}
    current=raw("AMGN",6,101.);special=raw("TQQQ",3,104.)
    assert repos.save_position_snapshot([current,special],**kwargs)==2
    assert current.get("position_cycle_id")==cycle and current["meta"]["entry_exit_contract_sha256"]==contract["sha256"]
    assert not special.get("position_cycle_id") and special.get("lineage_identity_status")!="VERIFIED_ORIGINAL_KIS_BUY"
    # Same active epoch lock cannot bypass original scope checks; mutate only
    # synthetic source, then independently demand that exact original proof fails.
    identity={"env":"practice","account_id":account,"trading_epoch_id":epoch,"strategy_owner":"US_STANDARD"}
    with e.begin() as c:
        c.execute(text("UPDATE us_fills SET position_cycle_id='foreign-cycle' WHERE symbol='AMGN'"))
        if enabled:
            from trader.us.original_buy_lineage import _lock_snapshot_active_epoch
            proof=_lock_snapshot_active_epoch(c,epoch)
            assert load_verified_us_original_buy_scope(symbol="AMGN",trade_date=day,qty=6,identity=identity,conn=c,_snapshot_epoch_proof=proof) is None
        else:
            assert load_verified_us_original_buy_scope(symbol="AMGN",trade_date=day,qty=6,identity=identity,conn=c) is None
        c.execute(text("UPDATE us_fills SET position_cycle_id=:cy WHERE symbol='AMGN'"),{"cy":cycle})
    latest=raw("AMGN",6,106.)
    assert repos.save_position_snapshot([latest],**kwargs)==1
    assert latest.get("position_cycle_id")==cycle
    with e.connect() as c:
        a=c.execute(text("SELECT qty,current_px,account_id,portfolio_epoch_id,position_cycle_id,meta FROM us_positions WHERE symbol='AMGN' AND as_of=:d"),{"d":day}).mappings().one()
        b=c.execute(text("SELECT qty,meta FROM us_positions WHERE symbol='TQQQ' AND as_of=:d"),{"d":day}).mappings().one()
        assert (a["qty"],float(a["current_px"]),a["account_id"],a["portfolio_epoch_id"],a["position_cycle_id"])==(6,106.,broker_hash,portfolio,cycle)
        assert a["meta"]["entry_exit_contract_sha256"]==contract["sha256"]
        assert b["qty"]==0 and b["meta"]["position_status"]=="CLOSED_BY_AUTHORITATIVE_BALANCE"
        assert c.execute(text("SELECT count(*) FROM us_orders")).scalar_one()==1
        assert c.execute(text("SELECT count(*) FROM us_fills")).scalar_one()==1
        assert c.execute(text("SELECT qty FROM us_fills")).scalar_one()==6
