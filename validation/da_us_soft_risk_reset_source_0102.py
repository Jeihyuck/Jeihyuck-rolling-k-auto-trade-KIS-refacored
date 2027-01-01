"""Actual DA original atomic US NEW 3/6 risk row source; no execution/orders."""
from datetime import datetime, timedelta, timezone
from copy import deepcopy
from decimal import Decimal  # retained source NUMERIC values kept exact
from hashlib import sha256
from unittest.mock import patch
from pathlib import Path
import json,os
import sqlalchemy as sa
from trader.us.db import repos
from trader.us.entry_exit_contract import build_us_entry_exit_contract
from trader.us.pb1.us_exit_engine import evaluate_exit
from tests.us import test_us_atomic_hwm_noop as original
DAY="2026-12-24";ACCOUNT="practice:fake:01";EPOCH="epoch";SYMBOL="HELD00";CYCLE="cycle-HELD00"
MARKET_NOW=datetime(2026,12,24,15,8,tzinfo=timezone.utc)
def canonical(data):return json.dumps(data,sort_keys=True,separators=(",",":"),allow_nan=False,default=str)
def digest(data):return sha256(canonical(data).encode()).hexdigest()
def packed(row):
    # Preserve independently actual PG updated_at and source attested
    # synthetic market timestamps; do not align/restamp either clock.
    return json.loads(canonical(row))
def main():
    with patch.object(original,"ACCOUNT",ACCOUNT),patch.object(original,"EPOCH",EPOCH),patch.object(original,"TD",DAY):
      with original.fixture_db() as (engine,other):
        with engine.connect() as c:
            rec=c.execute(sa.text("SELECT current_database(),current_user,inet_server_addr()::text,inet_server_port()")).one()
            assert rec[0:2]==("us_ci","postgres") and rec[3]==5432
        # Use the exact original us_orders CREATE TABLE and epoch column
        # from pinned DA migrations in this disposable fixture schema.
        root=Path(__file__).resolve().parents[2]
        m38=(root/"migrations/0038_us_agent_tables.sql").read_text()
        ddl="CREATE TABLE IF NOT EXISTS us_orders ("+m38.split("CREATE TABLE IF NOT EXISTS us_orders (",1)[1].split(");",1)[0]+");"
        m52=(root/"migrations/0052_unified_trading_epoch.sql").read_text()
        epoch_ddl="ALTER TABLE us_orders ADD COLUMN IF NOT EXISTS trading_epoch_id TEXT;"
        assert epoch_ddl in m52
        with engine.begin() as c:
            c.exec_driver_sql(ddl);c.exec_driver_sql(epoch_ddl)
            assert c.execute(sa.text("SELECT count(*) FROM us_orders")).scalar_one()==0
        lifecycle=dict(env="practice",account_id=ACCOUNT,trading_epoch_id=EPOCH,portfolio_epoch_id="portfolio",
            position_cycle_id=CYCLE,lifecycle_id="life",strategy_owner="US_STANDARD",is_open=True,last_seen_qty=10)
        assert repos.save_us_position_risk_state(SYMBOL,DAY,{"state":{"lifecycle":lifecycle}},require_durable=True)
        with patch.dict(os.environ,dict(US_SWING_EXIT_MODE="V3_ACTIVE_PRACTICE",US_SWING_V3_DEPLOY_APPROVED="1",
                KIS_ENV="practice",US_HARD_STOP_PCT="0.06",US_OPEN_VOL_GUARD_ENABLED="0")):
            contract=build_us_entry_exit_contract(dict(symbol=SYMBOL,strategy_owner="US_STANDARD",position_action="NEW_POSITION_BUY"))
            assert contract["management"]["swing"]["soft_stop"]==.03 and contract["management"]["swing"]["hard_stop"]==.06
            positions=dict(symbol=SYMBOL,exchange="NASDAQ",qty=10,orderable_qty=10,entry_price=100.,
                max_price=100.,strategy_owner="US_STANDARD",position_cycle_id=CYCLE,position_lifecycle_id="life",
                portfolio_epoch_id="portfolio",trading_epoch_id=EPOCH,account_id=ACCOUNT,env="practice",
                entry_exit_contract=contract,meta={"entry_exit_contract":contract})
            rows=[];observations=[(-.04,96,4),(-.04,96,3),(.01,101,2),(-.04,96,1)]
            for pnl,price,minutes in observations:
                at=MARKET_NOW-timedelta(minutes=minutes)
                host_before=datetime.now(timezone.utc)
                committed=repos.update_us_soft_stop_risk_state_atomic(symbol=SYMBOL,trade_date=DAY,pnl_pct=pnl,
                    current_price=price,now=at,soft_stop_pct=.03,policy_revision=None)
                host_after=datetime.now(timezone.utc)
                current=repos.load_us_position_risk_state(SYMBOL,DAY)
                for field in ("soft_stop_breach_count","first_soft_stop_seen_at","last_soft_stop_seen_at","last_pnl_pct",
                    "state","updated_at","symbol","trade_date"):
                    assert packed({field:committed[field]})==packed({field:current[field]})
                updated=committed["updated_at"]
                if isinstance(updated,str):updated=datetime.fromisoformat(updated)
                assert host_before<=updated<=host_after
                assert committed["state"]["lifecycle"]==lifecycle
                assert committed["state"].get("soft_stop_policy_revision") in (None,"")
                rows.append(dict(raw=packed(committed),row_sha=digest(committed),synthetic_market_observed=at.isoformat(),
                    actual_host_updated=updated.isoformat(),host_bracket=[host_before.isoformat(),host_after.isoformat()]))
            assert [x["raw"]["soft_stop_breach_count"] for x in rows]==[1,2,0,1]
            assert rows[2]["raw"]["first_soft_stop_seen_at"] is None and rows[2]["raw"]["last_soft_stop_seen_at"] is None
            assert [x["raw"]["last_soft_stop_seen_at"] is None for x in rows]==[False,False,True,False]
            assert digest(packed(current)|{"trading_epoch_id":EPOCH})==rows[-1]["row_sha"] or digest(current)==rows[-1]["row_sha"]
            # Actual original pure exit evaluator with the actual committed
            # counts, same exact native NEW 3/6 immutable fixture contract.
            decisions=[];pending_reads=[];db_errors=[];writes=[]
            def after(conn,cursor,statement,params,ctx,many):
                sql=statement.lower().lstrip()
                if "from us_orders" in sql:
                    assert sql.startswith("select") and cursor.rowcount==0 and not many
                    assert params["symbol"]==SYMBOL and str(params["td"])==DAY and params.get("epoch_id")==EPOCH
                    pending_reads.append(sql.split()[1])
                if sql.startswith(("insert","update","delete","alter","create")):writes.append(sql.split()[0])
            def error(ctx):db_errors.append(str(ctx.original_exception))
            sa.event.listen(engine,"after_cursor_execute",after);sa.event.listen(engine,"handle_error",error)
            try:
                for x in rows:
                    r=x["raw"];p=deepcopy(positions)|dict(soft_stop_breach_count=r["soft_stop_breach_count"],
                        risk_state=r)
                    d=evaluate_exit(p,current_price=96,now=MARKET_NOW,include_trend_time=False)
                    decisions.append(dict(side=d.get("side") if d else None,kind=d.get("exit_type") if d else None,
                        qty=d.get("qty",0) if d else 0))
            finally:
                sa.event.remove(engine,"after_cursor_execute",after);sa.event.remove(engine,"handle_error",error)
            assert pending_reads==["*","1"] and not db_errors and not writes
            assert repos.find_recent_sell_ack(SYMBOL,DAY) is None and repos.has_pending_order_for_symbol_side(SYMBOL,"SELL",DAY) is False
            with engine.connect() as c:assert c.execute(sa.text("SELECT count(*) FROM us_orders")).scalar_one()==0
            assert digest(repos.load_us_position_risk_state(SYMBOL,DAY))==digest(current)
            assert decisions[1]["side"]=="SELL" and decisions[1]["qty"]==5 and decisions[1]["kind"]=="soft_stop_loss"
            assert all(decisions[i]["side"]!="SELL" for i in (0,2,3))
            result=dict(scope=dict(account=ACCOUNT,epoch=EPOCH,date=DAY,symbol=SYMBOL,cycle=CYCLE),
                market_now=MARKET_NOW.isoformat(),contract_sha=contract["sha256"],rows=rows,decisions=decisions,
                auth=False,economic_authority=False)
            Path(os.environ["RISK_SOURCE_ARTIFACT"]).write_text(canonical(result))
            print("US_SOFT_NATIVE_DA_SOURCE "+json.dumps(dict(counts=[x["raw"]["soft_stop_breach_count"] for x in rows],
                decisions=decisions,observed_market=[x["synthetic_market_observed"] for x in rows],
                host_updated=[x["actual_host_updated"] for x in rows],contract_sha=contract["sha256"],
                source_sha=digest(result),clean_pending_reads=pending_reads,db_errors=len(db_errors),evaluator_writes=len(writes),order_authority=False)),flush=True)
if __name__=="__main__":main()
