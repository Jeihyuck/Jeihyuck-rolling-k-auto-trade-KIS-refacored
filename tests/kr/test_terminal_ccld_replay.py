"""Native replay proof and integration through real canonical route.

All rows synthetic. Nothing uses credentials, network, or operating DB.
"""
from datetime import datetime, date, timezone
from types import SimpleNamespace
from collections import Counter
from copy import deepcopy
from time import perf_counter
import hashlib
import ast
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

import sqlalchemy as sa
from trader.kr import terminal_ccld_replay as replay

DAY = date(2026, 10, 22)
SCOPE = SimpleNamespace(env="practice", account_key="practice:fixture:01", trading_epoch_id="E")
RAW = {"pdno":"123456", "ord_dt":"20261022", "ord_tmd":"101500",
       "sll_buy_dvsn_cd":"01", "odno":"0000000042", "ord_qty":"2",
       "tot_ccld_qty":"2", "tot_ccld_amt":"220", "avg_prvs":"110",
       "ord_stat_cd":"FILLED", "cncl_yn":"N"}
EVIDENCE = {"qty":2, "notional":220.0, "evidence_id":"native-fixture"}
REQ = {"position_lifecycle_id":"C", "semantic_action":"SELL:EXIT_DAY:FULL_EXIT",
       "pre_order_holding_qty":4, "execution_meta_update":{"stop_proven":True}}
REQ["_reconcile_observation"]={**REQ,"kis_row":RAW}
RESP = {**RAW, "broker_cumulative_evidence_type":"KIS_ORDER_CUMULATIVE_EXECUTION",
        "confirmed_fill_qty":2, "confirmed_fill_notional":220, "confirmed_fill_price":110,
        "applied_broker_fill_ids":[EVIDENCE["evidence_id"]], "source_order_id":"O",
        "source_client_order_key":"K"}
ORDER = {"order_id":"O", "status":"FILLED", "request_json":REQ,"response_json":RESP,
         "qty":2,"kis_odno":RAW["odno"],"client_order_key":"K","code":RAW["pdno"],
         "side":"SELL","position_cycle_id":"C","portfolio_epoch_id":"P","trading_epoch_id":"E",
         "env":"practice","strategy":"pb1_pullback_close","market":"J","sid":1,"mode":1,
         "submitted_at":datetime(2026,10,22,1,15,tzinfo=timezone.utc)}

def _db():
    m=sa.MetaData()
    def table(name, columns, integers=(), jsons=(), bools=(), dates=()):
        return sa.Table(name,m,*[sa.Column(k,
            sa.Integer if k in integers else sa.JSON if k in jsons else sa.Boolean if k in bools
            else sa.Date if k in dates else sa.String) for k in columns.split()])
    o=table("orders","order_id status request_json response_json qty kis_odno client_order_key code side position_cycle_id portfolio_epoch_id trading_epoch_id env strategy market sid mode",
            ("qty","sid","mode"),("request_json","response_json"))
    f=table("fills","order_id code side env market kis_odno broker_fill_id trade_id position_cycle_id portfolio_epoch_id trading_epoch_id qty price raw_json fill_meta_json",
            ("qty","price"),("raw_json","fill_meta_json"))
    p=table("positions","position_cycle_id portfolio_epoch_id trading_epoch_id code status qty position_meta entry_meta_json exit_policy_family avg_buy_price env strategy sid mode",
            ("qty","avg_buy_price","sid","mode"),("position_meta","entry_meta_json"))
    a=table("execution_attempts","action_key client_order_key attempt_state authoritative requested_qty cumulative_filled_qty",
            ("requested_qty","cumulative_filled_qty"),bools=("authoritative",))
    c=table("execution_claims","action_key action_state action active_attempt_id remaining_target_qty target_qty cumulative_filled_qty env market strategy_owner account_id trading_epoch_id lifecycle_id trade_date",
            ("remaining_target_qty","target_qty","cumulative_filled_qty"),dates=("trade_date",))
    e=table("portfolio_epochs","portfolio_epoch_id status env strategy account_id trading_epoch_id")
    j=table("job_checkpoints","job_key payload",jsons=("payload",))
    engine=sa.create_engine("sqlite:///:memory:")
    m.create_all(engine)
    marker={"qty_accounted":2,"pnl_accounted_qty":2,"pnl_accounted_notional":220,
            "realized_pnl_status":"CONFIRMED","cost_basis_at_sell":100}
    attrs={k:ORDER[k] for k in ("position_cycle_id","portfolio_epoch_id","trading_epoch_id","code","env","strategy","sid","mode")}
    with engine.begin() as conn:
        conn.execute(o.insert().values(**{k:ORDER[k] for k in o.c.keys()}))
        conn.execute(f.insert().values(**{k:ORDER[k] for k in ("order_id","code","side","env","market","kis_odno","position_cycle_id","portfolio_epoch_id","trading_epoch_id")},
                broker_fill_id=EVIDENCE["evidence_id"],qty=2,price=110,raw_json={"kis_response":RAW},
                fill_meta_json={"fill_source":"daily_ccld_order_cumulative"}))
        conn.execute(p.insert().values(**attrs,status="OPEN",qty=2,avg_buy_price=100,
                position_meta={"sell_execution_reconcile":{"O":marker},"stop_proven":True},
                entry_meta_json={},exit_policy_family="DAY"))
        conn.execute(a.insert().values(action_key="A",client_order_key="K",attempt_state="FILLED",authoritative=True,requested_qty=2,cumulative_filled_qty=2))
        conn.execute(c.insert().values(action_key="A",action_state="SATISFIED",action=REQ["semantic_action"],remaining_target_qty=0,target_qty=2,cumulative_filled_qty=2,
             env="practice",market="KR",strategy_owner="PB1",account_id=hashlib.sha256(SCOPE.account_key.encode()).hexdigest(),
             trading_epoch_id="E",lifecycle_id="C",trade_date=DAY))
        conn.execute(e.insert().values(portfolio_epoch_id="P",status="ACTIVE",env="practice",strategy="pb1_pullback_close",account_id=SCOPE.account_key,trading_epoch_id="E"))
    return engine,SimpleNamespace(orders=o,fills=f,positions=p,execution_attempts=a,execution_claims=c,portfolio_epochs=e,job_checkpoints=j)


class TerminalReplayTests(unittest.TestCase):
    def _prove(self, engine, schema, order=ORDER, raw=RAW):
        with patch("trader.db.schema.schema_for_engine",return_value=schema):
            return replay.can_skip_terminal_replay(engine=engine,scope=SCOPE,day=DAY,order=order,raw=raw,evidence=EVIDENCE,
                    expected_raw={"kis_response":raw},expected_meta={"fill_source":"daily_ccld_order_cumulative"})

    def test_joined_proof_once_no_writes(self):
        engine,schema=_db();calls=Counter()
        @sa.event.listens_for(engine,"before_cursor_execute")
        def record(conn,cursor,stmt,params,ctx,many):
            calls[stmt.split()[0].upper()]+=1
        start=perf_counter()
        for _ in range(100):
            self.assertTrue(self._prove(engine,schema))
        print("100 verified replays SQLite ms",round((perf_counter()-start)*1000,1),"SQL",dict(calls))
        self.assertEqual(calls,{"SELECT":100})
        with engine.connect() as conn:
            self.assertEqual(conn.execute(sa.select(schema.positions.c.qty)).scalar(),2)

    def test_replay_refuses_changed_native_evidence_and_partial_cancel(self):
        engine,schema=_db()
        for changed in ({"fixture_note":"new"},{"tot_ccld_amt":"221"},{"tot_ccld_qty":"1"},{"cncl_yn":"Y"},
                        {"cncl_cfrm_qty":"1"},{"rmn_qty":"1"},{"ord_stat_cd":"CANCELLED"},
                        {"ord_dt":"20261021"},{"pdno":"123457"},{"odno":"0000000043"},{"ccld_no":"individual"}):
            with self.subTest(changed=changed):
                self.assertFalse(self._prove(engine,schema,raw={**RAW,**changed}))
        self.assertFalse(self._prove(engine,schema,order={**ORDER,"status":"PARTIAL_FILLED"}))

    def test_missing_or_corrupt_proof_always_falls_back(self):
        cases=(
            ("orders",{"status":"UNRESOLVED_ACK"}),
            ("fills",{"price":111}),
            ("fills",{"raw_json":{"kis_response":{**RAW,"tot_ccld_amt":"221"}}}),
            ("fills",{"fill_meta_json":{"fill_source":"daily_ccld"}}),
            ("positions",{"position_meta":{"sell_execution_reconcile":{"O":{"qty_accounted":2,"pnl_accounted_qty":1,"pnl_accounted_notional":220,"realized_pnl_status":"CONFIRMED"}}}}),
            ("execution_attempts",{"authoritative":False}),
            ("execution_claims",{"active_attempt_id":"another"}),
            ("execution_claims",{"remaining_target_qty":1}),
            ("portfolio_epochs",{"account_id":"practice:other:01"}),
            ("portfolio_epochs",{"status":"CLOSED"}),
        )
        for table,changes in cases:
            with self.subTest(table=table,changes=changes):
                engine,schema=_db()
                with engine.begin() as conn:
                    conn.execute(getattr(schema,table).update().values(**changes))
                self.assertFalse(self._prove(engine,schema))
        engine,schema=_db()
        with engine.begin() as conn:
            conn.execute(schema.fills.insert().from_select(schema.fills.c.keys(),sa.select(schema.fills)))
        self.assertFalse(self._prove(engine,schema))

    def test_tp_full_journal_proof_and_missing_stage_fallback(self):
        from trader.kr.us_standard_profit_parity import build_new_swing_parity_contract
        from trader.kr.us_profit_stage_journal import _key, STAGE_VERSION
        engine,schema=_db()
        with patch.dict("os.environ",{"KIS_ENV":"practice","KR_SWING_US_PROFIT_MODE":"ACTIVE_PRACTICE"}):
            contract=build_new_swing_parity_contract(strategy_owner="PB1",exit_policy_family="SWING_STAGED_EXIT",
                       trade_horizon="SWING",position_action="NEW_POSITION_BUY",account_id=SCOPE.account_key,
                       trading_epoch_id="E",position_cycle_id="C",runner_version="US_V2",code=RAW["pdno"])
        request={k:v for k,v in REQ.items() if k!="_reconcile_observation"}
        request.update(kr_us_tp_contract=contract,kr_us_tp_stage="TP1",
                       kr_us_tp_trade_date=DAY.isoformat(),profit_capture_stage="tp1")
        request["_reconcile_observation"]={**request,"kis_row":RAW}
        order={**ORDER,"request_json":request}
        stage={"version":STAGE_VERSION,"contract_sha256":contract["sha256"],"stage":"TP1",
               "client_order_key":"K","trade_date":DAY.isoformat(),"broker_odno":RAW["odno"],
               "status":"FILLED","broker_fill_proven":True,"target_qty":2,"attempt_target_qty":2,
               "attempt_filled_qty":2,"cumulative_filled_qty":2,"attempt_base_filled_qty":0}
        with engine.begin() as conn:
            conn.execute(schema.orders.update().values(request_json=request))
            meta=conn.execute(sa.select(schema.positions.c.position_meta)).scalar_one()
            conn.execute(schema.positions.update().values(position_meta={**meta,"kr_tp1_pending":False}))
        self.assertFalse(self._prove(engine,schema,order=order))
        with engine.begin() as conn:
            conn.execute(schema.job_checkpoints.insert().values(job_key=_key(contract,"TP1"),payload=stage))
        self.assertTrue(self._prove(engine,schema,order=order))
        for changes in ({"status":"PARTIAL_FILLED"},{"broker_fill_proven":False},
                        {"broker_odno":"123"},{"cancelled_attempts":[{"client_order_key":"old"}]},
                        {"attempt_filled_qty":1},{"contract_sha256":"changed"}):
            with engine.begin() as conn:
                conn.execute(schema.job_checkpoints.update().values(payload={**stage,**changes}))
            self.assertFalse(self._prove(engine,schema,order=order))

    def test_canonical_route_retains_get_claim_health_and_fallback(self):
        src=Path("trader/reconcile_kis.py").read_text()
        tree=ast.parse(src)
        fn=next(n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name=="reconcile_today")
        self.assertIn("_current_only",[a.arg for a in fn.args.kwonlyargs])
        route=next(n for n in ast.walk(fn) if isinstance(n,ast.If)
                   and "can_skip_terminal_replay" in ast.unparse(n)
                   and "_current_only and" in ast.unparse(n.test))
        code=ast.unparse(route)
        self.assertIn("continue",code)
        self.assertIn("not require_authoritative",code)
        self.assertIn("target_ack is None",code)
        self.assertIn("NULLIM_KR_SETTLEMENT_ACTIVATE",code)
        self.assertIn("ctx_area_fk100",code)
        self.assertIn("action=CANONICAL",code)
        self.assertIn("kis.inquire_daily_ccld",ast.unparse(fn))
        self.assertIn("_execution_claim_health",ast.unparse(fn))

if __name__=="__main__":
    unittest.main()


def test_actual_current_only_reconcile_identical_input(monkeypatch):
    """Exercise the full actual reconcile_today/E2E mock KIS and SQLite repos."""
    import trader.reconcile_kis as rk
    from trader.account_state import get_account_key
    from trader.db.repos import OrdersRepo
    from trader.db.schema import schema_for_engine
    from trader.run_context import RunContext
    from trader.kr import recovery_scope_20261104 as scope_module
    from tests.kr.test_kr_20261006_execution_convergence import _db as full_db
    from tests.kr.test_kr_pr249_kis_stub_end_to_end import _accepted_sell, KISDailyReplay
    from zoneinfo import ZoneInfo
    engine=full_db()
    schema=schema_for_engine(engine)
    pos,oid=_accepted_sell(engine,code=RAW["pdno"],ordered_qty=2,pre_qty=4,
            avg_price=100,odno=RAW["odno"],order_key="fixture-terminal-replay")
    repo=OrdersRepo(engine)
    _,claim=repo.claim_execution_action(env="practice",market="KR",strategy_owner="PB1",
            lifecycle_id=str(pos["position_cycle_id"]),action=REQ["semantic_action"],
            trade_date=DAY,attempt_id="fixture-attempt",requested_qty=2,
            client_order_key="fixture-terminal-replay",fresh_validation=True)
    assert claim.acquired
    repo.record_execution_claim_for_order("fixture-terminal-replay",state="ACKED",
                cumulative_filled_qty=None,authoritative=False)
    # Existing fixture stores UTC timestamp in SQLite without offset; adapt
    # that fixture only at its repo boundary. Production rejects naive proof.
    lookup=OrdersRepo.get_order_by_kis_odno_scoped
    def lookup_aware(self,*args,**kwargs):
        order=lookup(self,*args,**kwargs)
        if order is not None:
            order=dict(order)
            for field in ("submitted_at","acked_at","created_at"):
                at=order.get(field)
                if isinstance(at,datetime) and at.tzinfo is None:
                    order[field]=at.replace(tzinfo=timezone.utc)
        return order
    monkeypatch.setattr(OrdersRepo,"get_order_by_kis_odno_scoped",lookup_aware)
    now=datetime(2026,10,22,15,20,tzinfo=ZoneInfo("Asia/Seoul"))
    monkeypatch.setattr(rk,"now_kst",lambda:now)
    monkeypatch.setattr(rk,"_execution_claim_integrity_reason",lambda *a,**k:None)
    monkeypatch.setenv("KR_FILL_EVIDENCE_COLLECTOR_ENABLED","0")
    monkeypatch.setenv("KR_RECONCILE_BULK_SOURCE_LOOKUP_ENABLED","0")
    account=get_account_key(env="practice")
    with engine.connect() as conn:
        order=conn.execute(sa.select(schema.orders).where(schema.orders.c.order_id==oid)).mappings().one()
    scope=scope_module.KRRecoveryScope("practice",account,str(order["trading_epoch_id"]))
    # The exact cross-owner query remains real; create empty synthetic tables
    # if the test fixture doesn't provision the independent sleeve.
    with engine.begin() as conn:
        conn.execute(sa.text("CREATE TABLE IF NOT EXISTS kr_infinite_state (strategy_id TEXT,symbol TEXT,cycle_id TEXT,trading_epoch_id TEXT,status TEXT)"))
        conn.execute(sa.text("CREATE TABLE IF NOT EXISTS kr_infinite_order_intents (id INTEGER PRIMARY KEY,strategy_id TEXT,symbol TEXT,cycle_id TEXT,side TEXT,broker_order_id TEXT,trade_date DATE,trading_epoch_id TEXT,requested_qty INTEGER,filled_qty INTEGER,status TEXT)"))
    monkeypatch.setattr(scope_module,"resolve_kr_recovery_scope",lambda **kw: scope)
    kis=KISDailyReplay({**RAW,"market":"J"})
    ctx=RunContext(run_id=None,env="practice",strategy="pb1_pullback_close",started_at=now,dry_run=True)
    def run():
        return rk.reconcile_today(engine=engine,kis=kis,ctx=ctx,_current_only=True)
    def read():
        with engine.connect() as conn:
            o=dict(conn.execute(sa.select(schema.orders).where(schema.orders.c.order_id==oid)).mappings().one())
            f=[dict(r) for r in conn.execute(sa.select(schema.fills)).mappings()]
            p=dict(conn.execute(sa.select(schema.positions).where(schema.positions.c.position_cycle_id==str(pos["position_cycle_id"]))).mappings().one())
            return o,f,p
    monkeypatch.setenv("KR_CURRENT_TERMINAL_CCLD_REPLAY_ENABLED","0")
    assert run()["ok"]
    start=read()
    assert start[2]["qty"]==2 and len(start[1])==1
    counts=Counter()
    @sa.event.listens_for(engine,"before_cursor_execute")
    def count(conn,cursor,stmt,params,ctx,many):
        counts[stmt.split()[0].upper()]+=1
    t=perf_counter()
    for _ in range(5):
        result=run()
        assert result["ok"] and result["fills"]==0
    base_counts=dict(counts); base_ms=(perf_counter()-t)*1000
    baseline=read()
    counts.clear()
    monkeypatch.setenv("KR_CURRENT_TERMINAL_CCLD_REPLAY_ENABLED","1")
    t=perf_counter()
    for _ in range(5):
        result=run()
        assert result["ok"] and result["fills"]==0 and result["orders"]==1
        assert result["terminal_replay_skips"]==1
    optimized_counts=dict(counts); optimized_ms=(perf_counter()-t)*1000
    optimized=read()
    print("identical 5 replay baseline",base_counts,round(base_ms,2),"ms; optimized",
          optimized_counts,round(optimized_ms,2),"ms; KIS CCLD calls",kis.calls)
    assert sum(optimized_counts.values()) < sum(base_counts.values())
    assert optimized_counts.get("UPDATE",0) < base_counts.get("UPDATE",0)
    assert optimized[1]==baseline[1]
    assert optimized[2]["qty"]==baseline[2]["qty"]
    assert optimized[2]["realized_pnl"]==baseline[2]["realized_pnl"]
    assert kis.calls==11
    kis.row["fixture_extra_observation"]="changed"
    assert run()["terminal_replay_skips"]==0
