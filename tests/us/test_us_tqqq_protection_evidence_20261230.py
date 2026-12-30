"""Read-only TQQQ current-cycle replay, no broker/API or production data."""
from copy import deepcopy
from datetime import date
import unittest

from trader.us.infinite.config import InfiniteConfig
from trader.us.infinite.protection_evidence import observe_tqqq_protection, _prove_native_cycle, read_native_cycle
from trader.us.infinite.models import Action, PositionSnapshot
from trader.us.infinite.strategy import evaluate

SCOPE={"env":"practice","market":"US","account_id":"fixture-account","trading_epoch_id":"fixture-epoch"}
DAY=date(2026,12,29)
CYCLE="synthetic-cycle"


def fixture():
    # Generic 29-share BUY +20-share protective fill -> residual9; no actual
    # account/stock-price/order identifiers. Exact native proof is mandatory.
    state={"strategy_id":"TQQQ_INFINITE_V3","symbol":"TQQQ","cycle_id":CYCLE,
           "cycle_start_date":date(2026,11,11),"cycle_age_trading_days":32,
           "anchor_price":50,"core_filled_notional":1450,"reserve_filled_notional":0,
           "status":"ACTIVE","version":17,"trading_epoch_id":SCOPE["trading_epoch_id"],
           "metadata":{"strategy_owner":"TQQQ_INFINITE","sleeve_id":"TQQQ_INFINITE",
                       "recovery_accounting_uncertain":False,"trading_epoch_id":SCOPE["trading_epoch_id"],
                       "profit_stage":"TP1_DEFENSE_FILLED"}}
    rows=[]
    for n,(side,qty,price) in enumerate((("BUY",29,50),("SELL",20,55)),1):
        key=f"TQQQ_INF_V3:{CYCLE}:{n}"
        stage={"profit_stage":"TP1_DEFENSE"} if side=="SELL" else {}
        rows.append(dict(fill_id=f"fill{n}",fill_key=key,trade_date=DAY,side=side,qty=qty,
            price_usd=price,fill_no=str(n),fill_account=None,
            fill_meta={"fill_evidence_type":"KIS_ORDER_CUMULATIVE_ACTUAL","is_synthetic":False,**stage},
            intent_key=key,intent_strategy="TQQQ_INFINITE_V3",intent_account=None,intent_day=DAY,
            intent_meta={"strategy_owner":"TQQQ_INFINITE","cycle_id":CYCLE,"position_lifecycle_id":CYCLE,**stage},
            order_key=key,order_no=f"0000{n}",order_account=None,order_env="practice",order_day=DAY,
            order_status="FILLED",qty_requested=qty,qty_filled=qty,dry_run=False,order_meta=stage,
            attempt_id=f"a{n}",attempt_state="FILLED",authoritative=True,cumulative_filled_qty=qty,
            action_key=f"c{n}",claim_env="practice",claim_market="US",claim_account=SCOPE["account_id"],
            claim_epoch=SCOPE["trading_epoch_id"],claim_owner="TQQQ_INFINITE",claim_cycle=CYCLE,
            action_state="SATISFIED",claim_day=DAY))
    proof={"state":state,"scope":SCOPE,"rows":rows,"pending":False}
    balance={"authenticated_scope":SCOPE,"balance_authoritative":True,"balance_complete":True,
             "balance_parse_status":"OK","positions":[{"symbol":"TQQQ","qty":9,"orderable_qty":9,
                 "avg_price_usd":50,"exchange":"NASDAQ"}]}
    quote={"symbol":"TQQQ","exchange":"NASDAQ","last":56,"asof_epoch":1000,
           "quality":"FRESH","source":"KIS_WEBSOCKET_COLLECTOR"}
    overlay={"market_state":"NORMAL","market_regime":"GROWTH_LEADERSHIP","tqqq_context_quality":"ok"}
    return dict(scope=deepcopy(SCOPE),proof=proof,balance=balance,balance_observed_mono=10,
                quote=quote,overlay=overlay,trading_date=DAY,now_mono=11,now_epoch=1001,
                config=InfiniteConfig())


class DedicatedCoverage(unittest.TestCase):
    def test_exact_residual_tp2_and_hold_no_mutation(self):
        args=fixture()
        origin=deepcopy(args)
        result=observe_tqqq_protection(**args)
        self.assertEqual(args,origin)
        self.assertEqual(result["status"],"VALID_EVALUATION")
        self.assertEqual(result["decision"],"SELL_SIGNAL")
        self.assertEqual(result["proposed_qty"],9)
        self.assertTrue(result["wake_requested"])
        self.assertFalse(result["order_authorized"])
        state=_prove_native_cycle(args["proof"],args["scope"],9)
        canonical=evaluate(config=args["config"],state=state,position=PositionSnapshot(9,9,50,56),
            trading_date=DAY,overlay=args["overlay"],entry_allowed=False,effective_regime_name="NEUTRAL")
        self.assertEqual((canonical.action,canonical.reason,canonical.qty),
                         (Action.SELL,result["reason"],result["proposed_qty"]))
        args["quote"]["last"]=52
        result=observe_tqqq_protection(**args)
        self.assertEqual(result["decision"],"HOLD")
        self.assertFalse(result["wake_requested"])
        self.assertNotIn("proposed_qty",result)

    def test_wrong_owner_duplicate_and_ambiguous_native_truth(self):
        for mutate in (
            lambda a:a["proof"]["rows"][0].update(claim_account="other"),
            lambda a:a["proof"]["rows"][0].update(authoritative=False),
            lambda a:a["proof"]["rows"][0].update(cumulative_filled_qty=28),
            lambda a:a["proof"]["rows"][0]["fill_meta"].update(is_synthetic=True),
            lambda a:a["proof"]["rows"].append(deepcopy(a["proof"]["rows"][0])),
            lambda a:a["proof"]["rows"][0].update(order_no="99"),
            lambda a:a["proof"]["rows"][0].update(claim_day=date(2026,12,28)),
            lambda a:a["proof"]["state"]["metadata"].update(profit_stage="NONE"),
            lambda a:a["proof"].update(pending=True),
            lambda a:a["proof"]["state"]["metadata"].update(recovery_accounting_uncertain=True),
            lambda a:a["balance"]["positions"][0].update(qty=8),
            lambda a:a["balance"]["positions"].append(deepcopy(a["balance"]["positions"][0])),
            lambda a:a["balance"].update(authenticated_scope={"env":"real"}),
            lambda a:a["balance"]["positions"][0].pop("orderable_qty"),
            lambda a:a["proof"]["rows"][0].update(fill_account="foreign"),
        ):
            args=fixture();mutate(args)
            result=observe_tqqq_protection(**args)
            self.assertEqual(result["status"],"UNKNOWN_INPUT")
            self.assertFalse(result["wake_requested"]);self.assertFalse(result["order_authorized"])

    def test_stale_future_quote_and_balance_are_unknown(self):
        for kw in ({"now_epoch":1006},{"now_epoch":999},{"now_mono":41},
                   {"balance_observed_mono":12}):
            args=fixture();args.update(kw)
            self.assertEqual(observe_tqqq_protection(**args)["status"],"UNKNOWN_INPUT")
        args=fixture();args["quote"].update(source="cached_unknown")
        self.assertEqual(observe_tqqq_protection(**args)["status"],"UNKNOWN_INPUT")

    def test_actual_reader_select_only_and_pending(self):
        import json
        import sqlite3
        import os
        import sqlalchemy as sa
        sqlite3.register_adapter(dict,json.dumps)
        sqlite3.register_converter("JSONB",lambda value:json.loads(value))
        sqlite3.register_converter("BOOLEAN",lambda value:value==b"1")
        pg=os.getenv("US_TQQQ_RECOVERY_TEST_PG")=="1"
        if pg:
            from psycopg.types.json import Jsonb
            engine=sa.create_engine("postgresql+psycopg://postgres:postgres@127.0.0.1:5432/tqqq_recovery")
        else:
            engine=sa.create_engine("sqlite:///:memory:",connect_args={"detect_types":sqlite3.PARSE_DECLTYPES})
        arg=fixture()
        schemas={
            "trading_epochs":"trading_epoch_id TEXT,env TEXT,status TEXT",
            "us_tqqq_infinite_state":"strategy_id TEXT,symbol TEXT,cycle_id TEXT,cycle_start_date DATE,cycle_age_trading_days INTEGER,anchor_price REAL,core_filled_notional REAL,reserve_filled_notional REAL,status TEXT,version INTEGER,trading_epoch_id TEXT,metadata JSONB",
            "us_fills":"id INTEGER,fill_idempotency_key TEXT,client_order_key TEXT,trade_date DATE,side TEXT,qty INTEGER,price_usd REAL,order_no TEXT,account_id TEXT,meta JSONB,trading_epoch_id TEXT,symbol TEXT,filled_at TEXT,created_at TEXT",
            "us_order_intents":"client_order_key TEXT,strategy TEXT,account_id TEXT,meta JSONB,trading_epoch_id TEXT,symbol TEXT,side TEXT,trade_date DATE",
            "us_orders":"client_order_key TEXT,order_no TEXT,account_id TEXT,env TEXT,status TEXT,qty_requested INTEGER,qty_filled INTEGER,dry_run BOOLEAN,meta JSONB,trading_epoch_id TEXT,symbol TEXT,side TEXT,trade_date DATE",
            "us_execution_attempts":"client_order_key TEXT,attempt_id TEXT,attempt_state TEXT,authoritative BOOLEAN,cumulative_filled_qty INTEGER,action_key TEXT",
            "us_execution_claims":"action_key TEXT,env TEXT,market TEXT,account_id TEXT,trading_epoch_id TEXT,strategy_owner TEXT,lifecycle_id TEXT,action_state TEXT,trade_date DATE",
        }
        with engine.begin() as c:
            def insert(table,record):
                params={k:Jsonb(v) if pg and isinstance(v,dict) else v for k,v in record.items()}
                c.execute(sa.text("INSERT INTO "+table+" ("+",".join(record)+") VALUES ("+",".join(":"+k for k in record)+")"),params)
            for table,columns in schemas.items():
                c.execute(sa.text("CREATE TABLE "+table+" ("+columns+")"))
            insert("trading_epochs",{"trading_epoch_id":SCOPE["trading_epoch_id"],"env":"practice","status":"ACTIVE"})
            insert("us_tqqq_infinite_state",arg["proof"]["state"])
            for n,r in enumerate(arg["proof"]["rows"]):
                common={"trading_epoch_id":SCOPE["trading_epoch_id"],"symbol":"TQQQ","side":r["side"]}
                insert("us_fills",{"id":n,"fill_idempotency_key":r["fill_id"],"client_order_key":r["fill_key"],"trade_date":DAY,
                    "qty":r["qty"],"price_usd":r["price_usd"],"order_no":r["fill_no"],"account_id":None,"meta":r["fill_meta"],**common})
                insert("us_order_intents",{"client_order_key":r["intent_key"],"strategy":r["intent_strategy"],"account_id":None,"meta":r["intent_meta"],"trade_date":DAY,**common})
                insert("us_orders",{"client_order_key":r["order_key"],"order_no":r["order_no"],"account_id":None,"env":"practice",
                    "status":"FILLED","qty_requested":r["qty_requested"],"qty_filled":r["qty_filled"],"dry_run":False,"meta":r["order_meta"],"trade_date":DAY,**common})
                insert("us_execution_attempts",{k:r[k] for k in ("attempt_id","attempt_state","authoritative","cumulative_filled_qty","action_key")}|{"client_order_key":r["fill_key"]})
                insert("us_execution_claims",{"action_key":r["action_key"],"env":r["claim_env"],"market":r["claim_market"],"account_id":r["claim_account"],
                    "trading_epoch_id":r["claim_epoch"],"strategy_owner":r["claim_owner"],"lifecycle_id":r["claim_cycle"],"action_state":r["action_state"],"trade_date":DAY})
        statements=[]
        def seen(conn,cursor,statement,parameters,context,executemany):
            statements.append(statement.strip().split()[0].upper())
        sa.event.listen(engine,"before_cursor_execute",seen)
        arg["proof"]=read_native_cycle(engine,SCOPE)
        self.assertEqual(statements,(["SET"] if pg else [])+["SELECT","SELECT","SELECT"])
        self.assertEqual(observe_tqqq_protection(**arg)["decision"],"SELL_SIGNAL")
        sa.event.remove(engine,"before_cursor_execute",seen)
        with engine.begin() as c:
            c.execute(sa.text("UPDATE us_orders SET status='OPEN' WHERE side='SELL'"))
        arg["proof"]=read_native_cycle(engine,SCOPE)
        self.assertEqual(observe_tqqq_protection(**arg)["status"],"UNKNOWN_INPUT")
        if pg:
            with engine.begin() as c:
                for table in schemas:
                    c.execute(sa.text("DROP TABLE "+table))
        engine.dispose()

    def test_state_and_direction_no_buy_even_with_dip(self):
        args=fixture();args["quote"]["last"]=40
        result=observe_tqqq_protection(**args)
        self.assertEqual(result["decision"],"HOLD")
        self.assertFalse(result["wake_requested"])
        self.assertNotIn("buy_qty",result)

if __name__=="__main__":unittest.main()
