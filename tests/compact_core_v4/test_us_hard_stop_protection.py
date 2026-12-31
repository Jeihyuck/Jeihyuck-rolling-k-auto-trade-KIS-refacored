import ast
import unittest
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch

from trader.compact_core_v4.decision_events import Scope, DecisionEvent, DecisionWorkset, EventKind
from trader.compact_core_v4.decision_inputs import bind_quote
from trader.compact_core_v4.shared_quotes import QuoteSnapshot
from trader.compact_core_v4.holding_ownership import BrokerHolding, OwnershipWitness, verify_holdings
from trader.compact_core_v4.us_hard_stop_protection import evaluate_us_hard_stop
from trader.us.entry_exit_contract import build_us_entry_exit_contract


def original_hard_stop(entry, price, quantity, orderable, threshold):
    """Execute the exact native hard-stop branch AST, not impure module imports."""
    path=Path(__file__).resolve().parents[2]/"trader/us/pb1/us_exit_engine.py"
    f=next(n for n in ast.parse(path.read_text()).body if isinstance(n,ast.FunctionDef) and n.name=="evaluate_exit")
    branch=next(n for n in f.body if isinstance(n,ast.If) and ast.unparse(n.test)=="pnl_pct <= -cfg['hard_stop']")
    pnl=next(n for n in f.body if isinstance(n,ast.Assign) and any(isinstance(t,ast.Name) and t.id=="pnl_pct" for t in n.targets))
    # Native v3 validates orderable before this branch; supplied integers
    # mimic that already proved input. Execute the native exact clamp.
    clamp=next(n for n in ast.walk(f) if isinstance(n,ast.Assign) and ast.unparse(n)=="exit_qty = min(raw_qty, orderable_qty)")
    body=[clamp,ast.parse("qty = exit_qty").body[0],pnl,branch,ast.Return(value=ast.Constant(None))]
    fn=ast.parse("def original(): pass").body[0];fn.body=body
    globals_=dict(entry_price=entry,current_price=price,raw_qty=quantity,orderable_qty=orderable,cfg={"hard_stop":threshold},
                  _emit_exit=lambda **kw:kw, symbol="TMO",exchange="NASDAQ",EXIT_HARD_STOP_LOSS="hard_stop_loss",
                  unrealized_pnl_usd=(price-entry)*orderable,now=None,max_price=entry)
    exec(compile(ast.fix_missing_locations(ast.Module(body=[fn],type_ignores=[])),str(path),"exec"),globals_)
    return globals_["original"]() if orderable>0 else None


def fixture(scope, mark=93.0, orderable=10, threshold="0.06", qty=10, symbol="TMO", cycle="cycle"):
    at=datetime(2026,12,24,15,tzinfo=timezone.utc)
    with patch.dict("os.environ",{"US_SWING_EXIT_MODE":"V3_ACTIVE_PRACTICE","US_SWING_V3_DEPLOY_APPROVED":"1","KIS_ENV":"practice","US_HARD_STOP_PCT":threshold}):
        contract=build_us_entry_exit_contract(dict(symbol=symbol,strategy_owner="US_STANDARD",position_action="NEW_POSITION_BUY"))
    position=dict(symbol=symbol,strategy_owner="US_STANDARD",position_cycle_id=cycle,
        position_lifecycle_id="life",portfolio_epoch_id="portfolio",trading_epoch_id=scope.epoch,
        qty=qty,orderable_qty=orderable,entry_price=100.0,entry_exit_contract=contract)
    evidence=dict(scope=scope,symbol=symbol,position_cycle_id=cycle,position_lifecycle_id="life",
        portfolio_epoch_id="portfolio",contract_sha=contract["sha256"],verified_original_snapshot=True,
        verified_no_stop_revision=True,verified_entry_price=100.0,verified_quote_owner=True,native_price_field="bid")
    holdings=verify_holdings(scope=scope,broker_rows=(BrokerHolding(scope,symbol,qty,orderable),),
        ledger_rows=(OwnershipWitness(scope,symbol,"US_STANDARD",cycle,qty),),
        broker_snapshot_complete=True,ledger_scope_verified=True)
    event=DecisionEvent(scope,symbol,EventKind.QUOTE,"fake-ws","g",1,at,at)
    quote=QuoteSnapshot(event,Decimal(str(mark)),Decimal(str(mark)),Decimal(str(mark))+Decimal(".01"))
    item=bind_quote(quote,DecisionWorkset(scope,frozenset({symbol}),frozenset(),frozenset()))[0]
    return item,dict(holdings=holdings,position=position,evidence=evidence,now=at,
                     max_quote_age=timedelta(seconds=5),native_price_field="bid")


class USHardStopParity(unittest.TestCase):
    def setUp(self):
        self.scope=Scope("US","fake",date(2026,12,24),"epoch")

    def test_exact_native_branch_threshold_and_clamp(self):
        for threshold in ("0.06","0.08"):
            for price in (90,92,93.999999,94,94.000001,97,100,120):
                for orderable in (0,3,10):
                    with self.subTest(threshold=threshold,price=price,orderable=orderable):
                        item,args=fixture(self.scope,price,orderable,threshold)
                        actual=evaluate_us_hard_stop(item,**args)
                        expected=original_hard_stop(100.0,float(price),10,orderable,float(threshold))
                        self.assertEqual(actual.sell_qty,expected["qty"] if expected else 0)
                        if expected:
                            self.assertEqual(expected["exit_type"],"hard_stop_loss")
                            self.assertEqual(actual.pnl_pct,expected["pnl_pct"])

    def test_reject_stale_wrong_scope_revision_tamper_and_wrong_cost(self):
        item,args=fixture(self.scope)
        for change in ({"verified_no_stop_revision":False},{"position_lifecycle_id":"old"},
                       {"verified_entry_price":99},{"verified_quote_owner":False},{"native_price_field":"last"}):
            with self.assertRaises(ValueError):
                evaluate_us_hard_stop(item,**(args|{"evidence":args["evidence"]|change}))
        with self.assertRaises(ValueError):
            evaluate_us_hard_stop(item,**(args|{"now":args["now"]+timedelta(seconds=6)}))
        for change in ({"_verified_pb1_stop_revision":{}},{"qty":9},{"position_cycle_id":"old"},{"meta":{"strategy_owner":"TQQQ_INFINITE"}},
                       {"entry_exit_contract":args["position"]["entry_exit_contract"]|{"sha256":"bad"}}):
            with self.assertRaises(ValueError):
                evaluate_us_hard_stop(item,**(args|{"position":args["position"]|change}))
