import ast
import copy
from dataclasses import replace
from datetime import date, timedelta
from pathlib import Path
import unittest
from trader.compact_core_v4.decision_events import Scope
from trader.compact_core_v4.us_soft_stop_protection import evaluate_us_soft_stop
from tests.compact_core_v4.test_us_hard_stop_protection import fixture


def witness(scope,args,count=2,partial=False,client="first-key",prior_qty=5):
    p=args["position"]
    life=dict(is_open=True,account_id=scope.account,strategy_owner="US_STANDARD",
              trading_epoch_id=scope.epoch,portfolio_epoch_id=p["portfolio_epoch_id"],
              position_cycle_id=p["position_cycle_id"],lifecycle_id=p["position_lifecycle_id"])
    state=dict(lifecycle=life)
    if partial:
        state["soft_stop_execution"]=dict(position_lifecycle_id=p["position_lifecycle_id"],
            soft_stop_triggered_today=True,soft_stop_partial_done=True,
            first_soft_stop_filled_qty=prior_qty,client_order_key=client)
    return dict(scope=scope,symbol=p["symbol"],contract_sha=p["entry_exit_contract"]["sha256"],
                verified_native_risk_row=True,pilot_enabled=True,open_vol_guard_enabled=True,
                row=dict(trade_date=scope.trading_date.isoformat(),state=state,
                         soft_stop_breach_count=count,last_pnl_pct=-.04))


def original_soft_decision(item,args,w):
    """Run exact native soft/persistent branches and quantity helper AST."""
    path=Path(__file__).resolve().parents[2]/"trader/us/pb1/us_exit_engine.py"
    tree=ast.parse(path.read_text())
    f=next(n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name=="evaluate_exit")
    branches=[n for n in f.body if isinstance(n,ast.If) and ast.unparse(n.test)=="pnl_pct <= -cfg['soft_stop']"]
    assert len(branches)==2
    helpers=[n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name in {"_apply_sell_ratio","_soft_stop_confirmed","_confirmed_soft_stop_partial_fill_for_current_lifecycle"}]
    fn=ast.parse("def original(): pass").body[0];fn.body=branches+[ast.Return(value=ast.Constant(None))]
    p=copy.deepcopy(args["position"]);p.update(risk_state=w["row"],soft_stop_breach_count=w["row"]["soft_stop_breach_count"])
    import os,logging
    q=p["orderable_qty"];entry=p["entry_price"];current=float(item.quote.bid)
    env=dict(os=os,Any=object,logger=logging.getLogger("native-replay"),position=p,
       now=args["now"],cfg=p["entry_exit_contract"]["management"]["swing"],
       pnl_pct=(current-entry)/entry,qty=q,raw_qty=p["qty"],orderable_qty=q,symbol=p["symbol"],
       exchange="NASDAQ",current_price=current,entry_price=entry,max_price=entry,
       unrealized_pnl_usd=(current-entry)*q,EXIT_SOFT_STOP_LOSS="soft_stop_loss",
       _emit_exit=lambda **kw:kw,_make_hold_intent=lambda **kw:None,
       is_open_vol_guard_window=lambda now: w["open_vol_guard_enabled"] and now.hour==14)
    exec(compile(ast.fix_missing_locations(ast.Module(body=helpers+[fn],type_ignores=[])),str(path),"exec"),env)
    return env["original"]()


class SoftStopParity(unittest.TestCase):
    def setUp(self):self.scope=Scope("US","fake",date(2026,12,24),"epoch")
    def test_first_partial_and_persistent_same_input(self):
        for mark in (95,96,97,97.01,100):
            for q in (1,3,10):
                for count,partial in ((0,False),(1,False),(2,False),(3,False),(3,True),(4,True)):
                    item,args=fixture(self.scope,mark,orderable=q)
                    w=witness(self.scope,args,count,partial)
                    actual=evaluate_us_soft_stop(item,**args,risk_witness=w)
                    expected=original_soft_decision(item,args,w)
                    self.assertEqual((actual.action,actual.sell_qty),("HOLD",0) if not expected else (expected["exit_type"],expected["qty"]))
    def test_quote_events_never_increase_confirmation_and_hard_has_priority(self):
        item,args=fixture(self.scope,96)
        w=witness(self.scope,args,1)
        for n in range(20):
            event=replace(item.event,sequence=n)
            revised=replace(item,event=event,quote=replace(item.quote,event=event))
            self.assertEqual("HOLD",evaluate_us_soft_stop(revised,**args,risk_witness=w).action)
        self.assertEqual(1,w["row"]["soft_stop_breach_count"])
        item,args=fixture(self.scope,93)
        self.assertEqual("HOLD",evaluate_us_soft_stop(item,**args,risk_witness=witness(self.scope,args,5)).action)
    def test_open_guard_does_not_override_native_persistent(self):
        item,args=fixture(self.scope,96)
        at=args["now"]-timedelta(minutes=15)
        event=replace(item.event,source_at=at,observed_at=at);item=replace(item,event=event,quote=replace(item.quote,event=event))
        args["now"]=at
        for partial in (False,True):
            w=witness(self.scope,args,3,partial)
            expected=original_soft_decision(item,args,w)
            actual=evaluate_us_soft_stop(item,**args,risk_witness=w)
            self.assertEqual(actual.sell_qty,expected["qty"] if expected else 0)
    def test_no_pilot_wrong_day_wrong_owner_and_old_execution(self):
        item,args=fixture(self.scope,96)
        w=witness(self.scope,args,3)
        self.assertEqual("HOLD",evaluate_us_soft_stop(item,**args,risk_witness=w|{"pilot_enabled":False}).action)
        for k,v in (("trade_date","2026-12-23"),):
            other=copy.deepcopy(w);other["row"][k]=v
            with self.assertRaises(ValueError):evaluate_us_soft_stop(item,**args,risk_witness=other)
        other=copy.deepcopy(w);other["row"]["state"]["lifecycle"]["account_id"]="wrong"
        with self.assertRaises(ValueError):evaluate_us_soft_stop(item,**args,risk_witness=other)
        other=witness(self.scope,args,3,True);other["row"]["state"]["soft_stop_execution"]["position_lifecycle_id"]="old"
        with self.assertRaises(ValueError):evaluate_us_soft_stop(item,**args,risk_witness=other)
