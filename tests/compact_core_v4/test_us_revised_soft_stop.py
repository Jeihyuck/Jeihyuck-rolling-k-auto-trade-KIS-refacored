from copy import deepcopy
from dataclasses import replace
from datetime import date,timedelta
from decimal import Decimal
from unittest.mock import patch
import unittest

from trader.compact_core_v4.decision_events import Scope
from trader.compact_core_v4.us_soft_stop_protection import evaluate_us_soft_stop
from tests.compact_core_v4.test_us_approved_stop_revision import approved_fixture
from tests.compact_core_v4.test_us_soft_stop_protection import witness, original_soft_decision


def revised_soft_fixture(scope,mark=96,orderable=10,count=2,partial=False,**kw):
    with patch.dict("os.environ",{"US_SOFT_STOP_LOSS_PCT":"0.05"}):
        item,args=approved_fixture(scope,mark,orderable,**kw)
    w=witness(scope,args,count,partial)
    row=w["row"]
    row.update(symbol=item.event.symbol,trading_epoch_id=scope.epoch,
        last_pnl_pct=Decimal("-0.04") if count else Decimal("0"),
        first_soft_stop_seen_at=(args["now"]-timedelta(minutes=5)).isoformat() if count else None,
        last_soft_stop_seen_at=args["now"] if count else None,
        updated_at=args["now"])
    row["state"]["soft_stop_policy_revision"]="PB1_STOP_3_6_V1"
    return item,args,w


class RevisedSoftStop(unittest.TestCase):
    def setUp(self):
        self.scope=Scope("US","fake",date(2026,12,24),"epoch")

    def test_same_native_revised_decision_immutable_original(self):
        for mark in (95,96,97,97.00001,98,100):
            for q in (1,3,10):
                for count,partial in ((0,False),(1,False),(2,False),(3,True),(4,True)):
                    item,args,w=revised_soft_fixture(self.scope,mark,q,count,partial)
                    original=deepcopy(args["position"]["entry_exit_contract"])
                    self.assertEqual(original["management"]["swing"]["soft_stop"],.05)
                    # Pass the native resolved 3/6 config to the exact original decision AST.
                    comparison=deepcopy(args)
                    comparison["position"]["entry_exit_contract"]["management"]["swing"].update(soft_stop=.03,hard_stop=.06)
                    expected=original_soft_decision(item,comparison,w)
                    actual=evaluate_us_soft_stop(item,**args,risk_witness=w)
                    self.assertEqual((actual.action,actual.sell_qty),("HOLD",0) if not expected else (expected["exit_type"],expected["qty"]))
                    self.assertEqual(args["position"]["entry_exit_contract"],original)

    def test_wrong_revision_scope_or_unproved_count_never_triggers(self):
        for key,value in (("symbol","OLD"),("trading_epoch_id","OLD"),("first_soft_stop_seen_at",None),
                ("last_soft_stop_seen_at","2026-12-22T14:00:00+00:00"),("updated_at","2026-12-26T00:00:00+00:00"),
                ("last_pnl_pct",Decimal("NaN"))):
            item,args,w=revised_soft_fixture(self.scope)
            w["row"][key]=value
            with self.assertRaises(ValueError):
                evaluate_us_soft_stop(item,**args,risk_witness=w)
        for marker in ("","OLD",None):
            item,args,w=revised_soft_fixture(self.scope)
            w["row"]["state"]["soft_stop_policy_revision"]=marker
            with self.assertRaises(ValueError):
                evaluate_us_soft_stop(item,**args,risk_witness=w)
        item,args,w=revised_soft_fixture(self.scope)
        args["evidence"]["approved_stop_revision"]["effective_at"]=args["now"]-timedelta(minutes=1)
        with self.assertRaises(ValueError):
            evaluate_us_soft_stop(item,**args,risk_witness=w)

    def test_quote_replay_never_counts_and_native_hard_precedes(self):
        item,args,w=revised_soft_fixture(self.scope,count=1)
        for seq in range(20):
            event=replace(item.event,sequence=seq)
            seen=replace(item,event=event,quote=replace(item.quote,event=event))
            self.assertEqual("HOLD",evaluate_us_soft_stop(seen,**args,risk_witness=w).action)
        self.assertEqual(w["row"]["soft_stop_breach_count"],1)
        item,args,w=revised_soft_fixture(self.scope,mark=93,count=4,partial=True)
        self.assertEqual("HOLD",evaluate_us_soft_stop(item,**args,risk_witness=w).action)

    def test_decimal_risk_row_no_revision_and_wrong_policy_marker(self):
        from tests.compact_core_v4.test_us_hard_stop_protection import fixture
        item,args=fixture(self.scope,96)
        w=witness(self.scope,args,2)
        w["row"]["last_pnl_pct"]=Decimal("-.04")
        self.assertEqual("soft_stop_loss",evaluate_us_soft_stop(item,**args,risk_witness=w).action)
        w["row"]["state"]["soft_stop_policy_revision"]="PB1_STOP_3_6_V1"
        with self.assertRaises(ValueError): evaluate_us_soft_stop(item,**args,risk_witness=w)
