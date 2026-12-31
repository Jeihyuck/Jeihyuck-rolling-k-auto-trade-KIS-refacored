from copy import deepcopy
from datetime import date, timedelta
from decimal import Decimal
import unittest

from trader.compact_core_v4.decision_events import Scope
from trader.compact_core_v4.us_hard_stop_protection import evaluate_us_hard_stop
from trader.compact_core_v4.us_soft_stop_protection import evaluate_us_soft_stop
from tests.compact_core_v4.test_us_hard_stop_protection import fixture, original_hard_stop


def approved_fixture(scope, mark=93, orderable=10, **kw):
    item, args=fixture(scope, mark, orderable, threshold="0.08", **kw)
    p=args["position"]
    p["account_id"]=scope.account
    row=dict(symbol=p["symbol"], lifecycle_id=p["position_lifecycle_id"],
             account_id=scope.account, strategy_owner="US_STANDARD",
             source_contract_sha256=p["entry_exit_contract"]["sha256"],
             revision_code="PB1_STOP_3_6_V1", soft_stop=Decimal("0.03"),
             hard_stop=Decimal("0.06"), _db_verified=True)
    p["_verified_pb1_stop_revision"]=row
    args["evidence"].update(verified_no_stop_revision=False,
        approved_stop_revision=dict(verified_scoped_query=True,scope=scope,
            env="practice",active=True,effective_at=args["now"]-timedelta(days=1),
            observed_at=args["now"], row=deepcopy(row)))
    return item,args


class ApprovedStopRevision(unittest.TestCase):
    def setUp(self):
        self.scope=Scope("US","fake",date(2026,12,24),"epoch")

    def test_native_revised_threshold_exact_and_immutable_original(self):
        for mark in (91,92,93.999999,94,94.000001,95,97,100,120):
            for qty in (0,3,10):
                item,args=approved_fixture(self.scope,mark,qty)
                old=deepcopy(args["position"]["entry_exit_contract"])
                got=evaluate_us_hard_stop(item,**args)
                expected=original_hard_stop(100.0,float(mark),10,qty,0.06)
                self.assertEqual(got.sell_qty,expected["qty"] if expected else 0)
                self.assertEqual(got.hard_stop,0.06)
                self.assertEqual(args["position"]["entry_exit_contract"],old)
                self.assertEqual(got.contract_sha,old["sha256"])

    def test_ambiguous_or_unverified_revision_blocks_not_fallback(self):
        for update in (dict(verified_scoped_query=False),dict(env="live"),dict(active=False),
                       dict(scope=Scope("US","fake",date(2026,12,24),"old")),
                       dict(scope=Scope("US","other",date(2026,12,24),"epoch"))):
            item,args=approved_fixture(self.scope)
            args["evidence"]["approved_stop_revision"].update(update)
            with self.assertRaises(ValueError): evaluate_us_hard_stop(item,**args)
        for name,value in (("symbol","WRONG"),("lifecycle_id","old"),("account_id","other"),
                           ("strategy_owner","TQQQ_INFINITE"),("source_contract_sha256","bad"),
                           ("revision_code","another"),("soft_stop",0.04),("hard_stop",0.07),
                           ("_db_verified",False)):
            item,args=approved_fixture(self.scope)
            args["position"]["_verified_pb1_stop_revision"][name]=value
            args["evidence"]["approved_stop_revision"]["row"][name]=value
            with self.assertRaises(ValueError): evaluate_us_hard_stop(item,**args)
        for change in ("future","stale","different-row","no-revision-conflict","missing-account","conflicting-meta","hash-alias"):
            item,args=approved_fixture(self.scope)
            evidence=args["evidence"];w=evidence["approved_stop_revision"]
            if change=="future": w["effective_at"]=args["now"]+timedelta(seconds=1)
            if change=="stale": w["observed_at"]=args["now"]-timedelta(seconds=6)
            if change=="different-row": w["row"]["hard_stop"]=0.08
            if change=="no-revision-conflict": evidence["verified_no_stop_revision"]=True
            if change=="missing-account": args["position"].pop("account_id")
            if change=="conflicting-meta": args["position"]["meta"]={"account_id":"wrong"}
            if change=="hash-alias": args["position"]["broker_account_hash"]="unverified"
            with self.assertRaises(ValueError): evaluate_us_hard_stop(item,**args)

    def test_revision_does_not_reinterpret_existing_soft_count(self):
        item,args=approved_fixture(self.scope,96)
        with self.assertRaises(ValueError):
            evaluate_us_soft_stop(item,**args,risk_witness={"pilot_enabled":True})
