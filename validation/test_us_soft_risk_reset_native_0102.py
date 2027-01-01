"""Read-only diagnostic V4 current native quote and actual DA committed risk-row replay.
No target/sibling reserve, arm, send, settlement or source auth.
"""
import os,json
from hashlib import sha256
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from copy import deepcopy
from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.us_soft_stop_protection import evaluate_us_soft_stop
from trader.compact_core_v4.us_hard_stop_protection import evaluate_us_hard_stop
from tests.compact_core_v4.test_us_hard_stop_protection import fixture as hard_fixture
from tests.compact_core_v4.test_us_soft_stop_protection import witness
from test_us_fresh_entry_head_wait_0102 import FreshEntryWait
def canonical(data):return json.dumps(data,sort_keys=True,separators=(",",":"),allow_nan=False,default=str)
def digest(data):return sha256(canonical(data).encode()).hexdigest()
class ActualRiskRows(FreshEntryWait):
    def test_actual_source_rows(self):
        n=int(os.environ["ENTRY_LOAD"]);self.setup_source(n,"ready")
        source=json.loads(Path(os.environ["RISK_SOURCE_ARTIFACT"]).read_text())
        s=self.held[0];cycle="cycle-"+s
        self.assertEqual(source["scope"],dict(account=self.us.account,epoch=self.us.epoch,date=self.us.trading_date.isoformat(),
            symbol=s,cycle=cycle))
        self.assertEqual(datetime.fromisoformat(source["market_now"]),self.now);self.assertFalse(source["auth"]);self.assertFalse(source["economic_authority"])
        before=self.econ_snapshot();entry_before=self.lane_rows()
        self.assertEqual(1,self.receive(self.native_packet(s,self.now,96)).queued)
        self.assertEqual("QUEUED",self.bridge.dispatch_one(s));o=self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1)
        self.assertEqual(("CLAIMED",s),(o.status,o.claim.item.event.symbol))
        self.assertTrue(self.runtime._native_quote_fence.current(o.claim.item.event))
        _,args=hard_fixture(self.us,96,qty=10,orderable=10,symbol=s,cycle=cycle)
        args["now"]=self.now;args["holdings"]=self.holdings()
        contract=args["position"]["entry_exit_contract"]
        self.assertEqual(source["contract_sha"],contract["sha256"])
        self.assertEqual((.03,.06),(contract["management"]["swing"]["soft_stop"],contract["management"]["swing"]["hard_stop"]))
        self.assertTrue(args["evidence"]["verified_no_stop_revision"]);self.assertNotIn("_verified_pb1_stop_revision",args["position"])
        actual=[]
        for x in source["rows"]:
            self.assertEqual(x["row_sha"],digest(x["raw"]))
            row=deepcopy(x["raw"])
            self.assertEqual(datetime.fromisoformat(row["updated_at"]),datetime.fromisoformat(x["actual_host_updated"]))
            # Actual PG updated_at uses host clock independently of historical
            # synthetic exchange/source timestamp. No row is restamped.
            pg_at=datetime.fromisoformat(row["updated_at"])
            source_at=datetime.fromisoformat(x["synthetic_market_observed"])
            self.assertLessEqual(source_at,self.now)
            self.assertGreater(pg_at,self.now)
            self.assertLessEqual(datetime.fromisoformat(x["host_bracket"][0]),pg_at)
            self.assertGreaterEqual(datetime.fromisoformat(x["host_bracket"][1]),pg_at)
            # Restore actual Decimal type from retained NUMERIC string, not
            # price or clock reconstruction; re-encoding is exact.
            if isinstance(row["last_pnl_pct"],str):row["last_pnl_pct"]=Decimal(row["last_pnl_pct"])
            self.assertEqual(digest(row),x["row_sha"])
            w=witness(self.us,args,row["soft_stop_breach_count"],False)
            # All risk count/lifecycle/policy state is the genuine exported
            # original PG result, never the helper's synthetic risk row.
            w["row"]=row;w["open_vol_guard_enabled"]=False
            self.assertTrue(w["pilot_enabled"]);self.assertTrue(w["verified_native_risk_row"])
            adv=evaluate_us_soft_stop(o.claim.item,**args,risk_witness=w)
            actual.append(dict(action=adv.action,qty=adv.sell_qty,count=adv.confirmed_ticks))
        self.assertEqual([0,5,0,0],[x["qty"] for x in actual])
        self.assertEqual([1,2,0,1],[x["count"] for x in actual])
        self.assertEqual("soft_stop_loss",actual[1]["action"])
        self.assertEqual(["HOLD","soft_stop_loss","HOLD","HOLD"],[x["action"] for x in actual])
        self.assertEqual([0,5,0,0],[x["qty"] if x["side"]=="SELL" else 0 for x in source["decisions"]])
        # The independent healthy sibling can be actually claimed/evaluated
        # through native source despite the target retained claim; no SELL.
        other=self.held[1];life="cycle-"+other
        self.assertEqual(1,self.receive(self.native_packet(other,self.now,93)).queued)
        self.assertEqual("QUEUED",self.bridge.dispatch_one(other));sib=self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1)
        self.assertEqual(("CLAIMED",other),(sib.status,sib.claim.item.event.symbol))
        _,hard=hard_fixture(self.us,93,qty=10,orderable=10,symbol=other,cycle=life)
        hard["now"]=self.now;hard["holdings"]=self.holdings()
        self.assertEqual(10,evaluate_us_hard_stop(sib.claim.item,**hard).sell_qty)
        self.assertEqual(before,self.econ_snapshot());self.assertEqual(entry_before,self.lane_rows())
        self.assertEqual(0,self.count(self.g.reservations));self.assertEqual(0,self.count(self.buy.reserved))
        self.assertEqual(0,self.count(self.g.dispatch_journal))
        print("US_SOFT_NATIVE_V4_SOURCE "+json.dumps(dict(n=n,active_entry_candidates=8,
            actual=actual,actual_hard_sibling_qty=10,source_sha=digest(source),contract_sha=contract["sha256"],
            source_host_updated=[x["actual_host_updated"] for x in source["rows"]],
            current_market_fixture=self.now.isoformat(),revised_policy_not_tested=True,auth=False,
            order_authority=False,economic_mutation=False)),flush=True)
