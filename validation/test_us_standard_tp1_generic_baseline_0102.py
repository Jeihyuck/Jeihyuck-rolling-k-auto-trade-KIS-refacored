"""Actual old isolated US lower path diagnostic; never used as candidate route.

Original standard TP1 policy has no signal at the current bid; generic
lower reservation accepts caller-chosen TP1 action/quantity and can create
a fake-only preIO permit without a typed standard-stage proof. This is
a missing isolated proof boundary, not real order authority or an operating
incident. No fake SELL transport is invoked; product/runtime unchanged.
"""
from datetime import timedelta
from decimal import Decimal
from time import perf_counter
import os
from copy import deepcopy
import sqlalchemy as sa
from trader.us.market_state_overlay import build_profit_capture_intents
from trader.execution_state import SemanticActionIdentity
from trader.compact_core_v4.decision_events import ClockSource,Lane
from trader.compact_core_v4.us_runner_native_proposal import STAGES,runner_identity,runner_client_key
from trader.compact_core_v4.us_runner_stage_ledger import is_runner_action
from trader.compact_core_v4.recovery_sources import CustodyRow
from test_balance_poll import witness
import test_us_runner_quote_refresh as original
from tests.compact_core_v4_db.test_us_prepared_lifecycle import PreparedLifecycle

class GenericUSStandardTP1Gap(original.RunnerRefresh):
    def _native_claim(self,price):
        mark=Decimal(price)
        # Original prepared-lifecycle helper produces matching exchange NY
        # and KST clocks; never relabel RunnerRefresh's observed-only quote.
        frame=PreparedLifecycle.native_packet(self.sym,self.now-timedelta(seconds=1),mark,
              bid=mark,ask=mark+Decimal(".01"))
        self.assertEqual(1,self.receive(frame).queued)
        self.assertEqual("QUEUED",self.bridge.dispatch_one(self.sym))
        claim=self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1).claim
        self.assertEqual(ClockSource.NATIVE_EXCHANGE,claim.item.event.clock_source)
        return claim

    def _original_intents(self,claim,p):
        mark=claim.item.quote.bid
        pos=dict(p,current_price=float(mark),broker_avg_price=100,broker_avg_price_source="kis_pchs_avg_pric",
            broker_avg_price_currency="USD",broker_avg_price_asof=self.now.isoformat(),
            balance_source="kis_balance_authoritative",authoritative_positions=True,
            resolved_quote_asof=claim.item.event.source_at.isoformat(),resolved_quote_source="KIS_WEBSOCKET_COLLECTOR")
        return build_profit_capture_intents([pos],{"profit_capture_enabled":True},now=self.now,
            profit_capture_state={self.sym:{}},defer_pending_until_claim=True,decision_clock=lambda:self.now)

    def test_original_true_native_above_threshold_positive_control(self):
        n=int(os.environ["CC_V4_TP1_LOAD"]);self.start(n)
        try:
            c=self._native_claim("103.50")
            p=self.inputs["position"]
            self.assertEqual((10,100.0),(p["qty"],p["entry_price"]))
            intents=self._original_intents(c,p)
            self.assertEqual([("TAKE_PROFIT_TP1",2)],[(i["reason"],i["qty"]) for i in intents])
            with self.engine.connect() as db:
                for table in (self.g.reservations,self.g.dispatch_journal):
                    self.assertEqual(0,db.execute(sa.select(sa.func.count()).select_from(table)).scalar_one())
            print("US_STANDARD_TP1_POSITIVE_CONTROL",dict(load=n,native_exchange=True,bid="103.50",
                  entry="100.0",original_qty=2,actual_or_fake_post=0),flush=True)
        finally:self.end()

    def test_old_generic_tp1_accepts_without_actual_tp1_signal(self):
        n=int(os.environ["CC_V4_TP1_LOAD"]);self.start(n)
        try:
            scope=self.rt._scope
            snaps=dict(self.rt.refresh_pb1_balance_source(read_balance=lambda s:witness(
              s,self.account,self.now,tuple(CustodyRow(x,10,10) for x in self.symbols))).snapshots)
            self.assertEqual(n,len(snaps));snapshot=snaps[self.sym]
            c=self._native_claim("100.0")
            p=deepcopy(self.inputs["position"]);e=self.inputs["evidence"]
            # Explicit consistent fixture HWM, not a later recovered value.
            life=p["risk_state"]["state"]["lifecycle"];life["high_watermark"]=100.0
            life["high_watermark_at"]=(self.now-timedelta(seconds=2)).isoformat()
            self.assertEqual((10,100.0),(p["qty"],p["entry_price"]))
            self.assertEqual([],self._original_intents(c,p))
            risk=dict(scope=scope,symbol=self.sym,contract_sha=e["contract_sha"],verified_native_risk_row=True,pilot_enabled=False)
            runner=e|dict(verified_high=100.0,high_verified=True,trend_state="HEALTHY",trend_verified=True,
                partial_stage_status="NOT_TRIGGERED",final_stage_status="NOT_TRIGGERED",
                atr_evidence={"valid":True,"atr14":1.0,"two_completed_below_stop":False,"stop":90.0})
            self.assertEqual("US_NATIVE_PROTECTION_HOLD_RECORDED",self.rt.complete_pb1_hold(c,holdings=self.hp,
                position=p,evidence=e,risk_witness=risk,runner_evidence=runner,max_quote_age=timedelta(seconds=5),
                native_price_field="bid",custody_snapshot_id=snapshot))
            self.now+=timedelta(seconds=1)
            c2=self._native_claim("100.0");self.assertEqual([],self._original_intents(c2,p))
            cycle=p["position_cycle_id"];old_native_runner=runner_identity(scope,cycle,e["contract_sha"],STAGES[0])
            self.assertTrue(is_runner_action(old_native_runner))
            common=dict(writer_term=1,custody_snapshot_id=snapshot,verified_fresh_custody=True,
                _native_quote_deadline=min(c2.item.event.source_at,c2.item.event.observed_at)+timedelta(seconds=5))
            self.assertEqual("US_RUNNER_NATIVE_PROOF_REQUIRED",self.rt._sell.reserve_then_complete(c2,
                identity=old_native_runner,attempt_id="old-runner-denied",client_order_key=runner_client_key(old_native_runner),
                qty=9,**common).status)
            # Diagnostic ONLY: direct private lower acceptance, not a public
            # native TP1 method and never the future candidate route.
            generic=SemanticActionIdentity("practice",self.account,"US",scope.epoch,"US_STANDARD",cycle,
                  "SELL:TAKE_PROFIT_TP1",scope.trading_date)
            self.assertFalse(is_runner_action(generic));self.assertFalse(hasattr(self.rt,"reserve_native_standard_tp1"))
            start=perf_counter()
            old=self.rt._sell.reserve_then_complete(c2,identity=generic,attempt_id="old-lower-diagnostic",
                 client_order_key="old-lower-arbitrary",qty=9,**common)
            reserve_ms=(perf_counter()-start)*1000
            self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",old.status)
            with self.engine.connect() as db:
                reservation=db.execute(sa.select(self.g.reservations)).mappings().one()
                action=db.execute(sa.select(self.g.actions)).mappings().one()
                proof=db.execute(sa.select(self.rt._sell.outcomes)).mappings().one()
                self.assertEqual((9,"old-lower-arbitrary",generic.action_key),(reservation["requested"],reservation["client_key"],reservation["action_key"]))
                self.assertEqual(9,action["target_qty"])
                self.assertIsNone(proof["native_kr_proof"]);self.assertIsNone(proof["native_kr_proof_digest"])
                self.assertEqual(0,db.execute(sa.select(sa.func.count()).select_from(self.g.us_runner_proofs)).scalar_one())
                self.assertEqual(0,db.execute(sa.select(sa.func.count()).select_from(self.g.dispatch_journal)).scalar_one())
            # In isolated V4 only: one-use fake-transport permit can be armed.
            # No actual or fake transport invocation; possible-send stays fenced.
            permit=self.rt.arm_sell(identity=generic,symbol=self.sym,attempt_id="old-lower-diagnostic",writer_term=1,
                custody_snapshot_id=snapshot,verified_fresh_quote=True)
            self.assertIsNotNone(permit)
            self.assertIsNone(self.rt.arm_sell(identity=generic,symbol=self.sym,attempt_id="old-lower-diagnostic",writer_term=1,
                custody_snapshot_id=snapshot,verified_fresh_quote=True))
            with self.engine.connect() as db:
                self.assertEqual("POSSIBLE_SEND",db.execute(sa.select(self.g.dispatch_journal.c.status)).scalar_one())
                self.assertEqual(0,db.execute(sa.select(sa.func.count()).select_from(self.g.receipts)).scalar_one())
            print("US_STANDARD_GENERIC_TP1_BASELINE",dict(load=n,original_tp1_signal=False,actual_original_hold=True,
                   native_runner_missing_proof_denied=True,generic_old_reserve=9,typed_standard_tp1_proof=False,
                   fake_permit_possible_send=True,actual_or_fake_post=0,reserve_ms=reserve_ms),flush=True)
        finally:self.end()
