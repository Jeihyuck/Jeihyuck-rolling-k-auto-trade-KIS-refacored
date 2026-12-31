"""Actual prepared native BUY quote authority; isolated fake broker only."""
from datetime import timedelta
import unittest
import sqlalchemy as sa
from trader.compact_core_v4.preio_fence import FakeTransport
import test_us_prepared_protection_gate as coverage


class PreparedBuyQuote(unittest.TestCase):
    start=coverage.PreparedCoverage.start
    claim=coverage.PreparedCoverage.claim
    reserve=coverage.PreparedCoverage.reserve
    arm=coverage.PreparedCoverage.arm

    def ready(self,n=5):
        c=self.start(n);claim=self.claim(eight=True);c.prove_current_protection()
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(claim))
        return c,claim

    def test_stale_candidate_quote_after_reserve_cannot_arm(self):
        c,_=self.ready()
        c.now+=timedelta(seconds=6)
        permit,_=self.arm()
        self.assertIsNone(permit)
        self.assertEqual(0,c.count(c.g.dispatch_journal))

    def test_stale_candidate_quote_after_arm_cannot_send(self):
        c,_=self.ready()
        p,checks=self.arm();self.assertIsNotNone(p)
        c.now+=timedelta(seconds=6)
        fake=FakeTransport("lost_ack")
        self.assertEqual("FINAL_NATIVE_QUOTE_FENCED",c.runtime.dispatch_buy_fake(p,fake,**checks))
        self.assertEqual([],fake.requests)

    def test_malformed_latest_candidate_after_arm_cannot_send(self):
        c,_=self.ready()
        p,checks=self.arm();self.assertIsNotNone(p)
        c.native_quote(c.symbol,c.quote.last,bid=c.quote.bid,ask=c.quote.ask,malformed=True)
        fake=FakeTransport("lost_ack")
        self.assertEqual("FINAL_NATIVE_QUOTE_FENCED",c.runtime.dispatch_buy_fake(p,fake,**checks))
        self.assertEqual([],fake.requests)

    def test_disconnect_empty_roster_cannot_arm_prior_quote(self):
        c,_=self.ready(0)
        self.assertTrue(c.proof_gate.retire(c.proof_owner,verified_disconnect=True))
        p,_=self.arm()
        self.assertIsNone(p)
        self.assertEqual(0,c.count(c.g.dispatch_journal))


    def test_future_native_packet_invalidates_prior_buy_quote_not_protection_cache(self):
        c,_=self.ready()
        p,checks=self.arm();self.assertIsNotNone(p)
        frame=c.native_packet(c.symbol,c.now+timedelta(seconds=1),c.quote.last,c.quote.bid,c.quote.ask)
        result=c.proof_ingress.ingest(c.proof_owner,frame,received_at=c.now)
        self.assertEqual("NO_VERIFIED_TRADE",result.status)
        # Existing observation/protection cache keeps its last accepted
        # observation; independent BUY reader must refuse this fallback.
        self.assertIsNotNone(c.proof_gate.read(c.us,c.symbol,now=c.now,max_source_age=timedelta(seconds=5),
            max_observed_age=timedelta(seconds=5),require_two_sided=True))
        fake=FakeTransport("lost_ack")
        self.assertEqual("FINAL_NATIVE_QUOTE_FENCED",c.runtime.dispatch_buy_fake(p,fake,**checks))
        self.assertEqual([],fake.requests)

    def test_native_geometry_changed_after_reserve_cannot_arm(self):
        c,_=self.ready()
        c.native_quote(c.symbol,107,bid=106.99,ask=107.01)
        p,_=self.arm()
        self.assertIsNone(p)
        self.assertEqual(0,c.count(c.g.dispatch_journal))

    def test_same_original_limit_valid_fresh_quote_after_expiry_can_arm_once(self):
        c,_=self.ready()
        c.now+=timedelta(seconds=6)
        p,_=self.arm();self.assertIsNone(p)
        c.restart(c.holdings(),c.expected)
        c.native_quote(c.symbol,c.quote.last,bid=c.quote.bid,ask=c.quote.ask)
        p,checks=self.arm();self.assertIsNotNone(p)
        fake=FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",c.runtime.dispatch_buy_fake(p,fake,**checks))
        self.assertEqual("PERMIT_INVALID_OR_SPENT",c.runtime.dispatch_buy_fake(p,fake,**checks))
        self.assertEqual(["a"],fake.requests)
        self.assertEqual(1,c.count(c.buy.reserved))

    def test_actual_same_geometry_new_native_quote_after_arm_can_send_once(self):
        c,_=self.ready()
        p,checks=self.arm();self.assertIsNotNone(p)
        c.now+=timedelta(seconds=6)
        c.native_quote(c.symbol,c.quote.last,bid=c.quote.bid,ask=c.quote.ask)
        fake=FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",c.runtime.dispatch_buy_fake(p,fake,**checks))
        self.assertEqual("PERMIT_INVALID_OR_SPENT",c.runtime.dispatch_buy_fake(p,fake,**checks))
        self.assertEqual(["a"],fake.requests)
        # The independent arm and final observations are durably
        # distinguishable even though reserved price/qty remain identical.
        import json,hashlib
        with c.engine.connect() as db:
            j=dict(db.execute(sa.select(c.g.dispatch_journal)).mappings().one())
        self.assertEqual(p.us_buy_arm_quote_digest,j["us_buy_arm_digest"])
        for phase in ("arm","final"):
            self.assertEqual(j["us_buy_"+phase+"_digest"],hashlib.sha256(j["us_buy_"+phase+"_evidence"].encode()).hexdigest())
        arm=json.loads(j["us_buy_arm_evidence"]);final=json.loads(j["us_buy_final_evidence"])
        self.assertNotEqual(arm["quote"][0][5],final["quote"][0][5])
        self.assertNotEqual(arm["quote"][0][6],final["quote"][0][6])
        self.assertEqual(arm["limit_micros"],final["limit_micros"])
        self.assertEqual(p.us_buy_quote_digest,final["original_proof"])

    def test_forged_caller_quote_does_not_replace_bound_actual_quote(self):
        from dataclasses import replace
        from decimal import Decimal
        c=self.start();claim=self.claim();c.prove_current_protection()
        actual=c.inputs["quote"]
        # Same native event identity and same executable ask, but not the
        # actual publisher's immutable price observation.
        c.inputs["quote"]=replace(actual,last=actual.last+Decimal(".001"))
        self.assertNotEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(claim))
        self.assertEqual(0,c.count(c.buy.reserved))
        c.inputs["quote"]=actual
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(claim))

    def test_candidate_quote_and_risk_rechecked_after_preio_snapshot_delay(self):
        from unittest.mock import patch
        c,_=self.ready()
        p,checks=self.arm();self.assertIsNotNone(p)
        rt=c.runtime;original=rt._buy_fence._prepared_protection_current
        def delayed(*args):
            # Exact account risk was checked under writer before this; now
            # the valid new candidate quote alone must not renew risk.
            c.now+=timedelta(seconds=16)
            c.native_quote(c.symbol,c.quote.last,bid=c.quote.bid,ask=c.quote.ask)
            return original(*args)
        fake=FakeTransport("lost_ack")
        with patch.object(rt._buy_fence,"_prepared_protection_current",side_effect=delayed):
            self.assertEqual("FINAL_NATIVE_QUOTE_FENCED",rt.dispatch_buy_fake(p,fake,**checks))
        self.assertEqual([],fake.requests)

    def test_last_publisher_read_delay_cannot_send_expired_source_or_receipt(self):
        from unittest.mock import patch
        c,_=self.ready()
        p,checks=self.arm();self.assertIsNotNone(p)
        fence=c.runtime._native_quote_fence
        read=fence.read_current_bound_observation;calls=[]
        def delayed(*args,**kw):
            result=read(*args,**kw);calls.append(1)
            if len(calls)==3:
                c.now+=timedelta(seconds=6)
            return result
        fake=FakeTransport("lost_ack")
        with patch.object(fence,"read_current_bound_observation",side_effect=delayed):
            self.assertEqual("FINAL_NATIVE_QUOTE_FENCED",c.runtime.dispatch_buy_fake(p,fake,**checks))
        self.assertEqual(3,len(calls))
        self.assertEqual([],fake.requests)
        with c.engine.connect() as db:
            self.assertEqual("POSSIBLE_SEND",db.execute(sa.select(c.g.dispatch_journal.c.status)).scalar_one())

    def test_last_publisher_read_delay_cannot_send_expired_risk_with_fresh_quote(self):
        from unittest.mock import patch
        c,_=self.ready()
        p,checks=self.arm();self.assertIsNotNone(p)
        c.now+=timedelta(seconds=14)
        c.native_quote(c.symbol,c.quote.last,bid=c.quote.bid,ask=c.quote.ask)
        fence=c.runtime._native_quote_fence
        read=fence.read_current_bound_observation;calls=[]
        def delayed(*args,**kw):
            result=read(*args,**kw);calls.append(1)
            if len(calls)==3:
                c.now+=timedelta(seconds=2)
            return result
        fake=FakeTransport("lost_ack")
        with patch.object(fence,"read_current_bound_observation",side_effect=delayed):
            self.assertEqual("FINAL_NATIVE_QUOTE_FENCED",c.runtime.dispatch_buy_fake(p,fake,**checks))
        self.assertEqual(3,len(calls));self.assertEqual([],fake.requests)

    def test_short_publisher_read_delay_preserves_exact_fresh_quote_and_audit(self):
        import json
        from unittest.mock import patch
        c,_=self.ready()
        p,checks=self.arm();self.assertIsNotNone(p)
        fence=c.runtime._native_quote_fence
        read=fence.read_current_bound_observation;calls=[]
        def delayed(*args,**kw):
            result=read(*args,**kw);calls.append(1)
            if len(calls)==3:
                c.now+=timedelta(seconds=4)
            return result
        fake=FakeTransport("lost_ack")
        with patch.object(fence,"read_current_bound_observation",side_effect=delayed):
            self.assertEqual("FAKE_ACK_LOST",c.runtime.dispatch_buy_fake(p,fake,**checks))
        self.assertEqual(3,len(calls));self.assertEqual(["a"],fake.requests)
        self.assertEqual("PERMIT_INVALID_OR_SPENT",c.runtime.dispatch_buy_fake(p,fake,**checks))
        with c.engine.connect() as db:
            j=db.execute(sa.select(c.g.dispatch_journal.c.us_buy_final_evidence)).scalar_one()
        d=json.loads(j)
        self.assertEqual(c.now.isoformat(),d["checked_at"])
        self.assertEqual(c.quote.event.source_at.isoformat(),d["quote"][0][6])

    def test_last_publisher_read_delay_cannot_arm_expired_quote(self):
        from unittest.mock import patch
        c,_=self.ready()
        fence=c.runtime._native_quote_fence
        read=fence.read_current_bound_observation;calls=[]
        def delayed(*args,**kw):
            result=read(*args,**kw);calls.append(1)
            if len(calls)==3:
                c.now+=timedelta(seconds=6)
            return result
        with patch.object(fence,"read_current_bound_observation",side_effect=delayed):
            p,_=self.arm()
        self.assertEqual(3,len(calls));self.assertIsNone(p)
        self.assertEqual(0,c.count(c.g.dispatch_journal))

    def late_publisher_read(self,c,call,*,nth=3,delay=2):
        from unittest.mock import patch
        fence=c.runtime._native_quote_fence
        read=fence.read_current_bound_observation;calls=[]
        def delayed(*args,**kw):
            result=read(*args,**kw);calls.append(1)
            if len(calls)==nth:c.now+=timedelta(seconds=delay)
            return result
        with patch.object(fence,"read_current_bound_observation",side_effect=delayed):
            result=call()
        self.assertEqual(nth,len(calls))
        return result

    def near_balance_expiry(self,*,reserve):
        c=self.start();original=c.now
        # Actual original account GET/HOLD at T-29; fresh independent
        # PREP policy and candidate minute at T are not aged/renewed.
        c.now=original-timedelta(seconds=29);c.prove_current_protection()
        c.now=original;claim=self.claim()
        c.inputs["quote"]=c.native_quote(c.symbol,c.quote.last,bid=c.quote.bid,ask=c.quote.ask)
        if reserve:self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(claim))
        return c,claim

    def test_original_balance_deadline_during_last_publisher_read_rolls_back_reservation(self):
        c,claim=self.near_balance_expiry(reserve=False)
        self.assertEqual("US_PROTECTION_COVERAGE_UNPROVEN",self.late_publisher_read(c,lambda:self.reserve(claim),nth=4))
        self.assertEqual(0,c.count(c.buy.reserved))
        c.prove_current_protection()
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(claim))
        p,checks=self.arm();self.assertIsNotNone(p)
        fake=FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",c.runtime.dispatch_buy_fake(p,fake,**checks))
        self.assertEqual(["a"],fake.requests)

    def test_original_balance_deadline_during_last_publisher_read_cannot_arm(self):
        c,_=self.near_balance_expiry(reserve=True)
        p,_=self.late_publisher_read(c,self.arm)
        self.assertIsNone(p);self.assertEqual(0,c.count(c.g.dispatch_journal))
        c.prove_current_protection()
        p,checks=self.arm();self.assertIsNotNone(p)
        fake=FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",c.runtime.dispatch_buy_fake(p,fake,**checks))
        self.assertEqual(["a"],fake.requests)
        self.assertEqual("PERMIT_INVALID_OR_SPENT",c.runtime.dispatch_buy_fake(p,fake,**checks))

    def test_original_balance_deadline_during_last_publisher_read_cannot_send(self):
        c,_=self.near_balance_expiry(reserve=True)
        p,checks=self.arm();self.assertIsNotNone(p)
        fake=FakeTransport("lost_ack")
        self.assertEqual("FINAL_PREIO_FENCED",self.late_publisher_read(c,lambda:c.runtime.dispatch_buy_fake(p,fake,**checks)))
        self.assertEqual([],fake.requests)

    def cutoff_fixture(self):
        from unittest.mock import patch
        from test_us_session_gate import at,plan
        with patch.object(coverage.lifecycle,"plan",side_effect=lambda scope:plan(scope,cutoff=at(10,8,1,day=scope.trading_date))):
            c=self.start()
        claim=self.claim();c.prove_current_protection()
        self.assertTrue(c.runtime._gate.allows_buy(c.us,infinite=False))
        return c,claim

    def test_session_cutoff_last_publisher_read_rolls_back_reservation(self):
        c,claim=self.cutoff_fixture()
        self.assertEqual("US_SESSION_ADVISORY_FENCED",self.late_publisher_read(c,lambda:self.reserve(claim),nth=4))
        self.assertEqual(0,c.count(c.buy.reserved))

    def test_session_cutoff_last_publisher_read_cannot_arm(self):
        c,claim=self.cutoff_fixture()
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(claim))
        p,_=self.late_publisher_read(c,self.arm);self.assertIsNone(p)
        self.assertEqual(0,c.count(c.g.dispatch_journal))

    def test_session_cutoff_last_publisher_read_cannot_send(self):
        c,claim=self.cutoff_fixture()
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(claim))
        p,checks=self.arm();self.assertIsNotNone(p)
        fake=FakeTransport("lost_ack")
        self.assertEqual("FINAL_US_SESSION_FENCED",self.late_publisher_read(c,lambda:c.runtime.dispatch_buy_fake(p,fake,**checks)))
        self.assertEqual([],fake.requests)

    def test_held_subscription_revoked_during_last_candidate_read_cannot_send(self):
        from unittest.mock import patch
        c,_=self.ready()
        p,checks=self.arm();self.assertIsNotNone(p)
        fence=c.runtime._native_quote_fence
        read=fence.read_current_bound_observation;calls=[]
        def revoked(*args,**kw):
            calls.append(1)
            if len(calls)==3:
                self.assertTrue(c.proof_gate.revoke_subscription(c.proof_owner,c.held[0]))
            return read(*args,**kw)
        fake=FakeTransport("lost_ack")
        with patch.object(fence,"read_current_bound_observation",side_effect=revoked):
            self.assertEqual("FINAL_NATIVE_QUOTE_FENCED",c.runtime.dispatch_buy_fake(p,fake,**checks))
        self.assertEqual(3,len(calls));self.assertEqual([],fake.requests)
        # Candidate itself stays native/current; only held proof became invalid.
        self.assertIsNotNone(read(c.symbol,now=c.now,max_source_age=timedelta(seconds=5),
            max_observed_age=timedelta(seconds=5),require_two_sided=True,require_exchange_clock=True))

    def test_armed_stale_failure_does_not_release_or_rearm_unknown(self):
        c,_=self.ready()
        p,checks=self.arm();self.assertIsNotNone(p)
        c.now+=timedelta(seconds=6)
        fake=FakeTransport("lost_ack")
        self.assertEqual("FINAL_NATIVE_QUOTE_FENCED",c.runtime.dispatch_buy_fake(p,fake,**checks))
        c.native_quote(c.symbol,c.quote.last,bid=c.quote.bid,ask=c.quote.ask)
        c.restart(c.holdings(),c.expected)
        again,_=self.arm();self.assertIsNone(again)
        self.assertEqual("PERMIT_INVALID_OR_SPENT",c.runtime.dispatch_buy_fake(p,fake,**checks))
        self.assertEqual([],fake.requests)
        with c.engine.connect() as db:
            self.assertEqual("POSSIBLE_SEND",db.execute(sa.select(c.g.dispatch_journal.c.status)).scalar_one())
            self.assertEqual(False,db.execute(sa.select(c.buy.reserved.c.terminal)).scalar_one())
            self.assertEqual("UNRESOLVED",db.execute(sa.select(c.g.attempts.c.attempt_state)).scalar_one())

    def test_native_geometry_changed_after_arm_cannot_send(self):
        c,_=self.ready()
        p,checks=self.arm();self.assertIsNotNone(p)
        c.native_quote(c.symbol,107,bid=106.99,ask=107.01)
        fake=FakeTransport("lost_ack")
        self.assertEqual("FINAL_NATIVE_QUOTE_FENCED",c.runtime.dispatch_buy_fake(p,fake,**checks))
        self.assertEqual([],fake.requests)

    def test_new_generation_fresh_same_price_does_not_authorize_armed_old_buy(self):
        from trader.compact_core_v4.ws_owner import WSOwner,WSPhase
        from trader.compact_core_v4.native_ws_ingress import NativeWSIngress,NativeSubscription
        import test_isolated_ws_supervisor as wire
        c,_=self.ready(0) # account-empty proof remains valid independently
        p,checks=self.arm();self.assertIsNotNone(p)
        old=c.proof_owner
        self.assertTrue(c.proof_gate.retire(old,verified_disconnect=True))
        owner=WSOwner(c.us,"replacement-fixture","generation-2",old.term+1)
        self.assertTrue(c.proof_gate.acquire(owner,phase=WSPhase.TRADE_PM,subscriber_enabled=True,
            native_network_allowed=True,verified_owner=True))
        sub=NativeSubscription(c.symbol,"NASDAQ");key=sub.key("US")
        ingress=NativeWSIngress(c.proof_gate,owner,(sub,))
        self.assertTrue(ingress.record_sent(owner,*key))
        self.assertEqual("ACK",ingress.ingest(owner,wire.ack(key),received_at=c.now).status)
        self.assertTrue(c.runtime._native_quote_fence.bind(c.proof_gate,owner))
        c.proof_owner=owner;c.proof_ingress=ingress
        q=c.native_quote(c.symbol,c.quote.last,bid=c.quote.bid,ask=c.quote.ask)
        self.assertEqual("generation-2",q.event.generation)
        self.assertIsNotNone(c.runtime._native_quote_fence.read_current_bound_observation(c.symbol,now=c.now,
            max_source_age=timedelta(seconds=5),max_observed_age=timedelta(seconds=5),require_two_sided=True,require_exchange_clock=True))
        fake=FakeTransport("lost_ack")
        self.assertEqual("FINAL_NATIVE_QUOTE_FENCED",c.runtime.dispatch_buy_fake(p,fake,**checks))
        self.assertEqual([],fake.requests)

    def test_linked_original_proof_mutation_fences_arm_and_armed_token(self):
        import hashlib,json
        from trader.compact_core_v4.decision_payload import _dump
        c,_=self.ready()
        o=c.runtime._buy.outcomes
        with c.engine.begin() as db:
            row=dict(db.execute(sa.select(o)).mappings().one())
            data=json.loads(row["native_us_buy_proof"])
            changed=_dump(data|{"link":data["link"]|{"qty":3}})
            db.execute(o.update().values(native_us_buy_proof=changed,native_us_buy_digest=hashlib.sha256(changed.encode()).hexdigest()))
        p,_=self.arm();self.assertIsNone(p)
        with c.engine.begin() as db:
            db.execute(o.update().values(native_us_buy_proof=row["native_us_buy_proof"],native_us_buy_digest=row["native_us_buy_digest"]))
        p,checks=self.arm();self.assertIsNotNone(p)
        with c.engine.begin() as db:
            # Equivalent persisted original policy with a changed digest is
            # not the immutable evidence committed by this permit.
            changed=_dump(data|{"owner":data["owner"]|{"term":2}})
            db.execute(o.update().values(native_us_buy_proof=changed,native_us_buy_digest=hashlib.sha256(changed.encode()).hexdigest()))
        fake=FakeTransport("lost_ack")
        self.assertEqual("FINAL_PREIO_FENCED",c.runtime.dispatch_buy_fake(p,fake,**checks))
        self.assertEqual([],fake.requests)

    def test_current_quote_changes_during_geometry_recheck_fails_final_boundary(self):
        from unittest.mock import patch
        from trader.compact_core_v4 import us_prepared_buy_quote as module
        c,_=self.ready()
        p,checks=self.arm();self.assertIsNotNone(p)
        evaluate=module.evaluate_us_entry_advisory
        def race(*args,**kw):
            decision=evaluate(*args,**kw)
            c.native_quote(c.symbol,107,bid=106.99,ask=107.01)
            return decision
        fake=FakeTransport("lost_ack")
        with patch.object(module,"evaluate_us_entry_advisory",side_effect=race):
            self.assertEqual("FINAL_NATIVE_QUOTE_FENCED",c.runtime.dispatch_buy_fake(p,fake,**checks))
        self.assertEqual([],fake.requests)

    def test_process_stops_after_fake_send_remains_possible_send(self):
        c,_=self.ready()
        p,checks=self.arm();self.assertIsNotNone(p)
        fake=FakeTransport("after_send")
        with self.assertRaises(RuntimeError):
            c.runtime.dispatch_buy_fake(p,fake,**checks)
        self.assertEqual(["a"],fake.requests)
        c.restart(c.holdings(),c.expected)
        again,_=self.arm();self.assertIsNone(again)
        self.assertEqual("PERMIT_INVALID_OR_SPENT",c.runtime.dispatch_buy_fake(p,fake,**checks))
        self.assertEqual(["a"],fake.requests)
        with c.engine.connect() as db:
            row=dict(db.execute(sa.select(c.g.dispatch_journal)).mappings().one())
        self.assertEqual("POSSIBLE_SEND",row["status"])
        self.assertEqual(p.us_buy_arm_quote_digest,row["us_buy_arm_digest"])
        self.assertIsNone(row["us_buy_final_digest"])

    @unittest.skipUnless(__import__("os").getenv("CC_V4_ISOLATED_PG")=="1","PG independent ordinary protection during C geometry")
    def test_protection_claim_during_candidate_geometry_fences_final_buy(self):
        from unittest.mock import patch
        from concurrent.futures import ThreadPoolExecutor
        from trader.compact_core_v4 import us_prepared_buy_quote as module
        from trader.execution_state import SemanticActionIdentity
        c,_=self.ready()
        p,checks=self.arm();self.assertIsNotNone(p)
        rt=c.runtime;evaluate=module.evaluate_us_entry_advisory;required=[]
        def race(*args,**kw):
            decision=evaluate(*args,**kw)
            def ordinary():
                held,evidence,risk,runner=coverage.PreparedCoverage.ordinary_quote_claim(self)
                result=rt.complete_pb1_hold(held,**evidence,risk_witness=risk,runner_evidence=runner,
                    custody_snapshot_id=c.protection_snaps[c.held[0]])
                self.assertEqual("US_HARD_STOP_REQUIRES_ORDER",result)
                return held,evidence
            with ThreadPoolExecutor(max_workers=1) as pool:
                required.append(pool.submit(ordinary).result(timeout=2))
            return decision
        fake=FakeTransport("lost_ack")
        with patch.object(module,"evaluate_us_entry_advisory",side_effect=race):
            self.assertEqual("FINAL_PREIO_FENCED",rt.dispatch_buy_fake(p,fake,**checks))
        self.assertEqual(1,len(required));self.assertEqual([],fake.requests)
        self.assertEqual("PERMIT_INVALID_OR_SPENT",rt.dispatch_buy_fake(p,fake,**checks))
        held,args=required[0];sym=held.item.event.symbol;snap=c.protection_snaps[sym]
        ident=SemanticActionIdentity("practice",c.account,"US",c.us.epoch,"US_STANDARD",
            "cycle-"+sym,"SELL:HARD_STOP_FULL_EXIT",c.us.trading_date)
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",rt.reserve_hard_stop(held,**args,identity=ident,
            attempt_id="new-ordinary",client_order_key="new-ordinary",writer_term=1,custody_snapshot_id=snap,
            verified_fresh_custody=True).status)
        sell=rt.arm_sell(identity=ident,symbol=sym,attempt_id="new-ordinary",writer_term=1,
            custody_snapshot_id=snap,verified_fresh_quote=True)
        self.assertEqual("FAKE_ACK_LOST",rt.dispatch_sell_fake(sell,fake,verified_fresh_quote=True))
        self.assertEqual("PERMIT_INVALID_OR_SPENT",rt.dispatch_sell_fake(sell,fake,verified_fresh_quote=True))
        self.assertEqual(["new-ordinary"],fake.requests)

    @unittest.skipUnless(__import__("os").getenv("CC_V4_ISOLATED_PG")=="1" and
        __import__("os").getenv("CC_V4_BASELINE_BUY_QUOTE_PREIO"),"PG exact prior final ordering control")
    def test_previous_final_ordering_reproduces_protection_claim_race(self):
        """Expected failing old behavior: exact previous dispatch ordering."""
        import importlib.util,os
        from unittest.mock import patch
        from concurrent.futures import ThreadPoolExecutor
        from trader.compact_core_v4 import us_prepared_buy_quote as module
        from trader.compact_core_v4 import buy_preio_fence as current
        spec=importlib.util.spec_from_file_location("trader.compact_core_v4._previous_c_buy_preio",
            os.environ["CC_V4_BASELINE_BUY_QUOTE_PREIO"])
        old=importlib.util.module_from_spec(spec);spec.loader.exec_module(old)
        c,_=self.ready()
        p,checks=self.arm();self.assertIsNotNone(p)
        rt=c.runtime;evaluate=module.evaluate_us_entry_advisory;required=[]
        def race(*args,**kw):
            decision=evaluate(*args,**kw)
            def ordinary():
                held,evidence,risk,runner=coverage.PreparedCoverage.ordinary_quote_claim(self)
                result=rt.complete_pb1_hold(held,**evidence,risk_witness=risk,runner_evidence=runner,
                    custody_snapshot_id=c.protection_snaps[c.held[0]])
                self.assertEqual("US_HARD_STOP_REQUIRES_ORDER",result)
                return held
            with ThreadPoolExecutor(max_workers=1) as pool:
                required.append(pool.submit(ordinary).result(timeout=2))
            return decision
        fake=FakeTransport("lost_ack")
        # Exact prior dispatch_fake implementation, same current schema,
        # permit/data types and identical raw native packet.
        with patch.object(old,"_BuyPermit",current._BuyPermit),patch.object(current.IsolatedBuyPreIOFence,
                "dispatch_fake",old.IsolatedBuyPreIOFence.dispatch_fake),patch.object(module,
                "evaluate_us_entry_advisory",side_effect=race):
            self.assertEqual("FAKE_ACK_LOST",rt.dispatch_buy_fake(p,fake,**checks))
        self.assertEqual(1,len(required));self.assertEqual(["a"],fake.requests)
        print("V4_US_C_PRIOR_FINAL_ORDERING_REPRO active_ordinary_sell=1 erroneous_fake_buy=1")

    @unittest.skipUnless(__import__("os").getenv("CC_V4_US_BUY_QUOTE_REPLAY")=="1","dedicated actual prepared BUY replay")
    def test_same_input_native_quote_and_preio(self):
        from unittest.mock import patch
        import random,statistics,importlib.util,os
        from time import perf_counter_ns
        import test_us_prepared_lifecycle as lifecycle
        from trader.compact_core_v4.ws_owner import ScopedWSOwner
        spec=importlib.util.spec_from_file_location("trader.compact_core_v4._base_buy_quote_owner",os.environ["CC_V4_BASELINE_BUY_QUOTE_OWNER"])
        old=importlib.util.module_from_spec(spec);spec.loader.exec_module(old)
        for n in (5,10,15):
            values=[[],[]];buyer=[[],[]];queries=[[],[]]
            rng=random.Random(736+n)
            for _ in range(5):
                order=[0,1];rng.shuffle(order);pair={}
                for arm in order:
                    c=lifecycle.PreparedLifecycle("test_full_lifecycle_5");c.setUp()
                    try:
                        c.prepare(n);self.c=c;rt=c.runtime
                        if arm==0:
                            # The C-free control uses the unchanged #832
                            # protection gate and exact old quote publisher,
                            # with current schema containing unused nullable
                            # C proof columns. Identical raw packet input.
                            rt._buy._prepared_buy_quote=None
                            rt._buy_fence._prepared_buy_quote=None
                        statements=[]
                        def count(*args):statements.append(1)
                        sa.event.listen(c.engine,"before_cursor_execute",count)
                        try:
                            start=perf_counter_ns()
                            with patch.object(ScopedWSOwner,"publish_native_snapshot",
                                old.ScopedWSOwner.publish_native_snapshot if arm==0 else ScopedWSOwner.publish_native_snapshot):
                                c.prove_current_protection()
                                claim=self.claim(eight=True)
                                bs=perf_counter_ns()
                                self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(claim))
                                permit,checks=self.arm();self.assertIsNotNone(permit)
                                c.native_quote(c.symbol,c.quote.last,bid=c.quote.bid,ask=c.quote.ask)
                                fake=FakeTransport("lost_ack")
                                self.assertEqual("FAKE_ACK_LOST",rt.dispatch_buy_fake(permit,fake,**checks))
                                self.assertEqual("PERMIT_INVALID_OR_SPENT",rt.dispatch_buy_fake(permit,fake,**checks))
                                end=perf_counter_ns()
                        finally:sa.event.remove(c.engine,"before_cursor_execute",count)
                        self.assertEqual(["a"],fake.requests)
                        with c.engine.connect() as db:
                            r=db.execute(sa.select(c.buy.reserved)).mappings().one()
                            pair[arm]=(r["qty"],r["reserved_micros"],r["currency"],r["terminal"])
                        values[arm].append((end-start)/1e6);buyer[arm].append((end-bs)/1e6);queries[arm].append(len(statements))
                    finally:c.tearDown()
                self.assertEqual(pair[0],pair[1])
            def stats(xs):return tuple(round(x,3) for x in (statistics.mean(xs),statistics.median(xs),max(xs),max(xs)))
            print(f"V4_US_INDEPENDENT_BUY_QUOTE holdings={n} candidates=8 pairs=5 full_mean_p50_p95_max_ms={stats(values[0])}->{stats(values[1])} BUY_to_fake_native_ms={stats(buyer[0])}->{stats(buyer[1])} SQL={queries} same_economics=1 duplicate=0")
