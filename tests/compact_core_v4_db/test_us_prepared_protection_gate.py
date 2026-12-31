"""Actual prepared US entry protection consumer, isolated source and transport."""
from dataclasses import replace
from datetime import timedelta
from time import perf_counter_ns
import importlib.util
import os
import random
import statistics
from unittest.mock import patch
import unittest

import sqlalchemy as sa

import test_us_prepared_lifecycle as lifecycle
from test_balance_poll import witness
from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.recovery_sources import CustodyRow
from trader.compact_core_v4.us_entry_policy import evaluate_us_frozen_entry_policy
from trader.compact_core_v4.buy_risk_preio import BuyRiskPreIOProof
from trader.compact_core_v4.buy_cash_gate import _micros
from trader.compact_core_v4.preio_fence import FakeTransport
from tests.compact_core_v4.test_us_entry_advisory import build


class PreparedCoverage(unittest.TestCase):
    def start(self,n=5):
        c=lifecycle.PreparedLifecycle("test_full_lifecycle_5")
        c.setUp()
        self.addCleanup(c.tearDown)
        c.prepare(n)
        self.c=c
        return c

    def claim(self,*,eight=False):
        c=self.c;rt=c.runtime
        batch=[(c.item.bar,c.item.window)]
        if eight:
            for symbol in sorted(rt.verified_workset.prep_result.workset.entry_candidates-{c.symbol}):
                item,_,_,_=build(c.us,38,symbol=symbol)
                batch.append((item.bar,item.window))
            self.assertEqual(8,len(batch))
        self.assertEqual(("QUEUED",)*len(batch),rt.offer_bars(tuple(batch)))
        claim=rt.claim_next(Lane.ENTRY,term=1).claim
        self.assertEqual(c.symbol,claim.item.event.symbol)
        return claim

    def reserve(self,claim):
        return self.c.reserve(self.c.runtime,claim,self.c.policy)

    def deny(self,claim):
        self.assertEqual("US_PROTECTION_COVERAGE_UNPROVEN",self.reserve(claim))
        self.assertEqual(0,self.c.count(self.c.buy.reserved))

    def arm(self):
        c=self.c;rt=c.runtime
        reason,_,admission=evaluate_us_frozen_entry_policy(scope=c.us,symbol=c.symbol,
            style=c.inputs["style"],now=c.now,final_qty=2,**c.policy)
        self.assertEqual("US_NATIVE_POLICY_ADVISORY_ALLOWED",reason)
        with c.engine.connect() as db:
            rows=db.execute(sa.select(c.g.custody.c.symbol,c.g.custody.c.snapshot_id,c.g.custody.c.revision,
                c.g.custody.c.holding,c.g.custody.c.orderable).where(c.g.custody.c.market=="US",c.g.custody.c.account==c.account)).all()
            rev=db.execute(sa.select(c.buy.cash.c.revision).where(c.buy.cash.c.market=="US")).scalar_one()
        risk=BuyRiskPreIOProof(admission,rev,c.holdings(),tuple(sorted(tuple(r) for r in rows)),2,
            _micros(c.inputs["limit_price"],"USD"),True,"fixture-final-risk",timedelta(seconds=15))
        checks=dict(verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True,risk_proof=risk)
        permit=rt.arm_buy(identity=c.inputs["identity"],symbol=c.symbol,attempt_id="a",writer_term=1,
            custody_snapshot_id="snap",cash_snapshot_id=c.inputs["cash_snapshot_id"],prep_policy=c.policy,entry_style=c.inputs["style"],**checks)
        return permit,checks

    def cutoff_fixture(self):
        from unittest.mock import patch
        from test_us_session_gate import at,plan
        with patch.object(lifecycle,"plan",side_effect=lambda scope:plan(scope,cutoff=at(10,8,1,day=scope.trading_date))):
            c=self.start()
        claim=self.claim();c.prove_current_protection()
        self.assertTrue(c.runtime._gate.allows_buy(c.us,infinite=False))
        return c,claim

    def crossing_cutoff_in_final_coverage_read(self,c,work):
        calls=[]
        def elapsed(conn,cursor,stmt,parameters,context,executemany):
            # Actual last coverage proof SQL, not an earlier clock call.
            if (stmt.lower().startswith("select cc_v4_iso_decision_event.id ")
                    or stmt.lower().startswith("select cc_v4_iso_decision_event.id\n")) and "us_protection_started" in stmt:
                calls.append(stmt);c.now+=timedelta(seconds=2)
        sa.event.listen(c.engine,"after_cursor_execute",elapsed)
        try:return work()
        finally:
            sa.event.remove(c.engine,"after_cursor_execute",elapsed)
            self.assertEqual(1,len(calls))

    def test_session_cutoff_during_final_coverage_sql_rolls_back_reservation(self):
        c,claim=self.cutoff_fixture()
        self.assertEqual("US_SESSION_ADVISORY_FENCED",self.crossing_cutoff_in_final_coverage_read(c,lambda:self.reserve(claim)))
        self.assertEqual(0,c.count(c.buy.reserved))

    def test_session_cutoff_during_final_coverage_sql_cannot_arm(self):
        c,claim=self.cutoff_fixture()
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(claim))
        p,_=self.crossing_cutoff_in_final_coverage_read(c,self.arm)
        self.assertIsNone(p);self.assertEqual(0,c.count(c.g.dispatch_journal))

    def test_session_cutoff_during_final_coverage_sql_cannot_send(self):
        from trader.compact_core_v4.preio_fence import FakeTransport
        c,claim=self.cutoff_fixture()
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(claim))
        p,checks=self.arm();self.assertIsNotNone(p)
        fake=FakeTransport("lost_ack")
        self.assertEqual("FINAL_US_SESSION_FENCED",self.crossing_cutoff_in_final_coverage_read(c,
            lambda:c.runtime.dispatch_buy_fake(p,fake,**checks)))
        self.assertEqual([],fake.requests)

    def test_native_source_clock_crosschecks_both_layouts_and_DST(self):
        from datetime import datetime,timezone
        from trader.compact_core_v4.us_native_trade_clock import native_us_trade_clock
        from trader.compact_core_v4.native_ws_trade import NativeTradeParser
        from trader.compact_core_v4.native_quote_adapter import adapt_native_quote
        from trader.compact_core_v4.decision_events import ClockSource
        c=self.start(0)
        frame=c.native_packet(c.symbol,c.now,100)
        fields=frame.split("|",3)[-1].split("^")
        helper="^".join(fields);legacy="^".join(["DNAS",c.symbol]+fields[1:])
        for raw in (helper,legacy,helper+"^"):
            row=NativeTradeParser.parse_us_trade(raw)
            proof=row["us_native_clock"]
            self.assertEqual(c.now.timestamp(),proof["native_exchange_epoch"])
            row.update(requested_symbol=c.symbol,source_identity="KIS_WS_PARSED_SYMBOL",
                received_at=c.now.timestamp()+1,source="KIS_WEBSOCKET_COLLECTOR",collector_generation="g")
            quote=adapt_native_quote(row,scope=c.us,symbol=c.symbol,expected_generation="g",local_sequence=1,expected_exchange="NASDAQ")
            self.assertEqual(ClockSource.NATIVE_EXCHANGE,quote.event.clock_source)
            self.assertEqual(1,(quote.event.observed_at-quote.event.source_at).total_seconds())
            self.assertIsNone(adapt_native_quote(row|{"received_at":c.now.timestamp()-1},scope=c.us,symbol=c.symbol,
                expected_generation="g",local_sequence=2,expected_exchange="NASDAQ"))
            self.assertIsNone(adapt_native_quote(row|{"us_native_clock":proof|{"native_exchange_epoch":0}},scope=c.us,symbol=c.symbol,
                expected_generation="g",local_sequence=2,expected_exchange="NASDAQ"))
        malformed=NativeTradeParser.parse_us_trade(c.native_packet(c.symbol,c.now,100,malformed=True).split("|",3)[-1])
        self.assertNotIn("us_native_clock",malformed)
        self.assertNotIn("us_native_clock",NativeTradeParser.parse_us_trade("^".join(fields[:16])))
        def clock(day,local,kday,kst):
            return native_us_trade_clock(exchange="NASDAQ",local_day=day,local_time=local,kst_day=kday,kst_time=kst)
        first=clock("20261101","013000","20261101","143000")
        second=clock("20261101","013000","20261101","153000")
        self.assertEqual(3600,second["native_exchange_epoch"]-first["native_exchange_epoch"])
        self.assertIsNone(clock("20260308","023000","20260308","163000"))
        self.assertIsNone(clock("20261224","100800","20261224","230800"))
        wrong=NativeTradeParser.parse_us_trade(c.native_packet(c.symbol,c.now-timedelta(days=1),100).split("|",3)[-1])
        wrong.update(requested_symbol=c.symbol,source_identity="KIS_WS_PARSED_SYMBOL",received_at=c.now.timestamp(),
            source="KIS_WEBSOCKET_COLLECTOR",collector_generation="g")
        self.assertIsNone(adapt_native_quote(wrong,scope=c.us,symbol=c.symbol,expected_generation="g",local_sequence=2,expected_exchange="NASDAQ"))

    def test_actual_prepared_bridge_ACK_packet_and_reconnect_never_reuse_clock(self):
        from hashlib import sha256
        from trader.compact_core_v4.decision_events import ClockSource
        from trader.compact_core_v4.durable_ws_owner import IsolatedWSLeaseRegistry
        from trader.compact_core_v4.isolated_ws_supervisor import FixtureNativeSocket
        from trader.compact_core_v4.native_ws_ingress import NativeSubscription
        from trader.compact_core_v4.ws_owner import ScopedWSOwner,WSPhase
        from trader.compact_core_v4.ws_reconnect_coordinator import IsolatedWSReconnectCoordinator
        import test_isolated_ws_supervisor as wire
        c=self.start();claim=self.claim(eight=True);rt=c.runtime
        result=rt.refresh_pb1_balance_source(read_balance=lambda s:witness(s,c.account,c.now,
            tuple(CustodyRow(x,10,10) for x in c.held)))
        self.assertEqual("BALANCE_SOURCE_VERIFIED",result.source_status)
        snaps=dict(result.snapshots)
        registry=IsolatedWSLeaseRegistry(c.engine,fixture_clock=lambda:1_800_000_000.)
        registry.metadata.create_all(c.engine)
        self.addCleanup(lambda:registry.metadata.drop_all(c.engine))
        gate=ScopedWSOwner()
        symbols=c.held+(c.symbol,)
        # #829 exact base rejects this explicit prepared runtime class; the
        # candidate permits only the concrete existing isolated subclass.
        control=IsolatedWSReconnectCoordinator(registry=registry,gate=gate,runtime=rt,
            subscriptions=tuple(NativeSubscription(x,"NASDAQ") for x in symbols),transport_factory=FixtureNativeSocket,
            owner_id="fixture-prepared",credential_fingerprint=sha256(b"fixture-prepared").hexdigest(),
            max_subscriptions=len(symbols),capacity_per_symbol=4)
        self.addCleanup(lambda:control.supervisor.stop() if control.supervisor else None)
        flags=dict(phase=WSPhase.TRADE_AM,subscriber_enabled=True,native_network_allowed=True,verified_owner=True)
        self.assertEqual("STARTED",control.step(now_mono=0,**flags))
        tick=0.
        def ack_all():
            nonlocal tick
            for sym in symbols:
                tick+=1
                key=control.supervisor.send_step(now_mono=tick)
                self.assertIsNotNone(key)
                control.supervisor.transport.incoming.append(wire.ack(key))
                self.assertEqual("ACK",control.bridge.receive_step(received_at=c.now,now_mono=tick+.1).ingress_status)
        def feed(symbol,mark=100,*,malformed=False,bid=None,ask=None):
            nonlocal tick
            tick+=1
            control.supervisor.transport.incoming.append(c.native_packet(symbol,c.now,mark,bid,ask,malformed=malformed))
            return control.bridge.receive_step(received_at=c.now,now_mono=tick)
        def hold(symbol,*,malformed=False):
            self.assertEqual(1,feed(symbol,malformed=malformed).queued)
            self.assertEqual("QUEUED",control.bridge.dispatch_one(symbol))
            got=control.bridge.claim_protection(Lane.PB1_PROTECTION,term=1)
            self.assertEqual("CLAIMED",got.status)
            ev=got.claim.item.event
            self.assertEqual(ClockSource.LOCAL_RECEIPT_PROXY if malformed else ClockSource.NATIVE_EXCHANGE,ev.clock_source)
            item,args=lifecycle.hard_fixture(c.us,100,symbol=symbol,cycle="cycle-"+symbol)
            args.pop("now");args["holdings"]=c.holdings()
            risk=dict(scope=c.us,symbol=symbol,contract_sha=args["evidence"]["contract_sha"],
                verified_native_risk_row=True,pilot_enabled=False)
            runner=args["evidence"]|dict(verified_high=100.,high_verified=True,trend_state="HEALTHY",
                trend_verified=True,partial_stage_status="NOT_TRIGGERED",final_stage_status="NOT_TRIGGERED",
                atr_evidence=dict(valid=True,atr14=1.,two_completed_below_stop=False,stop=90.))
            self.assertEqual("US_NATIVE_PROTECTION_HOLD_RECORDED",rt.complete_pb1_hold(got.claim,**args,
                risk_witness=risk,runner_evidence=runner,custody_snapshot_id=snaps[symbol]))
            return ev
        ack_all()
        # Receipt fractional time must not become an exchange watermark
        # that prevents the next genuine whole-second native trade.
        c.now+=timedelta(milliseconds=200)
        old=hold(c.held[0],malformed=True)
        for sym in c.held[1:]:hold(sym)
        self.deny(claim) # explicit receipt-only is not full native-clock coverage
        # Same receipt instant, genuine original two clocks supersede proxy.
        # Shared store's source clock ordering permits equal source instants.
        genuine=hold(c.held[0])
        self.assertNotEqual(old.sequence,genuine.sequence)
        # A newer receipt-only packet cannot reset the last real exchange
        # watermark and accept an actual older native packet.
        tick+=1
        control.supervisor.transport.incoming.append(c.native_packet(c.held[0],c.now,100,malformed=True))
        self.assertEqual(1,control.bridge.receive_step(received_at=c.now,now_mono=tick).queued)
        tick+=1
        control.supervisor.transport.incoming.append(c.native_packet(c.held[0],c.now-timedelta(seconds=1),100))
        self.assertEqual("NO_VERIFIED_TRADE",control.bridge.receive_step(received_at=c.now,now_mono=tick).ingress_status)
        self.assertTrue(control.supervisor.stop())
        self.deny(claim) # a full old generation cannot enter after disconnect
        tick+=1
        status=control.step(now_mono=tick,**flags)
        if status=="RECONNECT_BACKOFF":
            tick+=2;status=control.step(now_mono=tick,**flags)
        self.assertEqual("RECONNECTED",status)
        self.assertNotEqual(genuine.generation,control.supervisor.owner.generation)
        ack_all()
        for sym in c.held:hold(sym)
        self.assertEqual(1,feed(c.symbol,c.quote.last,bid=c.quote.bid,ask=c.quote.ask).unrouted)
        q=gate.read(c.us,c.symbol,now=c.now,max_source_age=timedelta(seconds=5),
            max_observed_age=timedelta(seconds=5),require_two_sided=True,require_exchange_clock=True)
        self.assertIsNotNone(q);self.assertEqual(ClockSource.NATIVE_EXCHANGE,q.event.clock_source)
        c.inputs["quote"]=q
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(claim))
        buy,checks=self.arm();self.assertIsNotNone(buy)
        fake=FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",rt.dispatch_buy_fake(buy,fake,**checks))
        self.assertEqual("PERMIT_INVALID_OR_SPENT",rt.dispatch_buy_fake(buy,fake,**checks))
        self.assertEqual(["a"],fake.requests)

    def test_unqualified_ordinary_roster_cannot_reserve_prepared_buy(self):
        c=self.start();claim=self.claim(eight=True)
        self.deny(claim)
        self.assertEqual(0,c.count(c.buy.slot_claims))

    def test_partial_roster_and_intentional_skip_restart(self):
        c=self.start();claim=self.claim(eight=True)
        c.prove_current_protection(symbols=c.held[:-1])
        self.deny(claim)
        c.prove_current_protection(symbols=c.held[-1:],refresh=False)
        self.assertEqual(1,c.proof_source_calls)
        c.restart(c.holdings(),c.expected)
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(claim))
        permit,checks=self.arm();self.assertIsNotNone(permit)
        fake=FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",c.runtime.dispatch_buy_fake(permit,fake,**checks))
        self.assertEqual("PERMIT_INVALID_OR_SPENT",c.runtime.dispatch_buy_fake(permit,fake,**checks))
        self.assertEqual(["a"],fake.requests)

    def test_source_failure_and_same_time_new_full_roster_fence_old_holds(self):
        c=self.start();claim=self.claim()
        c.prove_current_protection()
        rt=c.runtime
        rows=tuple(CustodyRow(s,10,10) for s in c.held)
        result=rt.poll_balance_source(read_balance=lambda s:replace(witness(s,c.account,c.now,rows),complete=False))
        self.assertEqual("BALANCE_SOURCE_UNVERIFIED",result.status)
        self.deny(claim)
        # Refresh the original scope and native data after backoff; merely
        # acquiring the new source does not grant old proof a fresh clock.
        c.now+=timedelta(seconds=5)
        result=rt.poll_balance_source(read_balance=lambda s:witness(s,c.account,c.now,rows))
        self.assertEqual("BALANCE_SOURCE_VERIFIED",result.status)
        self.deny(claim)
        c.prove_current_protection()
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(claim))

    def test_stale_native_quote_does_not_become_latest_coverage(self):
        c=self.start();claim=self.claim()
        # Legacy HOLD permits a wider age, but it does not establish the
        # five-second complete-protection proof required for new BUY.
        c.prove_current_protection(source_age=6)
        self.deny(claim)
        c.prove_current_protection(refresh=False)
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(claim))

    def test_expired_account_source_even_with_fresh_entry_quote(self):
        c=self.start();claim=self.claim();c.prove_current_protection()
        c.now+=timedelta(seconds=31)
        c.policy=c.policy|dict(snapshot_at=c.now,projected_risk=c.policy["projected_risk"]|{"snapshot_at":c.now.isoformat()})
        # New independent candidate quote; the previous protection clocks
        # are immutable and cannot be refreshed by this quote.
        c.inputs["quote"]=replace(c.quote,event=replace(c.quote.event,source_at=c.now,observed_at=c.now,sequence=2))
        self.deny(claim)
        c.prove_current_protection()
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(claim))

    def test_corrupt_body_new_revision_old_lane_term_and_missing_latest_proof(self):
        c=self.start();claim=self.claim();c.prove_current_protection()
        e=c.inbox.events;mask=sa.and_(e.c.symbol==c.held[0],e.c.state=="NO_ORDER")
        with c.engine.begin() as db:
            row=dict(db.execute(sa.select(e).where(mask)).mappings().one())
        for values in (dict(coverage_proof=None),dict(coverage_digest="f"*64),
                       dict(coverage_proof=row["coverage_proof"]|{"completed_at":(c.now+timedelta(seconds=1)).isoformat()})):
            with c.engine.begin() as db:db.execute(e.update().where(mask).values(**values))
            self.deny(claim)
            with c.engine.begin() as db:db.execute(e.update().where(mask).values(coverage_proof=row["coverage_proof"],coverage_digest=row["coverage_digest"]))
        inv=c.g.custody;phys=sa.and_(inv.c.market=="US",inv.c.symbol==c.held[0],inv.c.account==c.account)
        with c.engine.begin() as db:db.execute(inv.update().where(phys).values(revision=inv.c.revision+1))
        self.deny(claim)
        with c.engine.begin() as db:db.execute(inv.update().where(phys).values(revision=inv.c.revision-1))
        lanes=c.inbox.lanes;pkey=c.inbox.key(c.us,Lane.PB1_PROTECTION)
        with c.engine.begin() as db:db.execute(lanes.update().where(lanes.c.key==pkey).values(term=2))
        self.deny(claim)
        with c.engine.begin() as db:db.execute(lanes.update().where(lanes.c.key==pkey).values(term=1))
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(claim))

    def test_empty_account_requires_actual_complete_empty_and_unknown_not_zero(self):
        c=self.start(0);claim=self.claim()
        self.deny(claim)
        rt=c.runtime
        result=rt.poll_balance_source(read_balance=lambda s:witness(s,c.account,c.now,(CustodyRow("UNKNOWN",1,1),)))
        self.assertEqual("BALANCE_SOURCE_VERIFIED",result.status)
        self.deny(claim)
        c.prove_current_protection()
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(claim))
        permit,checks=self.arm();self.assertIsNotNone(permit)
        fake=FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",rt.dispatch_buy_fake(permit,fake,**checks))
        self.assertEqual(["a"],fake.requests)

    def ordinary_quote_claim(self,mark=93):
        c=self.c;rt=c.runtime;sym=c.held[0]
        item,args=lifecycle.hard_fixture(c.us,mark,symbol=sym,cycle="cycle-"+sym)
        q=c.native_quote(sym,mark)
        args.pop("now");args["holdings"]=c.holdings()
        self.assertEqual(("QUEUED",),rt.offer_quote(q))
        claim=rt.claim_next(Lane.PB1_PROTECTION,term=1).claim
        self.assertEqual(sym,claim.item.event.symbol)
        risk=dict(scope=c.us,symbol=sym,contract_sha=args["evidence"]["contract_sha"],
            verified_native_risk_row=True,pilot_enabled=False)
        runner=args["evidence"]|dict(verified_high=100.,high_verified=True,trend_state="HEALTHY",
            trend_verified=True,partial_stage_status="NOT_TRIGGERED",final_stage_status="NOT_TRIGGERED",
            atr_evidence=dict(valid=True,atr14=1.,two_completed_below_stop=False,stop=90.))
        return claim,args,risk,runner

    def test_ordinary_new_hard_stop_decision_cannot_reuse_prior_hold(self):
        c=self.start();claim=self.claim();c.prove_current_protection()
        held,args,risk,runner=self.ordinary_quote_claim()
        self.assertEqual("US_HARD_STOP_REQUIRES_ORDER",c.runtime.complete_pb1_hold(held,**args,risk_witness=risk,
            runner_evidence=runner,custody_snapshot_id=c.protection_snaps[c.held[0]]))
        self.deny(claim)
        self.assertTrue(c.inbox.finish(held,retry=True))
        self.deny(claim) # a requeued, already-started evaluation isn't untouched data

    def test_ordinary_unproven_evaluation_retries_and_valid_hold_restores_entry(self):
        c=self.start();claim=self.claim();c.prove_current_protection()
        held,args,risk,runner=self.ordinary_quote_claim(100)
        self.assertEqual("US_SOFT_STOP_EVIDENCE_UNPROVEN",c.runtime.complete_pb1_hold(held,**args,
            risk_witness=risk|{"verified_native_risk_row":False},runner_evidence=runner,
            custody_snapshot_id=c.protection_snaps[c.held[0]]))
        self.deny(claim)
        self.assertTrue(c.inbox.finish(held,retry=True))
        self.deny(claim)
        c.restart(c.holdings(),c.expected)
        retry=c.runtime.claim_next(Lane.PB1_PROTECTION,term=1).claim
        self.assertEqual(held.identity,retry.identity)
        self.assertEqual("US_NATIVE_PROTECTION_HOLD_RECORDED",c.runtime.complete_pb1_hold(retry,**args,
            risk_witness=risk,runner_evidence=runner,custody_snapshot_id=c.protection_snaps[c.held[0]]))
        self.assertEqual(1,c.proof_source_calls)
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(claim))

    def test_pending_unstarted_quote_is_not_unproven_evaluation(self):
        c=self.start();claim=self.claim();c.prove_current_protection()
        self.assertEqual(("QUEUED",),c.runtime.offer_quote(c.native_quote(c.held[0],100)))
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(claim))
        buy,checks=self.arm();self.assertIsNotNone(buy)
        fake=FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",c.runtime.dispatch_buy_fake(buy,fake,**checks))
        self.assertEqual(["a"],fake.requests)

    def test_ordinary_claim_after_reserve_blocks_arm_then_fresh_hold_restores(self):
        c=self.start();claim=self.claim();c.prove_current_protection()
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(claim))
        held,args,risk,runner=self.ordinary_quote_claim(100)
        permit,_=self.arm();self.assertIsNone(permit)
        self.assertEqual("US_NATIVE_PROTECTION_HOLD_RECORDED",c.runtime.complete_pb1_hold(held,**args,
            risk_witness=risk,runner_evidence=runner,custody_snapshot_id=c.protection_snaps[c.held[0]]))
        permit,checks=self.arm();self.assertIsNotNone(permit)
        fake=FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",c.runtime.dispatch_buy_fake(permit,fake,**checks))
        self.assertEqual(["a"],fake.requests)

    def test_ordinary_sell_required_after_arm_fences_buy_and_sells_once(self):
        c=self.start();claim=self.claim();c.prove_current_protection()
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(claim))
        buy,checks=self.arm();self.assertIsNotNone(buy)
        held,args,risk,runner=self.ordinary_quote_claim()
        rt=c.runtime;sym=c.held[0];snap=c.protection_snaps[sym]
        self.assertEqual("US_HARD_STOP_REQUIRES_ORDER",rt.complete_pb1_hold(held,**args,risk_witness=risk,
            runner_evidence=runner,custody_snapshot_id=snap))
        fake=FakeTransport("lost_ack")
        self.assertEqual("FINAL_PREIO_FENCED",rt.dispatch_buy_fake(buy,fake,**checks))
        self.assertEqual("PERMIT_INVALID_OR_SPENT",rt.dispatch_buy_fake(buy,fake,**checks))
        from trader.execution_state import SemanticActionIdentity
        identity=SemanticActionIdentity("practice",c.account,"US",c.us.epoch,"US_STANDARD",
            "cycle-"+sym,"SELL:HARD_STOP_FULL_EXIT",c.us.trading_date)
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",rt.reserve_hard_stop(held,**args,
            identity=identity,attempt_id="ordinary",client_order_key="ordinary",writer_term=1,
            custody_snapshot_id=snap,verified_fresh_custody=True).status)
        sell=rt.arm_sell(identity=identity,symbol=sym,attempt_id="ordinary",writer_term=1,custody_snapshot_id=snap,verified_fresh_quote=True)
        self.assertIsNotNone(sell)
        self.assertEqual("FAKE_ACK_LOST",rt.dispatch_sell_fake(sell,fake,verified_fresh_quote=True))
        self.assertEqual("PERMIT_INVALID_OR_SPENT",rt.dispatch_sell_fake(sell,fake,verified_fresh_quote=True))
        self.assertEqual(["ordinary"],fake.requests)

    def test_new_verified_urgent_hard_stop_not_hidden_by_older_hold(self):
        c=self.start();claim=self.claim();c.prove_current_protection()
        rt=c.runtime;sym=c.held[0]
        item,args=lifecycle.hard_fixture(c.us,93,symbol=sym,cycle="cycle-"+sym)
        q=c.native_quote(sym,93)
        args.pop("now");args["holdings"]=c.holdings()
        urgent=rt.claim_urgent_hard_stop(q,term=1,**args)
        self.assertEqual("CLAIMED_URGENT_HARD_STOP",urgent.status)
        self.deny(claim)
        self.assertEqual(0,c.count(c.g.reservations))
        self.assertEqual(sym,urgent.claim.item.event.symbol)
        from trader.execution_state import SemanticActionIdentity
        from test_us_session_runtime import ack,receipt
        from trader.compact_core_v4.us_sell_cash_refresh import USSellCashProof
        from trader.compact_core_v4.close_review import FinalBrokerSnapshot,FinalBrokerHolding
        from trader.compact_core_v4.close_order_review import FinalOrderSnapshot,FinalOrder
        from decimal import Decimal
        identity=SemanticActionIdentity("practice",c.account,"US",c.us.epoch,"US_STANDARD",
            "cycle-"+sym,"SELL:HARD_STOP_FULL_EXIT",c.us.trading_date)
        snap=c.protection_snaps[sym]
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",rt.reserve_hard_stop(urgent.claim,**args,
            identity=identity,attempt_id="urgent",client_order_key="urgent",writer_term=1,
            custody_snapshot_id=snap,verified_fresh_custody=True).status)
        permit=rt.arm_sell(identity=identity,symbol=sym,attempt_id="urgent",writer_term=1,custody_snapshot_id=snap,verified_fresh_quote=True)
        self.assertIsNotNone(permit)
        fake=FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",rt.dispatch_sell_fake(permit,fake,verified_fresh_quote=True))
        # Actual unresolved ACK cannot be bypassed by previous HOLD.
        self.deny(claim)
        self.assertEqual("ACK_BOUND_NO_DISPATCH",ack(rt,identity,sym,"urgent","urgent","91","SELL"))
        d=rt.receipts.receive(identity=identity,symbol=sym,attempt_id="urgent",
            observation=receipt(identity,"urgent","91","SELL",10,10,"93.00"),authoritative_fill=True)
        self.assertEqual("APPLIED",rt.receipts.drain(d))
        self.assertEqual("APPLIED",rt.receipts.drain(d))
        with c.engine.connect() as db:
            rev=db.execute(sa.select(c.g.custody.c.revision).where(c.g.custody.c.market=="US",c.g.custody.c.symbol==sym)).scalar_one()
            cashrev=db.execute(sa.select(c.buy.cash.c.revision).where(c.buy.cash.c.market=="US")).scalar_one()
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",rt.refresh_custody(symbol=sym,expected_revision=rev,
            previous_snapshot_id=snap,new_snapshot_id="settled-urgent",broker_holding=0,broker_orderable=0,verified_fresh_custody=True))
        c.held=tuple(x for x in c.held if x!=sym)
        broker=FinalBrokerSnapshot(c.us,c.now,"c"*64,True,True,"USD",Decimal("1429.75"),
            tuple(FinalBrokerHolding(x,10,10) for x in c.held))
        orders=FinalOrderSnapshot(c.us,c.now,"d"*64,True,(FinalOrder(sym,"NASD","91","SELL",10,10,0,0,Decimal(930)),))
        self.assertEqual("SELL_CASH_REFRESHED_NO_ORDER_AUTHORITY",rt.refresh_sell_cash(
            USSellCashProof(c.us,"cash","sellcash",cashrev,1,orders,broker)))
        c.inputs["cash_snapshot_id"]="sellcash";c.policy=c.policy|dict(holdings=c.holdings())
        c.restart(c.holdings(),c.expected)
        self.deny(claim)
        c.prove_current_protection()
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(claim))
        buy,checks=self.arm();self.assertIsNotNone(buy)
        self.assertEqual("FAKE_ACK_LOST",c.runtime.dispatch_buy_fake(buy,fake,**checks))
        self.assertEqual(["urgent","a"],fake.requests)
        self.assertEqual("PERMIT_INVALID_OR_SPENT",c.runtime.dispatch_buy_fake(buy,fake,**checks))

    def test_verified_urgent_after_arm_blocks_fake_buy_no_duplicate(self):
        c=self.start();claim=self.claim();c.prove_current_protection()
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(claim))
        permit,checks=self.arm();self.assertIsNotNone(permit)
        rt=c.runtime;sym=c.held[0]
        item,args=lifecycle.hard_fixture(c.us,93,symbol=sym,cycle="cycle-"+sym)
        q=c.native_quote(sym,93)
        args.pop("now");args["holdings"]=c.holdings()
        urgent=rt.claim_urgent_hard_stop(q,term=1,**args)
        self.assertEqual("CLAIMED_URGENT_HARD_STOP",urgent.status)
        fake=FakeTransport("lost_ack")
        self.assertEqual("FINAL_PREIO_FENCED",rt.dispatch_buy_fake(permit,fake,**checks))
        self.assertEqual("PERMIT_INVALID_OR_SPENT",rt.dispatch_buy_fake(permit,fake,**checks))
        self.assertEqual([],fake.requests)
        from trader.execution_state import SemanticActionIdentity
        identity=SemanticActionIdentity("practice",c.account,"US",c.us.epoch,"US_STANDARD",
            "cycle-"+sym,"SELL:HARD_STOP_FULL_EXIT",c.us.trading_date)
        snap=c.protection_snaps[sym]
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",rt.reserve_hard_stop(urgent.claim,**args,
            identity=identity,attempt_id="urgent",client_order_key="urgent",writer_term=1,
            custody_snapshot_id=snap,verified_fresh_custody=True).status)
        sell=rt.arm_sell(identity=identity,symbol=sym,attempt_id="urgent",writer_term=1,custody_snapshot_id=snap,verified_fresh_quote=True)
        self.assertIsNotNone(sell)
        self.assertEqual("FAKE_ACK_LOST",rt.dispatch_sell_fake(sell,fake,verified_fresh_quote=True))
        self.assertEqual(["urgent"],fake.requests)
        self.assertEqual("PERMIT_INVALID_OR_SPENT",rt.dispatch_sell_fake(sell,fake,verified_fresh_quote=True))

    def test_receipt_only_latest_native_hold_after_arm_fences_preio(self):
        c=self.start();claim=self.claim();c.prove_current_protection()
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(claim))
        permit,checks=self.arm();self.assertIsNotNone(permit)
        # Existing compatible protection observation may still record HOLD,
        # but the newly malformed wire clock must not count as native-clock
        # coverage or silently expose the older complete proof.
        c.prove_current_protection(symbols=(c.held[0],),refresh=False,malformed=True)
        fake=FakeTransport("lost_ack")
        self.assertEqual("FINAL_PREIO_FENCED",c.runtime.dispatch_buy_fake(permit,fake,**checks))
        self.assertEqual("PERMIT_INVALID_OR_SPENT",c.runtime.dispatch_buy_fake(permit,fake,**checks))
        self.assertEqual([],fake.requests)

    def test_source_superseded_after_arm_fences_before_fake_transport(self):
        c=self.start();claim=self.claim();c.prove_current_protection()
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(claim))
        permit,checks=self.arm();self.assertIsNotNone(permit)
        result=c.runtime.poll_balance_source(read_balance=lambda s:witness(s,c.account,c.now,
            tuple(CustodyRow(x,10,10) for x in c.held)))
        self.assertEqual("BALANCE_SOURCE_VERIFIED",result.status)
        fake=FakeTransport("lost_ack")
        self.assertEqual("FINAL_PREIO_FENCED",c.runtime.dispatch_buy_fake(permit,fake,**checks))
        self.assertEqual("PERMIT_INVALID_OR_SPENT",c.runtime.dispatch_buy_fake(permit,fake,**checks))
        self.assertEqual([],fake.requests)
        self.assertEqual(1,c.count(c.buy.reserved))
        with c.engine.connect() as db:
            self.assertEqual("POSSIBLE_SEND",db.execute(sa.select(c.g.dispatch_journal.c.status)).scalar_one())

    @unittest.skipUnless(os.getenv("CC_V4_ISOLATED_PG")=="1","PostgreSQL transaction guard")
    def test_takeover_does_not_race_fake_transport_or_lock_quote_lane(self):
        c=self.start();claim=self.claim();c.prove_current_protection()
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(claim))
        permit,checks=self.arm();self.assertIsNotNone(permit)
        fake=FakeTransport("lost_ack")
        native_send=FakeTransport._send
        calls=[]
        def during_send(transport,attempt):
            # Real separate DB transaction. The coverage lock defers only
            # term takeover, not reading/claiming the protection advisory.
            from concurrent.futures import ThreadPoolExecutor
            with ThreadPoolExecutor(max_workers=1) as pool:
                changed=pool.submit(c.inbox.takeover,c.us,Lane.PB1_PROTECTION,
                    prior_term=1,new_term=2,isolated_owner_stopped=True).result(timeout=2)
                item,_=lifecycle.hard_fixture(c.us,100,symbol=c.held[0],cycle="cycle-"+c.held[0])
                quote=c.native_quote(c.held[0],100)
                queued=pool.submit(c.runtime.offer_quote,quote).result(timeout=2)
            self.assertEqual(("QUEUED",),queued)
            calls.append(changed)
            return native_send(transport,attempt)
        with patch.object(FakeTransport,"_send",during_send):
            self.assertEqual("FAKE_ACK_LOST",c.runtime.dispatch_buy_fake(permit,fake,**checks))
        self.assertEqual([False],calls)
        self.assertTrue(c.inbox.takeover(c.us,Lane.PB1_PROTECTION,prior_term=1,new_term=2,isolated_owner_stopped=True))
        self.assertEqual(["a"],fake.requests)

    @unittest.skipUnless(os.getenv("CC_V4_ISOLATED_PG")=="1","PostgreSQL independent claim race")
    def test_new_ordinary_claim_between_preio_snapshot_and_final_read(self):
        c=self.start();claim=self.claim();c.prove_current_protection()
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(claim))
        buy,checks=self.arm();self.assertIsNotNone(buy)
        rt=c.runtime;ours=[];original=rt._buy_fence._prepared_protection_current
        from concurrent.futures import ThreadPoolExecutor
        def just_before_final(db,p,t):
            # The pre-I/O snapshot already succeeded and writer is held.
            # Ordinary protection inbox must remain available to a genuine
            # new native claim on a separate DB connection.
            def protection():
                held,args,risk,runner=self.ordinary_quote_claim()
                result=rt.complete_pb1_hold(held,**args,risk_witness=risk,runner_evidence=runner,
                    custody_snapshot_id=c.protection_snaps[c.held[0]])
                self.assertEqual("US_HARD_STOP_REQUIRES_ORDER",result)
                return held,args
            with ThreadPoolExecutor(max_workers=1) as pool:
                ours.append(pool.submit(protection).result(timeout=2))
            return original(db,p,t)
        fake=FakeTransport("lost_ack")
        with patch.object(rt._buy_fence,"_prepared_protection_current",side_effect=just_before_final):
            self.assertEqual("FINAL_PREIO_FENCED",rt.dispatch_buy_fake(buy,fake,**checks))
        self.assertEqual(1,len(ours));self.assertEqual([],fake.requests)
        self.assertEqual("PERMIT_INVALID_OR_SPENT",rt.dispatch_buy_fake(buy,fake,**checks))
        held,args=ours[0];sym=held.item.event.symbol;snap=c.protection_snaps[sym]
        from trader.execution_state import SemanticActionIdentity
        identity=SemanticActionIdentity("practice",c.account,"US",c.us.epoch,"US_STANDARD",
            "cycle-"+sym,"SELL:HARD_STOP_FULL_EXIT",c.us.trading_date)
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",rt.reserve_hard_stop(held,**args,
            identity=identity,attempt_id="late-protection",client_order_key="late-protection",writer_term=1,
            custody_snapshot_id=snap,verified_fresh_custody=True).status)
        sell=rt.arm_sell(identity=identity,symbol=sym,attempt_id="late-protection",writer_term=1,custody_snapshot_id=snap,verified_fresh_quote=True)
        self.assertEqual("FAKE_ACK_LOST",rt.dispatch_sell_fake(sell,fake,verified_fresh_quote=True))
        self.assertEqual("PERMIT_INVALID_OR_SPENT",rt.dispatch_sell_fake(sell,fake,verified_fresh_quote=True))
        self.assertEqual(["late-protection"],fake.requests)

    @unittest.skipUnless(os.getenv("CC_V4_US_COVERAGE_REPLAY")=="1","dedicated exact-base replay")
    def test_same_input_protection_and_buy(self):
        # Old final #829 HOLD implementation; comparison of the additional
        # proof producer/consumer, under identical PREP, source and order.
        from trader.compact_core_v4 import us_pb1_hold_completion as current
        spec=importlib.util.spec_from_file_location("trader.compact_core_v4._base_coverage_hold",os.environ["CC_V4_BASELINE_COVERAGE_MODULE"])
        base=importlib.util.module_from_spec(spec);spec.loader.exec_module(base)
        from trader.compact_core_v4 import balance_poll as current_balance
        spec=importlib.util.spec_from_file_location("trader.compact_core_v4._base_coverage_balance",os.environ["CC_V4_BASELINE_COVERAGE_BALANCE"])
        base_balance=importlib.util.module_from_spec(spec);spec.loader.exec_module(base_balance)
        from trader.compact_core_v4.native_ws_trade import NativeTradeParser
        spec=importlib.util.spec_from_file_location("trader.compact_core_v4._base_coverage_native_parser",os.environ["CC_V4_BASELINE_COVERAGE_PARSER"])
        base_parser=importlib.util.module_from_spec(spec);spec.loader.exec_module(base_parser)
        for n in (5,10,15):
            values=[[],[]];buyer=[[],[]];queries=[[],[]]
            rng=random.Random(902+n)
            for _ in range(5):
                order=[0,1];rng.shuffle(order);pair={}
                for arm in order:
                    c=lifecycle.PreparedLifecycle("test_full_lifecycle_5");c.setUp()
                    try:
                        c.prepare(n);self.c=c;rt=c.runtime
                        # This benchmark isolates the prior protection/native
                        # ingress change, not the separate C final BUY gate.
                        rt._buy._prepared_buy_quote=None
                        rt._buy_fence._prepared_buy_quote=None
                        if arm==0:
                            rt._buy._prepared_protection=None
                            rt._buy_fence._prepared_protection=None
                        statement_count=[]
                        def count(*args):statement_count.append(1)
                        sa.event.listen(c.engine,"before_cursor_execute",count)
                        try:
                            start=perf_counter_ns()
                            with patch.object(current,"complete_verified_hold",base.complete_verified_hold if arm==0 else current.complete_verified_hold),                                 patch.object(current_balance.IsolatedBalancePoll,"poll",base_balance.IsolatedBalancePoll.poll if arm==0 else current_balance.IsolatedBalancePoll.poll),                                 patch.object(NativeTradeParser,"parse_us_trade",base_parser.NativeTradeParser.parse_us_trade if arm==0 else NativeTradeParser.parse_us_trade):
                                c.prove_current_protection()
                            claim=self.claim(eight=True)
                            bs=perf_counter_ns()
                            self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(claim))
                            permit,checks=self.arm();self.assertIsNotNone(permit)
                            fake=FakeTransport("lost_ack")
                            self.assertEqual("FAKE_ACK_LOST",rt.dispatch_buy_fake(permit,fake,**checks))
                            self.assertEqual("PERMIT_INVALID_OR_SPENT",rt.dispatch_buy_fake(permit,fake,**checks))
                            end=perf_counter_ns()
                        finally:sa.event.remove(c.engine,"before_cursor_execute",count)
                        self.assertEqual(["a"],fake.requests)
                        with c.engine.connect() as db:
                            r=db.execute(sa.select(c.buy.reserved)).mappings().one()
                            pair[arm]=(r["qty"],r["reserved_micros"],r["terminal"])
                        values[arm].append((end-start)/1e6);buyer[arm].append((end-bs)/1e6);queries[arm].append(len(statement_count))
                    finally:c.tearDown()
                self.assertEqual(pair[0],pair[1])
            def stats(xs):return tuple(round(x,3) for x in (statistics.mean(xs),statistics.median(xs),max(xs),max(xs)))
            print(f"V4_US_COVERAGE_GATE holdings={n} candidates=8 pairs=5 full_mean_p50_p95_max_ms={stats(values[0])}->{stats(values[1])} BUY_to_fake_native_ms={stats(buyer[0])}->{stats(buyer[1])} SQL={queries} same_economics=1 duplicate=0")
