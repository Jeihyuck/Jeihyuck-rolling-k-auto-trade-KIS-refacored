"""Native KR account source generation -> reserve/arm/final fake transport.

The previous account proof is not authority after a newer failed, partial, or
complete-but-omitted observation. All source rows and orders are isolated.
"""
from dataclasses import replace
from datetime import timedelta
from math import ceil
from statistics import mean,median
from time import perf_counter_ns
import os
import unittest
import sqlalchemy as sa

from trader.compact_core_v4.balance_poll import BalanceCircuitWitness
from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.preio_fence import FakeTransport
import test_balance_poll as balance_fixture
from test_balance_poll import witness,CustodyRow
from test_kr_session_gate import at,quote,bars
import test_kr_pb1_full_protection_scaling as scaling_fixture


class KRBalanceGeneration(unittest.TestCase):
    setUp=balance_fixture.KRAccountBalanceRefresh.setUp
    tearDown=balance_fixture.KRAccountBalanceRefresh.tearDown
    connect=balance_fixture.KRAccountBalanceRefresh.connect
    restart=balance_fixture.KRAccountBalanceRefresh.restart
    count=balance_fixture.KRAccountBalanceRefresh.count
    position=balance_fixture.KRAccountBalanceRefresh.position
    contract=balance_fixture.KRAccountBalanceRefresh.contract
    claim=balance_fixture.KRAccountBalanceRefresh.claim
    reserve=balance_fixture.KRAccountBalanceRefresh.reserve
    rows=balance_fixture.KRAccountBalanceRefresh.rows

    def full(self,s):
        return witness(s,self.account,self.now,(CustodyRow("005930",10,10),CustodyRow("086280",10,10),
                                               CustodyRow("122630",66,66)))
    def refresh(self,source=None):
        return self.rt.refresh_pb1_balance_source(read_balance=source or self.full)
    def time_out(self,s):
        raise TimeoutError("fixture only")
    def old(self):
        result=self.refresh()
        self.assertEqual("BALANCE_SOURCE_VERIFIED",result.source_status)
        return dict(result.snapshots)["005930"]
    def reserve_old(self,snap,attempt="stale",seq=1):
        return self.reserve(self.claim("005930",94,seq=seq),attempt,custody_snapshot_id=snap,
                            native_tick_id=f"native-tick-{seq}")
    def arm(self,out,snap):
        return self.rt.arm_sell(identity=out.identity,symbol="005930",attempt_id=out.attempt_id,
                               writer_term=1,custody_snapshot_id=snap,verified_fresh_quote=True)
    def expect_blocked(self,out):
        if os.getenv("CC_V4_KR_BALANCE_EXPECT_OLD")=="1":
            self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",out.status)
            self.assertEqual(1,self.count(self.g.reservations))
        else:
            self.assertEqual("CUSTODY_UNPROVEN",out.status)
            self.assertEqual(0,self.count(self.g.reservations))

    def test_new_timeout_invalidates_previous_account_proof_across_restart(self):
        snap=self.old();original=self.rows()
        self.now+=timedelta(seconds=1)
        failed=self.refresh(self.time_out)
        self.assertEqual("BALANCE_SOURCE_UNVERIFIED",failed.source_status)
        self.restart()
        deferred=self.refresh(lambda _:self.fail("retry called during existing circuit"))
        self.assertEqual("BALANCE_RETRY_DEFERRED",deferred.source_status)
        self.assertEqual(original,self.rows())  # no position repair
        result=self.reserve_old(snap)
        self.expect_blocked(result)
        if os.getenv("CC_V4_KR_BALANCE_EXPECT_OLD")!="1":
            self.now+=timedelta(seconds=5)
            fresh=self.old()
            out=self.reserve_old(fresh,"recovered",2)
            self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",out.status)
            t=FakeTransport()
            self.assertEqual("FAKE_ACK_OBSERVED",self.rt.dispatch_sell_fake(self.arm(out,fresh),t,verified_fresh_quote=True))
            self.assertEqual(["recovered"],t.requests)

    def test_new_full_omission_same_clock_supersedes_only_old_proof(self):
        snap=self.old();before=self.rows()
        result=self.refresh(lambda s:witness(s,self.account,self.now,(CustodyRow("086280",10,10),CustodyRow("122630",66,66))))
        self.assertEqual("BALANCE_SOURCE_VERIFIED",result.source_status)
        self.assertEqual("BALANCE_SYMBOL_MISSING",dict(result.outcomes)["005930"])
        self.assertEqual(before["005930"],self.rows()["005930"])
        self.assertEqual(before["122630"],self.rows()["122630"])
        self.restart()
        self.expect_blocked(self.reserve_old(snap))
        other=dict(result.snapshots)["086280"]
        out=self.reserve(self.claim("086280",94),"other",custody_snapshot_id=other)
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",out.status)
        t=FakeTransport()
        p=self.rt.arm_sell(identity=out.identity,symbol="086280",attempt_id=out.attempt_id,
                            writer_term=1,custody_snapshot_id=other,verified_fresh_quote=True)
        self.assertEqual("FAKE_ACK_OBSERVED",self.rt.dispatch_sell_fake(p,t,verified_fresh_quote=True))
        self.assertEqual(["other"],t.requests)

    def test_complete_empty_is_not_inferred_to_close_existing_holding(self):
        snap=self.old();before=self.rows()
        result=self.refresh(lambda s:witness(s,self.account,self.now,()))
        self.assertEqual("BALANCE_SOURCE_VERIFIED",result.source_status)
        self.assertEqual((("005930","BALANCE_SYMBOL_MISSING"),("086280","BALANCE_SYMBOL_MISSING")),result.outcomes)
        self.assertEqual(before,self.rows())
        self.expect_blocked(self.reserve_old(snap))

    def test_partial_pages_cannot_reuse_old_snapshot_after_retry_expiry(self):
        snap=self.old()
        self.now+=timedelta(seconds=1)
        result=self.refresh(lambda s:replace(self.full(s),all_exchanges=False))
        self.assertEqual("BALANCE_SOURCE_UNVERIFIED",result.source_status)
        self.now+=timedelta(seconds=6)
        self.restart()
        self.expect_blocked(self.reserve_old(snap))

    def test_circuit_refusal_without_http_does_not_certify_old_source(self):
        snap=self.old()
        self.now+=timedelta(seconds=1)
        result=self.refresh(lambda s:BalanceCircuitWitness(s,self.now,self.now+timedelta(seconds=2),
            "GET /uapi/domestic-stock/v1/trading/inquire-balance"))
        self.assertEqual("BALANCE_SOURCE_CIRCUIT_OPEN",result.source_status)
        with self.engine.connect() as db:
            self.assertEqual(0,db.execute(sa.select(self.g.balance_poll_state.c.failures)).scalar_one())
        self.now+=timedelta(seconds=3)
        self.expect_blocked(self.reserve_old(snap))

    def test_active_new_read_cannot_use_older_generation(self):
        snap=self.old();self.now+=timedelta(seconds=1)
        def current(s):
            self.expect_blocked(self.reserve_old(snap))
            return self.full(s)
        # Exact poll lease is held while this isolated callback simulates a
        # simultaneous decision; no DB lock is held across the source read.
        self.assertEqual("BALANCE_SOURCE_VERIFIED",self.refresh(current).source_status)

    def test_new_failure_before_arm_never_creates_possible_send(self):
        snap=self.old();out=self.reserve_old(snap,"before-arm")
        self.now+=timedelta(seconds=1)
        self.assertEqual("BALANCE_SOURCE_UNVERIFIED",self.refresh(self.time_out).source_status)
        permit=self.arm(out,snap)
        if os.getenv("CC_V4_KR_BALANCE_EXPECT_OLD")=="1":
            self.assertIsNotNone(permit)
            self.assertEqual(1,self.count(self.g.dispatch_journal))
            return
        self.assertIsNone(permit)
        self.assertEqual(0,self.count(self.g.dispatch_journal))
        self.restart()
        self.assertIsNone(self.arm(out,snap))
        with self.engine.connect() as db:
            self.assertEqual("CREATED",db.execute(sa.select(self.g.attempts.c.attempt_state)).scalar_one())
        self.assertEqual("LOCAL_NO_SEND_RECORDED_NO_DISPATCH",self.rt.retire_unarmed_pretrade_no_send(
            identity=out.identity,symbol="005930",attempt_id="before-arm",client_key="client-before-arm"))
        self.restart()
        self.assertEqual("LOCAL_NO_SEND_ALREADY_RECORDED",self.rt.retire_unarmed_pretrade_no_send(
            identity=out.identity,symbol="005930",attempt_id="before-arm",client_key="client-before-arm"))
        self.now+=timedelta(seconds=5)
        fresh=self.old()
        self.now+=timedelta(seconds=1)
        no_signal=self.reserve(self.claim("005930",100,seq=2),"recovered-price",custody_snapshot_id=fresh,
            native_tick_id="native-tick-2",prior_balance_denial_attempt_id="before-arm")
        self.assertEqual("KR_NATIVE_PROTECTION_NOT_TRIGGERED",no_signal.status)
        self.assertEqual(1,self.count(self.g.reservations))
        self.now+=timedelta(seconds=1)
        retry=self.reserve(self.claim("005930",94,seq=3),"safe-retry",custody_snapshot_id=fresh,
            native_tick_id="native-tick-3",prior_balance_denial_attempt_id="before-arm")
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",retry.status)
        fake=FakeTransport()
        permit=self.arm(retry,fresh)
        self.assertEqual("FAKE_ACK_OBSERVED",self.rt.dispatch_sell_fake(permit,fake,verified_fresh_quote=True))
        self.assertEqual("PERMIT_INVALID_OR_SPENT",self.rt.dispatch_sell_fake(permit,fake,verified_fresh_quote=True))
        self.assertEqual(["safe-retry"],fake.requests)

    def test_complete_omission_after_arm_never_transports(self):
        snap=self.old();out=self.reserve_old(snap,"omitted")
        permit=self.arm(out,snap)
        result=self.refresh(lambda scope:witness(scope,self.account,self.now,(CustodyRow("086280",10,10),)))
        self.assertEqual("BALANCE_SOURCE_VERIFIED",result.source_status)
        fake=FakeTransport()
        status=self.rt.dispatch_sell_fake(permit,fake,verified_fresh_quote=True)
        if os.getenv("CC_V4_KR_BALANCE_EXPECT_OLD")=="1":
            self.assertEqual(("FAKE_ACK_OBSERVED",["omitted"]),(status,fake.requests))
            return
        self.assertEqual(("FINAL_BALANCE_NO_TRANSPORT_RECORDED",[]),(status,fake.requests))
        self.restart()
        self.assertEqual("BALANCE_NO_SEND_RETIRED_NEEDS_REFRESH",self.rt.retire_balance_no_send(
            identity=out.identity,symbol="005930",attempt_id="omitted",client_key="client-omitted"))

    def test_failure_after_arm_records_exact_no_transport_and_recovery_once(self):
        snap=self.old();out=self.reserve_old(snap,"armed")
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",out.status)
        permit=self.arm(out,snap)
        self.assertIsNotNone(permit)
        self.now+=timedelta(seconds=1)
        self.assertEqual("BALANCE_SOURCE_UNVERIFIED",self.refresh(self.time_out).source_status)
        fake=FakeTransport()
        status=self.rt.dispatch_sell_fake(permit,fake,verified_fresh_quote=True)
        if os.getenv("CC_V4_KR_BALANCE_EXPECT_OLD")=="1":
            self.assertEqual(("FAKE_ACK_OBSERVED",["armed"]),(status,fake.requests));return
        self.assertEqual(("FINAL_BALANCE_NO_TRANSPORT_RECORDED",[]),(status,fake.requests))
        self.assertEqual("PERMIT_INVALID_OR_SPENT",self.rt.dispatch_sell_fake(permit,fake,verified_fresh_quote=True))
        self.restart()
        with self.engine.connect() as db:
            self.assertEqual("UNRESOLVED",db.execute(sa.select(self.g.attempts.c.attempt_state)).scalar_one())
            self.assertFalse(db.execute(sa.select(self.g.reservations.c.terminal)).scalar_one())
        self.assertEqual("BALANCE_NO_SEND_RETIRED_NEEDS_REFRESH",self.rt.retire_balance_no_send(
            identity=out.identity,symbol="005930",attempt_id="armed",client_key="client-armed"))
        self.restart()
        self.assertEqual("BALANCE_NO_SEND_ALREADY_RETIRED",self.rt.retire_balance_no_send(
            identity=out.identity,symbol="005930",attempt_id="armed",client_key="client-armed"))
        self.now+=timedelta(seconds=5)
        current=self.old()
        self.now+=timedelta(seconds=1)
        retry=self.reserve(self.claim("005930",94,seq=2),"recovered",custody_snapshot_id=current,
            native_tick_id="native-tick-2",prior_balance_denial_attempt_id="armed")
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",retry.status)
        p=self.arm(retry,current)
        self.assertEqual("FAKE_ACK_OBSERVED",self.rt.dispatch_sell_fake(p,fake,verified_fresh_quote=True))
        self.assertEqual(["recovered"],fake.requests)

    def test_lost_ack_not_reclassified_by_later_source_failure(self):
        snap=self.old();out=self.reserve_old(snap,"unknown")
        fake=FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",self.rt.dispatch_sell_fake(self.arm(out,snap),fake,verified_fresh_quote=True))
        self.now+=timedelta(seconds=1)
        self.refresh(self.time_out);self.restart()
        if os.getenv("CC_V4_KR_BALANCE_EXPECT_OLD")!="1":
            self.assertEqual("LOCAL_NO_SEND_EXTERNAL_EVIDENCE_PRESENT",self.rt.retire_unarmed_pretrade_no_send(
                identity=out.identity,symbol="005930",attempt_id="unknown",client_key="client-unknown"))
        self.assertEqual("BALANCE_NO_SEND_JOURNAL_UNPROVEN",self.rt.retire_balance_no_send(
            identity=out.identity,symbol="005930",attempt_id="unknown",client_key="client-unknown"))
        self.assertEqual(["unknown"],fake.requests)

    def test_original_observed_clock_cannot_be_rewritten_to_renew_stale_balance(self):
        snap=self.old();self.now+=timedelta(seconds=31)
        row=self.rows()["005930"];proof=dict(row["account_source_proof"])
        proof["observed"]=self.now.isoformat()
        with self.engine.begin() as db:db.execute(self.g.custody.update().where(
            self.g.custody.c.market=="KR",self.g.custody.c.symbol=="005930").values(account_source_proof=proof))
        self.expect_blocked(self.reserve_old(snap))

    def test_valid_intentional_reuse_without_new_poll_survives_restart(self):
        snap=self.old();self.now+=timedelta(seconds=3);self.restart()
        out=self.reserve_old(snap,"valid")
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",out.status)
        t=FakeTransport()
        self.assertEqual("FAKE_ACK_OBSERVED",self.rt.dispatch_sell_fake(self.arm(out,snap),t,verified_fresh_quote=True))
        self.assertEqual(["valid"],t.requests)


class KRBalanceGenerationBenchmark(unittest.TestCase):
    setup_case=scaling_fixture.KRFullProtectionScaling.setup_case
    cleanup_case=scaling_fixture.KRFullProtectionScaling.cleanup_case
    native=scaling_fixture.KRFullProtectionScaling.native

    def sample(self,n):
        self.setup_case(n)
        try:
            candidates=frozenset(str(200000+i) for i in range(10))
            self.rt._workset=replace(self.rt._workset,observation_candidates=candidates,entry_candidates=candidates)
            # The pending entry lane is real, but no BUY policy is changed.
            b,w=bars(self.scope,sorted(candidates)[0],at(9),130)
            self.assertEqual(("QUEUED",),self.rt.offer_bars(((b,w),)))
            self.assertEqual("CLAIMED",self.rt.claim_next(Lane.ENTRY,term=1).status)
            sql=[];calls=[]
            def count(conn,cursor,stmt,p,ctx,many):sql.append(stmt)
            def source(s):
                calls.append(s)
                return witness(s,self.account,self.now,tuple(CustodyRow(symbol,10,10) for symbol in self.symbols))
            sa.event.listen(self.engine,"before_cursor_execute",count)
            start=perf_counter_ns()
            try:
                result=self.rt.refresh_pb1_balance_source(read_balance=source)
                self.assertEqual("BALANCE_SOURCE_VERIFIED",result.source_status)
                snapshots=dict(result.snapshots)
                read_ms=(perf_counter_ns()-start)/1e6;read_sql=len(sql)
                t=FakeTransport("lost_ack")
                for symbol in self.symbols:
                    self.assertEqual(("QUEUED",),self.rt.offer_quote(quote(self.scope,symbol,self.now,94)))
                for symbol in self.symbols:
                    claim=self.rt.claim_next(Lane.PB1_PROTECTION,term=1).claim
                    self.assertEqual(symbol,claim.item.event.symbol)
                    args=self.native(symbol,94,1)|dict(custody_snapshot_id=snapshots[symbol])
                    out=self.rt.reserve_pb1_protection(claim,**args)
                    self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",10),(out.status,out.qty))
                    permit=self.rt.arm_sell(identity=out.identity,symbol=symbol,attempt_id=out.attempt_id,
                        writer_term=1,custody_snapshot_id=snapshots[symbol],verified_fresh_quote=True)
                    self.assertEqual("FAKE_ACK_LOST",self.rt.dispatch_sell_fake(permit,t,verified_fresh_quote=True))
                    self.assertEqual("PERMIT_INVALID_OR_SPENT",self.rt.dispatch_sell_fake(permit,t,verified_fresh_quote=True))
                total=(perf_counter_ns()-start)/1e6
            finally:sa.event.remove(self.engine,"before_cursor_execute",count)
            self.assertEqual(1,len(calls))
            self.assertEqual([f"attempt-{s}-1" for s in self.symbols],t.requests)
            with self.engine.connect() as db:
                reserves=db.execute(sa.select(self.g.reservations.c.requested,self.g.reservations.c.filled,
                    self.g.reservations.c.terminal).order_by(self.g.reservations.c.attempt_id)).all()
                self.assertEqual([(10,0,False)]*n,reserves)
            return total,read_ms,len(sql),read_sql
        finally:self.cleanup_case()

    @unittest.skipUnless(os.getenv("CC_V4_KR_BALANCE_GENERATION_BENCH")=="1","dedicated native replay only")
    def test_native_same_input(self):
        repeats=12
        for n in (5,10,15):
            self.sample(n)  # excluded warm-up
            values=[self.sample(n) for _ in range(repeats)]
            fmt=lambda xs:"/".join(f"{v:.3f}" for v in (mean(xs),median(xs),sorted(xs)[ceil(.95*len(xs))-1],max(xs)))
            print(f"KR_BALANCE_GENERATION mode={os.getenv('CC_V4_KR_BALANCE_EXPECT_OLD','0')} holdings={n} candidates=10 repeats={repeats} "
                  f"full_ms_mean_p50_p95_max={fmt([v[0] for v in values])} "
                  f"refresh_ms_mean_p50_p95_max={fmt([v[1] for v in values])} "
                  f"sql_full={values[0][2]} sql_refresh={values[0][3]} source_calls=1 duplicate_sends=0")

