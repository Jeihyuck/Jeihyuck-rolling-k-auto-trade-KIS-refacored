"""Actual native TP lifecycle across never-armed source invalidation."""
from datetime import timedelta
import os
import unittest
import sqlalchemy as sa
import test_kr_balance_generation as balance
import test_kr_tp_stage_ledger as stages
import test_kr_pb1_full_protection_scaling as scaling
from math import ceil
from statistics import mean,median
from time import perf_counter_ns
from dataclasses import replace
from test_kr_session_gate import at,bars,quote
from trader.compact_core_v4.decision_events import Lane
from test_balance_poll import witness,CustodyRow
from trader.compact_core_v4.preio_fence import FakeTransport


class KRUnarmedTP(unittest.TestCase):
    setUp=balance.KRBalanceGeneration.setUp
    tearDown=balance.KRBalanceGeneration.tearDown
    count=balance.KRBalanceGeneration.count
    connect=balance.KRBalanceGeneration.connect
    restart=balance.KRBalanceGeneration.restart
    position=balance.KRBalanceGeneration.position
    contract=balance.KRBalanceGeneration.contract
    claim=balance.KRBalanceGeneration.claim
    reserve=balance.KRBalanceGeneration.reserve
    rows=balance.KRBalanceGeneration.rows
    full=balance.KRBalanceGeneration.full
    refresh=balance.KRBalanceGeneration.refresh
    old=balance.KRBalanceGeneration.old
    time_out=balance.KRBalanceGeneration.time_out
    original_fill=stages.KRExactTPStages.original_fill
    updated=stages.KRExactTPStages.updated
    ledger=stages.KRExactTPStages.ledger
    symbol="005930"

    def arm(self,out,symbol,**changes):
        return self.rt.arm_sell(identity=out.identity,symbol=symbol,attempt_id=out.attempt_id,
            writer_term=1,verified_fresh_quote=True,**changes)

    def prior(self):
        snap=self.old()
        out=self.reserve(self.claim(self.symbol,108),"tp1",custody_snapshot_id=snap)
        self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",2),(out.status,out.qty))
        self.now+=timedelta(seconds=1)
        self.refresh(self.time_out)
        self.assertIsNone(self.arm(out,self.symbol,custody_snapshot_id=snap))
        self.restart()
        self.assertEqual("LOCAL_NO_SEND_RECORDED_NO_DISPATCH",self.rt.retire_unarmed_pretrade_no_send(
            identity=out.identity,symbol=self.symbol,attempt_id="tp1",client_key="client-tp1"))
        self.restart()
        self.now+=timedelta(seconds=5)
        fresh=self.old()
        self.now+=timedelta(seconds=1)
        return out,fresh

    def retry(self,snap,seq=2,mark=108,attempt="tp2",**changes):
        return self.reserve(self.claim(self.symbol,mark,seq),attempt,**(dict(
            custody_snapshot_id=snap,native_tick_id=f"native-tick-{seq}",prior_balance_denial_attempt_id="tp1")|changes))

    def test_rearm_same_tp_then_exact_fill_and_next_stage(self):
        old,fresh=self.prior()
        retry=self.retry(fresh)
        if os.getenv("CC_V4_KR_TP_EXPECT_OLD")=="1":
            self.assertEqual("KR_NATIVE_STAGE_TERMINAL_UNPROVEN",retry.status);return
        self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",old.qty,old.identity.action),
                         (retry.status,retry.qty,retry.identity.action))
        self.original_fill(retry,2,fresh)
        self.restart()
        l=self.ledger()
        self.assertEqual(("KR_NATIVE_STAGE_LEDGER_VERIFIED","TP2"),(l.status,l.next_stage))
        self.assertEqual(2,l.states["TP1"]["filled_qty"])
        self.now+=timedelta(seconds=1)
        result=self.refresh(lambda s:witness(s,self.account,self.now,(CustodyRow(self.symbol,8,8),CustodyRow("086280",10,10))))
        new=dict(result.snapshots)[self.symbol]
        self.now+=timedelta(seconds=1)
        tp2=self.reserve(self.claim(self.symbol,108,seq=3),"tp3",**(self.updated(8)|dict(
            custody_snapshot_id=new,native_tick_id="native-tick-3")))
        self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",2,"SELL:KR_TAKE_PROFIT_TP2:KR_US_TP2"),
            (tp2.status,tp2.qty,tp2.identity.action))
        fake=FakeTransport();permit=self.arm(tp2,self.symbol,custody_snapshot_id=new)
        self.assertEqual("FAKE_ACK_OBSERVED",self.rt.dispatch_sell_fake(permit,fake,verified_fresh_quote=True))
        self.assertEqual("PERMIT_INVALID_OR_SPENT",self.rt.dispatch_sell_fake(permit,fake,verified_fresh_quote=True))
        self.assertEqual(["tp3"],fake.requests)
        self.assertEqual(2,self.count(self.g.dispatch_journal))

    def test_tp2_and_tp3_retry_exact_same_tranche_after_prior_native_receipts(self):
        def fresh(qty):
            self.now+=timedelta(seconds=1)
            result=self.refresh(lambda scope:witness(scope,self.account,self.now,
                (CustodyRow(self.symbol,qty,qty),CustodyRow("086280",10,10))))
            self.assertEqual("BALANCE_SOURCE_VERIFIED",result.source_status)
            return dict(result.snapshots)[self.symbol]
        def propose(seq,qty,snap,**changes):
            self.now+=timedelta(seconds=1)
            return self.reserve(self.claim(self.symbol,108,seq),"tp"+str(seq),**(self.updated(qty)|dict(
                custody_snapshot_id=snap,native_tick_id=f"native-tick-{seq}")|changes))
        snap=self.old();tp1=propose(1,10,snap)
        self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",2),(tp1.status,tp1.qty))
        self.original_fill(tp1,1,snap);self.restart()
        for seq,qty,tranche,stage in ((2,8,2,"TP2"),(4,6,1,"TP3")):
            snap=fresh(qty);old=propose(seq,qty,snap)
            self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",tranche,
                f"SELL:KR_TAKE_PROFIT_{stage}:KR_US_{stage}"),(old.status,old.qty,old.identity.action))
            self.now+=timedelta(seconds=1);self.refresh(self.time_out)
            self.assertIsNone(self.arm(old,self.symbol,custody_snapshot_id=snap))
            self.restart()
            self.assertEqual("LOCAL_NO_SEND_RECORDED_NO_DISPATCH",self.rt.retire_unarmed_pretrade_no_send(
                identity=old.identity,symbol=self.symbol,attempt_id=old.attempt_id,client_key="client-"+old.attempt_id))
            self.restart();self.now+=timedelta(seconds=5)
            snap=fresh(qty)
            retry=propose(seq+1,qty,snap,prior_balance_denial_attempt_id=old.attempt_id)
            if os.getenv("CC_V4_KR_TP_EXPECT_OLD")=="1":
                self.assertEqual("KR_NATIVE_STAGE_TERMINAL_UNPROVEN",retry.status);return
            self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",tranche,old.identity.action),
                (retry.status,retry.qty,retry.identity.action))
            self.original_fill(retry,seq+1,snap);self.restart()
        l=self.ledger()
        self.assertEqual("KR_NATIVE_STAGE_LEDGER_VERIFIED",l.status)
        self.assertEqual([2,2,1],[l.states[stage]["filled_qty"] for stage in ("TP1","TP2","TP3")])
        self.assertIsNone(l.next_stage)
        self.assertEqual(3,self.count(self.g.dispatch_journal))

    def test_other_symbol_cannot_use_old_stage_identity(self):
        _,fresh=self.prior()
        other=self.rows()["086280"]["snapshot_id"]
        blocked=self.reserve(self.claim("086280",108,seq=2),"foreign",custody_snapshot_id=other,
            native_tick_id="native-tick-2",prior_balance_denial_attempt_id="tp1")
        self.assertEqual("BALANCE_REARM_PROOF_UNPROVEN",blocked.status)
        self.assertEqual(1,self.count(self.g.reservations))

    def test_no_signal_cannot_retry_when_price_recovers_below_tp(self):
        _,fresh=self.prior()
        no=self.retry(fresh,mark=100)
        self.assertEqual("KR_NATIVE_PROTECTION_NOT_TRIGGERED",no.status)
        self.assertEqual(0,self.count(self.g.dispatch_journal))
        if os.getenv("CC_V4_KR_TP_EXPECT_OLD")=="1":return
        self.now+=timedelta(seconds=1)
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",self.retry(fresh,seq=3,attempt="tp3").status)

    def test_late_ack_evidence_blocks_excluded_old_attempt(self):
        old,fresh=self.prior()
        with self.engine.begin() as conn:
            conn.execute(self.g.ack_bindings.insert().values(attempt_id="tp1",market="KR",account=self.account,
                symbol=self.symbol,side="SELL",trade_date=self.scope.trading_date,exchange="KRX",
                broker_order_no="fixture-late",client_key="client-tp1",proof_digest="fixture"))
        self.assertEqual("KR_NATIVE_STAGE_TERMINAL_UNPROVEN",self.retry(fresh).status)
        self.assertEqual(1,self.count(self.g.reservations))
        self.assertEqual(0,self.count(self.g.dispatch_journal))

    def test_wrong_prior_and_stale_quote_cannot_rearm(self):
        _,fresh=self.prior()
        out=self.retry(fresh,prior_balance_denial_attempt_id="foreign")
        if os.getenv("CC_V4_KR_TP_EXPECT_OLD")=="1":
            self.assertEqual("KR_NATIVE_STAGE_TERMINAL_UNPROVEN",out.status);return
        self.assertEqual("BALANCE_REARM_PROOF_UNPROVEN",out.status)
        self.now+=timedelta(seconds=1)
        self.now-=timedelta(seconds=3)
        claim=self.claim(self.symbol,108,seq=3)
        self.now+=timedelta(seconds=34)
        old=self.reserve(claim,"stale",custody_snapshot_id=fresh,
            native_tick_id="native-tick-3",prior_balance_denial_attempt_id="tp1")
        self.assertNotEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",old.status)
        self.assertEqual(1,self.count(self.g.reservations))

    def test_partial_retry_cannot_advance_stage(self):
        _,fresh=self.prior();retry=self.retry(fresh)
        if os.getenv("CC_V4_KR_TP_EXPECT_OLD")=="1":
            self.assertEqual("KR_NATIVE_STAGE_TERMINAL_UNPROVEN",retry.status);return
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",retry.status)
        self.original_fill(retry,2,fresh,partial=True)
        self.restart()
        self.assertNotEqual("KR_NATIVE_STAGE_LEDGER_VERIFIED",self.ledger().status)
        self.assertEqual(1,self.count(self.g.dispatch_journal))

    def test_hidden_extra_attempt_or_ordinal_gap_blocks_settled_stage(self):
        _,fresh=self.prior();retry=self.retry(fresh)
        if os.getenv("CC_V4_KR_TP_EXPECT_OLD")=="1":
            self.assertEqual("KR_NATIVE_STAGE_TERMINAL_UNPROVEN",retry.status);return
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",retry.status)
        self.original_fill(retry,2,fresh)
        self.restart()
        self.assertEqual("KR_NATIVE_STAGE_LEDGER_VERIFIED",self.ledger().status)
        with self.engine.begin() as c:
            c.execute(self.g.attempts.update().where(self.g.attempts.c.attempt_id=="tp2").values(attempt_no=3))
        self.assertEqual("KR_NATIVE_STAGE_ATTEMPT_AMBIGUOUS",self.ledger().status)
        with self.engine.begin() as c:
            c.execute(self.g.attempts.update().where(self.g.attempts.c.attempt_id=="tp2").values(attempt_no=2))
            clone=dict(c.execute(sa.select(self.g.attempts).where(self.g.attempts.c.attempt_id=="tp2")).mappings().one())
            clone.update(attempt_id="orphan-third",attempt_no=3,client_order_key="orphan-client",
                attempt_state="CREATED",authoritative=False,cumulative_filled_qty=None)
            c.execute(self.g.attempts.insert().values(**clone))
        self.restart()
        self.assertEqual("KR_NATIVE_STAGE_ATTEMPT_AMBIGUOUS",self.ledger().status)

    def test_lost_ack_cannot_be_retired_or_retried(self):
        snap=self.old()
        old=self.reserve(self.claim(self.symbol,108),"tp1",custody_snapshot_id=snap)
        fake=FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",self.rt.dispatch_sell_fake(self.arm(old,self.symbol,custody_snapshot_id=snap),fake,
            verified_fresh_quote=True))
        self.now+=timedelta(seconds=1);self.refresh(self.time_out);self.restart()
        self.assertEqual("LOCAL_NO_SEND_EXTERNAL_EVIDENCE_PRESENT",self.rt.retire_unarmed_pretrade_no_send(
            identity=old.identity,symbol=self.symbol,attempt_id="tp1",client_key="client-tp1"))
        self.now+=timedelta(seconds=5)
        current=self.refresh()
        self.assertEqual("BALANCE_SOURCE_VERIFIED",current.source_status)
        self.assertNotIn(self.symbol,dict(current.snapshots))
        self.now+=timedelta(seconds=1)
        blocked=self.retry(snap)
        self.assertEqual("KR_NATIVE_STAGE_TERMINAL_UNPROVEN",blocked.status)
        self.assertEqual(["tp1"],fake.requests)



class KRTpNormalBenchmark(unittest.TestCase):
    setup_case=scaling.KRFullProtectionScaling.setup_case
    cleanup_case=scaling.KRFullProtectionScaling.cleanup_case
    native=scaling.KRFullProtectionScaling.native

    def sample(self,n):
        self.setup_case(n)
        try:
            candidates=frozenset(str(200000+i) for i in range(10))
            self.rt._workset=replace(self.rt._workset,observation_candidates=candidates,entry_candidates=candidates)
            b,w=bars(self.scope,sorted(candidates)[0],at(9),130)
            self.assertEqual(("QUEUED",),self.rt.offer_bars(((b,w),)))
            self.assertEqual("CLAIMED",self.rt.claim_next(Lane.ENTRY,term=1).status)
            sql=[];calls=[]
            def count(conn,cursor,stmt,params,context,many):sql.append(stmt)
            def source(s):
                calls.append(s)
                return witness(s,self.account,self.now,tuple(CustodyRow(sym,10,10) for sym in self.symbols))
            sa.event.listen(self.engine,"before_cursor_execute",count)
            start=perf_counter_ns()
            try:
                result=self.rt.refresh_pb1_balance_source(read_balance=source)
                self.assertEqual("BALANCE_SOURCE_VERIFIED",result.source_status)
                snaps=dict(result.snapshots)
                t=FakeTransport("lost_ack")
                for sym in self.symbols:
                    self.assertEqual(("QUEUED",),self.rt.offer_quote(quote(self.scope,sym,self.now,108)))
                for sym in self.symbols:
                    claim=self.rt.claim_next(Lane.PB1_PROTECTION,term=1).claim
                    self.assertEqual(sym,claim.item.event.symbol)
                    out=self.rt.reserve_pb1_protection(claim,**(self.native(sym,108,1)|dict(custody_snapshot_id=snaps[sym])))
                    self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",2),(out.status,out.qty))
                    permit=self.rt.arm_sell(identity=out.identity,symbol=sym,attempt_id=out.attempt_id,
                        writer_term=1,custody_snapshot_id=snaps[sym],verified_fresh_quote=True)
                    self.assertEqual("FAKE_ACK_LOST",self.rt.dispatch_sell_fake(permit,t,verified_fresh_quote=True))
                    self.assertEqual("PERMIT_INVALID_OR_SPENT",self.rt.dispatch_sell_fake(permit,t,verified_fresh_quote=True))
                ms=(perf_counter_ns()-start)/1e6
            finally:sa.event.remove(self.engine,"before_cursor_execute",count)
            self.assertEqual(1,len(calls))
            self.assertEqual([f"attempt-{sym}-1" for sym in self.symbols],t.requests)
            return ms,len(sql)
        finally:self.cleanup_case()

    @unittest.skipUnless(os.getenv("CC_V4_KR_TP_BENCH")=="1","dedicated same normal TP input replay only")
    def test_native_tp_5_10_15(self):
        for n in (5,10,15):
            self.sample(n)
            values=[self.sample(n) for _ in range(8)]
            ms=[v[0] for v in values]
            fmt="/".join(f"{v:.3f}" for v in (mean(ms),median(ms),sorted(ms)[ceil(.95*len(ms))-1],max(ms)))
            self.assertEqual(1,len(set(v[1] for v in values)))
            print(f"KR_TP_REARM mode={os.getenv('CC_V4_KR_TP_EXPECT_OLD','0')} holdings={n} candidates=10 repeats=8 "
                  f"total_ms_mean_p50_p95_max={fmt} sql={values[0][1]} source_calls=1 duplicate_sends=0")
