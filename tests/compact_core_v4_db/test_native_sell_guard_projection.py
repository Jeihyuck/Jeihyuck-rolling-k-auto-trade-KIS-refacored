"""Identical-input isolated V4 native sell reservation projection scaling.

No broker/order network, no operating database. The fallback path is the
unchanged four-query original guard, exercised by disabling only the projection.
"""
from contextlib import nullcontext
from math import ceil
from statistics import mean, median
from time import perf_counter_ns
from unittest.mock import patch
import os
import unittest

import sqlalchemy as sa

from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.preio_fence import FakeTransport

import test_kr_pb1_full_protection_scaling as fixture
from test_kr_session_gate import quote


class NativeSellGuardProjection(unittest.TestCase):
    setup_case=fixture.KRFullProtectionScaling.setup_case
    cleanup_case=fixture.KRFullProtectionScaling.cleanup_case
    native=fixture.KRFullProtectionScaling.native

    def sample(self,n,*,baseline):
        # Reuse the same gateway, engine, compiled SQL and prepared data for
        # both modes. Only isolated fixture journal/claim rows are removed
        # after each completed sample, outside measured time.
        try:
            counts=[];res_counts=[];res_latency=[];trace=[];statements=[]
            guard_ticks=[];guard_start={};in_reserve=False
            def count(conn,cursor,sql,params,ctx,many):
                statements.append(sql)
                if in_reserve and ("pending_receipt" in sql and "old_sell_attempt" in sql or
                        sql.startswith("SELECT cc_v4_iso_fill_receipt.digest") or
                        sql.startswith("SELECT cc_v4_iso_binding.symbol") or
                        sql.startswith("SELECT cc_v4_iso_reservation.attempt_id") or
                        sql.startswith("SELECT coalesce(sum(cc_v4_iso_reservation.requested")):
                    guard_start[id(ctx)]=perf_counter_ns()
            def after_cursor(conn,cursor,sql,params,ctx,many):
                start=guard_start.pop(id(ctx),None)
                if start is not None:guard_ticks.append((perf_counter_ns()-start)/1e6)
            gate=(patch.object(self.g,"_standard_sell_guard_projection",new=lambda *args,**kwargs:None)
                if baseline else nullcontext())
            fake=FakeTransport("lost_ack")
            sa.event.listen(self.engine,"before_cursor_execute",count)
            sa.event.listen(self.engine,"after_cursor_execute",after_cursor)
            start=perf_counter_ns()
            try:
                with gate:
                    for s in self.symbols:
                        self.assertEqual(("QUEUED",),self.rt.offer_quote(quote(self.scope,s,self.now,94)))
                    for s in self.symbols:
                        c=self.rt.claim_next(Lane.PB1_PROTECTION,term=1).claim
                        self.assertEqual(s,c.item.event.symbol)
                        begin=perf_counter_ns();before=len(statements)
                        in_reserve=True
                        try:out=self.rt.reserve_pb1_protection(c,**self.native(s,94,1))
                        finally:in_reserve=False
                        res_latency.append((perf_counter_ns()-begin)/1e6)
                        res_counts.append(len(statements)-before)
                        self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",10,"SELL:HARD_STOP:FULL_EXIT"),
                            (out.status,out.qty,out.identity.action))
                        permit=self.rt.arm_sell(identity=out.identity,symbol=s,attempt_id=out.attempt_id,writer_term=1,
                            custody_snapshot_id="snap",verified_fresh_quote=True)
                        self.assertIsNotNone(permit)
                        self.assertEqual("FAKE_ACK_LOST",self.rt.dispatch_sell_fake(permit,fake,verified_fresh_quote=True))
                        self.assertEqual("PERMIT_INVALID_OR_SPENT",self.rt.dispatch_sell_fake(permit,fake,verified_fresh_quote=True))
                        trace.append((s,out.status,out.qty,out.identity.action_key))
            finally:
                elapsed=(perf_counter_ns()-start)/1e6
                sa.event.remove(self.engine,"before_cursor_execute",count)
                sa.event.remove(self.engine,"after_cursor_execute",after_cursor)
            self.assertEqual((4 if baseline else 1)*n,len(guard_ticks))
            self.assertEqual([f"attempt-{s}-1" for s in self.symbols],fake.requests)
            with self.engine.connect() as db:
                r=self.g.reservations;a=self.g.actions;t=self.g.attempts
                reserve=db.execute(sa.select(r.c.attempt_id,r.c.action_key,r.c.requested,r.c.filled,r.c.terminal)
                    .order_by(r.c.attempt_id)).all()
                claims=db.execute(sa.select(a.c.action_key,a.c.target_qty,a.c.cumulative_filled_qty,a.c.action_state)
                    .order_by(a.c.action_key)).all()
                attempts=db.execute(sa.select(t.c.attempt_id,t.c.action_key,t.c.requested_qty,t.c.attempt_state)
                    .order_by(t.c.attempt_id)).all()
            self.assertEqual(n,len(reserve));self.assertEqual(n,len(claims));self.assertEqual(n,len(attempts))
            counts.append(len(statements))
            return (trace,reserve,claims,attempts,tuple(fake.requests)),counts[0],sum(res_counts),elapsed,sum(res_latency),sum(guard_ticks)
        finally:
            with self.engine.begin() as db:
                for table in (self.g.dispatch_journal,self.rt._sell.outcomes,self.rt._inbox.events,
                        self.g.reservations,self.g.attempts,self.g.actions):
                    db.execute(table.delete())

    @staticmethod
    def stats(xs):
        return [mean(xs),median(xs),sorted(xs)[ceil(.95*len(xs))-1],max(xs)]

    def test_same_input_native_protection_elapsed_and_sql(self):
        # Normal full regression runs one pair. The dedicated native
        # benchmark runs 40 interleaved pairs (plus one excluded warm-up
        # pair) with a persistent engine and no injected network delays.
        repeats=40 if os.getenv("CC_V4_SELL_GUARD_REPLAY")=="1" else 1
        for n in (5,10,15):
            before=[];after=[];self.setup_case(n)
            try:
                if repeats>1:
                    warm_old=self.sample(n,baseline=True);warm_new=self.sample(n,baseline=False)
                    self.assertEqual(warm_old[0],warm_new[0])
                for k in range(repeats):
                    if k%2==0:
                        old=self.sample(n,baseline=True);new=self.sample(n,baseline=False)
                    else:
                        new=self.sample(n,baseline=False);old=self.sample(n,baseline=True)
                    self.assertEqual(old[0],new[0])
                    self.assertEqual(3*n,old[1]-new[1])
                    self.assertEqual(3*n,old[2]-new[2])
                    before.append(old);after.append(new)
            finally:self.cleanup_case()
            b=self.stats([v[3] for v in before]);a=self.stats([v[3] for v in after])
            br=self.stats([v[4] for v in before]);ar=self.stats([v[4] for v in after])
            bg=self.stats([v[5] for v in before]);ag=self.stats([v[5] for v in after])
            bn=self.stats([v[4]-v[5] for v in before]);an=self.stats([v[4]-v[5] for v in after])
            fmt=lambda xs:"/".join(f"{x:.3f}" for x in xs)
            print(f"V4_SELL_PROJECTION holdings={n} repeats={repeats} "
                f"full_sql={before[0][1]}->{after[0][1]} reserve_sql={before[0][2]}->{after[0][2]} "
                f"full_ms_mean_p50_p95_max={fmt(b)}->{fmt(a)} "
                f"reserve_ms_mean_p50_p95_max={fmt(br)}->{fmt(ar)} duplicate_sends=0")
            print(f"V4_SELL_GUARD_CURSOR holdings={n} guard_ms_mean_p50_p95_max={fmt(bg)}->{fmt(ag)} "
                f"reserve_non_guard_ms_mean_p50_p95_max={fmt(bn)}->{fmt(an)}")

    def test_guard_precedence_no_stale_snapshot_and_concurrent_conflict(self):
        from concurrent.futures import ThreadPoolExecutor
        from threading import Barrier
        from trader.execution_state import SemanticActionIdentity
        from trader.compact_core_v4.decision_events import Scope
        import test_reservation_gateway as gateway_fixture
        for market in ("KR","US"):
            for baseline in (True,False):
                case=gateway_fixture.ReservationGatewayContract()
                case.setUp()
                try:
                    g=case.g;scope=Scope(market,case.scope.account,case.scope.trading_date,case.scope.epoch)
                    if case.engine.dialect.name=="postgresql":
                        with case.engine.connect() as db:
                            self.assertEqual("read committed",db.exec_driver_sql("SHOW transaction_isolation").scalar_one())
                    owner="PB1" if market=="KR" else "US_STANDARD"
                    life="life1" if market=="KR" else "us-life"
                    physical=dict(market=market,account=case.account,symbol="A")
                    if market=="US":
                        with case.engine.begin() as db:db.execute(g.binding.insert().values(
                            market=market,account=case.account,epoch=scope.epoch,owner=owner,lifecycle=life,symbol="A"))
                    ident=SemanticActionIdentity("practice",case.account,market,scope.epoch,owner,life,
                        "SELL:HARD_STOP:FULL_EXIT" if market=="KR" else "SELL:HARD_STOP_FULL_EXIT",scope.trading_date)
                    wrong=SemanticActionIdentity("practice",case.account,market,scope.epoch,owner,"unbound",
                        ident.action,scope.trading_date)
                    opts=dict(scope=scope,ident=ident)|({"_kr_expected_custody":(10,10)} if market=="KR" else {})
                    gate=(patch.object(g,"_standard_sell_guard_projection",new=lambda *args,**kwargs:None)
                        if baseline else nullcontext())
                    def reserve(attempt,**kw):return case.reserve(attempt,**(opts|kw))
                    with gate:
                        self.assertEqual("RESERVED_NOT_DISPATCH_AUTHORIZED",reserve("old",qty=4))
                        self.assertEqual("ALREADY_RESERVED",reserve("old",qty=4))
                        self.assertEqual("ATTEMPT_ID_CONFLICT",reserve("old",qty=5))
                        # A late distinct broker receipt fences even exact replay
                        # and reports before the missing binding/attempt conflict.
                        with case.engine.begin() as db:db.execute(g.receipts.insert().values(
                            **physical,digest="late-receipt",attempt_id="prior",body={},state="PENDING"))
                        self.assertEqual("FILL_EVIDENCE_PENDING",reserve("old",qty=5))
                        self.assertEqual("FILL_EVIDENCE_PENDING",reserve("old",ident=wrong,qty=5))
                        with case.engine.begin() as db:db.execute(g.receipts.update().where(
                            g.receipts.c.digest=="late-receipt").values(state="APPLIED"))
                        self.assertEqual("LIFECYCLE_SYMBOL_UNPROVEN",reserve("old",ident=wrong,qty=5))
                        self.assertEqual("KR_NATIVE_UNRESOLVED_SELL" if market=="KR" else "INSUFFICIENT_UNRESERVED_CUSTODY",
                            reserve("next",qty=7))
                        # Independent B has no A debt. Two exact owner
                        # identities compete for the same physical inventory.
                        # Both writers must see *fresh* guard proof.
                        from dataclasses import replace
                        with case.engine.begin() as db:
                            for life2 in ("race-life1","race-life2"):
                                db.execute(g.binding.insert().values(market=market,account=case.account,
                                    epoch=scope.epoch,owner=owner,lifecycle=life2,symbol="B"))
                        ident2=replace(ident,lifecycle_id="race-life1")
                        ident3=replace(ident,lifecycle_id="race-life2")
                        sync=Barrier(2)
                        def compete(i):
                            sync.wait(timeout=5)
                            return reserve("race-"+str(i),ident=(ident2,ident3)[i],symbol="B",qty=6)
                        with ThreadPoolExecutor(max_workers=2) as pool:
                            statuses=list(pool.map(compete,range(2)))
                        self.assertCountEqual(["RESERVED_NOT_DISPATCH_AUTHORIZED",
                            "KR_NATIVE_UNRESOLVED_SELL" if market=="KR" else "INSUFFICIENT_UNRESERVED_CUSTODY"],statuses)
                        with case.engine.connect() as db:
                            residual=db.execute(sa.select(sa.func.sum(g.reservations.c.requested-g.reservations.c.filled)).where(
                                g._where(g.reservations,physical|{"symbol":"B"}),g.reservations.c.terminal.is_(False))).scalar_one()
                        self.assertEqual(6,residual)
                finally:case.tearDown()

    def test_actual_late_receipt_commits_under_writer_before_new_guard(self):
        from concurrent.futures import ThreadPoolExecutor
        from threading import Event,local
        import test_settlement_inbox as settle_fixture
        for baseline in (True,False):
            case=settle_fixture.SettlementInboxContract()
            case.setUp()
            try:
                case.ready()
                receipt_ready=Event();release_receipt=Event();writer_entered=Event();thread=local()
                def pause(conn,cursor,sql,params,ctx,many):
                    mode=getattr(thread,"mode",None)
                    if mode=="receipt" and sql.startswith("INSERT INTO cc_v4_iso_fill_receipt"):
                        receipt_ready.set()
                        if not release_receipt.wait(5):raise RuntimeError("fixture receipt lock wait expired")
                    if mode=="reserve" and "cc_v4_iso_writer" in sql:
                        writer_entered.set()
                sa.event.listen(case.engine,"before_cursor_execute",pause)
                gate=(patch.object(case.g,"_standard_sell_guard_projection",new=lambda *args,**kwargs:None)
                    if baseline else nullcontext())
                def receive():
                    thread.mode="receipt"
                    return case.receive(4)
                def reserve():
                    thread.mode="reserve"
                    return case.reserve("racing",qty=1,_kr_expected_custody=(10,10))
                try:
                    with gate,ThreadPoolExecutor(max_workers=2) as pool:
                        first=pool.submit(receive)
                        try:
                            self.assertTrue(receipt_ready.wait(5))
                            second=pool.submit(reserve)
                            self.assertTrue(writer_entered.wait(5))
                        finally:release_receipt.set()
                        self.assertTrue(first.result(timeout=5))
                        self.assertEqual("FILL_EVIDENCE_PENDING",second.result(timeout=5))
                finally:
                    release_receipt.set()
                    sa.event.remove(case.engine,"before_cursor_execute",pause)
                self.assertEqual(1,case.count(case.g.reservations))
                self.assertEqual(1,case.count(case.g.receipts))
            finally:case.tearDown()

    def test_native_guard_query_plan_with_terminal_history(self):
        if os.getenv("CC_V4_ISOLATED_PG")!="1" or os.getenv("CC_V4_SELL_GUARD_REPLAY")!="1":
            self.skipTest("dedicated native query-plan benchmark only")
        self.setup_case(5)
        try:
            from trader.execution_state import SemanticActionIdentity
            sym=self.symbols[0]
            identity=SemanticActionIdentity("practice",self.account,"KR",self.scope.epoch,"PB1",
                "cycle-"+sym,"SELL:HARD_STOP:FULL_EXIT",self.scope.trading_date)
            r=self.g.reservations
            with self.engine.begin() as db:
                db.execute(r.insert(),[dict(market="KR",account=self.account,symbol=self.symbols[i%5],
                    attempt_id=f"history-{i}",action_key=f"historic-{i}",writer_term=1,
                    client_key=f"historic-key-{i}",requested=10,filled=10,terminal=True) for i in range(4000)])
                db.exec_driver_sql("ANALYZE cc_v4_iso_reservation")
                query,_=self.g._standard_sell_guards[True]
                params=dict(guard_market="KR",guard_account=self.account,guard_symbol=sym,
                    guard_epoch=self.scope.epoch,guard_owner="PB1",guard_lifecycle=identity.lifecycle_id,
                    guard_attempt="new-attempt")
                compiled=query.params(**params).compile(dialect=db.dialect,compile_kwargs={"render_postcompile":True})
                plan=db.exec_driver_sql("EXPLAIN (ANALYZE, BUFFERS) "+str(compiled),compiled.params).scalars().all()
                for line in plan:print("V4_SELL_GUARD_PLAN "+line)
                proof=self.g._standard_sell_guard_projection(db,dict(market="KR",account=self.account,symbol=sym),
                    identity,"new-attempt",kr=True)
                self.assertEqual((False,sym,None,0,False),proof)
        finally:self.cleanup_case()
