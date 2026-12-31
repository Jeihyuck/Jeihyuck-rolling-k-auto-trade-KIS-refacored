"""US ordinary terminal replay: compare native product read paths, no sends."""
from dataclasses import replace
from datetime import date,timedelta
from decimal import Decimal
from unittest.mock import patch
import os,time,statistics,unittest,random
import sqlalchemy as sa
from trader.execution_state import SemanticActionIdentity
from trader.settlement.core import SettlementConflict,SettlementObservation
from trader.settlement.schema import applications,evidence
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.compact_core_v4.reservation_gateway import IsolatedReservationGateway
from trader.compact_core_v4.buy_cash_gate import IsolatedBuyCashGate
from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.settlement_inbox import _digest
import test_us_session_runtime as fixture


def _baseline_receive(self,*,identity,symbol,attempt_id,observation,authoritative_fill):
    # Exact merged 4c6bbe1b product method; lower native inbox unchanged.
    if not isinstance(observation,SettlementObservation) or observation.currency!="USD":
        raise SettlementConflict("US_RECEIPT_NATIVE_ECONOMICS_UNPROVEN")
    inbox=self._linked(side=observation.side,identity=identity,symbol=symbol,
                       attempt_id=attempt_id,client_key=observation.client_order_key)
    return inbox.receive(identity=identity,symbol=symbol,attempt_id=attempt_id,
                         observation=observation,authoritative_fill=authoritative_fill)


class USReceiveProjection(unittest.TestCase):
    setUp=fixture.MandatoryProtectionRuntime.setUp
    tearDown=fixture.MandatoryProtectionRuntime.tearDown
    start=fixture.MandatoryProtectionRuntime.start
    reopen=fixture.MandatoryProtectionRuntime.reopen
    def restart(self):
        self.engine.dispose();self.g=IsolatedReservationGateway(self.engine);self.buy=IsolatedBuyCashGate(self.g)
        self.runtime=self.reopen()
    def snapshot(self):
        with self.engine.connect() as db:
            tables=(self.g.receipts,self.g.reservations,self.g.custody,self.buy.cash,applications,evidence,
                    self.g.actions,self.g.attempts,self.g.ack_bindings,self.g.dispatch_journal,
                    self.runtime._inbox.events,self.runtime._sell.outcomes)
            return tuple(db.execute(sa.select(t).order_by(*t.primary_key.columns)).mappings().all() for t in tables)
    def prepare(self,n,*,last_pending=False):
        self.start()
        symbols=["A"]+[f"S{i}" for i in range(1,n)]
        with self.engine.begin() as c:
            for symbol in symbols[1:]:
                c.execute(self.g.custody.insert().values(market="US",account=self.account,symbol=symbol,
                    snapshot_id="snap",holding=10,orderable=10))
                c.execute(self.g.binding.insert().values(market="US",account=self.account,epoch=self.us.epoch,
                    owner="US_STANDARD",lifecycle="cycle-"+symbol,symbol=symbol))
        i=self.runtime._inbox;k=i.key(self.us,Lane.PB1_PROTECTION)
        with self.engine.begin() as c:
            c.execute(i.symbols.delete().where(i.symbols.c.lane_key==k));c.execute(i.lanes.delete().where(i.lanes.c.key==k))
        self.work=replace(self.work,pb1_holdings=frozenset(symbols));self.runtime=self.reopen()
        self.runtime._inbox.initialize_pb1_symbols(self.work,capacity_per_symbol=4,term=1)
        results=[]
        for index,symbol in enumerate(symbols[:5]):
            cycle="cycle" if symbol=="A" else "cycle-"+symbol
            item,args=fixture.hard_fixture(self.us,93,symbol=symbol,cycle=cycle)
            e=replace(item.event,source_at=self.now,observed_at=self.now)
            self.assertEqual(("QUEUED",),self.runtime.offer_quote(replace(item.quote,event=e)))
            claim=self.runtime.claim_next(Lane.PB1_PROTECTION,term=1).claim
            args.pop("now")
            ident=SemanticActionIdentity("practice",self.account,"US",self.us.epoch,"US_STANDARD",cycle,
                "SELL:HARD_STOP_FULL_EXIT",self.us.trading_date)
            attempt=f"hard-{index}";client=f"key-{index}";broker=f"000{91+index}"
            r=dict(identity=ident,attempt_id=attempt,client_order_key=client,writer_term=1,
                   custody_snapshot_id="snap",verified_fresh_custody=True)
            self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",self.runtime.reserve_hard_stop(claim,**args,**r).status)
            permit=self.runtime.arm_sell(identity=ident,symbol=symbol,attempt_id=attempt,writer_term=1,
                custody_snapshot_id="snap",verified_fresh_quote=True)
            fake=FakeTransport("lost_ack");self.assertEqual("FAKE_ACK_LOST",self.runtime.dispatch_sell_fake(permit,fake,verified_fresh_quote=True))
            self.assertEqual("ACK_BOUND_NO_DISPATCH",fixture.ack(self.runtime,ident,symbol,attempt,client,broker,"SELL"))
            def obs(q,price):return fixture.receipt(ident,client,broker,"SELL",10,q,price)
            part=obs(4,"93.125");full=obs(10,"93.25")
            def receive(ob):return self.runtime.receipts.receive(identity=ident,symbol=symbol,attempt_id=attempt,observation=ob,authoritative_fill=True)
            pd=receive(part);self.assertEqual("APPLIED",self.runtime.receipts.drain(pd))
            d=receive(full)
            if not (last_pending and index==4):self.assertEqual("APPLIED",self.runtime.receipts.drain(d))
            self.assertEqual([attempt],fake.requests)
            results.append((ident,symbol,attempt,part,full,pd,d))
        self.now=fixture.at(16,1,day=self.us.trading_date)
        self.restart()
        return results
    def explain(self,rows,n):
        if self.engine.dialect.name!="postgresql":return
        ident,symbol,attempt,part,full,pd,d=rows[0]
        for mode in ("old","new"):
            captured=[]
            def capture(conn,cursor,stmt,params,ctx,many):captured.append((stmt,params))
            sa.event.listen(self.engine,"before_cursor_execute",capture)
            try:
                recv_args=dict(identity=ident,symbol=symbol,attempt_id=attempt,observation=full,authoritative_fill=True)
                result=_baseline_receive(self.runtime.receipts,**recv_args) if mode=="old" else self.runtime.receipts.receive(**recv_args)
                self.assertEqual(d,result)
                result=self.runtime.receipts.drain(d)
                self.assertEqual("APPLIED",result)
            finally:sa.event.remove(self.engine,"before_cursor_execute",capture)
            metrics=[]
            with self.engine.connect() as db:
                for stmt,params in captured:
                    self.assertTrue(stmt.lstrip().upper().startswith("SELECT "))
                    p=db.exec_driver_sql("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) "+stmt,params).scalar_one()[0]
                    plan=p["Plan"]
                    def nodes(x):return [x["Node Type"]]+[t for sub in x.get("Plans",[]) for t in nodes(sub)]
                    nt=nodes(plan)
                    metrics.append(dict(plan_ms=p["Planning Time"],exec_ms=p["Execution Time"],
                        hits=plan.get("Shared Hit Blocks",0),reads=plan.get("Shared Read Blocks",0),
                        index_nodes=sum("Index" in x for x in nt),seq_nodes=sum(x=="Seq Scan" for x in nt)))
            print(f"V4_US_RECEIVE_EXPLAIN holdings={n} mode={mode} metrics={metrics}")
    def run_benchmark(self,n):
        rows=self.prepare(n);before=self.snapshot()
        self.explain(rows,n)
        self.assertEqual(before,self.snapshot())
        self.assertEqual(Decimal("4662.50000000"),sum(r["applied_notional"] for r in before[4]))
        counts={"old":0,"new":0};write_counts={"old":0,"new":0};checkouts={"old":0,"new":0};times={"old":[],"new":[]};mode=None
        def counter(conn,cursor,stmt,params,ctx,many):
            counts[mode]+=1
            if stmt.lstrip().upper().startswith(("INSERT ","UPDATE ","DELETE ")):write_counts[mode]+=1
        def checkout(*args):checkouts[mode]+=1
        sa.event.listen(self.engine,"before_cursor_execute",counter)
        sa.event.listen(self.engine,"checkout",checkout)
        pairs=[("old","new")]*38+[("new","old")]*37;random.Random(431).shuffle(pairs)
        try:
            for pair in pairs:
                for mode in pair:
                    start=time.perf_counter_ns()
                    for ident,symbol,attempt,part,full,pd,d in rows:
                        recv_args=dict(identity=ident,symbol=symbol,attempt_id=attempt,observation=full,authoritative_fill=True)
                        result=_baseline_receive(self.runtime.receipts,**recv_args) if mode=="old" else self.runtime.receipts.receive(**recv_args)
                        self.assertEqual(d,result)
                        result=self.runtime.receipts.drain(d)
                        self.assertEqual("APPLIED",result)
                    times[mode].append((time.perf_counter_ns()-start)/1e6)
        finally:
            sa.event.remove(self.engine,"before_cursor_execute",counter)
            sa.event.remove(self.engine,"checkout",checkout)
        self.assertEqual(before,self.snapshot());self.assertEqual({"old":0,"new":0},write_counts)
        self.assertEqual((1875,1500),(counts["old"],counts["new"]))
        self.assertEqual(counts,checkouts)
        def summary(v):
            return (round(statistics.mean(v),3),round(statistics.median(v),3),round(sorted(v)[71],3),round(max(v),3))
        print(f"V4_US_RECEIVE_COMBINED_75 holdings={n} old_ms={summary(times['old'])} new_ms={summary(times['new'])} SQL={counts} checkouts={checkouts}")
    @unittest.skipUnless(os.getenv("CC_V4_US_RECEIVE_REPLAY")=="1","dedicated same-input benchmark")
    def test_ordinary5(self):self.run_benchmark(5)
    @unittest.skipUnless(os.getenv("CC_V4_US_RECEIVE_REPLAY")=="1","dedicated same-input benchmark")
    def test_ordinary10(self):self.run_benchmark(10)
    @unittest.skipUnless(os.getenv("CC_V4_US_RECEIVE_REPLAY")=="1","dedicated same-input benchmark")
    def test_ordinary15(self):self.run_benchmark(15)
    def test_guarded_receive_fallback_and_changed_custody(self):
        rows=self.prepare(5);ident,symbol,attempt,part,full,pd,d=rows[0];rt=self.runtime.receipts
        def receive(obs=full,authoritative=True):
            return rt.receive(identity=ident,symbol=symbol,attempt_id=attempt,observation=obs,authoritative_fill=authoritative)
        with patch.object(rt.sell,"receive",wraps=rt.sell.receive) as lower:
            self.assertEqual(d,receive());lower.assert_not_called()
            self.assertEqual(pd,receive(part));lower.assert_called_once()
        with self.engine.begin() as db:
            c=self.g.custody;db.execute(c.update().where(c.c.market=="US",c.c.symbol==symbol).values(
                snapshot_id="new-cycle",holding=3,orderable=3,uncertain=False,revision=99))
        prior=self.snapshot()
        with patch.object(rt.sell,"receive",wraps=rt.sell.receive) as lower:
            self.assertEqual(d,receive());lower.assert_not_called()
        self.assertEqual(prior,self.snapshot())
        with self.engine.begin() as db:
            db.execute(applications.update().where(applications.c.client_order_key==full.client_order_key).values(price_status="PRICE_PENDING"))
        prior=self.snapshot()
        with patch.object(rt.sell,"receive",wraps=rt.sell.receive) as lower:
            self.assertEqual(d,receive());lower.assert_called_once()
            self.assertTrue(lower.call_args.kwargs["_skip_us_exact_replay"])
        self.assertEqual(prior,self.snapshot())
        with self.engine.begin() as db:
            db.execute(applications.update().where(applications.c.client_order_key==full.client_order_key).values(price_status="CONFIRMED"))
        # Distinct source witness is not silently treated as existing receipt:
        # original native apply/ledger validates zero delta and preserves custody/cash.
        prior=self.snapshot();different=replace(full,evidence_digest="new-complete-original-book")
        with patch.object(rt.sell,"receive",wraps=rt.sell.receive) as lower:
            new=receive(different);lower.assert_called_once()
        self.assertNotEqual(d,new);self.assertEqual("APPLIED",rt.drain(new))
        after=self.snapshot()
        self.assertEqual(prior[1:4],after[1:4]);self.assertEqual(len(prior[0])+1,len(after[0]))
        self.assertEqual(len(prior[5])+1,len(after[5]))
        self.assertEqual(prior[4][0]["applied_notional"],after[4][0]["applied_notional"])
        with self.assertRaises(SettlementConflict):receive(replace(full,broker_order_no="different"))
        with self.assertRaises(SettlementConflict):receive(full,False)
        with self.engine.begin() as db:
            db.execute(self.g.dispatch_journal.update().where(self.g.dispatch_journal.c.attempt_id==attempt).values(status="UNPROVEN"))
        with self.assertRaises(SettlementConflict):receive()
    def test_pending_native_apply_still_atomic_after_restart(self):
        rows=self.prepare(5,last_pending=True);ident,symbol,attempt,part,full,pd,d=rows[-1]
        prior=self.snapshot();rt=self.runtime.receipts
        mode="new";timings={"old":[],"new":[]};sql={"old":0,"new":0}
        def count(conn,cursor,stmt,params,ctx,many):sql[mode]+=1
        def fail(conn,cursor,stmt,params,ctx,many):
            if stmt.lstrip().lower().startswith("update "+self.g.receipts.name.lower()):
                raise RuntimeError("injected after terminal receipt write")
        sa.event.listen(self.engine,"before_cursor_execute",count)
        sa.event.listen(self.engine,"after_cursor_execute",fail)
        try:
            pairs=[("new",)] if os.getenv("CC_V4_US_RECEIVE_REPLAY")!="1" else [("old","new")]*5+[("new","old")]*5
            random.Random(32).shuffle(pairs)
            for pair in pairs:
                for mode in pair:
                    start=time.perf_counter_ns()
                    with self.assertRaisesRegex(RuntimeError,"injected after terminal"):
                        rt.drain(d)
                    timings[mode].append((time.perf_counter_ns()-start)/1e6)
        finally:
            sa.event.remove(self.engine,"after_cursor_execute",fail)
            sa.event.remove(self.engine,"before_cursor_execute",count)
        self.assertEqual(prior,self.snapshot())
        if timings["old"]:
            self.assertEqual(sql["old"],sql["new"])
            def stats(v):return (round(statistics.mean(v),3),round(statistics.median(v),3),round(max(v),3))
            print(f"V4_US_RECEIVE_PENDING_ROLLBACK old_ms={stats(timings['old'])} new_ms={stats(timings['new'])} SQL={sql}")
        self.restart();rt=self.runtime.receipts
        self.assertEqual("APPLIED",rt.drain(d));done=self.snapshot()
        with patch.object(rt.sell,"drain",wraps=rt.sell.drain) as lower:
            self.assertEqual("APPLIED",rt.drain(d));lower.assert_called_once()
        self.assertEqual(done,self.snapshot())

    def test_new_terminal_receive_miss_uses_exact_locked_insert(self):
        rows=self.prepare(5,last_pending=True);ident,symbol,attempt,part,full,pd,d=rows[-1]
        # Isolated pending receipt not applied: restore the exact before-receive
        # fixture, then compare an injected rollback of the native insert.
        with self.engine.begin() as db:db.execute(self.g.receipts.delete().where(self.g.receipts.c.digest==d))
        prior=self.snapshot();rt=self.runtime.receipts
        args=dict(identity=ident,symbol=symbol,attempt_id=attempt,observation=full,authoritative_fill=True)
        mode="new";timings={"old":[],"new":[]};sql={"old":0,"new":0}
        def count(conn,cursor,stmt,params,ctx,many):sql[mode]+=1
        def fail(conn,cursor,stmt,params,ctx,many):
            if stmt.lstrip().lower().startswith("insert into "+self.g.receipts.name.lower()):
                raise RuntimeError("injected native receipt insert")
        sa.event.listen(self.engine,"before_cursor_execute",count);sa.event.listen(self.engine,"after_cursor_execute",fail)
        try:
            pairs=[("old","new")]*5+[("new","old")]*5 if os.getenv("CC_V4_US_RECEIVE_REPLAY")=="1" else [("old","new")]
            random.Random(31).shuffle(pairs)
            for pair in pairs:
                for mode in pair:
                    start=time.perf_counter_ns()
                    with self.assertRaisesRegex(RuntimeError,"injected native receipt insert"):
                        _baseline_receive(rt,**args) if mode=="old" else rt.receive(**args)
                    timings[mode].append((time.perf_counter_ns()-start)/1e6)
        finally:
            sa.event.remove(self.engine,"after_cursor_execute",fail);sa.event.remove(self.engine,"before_cursor_execute",count)
        self.assertEqual(prior,self.snapshot())
        self.assertEqual(sql["old"]-len(timings["old"]),sql["new"])
        if len(timings["old"])>1:
            def stats(v):return (round(statistics.mean(v),3),round(statistics.median(v),3),round(max(v),3))
            print(f"V4_US_RECEIVE_NEW_NATIVE_ROLLBACK old_ms={stats(timings['old'])} new_ms={stats(timings['new'])} SQL={sql}")
        self.assertEqual(d,rt.receive(**args));self.assertEqual("APPLIED",rt.drain(d))
        self.restart();self.assertEqual(d,self.runtime.receipts.receive(**args))
