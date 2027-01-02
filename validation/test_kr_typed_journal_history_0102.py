"""Actual isolated native prior SELL lifecycle and selected current callback.
Old/typed separate services; no reconstructed history, auth or deployment."""
from dataclasses import replace
from datetime import datetime,timedelta
from decimal import Decimal
from hashlib import sha256
from threading import local
from time import monotonic
from unittest.mock import patch
import json,os
import sqlalchemy as sa
import test_owned_kr_session_driver as k
from test_kr_active_callback_continuation_0102 import ActiveReadingObservation,NAMES,TARGET,canonical
from trader.compact_core_v4 import native_journal_lineage_diagnostic as lin
from trader.compact_core_v4.close_order_review import FinalOrder,FinalOrderSnapshot
from trader.compact_core_v4.close_review import FinalBrokerHolding,FinalBrokerSnapshot
from trader.compact_core_v4.us_sell_cash_refresh import KRSellCashProof
from trader.compact_core_v4.balance_custody_evidence import account_source_digest
from trader.settlement.schema import applications,evidence

ARM=os.environ["KR_TYPED_HISTORY_ARM"]; DEPTH=int(os.environ["KR_TYPED_HISTORY_DEPTH"])
class ActiveLineageHistory(ActiveReadingObservation):
    def setUp(self):
        self.assertIn(ARM,("old","typed"));self.assertIn(DEPTH,(0,5,15))
        self.history_lineage=None;self.history_attempts=[];self.history_digests=[];self.history_raw=[]
        self.history_ms=0.;self.history_arm_ms=[];self.history_receipt_ms=[];self.history_snapshot=None
        self.guard_samples=[];self.guard_tls=local()
        original=k.OwnedKRDriver.prepare
        def prepare(h,n):
            self.assertEqual(self.load,n)
            original(h,n+DEPTH)
            if ARM=="typed":
                self.history_lineage=lin._JournalLineageFixture(h.g);self.history_lineage.install()
            self.make_prior_native_history(h,n)
        with patch.object(k.OwnedKRDriver,"prepare",prepare):super().setUp()
        if ARM=="typed":self.cont.enable_journal_lineage_fixture(self.history_lineage)
        original=self.cont.before_cash_dml
        def measured(c,*a,**kw):
            self.assertTrue(c.in_transaction())
            sample={"journal_sql_rows":[]};self.guard_tls.sample=sample
            started=monotonic()
            try:
                value=original(c,*a,**kw);sample["authorized"]=value;return value
            finally:
                sample["writer_held_guard_ms"]=(monotonic()-started)*1000
                self.guard_samples.append(sample);self.guard_tls.sample=None
        p=patch.object(self.cont,"before_cash_dml",side_effect=measured);p.start();self.addCleanup(p.stop)
        def observe(c,cursor,stmt,params,ctx,many):
            sample=getattr(self.guard_tls,"sample",None)
            if sample is not None and self.h.g.dispatch_journal.name in stmt and stmt.lstrip().upper().startswith("SELECT"):
                sample["journal_sql_rows"].append(cursor.rowcount)
        sa.event.listen(self.h.engine,"after_cursor_execute",observe);self.addCleanup(lambda:sa.event.remove(self.h.engine,"after_cursor_execute",observe))
    def jrow(self,h,attempt):
        with h.engine.connect() as c:return dict(c.execute(sa.select(h.g.dispatch_journal).where(h.g.dispatch_journal.c.attempt_id==attempt)).mappings().one())
    def verify_j(self,row):
        if ARM=="old":
            self.assertNotIn("lineage_version",row);return
        self.assertEqual(lin.VERSION,row["lineage_version"])
        cap=lin.capture_intent(row["kr_native_intent"]);self.assertIsNotNone(cap)
        self.assertEqual((cap.digest,cap.canonical.decode()),(row["lineage_sha256"],row["lineage_canonical"]))
        self.assertEqual((row["attempt_id"],row["action_key"],row["lineage_symbol"]),(cap.payload()["attempt_id"],cap.payload()["action_key"],cap.payload()["symbol"]))
    def make_prior_native_history(self,h,n):
        start=monotonic()
        all_symbols=h.symbols;remaining=all_symbols[:n];closed=all_symbols[n:]
        self.assertEqual(DEPTH,len(closed));self.assertEqual(0,h.count(h.g.dispatch_journal))
        with h.engine.connect() as c:
            initial=dict(c.execute(sa.select(h.buy.cash).where(h.buy.cash.c.market=="KR",h.buy.cash.c.account==h.account)).mappings().one())
        self.assertEqual((False,"cash",100_000_000),(initial["uncertain"],initial["snapshot_id"],initial["spendable_micros"]))
        h.wave=0
        for i,s in enumerate(closed):
            before=monotonic();claim=h.manual_native(s,94);selected=h.evaluate(claim)
            self.history_arm_ms.append((monotonic()-before)*1000)
            self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",10),(selected.status,selected.qty))
            att=selected.attempt_id;broker=f"{5100+i:010d}";self.history_attempts.append(att)
            row=self.jrow(h,att);self.verify_j(row);self.assertEqual("FAKE_ACK_LOST",row["status"])
            submit=datetime.fromisoformat(row["kr_native_intent"]["submitted_at"])
            before=monotonic();client=h.ack(selected.identity,s,att,broker)
            for qty,amount in ((4,376),(10,940)):
                book=h.native_book(s,broker,10,qty,amount,94,submit_time=submit)
                self.history_raw.append(book.rows[0])
                digest=h.rt.receipts.receive_sell(identity=selected.identity,symbol=s,attempt_id=att,client_key=client,broker_order_no=broker,book=book)
                self.assertEqual("APPLIED",h.rt.receipts.drain_sell(digest));self.history_digests.append(digest)
            self.history_receipt_ms.append((monotonic()-before)*1000)
        self.assertEqual(DEPTH,len(h.fake.requests));self.assertEqual(DEPTH,h.count(applications));self.assertEqual(2*DEPTH,h.count(evidence))
        self.assertEqual(len(self.history_digests),len(set(self.history_digests)))
        if DEPTH:
            h.t.now+=timedelta(seconds=1);h.w.now=h.t.now
            with h.engine.connect() as c:
                closed_before={r["symbol"]:dict(r) for r in c.execute(sa.select(h.g.custody).where(
                    h.g.custody.c.market=="KR",h.g.custody.c.account==h.account,h.g.custody.c.symbol.in_(closed))).mappings()}
            self.assertEqual(set(closed),set(closed_before))
            for old in closed_before.values():
                self.assertEqual((0,0,True),(old["holding"],old["orderable"],old["uncertain"]))
                self.assertIn(old["uncertain_reason"],("FILL_REQUIRES_FRESH_CUSTODY","TERMINAL_REQUIRES_FRESH_CUSTODY"))
            rows=tuple(k.CustodyRow(s,10 if s in remaining else 0,10 if s in remaining else 0) for s in all_symbols)
            # Separate fresh original synthetic broker balance source, explicit zero;
            # no mutation/copy of earlier source or local quantity-derived source.
            source=k.balance_fixture.witness(h.scope,h.account,h.t.now,rows)
            result=h.rt.refresh_pb1_balance_source(read_balance=lambda scope:source)
            self.assertEqual("BALANCE_SOURCE_VERIFIED",result.source_status)
            self.assertTrue(result.source_token);self.assertEqual(source.observed_at,result.source_observed_at)
            self.assertEqual({s:("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY" if s in remaining else "BALANCE_OWNER_UNPROVEN") for s in all_symbols},dict(result.outcomes))
            h.snaps=dict(result.snapshots);self.assertEqual(set(remaining),set(h.snaps))
            with h.engine.connect() as c:
                poll=c.execute(sa.select(h.g.balance_poll_state).where(h.g.balance_poll_state.c.market=="KR",
                    h.g.balance_poll_state.c.account==h.account)).mappings().one()
                self.assertEqual((result.source_token,account_source_digest(h.scope,1,result.source_token,
                    source.observed_at.isoformat(),source.rows_sha256)),(poll["verified_token"],poll["verified_source_digest"]))
            # Original account roster refresh captures only positive local
            # custody. Closed exact zero uses existing separate generic
            # post-fill refresh API from current explicit zero input, with
            # revision captured BEFORE the independently read source.
            remote={r.symbol:r for r in source.rows}
            for s in closed:
                old=closed_before[s];self.assertEqual((0,0),(remote[s].holding,remote[s].orderable))
                self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",h.rt.refresh_custody(symbol=s,
                    expected_revision=old["revision"],previous_snapshot_id=old["snapshot_id"],
                    new_snapshot_id="history-explicit-zero-"+s,broker_holding=remote[s].holding,
                    broker_orderable=remote[s].orderable,verified_fresh_custody=True))
            with h.engine.connect() as c:
                after_closed=c.execute(sa.select(h.g.custody.c.symbol,h.g.custody.c.revision,h.g.custody.c.snapshot_id,
                    h.g.custody.c.account_source_proof).where(h.g.custody.c.market=="KR",h.g.custody.c.account==h.account,
                        h.g.custody.c.symbol.in_(closed))).all()
                self.assertEqual({s:(closed_before[s]["revision"]+1,"history-explicit-zero-"+s,None) for s in closed},
                    {s:(rev,snap,proof) for s,rev,snap,proof in after_closed})
                local_rows=c.execute(sa.select(h.g.custody.c.symbol,h.g.custody.c.holding,h.g.custody.c.orderable,h.g.custody.c.uncertain).where(
                    h.g.custody.c.market=="KR",h.g.custody.c.account==h.account)).all()
                self.assertEqual({s:(10,10,False) if s in remaining else (0,0,False) for s in all_symbols}|{TARGET:(0,0,False),"B":(0,0,False)},
                    {s:(hld,ordbl,unc) for s,hld,ordbl,unc in local_rows})
                cash=dict(c.execute(sa.select(h.buy.cash).where(h.buy.cash.c.market=="KR",h.buy.cash.c.account==h.account)).mappings().one())
                self.assertTrue(cash["uncertain"])
                self.assertEqual(DEPTH,c.execute(sa.select(sa.func.count()).select_from(h.g.reservations).where(h.g.reservations.c.terminal.is_(True))).scalar_one())
            originals=tuple(FinalOrder(s,"KRX",f"{5100+i:010d}","SELL",10,10,0,0,Decimal(940)) for i,s in enumerate(closed))
            # Full synthetic original final order pages derive from exact raw
            # native completed witness rows above. Synthetic cash source is
            # explicitly supplied known spendable (fixture assumes fee zero).
            final_raw=tuple(self.history_raw[1::2]);self.assertEqual(DEPTH,len(final_raw))
            for raw,o in zip(final_raw,originals):
                self.assertEqual((raw["pdno"],raw["odno"],int(raw["ord_qty"]),int(raw["tot_ccld_qty"]),Decimal(raw["tot_ccld_amt"])),
                    (o.symbol,o.broker_order_no,o.requested,o.filled,o.notional))
            original=FinalOrderSnapshot(h.scope,h.t.now,sha256(canonical(final_raw).encode()).hexdigest(),True,originals)
            holdings=tuple(FinalBrokerHolding(s,10,10) for s in remaining)
            independent_spendable=Decimal(100+940*DEPTH)
            balance=FinalBrokerSnapshot(h.scope,h.t.now,sha256(canonical((str(independent_spendable),[(r.symbol,r.holding,r.orderable) for r in holdings],h.t.now.isoformat())).encode()).hexdigest(),
                True,True,"KRW",independent_spendable,holdings)
            self.history_snapshot="history-cash-"+str(DEPTH)
            p=KRSellCashProof(h.scope,cash["snapshot_id"],self.history_snapshot,cash["revision"],1,original,balance)
            self.assertEqual("SELL_CASH_REFRESHED_NO_ORDER_AUTHORITY",h.rt.refresh_sell_cash(p))
            self.assertEqual("SELL_CASH_ALREADY_APPLIED",h.rt.refresh_sell_cash(p))
            with h.engine.connect() as c:
                after=c.execute(sa.select(h.buy.cash).where(h.buy.cash.c.market=="KR",h.buy.cash.c.account==h.account)).mappings().one()
                self.assertEqual((False,self.history_snapshot,int(independent_spendable*1_000_000),cash["revision"]+1),
                    (after["uncertain"],after["snapshot_id"],after["spendable_micros"],after["revision"]))
            h.buy_args["cash_snapshot_id"]=self.history_snapshot;h.buy_arm["cash_snapshot_id"]=self.history_snapshot
        # Current scope roster independently derives from fresh exact known custody,
        # only remaining positive held symbols. Keep durable historical lanes,
        # reservations/actions/ACK/receipts/journals untouched.
        h.symbols=remaining
        h.hp=k.verify_holdings(scope=h.scope,broker_rows=tuple(k.BrokerHolding(h.scope,s,10,10) for s in remaining),
            ledger_rows=tuple(k.OwnershipWitness(h.scope,s,"PB1","cycle-"+s,10) for s in remaining),
            broker_snapshot_complete=True,ledger_scope_verified=True)
        h.rt._workset=replace(h.rt._workset,pb1_holdings=frozenset(remaining));h.work=h.rt._workset
        h.snaps={s:h.snaps[s] for s in remaining};h.witnesses={s:h.native(s,100,1) for s in remaining}
        # Verified original socket/lease retirement and current new acquired
        # generation; old owner quote is never carried into current comparison.
        old=h.w.s.owner
        self.assertTrue(h.w.s.stop());self.assertFalse(h.w.gate.is_current(old))
        h.w.wire_start(h.rt,[k.NativeSubscription(s) for s in remaining+(h.candidate,)],term=2,cap=4)
        self.assertNotEqual(old,h.w.s.owner);self.assertEqual(2,h.w.s.owner.term)
        h.fake=k.FakeTransport("lost_ack");h.results=[];h.starts={};h.ended={};h.signal_ms=[];h.wave=1
        self.history_ms=(monotonic()-start)*1000
    def settle_positive_all(self,s,selected):
        h=self.h;buy=self.settle_buy();client=h.ack(selected.identity,s,selected.attempt_id,"0000000411");sell=[]
        for qty,amount in ((4,376),(10,940)):
            d=self.rt.receipts.receive_sell(identity=selected.identity,symbol=s,attempt_id=selected.attempt_id,client_key=client,
                broker_order_no="0000000411",book=h.native_book(s,"0000000411",10,qty,amount,94,submit_time=self.submit_clock(selected.attempt_id)))
            sell.append(d)
            def settled():
                with h.engine.connect() as c:return c.execute(sa.select(h.g.reservations.c.filled).where(h.g.reservations.c.attempt_id==selected.attempt_id)).scalar_one()==qty
            self.until(settled,seconds=15)
        with h.engine.connect() as c:
            self.assertCountEqual([("SELL",10,Decimal(940))]*(DEPTH+1)+[("BUY",2,Decimal(49))],
                c.execute(sa.select(applications.c.side,applications.c.applied_qty,applications.c.applied_notional)).all())
        return buy,sell
    def final_plan(self):
        # Separate post-lifecycle read-only EXPLAIN; no measured continuation
        # time or source/authority. Real retained history, actual account,
        # independent peer source event with no order; opaque synthetic absent
        # attempt/action/client/life only for this query-shape diagnostic.
        h=self.h;j=h.g.dispatch_journal
        peer=next(r for r in self.live_entry_rows() if r["symbol"]!=TARGET)
        key=dict(account=h.account,symbol=peer["symbol"],client="audit-absent-client",
            cycle="audit-absent-cycle",event=peer["identity"],attempt="audit-absent-attempt",action="9"*64)
        if ARM=="typed":
            u=sa.union_all(*lin.debt_selects(j,**key)).subquery()
            stmts=[sa.select(sa.select(sa.literal(1)).select_from(u).exists())]
        else:
            stmts=[sa.select(sa.literal(1)).select_from(j).where(sa.or_(j.c.attempt_id==key["attempt"],j.c.action_key==key["action"])).limit(1),
                sa.select(j.c.attempt_id,j.c.action_key,j.c.status,j.c.kr_native_intent)]
        def flatten(node):
            return [dict(node=node.get("Node Type"),index=node.get("Index Name"),rows=node.get("Actual Rows"),loops=node.get("Actual Loops"),
                rows_removed=node.get("Rows Removed by Filter"))]+[x for child in node.get("Plans",[]) for x in flatten(child)]
        results=[]
        with h.engine.connect() as c:
            c.exec_driver_sql("SET TRANSACTION READ ONLY")
            for stmt in stmts:
                raw=c.exec_driver_sql("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) "+str(stmt.compile(dialect=c.dialect,compile_kwargs={"literal_binds":True}))).scalar_one()
                if isinstance(raw,str):raw=json.loads(raw)
                plan=raw[0]
                results.append(dict(planning_ms=plan["Planning Time"],execution_ms=plan["Execution Time"],nodes=flatten(plan["Plan"])))
        return results
    def test_actual_current_with_native_prior_history(self):
        start=monotonic();self.exact_unique_target();self.assertTrue(self.driver.start());self.assertTrue(self.enter.wait(15))
        self.until(lambda:all(self.source.health()[s]["offered"]==1 and not self.source.health()[s]["active"] for s in NAMES),seconds=20)
        self.assertIsNotNone(self.debt.snapshot_claim(self.target_claim))
        self.set_now(self.open+timedelta(minutes=38,seconds=13));self.healthy_hold();self.fresh_candidate_quote()
        self.advance("paused",6.,after_seconds=15,anchor_seconds=13.05);self.assertTrue(self.source_pause.wait(15))
        try:
            self.assertEqual("READING",self.marker()["state"]);self.fresh_candidate_quote();self.go.set()
            self.assertTrue(self.veto.wait(15),self.entry_error);self.assertIsNone(self.entry_error)
            self.assertFalse(self.finished.is_set());self.assert_original_claim()
            s,selected,sibling_ms=self.hard_sibling();self.assertEqual("READING",self.marker()["state"])
        finally:self.source_release.set()
        self.assertTrue(self.finished.wait(15),self.entry_error);self.assertIsNone(self.entry_error)
        self.until(lambda:self.marker()["state"]=="CURRENT" and not self.source.health()[TARGET]["active"],seconds=15)
        self.until(lambda:all(self.marker(s)["state"]=="CURRENT" and self.source.health()[s]["calls"]==2 and not self.source.health()[s]["active"] for s in NAMES[1:]),seconds=15)
        self.assertTrue(self.ready);self.assertEqual(["a"],self.h.buy_fake.requests)
        self.assertEqual(dict(reserved=(2,0,False),attempt=("UNRESOLVED",None),journal="FAKE_ACK_LOST"),self.target_state())
        self.assertEqual(1,self.entry_calls)
        self.until(lambda:any(r["symbol"]!=TARGET and r["state"]=="CLAIMED" for r in self.live_entry_rows()),seconds=15)
        self.advance("correction",12.,after_seconds=22,anchor_seconds=20.05)
        self.until(lambda:self.marker()["state"]=="BLOCKED" and not self.source.health()[TARGET]["active"],seconds=15)
        buy,sell=self.settle_positive_all(s,selected)
        self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        for d in buy:self.assertEqual("APPLIED",self.rt.receipts.drain_buy(d))
        for d in tuple(sell)+tuple(self.history_digests):self.assertEqual("APPLIED",self.rt.receipts.drain_sell(d))
        current_ms=(monotonic()-start)*1000
        h=self.h;self.assertEqual(DEPTH+2,h.count(applications));self.assertEqual(2*DEPTH+4,h.count(evidence))
        self.assertEqual(DEPTH+2,h.count(h.g.dispatch_journal));self.assertEqual(1,len(h.fake.requests))
        for att in [*self.history_attempts,"a",selected.attempt_id]:self.verify_j(self.jrow(h,att))
        self.assertEqual(1,len(self.guard_samples));guard=self.guard_samples[0]
        self.assertTrue(guard["authorized"])
        # Actual nonmatching previous native entries + one sibling possible send
        # are scanned in old body path; typed EXISTS returns a scalar.
        self.assertEqual([1] if ARM=="typed" else [0,DEPTH+1],guard["journal_sql_rows"])
        print("KR_TYPED_LINEAGE_HISTORY "+canonical(dict(arm=ARM,holds=self.load,candidates=len(NAMES),history_native_sells=DEPTH,
            history_fake_count=DEPTH,history_gross=DEPTH*940,history_receipts=2*DEPTH,
            history_ms=self.history_ms,history_native_quote_reserve_arm_fake_ms=self.history_arm_ms,history_native_receipt_ms=self.history_receipt_ms,
            history_cash_snapshot=self.history_snapshot,closed_zero_separate_refresh=DEPTH,owner_term=2,guard=guard,entry_wait_ms=self.wait_ms,sibling_ms=sibling_ms,
            current_ms=current_ms,current_buy_fake=1,current_buy_gross=49,current_sell_fake=1,current_sell_gross=940,
            applications=DEPTH+2,evidence=2*DEPTH+4,source_auth=False,actual_orders=0,production=False,
            post_lifecycle_absent_plan=self.final_plan(),comparison="separate isolated cases descriptive only")))
