"""Exact current same-digest US terminal receipt, original detached orphan repro."""
import os,unittest,time,statistics
from unittest.mock import patch
from dataclasses import replace
import sqlalchemy as sa
from trader.settlement.core import SettlementConflict
from trader.settlement.schema import applications
import test_us_exact_receive_projection as fixture
import test_balance_denial_rearm as retry_fixture
from trader.compact_core_v4.preio_fence import FakeTransport

class CurrentUSTerminalOrphan(unittest.TestCase):
    setUp=fixture.USReceiveProjection.setUp
    tearDown=fixture.USReceiveProjection.tearDown
    start=fixture.USReceiveProjection.start
    reopen=fixture.USReceiveProjection.reopen
    restart=fixture.USReceiveProjection.restart
    prepare=fixture.USReceiveProjection.prepare
    snapshot=fixture.USReceiveProjection.snapshot

    def test_actual_orphan_current_receive_fast_and_locked(self):
        rows=self.prepare(5)
        ident,symbol,attempt,part,full,pd,d=rows[0]
        args=dict(identity=ident,symbol=symbol,attempt_id=attempt,observation=full,authoritative_fill=True)
        rt=self.runtime.receipts
        self.assertEqual(d,rt.receive(**args))
        original=self.snapshot()
        g=self.g
        with self.engine.begin() as db:
            a=db.execute(sa.select(g.actions).where(g.actions.c.action_key==ident.action_key)).mappings().one()
            t=db.execute(sa.select(g.attempts).where(g.attempts.c.attempt_id==attempt)).mappings().one()
            if self.engine.dialect.name=="postgresql":
                with self.assertRaises(sa.exc.IntegrityError):
                    with db.begin_nested():
                        db.execute(g.actions.delete().where(g.actions.c.action_key==ident.action_key))
            self.assertEqual(1,db.execute(g.attempts.delete().where(g.attempts.c.attempt_id==attempt)).rowcount)
            self.assertEqual(1,db.execute(g.actions.delete().where(g.actions.c.action_key==ident.action_key)).rowcount)
        self.restart();g=self.g;rt=self.runtime.receipts
        orphan=self.snapshot()
        self.assertEqual(original[:6],orphan[:6]);self.assertEqual(original[8:],orphan[8:])
        def expect_replay():
            if os.getenv("CC_V4_US_CURRENT_RECEIVE_BASELINE")=="1":
                self.assertEqual(d,rt.receive(**args))
            else:
                with self.assertRaisesRegex(SettlementConflict,"US_TERMINAL_RECEIVE_CLAIM_UNPROVEN"):
                    rt.receive(**args)
        with patch.object(rt.sell,"receive",wraps=rt.sell.receive) as lower:
            expect_replay();lower.assert_not_called()
        self.assertEqual("APPLIED",rt.drain(d));self.assertEqual(orphan,self.snapshot())
        # Force the exact economic shortcut to miss without changing the receipt.
        with self.engine.begin() as db:
            db.execute(applications.update().where(applications.c.client_order_key==full.client_order_key).values(price_status="PRICE_PENDING"))
        with patch.object(rt.sell,"receive",wraps=rt.sell.receive) as lower:
            expect_replay()
            if os.getenv("CC_V4_US_CURRENT_RECEIVE_BASELINE")=="1":lower.assert_called_once()
        if os.getenv("CC_V4_US_CURRENT_RECEIVE_BASELINE")!="1":
            # Actual locked fallback after an earlier valid link snapshot,
            # including a direct inbox caller, cannot silently certify it.
            with patch.object(rt._exact_receive_proof,"read",return_value=None):
                with self.assertRaisesRegex(SettlementConflict,"US_TERMINAL_RECEIVE_CLAIM_UNPROVEN"):
                    rt.receive(**args)
            with self.assertRaisesRegex(SettlementConflict,"US_TERMINAL_RECEIVE_CLAIM_UNPROVEN"):
                rt.sell.receive(**args)
        self.assertEqual("APPLIED",rt.drain(d))
        with self.engine.begin() as db:
            db.execute(applications.update().where(applications.c.client_order_key==full.client_order_key).values(price_status="CONFIRMED"))
            db.execute(g.actions.insert().values(**dict(a)))
            db.execute(g.attempts.insert().values(**dict(t)))
        self.restart();rt=self.runtime.receipts
        self.assertEqual(original,self.snapshot())
        self.assertEqual(d,rt.receive(**args));self.assertEqual("APPLIED",rt.drain(d))
        self.assertEqual(original,self.snapshot())
        print("CURRENT_US_TERMINAL_ORPHAN",dict(baseline=os.getenv("CC_V4_US_CURRENT_RECEIVE_BASELINE")=="1",fast_and_locked=True,historical_applied=True,restored=True,ledger_unchanged=True),flush=True)

    @unittest.skipIf(os.getenv("CC_V4_US_CURRENT_RECEIVE_BASELINE")=="1","candidate strict proof")
    def test_current_claim_coherent_scope_and_state(self):
        rows=self.prepare(5)
        ident,symbol,attempt,part,full,pd,d=rows[0]
        other=rows[1]
        def receive(row,obs):
            return self.runtime.receipts.receive(identity=row[0],symbol=row[1],attempt_id=row[2],
                                                observation=obs,authoritative_fill=True)
        original=self.snapshot();g=self.g
        a,t=g.actions,g.attempts
        ak=a.c.action_key==ident.action_key;tk=t.c.attempt_id==attempt
        changes=[
            (a,ak,"account_id","foreign"),
            (a,ak,"lifecycle_id","other-cycle"),
            (a,ak,"strategy_owner","TQQQ_INFINITE"),
            (a,ak,"trading_epoch_id","other-epoch"),
            (a,ak,"action","SELL:FOREIGN"),
            (a,ak,"action_instance","unexpected"),
            (a,ak,"trade_date",None),
            (a,ak,"action_state","PARTIALLY_SATISFIED"),
            (a,ak,"active_attempt_id","unexpected"),
            (a,ak,"target_qty",11),
            (a,ak,"cumulative_filled_qty",9),
            (a,ak,"remaining_target_qty",1),
            (a,ak,"filled_qty_before_attempt",1),
            (t,tk,"authoritative",False),
            (t,tk,"attempt_state","ACKED"),
            (t,tk,"client_order_key","wrong-client"),
            (t,tk,"requested_qty",11),
            (t,tk,"cumulative_filled_qty",9),
            (t,tk,"attempt_no",0),
        ]
        for table,key,field,bad in changes:
            with self.subTest(field=field):
                with self.engine.begin() as db:
                    old=db.execute(sa.select(table.c[field]).where(key)).scalar_one()
                    db.execute(table.update().where(key).values(**{field:bad}))
                prior=self.snapshot()
                with self.assertRaisesRegex(SettlementConflict,"US_TERMINAL_RECEIVE_CLAIM_UNPROVEN"):
                    receive(rows[0],full)
                self.assertEqual("APPLIED",self.runtime.receipts.drain(d))
                self.assertEqual(other[-1],receive(other,other[4]))
                self.assertEqual(prior,self.snapshot())
                with self.engine.begin() as db:db.execute(table.update().where(key).values(**{field:old}))
                self.assertEqual(d,receive(rows[0],full))
        self.assertEqual(original,self.snapshot())
        # An additional newer unresolved attempt is not current exact completion.
        with self.engine.begin() as db:
            row=dict(db.execute(sa.select(t).where(tk)).mappings().one())
            row.update(attempt_id="unexpected-next",attempt_no=row["attempt_no"]+1,
                       attempt_state="UNRESOLVED",cumulative_filled_qty=None,authoritative=False)
            db.execute(t.insert().values(**row))
        before=self.snapshot()
        with self.assertRaisesRegex(SettlementConflict,"US_TERMINAL_RECEIVE_CLAIM_UNPROVEN"):
            receive(rows[0],full)
        self.assertEqual(before,self.snapshot())
        with self.engine.begin() as db:db.execute(t.delete().where(t.c.attempt_id=="unexpected-next"))
        self.assertEqual(d,receive(rows[0],full));self.assertEqual(original,self.snapshot())
        print("CURRENT_US_TERMINAL_CLAIM_CORRUPTION",dict(denied=len(changes)+1,sibling=True,unchanged=True),flush=True)

    def measure(self,n):
        rows=self.prepare(n);prior=self.snapshot();rt=self.runtime.receipts
        counts=[];writes=[];samples=[]
        def counter(conn,cursor,stmt,params,ctx,many):
            counts.append(stmt)
            if stmt.lstrip().upper().startswith(("INSERT ","UPDATE ","DELETE ")):writes.append(stmt)
        sa.event.listen(self.engine,"before_cursor_execute",counter)
        try:
            for _ in range(75):
                start=time.perf_counter_ns()
                for ident,symbol,attempt,part,full,pd,d in rows:
                    self.assertEqual(d,rt.receive(identity=ident,symbol=symbol,attempt_id=attempt,
                                                  observation=full,authoritative_fill=True))
                    self.assertEqual("APPLIED",rt.drain(d))
                samples.append((time.perf_counter_ns()-start)/1e6)
        finally:sa.event.remove(self.engine,"before_cursor_execute",counter)
        self.assertEqual(prior,self.snapshot());self.assertEqual([],writes);self.assertEqual(1500,len(counts))
        print("CURRENT_US_TERMINAL_COST",dict(n=n,baseline=os.getenv("CC_V4_US_CURRENT_RECEIVE_BASELINE")=="1",
              mean=statistics.mean(samples),p50=statistics.median(samples),p95=sorted(samples)[71],max=max(samples),
              sql=len(counts),writes=0),flush=True)
    @unittest.skipUnless(os.getenv("CC_V4_US_TERMINAL_COST")=="1","dedicated native comparison")
    def test_measure5(self):self.measure(5)
    @unittest.skipUnless(os.getenv("CC_V4_US_TERMINAL_COST")=="1","dedicated native comparison")
    def test_measure10(self):self.measure(10)
    @unittest.skipUnless(os.getenv("CC_V4_US_TERMINAL_COST")=="1","dedicated native comparison")
    def test_measure15(self):self.measure(15)

    @unittest.skipIf(os.getenv("CC_V4_US_CURRENT_RECEIVE_BASELINE")=="1","prior specific")
    def test_legacy_raw_env_current_full_applied_not_certified(self):
        rows=self.prepare(5,last_pending=True)
        ident,symbol,attempt,part,full,pd,d=rows[-1]
        alias=replace(ident,env="Practice")
        self.assertEqual(ident.action_key,alias.action_key)
        args=dict(identity=alias,symbol=symbol,attempt_id=attempt,observation=full,authoritative_fill=True)
        rt=self.runtime.receipts
        # Original lower inbox accepted this same normalized semantic key for
        # first native receipt; don't change historical ingestion or economics.
        alias_digest=rt.sell.receive(**args)
        self.assertNotEqual(alias_digest,d)
        self.assertEqual("APPLIED",rt.sell.drain(alias_digest))
        current=self.snapshot()
        self.restart();rt=self.runtime.receipts
        old=os.getenv("CC_V4_US_PRIOR_BASELINE")=="1"
        if old:self.assertEqual(alias_digest,rt.sell.receive(**args))
        else:
            with self.assertRaisesRegex(SettlementConflict,"US_TERMINAL_RECEIVE_CLAIM_UNPROVEN"):
                rt.sell.receive(**args)
        self.assertEqual("APPLIED",rt.sell.drain(alias_digest))
        self.assertEqual(current,self.snapshot())
        print("CURRENT_US_LEGACY_ALIAS",dict(prior_baseline=old,historical_applied=True,unchanged=True),flush=True)

class CurrentUSTerminalRetry(unittest.TestCase):
    setUp=retry_fixture.USBalanceDenialRearm.setUp
    tearDown=retry_fixture.USBalanceDenialRearm.tearDown
    start=retry_fixture.USBalanceDenialRearm.start
    reopen=retry_fixture.USBalanceDenialRearm.reopen
    put_hard=retry_fixture.USBalanceDenialRearm.put_hard
    count=retry_fixture.USBalanceDenialRearm.count
    refresh=retry_fixture.USBalanceDenialRearm.refresh
    retire=retry_fixture.USBalanceDenialRearm.retire
    rearm=retry_fixture.USBalanceDenialRearm.rearm
    snapshot=fixture.USReceiveProjection.snapshot

    @unittest.skipIf(os.getenv("CC_V4_US_CURRENT_RECEIVE_BASELINE")=="1","prior specific")
    def test_actual_no_transport_retired_then_native_retry_lineage(self):
        self.retire()
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",self.rearm().status)
        ident=self.r["identity"];rt=self.runtime.receipts
        p=self.runtime.arm_sell(identity=ident,symbol="A",attempt_id="retry",writer_term=1,
            custody_snapshot_id=self.fresh,verified_fresh_quote=True)
        self.assertIsNotNone(p);f=FakeTransport()
        self.assertEqual("FAKE_ACK_OBSERVED",self.runtime.dispatch_sell_fake(p,f,verified_fresh_quote=True))
        self.assertEqual(["retry"],f.requests)
        self.assertEqual("ACK_BOUND_NO_DISPATCH",fixture.fixture.ack(self.runtime,ident,"A","retry","retry-key","00099","SELL"))
        def recv(q):
            return rt.receive(identity=ident,symbol="A",attempt_id="retry",
                observation=fixture.fixture.receipt(ident,"retry-key","00099","SELL",10,q,"93.25"),authoritative_fill=True)
        self.assertEqual("APPLIED",rt.drain(recv(4)))
        d=recv(10);self.assertEqual("APPLIED",rt.drain(d));self.assertEqual(d,recv(10))
        a,t=self.g.actions,self.g.attempts;ak=a.c.action_key==ident.action_key;tk=t.c.attempt_id=="hard"
        orig=self.snapshot()
        with self.engine.connect() as db:
            rows=db.execute(sa.select(t).where(t.c.action_key==ident.action_key).order_by(t.c.attempt_no)).mappings().all()
        self.assertEqual([(1,"ABANDONED_PRE_SUBMIT",True,None),(2,"FILLED",True,10)],
            [(r["attempt_no"],r["attempt_state"],r["authoritative"],r["cumulative_filled_qty"]) for r in rows])
        old=os.getenv("CC_V4_US_PRIOR_BASELINE")=="1"
        changes=[(t,tk,"attempt_state","UNRESOLVED"),(t,tk,"authoritative",False),
                 (t,tk,"cumulative_filled_qty",1),(t,tk,"attempt_no",0),
                 (t,tk,"requested_qty",0),(t,tk,"client_order_key","retry-key"),
                 (a,ak,"filled_qty_before_attempt",1)]
        for table,key,field,bad in changes:
            with self.subTest(field=field):
                with self.engine.begin() as db:
                    value=db.execute(sa.select(table.c[field]).where(key)).scalar_one()
                    db.execute(table.update().where(key).values(**{field:bad}))
                before=self.snapshot()
                if old:self.assertEqual(d,recv(10))
                else:
                    with self.assertRaisesRegex(SettlementConflict,"US_TERMINAL_RECEIVE_CLAIM_UNPROVEN"):recv(10)
                self.assertEqual("APPLIED",rt.drain(d));self.assertEqual(before,self.snapshot())
                with self.engine.begin() as db:db.execute(table.update().where(key).values(**{field:value}))
                self.assertEqual(d,recv(10))
        with self.engine.begin() as db:db.execute(t.delete().where(tk))
        if old:self.assertEqual(d,recv(10))
        else:
            with self.assertRaisesRegex(SettlementConflict,"US_TERMINAL_RECEIVE_CLAIM_UNPROVEN"):recv(10)
        with self.engine.begin() as db:db.execute(t.insert().values(**dict(rows[0])))
        self.assertEqual(d,recv(10));self.assertEqual(orig,self.snapshot())
        self.assertEqual(["retry"],f.requests)
        print("CURRENT_US_TERMINAL_PRIOR_RETRY",dict(prior_baseline=old,denied_or_old_certified=len(changes)+1,real_native_retry=True,
              prior_no_transport=True,duplicate=0),flush=True)
