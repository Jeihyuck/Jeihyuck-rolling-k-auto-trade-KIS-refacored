"""Exact current same-digest US terminal receipt, original detached orphan repro."""
import os,unittest,time,statistics
from unittest.mock import patch
import sqlalchemy as sa
from trader.settlement.core import SettlementConflict
from trader.settlement.schema import applications
import test_us_exact_receive_projection as fixture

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
