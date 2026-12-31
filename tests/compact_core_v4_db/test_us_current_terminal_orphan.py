"""Exact current same-digest US terminal receipt, original detached orphan repro."""
import os,unittest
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
