"""Current KR PB1 raw native receipt lineage RCA only; exact approved d232.

An already APPLIED historical drain remains an audit read, not proof of a
current native semantic claim. Synthetic isolated adversarial deletion is
never an operating repair and does not issue a broker order.
"""
from decimal import Decimal
from unittest.mock import patch
import sqlalchemy as sa
import unittest
from trader.settlement.schema import applications,evidence
import test_kr_receipt_runtime as native


class KRCurrentReceiveLineageBaseline(native.KRReceiptRuntimeTest):
    def snapshot_without_claim(self):
        g=self.g
        tables=(g.writer,g.custody,g.binding,g.reservations,g.dispatch_journal,g.ack_bindings,
            g.receipts,self.buy.cash,self.rt._sell.outcomes,self.rt._inbox.events,applications,evidence)
        with self.engine.connect() as db:
            return {t.name:tuple(sorted(repr(dict(r)) for r in db.execute(sa.select(t)).mappings())) for t in tables}

    def measure_orphan(self,full):
        self.pending();self.assertEqual("ACK_BOUND_NO_DISPATCH",self.bind())
        partial_book=self.book();partial=self.receive(partial_book)
        self.assertEqual("APPLIED",self.rt.receipts.drain_sell(partial))
        target_book=partial_book;target=partial
        if full:
            target_book=self.book(tot_ccld_qty="2",tot_ccld_amt="217",avg_prvs="109",rmn_qty="0")
            target=self.receive(target_book)
            self.assertEqual("APPLIED",self.rt.receipts.drain_sell(target))
        self.assertEqual(target,self.receive(target_book))
        orig=self.snapshot_without_claim();econ=self.economic();g=self.g
        ak=g.actions.c.action_key==self.ident.action_key;tk=g.attempts.c.attempt_id=="tp"
        with self.engine.begin() as db:
            a=dict(db.execute(sa.select(g.actions).where(ak)).mappings().one())
            attempt=dict(db.execute(sa.select(g.attempts).where(tk)).mappings().one())
            if self.engine.dialect.name=="postgresql":
                with self.assertRaises(sa.exc.IntegrityError):
                    with db.begin_nested():
                        db.execute(g.actions.delete().where(ak))
            # Constraint behavior is retained. Remove exact child then parent
            # only in this isolated adversarial database.
            self.assertEqual(1,db.execute(g.attempts.delete().where(tk)).rowcount)
            self.assertEqual(1,db.execute(g.actions.delete().where(ak)).rowcount)
        self.restart();g=self.g
        self.assertEqual(orig,self.snapshot_without_claim())
        with self.engine.connect() as db:
            self.assertEqual(0,db.execute(sa.select(sa.func.count()).select_from(g.actions).where(
                g.actions.c.action_key==self.ident.action_key)).scalar_one())
            self.assertEqual(0,db.execute(sa.select(sa.func.count()).select_from(g.attempts).where(
                g.attempts.c.attempt_id=="tp")).scalar_one())
        lower=self.rt.receipts.sell
        with patch.object(lower,"_locked_scope",wraps=lower._locked_scope) as locked:
            self.assertEqual(target,self.receive(target_book));locked.assert_not_called()
        # APPLIED drain is deliberately historical, not a new claim certificate.
        self.assertEqual("APPLIED",self.rt.receipts.drain_sell(target))
        if full:
            self.assertEqual(partial,self.receive(partial_book))
            self.assertEqual("APPLIED",self.rt.receipts.drain_sell(partial))
        self.assertEqual(orig,self.snapshot_without_claim())
        # Force old fast economic shortcut to miss, retaining exact original
        # APPLIED receipt and native raw book. The current locked fallback
        # also certifies the same orphan without a canonical action/attempt.
        with self.engine.begin() as db:
            db.execute(applications.update().where(applications.c.client_order_key=="client-tp").values(price_status="PRICE_PENDING"))
        modified=self.snapshot_without_claim()
        with patch.object(lower,"_locked_scope",wraps=lower._locked_scope) as locked:
            self.assertEqual(target,self.receive(target_book));self.assertTrue(locked.called)
        self.assertEqual(modified,self.snapshot_without_claim())
        self.assertEqual("APPLIED",self.rt.receipts.drain_sell(target))
        with self.engine.begin() as db:
            db.execute(applications.update().where(applications.c.client_order_key=="client-tp").values(price_status="CONFIRMED"))
            db.execute(g.actions.insert().values(**a));db.execute(g.attempts.insert().values(**attempt))
        self.restart();self.assertEqual(orig,self.snapshot_without_claim())
        self.assertEqual(target,self.receive(target_book))
        self.assertEqual("APPLIED",self.rt.receipts.drain_sell(target))
        self.assertEqual(orig,self.snapshot_without_claim());self.assertEqual(econ,self.economic())
        self.assertEqual(["tp"],self.t.requests);self.assertEqual(1,self.count(g.ack_bindings))
        self.assertEqual(2 if full else 1,self.count(evidence))
        print("V4_KR_CURRENT_NATIVE_RECEIVE_ORPHAN_BASELINE",dict(full=full,qty=2 if full else 1,
            notional="217" if full else "108",actual_native_raw=True,action_before=a["action_state"],
            attempt_before=attempt["attempt_state"],attempt_authoritative=attempt["authoritative"],
            active_before=a["active_attempt_id"] is not None,action_removed=True,attempt_removed=True,
            fast_orphan_accepted=True,locked_orphan_accepted=True,historical_applied=True,
            prior_partial_history=full,restored=True,ledger_unchanged=True,physical_orders=1,duplicate=0),flush=True)

    def test_current_full_raw_kr_orphan(self):self.measure_orphan(True)
    def test_current_partial_raw_kr_orphan(self):self.measure_orphan(False)
