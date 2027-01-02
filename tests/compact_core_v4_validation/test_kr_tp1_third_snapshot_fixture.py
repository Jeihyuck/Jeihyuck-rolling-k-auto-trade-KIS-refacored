"""Exact guarded same-writer pure group candidate; original tests intact."""
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
import sqlalchemy as sa
from test_kr_tp1_third_native_profile import KRThirdNativeProfile
from test_kr_tp1_third_final_fixture import KRActualThirdFinal
from kr_tp1_third_final_fixture import THIRD_SPEC
from kr_tp1_selected_retry_fixture import SPEC
from kr_tp1_selected_cancel_fixture import one
from kr_tp1_third_snapshot_fixture import installed,inject_fault

class SnapshotMode:
    def setUp(self):
        super().setUp()
        context=installed();context.__enter__();self.addCleanup(context.__exit__,None,None,None)

class KRSnapshotNativeControls(SnapshotMode,KRActualThirdFinal):
    """Run exact already-green actual third native outcomes and faults."""

class KRSnapshotProfile(SnapshotMode,KRThirdNativeProfile):
    def raw_change(self,c,m,phase):
        # Explicit adversarial scratch DBAPI mutation bypassing the
        # SQLAlchemy event listener. Full inventory fingerprint must catch
        # the persistent changed row; original txn rollback preserves it.
        cursor=c.connection.driver_connection.cursor()
        try:
            mark="%s" if c.dialect.name=="postgresql" else "?"
            cursor.execute("UPDATE cc_v4_fixture_kr_tp1_ordinal2_cancel_source SET digest="+mark+" WHERE attempt_id="+mark,
                ("a"*64,SPEC.attempt))
            self.assertEqual(1,cursor.rowcount)
        finally:cursor.close()

    def observed_dml(self,c,m,phase):
        c.execute(m.second.cancel_sidecar.update().where(m.second.cancel_sidecar.c.attempt_id==SPEC.attempt).values(digest="e"*64))

    def test_exact_snapshot_initial_mutation_denied(self):
        claim,hp,snapshot,cutoff,reader=self.fixture_third();m=self.third
        before=self.exact_third_snapshot()
        # Exact original positive once in a real writer transaction.
        with self.engine.begin() as c:
            self.assertEqual(5,m.initial(c,claim)[0].target_qty)
        with inject_fault(self.observed_dml):
            with self.assertRaisesRegex(ValueError,"KR_RAW_WINDOW_DML_DENIED"):
                with self.engine.begin() as c:m.initial(c,claim)
        self.assertEqual(before,self.exact_third_snapshot())
        def wrong_scope_lock(c,m,phase):
            writer=m.g.writer
            c.execute(writer.update().where(m.g._where(writer,{"market":"US","account":m.identity.account_id})).values(term=writer.c.term))
        with inject_fault(wrong_scope_lock):
            with self.assertRaisesRegex(ValueError,"KR_RAW_WINDOW_DML_DENIED"):
                with self.engine.begin() as c:m.initial(c,claim)
        self.assertEqual(before,self.exact_third_snapshot())
        with inject_fault(self.raw_change):
            with self.assertRaises(ValueError):
                with self.engine.begin() as c:m.initial(c,claim)
        self.assertEqual(before,self.exact_third_snapshot())
        original=m.second.cancel2
        def alter_source(c,m,phase):
            m.second.cancel2=replace(original,raw_pages_digest="f"*64)
        try:
            with inject_fault(alter_source):
                with self.assertRaises(ValueError):
                    with self.engine.begin() as c:m.initial(c,claim)
        finally:m.second.cancel2=original
        original_table=m.fx.probe.table
        def alternate_probe(c,m,phase):
            m.fx.probe.table=original_table.to_metadata(sa.MetaData())
        try:
            with inject_fault(alternate_probe):
                with self.assertRaises(ValueError):
                    with self.engine.begin() as c:m.initial(c,claim)
        finally:m.fx.probe.table=original_table
        self.assertEqual(before,self.exact_third_snapshot())
        then=self.now
        try:
            def late(c,m,phase):self.now+=timedelta(seconds=6)
            with inject_fault(late):
                with self.assertRaises(ValueError):
                    with self.engine.begin() as c:m.initial(c,claim)
        finally:self.now=then
        # No transaction identity, no inferred cached result.
        with self.engine.connect() as c:
            self.assertFalse(c.in_transaction())
            with self.assertRaises(ValueError):m.initial(c,claim)
        with self.engine.begin() as c:self.assertEqual(5,m.initial(c,claim)[0].target_qty)
        self.assertEqual(before,self.exact_third_snapshot())
        self.assertEqual(0,self.count(m.bindings))

    def test_exact_snapshot_terminal_mutation_denied(self):
        rr=self.positive();m=self.third
        self.assertEqual("TARGET_ECONOMICS_REACHED_AUDIT_ONLY",m.read_terminal().status)
        before=self.exact_third_snapshot()
        for fault in (self.observed_dml,self.raw_change):
            with inject_fault(fault):
                self.assertEqual("FIXTURE_THIRD_TERMINAL_UNPROVEN",m.read_terminal().status)
            self.assertEqual(before,self.exact_third_snapshot())
        cap=m.closed[THIRD_SPEC.stage]
        def alter_source(c,m,phase):
            raw=cap.book.rows[:-1]+(cap.book.rows[-1]|{"tot_ccld_amt":"53"},)
            m.closed[THIRD_SPEC.stage]=replace(cap,book=replace(cap.book,rows=raw))
        try:
            with inject_fault(alter_source):
                self.assertEqual("FIXTURE_THIRD_TERMINAL_UNPROVEN",m.read_terminal().status)
        finally:m.closed[THIRD_SPEC.stage]=cap
        self.assertEqual("TARGET_ECONOMICS_REACHED_AUDIT_ONLY",m.read_terminal().status)
        self.assertEqual(before,self.exact_third_snapshot())
        self.assertEqual(5,len(self.transport.requests))
        print("KR_TP1_SNAPSHOT_MUTATION_CONTROLS", "same_connection_dml_and_raw_dbapi_mutation_denied; source_loss_and_full_restore; no_authority")
