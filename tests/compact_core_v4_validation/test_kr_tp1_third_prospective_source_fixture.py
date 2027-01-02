"""Prospective exact third raw source capture; no retrofit or real orders."""
from dataclasses import replace
from datetime import timedelta
from pathlib import Path
from unittest.mock import Mock
import json,os,sys,subprocess
import sqlalchemy as sa
from test_kr_tp1_third_final_fixture import KRActualThirdFinal
from kr_tp1_third_final_fixture import THIRD_SPEC
from kr_tp1_selected_retry_fixture import SPEC
from kr_tp1_selected_cancel_fixture import ATTEMPT,FillCapture,one
from kr_tp1_third_prospective_source_fixture import ProspectiveThird,PHASES
from trader.settlement.core import SettlementConflict
from trader.compact_core_v4.kr_sell_native_amount import raw_rows_digest
from tp1_common_orderless_continuation import dump,digest

class KRThirdProspectiveSource(KRActualThirdFinal):
    def tearDown(self):
        if hasattr(self,"prospect"):self.prospect.meta.drop_all(self.engine)
        super().tearDown()

    def source_snapshot(self):
        original=self.exact_third_snapshot()
        with self.engine.connect() as c:
            rows=tuple(sorted((dict(r) for r in c.execute(sa.select(self.prospect.table)).mappings()),key=repr))
        return original+((self.prospect.table.name,rows),)

    def expect_rollback(self,phase,call):
        before=self.source_snapshot();seen=[]
        def fault(p,c):
            seen.append(p)
            if p==phase:raise RuntimeError("prospective native rollback "+phase)
        with self.prospect.inject(fault):
            with self.assertRaisesRegex(RuntimeError,"prospective native rollback "+phase):call()
        self.assertEqual([phase],seen);self.assertEqual(before,self.source_snapshot())

    def test_prospective_exact_raw_all_phases_atomic_and_cold(self):
        claim,hp,snapshot,cutoff,reader=self.fixture_third();m=self.third;e=self.executor
        self.prospect=src=ProspectiveThird(m)
        self.assertEqual(0,self.count(src.table))
        with m.installed(),src.installed():
            self.expect_rollback("ADMISSION",lambda:m.reserve(claim,hp,snapshot))
            self.assertEqual(0,self.count(src.table));self.assertEqual("CLAIMED",self.event_row(claim)["state"])
            self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",m.reserve(claim,hp,snapshot).status)
            self.assertEqual(1,self.count(src.table))
            before=self.source_snapshot()
            with self.engine.begin() as c:
                raw=one(c,src.table,attempt_id=THIRD_SPEC.attempt,phase="ADMISSION")
                c.execute(src.table.delete().where(src.table.c.phase=="ADMISSION"))
            self.assertIsNone(m.preio.arm_selected(THIRD_SPEC.attempt,snapshot))
            with self.engine.begin() as c:c.execute(src.table.insert().values(**dict(raw)))
            self.assertEqual(before,self.source_snapshot())
            permit=m.preio.arm_selected(THIRD_SPEC.attempt,snapshot);self.assertIsNotNone(permit)
            self.assertEqual("FAKE_ACK_OBSERVED",m.preio.dispatch_selected(permit,self.transport))
            ack,book=self.third_sources(m,2,26)
            bound=dict(identity=e.identity,symbol=self.symbol,attempt_id=THIRD_SPEC.attempt,client_key=THIRD_SPEC.client)
            # Independent virtual observations after actual fake original
            # ACK/book responses; these are not exchange fill timestamps.
            self.now+=timedelta(seconds=1)
            ack_reader=Mock(return_value=ack);ack=src.capture_source("ACK",ack_reader);ack_reader.assert_called_once_with()
            def bind():
                with src.observed_source("ACK"):return m.receipts.bind_sell_ack(**bound,receipt=ack)
            original_odno=ack.response["output"]["ODNO"];ack.response["output"]["ODNO"]="0000000799"
            try:
                with self.assertRaises(SettlementConflict):bind()
            finally:ack.response["output"]["ODNO"]=original_odno
            self.expect_rollback("ACK",bind)
            self.assertEqual(1,self.count(src.table));self.assertEqual("ACK_BOUND_NO_DISPATCH",bind())
            before=self.source_snapshot();self.assertEqual("ACK_ALREADY_BOUND",bind());self.assertEqual(before,self.source_snapshot())
            self.now+=timedelta(seconds=1)
            book_reader=Mock(return_value=book);book=src.capture_source("PENDING",book_reader);book_reader.assert_called_once_with()
            def receive(b=book):
                with src.observed_source("PENDING"):return m.receipts.receive_sell(**bound,broker_order_no=THIRD_SPEC.odno,book=b)
            original_amount=book.rows[-1]["tot_ccld_amt"];book.rows[-1]["tot_ccld_amt"]="53"
            try:
                with self.assertRaises(SettlementConflict):receive()
            finally:book.rows[-1]["tot_ccld_amt"]=original_amount
            before=self.source_snapshot()
            with self.engine.begin() as c:
                raw=one(c,src.table,attempt_id=THIRD_SPEC.attempt,phase="ACK")
                c.execute(src.table.delete().where(src.table.c.phase=="ACK"))
            with self.assertRaises(SettlementConflict):receive()
            with self.engine.begin() as c:c.execute(src.table.insert().values(**dict(raw)))
            self.assertEqual(before,self.source_snapshot())
            self.expect_rollback("PENDING",receive)
            self.assertEqual(2,self.count(src.table));rr=receive()
            before=self.source_snapshot();self.assertEqual(rr,receive());self.assertEqual(before,self.source_snapshot())
            # Different raw complete query cannot overwrite this selected
            # original prospective witness; generic native route unchanged.
            altered=replace(book,query_id="fixture-prospective-different-query")
            m.books[THIRD_SPEC.stage]=altered
            try:
                with self.assertRaises(SettlementConflict):receive(altered)
            finally:m.books[THIRD_SPEC.stage]=book
            self.assertEqual(before,self.source_snapshot())
            with self.engine.begin() as c:
                h=one(c,src.table,attempt_id=THIRD_SPEC.attempt,phase="PENDING")
                c.execute(src.table.update().where(src.table.c.phase=="PENDING").values(digest="e"*64))
            with self.assertRaises(SettlementConflict):m.receipts.drain_sell(rr)
            with self.engine.begin() as c:c.execute(src.table.update().where(src.table.c.phase=="PENDING").values(**dict(h)))
            self.assertEqual(before,self.source_snapshot())
            self.now+=timedelta(seconds=1)
            self.expect_rollback("TERMINAL",lambda:m.receipts.drain_sell(rr))
            self.assertEqual(3,self.count(src.table))
            self.assertEqual("APPLIED",m.receipts.drain_sell(rr))
            h=self.custody();m.closed[THIRD_SPEC.stage]=FillCapture(rr,book,ack,self.now,h["snapshot_id"],h["revision"])
            self.assertEqual(4,self.count(src.table))
            m.balance=self.fresh(0)
            self.assertEqual("TARGET_ECONOMICS_REACHED_AUDIT_ONLY",m.read_terminal().status)
            before=self.source_snapshot();self.assertEqual("APPLIED",m.receipts.drain_sell(rr));self.assertEqual(before,self.source_snapshot())
            # Existing native APPLIED cannot retroactively regenerate missing
            # source or promote proof from digest.
            with self.engine.begin() as c:
                row=one(c,src.table,attempt_id=THIRD_SPEC.attempt,phase="TERMINAL")
                c.execute(src.table.delete().where(src.table.c.phase=="TERMINAL"))
            with self.assertRaises(SettlementConflict):m.receipts.drain_sell(rr)
            self.assertEqual(3,self.count(src.table))
            with self.engine.begin() as c:c.execute(src.table.insert().values(**dict(row)))
            self.assertEqual(before,self.source_snapshot())
        self.assertEqual(["a","stop",ATTEMPT,SPEC.attempt,THIRD_SPEC.attempt],self.transport.requests)
        self.assertEqual((3,5,4),(self.count(self.g.actions),self.count(self.g.attempts),self.count(src.table)))
        # Fresh read-only child no source payload or authority transferred.
        self.engine.dispose()
        script=Path(__file__).resolve().with_name("kr_tp1_third_prospective_cold_inspect.py")
        arg="--pg" if self.engine.dialect.name=="postgresql" else str(Path(self.tmp.name)/"gateway.sqlite")
        env={k:os.environ[k] for k in ("PATH","HOME","PYTHONPATH","CC_V4_ISOLATED_PG","US_KIS_GLOBAL_RATE_GOVERNOR","PYTHON_DOTENV_DISABLED")}
        argv=[sys.executable,str(script),arg]
        # Actual cold child must reject independently a coherently rehashed
        # source-only raw wrong account and wrong final native side. Restore
        # exact source chain; original native receipt and economics untouched.
        with self.engine.connect() as c:
            saved_pending=one(c,src.table,attempt_id=THIRD_SPEC.attempt,phase="PENDING")
            saved_terminal=one(c,src.table,attempt_id=THIRD_SPEC.attempt,phase="TERMINAL")
        for target,reason in (("scope","COLD_RAW_BOOK_SCOPE_UNPROVEN"),("side","COLD_RAW_NATIVE_ROW_UNPROVEN")):
            pb=json.loads(saved_pending["body"]);tb=json.loads(saved_terminal["body"])
            raw=pb["payload"]["raw_book"]
            if target=="scope":raw["account"]="e"*64
            else:
                raw["rows"][-1]["sll_buy_dvsn_cd"]="02";raw["rows_sha256"]=raw_rows_digest(tuple(raw["rows"]))
                proof=pb["payload"]["native_kr_book_proof"];proof["data"]["book_rows_sha256"]=raw["rows_sha256"]
                proof["digest"]=raw_rows_digest(proof["data"]);tb["payload"]["native_book_proof_digest"]=proof["digest"]
            pd=digest(pb);tb["prior_digest"]=pd
            with self.engine.begin() as c:
                c.execute(src.table.update().where(src.table.c.phase=="PENDING").values(body=dump(pb),digest=pd))
                c.execute(src.table.update().where(src.table.c.phase=="TERMINAL").values(body=dump(tb),digest=digest(tb)))
            try:
                negative=subprocess.run(argv,env=env,capture_output=True,text=True,timeout=60,check=False)
                self.assertNotEqual(0,negative.returncode);self.assertIn(reason,negative.stderr)
            finally:
                with self.engine.begin() as c:
                    c.execute(src.table.update().where(src.table.c.phase=="PENDING").values(**dict(saved_pending)))
                    c.execute(src.table.update().where(src.table.c.phase=="TERMINAL").values(**dict(saved_terminal)))
            self.assertEqual(before,self.source_snapshot())
        child=subprocess.run(argv,env=env,capture_output=True,text=True,timeout=60,check=True)
        result=json.loads(child.stdout.strip().splitlines()[-1])
        self.assertNotEqual(os.getpid(),result["pid"]);self.assertEqual(os.getpid(),result["ppid"])
        self.assertEqual("PROSPECTIVE_RAW_SOURCE_RETAINED_AUDIT_ONLY",result["status"])
        self.assertTrue(result["dedicated_read_only"]);self.assertFalse(result["order_authorized"] or result["stage_authorized"])
        self.assertEqual(before,self.source_snapshot())
        # Raw prospective source resolves the observed missing subset only;
        # no cold selected runtime/owner/admission authority rebuilt here.
        result.pop("pid");result.pop("ppid")
        print("KR_TP1_THIRD_PROSPECTIVE_RAW_CAPTURE",json.dumps(result|dict(fault_rollback_phases=list(PHASES),
            exact_replays_no_new_row=True,no_retrofill=True,original_economics_unchanged=True,
            cold_coherent_raw_scope_and_side_rejected=True,prospective_callback_raw_mutation_denied=True,
            actual_candidate_fake_posts=3,real_orders=0,actual_process_restart_authorized=False),sort_keys=True))
