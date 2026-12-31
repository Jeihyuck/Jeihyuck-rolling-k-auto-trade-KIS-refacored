"""Exact source supplement using already owned boundary observations."""
from test_original_ack_supplement_baseline import ExactOriginalAckSupplementBaseline
from dataclasses import replace
from decimal import Decimal
from time import perf_counter
from statistics import mean,median
from math import ceil
from datetime import timedelta
import sqlalchemy as sa
from trader.compact_core_v4.boundary_recovery import IsolatedBoundaryRecovery
from trader.compact_core_v4.recovery_scheduler import IsolatedRecoveryScheduler
from trader.compact_core_v4.recovery_budget import BoundaryRecoveryBudget
from trader.compact_core_v4.recovery_cadence import IsolatedRecoveryCadence
from trader.compact_core_v4.recovery_sources import CustodyRow,order_rows_digest,balance_rows_digest

class OriginalAckSupplementCandidate(ExactOriginalAckSupplementBaseline):
    def collect(self,*,capture=True,read_original=None,read_balance=None,source_budget=None):
        self.source_calls.clear()
        worker=IsolatedBoundaryRecovery(self.g,read_original=read_original or self.original,read_balance=read_balance or self.balance,
            now=lambda:self.review_clock,capture_original_ack_supplements=capture)
        result=IsolatedRecoveryScheduler(self.g).run(scope=self.current_scope,owner_generation="boundary-owned",
            worker=worker,budget=source_budget or BoundaryRecoveryBudget.start("AM_START"),
            completion_budget=lambda:BoundaryRecoveryBudget.start("AM_START"))
        self.assertEqual("RECOVERY_BATCH_RECORDED",result.finalization)
        if capture:
            self.assertEqual(1,len(result.original_ack_supplements))
            supplement=result.original_ack_supplements[0]
            self.assertFalse(supplement.settlement_authorized or supplement.retry_authorized)
            self.assertEqual("UNVERIFIED_ACCOUNT_WIDE_OPEN_BOOK",supplement.current_active_order_status)
            return result,supplement
        self.assertEqual((),result.original_ack_supplements)
        return result,None

    def check_success(self,n):
        self.setup_lineage(n);before=self.snap()
        res,s=self.collect()
        self.assertEqual(("ORIGINAL_TERMINAL_ECONOMICS_UNPROVEN",),res.outcomes)
        self.assertEqual("READONLY_ORIGINAL_AND_QUANTITY_OBSERVATIONS_SCOPE_MATCHED",s.status)
        self.assertEqual(("NATIVE_ORIGINAL_BUY_VERIFIED","CURRENT_CUSTODY_MATCHES_LOCAL_QUANTITY","ORIGINAL_DAY_SELL_OPEN_OBSERVED"),
            (s.original_buy,s.current_custody,s.original_sell))
        self.assertEqual((2,2,0,0,True),(s.native_buy_qty,s.observed_holding,s.observed_orderable,s.original_sell_filled,s.local_state_rechecked))
        self.assertEqual((order_rows_digest(self.book_rows),order_rows_digest(self.book_rows),balance_rows_digest(self.balance_rows)),
            (s.original_book_digest,s.original_buy_book_digest,s.current_custody_digest))
        self.assertEqual(self.review_clock.isoformat(),s.last_confirmed_at)
        self.assertEqual(["BALANCE","BOOK"],[x[0] for x in self.source_calls])
        self.assertEqual(before,self.snap())
        print("V4_ORIGINAL_ACK_SUPPLEMENT_FIXED",dict(holdings=n,native_buy=s.native_buy_qty,custody=s.observed_holding,
            orderable=s.observed_orderable,local_rechecked=s.local_state_rechecked,boundary_GETs=2,additional_orders=0,economic_writes=0))

    def test_fixed5(self):self.check_success(5)
    def test_fixed10(self):self.check_success(10)
    def test_fixed15(self):self.check_success(15)

    def test_native_original_buy_economic_and_sell_conflicts(self):
        self.setup_lineage(5);before=self.snap()
        buy,sell=self.book_rows
        for change in (replace(buy,notional=buy.notional+1),replace(buy,order_no="91"),
                       replace(buy,filled=1,open_qty=1,notional=buy.notional/2)):
            self.book_rows=(change,sell)
            res,s=self.collect()
            self.assertEqual(("ORIGINAL_TERMINAL_ECONOMICS_UNPROVEN",),res.outcomes)
            self.assertEqual("READONLY_EVIDENCE_INCOMPLETE",s.status)
            self.assertEqual("NATIVE_ORIGINAL_BUY_UNPROVEN",s.original_buy)
            self.assertEqual("CURRENT_CUSTODY_MATCHES_LOCAL_QUANTITY",s.current_custody)
        self.book_rows=buy,replace(sell,filled=1,open_qty=1,notional=Decimal(93))
        _,s=self.collect()
        self.assertEqual(("READONLY_EVIDENCE_INCOMPLETE","NATIVE_ORIGINAL_BUY_VERIFIED",1),
            (s.status,s.original_buy,s.original_sell_filled))
        self.assertEqual(before,self.snap())
        print("V4_ORIGINAL_ACK_SUPPLEMENT_SOURCE_NEGATIVE",dict(native_buy_negatives=3,unreflected_native_sell_fill=1,writes=0))

    def test_current_balance_missing_mismatch_and_incomplete(self):
        self.setup_lineage(5);before=self.snap()
        original=self.balance_rows
        for variant in (original[:-1],original[:-1]+(CustodyRow(self.symbol,1,0),)):
            self.balance_rows=variant
            res,s=self.collect()
            self.assertEqual(("BROKER_LEDGER_HOLDING_UNPROVEN",),res.outcomes)
            self.assertEqual("READONLY_EVIDENCE_INCOMPLETE",s.status)
            self.assertEqual(["BALANCE"],[x[0] for x in self.source_calls])
        self.balance_rows=original
        res,s=self.collect(read_balance=lambda **kw:replace(self.balance(**kw),complete=False))
        self.assertEqual(("BALANCE_SOURCE_UNPROVEN",),res.outcomes)
        self.assertEqual("READONLY_EVIDENCE_INCOMPLETE",s.status)
        self.assertEqual(before,self.snap())
        print("V4_ORIGINAL_ACK_SUPPLEMENT_CUSTODY_NEGATIVE",dict(cases=3,extra_GETs=0,writes=0))

    def test_local_ack_economics_and_clock_change_during_owned_read(self):
        self.setup_lineage(5);before=self.snap()
        with self.engine.connect() as c:
            ack=c.execute(sa.select(self.g.ack_bindings).where(self.g.ack_bindings.c.attempt_id=="a")).mappings().one()
            app=c.execute(sa.select(__import__("trader.settlement.schema",fromlist=["applications"]).applications)).mappings().one()
        from trader.settlement.schema import applications
        def read(**kw):
            value=self.original(**kw)
            with self.engine.begin() as c:c.execute(self.g.ack_bindings.update().where(self.g.ack_bindings.c.attempt_id=="a").values(proof_digest="changed-local-proof"))
            return value
        _,s=self.collect(read_original=read)
        self.assertEqual(("READONLY_LOCAL_STATE_CHANGED",False),(s.status,s.local_state_rechecked))
        with self.engine.begin() as c:c.execute(self.g.ack_bindings.update().where(self.g.ack_bindings.c.attempt_id=="a").values(proof_digest=ack["proof_digest"]))
        def econ(**kw):
            value=self.original(**kw)
            with self.engine.begin() as c:c.execute(applications.update().values(applied_notional=app["applied_notional"]+1))
            return value
        _,s=self.collect(read_original=econ)
        self.assertEqual(("READONLY_LOCAL_STATE_CHANGED",False),(s.status,s.local_state_rechecked))
        with self.engine.begin() as c:c.execute(applications.update().values(applied_notional=app["applied_notional"]))
        def clock(**kw):
            value=self.original(**kw);self.review_clock+=timedelta(days=1);return value
        _,s=self.collect(read_original=clock)
        self.assertEqual(("READONLY_EVIDENCE_INCOMPLETE",False),(s.status,s.local_state_rechecked))
        self.assertEqual(before,self.snap())
        print("V4_ORIGINAL_ACK_SUPPLEMENT_LOCAL_NEGATIVE",dict(ack_changed=True,economics_changed=True,wall_rollover=True,additional_orders=0))

    def test_preexisting_ambiguous_original_buy_lineage(self):
        self.setup_lineage(5)
        with self.engine.begin() as c:
            c.execute(self.g.attempts.update().where(self.g.attempts.c.attempt_id=="a").values(authoritative=False))
        before=self.snap()
        res,s=self.collect()
        self.assertEqual(("ORIGINAL_TERMINAL_ECONOMICS_UNPROVEN",),res.outcomes)
        self.assertEqual("READONLY_LOCAL_ORIGINAL_UNPROVEN",s.status)
        self.assertEqual(before,self.snap())
        self.assertEqual(["BALANCE","BOOK"],[x[0] for x in self.source_calls])

    def test_existing_owner_excludes_second_boundary_and_process_opt_in_denied(self):
        self.setup_lineage(5);before=self.snap()
        rival=[]
        def balance_read(**kw):
            def deny(**k):rival.append(k);self.fail("overlapping boundary source")
            worker=IsolatedBoundaryRecovery(self.g,read_original=deny,read_balance=deny,now=lambda:self.review_clock,
                capture_original_ack_supplements=True)
            rec=IsolatedRecoveryScheduler(self.g).run(scope=self.current_scope,owner_generation="competitor",
                worker=worker,budget=BoundaryRecoveryBudget.start("AM_START"),completion_budget=lambda:BoundaryRecoveryBudget.start("AM_START"))
            self.assertEqual("RECOVERY_BATCH_ACTIVE",rec.selection)
            return self.balance(**kw)
        _,s=self.collect(read_balance=balance_read)
        self.assertEqual("READONLY_ORIGINAL_AND_QUANTITY_OBSERVATIONS_SCOPE_MATCHED",s.status)
        self.assertEqual([],rival)
        worker=IsolatedBoundaryRecovery(self.g,read_original=self.original,read_balance=self.balance,now=lambda:self.review_clock,
            capture_original_ack_supplements=True)
        with self.assertRaises(ValueError):
            IsolatedRecoveryCadence(receipt_runtime=self.runtime.receipts,boundary_worker=worker,owner_generation="proc",
                phase="AM_START",current_interval=1,audit_interval=1,boundary_interval=1,supervise_boundary_process=True)
        self.assertEqual(before,self.snap())
        print("V4_ORIGINAL_ACK_SUPPLEMENT_OWNED",dict(competing_GETs=0,ordinary_source_GETs=2,process_opt_in_denied=True,
            additional_orders=0))

    def paired_existing_owned_boundary_cost(self,n):
        self.setup_lineage(n);before=self.snap()
        n_holdings=n
        costs=[[],[]]
        for n in range(11):
            for new in ((False,True) if n%2==0 else (True,False)):
                at=perf_counter()
                r,s=self.collect(capture=new)
                elapsed=(perf_counter()-at)*1000
                self.assertEqual(("ORIGINAL_TERMINAL_ECONOMICS_UNPROVEN",),r.outcomes)
                self.assertEqual(["BALANCE","BOOK"],[x[0] for x in self.source_calls])
                if new:self.assertEqual("READONLY_ORIGINAL_AND_QUANTITY_OBSERVATIONS_SCOPE_MATCHED",s.status)
                if n:costs[int(new)].append(elapsed)
        self.assertEqual(before,self.snap())
        stats=lambda xs:dict(mean=mean(xs),p50=median(xs),p95=sorted(xs)[ceil(.95*len(xs))-1],max=max(xs))
        print("V4_ORIGINAL_ACK_SUPPLEMENT_COST",dict(pairs=10,holdings=n_holdings,source_GETs_both=2,
            old=stats(costs[0]),new=stats(costs[1]),economic_writes=0))

    def test_paired_existing_owned_boundary_cost5(self):self.paired_existing_owned_boundary_cost(5)
    def test_paired_existing_owned_boundary_cost10(self):self.paired_existing_owned_boundary_cost(10)
    def test_paired_existing_owned_boundary_cost15(self):self.paired_existing_owned_boundary_cost(15)

    def test_linked_contradictory_markers_and_wrong_physical_receipt_before_after(self):
        self.setup_lineage(5)
        from unittest.mock import patch
        from trader.compact_core_v4 import original_ack_supplement as current
        from trader.compact_core_v4._ack_supp_prior import BoundaryOriginalAckCapture as previous
        g=self.g
        with self.engine.connect() as c:
            prior_receipt=dict(c.execute(sa.select(g.receipts).where(g.receipts.c.attempt_id=="a").limit(1)).mappings().one())
            sr=dict(c.execute(sa.select(g.reservations).where(g.reservations.c.attempt_id=="sell")).mappings().one())
        no_send=dict(attempt_id="sell",market="US",account=self.account,symbol=self.symbol,
            epoch=self.us.epoch,lifecycle=self.sell_identity.lifecycle_id,action_key=self.sell_identity.action_key,
            client_key=sr["client_key"],trade_date=self.original_day,writer_term=1,requested=2,
            reason="contradictory-local-no-send",broker_submit=False,order_http_attempted=False)
        cancel=dict(attempt_id="sell",market="US",account=self.account,trade_date=self.original_day,
            exchange="NASD",cancel_order_no="cancel-orphan",proof_digest="a"*64,filled=0,cancelled=2)
        wrong_receipt={**prior_receipt,"digest":"f"*64,"symbol":"OTHER","state":"APPLIED"}
        wrong_body={**prior_receipt,"digest":"e"*64,"symbol":"OTHER","attempt_id":"foreign-id","state":"APPLIED"}
        for table,values,key in ((g.local_no_send,no_send,"attempt_id"),(g.cancel_proofs,cancel,"attempt_id"),
                (g.receipts,wrong_receipt,"digest"),(g.receipts,wrong_body,"digest")):
            with self.engine.begin() as c:c.execute(table.insert().values(**values))
            before=self.snap()
            with patch.object(current,"BoundaryOriginalAckCapture",previous):
                _,old=self.collect()
                self.assertEqual("READONLY_ORIGINAL_AND_QUANTITY_OBSERVATIONS_SCOPE_MATCHED",old.status)
            _,new=self.collect()
            self.assertEqual(("READONLY_LOCAL_ORIGINAL_UNPROVEN",False),(new.status,new.local_state_rechecked))
            self.assertEqual(before,self.snap())
            with self.engine.connect() as c:self.assertEqual(1,c.execute(sa.select(sa.func.count()).select_from(table).where(table.c[key]==values[key])).scalar_one())
            with self.engine.begin() as c:c.execute(table.delete().where(table.c[key]==values[key]))
        _,restored=self.collect()
        self.assertEqual("READONLY_ORIGINAL_AND_QUANTITY_OBSERVATIONS_SCOPE_MATCHED",restored.status)
        print("V4_ORIGINAL_ACK_SUPPLEMENT_LINKED_NEGATIVES",dict(old_false_matched=4,new_unproven=4,retained_rows=4,restored=True,
            additional_orders=0,economic_writes=0))

    def verify_low_remaining_budget_cancel(self,new):
        from time import monotonic
        self.setup_lineage(5)
        buy,sell=self.book_rows
        self.book_rows=buy,replace(sell,open_qty=0,cancelled=2,cancel_order_no="native-cancel-93")
        r,s=self.collect(capture=new,source_budget=BoundaryRecoveryBudget(monotonic()+.9))
        self.assertEqual(("CANCEL_PROVEN_RESERVATION_TERMINAL_REFRESH_REQUIRED",),r.outcomes)
        if new:self.assertEqual(("READONLY_EVIDENCE_INCOMPLETE",False),(s.status,s.local_state_rechecked))
        self.assertEqual(["BALANCE","BOOK"],[x[0] for x in self.source_calls])
        with self.engine.connect() as c:
            self.assertEqual((True,0),tuple(c.execute(sa.select(self.g.reservations.c.terminal,self.g.reservations.c.filled)
                .where(self.g.reservations.c.attempt_id=="sell")).one()))
        self.assertEqual(1,self.count(self.g.cancel_proofs))
        print("V4_ORIGINAL_ACK_SUPPLEMENT_LOW_BUDGET",dict(capture=new,cancel=True,diagnostics_skipped=new,source_GETs=2))
    def test_low_remaining_budget_existing_cancel_baseline(self):
        self.verify_low_remaining_budget_cancel(False)
    def test_low_remaining_budget_skips_optional_report_preserves_real_existing_cancel(self):
        self.verify_low_remaining_budget_cancel(True)
