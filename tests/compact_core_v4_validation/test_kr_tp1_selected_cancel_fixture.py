"""Actual fake selected KR order partial/cancel and full read-only stage proof."""
from datetime import datetime,timedelta
from dataclasses import replace
from decimal import Decimal
from unittest.mock import patch
from zoneinfo import ZoneInfo
import json
import sqlalchemy as sa
from test_kr_tp1_selective_fake_execution_fixture import KRActualSelectiveFake
from kr_tp1_selected_cancel_fixture import (KRFixtureCancellationAudit,FillCapture,ATTEMPT,CLIENT,PARENT,CHILD,
    StageDiagnostic,stage_diagnostic,one)
from tp1_common_orderless_continuation import NativeCancelSourceFixture,ContinuationAudit,ContinuationCustodyAudit,dump,digest,hash_text
from trader.compact_core_v4.cancel_recovery import IsolatedCancelRecovery
from trader.compact_core_v4.kr_tp_stage_ledger import read_stage_ledger
from trader.settlement.schema import applications
from trader.settlement.core import SettlementConflict

class KRSelectedCancelFixture(KRActualSelectiveFake):
    def tearDown(self):
        if hasattr(self,"cancel_audit"):self.cancel_audit.meta.drop_all(self.engine)
        super().tearDown()

    def prepare_candidate(self,partial):
        claim,hp,pos,snapshot=self.setup_selected();e=self.executor
        self.cancel_audit=KRFixtureCancellationAudit(e)
        with e.installed():
            self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",e.reserve(claim,hp,pos,snapshot).status)
            permit=e.preio.arm_selected(ATTEMPT,snapshot);self.assertIsNotNone(permit)
            self.assertEqual("FAKE_ACK_OBSERVED",e.preio.dispatch_selected(permit,self.transport))
            bound=dict(identity=e.identity,symbol=self.symbol,attempt_id=ATTEMPT,client_key=CLIENT)
            ack,book=self.native_candidate_ack_and_book(partial)
            self.assertEqual("ACK_BOUND_NO_DISPATCH",e.receipts.bind_sell_ack(**bound,receipt=ack))
            self.now+=timedelta(seconds=2)
            rr=e.receipts.receive_sell(**bound,broker_order_no=PARENT,book=book)
            self.assertEqual("APPLIED",e.receipts.drain_sell(rr))
            self.assertEqual("APPLIED",e.receipts.drain_sell(rr))
            h=self.custody()
            cap=FillCapture(rr,book,ack,self.now,h["snapshot_id"],h["revision"])
        self.assertEqual((3 if partial else 0,True),(h["holding"],h["uncertain"]))
        self.assertEqual(["a","stop",ATTEMPT],self.transport.requests)
        return cap

    def make_source(self,cap):
        self.now+=timedelta(seconds=3)
        e=self.executor
        parent=cap.book.rows[-1]|{"rmn_qty":"0","cncl_cfrm_qty":"3","cnc_cfrm_qty":"3","cncl_yn":"Y"}
        child=parent|{"odno":CHILD,"orgn_odno":PARENT,"ord_qty":"3","tot_ccld_qty":"0","tot_ccld_amt":"0","avg_prvs":"0",
            "ord_tmd":(self.now-timedelta(seconds=1)).astimezone(ZoneInfo("Asia/Seoul")).strftime("%H%M%S")}
        raw=dict(scope=dict(market="KR",account=e.identity.account_id,epoch=self.scope.epoch,trade_date=self.scope.trading_date.isoformat()),
            query_id="fixture-native-cancel-complete-distinct",complete=True,all_symbols=True,all_sides=True,all_statuses=True,
            all_exchanges=True,fixture_only=True,pages=[dict(page=1,continuation="END",rows=list(cap.book.rows[:2])+[parent,child])])
        t=dump(raw)
        with self.engine.connect() as c:a=one(c,self.g.ack_bindings,attempt_id=ATTEMPT)
        return NativeCancelSourceFixture("KR",e.identity.account_id,self.symbol,self.scope.epoch,e.identity.lifecycle_id,
            e.identity.action_key,ATTEMPT,CLIENT,self.scope.trading_date,"KRX",PARENT,CHILD,5,2,3,0,
            self.now,raw["query_id"],1,t,hash_text(t),a["native_receipt_digest"],cap.receipt,Decimal(52),cap.snapshot,cap.revision)

    def fresh(self,qty):
        # Same actual original native source poll + same fenced custody refresh.
        # Normal roster helper excludes already zero ledger; explicitly exercise
        # original exact account-generation/owner/revision refresh kernel for
        # the complete zero-row fixture instead of assuming absent symbol zero.
        h=self.custody();self.now+=timedelta(seconds=1);native=self.balance(self.scope,qty)
        result=self.rt.poll_balance_source(read_balance=lambda s:native)
        self.assertEqual("BALANCE_SOURCE_VERIFIED",result.status);self.assertIsNotNone(result.source_token)
        e=self.executor
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",self.rt._custody_refresh.refresh(scope=self.scope,
            symbol=self.symbol,writer_term=1,expected_revision=h["revision"],previous_snapshot_id=h["snapshot_id"],
            new_snapshot_id="account-balance-candidate-terminal-"+str(h["revision"]),broker_holding=qty,
            broker_orderable=qty,verified_fresh_custody=True,_balance_fence=(lambda:self.now,native.observed_at,
                "PB1",e.identity.lifecycle_id,result.source_token,native.rows_sha256)))
        return native

    def assert_partial_before_cancel(self,cap):
        with self.engine.connect() as c:
            a=one(c,self.g.actions,action_key=self.executor.identity.action_key);r=one(c,self.g.reservations,attempt_id=ATTEMPT)
            t=one(c,self.g.attempts,attempt_id=ATTEMPT)
        self.assertEqual(("PARTIALLY_SATISFIED",2,3,ATTEMPT),(a["action_state"],a["cumulative_filled_qty"],a["remaining_target_qty"],a["active_attempt_id"]))
        self.assertEqual(("PARTIALLY_FILLED",2,True),(t["attempt_state"],t["cumulative_filled_qty"],t["authoritative"]))
        self.assertEqual((False,2),(r["terminal"],r["filled"]))
        self.assertEqual((3,True,cap.revision),(self.custody()["holding"],self.custody()["uncertain"],self.custody()["revision"]))
        self.assertEqual(0,self.count(self.g.cancel_proofs));self.assertEqual(0,self.count(self.cancel_audit.cancel_source))

    def test_actual_partial_cancel_terminal_source_and_stage_fence(self):
        cap=self.prepare_candidate(True);x=self.cancel_audit;e=self.executor;source=self.make_source(cap)
        self.assertTrue(source.valid())
        with x.installed(),e.installed():
            self.assert_partial_before_cancel(cap)
            # Generic recovery has no selected raw typed source authority.
            with self.engine.connect() as c:a=one(c,self.g.ack_bindings,attempt_id=ATTEMPT)
            proof=x.proof(source,cap,a)
            self.assertEqual("FIXTURE_SELECTED_CANCEL_PROOF_REQUIRED",IsolatedCancelRecovery(self.g).apply(
                identity=e.identity,symbol=self.symbol,attempt_id=ATTEMPT,proof=proof))
            self.assertEqual("FIXTURE_SELECTED_CANCEL_PROOF_REQUIRED",IsolatedCancelRecovery(self.g)._apply(
                identity=e.identity,symbol=self.symbol,attempt_id=ATTEMPT,proof=proof,budget=None))
            def mutated(fn):
                raw=json.loads(source.raw_pages_json);fn(raw);t=dump(raw)
                return replace(source,raw_pages_json=t,raw_pages_digest=hash_text(t))
            cases=[
                mutated(lambda x:x["pages"][0]["rows"][2].update(cnc_cfrm_qty="2")),
                mutated(lambda x:x["pages"][0]["rows"][3].update(orgn_odno="0000000123")),
                mutated(lambda x:x["pages"][0]["rows"][3].update(odno="777")),
                mutated(lambda x:x["pages"][0]["rows"][3].update(pdno="000660")),
                mutated(lambda x:x["pages"][0]["rows"][3].update(tot_ccld_qty="1")),
                mutated(lambda x:x["pages"][0]["rows"][3].update(avg_prvs="1")),
                mutated(lambda x:x["pages"][0]["rows"][3].update(ord_dvsn_cd="00")),
                mutated(lambda x:x["pages"][0]["rows"][3].update(unknown_alias="3")),
                mutated(lambda x:x.update(all_exchanges=False)),
                mutated(lambda x:x["pages"][0].update(continuation="MORE")),
                mutated(lambda x:x["pages"][0]["rows"].append(dict(x["pages"][0]["rows"][-1])))]
            for bad in cases:
                self.assertEqual("FIXTURE_CANCEL_SOURCE_UNPROVEN",x.apply_selected(cap,bad))
                self.assert_partial_before_cancel(cap)
            with self.engine.begin() as c:c.execute(self.g.receipts.update().where(self.g.receipts.c.digest==cap.receipt).values(state="PENDING"))
            self.assertEqual("FIXTURE_CANCEL_SOURCE_UNPROVEN",x.apply_selected(cap,source))
            with self.engine.begin() as c:c.execute(self.g.receipts.update().where(self.g.receipts.c.digest==cap.receipt).values(state="APPLIED"))
            self.assert_partial_before_cancel(cap)
            for phase in ("AFTER_SIDECAR","BEFORE_ORIGINAL_COMMIT"):
                seen=[]
                def fault(p):
                    seen.append(p)
                    if p==phase:raise RuntimeError("fixture native cancel rollback "+phase)
                with self.assertRaisesRegex(RuntimeError,"fixture native cancel rollback "+phase):x.apply_selected(cap,source,fault=fault)
                self.assertIn(phase,seen);self.assert_partial_before_cancel(cap)
            self.assertEqual("CANCEL_PROVEN_RESERVATION_TERMINAL_REFRESH_REQUIRED",x.apply_selected(cap,source))
            self.assertEqual(1,self.count(self.g.cancel_proofs));self.assertEqual(1,self.count(x.cancel_source))
            h=self.custody();self.assertEqual((3,True,cap.revision+1),(h["holding"],h["uncertain"],h["revision"]))
            # Once terminal, opaque old reapply and old receipt path are
            # fenced; no new economic or candidate retry action.
            self.assertEqual("FIXTURE_CANCEL_SOURCE_UNPROVEN",x.apply_selected(cap,source))
            with self.assertRaises(SettlementConflict):e.receipts.drain_sell(cap.receipt)
            self.assertEqual("FIXTURE_KR_TERMINAL_UNPROVEN",x.audit(cap,source,balance=self.balance(self.scope,3))[0].status)
            native=self.fresh(3)
            audit,stage=x.audit(cap,source,balance=native)
            self.assertEqual(("REMAINDER_AUDIT_ONLY",2,3,3,False,False),
                (audit.status,audit.confirmed_stage_fill,audit.remaining_target,audit.diagnostic_qty,audit.order_authorized,audit.stage_completed))
            self.assertEqual(StageDiagnostic("TP1_INCOMPLETE_NO_DOWNSTREAM"),stage)
            with self.engine.begin() as c:
                side=one(c,x.cancel_source,attempt_id=ATTEMPT)
                body=json.loads(side["body"]);body["source"]["query_id"]="coherent-rehash-but-wrong"
                c.execute(x.cancel_source.update().values(body=dump(body),digest=digest(body)))
            self.assertEqual("FIXTURE_KR_TERMINAL_UNPROVEN",x.audit(cap,source,balance=native)[0].status)
            with self.engine.begin() as c:c.execute(x.cancel_source.update().values(body=side["body"],digest=side["digest"]))
            self.assertEqual(audit,x.audit(cap,source,balance=native)[0])
            # A fresh failed source invalidates even the retained local clock.
            self.now+=timedelta(seconds=1)
            self.assertEqual("BALANCE_SOURCE_UNVERIFIED",self.rt.poll_balance_source(read_balance=lambda s:None).status)
            self.assertEqual("FIXTURE_KR_TERMINAL_UNPROVEN",x.audit(cap,source,balance=native)[0].status)
        self.assertEqual(3,self.count(self.g.attempts));self.assertEqual(["a","stop",ATTEMPT],self.transport.requests)
        with self.engine.connect() as c:
            self.assertEqual([("BUY",10,Decimal(250)),("SELL",2,Decimal(52)),("SELL",5,Decimal(120))],
                sorted(c.execute(sa.select(applications.c.side,applications.c.applied_qty,applications.c.applied_notional)).all()))
        print("KR_SELECTED_CANCEL_FIXTURE",json.dumps(dict(first_target=5,filled=2,cancelled=3,remaining_target=3,diagnostic_qty=3,
            candidate_fake_posts=1,raw_source_negatives=len(cases),rollback_boundaries=2,actual_real_orders=0,
            stage_complete=False,order_authorized=False,fixture_native_source=False),sort_keys=True))

    def test_actual_full_closed_no_phantom_and_keep25_diagnostic_only(self):
        cap=self.prepare_candidate(False);x=self.cancel_audit;e=self.executor
        native=self.fresh(0)
        audit,stage=x.audit(cap,balance=native)
        self.assertEqual(("TARGET_ECONOMICS_REACHED_AUDIT_ONLY",5,0,False,False),
            (audit.status,audit.confirmed_stage_fill,audit.remaining_target,audit.order_authorized,audit.stage_completed))
        self.assertEqual(StageDiagnostic("FULL_CLOSED_NO_DOWNSTREAM"),stage)
        with self.engine.connect() as c:
            _,_,_,_,_,_,_,root=x.econ(c,cap)
            ledger=read_stage_ledger(c,self.g,scope=self.scope,symbol=self.symbol,cycle=e.identity.lifecycle_id,
                native_lifecycle=self.fixture_native_lifecycle,portfolio_epoch="portfolio-A",contract_sha=self.base["sha256"],
                outcomes=self.rt._sell.outcomes,events=self.rt._inbox.events,include_runner=True)
        self.assertEqual("KR_NATIVE_STAGE_ORIGINAL_PROPOSAL_UNPROVEN",ledger.status)
        self.assertEqual({},ledger.states);self.assertEqual((),ledger.eligible_runner_stages)
        h=self.custody();bp=h["account_source_proof"]
        current=ContinuationCustodyAudit("KR",e.identity.account_id,self.scope.epoch,e.identity.lifecycle_id,self.symbol,
            h["snapshot_id"],h["revision"],0,0,native.observed_at,self.now,timedelta(seconds=30),False,False,True,0,bp["source_digest"])
        for bad in (replace(current,holding=1,orderable=1),replace(current,orderable=1),
                replace(current,now=current.observed_at+timedelta(seconds=31)),
                replace(current,now=current.observed_at-timedelta(seconds=1)),
                replace(current,unreflected_local_reserved=1),replace(current,source_digest="invalid"),
                replace(current,unresolved=True)):
            self.assertEqual("STAGE_PROOF_UNPROVEN",stage_diagnostic(root,audit,bad).status)
        for bad in (replace(audit,diagnostic_qty=1),replace(audit,terminal_chain_digest=None),
                replace(audit,remaining_target=1),replace(audit,stage_completed=True)):
            self.assertEqual("STAGE_PROOF_UNPROVEN",stage_diagnostic(root,bad,current).status)
        # Isolated read-only decision table for KEEP25. This deliberately does
        # not claim a genuine actual candidate KEEP25 fill or a TP2 proof.
        b=json.loads(root.target_body);b.update(classification="KEEP25",target_qty=1)
        body=dump(b);keep=replace(root,target_body=body,target_digest=hash_text(body),target_qty=1)
        synthetic=ContinuationAudit("TARGET_ECONOMICS_REACHED_AUDIT_ONLY",1,0,0,Decimal(26),"1"*64)
        self.assertTrue(keep.valid())
        keep_custody=replace(current,holding=4,orderable=4)
        self.assertEqual(StageDiagnostic("KEEP25_NEXT_LEGACY_STAGE_DIAGNOSTIC_ONLY","TP2"),stage_diagnostic(keep,synthetic,keep_custody))
        self.assertEqual("STAGE_PROOF_UNPROVEN",stage_diagnostic(keep,synthetic,current).status)
        self.assertEqual(3,self.count(self.g.attempts));self.assertEqual(["a","stop",ATTEMPT],self.transport.requests)
        print("KR_SELECTED_FULL_STAGE_FIXTURE",json.dumps(dict(actual_full_target=5,holding=0,no_downstream=True,
            legacy_V2_stage_denied=True,KEEP25_synthetic_diagnostic_only=True,actual_real_orders=0),sort_keys=True))
