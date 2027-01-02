"""Actual selected healthy-breakout KEEP25 fake first native TP1 and prefix.
Whole-book absence and prior high are deterministic fixture sources only.
No actual legacy TP2/TP3/Runner execution in this artifact.
"""
from dataclasses import replace
from datetime import datetime,timedelta
from decimal import Decimal
from unittest.mock import patch
from zoneinfo import ZoneInfo
import json
import sqlalchemy as sa
from test_kr_tp1_selected_cancel_fixture import KRSelectedCancelFixture
from kr_tp1_first_stage_reader_fixture import read_historical_first_prefix
from kr_tp1_keep25_fixture import KRKeepTargetRegistry,KRKeep25FakeFixture,KRKeep25PrefixAudit,TypedFirstPrefix,REASON,PREFIX_KIND
from kr_tp1_selected_cancel_fixture import FillCapture,ATTEMPT,CLIENT,PARENT,one
from kr_tp1_selective_fake_execution_fixture import ROOT,KIND,need
from kr_tp1_prior_stop_fixture_proof import _book_rows,_book_witness,_buy_row,dg,read_same_day_history_fixture
from tp1_common_target_fixture_registry import FixtureDecision,dump,digest
from kr_tp1_candidate_bridge import kr_target_review_binding
from trader.compact_core_v4.kr_selective_tp1_review import KRPreTP1StopHistory
from trader.compact_core_v4.kr_ack_evidence import RetainedKRAck
from trader.compact_core_v4.kr_sell_native_amount import NativeKRSellBook,raw_rows_digest
from trader.compact_core_v4.kr_tp_stage_ledger import read_stage_ledger,stage_identity
from trader.compact_core_v4.decision_payload import decode,event_identity
from trader.execution_state import SemanticActionIdentity
from trader.settlement.schema import applications,evidence
from trader.settlement.core import SettlementConflict

class KRKeep25Fixture(KRSelectedCancelFixture):
    def _daily(self,item,buy):
        # Synthetic completed prior high; current bid27 strictly exceeds26.
        # No real official price/calendar source inferred.
        return replace(super()._daily(item,buy),high=Decimal(26))

    def keep_decision(self,item,buy,holding,orderable,history,book,cutoff):
        daily=self._daily(item,buy);review=self._pure(item,buy,history,holding,orderable,daily)
        witness=dict(fixture_only=True,current_complete_book=_book_witness(book),current_observed_at=cutoff.isoformat(),
            original_buy_receipt=buy.receipt_digest,original_stop_delta=None)
        need(cutoff==item.event.observed_at and history.original_history_digest==dg(witness)
            and history.classify(scope=item.event.scope,cycle=buy.context.identity.lifecycle_id,symbol=self.symbol,
                buy_date=buy.context.identity.trade_date,buy_event_at=buy.context.decision_at,decision_at=cutoff)[0]=="NO"
            and not review.order_authorized and review.target_qty>0)
        body=dict(market_target=json.loads(review.target_payload_json),market_target_sha=review.target_digest,
            prior_stop_delta=None,prior_stop_delta_sha=None,absence_source=witness,absence_source_digest=dg(witness),
            synthetic_prior_high=dict(date=daily.prior_trade_date.isoformat(),close=daily.completed_session_close_at.isoformat(),
               observed=daily.observed_at.isoformat(),high=str(daily.high),source=daily.source,complete=daily.complete,
               original_bar_digest=daily.original_bar_digest,calendar_digest=daily.calendar_digest,price_basis_digest=daily.price_basis_digest),
            fixture_only=True,independently_authenticated=False)
        return review,FixtureDecision(buy.candidate_sha,review.target_qty,item.quote.bid,"bid",review.classification,review.reason,dump(body),digest(body))

    def history_saved(self,body,item,buy):
        ev=self._parse(body);w=ev["absence_source"];scope=item.event.scope;cutoff=item.event.observed_at
        book=self._book(w["current_complete_book"],scope,buy.context.identity.account_id)
        need(w==dict(fixture_only=True,current_complete_book=_book_witness(book),current_observed_at=cutoff.isoformat(),
            original_buy_receipt=buy.receipt_digest,original_stop_delta=None)
            and ev["prior_stop_delta"] is None and ev["prior_stop_delta_sha"] is None
            and ev["absence_source_digest"]==dg(w) and buy.context.decision_at<cutoff
            and len(_book_rows(book,scope=scope,account=buy.context.identity.account_id,symbol=self.symbol))==1)
        h=KRPreTP1StopHistory(scope,self.symbol,buy.context.identity.lifecycle_id,cutoff,True,dg(w),True,())
        return h,book,cutoff

    def verify_saved_absence(self,c,buy,b):
        ev=one(c,self.rt._inbox.events,identity=b["event_id"])
        need(ev is not None and ev["digest"]==b["event_digest"])
        item=decode(ev["payload"],ev["digest"]);need(event_identity(item)==b["event_id"])
        h,book,cutoff=self.history_saved(b,item,buy)
        rows=_book_rows(book,scope=item.event.scope,account=buy.context.identity.account_id,symbol=self.symbol)
        oid=_buy_row(c,self.rt,buy,rows);need(set(rows)=={oid})
        need(self.verify_keep_historical(b,original_item=item,enrollment=buy))

    def verify_keep_current_source(self,c,buy,claim,hp,decision,*,initial=True):
        item,proof,book,cutoff=self._keep_capture
        need(item==claim.item and hp==proof and cutoff==item.event.observed_at)
        h,stop=read_same_day_history_fixture(c,runtime=self.rt,buy=buy,scope=claim.scope,symbol=self.symbol,
            decision_at=item.event.observed_at,current_book=book,current_book_observed_at=cutoff)
        need(stop is None)
        rr,expected=self.keep_decision(item,buy,hp.proven[0].quantity,hp.proven[0].orderable,h,book,cutoff)
        need(decision==expected and (not initial or (rr.classification=="KEEP25" and rr.reason==REASON and rr.target_qty==2)))

    def verify_keep_current(self,decision,*,claim,holdings,enrollment):
        try:
            item,hp,book,cutoff=self._keep_capture
            need(item==claim.item and hp==holdings and self.rt._native_quote_fence.current(item.event)
                and self.ws_gate.is_event_current(self.ws_owner,item.event))
            q=self.ws_gate.read(claim.scope,self.symbol,now=self.now,max_source_age=timedelta(seconds=5),
                max_observed_age=timedelta(seconds=5),require_two_sided=True,require_exchange_clock=True)
            need(q==item.quote and cutoff==item.event.observed_at)
            witness=dict(fixture_only=True,current_complete_book=_book_witness(book),current_observed_at=cutoff.isoformat(),
                original_buy_receipt=enrollment.receipt_digest,original_stop_delta=None)
            need(len(_book_rows(book,scope=claim.scope,account=enrollment.context.identity.account_id,symbol=self.symbol))==1)
            h=KRPreTP1StopHistory(claim.scope,self.symbol,enrollment.context.identity.lifecycle_id,cutoff,True,dg(witness),True,())
            review,expected=self.keep_decision(item,enrollment,hp.proven[0].quantity,hp.proven[0].orderable,h,book,cutoff)
            return decision==expected and kr_target_review_binding(review,enrolled=json.loads(enrollment.binding_json),current_claim=claim) is not None
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):return False

    def verify_keep_historical(self,b,*,original_item,enrollment):
        try:
            h,book,cutoff=self.history_saved(b,original_item,enrollment)
            review,d=self.keep_decision(original_item,enrollment,b["holding"],b["orderable"],h,book,cutoff)
            return (review.classification=="KEEP25" and b["classification"]==d.classification and b["reason"]==d.reason
                and b["target_qty"]==d.target_qty and b["contract_sha"]==d.contract_sha
                and Decimal(b["decision_price"])==d.decision_price and b["price_field"]==d.price_field
                and b["classifier_evidence"]==d.classifier_evidence and b["classifier_digest"]==d.classifier_digest)
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):return False

    def setup_keep(self):
        self.buy_terminal()
        claim,hp,snapshot=self.current_price(27,28,12346,10)
        self.assertTrue(self.ws_gate.is_event_current(self.ws_owner,claim.item.event))
        self.rt._native_quote_fence.bind(self.ws_gate,self.ws_owner)
        self.assertTrue(self.rt._native_quote_fence.current(claim.item.event))
        history,stop=self.cutoff_history(self.buy_native_book)
        self.assertIsNone(stop);self.assertEqual("NO",self.state(history))
        book,cutoff,_=self.last_book_capture
        self._keep_capture=(claim.item,hp,book,cutoff);self.first_keep_book=book
        review,decision=self.keep_decision(claim.item,self.original_buy,10,10,history,book,cutoff)
        self.assertEqual(("KEEP25",REASON,2,2),(review.classification,review.reason,review.target_qty,review.legacy_decision.target_qty))
        self.registry=KRKeepTargetRegistry(self);self.registry.create_target_only()
        # Original complete-at-cutoff source and actual BUY inventory required.
        # Stale, incomplete and extra native child rows cannot be no-stop.
        extra=book.rows+(book.rows[0]|{"odno":"0000000321","sll_buy_dvsn_cd":"01"},)
        for bad,at in ((replace(book,complete=False),cutoff),(book,cutoff-timedelta(seconds=1)),
                (replace(book,rows=extra,rows_sha256=raw_rows_digest(extra)),cutoff)):
            self._keep_capture=(claim.item,hp,bad,at)
            self.assertEqual("FIXTURE_ENROLLMENT_UNPROVEN",self._freeze(claim,hp,decision).status)
            self.assertEqual(0,self.count(self.registry.targets))
        self._keep_capture=(claim.item,hp,book,cutoff)
        # Extra unmatched global raw journal denied even though old scoped
        # current no-stop source/typed BUY independently still look valid.
        with self.engine.begin() as c:c.execute(self.g.dispatch_journal.insert().values(attempt_id="keep-orphan-journal",
            token_digest="f"*64,action_key="e"*64,writer_term=1,snapshot_id="unmatched",status="POSSIBLE_SEND",kr_native_intent=None))
        self.assertEqual("FIXTURE_ENROLLMENT_UNPROVEN",self._freeze(claim,hp,decision).status)
        with self.engine.begin() as c:c.execute(self.g.dispatch_journal.delete().where(self.g.dispatch_journal.c.attempt_id=="keep-orphan-journal"))
        with self.engine.begin() as c:
            er=c.execute(sa.select(evidence).where(evidence.c.confirmed_cumulative_qty==4)).mappings().one()
            c.execute(evidence.update().where(evidence.c.evidence_id==er["evidence_id"]).values(execution_price=Decimal(26)))
        self.assertEqual("FIXTURE_ENROLLMENT_UNPROVEN",self._freeze(claim,hp,decision).status)
        with self.engine.begin() as c:c.execute(evidence.update().where(evidence.c.evidence_id==er["evidence_id"]).values(execution_price=er["execution_price"]))
        # Raw specialized or refresh orphan roots and unrelated fixture
        # enrollment/target rows cannot be hidden by selected-symbol filters.
        for table,values in (
            (self.g.us_runner_proofs,dict(attempt_id="keep-orphan-runner",account=self.account,cycle="other",stage="RUNNER_FINAL",payload={},proof_digest="e"*64)),
            (self.g.tqqq_cancel_proofs,dict(attempt_id="keep-orphan-special-cancel",digest="e"*64,body={})),
            (self.rt._cash_gate.cash_refreshes,dict(attempt_id="keep-orphan-cash",market="KR",account=self.account,
                snapshot_id="orphan-cash-new",previous_snapshot_id="orphan-cash-old",proof_digest="e"*64)),
            (self.probe.table,dict(market="KR",account=self.account,owner="PB1",cycle="other",attempt_id="keep-orphan-enroll",
                contract_sha="e"*64,body="{}",digest="e"*64)),
            (self.registry.targets,dict(market="KR",account=self.account,owner="PB1",cycle="other",stage="TP1",symbol=self.symbol,
                contract_sha="e"*64,body="{}",digest="e"*64))):
            with self.engine.begin() as c:c.execute(table.insert().values(**values))
            self.assertEqual("FIXTURE_ENROLLMENT_UNPROVEN",self._freeze(claim,hp,decision).status)
            filtercol="attempt_id" if "attempt_id" in values else "cycle"
            with self.engine.begin() as c:c.execute(table.delete().where(table.c[filtercol]==values[filtercol]))
        self.first_target=self._freeze(claim,hp,decision)
        self.assertEqual("FIRST_TARGET_FROZEN_AUDIT_ONLY",self.first_target.status)
        self.assertFalse(self.first_target.order_authorized)
        self.assertEqual(1,self.count(self.registry.targets));self.assertEqual(1,self.count(self.g.actions))
        return claim,hp,snapshot

    def make_keep_ack_book(self):
        with self.engine.connect() as c:j=one(c,self.g.dispatch_journal,attempt_id=ATTEMPT)
        submitted=datetime.fromisoformat(j["kr_native_intent"]["submitted_at"])
        ack=RetainedKRAck("ORIGINAL_SUBMIT_RECEIPT",True,j["kr_native_intent"],j["token_digest"],
            submitted+timedelta(milliseconds=500),{"rt_cd":"0","output":{"ODNO":"777"}})
        row=dict(pdno=self.symbol,ord_dt=self.scope.trading_date.strftime("%Y%m%d"),sll_buy_dvsn_cd="01",ord_dvsn_cd="01",
            ord_qty="2",tot_ccld_qty="2",tot_ccld_amt="54",avg_prvs="27",odno=PARENT,
            ord_tmd=submitted.astimezone(ZoneInfo("Asia/Seoul")).strftime("%H%M%S"),market="J",
            rmn_qty="0",cncl_cfrm_qty="0",rjct_qty="0")
        rows=self.first_keep_book.rows+(row,)
        book=NativeKRSellBook(self.account,self.scope.epoch,self.scope.trading_date,"kis_authenticated_order_book",
            True,True,"fixture-healthy-breakout-tp1-fill",1,rows,raw_rows_digest(rows))
        return ack,book

    def test_actual_keep25_native_first_fill_and_typed_prefix_read_only(self):
        claim,hp,snapshot=self.setup_keep();self.executor=KRKeep25FakeFixture(self);e=self.executor
        self.cancel_audit=KRKeep25PrefixAudit(e);x=self.cancel_audit;pos=self.position(10)
        with e.installed():
            legacy,guard=e.legacy_proposal(claim,hp,pos,"candidate-native-tp1")
            self.assertEqual((ROOT,2),(legacy.proof.identity.action,legacy.proof.qty))
            raw=dict(scope=self.scope,identity=e.identity,symbol=self.symbol,attempt_id="raw",client_order_key="raw-key",
                qty=2,writer_term=1,custody_snapshot_id=snapshot,verified_fresh_custody=True)
            self.assertEqual("FIXTURE_SELECTED_TYPED_TP1_ONLY",self.g.reserve_sell(**raw).status)
            self.assertEqual("FIXTURE_SELECTED_TYPED_TP1_ONLY",self.rt._sell.reserve_then_complete(claim,identity=e.identity,
                attempt_id="raw",client_order_key="raw-key",qty=2,writer_term=1,custody_snapshot_id=snapshot,
                verified_fresh_custody=True,_kr_native_proof=legacy.proof,_kr_stage_guard=guard).status)
            # A coherent hypothetical KEEP classifier built from forged raw
            # BUY source can match the pure policy. Historical native receipt
            # identity must independently disprove it.
            with self.engine.connect() as c:target=c.execute(sa.select(self.registry.targets)).mappings().one()
            b=json.loads(target["body"]);book0=self.first_keep_book
            changed_rows=(book0.rows[0]|{"ord_unpr":"26"},)
            changed=replace(book0,rows=changed_rows,rows_sha256=raw_rows_digest(changed_rows))
            cutoff=claim.item.event.observed_at
            witness=dict(fixture_only=True,current_complete_book=_book_witness(changed),current_observed_at=cutoff.isoformat(),
                original_buy_receipt=self.original_buy.receipt_digest,original_stop_delta=None)
            fake_history=KRPreTP1StopHistory(self.scope,self.symbol,self.ident.lifecycle_id,cutoff,True,dg(witness),True,())
            _,fake=self.keep_decision(claim.item,self.original_buy,10,10,fake_history,changed,cutoff)
            b.update(classifier_evidence=fake.classifier_evidence,classifier_digest=fake.classifier_digest)
            self.assertTrue(self.verify_keep_historical(b,original_item=claim.item,enrollment=self.original_buy))
            with self.engine.begin() as c:c.execute(self.registry.targets.update().values(body=dump(b),digest=digest(b)))
            self.assertEqual("FIXTURE_SELECTED_TARGET_GUARD_DENIED",e.reserve(claim,hp,pos,snapshot).status)
            self.assertEqual(1,self.count(self.g.actions));self.assertEqual(0,self.count(e.bindings))
            with self.engine.begin() as c:c.execute(self.registry.targets.update().values(body=target["body"],digest=target["digest"]))
            self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",e.reserve(claim,hp,pos,snapshot).status)
            self.assertIsNone(self.rt.arm_sell(identity=e.identity,symbol=self.symbol,attempt_id=ATTEMPT,writer_term=1,
                custody_snapshot_id=snapshot,verified_fresh_quote=True))
            # Candidate absence digest is independently bound to exact target,
            # not accepted by a coherently rehashed new sidecar.
            with self.engine.begin() as c:
                bind=one(c,e.bindings,attempt_id=ATTEMPT);bad=json.loads(bind["body"]);bad["absence_source_digest"]="a"*64
                c.execute(e.bindings.update().values(body=dump(bad),digest=digest(bad)))
            self.assertIsNone(e.preio.arm_selected(ATTEMPT,snapshot))
            with self.engine.begin() as c:c.execute(e.bindings.update().values(body=bind["body"],digest=bind["digest"]))
            with self.engine.begin() as c:c.execute(self.g.dispatch_journal.insert().values(attempt_id="keep-orphan-preio",
                token_digest="1"*64,action_key="e"*64,writer_term=1,snapshot_id="orphan",status="POSSIBLE_SEND",kr_native_intent=None))
            self.assertIsNone(e.preio.arm_selected(ATTEMPT,snapshot))
            with self.engine.begin() as c:c.execute(self.g.dispatch_journal.delete().where(self.g.dispatch_journal.c.attempt_id=="keep-orphan-preio"))
            with self.engine.begin() as c:c.execute(self.g.us_runner_quote_refresh.insert().values(attempt_id="keep-orphan-preio-runner",
                event_id="e"*64,proof={},original_digest="e"*64))
            self.assertIsNone(e.preio.arm_selected(ATTEMPT,snapshot))
            with self.engine.begin() as c:c.execute(self.g.us_runner_quote_refresh.delete().where(self.g.us_runner_quote_refresh.c.attempt_id=="keep-orphan-preio-runner"))
            permit=e.preio.arm_selected(ATTEMPT,snapshot);self.assertIsNotNone(permit)
            self.assertEqual("FAKE_ACK_OBSERVED",e.preio.dispatch_selected(permit,self.transport))
            self.assertEqual("PERMIT_INVALID_OR_SPENT",e.preio.dispatch_selected(permit,self.transport))
            bound=dict(identity=e.identity,symbol=self.symbol,attempt_id=ATTEMPT,client_key=CLIENT)
            ack,book=self.make_keep_ack_book()
            self.assertEqual("ACK_BOUND_NO_DISPATCH",e.receipts.bind_sell_ack(**bound,receipt=ack))
            self.now+=timedelta(seconds=2)
            rr=e.receipts.receive_sell(**bound,broker_order_no=PARENT,book=book)
            self.assertEqual("APPLIED",e.receipts.drain_sell(rr));self.assertEqual("APPLIED",e.receipts.drain_sell(rr))
            h=self.custody();cap=FillCapture(rr,book,ack,self.now,h["snapshot_id"],h["revision"])
            self.assertEqual((8,True),(h["holding"],h["uncertain"]))
            native=self.fresh(8)
            result=x.audit(cap,balance=native);self.assertEqual(3,len(result))
            audit,stage,prefix=result
            self.assertEqual(("TARGET_ECONOMICS_REACHED_AUDIT_ONLY",2,0,False,False),
                (audit.status,audit.confirmed_stage_fill,audit.remaining_target,audit.order_authorized,audit.stage_completed))
            self.assertEqual(("KEEP25_NEXT_LEGACY_STAGE_DIAGNOSTIC_ONLY","TP2",False,False),
                (stage.status,stage.next_stage,stage.order_authorized,stage.stage_authorized))
            self.assertEqual((PREFIX_KIND,"TP2",False,False),(prefix.kind,prefix.next_stage_diagnostic,prefix.order_authorized,prefix.stage_authorized))
            p=json.loads(prefix.body);self.assertEqual((2,"54",10),(p["confirmed_target"],p["cumulative_notional"],p["original_holding"]))
            self.assertNotEqual(self.base["sha256"],prefix.digest)
            with self.engine.connect() as c:
                out=one(c,self.rt._sell.outcomes,attempt_id=ATTEMPT);pr=out["native_kr_proof"]
                self.assertEqual((KIND,"KEEP25",2,None),(pr["kind"],pr["classification"],pr["qty"],pr["prior_stop_delta_sha"]))
                self.assertEqual(pr["absence_source_digest"],p["absence_source_digest"])
                ledger=read_stage_ledger(c,self.g,scope=self.scope,symbol=self.symbol,cycle=e.identity.lifecycle_id,
                    native_lifecycle=self.fixture_native_lifecycle,portfolio_epoch="portfolio-A",contract_sha=self.base["sha256"],
                    outcomes=self.rt._sell.outcomes,events=self.rt._inbox.events,include_runner=True)
            self.assertEqual("KR_NATIVE_STAGE_ORIGINAL_PROPOSAL_UNPROVEN",ledger.status)
            self.assertEqual({},ledger.states);self.assertEqual((),ledger.eligible_runner_stages)
            # Historical first-target source survives current capture discard.
            self._keep_capture=None
            self.assertEqual(prefix,x.audit(cap,balance=native)[2])
            with self.engine.begin() as c:c.execute(self.g.tqqq_exit_proofs.insert().values(attempt_id="keep-orphan-prefix",
                market="US",account=self.account,epoch="other",cycle="other",stage_group="OTHER",payload={},proof_digest="e"*64))
            self.assertEqual("FIXTURE_KR_TERMINAL_UNPROVEN",x.audit(cap,balance=native)[0].status)
            with self.engine.begin() as c:c.execute(self.g.tqqq_exit_proofs.delete().where(self.g.tqqq_exit_proofs.c.attempt_id=="keep-orphan-prefix"))
            self.assertEqual(prefix,x.audit(cap,balance=native)[2])
            # Separate explicit historical typed prefix uses original shared
            # terminal identity/economic predicates and no current custody
            # restamp. Original default V2 stage reader above stays denied.
            def hist(scope=None):
                with self.engine.begin() as c:return read_historical_first_prefix(c,x,cap,current_scope=scope or self.scope)
            historical=hist()
            self.assertEqual(("KR_TYPED_FIRST_TERMINAL_HISTORICAL_AUDIT_ONLY",prefix,2,False,False),
                (historical.status,historical.prefix,historical.stage_fill,historical.order_authorized,historical.stage_authorized))
            self.assertEqual(prefix,hist(replace(self.scope,trading_date=self.scope.trading_date+timedelta(days=3))).prefix)
            self.assertEqual("KR_TYPED_FIRST_HISTORICAL_UNPROVEN",
                hist(replace(self.scope,trading_date=self.scope.trading_date-timedelta(days=1))).status)
            self.now+=timedelta(seconds=1)
            self.assertEqual("BALANCE_SOURCE_UNVERIFIED",self.rt.poll_balance_source(read_balance=lambda s:None).status)
            self.assertEqual("FIXTURE_KR_TERMINAL_UNPROVEN",x.audit(cap,balance=native)[0].status)
            self.assertEqual(prefix,hist().prefix)  # historical, not current stage authority
            with self.engine.begin() as c:c.execute(x.cancel_source.insert().values(attempt_id="orphan-typed-cancel",
                body="{}",digest="e"*64))
            self.assertEqual("KR_TYPED_FIRST_HISTORICAL_UNPROVEN",hist().status)
            with self.engine.begin() as c:c.execute(x.cancel_source.delete().where(x.cancel_source.c.attempt_id=="orphan-typed-cancel"))
            self.assertEqual(prefix,hist().prefix)
            retained=self.registry.read_audit(scope=self.scope,symbol=self.symbol,cycle=self.ident.lifecycle_id,contract_sha=self.original_buy.candidate_sha)
            self.assertEqual(("ORIGINAL_TARGET_AUDIT_ONLY",self.first_target.digest),(retained.status,retained.digest))
            # Original native TP2 route still cannot be entered without an
            # independently reviewed typed-stage guard; no legacy spoof.
            for st in ("TP2","TP3","PROFIT_DEFENSE_PARTIAL","RUNNER_FINAL"):
                ident=stage_identity(self.scope,e.identity.lifecycle_id,st)
                self.assertEqual("FIXTURE_SELECTED_TYPED_TP1_ONLY",self.g.reserve_sell(scope=self.scope,identity=ident,
                    symbol=self.symbol,attempt_id="unauthorized-"+st,client_order_key="unauthorized-"+st,qty=1,
                    writer_term=1,custody_snapshot_id=self.custody()["snapshot_id"],verified_fresh_custody=True).status)
            self.assertEqual(2,self.count(self.g.actions));self.assertEqual(2,self.count(self.g.attempts))
        with self.engine.connect() as c:
            self.assertEqual([("BUY",10,Decimal(250)),("SELL",2,Decimal(54))],
                sorted(c.execute(sa.select(applications.c.side,applications.c.applied_qty,applications.c.applied_notional)).all()))
        self.assertEqual(["a",ATTEMPT],self.transport.requests)
        print("KR_KEEP25_ACTUAL_NATIVE_FIXTURE",json.dumps(dict(actual_buy=10,buy_notional="250",candidate_target=2,
            actual_fake_sell_posts=1,actual_filled=2,notional="54",fresh_holding=8,typed_prefix=True,
            absence_source_fixture_only=True,native_legacy_stage_fenced=True,next_tp2_diagnostic_only=True,
            actual_real_orders=0),sort_keys=True))

    def test_actual_keep25_frozen_original_after_new_native_price_class_change(self):
        first,hp,snapshot=self.setup_keep()
        self.assertTrue(self.rt._inbox.finish(first))
        later,hp,_=self.current_price(26,27,12347,10)
        h,stop=self.cutoff_history(self.buy_native_book);self.assertIsNone(stop);self.assertEqual("NO",self.state(h))
        book,cutoff,_=self.last_book_capture;self._keep_capture=(later.item,hp,book,cutoff)
        rr,d=self.keep_decision(later.item,self.original_buy,10,10,h,book,cutoff)
        self.assertEqual(("FULL",10),(rr.classification,rr.target_qty))
        kept=self._freeze(later,hp,d)
        self.assertEqual("FIRST_TARGET_ALREADY_FROZEN_AUDIT_ONLY",kept.status)
        self.assertEqual((self.first_target.body,self.first_target.digest),(kept.body,kept.digest))
        self.assertEqual(1,self.count(self.g.attempts));self.assertEqual(0,self.count(self.g.reservations))
        self.assertEqual(["a"],self.transport.requests)
        print("KR_KEEP25_IMMUTABLE_REAL_FIXTURE",json.dumps(dict(first=2,later_counterfactual_full=10,retained=2,
            candidate_fake_posts=0,actual_real_orders=0),sort_keys=True))
