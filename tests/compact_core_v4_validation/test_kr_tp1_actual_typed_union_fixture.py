"""Validation only: actual original terminal KR BUY -> typed policy -> immutable first target.
No native SELL admission, no live account/calendar proof; fixed artificial classifier witnesses.
"""
from dataclasses import replace
from datetime import datetime,time,timedelta
from decimal import Decimal
from hashlib import sha256
import json,os,unittest
from time import perf_counter_ns
from unittest.mock import patch
from zoneinfo import ZoneInfo
import sqlalchemy as sa
from test_tp1_native_buy_enrollment_fixture import KRAtomicEnrollment
from tp1_common_typed_contract_bridge import SelectedTypedFixtureEnrollmentProbe,read_typed_enrollment,TypedNativeTargetRegistry
from tp1_common_target_fixture_registry import FixtureDecision,dump,digest
from kr_tp1_candidate_bridge import build_kr_policy_review_envelope,verify_kr_policy_review_envelope,verify_kr_policy_review_envelope_from_history,kr_target_review_binding
from trader.kr.us_standard_profit_parity import build_new_swing_parity_contract
from trader.compact_core_v4.kr_selective_tp1_review import freeze_new_kr_selective_tp1_review,review_kr_selective_tp1,KRPreTP1StopHistory,KRPriorDailyHigh
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.compact_core_v4.kr_ack_evidence import RetainedKRAck
from trader.compact_core_v4.kr_buy_native_amount import NativeKRBuyBook
from trader.compact_core_v4.kr_sell_native_amount import raw_rows_digest
from trader.compact_core_v4.buy_cash_refresh import TerminalBuyCashProof
from trader.compact_core_v4.close_review import FinalBrokerSnapshot,FinalBrokerHolding
from trader.compact_core_v4.kr_buy_cash_source import KRBuyCashSource,KRBuyFeeWitness,kr_buy_cash_source_digest
from trader.compact_core_v4.recovery_sources import OriginalBalance,CustodyRow,balance_rows_digest
from trader.compact_core_v4.holding_ownership import BrokerHolding,OwnershipWitness,verify_holdings
from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.decision_payload import encode,event_identity
from trader.compact_core_v4.reservation_gateway import IsolatedReservationGateway
from trader.compact_core_v4.buy_cash_gate import IsolatedBuyCashGate
from trader.compact_core_v4.kr_session_runtime import IsolatedKRSessionRuntime
from trader.settlement.schema import metadata as settlement_md,applications
from test_kr_session_gate import window


class KRActualTypedUnion(unittest.TestCase):
    setUp=KRAtomicEnrollment.setUp
    make=KRAtomicEnrollment.make
    make_ws=KRAtomicEnrollment.make_ws
    ws_trade=KRAtomicEnrollment.ws_trade
    setup_native_buy=KRAtomicEnrollment.setup_native_buy
    count=KRAtomicEnrollment.count
    original_snapshot=KRAtomicEnrollment.original_snapshot
    symbol="005930"

    def tearDown(self):
        if hasattr(self,"registry"):self.registry.targets.drop(self.engine,checkfirst=True)
        KRAtomicEnrollment.tearDown(self)

    def measured(self,label,fn):
        statements=[]
        def before(conn,cursor,statement,parameters,context,executemany):statements.append(statement.lstrip().split()[0])
        sa.event.listen(self.engine,"before_cursor_execute",before)
        started=perf_counter_ns()
        try:return fn()
        finally:
            elapsed=(perf_counter_ns()-started)/1_000_000
            sa.event.remove(self.engine,"before_cursor_execute",before)
            print("KR_TYPED_SQL_OBSERVATION",json.dumps(dict(label=label,sql=len(statements),ms=elapsed,fixture_only=True),sort_keys=True))

    def audit(self,receipt=None,connection=None):
        kw=dict(runtime=self.rt,enrollment_table=self.probe.table,identity=self.ident,symbol=self.symbol,
                receipt_digest=receipt,verify_historical_adapter=self.verify_buy)
        if connection is not None:return read_typed_enrollment(connection,**kw)
        with self.engine.connect() as c:return read_typed_enrollment(c,**kw)

    def setup_typed(self):
        self.rt,self.ident,args,arm=self.setup_native_buy()
        settlement_md.drop_all(self.engine);settlement_md.create_all(self.engine);self._settlement_created=True
        with patch.dict(os.environ,{"KIS_ENV":"practice","KR_SWING_US_PROFIT_MODE":"ACTIVE_PRACTICE"}):
            self.base=build_new_swing_parity_contract(strategy_owner="PB1",exit_policy_family="SWING_STAGED_EXIT",
                trade_horizon="SWING",position_action="NEW_POSITION_BUY",account_id=self.scope.account,
                trading_epoch_id=self.scope.epoch,position_cycle_id=self.ident.lifecycle_id,runner_version="US_V3",code=self.symbol)

        def builder(**kw):
            return build_kr_policy_review_envelope(**kw,base_contract=self.base,explicitly_selected=True)
        def current(binding,**kw):
            return verify_kr_policy_review_envelope(binding,**kw,base_contract=self.base)
        def historical(binding,*,ctx):
            return verify_kr_policy_review_envelope_from_history(binding,ident=ctx.identity,symbol=ctx.symbol,item=ctx.item,
                bar_event_id=ctx.bar_event_id,bar_event_digest=ctx.bar_event_digest,quote=ctx.quote,style=ctx.style,
                decision_at=ctx.decision_at,max_quote_age=ctx.max_quote_age,native_evidence_preimage=ctx.native_evidence_preimage,
                native_kr_buy_proof=ctx.native_kr_buy_proof,base_contract=self.base)
        self.verify_buy=historical
        self.probe=SelectedTypedFixtureEnrollmentProbe(self.rt,ident=self.ident,symbol=self.symbol,claim=self.claim,
            style=args["style"],build_adapter=builder,verify_current_adapter=current)
        self.probe.metadata.drop_all(self.engine);self.probe.metadata.create_all(self.engine)
        with self.probe.capture():
            self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.rt.reserve_verified_entry(self.claim,**args).status)
        initial=self.audit()
        self.assertEqual("TYPED_BUY_COMMITMENT_AUDIT_ONLY",initial.status)
        self.assertFalse(initial.order_authorized)
        self.assertEqual(1,self.count(self.probe.table))
        permit=self.rt.arm_buy(**arm);self.assertIsNotNone(permit)
        self.transport=FakeTransport()
        self.assertEqual("FAKE_ACK_OBSERVED",self.rt.dispatch_buy_fake(permit,self.transport,
            verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True))
        with self.engine.connect() as c:j=c.execute(sa.select(self.g.dispatch_journal).where(self.g.dispatch_journal.c.attempt_id=="a")).mappings().one()
        self.bound=dict(identity=self.ident,symbol=self.symbol,attempt_id="a",client_key="key-a")
        ack=RetainedKRAck("ORIGINAL_SUBMIT_RECEIPT",True,j["kr_native_intent"],j["token_digest"],self.now+timedelta(milliseconds=500),
            {"rt_cd":"0","output":{"ODNO":"123"}})
        self.assertEqual("BUY_ACK_BOUND_NO_DISPATCH",self.rt.receipts.bind_buy_ack(**self.bound,receipt=ack))
        self.raw=dict(pdno=self.symbol,ord_dt=self.scope.trading_date.strftime("%Y%m%d"),sll_buy_dvsn_cd="02",ord_qty="2",
            tot_ccld_qty="1",tot_ccld_amt="24",avg_prvs="24",odno="0000000123",ord_tmd=self.now.astimezone(ZoneInfo("Asia/Seoul")).strftime("%H%M%S"),
            market="J",ord_dvsn_cd="00",ord_unpr="25",rmn_qty="1",cncl_cfrm_qty="0",rjct_qty="0")

    def receive(self,full):
        row=self.raw|({"tot_ccld_qty":"2","tot_ccld_amt":"49","rmn_qty":"0"} if full else {})
        book=NativeKRBuyBook(self.account,self.scope.epoch,self.scope.trading_date,"kis_authenticated_order_book",
            True,True,"fixture-query",1,(row,),raw_rows_digest((row,)))
        receipt=self.rt.receipts.receive_buy(**self.bound,broker_order_no="0000000123",book=book)
        self.assertEqual("APPLIED",self.rt.receipts.drain_buy(receipt))
        return receipt,book

    def finish_buy(self,book):
        self.now+=timedelta(seconds=1)
        with self.engine.connect() as c:cash=c.execute(sa.select(self.buy.cash).where(self.buy.cash.c.market=="KR",self.buy.cash.c.account==self.account)).mappings().one()
        broker=FinalBrokerSnapshot(self.scope,self.now,"b"*64,True,True,"KRW",Decimal(49),(FinalBrokerHolding(self.symbol,2,2),))
        source=KRBuyCashSource(broker,book,KRBuyFeeWitness(self.account,self.scope.epoch,"0000000123",self.scope.trading_date,Decimal(1),"f"*64,True))
        proof=TerminalBuyCashProof("cash","cash-new",cash["revision"],1,"0000000123","KRX","KRW",
            Decimal(49),Decimal(1),Decimal(49),kr_buy_cash_source_digest(source),True,True)
        self.assertEqual("CASH_REFRESHED_FULL_BUY_NO_ORDER_AUTHORITY",self.rt.refresh_buy_cash(**self.bound,proof=proof,source=source))

    def corrupt_and_restore(self,receipt):
        j=self.g.dispatch_journal;r=self.buy.reserved
        with self.engine.begin() as c:
            self.assertIsNotNone(self.g._locked(c,self.g.writer,dict(market="KR",account=self.account),"term"))
            saved=c.execute(sa.select(j.c.kr_native_intent).where(j.c.attempt_id=="a")).scalar_one()
            for field in ("event_id","event_digest","evidence","portfolio_epoch_id"):
                self.assertEqual(1,c.execute(j.update().where(j.c.attempt_id=="a").values(kr_native_intent=saved|{field:"0"*64})).rowcount)
                self.assertEqual("TYPED_ENROLLMENT_OR_ORIGINAL_BUY_UNPROVEN",self.audit(receipt,c).status,field)
                c.execute(j.update().where(j.c.attempt_id=="a").values(kr_native_intent=saved))
            row=c.execute(sa.select(r).where(r.c.attempt_id=="a")).mappings().one()
            for field,value in (("price_micros",row["price_micros"]+1),("native_kr_order_required",False)):
                c.execute(r.update().where(r.c.attempt_id=="a").values(**{field:value}))
                self.assertEqual("TYPED_ENROLLMENT_OR_ORIGINAL_BUY_UNPROVEN",self.audit(receipt,c).status,field)
                c.execute(r.update().where(r.c.attempt_id=="a").values(**{field:row[field]}))
            self.assertEqual("TYPED_TERMINAL_BUY_COMMITMENT_AUDIT_ONLY",self.audit(receipt,c).status)

    def admit(self,receipt):
        def balance(scope):
            rows=(CustodyRow(self.symbol,2,2),)
            return OriginalBalance(scope.market,self.account,scope.epoch,scope.trading_date,self.now,
                "kis_authenticated_balance",True,True,True,rows,balance_rows_digest(rows))
        self.assertEqual("KR_NEW_HOLDING_PROTECTION_ADMITTED",
            self.rt.admit_committed_pb1_buy(digest=receipt,read_balance=balance,capacity_per_symbol=4))

    def decision(self,item,*,enrollment,holding,orderable,daily_override=None):
        binding=json.loads(enrollment.binding_json);ctx=enrollment.context
        candidate=freeze_new_kr_selective_tp1_review(base=binding["base_payload"],buy_scope=ctx.item.event.scope,
            environment="practice",symbol=self.symbol,cycle=self.ident.lifecycle_id,entry_style=ctx.style,
            original_buy_event_digest=ctx.bar_event_digest,original_buy_event_at=ctx.decision_at,explicitly_selected=True)
        self.assertEqual(enrollment.candidate_sha,candidate.sha256)
        self.assertEqual("ACTUAL_BUY_FILL_NOTIONAL_BEFORE_FEE",enrollment.price_basis)
        self.assertEqual(2,enrollment.verified_applied_qty)
        self.assertEqual(Decimal(49),enrollment.verified_applied_notional)
        entry=enrollment.verified_applied_notional/Decimal(enrollment.verified_applied_qty)
        # Fixed synthetic classifier source witness; no real calendar, prior high,
        # stop-history, lifecycle, nor native SELL authority. Native original
        # first BUY/quote/quantity/cost are separately verified by common registry.
        cutoff=item.event.observed_at
        daily=daily_override if daily_override is not None else self.daily
        self.assertLessEqual(daily.observed_at,cutoff)
        clean=KRPreTP1StopHistory(item.event.scope,self.symbol,self.ident.lifecycle_id,cutoff,True,"e"*64,True,())
        review=review_kr_selective_tp1(item,scope=item.event.scope,position_cycle_id=self.ident.lifecycle_id,
            contract=binding["base_payload"],candidate=candidate,stage_states={},authoritative_position=True,
            holding_qty=holding,orderable_qty=orderable,verified_entry_price=float(entry),native_decision_price=float(item.quote.bid),
            native_price_field="bid",unresolved_sell=False,priority_clear=True,verified_stage_state=True,verified_quote_owner=True,
            now=cutoff,max_quote_age=timedelta(seconds=5),stop_history=clean,prior_daily=daily,
            expected_prior_date=daily.prior_trade_date,current_price_basis_digest="d"*64)
        self.assertFalse(review.order_authorized)
        p=json.loads(review.target_payload_json)
        ev=dict(kind="KR_ACTUAL_TYPED_FIRST_TARGET_FIXTURE",fixture_only=True,native_classifier_source_authenticated=False,
            payload=review.target_payload_json,payload_sha=review.target_digest,entry_notional=str(enrollment.verified_applied_notional),
            entry_qty=enrollment.verified_applied_qty,entry_price=str(entry),source_stop_cutoff=cutoff.isoformat(),
            prior_source=dict(prior_trade_date=daily.prior_trade_date.isoformat(),completed_session_close_at=daily.completed_session_close_at.isoformat(),
                observed_at=daily.observed_at.isoformat(),high=str(daily.high),source=daily.source,complete=daily.complete,
                original_bar_digest=daily.original_bar_digest,calendar_digest=daily.calendar_digest,price_basis_digest=daily.price_basis_digest),
            stop_source=dict(cutoff=clean.observed_at.isoformat(),complete=True,source_digest="e"*64,filled_orders=[]))
        return review,FixtureDecision(enrollment.candidate_sha,review.target_qty,item.quote.bid,"bid",review.classification,
            review.reason,dump(ev),digest(ev))

    def current_target(self,decision,*,claim,holdings,enrollment):
        if not self.ws_gate.is_event_current(self.ws_owner,claim.item.event):return False
        source=self.ws_gate.read(claim.scope,self.symbol,now=self.now,max_source_age=timedelta(seconds=5),
            max_observed_age=timedelta(seconds=5),require_two_sided=True,require_exchange_clock=True)
        if source!=claim.item.quote:return False
        h=next(x for x in holdings.proven if x.symbol==self.symbol)
        review,expected=self.decision(claim.item,enrollment=enrollment,holding=h.quantity,orderable=h.orderable)
        verified=kr_target_review_binding(review,enrolled=json.loads(enrollment.binding_json),current_claim=claim)
        return verified is not None and decision==expected

    def historical_target(self,body,*,original_item,enrollment):
        # Reconstruct original typed classifier witness from the persisted
        # first-target proof. No read of self.daily or a new current quote.
        try:
            ev=json.loads(body["classifier_evidence"]);r=ev["prior_source"]
            if dump(ev)!=body["classifier_evidence"] or digest(ev)!=body["classifier_digest"]:return False
            daily=KRPriorDailyHigh(original_item.event.scope,self.symbol,datetime.fromisoformat(r["prior_trade_date"]).date(),
                datetime.fromisoformat(r["completed_session_close_at"]),datetime.fromisoformat(r["observed_at"]),Decimal(r["high"]),
                r["source"],r["complete"],r["original_bar_digest"],r["calendar_digest"],r["price_basis_digest"])
            s=ev["stop_source"]
            if s!=dict(cutoff=original_item.event.observed_at.isoformat(),complete=True,source_digest="e"*64,filled_orders=[]):return False
            # These are fixture-only supplied source witnesses; binding them
            # by canonical body is not independent exchange authentication.
            review,expected=self.decision(original_item,enrollment=enrollment,holding=body["holding"],orderable=body["orderable"],daily_override=daily)
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):return False
        return (body["contract_sha"]==expected.contract_sha and body["target_qty"]==expected.target_qty
            and Decimal(body["decision_price"])==expected.decision_price and body["price_field"]==expected.price_field
            and body["classification"]==expected.classification and body["reason"]==expected.reason
            and body["classifier_evidence"]==expected.classifier_evidence and body["classifier_digest"]==expected.classifier_digest)

    def claim_price(self,bid,ask,volume):
        self.now+=timedelta(seconds=1)
        q=self.ws_trade(bid=str(bid),ask=str(ask),volume=str(volume))
        self.assertEqual(("QUEUED",),self.rt.offer_quote(q))
        claim=self.rt.claim_next(Lane.PB1_PROTECTION,term=1).claim
        self.assertEqual(q.event,claim.item.event)
        hp=verify_holdings(scope=self.scope,broker_rows=(BrokerHolding(self.scope,self.symbol,2,2),),
            ledger_rows=(OwnershipWitness(self.scope,self.symbol,"PB1",self.ident.lifecycle_id,2),),
            broker_snapshot_complete=True,ledger_scope_verified=True)
        return claim,hp

    def test_actual_native_buy_typed_first_target_and_immutable_replay(self):
        self.setup_typed()
        partial,_=self.receive(False)
        self.assertNotEqual("TYPED_TERMINAL_BUY_COMMITMENT_AUDIT_ONLY",self.audit(partial).status)
        full,book=self.receive(True)
        self.assertNotEqual("TYPED_TERMINAL_BUY_COMMITMENT_AUDIT_ONLY",self.audit(full).status)
        self.finish_buy(book)
        self.corrupt_and_restore(full)
        audited=self.measured("terminal_buy_audit",lambda:self.audit(full))
        self.assertEqual("TYPED_TERMINAL_BUY_COMMITMENT_AUDIT_ONLY",audited.status)
        self.assertIsNone(json.loads(audited.binding_json)["candidate_lifecycle_id"])
        self.admit(full)
        prev=self.scope.trading_date-timedelta(days=1)
        priorclose=datetime.combine(prev,time(15,30),ZoneInfo("Asia/Seoul"))
        self.daily=KRPriorDailyHigh(self.scope,self.symbol,prev,priorclose,self.now,Decimal(27),"KIS",True,"b"*64,"c"*64,"d"*64)
        self.registry=TypedNativeTargetRegistry(self.rt,enrollment_table=self.probe.table,identity=self.ident,symbol=self.symbol,
            receipt_digest=full,verify_historical_buy=self.verify_buy,verify_current_target=self.current_target,
            verify_historical_target=self.historical_target)
        self.registry.create_target_only()
        self.assertFalse(sa.inspect(self.engine).has_table(self.registry.enrollments.name))
        with self.engine.connect() as c:snapshot=c.execute(sa.select(self.g.custody.c.snapshot_id).where(
            self.g.custody.c.market=="KR",self.g.custody.c.account==self.account,self.g.custody.c.symbol==self.symbol)).scalar_one()
        first,hp=self.claim_price(26,27,12346)
        review,decision=self.decision(first.item,enrollment=audited,holding=2,orderable=2)
        self.assertEqual(("FULL",2,1), (review.classification,review.target_qty,review.legacy_decision.target_qty))
        def freeze(claim,decision):
            return self.registry.freeze(claim,symbol=self.symbol,cycle=self.ident.lifecycle_id,holdings=hp,decision=decision,
                term=1,snapshot_id=snapshot,clock=lambda:self.now,max_quote_age=timedelta(seconds=5))
        bad=replace(decision,target_qty=1,classification="KEEP25")
        self.assertEqual("FIXTURE_ENROLLMENT_UNPROVEN",freeze(first,bad).status)
        original=self.measured("first_target",lambda:freeze(first,decision))
        self.assertEqual("FIRST_TARGET_FROZEN_AUDIT_ONLY",original.status)
        self.assertFalse(original.order_authorized)
        self.assertEqual(1,self.count(self.registry.targets))
        self.assertEqual("FIRST_TARGET_ALREADY_FROZEN_AUDIT_ONLY",freeze(first,decision).status)
        self.assertTrue(self.rt._inbox.finish(first))
        # Durable restart; do not re-read historical first quote from today's source.
        self.engine.dispose();self.g=IsolatedReservationGateway(self.engine);self.buy=IsolatedBuyCashGate(self.g)
        self.rt=IsolatedKRSessionRuntime(gateway=self.g,cash_gate=self.buy,protection_window=window(self.scope,"protection_day"),
            entry_window=window(self.scope),workset=self.rt._workset,clock=lambda:self.now,writer_term=1)
        self.registry=TypedNativeTargetRegistry(self.rt,enrollment_table=self.probe.table,identity=self.ident,symbol=self.symbol,
            receipt_digest=full,verify_historical_buy=self.verify_buy,verify_current_target=self.current_target,
            verify_historical_target=self.historical_target)
        current_daily=self.daily;self.daily=None
        before_replay=self.registry.read_audit(scope=self.scope,symbol=self.symbol,cycle=self.ident.lifecycle_id,contract_sha=audited.candidate_sha)
        self.assertEqual(("ORIGINAL_TARGET_AUDIT_ONLY",original.digest),(before_replay.status,before_replay.digest))
        self.daily=current_daily
        self.admit(full)
        with self.engine.connect() as c:snapshot=c.execute(sa.select(self.g.custody.c.snapshot_id).where(
            self.g.custody.c.market=="KR",self.g.custody.c.account==self.account,self.g.custody.c.symbol==self.symbol)).scalar_one()
        later,hp=self.claim_price(28,29,12347)
        next_review,next_decision=self.decision(later.item,enrollment=self.audit(full),holding=2,orderable=2)
        self.assertEqual(("KEEP25",1),(next_review.classification,next_review.target_qty))
        retained=self.measured("retained_target_after_restart",lambda:freeze(later,next_decision))
        self.assertEqual("FIRST_TARGET_ALREADY_FROZEN_AUDIT_ONLY",retained.status)
        self.assertEqual((original.body,original.digest),(retained.body,retained.digest))
        audit=self.registry.read_audit(scope=self.scope,symbol=self.symbol,cycle=self.ident.lifecycle_id,contract_sha=audited.candidate_sha)
        self.assertEqual(("ORIGINAL_TARGET_AUDIT_ONLY",original.digest),(audit.status,audit.digest))
        self.assertFalse(audit.order_authorized)
        self.assertEqual(1,self.count(self.g.actions));self.assertEqual(1,self.count(self.g.attempts))
        self.assertEqual(0,self.count(self.g.reservations));self.assertEqual(["a"],self.transport.requests)
        self.assertEqual(1,self.count(self.registry.targets))
        print("KR_ACTUAL_TYPED_FIRST_TARGET_FIXTURE",json.dumps(dict(native_fake_buy_posts=1,sell_posts=0,typed_targets=1,
            actual_buy_qty=2,actual_buy_notional="49",original_policy_qty=1,first_candidate_qty=2,later_candidate_qty=1,
            original_preserved=True,historical_current_classifier_memory_required=False,original_journal_mutations_denied=4,original_reservation_mutations_denied=2,
            independently_authenticated_classifier=False,order_authorized=False),sort_keys=True))
