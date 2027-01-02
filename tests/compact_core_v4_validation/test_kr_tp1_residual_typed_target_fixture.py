"""KR market callbacks for common residual first-target fixture only.
No experimental SELL reservation, no authenticated original KIS source.
"""
from dataclasses import replace
from datetime import datetime,time,timedelta
from decimal import Decimal
import json,unittest
from unittest.mock import patch
from zoneinfo import ZoneInfo
import sqlalchemy as sa
from test_kr_tp1_actual_prior_stop_fixture import KRActualPriorStopFixture
from kr_tp1_prior_stop_fixture_proof import (FixtureObservedStop,PriorStopAudit,verify_original_partial_stop_fixture,
    read_same_day_history_fixture,_book_rows,_book_witness,_buy_row,dg as source_digest,dump as source_dump)
from tp1_common_target_fixture_registry import FixtureDecision,dump,digest
from tp1_common_kr_prior_stop_registry import KRPriorPartialStopTargetRegistry
from kr_tp1_candidate_bridge import kr_target_review_binding
from trader.compact_core_v4.kr_selective_tp1_review import (
    freeze_new_kr_selective_tp1_review,review_kr_selective_tp1,KRPartialStopFill,KRPreTP1StopHistory,KRPriorDailyHigh)
from trader.compact_core_v4.kr_sell_native_amount import NativeKRSellBook
from trader.compact_core_v4.kr_ack_evidence import RetainedKRAck
from trader.compact_core_v4.reservation_gateway import IsolatedReservationGateway
from trader.compact_core_v4.buy_cash_gate import IsolatedBuyCashGate
from trader.compact_core_v4.kr_session_runtime import IsolatedKRSessionRuntime
from trader.compact_core_v4.decision_payload import event_identity,encode
from trader.kr.paper_stop36_policy import evaluate_kr_pb1_paper_stop36
from test_kr_session_gate import window


class KRResidualUnion(KRActualPriorStopFixture):
    def _daily(self,item,buy):
        scope=item.event.scope;prev=scope.trading_date-timedelta(days=1)
        return KRPriorDailyHigh(scope,self.symbol,prev,datetime.combine(prev,time(15,30),ZoneInfo("Asia/Seoul")),
            buy.context.decision_at,Decimal(25),"KIS",True,"b"*64,"c"*64,"d"*64)

    def _pure(self,item,buy,history,holding,orderable,daily):
        b=json.loads(buy.binding_json)
        candidate=freeze_new_kr_selective_tp1_review(base=b["base_payload"],buy_scope=buy.context.item.event.scope,
            environment="practice",symbol=self.symbol,cycle=buy.context.identity.lifecycle_id,entry_style=buy.context.style,
            original_buy_event_digest=buy.context.bar_event_digest,original_buy_event_at=buy.context.decision_at,explicitly_selected=True)
        if candidate.sha256!=buy.candidate_sha:raise ValueError("fixture original candidate mismatch")
        stop=evaluate_kr_pb1_paper_stop36(self.position(holding),mark=float(item.quote.bid),env="practice",
            strategy_owner="pb1_pullback_close",tick_id="current-final-review")
        priority=stop.eligible and not stop.hard_touched and not stop.soft_confirmed
        return review_kr_selective_tp1(item,scope=item.event.scope,position_cycle_id=buy.context.identity.lifecycle_id,
            contract=b["base_payload"],candidate=candidate,stage_states={},authoritative_position=True,holding_qty=holding,orderable_qty=orderable,
            verified_entry_price=float(buy.verified_applied_notional/buy.verified_applied_qty),native_decision_price=float(item.quote.bid),
            native_price_field="bid",unresolved_sell=False,priority_clear=priority,verified_stage_state=True,verified_quote_owner=True,
            now=item.event.observed_at,max_quote_age=timedelta(seconds=5),stop_history=history,prior_daily=daily,
            expected_prior_date=daily.prior_trade_date,current_price_basis_digest=daily.price_basis_digest)

    def _market_decision(self,item,buy,holding,orderable,history,stop,book,cutoff):
        daily=self._daily(item,buy);review=self._pure(item,buy,history,holding,orderable,daily)
        if (review.order_authorized or review.classification!="FULL" or review.reason!="SAME_CYCLE_PRIOR_PARTIAL_STOP_FILLED"
                or stop.status!="FIXTURE_ORIGINAL_SETTLED_SOFT_STOP_PROVEN" or stop.order_authorized
                or cutoff!=item.event.observed_at):raise ValueError("fixture prior-stop target mismatch")
        body=dict(market_target=json.loads(review.target_payload_json),market_target_sha=review.target_digest,
            prior_stop_delta=json.loads(stop.delta_json),prior_stop_delta_sha=stop.delta_sha,
            prior_stop_source=json.loads(stop.original_source_json),
            current_cutoff_source=dict(book=_book_witness(book),observed_at=cutoff.isoformat()),
            synthetic_prior_high=dict(date=daily.prior_trade_date.isoformat(),close=daily.completed_session_close_at.isoformat(),
               observed=daily.observed_at.isoformat(),high=str(daily.high),source=daily.source,complete=daily.complete,
               original_bar_digest=daily.original_bar_digest,calendar_digest=daily.calendar_digest,price_basis_digest=daily.price_basis_digest),
            fixture_only=True,independently_authenticated=False)
        d=FixtureDecision(buy.candidate_sha,review.target_qty,item.quote.bid,"bid",review.classification,review.reason,dump(body),digest(body))
        return review,d

    def _book(self,raw,scope,account):
        rows=tuple(raw["rows"])
        return NativeKRSellBook(account,scope.epoch,datetime.fromisoformat(raw["original_date"]).date(),raw["source"],
            raw["verified"],raw["complete"],raw["query_id"],raw["pages"],rows,raw["rows_sha256"])

    def _parse(self,body):
        ev=json.loads(body["classifier_evidence"])
        if (dump(ev)!=body["classifier_evidence"] or digest(ev)!=body["classifier_digest"]
                or ev["fixture_only"] is not True or ev["independently_authenticated"] is not False):raise ValueError("fixture proof body")
        return ev

    def _history_from_saved(self,ev,item,buy):
        scope=item.event.scope;account=buy.context.identity.account_id;cutoff=item.event.observed_at
        d=ev["prior_stop_delta"];s=ev["prior_stop_source"];current=ev["current_cutoff_source"]
        if (ev["prior_stop_delta_sha"]!=source_digest(d) or d["source_witness_digest"]!=source_digest(s)
                or current["observed_at"]!=cutoff.isoformat() or s["observed_at"]!=d["observed_at"]
                or s["receipt_digest"]!=d["receipt_digest"]):raise ValueError("retained original source mismatch")
        book=self._book(current["book"],scope,account);original=self._book(s["book"],scope,account)
        rows=_book_rows(book,scope=scope,account=account,symbol=self.symbol)
        if rows!=_book_rows(original,scope=scope,account=account,symbol=self.symbol):raise ValueError("current fixture original-book contradiction")
        sell=[oid for oid,row in rows.items() if row["sll_buy_dvsn_cd"]=="01"]
        if len(sell)!=1:raise ValueError("exact original fixture prior SELL missing")
        fill=KRPartialStopFill(scope,self.symbol,buy.context.identity.lifecycle_id,sell[0],d["receipt_digest"],
            datetime.fromisoformat(d["observed_at"]),buy.verified_applied_qty,d["requested_qty"],d["filled_qty"],
            native_order_at=datetime.fromisoformat(s["original_order_at"]))
        witness=dict(fixture_only=True,current_complete_book=_book_witness(book),current_observed_at=cutoff.isoformat(),
            original_buy_receipt=buy.receipt_digest,original_stop_delta=ev["prior_stop_delta_sha"])
        h=KRPreTP1StopHistory(scope,self.symbol,buy.context.identity.lifecycle_id,cutoff,True,source_digest(witness),True,(fill,))
        a=PriorStopAudit("FIXTURE_ORIGINAL_SETTLED_SOFT_STOP_PROVEN",fill,source_dump(d),ev["prior_stop_delta_sha"],source_dump(s))
        return h,a,book,original

    def _observed_from_saved(self,c,ev,item,buy):
        scope=item.event.scope;account=buy.context.identity.account_id
        d=ev["prior_stop_delta"];s=ev["prior_stop_source"];g=self.rt._gateway
        j=c.execute(sa.select(g.dispatch_journal).where(g.dispatch_journal.c.attempt_id==d["attempt_id"])).mappings().one()
        a=c.execute(sa.select(g.ack_bindings).where(g.ack_bindings.c.attempt_id==d["attempt_id"])).mappings().one()
        # Restore exact retained original raw fake ACK response, token and
        # durable original intent/ack time. The fixture source is still not
        # an authenticated live KIS snapshot or execution timestamp.
        ack=RetainedKRAck("ORIGINAL_SUBMIT_RECEIPT",True,j["kr_native_intent"],s["dispatch_token_digest"],
            datetime.fromisoformat(a["native_received_at"]),s["raw_ack"])
        return FixtureObservedStop(d["receipt_digest"],self._book(s["book"],scope,account),ack,
            datetime.fromisoformat(s["observed_at"]),d["native_lifecycle"])

    def verify_current_prior(self,c,*,enrollment,claim,holdings,decision):
        try:
            _,_,_,_,capture=self._market_capture;book,cutoff,observed=capture
            return read_same_day_history_fixture(c,runtime=self.rt,buy=enrollment,scope=claim.scope,symbol=self.symbol,
                decision_at=claim.item.event.observed_at,current_book=book,current_book_observed_at=cutoff,observed=observed)
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):return None,None

    def verify_historical_prior(self,c,*,enrollment,original_item,body):
        try:
            ev=self._parse(body)
            h,saved,book,_=self._history_from_saved(ev,original_item,enrollment)
            _buy_row(c,self.rt,enrollment,_book_rows(book,scope=original_item.event.scope,account=enrollment.context.identity.account_id,symbol=self.symbol))
            observed=self._observed_from_saved(c,ev,original_item,enrollment)
            actual=verify_original_partial_stop_fixture(c,runtime=self.rt,buy=enrollment,scope=original_item.event.scope,symbol=self.symbol,
                decision_at=original_item.event.observed_at,observed=observed)
            if actual!=saved:return None,None
            return h,actual
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,sa.exc.SQLAlchemyError):return None,None

    def verify_current_target(self,decision,*,claim,holdings,enrollment):
        try:
            item,hp,h,stop,capture=self._market_capture
            if item!=claim.item or hp!=holdings or not self.rt._native_quote_fence.current(claim.item.event):return False
            q=self.ws_gate.read(claim.scope,self.symbol,now=self.now,max_source_age=timedelta(seconds=5),
                max_observed_age=timedelta(seconds=5),require_two_sided=True,require_exchange_clock=True)
            if q!=claim.item.quote:return False
            held=next(x for x in holdings.proven if x.symbol==self.symbol)
            review,expected=self._market_decision(claim.item,enrollment,held.quantity,held.orderable,h,stop,capture[0],capture[1])
            verified=kr_target_review_binding(review,enrolled=json.loads(enrollment.binding_json),current_claim=claim)
            return verified is not None and decision==expected
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):return False

    def verify_historical_target(self,body,*,original_item,enrollment):
        try:
            ev=self._parse(body);h,a,book,_=self._history_from_saved(ev,original_item,enrollment)
            review,expected=self._market_decision(original_item,enrollment,body["holding"],body["orderable"],h,a,book,original_item.event.observed_at)
            return (body["contract_sha"]==expected.contract_sha and body["target_qty"]==expected.target_qty
                and Decimal(body["decision_price"])==expected.decision_price and body["price_field"]==expected.price_field
                and body["classification"]==expected.classification and body["reason"]==expected.reason
                and body["classifier_evidence"]==expected.classifier_evidence and body["classifier_digest"]==expected.classifier_digest)
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):return False

    def _registry(self):
        return KRPriorPartialStopTargetRegistry(self.rt,enrollment_table=self.probe.table,identity=self.ident,symbol=self.symbol,
            receipt_digest=self.original_buy.receipt_digest,verify_historical_buy=self.verify_buy,
            verify_current_target=self.verify_current_target,verify_historical_target=self.verify_historical_target,
            verify_current_prior=self.verify_current_prior,verify_historical_prior=self.verify_historical_prior)

    def _capture_decision(self,claim,hp,history):
        book,cutoff,observed=self.last_book_capture
        with self.engine.connect() as c:
            audit=verify_original_partial_stop_fixture(c,runtime=self.rt,buy=self.original_buy,scope=claim.scope,symbol=self.symbol,
                decision_at=cutoff,observed=observed)
        self.assertEqual("FIXTURE_ORIGINAL_SETTLED_SOFT_STOP_PROVEN",audit.status)
        cap=self.last_book_capture
        self._market_capture=(claim.item,hp,history,audit,cap)
        self.saved_capture=cap
        return self._market_decision(claim.item,self.original_buy,hp.proven[0].quantity,hp.proven[0].orderable,history,audit,book,cutoff)

    def _freeze(self,claim,hp,decision):
        with self.engine.connect() as c:snapshot=c.execute(sa.select(self.g.custody.c.snapshot_id).where(
            self.g.custody.c.market=="KR",self.g.custody.c.account==self.account,self.g.custody.c.symbol==self.symbol)).scalar_one()
        return self.registry.freeze(claim,symbol=self.symbol,cycle=self.ident.lifecycle_id,holdings=hp,decision=decision,
            term=1,snapshot_id=snapshot,clock=lambda:self.now,max_quote_age=timedelta(seconds=5))

    def _barrier_negatives(self,claim,hp,decision):
        # Inject each orphan/corruption after market source check, inside the
        # common original writer transaction and a nested savepoint. The
        # common global fixture gate must reject it independently. Savepoint
        # rollback restores the pristine fixture before transaction ends.
        closure=self.registry._complete_fixture_closure;g=self.g
        def journal(c):
            c.execute(g.dispatch_journal.insert().values(attempt_id="fixture-orphan-journal",token_digest="e"*64,
                action_key="f"*64,writer_term=1,snapshot_id="unmatched",status="POSSIBLE_SEND",kr_native_intent=None))
        def cancel(c):
            c.execute(g.cancel_proofs.insert().values(attempt_id="fixture-orphan-cancel",market="KR",account=self.account,
                trade_date=self.scope.trading_date,exchange="KRX",cancel_order_no="9999999999",proof_digest="f"*64,filled=0,cancelled=1))
        def raw_receipt(c):
            r=dict(c.execute(sa.select(g.receipts).where(g.receipts.c.attempt_id=="stop")).mappings().first())
            c.execute(g.receipts.insert().values(**(r|{"digest":"1"*64,"attempt_id":"fixture-orphan-receipt"})))
        def outcome(c):
            o=self.rt._sell.outcomes;r=dict(c.execute(sa.select(o)).mappings().one())
            c.execute(o.insert().values(**(r|{"identity":"e"*64,"attempt_id":"fixture-orphan-outcome","client_key":"fixture-orphan-outcome","action_key":"e"*64})))
        def buy_outcome(c):
            o=self.rt._buy.outcomes;r=dict(c.execute(sa.select(o)).mappings().one())
            c.execute(o.insert().values(**(r|{"identity":"e"*64,"attempt_id":"fixture-orphan-buy-outcome","client_key":"fixture-orphan-buy-outcome","action_key":"e"*64})))
        def partial_book(c,attempt,terminal):
            r=c.execute(sa.select(g.receipts).where(g.receipts.c.attempt_id==attempt,g.receipts.c.digest!=terminal)).mappings().one()
            self.assertIsNotNone(r["native_kr_book_proof"])
            c.execute(g.receipts.update().where(g.receipts.c.digest==r["digest"]).values(
                native_kr_book_proof=r["native_kr_book_proof"]|{"digest":"0"*64}))
        ev=json.loads(decision.classifier_evidence)
        faults=[("orphan-journal",journal),("orphan-cancel",cancel),("orphan-receipt",raw_receipt),
                ("orphan-sell-outcome",outcome),("orphan-buy-outcome",buy_outcome),
                ("partial-sell-book",lambda c:partial_book(c,"stop",ev["prior_stop_delta"]["receipt_digest"])),
                ("partial-buy-book",lambda c:partial_book(c,"a",self.original_buy.receipt_digest))]
        for name,mutate in faults:
            seen=[]
            def injected(c,buy,d):
                sp=c.begin_nested()
                try:
                    try:mutate(c)
                    except Exception as exc:raise AssertionError("fixture mutation setup failed: "+name) from exc
                    seen.append(name);return closure(c,buy,d)
                finally:sp.rollback()
            with patch.object(self.registry,"_complete_fixture_closure",side_effect=injected):
                denied=self._freeze(claim,hp,decision)
            self.assertEqual([name],seen)
            self.assertNotEqual("FIRST_TARGET_FROZEN_AUDIT_ONLY",denied.status,name)
            self.assertEqual(0,self.count(self.registry.targets),name)
        self.assertEqual(2,self.count(g.dispatch_journal));self.assertEqual(0,self.count(g.cancel_proofs))
        self.assertEqual(4,self.count(g.receipts));self.assertEqual(1,self.count(self.rt._sell.outcomes));self.assertEqual(1,self.count(self.rt._buy.outcomes))
        self.barrier_negatives=len(faults)

    def policy(self,claim,hp,history,*,unresolved=False):
        base_review=super().policy(claim,hp,history,unresolved=unresolved)
        if (not getattr(self,"target_created",False) and base_review.classification=="FULL"
                and base_review.reason=="SAME_CYCLE_PRIOR_PARTIAL_STOP_FILLED"):
            review,decision=self._capture_decision(claim,hp,history)
            self.assertEqual(base_review,review)
            self.registry=self._registry();self.registry.create_target_only()
            tamper=json.loads(decision.classifier_evidence)
            tamper["prior_stop_delta"]["filled_qty"]=4
            tamper["prior_stop_delta_sha"]=source_digest(tamper["prior_stop_delta"])
            denied=self._freeze(claim,hp,replace(decision,classifier_evidence=dump(tamper),classifier_digest=digest(tamper)))
            self.assertNotEqual("FIRST_TARGET_FROZEN_AUDIT_ONLY",denied.status)
            self.assertEqual(0,self.count(self.registry.targets))
            self._barrier_negatives(claim,hp,decision)
            self.first_target=self._freeze(claim,hp,decision)
            self.assertEqual("FIRST_TARGET_FROZEN_AUDIT_ONLY",self.first_target.status)
            self.assertFalse(self.first_target.order_authorized)
            self.assertEqual(1,self.count(self.registry.targets))
            self.first_claim=claim;self.first_hp=hp;self.target_created=True
        return base_review

    def test_residual_first_target_immutable_after_engine_reopen(self):
        # Reuse exact previously independently verified original native BUY
        # and original legacy stop lifecycle; market overlay is experiment only.
        KRActualPriorStopFixture.test_actual_native_soft_stop_fill_same_cycle_overrides_breakout(self)
        self.assertTrue(self.target_created)
        first=self.first_target;claim=self.first_claim
        self.assertTrue(self.rt._inbox.finish(claim))
        self.engine.dispose();self.g=IsolatedReservationGateway(self.engine);self.buy=IsolatedBuyCashGate(self.g)
        self.rt=IsolatedKRSessionRuntime(gateway=self.g,cash_gate=self.buy,protection_window=window(self.scope,"protection_day"),
            entry_window=window(self.scope),workset=self.rt._workset,clock=lambda:self.now,writer_term=1)
        self.assertTrue(self.rt._native_quote_fence.bind(self.ws_gate,self.ws_owner))
        self.registry=self._registry()
        self._market_capture=None;self.saved_capture=None;self.last_book_capture=None;self.first_claim=None;self.first_hp=None
        self.assertEqual("ORIGINAL_TARGET_AUDIT_ONLY",self.registry.read_audit(scope=self.scope,symbol=self.symbol,
            cycle=self.ident.lifecycle_id,contract_sha=self.original_buy.candidate_sha).status)
        with self.engine.begin() as c:
            self.assertIsNotNone(self.g._locked(c,self.g.writer,dict(market="KR",account=self.account),"term"))
            row=c.execute(sa.select(self.registry.targets)).mappings().one()
            original=json.loads(row["body"]);ev=self._parse(original)
            tamper=json.loads(row["body"]);bad_ev=self._parse(tamper)
            bad_ev["prior_stop_source"]["raw_ack"]["output"]["ODNO"]="999"
            bad_ev["prior_stop_delta"]["source_witness_digest"]=source_digest(bad_ev["prior_stop_source"])
            bad_ev["prior_stop_delta_sha"]=source_digest(bad_ev["prior_stop_delta"])
            # Recompute the entire pure policy payload from the coherently
            # rehashed but false raw ACK witness. Pure historical comparison
            # alone must pass; independent actual original ACK linkage fails.
            from trader.compact_core_v4.decision_payload import decode
            event=c.execute(sa.select(self.rt._inbox.events).where(self.rt._inbox.events.c.identity==original["event_id"])).mappings().one()
            original_item=decode(event["payload"],event["digest"])
            bh,ba,bb,_=self._history_from_saved(bad_ev,original_item,self.original_buy)
            _,false_decision=self._market_decision(original_item,self.original_buy,tamper["holding"],tamper["orderable"],bh,ba,bb,original_item.event.observed_at)
            tamper["classifier_evidence"]=false_decision.classifier_evidence;tamper["classifier_digest"]=false_decision.classifier_digest
            self.assertTrue(self.verify_historical_target(tamper,original_item=original_item,enrollment=self.original_buy))
            c.execute(self.registry.targets.update().values(body=dump(tamper),digest=digest(tamper)))
        bad=self.registry.read_audit(scope=self.scope,symbol=self.symbol,cycle=self.ident.lifecycle_id,contract_sha=self.original_buy.candidate_sha)
        self.assertNotEqual("ORIGINAL_TARGET_AUDIT_ONLY",bad.status)
        with self.engine.begin() as c:
            self.assertIsNotNone(self.g._locked(c,self.g.writer,dict(market="KR",account=self.account),"term"))
            c.execute(self.registry.targets.update().values(body=row["body"],digest=row["digest"]))
            # Rehydrate the old original quote event separately, not today's quote.
            from trader.compact_core_v4.decision_payload import decode
            event=c.execute(sa.select(self.rt._inbox.events).where(self.rt._inbox.events.c.identity==original["event_id"])).mappings().one()
            old_item=decode(event["payload"],event["digest"])
            observed=self._observed_from_saved(c,ev,old_item,self.original_buy)
        restored=self.registry.read_audit(scope=self.scope,symbol=self.symbol,cycle=self.ident.lifecycle_id,contract_sha=self.original_buy.candidate_sha)
        self.assertEqual(("ORIGINAL_TARGET_AUDIT_ONLY",first.digest),(restored.status,restored.digest))
        self.now+=timedelta(seconds=1)
        self.assertEqual("BALANCE_SOURCE_VERIFIED",self.rt.refresh_pb1_balance_source(read_balance=lambda s:self.balance(s,5)).source_status)
        later,hp,_=self.current_price(28,29,12349,5)
        history,stop=self.cutoff_history(observed.original_book,observed)
        self.assertEqual("YES",self.state(history));self.assertIsNotNone(stop)
        review,decision=self._capture_decision(later,hp,history)
        self.assertEqual(("FULL",5,Decimal(28)),(review.classification,review.target_qty,decision.decision_price))
        retained=self._freeze(later,hp,decision)
        self.assertEqual(("FIRST_TARGET_ALREADY_FROZEN_AUDIT_ONLY",first.body,first.digest),(retained.status,retained.body,retained.digest))
        self.assertEqual(Decimal(26),Decimal(json.loads(first.body)["decision_price"]))
        self.assertEqual(2,self.count(self.g.actions));self.assertEqual(2,self.count(self.g.attempts));self.assertEqual(["a","stop"],self.transport.requests)
        self.assertEqual(1,self.count(self.registry.targets));self.assertEqual(1,self.count(self.g.reservations))
        print("KR_RESIDUAL_TYPED_TARGET_FIXTURE",json.dumps(dict(buy_qty=10,original_legacy_stop_qty=5,remaining=5,
            first_target=5,first_bid=26,later_bid=28,original_digest_retained=True,cleared_original_source_memory=True,
            coherent_rehash_source_tamper_denied=True,common_barrier_rollback_negatives=self.barrier_negatives,experimental_sell_posts=0,real_source_auth=False),sort_keys=True))
