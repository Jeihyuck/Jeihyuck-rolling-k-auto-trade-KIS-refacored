"""Actual fake native prior session BUY/TP1/TP2/TP3 and future V3 Runner.
All source prices/account/lifecycle fixture-only, external traffic prohibited.
No actual broker order, production state, stage permission or retry.
"""
from dataclasses import replace
from datetime import datetime,date,timedelta,timezone
from decimal import Decimal
from zoneinfo import ZoneInfo
import json,sqlalchemy as sa
import pytest
from test_kr_tp1_typed_downstream_fixture import KRDownstreamNativeFixture
from test_kr_tp1_future_runner_source_fixture import calendar,payload,fake_api
from test_kr_session_gate import window
from trader import kis_wrapper as kw
from trader.kr import us_v3_runner_active as runner
from trader.compact_core_v4.decision_events import Scope,DecisionWorkset,Lane
from trader.compact_core_v4.kr_session_runtime import IsolatedKRSessionRuntime
from trader.compact_core_v4.native_ws_ingress import NativeWSIngress,NativeSubscription
from trader.compact_core_v4.ws_owner import WSOwner,WSPhase
from tests.compact_core_v4.test_native_ws_ingress import ack as ws_ack,kr_trade
from trader.compact_core_v4.kr_tp_stage_ledger import read_stage_ledger,stage_identity
from trader.settlement.core import SettlementConflict
from trader.settlement.schema import applications
from kr_tp1_selected_cancel_fixture import FillCapture,ATTEMPT,one
from kr_tp1_future_runner_source_fixture import capture_future_runner
from kr_tp1_typed_downstream_fixture import StageExecutionFixture
from kr_tp1_future_runner_fixture import KRFutureRunnerFixture,FUTURE_SPECS

class KRFutureNativeRunner(KRDownstreamNativeFixture):
    def future_wire(self,*,native_date,bid,ask,volume,vwap):
        # A newly constructed synthetic native frame on the new owner,
        # not a relabelled original event. The stock helper has an explicit
        # 20261224 wire date and remains untouched for the prior lifecycle.
        fields=kr_trade(self.symbol).split("^")
        fields[1]=self.now.astimezone(ZoneInfo("Asia/Seoul")).strftime("%H%M%S")
        fields[2]=ask;fields[6]=vwap;fields[10]=ask;fields[11]=bid;fields[13]=volume
        fields[33]=native_date
        return "0|H0STCNT0|1|"+"^".join(fields)

    def ws_trade(self,*,volume="12345",vwap="19",bid="24",ask="25"):
        if self.scope.trading_date!=date(2026,12,29):
            return super().ws_trade(volume=volume,vwap=vwap,bid=bid,ask=ask)
        actual=self.ws_ingress.ingest(self.ws_owner,self.future_wire(native_date="20261229",bid=bid,ask=ask,
            volume=volume,vwap=vwap),received_at=self.now)
        self.assertEqual(("TRADE",1),(actual.status,len(actual.quotes)))
        quote=actual.quotes[0]
        self.assertEqual(self.scope,quote.event.scope)
        self.assertEqual(date(2026,12,29),quote.event.source_at.astimezone(ZoneInfo("Asia/Seoul")).date())
        return quote

    def test_actual_future_native_runner_partial_and_final(self):
        # Execute the actual previously green full prior-day lifecycle and
        # preserve same-day true original Runner HOLD; no date relabel.
        super().test_actual_typed_legacy_tp2_tp3_and_same_day_runner_hold()
        old=self.manager;oldrt=self.rt;oldscope=self.scope;oldowner=self.ws_owner
        oldquote=self.ws_gate.read(oldscope,self.symbol,now=self.now,max_source_age=timedelta(seconds=5),
            max_observed_age=timedelta(seconds=5),require_two_sided=True,require_exchange_clock=True)
        self.assertIsNotNone(oldquote)
        old_ledger=old.read_current();self.assertEqual((None,5),(old_ledger.next_stage,old_ledger.holding))
        with self.engine.connect() as c:
            oldrows={s:one(c,self.g.actions,action_key=old.identity(spec).action_key)
                for s,spec in old.stage_specs().items()}
        self.assertTrue(self.ws_gate.retire(oldowner,verified_disconnect=True))
        self.assertFalse(oldrt._native_quote_fence.current(oldquote.event))
        self.scope=Scope("KR",oldscope.account,date(2026,12,29),oldscope.epoch)
        self.now=datetime(2026,12,29,1,0,tzinfo=timezone.utc)
        self.ws_owner=WSOwner(self.scope,"fixture","ws2",2)
        self.assertTrue(self.ws_gate.acquire(self.ws_owner,phase=WSPhase.TRADE_AM,subscriber_enabled=True,
            native_network_allowed=True,verified_owner=True))
        self.ws_ingress=NativeWSIngress(self.ws_gate,self.ws_owner,[NativeSubscription(self.symbol)])
        self.assertTrue(self.ws_ingress.record_sent(self.ws_owner,"H0STCNT0",self.symbol))
        self.assertEqual("ACK",self.ws_ingress.ingest(self.ws_owner,ws_ack("H0STCNT0",self.symbol),received_at=self.now).status)
        wrong=self.ws_ingress.ingest(self.ws_owner,self.future_wire(native_date="20261224",bid="29",ask="30",
            volume="12359",vwap="19"),received_at=self.now)
        self.assertEqual(("NO_VERIFIED_TRADE",()),(wrong.status,wrong.quotes))
        work=DecisionWorkset(self.scope,frozenset({self.symbol}),frozenset(),frozenset(),frozenset())
        self.rt=IsolatedKRSessionRuntime(gateway=self.g,cash_gate=self.buy,
            protection_window=window(self.scope,"protection_day"),entry_window=None,workset=work,clock=lambda:self.now,writer_term=1)
        self.rt._inbox.initialize_pb1_symbols(work,capacity_per_symbol=4,term=1)
        self.rt._native_quote_fence.bind(self.ws_gate,self.ws_owner)
        self.assertFalse(self.rt._native_quote_fence.current(oldquote.event))
        native=self.fresh(5)
        cal=calendar(self.scope)
        with pytest.MonkeyPatch.context() as mp:
            api=fake_api(mp,self.scope,payload(cal,self.symbol))
            runner._NATIVE_CACHE.clear()
            try:source=capture_future_runner(api,scope=self.scope,symbol=self.symbol,cycle=self.ident.lifecycle_id,
                calendar=cal,clock=lambda:self.now,api_module=kw)
            finally:runner._NATIVE_CACHE.clear()
        self.assertEqual(1,api.session.request.call_count)
        self.assertEqual((date(2026,12,24),date(2026,12,28),33.0),(source.calendar.entry_date,source.calendar.post_entry_date,
            max(x["high"] for x in source.proof.rows)))
        m=KRFutureRunnerFixture(old,runtime=self.rt,scope=self.scope,source=source,native_balance=native)
        self.manager=m
        # Expose the historical/current boundary separately, no silent
        # generic audit status while establishing this exact positive fixture.
        with self.engine.begin() as c:historical=m.chain(c,current=False)[0]
        self.assertEqual(old_ledger.digest,historical.digest)
        from hashlib import sha256
        self.assertEqual(sha256(self.scope.account.encode()).hexdigest(),native.account_scope)
        self.assertTrue(m.raw_balance_current(self.custody()))
        with self.engine.begin() as c:current=m.chain(c,current=True)[0]
        prior=m.read_current();self.assertEqual(current,prior)
        self.assertEqual(("KR_TYPED_PREFIX_AUDIT_ONLY",None,5,("PROFIT_DEFENSE_PARTIAL","RUNNER_FINAL")),
            (prior.status,prior.next_stage,prior.holding,prior.eligible_runner))
        self.assertEqual(old_ledger.digest,prior.digest)
        for bad in (replace(source,raw_digest="e"*64),replace(source,observed=source.observed-timedelta(days=1)),
                replace(source,calendar=replace(cal,entry_date=date(2026,12,23)))):
            m.source=bad;self.assertEqual("KR_TYPED_PREFIX_UNPROVEN",m.read_current().status)
        m.source=source
        for bad_balance in (replace(native,rows_sha256="d"*64),replace(native,account_scope=self.scope.account)):
            m.native_balance=bad_balance
            self.assertFalse(m.raw_balance_current(self.custody()))
            self.assertEqual("KR_TYPED_PREFIX_UNPROVEN",m.read_current().status)
        m.native_balance=native
        self.assertEqual(prior,m.read_current())
        captures={};receivers={}
        with m.installed():
            for stage,mark,holding,qty,remaining in (("PROFIT_DEFENSE_PARTIAL",29,5,2,3),("RUNNER_FINAL",26,3,3,0)):
                spec=FUTURE_SPECS[stage];prior=m.read_current()
                self.assertIn(stage,prior.eligible_runner)
                pure=runner.evaluate_kr_v3_runner(contract=self.base,stage_states=prior.states,
                    position=m.position_for(spec,holding),verified_entry_price=25,executable_price=mark,
                    holding_qty=holding,orderable_qty=holding,completed_daily=list(source.proof.rows),
                    completed_daily_source="kis",today=self.scope.trading_date,unresolved_sell=False)
                self.assertEqual(("ACTIVE_RUNNER",stage,qty,False),(pure["action"],pure["stage"],pure["qty"],pure["order_authorized"]))
                claim,hp,snapshot=self.current_price(mark,mark+1,12360 if holding==5 else 12361,holding)
                self.assertTrue(self.rt._native_quote_fence.current(claim.item.event))
                identity=m.identity(spec)
                self.assertEqual("FIXTURE_TYPED_DOWNSTREAM_ONLY",self.g.reserve_sell(scope=self.scope,identity=identity,symbol=self.symbol,
                    attempt_id="raw-"+stage,client_order_key="raw-key-"+stage,qty=qty,writer_term=1,
                    custody_snapshot_id=snapshot,verified_fresh_custody=True).status)
                out=m.reserve_stage(spec,claim,hp,snapshot)
                self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",qty,identity),(out.status,out.qty,out.identity))
                with self.engine.connect() as c:
                    proof=one(c,self.rt._sell.outcomes,attempt_id=spec.attempt)["native_kr_proof"]
                    bound=one(c,m.bindings,attempt_id=spec.attempt)
                self.assertEqual(("KR_PB1_NATIVE_PROTECTION_V2",self.base["sha256"],prior.digest),
                    (proof["kind"],proof["contract_sha"],proof["stage_ledger_digest"]))
                self.assertEqual(source.sha256,json.loads(bound["body"])["completed_source_sha"])
                ex=StageExecutionFixture(m,spec);receivers[stage]=ex
                # Source change / forged prefix / prior date substitution
                # cannot create an alternate native intent.
                m.source=replace(source,raw_digest="f"*64)
                self.assertIsNone(ex.preio.arm_selected(spec.attempt,snapshot))
                m.source=source
                self.assertIsNone(self.rt.arm_sell(identity=identity,symbol=self.symbol,attempt_id=spec.attempt,writer_term=1,
                    custody_snapshot_id=snapshot,verified_fresh_quote=True))
                permit=ex.preio.arm_selected(spec.attempt,snapshot);self.assertIsNotNone(permit)
                self.assertEqual("FAKE_ACK_OBSERVED",ex.preio.dispatch_selected(permit,self.transport))
                self.assertEqual("PERMIT_INVALID_OR_SPENT",ex.preio.dispatch_selected(permit,self.transport))
                native_ack,book=self.sources(spec,out,mark);m.acks[stage]=native_ack;m.books[stage]=book
                self.assertEqual(1 if holding==5 else 2,len(book.rows))
                order=dict(identity=identity,symbol=self.symbol,attempt_id=spec.attempt,client_key=spec.client)
                self.assertEqual("ACK_BOUND_NO_DISPATCH",ex.receipts.bind_sell_ack(**order,receipt=native_ack))
                self.assertEqual("KR_TYPED_PREFIX_UNPROVEN",m.read_current().status)
                self.now+=timedelta(seconds=2)
                rr=ex.receipts.receive_sell(**order,broker_order_no=spec.odno,book=book)
                self.assertEqual("APPLIED",ex.receipts.drain_sell(rr))
                self.assertEqual("APPLIED",ex.receipts.drain_sell(rr))
                h=self.custody();self.assertEqual((remaining,True),(h["holding"],h["uncertain"]))
                m.closed[stage]=FillCapture(rr,book,native_ack,self.now,h["snapshot_id"],h["revision"]);captures[stage]=rr
                self.assertEqual("KR_TYPED_PREFIX_UNPROVEN",m.read_current().status)
                m.native_balance=self.fresh(remaining)
                live=m.read_current()
                self.assertEqual(("KR_TYPED_PREFIX_AUDIT_ONLY",remaining),(live.status,live.holding))
                self.assertFalse(live.order_authorized);self.assertFalse(live.stage_authorized)
            self.assertEqual((),live.eligible_runner)
            self.assertEqual(set(("TP1","TP2","TP3","PROFIT_DEFENSE_PARTIAL","RUNNER_FINAL")),set(live.states))
            self.assertEqual("APPLIED",receivers["PROFIT_DEFENSE_PARTIAL"].receipts.drain_sell(captures["PROFIT_DEFENSE_PARTIAL"]))
            with self.engine.connect() as c:
                self.assertEqual(oldrows,{s:one(c,self.g.actions,action_key=old.identity(spec).action_key)
                    for s,spec in old.stage_specs().items()})
                self.assertEqual(6,self.count(self.g.actions))
                self.assertEqual([("BUY",10,Decimal(250)),("SELL",1,Decimal(28)),("SELL",2,Decimal(54)),
                    ("SELL",2,Decimal(56)),("SELL",2,Decimal(58)),("SELL",3,Decimal(78))],
                    sorted(c.execute(sa.select(applications.c.side,applications.c.applied_qty,applications.c.applied_notional)).all()))
                ledger=read_stage_ledger(c,self.g,scope=self.scope,symbol=self.symbol,cycle=self.ident.lifecycle_id,
                    native_lifecycle=self.fixture_native_lifecycle,portfolio_epoch="portfolio-A",contract_sha=self.base["sha256"],
                    outcomes=self.rt._sell.outcomes,events=self.rt._inbox.events,include_runner=True)
            self.assertEqual("KR_NATIVE_STAGE_ORIGINAL_PROPOSAL_UNPROVEN",ledger.status)
        self.assertEqual(["a",ATTEMPT,"keep-tp2","keep-tp3","keep-profit_defense_partial","keep-runner_final"],self.transport.requests)
        self.assertEqual(1,api.session.request.call_count)
        print("KR_FUTURE_NATIVE_RUNNER_FIXTURE",json.dumps(dict(old_entry_date="2026-12-24",current="2026-12-29",
            completed_post_entry_daily="2026-12-28",old_tp1=2,old_tp2=2,old_tp3=1,old_remaining=5,
            native_runner_partial=2,native_runner_final=3,new_remaining=0,actual_fake_sell_posts=5,real_orders=0,
            old_stage_rows_not_restamped=True,former_same_day_hold_preserved=True,additional_native_gets=0,
            real_source_authority=False,stage_authorized=False),sort_keys=True))
