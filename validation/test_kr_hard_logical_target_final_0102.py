"""Validation-only selected logical KR hard target with exact original
two-leg native settlement base and controlled adverse continuations."""
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from decimal import Decimal
import os
from time import monotonic
import sqlalchemy as sa
import test_owned_kr_session_driver as k
from trader.settlement.core import SettlementConflict,canonical_settlement_key,_evidence_id
from threading import Barrier
from unittest.mock import patch
from trader.settlement.schema import applications,evidence
from trader.compact_core_v4.settlement_inbox import _decode_sell_receipt
from test_kr_hard_logical_target_base0_0102 import ActualHardLogicalTargetIntermediate,CASE,canonical
from trader.compact_core_v4.holding_ownership import BrokerHolding,OwnershipWitness,verify_holdings

FINAL=os.environ["KR_HARD_LOGICAL_FINAL_CASE"]
class ActualHardLogicalFinal(ActualHardLogicalTargetIntermediate):
    def rows_for(self,shape):
        if shape=="residual3":return tuple(k.CustodyRow(s,7,3) if s==self.target else k.CustodyRow(s,10,10) for s in self.h.symbols)
        if shape=="unknown_first":return tuple(k.CustodyRow(s,10,10) for s in self.h.symbols)
        return super().rows_for(shape)
    def cash_revision(self):
        h=self.h
        with h.engine.connect() as db:return db.execute(sa.select(h.buy.cash.c.revision).where(h.buy.cash.c.market=="KR")).scalar_one()
    def check_pending(self,d):
        with self.h.engine.connect() as db:self.assertEqual("PENDING",db.execute(sa.select(self.h.g.receipts.c.state).where(self.h.g.receipts.c.digest==d)).scalar_one())
    def no_apply(self,d,reason):
        before=self.economic_snapshot()
        try:self.rt.receipts.drain_sell(d)
        except SettlementConflict as e:self.assertEqual(reason,str(e))
        else:self.fail("unproven selected continuation applied")
        self.assertEqual(before,self.economic_snapshot());self.check_pending(d)
    def receipt_raw_negative(self,d):
        with self.h.engine.connect() as db:r=db.execute(sa.select(self.h.g.receipts).where(self.h.g.receipts.c.digest==d)).mappings().one()
        body,identity,obs,attempt,physical=_decode_sell_receipt(r,d);before=self.economic_snapshot()
        try:self.rt.receipts.sell.receive(identity=identity,symbol=physical["symbol"],attempt_id=attempt,
                observation=obs,authoritative_fill=True)
        except SettlementConflict as e:self.assertEqual("KR_HARD_TARGET_RECEIPT_UNPROVEN",str(e))
        else:self.fail("selected raw observation bypassed original native book proof")
        self.assertEqual(before,self.economic_snapshot());self.check_pending(d)
    def receipt_observation(self,d):
        with self.h.engine.connect() as db:r=db.execute(sa.select(self.h.g.receipts).where(self.h.g.receipts.c.digest==d)).mappings().one()
        return _decode_sell_receipt(r,d)[2]
    def scratch_pair(self,d,*,both):
        # Isolated corruption only. NO economic application or ledger change.
        o=self.receipt_observation(d);key=canonical_settlement_key(o);eid=_evidence_id(o)
        fields={f:getattr(o,f) for f in ("env","market","account_scope","trading_epoch_id","strategy_owner","position_cycle_id","client_order_key","broker_trade_date","exchange","side","currency")}
        with self.h.engine.begin() as db:
            self.assertEqual(1,db.execute(applications.insert().values(**fields,settlement_key=key,requested_qty=o.requested_qty,
                applied_qty=0,applied_notional=Decimal(0),priced_qty=0,price_status="PRICE_PENDING",settlement_status="QUANTITY_PENDING")).rowcount)
            if both:self.assertEqual(1,db.execute(evidence.insert().values(**fields,evidence_id=eid,settlement_key=key,
                broker_order_no=o.broker_order_no,evidence_type=o.evidence_type,evidence_digest=o.evidence_digest,
                confirmed_cumulative_qty=o.cumulative_qty,execution_price=o.execution_price,execution_qty=o.execution_qty)).rowcount)
        try:self.no_apply(d,"KR_HARD_TARGET_PENDING_REPLAY_UNPROVEN" if both else "KR_HARD_TARGET_INSERTION_UNPROVEN")
        finally:
            with self.h.engine.begin() as db:
                if both:self.assertEqual(1,db.execute(evidence.delete().where(evidence.c.evidence_id==eid)).rowcount)
                self.assertEqual(1,db.execute(applications.delete().where(applications.c.settlement_key==key)).rowcount)
        self.check_pending(d)
    def same_pending_race(self,d):
        # Both exact original drain invocations reach settle_atomic only after
        # the original PENDING read/decode. No fake INSERT result or row state.
        import trader.compact_core_v4.settlement_inbox as inbox
        original=inbox.settle_atomic;both=Barrier(2,timeout=5);entered=[]
        def wait(*args,**kwargs):
            entered.append(1);both.wait();return original(*args,**kwargs)
        def drain():
            try:return self.rt.receipts.drain_sell(d)
            except SettlementConflict as e:return str(e)
        with patch.object(inbox,"settle_atomic",wait),ThreadPoolExecutor(max_workers=2,thread_name_prefix="actual-same-pending") as pool:
            futures=[pool.submit(drain) for _ in range(2)];result=[f.result(timeout=10) for f in futures]
        self.assertEqual(2,len(entered));self.assertEqual(["APPLIED","KR_HARD_TARGET_PENDING_REPLAY_UNPROVEN"],sorted(result))
        before=self.economic_snapshot();self.assertEqual("APPLIED",self.rt.receipts.drain_sell(d));self.assertEqual(before,self.economic_snapshot())
    def ack(self,selected,broker,*,negative=False):
        h=self.h;out=selected["out"]
        if negative:
            before=self.economic_snapshot()
            try:self.rt.receipts.sell.bind_ack(identity=out.identity,symbol=selected["symbol"],attempt_id=selected["attempt"],
                    client_key=selected["client"],broker_order_no=broker,exchange="KRX",proof_digest="f"*64,authoritative_ack=True)
            except SettlementConflict as e:self.assertEqual("KR_RETAINED_ORIGINAL_ACK_REQUIRED",str(e))
            else:self.fail("selected generic ACK accepted without retained original")
            self.assertEqual(before,self.economic_snapshot())
        self.assertEqual(selected["client"],h.ack(out.identity,selected["symbol"],selected["attempt"],broker))
    def one_good_receipt(self,selected,broker,qty,*,raw_negative=False):
        d=self.historical_receipt(selected,broker,qty);self.check_pending(d)
        if raw_negative:self.receipt_raw_negative(d)
        self.assertEqual("APPLIED",self.rt.receipts.drain_sell(d))
        before=self.economic_snapshot();self.assertEqual("APPLIED",self.rt.receipts.drain_sell(d));self.assertEqual(before,self.economic_snapshot())
        return d
    def sibling_historical(self,sibling):
        self.ack(sibling,"0000000703")
        for q in (4,10):self.one_good_receipt(sibling,"0000000703",q)
    def fresh_residual(self,shape="residual7"):
        self.set_now(self.h.t.now+timedelta(seconds=1))
        with ThreadPoolExecutor(max_workers=1,thread_name_prefix="selected-residual-source") as pool:
            fut,before,active,_=self.begin_poll(pool,shape);rr=self.end_poll(fut,before)
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",dict(rr.outcomes)[self.target])
        if shape=="residual7":proof=self.exact_residual_holdings()
        else:
            h=self.h;g=h.g
            with h.engine.connect() as db:
                actual=db.execute(sa.select(g.binding.c.symbol,g.binding.c.owner,g.binding.c.lifecycle,g.custody.c.holding).select_from(
                    g.binding.join(g.custody,sa.and_(g.binding.c.market==g.custody.c.market,g.binding.c.account==g.custody.c.account,
                        g.binding.c.symbol==g.custody.c.symbol))).where(g.binding.c.market=="KR",g.binding.c.account==h.account,
                            g.binding.c.epoch==self.scope.epoch,g.binding.c.symbol.in_(h.symbols))).all()
            self.assertEqual({s:7 if s==self.target else 10 for s in h.symbols},{x.symbol:x.holding for x in actual})
            proof=verify_holdings(scope=self.scope,broker_rows=tuple(BrokerHolding(self.scope,r.symbol,r.holding,r.orderable) for r in self.current_rows),
                ledger_rows=tuple(OwnershipWitness(self.scope,x.symbol,x.owner,x.lifecycle,x.holding) for x in actual),
                broker_snapshot_complete=True,ledger_scope_verified=True)
            self.assertTrue(proof.account_proven);self.assertEqual(frozenset(h.symbols),proof.pb1_symbols)
        self.bind_current(self.target,proof);self.bind_current(self.sibling,proof)
    def test_actual_logical_hard_final(self):
        self.assertEqual("lower_orderable",CASE);self.assertIn(FINAL,("normal","late_prior_conflict","lower_residual","prior_tamper","active_final","first_unknown","projection_faults"))
        h=self.h;g=h.g;began=monotonic();cash0=self.cash_revision();self.initial();first,first_marker=self.first()
        if FINAL=="first_unknown":
            prior=self.target_state(first["attempt"]);self.assertEqual(("UNCERTAIN",10,None,None,first["attempt"]),prior["action"])
            with ThreadPoolExecutor(max_workers=1,thread_name_prefix="unknown-first-source") as pool:
                fut,before,active,_=self.begin_poll(pool,"unknown_first");rr=self.end_poll(fut,before)
            self.assertEqual("BALANCE_ACTIVE_ATTEMPT",dict(rr.outcomes)[self.target]);self.assertNotIn(self.target,dict(rr.snapshots))
            proof=self.exact_holdings();self.bind_current(self.sibling,proof)
            self.push_target();denied=self.finish_target();self.inspect(denied,"CUSTODY_UNPROVEN",qty=0,armed=False)
            self.assertEqual([first["attempt"]],self.target_fake.requests);self.assertEqual(prior,self.target_state(first["attempt"]))
            sibling=self.sibling_send();self.assertEqual("STOPPED",self.driver.stop(timeout=10).status);self.sibling_historical(sibling)
            self.assertEqual(10,self.custody()[self.target]["holding"]);self.assertEqual(prior,self.target_state(first["attempt"]))
            self.assertEqual(1,h.count(applications));self.assertEqual(2,h.count(evidence));self.assertEqual(2,h.count(g.receipts))
            self.assertEqual(cash0+2,self.cash_revision())
            return self.output(began,first,None,sibling,"first_unknown_no_continuation")
        self.settle(first,"0000000701")
        first_st=self.target_state(first["attempt"])
        self.assertEqual(("PARTIALLY_SATISFIED",10,3,7,None),first_st["action"])
        if FINAL in ("lower_residual","prior_tamper"):
            self.fresh_residual("residual3" if FINAL=="lower_residual" else "residual7")
            old_app=None
            if FINAL=="prior_tamper":
                with h.engine.begin() as db:
                    old_app=dict(db.execute(sa.select(applications)).mappings().one())
                    self.assertEqual(1,db.execute(applications.update().where(applications.c.settlement_key==old_app["settlement_key"]).values(applied_notional=Decimal(283))).rowcount)
            try:
                self.push_target();deny=self.finish_target()
                self.assertIsNotNone(deny["out"])
                self.assertTrue(deny["out"].status.startswith("KR_HARD_TARGET_"));self.assertFalse(deny["armed"]);self.assertIsNone(deny["dispatch"])
                self.assertEqual([first["attempt"]],self.target_fake.requests)
                self.assertEqual(dict(reservation=None,attempt=None,journal=None,ack=False,outcome=None,action=None,receipts=0),self.target_state(deny["attempt"]))
                self.assertEqual(first_st,self.target_state(first["attempt"]))
            finally:
                if old_app is not None:
                    with h.engine.begin() as db:self.assertEqual(1,db.execute(applications.update().where(
                        applications.c.settlement_key==old_app["settlement_key"]).values(applied_notional=old_app["applied_notional"],updated_at=old_app["updated_at"])).rowcount)
            sibling=self.sibling_send();self.assertEqual("STOPPED",self.driver.stop(timeout=10).status);self.sibling_historical(sibling)
            self.assertEqual(7,self.custody()[self.target]["holding"]);self.assertEqual(first_st,self.target_state(first["attempt"]))
            self.assertEqual(2,h.count(applications));self.assertEqual(4,h.count(evidence));self.assertEqual(4,h.count(g.receipts))
            self.assertEqual(cash0+4,self.cash_revision())
            return self.output(began,first,None,sibling,deny["out"].status)
        if FINAL=="active_final":
            self.fresh_residual();self.push_target("final")
            attempt="target-"+CASE+"-"+str(h.wave);before=self.target_state(attempt)
            self.assertEqual("POSSIBLE_SEND",before["journal"]);self.assertEqual(("UNCERTAIN",10,None,None,attempt),before["action"])
            with ThreadPoolExecutor(max_workers=1,thread_name_prefix="selected-active-final-poll") as pool:
                fut,prior,active,_=self.begin_poll(pool,"residual7")
                try:
                    self.gate.set();r=self.finish_target()
                    self.inspect(r,"LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",qty=7,armed=True,dispatch="FINAL_BALANCE_NO_TRANSPORT_RECORDED")
                    self.assertEqual(before|{"journal":"PROVEN_NO_TRANSPORT_BALANCE"},self.target_state(attempt))
                    self.assertEqual([first["attempt"]],self.target_fake.requests)
                finally:self.poll_release.set()
                rr=self.end_poll(fut,prior);self.assertEqual("BALANCE_ACTIVE_ATTEMPT",dict(rr.outcomes)[self.target])
            ident=r["out"].identity
            self.assertEqual("KR_HARD_TARGET_LOCAL_RETRY_UNSUPPORTED",self.rt.retire_balance_no_send(identity=ident,symbol=self.target,attempt_id=attempt,client_key=r["client"]))
            self.bind_current(self.sibling,self.exact_residual_holdings())
            sibling=self.sibling_send();self.assertEqual("STOPPED",self.driver.stop(timeout=10).status);self.sibling_historical(sibling)
            self.assertEqual(7,self.custody()[self.target]["holding"]);self.assertEqual(before|{"journal":"PROVEN_NO_TRANSPORT_BALANCE"},self.target_state(attempt))
            self.assertEqual(2,h.count(applications));self.assertEqual(4,h.count(evidence));self.assertEqual(4,h.count(g.receipts))
            self.assertEqual(cash0+4,self.cash_revision())
            return self.output(began,first,dict(symbol=self.target,out=r["out"],attempt=attempt,client=r["client"],qty=7),sibling,"active_final_no_transport_retained")
        second,second_marker=self.next_target(first);sibling=self.sibling_send()
        self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        self.set_now(h.t.now+timedelta(seconds=40))  # historical receipt not current quote/source permission
        self.ack(second,"0000000702",negative=True);self.sibling_historical(sibling)
        # First leg exact native terminal replay after the new source/owner
        # stopped and its original deadline expired remains historical only.
        before=self.economic_snapshot();replay=self.historical_receipt(first,"0000000701",3)
        self.assertEqual("APPLIED",self.rt.receipts.drain_sell(replay));self.assertEqual(before,self.economic_snapshot())
        if FINAL=="late_prior_conflict":
            with h.engine.connect() as db:j=db.execute(sa.select(g.dispatch_journal).where(g.dispatch_journal.c.attempt_id==first["attempt"])).mappings().one()
            from datetime import datetime
            raw=h.native_book(self.target,"0000000701",3,3,300,100,submit_time=datetime.fromisoformat(j["kr_native_intent"]["submitted_at"]))
            d=self.rt.receipts.receive_sell(identity=first["out"].identity,symbol=self.target,attempt_id=first["attempt"],
                client_key=first["client"],broker_order_no="0000000701",book=raw)
            self.check_pending(d);before=self.economic_snapshot()
            try:self.rt.receipts.drain_sell(d)
            except SettlementConflict as e:prior_reason=str(e)
            else:self.fail("contradictory prior native full amount applied")
            self.assertEqual(before,self.economic_snapshot());self.check_pending(d)
            second_d=self.historical_receipt(second,"0000000702",4);self.check_pending(second_d)
            self.scratch_pair(second_d,both=True)
            self.no_apply(second_d,"KR_HARD_TARGET_PRIOR_ECONOMICS_UNPROVEN")
            self.assertEqual(7,self.custody()[self.target]["holding"])
            self.assertEqual(2,h.count(applications));self.assertEqual(4,h.count(evidence));self.assertEqual(6,h.count(g.receipts))
            self.assertEqual(cash0+4,self.cash_revision())
            return self.output(began,first,second,sibling,prior_reason+" / later_second_PENDING")
        if FINAL=="projection_faults":
            partial_d=self.historical_receipt(second,"0000000702",4);self.check_pending(partial_d)
            self.receipt_raw_negative(partial_d);self.scratch_pair(partial_d,both=False);self.scratch_pair(partial_d,both=True)
            self.same_pending_race(partial_d)
        else:self.one_good_receipt(second,"0000000702",4,raw_negative=True)
        partial=self.target_state(second["attempt"])
        self.assertEqual(("PARTIALLY_SATISFIED",10,7,3,second["attempt"]),partial["action"])
        self.assertEqual((7,4,False),partial["reservation"]);self.assertEqual(3,self.custody()[self.target]["holding"])
        if FINAL=="projection_faults":
            full_d=self.historical_receipt(second,"0000000702",7);self.check_pending(full_d)
            o=self.receipt_observation(partial_d);eid=_evidence_id(o)
            with h.engine.begin() as db:
                old=db.execute(sa.select(evidence).where(evidence.c.evidence_id==eid)).mappings().one()
                self.assertIsNone(old["execution_qty"])
                self.assertEqual(1,db.execute(evidence.update().where(evidence.c.evidence_id==eid).values(execution_qty=777)).rowcount)
            try:self.no_apply(full_d,"KR_HARD_TARGET_INSERTION_UNPROVEN")
            finally:
                with h.engine.begin() as db:self.assertEqual(1,db.execute(evidence.update().where(evidence.c.evidence_id==eid).values(execution_qty=old["execution_qty"])).rowcount)
            self.assertEqual("APPLIED",self.rt.receipts.drain_sell(full_d))
        else:self.one_good_receipt(second,"0000000702",7)
        final=self.target_state(second["attempt"])
        self.assertEqual(("SATISFIED",10,10,0,None),final["action"]);self.assertEqual(("FILLED",7,True),final["attempt"])
        self.assertEqual((7,7,True),final["reservation"]);self.assertEqual(0,self.custody()[self.target]["holding"])
        for selected,broker,qty in ((first,"0000000701",3),(second,"0000000702",7)):
            before=self.economic_snapshot();d=self.historical_receipt(selected,broker,qty)
            self.assertEqual("APPLIED",self.rt.receipts.drain_sell(d));self.assertEqual(before,self.economic_snapshot())
        self.assertEqual(first_marker,self.marker(first["out"].identity,first["attempt"]))
        self.assertEqual(second_marker,self.marker(second["out"].identity,second["attempt"]))
        self.assertEqual((2,3,3,3,3,6,3,6),(h.count(g.actions),h.count(g.attempts),h.count(g.reservations),h.count(g.dispatch_journal),h.count(g.ack_bindings),h.count(g.receipts),h.count(applications),h.count(evidence)))
        self.assertEqual(cash0+6,self.cash_revision());self.assertEqual([("SELL",3,Decimal(282)),("SELL",7,Decimal(658)),("SELL",10,Decimal(940))],
            sorted((s,q,Decimal(v)) for s,q,v in self.applications_exact()))
        self.output(began,first,second,sibling,"both_exact_legs_settled_with_insertion_replay_race_faults" if FINAL=="projection_faults" else "both_exact_legs_settled")
    def output(self,began,first,second,sibling,outcome):
        h=self.h;g=h.g;target=self.custody()[self.target];peer=self.custody()[self.sibling]
        self.assertEqual(0,peer["holding"]);self.assertTrue(all(self.custody()[s]["holding"]==10 for s in h.symbols if s not in (self.target,self.sibling)))
        self.assertEqual([],self.errors)
        with h.engine.connect() as db:pending=db.execute(sa.select(sa.func.count()).select_from(g.receipts).where(g.receipts.c.state=="PENDING")).scalar_one()
        print("KR_HARD_LOGICAL_FINAL "+canonical(dict(case=FINAL,holds=self.load,candidates=len(self.source.health()),outcome=outcome,
            first=self.target_state(first["attempt"]),second=None if second is None else self.target_state(second["attempt"]),
            target_holding=target["holding"],sibling_holding=peer["holding"],target_fake=len(self.target_fake.requests),sibling_fake=1,
            economics=self.applications_exact(),pending=pending,receipt_rows=h.count(g.receipts),evidence_rows=h.count(evidence),
            native_minute_gets=len(self.http),source_observations=self.source_observations,sibling_postfake_ms=h.signal_ms[-1],
            whole_ms=(monotonic()-began)*1000,actual_orders=0,source_auth=False,production=False)))
