"""Actual original held KR native hard SELL and physical account poll
boundaries, 5/10/15 held + 8 actual native-shaped minute source candidates.
No policy changes, real orders, broker auth or operating state."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime,timedelta
from decimal import Decimal
from threading import Event,Lock
from time import monotonic
from hashlib import sha256
import os
import sqlalchemy as sa
import test_owned_kr_session_driver as k
from test_kr_owner_source_mixed_version_baseline_0102 import ActualOwnerSourceBaseline,MODE,NAMES,TARGET,canonical
from trader.compact_core_v4.decision_events import Lane,ClockSource
from trader.compact_core_v4.holding_ownership import BrokerHolding,OwnershipWitness,verify_holdings
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.settlement.schema import applications,evidence

CASE=os.environ["KR_HARD_BALANCE_CASE"]
ACTIVE=("active_reserve","active_arm","active_final")
MODES=("before_control",*ACTIVE,"after_same","already_lost_ack","lower_orderable","lower_recover","lower_holding_restore","omitted")

class ActualKRHardBalancePoll(ActualOwnerSourceBaseline):
    def setUp(self):
        super().setUp();self.assertEqual("normal",MODE);self.assertIn(CASE,MODES)
        self.target=self.h.symbols[0];self.sibling=self.h.symbols[1]
        self.target_fake=FakeTransport("lost_ack");self.target_rows=[];self.target_error=None
        self.button=Event();self.stage=Event();self.gate=Event();self.addCleanup(self.gate.set)
        self.poll_enter=Event();self.poll_release=Event();self.addCleanup(self.poll_release.set)
        self.control_boundary=None;self.current_rows=None;self.source_observations=[];self.target_mode="ordinary"
        self.assertEqual("NEW",self.driver._state);self.driver._evaluate=self.evaluate_native
        self.target_lock=Lock()
    def native_target(self,claim):
        h=self.h;ev=claim.item.event
        self.assertEqual(self.target,ev.symbol);self.assertEqual(ClockSource.NATIVE_EXCHANGE,ev.clock_source)
        self.assertEqual(1,(ev.observed_at-ev.source_at).total_seconds())
        attempt="target-"+CASE+"-"+str(h.wave);client="client-"+attempt
        args=h.witnesses[self.target]|dict(native_mark=float(claim.item.quote.bid),native_tick_id="target-round-"+str(h.wave),
            attempt_id=attempt,client_order_key=client,custody_snapshot_id=h.snaps[self.target])
        start=monotonic();out=None;permit=None;dispatch=None
        def wait(boundary):
            if self.control_boundary==boundary:
                self.stage.set();self.assertTrue(self.gate.wait(15))
        try:
            wait("reserve")
            out=self.rt.reserve_pb1_protection(claim,**args)
            if out.status=="LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED":
                wait("arm")
                permit=self.rt.arm_sell(identity=out.identity,symbol=self.target,attempt_id=attempt,writer_term=1,
                    custody_snapshot_id=h.snaps[self.target],verified_fresh_quote=True)
                if permit is not None:
                    wait("final")
                    dispatch=self.rt.dispatch_sell_fake(permit,self.target_fake,verified_fresh_quote=True)
                    self.assertEqual("PERMIT_INVALID_OR_SPENT",self.rt.dispatch_sell_fake(permit,self.target_fake,verified_fresh_quote=True))
            return out
        except BaseException as exc:self.target_error=repr(exc);raise
        finally:
            row=dict(wave=h.wave,attempt=attempt,client=client,claim=claim,out=out,armed=permit is not None,
                dispatch=dispatch,qty=None if out is None else out.qty,elapsed_ms=(monotonic()-start)*1000)
            with self.target_lock:self.target_rows.append(row)
            self.button.set()
    def evaluate_native(self,claim):
        if claim.item.event.symbol!=self.target or claim.item.quote.bid!=Decimal(94):return self.h.evaluate(claim)
        return self.native_target(claim)
    def initial(self):
        h=self.h;self.assertEqual((0,)*9,self.roots())
        self.assertTrue(self.driver.start());self.assertTrue(self.paused.wait(15));self.healthy_holds()
        self.release.set();self.assertTrue(self.target_seen.wait(15))
        h.until(lambda:all(r["offered"]==1 and not r["active"] for r in self.source.health().values()),seconds=20)
        self.assertEqual(8,len(self.entry_rows()));self.assertEqual(1,len(self.callbacks));self.assertEqual(16,len(self.http))
        self.assertTrue(all(x["durable"] and x["local"] for x in self.callbacks))
        self.assertEqual((0,)*9,self.roots());self.assertEqual([],h.fake.requests)
    def push_target(self,boundary=None):
        h=self.h;self.control_boundary=boundary;self.button.clear();self.stage.clear();self.gate.clear()
        h.wave+=1;self.set_now(h.t.now+timedelta(seconds=1));h.push(self.target,94)
        if boundary is not None:self.assertTrue(self.stage.wait(15),self.target_error)
    def finish_target(self):
        self.assertTrue(self.button.wait(15),self.target_error);self.assertIsNone(self.target_error)
        with self.target_lock:return self.target_rows[-1]
    def target_state(self,attempt):
        h=self.h;g=h.g
        with h.engine.connect() as db:
            def find(t):return db.execute(sa.select(t).where(t.c.attempt_id==attempt)).mappings().one_or_none()
            r=find(g.reservations);a=find(g.attempts);j=find(g.dispatch_journal);ack=find(g.ack_bindings)
            out=db.execute(sa.select(self.rt._sell.outcomes).where(self.rt._sell.outcomes.c.attempt_id==attempt)).mappings().one_or_none()
            action=None if a is None else db.execute(sa.select(g.actions).where(g.actions.c.action_key==a["action_key"])).mappings().one()
            receipt_count=db.execute(sa.select(sa.func.count()).select_from(g.receipts).where(g.receipts.c.attempt_id==attempt)).scalar_one()
        return dict(reservation=None if r is None else (r["requested"],r["filled"],r["terminal"]),
            attempt=None if a is None else (a["attempt_state"],a["cumulative_filled_qty"],a["authoritative"]),
            journal=None if j is None else j["status"],ack=ack is not None,outcome=None if out is None else out["qty"],
            action=None if action is None else (action["action_state"],action["target_qty"],action["cumulative_filled_qty"],action["remaining_target_qty"],action["active_attempt_id"]),
            receipts=receipt_count)
    def assert_pristine(self,attempt):
        self.assertEqual(dict(reservation=None,attempt=None,journal=None,ack=False,outcome=None,action=None,receipts=0),self.target_state(attempt))
        a=self.h.g.actions
        with self.h.engine.connect() as db:self.assertEqual(0,db.execute(sa.select(sa.func.count()).select_from(a).where(
            a.c.market=="KR",a.c.account_id==self.h.account,a.c.trading_epoch_id==self.scope.epoch,
            a.c.strategy_owner=="PB1",a.c.lifecycle_id=="cycle-"+self.target)).scalar_one())
    def rows_for(self,shape):
        rows=[]
        for s in self.h.symbols:
            if s==self.target and shape=="omitted":continue
            holding,orderable=(3,3) if s==self.target and shape=="holding3" else (10,3) if s==self.target and shape=="orderable3" else (10,10)
            rows.append(k.CustodyRow(s,holding,orderable))
        return tuple(rows)
    def begin_poll(self,pool,shape="same"):
        self.poll_enter.clear();self.poll_release.clear();self.current_rows=self.rows_for(shape)
        before=self.poll();self.assertIsNone(before["active_token"]);self.assertIsNotNone(before["verified_token"])
        old_custody=self.custody();rows=self.current_rows
        def read(scope):
            self.assertEqual(self.scope,scope);self.poll_enter.set();self.assertTrue(self.poll_release.wait(15))
            value=k.balance_fixture.witness(scope,self.h.account,self.h.t.now,rows)
            self.source_observations.append(dict(shape=shape,rows=value.rows_sha256,observed=value.observed_at.isoformat(),
                physical_rows=len(rows)))
            return value
        fut=pool.submit(self.rt.refresh_pb1_balance_source,read_balance=read)
        self.assertTrue(self.poll_enter.wait(15));active=self.poll()
        self.assertIsNotNone(active["active_token"]);self.assertEqual(active["active_token"],active["physical_token"])
        self.assertEqual((before["verified_token"],before["verified_source_digest"]),(active["verified_token"],active["verified_source_digest"]))
        self.assertEqual(old_custody,self.custody());return fut,before,active,old_custody
    def end_poll(self,fut,before):
        self.poll_release.set();r=fut.result(timeout=15);self.assertEqual("BALANCE_SOURCE_VERIFIED",r.source_status)
        p=self.poll();self.assertEqual((None,None,0),(p["active_token"],p["physical_token"],p["failures"]))
        self.assertEqual(r.source_token,p["verified_token"]);self.assertNotEqual(before["verified_token"],p["verified_token"])
        from trader.compact_core_v4.balance_custody_evidence import account_source_digest
        self.assertEqual(account_source_digest(self.scope,1,p["verified_token"],self.source_observations[-1]["observed"],self.source_observations[-1]["rows"]),p["verified_source_digest"])
        self.h.snaps.update(dict(r.snapshots));return r
    def exact_holdings(self):
        h=self.h;g=h.g;rows=self.current_rows;self.assertIsNotNone(rows)
        with h.engine.connect() as db:
            owned=db.execute(sa.select(g.binding.c.symbol,g.binding.c.owner,g.binding.c.lifecycle,g.custody.c.holding).select_from(
                g.binding.join(g.custody,sa.and_(g.binding.c.market==g.custody.c.market,g.binding.c.account==g.custody.c.account,
                    g.binding.c.symbol==g.custody.c.symbol))).where(g.binding.c.market=="KR",g.binding.c.account==h.account,
                        g.binding.c.epoch==self.scope.epoch,g.binding.c.symbol.in_(h.symbols))).all()
        self.assertEqual(self.load,len(owned));self.assertEqual(set(h.symbols),{x.symbol for x in owned})
        self.assertTrue(all(x.owner=="PB1" and x.lifecycle=="cycle-"+x.symbol and x.holding==10 for x in owned))
        proof=verify_holdings(scope=self.scope,
            broker_rows=tuple(BrokerHolding(self.scope,r.symbol,r.holding,r.orderable) for r in rows),
            ledger_rows=tuple(OwnershipWitness(self.scope,x.symbol,x.owner,x.lifecycle,x.holding) for x in owned),
            broker_snapshot_complete=True,ledger_scope_verified=True)
        self.assertTrue(proof.account_proven);self.assertIn(self.sibling,proof.pb1_symbols);return proof
    def bind_current(self,symbol,proof,*,allow_blocked=False):
        h=self.h
        hh=next((x for x in proof.proven if x.symbol==symbol),None)
        if hh is None:
            self.assertTrue(allow_blocked);h.witnesses[symbol]=h.witnesses[symbol]|dict(holdings=proof);return
        p=h.witnesses[symbol]["position"]|dict(qty=hh.quantity,orderable_qty=hh.orderable)
        h.witnesses[symbol]=h.witnesses[symbol]|dict(holdings=proof,position=p)
    def sibling_send(self):
        h=self.h;h.wave+=1;self.set_now(h.t.now+timedelta(seconds=1));h.push(self.sibling,94)
        h.until(lambda:len(h.fake.requests)==1 and any(w==h.wave and s==self.sibling and o.qty==10 for w,s,c,o in h.results),seconds=15)
        with h.lock:r=next(o for w,s,c,o in h.results if w==h.wave and s==self.sibling and o.qty==10)
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",r.status)
        return dict(symbol=self.sibling,out=r,attempt=r.attempt_id,client="client-"+r.attempt_id,qty=10)
    def settle(self,selected,broker):
        h=self.h;out=selected["out"];symbol=selected["symbol"];attempt=selected["attempt"];qty=selected["qty"]
        client=h.ack(out.identity,symbol,attempt,broker)
        self.assertEqual(selected["client"],client)
        pieces=(1,qty) if qty==3 else (4,qty);digests=[]
        with h.engine.connect() as db:j=db.execute(sa.select(h.g.dispatch_journal).where(h.g.dispatch_journal.c.attempt_id==attempt)).mappings().one()
        for filled in pieces:
            b=h.native_book(symbol,broker,qty,filled,filled*94,94,submit_time=datetime.fromisoformat(j["kr_native_intent"]["submitted_at"]))
            d=self.rt.receipts.receive_sell(identity=out.identity,symbol=symbol,attempt_id=attempt,client_key=client,broker_order_no=broker,book=b)
            def applied():
                with h.engine.connect() as db:return db.execute(sa.select(h.g.receipts.c.state).where(h.g.receipts.c.digest==d)).scalar_one()=="APPLIED"
            h.until(applied,seconds=15);self.assertEqual("APPLIED",self.rt.receipts.drain_sell(d));digests.append(d)
        self.assertEqual(2,len(set(digests)));return digests
    def inspect(self,row,status,*,qty=None,armed=None,dispatch=None):
        self.assertIsNotNone(row["out"]);self.assertEqual(status,row["out"].status)
        if qty is not None:self.assertEqual(qty,row["qty"])
        if armed is not None:self.assertEqual(armed,row["armed"])
        self.assertEqual(dispatch,row["dispatch"])
    def test_actual_hard_poll_boundaries(self):
        h=self.h;start=monotonic();self.initial();target_settle=None;old_target=None;special=[]
        def positive(qty):
            self.push_target();r=self.finish_target();self.inspect(r,"LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",qty=qty,armed=True,dispatch="FAKE_ACK_LOST")
            return dict(symbol=self.target,out=r["out"],attempt=r["attempt"],client=r["client"],qty=qty)
        if CASE=="before_control":
            target_settle=positive(10)
        else:
            with ThreadPoolExecutor(max_workers=1,thread_name_prefix="native-balance-poll") as pool:
                if CASE in ACTIVE:
                    boundary=CASE.removeprefix("active_");self.push_target(boundary)
                    attempt="target-"+CASE+"-"+str(h.wave);pre=self.target_state(attempt)
                    if boundary=="reserve":self.assert_pristine(attempt)
                    elif boundary=="arm":
                        self.assertEqual((10,0,False),pre["reservation"]);self.assertEqual("CREATED",pre["attempt"][0]);self.assertIsNone(pre["journal"])
                        self.assertEqual(("IN_FLIGHT",10,0,10,attempt),pre["action"])
                    else:
                        self.assertEqual((10,0,False),pre["reservation"]);self.assertEqual(("UNRESOLVED",None,False),pre["attempt"])
                        self.assertEqual("POSSIBLE_SEND",pre["journal"]);self.assertEqual(("UNCERTAIN",10,None,None,attempt),pre["action"])
                    self.assertEqual([],self.target_fake.requests)
                elif CASE=="already_lost_ack":
                    old_target=positive(10)
                shape={"lower_orderable":"orderable3","lower_recover":"orderable3","lower_holding_restore":"holding3","omitted":"omitted"}.get(CASE,"same")
                fut,before,active,old_custody=self.begin_poll(pool,shape)
                try:
                    if CASE in ACTIVE:
                        self.gate.set();r=self.finish_target();self.assertEqual(active,self.poll())
                        old_target=r
                        if CASE=="active_reserve":
                            self.inspect(r,"CUSTODY_UNPROVEN",qty=0,armed=False);self.assert_pristine(r["attempt"])
                        elif CASE=="active_arm":
                            self.inspect(r,"LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",qty=10,armed=False)
                            st=self.target_state(r["attempt"]);self.assertEqual((10,0,False),st["reservation"])
                            self.assertEqual("CREATED",st["attempt"][0]);self.assertIsNone(st["journal"]);self.assertFalse(st["ack"])
                            self.assertEqual(pre,st)
                        else:
                            self.inspect(r,"LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",qty=10,armed=True,dispatch="FINAL_BALANCE_NO_TRANSPORT_RECORDED")
                            st=self.target_state(r["attempt"]);self.assertEqual((10,0,False),st["reservation"])
                            self.assertEqual(("UNRESOLVED",None,False),st["attempt"]);self.assertEqual("PROVEN_NO_TRANSPORT_BALANCE",st["journal"]);self.assertFalse(st["ack"])
                            self.assertEqual(pre|{"journal":"PROVEN_NO_TRANSPORT_BALANCE"},st)
                        self.assertEqual([],self.target_fake.requests)
                    elif CASE=="already_lost_ack":
                        self.assertEqual(["target-"+CASE+"-"+str(h.wave)],self.target_fake.requests)
                        st=self.target_state(old_target["attempt"]);self.assertEqual(("UNRESOLVED",None,False),st["attempt"])
                        self.assertEqual("FAKE_ACK_LOST",st["journal"]);self.assertFalse(st["ack"])
                    self.assertEqual(old_custody,self.custody())
                finally:self.poll_release.set()
                rr=self.end_poll(fut,before);outcomes=dict(rr.outcomes);snapshots=dict(rr.snapshots)
                self.assertIn(self.sibling,snapshots);proof=self.exact_holdings();self.bind_current(self.sibling,proof)
                if CASE in ("active_arm","active_final","already_lost_ack"):
                    self.assertEqual("BALANCE_ACTIVE_ATTEMPT",outcomes[self.target]);self.assertNotIn(self.target,snapshots)
                    self.assertEqual(old_custody[self.target],self.custody()[self.target])
                    self.assertEqual(st,self.target_state(old_target["attempt"]))
                elif CASE in ("after_same","active_reserve"):
                    self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",outcomes[self.target]);self.bind_current(self.target,proof)
                    target_settle=positive(10)
                elif CASE in ("lower_orderable","lower_recover"):
                    self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",outcomes[self.target]);self.assertIn(self.target,snapshots)
                    target=self.custody()[self.target];self.assertEqual((10,3,False),(target["holding"],target["orderable"],target["uncertain"]))
                    # OLD native quantity witness + exact new snapshot is not authority.
                    self.push_target();r=self.finish_target();self.inspect(r,"KR_NATIVE_CUSTODY_CHANGED",qty=0,armed=False);self.assert_pristine(r["attempt"])
                    self.assertEqual([],self.target_fake.requests);special.append("old_qty10_denied_current_orderable3")
                    if CASE=="lower_recover":
                        fut,before,active,_=self.begin_poll(pool,"same");rr=self.end_poll(fut,before)
                        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",dict(rr.outcomes)[self.target]);proof=self.exact_holdings()
                        self.bind_current(self.sibling,proof);special.append("new_explicit_orderable10")
                    self.bind_current(self.target,proof);target_settle=positive(3 if CASE=="lower_orderable" else 10)
                elif CASE=="lower_holding_restore":
                    self.assertEqual("BROKER_LEDGER_HOLDING_MISMATCH",outcomes[self.target]);self.assertNotIn(self.target,snapshots)
                    target=self.custody()[self.target];self.assertEqual((10,10,True,"CUSTODY_MISMATCH"),(target["holding"],target["orderable"],target["uncertain"],target["uncertain_reason"]))
                    self.assertIn((self.target,"BROKER_LEDGER_QUANTITY_MISMATCH"),proof.blocked)
                    self.push_target();r=self.finish_target();self.inspect(r,"CUSTODY_UNPROVEN",qty=0,armed=False);self.assert_pristine(r["attempt"])
                    fut,before,active,_=self.begin_poll(pool,"same");rr=self.end_poll(fut,before);self.assertEqual("UNRESOLVED_CUSTODY_FENCE",dict(rr.outcomes)[self.target])
                    self.assertEqual(target,self.custody()[self.target]);proof=self.exact_holdings()
                    self.bind_current(self.target,proof);self.bind_current(self.sibling,proof)
                    self.push_target();r=self.finish_target();self.inspect(r,"CUSTODY_UNPROVEN",qty=0,armed=False);self.assert_pristine(r["attempt"])
                    self.assertEqual([],self.target_fake.requests);special.append("holding_mismatch_stays_unknown_after_restored_source")
                elif CASE=="omitted":
                    self.assertEqual("BALANCE_SYMBOL_MISSING",outcomes[self.target]);self.assertNotIn(self.target,snapshots)
                    self.assertEqual(old_custody[self.target],self.custody()[self.target]);self.assertIn((self.target,"LEDGER_WITHOUT_BROKER_HOLDING"),proof.blocked)
                    self.push_target();r=self.finish_target();self.inspect(r,"CUSTODY_UNPROVEN",qty=0,armed=False);self.assert_pristine(r["attempt"])
                    self.assertEqual([],self.target_fake.requests);special.append("omission_unknown_not_zero")
        sibling=self.sibling_send()
        digests=self.settle(sibling,"0000000521")
        if target_settle is not None:digests+=self.settle(target_settle,"0000000522")
        self.assertEqual(len(digests),len(set(digests)))
        self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        with h.engine.connect() as db:
            economics=sorted((s,int(q),str(v)) for s,q,v in db.execute(sa.select(applications.c.side,applications.c.applied_qty,applications.c.applied_notional)))
            self.assertEqual(sorted([("SELL",10,Decimal(940))]+([] if target_settle is None else [("SELL",target_settle["qty"],Decimal(94*target_settle["qty"]))])),
                sorted((s,q,Decimal(v)) for s,q,v in economics))
            self.assertTrue(db.execute(sa.select(h.buy.cash.c.uncertain).where(h.buy.cash.c.market=="KR")).scalar_one())
            custody={x["symbol"]:dict(x) for x in db.execute(sa.select(h.g.custody).where(h.g.custody.c.market=="KR",h.g.custody.c.account==h.account,h.g.custody.c.symbol.in_(h.symbols))).mappings()}
            self.assertEqual(set(h.symbols),set(custody))
            self.assertEqual(0,custody[self.sibling]["holding"])
            self.assertEqual(10-(0 if target_settle is None else target_settle["qty"]),custody[self.target]["holding"])
            self.assertTrue(all(custody[s]["holding"]==10 for s in h.symbols if s not in (self.target,self.sibling)))
        for selected in [sibling]+([] if target_settle is None else [target_settle]):
            st_final=self.target_state(selected["attempt"]);self.assertEqual((selected["qty"],selected["qty"],True),st_final["reservation"])
            self.assertTrue(st_final["ack"]);self.assertEqual(2,st_final["receipts"])
        self.assertEqual(len(digests),h.count(evidence));self.assertEqual(len(digests),h.count(h.g.receipts))
        if CASE in ("active_arm","active_final","already_lost_ack"):self.assertEqual(st,self.target_state(old_target["attempt"]))
        self.assertEqual(0 if CASE=="before_control" else 2 if CASE in ("lower_recover","lower_holding_restore") else 1,len(self.source_observations))
        valid=1+(target_settle is not None);old_active=int(CASE in ("active_arm","active_final","already_lost_ack"))
        self.assertEqual(valid+old_active,h.count(h.g.actions));self.assertEqual(valid+old_active,h.count(h.g.attempts))
        self.assertEqual(valid+old_active,h.count(h.g.reservations));self.assertEqual(valid+int(CASE in ("active_final","already_lost_ack")),h.count(h.g.dispatch_journal))
        self.assertEqual(valid,h.count(h.g.ack_bindings));self.assertEqual(valid,h.count(applications))
        self.assertEqual(int(target_settle is not None or CASE=="already_lost_ack"),len(self.target_fake.requests))
        with self.target_lock:records=[dict(attempt=x["attempt"],status=x["out"].status,qty=x["qty"],armed=x["armed"],dispatch=x["dispatch"],elapsed_ms=x["elapsed_ms"]) for x in self.target_rows]
        print("KR_HARD_ACTIVE_BALANCE "+canonical(dict(case=CASE,holds=self.load,candidates=len(NAMES),native_minute_gets=len(self.http),
            target=records,actual_target_fake=len(self.target_fake.requests),source_observations=self.source_observations,
            special=special,economics=economics,final_target_custody=(custody[self.target]["holding"],custody[self.target]["orderable"],custody[self.target]["uncertain"]),
            final_sibling_custody=(custody[self.sibling]["holding"],custody[self.sibling]["orderable"],custody[self.sibling]["uncertain"]),
            sibling_fake=1,receipts=len(digests),duplicates=len(digests),
            target_old_state=None if old_target is None else self.target_state(old_target["attempt"]),
            sibling_postfake_ms=h.signal_ms[-1],whole_ms=(monotonic()-start)*1000,
            source_auth=False,actual_orders=0,production=False)))
