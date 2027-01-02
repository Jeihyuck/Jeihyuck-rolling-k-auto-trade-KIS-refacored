"""Validation only: paired original/candidate US/KR native ordinary protective route after
newer physical account source loss. Exact fake transport, no KIS credentials,
no real order, no schema/product modification. Baseline characterization;
unchanged newer-symbol generation is a separate policy control, not labeled bug.
"""
from dataclasses import replace
from datetime import datetime,timedelta
import os,json
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
from threading import Event
from time import perf_counter
import unittest
import sqlalchemy as sa

import test_balance_poll as original
from trader.compact_core_v4.recovery_sources import CustodyRow,balance_rows_digest
from trader.compact_core_v4.holding_ownership import BrokerHolding,OwnershipWitness,verify_holdings
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.balance_custody_evidence import account_source_digest
from trader.settlement.schema import applications,evidence
from trader.execution_state import SemanticActionIdentity
from tests.compact_core_v4.test_us_hard_stop_protection import fixture as us_hard_fixture


class SourceLossCases:
    def _load_scope(self):
        self.n=int(os.environ["CC_V4_SOURCE_LOAD"]);self.assertIn(self.n,(5,10,15))
        self.fix=os.environ["CC_V4_US_SOURCE_FIX"]=="1";self.profile={}
        self._expand_fixture(self.n)
        self.assertEqual(self.n,len(self.ordinary))
        self.full_rows=tuple(CustodyRow(s,10,10) for s in sorted(self.ordinary))+(CustodyRow(self.dedicated,self.dedicated_qty,self.dedicated_qty),)
        self.calls=[]

    def _freeze_full_test_roster(self):
        inbox=self.rt0._inbox;k=inbox.key(self.source_scope,Lane.PB1_PROTECTION)
        # Only synthetic original fixture bootstrap before any events. The
        # original initialize method inserts a fresh lane; do not duplicate
        # its earlier one-/two-member test lane or mutate a live roster.
        with self.engine.begin() as c:
            self.assertEqual(0,c.execute(sa.select(sa.func.count()).select_from(inbox.events)).scalar_one())
            c.execute(inbox.symbols.delete().where(inbox.symbols.c.lane_key==k))
            self.assertEqual(1,c.execute(inbox.lanes.delete().where(inbox.lanes.c.key==k)).rowcount)
        inbox.initialize_pb1_symbols(self.work,capacity_per_symbol=4,term=1)

    def _market_rows(self):
        with self.engine.connect() as c:
            return {r["symbol"]:dict(r) for r in c.execute(sa.select(self.g.custody).where(
                self.g.custody.c.market==self.market,self.g.custody.c.account==self.account)).mappings()}
    def _poll(self):
        with self.engine.connect() as c:
            return dict(c.execute(sa.select(self.g.balance_poll_state).where(
                self.g.balance_poll_state.c.market==self.market,self.g.balance_poll_state.c.account==self.account)).mappings().one())
    def _econ(self):
        with self.engine.connect() as c:
            return {t.name:tuple(sorted(tuple(r) for r in c.execute(sa.select(t.c.attempt_id,t.c.requested,t.c.filled,t.c.terminal)).all()))
                if t is self.g.reservations else tuple(sorted(str(dict(r)) for r in c.execute(sa.select(t)).mappings().all()))
                for t in (self.g.reservations,self.g.actions,self.g.attempts,self.g.receipts,self.g.ack_bindings,applications,evidence,self.buy.reserved)}
    def _one_attempt(self,attempt):
        with self.engine.connect() as c:
            return (dict(c.execute(sa.select(self.g.attempts).where(self.g.attempts.c.attempt_id==attempt)).mappings().one()),
                dict(c.execute(sa.select(self.g.reservations).where(self.g.reservations.c.attempt_id==attempt)).mappings().one()),
                c.execute(sa.select(self.g.dispatch_journal.c.status).where(self.g.dispatch_journal.c.attempt_id==attempt)).scalar_one_or_none())

    def _refresh(self,kind):
        if kind=="failed":
            rows=None
        elif kind=="omitted":
            rows=tuple(r for r in self.full_rows if r.symbol!=self.symbol)
        elif kind=="contradictory":
            rows=tuple(CustodyRow(r.symbol,3,3) if r.symbol==self.symbol else r for r in self.full_rows)
        elif kind=="peer_changed":
            peer=next(s for s in sorted(self.ordinary) if s!=self.symbol)
            rows=tuple(CustodyRow(r.symbol,10,9) if r.symbol==peer else r for r in self.full_rows)
        else:
            self.assertIn(kind,("initial","same"));rows=self.full_rows
        def read(scope):
            self.assertEqual(self.source_scope,scope);self.calls.append(kind)
            if rows is None:raise TimeoutError("isolated original account read timeout")
            return original.witness(scope,self.account,self.now,rows)
        value=self.rt0.refresh_pb1_balance_source(read_balance=read)
        return value,rows

    def _measure(self,label,fn):
        seen=[]
        def count(c,cursor,sql,params,context,executemany):seen.append(sql.lstrip().upper().split(None,1)[0])
        sa.event.listen(self.engine,"before_cursor_execute",count)
        started=perf_counter()
        try:return fn()
        finally:
            elapsed=(perf_counter()-started)*1000;sa.event.remove(self.engine,"before_cursor_execute",count)
            self.profile[label]=dict(wall_ms=elapsed,sql_count=len(seen),select_count=seen.count("SELECT"))

    def _emit(self,**fields):
        print("COMMON_NATIVE_SOURCE_LOSS_PAIRED "+json.dumps(dict(market=self.market,load=self.n,variant="candidate" if self.fix else "original",profile=self.profile,**fields),sort_keys=True,separators=(",",":"),allow_nan=False),flush=True)

    def _exercise(self,kind,phase):
        self._load_scope()
        initial,rows=self._refresh("initial")
        self.assertEqual("BALANCE_SOURCE_VERIFIED",initial.source_status)
        self.assertEqual(set(self.ordinary),set(dict(initial.snapshots)))
        self.assertEqual(self.n+1,len(rows))
        prior=self._market_rows();snapshot=prior[self.symbol]["snapshot_id"]
        self.assertEqual(snapshot,dict(initial.snapshots)[self.symbol])
        prior_poll=self._poll();proof=prior[self.symbol]["account_source_proof"]
        self.assertEqual((proof["source_token"],proof["source_digest"]),(prior_poll["verified_token"],prior_poll["verified_source_digest"]))
        self.assertEqual(proof["source_digest"],account_source_digest(self.source_scope,1,proof["source_token"],proof["observed"],proof["rows_sha256"]))
        self.assertEqual(0,prior_poll["failures"]);self.assertIsNone(prior_poll["active_token"])
        if self.market=="US":
            self.assertEqual([[r.symbol,r.holding,r.orderable] for r in self.full_rows],prior_poll["verified_roster"]["rows"])
        else:self.assertIsNone(prior_poll["verified_roster"])
        order=None;permit=None;new=None;new_rows=None;latest=prior_poll
        def lose_source():
            self.now+=timedelta(seconds=1)
            before_econ=self._econ()
            value,native=self._refresh(kind)
            self.assertEqual(before_econ,self._econ(),"source refresh cannot change economic/claim rows")
            after=self._market_rows()
            self.assertEqual(prior[self.dedicated],after[self.dedicated],"dedicated strategy unrelated")
            self.assertEqual(prior[self.symbol],after[self.symbol],"missing/active source preserves exact prior custody")
            poll=self._poll()
            self.assertIsNone(poll["active_token"])
            if kind=="failed":
                self.assertEqual("BALANCE_SOURCE_UNVERIFIED",value.source_status)
                self.assertEqual((),value.outcomes);self.assertEqual((),value.snapshots)
                self.assertEqual(1,poll["failures"]);self.assertGreater(value.retry_after_seconds,0)
                if self.market=="KR":self.assertIsNone(poll["verified_token"]);self.assertIsNone(poll["verified_source_digest"])
                else:self.assertEqual((prior_poll["verified_token"],prior_poll["verified_source_digest"],prior_poll["verified_roster"]),
                    (poll["verified_token"],poll["verified_source_digest"],poll["verified_roster"]))
                self.assertEqual(prior,after)
            else:
                self.assertEqual("BALANCE_SOURCE_VERIFIED",value.source_status)
                self.assertEqual(0,poll["failures"]);self.assertNotEqual(prior_poll["verified_token"],poll["verified_token"])
                self.assertNotEqual(prior_poll["verified_source_digest"],poll["verified_source_digest"])
                target_status="BALANCE_SYMBOL_MISSING" if kind=="omitted" else "BALANCE_ACTIVE_ATTEMPT"
                self.assertEqual(target_status,dict(value.outcomes)[self.symbol])
                self.assertEqual(set(self.ordinary)-{self.symbol},set(dict(value.snapshots)))
                for sym in set(self.ordinary)-{self.symbol}:
                    self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",dict(value.outcomes)[sym])
                    self.assertNotEqual(prior[sym]["snapshot_id"],after[sym]["snapshot_id"])
                    expected=next(r for r in native if r.symbol==sym)
                    self.assertEqual((expected.holding,expected.orderable),(after[sym]["holding"],after[sym]["orderable"]))
                if self.market=="US":
                    self.assertEqual([[r.symbol,r.holding,r.orderable] for r in native],poll["verified_roster"]["rows"])
            # Both prior snapshot age and linked original quote (when already
            # claimed) are within one second, never an expiry reproduction.
            observed=datetime.fromisoformat(proof["observed"])
            self.assertEqual(timedelta(seconds=1),self.now-observed)
            return value,native,poll

        if phase=="before_reserve":
            new,new_rows,latest=lose_source()
        order=self._measure("reserve",lambda:self._reserve_native(snapshot))
        accepted=(kind=="initial" or self.market=="US" and (not self.fix or kind in ("same","peer_changed")))
        if phase=="before_reserve" and not accepted:
            self.assertEqual("CUSTODY_UNPROVEN",order["status"])
            self.assertEqual(0,self.count(self.g.reservations))
            self.assertEqual(0,self.count(self.g.actions))
            final="RESERVE_DENIED"
        else:
            self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",order["status"])
            attempt=order["attempt"];created,reservation,journal=self._one_attempt(attempt)
            self.assertEqual(("CREATED",10,0,False,None),(created["attempt_state"],reservation["requested"],reservation["filled"],reservation["terminal"],journal))
            if phase=="before_arm":
                new,new_rows,latest=lose_source()
            permit=self._measure("arm",lambda:self._arm_native(order,snapshot))
            if phase in ("before_reserve","before_arm") and not accepted:
                self.assertIsNone(permit)
                created2,reservation2,journal2=self._one_attempt(attempt)
                self.assertEqual((created,reservation,None),(created2,reservation2,journal2))
                final="ARM_DENIED"
            else:
                self.assertIsNotNone(permit)
                armed,reservation2,journal2=self._one_attempt(attempt)
                self.assertEqual(("UNRESOLVED",reservation,"POSSIBLE_SEND"),(armed["attempt_state"],reservation2,journal2))
                if phase=="after_arm" and kind!="initial":
                    new,new_rows,latest=lose_source()
                fake=FakeTransport()
                final=self._measure("final",lambda:self.rt0.dispatch_sell_fake(permit,fake,verified_fresh_quote=True))
                expected="FAKE_ACK_OBSERVED" if accepted else "FINAL_BALANCE_NO_TRANSPORT_RECORDED"
                self.assertEqual(expected,final)
                self.assertEqual([attempt] if accepted else [],fake.requests)
                self.assertEqual("PERMIT_INVALID_OR_SPENT",self.rt0.dispatch_sell_fake(permit,fake,verified_fresh_quote=True))
                self.assertEqual([attempt] if accepted else [],fake.requests)
                after_attempt,after_reservation,after_journal=self._one_attempt(attempt)
                self.assertEqual(("UNRESOLVED",reservation,"FAKE_ACK_OBSERVED" if accepted else "PROVEN_NO_TRANSPORT_BALANCE"),
                    (after_attempt["attempt_state"],after_reservation,after_journal))
        self.assertEqual(prior[self.symbol],self._market_rows()[self.symbol])
        self.assertEqual(prior[self.dedicated],self._market_rows()[self.dedicated])
        self.assertEqual((0,0,0,0),(self.count(self.g.receipts),self.count(self.g.ack_bindings),self.count(applications),self.count(evidence)))
        self.assertEqual(0,self.count(self.buy.reserved))
        expected_calls=["initial"]+([] if kind=="initial" else [kind])
        self.assertEqual(expected_calls,self.calls)
        self._emit(kind=kind,phase=phase,
            source_calls=len(self.calls),old_proof_qty=10,latest_symbol_qty=next((r.holding for r in new_rows if r.symbol==self.symbol),None) if new_rows is not None else None,
            latest_source_status=new.source_status if new is not None else initial.source_status,
            new_generation=latest["verified_token"]!=prior_poll["verified_token"],latest_failures=latest["failures"],
            old_custody_unchanged=True,other_ordinary_refreshed=len(new.snapshots) if new is not None else self.n,
            final=final,fake_requests=int(final=="FAKE_ACK_OBSERVED"),real_orders=0,applied_receipts=0,
            normal_same_unchanged_policy_control=kind in ("same","peer_changed"),source_authenticated=False,order_authorized=False)

    def _ready_initial(self):
        self._load_scope();initial,_=self._refresh("initial")
        self.assertEqual("BALANCE_SOURCE_VERIFIED",initial.source_status)
        self.assertEqual(set(self.ordinary),set(dict(initial.snapshots)))
        return dict(initial.snapshots)[self.symbol],self._market_rows(),self._poll()

    def _assert_created(self,order):
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",order["status"])
        a,r,j=self._one_attempt(order["attempt"])
        self.assertEqual(("CREATED",10,0,False,None),(a["attempt_state"],r["requested"],r["filled"],r["terminal"],j))
        return r

    def _finish_fake(self,order,permit,allowed,label="final"):
        self.assertIsNotNone(permit)
        before,r,j=self._one_attempt(order["attempt"])
        self.assertEqual(("UNRESOLVED","POSSIBLE_SEND"),(before["attempt_state"],j))
        fake=FakeTransport()
        final=self._measure(label,lambda:self.rt0.dispatch_sell_fake(permit,fake,verified_fresh_quote=True))
        self.assertEqual("FAKE_ACK_OBSERVED" if allowed else "FINAL_BALANCE_NO_TRANSPORT_RECORDED",final)
        self.assertEqual([order["attempt"]] if allowed else [],fake.requests)
        self.assertEqual("PERMIT_INVALID_OR_SPENT",self.rt0.dispatch_sell_fake(permit,fake,verified_fresh_quote=True))
        self.assertEqual([order["attempt"]] if allowed else [],fake.requests)
        after,rr,status=self._one_attempt(order["attempt"])
        self.assertEqual(("UNRESOLVED",r,"FAKE_ACK_OBSERVED" if allowed else "PROVEN_NO_TRANSPORT_BALANCE"),
            (after["attempt_state"],rr,status))
        self.assertEqual((0,0,0,0),(self.count(self.g.receipts),self.count(self.g.ack_bindings),self.count(applications),self.count(evidence)))
        return final,fake

    def _exercise_active(self,phase):
        snap,prior,poll0=self._ready_initial()
        allowed=self.market=="US" and not self.fix
        order=None;permit=None;final=None;fake=None
        if phase!="before_reserve":
            order=self._measure("reserve",lambda:self._reserve_native(snap));self._assert_created(order)
            if phase=="after_arm":
                permit=self._measure("arm",lambda:self._arm_native(order,snap));self.assertIsNotNone(permit)
        self.now+=timedelta(seconds=1)
        entered,release=Event(),Event()
        def read(scope):
            self.assertEqual(self.source_scope,scope);self.calls.append("active")
            entered.set();self.assertTrue(release.wait(10))
            return original.witness(scope,self.account,self.now,self.full_rows)
        with ThreadPoolExecutor(max_workers=1) as pool:
            pending=pool.submit(self.rt0.refresh_pb1_balance_source,read_balance=read)
            try:
                self.assertTrue(entered.wait(5));active=self._poll()
                self.assertIsNotNone(active["active_token"])
                self.assertEqual((poll0["verified_token"],poll0["verified_source_digest"],0),(active["verified_token"],active["verified_source_digest"],active["failures"]))
                if phase=="before_reserve":
                    order=self._measure("reserve",lambda:self._reserve_native(snap))
                    if allowed:self._assert_created(order)
                    else:
                        self.assertEqual("CUSTODY_UNPROVEN",order["status"])
                        self.assertEqual(0,self.count(self.g.reservations));final="RESERVE_DENIED"
                if final is None and phase!="after_arm":
                    permit=self._measure("arm",lambda:self._arm_native(order,snap))
                    if not allowed:
                        self.assertIsNone(permit)
                        a,r,j=self._one_attempt(order["attempt"])
                        self.assertEqual(("CREATED",10,0,False,None),(a["attempt_state"],r["requested"],r["filled"],r["terminal"],j))
                        final="ARM_DENIED"
                if final is None:final,fake=self._finish_fake(order,permit,allowed)
                self.assertEqual(prior,self._market_rows(),"active original read cannot install or remove custody")
            finally:
                release.set()
                finished=pending.result(timeout=10)
        self.assertEqual("BALANCE_SOURCE_VERIFIED",finished.source_status)
        self.assertIsNone(self._poll()["active_token"])
        if fake is not None:
            self.assertEqual("PERMIT_INVALID_OR_SPENT",self.rt0.dispatch_sell_fake(permit,fake,verified_fresh_quote=True))
            self.assertEqual([order["attempt"]] if allowed else [],fake.requests)
        self.assertEqual(["initial","active"],self.calls)
        self._emit(kind="active",phase=phase,final=final,fake_requests=int(final=="FAKE_ACK_OBSERVED"),
            actual_active_lease=True,source_completed_after_boundary=True,consumed_permit_not_reused=True,real_orders=0,order_authorized=False)

    def _exercise_recovered_latest(self):
        snap,prior,poll0=self._ready_initial()
        order=self._measure("reserve",lambda:self._reserve_native(snap));self._assert_created(order)
        permit=self._measure("arm",lambda:self._arm_native(order,snap));self.assertIsNotNone(permit)
        self.now+=timedelta(seconds=1)
        bad,_=self._refresh("contradictory")
        badpoll=self._poll()
        self.assertEqual("BALANCE_ACTIVE_ATTEMPT",dict(bad.outcomes)[self.symbol])
        self.assertNotEqual(poll0["verified_token"],badpoll["verified_token"])
        self.now+=timedelta(seconds=1)
        good,_=self._refresh("same");latest=self._poll()
        self.assertEqual("BALANCE_ACTIVE_ATTEMPT",dict(good.outcomes)[self.symbol])
        self.assertNotEqual(badpoll["verified_token"],latest["verified_token"])
        self.assertEqual(prior[self.symbol],self._market_rows()[self.symbol])
        # No transport attempt during the intermediate contradictory read.
        # Latest-only policy uses the final valid exact matching roster, not
        # a proof that no intermediate invalid generation ever existed.
        final,fake=self._finish_fake(order,permit,self.market=="US")
        self.assertEqual(["initial","contradictory","same"],self.calls)
        self._emit(kind="recovered_latest",phase="after_arm",final=final,fake_requests=len(fake.requests),
            intermediate_contradictory_generation=True,latest_same_explicit_qty=True,
            no_intermediate_send=True,latest_only_not_intermediate_history_proof=True,real_orders=0,order_authorized=False)

    def _exercise_sibling(self):
        snap,prior,_=self._ready_initial()
        first=self._measure("reserve",lambda:self._reserve_native(snap));self._assert_created(first)
        permit=self._measure("arm",lambda:self._arm_native(first,snap));self.assertIsNotNone(permit)
        self.now+=timedelta(seconds=1)
        missing,_=self._refresh("omitted");self.assertEqual("BALANCE_SYMBOL_MISSING",dict(missing.outcomes)[self.symbol])
        final,fake=self._finish_fake(first,permit,self.market=="US" and not self.fix)
        sibling=self._sibling_symbol();fresh=dict(missing.snapshots)[sibling]
        self.assertNotEqual(prior[sibling]["snapshot_id"],fresh)
        second=self._measure("sibling_reserve",lambda:self._reserve_sibling(sibling,fresh));self._assert_created(second)
        p=self._measure("sibling_arm",lambda:self.rt0.arm_sell(identity=second["identity"],symbol=sibling,
            attempt_id=second["attempt"],writer_term=1,custody_snapshot_id=fresh,verified_fresh_quote=True))
        sibling_final,sibling_fake=self._finish_fake(second,p,True,"sibling_final")
        self.assertEqual([second["attempt"]],sibling_fake.requests)
        a,r,j=self._one_attempt(first["attempt"])
        self.assertEqual(("UNRESOLVED",10,0,False),(a["attempt_state"],r["requested"],r["filled"],r["terminal"]))
        self.assertEqual(2,self.count(self.g.reservations));self.assertEqual(["initial","omitted"],self.calls)
        self._emit(kind="missing_sibling",phase="after_arm",final=final,fake_requests=len(fake.requests),
            sibling_final=sibling_final,sibling_fake_requests=len(sibling_fake.requests),old_target_debt_retained=True,
            distinct_physical_symbol=True,real_orders=0,order_authorized=False)

    def _exercise_latest_same_old_ttl(self):
        snap,prior,poll0=self._ready_initial()
        self.now+=timedelta(seconds=29)
        order=self._measure("reserve",lambda:self._reserve_native(snap));self._assert_created(order)
        permit=self._measure("arm",lambda:self._arm_native(order,snap));self.assertIsNotNone(permit)
        self.now+=timedelta(seconds=1)
        renewed,_=self._refresh("same");latest=self._poll()
        self.assertEqual("BALANCE_ACTIVE_ATTEMPT",dict(renewed.outcomes)[self.symbol])
        self.assertNotEqual(poll0["verified_token"],latest["verified_token"])
        self.assertEqual(prior[self.symbol],self._market_rows()[self.symbol])
        final,fake=self._finish_fake(order,permit,False)
        self._emit(kind="same_after_old_ttl",phase="after_arm",final=final,fake_requests=len(fake.requests),
            latest_complete_matching=True,old_snapshot_age_seconds=30,no_ttl_extension=True,real_orders=0,order_authorized=False)

    def test_latest_same_does_not_extend_old_ttl(self):self._exercise_latest_same_old_ttl()

    def test_active_before_reserve(self):self._exercise_active("before_reserve")
    def test_active_before_arm(self):self._exercise_active("before_arm")
    def test_active_after_arm(self):self._exercise_active("after_arm")
    def test_recovered_latest_after_contradictory(self):self._exercise_recovered_latest()
    def test_missing_active_healthy_sibling_independent(self):self._exercise_sibling()

    def test_initial_healthy_original(self):self._exercise("initial","healthy")
    def test_omitted_before_reserve(self):self._exercise("omitted","before_reserve")
    def test_failed_before_reserve(self):self._exercise("failed","before_reserve")
    def test_omitted_before_arm(self):self._exercise("omitted","before_arm")
    def test_failed_before_arm(self):self._exercise("failed","before_arm")
    def test_omitted_after_arm(self):self._exercise("omitted","after_arm")
    def test_failed_after_arm(self):self._exercise("failed","after_arm")
    def test_contradictory_after_arm(self):self._exercise("contradictory","after_arm")
    def test_same_complete_after_arm_policy_control(self):self._exercise("same","after_arm")
    def test_peer_only_changed_complete_after_arm_policy_control(self):self._exercise("peer_changed","after_arm")


class USSourceLossBaseline(SourceLossCases,original.USAccountBalanceRefresh):
    market="US";symbol="A";dedicated="TQQQ";dedicated_qty=29
    @property
    def rt0(self):return self.runtime
    @property
    def source_scope(self):return self.us
    def setUp(self):
        original.USAccountBalanceRefresh.setUp(self);self.start()
        # Original exact US account refresh fixture removes deliberately
        # competing seeded binding rows before establishing one native owner.
        with self.engine.begin() as db:
            db.execute(self.g.binding.delete().where(self.g.binding.c.market=="US",self.g.binding.c.symbol=="A",self.g.binding.c.lifecycle!="cycle"))
    def _expand_fixture(self,n):
        extras=tuple(f"S{i:03d}" for i in range(n-1));self.ordinary=frozenset(("A",)+extras)
        with self.engine.begin() as db:
            for s in extras:
                db.execute(self.g.custody.insert().values(market="US",account=self.account,symbol=s,snapshot_id="snap",holding=10,orderable=10,uncertain=False))
                db.execute(self.g.binding.insert().values(market="US",account=self.account,epoch=self.us.epoch,owner="US_STANDARD",lifecycle="cycle-"+s,symbol=s))
        self.work=replace(self.work,pb1_holdings=self.ordinary);self.runtime=self.reopen()
        self._freeze_full_test_roster()
        positions=(("A","US_STANDARD","cycle",10),("TQQQ","TQQQ_INFINITE","tqqq-life",29))+tuple((s,"US_STANDARD","cycle-"+s,10) for s in extras)
        self.hp_full=verify_holdings(scope=self.us,broker_rows=tuple(BrokerHolding(self.us,s,q,q) for s,_,_,q in positions),
            ledger_rows=tuple(OwnershipWitness(self.us,s,o,l,q) for s,o,l,q in positions),broker_snapshot_complete=True,ledger_scope_verified=True)
    def _reserve_native(self,snapshot):
        claim,args,r=self.put_hard();args["holdings"]=self.hp_full;r["custody_snapshot_id"]=snapshot
        out=self.runtime.reserve_hard_stop(claim,**args,**r)
        return dict(status=out.status,identity=r["identity"],attempt=r["attempt_id"])
    def _arm_native(self,order,snapshot):
        return self.runtime.arm_sell(identity=order["identity"],symbol=self.symbol,attempt_id=order["attempt"],
            writer_term=1,custody_snapshot_id=snapshot,verified_fresh_quote=True)
    def _sibling_symbol(self):return next(s for s in sorted(self.ordinary) if s!=self.symbol)
    def _reserve_sibling(self,symbol,snapshot):
        cycle="cycle-"+symbol
        item,args=us_hard_fixture(self.us,93,symbol=symbol,cycle=cycle)
        event=replace(item.event,source_at=self.now,observed_at=self.now)
        self.assertEqual(("QUEUED",),self.runtime.offer_quote(replace(item.quote,event=event)))
        claim=self.runtime.claim_next(Lane.PB1_PROTECTION,term=1).claim
        self.assertEqual(symbol,claim.item.event.symbol);args.pop("now");args["holdings"]=self.hp_full
        ident=SemanticActionIdentity("practice",self.account,"US",self.us.epoch,"US_STANDARD",cycle,"SELL:HARD_STOP_FULL_EXIT",self.us.trading_date)
        out=self.runtime.reserve_hard_stop(claim,**args,identity=ident,attempt_id="healthy-sibling",client_order_key="healthy-sibling-key",
            writer_term=1,custody_snapshot_id=snapshot,verified_fresh_custody=True)
        return dict(status=out.status,identity=ident,attempt="healthy-sibling")

    def _exercise_tamper(self,kind):
        snap,prior,oldpoll=self._ready_initial()
        order=self._measure("reserve",lambda:self._reserve_native(snap));self._assert_created(order)
        permit=self._measure("arm",lambda:self._arm_native(order,snap));self.assertIsNotNone(permit)
        self.now+=timedelta(seconds=1)
        oldproof=deepcopy(prior[self.symbol]["account_source_proof"])
        key=dict(market="US",account=self.account);physical=dict(**key,symbol=self.symbol);poll=self.g.balance_poll_state
        with self.engine.begin() as c:
            self.assertIsNotNone(self.g._locked(c,self.g.writer,key,"term"));self.assertIsNotNone(self.g._locked(c,self.g.custody,physical,"holding"))
            if kind in ("old_token","old_digest"):
                bad=deepcopy(oldproof);bad["source_token" if kind=="old_token" else "source_digest"]=None if kind=="old_token" else "e"*64
                c.execute(self.g.custody.update().where(self.g._where(self.g.custody,physical)).values(account_source_proof=bad))
            elif kind=="missing_poll":
                self.assertEqual(1,c.execute(poll.delete().where(self.g._where(poll,key))).rowcount)
            elif kind=="lease_only":
                self.assertIsNone(oldpoll["active_token"]);self.assertIsNone(oldpoll["lease_until_ms"])
                self.assertEqual(1,c.execute(poll.update().where(self.g._where(poll,key))
                    .values(lease_until_ms=int(self.now.timestamp()*1000)+30000)).rowcount)
            else:
                roster=deepcopy(oldpoll["verified_roster"]);token=oldpoll["verified_token"];dg=oldpoll["verified_source_digest"]
                if kind=="current_digest":dg="e"*64
                elif kind=="current_token":token=None
                else:
                    token="b"*32 if oldpoll["verified_token"]!="b"*32 else "c"*32
                    roster["observed"]=(self.now-timedelta(seconds=2) if kind=="older_observed" else self.now).isoformat()
                    if kind=="duplicate_roster":roster["rows"].append(deepcopy(roster["rows"][0]))
                    if kind=="wrong_rows_digest":roster["rows_sha256"]="f"*64
                    else:roster["rows_sha256"]=balance_rows_digest(tuple(CustodyRow(*r) for r in roster["rows"]))
                    dg=account_source_digest(self.us,1,token,roster["observed"],roster["rows_sha256"])
                self.assertEqual(1,c.execute(poll.update().where(self.g._where(poll,key)).values(
                    verified_token=token,verified_source_digest=dg,verified_roster=roster)).rowcount)
        try:final,fake=self._finish_fake(order,permit,not self.fix)
        finally:
            # Restore exact synthetic adverse inputs under original writer/
            # custody. A consumed old permit is never implicitly reusable.
            with self.engine.begin() as c:
                self.g._locked(c,self.g.writer,key,"term");self.g._locked(c,self.g.custody,physical,"holding")
                if kind in ("old_token","old_digest"):
                    c.execute(self.g.custody.update().where(self.g._where(self.g.custody,physical)).values(account_source_proof=oldproof))
                elif kind=="missing_poll":c.execute(poll.insert().values(**oldpoll))
                else:c.execute(poll.update().where(self.g._where(poll,key)).values(**{k:v for k,v in oldpoll.items() if k not in key}))
        self.assertEqual(oldpoll,self._poll());self.assertEqual(prior,self._market_rows())
        self.assertEqual("PERMIT_INVALID_OR_SPENT",self.runtime.dispatch_sell_fake(permit,fake,verified_fresh_quote=True))
        self.assertEqual([order["attempt"]] if not self.fix else [],fake.requests)
        self._emit(kind="tamper_"+kind,phase="after_arm",final=final,fake_requests=len(fake.requests),
            exact_fixture_rows_restored=True,consumed_permit_not_reused=True,not_arbitrary_coherent_db_tamper_proof=True,real_orders=0,order_authorized=False)

    def test_tamper_old_token(self):self._exercise_tamper("old_token")
    def test_tamper_old_digest(self):self._exercise_tamper("old_digest")
    def test_tamper_missing_poll(self):self._exercise_tamper("missing_poll")
    def test_tamper_current_token(self):self._exercise_tamper("current_token")
    def test_tamper_lease_only(self):self._exercise_tamper("lease_only")
    def test_tamper_current_digest(self):self._exercise_tamper("current_digest")
    def test_tamper_wrong_rows_digest(self):self._exercise_tamper("wrong_rows_digest")
    def test_tamper_duplicate_roster(self):self._exercise_tamper("duplicate_roster")
    def test_tamper_older_observed(self):self._exercise_tamper("older_observed")


class KRSourceLossBaseline(SourceLossCases,original.KRAccountBalanceRefresh):
    market="KR";symbol="005930";dedicated="122630";dedicated_qty=66
    @property
    def rt0(self):return self.rt
    @property
    def source_scope(self):return self.scope
    def _expand_fixture(self,n):
        extras=tuple(f"9{i:05d}" for i in range(n-2));self.ordinary=frozenset(("005930","086280")+extras)
        with self.engine.begin() as db:
            for s in extras:
                db.execute(self.g.custody.insert().values(market="KR",account=self.account,symbol=s,snapshot_id="snap",holding=10,orderable=10,uncertain=False))
                db.execute(self.g.binding.insert().values(market="KR",account=self.account,epoch=self.scope.epoch,owner="PB1",lifecycle="cycle-"+s,symbol=s))
        self.work=replace(self.work,pb1_holdings=self.ordinary);self.rt=self.connect()
        self._freeze_full_test_roster()
        positions=(("005930","PB1","c1",10),("086280","PB1","c2",10),("122630","KR_INFINITE","c3",66))+tuple((s,"PB1","cycle-"+s,10) for s in extras)
        self.hp=verify_holdings(scope=self.scope,broker_rows=tuple(BrokerHolding(self.scope,s,q,q) for s,_,_,q in positions),
            ledger_rows=tuple(OwnershipWitness(self.scope,s,o,l,q) for s,o,l,q in positions),broker_snapshot_complete=True,ledger_scope_verified=True)
    def _reserve_native(self,snapshot):
        out=self.reserve(self.claim(self.symbol,94),"source-loss-stop",custody_snapshot_id=snapshot)
        return dict(status=out.status,identity=out.identity,attempt="source-loss-stop")
    def _arm_native(self,order,snapshot):
        return self.rt.arm_sell(identity=order["identity"],symbol=self.symbol,attempt_id=order["attempt"],
            writer_term=1,custody_snapshot_id=snapshot,verified_fresh_quote=True)
    def _sibling_symbol(self):return "086280"
    def _reserve_sibling(self,symbol,snapshot):
        out=self.reserve(self.claim(symbol,94),"healthy-sibling",custody_snapshot_id=snapshot,native_tick_id="sibling-tick")
        return dict(status=out.status,identity=out.identity,attempt="healthy-sibling")
