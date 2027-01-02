"""Validation only: original US/KR native ordinary protective route after
newer physical account source loss. Exact fake transport, no KIS credentials,
no real order, no schema/product modification. Baseline characterization;
unchanged newer-symbol generation is a separate policy control, not labeled bug.
"""
from dataclasses import replace
from datetime import datetime,timedelta
import os
import unittest
import sqlalchemy as sa

import test_balance_poll as original
from trader.compact_core_v4.recovery_sources import CustodyRow
from trader.compact_core_v4.holding_ownership import BrokerHolding,OwnershipWitness,verify_holdings
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.balance_custody_evidence import account_source_digest
from trader.settlement.schema import applications,evidence


class SourceLossCases:
    def _load_scope(self):
        self.n=int(os.environ["CC_V4_SOURCE_LOAD"]);self.assertIn(self.n,(5,10,15))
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
        else:
            self.assertIn(kind,("initial","same"));rows=self.full_rows
        def read(scope):
            self.assertEqual(self.source_scope,scope);self.calls.append(kind)
            if rows is None:raise TimeoutError("isolated original account read timeout")
            return original.witness(scope,self.account,self.now,rows)
        value=self.rt0.refresh_pb1_balance_source(read_balance=read)
        return value,rows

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
                    self.assertEqual((10,10),(after[sym]["holding"],after[sym]["orderable"]))
                if self.market=="US":
                    self.assertEqual([[r.symbol,r.holding,r.orderable] for r in native],poll["verified_roster"]["rows"])
            # Both prior snapshot age and linked original quote (when already
            # claimed) are within one second, never an expiry reproduction.
            observed=datetime.fromisoformat(proof["observed"])
            self.assertEqual(timedelta(seconds=1),self.now-observed)
            return value,native,poll

        if phase=="before_reserve":
            new,new_rows,latest=lose_source()
        order=self._reserve_native(snapshot)
        accepted=(kind=="initial" or self.market=="US")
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
            permit=self._arm_native(order,snapshot)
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
                final=self.rt0.dispatch_sell_fake(permit,fake,verified_fresh_quote=True)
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
        print("COMMON_NATIVE_SOURCE_LOSS_BASELINE",dict(market=self.market,load=self.n,kind=kind,phase=phase,
            source_calls=len(self.calls),old_proof_qty=10,latest_symbol_qty=next((r.holding for r in new_rows if r.symbol==self.symbol),None) if new_rows is not None else None,
            latest_source_status=new.source_status if new is not None else initial.source_status,
            new_generation=latest["verified_token"]!=prior_poll["verified_token"],latest_failures=latest["failures"],
            old_custody_unchanged=True,other_ordinary_refreshed=len(new.snapshots) if new is not None else self.n,
            final=final,fake_requests=int(final=="FAKE_ACK_OBSERVED"),real_orders=0,applied_receipts=0,
            normal_same_unchanged_policy_control=kind=="same",source_authenticated=False,order_authorized=False),flush=True)

    def test_initial_healthy_original(self):self._exercise("initial","healthy")
    def test_omitted_before_reserve(self):self._exercise("omitted","before_reserve")
    def test_failed_before_reserve(self):self._exercise("failed","before_reserve")
    def test_omitted_before_arm(self):self._exercise("omitted","before_arm")
    def test_failed_before_arm(self):self._exercise("failed","before_arm")
    def test_omitted_after_arm(self):self._exercise("omitted","after_arm")
    def test_failed_after_arm(self):self._exercise("failed","after_arm")
    def test_contradictory_after_arm(self):self._exercise("contradictory","after_arm")
    def test_same_complete_after_arm_policy_control(self):self._exercise("same","after_arm")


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
