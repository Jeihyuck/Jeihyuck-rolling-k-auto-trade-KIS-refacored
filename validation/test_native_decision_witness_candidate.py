"""Actual same-source canonical PM cash baseline/fix and mixed guard."""
from datetime import timedelta
from dataclasses import replace
from threading import Event,current_thread
from time import monotonic,sleep
from unittest.mock import patch
import sqlalchemy as sa
from test_owned_pm_split_sell_book_fixed import PMBookFixed
from test_owned_phase_handoff_baseline import OwnedPhaseHandoffCandidate,at
from test_legacy_owned_pm_baseline import LegacyOwnedPMBaseline
from test_balance_poll import witness
from test_us_session_runtime import receipt
from trader.compact_core_v4.recovery_sources import CustodyRow
from trader.compact_core_v4.owned_native_balance_cadence import IsolatedOwnedNativeBalanceCadence
from trader.compact_core_v4.owned_native_minute_entry import IsolatedOwnedNativeMinuteEntry
from trader.compact_core_v4.isolated_us_session_driver import IsolatedUSSessionDriver

class PMCashLineageRecovery(PMBookFixed):
    MIXED=False
    LATE=False
    def setUp(self):
        if self.MIXED:
            PMBookFixed.setUp(self)
        else:
            OwnedPhaseHandoffCandidate.setUp(self)
            self.legacy_clock=[0.];self.history_source=None;self.account_calls=[]
            self.h.native_rows=lambda:tuple(CustodyRow(p.symbol,p.quantity,p.orderable) for p in self.h.hp.proven)
    def account(self,scope):
        if self.MIXED:return LegacyOwnedPMBaseline.account(self,scope)
        c=self.c;self.assertEqual(c.us,scope);self.account_calls.append((c.now,current_thread().name))
        return witness(scope,c.account,c.now,self.h.native_rows())
    def launch_am_legacy(self):
        if self.MIXED:return LegacyOwnedPMBaseline.launch_am_legacy(self)
        h=self.h;c=self.c;c.now=at(12,55,day=self.scope.trading_date)
        self.source=IsolatedOwnedNativeMinuteEntry(runtime=c.runtime,read_minutes=self.read,
            evaluate_entry=self.evaluate_entry,clock=lambda:self.mono[0],interval=5)
        recovery=h.make_recovery(blocked=False,owner="canonical-phase-am",block_balance=False)
        self.addCleanup(h.boundary_release.set)
        self.balance=IsolatedOwnedNativeBalanceCadence(runtime=c.runtime,read_balance=self.account,
            initial_delay=5,clock=lambda:self.legacy_clock[0],initial_pb1_capacity_per_symbol=4)
        def evaluate(claim):
            symbol=claim.item.event.symbol;hint=self.balance.snapshot_hint(symbol)
            if hint is not None:h.snaps[symbol]=hint
            return h.evaluate(claim)
        self.driver=IsolatedUSSessionDriver(coordinator=h.coordinator,bridge=h.bridge,recovery=recovery,
            evaluate=evaluate,urgent_inputs=h.urgent_inputs,term=1,interval=.05,minute_entry=self.source,balance_cadence=self.balance)
        h.driver=self.driver;self.assertTrue(self.driver.start())
        h.until(lambda:self.balance.health()["next_due_monotonic"] is not None)
        self.legacy_clock[0]=self.balance.health()["next_due_monotonic"]
        h.until(lambda:self.balance.health()["status"]=="BALANCE_SOURCE_VERIFIED")
        for symbol in h.symbols:h.push(symbol,100)
        h.until(lambda:all(self.driver.health()["protection"].get(s,{}).get("last_status")=="CANONICAL_HOLD_RECORDED" for s in h.symbols),seconds=30)

    def test_actual_pm_prior_am_cash(self):
        import os
        fixed=os.getenv("CC_V4_PM_PRIOR_CASH_FIXED")=="1"
        lineage_fixed=os.getenv("CC_V4_WS_LINEAGE_FIXED")=="1"
        from decimal import Decimal
        from hashlib import sha256
        from threading import current_thread
        from tests.compact_core_v4.test_us_hard_stop_protection import fixture as hard_fixture
        from tests.compact_core_v4.test_us_soft_stop_protection import witness as soft_witness
        from test_owned_native_balance_cadence import us
        from trader.execution_state import SemanticActionIdentity
        from trader.compact_core_v4.owned_intraday_sell_cash import OwnedIntradaySellCashAccount
        from trader.compact_core_v4.recovery_sources import OriginalBook,OriginalOrder,order_rows_digest
        from trader.compact_core_v4.close_review import FinalBrokerSnapshot,FinalBrokerHolding
        from trader.compact_core_v4.balance_poll import IsolatedBalancePoll
        init=IsolatedOwnedNativeBalanceCadence.__init__
        self.book_clock=[0.];self.book_calls=[];cash_calls=[];returns=[]
        entered=Event();release=Event();self.addCleanup(release.set)
        h=self.h;c=self.c;target=h.symbols[0]
        def book(scope):
            self.assertEqual(c.us,scope)
            self.book_calls.append(c.now)
            rows=(OriginalOrder(target,"NASD","299","SELL",5,5,0,0,Decimal("480.00")),)
            return OriginalBook("US",c.account,c.us.trading_date,c.now,"kis_authenticated_order_book",True,
                "pm-admitted-cash-book",1,True,True,True,True,True,rows,order_rows_digest(rows))
        self.book_source=book
        def cash(scope):
            cash_calls.append(c.now);entered.set();self.assertTrue(release.wait(25))
            balance=self.account(scope);spendable=Decimal("979.25")
            broker=FinalBrokerSnapshot(scope,balance.observed_at,sha256((balance.rows_sha256+"|USD|"+str(spendable)).encode()).hexdigest(),
                True,True,"USD",spendable,tuple(FinalBrokerHolding(r.symbol,r.holding,r.orderable) for r in balance.rows))
            returns.append(balance.observed_at)
            return OwnedIntradaySellCashAccount(balance,broker)
        self.cash_source=cash
        def configured(obj,**kw):
            clock=kw["clock"]
            def owned_clock():
                owner=getattr(obj,"_owner",None)
                active=getattr(self,"driver",None)
                old_book=owner is not None and owner._threads.get("native_sell_cash_book") is current_thread()
                new_book=active is not None and active._threads.get("native_sell_cash_book") is current_thread()
                return self.book_clock[0] if old_book or new_book else clock()
            init(obj,**dict(kw,clock=owned_clock),zero_source_enabled=True,read_sell_book=book,read_sell_cash=cash)
        with patch.object(IsolatedOwnedNativeBalanceCadence,"__init__",configured):
            self.launch_am_legacy()
        old=self.driver;rt=c.runtime
        if self.MIXED:
            h.until(lambda:all(self.observer.health()["observations"].get(s,{}).get("status")=="HARD_STOP_OBSERVED" for s in ("DHR","TMO")),seconds=20)
        else:self.assertIsNone(old._legacy_observer)
        h.until(lambda:self.balance.health()["sell_book_due_monotonic"] is not None)
        # Native original times remain less than 30 seconds apart over the
        # legal immutable AM→PM transition; seal, not aged book, is tested.
        c.now=self.pm_now-timedelta(seconds=12) if self.LATE else at(12,59,day=c.us.trading_date)
        self.legacy_clock[0]=self.balance.health()["next_due_monotonic"]
        h.until(lambda:self.balance.health()["original_observed_at"]==c.now.isoformat(),seconds=10)
        # Actual canonical pre-SELL HOLD on the same fresh dispatch snapshot.
        prior_sequence=old.health()["protection"][target]["sequence"];h.push(target,100)
        h.until(lambda:old.health()["protection"][target]["sequence"]>prior_sequence
            and old.health()["protection"][target]["last_status"]=="CANONICAL_HOLD_RECORDED",seconds=10)
        original=h.evaluate;out=[]
        def evaluation(claim):
            if not (claim.item.event.symbol==target and claim.item.quote.bid==Decimal(96)):
                return original(claim)
            # Reuse the actual date-scoped native holding/position witness produced by the phase fixture.
            # Do not build the helper\'s fixed Dec24 synthetic event on this actual Dec23 scope.
            args=dict(h.witnesses[target][0]);args["holdings"]=h.hp
            ident=SemanticActionIdentity("practice",c.account,"US",c.us.epoch,"US_STANDARD","cycle-"+target,
                "SELL:SOFT_STOP_LOSS",c.us.trading_date)
            snap=self.balance.snapshot_hint(target)
            result=rt.reserve_soft_stop(claim,**args,risk_witness=soft_witness(c.us,args,2),identity=ident,attempt_id="pm-partial",
                client_order_key="pm-partial",writer_term=1,custody_snapshot_id=snap,verified_fresh_custody=True)
            self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",result.status)
            permit=rt.arm_sell(identity=ident,symbol=target,attempt_id="pm-partial",writer_term=1,
                custody_snapshot_id=snap,verified_fresh_quote=True)
            self.assertIsNotNone(permit)
            self.assertEqual("FAKE_ACK_LOST",rt.dispatch_sell_fake(permit,h.fake,verified_fresh_quote=True))
            self.assertEqual("PERMIT_INVALID_OR_SPENT",rt.dispatch_sell_fake(permit,h.fake,verified_fresh_quote=True))
            self.assertEqual("ACK_BOUND_NO_DISPATCH",us.ack(rt,ident,target,"pm-partial","pm-partial","299","SELL"))
            out.append(ident)
        def traced(claim):
            try:return evaluation(claim)
            except Exception as exc:
                import traceback
                traceback.print_exc()
                out.append(exc)
                raise
        h.evaluate=traced;h.push(target,96);h.until(lambda:bool(out),seconds=10);ident=out[0]
        if isinstance(ident,Exception):raise ident
        def settled(q):
            with c.engine.connect() as db:
                return db.execute(sa.select(c.g.reservations.c.filled).where(c.g.reservations.c.attempt_id=="pm-partial")).scalar_one()==q
        for q in (2,5):
            dg=rt.receipts.receive(identity=ident,symbol=target,attempt_id="pm-partial",
                observation=receipt(ident,"pm-partial","299","SELL",5,q,"96.00"),authoritative_fill=True)
            h.until(lambda:bool(settled(q)),seconds=10)
            self.assertEqual("APPLIED",rt.receipts.drain(dg))
        h.hp=replace(h.hp,proven=tuple(replace(p,quantity=5,orderable=5) if p.symbol==target else p for p in h.hp.proven))
        for sym,(args,risk,runner) in h.witnesses.items():
            args["holdings"]=h.hp
            if sym==target:args["position"].update(qty=5,orderable_qty=5)
        h.evaluate=original
        def cash_state():
            with c.engine.connect() as db:
                row=dict(db.execute(sa.select(c.buy.cash).where(c.buy.cash.c.market=="US",c.buy.cash.c.account==c.account)).mappings().one())
                j=db.execute(sa.select(sa.func.count()).select_from(c.buy.sell_cash_refreshes)).scalar_one()
                return row,j
        before=cash_state();self.assertTrue(before[0]["uncertain"]);self.assertEqual(0,before[1])
        from trader.compact_core_v4.us_prepared_quantity_rebind import verify_cash_terminal,_verify
        before_member=next(p for p in rt.verified_workset.holding_proof.proven if p.symbol==target)
        self.assertEqual((10,10,"US_STANDARD","cycle-"+target),
            (before_member.quantity,before_member.orderable,before_member.owner,before_member.cycle_id))
        def chain():
            with c.engine.connect() as db:
                result=[]
                for table in (c.g.reservations,c.g.attempts,c.g.ack_bindings,c.g.dispatch_journal):
                    result.append(dict(db.execute(sa.select(table).where(table.c.attempt_id=="pm-partial")).mappings().one()))
                result.append(dict(db.execute(sa.select(c.g.actions).where(c.g.actions.c.action_key==ident.action_key)).mappings().one()))
                result.append(tuple(dict(row) for row in db.execute(sa.select(c.g.receipts).where(c.g.receipts.c.attempt_id=="pm-partial").order_by(c.g.receipts.c.digest)).mappings()))
                return result
        retained=chain()
        self.assertEqual(2,len(retained[-1]));self.assertTrue(all(x["state"]=="APPLIED" for x in retained[-1]))
        with c.engine.connect() as db:
            self.assertTrue(verify_cash_terminal(db,rt,target))
            e=rt._inbox.events;o=rt._sell.outcomes
            linked=db.execute(sa.select(o).where(o.c.action_key==ident.action_key)).mappings().one()
            sold=db.execute(sa.select(e).where(e.c.identity==linked["identity"])).mappings().one()
            original_hold=db.execute(sa.select(e).where(e.c.lane_key==sold["lane_key"],e.c.symbol==target,
                e.c.id<sold["id"],e.c.state.in_(("NO_ORDER","DONE"))).order_by(e.c.id.desc()).limit(1)).mappings().one()
            self.assertEqual("NO_ORDER",original_hold["state"])
            self.assertEqual("DONE",sold["state"])
            self.assertEqual(retained[3]["snapshot_id"],original_hold["coverage_proof"]["snapshot"])
            self.assertEqual((10,10),(original_hold["coverage_proof"]["holding"],original_hold["coverage_proof"]["orderable"]))
            if self.LATE:
                from trader.compact_core_v4.decision_payload import decode
                from trader.compact_core_v4.ws_owner import WSPhase
                from trader.compact_core_v4.decision_events import Lane
                before_owner=h.s.owner;registry=old._coordinator.registry
                late_event=decode(sold["payload"],sold["digest"]).event
                previous_event=decode(original_hold["payload"],original_hold["digest"]).event
                self.assertEqual("am",rt._gate.window.owner)
                self.assertEqual(WSPhase.TRADE_AM,old._coordinator.phase)
                self.assertEqual(c.us,late_event.scope)
                self.assertEqual(before_owner.generation,late_event.generation)
                self.assertEqual(before_owner.generation,previous_event.generation)
                self.assertGreaterEqual(late_event.source_at,at(13,0,day=c.us.trading_date))
                self.assertTrue(rt._protection_gate.window.allows(c.us,Lane.PB1_PROTECTION,late_event.observed_at))
                self.assertEqual(set(("key","generation_key")),set(registry.generations.c.keys()))
                before_row=dict(db.execute(sa.select(registry.owners).where(registry.owners.c.key==registry.key(c.us))).mappings().one())
                self.assertTrue(before_row["active"])
                self.assertEqual(registry.token(before_owner),before_row["token"])
                self.assertEqual(before_owner.term,before_row["term"])
                before_history=tuple(dict(x) for x in db.execute(sa.select(registry.generations).where(
                    registry.generations.c.key==registry.key(c.us))).mappings())
                self.assertIn(dict(key=registry.key(c.us),generation_key=sha256(before_owner.generation.encode()).hexdigest()),before_history)
                self.assertNotIn("phase",late_event.__dataclass_fields__)
                self.assertNotIn("phase",original_hold["coverage_proof"])
                self.assertTrue(all(set(x)=={"key","generation_key"} for x in before_history))
                if lineage_fixed:
                    active_lineage=registry.read_generation_lifecycle(c.us,before_owner.generation)
                    self.assertIsNotNone(active_lineage);self.assertIsNone(active_lineage["retired"])
                    acq=active_lineage["acquired"]
                    self.assertEqual(("TRADE_AM","am",True,"protection_day"),(acq["phase"],acq["runtime"]["entry"]["owner"],
                        acq["runtime"]["phase_matches_runtime"],acq["runtime"]["protection"]["owner"]))
                    self.assertEqual((c.us.trading_date.isoformat(),before_owner.term,old._coordinator.fingerprint),
                        (acq["identity"]["date"],acq["identity"]["term"],acq["identity"]["credential_fingerprint"]))
                    self.assertEqual(sha256(registry.token(before_owner).encode()).hexdigest(),acq["identity"]["owner_token_digest"])
                    self.assertEqual(rt._protection_gate.window.last_start.isoformat(),acq["runtime"]["protection"]["last_start"])
                    self.assertEqual("FIXTURE_REGISTRY_CLOCK",acq["registry_clock"]["kind"])
                    from trader.compact_core_v4.ws_generation_provenance import digest as provenance_digest
                    self.assertTrue(old._bridge._supervisor._runtime_binding_verified)
                    self.assertEqual(old._bridge._supervisor._acquired_provenance_digest,provenance_digest(acq))
                    late_quote=decode(sold["payload"],sold["digest"]).quote
                    prior_quote=decode(original_hold["payload"],original_hold["digest"]).quote
                    from trader.compact_core_v4.ws_owner import native_quote_witness_digest
                    from trader.compact_core_v4.decision_events import ClockSource
                    self.assertEqual(ClockSource.NATIVE_EXCHANGE,late_quote.event.clock_source)
                    self.assertEqual(ClockSource.NATIVE_EXCHANGE,prior_quote.event.clock_source)
                    old_decisions=tuple((r["id"],r["identity"],r["digest"],r["payload"],native_quote_witness_digest(q)) for r,q in ((original_hold,prior_quote),(sold,late_quote)))
                    self.assertEqual(2,len({x[4] for x in old_decisions}))
                    original_event_columns=set(e.c.keys())
                    self.assertTrue({"native_decision_witness","native_decision_witness_digest","native_decision_witness_conflict"}<=original_event_columns)
                    self.assertTrue(all(r["native_decision_witness"] and r["native_decision_witness_digest"] and r["native_decision_witness_conflict"] is False and r["native_decision_witness_committed"] is True for r in (original_hold,sold)))
                    provenance_tables=tuple(sa.inspect(db).get_table_names())



        if self.LATE and lineage_fixed:
            # 40 actual subscribed native packets on the same held symbol after
            # two real committed decision records. No fabricated gate state.
            count=40
            last=late_quote.event.sequence
            def latest():
                return h.gate.read(c.us,target,now=c.now,max_source_age=timedelta(seconds=5),
                    max_observed_age=timedelta(seconds=5),require_two_sided=False)
            for n in range(count):
                h.push(target,100+n%2)
                h.until(lambda:latest() is not None and latest().event.sequence>last)
                q=latest();self.assertEqual(ClockSource.NATIVE_EXCHANGE,q.event.clock_source)
                self.assertEqual(1,(q.event.observed_at-q.event.source_at).total_seconds())
                last=q.event.sequence
            self.assertEqual(1,len(h.fake.requests))
        # Original AM execution is before PM window start; the retained
        # account cash callback may still be admitted during legal old-owner
        # protection drain immediately before actual PM transition.
        c.now=self.pm_now-timedelta(seconds=12)
        self.book_clock[0]=5
        h.until(lambda:self.balance.health()["sell_book_status"]=="SELL_BOOK_READY",seconds=10)
        self.legacy_clock[0]=max(self.legacy_clock[0],self.balance.health()["next_due_monotonic"])
        self.assertTrue(entered.wait(10));self.assertTrue(self.balance.health()["sell_book_account_active"])
        self.assertEqual(1,len(cash_calls));self.assertEqual(1,len(self.book_calls))
        # Capture actual shared physical token while callback is in flight.
        def physical():
            with c.engine.connect() as db:
                return db.execute(sa.select(c.g.balance_poll_state.c.physical_token).where(
                    c.g.balance_poll_state.c.market=="US",c.g.balance_poll_state.c.account==c.account)).scalar_one()
        token=physical();self.assertTrue(token)
        self.switch_clock()
        if self.LATE:
            self.assertEqual(WSPhase.TRADE_PM,old._coordinator.phase)
            self.assertEqual("am",rt._gate.window.owner)
            self.assertEqual(before_owner,h.s.owner)
            self.assertTrue(h.gate.is_current(before_owner))
            if lineage_fixed:self.assertEqual(active_lineage,registry.read_generation_lifecycle(c.us,before_owner.generation))
        handoff=self.create_handoff()
        self.assertEqual("PM_OLD_SELL_BOOK_DRAIN_PENDING",self._drain_pending(handoff))
        self.assertTrue(self.balance.health()["sell_book_phase_sealed"])
        self.assertTrue(self.balance.health()["sell_book_account_active"])
        self.assertEqual("ACTIVE_THREADS",old._state);self.assertFalse(old._stop.is_set())
        self.assertEqual(token,physical());self.assertIsNone(handoff.successor)
        self.assertEqual((0,0),(self.roster_reads,len(self.new_sockets)))
        competitor=[]
        res=IsolatedBalancePoll(c.g,rt._gate.clock).poll(scope=c.us,writer_term=1,
            read_balance=lambda scope:competitor.append(scope))
        self.assertEqual("BALANCE_READ_ACTIVE",res.status);self.assertEqual([],competitor)
        self.assertEqual(before,cash_state());self.assertEqual(1,len(cash_calls))
        self.assertFalse(release.is_set())
        release.set();h.until(lambda:not self.balance.health()["sell_book_account_active"],seconds=10)
        self.assertEqual(1,len(returns));self.assertLess((returns[0]-self.book_calls[0]).total_seconds(),30)
        self.assertIsNone(physical());self.assertEqual(before,cash_state())
        self.assertEqual("SELL_CASH_OWNED_PROOF_UNPROVEN",self.balance.health()["sell_cash_status"])
        self.book_clock[0]=0
        if self.LATE:
            # Preserve actual physical-stop proof as a test-only oracle:
            # the real registry retire has returned with exact old token
            # inactive; observe before a successor can overwrite it.
            retire=registry.retire;retired=[]
            def record_retirement(owner,*args,**kwargs):
                result=retire(owner,*args,**kwargs)
                if owner==before_owner:
                    with c.engine.connect() as db:
                        row=dict(db.execute(sa.select(registry.owners).where(registry.owners.c.key==registry.key(c.us))).mappings().one())
                        credential=db.execute(sa.select(registry.credentials.c.token).where(
                            registry.credentials.c.fingerprint==old._coordinator.fingerprint)).scalar_one()
                    retired.append((result,row,credential))
                return result
            with patch.object(registry,"retire",side_effect=record_retirement):
                new=self._fresh_owner(handoff,old)
            self.assertEqual(1,len(retired))
            result,row,credential=retired[0]
            self.assertTrue(result);self.assertFalse(row["active"])
            self.assertEqual((before_owner.term,registry.token(before_owner),None),(row["term"],row["token"],credential))
            import json
            self.assertEqual({"scope","owner_id","generation","term"},set(json.loads(row["token"])))
            self.assertNotIn("retired_at",row);self.assertNotIn("phase",row)
            from trader.compact_core_v4.durable_ws_owner import IsolatedWSLeaseRegistry
            # Re-open a new registry object with no old coordinator cache.
            reopened=IsolatedWSLeaseRegistry(c.engine)
            current_owner=self.driver._bridge._supervisor.owner
            self.assertEqual(WSPhase.TRADE_PM,self.driver._coordinator.phase)
            self.assertEqual(before_owner.term+1,current_owner.term)
            self.assertFalse(reopened.is_current(before_owner,credential_fingerprint=old._coordinator.fingerprint))
            self.assertTrue(reopened.is_current(current_owner,credential_fingerprint=self.driver._coordinator.fingerprint))
            with c.engine.connect() as db:
                history=tuple(dict(x) for x in db.execute(sa.select(reopened.generations).where(
                    reopened.generations.c.key==reopened.key(c.us))).mappings())
                current=dict(db.execute(sa.select(reopened.owners).where(
                    reopened.owners.c.key==reopened.key(c.us))).mappings().one())
                columns={x["name"] for x in sa.inspect(db).get_columns(reopened.generations.name)}
                owner_columns={x["name"] for x in sa.inspect(db).get_columns(reopened.owners.name)}
            self.assertEqual({"key","generation_key"},columns)
            self.assertTrue(all(set(x)==columns for x in history))
            self.assertIn(dict(key=reopened.key(c.us),generation_key=sha256(before_owner.generation.encode()).hexdigest()),history)
            self.assertIn(dict(key=reopened.key(c.us),generation_key=sha256(current_owner.generation.encode()).hexdigest()),history)
            self.assertEqual(2,len(history))
            self.assertTrue(current["active"]);self.assertEqual(reopened.token(current_owner),current["token"])
            self.assertNotEqual(registry.token(before_owner),current["token"])
            self.assertFalse({"phase","retired_at","acquired_at"}&owner_columns)
            if lineage_fixed:
                from trader.compact_core_v4.ws_owner import native_quote_witness_digest
                old_lineage=reopened.read_generation_lifecycle(c.us,before_owner.generation)
                new_lineage=reopened.read_generation_lifecycle(c.us,current_owner.generation)
                self.assertIsNotNone(old_lineage);self.assertIsNotNone(new_lineage)
                self.assertEqual(active_lineage["acquired"],old_lineage["acquired"])
                retirement=old_lineage["retired"];self.assertTrue(retirement["verified_disconnect"])
                self.assertTrue(retirement["registry_chronology_qualified"])
                self.assertTrue(retirement["acquired_digest_matches_supervisor"] and retirement["runtime_binding_verified"])
                self.assertEqual(old_lineage["acquired"]["registry_clock"]["domain"],retirement["registry_clock"]["domain"])
                self.assertEqual(old_lineage["acquired"]["identity"],retirement["identity"])
                self.assertEqual(("TRADE_PM","afternoon",True),(new_lineage["acquired"]["phase"],
                    new_lineage["acquired"]["runtime"]["entry"]["owner"],new_lineage["acquired"]["runtime"]["phase_matches_runtime"]))
                self.assertIsNone(new_lineage["retired"])
                self.assertTrue(self.driver._bridge._supervisor._runtime_binding_verified)
                env=retirement["native_envelope"];self.assertFalse(env["complete"]);self.assertTrue(env["overflow"]);self.assertFalse(env["invalid"]);
                exact=next(x for x in env["symbols"] if x["symbol"]==target)
                for quote in (prior_quote,late_quote):
                    witness=dict(sequence=quote.event.sequence,source_at=quote.event.source_at.isoformat(),
                        observed_at=quote.event.observed_at.isoformat(),digest=native_quote_witness_digest(quote))
                    self.assertNotIn(witness,exact["witnesses"])
                self.assertLessEqual(exact["first_sequence"],prior_quote.event.sequence)
                self.assertGreaterEqual(exact["last_sequence"],late_quote.event.sequence)
                self.assertGreaterEqual(exact["count"],40)
                self.assertEqual(16,len(exact["witnesses"]))
                self.assertGreater(exact["witnesses"][0]["sequence"],late_quote.event.sequence)
                with c.engine.connect() as db:
                    for rowid,identity,digest,payload,qhash in old_decisions:
                        row=db.execute(sa.select(e).where(e.c.id==rowid)).mappings().one()
                        self.assertEqual((identity,digest,payload),(row["identity"],row["digest"],row["payload"]))
                        self.assertEqual(qhash,native_quote_witness_digest(decode(row["payload"],row["digest"]).quote))
                from trader.compact_core_v4.native_decision_witness import read_terminal_native_witness
                from trader.compact_core_v4.ws_generation_provenance import digest
                from copy import deepcopy
                retained_proofs={}
                def verify(identity):
                    return read_terminal_native_witness(rt._inbox,rt._sell,reopened,c.us,identity)
                for rowid,identity,event_digest,payload,qhash in old_decisions:
                    value=verify(identity);self.assertIsNotNone(value)
                    self.assertEqual(qhash,value["accepted"]["quote_digest"])
                    self.assertEqual(active_lineage["acquired"]["identity"],value["accepted"]["owner"])
                    retained_proofs[identity]=value
                self.assertEqual({"NO_ORDER","DONE"},{v["state"] for v in retained_proofs.values()})
                self.assertIsNone(read_terminal_native_witness(rt._inbox,rt._sell,reopened,
                    replace(c.us,epoch="foreign-test-epoch"),old_decisions[0][1]))
                hold_id=old_decisions[0][1]
                original_value=retained_proofs[hold_id]
                def probe(label,changes):
                    with c.engine.begin() as db:db.execute(e.update().where(e.c.identity==hold_id).values(**changes))
                    try:self.assertIsNone(verify(hold_id),label)
                    finally:
                        with c.engine.begin() as db:db.execute(e.update().where(e.c.identity==hold_id).values(
                            native_decision_witness=original_value,native_decision_witness_digest=digest(original_value),native_decision_witness_conflict=False,native_decision_witness_committed=True))
                    self.assertEqual(original_value,verify(hold_id))
                for label,field,changed in (("foreign_scope","owner",dict(original_value["accepted"]["owner"],scope_digest="0"*64)),
                    ("wrong_acq","acquisition_digest","0"*64),("wrong_quote","quote_digest","0"*64),
                    ("wrong_native_sequence","sequence",original_value["accepted"]["sequence"]+1),("bool_sequence","sequence",True)):
                    b=deepcopy(original_value);b["accepted"][field]=changed
                    probe(label,dict(native_decision_witness=b,native_decision_witness_digest=digest(b)))
                probe("missing_digest",dict(native_decision_witness_digest=None))
                probe("missing_body",dict(native_decision_witness=None))
                probe("conflict",dict(native_decision_witness_conflict=True))
                probe("no_independent_commit",dict(native_decision_witness_committed=False))
                damaged=deepcopy(original_value);damaged["lane_term"]+=1
                probe("lane_term",dict(native_decision_witness=damaged,native_decision_witness_digest=digest(damaged)))
                sell_id=old_decisions[1][1]
                sell_value=retained_proofs[sell_id]
                damaged=deepcopy(sell_value);damaged["sell"]["qty"]+=1
                with c.engine.begin() as db:db.execute(e.update().where(e.c.identity==sell_id).values(native_decision_witness=damaged,native_decision_witness_digest=digest(damaged)))
                try:self.assertIsNone(verify(sell_id))
                finally:
                    with c.engine.begin() as db:db.execute(e.update().where(e.c.identity==sell_id).values(native_decision_witness=sell_value,native_decision_witness_digest=digest(sell_value)))
                self.assertEqual(sell_value,verify(sell_id))
                action=c.g.actions
                with c.engine.connect() as db:old_action=dict(db.execute(sa.select(action).where(action.c.action_key==ident.action_key)).mappings().one())
                for field,invalid in (("market","KR"),("action","BUY"),("lifecycle_id","foreign-cycle"),("action_instance","wrong-instance")):
                    with c.engine.begin() as db:db.execute(action.update().where(action.c.action_key==ident.action_key).values(**{field:invalid}))
                    try:self.assertIsNone(verify(sell_id),field)
                    finally:
                        with c.engine.begin() as db:db.execute(action.update().where(action.c.action_key==ident.action_key).values(**{field:old_action[field]}))
                    self.assertEqual(sell_value,verify(sell_id))
                buy=rt._buy.outcomes
                for key in (hold_id,sell_id):
                    with c.engine.begin() as db:db.execute(buy.insert().values(identity=key,digest="1"*64,action_key="2"*64,
                        attempt_id="diagnostic-contradiction",client_key="diagnostic-client",qty=1,price_micros=1,fee_micros=0,currency="USD",native_evidence="3"*64))
                    try:self.assertIsNone(verify(key))
                    finally:
                        with c.engine.begin() as db:db.execute(buy.delete().where(buy.c.identity==key))
                    self.assertIsNotNone(verify(key))
                print("V4_DECISION_NATIVE_WITNESS_FIXED",dict(load=self.load,native_packets_after_decisions=count,
                    original_decision_payload_exact=2,old_native_accepted_ring_matches=0,retained_ring=16,overflow=True,
                    decision_specific_durable_witness=2,malformed_foreign_conflict_denials=18,old_hold_no_order=True,old_sell_done=True,
                    original_sell_requests=1,no_consumer=True,authority_unchanged=True,duplicate=0),flush=True)
            provenance=dict(load=self.load,actual_late_am_event=True,
                local_am_owner_protection=True,transient_pm_phase_reused_old_am=True,
                old_generation_registered=True,current_generation_registered=True,
                old_retired_token_scope_verified_only_before_replacement=True,actual_physical_retirement=True,
                new_owner_term=current_owner.term,registry_reopened=True,
                generation_columns=sorted(columns),old_scope_phase_term_history_absent=not lineage_fixed,
                old_acquired_retired_clock_absent=not lineage_fixed,old_phase_not_reconstructible=not lineage_fixed,
                current_token_replaced_old=True,old_event_retained=True)
        else:new=self._fresh_owner(handoff,old)
        self.assertIs(new._sell_cash_source,self.cash_source);self.assertEqual(0,new.health()["sell_cash_source_callbacks"])
        self.assertEqual(before,cash_state());self.assertEqual(0,c.count(c.buy.reserved))
        # Same exact new owner startup quantity and current owned account
        # source. No AM runtime proof/cache is installed or supplied.
        from trader.compact_core_v4.owned_intraday_sell_cash import _candidate
        from trader.compact_core_v4.us_prepared_quantity_rebind import _digest
        pm=new._rt;self.assertIsNot(pm,rt)
        member=next(p for p in pm.verified_workset.holding_proof.proven if p.symbol==target)
        self.assertEqual((5,5,before_member.owner,before_member.cycle_id),
            (member.quantity,member.orderable,member.owner,member.cycle_id))
        self.assertEqual(retained,chain());self.assertIsNone(new._sell_book_ready)
        h.until(lambda:new.health()["next_due_monotonic"] is not None and new.health()["sell_book_due_monotonic"] is not None)
        def next_account():
            n=new.health()["native_callbacks"]
            self.legacy_clock[0]=new.health()["next_due_monotonic"]
            h.until(lambda:new.health()["native_callbacks"]==n+1 and not new.health()["sell_book_account_active"]
                and new.health()["next_due_monotonic"]>self.legacy_clock[0],seconds=12)
        def next_book(status):
            self.book_clock[0]=new.health()["sell_book_due_monotonic"]
            h.until(lambda:new.health()["sell_book_status"]==status and new.health()["sell_book_due_monotonic"]>self.book_clock[0],seconds=12)
        next_account()
        self.assertEqual(c.now.isoformat(),new.health()["original_observed_at"])
        self.assertEqual(0,new.health()["sell_book_source_callbacks"])
        with c.engine.connect() as db:
            row=dict(db.execute(sa.select(c.g.custody).where(c.g.custody.c.market=="US",c.g.custody.c.account==c.account,
                c.g.custody.c.symbol==target)).mappings().one())
            self.assertEqual((5,5,False),(row["holding"],row["orderable"],row["uncertain"]))
            eligible=fixed and not self.LATE
            self.assertEqual(eligible,verify_cash_terminal(db,pm,target))
            self.assertEqual(eligible,_candidate(db,pm) is not None)
            # Independent read-only oracle only; not an input to the actual
            # PM cash worker or any order/cash mutation.
            self.assertTrue(_verify(db,pm,before_member,member,row,None,None,pm._gate.clock(),terminal_only=True))
            if not self.MIXED and not self.LATE:
                import statistics,math
                from time import perf_counter
                samples=[]
                for _ in range(10):
                    start=perf_counter();result=verify_cash_terminal(db,pm,target)
                    samples.append((perf_counter()-start)*1000);self.assertEqual(eligible,result)
                values=sorted(samples);self.assertTrue(all(x>0 and math.isfinite(x) for x in values))
                print("V4_PM_PRIOR_CASH_PROOF_COST",dict(load=self.load,arm="fixed" if fixed else "old",samples=len(values),
                    mean_ms=statistics.mean(values),p50_ms=statistics.median(values),p95_ms=values[math.ceil(.95*len(values))-1],
                    max_ms=values[-1],result=eligible,different_proof_depth=True,no_speed_claim=True),flush=True)
        if not eligible:
            next_book("NO_ELIGIBLE_TERMINAL_SELL")
            self.assertEqual((0,0),(new.health()["sell_book_source_callbacks"],new.health()["sell_cash_source_callbacks"]))
            self.assertEqual(before,cash_state());self.assertEqual(retained,chain())
            if self.LATE:
                self.assertEqual(0,c.count(c.buy.reserved));self.assertEqual(1,len(h.fake.requests))
                if not lineage_fixed:
                    print("V4_WS_OWNER_PHASE_PROVENANCE_BASELINE",dict(**provenance,cash_uncertain=True,cash_journal=0,
                        late_auto_cash_excluded=True,new_buy0=True,duplicate=0),flush=True)
            self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
            if self.LATE and lineage_fixed:
                self.assertEqual(old_lineage,reopened.read_generation_lifecycle(c.us,before_owner.generation))
                new_retired=reopened.read_generation_lifecycle(c.us,current_owner.generation)
                self.assertTrue(new_retired["retired"]["verified_disconnect"])
                self.assertTrue(new_retired["retired"]["runtime_binding_verified"] and new_retired["retired"]["acquired_digest_matches_supervisor"])
                print("V4_WS_OWNER_PHASE_PROVENANCE_FIXED",dict(**provenance,acquired_phase="TRADE_AM",
                    runtime_owner="am",exact_old_phase_immutable=True,exact_native_witnesses=0,envelope_complete=False,
                    old_retirement_before_new_acquire=True,new_owner_phase="TRADE_PM",new_verified_retired=True,
                    registry_clock_separate=True,actual_runtime_binding_verified=True,committed_acquisition_digest_retained=True,cash_uncertain=True,cash_journal=0,no_consumer_activation=True,
                    new_buy0=True,duplicate=0),flush=True)
            print("V4_PM_PRIOR_CASH_CONTROL",dict(load=self.load,original_pm_lookup=False,late_pre_pm_boundary_excluded=self.LATE,fresh_pm_qty=5,old_terminal_qty=5,
                current_native_source=1,original_book_get=0,alternate_get=0,cash_uncertain=True,journal=0,duplicate=0),flush=True)
            return
        if self.MIXED:
            next_book("SELL_BOOK_READY");next_account()
            h.until(lambda:new.health()["sell_cash_status"]=="SELL_CASH_CUSTODY_MISMATCH",seconds=10)
            self.assertEqual(before,cash_state());self.assertEqual(retained,chain())
            self.assertEqual((1,1),(new.health()["sell_book_source_callbacks"],new.health()["sell_cash_source_callbacks"]))
            self.assertEqual(0,c.count(c.buy.reserved));self.assertEqual(1,len(h.fake.requests))
            self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
            print("V4_PM_PRIOR_CASH_LEGACY_MISMATCH",dict(load=self.load,exact_lineage_detected=True,unbound_legacy_custody_denied=True,
                original_book_get=1,alternate_get=1,cash_uncertain=True,journal=0,buy=0,duplicate=0),flush=True)
            return
        # Exact original canonical prior proof and full retained economics
        # are independently checked on every prefilter; coherent body faults
        # are rolled back in isolated savepoints, no callback or cash write.
        from copy import deepcopy
        e=pm._inbox.events;o=pm._sell.outcomes;g=c.g
        faults=[]
        with c.engine.begin() as db:
            out=db.execute(sa.select(o).where(o.c.action_key==ident.action_key)).mappings().one()
            sold=db.execute(sa.select(e).where(e.c.identity==out["identity"])).mappings().one()
            prior=dict(db.execute(sa.select(e).where(e.c.lane_key==sold["lane_key"],e.c.symbol==target,
                e.c.id<sold["id"],e.c.state.in_(("NO_ORDER","DONE"))).order_by(e.c.id.desc()).limit(1)).mappings().one())
            self.assertEqual("NO_ORDER",prior["state"]);self.assertTrue(prior["coverage_proof"])
            def probe(label,mutate):
                with db.begin_nested() as sp:
                    mutate()
                    self.assertFalse(verify_cash_terminal(db,pm,target),label)
                    self.assertIsNone(_candidate(db,pm),label)
                    sp.rollback()
                self.assertIsNotNone(_candidate(db,pm),label);faults.append(label)
            def bad(field,value):
                body=deepcopy(prior["coverage_proof"]);body[field]=value
                return lambda:db.execute(e.update().where(e.c.id==prior["id"]).values(coverage_proof=body,coverage_digest=_digest(body)))
            for field,value in (("holding",11),("orderable",True),("account","foreign"),("lifecycle","foreign-cycle"),
                ("term",99),("writer_term",99),("lane_term",99),("snapshot","account-balance-foreign"),
                ("contract","bad"),("source_digest","bad"),("source_observed","2000-01-01T00:00:00+00:00"),
                ("reason","NO_SIGNAL")):
                probe(field,bad(field,value))
            probe("digest",lambda:db.execute(e.update().where(e.c.id==prior["id"]).values(coverage_digest="0"*64)))
            from trader.compact_core_v4.decision_payload import decode
            reg=self.driver._coordinator.registry
            old_gen=decode(sold["payload"],sold["digest"]).event.generation
            old_key=sha256(old_gen.encode()).hexdigest()
            gen_where=sa.and_(reg.generations.c.key==reg.key(pm._scope),reg.generations.c.generation_key==old_key)
            self.assertIsNotNone(db.execute(sa.select(reg.generations.c.generation_key).where(gen_where)).scalar_one_or_none())
            probe("original_generation_registration_missing",lambda:db.execute(reg.generations.delete().where(gen_where)))
            cust=g.custody
            cust_where=sa.and_(cust.c.market=="US",cust.c.account==c.account,cust.c.symbol==target)
            current_proof=deepcopy(db.execute(sa.select(cust.c.account_source_proof).where(cust_where)).scalar_one())
            current_proof["rows_sha256"]="1"*64
            probe("current_rows_hash_mismatch",lambda:db.execute(cust.update().where(cust_where).values(account_source_proof=current_proof)))
            probe("partial",lambda:db.execute(g.reservations.update().where(g.reservations.c.attempt_id=="pm-partial").values(terminal=False)))
            rr=g.receipts;terminal=dict(db.execute(sa.select(rr).where(rr.c.attempt_id=="pm-partial",
                rr.c.body["observation"]["cumulative_qty"].as_integer()==5)).mappings().one())
            from trader.compact_core_v4.settlement_inbox import _digest as receipt_digest
            body=deepcopy(terminal["body"]);body["observation"]["account_scope"]="foreign-observation"
            probe("foreign_terminal_receipt",lambda:db.execute(rr.update().where(rr.c.digest==terminal["digest"]).values(
                body=body,digest=receipt_digest(body))))
        with patch.object(pm._native_quote_fence,"_bound",None):
            with c.engine.connect() as db:
                self.assertFalse(verify_cash_terminal(db,pm,target));self.assertIsNone(_candidate(db,pm))
        faults.append("no_exact_current_generation")
        self.assertEqual(retained,chain());self.assertEqual(before,cash_state())
        self.assertEqual(0,new.health()["sell_book_source_callbacks"])
        # Actual durable owner refusal before original book (not merely a
        # generic diagnostic). Restore exact synthetic token, no operation.
        reg=self.driver._coordinator.registry;cf=self.driver._coordinator.fingerprint;key=reg.credentials.c.fingerprint==cf
        with c.engine.begin() as db:
            saved=db.execute(sa.select(reg.credentials.c.token).where(key)).scalar_one()
            db.execute(reg.credentials.update().where(key).values(token="foreign-credential-synthetic"))
        try:
            next_book("SELL_BOOK_DURABLE_OWNER_UNPROVEN")
            self.assertEqual(0,new.health()["sell_book_source_callbacks"])
        finally:
            with c.engine.begin() as db:db.execute(reg.credentials.update().where(key).values(token=saved))
        next_book("SELL_BOOK_READY")
        # Actual post-write clock expiry: same fresh source proves complete
        # book/account, then time crosses 30s after cash UPDATE; original
        # ledger/cash journal transaction must roll back.
        crossed=Event()
        def after_update(conn,cursor,statement,params,context,many):
            if statement.lstrip().lower().startswith("update") and c.buy.cash.name.lower() in statement.lower() and "owned-sell-cash-" in str(params):
                c.now+=timedelta(seconds=31);crossed.set()
        sa.event.listen(c.engine,"after_cursor_execute",after_update)
        try:
            next_account()
            h.until(lambda:new.health()["sell_cash_status"]=="SELL_CASH_ORIGINAL_EVIDENCE_UNPROVEN",seconds=10)
            self.assertTrue(crossed.is_set());self.assertEqual(before,cash_state())
        finally:sa.event.remove(c.engine,"after_cursor_execute",after_update)
        # Fresh ordinary source then fresh independently captured book.
        next_account();self.assertEqual(c.now.isoformat(),new.health()["original_observed_at"])
        next_book("SELL_BOOK_READY");next_account()
        h.until(lambda:new.health()["sell_cash_status"]=="SELL_CASH_REFRESHED_NO_ORDER_AUTHORITY",seconds=10)
        fresh,j=cash_state();self.assertEqual((False,1,979250000),(fresh["uncertain"],j,fresh["spendable_micros"]))
        self.assertEqual(retained,chain());self.assertEqual(0,c.count(c.buy.reserved))
        self.assertEqual(1,len(h.fake.requests))
        next_book("NO_ELIGIBLE_TERMINAL_SELL");next_account()
        self.assertEqual((fresh,1),cash_state())
        self.assertEqual((2,2),(new.health()["sell_book_source_callbacks"],new.health()["sell_cash_source_callbacks"]))
        self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        print("V4_PM_PRIOR_CASH_FIXED",dict(load=self.load,exact_prior_member=10,current_member=5,terminal_qty=5,negative_proofs=faults,
            owner_denial_get0=True,post_cash_update_expiry_rollback=True,fresh_original_cash_once=True,journal=1,
            pm_original_book_get=2,pm_alternate_account_get=2,pm_native_callbacks=new.health()["native_callbacks"],
            old_cache_not_carried=True,old_lineage_unchanged=True,new_buy0=True,duplicate=0),flush=True)


class PMCashMixedLegacy(PMCashLineageRecovery):
    MIXED=True


class PMCashLateSource(PMCashLineageRecovery):
    LATE=True


class DecisionWitnessAtomicity(OwnedPhaseHandoffCandidate):
    def test_atomic_terminal_witness_and_missing_proof(self):
        from decimal import Decimal
        from dataclasses import replace
        from trader.compact_core_v4.native_quote_generation_fence import NativeGenerationExpired
        from trader.compact_core_v4.native_decision_witness import read_terminal_native_witness
        from trader.compact_core_v4.ws_generation_provenance import digest
        from trader.execution_state import SemanticActionIdentity
        from trader.compact_core_v4.decision_events import Lane
        h=self.h;c=self.c;rt=c.runtime;e=rt._inbox.events;g=c.g;s0,s1,s2,s3=h.symbols[:4]
        def claim(symbol,mark):
            self.assertEqual(1,h.receive(h.packet(symbol,mark)).queued)
            self.assertEqual("QUEUED",h.bridge.dispatch_one(symbol))
            value=h.bridge.claim_protection(Lane.PB1_PROTECTION,term=1).claim
            self.assertIsNotNone(value);self.assertEqual(symbol,value.item.event.symbol);return value
        def hold(cl):
            a,risk,runner=h.witnesses[cl.item.event.symbol]
            return rt.complete_pb1_hold(cl,**a,risk_witness=risk,runner_evidence=runner,custody_snapshot_id=h.snaps[cl.item.event.symbol])
        def row(cl):
            with c.engine.connect() as db:return dict(db.execute(sa.select(e).where(e.c.identity==cl.identity)).mappings().one())
        def no_marker(cl):
            r=row(cl)
            self.assertIsNone(r["native_decision_witness"]);self.assertIsNone(r["native_decision_witness_digest"])
            self.assertFalse(r["native_decision_witness_conflict"]);self.assertFalse(r["native_decision_witness_committed"])
            return r
        def fail_after_terminal(state,exception):
            hits=[]
            def listener(conn,cur,stmt,params,ctx,multiple):
                if stmt.lstrip().lower().startswith("update "+e.name) and "native_decision_witness" in stmt and state in str(params):
                    hits.append(1);raise exception
            sa.event.listen(c.engine,"after_cursor_execute",listener)
            return hits,listener
        cl=claim(s0,100)
        before=no_marker(cl)
        forged=replace(cl.item,quote=replace(cl.item.quote,last=Decimal("999.9")))
        self.assertIsNone(rt._native_quote_fence.capture_decision_provenance(forged,1))
        hits,listener=fail_after_terminal("NO_ORDER",sa.exc.OperationalError("fixture",{},RuntimeError("physical SQL fault")))
        try:self.assertEqual("US_PROTECTION_HOLD_UNPROVEN",hold(cl))
        finally:sa.event.remove(c.engine,"after_cursor_execute",listener)
        self.assertEqual([1],hits);self.assertEqual(before,no_marker(cl))
        self.assertEqual("US_NATIVE_PROTECTION_HOLD_RECORDED",hold(cl))
        hold_row=row(cl);self.assertIsNotNone(hold_row["native_decision_witness"])
        self.assertEqual("US_ADVISORY_CLAIM_STALE",hold(cl));self.assertEqual(hold_row,row(cl))
        # A partial pre-terminal marker cannot be overwritten by the exact CAS.
        partial=claim(s1,100)
        with c.engine.begin() as db:db.execute(e.update().where(e.c.identity==partial.identity).values(native_decision_witness={"synthetic":"partial"}))
        self.assertEqual("US_NATIVE_PROTECTION_HOLD_RECORDED",hold(partial))
        marker=row(partial);self.assertEqual({"synthetic":"partial"},marker["native_decision_witness"])
        self.assertIsNone(marker["native_decision_witness_digest"]);self.assertTrue(marker["native_decision_witness_conflict"]);self.assertFalse(marker["native_decision_witness_committed"])
        # Genuine accepted quote can be evicted before completion; diagnostic
        # stays absent, original HOLD still records, no additional SQL writes
        # for accepted but not durably offered packets.
        evicted=claim(s2,100);count_before=c.count(e)
        for _ in range(20):h.receive(h.packet(s2,100))
        self.assertEqual(count_before,c.count(e))
        self.assertIsNone(rt._native_quote_fence.capture_decision_provenance(evicted.item,1))
        self.assertEqual("US_NATIVE_PROTECTION_HOLD_RECORDED",hold(evicted))
        self.assertEqual("NO_ORDER",no_marker(evicted)["state"])
        # A coherently preseeded native marker must remain explicitly
        # conflicted if the exact accepted capture has been evicted.
        seeded=claim(h.symbols[4],100)
        from trader.compact_core_v4.us_prepared_protection import build_hold_coverage
        a,risk,runner=h.witnesses[seeded.item.event.symbol]
        with c.engine.connect() as db:
            custody=db.execute(sa.select(g.custody).where(g.custody.c.market=="US",g.custody.c.account==c.account,
                g.custody.c.symbol==seeded.item.event.symbol)).mappings().one()
        cov=build_hold_coverage(rt,seeded,a["position"],custody,runner,"US_NATIVE_PROTECTION_HOLD",rt._protection_gate.clock())
        from trader.compact_core_v4.decision_payload import encode
        pre=dict(hold_row["native_decision_witness"],event_id=seeded.identity,event_digest=encode(seeded.item)[1],
            symbol=seeded.item.event.symbol,hold_digest=cov[1],accepted=rt._native_quote_fence.capture_decision_provenance(seeded.item,1))
        self.assertIsNotNone(pre["accepted"])
        with c.engine.begin() as db:db.execute(e.update().where(e.c.identity==seeded.identity).values(native_decision_witness=pre,native_decision_witness_digest=digest(pre)))
        for _ in range(20):h.receive(h.packet(seeded.item.event.symbol,100))
        self.assertIsNone(rt._native_quote_fence.capture_decision_provenance(seeded.item,1))
        self.assertEqual("US_NATIVE_PROTECTION_HOLD_RECORDED",hold(seeded))
        seed_row=row(seeded)
        self.assertEqual(pre,seed_row["native_decision_witness"]);self.assertEqual(digest(pre),seed_row["native_decision_witness_digest"])
        self.assertEqual(cov[1],seed_row["coverage_digest"]);self.assertTrue(seed_row["native_decision_witness_conflict"]);self.assertFalse(seed_row["native_decision_witness_committed"])
        # SELL terminal event and exact economic linkage roll back together.
        selling=claim(s3,93);before_sell=no_marker(selling);a,_,_=h.witnesses[s3]
        ident=SemanticActionIdentity("practice",c.account,"US",c.us.epoch,"US_STANDARD","cycle-"+s3,"SELL:HARD_STOP_FULL_EXIT",c.us.trading_date)
        def reserve():
            return rt.reserve_hard_stop(selling,**a,identity=ident,attempt_id="witness-atomic-sell",
                client_order_key="witness-atomic-sell",writer_term=1,custody_snapshot_id=h.snaps[s3],verified_fresh_custody=True)
        old_counts=(c.count(g.reservations),c.count(g.attempts),c.count(rt._sell.outcomes))
        hits,listener=fail_after_terminal("DONE",NativeGenerationExpired("fixture late generation fence"))
        try:self.assertEqual("NATIVE_QUOTE_GENERATION_FENCED",reserve().status)
        finally:sa.event.remove(c.engine,"after_cursor_execute",listener)
        self.assertEqual([1],hits);self.assertEqual(before_sell,no_marker(selling))
        self.assertEqual(old_counts,(c.count(g.reservations),c.count(g.attempts),c.count(rt._sell.outcomes)))
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",reserve().status)
        sold=row(selling);self.assertIsNotNone(sold["native_decision_witness"])
        self.assertEqual("ALREADY_LINKED_NO_DISPATCH",reserve().status);self.assertEqual(sold,row(selling))
        self.assertEqual(tuple(n+1 for n in old_counts),(c.count(g.reservations),c.count(g.attempts),c.count(rt._sell.outcomes)))
        self.assertEqual(0,len(h.fake.requests))
        registry=h.coordinator.registry
        self.assertIsNone(read_terminal_native_witness(rt._inbox,rt._sell,registry,c.us,cl.identity))
        self.assertTrue(h.s.stop()) # exact physical retirement; fixture cleanup drops registry only later
        self.assertIsNotNone(read_terminal_native_witness(rt._inbox,rt._sell,registry,c.us,cl.identity))
        self.assertIsNotNone(read_terminal_native_witness(rt._inbox,rt._sell,registry,c.us,selling.identity))
        self.assertIsNone(read_terminal_native_witness(rt._inbox,rt._sell,registry,c.us,partial.identity))
        self.assertIsNone(read_terminal_native_witness(rt._inbox,rt._sell,registry,c.us,evicted.identity))
        self.assertIsNone(read_terminal_native_witness(rt._inbox,rt._sell,registry,c.us,seeded.identity))
        print("V4_DECISION_WITNESS_ATOMIC",dict(load=self.load,real_hold_sql_rollback=True,sell_generation_rollback=True,
            exact_terminal_replay_unchanged=True,payload_forgery_denied=True,partial_marker_preserved=True,unavailable_capture_preseed_conflict=True,
            precommit_eviction_no_witness=True,unoffered_native_packets20_no_db_rows=True,
            retired_exact_witnesses=2,live_read_unqualified=True,fake_requests0=True,duplicate=0),flush=True)

class DecisionWitnessCost(OwnedPhaseHandoffCandidate):
    def test_same_native_independent_hold_cost(self):
        import os,math,statistics
        from time import perf_counter
        from trader.compact_core_v4.decision_events import Lane
        fixed=os.getenv("CC_V4_DECISION_WITNESS_FIXED")=="1"
        h=self.h;c=self.c;rt=c.runtime;e=rt._inbox.events
        samples=[];counts=[];ids=[]
        for wave in range(11):
            calls=[]
            def listener(conn,cur,stmt,params,ctx,multiple):
                calls.append(stmt.split()[0].upper())
            sa.event.listen(c.engine,"after_cursor_execute",listener)
            t0=perf_counter()
            try:
                for symbol in h.symbols:
                    self.assertEqual(1,h.receive(h.packet(symbol,100)).queued)
                    self.assertEqual("QUEUED",h.bridge.dispatch_one(symbol))
                    cl=h.bridge.claim_protection(Lane.PB1_PROTECTION,term=1).claim
                    self.assertIsNotNone(cl);self.assertEqual(symbol,cl.item.event.symbol)
                    a,risk,runner=h.witnesses[symbol]
                    self.assertEqual("US_NATIVE_PROTECTION_HOLD_RECORDED",rt.complete_pb1_hold(cl,**a,
                        risk_witness=risk,runner_evidence=runner,custody_snapshot_id=h.snaps[symbol]))
                    ids.append(cl.identity)
            finally:
                elapsed=(perf_counter()-t0)*1000
                sa.event.remove(c.engine,"after_cursor_execute",listener)
            if wave:
                samples.append(elapsed);counts.append(len(calls))
        self.assertEqual(self.load*11,len(set(ids)));self.assertEqual(self.load*11,len(ids))
        with c.engine.connect() as db:
            rows=db.execute(sa.select(e).where(e.c.identity.in_(ids))).mappings().all()
        self.assertEqual(len(ids),len(rows));self.assertTrue(all(r["state"]=="NO_ORDER" and r["coverage_digest"] for r in rows))
        if fixed:self.assertTrue(all(r["native_decision_witness_committed"] and r["native_decision_witness_digest"] and not r["native_decision_witness_conflict"] for r in rows))
        else:self.assertNotIn("native_decision_witness",e.c.keys())
        self.assertEqual(0,len(h.fake.requests));self.assertEqual(0,c.count(c.g.reservations))
        self.assertTrue(all(x>0 and math.isfinite(x) for x in samples))
        v=sorted(samples)
        print("V4_DECISION_WITNESS_COST",dict(load=self.load,arm="fixed" if fixed else "old",samples=10,held_per_wave=self.load,
            all_actual_holds=len(ids),witnesses=len(ids) if fixed else 0,sql_counts=counts,mean_ms=statistics.mean(v),
            p50_ms=statistics.median(v),p95_ms=v[math.ceil(.95*len(v))-1],max_ms=v[-1],fake_requests=0,duplicate=0),flush=True)
