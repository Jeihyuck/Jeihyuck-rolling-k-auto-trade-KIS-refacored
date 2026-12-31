"""Exact phase patch: original book only sealed, no cached AM source transfer."""
from datetime import timedelta
from dataclasses import replace
from threading import Event
from time import monotonic,sleep
from unittest.mock import patch
import sqlalchemy as sa
from test_owned_pm_split_sell_book_baseline import PMBookBaseline
from test_owned_phase_handoff_baseline import plan,at
from test_balance_poll import witness
from test_us_session_runtime import receipt
from trader.compact_core_v4.owned_us_phase_handoff import IsolatedUSPhaseHandoff
from trader.compact_core_v4.isolated_ws_supervisor import FixtureNativeSocket
from trader.compact_core_v4.owned_native_balance_cadence import IsolatedOwnedNativeBalanceCadence


class PMBookFixed(PMBookBaseline):
    def create_handoff(self,mode="same"):
        h=self.h;c=self.c;self.new_sockets=[];self.roster_reads=0
        def read(scope):self.roster_reads+=1;return self.account(scope)
        def factory():
            socket=FixtureNativeSocket();self.new_sockets.append(socket);return socket
        def evaluate(rt,claim):
            symbol=claim.item.event.symbol;hint=self.driver._balance_cadence.snapshot_hint(symbol)
            if hint is not None:h.snaps[symbol]=hint
            return h.evaluate(claim)
        book=self.book_source if mode!="missing_book" else None
        if mode=="wrong_book":book=lambda scope:self.book_source(scope)
        cash=self.driver._balance_cadence._sell_cash_source
        if mode=="missing_cash":cash=None
        if mode=="wrong_cash":cash=lambda scope:self.cash_source(scope)
        target=plan(c.us,"afternoon",cutoff=at(15,40,day=c.us.trading_date))
        return IsolatedUSPhaseHandoff(old=self.driver,target=target,prep_journal=c.journal,commitments=c.expected,
            subscriptions=h.coordinator.subscriptions,read_balance=read,transport_factory=factory,read_minutes=self.read,
            evaluate_entry=lambda rt,claim:self.evaluate_entry(claim),evaluate=evaluate,urgent_inputs=lambda rt,s:h.urgent_inputs(s),
            read_boundary_balance=lambda **kw:witness(c.us,c.account,c.now,h.native_rows()),read_original=lambda **kw:None,
            legacy_history_books=self.history_source,sell_book=book,sell_cash_account=cash)

    def _drain_pending(self,handoff):
        deadline=monotonic()+5
        with patch("trader.compact_core_v4.us_atr_daily_source.us_calendar_load_error",return_value=None):
            while True:
                status=handoff.step(timeout=.05)
                if status=="PM_OLD_SELL_BOOK_DRAIN_PENDING":break
                self.assertIn(status,("PM_OLD_LEGACY_DRAIN_PENDING","PM_OLD_BOUNDARY_DRAIN_PENDING","PM_OLD_STOP_BUSY"))
                self.assertLess(monotonic(),deadline);sleep(.02)
        return status

    def _fresh_owner(self,handoff,old):
        self.legacy_clock[0]=0;self.advance_handoff(handoff)
        self.assertEqual("STOPPED",old._state)
        self.assertFalse(self.h.gate.is_current(self.old_owner))
        new=self.driver._balance_cadence
        self.assertIsNot(new,old._balance_cadence)
        self.assertIs(new._sell_book_source,self.book_source)
        self.assertTrue(new._zero_source_enabled and new.sell_book_enabled)
        self.assertEqual(0,new.health()["sell_book_source_callbacks"])
        self.assertEqual(0,new.health()["sell_cash_source_callbacks"])
        self.assertFalse(new.health()["sell_book_phase_sealed"])
        self.assertIsNone(new._sell_book_ready)
        self.assertFalse(new._sell_account_active)
        self.assertEqual("SELL_BOOK_SESSION_FENCED",old._balance_cadence.step_sell_book(self.driver))
        return new

    def test_book_drain_preserves_old_native_protection_receipt(self):
        self.block_book=True;old=self.launch_book();h=self.h;c=self.c;rt=c.runtime
        first,held,healthy=h.symbols[:3]
        def qty(symbol):
            with c.engine.connect() as db:
                return db.execute(sa.select(c.g.custody.c.holding).where(c.g.custody.c.market=="US",c.g.custody.c.account==c.account,
                    c.g.custody.c.symbol==symbol)).scalar_one()
        previous_notice=self.balance.health()["receipt_notice"]
        c.now+=timedelta(seconds=2);h.push(first,93)
        h.until(lambda:qty(first)==0,seconds=10)
        h.until(lambda:self.balance.health()["receipt_notice"]>previous_notice,seconds=10)
        h.hp=replace(h.hp,proven=tuple(p for p in h.hp.proven if p.symbol!=first))
        for symbol,(a,risk,runner) in h.witnesses.items():
            if symbol!=first:a["holdings"]=h.hp
        self.book_clock[0]=5;self.assertTrue(self.book_entered.wait(10))
        self.legacy_clock[0]=10
        h.until(lambda:self.balance.health()["original_observed_at"]==c.now.isoformat(),seconds=10)
        original=h.reserve_send;identities={}
        def delayed(claim,attempt,broker,*,bind,fill):
            is_delayed=claim.item.event.symbol==held
            ident=original(claim,attempt,broker,bind=bind,fill=False if is_delayed else fill)
            if is_delayed and ident is not None:identities["held"]=(ident,attempt,broker)
            return ident
        h.reserve_send=delayed
        c.now+=timedelta(seconds=2);h.push(held,93);h.until(lambda:"held" in identities,seconds=10)
        ident,attempt,broker=identities["held"]
        self.assertEqual(2,len(h.fake.requests));self.assertEqual(10,qty(held))
        self.switch_clock();self.legacy_clock[0]=20
        handoff=self.create_handoff()
        self.assertEqual("PM_OLD_SELL_BOOK_DRAIN_PENDING",self._drain_pending(handoff))
        self.assertTrue(old._balance_cadence.health()["sell_book_phase_sealed"])
        self.assertTrue(old._balance_cadence.health()["sell_book_phase_step_active"])
        self.assertFalse(old._stop.is_set());self.assertEqual("ACTIVE_THREADS",old._state)
        h.until(lambda:self.balance.health()["original_observed_at"]==c.now.isoformat(),seconds=10)
        before=old.health()["protection"][healthy]["sequence"];arrival=monotonic();h.push(healthy,100)
        dg=rt.receipts.receive(identity=ident,symbol=held,attempt_id=attempt,
            observation=receipt(ident,attempt,broker,"SELL",10,10,"93.00"),authoritative_fill=True)
        self.assertTrue(dg)
        h.until(lambda:old.health()["protection"][healthy]["sequence"]>before
            and old.health()["protection"][healthy]["last_status"]=="CANONICAL_HOLD_RECORDED",seconds=10)
        hold_ms=(monotonic()-arrival)*1000
        h.until(lambda:qty(held)==0,seconds=10);receipt_ms=(monotonic()-arrival)*1000
        self.assertEqual("APPLIED",rt.receipts.drain(dg))
        h.hp=replace(h.hp,proven=tuple(p for p in h.hp.proven if p.symbol!=held))
        self.assertEqual((0,0),(self.roster_reads,len(self.new_sockets)));self.assertIsNone(handoff.successor)
        self.assertTrue(h.gate.is_current(self.old_owner));self.assertFalse(self.book_release.is_set())
        self.assertEqual(1,len(self.book_calls));self.assertEqual(2,len(h.fake.requests))
        self.assertEqual("PM_OLD_SELL_BOOK_DRAIN_PENDING",self._drain_pending(handoff))
        self.book_release.set()
        h.until(lambda:not old._balance_cadence.health()["sell_book_phase_step_active"],seconds=10)
        self.assertEqual("SELL_BOOK_PHASE_SUPERSEDED",old._balance_cadence.health()["sell_book_status"])
        self.assertIsNone(old._balance_cadence._sell_book_ready)
        new=self._fresh_owner(handoff,old)
        self.assertNotIn(first,c.runtime._workset.pb1_holdings);self.assertNotIn(held,c.runtime._workset.pb1_holdings)
        self.assertEqual(len(h.symbols)-2,len(c.runtime._workset.pb1_holdings))
        with c.engine.connect() as db:
            cash=db.execute(sa.select(c.buy.cash.c.uncertain).where(c.buy.cash.c.market=="US",c.buy.cash.c.account==c.account)).scalar_one()
            self.assertTrue(cash)
        self.assertEqual(0,c.count(c.buy.reserved));self.assertEqual(1,len(self.book_calls))
        self.assertEqual(2,len(h.fake.requests));self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        print("V4_PM_BOOK_PRESTOP_FIXED",dict(load=self.load,old_book_physically_blocked=True,old_native_owner_current=True,
            canonical_progress=1,receipt_applied=1,hold_ms=hold_ms,receipt_ms=receipt_ms,old_book_result_discarded=True,
            old_callback_count=1,new_owner_before_release=0,new_generation=2,fresh_config=True,old_zero_cash_remains_unverified=True,buy0=True,duplicate=0),flush=True)

    def test_exact_callbacks_and_fresh_successor_config(self):
        # Both modes enabled; no terminal source should run in this empty
        # lawful handoff control. Exact callback identity required.
        init=IsolatedOwnedNativeBalanceCadence.__init__
        def cash_source(scope):self.fail("no terminal SELL source in config-only control")
        self.cash_source=cash_source
        def both(obj,**kw):
            init(obj,**dict(kw,read_sell_cash=self.cash_source))
        with patch.object(IsolatedOwnedNativeBalanceCadence,"__init__",both):
            old=self.launch_book()
        h=self.h;self.switch_clock()
        for mode in ("missing_book","wrong_book","missing_cash","wrong_cash"):
            with self.assertRaises(ValueError):self.create_handoff(mode)
            self.assertEqual((0,0),(self.roster_reads,len(self.new_sockets)))
            self.assertEqual("ACTIVE_THREADS",old._state);self.assertFalse(old._stop.is_set())
        handoff=self.create_handoff();new=self._fresh_owner(handoff,old)
        self.assertIs(new._sell_cash_source,self.cash_source)
        self.assertEqual([],self.book_calls);self.assertEqual([],h.fake.requests)
        self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        print("V4_PM_BOOK_CONFIG_FIXED",dict(load=self.load,missing_or_wrong4_denied=True,new_generation=2,
            fresh_book_cash_callbacks_exact=True,zero_source_config_preserved=True,old_cache_not_carried=True,orders=0),flush=True)

    def test_seal_before_physical_original_book_admission(self):
        from trader.compact_core_v4 import us_owned_zero_custody as module
        reached=Event();release=Event();self.addCleanup(release.set)
        original=module.discover_zero
        def pause(rt):
            result=original(rt)
            if result is not None and rt._gate.window.owner=="am" and not reached.is_set():
                reached.set();self.assertTrue(release.wait(20))
            return result
        old=self.launch_book();h=self.h;c=self.c;first=h.symbols[0]
        c.now+=timedelta(seconds=2);h.push(first,93)
        def qty():
            with c.engine.connect() as db:return db.execute(sa.select(c.g.custody.c.holding).where(
                c.g.custody.c.market=="US",c.g.custody.c.account==c.account,c.g.custody.c.symbol==first)).scalar_one()
        h.until(lambda:qty()==0)
        h.hp=replace(h.hp,proven=tuple(p for p in h.hp.proven if p.symbol!=first))
        with patch.object(module,"discover_zero",pause):
            self.book_clock[0]=5;self.assertTrue(reached.wait(10))
            self.assertEqual([],self.book_calls)
            self.switch_clock();handoff=self.create_handoff()
            self.assertEqual("PM_OLD_SELL_BOOK_DRAIN_PENDING",self._drain_pending(handoff))
            self.assertFalse(old._stop.is_set());self.assertTrue(old._balance_cadence.health()["sell_book_phase_sealed"])
            self.assertEqual((0,0),(self.roster_reads,len(self.new_sockets)))
            release.set();h.until(lambda:not old._balance_cadence.health()["sell_book_phase_step_active"])
            self.assertEqual([],self.book_calls);self.assertIsNone(old._balance_cadence._sell_book_ready)
            self._fresh_owner(handoff,old)
        self.assertEqual(1,len(h.fake.requests));self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        print("V4_PM_BOOK_PRE_ADMISSION_SEAL",dict(load=self.load,old_book_callbacks0=True,old_owner_retired=True,
            new_generation=2,duplicate=0),flush=True)

    def test_admitted_alternate_account_phase_seal_discards_cash_without_overlap(self):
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
                return self.book_clock[0] if owner is not None and owner._threads.get("native_sell_cash_book") is current_thread() else clock()
            init(obj,**dict(kw,clock=owned_clock),zero_source_enabled=True,read_sell_book=book,read_sell_cash=cash)
        with patch.object(IsolatedOwnedNativeBalanceCadence,"__init__",configured):
            self.launch_am_legacy()
        old=self.driver;rt=c.runtime
        h.until(lambda:all(self.observer.health()["observations"].get(s,{}).get("status")=="HARD_STOP_OBSERVED" for s in ("DHR","TMO")),seconds=20)
        h.until(lambda:self.balance.health()["sell_book_due_monotonic"] is not None)
        # Native original times remain less than 30 seconds apart over the
        # legal immutable AM→PM transition; seal, not aged book, is tested.
        c.now=self.pm_now-timedelta(seconds=12)
        self.legacy_clock[0]=self.balance.health()["next_due_monotonic"]
        h.until(lambda:self.balance.health()["original_observed_at"]==c.now.isoformat(),seconds=10)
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
        with c.engine.connect() as db:self.assertTrue(verify_cash_terminal(db,rt,target))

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
        self.switch_clock();handoff=self.create_handoff()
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
        new=self._fresh_owner(handoff,old)
        self.assertIs(new._sell_cash_source,self.cash_source);self.assertEqual(0,new.health()["sell_cash_source_callbacks"])
        self.assertEqual(before,cash_state());self.assertEqual(0,c.count(c.buy.reserved))
        # Baseline only: actual new PM native source worker has fresh
        # configuration, nothing carried from AM. The retained AM order
        # has settled economically but cash stayed uncertain due phase seal.
        pm=new._rt;self.assertIsNot(pm,rt)
        member=next(p for p in pm.verified_workset.holding_proof.proven if p.symbol==target)
        self.assertEqual((5,5,before_member.owner,before_member.cycle_id),
            (member.quantity,member.orderable,member.owner,member.cycle_id))
        self.assertEqual(retained,chain())
        self.assertIsNone(new._sell_book_ready)
        h.until(lambda:new.health()["next_due_monotonic"] is not None and new.health()["sell_book_due_monotonic"] is not None)
        self.legacy_clock[0]=max(new.health()["next_due_monotonic"],new.health()["sell_book_due_monotonic"])
        h.until(lambda:new.health()["original_observed_at"]==c.now.isoformat() and new.health()["native_callbacks"]==1,seconds=10)
        h.until(lambda:new.health()["sell_book_status"]=="NO_ELIGIBLE_TERMINAL_SELL",seconds=10)
        self.assertEqual(0,new.health()["sell_book_source_callbacks"]);self.assertEqual(0,new.health()["sell_cash_source_callbacks"])
        self.assertEqual(1,len(self.book_calls));self.assertEqual(1,len(cash_calls))
        self.assertEqual(before,cash_state());self.assertEqual(retained,chain())
        with c.engine.connect() as db:
            row=dict(db.execute(sa.select(c.g.custody).where(c.g.custody.c.market=="US",c.g.custody.c.account==c.account,
                c.g.custody.c.symbol==target)).mappings().one())
            self.assertEqual((5,5,False),(row["holding"],row["orderable"],row["uncertain"]))
            self.assertFalse(verify_cash_terminal(db,pm,target))
            # Read-only comparison oracle: exact AM frozen membership and
            # durable original terminal lineage, no reference is installed
            # in the real PM worker or used as trade/cash authority.
            self.assertTrue(_verify(db,pm,before_member,member,row,None,None,pm._gate.clock(),terminal_only=True))
        self.assertEqual(0,c.count(c.buy.reserved));self.assertEqual(1,len(h.fake.requests))
        print("V4_PM_PRIOR_AM_TERMINAL_CASH_BASELINE",dict(load=self.load,am_start_qty=10,terminal_sell_qty=5,
            pm_start_qty=5,current_native_holding=5,original_receipts=2,original_chain_unchanged=True,
            am_read_only_terminal_verified=True,pm_current_lookup=False,read_only_exact_prior_member_lineage=True,
            pm_native_source=1,pm_original_book_get=0,pm_alternate_account_get=0,cash_uncertain=True,cash_journal=0,
            old_cache_not_carried=True,new_buy=0,duplicate=0),flush=True)
        self.assertEqual(1,len(h.fake.requests));self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        print("V4_PM_ADMITTED_ACCOUNT_SEAL",dict(load=self.load,book_age_seconds=(returns[0]-self.book_calls[0]).total_seconds(),
            original_account_physically_active=True,competitor_get=0,old_cash_mutation=0,old_cash_journal=0,
            no_successor_before_return=True,current_lease_cleared=True,old_source_callbacks=1,new_generation=2,
            new_cash_callbacks=0,duplicate=0,physical_account_lease_protection_progress_not_claimed=True),flush=True)
