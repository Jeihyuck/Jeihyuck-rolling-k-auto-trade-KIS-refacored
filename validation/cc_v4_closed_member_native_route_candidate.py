"""Baseline only: exact terminal zero tombstone vs immutable startup protection routing.
Actual composed held a18 source, no product edits or order changes.
"""
from datetime import timedelta
from decimal import Decimal
from collections import Counter
import os,sys,unittest,sqlalchemy as sa,ipaddress
assert os.getenv("GITHUB_ACTIONS")=="true" and os.getenv("CC_V4_ISOLATED_PG")=="1" and os.getenv("V4_DISPOSABLE_CI_SCHEMA")=="1" and os.getenv("DRY_RUN")=="1" and os.getenv("KIS_ENV")=="practice" and os.getenv("ALLOW_REAL_ORDER")=="0"
def guard(event,args):
    if event in {"subprocess.Popen","os.system","socket.sendto","os.exec","os.spawn","os.posix_spawn"}:raise RuntimeError("No external process/transport")
    if event in {"socket.connect","socket.connect_ex"}:
        addr=args[1]
        if not (isinstance(addr,tuple) and addr[:2]==("127.0.0.1",5432)):raise RuntimeError("Only isolated loopback service")
    if event=="socket.getaddrinfo" and args[0] not in {"127.0.0.1","localhost"}:raise RuntimeError("No external DNS")
sys.addaudithook(guard)
from test_owned_zero_cash_composed import ComposedZeroTombstone
from trader.compact_core_v4.holding_ownership import BrokerHolding, OwnershipWitness,verify_holdings
from trader.compact_core_v4.us_owned_zero_custody import verify_closed_member,_no_pending
from trader.compact_core_v4.recovery_sources import CustodyRow
from trader.compact_core_v4.decision_events import Lane
from trader.settlement.schema import applications,evidence
from time import monotonic

class ClosedMemberCandidate(ComposedZeroTombstone):
    def test_exact_closed_member_native_route_and_unproven_fallback(self):
        self.configured_zero();h=self.h;c=h.c;closed=self.full_zero();sibling=h.symbols[1]
        frozen=self.rt.verified_workset
        self.book_due("SELL_BOOK_READY");self.advance(5)
        self.until(lambda:len(self.calls)==2 and self.cadence.health()["zero_custody_status"]=="CUSTODY_REFRESHED_NO_ORDER_AUTHORITY")
        self.assertEqual((0,0,False),self.position_state(closed))
        hp=verify_holdings(scope=c.us,
            broker_rows=tuple(BrokerHolding(c.us,s,0 if s==closed else 10,0 if s==closed else 10) for s in h.symbols),
            ledger_rows=tuple(OwnershipWitness(c.us,s,"US_STANDARD","cycle-"+s,10) for s in h.symbols if s!=closed),
            broker_snapshot_complete=True,ledger_scope_verified=True)
        self.assertTrue(hp.account_proven);self.assertFalse(hp.blocked)
        self.assertNotIn(closed,hp.pb1_symbols);self.assertIn(closed,frozen.holding_proof.pb1_symbols)
        # Current independent broker/ledger proof supplied to existing policy.
        # No fake current holding. The old exact lifecycle remains historical.
        h.hp=hp
        for held,(a,risk,runner) in h.witnesses.items():
            a["holdings"]=hp
            if held==closed:a["position"].update(qty=0,orderable_qty=0)
        rt=self.rt;g=self.g;e=rt._inbox.events;account=dict(market="US",account=self.account)
        before=next(p for p in frozen.holding_proof.proven if p.symbol==closed)
        def exact_zero_current():
            with self.engine.begin() as db:
                g._locked(db,g.writer,account,"term")
                source=db.execute(sa.select(g.balance_poll_state).where(g._where(g.balance_poll_state,account))).mappings().one()
                native=tuple(CustodyRow(*r) for r in source["verified_roster"]["rows"])
                return verify_closed_member(db,rt,before,source,native)
        self.assertTrue(exact_zero_current())
        self.until(lambda:self.driver.health()["durable_roster_current"] and closed not in self.driver.health()["durable_held"])
        initial_health=self.driver.health()
        self.assertIn(closed,initial_health["required_symbols"])
        # Historical exact original order has completed; no economic mutations
        # or uncertain order can be manufactured by an administrative report.
        def economic():
            ts=(g.reservations,g.dispatch_journal,g.ack_bindings,g.receipts,applications,evidence,c.buy.reserved,c.buy.cash)
            with self.engine.connect() as db:
                rows={t.name:tuple(sorted(repr(dict(x)) for x in db.execute(sa.select(t)).mappings())) for t in ts}
                # Healthy sibling canonical HOLD legitimately updates only its
                # coverage metadata. Compare all physical quantities/custody
                # proof and exact closed row, not sibling coverage counters.
                physical=tuple(sorted(repr(tuple(x)) for x in db.execute(sa.select(g.custody.c.market,g.custody.c.account,
                    g.custody.c.symbol,g.custody.c.holding,g.custody.c.orderable,g.custody.c.uncertain,g.custody.c.revision,
                    g.custody.c.snapshot_id,g.custody.c.account_source_proof))))
                closed_row=dict(db.execute(sa.select(g.custody).where(g._where(g.custody,account|{"symbol":closed}))).mappings().one())
                return rows,physical,closed_row
        def events():
            key=rt._inbox.key(c.us,Lane.PB1_PROTECTION)
            with self.engine.connect() as db:
                return dict(db.execute(sa.select(e.c.identity,e.c.state).where(e.c.lane_key==key,e.c.symbol==closed)).all())
        def callbacks():
            with h.lock:return [value for s,value in h.results if s==closed]
        prior_events=events();prior_callbacks=len(callbacks());prior_econ=economic()
        self.assertEqual(1,len(h.fake.requests));self.assertIsNone(self.cadence.snapshot_hint(closed))
        sibling_before=self.driver.health()["protection"][sibling]["count"]
        wave_results=[]
        from collections import defaultdict
        from trader.compact_core_v4.us_closed_member_native_route import symbol_guard
        phase=["normal"];writer_active={};route_connections=set();writer_ms=defaultdict(list);delay_calls=[0]
        def writer_done(conn):
            route_connections.discard(id(conn))
            start=writer_active.pop(id(conn),None)
            if start is not None:writer_ms[start[1]].append((monotonic()-start[0])*1000)
        def trace_after(conn,cur,sql,p,context,many):
            normalized=sql.upper()
            if "SET_CONFIG('STATEMENT_TIMEOUT'" in normalized and "PG_SETTINGS" in normalized:
                route_connections.add(id(conn))
            elif id(conn) in route_connections and "CC_V4_ISO_WRITER" in normalized and "FOR UPDATE NOWAIT" in normalized:
                writer_active[id(conn)]=(monotonic(),phase[0])
            elif normalized.startswith("ROLLBACK TO SAVEPOINT"):writer_done(conn)
        def trace_before(conn,cur,sql,p,context,many):
            if (phase[0]=="budget" and id(conn) in writer_active
                    and sql.lstrip().upper().startswith("SELECT")):
                delay_calls[0]+=1
                cur.execute("SELECT pg_sleep(0.012)")
        for name,fn in (("after_cursor_execute",trace_after),("before_cursor_execute",trace_before),
                         ("commit",writer_done),("rollback",writer_done)):
            sa.event.listen(self.engine,name,fn);self.addCleanup(sa.event.remove,self.engine,name,fn)
        self.advance(1)
        with self.engine.begin() as lock:
            self.assertTrue(symbol_guard(lock,c.us,closed))
            h.push(closed,100)
            self.until(lambda:self.bridge.health().get(closed,{}).get("blocked")=="CLOSED_MEMBER_ROUTE_DEFERRED")
            self.assertEqual(prior_events,events())
            self.hold_wave((sibling,))
            self.assertEqual(prior_events,events())
        self.until(lambda:self.bridge.health()[closed]["closed_member_not_routed"]==1)
        self.assertEqual(prior_events,events());self.assertTrue(exact_zero_current())
        # Pause the exact closed-marker verifier inside the writer-locked
        # diagnostic. It must not hold the global inbox lane: a genuine
        # sibling event is durably admitted while old proof is blocked.
        # A healthy HOLD can still wait for the common account writer.
        from threading import Event
        from unittest.mock import patch
        import trader.compact_core_v4.us_closed_member_native_route as route
        original_verify=route.verify_closed_member;entered=Event();release=Event();paused=[False]
        self.addCleanup(release.set)
        def slow(*args,**kwargs):
            if args[2].symbol==closed and not paused[0]:
                paused[0]=True;entered.set()
                self.assertTrue(release.wait(5))
            return original_verify(*args,**kwargs)
        def sib_events():
            key=rt._inbox.key(c.us,Lane.PB1_PROTECTION)
            with self.engine.connect() as db:return db.execute(sa.select(sa.func.count()).select_from(e).where(
                e.c.lane_key==key,e.c.symbol==sibling)).scalar_one()
        self.advance(1);old_count=sib_events();phase[0]="paused"
        previous=self.driver.health()["protection"][sibling]["count"]
        with patch.object(route,"verify_closed_member",slow):
            h.push(closed,100);self.assertTrue(entered.wait(5))
            try:
                h.push(sibling,100);self.until(lambda:sib_events()>old_count)
                self.assertEqual(prior_events,events())
            finally:release.set()
            self.until(lambda:self.bridge.health()[closed]["closed_member_not_routed"]==2)
            self.until(lambda:self.driver.health()["protection"][sibling]["count"]>previous
                and self.driver.health()["protection"][sibling]["last_status"]=="CANONICAL_HOLD_RECORDED")
        self.assertTrue(exact_zero_current())
        # Actual multi-query latency injection: each native proof SQL gets
        # an additional loopback PG sleep below the per-statement timeout.
        # Aggregate budget must defer rather than suppress or add debt.
        self.advance(1);phase[0]="budget"
        try:
            h.push(closed,100)
            self.until(lambda:delay_calls[0]>=4 and bool(writer_ms["budget"])
                and self.bridge.health().get(closed,{}).get("blocked")=="CLOSED_MEMBER_ROUTE_DEFERRED")
            self.assertEqual(prior_events,events())
            self.assertEqual(2,self.bridge.health()[closed]["closed_member_not_routed"])
        finally:phase[0]="normal"
        self.until(lambda:self.bridge.health()[closed]["closed_member_not_routed"]==3)
        self.assertTrue(exact_zero_current())
        wave_ms=[]
        for idx in range(3):
            self.advance(1)
            prev=events();started=monotonic()
            h.push(closed,100)
            self.until(lambda:self.bridge.health()[closed]["closed_member_not_routed"]==idx+4)
            self.hold_wave(tuple(s for s in h.symbols if s!=closed))
            wave_ms.append((monotonic()-started)*1000)
            self.assertEqual(prev,events())
            wave_results.append(dict(wave=idx+1,event_count=len(events()),new_states={},callbacks=len(callbacks())-prior_callbacks))
        new_events={k:v for k,v in events().items() if k not in prior_events}
        self.assertEqual(0,len(new_events))
        self.assertTrue(exact_zero_current())
        with self.engine.begin() as db:
            g._locked(db,g.writer,account,"term")
            self.assertTrue(_no_pending(db,rt,closed,before.cycle_id))
        self.assertEqual((0,0,False),self.position_state(closed))
        self.assertEqual(prior_econ,economic())
        self.assertEqual(frozen,rt.verified_workset)
        self.assertEqual(1,len(h.fake.requests));self.assertEqual(0,c.count(c.buy.reserved))
        final_health=self.driver.health()
        self.assertIn(closed,final_health["required_symbols"]);self.assertNotIn(closed,final_health["durable_held"])
        self.assertGreaterEqual(final_health["protection"][sibling]["count"]-sibling_before,5)
        self.assertEqual("CANONICAL_HOLD_RECORDED",final_health["protection"][sibling]["last_status"])
        self.assertTrue(self.cash_state()[0]["uncertain"]);self.assertEqual(0,self.cash_state()[1])
        # Corrupt retained marker: preserve the normal native route.
        # Restoring history must not silently erase the new active event.
        where=g._where(g.custody,account|{"symbol":closed})
        with self.engine.begin() as db:
            proof=db.execute(sa.select(g.custody.c.account_source_proof).where(where)).scalar_one()
            db.execute(g.custody.update().where(where).values(account_source_proof=dict(proof,closed_member_digest="bad")))
        # Pause the actual evaluator AFTER durable claim CAS, not merely
        # the claim worker: _active_protection intentionally excludes a
        # never-started PENDING row. Both prior negative runs are retained.
        started_claim=Event();release_claim=Event();self.addCleanup(release_claim.set)
        original_evaluate=self.driver._evaluate
        def waiting(claim):
            if claim.item.event.symbol==closed:
                started_claim.set();self.assertTrue(release_claim.wait(5))
            return original_evaluate(claim)
        with patch.object(self.driver,"_evaluate",waiting):
            try:
                self.advance(1);h.push(closed,100)
                self.assertTrue(started_claim.wait(5));self.assertEqual(6,self.bridge.health()[closed]["closed_member_not_routed"])
                self.assertFalse(exact_zero_current())
            finally:
                with self.engine.begin() as db:db.execute(g.custody.update().where(where).values(account_source_proof=proof))
            self.assertFalse(exact_zero_current())
            self.assertTrue(any(v=="CLAIMED" for k,v in events().items() if k not in prior_events))
            release_claim.set()
        self.assertEqual(1,len(h.fake.requests));self.assertEqual(0,c.count(c.buy.reserved))
        self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        print("V4_CLOSED_MEMBER_DISPATCH_CANDIDATE",dict(load=self.n,native_terminal_zero=True,exact_tombstone_before=True,tombstone_preserved=True,
            guard_busy_deferred=True,slow_proof_sibling_durable_admitted=True,slow_proof_sibling_HOLD_after_writer_release=True,
            corrupt_marker_routes=True,closed_exact_suppressions=6,old_frozen_member=True,all_positive_wave_ms=wave_ms,
            multi_query_budget_deferred=True,actual_pg_delay_calls=delay_calls[0],
            writer_lock_observed_ms=dict(writer_ms),writer_lock_measurement="after acquired until rollback SQL/precommit hook; not wire commit",
            positive_durable_roster_excludes_closed=True,protection_required_after_zero=True,closed_fresh_events=len(new_events),
            closed_event_states=dict(Counter(new_events.values())),closed_callback_status=callbacks()[prior_callbacks:],
            closed_health=final_health["protection_status"].get(closed),healthy_sibling_HOLDs=final_health["protection"][sibling]["count"]-sibling_before,
            wave_results=wave_results,physical_orders=1,new_buy_orders=0,extra_sell_orders=0,duplicate=0,economic_change=False,
            cash_unchanged_uncertain=True),flush=True)

    def setup_exact_zero(self):
        self.configured_zero();h=self.h;c=h.c;closed=self.full_zero()
        frozen=self.rt.verified_workset
        self.book_due("SELL_BOOK_READY");self.advance(5)
        self.until(lambda:len(self.calls)==2 and self.cadence.health()["zero_custody_status"]=="CUSTODY_REFRESHED_NO_ORDER_AUTHORITY")
        self.assertEqual((0,0,False),self.position_state(closed))
        hp=verify_holdings(scope=c.us,
            broker_rows=tuple(BrokerHolding(c.us,s,0 if s==closed else 10,0 if s==closed else 10) for s in h.symbols),
            ledger_rows=tuple(OwnershipWitness(c.us,s,"US_STANDARD","cycle-"+s,10) for s in h.symbols if s!=closed),
            broker_snapshot_complete=True,ledger_scope_verified=True)
        self.assertTrue(hp.account_proven);self.assertFalse(hp.blocked)
        h.hp=hp
        for held,(a,risk,runner) in h.witnesses.items():
            a["holdings"]=hp
            if held==closed:a["position"].update(qty=0,orderable_qty=0)
        return h,c,closed,frozen

    def test_other_symbol_urgent_receipt_while_closed_route_guard_held(self):
        from unittest.mock import patch
        from trader.compact_core_v4.us_closed_member_native_route import symbol_guard
        from test_us_session_runtime import receipt
        h,c,closed,frozen=self.setup_exact_zero();sibling=h.symbols[1];rt=self.rt;g=self.g;e=rt._inbox.events
        lane=rt._inbox.key(c.us,Lane.PB1_PROTECTION)
        def events():
            with self.engine.connect() as db:return db.execute(sa.select(sa.func.count()).select_from(e).where(
                e.c.lane_key==lane,e.c.symbol==closed)).scalar_one()
        original_events=events();self.assertEqual(1,len(h.fake.requests))
        send=h.reserve_send
        def unique(claim,attempt,broker,**kw):
            return send(claim,attempt,"201" if claim.item.event.symbol==sibling else broker,**kw)
        self.advance(1)
        with patch.object(h,"reserve_send",unique),patch.object(self.driver,"_claim",return_value="FIXTURE_PAUSED_ORDINARY"),self.engine.begin() as lock:
            self.assertTrue(symbol_guard(lock,c.us,closed))
            h.push(closed,100)
            self.until(lambda:self.bridge.health().get(closed,{}).get("blocked")=="CLOSED_MEMBER_ROUTE_DEFERRED")
            self.assertEqual(original_events,events())
            self.send(sibling,True)
            ident,attempt=self.sells[sibling]
            with self.engine.connect() as db:
                ack=db.execute(sa.select(g.ack_bindings).where(g.ack_bindings.c.attempt_id==attempt)).mappings().one()
                self.assertEqual(("201",sibling,"SELL"),(ack["broker_order_no"],ack["symbol"],ack["side"]))
                self.assertTrue(db.execute(sa.select(e.c.id).where(
                    e.c.lane_key==lane,e.c.symbol==sibling,e.c.urgent_hard.is_(True),e.c.state=="DONE")).first())
            for qty in (4,10):
                d=rt.receipts.receive(identity=ident,symbol=sibling,attempt_id=attempt,
                    observation=receipt(ident,attempt,"201","SELL",10,qty,"93.00"),authoritative_fill=True)
                def applied():
                    with self.engine.connect() as db:return db.execute(sa.select(g.reservations.c.filled).where(
                        g.reservations.c.attempt_id==attempt)).scalar_one()==qty
                self.until(applied)
                self.assertEqual("APPLIED",rt.receipts.drain(d))
            self.assertEqual(original_events,events())
            self.assertEqual(2,len(h.fake.requests));self.assertEqual(0,c.count(c.buy.reserved))
            self.assertEqual(0,self.position_state(sibling)[0])
            self.assertTrue(self.cash_state()[0]["uncertain"])
        self.assertEqual(frozen,rt.verified_workset)
        self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        print("V4_CLOSED_ROUTE_INDEPENDENT_HARD_STOP",dict(load=self.n,closed_native_head_retained=True,
            sibling_hard_sell_once=True,actual_urgent_claim=True,partial_full_receipt=True,closed_events_unchanged=True,
            physical_orders=2,new_buy_orders=0,duplicate=0,original_membership_unchanged=True),flush=True)

    def test_restart_current_zero_unknown_original_and_new_cycle_normal_route(self):
        from test_balance_poll import witness
        from trader.compact_core_v4.native_ws_ingress import NativeSubscription
        h,c,closed,frozen=self.setup_exact_zero();scope=c.us
        self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        old_generation=h.s.owner.generation
        c.restart(frozen.holding_proof,c.expected);rt=c.runtime;self.g=c.g;g=c.g
        subs=[NativeSubscription(s,"NASDAQ") for s in h.symbols+(c.symbol,)]
        self.advance(1);h.wire_start(rt,subs,term=2)
        self.assertNotEqual(old_generation,h.s.owner.generation)
        def native_rows(omit=False):
            return tuple(CustodyRow(s,0 if s==closed else 10,0 if s==closed else 10) for s in h.symbols if not(omit and s==closed))
        def current(omit=False):
            return rt.refresh_pb1_balance_source(read_balance=lambda s:witness(s,c.account,c.now,native_rows(omit)))
        self.assertEqual("BALANCE_SOURCE_VERIFIED",current().source_status)
        def dispatch(expect):
            self.assertEqual(1,h.receive(h.packet(closed,100)).queued)
            def step():
                status=h.bridge.dispatch_one(closed)
                if status=="CLOSED_MEMBER_ROUTE_DEFERRED":return False
                self.assertEqual(expect,status);return True
            h.until(step)
        dispatch("EXACT_CLOSED_MEMBER_NOT_ROUTED")
        self.assertEqual(1,h.bridge.health()[closed]["closed_member_not_routed"])
        old_e=rt._inbox.events;key=rt._inbox.key(scope,Lane.PB1_PROTECTION)
        # Actual complete provider refresh omits the explicit zero. Existing
        # historical marker remains; no current zero may be inferred.
        self.advance(1);self.assertEqual("BALANCE_SOURCE_VERIFIED",current(omit=True).source_status)
        dispatch("QUEUED")
        claim=h.bridge.claim_protection(Lane.PB1_PROTECTION,term=1).claim
        self.assertIsNotNone(claim);self.assertEqual(closed,claim.item.event.symbol)
        self.assertEqual(h.s.owner.generation,claim.item.event.generation)
        self.assertTrue(h.s.stop())
        # Deliberate isolated adversarial new physical lifecycle, not a
        # claimed actual new BUY or cash release. Keep old historical marker
        # and old started advisory; a positive replacement must not be
        # suppressed or authorize a purchase by mere symbol identity.
        newcycle="synthetic-new-cycle";physical=dict(market="US",account=c.account,symbol=closed)
        with self.engine.begin() as db:
            g._locked(db,g.writer,dict(market="US",account=c.account),"term")
            db.execute(g.custody.update().where(g._where(g.custody,physical)).values(holding=2,orderable=2,uncertain=True))
            db.execute(g.binding.insert().values(**physical,epoch=scope.epoch,owner="US_STANDARD",lifecycle=newcycle))
        new_hp=verify_holdings(scope=scope,
            broker_rows=tuple(BrokerHolding(scope,s,2 if s==closed else 10,2 if s==closed else 10) for s in h.symbols),
            ledger_rows=tuple(OwnershipWitness(scope,s,"US_STANDARD",newcycle if s==closed else "cycle-"+s,2 if s==closed else 10) for s in h.symbols),
            broker_snapshot_complete=True,ledger_scope_verified=True)
        self.assertTrue(new_hp.account_proven);self.assertFalse(new_hp.blocked)
        c.restart(new_hp,c.expected);rt=c.runtime
        self.advance(1);h.wire_start(rt,subs,term=3)
        dispatch("QUEUED");self.assertEqual(0,h.bridge.health()[closed]["closed_member_not_routed"])
        with self.engine.connect() as db:
            prior=db.execute(sa.select(old_e).where(old_e.c.identity==claim.identity)).mappings().one()
            self.assertEqual(("CLAIMED",claim.token,claim.term),(prior["state"],prior["token"],prior["term"]))
            self.assertTrue(db.execute(sa.select(old_e.c.id).where(old_e.c.lane_key==key,
                old_e.c.symbol==closed,old_e.c.state=="PENDING")).first())
        self.assertEqual(1,len(h.fake.requests));self.assertEqual(0,c.count(c.buy.reserved))
        self.assertTrue(h.s.stop())
        print("V4_CLOSED_ROUTE_RESTART_NEGATIVES",dict(load=self.n,physical_retired_new_generation=True,
            exact_explicit_zero_after_restart=True,actual_native_omitted_zero_routes=True,
            synthetic_positive_new_cycle_routes=True,prior_started_claim_token_unchanged=True,
            physical_orders=1,new_buy_orders=0,duplicate=0),flush=True)
if __name__=="__main__":
    # Existing exact fixture's disposable tables allowed only after a fixed
    # local service identity and empty schema check; no external DSN.
    engine=sa.create_engine("postgresql+psycopg2://postgres:postgres@127.0.0.1:5432/cc_v4_isolated")
    with engine.connect() as c:
        name,user,ip,port=c.execute(sa.text("select current_database(),current_user,host(inet_server_addr()),inet_server_port()")).one()
        assert (name,user,port)==("cc_v4_isolated","postgres",5432)
        ip=ipaddress.IPv4Address(ip)
        assert ip.is_loopback or any(ip in ipaddress.IPv4Network(net) for net in ("10.0.0.0/8","172.16.0.0/12","192.168.0.0/16"))
        assert c.execute(sa.text("select count(*) from information_schema.tables where table_schema='public'")).scalar_one()==0
    engine.dispose()
    result=unittest.TextTestRunner(verbosity=2).run(unittest.TestSuite([
        ClosedMemberCandidate("test_exact_closed_member_native_route_and_unproven_fallback"),
        ClosedMemberCandidate("test_other_symbol_urgent_receipt_while_closed_route_guard_held"),
        ClosedMemberCandidate("test_restart_current_zero_unknown_original_and_new_cycle_normal_route")]))
    assert result.testsRun==3 and not result.skipped and result.wasSuccessful()
