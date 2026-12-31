"""Actual isolated native Runner stage orphan safety, no real transport."""
from dataclasses import replace
from datetime import date,timedelta
from decimal import Decimal
from hashlib import sha256
import os
import json
import unittest
import sqlalchemy as sa

from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.us_runner_stage_ledger import read_runner_stages,stage_eligible
from trader.compact_core_v4.us_runner_native_proposal import propose_us_runner,runner_client_key
from trader.compact_core_v4.holding_ownership import BrokerHolding,OwnershipWitness,verify_holdings
from trader.settlement.schema import applications,evidence
import test_us_runner_stage_ledger as runner
import test_us_runner_quote_refresh as refresh_fixture

BASELINE=os.getenv("CC_V4_RUNNER_ORPHAN_BASELINE")=="1"


class NativeRunnerOrphan(runner.USRunnerStageLedger):
    def stage_args(self,**changes):
        return dict(scope=self.s,symbol=self.sym,cycle=self.stage.cycle,native_lifecycle=self.stage.native_lifecycle,
            portfolio_epoch=self.stage.portfolio_epoch,contract_sha=self.stage.contract_sha,
            outcomes=self.rt._sell.outcomes,events=self.rt._inbox.events)|changes
    def stage_in(self,db,**changes):
        return read_runner_stages(db,self.g,**self.stage_args(**changes))
    def expect_orphan(self,db,**changes):
        stage=self.stage_in(db,**changes)
        self.assertEqual(("NOT_TRIGGERED","NOT_TRIGGERED") if BASELINE else ("BLOCKED","BLOCKED"),(stage.partial,stage.final))
        self.assertEqual(BASELINE,stage_eligible(stage,"PROFIT_DEFENSE_PARTIAL"))
        return stage
    def economic_rows(self,db,table):
        return db.execute(sa.select(table).where(table.c.market=="US",table.c.account_scope==self.account,
            table.c.position_cycle_id==self.stage.cycle)).mappings().all()
    def erase_root(self,db,p):
        self.assertEqual(1,db.execute(self.g.attempts.delete().where(self.g.attempts.c.attempt_id=="runner-part")).rowcount)
        self.assertEqual(1,db.execute(self.g.actions.delete().where(self.g.actions.c.action_key==p.identity.action_key)).rowcount)
    def witness_tables(self,receipt):
        g=self.g;o=self.rt._sell.outcomes
        return {
            "reservation":(g.reservations,g.reservations.c.attempt_id=="runner-part"),
            "proof":(g.us_runner_proofs,g.us_runner_proofs.c.attempt_id=="runner-part"),
            "ack":(g.ack_bindings,g.ack_bindings.c.attempt_id=="runner-part"),
            "dispatch":(g.dispatch_journal,g.dispatch_journal.c.attempt_id=="runner-part"),
            "receipt":(g.receipts,g.receipts.c.digest==receipt),
            "outcome":(o,o.c.attempt_id=="runner-part"),
            "application":(applications,sa.and_(applications.c.market=="US",applications.c.account_scope==self.account,
                applications.c.position_cycle_id==self.stage.cycle)),
            "evidence":(evidence,sa.and_(evidence.c.market=="US",evidence.c.account_scope==self.account,
                evidence.c.position_cycle_id==self.stage.cycle)),
        }
    def test_actual_settled_primary_orphan_and_each_retained_witness(self):
        p=self.reserve_fixture()
        self.assertEqual("ACTIVE_ORDER",self.ledger().partial)
        # Actual current exact pre-I/O exclusion still works; no extra roots
        # are silently excluded by the new orphan flag.
        self.assertEqual(("NOT_TRIGGERED","NOT_TRIGGERED"),(self.ledger(exclude_action_key=p.identity.action_key).partial,
            self.ledger(exclude_action_key=p.identity.action_key).final))
        receipt=self.settle(p)
        before=self.ledger();self.assertEqual(("DONE","NOT_TRIGGERED"),(before.partial,before.final))
        # Native five-share original full receipt plus current re-observation,
        # not a stale ten-share position, for the repeat-partial policy check.
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",self.rt.refresh_custody(symbol=self.sym,
            expected_revision=1,previous_snapshot_id="snap",new_snapshot_id="after-partial",
            broker_holding=5,broker_orderable=5,verified_fresh_custody=True))
        hp=verify_holdings(scope=self.s,broker_rows=(BrokerHolding(self.s,self.sym,5,5),),
            ledger_rows=(OwnershipWitness(self.s,self.sym,"US_STANDARD",self.stage.cycle,5),),
            broker_snapshot_complete=True,ledger_scope_verified=True)
        item,inputs=runner.runner_inputs(self.s,symbol=self.sym,cycle=self.stage.cycle,qty=5,orderable=5)
        self.assertEqual(self.stage.contract_sha,inputs["stage"].contract_sha)
        tested=[];primary_fk=False
        with self.engine.begin() as db:
            first=db.begin_nested()
            try:
                try:db.execute(self.g.actions.delete().where(self.g.actions.c.action_key==p.identity.action_key))
                except sa.exc.IntegrityError as err:
                    if db.dialect.name=="postgresql":
                        self.assertEqual("23503",getattr(err.orig,"pgcode",None) or getattr(err.orig,"sqlstate",None))
                    primary_fk=True
            finally:first.rollback()
            if db.dialect.name=="postgresql":self.assertTrue(primary_fk)
            # Actual surviving original evidence, each isolated in its own
            # rollback savepoint. Never disable FK or mutate any live data.
            for case in (None,"reservation","proof","ack","dispatch","receipt","outcome","application","evidence",
                    "ack_as_buy","receipt_as_buy","application_as_buy","evidence_as_buy","receipt_buy_unknown"):
                keep="receipt" if case=="receipt_buy_unknown" else case.removesuffix("_as_buy") if case is not None else None
                tx=db.begin_nested()
                try:
                    self.erase_root(db,p)
                    if keep is not None:
                        for name,(table,where) in self.witness_tables(receipt).items():
                            if name!=keep:self.assertEqual(1,db.execute(table.delete().where(where)).rowcount,name)
                    for name,(table,where) in self.witness_tables(receipt).items():
                        self.assertEqual(1 if keep is None or name==keep else 0,
                            db.execute(sa.select(sa.func.count()).select_from(table).where(where)).scalar_one(),name)
                    if case is not None and (case.endswith("_as_buy") or case=="receipt_buy_unknown"):
                        # A malformed BUY-shaped record cannot hide the
                        # exact stable Runner SELL client identity.
                        table,where=self.witness_tables(receipt)[keep]
                        if keep=="receipt":
                            from trader.compact_core_v4.settlement_inbox import _digest
                            raw=db.execute(sa.select(table.c.body).where(where)).scalar_one()
                            body=raw|({"identity":{},"observation":{"side":"BUY"}} if case=="receipt_buy_unknown" else
                                {"identity":raw["identity"]|{"action":"BUY:IMPORTED"},
                                 "observation":raw["observation"]|{"side":"BUY"}})
                            self.assertEqual(1,db.execute(table.update().where(where).values(body=body,digest=_digest(body))).rowcount)
                        else:self.assertEqual(1,db.execute(table.update().where(where).values(side="BUY")).rowcount)
                    stage=self.expect_orphan(db)
                    # Exclusion of the deleted current action cannot erase
                    # independently retained actual outcome evidence.
                    self.expect_orphan(db,exclude_action_key=p.identity.action_key)
                    if keep is None:
                        tomorrow=replace(self.s,trading_date=date(2026,12,28),epoch="next")
                        self.expect_orphan(db,scope=tomorrow)
                        proposal=propose_us_runner(item,**(inputs|dict(holdings=hp,stage=stage)))
                        self.assertEqual(BASELINE,proposal.proof is not None)
                        if BASELINE:self.assertEqual("PROFIT_DEFENSE_PARTIAL",proposal.proof.stage)
                    tested.append(case or "all_original")
                finally:tx.rollback()
                self.assertEqual(before,self.stage_in(db))
            self.assertEqual((5,Decimal("522.50")),(self.economic_rows(db,applications)[0]["applied_qty"],
                self.economic_rows(db,applications)[0]["applied_notional"]))
        self.assertEqual(before,self.ledger())
        print("RUNNER_SCOPED_ORPHAN_WITNESSES",dict(baseline=BASELINE,retained=tested,primary_fk=primary_fk,
            rollback=True,actual_native_full=5,repeat_proposed=BASELINE,duplicate=0),flush=True)

    def test_excluded_current_action_cannot_ignore_extra_wrong_client_attempt(self):
        p=self.reserve_fixture()
        before=self.ledger(exclude_action_key=p.identity.action_key)
        self.assertEqual(("NOT_TRIGGERED","NOT_TRIGGERED"),(before.partial,before.final))
        with self.engine.begin() as db:
            t=self.g.attempts
            original=dict(db.execute(sa.select(t).where(t.c.attempt_id=="runner-part")).mappings().one())
            db.execute(t.insert().values(**(original|dict(attempt_id="extra-unlinked-runner",
                attempt_no=original["attempt_no"]+1,client_order_key="wrong-client-extra-runner",attempt_state="CREATED",
                cumulative_filled_qty=None,authoritative=False))))
            self.expect_orphan(db,exclude_action_key=p.identity.action_key)
        if not BASELINE:
            self.assertIsNone(self.rt.arm_sell(identity=p.identity,symbol=self.sym,attempt_id="runner-part",
                writer_term=1,custody_snapshot_id="snap",verified_fresh_quote=True))
        with self.engine.begin() as db:
            self.assertEqual(0,db.execute(sa.select(sa.func.count()).select_from(self.g.dispatch_journal)).scalar_one())
            self.assertEqual(1,db.execute(sa.select(sa.func.count()).select_from(self.g.reservations)).scalar_one())
            self.assertEqual(1,db.execute(self.g.attempts.delete().where(self.g.attempts.c.attempt_id=="extra-unlinked-runner")).rowcount)
        self.assertEqual(before,self.ledger(exclude_action_key=p.identity.action_key))
        self.settle(p);self.assertEqual("DONE",self.ledger().partial)
        print("RUNNER_SCOPED_EXCLUDED_EXTRA_ATTEMPT",dict(baseline=BASELINE,extra_attempt_ignored=BASELINE,
            fresh_original_once=True,duplicates=0),flush=True)

    def test_exact_foreign_history_and_truly_unattributed_dispatch_are_not_global_denials(self):
        p=self.reserve_fixture();self.settle(p)
        self.assertEqual("DONE",self.ledger().partial)
        # Stable client collision across accounts is actual, not generated
        # from the account: a complete foreign root proves its attribution.
        foreign=replace(self.s,account="foreign-native-account")
        self.assertEqual(("NOT_TRIGGERED","NOT_TRIGGERED"),(self.ledger(scope=foreign).partial,self.ledger(scope=foreign).final))
        self.assertEqual("NOT_TRIGGERED",self.ledger(cycle="other-cycle").partial)
        self.assertEqual("NOT_TRIGGERED",self.ledger(symbol=self.symbols[1],cycle="cycle-"+self.symbols[1]).partial)
        tomorrow=replace(self.s,trading_date=date(2026,12,28),epoch="new")
        self.assertEqual("DONE",self.ledger(scope=tomorrow).partial)
        # No scope/attempt/client/physical anchor: leave for separate audit.
        with self.engine.begin() as db:
            g=self.g;tx=db.begin_nested()
            try:
                db.execute(g.dispatch_journal.insert().values(attempt_id="unattributed-audit-only",
                    action_key="f"*64,token_digest="e"*64,writer_term=1,snapshot_id="unknown",status="POSSIBLE_SEND"))
                self.assertEqual("DONE",self.stage_in(db).partial)
                self.assertEqual("NOT_TRIGGERED",self.stage_in(db,symbol=self.symbols[1],cycle="cycle-"+self.symbols[1]).partial)
            finally:tx.rollback()
        print("RUNNER_SCOPED_FOREIGN_CONTROL",dict(valid_foreign=True,current_history=True,prior_epoch=True,
            unscoped_requires_separate_audit=True,duplicate=0),flush=True)

    def test_foreign_stable_client_must_have_exact_native_semantic_root(self):
        p=self.reserve_fixture();self.settle(p)
        foreign=replace(self.s,account="foreign-native-account")
        self.assertEqual("NOT_TRIGGERED",self.ledger(scope=foreign).partial)
        with self.engine.begin() as db:
            for change in ({"action":"ENTRY"},{"action_instance":"f"*64},{"lifecycle_id":"wrong-cycle"},
                    {"trading_epoch_id":"wrong-epoch"}):
                tx=db.begin_nested()
                try:
                    self.assertEqual(1,db.execute(self.g.actions.update().where(
                        self.g.actions.c.action_key==p.identity.action_key).values(**change)).rowcount)
                    self.expect_orphan(db,scope=foreign)
                finally:tx.rollback()
                self.assertEqual("NOT_TRIGGERED",self.stage_in(db,scope=foreign).partial)
            # Coherent shallow foreign a/r/t still must match its original
            # cryptographic native proof and event, not just FK structure.
            tx=db.begin_nested()
            try:
                pp=self.g.us_runner_proofs
                raw=db.execute(sa.select(pp.c.payload).where(pp.c.attempt_id=="runner-part")).scalar_one()
                db.execute(pp.update().where(pp.c.attempt_id=="runner-part").values(payload=raw|{"digest":"f"*64}))
                self.expect_orphan(db,scope=foreign)
            finally:tx.rollback()
        self.assertEqual("DONE",self.ledger().partial)
        print("RUNNER_SCOPED_FOREIGN_MALFORMED",dict(baseline=BASELINE,actual_foreign_root=True,
            semantic_and_native_corruption_denied=not BASELINE,rollback=True,duplicate=0),flush=True)

    def test_historical_outcome_original_scope_and_unrelated_invalid_json(self):
        p=self.reserve_fixture();receipt=self.settle(p);before=self.ledger()
        e=self.rt._inbox.events;o=self.rt._sell.outcomes
        with self.engine.begin() as db:
            tx=db.begin_nested()
            try:
                self.erase_root(db,p)
                for name,(table,where) in self.witness_tables(receipt).items():
                    if name!="outcome":self.assertEqual(1,db.execute(table.delete().where(where)).rowcount)
                row=db.execute(sa.select(o).where(o.c.attempt_id=="runner-part")).mappings().one()
                # Deliberately remove deterministic key attribution: only
                # the original event payload/lane can attribute the orphan.
                db.execute(o.update().where(o.c.identity==row["identity"]).values(action_key="e"*64,client_key="opaque"))
                payload=db.execute(sa.select(e.c.payload).where(e.c.identity==row["identity"])).scalar_one()
                tomorrow=replace(self.s,trading_date=date(2026,12,28),epoch="next")
                self.expect_orphan(db,scope=tomorrow)
                db.execute(e.update().where(e.c.identity==row["identity"]).values(payload=json.dumps(json.loads(payload),indent=1)))
                self.expect_orphan(db,scope=tomorrow)
                db.execute(e.update().where(e.c.identity==row["identity"]).values(payload="{invalid original payload"))
                # Exact current lane still proves a contradiction; foreign
                # same symbol but no matching key or readable scope does not.
                self.expect_orphan(db)
                foreign=replace(self.s,account="foreign-native-account")
                self.assertEqual("NOT_TRIGGERED",self.stage_in(db,scope=foreign).partial)
                self.assertEqual("NOT_TRIGGERED",self.stage_in(db,symbol=self.symbols[1],
                    cycle="cycle-"+self.symbols[1]).partial)
            finally:tx.rollback()
            self.assertEqual(before,self.stage_in(db))
        print("RUNNER_SCOPED_EVENT_ATTRIBUTION",dict(baseline=BASELINE,canonical_and_noncanonical_prior=not BASELINE,
            malformed_current_fenced=not BASELINE,unrelated_malformed_not_global=True,rollback=True),flush=True)

    def test_immutable_template_fresh_parameters_and_database_rows(self):
        if BASELINE:self.skipTest("candidate statement-template only")
        from trader.compact_core_v4 import us_runner_stage_ledger as module
        from unittest.mock import patch
        from concurrent.futures import ThreadPoolExecutor
        p=self.reserve_fixture();self.settle(p);before=self.ledger()
        foreign=replace(self.s,account="foreign-native-account")
        other=self.symbols[1]
        with self.engine.connect() as db:
            version=db.dialect.server_version_info or ()
            query,_=module._runner_stage_statement(self.g,outcomes=self.rt._sell.outcomes,events=self.rt._inbox.events,
                dialect=db.dialect.name,pg_version=version,exclude=False)
            query_excluded,_=module._runner_stage_statement(self.g,outcomes=self.rt._sell.outcomes,events=self.rt._inbox.events,
                dialect=db.dialect.name,pg_version=version,exclude=True)
            self.assertIsNot(query,query_excluded)
            params=query.compile(dialect=db.dialect).params
            names=("runner_account","runner_raw_account","runner_symbol","runner_cycle","runner_contract",
                "runner_key0","runner_key1","runner_client0","runner_client1","runner_lane")
            self.assertTrue(all(x in params and params[x] is None for x in names))
            if db.dialect.name=="postgresql" and version<(16,):
                self.assertIsNone(params["runner_prefix"])
        # No statement construction on a warm path, but every invocation
        # reads actual current rows and binds its own scope/identity values.
        with patch.object(module,"_build_runner_stage_statement",side_effect=AssertionError("unexpected template rebuild")):
            self.assertEqual(before,self.ledger())
            self.assertEqual("NOT_TRIGGERED",self.ledger(scope=foreign).partial)
            self.assertEqual("NOT_TRIGGERED",self.ledger(symbol=other,cycle="cycle-"+other).partial)
            self.assertEqual("BLOCKED",self.ledger(contract_sha="f"*64).partial)
            self.assertEqual("NOT_TRIGGERED",self.ledger(exclude_action_key=p.identity.action_key).partial)
            if os.getenv("CC_V4_ISOLATED_PG")=="1":
                # Same cached immutable statement, independent concurrent
                # connection parameter dictionaries, no cross-scope reuse.
                def read(i):
                    if i%3==0:return self.ledger().partial
                    if i%3==1:return self.ledger(scope=foreign).partial
                    return self.ledger(symbol=other,cycle="cycle-"+other).partial
                with ThreadPoolExecutor(max_workers=4) as pool:
                    self.assertEqual(["DONE","NOT_TRIGGERED","NOT_TRIGGERED"]*5,list(pool.map(read,range(15))))
            with self.engine.begin() as db:
                tx=db.begin_nested()
                try:
                    self.erase_root(db,p)
                    self.expect_orphan(db)
                    self.assertEqual("NOT_TRIGGERED",self.stage_in(db,symbol=other,cycle="cycle-"+other).partial)
                finally:tx.rollback()
                self.assertEqual(before,self.stage_in(db))
        print("RUNNER_IMMUTABLE_TEMPLATE",dict(dynamic_parameters=True,distinct_exclude=True,
            actual_current_rows=True,concurrent_pg=os.getenv("CC_V4_ISOLATED_PG")=="1",duplicates=0),flush=True)

    def test_missing_economic_schema_never_proves_empty_stage(self):
        with self.engine.begin() as db:
            tx=db.begin_nested()
            try:
                db.exec_driver_sql("ALTER TABLE settlement_applications RENAME TO fixture_settlement_applications_missing")
                if BASELINE:self.assertEqual("NOT_TRIGGERED",self.stage_in(db).partial)
                else:
                    with self.assertRaises(sa.exc.DBAPIError):self.stage_in(db)
            finally:tx.rollback()
            self.assertEqual("NOT_TRIGGERED",self.stage_in(db).partial)
        print("RUNNER_SCOPED_SCHEMA_NEGATIVE",dict(baseline=BASELINE,empty_proved=BASELINE,rollback=True),flush=True)

    def test_persisted_orphan_restart_actual_repeat_denied(self):
        if BASELINE or os.getenv("CC_V4_ISOLATED_PG")!="1":self.skipTest("candidate PG connection restart")
        p=self.reserve_fixture();self.settle(p)
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",self.rt.refresh_custody(symbol=self.sym,
            expected_revision=1,previous_snapshot_id="snap",new_snapshot_id="after-partial",
            broker_holding=5,broker_orderable=5,verified_fresh_custody=True))
        before=self.ledger()
        with self.engine.begin() as db:
            old_action=dict(db.execute(sa.select(self.g.actions).where(self.g.actions.c.action_key==p.identity.action_key)).mappings().one())
            old_attempt=dict(db.execute(sa.select(self.g.attempts).where(self.g.attempts.c.attempt_id=="runner-part")).mappings().one())
            self.erase_root(db,p)
        from trader.compact_core_v4.us_session_runtime import IsolatedUSSessionRuntime
        from trader.compact_core_v4.reservation_gateway import IsolatedReservationGateway
        from trader.compact_core_v4.buy_cash_gate import IsolatedBuyCashGate
        old=self.rt;self.engine.dispose();self.g=IsolatedReservationGateway(self.engine);self.buy=IsolatedBuyCashGate(self.g)
        self.rt=IsolatedUSSessionRuntime(gateway=self.g,cash_gate=self.buy,window=old._gate.window,
            workset=self.work,clock=lambda:self.now,writer_term=1)
        self.assertEqual(("BLOCKED","BLOCKED"),(self.ledger().partial,self.ledger().final))
        item,args=runner.runner_inputs(self.s,symbol=self.sym,cycle=self.stage.cycle,qty=5,orderable=5)
        self.now+=timedelta(seconds=1)
        event=replace(item.event,sequence=2,source_at=self.now,observed_at=self.now)
        quote=replace(item.quote,event=event)
        self.assertEqual(("QUEUED",),self.rt.offer_quote(quote))
        claim=self.rt.claim_next(Lane.PB1_PROTECTION,term=1).claim;self.assertIsNotNone(claim)
        hp=verify_holdings(scope=self.s,broker_rows=(BrokerHolding(self.s,self.sym,5,5),),
            ledger_rows=(OwnershipWitness(self.s,self.sym,"US_STANDARD",self.stage.cycle,5),),
            broker_snapshot_complete=True,ledger_scope_verified=True)
        args.pop("stage");args.pop("now")
        args["position"]["risk_state"]["state"]["lifecycle"]["high_watermark_at"]=(self.now-timedelta(seconds=1)).isoformat()
        out=self.rt.reserve_native_runner(claim,**(args|{"holdings":hp}),attempt_id="orphan-repeat",
            writer_term=1,custody_snapshot_id="after-partial",verified_fresh_custody=True)
        self.assertIsNone(out.identity);self.assertEqual(0,out.qty)
        with self.engine.begin() as db:
            self.assertIsNone(db.execute(sa.select(self.g.reservations.c.attempt_id).where(self.g.reservations.c.attempt_id=="orphan-repeat")).scalar_one_or_none())
            self.assertIsNone(db.execute(sa.select(self.g.dispatch_journal.c.attempt_id).where(self.g.dispatch_journal.c.attempt_id=="orphan-repeat")).scalar_one_or_none())
            self.assertEqual(1,db.execute(sa.select(sa.func.count()).select_from(self.g.reservations)).scalar_one())
            self.assertEqual(1,db.execute(sa.select(sa.func.count()).select_from(self.g.dispatch_journal)).scalar_one())
            db.execute(self.g.actions.insert().values(**old_action));db.execute(self.g.attempts.insert().values(**old_attempt))
        self.assertEqual(before,self.ledger())
        print("RUNNER_SCOPED_ORPHAN_RESTART",dict(actual_repeat_status=out.status,restored_exact=True,
            no_new_reservation=True,duplicate=0),flush=True)


# Run the original native fixture suite independently unchanged, not twice.
for name in dir(runner.USRunnerStageLedger):
    if name.startswith("test_"):setattr(NativeRunnerOrphan,name,None)


class NativeRunnerRefreshOrphan(unittest.TestCase):
    def test_actual_original_refresh_survives_missing_root(self):
        h=refresh_fixture.RunnerRefresh("test_stale_refresh_wrong_quantity_and_fenced_before_fake_send")
        h.start(5)
        try:
            h.reserve();h.now+=timedelta(seconds=15);c=h.claim("104.5")
            self.assertEqual("US_RUNNER_REFRESH_LINKED_NOT_DISPATCH_AUTHORIZED",h.refresh(c))
            pos=h.inputs["position"];g=h.g
            args=dict(scope=h.rt._scope,symbol=h.sym,cycle=pos["position_cycle_id"],native_lifecycle=pos["position_lifecycle_id"],
                portfolio_epoch=pos["portfolio_epoch_id"],contract_sha=h.ident.action_instance,
                outcomes=h.rt._sell.outcomes,events=h.rt._inbox.events)
            with h.engine.begin() as db:
                before=read_runner_stages(db,g,**args);self.assertEqual("ACTIVE_ORDER",before.partial)
                tx=db.begin_nested()
                try:
                    self.assertEqual(1,db.execute(g.attempts.delete().where(g.attempts.c.attempt_id=="runner")).rowcount)
                    self.assertEqual(1,db.execute(g.actions.delete().where(g.actions.c.action_key==h.ident.action_key)).rowcount)
                    for tab in (g.reservations,g.us_runner_proofs,h.rt._sell.outcomes):
                        self.assertEqual(1,db.execute(tab.delete().where(tab.c.attempt_id=="runner")).rowcount)
                    self.assertEqual(1,db.execute(sa.select(sa.func.count()).select_from(g.us_runner_quote_refresh)).scalar_one())
                    got=read_runner_stages(db,g,**args)
                    self.assertEqual(("NOT_TRIGGERED","NOT_TRIGGERED") if BASELINE else ("BLOCKED","BLOCKED"),(got.partial,got.final))
                finally:tx.rollback()
                self.assertEqual(before,read_runner_stages(db,g,**args))
            self.assertIsNotNone(h.arm())
        finally:h.end()
        print("RUNNER_SCOPED_ORIGINAL_REFRESH_ORPHAN",dict(baseline=BASELINE,actual_native_refresh=True,rollback=True,duplicate=0),flush=True)

class NativeRunnerValidOrdinaryBuySell(unittest.TestCase):
    def test_actual_prepared_buy_and_hard_stop_prior_history_is_not_runner_orphan(self):
        import test_us_prepared_lifecycle as prepared
        h=prepared.PreparedLifecycle("test_full_lifecycle_5")
        h.setUp()
        try:
            h.exercise(5)
            ident=h.inputs["identity"]
            _,args=runner.runner_inputs(h.us,symbol=h.symbol,cycle=ident.lifecycle_id)
            st=args["stage"]
            with h.engine.connect() as db:
                got=read_runner_stages(db,h.g,scope=h.us,symbol=h.symbol,cycle=st.cycle,
                    native_lifecycle=st.native_lifecycle,portfolio_epoch=st.portfolio_epoch,contract_sha=st.contract_sha,
                    outcomes=h.runtime._sell.outcomes,events=h.runtime._inbox.events)
                self.assertEqual(("NOT_TRIGGERED","NOT_TRIGGERED"),(got.partial,got.final))
                self.assertEqual(2,db.execute(sa.select(sa.func.count()).select_from(h.g.ack_bindings)).scalar_one())
        finally:h.tearDown()
        print("RUNNER_VALID_ORDINARY_BUY_SELL_HISTORY",dict(baseline=BASELINE,actual_native_buy=2,actual_hard_sell=2,
            no_runner_stage=True,duplicates=0),flush=True)
