"""Read-only actual runner stage query profile; no product fast path."""
from datetime import date
from hashlib import sha256
import json
import os
import statistics
import time
import unittest
import sqlalchemy as sa

from trader.settlement.schema import applications,evidence
from trader.compact_core_v4.us_runner_stage_ledger import (read_runner_stages,runner_stage_scope_valid,ACTIONS)
from trader.compact_core_v4.decision_events import Lane
import test_us_runner_stage_ledger as runner
import test_us_pb1_hold_runtime as fixture

def arguments(rt,scope,symbol,stage):
    return dict(scope=scope,symbol=symbol,cycle=stage.cycle,native_lifecycle=stage.native_lifecycle,
        portfolio_epoch=stage.portfolio_epoch,contract_sha=stage.contract_sha,outcomes=rt._sell.outcomes,events=rt._inbox.events)

def root_filters(g,scope,cycle):
    a=g.actions
    return (a.c.market=="US",a.c.account_id==sha256(scope.account.encode()).hexdigest(),
        a.c.strategy_owner=="US_STANDARD",a.c.lifecycle_id==cycle,a.c.action.in_(ACTIONS))

def full_statement(g,rt,scope,cycle):
    # Exact old query shape, for EXPLAIN only. The timed original always
    # invokes the actual read_runner_stages product function, not this copy.
    a,r,t,p,k,j=g.actions,g.reservations,g.attempts,g.us_runner_proofs,g.ack_bindings,g.dispatch_journal
    o,e=rt._sell.outcomes,rt._inbox.events
    source=a.outerjoin(r,r.c.action_key==a.c.action_key).outerjoin(t,t.c.attempt_id==r.c.attempt_id).outerjoin(
        p,p.c.attempt_id==r.c.attempt_id).outerjoin(k,k.c.attempt_id==r.c.attempt_id).outerjoin(
        j,j.c.attempt_id==r.c.attempt_id).outerjoin(o,o.c.attempt_id==r.c.attempt_id).outerjoin(e,e.c.identity==o.c.identity)
    return sa.select(a,r,t,p,k,j,o,e).select_from(source).where(*root_filters(g,scope,cycle)).limit(5)

def strict_empty_statement(g,rt,scope,symbol,cycle):
    """Conservative diagnostic prerequisite, NOT an authorization or replacement.

    Prove complete absence of any physical/lifecycle history and global
    malformed orphan links (including unrelated unknowns). A valid
    historical BUY/SELL also falls back; do not claim applicability to
    ordinary acquired holdings. Parse every original selected column in a
    zero-row schema branch: missing original table/column must not pass.
    """
    a,r,t,p,k,j=g.actions,g.reservations,g.attempts,g.us_runner_proofs,g.ack_bindings,g.dispatch_journal
    b=g.binding;rec=g.receipts
    cash=rt._cash_gate;buy=cash.reserved
    account=dict(market="US",account=sha256(scope.account.encode()).hexdigest())
    physical={**account,"symbol":symbol}
    acc=account["account"]
    def exists(table,*conditions):
        return sa.exists(sa.select(sa.literal(1)).select_from(table).where(*conditions))
    current_binding=g._where(b,{**physical,"epoch":scope.epoch,"owner":"US_STANDARD","lifecycle":cycle})
    physical_binding=g._where(b,physical)
    count=lambda condition:sa.select(sa.func.count()).select_from(b).where(condition).scalar_subquery()
    e=rt._inbox.events
    entry,protect=(rt._inbox.key(scope,lane) for lane in (Lane.ENTRY,Lane.PB1_PROTECTION))
    checks=[
        count(current_binding)!=1,count(physical_binding)!=1,
        exists(a,*root_filters(g,scope,cycle)),
        # Do not infer that a missing action means absent lineage.
        exists(a,a.c.market=="US",a.c.account_id==acc,a.c.lifecycle_id==cycle),
        exists(p,p.c.account==acc,p.c.cycle==cycle),
        exists(p,~exists(r,r.c.attempt_id==p.c.attempt_id)),
        exists(p,~exists(t,t.c.attempt_id==p.c.attempt_id)),
        exists(t,~exists(a,a.c.action_key==t.c.action_key)),
        exists(j,~exists(t,t.c.attempt_id==j.c.attempt_id,t.c.action_key==j.c.action_key)),
        exists(r,g._where(r,physical)),
        exists(buy,g._where(buy,physical)),
        exists(k,g._where(k,physical)),
        exists(rec,g._where(rec,physical)),
        exists(g.local_no_send,g._where(g.local_no_send,physical)),
        exists(g.cancel_proofs,g._where(g.cancel_proofs,account),~exists(t,t.c.attempt_id==g.cancel_proofs.c.attempt_id)),
        exists(g.us_runner_quote_refresh,~exists(p,p.c.attempt_id==g.us_runner_quote_refresh.c.attempt_id)),
        exists(cash.native_us_terminal_cash,g._where(cash.native_us_terminal_cash,physical)),
        exists(applications,applications.c.market=="US",applications.c.account_scope==acc,applications.c.position_cycle_id==cycle),
        exists(evidence,evidence.c.market=="US",evidence.c.account_scope==acc,evidence.c.position_cycle_id==cycle),
    ]
    for tab in (cash.cash_refreshes,cash.slot_claims):
        checks.append(exists(tab,g._where(tab,account),~exists(buy,buy.c.attempt_id==tab.c.attempt_id,
            buy.c.market==tab.c.market,buy.c.account==tab.c.account)))
    for outcomes,lane in ((rt._buy.outcomes,entry),(rt._sell.outcomes,protect)):
        checks.append(sa.exists(sa.select(sa.literal(1)).select_from(outcomes.join(e,e.c.identity==outcomes.c.identity))
            .where(e.c.lane_key==lane,e.c.symbol==symbol)))
        checks.append(exists(outcomes,sa.or_(~exists(e,e.c.identity==outcomes.c.identity),
            ~exists(a,a.c.action_key==outcomes.c.action_key),~exists(t,t.c.attempt_id==outcomes.c.attempt_id,
                t.c.action_key==outcomes.c.action_key))))
    schema=full_statement(g,rt,scope,cycle).where(sa.false()).subquery("full_original_schema_prerequisite")
    schema_check=sa.select(sa.func.count()).select_from(schema).scalar_subquery()
    return sa.select(schema_check,*checks)

def strict_empty(db,g,rt,scope,symbol,stage):
    if not runner_stage_scope_valid(scope,symbol,stage.cycle,stage.native_lifecycle,stage.portfolio_epoch,stage.contract_sha):
        return False
    writer=g._locked(db,g.writer,dict(market="US",account=sha256(scope.account.encode()).hexdigest()),"term")
    if writer is None or writer["epoch"]!=scope.epoch or writer["term"]!=rt._writer_term:return False
    row=db.execute(strict_empty_statement(g,rt,scope,symbol,stage.cycle)).one()
    return row[0]==0 and not any(row[1:])

def explain(db,stmt):
    compiled=stmt.compile(dialect=db.dialect,compile_kwargs={"literal_binds":True})
    result=db.exec_driver_sql("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) "+str(compiled)).scalar_one()
    root=result[0]
    nodes=[]
    def visit(x):
        nodes.append((x["Node Type"],x.get("Actual Rows"),x.get("Actual Loops")))
        for child in x.get("Plans",()):visit(child)
    visit(root["Plan"])
    return dict(planning_ms=root["Planning Time"],execution_ms=root["Execution Time"],nodes=nodes)

class StageQueryProfile(unittest.TestCase):
    def test_actual_pristine_5_10_15_same_transaction_query_plan(self):
        if os.getenv("CC_V4_ISOLATED_PG")!="1":self.skipTest("actual PG EXPLAIN required")
        for n in (5,10,15):
            fixture.USPB1HoldRuntime.setup_case(self,n)
            try:
                samples={"old":[],"strict":[]};plans=[]
                with self.engine.begin() as db:
                    writer=self.g._locked(db,self.g.writer,dict(market="US",account=self.account),"term")
                    self.assertEqual((self.s.epoch,1),(writer["epoch"],writer["term"]))
                    for i in range(10):
                        for symbol in self.symbols:
                            _,args=runner.runner_inputs(self.s,symbol=symbol,cycle="cycle-"+symbol)
                            stage=args["stage"]
                            for arm in (("old","strict") if i%2==0 else ("strict","old")):
                                start=time.perf_counter();cpu=time.process_time()
                                if arm=="old":
                                    got=read_runner_stages(db,self.g,**arguments(self.rt,self.s,symbol,stage))
                                    self.assertEqual(("NOT_TRIGGERED","NOT_TRIGGERED"),(got.partial,got.final))
                                else:
                                    # Same already-held account writer, do not
                                    # benchmark a redundant lock acquisition.
                                    row=db.execute(strict_empty_statement(self.g,self.rt,self.s,symbol,stage.cycle)).one()
                                    self.assertEqual(0,row[0]);self.assertFalse(any(row[1:]))
                                samples[arm].append(((time.perf_counter()-start)*1000,(time.process_time()-cpu)*1000))
                            if i==0 and symbol==self.symbols[0]:
                                plans=[explain(db,full_statement(self.g,self.rt,self.s,stage.cycle)),
                                    explain(db,strict_empty_statement(self.g,self.rt,self.s,symbol,stage.cycle))]
                stats=lambda vals:dict(calls=len(vals),wall_mean=statistics.mean(v[0] for v in vals),
                    wall_p50=statistics.median(v[0] for v in vals),wall_max=max(v[0] for v in vals),cpu_mean=statistics.mean(v[1] for v in vals))
                print("STAGE_QUERY_PROFILE",json.dumps(dict(load=n,old=stats(samples["old"]),strict=stats(samples["strict"]),
                    explain_old=plans[0],explain_strict=plans[1],pristine_only=True,not_authority=True),sort_keys=True),flush=True)
            finally:fixture.USPB1HoldRuntime.cleanup_case(self)

    def test_missing_original_column_keeps_schema_guard_unproven(self):
        fixture.USPB1HoldRuntime.setup_case(self,5)
        try:
            symbol=self.symbols[0];_,args=runner.runner_inputs(self.s,symbol=symbol,cycle="cycle-"+symbol);stage=args["stage"]
            with self.engine.begin() as db:
                self.g._locked(db,self.g.writer,dict(market="US",account=self.account),"term")
                for arm in ("old","strict"):
                    tx=db.begin_nested()
                    try:
                        db.exec_driver_sql('ALTER TABLE cc_v4_iso_dispatch RENAME COLUMN status TO fixture_original_status_missing')
                        with self.assertRaises(sa.exc.DBAPIError) as err:
                            if arm=="old":read_runner_stages(db,self.g,**arguments(self.rt,self.s,symbol,stage))
                            else:db.execute(strict_empty_statement(self.g,self.rt,self.s,symbol,stage.cycle)).one()
                        self.assertEqual("42703",getattr(err.exception.orig,"pgcode",None) or getattr(err.exception.orig,"sqlstate",None))
                    finally:tx.rollback()
                self.assertEqual("NOT_TRIGGERED",read_runner_stages(db,self.g,**arguments(self.rt,self.s,symbol,stage)).partial)
            print("STAGE_QUERY_SCHEMA_NEGATIVE",dict(original_column_missing_both_denied=True,rollback=True),flush=True)
        finally:fixture.USPB1HoldRuntime.cleanup_case(self)

class ActualRunnerOrphan(runner.USRunnerStageLedger):
    def test_actual_settled_runner_primary_orphan_not_empty_proof(self):
        p=self.reserve_fixture()
        with self.engine.begin() as db:
            self.assertFalse(strict_empty(db,self.g,self.rt,self.s,self.sym,self.stage))
        receipt=self.settle(p)
        self.assertEqual("DONE",self.ledger().partial)
        reproduced=False;attempt_fk_protected=False
        with self.engine.begin() as db:
            self.assertFalse(strict_empty(db,self.g,self.rt,self.s,self.sym,self.stage))
            first=db.begin_nested()
            try:
                # The actual schema rejects primary-only deletion; validate
                # rather than disable that foreign key.
                with self.assertRaises(sa.exc.IntegrityError) as err:
                    db.execute(self.g.actions.delete().where(self.g.actions.c.action_key==p.identity.action_key))
                self.assertEqual("23503",getattr(err.exception.orig,"pgcode",None) or getattr(err.exception.orig,"sqlstate",None))
            finally:first.rollback()
            tx=db.begin_nested()
            try:
                # Distinct adversarial possibility: both terminal attempt
                # and primary action missing, but original physical reserve,
                # native proof, ACK, journal, receipt and ledger remain.
                # No FK is disabled; this is isolated rollback only.
                try:
                    self.assertEqual(1,db.execute(self.g.attempts.delete().where(self.g.attempts.c.attempt_id=="runner-part")).rowcount)
                    self.assertEqual(1,db.execute(self.g.actions.delete().where(self.g.actions.c.action_key==p.identity.action_key)).rowcount)
                except sa.exc.IntegrityError as err:
                    self.assertEqual("23503",getattr(err.orig,"pgcode",None) or getattr(err.orig,"sqlstate",None))
                    attempt_fk_protected=True
                if not attempt_fk_protected:
                    old=read_runner_stages(db,self.g,**arguments(self.rt,self.s,self.sym,self.stage))
                    self.assertEqual(("NOT_TRIGGERED","NOT_TRIGGERED"),(old.partial,old.final))
                    self.assertFalse(strict_empty(db,self.g,self.rt,self.s,self.sym,self.stage))
                    for table,key in ((self.g.reservations,"attempt_id"),(self.g.us_runner_proofs,"attempt_id"),
                            (self.g.ack_bindings,"attempt_id"),(self.g.dispatch_journal,"attempt_id")):
                        self.assertIsNotNone(db.execute(sa.select(table.c[key]).where(table.c[key]=="runner-part")).scalar_one_or_none())
                    self.assertIsNotNone(db.execute(sa.select(self.g.receipts.c.digest).where(self.g.receipts.c.digest==receipt)).scalar_one_or_none())
                    self.assertEqual(1,db.execute(sa.select(sa.func.count()).select_from(applications).where(
                        applications.c.market=="US",applications.c.account_scope==self.account,
                        applications.c.position_cycle_id==self.stage.cycle)).scalar_one())
                    reproduced=True
            finally:tx.rollback()
        self.assertEqual("DONE",self.ledger().partial)
        self.assertTrue(reproduced or attempt_fk_protected)
        print("STAGE_QUERY_PRIMARY_ORPHAN",dict(primary_only_fk_denied=True,attempt_fk_protected=attempt_fk_protected,
            original_reader_empty=reproduced,strict_projection_denied=reproduced,actual_prior_full_receipt=True,
            old_action_restored=True,no_new_order=True,no_fk_disabled=True),flush=True)

for method in dir(runner.USRunnerStageLedger):
    if method.startswith("test_"):setattr(ActualRunnerOrphan,method,None)
