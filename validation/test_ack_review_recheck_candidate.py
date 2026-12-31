"""Actual historical source/local recheck safety and paired read-only cost."""
from dataclasses import replace
from decimal import Decimal
from time import perf_counter
import math,statistics
import sqlalchemy as sa
from test_ack_review_race_baseline import AckPreviewStateBaseline
from trader.compact_core_v4.original_ack_review import review_original_acks
from trader.compact_core_v4._ack_review_previous import review_original_acks as previous
from trader.compact_core_v4.boundary_recovery import RecoveryTarget
from trader.compact_core_v4.recovery_budget import BoundaryRecoveryBudget
from trader.compact_core_v4.recovery_sources import OriginalOrder
from trader.settlement.schema import applications

class AckPreviewRecheckCandidate(AckPreviewStateBaseline):
    def test_post_source_local_authority_changed_no_stale_diagnostic(self):
        row=self.business_start()
        def mutate():
            with self.engine.begin() as db:
                db.execute(self.g.attempts.update().where(self.g.attempts.c.attempt_id=="a").values(authoritative=False))
        got=self.injected((row,),mutate)[0]
        self.assertEqual("LOCAL_ACK_STATE_CHANGED",got.status)
        self.assertFalse(got.local_state_rechecked);self.assertIsNone(got.local_filled);self.assertIsNone(got.source_digest)
        self.assertEqual(1,len(self.calls));self.assertEqual(0,self.count(applications));self.assertEqual(0,self.count(self.g.cancel_proofs))
        with self.engine.connect() as db:
            self.assertIs(db.execute(sa.select(self.g.attempts.c.authoritative).where(self.g.attempts.c.attempt_id=="a")).scalar_one(),False)
            self.assertEqual((0,False),tuple(db.execute(sa.select(self.g.reservations.c.filled,self.g.reservations.c.terminal)).one()))
        print("V4_ACK_REVIEW_LOCAL_CHANGE_FIXED",dict(status=got.status,source_calls=1,economic_writes=0),flush=True)

    def numeric_pair(self):
        row=self.business_start(numeric=True)
        original=replace(self.scope,trading_date=self.ident.trade_date)
        peer=self.identity(life="life3",scope=original)
        self.assertEqual("RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve("b",scope=original,ident=peer,symbol="B"))
        self.assertEqual("ACK_BOUND_NO_DISPATCH",self.inbox.bind_ack(identity=peer,symbol="B",attempt_id="b",
            client_key="key-b",broker_order_no="0000000124",exchange=self.exchange,proof_digest="ack-b",authoritative_ack=True))
        other=OriginalOrder("B",self.exchange,"124","SELL",10,0,0,10,Decimal(0))
        return (row,other),(self.target,RecoveryTarget(peer,"B","b"))

    def test_post_source_numeric_peer_collision_only_affected_target_denied(self):
        rows,targets=self.numeric_pair()
        def mutate():
            with self.engine.begin() as db:
                old=dict(db.execute(sa.select(self.g.ack_bindings).where(self.g.ack_bindings.c.attempt_id=="a")).mappings().one())
                db.execute(self.g.ack_bindings.insert().values(**(old|{"attempt_id":"foreign-alias","symbol":"C","broker_order_no":"123"})))
        got=self.injected(rows,mutate,targets)
        self.assertEqual(("LOCAL_ACK_IDENTITY_CONFLICT","BROKER_OPEN_REVIEW"),tuple(x.status for x in got))
        self.assertFalse(got[0].local_state_rechecked);self.assertTrue(got[1].local_state_rechecked)
        self.assertIsNone(got[0].source_digest)
        self.assertEqual(1,len(self.calls));self.assertEqual(0,self.count(applications));self.assertEqual(0,self.count(self.g.cancel_proofs))
        print("V4_ACK_REVIEW_ALIAS_RACE_FIXED",dict(status=got[0].status,sibling=got[1].status,source_calls=1,economic_writes=0),flush=True)

    def test_current_writer_change_does_not_invent_historical_scope_requirement(self):
        row=self.business_start()
        def mutate():
            with self.engine.begin() as db:
                db.execute(self.g.writer.update().where(self.g.writer.c.market=="US").values(term=2))
        got=self.injected((row,),mutate)[0]
        self.assertEqual("BROKER_OPEN_REVIEW",got.status);self.assertTrue(got.local_state_rechecked)
        self.assertEqual(0,self.count(applications));self.assertEqual(0,self.count(self.g.cancel_proofs))
        print("V4_ACK_REVIEW_HISTORICAL_WRITER_INDEPENDENT",dict(status=got.status,rechecked=True,orders=0),flush=True)

    def test_final_local_query_budget_expired_never_returns_matched_source(self):
        row=self.business_start()
        def fault(c,cursor,statement,parameters,ctx,multi):
            if "recheck_alias_conflict" in statement:self.vclock[0]=10.1
        sa.event.listen(self.engine,"before_cursor_execute",fault)
        try:got=self.run_review(self.book((row,)))[0]
        finally:sa.event.remove(self.engine,"before_cursor_execute",fault)
        self.assertEqual("DEFERRED_BUDGET",got.status);self.assertFalse(got.local_state_rechecked)
        self.assertEqual(1,len(self.calls));self.assertEqual(0,self.count(applications));self.assertEqual(0,self.count(self.g.cancel_proofs))
        print("V4_ACK_REVIEW_RECHECK_BUDGET",dict(status=got.status,source_calls=1,orders=0),flush=True)

    def test_paired_actual_local_snapshot_cost_two_targets(self):
        rows,targets=self.numeric_pair();book=self.book(rows)
        values={"old":[],"new":[]};counts={"old":[],"new":[]}
        fields=("attempt_id","status","original_date","local_filled","native_filled","native_cancelled","native_open","native_notional","source_digest")
        for i in range(21):
            answers={}
            for arm in (("old","new") if i%2==0 else ("new","old")):
                sql=[];reads=[]
                def capture(c,cursor,statement,parameters,ctx,multi):
                    if statement.lstrip().upper().startswith("SELECT"):sql.append(statement)
                def source(**kw):reads.append(kw);return book
                function=previous if arm=="old" else review_original_acks
                sa.event.listen(self.engine,"before_cursor_execute",capture)
                try:
                    start=perf_counter();result=function(self.g,scope=self.scope,targets=targets,read_original=source,
                        now=lambda:self.now,budget=BoundaryRecoveryBudget.start("AM_START",clock=lambda:self.vclock[0]))
                    elapsed=(perf_counter()-start)*1000
                finally:sa.event.remove(self.engine,"before_cursor_execute",capture)
                answers[arm]=tuple(tuple(getattr(v,f) for f in fields) for v in result)
                self.assertEqual(1,len(reads))
                evidence_sql=[q for q in sql if "CC_V4_ISO_ACK" in q.upper()]
                self.assertEqual(2 if arm=="old" else 3,len(evidence_sql))
                expected_total=(2 if arm=="old" else 3)*(2 if self.engine.dialect.name=="postgresql" else 1)
                self.assertEqual(expected_total,len(sql))
                if arm=="new":self.assertTrue(all(x.local_state_rechecked for x in result))
                if i:values[arm].append(elapsed);counts[arm].append(len(sql))
            self.assertEqual(answers["old"],answers["new"])
        def stats(xs):
            a=sorted(xs);return dict(mean=statistics.mean(a),p50=statistics.median(a),p95=a[math.ceil(.95*len(a))-1],max=a[-1])
        self.assertEqual(0,self.count(applications));self.assertEqual(0,self.count(self.g.cancel_proofs))
        print("V4_ACK_REVIEW_PAIRED_LOCAL_COST",dict(pairs=20,targets=2,source_GETs_each=1,old_evidence_SQL=2,new_evidence_SQL=3,old_total_SQL=counts["old"][0],new_total_SQL=counts["new"][0],
            old=stats(values["old"]),new=stats(values["new"]),same_source_facts=True,economic_writes=0),flush=True)
