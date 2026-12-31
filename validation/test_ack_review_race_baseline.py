"""Actual existing V4 historical ACK read-only source race baseline (synthetic)."""
from dataclasses import replace
from datetime import datetime,timezone
from decimal import Decimal
import os,unittest
import sqlalchemy as sa
from test_original_ack_review import OriginalAckReviewTest
from trader.compact_core_v4.original_ack_review import review_original_acks
from trader.compact_core_v4.boundary_recovery import RecoveryTarget
from trader.compact_core_v4.recovery_budget import BoundaryRecoveryBudget
from trader.compact_core_v4.recovery_sources import OriginalOrder
from trader.settlement.schema import applications

class AckPreviewStateBaseline(OriginalAckReviewTest):
    def business_start(self,numeric=False):
        row=self.use_numeric_ack() if numeric else None
        if not numeric:self.start("US")
        self.scope=replace(self.scope,trading_date=self.scope.trading_date.replace(day=28))
        self.now=datetime(2026,12,28,15,tzinfo=timezone.utc)
        return row or OriginalOrder("A",self.exchange,"original-a","SELL",10,0,0,10,Decimal(0))

    def injected(self,rows,mutate,targets=None):
        def source(**kw):
            self.calls.append(kw)
            mutate()
            return self.book(rows)
        return review_original_acks(self.g,scope=self.scope,targets=targets or (self.target,),
            read_original=source,now=lambda:self.now,budget=BoundaryRecoveryBudget.start("AM_START",clock=lambda:self.vclock[0]))

    def test_exact_native_ack_local_authority_changes_during_source(self):
        row=self.business_start()
        def mutate():
            with self.engine.begin() as db:
                db.execute(self.g.attempts.update().where(self.g.attempts.c.attempt_id=="a").values(authoritative=False))
        got=self.injected((row,),mutate)[0]
        self.assertEqual("BROKER_OPEN_REVIEW",got.status)
        self.assertEqual(0,got.local_filled)
        with self.engine.connect() as db:
            self.assertIs(db.execute(sa.select(self.g.attempts.c.authoritative).where(self.g.attempts.c.attempt_id=="a")).scalar_one(),False)
            self.assertEqual((0,False),tuple(db.execute(sa.select(self.g.reservations.c.filled,self.g.reservations.c.terminal)).one()))
        self.assertEqual(1,len(self.calls));self.assertEqual(0,self.count(applications));self.assertEqual(0,self.count(self.g.cancel_proofs))
        print("V4_ACK_REVIEW_LOCAL_CHANGE_BASELINE",dict(old_status=got.status,local_authority=False,source_calls=1,economic_writes=0),flush=True)

    def test_exact_numeric_peer_appears_during_source_and_sibling_control(self):
        row=self.business_start(numeric=True)
        original=replace(self.scope,trading_date=self.ident.trade_date)
        peer=self.identity(life="life3",scope=original)
        self.assertEqual("RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve("b",scope=original,ident=peer,symbol="B"))
        self.assertEqual("ACK_BOUND_NO_DISPATCH",self.inbox.bind_ack(identity=peer,symbol="B",attempt_id="b",
            client_key="key-b",broker_order_no="0000000124",exchange=self.exchange,proof_digest="ack-b",authoritative_ack=True))
        other=OriginalOrder("B",self.exchange,"124","SELL",10,0,0,10,Decimal(0))
        def mutate():
            with self.engine.begin() as db:
                old=dict(db.execute(sa.select(self.g.ack_bindings).where(self.g.ack_bindings.c.attempt_id=="a")).mappings().one())
                db.execute(self.g.ack_bindings.insert().values(**(old|{"attempt_id":"foreign-alias","symbol":"C","broker_order_no":"123"})))
        got=self.injected((row,other),mutate,(self.target,RecoveryTarget(peer,"B","b")))
        self.assertEqual(("BROKER_FULL_FILL_REVIEW","BROKER_OPEN_REVIEW"),tuple(x.status for x in got))
        with self.engine.connect() as db:
            self.assertEqual(3,db.execute(sa.select(sa.func.count()).select_from(self.g.ack_bindings)).scalar_one())
        self.assertEqual(1,len(self.calls));self.assertEqual(0,self.count(applications));self.assertEqual(0,self.count(self.g.cancel_proofs))
        print("V4_ACK_REVIEW_ALIAS_RACE_BASELINE",dict(old_status=got[0].status,sibling=got[1].status,peer_inserted=True,source_calls=1,economic_writes=0),flush=True)
