"""Malformed KR TP evidence cannot strand ordinary native protection."""
from datetime import timedelta
from dataclasses import replace
from unittest.mock import patch
import unittest
import sqlalchemy as sa
import test_native_quote_runtime_bridge as source
import test_kr_session_runtime as kr
from trader.compact_core_v4.native_ws_ingress import NativeSubscription
from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.execution_state import SemanticActionIdentity

class MalformedKRProtection(source.BridgeFixture,unittest.TestCase):
    setUp=source.KRBridge.setUp;tearDown=source.KRBridge.tearDown
    count=source.KRBridge.count;connect=source.KRBridge.connect;position=source.KRBridge.position
    contract=source.KRBridge.contract;reserve=source.KRBridge.reserve;arm=source.KRBridge.arm
    restart=kr.KRRuntimeProtection.restart
    def wire(self,term=1):self.wire_start(self.rt,[NativeSubscription('005930')],term=term)
    def native_claim(self,px):
        self.receive(source.kr_trade('005930',px))
        self.assertEqual('QUEUED',self.bridge.dispatch_one('005930'))
        got=self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1)
        self.assertEqual('CLAIMED',got.status);return got.claim
    def row(self,c):
        e=self.rt._inbox.events
        with self.engine.connect() as db:return tuple(db.execute(sa.select(e.c.state,e.c.no_order_reason).where(e.c.identity==c.identity)).one())
    def malformed(self,c,**kw):return self.reserve(c,'broken',**({'stage_states':{'TP1':'malformed'}}|kw))
    def fake(self,c,qty):
        out=self.reserve(c,'next');self.assertEqual(('LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED',qty),(out.status,out.qty))
        permit=self.arm(out,'005930');self.assertIsNotNone(permit)
        fake=FakeTransport();self.assertEqual('FAKE_ACK_OBSERVED',self.rt.dispatch_sell_fake(permit,fake,verified_fresh_quote=True))
        self.assertEqual(['next'],fake.requests)
        self.assertIsNone(self.arm(out,'005930'))
    def test_bad_tp_then_next_hard_stop_after_restart_once(self):
        self.wire();c=self.native_claim('108')
        self.assertEqual('KR_NATIVE_PROTECTION_UNPROVEN',self.malformed(c).status)
        self.assertEqual(('NO_ORDER','KR_NATIVE_PROTECTION_UNPROVEN'),self.row(c))
        self.assertEqual((0,0),(self.count(self.g.reservations),self.count(self.g.dispatch_journal)))
        self.assertEqual('KR_NATIVE_PROTECTION_UNPROVEN_RETAINED',self.malformed(c).status)
        self.assertTrue(self.s.stop());self.restart();self.now+=timedelta(seconds=1);self.wire(term=2)
        self.assertEqual(('NO_ORDER','KR_NATIVE_PROTECTION_UNPROVEN'),self.row(c))
        self.fake(self.native_claim('93'),10)
        self.assertEqual(1,self.count(self.g.dispatch_journal))
    def test_corrected_tp_and_early_unproven(self):
        self.wire();c=self.native_claim('108')
        self.assertEqual('KR_NATIVE_PROTECTION_UNPROVEN',self.malformed(c,verified_stage_state=None).status)
        self.assertEqual(('NO_ORDER','KR_NATIVE_PROTECTION_UNPROVEN'),self.row(c))
        self.now+=timedelta(seconds=1);self.fake(self.native_claim('108'),2)
    def identity(self):return SemanticActionIdentity('practice',self.account,'KR',self.scope.epoch,'PB1','c1','SELL:TP1',self.scope.trading_date)
    def test_wrong_token_generation_and_writer(self):
        self.wire();c=self.native_claim('108')
        self.assertEqual('KR_NATIVE_PROTECTION_UNPROVEN_RETAINED',self.malformed(replace(c,token='wrong')).status)
        self.assertEqual(('CLAIMED',None),self.row(c))
        with patch.object(self.rt._native_quote_fence,'current',side_effect=[True,True,False]):
            self.assertEqual('KR_NATIVE_PROTECTION_UNPROVEN_RETAINED',self.malformed(c).status)
        self.assertEqual(('CLAIMED',None),self.row(c))
        with self.engine.begin() as db:db.execute(self.g.writer.update().where(self.g.writer.c.market=='KR').values(term=2))
        self.assertEqual('KR_NATIVE_PROTECTION_UNPROVEN_RETAINED',self.malformed(c).status)
        self.assertEqual(('CLAIMED',None),self.row(c))
    def test_active_reservation_fenced(self):
        self.wire();c=self.native_claim('108')
        self.assertEqual('RESERVED_NOT_DISPATCH_AUTHORIZED',self.g.reserve_sell(scope=self.scope,identity=self.identity(),symbol='005930',
            attempt_id='old',client_order_key='old-key',qty=1,writer_term=1,custody_snapshot_id='snap',verified_fresh_custody=True).status)
        self.assertEqual('KR_NATIVE_PROTECTION_UNPROVEN_RETAINED',self.malformed(c).status)
        self.assertEqual(('CLAIMED',None),self.row(c));self.assertEqual(1,self.count(self.g.reservations))
        self.assertEqual(0,self.count(self.g.dispatch_journal))
    def test_orphan_action_and_pending_receipt_fenced(self):
        self.wire();c=self.native_claim('108')
        with self.engine.begin() as db:db.execute(self.g.receipts.insert().values(digest='x'*64,market='KR',account=self.account,symbol='005930',attempt_id='old',body={},state='CONFLICT'))
        self.assertEqual('KR_NATIVE_PROTECTION_UNPROVEN_RETAINED',self.malformed(c).status)
        with self.engine.begin() as db:db.execute(self.g.receipts.delete().where(self.g.receipts.c.digest=='x'*64))
        self.assertTrue(self.g.claims.acquire(self.identity(),attempt_id='old',requested_qty=1,client_order_key='old-key',fresh_validation=True).acquired)
        self.assertEqual('KR_NATIVE_PROTECTION_UNPROVEN_RETAINED',self.malformed(c).status)
        self.assertEqual(('CLAIMED',None),self.row(c));self.assertEqual(0,self.count(self.g.reservations))
