"""Exact duplicate US cumulative snapshots are audit-only, not repeated fills."""
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
from concurrent.futures import ThreadPoolExecutor
import unittest
import sqlalchemy as sa
import test_receipt_recovery_lanes as lanes
import test_us_session_runtime as us
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.settlement_inbox import _digest
from trader.settlement.schema import applications,evidence
from trader.execution_state import SemanticActionIdentity
from tests.compact_core_v4.test_us_hard_stop_protection import fixture as hard
from tests.compact_core_v4.test_us_soft_stop_protection import witness

class USRepeatedCumulative(unittest.TestCase):
    setUp=lanes.USLanes.setUp;tearDown=lanes.USLanes.tearDown
    start=lanes.USLanes.start;reopen=lanes.USLanes.reopen;count=lanes.USLanes.count
    def soft(self,part=False,qty=10,seq=1,snap='snap'):
        item,args=hard(self.us,96,qty=qty,orderable=qty,symbol='A')
        e=replace(item.event,sequence=seq,source_at=self.now,observed_at=self.now)
        self.assertEqual(('QUEUED',),self.runtime.offer_quote(replace(item.quote,event=e)))
        c=self.runtime.claim_next(Lane.PB1_PROTECTION,term=1);self.assertEqual('CLAIMED',c.status)
        ident=SemanticActionIdentity('practice',self.account,'US',self.us.epoch,'US_STANDARD','cycle',
            'SELL:PERSISTENT_SOFT_STOP_FULL_EXIT' if part else 'SELL:SOFT_STOP_LOSS',self.us.trading_date)
        r=dict(identity=ident,attempt_id='final' if part else 'first',client_order_key='final-key' if part else 'first-key',
            writer_term=1,custody_snapshot_id=snap,verified_fresh_custody=True)
        args['now']=self.now;args['risk_witness']=witness(self.us,args,3 if part else 2,part,client='first-key');args.pop('now')
        return c.claim,args,r
    def send(self,c,args,r):
        self.assertEqual('LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED',self.runtime.reserve_soft_stop(c,**args,**r).status)
        permit=self.runtime.arm_sell(identity=r['identity'],symbol='A',attempt_id=r['attempt_id'],writer_term=1,
            custody_snapshot_id=r['custody_snapshot_id'],verified_fresh_quote=True);self.assertIsNotNone(permit)
        fake=FakeTransport('lost_ack');self.assertEqual('FAKE_ACK_LOST',self.runtime.dispatch_sell_fake(permit,fake,verified_fresh_quote=True));return fake
    def receive(self,obs):return self.runtime.receipts.receive(identity=self.ident,symbol='A',attempt_id='first',observation=obs,authoritative_fill=True)
    def prepare(self,qty=5):
        self.start();c,args,r=self.soft();self.fake=self.send(c,args,r);self.ident=r['identity']
        self.assertEqual('ACK_BOUND_NO_DISPATCH',us.ack(self.runtime,self.ident,'A','first','first-key','000091','SELL'))
        self.obs=us.receipt(self.ident,'first-key','000091','SELL',5,qty,'96');self.a=self.receive(self.obs)
    def state(self):
        with self.engine.connect() as c:
            hold=c.execute(sa.select(self.g.custody.c.holding,self.g.custody.c.orderable,self.g.custody.c.uncertain,self.g.custody.c.revision).where(self.g.custody.c.market=='US',self.g.custody.c.symbol=='A')).one()
            cash=c.execute(sa.select(self.buy.cash.c.spendable_micros,self.buy.cash.c.uncertain,self.buy.cash.c.revision).where(self.buy.cash.c.market=='US')).one()
            fill=c.execute(sa.select(applications.c.applied_qty,applications.c.priced_qty,applications.c.applied_notional)).all()
            return tuple(hold),tuple(cash),[tuple(x) for x in fill]
    def test_distinct_native_witnesses_and_concurrent_exact_notify_then_next_protect(self):
        self.prepare();self.assertEqual(self.a,self.receive(self.obs))
        second=replace(self.obs,evidence_digest='second-snapshot',broker_order_no='91')
        with ThreadPoolExecutor(max_workers=2) as pool:
            ids=[f.result(timeout=10) for f in [pool.submit(self.receive,second),pool.submit(self.receive,second)]]
        self.assertEqual(ids[0],ids[1]);self.assertNotEqual(self.a,ids[0]);self.assertEqual(2,self.count(self.g.receipts))
        page=self.runtime.receipt_recovery.current.run_page(max_drains=1);self.assertTrue(page.limit_reached);first=self.state()
        self.engine.dispose();self.runtime=self.reopen();self.assertEqual('APPLIED',self.runtime.receipt_recovery.current.run_page().attempts[0].status)
        final=self.state();self.assertEqual(first,final);self.assertEqual(((5,5,True,1),(100000000,True,1),[(5,5,Decimal(480))]),final)
        self.assertEqual(2,self.count(evidence));self.assertEqual((),self.runtime.receipt_recovery.current.run_page().attempts)
        self.assertEqual('CUSTODY_REFRESHED_NO_ORDER_AUTHORITY',self.runtime.refresh_custody(symbol='A',expected_revision=1,
            previous_snapshot_id='snap',new_snapshot_id='fresh',broker_holding=5,broker_orderable=5,verified_fresh_custody=True))
        self.now+=timedelta(seconds=1);self.runtime=self.reopen();c,args,r=self.soft(True,5,2,'fresh');ff=self.send(c,args,r)
        self.assertEqual(['first'],self.fake.requests);self.assertEqual(['final'],ff.requests)
        self.assertIsNone(self.runtime.arm_sell(identity=r['identity'],symbol='A',attempt_id='final',writer_term=1,custody_snapshot_id='fresh',verified_fresh_quote=True))
    def test_duplicate_partial_then_full_real_delta_only(self):
        self.prepare(2);self.receive(replace(self.obs,cumulative_qty=5,evidence_digest='final-snapshot'))
        self.receive(replace(self.obs,evidence_digest='second-partial',broker_order_no='91'))
        self.assertTrue(self.runtime.receipt_recovery.current.run_page(max_drains=1).limit_reached)
        self.assertEqual(((8,8,True,1),(100000000,True,1),[(2,2,Decimal(192))]),self.state())
        self.assertEqual('APPLIED',self.runtime.receipt_recovery.current.run_page().attempts[0].status)
        self.assertEqual(((5,5,True,2),(100000000,True,2),[(5,5,Decimal(480))]),self.state());self.assertEqual(3,self.count(evidence))
    def test_conflicting_actual_price_is_not_duplicate(self):
        self.prepare();self.receive(replace(self.obs,evidence_digest='second',execution_price=Decimal(95)));before=self.state()
        self.assertEqual('REVIEW_AMBIGUOUS_CUMULATIVE',self.runtime.receipt_recovery.current.run_page().attempts[0].status)
        self.assertEqual(before,self.state());self.assertEqual(0,self.count(evidence))
    def test_corrupt_sibling_variants_never_authorize(self):
        self.prepare();r=self.g.receipts
        for case in ('alias','missing_price','owner','same_digest','scope','requested','day','conflict'):
            with self.engine.begin() as db:
                row=dict(db.execute(sa.select(r).where(r.c.digest==self.a)).mappings().one());body=row['body'];obs=body['observation']|dict(evidence_digest='second',broker_order_no='91');identity=body['identity']
                if case=='alias':obs['broker_order_no']='92'
                if case=='missing_price':obs['execution_price']=None
                if case=='owner':obs['strategy_owner']='TQQQ_INFINITE';identity=identity|{'strategy_owner':'TQQQ_INFINITE'}
                if case=='same_digest':obs['evidence_digest']=body['observation']['evidence_digest']
                if case=='scope':identity=identity|{'account_id':'foreign'}
                if case=='requested':obs['requested_qty']=6
                if case=='day':obs['broker_trade_date']='2026-12-23'
                body=body|{'observation':obs,'identity':identity};digest=_digest(body);db.execute(r.insert().values(**(row|{'digest':digest,'body':body,'state':'CONFLICT' if case=='conflict' else 'PENDING'})))
            before=self.state();page=self.runtime.receipt_recovery.current.run_page()
            self.assertIn(page.attempts[0].status,('REVIEW_AMBIGUOUS_CUMULATIVE','REVIEW_INVALID_RECEIPT','REVIEW_CONFLICT'))
            self.assertEqual(before,self.state());self.assertEqual(0,self.count(evidence))
            with self.engine.begin() as db:db.execute(r.delete().where(r.c.digest==digest))
    def test_reused_source_digest_across_watermarks_fenced(self):
        self.prepare(2)
        self.receive(replace(self.obs,evidence_digest='distinct-source',broker_order_no='91'))
        self.receive(replace(self.obs,cumulative_qty=5))
        before=self.state()
        self.assertEqual('REVIEW_AMBIGUOUS_CUMULATIVE',self.runtime.receipt_recovery.current.run_page().attempts[0].status)
        self.assertEqual(before,self.state());self.assertEqual(0,self.count(evidence))

class USRepeatedBuyCumulative(unittest.TestCase):
    setUp=us.MandatoryEntryRuntime.setUp
    tearDown=us.MandatoryEntryRuntime.tearDown
    make=us.MandatoryEntryRuntime.make
    count=us.MandatoryEntryRuntime.count
    setup_runtime=us.MandatoryEntryRuntime.setup_runtime

    def test_native_buy_duplicate_does_not_spend_twice(self):
        self.setup_runtime()
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",
            self.runtime.reserve_verified_entry(self.claim,policy=self.policy,**self.inputs).status)
        from trader.compact_core_v4.us_entry_policy import evaluate_us_frozen_entry_policy
        from trader.compact_core_v4.buy_risk_preio import BuyRiskPreIOProof
        from trader.compact_core_v4.buy_cash_gate import _micros
        _,_,admission=evaluate_us_frozen_entry_policy(scope=self.us,symbol=self.symbol,
            style=self.inputs["style"],now=self.now,final_qty=self.inputs["qty"],**self.policy)
        with self.engine.connect() as c:
            rows=c.execute(sa.select(self.g.custody.c.symbol,self.g.custody.c.snapshot_id,
                self.g.custody.c.revision,self.g.custody.c.holding,self.g.custody.c.orderable).where(
                self.g.custody.c.market=="US",self.g.custody.c.account==self.account)).all()
            rev=c.execute(sa.select(self.buy.cash.c.revision).where(self.buy.cash.c.market=="US")).scalar_one()
        proof=BuyRiskPreIOProof(admission,rev,self.policy["holdings"],tuple(sorted(tuple(r) for r in rows)),
            2,_micros(self.inputs["limit_price"],"USD"),True,"fixture-final-policy",timedelta(seconds=15))
        verified=dict(verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True,risk_proof=proof)
        ident=self.inputs["identity"]
        permit=self.runtime.arm_buy(identity=ident,symbol=self.symbol,attempt_id="a",writer_term=1,
            custody_snapshot_id="snap",cash_snapshot_id="cash",**verified)
        self.assertIsNotNone(permit);fake=FakeTransport()
        self.assertEqual("FAKE_ACK_OBSERVED",self.runtime.dispatch_buy_fake(permit,fake,**verified))
        self.now=us.at(13,0)
        self.assertEqual("BUY_ACK_BOUND_NO_DISPATCH",us.ack(self.runtime,ident,self.symbol,"a","a","000092","BUY"))
        obs=us.receipt(ident,"a","000092","BUY",2,2,str(self.inputs["limit_price"]))
        for o in (obs,replace(obs,broker_order_no="92",evidence_digest="second-buy-snapshot")):
            self.runtime.receipts.receive(identity=ident,symbol=self.symbol,attempt_id="a",observation=o,authoritative_fill=True)
        def economic():
            with self.engine.connect() as c:
                return (tuple(c.execute(sa.select(self.g.custody.c.holding,self.g.custody.c.orderable,self.g.custody.c.revision)
                    .where(self.g.custody.c.market=="US",self.g.custody.c.symbol==self.symbol)).one()),
                    tuple(c.execute(sa.select(self.buy.cash.c.spendable_micros,self.buy.cash.c.uncertain,self.buy.cash.c.revision)
                    .where(self.buy.cash.c.market=="US")).one()),
                    tuple(c.execute(sa.select(applications.c.applied_qty,applications.c.priced_qty,applications.c.applied_notional)).one()))
        self.assertTrue(self.runtime.receipt_recovery.current.run_page(max_drains=1).limit_reached)
        first=economic()
        self.assertEqual(2,first[0][0]);self.assertEqual((2,2,2*self.inputs["limit_price"]),first[2])
        self.assertEqual("APPLIED",self.runtime.receipt_recovery.current.run_page().attempts[0].status)
        self.assertEqual(first,economic());self.assertEqual(2,self.count(evidence));self.assertEqual(["a"],fake.requests)
        self.assertEqual((),self.runtime.receipt_recovery.current.run_page().attempts)
